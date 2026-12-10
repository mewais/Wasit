use std::io::{self, BufRead, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::fs::{self, OpenOptions};
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, watch};

use wasit_shim::journal::sorted_ndjson;

#[cfg(test)]
use crate::core::{blank_snapshot, Conversation, SessionMeta};
use crate::scope_index::{self, Entry, IndexReader, ScopeIndex};
#[cfg(test)]
use crate::wire::{event_cursor, NoticeCode, Phase, SessionEventKind, SessionId};
use crate::wire::{SessionEvent, SessionSnapshot};

// Bump `FORMAT` only for incompatible derivation changes. Additive optional fields that
// deserialize with defaults or are skipped when `None` do not need a bump; old logs simply
// omit the new field until the session is rebuilt.
const FORMAT: u32 = 1;
const META_FILE: &str = "meta.json";
const LOCK_FILE: &str = "writer.lock";
const EVENTS_FILE: &str = "events.ndjson";
const EARLIER_FILE: &str = "earlier.ndjson";
const INDEX_DIR: &str = "index";
const CURSOR_PREFIX: &[u8] = b"{\"cursor\":";

fn new_epoch() -> String {
    format!("{:032x}", fastrand::u128(..))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogState {
    Building,
    Ready,
    Failed(String),
}

pub struct EventLog {
    paths: Paths,
    tx: mpsc::UnboundedSender<LogMsg>,
    state: watch::Receiver<LogState>,
    written: watch::Receiver<u64>,
    epoch: watch::Receiver<String>,
    submitted: Arc<AtomicU64>,
    writer: Option<tokio::task::JoinHandle<()>>,
    indexes: Arc<Indexes>,
    /// The snapshot of the seal the log was opened with, when that seal is valid.
    sealed: Option<Box<SessionSnapshot>>,
}

/// A read-side handle on a log: pages are served from it without owning the writer.
#[derive(Clone)]
pub struct LogView {
    paths: Paths,
    state: watch::Receiver<LogState>,
    written: watch::Receiver<u64>,
    epoch: watch::Receiver<String>,
    submitted: Arc<AtomicU64>,
    indexes: Arc<Indexes>,
}

/// The scope indexes of the log's two files (see [`crate::scope_index`]).
struct Indexes {
    events: Arc<ScopeIndex>,
    earlier: Arc<ScopeIndex>,
}

impl std::fmt::Debug for Indexes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Indexes")
    }
}

impl Indexes {
    fn of(&self, file: LogFile) -> &Arc<ScopeIndex> {
        match file {
            LogFile::Events => &self.events,
            LogFile::Earlier => &self.earlier,
        }
    }
}

/// Which of the log's two files a page is read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogFile {
    /// The session's own events, in cursor order.
    Events,
    /// The conversation's earlier history items, in cursor order.
    Earlier,
}

/// Bytes a backward scan reads per block (see [`BackwardRecords`]).
const SCAN_BLOCK: usize = 64 * 1024;

/// Where a scan of a log file starts (see [`open_scan`]). A backward scan yields the records
/// with `cursor < before` newest first; a forward one the records with `cursor >= from` oldest
/// first. `None` is the end of the file, or its start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scan {
    Backward { before: Option<u64> },
    Forward { from: Option<u64> },
}

/// The records of a scan, each with the bytes it occupies in the log (its newline included).
pub(crate) type Records = Box<dyn Iterator<Item = io::Result<(SessionEvent, u64)>>>;

fn writer_gone() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "log writer stopped")
}

impl LogView {
    /// Waits until the log is complete (not `Building`) and every record submitted before this
    /// call is on disk, event-driven by the log's watches. Fails when the log failed or its
    /// writer has stopped.
    pub(crate) async fn settled(&self) -> io::Result<()> {
        let target = self.submitted.load(Ordering::Relaxed);
        let mut state = self.state.clone();
        let current = match state.wait_for(|s| !matches!(s, LogState::Building)).await {
            Ok(s) => (*s).clone(),
            Err(_) => return Err(writer_gone()),
        };
        if let LogState::Failed(reason) = current {
            return Err(io::Error::other(reason));
        }
        let mut written = self.written.clone();
        written
            .wait_for(|w| *w >= target)
            .await
            .map_err(|_| writer_gone())?;
        Ok(())
    }

    /// Waits, event-driven, until the writer has put `target` records on disk (a count the
    /// actor sampled from [`EventLog::submitted`]). Unlike [`Self::settled`] it does not wait
    /// for the log to be complete: a log the actor is still catching up holds every record up
    /// to what the actor has published. Fails when the log failed, or its writer stopped short.
    pub(crate) async fn caught_up(&self, target: u64) -> io::Result<()> {
        let mut state = self.state.clone();
        let mut written = self.written.clone();
        loop {
            if let LogState::Failed(reason) = &*state.borrow_and_update() {
                return Err(io::Error::other(reason.clone()));
            }
            if *written.borrow_and_update() >= target {
                return Ok(());
            }
            tokio::select! {
                r = state.changed() => {
                    if r.is_err() && *written.borrow() < target {
                        return Err(writer_gone());
                    }
                }
                r = written.changed() => {
                    if r.is_err() && *written.borrow() < target {
                        return Err(writer_gone());
                    }
                }
            }
        }
    }

    /// Waits, event-driven, until every record submitted before this call is on disk, without
    /// waiting for a log still being built to be complete: what a read serves then is the
    /// durable prefix, and it includes everything already published from this log.
    pub(crate) async fn flushed(&self) -> io::Result<()> {
        self.caught_up(self.submitted.load(Ordering::Relaxed)).await
    }

    pub(crate) fn epoch(&self) -> watch::Receiver<String> {
        self.epoch.clone()
    }

    /// The events of the log with `after < cursor` (all when `after` is `None`) and, with
    /// `through`, `cursor <= through`, in cursor order, read by a task of its own into a bounded
    /// channel (it stops when the receiver goes away). Only complete records present when the
    /// read starts are streamed.
    pub(crate) fn stream(
        &self,
        after: Option<u64>,
        through: Option<u64>,
    ) -> mpsc::Receiver<io::Result<SessionEvent>> {
        stream_events(self.paths.events.clone(), after, through)
    }

    /// The last `limit` items `pick` makes of the records of `file` with `cursor < before`
    /// (all when `None`), oldest first, and whether older records exist. Reading stops once
    /// `max_bytes` of the log have been scanned and at least one item is held, so a page is at
    /// most `max_bytes` plus one record. Only complete records are read: a log still being
    /// built serves the prefix it holds, without waiting for the rest.
    ///
    /// With `scope` (a key of [`scope_index::key_of`]) and the file's scope index ready, only
    /// the records of that scope are read, so the budget counts only their bytes and `has_more`
    /// says whether older records of the scope exist; `pick` must admit no record outside the
    /// scope. Without a ready index the log is scanned (`pick` filters), never waiting for one.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn page<T: Send + 'static>(
        &self,
        file: LogFile,
        scope: Option<String>,
        before: Option<u64>,
        limit: usize,
        max_bytes: u64,
        pick: impl FnMut(SessionEvent) -> Option<T> + Send + 'static,
    ) -> io::Result<(Vec<T>, bool)> {
        let path = match file {
            LogFile::Events => self.paths.events.clone(),
            LogFile::Earlier => self.paths.earlier.clone(),
        };
        let index = self.indexes.of(file).clone();
        tokio::task::spawn_blocking(move || {
            match open_indexed(&index, scope.as_deref(), &path, Scan::Backward { before })? {
                Some(records) => page_back_records(records, limit, max_bytes, pick),
                None => page_back_blocking(path, before, limit, max_bytes, pick),
            }
        })
        .await
        .expect("spawn_blocking panicked")
    }

    /// The first `limit` items `pick` makes of the records of `file` with `after < cursor`
    /// (and `cursor < before` when given), oldest first, and whether newer records in that
    /// range remain. Cut by `max_bytes` like [`Self::page`]; reads complete records only, so a
    /// log still being built serves the prefix it holds. `scope` as for [`Self::page`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn page_forward<T: Send + 'static>(
        &self,
        file: LogFile,
        scope: Option<String>,
        after: u64,
        before: Option<u64>,
        limit: usize,
        max_bytes: u64,
        pick: impl FnMut(SessionEvent) -> Option<T> + Send + 'static,
    ) -> io::Result<(Vec<T>, bool)> {
        let from = after.saturating_add(1);
        let scan = Scan::Forward { from: Some(from) };
        let path = self.path(file);
        let index = self.indexes.of(file).clone();
        tokio::task::spawn_blocking(move || {
            let records = match open_indexed(&index, scope.as_deref(), &path, scan)? {
                Some(records) => records,
                None => open_scan(&path, scan)?,
            };
            page_forward_records(records, before, limit, max_bytes, pick)
        })
        .await
        .expect("spawn_blocking panicked")
    }

    fn path(&self, file: LogFile) -> PathBuf {
        match file {
            LogFile::Events => self.paths.events.clone(),
            LogFile::Earlier => self.paths.earlier.clone(),
        }
    }

    /// Whether the scope index of `file` describes the whole log (pages use it).
    #[cfg(test)]
    pub(crate) fn index_ready(&self, file: LogFile) -> bool {
        self.indexes.of(file).is_ready()
    }

    /// Runs `run` on the complete records of `file` that `scan` selects, on a blocking thread.
    /// The records are read as `run` pulls them, in blocks, so `run` decides how far to go.
    /// Callers settle the log first.
    pub(crate) async fn scan_records<T: Send + 'static>(
        &self,
        file: LogFile,
        scan: Scan,
        run: impl FnOnce(Records) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let path = match file {
            LogFile::Events => self.paths.events.clone(),
            LogFile::Earlier => self.paths.earlier.clone(),
        };
        tokio::task::spawn_blocking(move || run(open_scan(&path, scan)?))
            .await
            .expect("spawn_blocking panicked")
    }
}

#[derive(Debug)]
enum LogMsg {
    Append {
        events: Vec<SessionEvent>,
        earlier: Vec<SessionEvent>,
    },
    Seal {
        snapshot: Box<SessionSnapshot>,
        journal_len: u64,
        last_seq: u64,
    },
    Unseal {
        done: Option<oneshot::Sender<io::Result<()>>>,
    },
    /// The owner has caught up with the journal: an unsealed log is complete from now on.
    Ready,
    Fail(String),
    Reset,
}

#[derive(Clone)]
pub(crate) struct Paths {
    pub(crate) dir: PathBuf,
    pub(crate) events: PathBuf,
    pub(crate) earlier: PathBuf,
    pub(crate) meta: PathBuf,
}

impl Paths {
    /// Where the scope indexes of the log's files live (see [`crate::scope_index`]).
    pub(crate) fn index(&self) -> PathBuf {
        self.dir.join(INDEX_DIR)
    }

    pub(crate) fn new(dir: &Path) -> Self {
        let dir = dir.join("derived");
        Paths {
            events: dir.join(EVENTS_FILE),
            earlier: dir.join(EARLIER_FILE),
            meta: dir.join(META_FILE),
            dir,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Meta {
    format: u32,
    build: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    epoch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seal: Option<Seal>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Seal {
    journal_len: u64,
    last_seq: u64,
    snapshot: Box<SessionSnapshot>,
}

#[derive(Debug)]
struct RecoverOutcome {
    meta: Meta,
    state: LogState,
    written: u64,
    lock: Arc<std::fs::File>,
    indexes: Arc<Indexes>,
    events_len: u64,
    earlier_len: u64,
}

impl EventLog {
    pub async fn open(
        session_dir: &Path,
        build: impl Into<String>,
        journal_len: u64,
        last_seq: Option<u64>,
    ) -> io::Result<Self> {
        let build = build.into();
        let paths = Paths::new(session_dir);
        let outcome = tokio::task::spawn_blocking({
            let paths = paths.clone();
            let build = build.clone();
            move || {
                // Before anything is read or truncated: a writer that is still draining (a
                // manager dropped a moment ago) must finish first, or two writers interleave.
                let lock = acquire_writer(&paths)?;
                recover(&paths, &build, journal_len, last_seq, lock)
            }
        })
        .await
        .expect("spawn_blocking panicked")?;

        let sealed = match outcome.state {
            LogState::Ready => outcome.meta.seal.as_ref().map(|s| s.snapshot.clone()),
            _ => None,
        };
        let submitted = Arc::new(AtomicU64::new(outcome.written));
        let (state_tx, state) = watch::channel(outcome.state.clone());
        let (written_tx, written) = watch::channel(outcome.written);
        let epoch_value = outcome.meta.epoch.clone().expect("recover sets the epoch");
        let (epoch_tx, epoch) = watch::channel(epoch_value.clone());
        let (tx, rx) = mpsc::unbounded_channel();
        let writer = LogWriter {
            paths: paths.clone(),
            meta: outcome.meta,
            state: state_tx,
            written: written_tx,
            written_count: outcome.written,
            epoch: epoch_tx,
            submitted: submitted.clone(),
            indexes: outcome.indexes.clone(),
            events_len: outcome.events_len,
            earlier_len: outcome.earlier_len,
            _lock: outcome.lock,
        };
        let join = tokio::spawn(writer.run(rx));

        Ok(EventLog {
            paths,
            tx,
            state,
            written,
            epoch,
            submitted,
            writer: Some(join),
            indexes: outcome.indexes,
            sealed,
        })
    }

    /// The session snapshot the log was sealed with, if it was opened sealed (complete).
    pub(crate) fn sealed_snapshot(&self) -> Option<&SessionSnapshot> {
        self.sealed.as_deref()
    }

    pub fn state(&self) -> watch::Receiver<LogState> {
        self.state.clone()
    }

    pub fn written(&self) -> watch::Receiver<u64> {
        self.written.clone()
    }

    pub(crate) fn paths(&self) -> Paths {
        self.paths.clone()
    }

    pub fn submitted(&self) -> u64 {
        self.submitted.load(Ordering::Relaxed)
    }

    pub fn view(&self) -> LogView {
        LogView {
            paths: self.paths.clone(),
            state: self.state.clone(),
            written: self.written.clone(),
            epoch: self.epoch.clone(),
            submitted: self.submitted.clone(),
            indexes: self.indexes.clone(),
        }
    }

    pub(crate) fn take_writer(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        self.writer.take()
    }

    pub fn append(&self, events: Vec<SessionEvent>, earlier: Vec<SessionEvent>) -> io::Result<()> {
        if events.is_empty() && earlier.is_empty() {
            return Ok(());
        }
        let added = (events.len() + earlier.len()) as u64;
        self.submitted.fetch_add(added, Ordering::Relaxed);
        self.send(LogMsg::Append { events, earlier })
    }

    pub fn seal(
        &self,
        snapshot: SessionSnapshot,
        journal_len: u64,
        last_seq: u64,
    ) -> io::Result<()> {
        self.send(LogMsg::Seal {
            snapshot: Box::new(snapshot),
            journal_len,
            last_seq,
        })
    }

    pub fn unseal(&self) -> io::Result<()> {
        self.send(LogMsg::Unseal { done: None })
    }

    /// Queues an unseal and returns where its outcome arrives, without waiting for it: the
    /// caller (the session actor) must keep processing records meanwhile. Messages are handled
    /// in order, so appends queued after this one land in an unsealed log.
    pub fn unseal_notify(&self) -> io::Result<oneshot::Receiver<io::Result<()>>> {
        let (tx, rx) = oneshot::channel();
        self.send(LogMsg::Unseal { done: Some(tx) })?;
        Ok(rx)
    }

    pub fn reset(&self) -> io::Result<()> {
        self.submitted.store(0, Ordering::Relaxed);
        self.send(LogMsg::Reset)
    }

    /// Marks an unsealed log complete: its owner has caught up with the journal.
    pub fn mark_ready(&self) -> io::Result<()> {
        self.send(LogMsg::Ready)
    }

    /// Marks the log failed: reads answer with the reason until the next start rebuilds it.
    pub fn fail(&self, reason: String) -> io::Result<()> {
        self.send(LogMsg::Fail(reason))
    }

    #[cfg(test)]
    pub async fn page_back<F>(
        &self,
        before: Option<u64>,
        limit: usize,
        max_bytes: Option<u64>,
        filter: F,
    ) -> io::Result<(Vec<SessionEvent>, bool)>
    where
        F: Fn(&SessionEvent) -> bool + Send + Sync + 'static,
    {
        self.view()
            .page(
                LogFile::Events,
                None,
                before,
                limit,
                max_bytes.unwrap_or(u64::MAX),
                move |e| filter(&e).then_some(e),
            )
            .await
    }

    #[cfg(test)]
    pub fn stream_between(
        &self,
        after: Option<u64>,
        below: u64,
    ) -> mpsc::Receiver<io::Result<SessionEvent>> {
        stream_events(self.paths.events.clone(), after, below.checked_sub(1))
    }

    fn send(&self, msg: LogMsg) -> io::Result<()> {
        self.tx
            .send(msg)
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "log writer stopped"))
    }
}

/// See [`LogView::stream`].
fn stream_events(
    path: PathBuf,
    after: Option<u64>,
    through: Option<u64>,
) -> mpsc::Receiver<io::Result<SessionEvent>> {
    let (tx, rx) = mpsc::channel(256);
    tokio::spawn(async move {
        let start = tokio::task::spawn_blocking({
            let path = path.clone();
            move || stream_start(&path, after)
        })
        .await;
        let (start, good) = match start {
            Ok(Ok(bounds)) => bounds,
            Ok(Err(e)) => {
                let _ = tx.send(Err(e)).await; // the reader may be gone
                return;
            }
            Err(e) => {
                let _ = tx.send(Err(io::Error::other(e.to_string()))).await; // the reader may be gone
                return;
            }
        };
        let mut file = match OpenOptions::new().read(true).open(&path).await {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return,
            Err(e) => {
                let _ = tx.send(Err(e)).await; // the reader may be gone
                return;
            }
        };
        if let Err(e) = file.seek(std::io::SeekFrom::Start(start)).await {
            let _ = tx.send(Err(e)).await; // the reader may be gone
            return;
        }
        let mut reader = BufReader::new(file);
        let mut buf = String::new();
        let mut offset = start;
        loop {
            buf.clear();
            let n = match reader.read_line(&mut buf).await {
                Ok(0) => break,
                Ok(n) => n as u64,
                Err(e) => {
                    let _ = tx.send(Err(e)).await; // the reader may be gone
                    return;
                }
            };
            offset += n;
            if offset > good {
                break;
            }
            crate::stats::log_bytes_read(n);
            let event: SessionEvent =
                match serde_json::from_slice(buf.trim_end_matches('\n').as_bytes()) {
                    Ok(e) => e,
                    Err(e) => {
                        let _ = tx.send(Err(json_err(e))).await; // the reader may be gone
                        return;
                    }
                };
            if through.is_some_and(|t| event.cursor > t) {
                break;
            }
            if after.is_none_or(|a| event.cursor > a) && tx.send(Ok(event)).await.is_err() {
                return;
            }
        }
    });
    rx
}

/// The snapshot a sealed log holds for a finished session, read from `meta.json` alone: `None`
/// unless the log was written in this `FORMAT` and sealed at `journal_len` bytes of the journal
/// and at its last record's seq.
/// Takes no lock and changes nothing; a writer that opens the log later recovers it as usual.
pub(crate) async fn sealed_snapshot(
    session_dir: &Path,
    journal_len: u64,
) -> Option<SessionSnapshot> {
    let path = Paths::new(session_dir).meta;
    let bytes = fs::read(&path).await.ok()?;
    let meta: Meta = serde_json::from_slice(&bytes).ok()?;
    if meta.format != FORMAT {
        return None;
    }
    let seal = meta.seal?;
    if seal.journal_len != journal_len {
        return None;
    }
    // The length alone is not enough: a seal written for an earlier generation's exit after
    // the whole journal was on disk has the right length and the wrong end.
    let journal = session_dir.join("journal.ndjson");
    let last_seq = tokio::task::spawn_blocking(move || crate::manager::last_complete_seq(&journal))
        .await
        .ok()?
        .ok()?;
    (last_seq == Some(seal.last_seq)).then_some(*seal.snapshot)
}

/// A page of another node's derived log, read without its writer lock and without creating,
/// recovering or indexing anything there: the files are only opened for reading, and the complete
/// records they hold are served (scanned, not through the scope index, which may be stale or
/// absent here). `after` pages forward as [`LogView::page_forward`], else back as
/// [`LogView::page`]. `None` when the log has no events file: nothing can be read, and none is
/// built (only the owning node may write its session's directory). The epoch is the log's.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn foreign_page<T: Send + 'static>(
    session_dir: &Path,
    file: LogFile,
    after: Option<u64>,
    before: Option<u64>,
    limit: usize,
    max_bytes: u64,
    pick: impl FnMut(SessionEvent) -> Option<T> + Send + 'static,
) -> io::Result<Option<(Vec<T>, bool, Option<String>)>> {
    let paths = Paths::new(session_dir);
    if fs::metadata(&paths.events).await.is_err() {
        return Ok(None);
    }
    let epoch = fs::read(&paths.meta)
        .await
        .ok()
        .and_then(|b| serde_json::from_slice::<Meta>(&b).ok())
        .and_then(|m| m.epoch);
    let path = match file {
        LogFile::Events => paths.events,
        LogFile::Earlier => paths.earlier,
    };
    let (items, more) = tokio::task::spawn_blocking(move || match after {
        None => page_back_blocking(path, before, limit, max_bytes, pick),
        Some(after) => {
            let records = open_scan(
                &path,
                Scan::Forward {
                    from: Some(after.saturating_add(1)),
                },
            )?;
            page_forward_records(records, before, limit, max_bytes, pick)
        }
    })
    .await
    .map_err(io::Error::other)??;
    Ok(Some((items, more, epoch)))
}

struct LogWriter {
    paths: Paths,
    meta: Meta,
    state: watch::Sender<LogState>,
    written: watch::Sender<u64>,
    written_count: u64,
    epoch: watch::Sender<String>,
    submitted: Arc<AtomicU64>,
    indexes: Arc<Indexes>,
    /// The lengths of the log files as this writer wrote them: where its next records start.
    events_len: u64,
    earlier_len: u64,
    /// Exclusive lock on the log directory, held for the writer's life: the next writer of this
    /// log waits for it (see [`acquire_writer`]).
    _lock: Arc<std::fs::File>,
}

impl Drop for LogWriter {
    fn drop(&mut self) {
        // A build still running holds the writer lock (see `ScopeIndex::recover`): stop it so
        // the next writer of this log is not kept waiting.
        self.indexes.events.close();
        self.indexes.earlier.close();
    }
}

impl LogWriter {
    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<LogMsg>) {
        while let Some(msg) = rx.recv().await {
            let res = match msg {
                LogMsg::Append { events, earlier } => self.append(events, earlier).await,
                LogMsg::Seal {
                    snapshot,
                    journal_len,
                    last_seq,
                } => self.seal(*snapshot, journal_len, last_seq).await,
                LogMsg::Unseal { done } => {
                    let res = self.unseal().await;
                    if let Some(done) = done {
                        let _ = done.send(
                            res.as_ref()
                                .map(|_| ())
                                .map_err(|e| io::Error::new(e.kind(), e.to_string())),
                        );
                    }
                    res
                }
                LogMsg::Ready => {
                    if matches!(*self.state.borrow(), LogState::Building) {
                        let _ = self.state.send_replace(LogState::Ready);
                    }
                    Ok(())
                }
                LogMsg::Fail(reason) => Err(io::Error::other(reason)),
                LogMsg::Reset => self.reset().await,
            };
            if let Err(e) = res {
                let _ = self.state.send_replace(LogState::Failed(e.to_string()));
                break;
            }
        }
    }

    async fn append(
        &mut self,
        events: Vec<SessionEvent>,
        earlier: Vec<SessionEvent>,
    ) -> io::Result<()> {
        let mut wrote = 0u64;
        if !events.is_empty() {
            let lens = append_lines(&self.paths.events, &events).await?;
            self.events_len =
                index_appended(&self.indexes.events, &events, &lens, self.events_len).await;
            wrote += events.len() as u64;
        }
        if !earlier.is_empty() {
            let lens = append_lines(&self.paths.earlier, &earlier).await?;
            self.earlier_len =
                index_appended(&self.indexes.earlier, &earlier, &lens, self.earlier_len).await;
            wrote += earlier.len() as u64;
        }
        if wrote > 0 {
            self.written_count += wrote;
            let _ = self.written.send_replace(self.written_count);
        }
        Ok(())
    }

    async fn seal(
        &mut self,
        snapshot: SessionSnapshot,
        journal_len: u64,
        last_seq: u64,
    ) -> io::Result<()> {
        self.sync_file(&self.paths.events).await?;
        self.sync_file(&self.paths.earlier).await?;
        self.meta.seal = Some(Seal {
            journal_len,
            last_seq,
            snapshot: Box::new(snapshot),
        });
        tokio::task::spawn_blocking({
            let meta_path = self.paths.meta.clone();
            let meta = self.meta.clone();
            move || write_meta(&meta_path, &meta)
        })
        .await
        .expect("spawn_blocking panicked")?;
        let _ = self.state.send_replace(LogState::Ready);
        Ok(())
    }

    async fn unseal(&mut self) -> io::Result<()> {
        if self.meta.seal.is_some() {
            self.meta.seal = None;
            tokio::task::spawn_blocking({
                let meta_path = self.paths.meta.clone();
                let meta = self.meta.clone();
                move || write_meta(&meta_path, &meta)
            })
            .await
            .expect("spawn_blocking panicked")?;
        }
        let _ = self.state.send_replace(LogState::Ready);
        Ok(())
    }

    async fn reset(&mut self) -> io::Result<()> {
        let epoch = new_epoch();
        self.meta = Meta {
            format: FORMAT,
            build: self.meta.build.clone(),
            epoch: Some(epoch.clone()),
            seal: None,
        };
        self.indexes.events.begin_reset();
        self.indexes.earlier.begin_reset();
        truncate(&self.paths.events).await?;
        truncate(&self.paths.earlier).await?;
        self.events_len = 0;
        self.earlier_len = 0;
        tokio::task::spawn_blocking({
            let indexes = self.indexes.clone();
            move || {
                indexes.events.finish_reset()?;
                indexes.earlier.finish_reset()
            }
        })
        .await
        .expect("spawn_blocking panicked")?;
        tokio::task::spawn_blocking({
            let meta_path = self.paths.meta.clone();
            let meta = self.meta.clone();
            move || write_meta(&meta_path, &meta)
        })
        .await
        .expect("spawn_blocking panicked")?;
        self.written_count = 0;
        self.submitted.store(0, Ordering::Relaxed);
        let _ = self.written.send_replace(0);
        let _ = self.epoch.send_replace(epoch);
        let _ = self.state.send_replace(LogState::Building);
        Ok(())
    }

    async fn sync_file(&self, path: &Path) -> io::Result<()> {
        if let Ok(f) = OpenOptions::new().read(true).open(path).await {
            f.sync_all().await
        } else {
            Ok(())
        }
    }
}

/// Takes the log's writer role: blocks until the previous writer (if any) has finished, then
/// holds an exclusive lock on the log until the returned file is dropped.
fn acquire_writer(paths: &Paths) -> io::Result<std::fs::File> {
    std::fs::create_dir_all(&paths.dir)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(paths.dir.join(LOCK_FILE))?;
    lock.lock()?;
    Ok(lock)
}

fn recover(
    paths: &Paths,
    build: &str,
    journal_len: u64,
    last_seq: Option<u64>,
    lock: std::fs::File,
) -> io::Result<RecoverOutcome> {
    let mut wrote_meta = false;
    let mut meta = match read_meta(&paths.meta) {
        Ok(Some(m)) => m,
        Ok(None) => {
            wrote_meta = true;
            Meta {
                format: FORMAT,
                build: build.to_string(),
                epoch: Some(new_epoch()),
                seal: None,
            }
        }
        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
            reset_files(paths)?;
            wrote_meta = true;
            Meta {
                format: FORMAT,
                build: build.to_string(),
                epoch: Some(new_epoch()),
                seal: None,
            }
        }
        Err(e) => return Err(e),
    };
    if meta.format != FORMAT {
        reset_files(paths)?;
        meta = Meta {
            format: FORMAT,
            build: build.to_string(),
            epoch: Some(new_epoch()),
            seal: None,
        };
        wrote_meta = true;
    }
    if meta.build != build {
        meta.build = build.to_string();
        wrote_meta = true;
    }
    if meta.epoch.is_none() {
        meta.epoch = Some(new_epoch());
        wrote_meta = true;
    }
    // Only a seal that matches the journal makes a log complete. Any other log is a partial
    // derivation until its owner (the actor catching up, or an offline build) marks it ready:
    // reads must not see a prefix as the whole.
    let mut state = LogState::Building;
    if let Some(seal) = meta.seal.as_ref() {
        if seal.journal_len == journal_len && last_seq == Some(seal.last_seq) {
            state = LogState::Ready;
        } else if seal.journal_len > journal_len {
            // The journal is shorter than the one the log was sealed for: it was replaced or
            // rewritten, so the log derives from something that no longer exists, and an
            // offline build (which only appends beyond the log's last cursor) would keep it.
            reset_files(paths)?;
            meta.seal = None;
            meta.epoch = Some(new_epoch());
            wrote_meta = true;
        } else {
            meta.seal = None;
            wrote_meta = true;
        }
    }
    let events_written = recover_file(&paths.events, last_seq)?;
    let earlier_written = recover_file(&paths.earlier, last_seq)?;
    if wrote_meta {
        write_meta(&paths.meta, &meta)?;
    }
    let lock = Arc::new(lock);
    let events_len = std::fs::metadata(&paths.events)?.len();
    let earlier_len = std::fs::metadata(&paths.earlier)?.len();
    let indexes = Arc::new(Indexes {
        events: ScopeIndex::recover(
            paths.index().join("events"),
            paths.events.clone(),
            events_len,
            lock.clone(),
        )?,
        earlier: ScopeIndex::recover(
            paths.index().join("earlier"),
            paths.earlier.clone(),
            earlier_len,
            lock.clone(),
        )?,
    });
    Ok(RecoverOutcome {
        meta,
        state,
        written: events_written + earlier_written,
        lock,
        indexes,
        events_len,
        earlier_len,
    })
}

fn recover_file(path: &Path, last_seq: Option<u64>) -> io::Result<u64> {
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    let len = f.metadata()?.len();
    let mut good = sorted_ndjson::complete_len(&mut f, len)?;
    if good != len {
        f.set_len(good)?;
        f.sync_all()?;
    }
    if let Some(max_seq) = last_seq {
        if max_seq > 0 && good > 0 {
            let cutoff =
                sorted_ndjson::seek_sorted(path, CURSOR_PREFIX, (max_seq + 1) << 16, good)?;
            if cutoff < good {
                f.set_len(cutoff)?;
                f.sync_all()?;
                good = cutoff;
            }
        }
    }
    drop(f);
    count_lines(path, good)
}

fn reset_files(paths: &Paths) -> io::Result<()> {
    std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&paths.events)?;
    std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&paths.earlier)?;
    Ok(())
}

fn read_meta(path: &Path) -> io::Result<Option<Meta>> {
    match std::fs::File::open(path) {
        Ok(f) => Ok(Some(serde_json::from_reader(f).map_err(json_err)?)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn write_meta(path: &Path, meta: &Meta) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        serde_json::to_writer(&mut f, meta).map_err(json_err)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        let _ = std::fs::File::open(parent).and_then(|f| f.sync_all());
    }
    Ok(())
}

fn count_lines(path: &Path, limit: u64) -> io::Result<u64> {
    let mut f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    if limit == 0 {
        return Ok(0);
    }
    let mut reader = std::io::BufReader::new(&mut f);
    let mut buf = String::new();
    let mut count = 0u64;
    let mut bytes = 0u64;
    while bytes < limit {
        buf.clear();
        let n = reader.read_line(&mut buf)?;
        if n == 0 {
            break;
        }
        bytes += n as u64;
        if bytes <= limit {
            count += 1;
        }
    }
    Ok(count)
}

async fn truncate(path: &Path) -> io::Result<()> {
    fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)
        .await?
        .sync_all()
        .await
}

/// Appends `events` to the file at `path`, one line each; returns each line's bytes (newline
/// included).
async fn append_lines(path: &Path, events: &[SessionEvent]) -> io::Result<Vec<u64>> {
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    let mut lens = Vec::with_capacity(events.len());
    for event in events {
        let line = serde_json::to_vec(event).map_err(json_err)?;
        f.write_all(&line).await?;
        f.write_all(b"\n").await?;
        lens.push(line.len() as u64 + 1);
    }
    f.flush().await?;
    Ok(lens)
}

/// Records in `index` the lines of `events` (of `lens` bytes) just appended at `start`; returns
/// the file's new length. Runs before the records are published as written, so a page that
/// waited for them finds them in a ready index.
async fn index_appended(
    index: &Arc<ScopeIndex>,
    events: &[SessionEvent],
    lens: &[u64],
    start: u64,
) -> u64 {
    let mut offset = start;
    let found: Vec<_> = events
        .iter()
        .zip(lens)
        .map(|(event, &len)| {
            let entry = Entry {
                cursor: event.cursor,
                offset,
                len,
            };
            offset += len;
            (entry, scope_index::keys_of(event))
        })
        .collect();
    let index = index.clone();
    tokio::task::spawn_blocking(move || index.appended(&found, offset))
        .await
        .expect("spawn_blocking panicked");
    offset
}

fn page_back_blocking<T>(
    path: PathBuf,
    before: Option<u64>,
    limit: usize,
    max_bytes: u64,
    mut pick: impl FnMut(SessionEvent) -> Option<T>,
) -> io::Result<(Vec<T>, bool)> {
    let mut file = match std::fs::File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), false)),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len();
    let good = sorted_ndjson::complete_len(&mut file, len)?;
    let mut end = match before {
        Some(b) => sorted_ndjson::seek_sorted(&path, CURSOR_PREFIX, b, good)?,
        None => good,
    };
    let mut items = Vec::new();
    let mut bytes = 0u64;
    while end > 0 {
        let start = sorted_ndjson::line_start_before(&mut file, end)?;
        let line = sorted_ndjson::read_range(&mut file, start, end - 1)?;
        end = start;
        bytes += (line.len() + 1) as u64;
        crate::stats::log_bytes_read((line.len() + 1) as u64);
        let event: SessionEvent = serde_json::from_slice(&line).map_err(json_err)?;
        if let Some(item) = pick(event) {
            items.push(item);
            if items.len() >= limit || (bytes >= max_bytes && !items.is_empty()) {
                break;
            }
        }
        if bytes >= max_bytes && !items.is_empty() {
            break;
        }
    }
    items.reverse();
    Ok((items, end > 0))
}

/// [`page_back_blocking`] over records yielded newest first, all of which `pick` may take:
/// `has_more` is whether another record remains.
fn page_back_records<T>(
    mut records: Records,
    limit: usize,
    max_bytes: u64,
    mut pick: impl FnMut(SessionEvent) -> Option<T>,
) -> io::Result<(Vec<T>, bool)> {
    let mut items = Vec::new();
    let mut bytes = 0u64;
    for record in records.by_ref() {
        let (event, n) = record?;
        bytes += n;
        if let Some(item) = pick(event) {
            items.push(item);
        }
        if items.len() >= limit || (bytes >= max_bytes && !items.is_empty()) {
            break;
        }
    }
    let more = records.next().transpose()?.is_some();
    items.reverse();
    Ok((items, more))
}

/// The records of `scope` that `scan` selects, read through the ready scope index of the log at
/// `log`; `None` without a scope or while the index is not ready.
fn open_indexed(
    index: &ScopeIndex,
    scope: Option<&str>,
    log: &Path,
    scan: Scan,
) -> io::Result<Option<Records>> {
    let Some(scope) = scope else {
        return Ok(None);
    };
    let Some(mut reader) = index.reader(scope)? else {
        return Ok(None);
    };
    if reader.len() == 0 {
        return Ok(Some(Box::new(std::iter::empty())));
    }
    let (next, backward) = match scan {
        Scan::Backward { before } => {
            let end = match before {
                Some(b) => reader.lower_bound(b)?,
                None => reader.len(),
            };
            (end, true)
        }
        Scan::Forward { from } => (reader.lower_bound(from.unwrap_or(0))?, false),
    };
    Ok(Some(Box::new(IndexedRecords {
        reader,
        log: std::fs::File::open(log)?,
        next,
        backward,
    })))
}

/// A scope's records, read one by one at the offsets its index gives. Backward, `next` is one
/// past the next entry to yield; forward, it is that entry.
struct IndexedRecords {
    reader: IndexReader,
    log: std::fs::File,
    next: u64,
    backward: bool,
}

impl IndexedRecords {
    fn read(&mut self, i: u64) -> io::Result<(SessionEvent, u64)> {
        let entry = self.reader.get(i)?;
        let line =
            sorted_ndjson::read_range(&mut self.log, entry.offset, entry.offset + entry.len)?;
        crate::stats::log_bytes_read(entry.len);
        match decode(&line)? {
            Some(event) if event.cursor == entry.cursor => Ok((event, entry.len)),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "scope index entry does not match the log",
            )),
        }
    }
}

impl Iterator for IndexedRecords {
    type Item = io::Result<(SessionEvent, u64)>;

    fn next(&mut self) -> Option<Self::Item> {
        let i = if self.backward {
            if self.next == 0 {
                return None;
            }
            self.next -= 1;
            self.next
        } else {
            if self.next >= self.reader.len() {
                return None;
            }
            self.next += 1;
            self.next - 1
        };
        Some(self.read(i))
    }
}

fn page_forward_records<T>(
    mut records: Records,
    before: Option<u64>,
    limit: usize,
    max_bytes: u64,
    mut pick: impl FnMut(SessionEvent) -> Option<T>,
) -> io::Result<(Vec<T>, bool)> {
    let in_range = |e: &SessionEvent| before.is_none_or(|b| e.cursor < b);
    let mut items = Vec::new();
    let mut bytes = 0u64;
    for record in records.by_ref() {
        let (event, n) = record?;
        if !in_range(&event) {
            return Ok((items, false));
        }
        bytes += n;
        if let Some(item) = pick(event) {
            items.push(item);
        }
        if items.len() >= limit || (bytes >= max_bytes && !items.is_empty()) {
            // Cut: newer records remain if the next one is still in range.
            let more = match records.next() {
                Some(r) => in_range(&r?.0),
                None => false,
            };
            return Ok((items, more));
        }
    }
    Ok((items, false))
}

/// The records of the file at `path` that `scan` selects, from its complete records only: a torn
/// last line is not one. A missing file has none. The records are read lazily.
pub(crate) fn open_scan(path: &Path, scan: Scan) -> io::Result<Records> {
    let mut file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Box::new(std::iter::empty())),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len();
    let good = sorted_ndjson::complete_len(&mut file, len)?;
    match scan {
        Scan::Backward { before } => {
            let end = match before {
                Some(b) => sorted_ndjson::seek_sorted(path, CURSOR_PREFIX, b, good)?,
                None => good,
            };
            Ok(Box::new(BackwardRecords {
                file,
                base: end,
                buf: Vec::new(),
            }))
        }
        Scan::Forward { from } => {
            let start = match from {
                Some(f) => sorted_ndjson::seek_sorted(path, CURSOR_PREFIX, f, good)?,
                None => 0,
            };
            file.seek(SeekFrom::Start(start))?;
            Ok(Box::new(ForwardRecords {
                reader: std::io::BufReader::with_capacity(SCAN_BLOCK, file.take(good - start)),
                line: Vec::new(),
            }))
        }
    }
}

/// The records of a log file in file order. Blank lines are not records.
fn decode(line: &[u8]) -> io::Result<Option<SessionEvent>> {
    let body = line.strip_suffix(b"\n").unwrap_or(line);
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    serde_json::from_slice(body).map(Some).map_err(json_err)
}

struct ForwardRecords {
    reader: std::io::BufReader<std::io::Take<std::fs::File>>,
    line: Vec<u8>,
}

impl Iterator for ForwardRecords {
    type Item = io::Result<(SessionEvent, u64)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            self.line.clear();
            let n = match self.reader.read_until(b'\n', &mut self.line) {
                Ok(0) => return None,
                Ok(n) => n as u64,
                Err(e) => return Some(Err(e)),
            };
            match decode(&self.line) {
                Ok(Some(event)) => {
                    crate::stats::log_bytes_read(n);
                    return Some(Ok((event, n)));
                }
                Ok(None) => continue,
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

/// The records of a file from `base` backward, read in [`SCAN_BLOCK`] blocks. `buf` holds the
/// bytes of `[base, end)` read and not yet yielded, where `end` is the start of the last record
/// yielded (the scan's end before that). Both ends are line boundaries.
struct BackwardRecords {
    file: std::fs::File,
    base: u64,
    buf: Vec<u8>,
}

impl BackwardRecords {
    /// The last line of the unread bytes, newline included, or `None` at the start of the file.
    fn line(&mut self) -> io::Result<Option<Vec<u8>>> {
        loop {
            let body = self.buf.strip_suffix(b"\n").unwrap_or(&self.buf);
            if let Some(i) = body.iter().rposition(|&b| b == b'\n') {
                return Ok(Some(self.buf.split_off(i + 1)));
            }
            if self.base == 0 {
                return Ok((!self.buf.is_empty()).then(|| std::mem::take(&mut self.buf)));
            }
            self.fill()?;
        }
    }

    /// Prepends the block before `base` to the unread bytes.
    fn fill(&mut self) -> io::Result<()> {
        let n = self.base.min(SCAN_BLOCK as u64);
        let start = self.base - n;
        let mut block = vec![0u8; n as usize];
        self.file.seek(SeekFrom::Start(start))?;
        self.file.read_exact(&mut block)?;
        block.append(&mut self.buf);
        self.buf = block;
        self.base = start;
        Ok(())
    }
}

impl Iterator for BackwardRecords {
    type Item = io::Result<(SessionEvent, u64)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let line = match self.line() {
                Ok(Some(line)) => line,
                Ok(None) => return None,
                Err(e) => return Some(Err(e)),
            };
            let n = line.len() as u64;
            match decode(&line) {
                Ok(Some(event)) => {
                    crate::stats::log_bytes_read(n);
                    return Some(Ok((event, n)));
                }
                Ok(None) => continue,
                Err(e) => return Some(Err(e)),
            }
        }
    }
}

fn stream_start(path: &Path, after: Option<u64>) -> io::Result<(u64, u64)> {
    let mut f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((0, 0)),
        Err(e) => return Err(e),
    };
    let len = f.metadata()?.len();
    let good = sorted_ndjson::complete_len(&mut f, len)?;
    let start = match after {
        Some(a) => sorted_ndjson::seek_sorted(path, CURSOR_PREFIX, a + 1, good)?,
        None => 0,
    };
    Ok((start, good))
}

pub(crate) fn json_err(e: serde_json::Error) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("bad record ({:?} at column {})", e.classify(), e.column()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::HistoryScope;
    use tempfile::TempDir;

    fn temp() -> TempDir {
        tempfile::tempdir().unwrap()
    }

    fn dummy_snapshot() -> SessionSnapshot {
        let desc = wasit_claude::descriptor();
        let meta = SessionMeta {
            id: SessionId("aaaaaaaaaaaa".into()),
            driver: desc.id().clone(),
            cwd: None,
            labels: Default::default(),
            created_at_ms: 0,
            display_name: None,
            command: None,
            conversation: Conversation::Unknown,
            forked_from: None,
        };
        blank_snapshot(&meta, desc.as_ref(), Phase::Starting, true)
    }

    fn ev(cursor: u64, message: &str) -> SessionEvent {
        SessionEvent {
            cursor,
            t: 1,
            replayed: false,
            kind: SessionEventKind::Notice {
                message: message.to_string(),
                code: NoticeCode::default(),
            },
        }
    }

    async fn wait_written(log: &EventLog, target: u64) {
        let mut w = log.written();
        while *w.borrow() < target {
            w.changed().await.unwrap();
        }
    }

    #[tokio::test]
    async fn torn_tail_truncated_on_recover() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        fs::create_dir_all(&paths.dir).await.unwrap();
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&paths.events)
            .await
            .unwrap();
        let full = [ev(1, "a"), ev(2, "b"), ev(3, "c")];
        for e in full.iter().take(2) {
            let line = serde_json::to_vec(e).unwrap();
            f.write_all(&line).await.unwrap();
            f.write_all(b"\n").await.unwrap();
        }
        let partial = serde_json::to_vec(&full[2]).unwrap();
        f.write_all(&partial[..partial.len() / 2]).await.unwrap();
        drop(f);

        let log = EventLog::open(dir.path(), "build", 0, Some(3))
            .await
            .unwrap();
        let content = std::fs::read_to_string(&paths.events).unwrap();
        assert!(content.contains("\"cursor\":1"));
        assert!(content.contains("\"cursor\":2"));
        assert!(!content.contains("\"cursor\":3"));
        assert_eq!(*log.written.borrow(), 2);
    }

    #[tokio::test]
    async fn truncation_at_every_offset_preserves_prefix() {
        let full_lines: Vec<_> = (1..=4)
            .map(|i| serde_json::to_string(&ev(i, "x")).unwrap() + "\n")
            .collect();
        let full: String = full_lines.clone().into_iter().collect();
        for cut in 0..=full.len() {
            let dir = temp();
            let paths = Paths::new(dir.path());
            fs::create_dir_all(&paths.dir).await.unwrap();
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&paths.events)
                .await
                .unwrap();
            f.write_all(full.as_bytes()).await.unwrap();
            f.set_len(cut as u64).await.unwrap();
            drop(f);
            let _ = EventLog::open(dir.path(), "build", 0, Some(4))
                .await
                .unwrap();
            let recovered = std::fs::read_to_string(&paths.events).unwrap();
            let prefix = &full[..cut.min(full.len())];
            assert!(prefix.starts_with(&recovered));
        }
    }

    #[tokio::test]
    async fn other_format_resets_with_new_epoch() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        fs::create_dir_all(&paths.dir).await.unwrap();
        write_meta(
            &paths.meta,
            &Meta {
                format: FORMAT + 1,
                build: "old".into(),
                epoch: Some("aaaa".into()),
                seal: None,
            },
        )
        .unwrap();
        std::fs::write(
            &paths.events,
            serde_json::to_string(&ev(1, "a")).unwrap() + "\n",
        )
        .unwrap();
        let log = EventLog::open(dir.path(), "new", 0, Some(1)).await.unwrap();
        assert!(matches!(*log.state.borrow(), LogState::Building));
        assert_eq!(std::fs::read_to_string(&paths.events).unwrap(), "");
        let meta = read_meta(&paths.meta).unwrap().unwrap();
        assert_eq!(meta.format, FORMAT);
        assert_ne!(meta.epoch.unwrap(), "aaaa");
    }

    #[tokio::test]
    async fn shorter_journal_cuts_log_back() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        fs::create_dir_all(&paths.dir).await.unwrap();
        let snapshot = dummy_snapshot();
        write_meta(
            &paths.meta,
            &Meta {
                format: FORMAT,
                build: "b".into(),
                epoch: Some("aaaa".into()),
                seal: Some(Seal {
                    journal_len: 10,
                    last_seq: 2,
                    snapshot: Box::new(snapshot),
                }),
            },
        )
        .unwrap();
        std::fs::write(
            &paths.events,
            serde_json::to_string(&ev(1, "a")).unwrap() + "\n",
        )
        .unwrap();
        let log = EventLog::open(dir.path(), "b", 5, Some(2)).await.unwrap();
        assert!(matches!(*log.state.borrow(), LogState::Building));
        assert_eq!(std::fs::read_to_string(&paths.events).unwrap(), "");
        let meta = read_meta(&paths.meta).unwrap().unwrap();
        assert!(meta.seal.is_none());
        assert_ne!(meta.epoch.unwrap(), "aaaa");
    }

    /// A seal written for a first generation's exit after the whole two-generation journal was
    /// on disk: its length matches, its last seq does not. Neither the adoption's quick read nor
    /// the writer's recovery may take it as complete.
    #[tokio::test]
    async fn bad_seal_with_lower_last_seq_is_ignored_at_adopt() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        fs::create_dir_all(&paths.dir).await.unwrap();
        let journal: String = [
            r#"{"seq":1,"t":1,"kind":"spawned","data":{"pid":7,"argv":["claude"]}}"#,
            r#"{"seq":2,"t":2,"kind":"exited","data":{"code":0}}"#,
            r#"{"seq":3,"t":3,"kind":"spawned","data":{"pid":8,"argv":["claude"]}}"#,
        ]
        .map(|l| format!("{l}\n"))
        .concat();
        std::fs::write(dir.path().join("journal.ndjson"), &journal).unwrap();
        let len = journal.len() as u64;
        let seal = |last_seq| Meta {
            format: FORMAT,
            build: "b".into(),
            epoch: Some("aaaa".into()),
            seal: Some(Seal {
                journal_len: len,
                last_seq,
                snapshot: Box::new(dummy_snapshot()),
            }),
        };
        write_meta(&paths.meta, &seal(2)).unwrap();
        assert!(sealed_snapshot(dir.path(), len).await.is_none());
        let log = EventLog::open(dir.path(), "b", len, Some(3)).await.unwrap();
        assert!(matches!(*log.state.borrow(), LogState::Building));
        assert!(read_meta(&paths.meta).unwrap().unwrap().seal.is_none());
        drop(log);
        // The good seal still counts.
        write_meta(&paths.meta, &seal(3)).unwrap();
        assert!(sealed_snapshot(dir.path(), len).await.is_some());
    }

    #[tokio::test]
    async fn unsealed_log_under_another_build_keeps_records() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        fs::create_dir_all(&paths.dir).await.unwrap();
        write_meta(
            &paths.meta,
            &Meta {
                format: FORMAT,
                build: "old".into(),
                epoch: Some("eeee".into()),
                seal: None,
            },
        )
        .unwrap();
        std::fs::write(
            &paths.events,
            serde_json::to_string(&ev(1, "a")).unwrap() + "\n",
        )
        .unwrap();
        let log = EventLog::open(dir.path(), "new", 0, Some(1)).await.unwrap();
        assert!(matches!(*log.state.borrow(), LogState::Building));
        assert_eq!(
            std::fs::read_to_string(&paths.events).unwrap().trim_end(),
            serde_json::to_string(&ev(1, "a")).unwrap()
        );
        let meta = read_meta(&paths.meta).unwrap().unwrap();
        assert_eq!(meta.build, "new");
        assert_eq!(meta.epoch.as_deref(), Some("eeee"));
        assert_eq!(*log.written.borrow(), 1);
    }

    #[tokio::test]
    async fn unparseable_meta_resets() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        fs::create_dir_all(&paths.dir).await.unwrap();
        std::fs::write(&paths.meta, b"not json").unwrap();
        std::fs::write(
            &paths.events,
            serde_json::to_string(&ev(1, "a")).unwrap() + "\n",
        )
        .unwrap();
        let log = EventLog::open(dir.path(), "b", 0, Some(1)).await.unwrap();
        assert!(matches!(*log.state.borrow(), LogState::Building));
        assert_eq!(std::fs::read_to_string(&paths.events).unwrap(), "");
        let meta = read_meta(&paths.meta).unwrap().unwrap();
        assert_eq!(meta.format, FORMAT);
        assert!(meta.epoch.is_some());
    }

    #[tokio::test]
    async fn epoch_survives_reopen_and_changes_on_reset() {
        let dir = temp();
        let log = EventLog::open(dir.path(), "b", 0, Some(0)).await.unwrap();
        let first = log.view().epoch().borrow().clone();
        drop(log);
        let log = EventLog::open(dir.path(), "b", 0, Some(0)).await.unwrap();
        let reopened = log.view().epoch().borrow().clone();
        assert_eq!(first, reopened);
        log.reset().unwrap();
        let mut state = log.state();
        state.changed().await.unwrap();
        let after_reset = log.view().epoch().borrow().clone();
        assert_ne!(after_reset, reopened);
    }

    #[tokio::test]
    async fn truncate_back_when_journal_shorter() {
        let dir = temp();
        let log = EventLog::open(dir.path(), "b", 0, Some(2)).await.unwrap();
        log.append(
            vec![ev(event_cursor(1, 0), "a"), ev(event_cursor(3, 0), "b")],
            Vec::new(),
        )
        .unwrap();
        wait_written(&log, 2).await;
        drop(log);
        let reopened = EventLog::open(dir.path(), "b", 0, Some(2)).await.unwrap();
        let content = std::fs::read_to_string(Paths::new(dir.path()).events).unwrap();
        assert!(content.contains(&format!("{}", event_cursor(1, 0))));
        assert!(!content.contains(&format!("{}", event_cursor(3, 0))));
        assert_eq!(*reopened.written.borrow(), 1);
    }

    #[tokio::test]
    async fn page_back_honours_limits_and_bytes() {
        let dir = temp();
        let log = EventLog::open(dir.path(), "b", 0, Some(10)).await.unwrap();
        let events: Vec<_> = (1..=6)
            .map(|i| ev(event_cursor(i, 0), &format!("e{i}")))
            .collect();
        log.append(events.clone(), Vec::new()).unwrap();
        wait_written(&log, events.len() as u64).await;
        let (page, has_more) = log
            .page_back(None, 3, Some(200), |e| e.cursor >= event_cursor(2, 0))
            .await
            .unwrap();
        assert_eq!(page.len(), 3);
        assert!(has_more);
        let (page_bytes, has_more_bytes) = log
            .page_back(
                None,
                10,
                Some((page[0].cursor.to_string().len() as u64) + 5),
                |_| true,
            )
            .await
            .unwrap();
        assert!(!page_bytes.is_empty());
        assert!(has_more_bytes);
    }

    #[tokio::test]
    async fn stream_between_respects_bounds() {
        let dir = temp();
        let log = EventLog::open(dir.path(), "b", 0, Some(10)).await.unwrap();
        let events: Vec<_> = (1..=5)
            .map(|i| ev(event_cursor(i, 0), &format!("e{i}")))
            .collect();
        log.append(events.clone(), Vec::new()).unwrap();
        wait_written(&log, events.len() as u64).await;
        let mut rx = log.stream_between(Some(event_cursor(2, 0)), event_cursor(5, 0));
        let mut got = Vec::new();
        while let Some(item) = rx.recv().await {
            got.push(item.unwrap().cursor);
        }
        assert_eq!(got, vec![event_cursor(3, 0), event_cursor(4, 0)]);
    }

    fn records(path: &Path, scan: Scan) -> Vec<u64> {
        open_scan(path, scan)
            .unwrap()
            .map(|r| r.unwrap().0.cursor)
            .collect()
    }

    #[test]
    fn scans_read_every_record_in_both_directions_across_blocks() {
        let dir = temp();
        let path = Paths::new(dir.path()).events;
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut body = String::new();
        for i in 1..=3000u64 {
            body += &(serde_json::to_string(&ev(i, &"x".repeat(100))).unwrap() + "\n");
        }
        // Blank lines are skipped, and the file is several blocks long.
        body = body.replacen("\n", "\n\n", 5);
        std::fs::write(&path, &body).unwrap();
        assert!(body.len() > 4 * SCAN_BLOCK);

        let forward = records(&path, Scan::Forward { from: None });
        assert_eq!(forward, (1..=3000).collect::<Vec<_>>());
        let backward = records(&path, Scan::Backward { before: None });
        assert_eq!(backward, (1..=3000).rev().collect::<Vec<_>>());
        assert_eq!(
            records(&path, Scan::Backward { before: Some(10) }),
            (1..10).rev().collect::<Vec<_>>()
        );
        assert_eq!(
            records(&path, Scan::Forward { from: Some(2990) }),
            (2990..=3000).collect::<Vec<_>>()
        );
        assert!(records(&path, Scan::Forward { from: Some(3001) }).is_empty());
    }

    #[test]
    fn scans_skip_a_torn_last_line() {
        let dir = temp();
        let path = Paths::new(dir.path()).events;
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut body = String::new();
        for i in 1..=3u64 {
            body += &(serde_json::to_string(&ev(i, "ok")).unwrap() + "\n");
        }
        let torn = serde_json::to_string(&ev(4, "torn")).unwrap();
        body += &torn[..torn.len() / 2];
        std::fs::write(&path, &body).unwrap();
        assert_eq!(records(&path, Scan::Forward { from: None }), [1, 2, 3]);
        assert_eq!(records(&path, Scan::Backward { before: None }), [3, 2, 1]);
        assert!(records(
            &Paths::new(dir.path()).earlier,
            Scan::Backward { before: None }
        )
        .is_empty());
    }

    // ── scope index ─────────────────────────────────────────────────────────

    fn agent_ev(cursor: u64, agent: wasit_core::AgentEvent) -> SessionEvent {
        SessionEvent {
            cursor,
            t: 1,
            replayed: false,
            kind: SessionEventKind::Agent { event: agent },
        }
    }

    fn delta(text: &str) -> wasit_core::AgentEvent {
        wasit_core::AgentEvent::AssistantDelta {
            text: text.to_string(),
            message_id: None,
        }
    }

    fn sub_ev(cursor: u64, call_id: &str) -> SessionEvent {
        agent_ev(
            cursor,
            wasit_core::AgentEvent::Scoped {
                scope: wasit_core::Scope {
                    call_id: call_id.to_string(),
                    agent_id: None,
                },
                event: Box::new(delta(&format!("sub {call_id} {cursor} {}", "y".repeat(80)))),
            },
        )
    }

    fn main_ev(cursor: u64) -> SessionEvent {
        agent_ev(cursor, delta(&format!("main {cursor}")))
    }

    /// A mix of every kind of scope membership: main only, one subagent only, and both (the
    /// task events of a subagent belong to the session's transcript and to the subagent's).
    fn mixed(n: u64) -> Vec<SessionEvent> {
        (1..=n)
            .map(|c| match c % 7 {
                0 => main_ev(c),
                1 | 2 => sub_ev(c, "call-a"),
                3 | 4 => sub_ev(c, "call-b"),
                5 => agent_ev(
                    c,
                    wasit_core::AgentEvent::TaskStarted {
                        task_id: format!("t{c}"),
                        kind: "local_agent".into(),
                        call_id: Some("call-a".into()),
                        description: String::new(),
                        subagent_type: None,
                        background: false,
                        run_id: None,
                    },
                ),
                _ => ev(c, "notice"),
            })
            .collect()
    }

    fn write_log(path: &Path, events: &[SessionEvent]) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut body = Vec::new();
        for e in events {
            body.extend(serde_json::to_vec(e).unwrap());
            body.push(b'\n');
        }
        std::fs::write(path, body).unwrap();
    }

    async fn wait_index(view: &LogView, file: LogFile) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while !view.index_ready(file) {
            assert!(std::time::Instant::now() < deadline, "index never ready");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    async fn close(mut log: EventLog) {
        let writer = log.take_writer();
        drop(log);
        if let Some(w) = writer {
            w.await.unwrap();
        }
    }

    fn scopes() -> Vec<HistoryScope> {
        vec![
            HistoryScope::Main,
            HistoryScope::Subagent {
                call_id: "call-a".into(),
            },
            HistoryScope::Subagent {
                call_id: "call-b".into(),
            },
            HistoryScope::Subagent {
                call_id: "nobody".into(),
            },
        ]
    }

    /// Every page backward from the end, newest page first.
    async fn walk_back(
        view: &LogView,
        file: LogFile,
        scope: &HistoryScope,
        indexed: bool,
        limit: usize,
        max_bytes: u64,
    ) -> Vec<Vec<u64>> {
        let mut pages = Vec::new();
        let mut before = None;
        loop {
            let s = scope.clone();
            let (page, more) = view
                .page(
                    file,
                    indexed.then(|| scope_index::key_of(scope).unwrap()),
                    before,
                    limit,
                    max_bytes,
                    move |e| s.admits(&e).then_some(e.cursor),
                )
                .await
                .unwrap();
            if let Some(first) = page.first() {
                before = Some(*first);
            }
            let empty = page.is_empty();
            if !empty {
                pages.push(page);
            }
            if !more || empty && before.is_none() {
                return pages;
            }
        }
    }

    /// Every page forward from the start, oldest page first.
    async fn walk_forward(
        view: &LogView,
        file: LogFile,
        scope: &HistoryScope,
        indexed: bool,
        limit: usize,
    ) -> Vec<Vec<u64>> {
        let mut pages = Vec::new();
        let mut after = 0;
        loop {
            let s = scope.clone();
            let (page, more) = view
                .page_forward(
                    file,
                    indexed.then(|| scope_index::key_of(scope).unwrap()),
                    after,
                    None,
                    limit,
                    u64::MAX,
                    move |e| s.admits(&e).then_some(e.cursor),
                )
                .await
                .unwrap();
            if let Some(last) = page.last() {
                after = *last;
            }
            if !page.is_empty() {
                pages.push(page);
            }
            if !more {
                return pages;
            }
        }
    }

    fn filtered(events: &[SessionEvent], scope: &HistoryScope) -> Vec<u64> {
        events
            .iter()
            .filter(|e| scope.admits(e))
            .map(|e| e.cursor)
            .collect()
    }

    fn concat_back(pages: Vec<Vec<u64>>) -> Vec<u64> {
        pages.into_iter().rev().flatten().collect()
    }

    #[tokio::test]
    async fn main_pages_never_starve_with_many_subagent_events() {
        let dir = temp();
        let log = EventLog::open(dir.path(), "b", 0, None).await.unwrap();
        // 95% subagent events.
        let events: Vec<_> = (1..=2000u64)
            .map(|c| {
                if c % 20 == 0 {
                    main_ev(c)
                } else {
                    sub_ev(c, "call-a")
                }
            })
            .collect();
        log.append(events.clone(), Vec::new()).unwrap();
        wait_written(&log, events.len() as u64).await;
        let view = log.view();
        wait_index(&view, LogFile::Events).await;
        let pages = walk_back(&view, LogFile::Events, &HistoryScope::Main, true, 10, 4096).await;
        assert_eq!(pages.len(), 10);
        for page in &pages {
            assert_eq!(page.len(), 10, "a main page starved: {page:?}");
        }
        assert_eq!(concat_back(pages), filtered(&events, &HistoryScope::Main));
    }

    #[tokio::test]
    async fn index_rebuilt_from_existing_log_without_replay() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        let events = mixed(3000);
        write_log(&paths.events, &events);
        assert!(!paths.index().exists());
        let replayed = crate::stats::counters().journal_records_replayed;
        let log = EventLog::open(dir.path(), "b", 0, None).await.unwrap();
        let view = log.view();
        wait_index(&view, LogFile::Events).await;
        assert_eq!(
            crate::stats::counters().journal_records_replayed,
            replayed,
            "the index is built from the log, not by replaying the journal"
        );
        assert!(paths.index().join("events").join("main.idx").exists());
        for scope in scopes() {
            let pages = walk_back(&view, LogFile::Events, &scope, true, 50, u64::MAX).await;
            assert_eq!(concat_back(pages), filtered(&events, &scope), "{scope:?}");
        }
        // Records appended once the index is ready are indexed by the writer.
        let more = vec![main_ev(5000), sub_ev(5001, "call-b")];
        log.append(more.clone(), Vec::new()).unwrap();
        wait_written(&log, events.len() as u64 + 2).await;
        let all: Vec<_> = events.iter().chain(&more).cloned().collect();
        for scope in scopes() {
            let pages = walk_forward(&view, LogFile::Events, &scope, true, 64).await;
            assert_eq!(pages.concat(), filtered(&all, &scope), "{scope:?}");
        }
    }

    #[tokio::test]
    async fn index_recovers_after_torn_tail() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        let log = EventLog::open(dir.path(), "b", 0, None).await.unwrap();
        let events = mixed(200);
        log.append(events.clone(), Vec::new()).unwrap();
        wait_written(&log, events.len() as u64).await;
        wait_index(&log.view(), LogFile::Events).await;
        close(log).await;

        let main_idx = paths.index().join("events").join("main.idx");
        let sub_idx = paths.index().join("events").join(format!(
            "{}.idx",
            scope_index::key_of(&scopes()[1]).unwrap()
        ));
        let log_len = std::fs::metadata(&paths.events).unwrap().len();
        // A torn log record, a torn index entry, and a whole entry for bytes the log lacks.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&paths.events)
            .unwrap();
        let torn = serde_json::to_vec(&main_ev(999)).unwrap();
        std::io::Write::write_all(&mut f, &torn[..torn.len() / 2]).unwrap();
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&main_idx)
            .unwrap();
        let mut beyond = Vec::new();
        for word in [999u64, log_len, torn.len() as u64 + 1] {
            beyond.extend(word.to_le_bytes());
        }
        std::io::Write::write_all(&mut f, &beyond).unwrap();
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&sub_idx)
            .unwrap();
        std::io::Write::write_all(&mut f, &beyond[..13]).unwrap();
        drop(f);

        let log = EventLog::open(dir.path(), "b", 0, None).await.unwrap();
        let view = log.view();
        wait_index(&view, LogFile::Events).await;
        assert_eq!(std::fs::metadata(&paths.events).unwrap().len(), log_len);
        for idx in [&main_idx, &sub_idx] {
            assert_eq!(std::fs::metadata(idx).unwrap().len() % 24, 0);
        }
        for scope in scopes() {
            let pages = walk_back(&view, LogFile::Events, &scope, true, 9, u64::MAX).await;
            assert_eq!(concat_back(pages), filtered(&events, &scope), "{scope:?}");
        }
        // The recovered index keeps step with the writer.
        let more = vec![main_ev(1000), sub_ev(1001, "call-a")];
        log.append(more.clone(), Vec::new()).unwrap();
        wait_written(&log, events.len() as u64 + 2).await;
        let all: Vec<_> = events.iter().chain(&more).cloned().collect();
        for scope in scopes() {
            let pages = walk_forward(&view, LogFile::Events, &scope, true, 9).await;
            assert_eq!(pages.concat(), filtered(&all, &scope), "{scope:?}");
        }

        // An index whose tail names other bytes than the log holds is rebuilt from the log.
        close(log).await;
        let mut bytes = std::fs::read(&main_idx).unwrap();
        let n = bytes.len();
        bytes[n - 24..n - 16].copy_from_slice(&7u64.to_le_bytes());
        std::fs::write(&main_idx, bytes).unwrap();
        let log = EventLog::open(dir.path(), "b", 0, None).await.unwrap();
        let view = log.view();
        wait_index(&view, LogFile::Events).await;
        for scope in scopes() {
            let pages = walk_back(&view, LogFile::Events, &scope, true, 9, u64::MAX).await;
            assert_eq!(concat_back(pages), filtered(&all, &scope), "{scope:?}");
        }
    }

    #[tokio::test]
    async fn pages_identical_with_and_without_index() {
        let dir = temp();
        let log = EventLog::open(dir.path(), "b", 0, None).await.unwrap();
        let events = mixed(700);
        let earlier: Vec<_> = mixed(300)
            .into_iter()
            .map(|mut e| {
                if let SessionEventKind::Agent { event } = e.kind {
                    e.kind = SessionEventKind::Agent {
                        event: wasit_core::AgentEvent::History {
                            at_ms: None,
                            event: Box::new(event),
                        },
                    };
                }
                e
            })
            .collect();
        log.append(events.clone(), earlier.clone()).unwrap();
        wait_written(&log, (events.len() + earlier.len()) as u64).await;
        let view = log.view();
        wait_index(&view, LogFile::Events).await;
        wait_index(&view, LogFile::Earlier).await;
        for (file, all) in [(LogFile::Events, &events), (LogFile::Earlier, &earlier)] {
            for scope in scopes() {
                let with = walk_back(&view, file, &scope, true, 7, u64::MAX).await;
                let without = walk_back(&view, file, &scope, false, 7, u64::MAX).await;
                assert_eq!(with, without, "backward {file:?} {scope:?}");
                assert_eq!(concat_back(with), filtered(all, &scope));
                let with = walk_forward(&view, file, &scope, true, 7).await;
                let without = walk_forward(&view, file, &scope, false, 7).await;
                assert_eq!(with, without, "forward {file:?} {scope:?}");
                assert_eq!(with.concat(), filtered(all, &scope));
            }
        }
        // A reset empties the index with the log; the next records are indexed afresh.
        let mut epoch = view.epoch();
        epoch.borrow_and_update();
        log.reset().unwrap();
        epoch.changed().await.unwrap();
        let fresh = vec![main_ev(1), sub_ev(2, "call-a")];
        log.append(fresh.clone(), Vec::new()).unwrap();
        wait_written(&log, 2).await;
        assert!(view.index_ready(LogFile::Events));
        for scope in scopes() {
            let pages = walk_back(&view, LogFile::Events, &scope, true, 7, u64::MAX).await;
            assert_eq!(concat_back(pages), filtered(&fresh, &scope), "{scope:?}");
        }
    }

    #[tokio::test]
    async fn serve_old_way_while_index_builds() {
        let dir = temp();
        let paths = Paths::new(dir.path());
        let events: Vec<_> = (1..=400u64)
            .map(|c| {
                if c % 20 == 0 {
                    main_ev(c)
                } else {
                    sub_ev(c, "call-a")
                }
            })
            .collect();
        write_log(&paths.events, &events);
        let hold = paths.index().join("events").join("test-hold");
        std::fs::create_dir_all(hold.parent().unwrap()).unwrap();
        std::fs::write(&hold, b"").unwrap();
        let log = EventLog::open(dir.path(), "b", 0, None).await.unwrap();
        let view = log.view();
        assert!(!view.index_ready(LogFile::Events));
        let key = scope_index::key_of(&HistoryScope::Main);
        let page = |key: Option<String>| {
            view.page(LogFile::Events, key, None, 10, 4096, |e| {
                HistoryScope::Main.admits(&e).then_some(e.cursor)
            })
        };
        // Answered at once by scanning the log, budget counting the skipped subagent bytes.
        let (scanned, more) =
            tokio::time::timeout(std::time::Duration::from_secs(5), page(key.clone()))
                .await
                .expect("a page must not wait for the index")
                .unwrap();
        assert!(more);
        assert!(scanned.len() < 10, "{scanned:?}");
        assert_eq!(scanned, page(None).await.unwrap().0);
        assert!(!view.index_ready(LogFile::Events));

        std::fs::remove_file(&hold).unwrap();
        wait_index(&view, LogFile::Events).await;
        let (indexed, _) = page(key).await.unwrap();
        assert_eq!(indexed, (11..=20).map(|i| i * 20).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn lines_start_with_cursor_prefix() {
        let dir = temp();
        let log = EventLog::open(dir.path(), "b", 0, Some(1)).await.unwrap();
        log.append(vec![ev(5, "x")], Vec::new()).unwrap();
        wait_written(&log, 1).await;
        let contents = std::fs::read_to_string(Paths::new(dir.path()).events).unwrap();
        assert!(contents.trim_start().starts_with("{\"cursor\":"));
    }
}
