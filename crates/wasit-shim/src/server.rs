//! The shim process itself.
//!
//! Data flow: stdout/stderr reader tasks and the stdin writer append records to an in-memory
//! batch under one short `std::sync::Mutex` (seq assignment + encoding, no syscalls). A single
//! flusher task writes batches to `journal.ndjson` and publishes the durable end
//! (`Written {seq, offset}`) on a watch channel; it fsyncs on a slower timer and on demand.
//! A controller's `attach` is served by a pump that reads the **file** from the first record
//! with `seq >= from_seq` and then follows the watch channel — the file is the only source, so
//! there is no file→live seam at all: no gap, no duplicate. The controller never slows the
//! child: the pump lags behind the file instead, and a controller whose socket stays unwritable
//! for `write_timeout` (no byte accepted in that time) is disconnected (it re-attaches from its
//! last seq).

use std::ffi::OsString;
use std::io::{self, Write as _};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncSeekExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::ChildStdin;
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::task::JoinHandle;
// The journal writer's clock: tokio's, so its stall tests can run on paused time.
use tokio::time::{timeout, Instant as JInstant};

use wasit_diag::{Bytes, Code, ErrorInfo, Ident, Ms};

use crate::cli::{self, Config};
use crate::diag::{
    self, emit, ControllerEvent, JournalPhase, JournalStage, ReadyStage, ShimEvent, SignalBy,
    FSYNC_SLOW,
};
use crate::endpoint::{BoxRead, BoxWrite, Listener};
use crate::platform::{self, Signaler};
use crate::record::{now_ms, ExitInfo, Kind};
use crate::wire::{self, ClientFrame, ServerFrame, Sig, PROTOCOL};
use crate::{journal, probe, Error, JOURNAL_FILE};

const FSYNC_EVERY: Duration = Duration::from_millis(1000);
const OUT_QUEUE: usize = 1024;
const WRITE_QUEUE: usize = 256;
const MAX_WRITE_BATCH: usize = 256 * 1024;
/// Unflushed journal bytes above which stdout/stderr readers wait for the flusher.
const BACKLOG_MAX: usize = 64 * 1024 * 1024;
const TERM_GRACE: Duration = Duration::from_secs(5);
const SYNC_TIMEOUT: Duration = Duration::from_secs(10);
/// A journal writer step owed this long without finishing is reported (`shim.journal_stalled`).
const STALL_REPORT_AFTER: Duration = Duration::from_secs(5);

/// Process entry point of the shim. `args` are the shim's arguments **without** the program
/// name / host subcommand (see the crate docs for the command line). Returns the process exit
/// code. Must be called before the hosting process starts other threads that matter: on Unix
/// the shim re-executes the current executable with the same argv (`WASIT_SHIM_ROLE=guard`), so
/// the host must route that argv back into `run` without side effects.
pub fn run<I: IntoIterator<Item = OsString>>(args: I) -> i32 {
    let args: Vec<OsString> = args.into_iter().collect();
    let guard = platform::is_guard();
    let cfg = match cli::parse(args.iter().cloned()) {
        Ok(c) => c,
        // The guard's stdout and stderr are the child's pipes: its problem is journaled there.
        // (Unreachable: the shim parsed the same arguments before starting it.)
        Err(e) if guard => {
            eprintln!("wasit-shim guard: {e}");
            return 2;
        }
        Err(e) => {
            if let Some(dir) = cli::dir_hint(&args) {
                diag::start(dir);
            }
            not_ready(&e);
            diag::finish();
            return 2;
        }
    };
    if guard {
        return platform::run_guard(&cfg);
    }
    diag::start(cfg.dir.clone());
    let code = run_shim(cfg);
    diag::finish();
    code
}

fn run_shim(cfg: Config) -> i32 {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            not_ready(&Error::Spawn(format!("cannot start runtime: {e}")));
            return 1;
        }
    };
    rt.block_on(serve(cfg))
}

fn ready_line(v: serde_json::Value) {
    let mut out = io::stdout();
    let line = format!("{v}\n");
    if let Err(e) = out.write_all(line.as_bytes()).and_then(|_| out.flush()) {
        emit(ShimEvent::ReadyFailed {
            stage: ReadyStage::WriteLine,
            error: diag::io(&e),
        });
    }
    if let Err(e) = platform::detach_stdout() {
        emit(ShimEvent::ReadyFailed {
            stage: ReadyStage::DetachStdout,
            error: diag::io(&e),
        });
    }
}

/// Tells the launcher (readiness line) and the log why the shim cannot start. The reason is
/// the same text in both; it never holds a value from the command line.
fn not_ready(e: &Error) {
    emit(ShimEvent::NotReady {
        error: diag::ours(e),
    });
    diag::settle();
    ready_line(json!({ "ready": false, "error": e.to_string() }));
}

/// The journal's durable end: the file length after the last written batch, and the seq of
/// that batch's last record (0 when the journal has no records; seqs start at 1).
#[derive(Debug, Clone, Copy, Default)]
struct Written {
    seq: u64,
    offset: u64,
}

struct JState {
    next_seq: u64,
    pending: Vec<u8>,
    /// When `pending` last went from empty to non-empty: the batch's work is owed since then
    /// (the start of a stall's clock, see [`Activity`]).
    pending_since: Option<JInstant>,
    /// The `exited` record has been appended: no controller notes after it.
    ended: bool,
}

/// The journal's in-memory side, shared by the appenders and the [`Flusher`]: the pending
/// batch and seq counter, the flusher's wake-up, and the durable-end watermark. Kept apart from
/// [`Shared`] so a flusher can be built over it alone (and over any [`JournalFile`]).
struct Journal {
    state: Mutex<JState>,
    flush_notify: Notify,
    written: watch::Sender<Written>,
}

impl Journal {
    /// A journal whose file holds records up to `next_seq - 1` in its first `len` bytes.
    fn new(next_seq: u64, len: u64) -> Self {
        Journal {
            state: Mutex::new(JState {
                next_seq,
                pending: Vec::new(),
                pending_since: None,
                ended: false,
            }),
            flush_notify: Notify::new(),
            written: watch::Sender::new(Written {
                seq: next_seq.saturating_sub(1),
                offset: len,
            }),
        }
    }
}

struct Shared {
    cfg: Config,
    journal_path: PathBuf,
    journal: Arc<Journal>,
    stdin: tokio::sync::Mutex<Option<ChildStdin>>,
    signaler: Signaler,
    controller: Mutex<Option<(u64, oneshot::Sender<()>)>>,
    next_conn: AtomicU64,
    delivered: watch::Sender<u64>,
    shutdown: watch::Sender<bool>,
    /// Stops the accept loop (closing the endpoint) ahead of `shutdown`.
    stop_accepting: watch::Sender<bool>,
    fatal: watch::Sender<Option<String>>,
    shim_pid: u32,
    child_pid: u32,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Called by an appender before it adds to `pending`: stamps when the batch became owed.
fn mark_pending(j: &mut JState) {
    if j.pending.is_empty() {
        j.pending_since = Some(JInstant::now());
    }
}

impl Shared {
    /// Append one record. `data` is already-encoded JSON. Returns its seq.
    fn append(&self, kind: Kind, data: &str, partial: bool) -> u64 {
        let mut j = lock(&self.journal.state);
        let seq = j.next_seq;
        j.next_seq += 1;
        let t = now_ms();
        mark_pending(&mut j);
        let partial = if partial { r#","partial":true"# } else { "" };
        // Writing into a Vec cannot fail.
        let _infallible = writeln!(
            j.pending,
            r#"{{"seq":{seq},"t":{t},"kind":"{}","data":{data}{partial}}}"#,
            kind.as_str()
        );
        drop(j);
        self.journal.flush_notify.notify_one();
        seq
    }

    fn append_value(&self, kind: Kind, data: &serde_json::Value) -> u64 {
        self.append(kind, &data.to_string(), false)
    }

    fn note(&self, data: serde_json::Value) -> u64 {
        self.append_value(Kind::Note, &data)
    }

    /// Append the final `exited` record and refuse controller notes from now on.
    fn append_exited(&self, data: &serde_json::Value) -> u64 {
        lock(&self.journal.state).ended = true;
        self.append_value(Kind::Exited, data)
    }

    /// Journal a controller note unless the run has ended.
    fn controller_note(&self, data: &serde_json::Value) -> Result<u64, String> {
        let text = data.to_string();
        if text.len() > self.cfg.max_record {
            return Err(format!("note longer than {} bytes", self.cfg.max_record));
        }
        let mut j = lock(&self.journal.state);
        if j.ended {
            return Err("the child has exited".into());
        }
        let seq = j.next_seq;
        j.next_seq += 1;
        let t = now_ms();
        mark_pending(&mut j);
        // Writing into a Vec cannot fail.
        let _infallible = writeln!(
            j.pending,
            r#"{{"seq":{seq},"t":{t},"kind":"note","data":{text}}}"#
        );
        drop(j);
        self.journal.flush_notify.notify_one();
        Ok(seq)
    }

    fn emit_bytes(&self, kind: Kind, bytes: &[u8], partial: bool) {
        let text = String::from_utf8_lossy(bytes);
        let data = serde_json::Value::String(text.into_owned()).to_string();
        self.append(kind, &data, partial);
    }

    /// Wait while the unflushed batch is above the backlog limit (disk slower than the child).
    async fn wait_backlog(&self) {
        loop {
            let mut rx = self.journal.written.subscribe();
            let pending = lock(&self.journal.state).pending.len();
            if pending <= BACKLOG_MAX {
                return;
            }
            emit(ShimEvent::BacklogWait {
                bytes: Bytes(pending as u64),
            });
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    async fn write_line(&self, line: &str) -> Result<u64, String> {
        if line.contains('\n') {
            return Err("line must not contain a newline".into());
        }
        if line.len() > self.cfg.max_record {
            return Err(format!("line longer than {} bytes", self.cfg.max_record));
        }
        let mut guard = self.stdin.lock().await;
        let stdin = guard.as_mut().ok_or("stdin is closed")?;
        let mut buf = Vec::with_capacity(line.len() + 1);
        buf.extend_from_slice(line.as_bytes());
        buf.push(b'\n');
        // Journal first, still holding the stdin lock: the child may answer the moment the
        // bytes land, and its output must sort after the input that caused it (journal order
        // == write order). A failed write is recorded as a note right behind the `in` record.
        let data = serde_json::Value::String(line.to_owned()).to_string();
        let seq = self.append(Kind::In, &data, false);
        let written = async {
            stdin.write_all(&buf).await?;
            stdin.flush().await
        }
        .await;
        match written {
            Ok(()) => Ok(seq),
            Err(e) => {
                emit(ShimEvent::StdinFailed {
                    error: diag::io(&e),
                });
                let msg = format!("write to child stdin: {e}");
                self.note(json!({ "stdin_error": msg }));
                Err(msg)
            }
        }
    }

    async fn close_stdin(&self) -> Result<u64, String> {
        let mut guard = self.stdin.lock().await;
        match guard.take() {
            Some(s) => {
                drop(s);
                Ok(self.note(json!({ "stdin": "closed" })))
            }
            None => Err("stdin is already closed".into()),
        }
    }
}

/// The file operations the [`Flusher`] performs on the journal: production uses
/// `tokio::fs::File`; tests substitute files that stall or fail.
trait JournalFile: Send + 'static {
    fn write_all<'a>(
        &'a mut self,
        buf: &'a [u8],
    ) -> impl std::future::Future<Output = io::Result<()>> + Send + 'a;
    fn flush(&mut self) -> impl std::future::Future<Output = io::Result<()>> + Send + '_;
    fn sync_data(&mut self) -> impl std::future::Future<Output = io::Result<()>> + Send + '_;
    fn sync_all(&mut self) -> impl std::future::Future<Output = io::Result<()>> + Send + '_;
    /// The file's length as its own descriptor reports it (`fstat`, not a path lookup, so it is
    /// the file being written even on NFS/Lustre), or `None` when this file cannot tell (then
    /// foreign writes go undetected).
    fn stat_len(
        &mut self,
    ) -> impl std::future::Future<Output = io::Result<Option<u64>>> + Send + '_ {
        std::future::ready(Ok(None))
    }
}

impl JournalFile for tokio::fs::File {
    fn write_all<'a>(
        &'a mut self,
        buf: &'a [u8],
    ) -> impl std::future::Future<Output = io::Result<()>> + Send + 'a {
        AsyncWriteExt::write_all(self, buf)
    }
    fn flush(&mut self) -> impl std::future::Future<Output = io::Result<()>> + Send + '_ {
        AsyncWriteExt::flush(self)
    }
    fn sync_data(&mut self) -> impl std::future::Future<Output = io::Result<()>> + Send + '_ {
        tokio::fs::File::sync_data(self)
    }
    fn sync_all(&mut self) -> impl std::future::Future<Output = io::Result<()>> + Send + '_ {
        tokio::fs::File::sync_all(self)
    }
    async fn stat_len(&mut self) -> io::Result<Option<u64>> {
        Ok(Some(self.metadata().await?.len()))
    }
}

/// The journal's length differs from what this shim wrote to it: another writer touched it
/// (carried inside an `io::Error` so it travels the writer's error path, then reported as
/// `shim.journal_foreign_write` rather than an I/O failure).
#[derive(Debug)]
struct ForeignWrite {
    expected: u64,
    actual: u64,
}

impl std::fmt::Display for ForeignWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the journal was written by another process (length {} where this shim wrote {})",
            self.actual, self.expected
        )
    }
}

impl std::error::Error for ForeignWrite {}

/// What the journal writer is doing, published for its watchdog ([`watch_writer`]).
#[derive(Debug, Clone, Copy)]
struct Activity {
    /// Bumped on every change, so a watchdog that reported a stall sees the step move on even
    /// when the next step is the same phase.
    gen: u64,
    /// The step in progress; `None` while the writer waits for work.
    phase: Option<JournalPhase>,
    /// When the step's work became due: the batch's first append for a write, the tick or the
    /// request for a sync. A stall is measured from here, not from when the writer got to the
    /// step, so a writer kept busy by an earlier step still counts the wait.
    owed_since: JInstant,
}

struct Flusher<F: JournalFile> {
    journal: Arc<Journal>,
    file: F,
    offset: u64,
    spare: Vec<u8>,
    dirty: bool,
    activity: watch::Sender<Activity>,
    /// When the writer last finished a step (or was created): the due time of a batch whose
    /// appender did not stamp `pending_since`.
    progressed: JInstant,
}

impl<F: JournalFile> Flusher<F> {
    /// A flusher appending to `file`, which is `len` bytes long (the journal's durable end).
    fn new(journal: Arc<Journal>, file: F, len: u64) -> Self {
        let now = JInstant::now();
        Flusher {
            journal,
            file,
            offset: len,
            spare: Vec::new(),
            dirty: false,
            activity: watch::Sender::new(Activity {
                gen: 0,
                phase: None,
                owed_since: now,
            }),
            progressed: now,
        }
    }

    /// Publishes the step the writer enters (`Some`) or that it finished one (`None`).
    fn enter(&mut self, phase: Option<JournalPhase>, owed_since: JInstant) {
        if phase.is_none() {
            self.progressed = JInstant::now();
        }
        self.activity.send_modify(|a| {
            a.gen += 1;
            a.phase = phase;
            a.owed_since = owed_since;
        });
    }

    async fn write_out(&mut self) -> io::Result<()> {
        let (seq, owed) = {
            let mut j = lock(&self.journal.state);
            if j.pending.is_empty() {
                return Ok(());
            }
            std::mem::swap(&mut j.pending, &mut self.spare);
            let owed = j.pending_since.take().unwrap_or(self.progressed);
            // Every appended record is in the swapped batch, so its last seq is next_seq - 1.
            (j.next_seq - 1, owed)
        };
        self.enter(Some(JournalPhase::Write), owed);
        let r = self.write_batch(owed).await;
        self.enter(None, owed);
        r?;
        self.offset += self.spare.len() as u64;
        self.spare.clear();
        self.dirty = true;
        self.journal.written.send_replace(Written {
            seq,
            offset: self.offset,
        });
        Ok(())
    }

    async fn write_batch(&mut self, owed: JInstant) -> io::Result<()> {
        // The shim is the journal's only writer; a length other than its own offset means
        // another process wrote to it. Checked before the batch (nothing of ours lands after a
        // foreign record) and after it (a write racing ours).
        self.check_len(self.offset).await?;
        self.file.write_all(&self.spare).await?;
        self.enter(Some(JournalPhase::Flush), owed);
        // tokio::fs::File completes writes in the background; flush waits for them.
        self.file.flush().await?;
        self.check_len(self.offset + self.spare.len() as u64).await
    }

    async fn check_len(&mut self, expected: u64) -> io::Result<()> {
        match self.file.stat_len().await? {
            Some(actual) if actual != expected => {
                Err(io::Error::other(ForeignWrite { expected, actual }))
            }
            _ => Ok(()),
        }
    }

    /// `sync_data` of what was written, due since `owed`.
    async fn sync_data(&mut self, owed: JInstant) -> io::Result<()> {
        self.enter(Some(JournalPhase::Sync), owed);
        let r = timed(self.file.sync_data()).await;
        self.enter(None, owed);
        r
    }

    async fn sync(&mut self) -> io::Result<()> {
        let owed = JInstant::now();
        self.write_out().await?;
        if self.dirty {
            self.enter(Some(JournalPhase::Sync), owed);
            let r = timed(self.file.sync_all()).await;
            self.enter(None, owed);
            r?;
            self.dirty = false;
        }
        Ok(())
    }

    /// Runs until the sync channel closes (`None`) or a write or sync fails: then returns the
    /// text for `Shared::fatal`, which the caller publishes.
    ///
    /// The periodic tick is created here, not when the future first runs, so the first one is
    /// due from the moment the writer was set up.
    fn run(
        mut self,
        mut sync_rx: mpsc::Receiver<oneshot::Sender<io::Result<()>>>,
    ) -> impl std::future::Future<Output = Option<String>> + Send + 'static {
        let mut tick = tokio::time::interval(FSYNC_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        async move {
            loop {
                let journal = self.journal.clone();
                let failed: Option<Failure> = tokio::select! {
                    _ = journal.flush_notify.notified() => {
                        self.write_out().await.err().map(|e| failure(JournalStage::Write, &e))
                    }
                    due = tick.tick() => {
                        // The periodic durability point covers everything appended so far.
                        match self.write_out().await {
                            Err(e) => Some(failure(JournalStage::Write, &e)),
                            Ok(()) if self.dirty => {
                                self.dirty = false;
                                self.sync_data(due)
                                    .await
                                    .err()
                                    .map(|e| failure(JournalStage::Sync, &e))
                            }
                            Ok(()) => None,
                        }
                    }
                    req = sync_rx.recv() => match req {
                        Some(tx) => {
                            let r = self.sync().await;
                            let failed = r.as_ref().err().map(|e| failure(JournalStage::Sync, e));
                            // The requester may have timed out; the result is also reported below.
                            let _ignored = tx.send(r);
                            failed
                        }
                        None => {
                            if let Err(e) = self.sync().await {
                                emit(ShimEvent::JournalFailed {
                                    stage: JournalStage::FinalSync,
                                    error: Some(diag::io(&e)),
                                });
                            }
                            return None;
                        }
                    },
                };
                if let Some((stage, error, text, foreign)) = failed {
                    emit(match foreign {
                        Some((expected, actual)) => ShimEvent::JournalForeignWrite {
                            expected: Bytes(expected),
                            actual: Bytes(actual),
                        },
                        None => ShimEvent::JournalFailed {
                            stage,
                            error: Some(error),
                        },
                    });
                    return Some(format!("journal write failed: {text}"));
                }
            }
        }
    }
}

/// Settings of [`spawn_journal_writer`].
#[derive(Debug, Clone, Copy)]
struct WriterCfg {
    /// A step owed this long without finishing is reported as a stall.
    stall_report_after: Duration,
}

impl Default for WriterCfg {
    fn default() -> Self {
        WriterCfg {
            stall_report_after: STALL_REPORT_AFTER,
        }
    }
}

/// The running journal writer.
struct WriterHandle {
    /// Aborts the flusher task alone; its watchdog then reports it gone and sets fatal.
    // Read by the tests (to simulate a crash); production lets the writer run to the end.
    #[cfg_attr(not(test), allow(dead_code))]
    abort: tokio::task::AbortHandle,
}

/// Starts the journal writer: a [`Flusher`] over `file` (`len` bytes long) and its watchdog.
///
/// The watchdog reports, never decides: a step owed for `cfg.stall_report_after` gives one
/// `shim.journal_stalled` (and `shim.journal_recovered` once it finishes), and no amount of
/// waiting sets `fatal`, because a slow disk still holds every record. Only the flusher task
/// ending does: with its own failure text when it returned one, or as `flusher_gone` when it
/// panicked or was cancelled (a clean end, after the sync channel closed, sets nothing).
/// `diag` receives the watchdog's records (production: [`diag::emit`]).
fn spawn_journal_writer<F: JournalFile>(
    journal: Arc<Journal>,
    file: F,
    len: u64,
    sync_rx: mpsc::Receiver<oneshot::Sender<io::Result<()>>>,
    fatal: watch::Sender<Option<String>>,
    diag: fn(ShimEvent),
    cfg: WriterCfg,
) -> WriterHandle {
    let flusher = Flusher::new(journal.clone(), file, len);
    let activity = flusher.activity.subscribe();
    let task = tokio::spawn(flusher.run(sync_rx));
    let abort = task.abort_handle();
    tokio::spawn(watch_writer(journal, activity, task, fatal, diag, cfg));
    WriterHandle { abort }
}

/// The watchdog of [`spawn_journal_writer`]. Armed only while the writer is in a step; wakes
/// on each step change, on the stall deadline, and on the flusher task's end.
async fn watch_writer(
    journal: Arc<Journal>,
    mut activity: watch::Receiver<Activity>,
    mut task: JoinHandle<Option<String>>,
    fatal: watch::Sender<Option<String>>,
    diag: fn(ShimEvent),
    cfg: WriterCfg,
) {
    // The step reported stalled: (its generation, when it became due).
    let mut stalled: Option<(u64, JInstant)> = None;
    loop {
        let a = *activity.borrow_and_update();
        if let Some((gen, owed)) = stalled {
            if gen != a.gen {
                diag(ShimEvent::JournalRecovered {
                    after_ms: Ms::of(owed.elapsed()),
                });
                stalled = None;
            }
        }
        let deadline = match (a.phase, stalled) {
            (Some(phase), None) => {
                let d = a.owed_since + cfg.stall_report_after;
                // Checked before sleeping: the step may be overdue the moment it is seen.
                if JInstant::now() >= d {
                    diag(stall_report(&journal, phase, a.owed_since));
                    stalled = Some((a.gen, a.owed_since));
                    None
                } else {
                    Some(d)
                }
            }
            _ => None,
        };
        tokio::select! {
            r = &mut task => {
                writer_ended(r, &fatal, diag);
                return;
            }
            changed = activity.changed() => {
                if changed.is_err() {
                    // The flusher is gone with its sender; its end is what is left to see.
                    writer_ended((&mut task).await, &fatal, diag);
                    return;
                }
            }
            _ = sleep_until_opt(deadline) => {}
        }
    }
}

async fn sleep_until_opt(deadline: Option<JInstant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d).await,
        None => std::future::pending().await,
    }
}

/// Publishes how the flusher task ended (see [`spawn_journal_writer`]).
fn writer_ended(
    r: Result<Option<String>, tokio::task::JoinError>,
    fatal: &watch::Sender<Option<String>>,
    diag: fn(ShimEvent),
) {
    match r {
        Ok(None) => {}
        // `run` has recorded the failure itself.
        Ok(Some(text)) => {
            fatal.send_replace(Some(text));
        }
        Err(e) => {
            diag(ShimEvent::JournalFailed {
                stage: JournalStage::FlusherGone,
                error: Some(diag::join(&e)),
            });
            fatal.send_replace(Some(format!("journal writer ended: {e}")));
        }
    }
}

fn stall_report(journal: &Journal, phase: JournalPhase, owed_since: JInstant) -> ShimEvent {
    let (pending_bytes, last_seq) = {
        let j = lock(&journal.state);
        (j.pending.len() as u64, j.next_seq.saturating_sub(1))
    };
    let written_seq = journal.written.borrow().seq;
    let (thread_comms, thread_states, thread_syscalls) = match threads() {
        Some((c, s, y)) => (Some(c), Some(s), Some(y)),
        None => (None, None, None),
    };
    ShimEvent::JournalStalled {
        phase,
        since_ms: Ms::of(owed_since.elapsed()),
        pending_bytes: Bytes(pending_bytes),
        pending_records: last_seq.saturating_sub(written_seq),
        written_seq,
        thread_comms,
        thread_states,
        thread_syscalls,
    }
}

/// The shim's threads (name, state, syscall number), index-aligned.
type Threads = (Vec<Ident>, Vec<Code>, Vec<Code>);

/// Reads `/proc/self/task` on a plain thread, so the read never runs on (or waits behind) the
/// runtime's own blocking pool, which a stalled journal file operation may be occupying. Waits
/// for it: procfs answers from memory, and the report is made once per stall.
#[cfg(target_os = "linux")]
fn threads() -> Option<Threads> {
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .name("wasit-stall-probe".into())
            .spawn_scoped(s, read_threads)
            .ok()?
            .join()
            .ok()
            .flatten()
    })
}

#[cfg(not(target_os = "linux"))]
fn threads() -> Option<Threads> {
    None
}

#[cfg(target_os = "linux")]
fn read_threads() -> Option<Threads> {
    let mut out: Threads = (Vec::new(), Vec::new(), Vec::new());
    for entry in std::fs::read_dir("/proc/self/task").ok()?.flatten() {
        let dir = entry.path();
        let read = |name: &str| std::fs::read_to_string(dir.join(name)).unwrap_or_default();
        let comm = read("comm");
        let stat = read("stat");
        // `stat` is `pid (comm) S ...`: the state follows the last `)`, as comm may hold one.
        let state = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().next())
            .unwrap_or("?")
            .to_owned();
        // `syscall` is the number and its arguments, or `running` / `-1 ...`.
        let syscall = read("syscall");
        let syscall = syscall.split_whitespace().next().unwrap_or("?");
        out.0.push(Ident::new(comm.trim_end()));
        out.1.push(Code::new(&state));
        out.2.push(Code::new(syscall));
    }
    Some(out)
}

/// A journal failure: what the record carries, the text for `Shared::fatal`, and the
/// (expected, actual) lengths when the failure is a foreign write ([`ForeignWrite`]).
type Failure = (JournalStage, ErrorInfo, String, Option<(u64, u64)>);

/// The [`Failure`] for `e` in `stage`.
fn failure(stage: JournalStage, e: &io::Error) -> Failure {
    let foreign = e
        .get_ref()
        .and_then(|i| i.downcast_ref::<ForeignWrite>())
        .map(|f| (f.expected, f.actual));
    (stage, diag::io(e), e.to_string(), foreign)
}

/// Awaits an fsync and reports it when it took longer than [`FSYNC_SLOW`].
async fn timed(sync: impl std::future::Future<Output = io::Result<()>>) -> io::Result<()> {
    let began = Instant::now();
    let r = sync.await;
    let took = began.elapsed();
    if took > FSYNC_SLOW {
        emit(ShimEvent::FsyncSlow { ms: Ms::of(took) });
    }
    r
}

/// Largest cut <= max that does not split a UTF-8 sequence (when the prefix is valid UTF-8).
fn cut_point(b: &[u8], max: usize) -> usize {
    match std::str::from_utf8(&b[..max]) {
        Ok(_) => max,
        Err(e) if e.error_len().is_none() && e.valid_up_to() > 0 => e.valid_up_to(),
        Err(_) => max,
    }
}

fn emit_line(shared: &Shared, kind: Kind, mut bytes: &[u8]) {
    let max = shared.cfg.max_record;
    while bytes.len() > max {
        let cut = cut_point(bytes, max);
        shared.emit_bytes(kind, &bytes[..cut], true);
        bytes = &bytes[cut..];
    }
    shared.emit_bytes(kind, bytes, false);
}

async fn read_stream<R: AsyncRead + Unpin>(
    shared: Arc<Shared>,
    r: R,
    kind: Kind,
) -> io::Result<()> {
    let max = shared.cfg.max_record;
    let mut reader = BufReader::with_capacity(64 * 1024, r);
    let mut line: Vec<u8> = Vec::new();
    loop {
        let buf = reader.fill_buf().await?;
        if buf.is_empty() {
            if !line.is_empty() {
                emit_line(&shared, kind, &line);
            }
            return Ok(());
        }
        let mut consumed = 0;
        while let Some(i) = buf[consumed..].iter().position(|&b| b == b'\n') {
            let piece = &buf[consumed..consumed + i];
            consumed += i + 1;
            if line.is_empty() {
                let piece = piece.strip_suffix(b"\r").unwrap_or(piece);
                emit_line(&shared, kind, piece);
            } else {
                line.extend_from_slice(piece);
                if line.last() == Some(&b'\r') {
                    line.pop();
                }
                emit_line(&shared, kind, &line);
                line.clear();
            }
        }
        line.extend_from_slice(&buf[consumed..]);
        let n = buf.len();
        reader.consume(n);
        while line.len() > max {
            let cut = cut_point(&line, max);
            shared.emit_bytes(kind, &line[..cut], true);
            line.drain(..cut);
        }
        shared.wait_backlog().await;
    }
}

struct Out {
    frame: String,
    seq: Option<u64>,
}

impl Out {
    fn frame(f: &ServerFrame) -> Self {
        Out {
            frame: wire::encode(f),
            seq: None,
        }
    }
}

fn ack(id: u64, seq: Option<u64>) -> Out {
    Out::frame(&ServerFrame::Ack { id, ok: true, seq })
}

fn err(id: Option<u64>, message: impl Into<String>) -> Out {
    Out::frame(&ServerFrame::Error {
        id,
        message: message.into(),
    })
}

enum WReq {
    Write { id: u64, line: String },
    Close { id: u64 },
    Note { id: u64, data: serde_json::Value },
}

async fn write_worker(
    shared: Arc<Shared>,
    mut rx: mpsc::Receiver<WReq>,
    acks: mpsc::Sender<Reply>,
) {
    while let Some(req) = rx.recv().await {
        let (id, r) = match req {
            WReq::Write { id, line } => (id, shared.write_line(&line).await),
            WReq::Close { id } => (id, shared.close_stdin().await),
            WReq::Note { id, data } => (id, shared.controller_note(&data)),
        };
        // The controller may be gone; the write itself already happened and is journaled.
        let _ignored = acks.send(Reply::journaled(id, r)).await;
    }
}

/// A reply to a controller request, in the order the requests were handled.
enum Reply {
    /// Sent as soon as the replies before it are.
    Now(Out),
    /// The ack of request `id`, whose record is `seq`: sent once the journal's written
    /// watermark covers `seq`, so an ack means the record is in the file (not yet fsynced).
    Written { id: u64, seq: u64 },
}

impl Reply {
    fn journaled(id: u64, r: Result<u64, String>) -> Self {
        match r {
            Ok(seq) => Reply::Written { id, seq },
            Err(m) => Reply::Now(err(Some(id), m)),
        }
    }
}

/// Sends a connection's replies in order, holding each ack until its record is written. Only
/// the acks wait: what a request does (the stdin write, the signal) has already happened. When
/// the journal fails, a held ack becomes an error for its request.
async fn ack_worker(shared: Arc<Shared>, mut rx: mpsc::Receiver<Reply>, out: mpsc::Sender<Out>) {
    let mut written = shared.journal.written.subscribe();
    let mut fatal = shared.fatal.subscribe();
    while let Some(r) = rx.recv().await {
        let frame = match r {
            Reply::Now(o) => o,
            Reply::Written { id, seq } => {
                match await_written(&mut written, &mut fatal, seq).await {
                    Ok(()) => ack(id, Some(seq)),
                    Err(why) => err(Some(id), why),
                }
            }
        };
        if out.send(frame).await.is_err() {
            return;
        }
    }
}

/// Waits until the written watermark covers `seq`; an error once the journal has failed.
async fn await_written(
    written: &mut watch::Receiver<Written>,
    fatal: &mut watch::Receiver<Option<String>>,
    seq: u64,
) -> Result<(), String> {
    loop {
        if written.borrow_and_update().seq >= seq {
            return Ok(());
        }
        if let Some(f) = fatal.borrow_and_update().as_ref() {
            return Err(format!("record {seq} not journaled: {f}"));
        }
        // Both senders live in `Shared`, which the caller holds: neither closes.
        tokio::select! {
            _ = written.changed() => {}
            _ = fatal.changed() => {}
        }
    }
}

/// Stream records with `seq >= from_seq` from the journal file, following its durable end.
async fn pump(shared: Arc<Shared>, from_seq: u64, out: mpsc::Sender<Out>) {
    if let Err(e) = pump_inner(&shared, from_seq, &out).await {
        // Controller may already be gone.
        let _ignored = out.send(err(None, format!("attach failed: {e}"))).await;
    }
}

async fn pump_inner(shared: &Shared, from_seq: u64, out: &mpsc::Sender<Out>) -> io::Result<()> {
    let mut wrx = shared.journal.written.subscribe();
    let w0 = *wrx.borrow_and_update();
    let path = shared.journal_path.clone();
    let start = {
        let path = path.clone();
        tokio::task::spawn_blocking(move || journal::seek_to_seq(&path, from_seq, w0.offset))
            .await
            .map_err(io::Error::other)??
    };
    let mut file = tokio::fs::File::open(&path).await?;
    file.seek(io::SeekFrom::Start(start)).await?;
    let mut rd = BufReader::with_capacity(64 * 1024, file);
    let mut off = start;
    let mut line = Vec::new();
    loop {
        let limit = wrx.borrow_and_update().offset;
        while off < limit {
            line.clear();
            let n = rd.read_until(b'\n', &mut line).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "journal shorter than its durable end",
                ));
            }
            off += n as u64;
            if line.last() == Some(&b'\n') {
                line.pop();
            }
            let seq = journal::parse_seq(&line)?;
            if seq < from_seq {
                continue;
            }
            let mut frame = String::with_capacity(line.len() + 32);
            frame.push_str(r#"{"type":"record","record":"#);
            frame.push_str(&String::from_utf8_lossy(&line));
            frame.push_str("}\n");
            if out
                .send(Out {
                    frame,
                    seq: Some(seq),
                })
                .await
                .is_err()
            {
                return Ok(());
            }
        }
        if wrx.changed().await.is_err() {
            return Ok(());
        }
    }
}

/// Why a batch did not reach the controller in full.
enum WriteFailure {
    /// The socket failed, or accepted zero bytes (`WriteZero`).
    Io(io::Error),
    /// The peer accepted no byte for the whole write timeout.
    NoProgress,
}

/// Writes `batch` to the controller. `accepted` is called with the running count of bytes the
/// peer has accepted, after each write that accepted any.
///
/// The timeout bounds each `write` call, and a call that accepts any bytes is progress: the next
/// call gets a fresh timeout. So the limit is "no progress for `wt`", not "the whole batch within
/// `wt`": a slow consumer that keeps reading is never cut mid-frame, while a stalled one is
/// caught after `wt` of silence. A stall mid-frame leaves a torn last line at the peer; that
/// cannot be avoided once bytes are accepted, and the connection is dead either way. A stall at
/// a frame boundary closes the stream cleanly on that boundary.
async fn write_progressing(
    wr: &mut (impl AsyncWrite + Unpin),
    batch: &[u8],
    wt: Duration,
    mut accepted: impl FnMut(usize),
) -> Result<(), WriteFailure> {
    let mut off = 0;
    while off < batch.len() {
        match timeout(wt, wr.write(&batch[off..])).await {
            Ok(Ok(0)) => return Err(WriteFailure::Io(io::ErrorKind::WriteZero.into())),
            Ok(Ok(n)) => {
                off += n;
                accepted(off);
            }
            Ok(Err(e)) => return Err(WriteFailure::Io(e)),
            Err(_) => return Err(WriteFailure::NoProgress),
        }
    }
    Ok(())
}

/// Publishes the seq of the last whole frame within the first `accepted` bytes of a batch. The
/// delivery watermark (which the linger waits on) moves with the peer's progress, not with whole
/// batches: a slow consumer's batch can take many timeouts to drain.
fn mark_delivered(delivered: &watch::Sender<u64>, ends: &[(usize, Option<u64>)], accepted: usize) {
    let max_seq = ends
        .iter()
        .take_while(|(end, _)| *end <= accepted)
        .filter_map(|(_, seq)| *seq)
        .max();
    if let Some(s) = max_seq {
        delivered.send_if_modified(|d| {
            let newer = s > *d;
            if newer {
                *d = s;
            }
            newer
        });
    }
}

/// Appends one frame to a batch, recording where it ends and the seq it carries.
fn push_frame(batch: &mut Vec<u8>, ends: &mut Vec<(usize, Option<u64>)>, o: &Out) {
    batch.extend_from_slice(o.frame.as_bytes());
    ends.push((batch.len(), o.seq));
}

async fn write_loop(
    shared: Arc<Shared>,
    mut wr: BoxWrite,
    mut rx: mpsc::Receiver<Out>,
    mut replaced: oneshot::Receiver<()>,
) {
    let wt = shared.cfg.write_timeout;
    let mut shut = shared.shutdown.subscribe();
    let mut replaced_live = true;
    let mut batch: Vec<u8> = Vec::new();
    // Each frame of `batch` as (end offset, seq): delivery is counted per whole frame.
    let mut ends: Vec<(usize, Option<u64>)> = Vec::new();
    loop {
        tokio::select! {
            biased;
            r = &mut replaced, if replaced_live => {
                replaced_live = false;
                if r.is_ok() {
                    let f = wire::encode(&ServerFrame::Replaced);
                    // Best effort: the old controller may be stalled or gone.
                    let _ignored = timeout(wt, wr.write_all(f.as_bytes())).await;
                    break;
                }
            }
            _ = shut.changed() => break,
            o = rx.recv() => {
                let Some(first) = o else { break };
                batch.clear();
                ends.clear();
                push_frame(&mut batch, &mut ends, &first);
                while batch.len() < MAX_WRITE_BATCH {
                    match rx.try_recv() {
                        Ok(o) => push_frame(&mut batch, &mut ends, &o),
                        Err(_) => break,
                    }
                }
                // Only whole frames the peer accepted count as delivered, so a torn tail is
                // re-sent by the re-attach that follows it.
                let result = write_progressing(&mut wr, &batch, wt, |accepted| {
                    mark_delivered(&shared.delivered, &ends, accepted)
                })
                .await;
                match result {
                    Ok(()) => {}
                    Err(WriteFailure::Io(e)) => {
                        emit(ShimEvent::Controller {
                            event: ControllerEvent::WriteFailed,
                            from_seq: None,
                            write_timeout_ms: None,
                            error: Some(diag::io(&e)),
                        });
                        break;
                    }
                    Err(WriteFailure::NoProgress) => {
                        emit(ShimEvent::Controller {
                            event: ControllerEvent::NoProgress,
                            from_seq: None,
                            write_timeout_ms: Some(Ms::of(wt)),
                            error: None,
                        });
                        break;
                    }
                }
            }
        }
    }
    // Peer may already be gone.
    let _ignored = timeout(wt, wr.shutdown()).await;
}

async fn connection(shared: Arc<Shared>, rd: BoxRead, wr: BoxWrite) {
    let id = shared.next_conn.fetch_add(1, Ordering::Relaxed);
    let (rep_tx, rep_rx) = oneshot::channel();
    let old = lock(&shared.controller).replace((id, rep_tx));
    if let Some((_, old_tx)) = old {
        controller_event(ControllerEvent::Replaced, None);
        // The old connection may have ended on its own already.
        let _ignored = old_tx.send(());
    }
    let (out_tx, out_rx) = mpsc::channel::<Out>(OUT_QUEUE);
    let mut writer = tokio::spawn(write_loop(shared.clone(), wr, out_rx, rep_rx));
    let hello = Out::frame(&ServerFrame::Hello {
        proto: PROTOCOL,
        shim_pid: shared.shim_pid,
        child_pid: shared.child_pid,
    });
    if out_tx.send(hello).await.is_err() {
        return;
    }
    let (ack_tx, ack_rx) = mpsc::channel::<Reply>(WRITE_QUEUE);
    tokio::spawn(ack_worker(shared.clone(), ack_rx, out_tx.clone()));
    let (wq_tx, wq_rx) = mpsc::channel::<WReq>(WRITE_QUEUE);
    tokio::spawn(write_worker(shared.clone(), wq_rx, ack_tx.clone()));
    let mut pump_task: Option<JoinHandle<()>> = None;
    let mut rd = BufReader::new(rd);
    let mut buf = Vec::new();
    let mut shut = shared.shutdown.subscribe();
    let max_frame = shared.cfg.max_record * 6 + 4096;
    loop {
        let r = tokio::select! {
            _ = &mut writer => break,
            _ = shut.changed() => break,
            r = wire::read_frame(&mut rd, &mut buf, max_frame) => r,
        };
        match r {
            Ok(true) => {}
            Ok(false) => break,
            Err(e) => {
                // Connection is going away anyway.
                let _ignored = out_tx.send(err(None, format!("bad frame: {e}"))).await;
                break;
            }
        }
        let frame = match serde_json::from_slice::<ClientFrame>(&buf) {
            Ok(f) => f,
            Err(e) => {
                if out_tx
                    .send(err(None, format!("bad frame: {e}")))
                    .await
                    .is_err()
                {
                    break;
                }
                continue;
            }
        };
        let sent = match frame {
            ClientFrame::Attach { id, from_seq } => {
                controller_event(ControllerEvent::Attached, Some(from_seq));
                if let Some(p) = pump_task.take() {
                    p.abort();
                }
                let ok = match id {
                    Some(id) => out_tx.send(ack(id, None)).await.is_ok(),
                    None => true,
                };
                pump_task = Some(tokio::spawn(pump(
                    shared.clone(),
                    from_seq.max(1),
                    out_tx.clone(),
                )));
                ok
            }
            ClientFrame::Write { id, line } => wq_tx.send(WReq::Write { id, line }).await.is_ok(),
            ClientFrame::CloseStdin { id } => wq_tx.send(WReq::Close { id }).await.is_ok(),
            ClientFrame::Note { id, data } => wq_tx.send(WReq::Note { id, data }).await.is_ok(),
            ClientFrame::Signal { id, sig } => {
                let delivered = shared.signaler.signal(sig);
                emit(ShimEvent::Signal {
                    sig: Code::st(sig.as_str()),
                    by: SignalBy::Controller,
                    error: delivered.as_ref().err().map(diag::io),
                });
                let r = delivered
                    .map(|()| shared.note(json!({ "signal": sig.as_str(), "by": "controller" })))
                    .map_err(|e| format!("signal {}: {e}", sig.as_str()));
                ack_tx.send(Reply::journaled(id, r)).await.is_ok()
            }
        };
        if !sent {
            break;
        }
    }
    if let Some(p) = pump_task {
        p.abort();
    }
    let mut slot = lock(&shared.controller);
    if matches!(&*slot, Some((cid, _)) if *cid == id) {
        *slot = None;
    }
    drop(slot);
    controller_event(ControllerEvent::Disconnected, None);
}

fn controller_event(event: ControllerEvent, from_seq: Option<u64>) {
    emit(ShimEvent::Controller {
        event,
        from_seq,
        write_timeout_ms: None,
        error: None,
    });
}

async fn accept_loop(shared: Arc<Shared>, mut listener: Listener) {
    let mut shut = shared.stop_accepting.subscribe();
    let mut backoff = Duration::from_millis(10);
    loop {
        tokio::select! {
            r = listener.accept() => match r {
                Ok((rd, wr)) => {
                    backoff = Duration::from_millis(10);
                    tokio::spawn(connection(shared.clone(), rd, wr));
                }
                Err(e) => {
                    emit(ShimEvent::AcceptFailed { error: diag::io(&e) });
                    // Backoff schedule on a failing accept.
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                }
            },
            _ = shut.changed() => break,
        }
    }
    if let Err(e) = listener.remove() {
        emit(ShimEvent::EndpointRemoveFailed {
            error: diag::io(&e),
        });
    }
}

#[cfg(unix)]
async fn termination_requested() -> (Sig, &'static str) {
    use tokio::signal::unix::{signal, SignalKind};
    let (mut term, mut int) = match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(t), Ok(i)) => (t, i),
        (t, i) => {
            for (name, failed) in [("sigterm", t.err()), ("sigint", i.err())] {
                if let Some(e) = failed {
                    emit(ShimEvent::SignalHandlerFailed {
                        signal: Code::st(name),
                        error: diag::io(&e),
                    });
                }
            }
            return std::future::pending().await;
        }
    };
    tokio::select! {
        _ = term.recv() => (Sig::Term, "SIGTERM"),
        _ = int.recv() => (Sig::Int, "SIGINT"),
    }
}

#[cfg(windows)]
async fn termination_requested() -> (Sig, &'static str) {
    // A detached process has no console and receives no console control events.
    std::future::pending().await
}

#[cfg(unix)]
fn ignore_hangup() {
    use tokio::signal::unix::{signal, SignalKind};
    match signal(SignalKind::hangup()) {
        Ok(mut s) => {
            tokio::spawn(async move { while s.recv().await.is_some() {} });
        }
        Err(e) => emit(ShimEvent::SignalHandlerFailed {
            signal: Code::st("sighup"),
            error: diag::io(&e),
        }),
    }
}

#[cfg(windows)]
fn ignore_hangup() {}

struct Running {
    shared: Arc<Shared>,
    lock: std::fs::File,
    /// Shared lock on the runtime directory: cleaners such as systemd-tmpfiles skip locked
    /// directories when aging `/tmp`.
    _dir_guard: Option<std::fs::File>,
    exit: JoinHandle<io::Result<ExitInfo>>,
    readers: [JoinHandle<io::Result<()>>; 2],
    sync_tx: mpsc::Sender<oneshot::Sender<io::Result<()>>>,
    accept: JoinHandle<()>,
    spawned_seq: u64,
}

async fn start(cfg: Config) -> Result<Running, Error> {
    {
        let dir = cfg.dir.clone();
        tokio::task::spawn_blocking(move || wasit_diag::private::create_dir_all(&dir)).await??;
    }
    let run_dir = cfg.run_dir().to_path_buf();
    let dir_guard = probe::prepare_run_dir(&run_dir).await?;
    let lock_file = probe::acquire(&run_dir).await?;
    let journal_path = cfg.dir.join(JOURNAL_FILE);
    let (next_seq, len) = {
        let p = journal_path.clone();
        tokio::task::spawn_blocking(move || journal::recover(&p)).await??
    };
    let file = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .await?;
    let listener = Listener::bind(&run_dir)?;
    let sp = match platform::spawn(&cfg).await {
        Ok(sp) => sp,
        Err(e) => {
            if let Err(re) = listener.remove() {
                emit(ShimEvent::EndpointRemoveFailed {
                    error: diag::io(&re),
                });
            }
            return Err(e);
        }
    };
    let cwd = match &cfg.cwd {
        Some(c) => c.clone(),
        None => std::env::current_dir().unwrap_or_default(),
    };
    let argv: Vec<String> = std::iter::once(&cfg.program)
        .chain(cfg.args.iter())
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let shared = Arc::new(Shared {
        journal_path,
        journal: Arc::new(Journal::new(next_seq, len)),
        stdin: tokio::sync::Mutex::new(Some(sp.stdin)),
        signaler: sp.signaler,
        controller: Mutex::new(None),
        next_conn: AtomicU64::new(1),
        delivered: watch::Sender::new(0),
        shutdown: watch::Sender::new(false),
        stop_accepting: watch::Sender::new(false),
        fatal: watch::Sender::new(None),
        shim_pid: std::process::id(),
        child_pid: sp.pid,
        cfg,
    });
    let spawned_seq = shared.append_value(
        Kind::Spawned,
        &json!({
            "pid": sp.pid,
            "argv": argv,
            "cwd": cwd.to_string_lossy(),
            "started_at": now_ms(),
        }),
    );
    let (sync_tx, sync_rx) = mpsc::channel(4);
    // Runs until the exit sequence drops `sync_tx`; the handle is only for tests.
    let _writer = spawn_journal_writer(
        shared.journal.clone(),
        file,
        len,
        sync_rx,
        shared.fatal.clone(),
        emit,
        WriterCfg::default(),
    );
    let readers = [
        tokio::spawn(read_stream(shared.clone(), sp.stdout, Kind::Out)),
        tokio::spawn(read_stream(shared.clone(), sp.stderr, Kind::Err)),
    ];
    let accept = tokio::spawn(accept_loop(shared.clone(), listener));
    Ok(Running {
        shared,
        lock: lock_file,
        _dir_guard: dir_guard,
        exit: sp.exit,
        readers,
        sync_tx,
        accept,
        spawned_seq,
    })
}

async fn serve(cfg: Config) -> i32 {
    let separate_run_dir = cfg.run.is_some();
    let session = diag::session(&cfg);
    let r = match start(cfg).await {
        Ok(r) => r,
        Err(e) => {
            not_ready(&e);
            return 1;
        }
    };
    emit(ShimEvent::Start {
        session,
        pid: r.shared.shim_pid,
        child_pid: r.shared.child_pid,
        spawned_seq: r.spawned_seq,
        separate_run_dir,
    });
    ready_line(json!({
        "ready": true,
        "pid": r.shared.shim_pid,
        "child_pid": r.shared.child_pid,
        "seq": r.spawned_seq,
    }));
    ignore_hangup();
    supervise(r).await
}

fn flatten_exit(r: Result<io::Result<ExitInfo>, tokio::task::JoinError>) -> ExitInfo {
    match r {
        Ok(Ok(e)) => e,
        Ok(Err(e)) => {
            emit(ShimEvent::WaitFailed {
                error: diag::io(&e),
            });
            ExitInfo::default()
        }
        Err(e) => {
            emit(ShimEvent::WaitFailed {
                error: diag::join(&e),
            });
            ExitInfo::default()
        }
    }
}

/// Sends `sig` to the child's group on the shim's own account and records it.
fn signal_child(shared: &Shared, sig: Sig) -> io::Result<()> {
    let r = shared.signaler.signal(sig);
    emit(ShimEvent::Signal {
        sig: Code::st(sig.as_str()),
        by: SignalBy::Shim,
        error: r.as_ref().err().map(diag::io),
    });
    r
}

async fn stop_child(shared: &Shared, exit: &mut JoinHandle<io::Result<ExitInfo>>) -> ExitInfo {
    // A failed delivery is recorded by `signal_child`; the grace period below decides what
    // happens next either way.
    let _recorded = signal_child(shared, Sig::Term);
    if let Ok(r) = timeout(TERM_GRACE, &mut *exit).await {
        return flatten_exit(r);
    }
    shared.note(json!({ "shim": "child ignored SIGTERM; killing" }));
    let _recorded = signal_child(shared, Sig::Kill);
    match timeout(TERM_GRACE, &mut *exit).await {
        Ok(r) => flatten_exit(r),
        Err(_) => {
            emit(ShimEvent::KillUnconfirmed {});
            ExitInfo::default()
        }
    }
}

async fn supervise(mut r: Running) -> i32 {
    let shared = r.shared.clone();
    let mut fatal = shared.fatal.subscribe();
    let mut code = 0;
    let exit = tokio::select! {
        res = &mut r.exit => flatten_exit(res),
        (sig, what) = termination_requested() => {
            emit(ShimEvent::Signal {
                sig: Code::st(sig.as_str()),
                by: SignalBy::External,
                error: None,
            });
            shared.note(json!({ "shim": format!("received {what}; terminating child") }));
            stop_child(&shared, &mut r.exit).await
        }
        _ = fatal.changed() => {
            code = 1;
            stop_child(&shared, &mut r.exit).await
        }
    };

    // Drain stdout/stderr to EOF, bounded: a grandchild may keep the pipes open.
    let [mut out_h, mut err_h] = r.readers;
    let drained = timeout(shared.cfg.drain_timeout, async {
        for (h, name) in [(&mut out_h, "stdout"), (&mut err_h, "stderr")] {
            match h.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    shared.note(json!({ "shim": format!("reading child {name} failed: {e}") }));
                }
                Err(e) => emit(ShimEvent::ReaderFailed {
                    stream: Code::st(name),
                    error: diag::join(&e),
                }),
            }
        }
    })
    .await;
    if drained.is_err() {
        out_h.abort();
        err_h.abort();
        emit(ShimEvent::DrainTimeout {
            ms: Ms::of(shared.cfg.drain_timeout),
        });
        shared.note(
            json!({ "shim": "stdio still open after child exit; killing leftover processes" }),
        );
        let killed = shared.signaler.kill_all();
        emit(ShimEvent::Signal {
            sig: Code::st(Sig::Kill.as_str()),
            by: SignalBy::Shim,
            error: killed.as_ref().err().map(diag::io),
        });
    }
    match timeout(Duration::from_secs(1), shared.stdin.lock()).await {
        Ok(mut g) => drop(g.take()),
        Err(_) => emit(ShimEvent::StdinBusy {}),
    }

    let final_seq = shared.append_exited(&json!(exit));
    let (tx, rx) = oneshot::channel();
    let unsynced: Option<(JournalStage, Option<ErrorInfo>)> = match r.sync_tx.send(tx).await {
        Err(_) => Some((JournalStage::FlusherGone, None)),
        Ok(()) => match timeout(SYNC_TIMEOUT, rx).await {
            Err(_) => Some((JournalStage::SyncTimeout, None)),
            Ok(Err(_)) => Some((JournalStage::FlusherGone, None)),
            Ok(Ok(Err(e))) => Some((JournalStage::FinalSync, Some(diag::io(&e)))),
            Ok(Ok(Ok(()))) => None,
        },
    };
    let synced = unsynced.is_none();
    if let Some((stage, error)) = unsynced {
        emit(ShimEvent::JournalFailed { stage, error });
        code = 1;
    }

    // Linger so a connected controller receives the tail: until it has received `exited`, or
    // no record has been delivered to any controller for `linger`.
    let lingered = Instant::now();
    let mut delivered = shared.delivered.subscribe();
    while *delivered.borrow_and_update() < final_seq {
        match timeout(shared.cfg.linger, delivered.changed()).await {
            Ok(Ok(())) => continue,
            Ok(Err(_)) | Err(_) => break,
        }
    }
    let linger_ms = Ms::of(lingered.elapsed());

    // The lock is the right to the endpoint's name: the next generation of this session binds
    // the same path the moment the lock is free, and a path-based removal by this shim after
    // that would take the successor's endpoint. So the name is released first, while the lock
    // is still held (the accept loop removes it when it stops; a loop that does not stop is cut
    // off so it cannot remove anything later).
    shared.stop_accepting.send_replace(true);
    if timeout(Duration::from_secs(1), &mut r.accept)
        .await
        .is_err()
    {
        r.accept.abort();
        emit(ShimEvent::AcceptNotStopped {});
    }
    // Then liveness, before the connections close, so that a controller whose stream ends also
    // sees the lock free.
    if let Err(e) = r.lock.unlock() {
        emit(ShimEvent::UnlockFailed {
            error: diag::io(&e),
        });
    }
    drop(r.lock);
    // A Windows pipe name lives as long as any server-side instance: the connections follow.
    shared.shutdown.send_replace(true);
    emit(ShimEvent::Exit {
        code: exit.code,
        signal: exit.signal,
        synced,
        linger_ms,
    });
    code
}

#[cfg(test)]
mod tests {
    //! API the implementation must provide (used by these tests and by production `start`):
    //! ```rust
    //! use super::{Journal, JournalFile};
    //! use tokio::sync::{mpsc, oneshot, watch};
    //! use std::{io, sync::Arc, time::Duration};
    //!
    //! pub struct WriterCfg {
    //!     pub stall_report_after: Duration,
    //! }
    //!
    //! pub struct WriterHandle {
    //!     /// Abort only the flusher task (used here to simulate a crash).
    //!     pub abort: tokio::task::AbortHandle,
    //! }
    //!
    //! pub fn spawn_journal_writer<F: JournalFile + Send + 'static>(
    //!     journal: Arc<Journal>,
    //!     file: F,
    //!     len: u64,
    //!     sync_rx: mpsc::Receiver<oneshot::Sender<io::Result<()>>>,
    //!     fatal: watch::Sender<Option<String>>,
    //!     diag: wasit_diag::SinkConfig, // or the shim's diag handle type
    //!     cfg: WriterCfg,
    //! ) -> WriterHandle;
    //! ```
    //! Tests call this API; missing items/fields/types are compile failures by design.

    use std::future::Future;
    use std::path::{Path, PathBuf};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::OnceLock;
    use std::task::{ready, Context, Poll};

    use super::*;
    use serde_json::Value;
    use wasit_diag::{Code, Ident, SinkConfig};

    /// Bytes a [`Paced`] writer accepts per call.
    const CHUNK: usize = 1024;

    /// A writer that accepts `CHUNK` bytes, then waits `gap` before it accepts again: a consumer
    /// of a known pace, on tokio's clock.
    struct Paced {
        gap: Duration,
        next: Pin<Box<tokio::time::Sleep>>,
    }

    impl Paced {
        fn new(gap: Duration) -> Self {
            Paced {
                gap,
                next: Box::pin(tokio::time::sleep(Duration::ZERO)),
            }
        }
    }

    impl AsyncWrite for Paced {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            ready!(this.next.as_mut().poll(cx));
            this.next
                .as_mut()
                .reset(tokio::time::Instant::now() + this.gap);
            Poll::Ready(Ok(buf.len().min(CHUNK)))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// A slow writer whose batch takes many timeouts to drain is not cut: every write accepts
    /// bytes within the timeout, so the no-progress limit never fires. 16 writes 20 ms apart take
    /// 320 ms against a 100 ms limit, so a whole-batch deadline would fail this.
    #[tokio::test]
    async fn slow_writer_batch_longer_than_timeout_is_not_cut() {
        let batch = vec![b'x'; 16 * CHUNK];
        let mut w = Paced::new(Duration::from_millis(20));
        let mut accepted = 0;
        let r =
            write_progressing(&mut w, &batch, Duration::from_millis(100), |n| accepted = n).await;
        assert!(r.is_ok(), "a progressing writer was cut");
        assert_eq!(accepted, batch.len());
    }

    /// A writer that accepts nothing after its first chunk is reported as no progress once the
    /// timeout passes with no byte accepted. The bytes before the stall are reported as accepted,
    /// so the caller can count the frames that went through whole.
    #[tokio::test]
    async fn stalled_writer_is_no_progress_after_the_timeout() {
        let batch = vec![b'x'; 4 * CHUNK];
        let mut w = Paced::new(Duration::from_secs(3600));
        let mut accepted = 0;
        let started = tokio::time::Instant::now();
        let r =
            write_progressing(&mut w, &batch, Duration::from_millis(100), |n| accepted = n).await;
        assert!(matches!(r, Err(WriteFailure::NoProgress)));
        assert_eq!(accepted, CHUNK);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    /// An in-memory [`JournalFile`]: the bytes written so far, readable by the test.
    #[derive(Clone, Default)]
    struct MemFile {
        state: Arc<Mutex<MemState>>,
    }

    #[derive(Default)]
    struct MemState {
        bytes: Vec<u8>,
        base_len: u64,
    }

    impl MemFile {
        fn with_base_len(base_len: u64) -> Self {
            Self {
                state: Arc::new(Mutex::new(MemState {
                    bytes: Vec::new(),
                    base_len,
                })),
            }
        }

        fn bytes(&self) -> Vec<u8> {
            lock(&self.state).bytes.clone()
        }
    }

    impl JournalFile for MemFile {
        fn write_all<'a>(
            &'a mut self,
            buf: &'a [u8],
        ) -> impl Future<Output = io::Result<()>> + Send + 'a {
            lock(&self.state).bytes.extend_from_slice(buf);
            std::future::ready(Ok(()))
        }
        fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send + '_ {
            std::future::ready(Ok(()))
        }
        fn sync_data(&mut self) -> impl Future<Output = io::Result<()>> + Send + '_ {
            std::future::ready(Ok(()))
        }
        fn sync_all(&mut self) -> impl Future<Output = io::Result<()>> + Send + '_ {
            std::future::ready(Ok(()))
        }

        fn stat_len(&mut self) -> impl Future<Output = io::Result<Option<u64>>> + Send + '_ {
            let st = lock(&self.state);
            std::future::ready(Ok(Some(st.base_len + st.bytes.len() as u64)))
        }
    }

    /// Appends one record to `journal` the way `Shared::append` does.
    fn push(journal: &Journal, line: &str) -> u64 {
        let mut j = lock(&journal.state);
        let seq = j.next_seq;
        j.next_seq += 1;
        j.pending.extend_from_slice(line.as_bytes());
        j.pending.push(b'\n');
        seq
    }

    /// A journal plus a flusher over an in-memory file, starting at `next_seq` / `len`.
    fn mem_flusher(next_seq: u64, len: u64) -> (Arc<Journal>, MemFile, Flusher<MemFile>) {
        let journal = Arc::new(Journal::new(next_seq, len));
        let file = MemFile::with_base_len(len);
        let flusher = Flusher::new(journal.clone(), file.clone(), len);
        (journal, file, flusher)
    }

    /// A gate for an async operation: set `blocked` to true to hold the future until `resume`.
    #[derive(Default, Clone)]
    struct Gate {
        blocked: Arc<AtomicBool>,
        notify: Arc<Notify>,
    }

    impl Gate {
        fn block(&self) {
            self.blocked.store(true, Ordering::SeqCst);
        }

        fn unblock(&self) {
            self.blocked.store(false, Ordering::SeqCst);
            self.notify.notify_waiters();
        }

        async fn wait(&self) {
            while self.blocked.load(Ordering::SeqCst) {
                self.notify.notified().await;
            }
        }
    }

    /// A file whose writes and syncs can be stalled under test control.
    #[derive(Clone, Default)]
    struct GatedFile {
        bytes: Arc<Mutex<Vec<u8>>>,
        write_gate: Gate,
        sync_gate: Gate,
    }

    impl GatedFile {
        fn block_write(&self) {
            self.write_gate.block();
        }

        fn block_sync(&self) {
            self.sync_gate.block();
        }

        fn unblock_write(&self) {
            self.write_gate.unblock();
        }
    }

    impl JournalFile for GatedFile {
        fn write_all<'a>(
            &'a mut self,
            buf: &'a [u8],
        ) -> impl Future<Output = io::Result<()>> + Send + 'a {
            let gate = self.write_gate.clone();
            let bytes = self.bytes.clone();
            async move {
                gate.wait().await;
                lock(&bytes).extend_from_slice(buf);
                Ok(())
            }
        }

        fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send + '_ {
            std::future::ready(Ok(()))
        }

        fn sync_data(&mut self) -> impl Future<Output = io::Result<()>> + Send + '_ {
            let gate = self.sync_gate.clone();
            async move {
                gate.wait().await;
                Ok(())
            }
        }

        fn sync_all(&mut self) -> impl Future<Output = io::Result<()>> + Send + '_ {
            std::future::ready(Ok(()))
        }
    }

    fn gated_flusher(next_seq: u64, len: u64) -> (Arc<Journal>, GatedFile, Flusher<GatedFile>) {
        let journal = Arc::new(Journal::new(next_seq, len));
        let file = GatedFile::default();
        let flusher = Flusher::new(journal.clone(), file.clone(), len);
        (journal, file, flusher)
    }

    fn diag_dir() -> PathBuf {
        static DIR: OnceLock<PathBuf> = OnceLock::new();
        DIR.get_or_init(|| {
            let p = std::env::temp_dir().join(format!("wasit-shim-diag-{}", std::process::id()));
            let _ = std::fs::create_dir_all(&p);
            let mut cfg = SinkConfig::new(
                Code::st("shim"),
                Ident::st("shim-test"),
                p.clone(),
                crate::LOG_FILE,
            );
            cfg.queue = 256;
            let _ = wasit_diag::install(cfg);
            p
        })
        .clone()
    }

    fn shim_log(dir: &Path) -> Vec<Value> {
        let text = std::fs::read_to_string(dir.join(crate::LOG_FILE)).unwrap_or_default();
        text.lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .collect()
    }

    fn ev<'a>(log: &'a [Value], ev: &str) -> Vec<&'a Value> {
        log.iter().filter(|v| v["ev"] == ev).collect()
    }

    fn ev_since<'a>(log: &'a [Value], start: usize, ev: &str) -> Vec<&'a Value> {
        log.iter().skip(start).filter(|v| v["ev"] == ev).collect()
    }

    /// A swapped batch lands in the file whole, and the watermark moves to its end offset and
    /// its last seq.
    #[tokio::test]
    async fn flusher_writes_batch_and_publishes_watermark() {
        let (journal, file, mut flusher) = mem_flusher(5, 100);
        let w0 = *journal.written.borrow();
        assert_eq!((w0.seq, w0.offset), (4, 100));
        assert_eq!(push(&journal, "a"), 5);
        assert_eq!(push(&journal, "bc"), 6);
        flusher.write_out().await.unwrap();
        assert_eq!(file.bytes(), b"a\nbc\n");
        assert!(lock(&journal.state).pending.is_empty());
        let w = *journal.written.borrow();
        assert_eq!((w.seq, w.offset), (6, 105));
        // Nothing pending: no write, no watermark change.
        flusher.write_out().await.unwrap();
        assert_eq!(journal.written.borrow().offset, 105);
    }

    /// `run` drains on notify, and on sync-channel close does a final sync and returns no fatal.
    #[tokio::test]
    async fn flusher_run_drains_and_exits_cleanly() {
        let (journal, file, flusher) = mem_flusher(1, 0);
        assert_eq!(journal.written.borrow().seq, 0);
        let (tx, rx) = mpsc::channel(1);
        let task = tokio::spawn(flusher.run(rx));
        push(&journal, "x");
        journal.flush_notify.notify_one();
        let (stx, srx) = oneshot::channel();
        tx.send(stx).await.unwrap();
        srx.await.unwrap().unwrap();
        drop(tx);
        assert_eq!(task.await.unwrap(), None);
        assert_eq!(file.bytes(), b"x\n");
        let w = *journal.written.borrow();
        assert_eq!((w.seq, w.offset), (1, 2));
    }

    static LOG_GUARD: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();

    /// The flusher task ending while bytes are pending sets fatal and logs journal_failed.
    #[tokio::test(start_paused = true)]
    async fn flusher_end_with_pending_is_fatal_and_logged() {
        let _g = LOG_GUARD.get_or_init(Default::default).lock().await;
        let diag = diag_dir();
        let (journal, file, _flusher) = mem_flusher(1, 0);
        assert_eq!(push(&journal, "pending"), 1);
        let (_sync_tx, sync_rx) = mpsc::channel(1);
        let fatal = watch::Sender::new(None);
        let writer = spawn_journal_writer(
            journal.clone(),
            file,
            0,
            sync_rx,
            fatal.clone(),
            crate::diag::emit,
            WriterCfg {
                stall_report_after: Duration::from_secs(5),
            },
        );

        // Kill the flusher task abruptly.
        writer.abort.abort();
        tokio::time::advance(Duration::from_secs(1)).await;

        assert!(
            fatal.subscribe().borrow().is_some(),
            "fatal not set when flusher ended unexpectedly"
        );

        wasit_diag::flush(Duration::from_secs(1));
        let log = shim_log(&diag);
        assert!(
            ev(&log, "shim.journal_failed")
                .iter()
                .any(|r| r["stage"] == "flusher_gone"),
            "no journal_failed for flusher end: {log:?}"
        );
    }

    /// A stalled write is reported after 5s without killing the shim.
    #[tokio::test(start_paused = true)]
    async fn stalled_write_reports_stall_without_fatal() {
        let _g = LOG_GUARD.get_or_init(Default::default).lock().await;
        let diag = diag_dir();
        let (journal, file, _flusher) = gated_flusher(1, 0);
        file.block_write();
        assert_eq!(push(&journal, "one"), 1);
        journal.flush_notify.notify_one();

        let (_sync_tx, sync_rx) = mpsc::channel(1);
        let fatal = watch::Sender::new(None);
        let writer = spawn_journal_writer(
            journal.clone(),
            file,
            0,
            sync_rx,
            fatal.clone(),
            crate::diag::emit,
            WriterCfg {
                stall_report_after: Duration::from_secs(5),
            },
        );

        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(
            fatal.subscribe().borrow().is_none(),
            "fatal set during a stall"
        );

        wasit_diag::flush(Duration::from_secs(1));
        let log = shim_log(&diag);
        assert!(
            ev(&log, "shim.journal_stalled")
                .iter()
                .any(|r| r["phase"] == "write"),
            "no stall report: {log:?}"
        );

        writer.abort.abort();
    }

    /// A stalled sync_data is reported (phase "sync") without setting fatal.
    #[tokio::test(start_paused = true)]
    async fn stalled_sync_reports_stall_without_fatal() {
        let _g = LOG_GUARD.get_or_init(Default::default).lock().await;
        let diag = diag_dir();
        let (journal, file, _flusher) = gated_flusher(1, 0);
        let before = shim_log(&diag).len();

        assert_eq!(push(&journal, "one"), 1);
        journal.flush_notify.notify_one();
        file.block_sync();

        let (_sync_tx, sync_rx) = mpsc::channel(1);
        let fatal = watch::Sender::new(None);
        let writer = spawn_journal_writer(
            journal.clone(),
            file,
            0,
            sync_rx,
            fatal.clone(),
            crate::diag::emit,
            WriterCfg {
                stall_report_after: Duration::from_secs(5),
            },
        );

        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(
            fatal.subscribe().borrow().is_none(),
            "fatal set during sync stall"
        );

        wasit_diag::flush(Duration::from_secs(1));
        let log = shim_log(&diag);
        let stalled = ev_since(&log, before, "shim.journal_stalled");
        assert!(
            stalled.iter().any(|r| r["phase"] == "sync"),
            "no sync stall report: {log:?}"
        );

        writer.abort.abort();
    }

    /// Stalled write over multiple windows: no fatal, only one stall report.
    #[tokio::test(start_paused = true)]
    async fn stalled_write_reports_once_and_never_fatal_over_long_wait() {
        let _g = LOG_GUARD.get_or_init(Default::default).lock().await;
        let diag = diag_dir();
        let (journal, file, _flusher) = gated_flusher(1, 0);
        file.block_write();
        let before = shim_log(&diag).len();

        assert_eq!(push(&journal, "one"), 1);
        journal.flush_notify.notify_one();

        let (_sync_tx, sync_rx) = mpsc::channel(1);
        let fatal = watch::Sender::new(None);
        let writer = spawn_journal_writer(
            journal.clone(),
            file,
            0,
            sync_rx,
            fatal.clone(),
            crate::diag::emit,
            WriterCfg {
                stall_report_after: Duration::from_secs(5),
            },
        );

        tokio::time::advance(Duration::from_secs(20)).await;
        tokio::time::advance(Duration::from_secs(40)).await;
        assert!(
            fatal.subscribe().borrow().is_none(),
            "fatal set during long stall window"
        );

        wasit_diag::flush(Duration::from_secs(1));
        let log = shim_log(&diag);
        let stalled = ev_since(&log, before, "shim.journal_stalled");
        assert_eq!(
            stalled.len(),
            1,
            "expected single stall report across windows: {log:?}"
        );

        writer.abort.abort();
    }

    /// Slow but progressing writes must not emit stall reports.
    #[tokio::test(start_paused = true)]
    async fn progressing_writes_emit_no_stall() {
        let _g = LOG_GUARD.get_or_init(Default::default).lock().await;
        let diag = diag_dir();
        let before = shim_log(&diag).len();
        let (journal, file, _flusher) = mem_flusher(1, 0);
        let (_sync_tx, sync_rx) = mpsc::channel(1);
        let fatal = watch::Sender::new(None);
        let _writer = spawn_journal_writer(
            journal.clone(),
            file,
            0,
            sync_rx,
            fatal,
            crate::diag::emit,
            WriterCfg {
                stall_report_after: Duration::from_secs(5),
            },
        );

        assert_eq!(push(&journal, "a"), 1);
        assert_eq!(push(&journal, "b"), 2);
        journal.flush_notify.notify_one();
        tokio::time::advance(Duration::from_secs(1)).await;
        journal.flush_notify.notify_one();
        tokio::time::advance(Duration::from_secs(1)).await;
        wasit_diag::flush(Duration::from_secs(1));
        let log = shim_log(&diag);
        assert!(
            ev_since(&log, before, "shim.journal_stalled").is_empty(),
            "stall emitted for progressing writes: {log:?}"
        );
    }

    /// With nothing pending, no stall or recovery report is emitted.
    #[tokio::test(start_paused = true)]
    async fn idle_emits_no_stall_or_recovery() {
        let _g = LOG_GUARD.get_or_init(Default::default).lock().await;
        let diag = diag_dir();
        let before = shim_log(&diag).len();
        let (journal, file, _flusher) = mem_flusher(1, 0);
        let (_sync_tx, sync_rx) = mpsc::channel(1);
        let fatal = watch::Sender::new(None);
        let _writer = spawn_journal_writer(
            journal.clone(),
            file,
            0,
            sync_rx,
            fatal,
            crate::diag::emit,
            WriterCfg {
                stall_report_after: Duration::from_secs(5),
            },
        );

        tokio::time::advance(Duration::from_secs(60)).await;
        wasit_diag::flush(Duration::from_secs(1));
        let log = shim_log(&diag);
        assert!(ev_since(&log, before, "shim.journal_stalled").is_empty());
        assert!(ev_since(&log, before, "shim.journal_recovered").is_empty());
    }

    /// A stall that clears is reported as recovered and advances the watermark.
    #[tokio::test(start_paused = true)]
    async fn stall_then_recover_reports_and_advances_watermark() {
        let _g = LOG_GUARD.get_or_init(Default::default).lock().await;
        let diag = diag_dir();
        let (journal, file, _flusher) = gated_flusher(2, 0);
        let before = shim_log(&diag).len();
        file.block_write();
        assert_eq!(push(&journal, "x"), 2);
        journal.flush_notify.notify_one();

        let (_sync_tx, sync_rx) = mpsc::channel(1);
        let fatal = watch::Sender::new(None);
        let writer = spawn_journal_writer(
            journal.clone(),
            file.clone(),
            0,
            sync_rx,
            fatal,
            crate::diag::emit,
            WriterCfg {
                stall_report_after: Duration::from_secs(5),
            },
        );

        tokio::time::advance(Duration::from_secs(5)).await;
        file.unblock_write();
        tokio::time::advance(Duration::from_secs(1)).await;
        writer.abort.abort();

        wasit_diag::flush(Duration::from_secs(1));
        let log = shim_log(&diag);
        let recovered = ev_since(&log, before, "shim.journal_recovered");
        assert!(!recovered.is_empty(), "no recovery report: {log:?}");
        let w = *journal.written.borrow();
        assert_eq!(w.seq, 2, "watermark did not advance after recovery");
    }

    #[tokio::test]
    async fn foreign_append_sets_fatal_and_logs_event() {
        let _g = LOG_GUARD.get_or_init(Default::default).lock().await;
        let diag = diag_dir();
        let journal = Arc::new(Journal::new(1, 0));
        let file = MemFile::default();
        let (_sync_tx, sync_rx) = mpsc::channel(1);
        let fatal = watch::Sender::new(None);
        let writer = spawn_journal_writer(
            journal.clone(),
            file.clone(),
            0,
            sync_rx,
            fatal.clone(),
            crate::diag::emit,
            WriterCfg {
                stall_report_after: Duration::from_secs(5),
            },
        );

        // Establish an initial write and watermark.
        assert_eq!(push(&journal, "first"), 1);
        journal.flush_notify.notify_one();
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Another process appends behind the shim's back: the real length differs from the
        // shim's expected offset before the next batch is flushed.
        {
            let mut st = lock(&file.state);
            st.bytes.extend_from_slice(b"foreign\n");
        }

        assert_eq!(push(&journal, "second"), 2);
        journal.flush_notify.notify_one();

        let mut fatal_rx = fatal.subscribe();
        tokio::time::timeout(Duration::from_secs(1), async {
            while fatal_rx.borrow().is_none() {
                fatal_rx.changed().await.ok();
            }
        })
        .await
        .expect("fatal set on foreign append");

        // No further writes once the mismatch is detected.
        let written = String::from_utf8(file.bytes()).unwrap();
        assert!(written.contains("first"));
        assert!(
            !written.contains("second"),
            "writer kept appending after foreign write: {written}"
        );

        wasit_diag::flush(Duration::from_secs(1));
        let log = shim_log(&diag);
        assert!(
            !ev(&log, "shim.journal_foreign_write").is_empty(),
            "no foreign-write diagnostic recorded: {log:?}"
        );

        writer.abort.abort();
    }
}
