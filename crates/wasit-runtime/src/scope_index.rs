//! The per-scope index of a derived log file: for each history scope (the session's own
//! transcript, and each subagent's), the records of that scope as fixed-width
//! `(cursor, byte offset, length)` entries in file order. A scoped page reads only its scope's
//! records through it, so its byte budget counts only the scope's bytes instead of every record
//! the scan would otherwise skip.
//!
//! The index is derived from the log and never trusted over it:
//! - it lives in `derived/index/<log file>/`, one append-only `<key>.idx` per scope plus a
//!   `covered` file saying how many bytes of the log the entries describe;
//! - the log writer appends entries after the records they describe, then advances `covered`,
//!   so a crash leaves entries that are a prefix of what the log holds (or beyond `covered`,
//!   which recovery drops); recovery truncates entries past the recovered log, checks each
//!   index's last entry against the log, and wipes the whole index if one does not match;
//! - what the log holds beyond `covered` (all of it, for a log written before the index
//!   existed) is indexed by a background thread; until it catches up the index is not ready and
//!   pages are served by scanning the log, as before. Nothing waits for it.
//!
//! Files are only appended, truncated, or written in place (`covered`): nothing is renamed or
//! deleted, so a reader holding an index file open never blocks the writer on Windows.
//! A power loss can reorder unsynced writes and leave `covered` ahead of an index file's
//! entries; the tail check catches most such cases, the rest are healed by a reset of the log.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use wasit_core::AgentEvent;
use wasit_shim::journal::sorted_ndjson;

use crate::wire::{HistoryScope, SessionEvent, SessionEventKind};

/// Bytes of one index entry: cursor, offset, length, each a little-endian `u64`.
const ENTRY: u64 = 24;
const COVERED_FILE: &str = "covered";
const IDX_EXT: &str = "idx";
/// Folded into the second word of `covered` so a torn or zeroed write is detected.
const COVERED_CHECK: u64 = 0x5741_5349_5449_4458;
/// Log bytes the background build reads before it appends what it found.
const BUILD_CHUNK: u64 = 4 << 20;

/// One record of a scope: where it is in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) cursor: u64,
    pub(crate) offset: u64,
    /// Its bytes in the log, newline included.
    pub(crate) len: u64,
}

impl Entry {
    fn end(&self) -> u64 {
        self.offset + self.len
    }

    fn encode(&self) -> [u8; ENTRY as usize] {
        let mut b = [0u8; ENTRY as usize];
        b[..8].copy_from_slice(&self.cursor.to_le_bytes());
        b[8..16].copy_from_slice(&self.offset.to_le_bytes());
        b[16..].copy_from_slice(&self.len.to_le_bytes());
        b
    }

    fn decode(b: &[u8; ENTRY as usize]) -> Self {
        let word = |i: usize| u64::from_le_bytes(b[i..i + 8].try_into().expect("8 bytes"));
        Entry {
            cursor: word(0),
            offset: word(8),
            len: word(16),
        }
    }
}

/// The index key of a scope, or `None` for [`HistoryScope::All`] (the whole log is its own
/// index). Keys are file stems: subagent call ids are hex-encoded.
pub(crate) fn key_of(scope: &HistoryScope) -> Option<String> {
    match scope {
        HistoryScope::All => None,
        HistoryScope::Main => Some("main".to_owned()),
        HistoryScope::Subagent { call_id } => Some(format!(
            "s-{}",
            call_id
                .bytes()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        )),
    }
}

/// The keys of every scope `event` belongs to. Derived from [`HistoryScope::admits`] over the
/// scopes the event can name, so an index holds exactly the records the scope's filter admits.
pub(crate) fn keys_of(event: &SessionEvent) -> Vec<String> {
    let mut candidates = vec![HistoryScope::Main];
    if let SessionEventKind::Agent { event: agent } = &event.kind {
        let agent = match agent {
            AgentEvent::History { event, .. } => event.as_ref(),
            other => other,
        };
        let call_id = match agent {
            AgentEvent::Scoped { scope, .. } => Some(scope.call_id.clone()),
            AgentEvent::TaskStarted { call_id, .. } | AgentEvent::TaskEnded { call_id, .. } => {
                call_id.clone()
            }
            _ => None,
        };
        if let Some(call_id) = call_id {
            candidates.push(HistoryScope::Subagent { call_id });
        }
    }
    candidates
        .into_iter()
        .filter(|s| s.admits(event))
        .filter_map(|s| key_of(&s))
        .collect()
}

struct State {
    /// The index describes the whole log as far as the writer has written it.
    ready: bool,
    /// Bumped by a reset: a build that started before it must not append.
    generation: u64,
    /// The log's length as its writer last recorded it.
    log_len: u64,
    /// Log bytes the entries describe.
    covered: u64,
}

/// The index of one log file, shared by the writer, the background build, and readers.
pub(crate) struct ScopeIndex {
    dir: PathBuf,
    log: PathBuf,
    state: Mutex<State>,
    /// The log's writer has stopped: a build still running gives up.
    closed: AtomicBool,
}

impl ScopeIndex {
    /// Opens the index of the log at `log`, whose recovered length is `log_len`, after the log's
    /// own recovery: drops entries past the log, wipes the index when its tail does not match
    /// the log, and starts the background build of whatever the index lacks. The build holds
    /// `writer_lock` (the log's writer lock) until it ends, so the next writer of the log never
    /// recovers the index while a build of this one still appends to it.
    pub(crate) fn recover(
        dir: PathBuf,
        log: PathBuf,
        log_len: u64,
        writer_lock: Arc<File>,
    ) -> io::Result<Arc<Self>> {
        std::fs::create_dir_all(&dir)?;
        let index = ScopeIndex {
            dir,
            log,
            state: Mutex::new(State {
                ready: false,
                generation: 0,
                log_len,
                covered: 0,
            }),
            closed: AtomicBool::new(false),
        };
        let covered = match index.read_covered()? {
            Some(c) => c.min(log_len),
            None => 0,
        };
        let covered = if index.trim_to(covered)? {
            covered
        } else {
            index.truncate_all()?;
            0
        };
        index.write_covered(covered)?;
        {
            let mut s = index.lock();
            s.covered = covered;
            s.ready = covered == log_len;
        }
        let index = Arc::new(index);
        index.clone().start_build(writer_lock);
        Ok(index)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.lock().ready
    }

    fn path(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{key}.{IDX_EXT}"))
    }

    fn idx_files(&self) -> io::Result<Vec<PathBuf>> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let path = entry?.path();
            if path.extension().is_some_and(|e| e == IDX_EXT) {
                out.push(path);
            }
        }
        Ok(out)
    }

    fn read_covered(&self) -> io::Result<Option<u64>> {
        let mut b = [0u8; 16];
        match File::open(self.dir.join(COVERED_FILE)) {
            Ok(mut f) => match f.read_exact(&mut b) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
                Err(e) => return Err(e),
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        }
        let value = u64::from_le_bytes(b[..8].try_into().expect("8 bytes"));
        let check = u64::from_le_bytes(b[8..].try_into().expect("8 bytes"));
        Ok((value ^ COVERED_CHECK == check).then_some(value))
    }

    /// Overwrites `covered` in place (no rename: see the module docs).
    fn write_covered(&self, covered: u64) -> io::Result<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(self.dir.join(COVERED_FILE))?;
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&covered.to_le_bytes());
        b[8..].copy_from_slice(&(covered ^ COVERED_CHECK).to_le_bytes());
        f.write_all(&b)
    }

    fn truncate_all(&self) -> io::Result<()> {
        for path in self.idx_files()? {
            OpenOptions::new().write(true).open(path)?.set_len(0)?;
        }
        Ok(())
    }

    /// Cuts every index file back to its entries within `covered` bytes of the log, and checks
    /// each one's last entry against the log. `false` when one does not match.
    fn trim_to(&self, covered: u64) -> io::Result<bool> {
        let mut log = match File::open(&self.log) {
            Ok(f) => Some(f),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        for path in self.idx_files()? {
            let mut f = OpenOptions::new().read(true).write(true).open(&path)?;
            let mut count = f.metadata()?.len() / ENTRY;
            while count > 0 && read_entry(&mut f, count - 1)?.end() > covered {
                count -= 1;
            }
            if f.metadata()?.len() != count * ENTRY {
                f.set_len(count * ENTRY)?;
            }
            if count == 0 {
                continue;
            }
            let last = read_entry(&mut f, count - 1)?;
            let Some(log) = log.as_mut() else {
                return Ok(false);
            };
            if !entry_matches(log, &last)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The log's writer stopped: a running build ends at its next chunk.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Relaxed);
    }

    fn start_build(self: Arc<Self>, writer_lock: Arc<File>) {
        if self.is_ready() {
            return;
        }
        let spawned = std::thread::Builder::new()
            .name("wasit-scope-index".into())
            .spawn(move || {
                let _writer_lock = writer_lock;
                if let Err(e) = self.build() {
                    tracing::warn!(error = %e, log = %self.log.display(), "scope index build failed; pages scan the log");
                }
            });
        if let Err(e) = spawned {
            tracing::warn!(error = %e, "could not start the scope index build; pages scan the log");
        }
    }

    /// Indexes the log from `covered` on, a chunk at a time, until it has caught up with the
    /// writer. Each chunk is appended under the lock, and only if no reset intervened.
    fn build(&self) -> io::Result<()> {
        loop {
            // Tests hold a build back to observe pages served while the index is not ready.
            #[cfg(test)]
            while self.dir.join("test-hold").exists() && !self.closed.load(Ordering::Relaxed) {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            let (generation, from) = {
                let s = self.lock();
                if s.ready || self.closed.load(Ordering::Relaxed) {
                    return Ok(());
                }
                (s.generation, s.covered)
            };
            let (found, to) = read_chunk(&self.log, from)?;
            let mut s = self.lock();
            if s.generation != generation || s.ready {
                continue;
            }
            if to > from {
                self.write_entries(&found)?;
                self.write_covered(to)?;
                s.covered = to;
            }
            if s.covered == s.log_len {
                s.ready = true;
                return Ok(());
            }
            if to == from {
                // The writer has written records it has not yet recorded: let it.
                drop(s);
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
    }

    fn write_entries(&self, found: &[(Entry, Vec<String>)]) -> io::Result<()> {
        let mut by_key: std::collections::BTreeMap<&str, Vec<u8>> = Default::default();
        for (entry, keys) in found {
            for key in keys {
                by_key
                    .entry(key.as_str())
                    .or_default()
                    .extend_from_slice(&entry.encode());
            }
        }
        for (key, bytes) in by_key {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.path(key))?
                .write_all(&bytes)?;
        }
        Ok(())
    }

    /// The writer appended `found` (records starting at the log's previous length), so the log
    /// is now `log_len` bytes long. Indexed at once when the index is ready; otherwise the
    /// background build will reach them. A failure leaves the index not ready (pages scan the
    /// log) rather than failing the log: the index is only an accelerator.
    pub(crate) fn appended(&self, found: &[(Entry, Vec<String>)], log_len: u64) {
        let mut s = self.lock();
        let from = s.log_len;
        s.log_len = log_len;
        if !s.ready {
            return;
        }
        let contiguous = found.first().is_none_or(|e| e.0.offset >= from) && s.covered == from;
        let res = if contiguous {
            self.write_entries(found)
                .and_then(|()| self.write_covered(log_len))
        } else {
            Err(io::Error::other("index out of step with the log"))
        };
        match res {
            Ok(()) => s.covered = log_len,
            Err(e) => {
                tracing::warn!(error = %e, log = %self.log.display(), "scope index append failed; pages scan the log");
                s.ready = false;
            }
        }
    }

    /// Before the log is truncated: no reader may use the index, no build may append.
    pub(crate) fn begin_reset(&self) {
        let mut s = self.lock();
        s.generation += 1;
        s.ready = false;
    }

    /// After the log was truncated to empty: an empty index describes it.
    pub(crate) fn finish_reset(&self) -> io::Result<()> {
        let mut s = self.lock();
        self.truncate_all()?;
        self.write_covered(0)?;
        s.covered = 0;
        s.log_len = 0;
        s.ready = true;
        Ok(())
    }

    /// A reader of `key`'s entries, or `None` while the index is not ready (the caller scans
    /// the log instead). A scope with no index file has no records.
    pub(crate) fn reader(&self, key: &str) -> io::Result<Option<IndexReader>> {
        if !self.is_ready() {
            return Ok(None);
        }
        let file = match File::open(self.path(key)) {
            Ok(f) => Some(f),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        let count = match &file {
            Some(f) => f.metadata()?.len() / ENTRY,
            None => 0,
        };
        Ok(Some(IndexReader { file, count }))
    }
}

/// The entries of one scope present when it was opened.
pub(crate) struct IndexReader {
    file: Option<File>,
    count: u64,
}

impl IndexReader {
    pub(crate) fn len(&self) -> u64 {
        self.count
    }

    pub(crate) fn get(&mut self, i: u64) -> io::Result<Entry> {
        let f = self.file.as_mut().expect("an empty index has no entries");
        read_entry(f, i)
    }

    /// The index of the first entry with `cursor >= target` (`len()` when none).
    pub(crate) fn lower_bound(&mut self, target: u64) -> io::Result<u64> {
        let (mut lo, mut hi) = (0, self.count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.get(mid)?.cursor < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }
}

fn read_entry(f: &mut File, i: u64) -> io::Result<Entry> {
    let mut b = [0u8; ENTRY as usize];
    f.seek(SeekFrom::Start(i * ENTRY))?;
    f.read_exact(&mut b)?;
    Ok(Entry::decode(&b))
}

/// Whether the log holds a record of `entry`'s cursor at `entry`'s bytes.
fn entry_matches(log: &mut File, entry: &Entry) -> io::Result<bool> {
    if entry.len == 0 || entry.end() > log.metadata()?.len() {
        return Ok(false);
    }
    let line = sorted_ndjson::read_range(log, entry.offset, entry.end())?;
    if line.last() != Some(&b'\n') {
        return Ok(false);
    }
    let prefix = format!("{{\"cursor\":{}", entry.cursor);
    let start_ok = line.starts_with(prefix.as_bytes())
        && !line.get(prefix.len()).is_some_and(|b| b.is_ascii_digit());
    let prev_ok = entry.offset == 0
        || sorted_ndjson::read_range(log, entry.offset - 1, entry.offset)? == b"\n";
    Ok(start_ok && prev_ok)
}

/// The records of the log from `from` on, at most about [`BUILD_CHUNK`] bytes of complete lines,
/// with their scope keys, and where the chunk ends.
/// Records with the keys of the scopes they belong to, as the index takes them.
pub(crate) type Keyed = Vec<(Entry, Vec<String>)>;

fn read_chunk(log: &Path, from: u64) -> io::Result<(Keyed, u64)> {
    use std::io::BufRead;
    let mut f = match File::open(log) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), from)),
        Err(e) => return Err(e),
    };
    let len = f.metadata()?.len();
    let good = sorted_ndjson::complete_len(&mut f, len)?;
    if good <= from {
        return Ok((Vec::new(), from));
    }
    f.seek(SeekFrom::Start(from))?;
    let mut reader = io::BufReader::with_capacity(64 * 1024, f.take(good - from));
    let mut found = Vec::new();
    let mut offset = from;
    let mut line = Vec::new();
    while offset - from < BUILD_CHUNK {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)? as u64;
        if n == 0 {
            break;
        }
        let body = line.strip_suffix(b"\n").unwrap_or(&line);
        if !body.iter().all(u8::is_ascii_whitespace) {
            let event: SessionEvent =
                serde_json::from_slice(body).map_err(crate::eventlog::json_err)?;
            let entry = Entry {
                cursor: event.cursor,
                offset,
                len: n,
            };
            found.push((entry, keys_of(&event)));
        }
        offset += n;
    }
    Ok((found, offset))
}
