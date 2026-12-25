//! [`SessionManager`]: the per-daemon owner of all sessions under one data directory.
//!
//! It creates sessions (render config → `session.json` → spawn shim → start actor), re-adopts
//! them on start ([`SessionManager::adopt_all`]: live shims get an actor that rebuilds state by
//! replaying the journal; finished sessions take their snapshot from their sealed event log, or
//! from an offline build of it, and get an actor only when a command needs one), and routes
//! commands to the session's actor. History and trail pages and subscription backlogs are read
//! from the session's event log, never through the actor's memory and never by replaying the
//! journal, and reads never start an actor. No lock is held across an await.
//!
//! Dropping the manager stops its actors (not the sessions: shims keep running and a new
//! manager re-adopts them).

use std::collections::{BTreeMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use futures::stream::StreamExt;
use tokio::sync::{mpsc, oneshot, watch, Semaphore};
use tokio::task::JoinHandle;
use wasit_control::TraceId;
use wasit_core::{DriverDescriptor, ResumeMode, SessionMode, SpawnSpec};
use wasit_shim::journal::sorted_ndjson;
use wasit_shim::{Record, ShimState};

use crate::actor::{Actor, ActorInit, GateOp, Msg};
use crate::config::RuntimeConfig;
use crate::core::{blank_snapshot, SessionMeta};
use crate::diag::{self, Intent};
use crate::eventlog::{EventLog, LogFile, LogView, Scan};
use crate::export::{self, Exports, Header, Job, Plan};
use crate::host::HostFeed;
use crate::replay;
use crate::search::{self, Query, Resume};
use crate::store::{self, SessionFile};
use crate::stream::EventStream;
use crate::subscribe::Feed;
use crate::wire::{
    page_budget, CommandError, CommandOrigin, CommandOutcome, CommandReply, ContinueReply,
    CreateSession, CreateSessionReply, Done, ForkedFrom, HistoryPage, HistoryRequest, HistoryScope,
    HostEvent, MovedTo, NotContinuable, Phase, Placement, ResumeRequest, RuntimeError,
    SearchDirection, SearchHit, SearchPage, SearchPart, SearchRequest, SessionEvent, SessionId,
    SessionSnapshot, TrailPage, TrailRequest,
};
use crate::wire::{ExportChunk, ExportEvent, ExportReadRequest, ExportRequest, ExportStarted};

/// Bound on a user-given display name.
const DISPLAY_NAME_CHARS: usize = 200;
/// Mailbox capacity of a session actor.
const MAILBOX: usize = 64;
/// Concurrent offline replays (event log builds, blob lookups).
const REPLAY_CONCURRENCY: usize = 4;
/// Upper bound of a history page.
pub const MAX_HISTORY_PAGE: usize = 2000;
/// Longest Unix socket path we allow for a session (`sockaddr_un` holds ~104–108 bytes).
#[cfg(unix)]
const MAX_SOCKET_PATH: usize = 100;

/// Stream of a session's events.
pub type SessionEventStream = EventStream<SessionEvent>;
/// Stream of `host.sessions` events with their cursors.
pub type HostEventStream = EventStream<(String, HostEvent)>;

pub(crate) fn last_complete_seq(path: &Path) -> io::Result<Option<u64>> {
    let mut f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let len = f.metadata()?.len();
    let good = sorted_ndjson::complete_len(&mut f, len)?;
    if good == 0 {
        return Ok(None);
    }
    let start = sorted_ndjson::line_start_before(&mut f, good)?;
    let line = sorted_ndjson::read_range(&mut f, start, good.saturating_sub(1))?;
    let rec: Record = serde_json::from_slice(&line).map_err(crate::eventlog::json_err)?;
    Ok(Some(rec.seq))
}

fn refresh_descriptor_fields(
    snapshot: &mut SessionSnapshot,
    desc: &dyn DriverDescriptor,
    mode_hints: &[SessionMode],
) {
    snapshot.capabilities = desc.capabilities();
    snapshot.prompt_input = desc.prompt_input();
    if !mode_hints.is_empty() {
        snapshot.available_modes = mode_hints.to_vec();
    }
}

/// What [`SessionManager::adopt_all`] found.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AdoptReport {
    /// Sessions with a live shim (an actor is attached).
    pub running: Vec<SessionId>,
    /// Finished sessions (snapshot rebuilt in the background).
    pub finished: Vec<SessionId>,
    /// Directories that could not be adopted, with the reason.
    pub errors: Vec<(PathBuf, String)>,
}

struct ActorHandle {
    tx: mpsc::Sender<Msg>,
    task: JoinHandle<()>,
    /// The actor's `session.json` writer (ends after the actor).
    writer: Option<JoinHandle<()>>,
    /// The actor's event log writer (ends after the actor).
    log_writer: Option<JoinHandle<()>>,
}

struct Entry {
    dir: PathBuf,
    file: SessionFile,
    desc: Arc<dyn DriverDescriptor>,
    snapshot: watch::Sender<Arc<SessionSnapshot>>,
    actor: Option<ActorHandle>,
    /// Counts the actors started for the session, bumped under the map lock together with
    /// `actor`: a subscription that found no actor waits for it to change.
    started: watch::Sender<u64>,
    /// Where reads of the session's event log go: the actor's log while it runs, else the log
    /// the manager opened for reads (see [`SessionManager::log_view`]).
    log: Option<LogView>,
    /// The offline build of a log no actor owns; it holds the log's writer until it is done.
    log_task: Option<JoinHandle<()>>,
    /// The writer task of the log opened for reads (ends after `log_task` releases the log).
    log_writer: Option<JoinHandle<()>>,
}

struct Inner {
    cfg: Arc<RuntimeConfig>,
    /// Sessions deleted here (see [`crate::tombstones`]).
    tombstones: crate::tombstones::Tombstones,
    sessions: Mutex<BTreeMap<SessionId, Entry>>,
    feed: Arc<HostFeed>,
    feed_task: JoinHandle<()>,
    replays: Arc<Semaphore>,
    /// The blob recoveries in flight, by session (see [`SessionManager::recover_blob`]).
    recoveries: Mutex<BTreeMap<SessionId, watch::Sender<Recovery>>>,
    /// Serializes restarting a session's actor (which awaits its loader and opens its event
    /// log with the entry left in the map) against other restarts and against `delete`: two
    /// writers must never own one log, and a directory is never removed under a restart.
    restarts: tokio::sync::Mutex<()>,
    /// The conversation exports, by id (see [`crate::export`]).
    exports: Exports,
    /// The other nodes' sessions on the shared home, as last scanned (see [`crate::foreign`]);
    /// read-only, never in `sessions`.
    foreign: Mutex<BTreeMap<SessionId, crate::foreign::Foreign>>,
    /// The successors of hand-overs this daemon is launching now (claim made, `launch` not
    /// done): their missing `session.json` is not an interrupted hand-over.
    handing_over: Mutex<HashSet<SessionId>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.feed_task.abort();
        let sessions = self.sessions.get_mut().unwrap_or_else(|e| e.into_inner());
        for e in sessions.values_mut() {
            if let Some(a) = e.actor.take() {
                a.task.abort();
            }
            if let Some(b) = e.log_task.take() {
                b.abort();
            }
        }
    }
}

/// See the module docs. Cheap to clone.
#[derive(Clone)]
pub struct SessionManager {
    inner: Arc<Inner>,
}

/// What a blob recovery has done so far; waiters watch it.
#[derive(Clone, Default)]
struct Recovery {
    /// Blobs the replay has met (each is stored by now).
    found: HashSet<String>,
    /// The replay is over: a blob not in `found` is not in the journal.
    ended: bool,
    /// The replay failed: blobs not in `found` cannot be served.
    error: Option<RuntimeError>,
}

fn lock_recoveries(
    m: &Mutex<BTreeMap<SessionId, watch::Sender<Recovery>>>,
) -> MutexGuard<'_, BTreeMap<SessionId, watch::Sender<Recovery>>> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// One replay of session `dir`'s journal: every blob it meets is stored (if it is not yet) and
/// reported in `tx` as soon as it is, so the waiters for it resolve before the replay ends.
/// Ends a blob recovery: marks it ended (with `error`) and removes it from the map. It runs on
/// drop, so a recovery task that panics still releases its waiters and lets the next request
/// start a fresh pass instead of joining a dead one.
struct RecoveryDone {
    inner: Arc<Inner>,
    id: SessionId,
    tx: watch::Sender<Recovery>,
    /// The outcome; until the pass finishes it is the error a panic reports.
    error: Option<RuntimeError>,
}

impl Drop for RecoveryDone {
    fn drop(&mut self) {
        let mut map = lock_recoveries(&self.inner.recoveries);
        let error = self.error.take();
        self.tx.send_modify(|st| {
            st.ended = true;
            st.error = error;
        });
        map.remove(&self.id);
    }
}

async fn run_recovery(
    inner: &Inner,
    dir: &Path,
    desc: Arc<dyn DriverDescriptor>,
    meta: &SessionMeta,
    tx: &watch::Sender<Recovery>,
) -> Result<(), RuntimeError> {
    let _permit = inner
        .replays
        .acquire()
        .await
        .map_err(|_| RuntimeError::Busy("the runtime is shutting down".into()))?;
    let (out, mut found) = mpsc::channel::<(String, Vec<u8>)>(1);
    let replay = replay::replay_blobs(dir, desc, meta, out);
    let store = async move {
        while let Some((id, bytes)) = found.recv().await {
            if crate::media::stored_blob(dir, &id).await?.is_none() {
                crate::media::restore_blob(dir, &id, &bytes).await?;
            }
            tx.send_modify(|st| {
                st.found.insert(id);
            });
        }
        Ok::<(), RuntimeError>(())
    };
    // A failed store drops the receiver, which ends the replay with an error of its own.
    let (replayed, stored) = tokio::join!(replay, store);
    stored?;
    replayed.map_err(RuntimeError::Io)
}

fn lock(m: &Mutex<BTreeMap<SessionId, Entry>>) -> MutexGuard<'_, BTreeMap<SessionId, Entry>> {
    // Entries are replaced whole; a poisoned map is still consistent.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn lock_foreign(
    m: &Mutex<BTreeMap<SessionId, crate::foreign::Foreign>>,
) -> MutexGuard<'_, BTreeMap<SessionId, crate::foreign::Foreign>> {
    // Replaced whole by each scan; a poisoned map is still consistent.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// A user-given name as stored: trimmed, bounded, `None` when blank. A name at create and a later
/// rename are the same thing.
fn normalise_name(name: Option<String>) -> Option<String> {
    name.map(|n| {
        n.trim()
            .chars()
            .take(DISPLAY_NAME_CHARS)
            .collect::<String>()
    })
    .filter(|n| !n.is_empty())
}

/// The conversation a fork of a session copies, or why it cannot be forked now. The rules, in
/// order: the driver can fork; the session's state is known; it is not busy (starting, working,
/// or waiting for a human); it has completed a turn (a conversation the agent has not stored
/// yet cannot be copied); the agent has reported the conversation's id.
fn fork_source(
    snap: &SessionSnapshot,
    desc: &dyn DriverDescriptor,
) -> Result<String, RuntimeError> {
    if !desc.capabilities().fork {
        return Err(RuntimeError::Unsupported(format!(
            "driver {} cannot fork a conversation",
            snap.driver
        )));
    }
    if !snap.loaded {
        return Err(RuntimeError::InvalidState(format!(
            "session {} is still loading; fork it when its history is loaded",
            snap.id
        )));
    }
    if snap.phase.is_busy() {
        return Err(RuntimeError::Busy(format!(
            "session {} is {}; fork it when it is idle",
            snap.id,
            snap.phase.name()
        )));
    }
    if snap.turns_completed == 0 {
        return Err(RuntimeError::InvalidState(format!(
            "session {} has no completed turn to fork",
            snap.id
        )));
    }
    snap.native_session_id.clone().ok_or_else(|| {
        RuntimeError::InvalidState(format!(
            "session {} has no conversation id to fork yet",
            snap.id
        ))
    })
}

/// How a request to a session's actor that failed before the actor answered is reported.
fn ask_error(e: RuntimeError) -> CommandError {
    match e {
        RuntimeError::SessionNotFound(id) => CommandError::SessionNotFound { id },
        RuntimeError::Busy(_) => CommandError::Busy,
        RuntimeError::Timeout(_) => CommandError::Timeout,
        e => CommandError::Rejected {
            reason: e.to_string(),
        },
    }
}

/// Marks a hand-over's successor as being launched for as long as it lives.
struct HandingOver<'a> {
    set: &'a Mutex<HashSet<SessionId>>,
    id: SessionId,
}

impl<'a> HandingOver<'a> {
    fn new(set: &'a Mutex<HashSet<SessionId>>, id: SessionId) -> Self {
        set.lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone());
        HandingOver { set, id }
    }
}

impl Drop for HandingOver<'_> {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

/// Where a new session's conversation comes from, besides what its request says
/// ([`SessionManager::launch`]).
enum Origin {
    /// As the request says.
    Request,
    /// `sessions.fork`: copies the parent's conversation ([`ResumeMode::Fork`]).
    Fork(ForkedFrom),
    /// Starts the conversation afresh under this id, chosen for the agent by the session it
    /// continues (another node's, whose agent never stored it): what that session's owner
    /// would have done ([`crate::wire::SessionSnapshot::continue_starts_fresh`]).
    FreshUnder(String),
}

fn io_err(what: &str, e: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Io(format!("{what}: {e}"))
}

/// Stops offline tasks that own derived files (an offline log build), then waits
/// for the log writers they handed their logs to: once this returns, nothing else writes the
/// session's derived files, and a new log may be opened.
async fn stop_derived(tasks: Vec<JoinHandle<()>>, writers: Vec<JoinHandle<()>>) {
    for t in &tasks {
        t.abort();
    }
    for t in tasks {
        // Cancelled or finished: either way it no longer runs.
        let _ = t.await;
    }
    for w in writers {
        // Ends once its log is dropped by the (now stopped) owner and the queue is drained.
        let _ = w.await;
    }
}

/// The offline owner of a session's log when no actor runs: builds the log from the journal
/// unless it is sealed (one of [`REPLAY_CONCURRENCY`] at a time), publishes the snapshot the
/// build arrives at, then drops the log, which lets its writer finish after the last record.
struct OfflineBuild {
    id: SessionId,
    dir: PathBuf,
    run_dir: PathBuf,
    desc: Arc<dyn DriverDescriptor>,
    meta: SessionMeta,
    hints: Vec<SessionMode>,
    permits: Arc<Semaphore>,
    snapshot: watch::Sender<Arc<SessionSnapshot>>,
    feed: Arc<HostFeed>,
}

impl OfflineBuild {
    async fn run(self, log: EventLog) {
        if let Some(sealed) = log.sealed_snapshot() {
            // Sealed by a writer that finished after the adoption looked (or by a build): the
            // seal's snapshot is the session's.
            let snap = Arc::new(sealed.clone());
            self.snapshot.send_replace(snap.clone());
            self.feed.upsert(snap);
            return;
        }
        // The semaphore is never closed.
        let Ok(_permit) = self.permits.acquire_owned().await else {
            return;
        };
        let built = replay::build(
            &self.dir,
            &self.run_dir,
            self.desc,
            &self.meta,
            &self.hints,
            &log,
        )
        .await;
        match built {
            Ok(snap) => {
                // Reads no longer wait for the log (they serve its prefix): the loaded snapshot
                // is published only once the whole log is on disk, so a reader that opens the
                // session at it pages the complete log. A failed log is reported by its reads.
                let _ = log.view().settled().await;
                let snap = Arc::new(snap);
                self.snapshot.send_replace(snap.clone());
                self.feed.upsert(snap);
            }
            Err(e) => {
                let err = io::Error::other(e);
                diag::persist_failed(&self.id, &err);
                diag::snapshot_failed(&self.id, &err.to_string());
                // Reads answer with the failure instead of waiting for a build that stopped.
                let _ = log.fail(err.to_string());
            }
        }
    }
}

/// A [`SessionManager`] that does not keep it alive (held by subscriptions while they wait).
#[derive(Clone)]
pub(crate) struct WeakManager(Weak<Inner>);

impl WeakManager {
    pub(crate) fn upgrade(&self) -> Option<SessionManager> {
        self.0.upgrade().map(|inner| SessionManager { inner })
    }
}

impl SessionManager {
    /// A manager over `cfg.data_dir` (created if missing). Call [`SessionManager::adopt_all`]
    /// next to pick up existing sessions. Must be called inside a tokio runtime.
    pub async fn new(cfg: RuntimeConfig) -> Result<Self, RuntimeError> {
        let sessions_dir = cfg.sessions_dir();
        store::private_dir_all(&sessions_dir)
            .await
            .map_err(|e| io_err(&format!("create {}", sessions_dir.display()), e))?;
        #[cfg(unix)]
        {
            let probe = cfg
                .run_sessions_dir()
                .join("x".repeat(SessionId::LEN))
                .join("ctl.sock");
            let len = probe.as_os_str().len();
            if len > MAX_SOCKET_PATH {
                return Err(RuntimeError::InvalidRequest(format!(
                    "runtime directory {} is too long: session sockets would be {len} bytes (max {MAX_SOCKET_PATH})",
                    cfg.run_dir.as_deref().unwrap_or(&cfg.data_dir).display()
                )));
            }
        }
        if let Some(node) = cfg.node.clone() {
            // Lets siblings on a shared home name this machine (see `crate::foreign`). Best
            // effort: without it they say "another machine".
            let dir = cfg.data_dir.clone();
            let written =
                tokio::task::spawn_blocking(move || crate::foreign::write_node_record(&dir, &node))
                    .await
                    .map_err(io::Error::other)
                    .and_then(|r| r);
            if let Err(e) = written {
                tracing::warn!(error = %e, "could not write node.json");
            }
        }
        let tombstones = crate::tombstones::Tombstones::load(&sessions_dir)
            .await
            .map_err(|e| io_err("read the deleted sessions' ids", e))?;
        let feed = HostFeed::new();
        let feed_task = tokio::spawn(feed.clone().run());
        Ok(SessionManager {
            inner: Arc::new(Inner {
                cfg: Arc::new(cfg),
                tombstones,
                sessions: Mutex::new(BTreeMap::new()),
                feed,
                feed_task,
                replays: Arc::new(Semaphore::new(REPLAY_CONCURRENCY)),
                recoveries: Mutex::new(BTreeMap::new()),
                restarts: tokio::sync::Mutex::new(()),
                exports: Exports::default(),
                foreign: Mutex::new(BTreeMap::new()),
                handing_over: Mutex::new(HashSet::new()),
            }),
        })
    }

    pub fn config(&self) -> &RuntimeConfig {
        &self.inner.cfg
    }

    fn session_dir(&self, id: &SessionId) -> PathBuf {
        self.inner.cfg.sessions_dir().join(id.as_str())
    }

    /// The directory of a session this manager knows (`None`: no such session, so no path is
    /// ever made from an id a caller merely named).
    pub(crate) fn known_session_dir(&self, id: &SessionId) -> Option<PathBuf> {
        lock(&self.inner.sessions).get(id).map(|e| e.dir.clone())
    }

    /// Every known session and its directory.
    pub(crate) fn session_dirs(&self) -> Vec<(SessionId, PathBuf)> {
        lock(&self.inner.sessions)
            .iter()
            .map(|(id, e)| (id.clone(), e.dir.clone()))
            .collect()
    }

    // ── create / adopt ──────────────────────────────────────────────────────

    /// Create and launch a session. Returns once the shim is up (the handshake progresses as
    /// events). Config items the driver cannot honour come back as `unsupported`.
    pub async fn create(&self, req: CreateSession) -> Result<CreateSessionReply, RuntimeError> {
        self.create_traced(req, None).await
    }

    /// [`SessionManager::create`] for a request that carries a trace id: it is journaled with the
    /// session's `start` note, so the first prompt's `input` event (and `started`) carry it.
    pub async fn create_traced(
        &self,
        req: CreateSession,
        trace: Option<TraceId>,
    ) -> Result<CreateSessionReply, RuntimeError> {
        self.launch(req, trace, Origin::Request).await
    }

    /// `sessions.fork`: a new session that copies the conversation of `parent`, with the parent's
    /// driver, working directory and agent configuration, under the name `name` (when given).
    /// The parent is only read: its journal and event log are not touched. Refused when the
    /// parent cannot be forked now (see [`fork_source`]).
    pub async fn fork(
        &self,
        parent: &SessionId,
        name: Option<String>,
        trace: Option<TraceId>,
    ) -> Result<CreateSessionReply, RuntimeError> {
        if let Some(reason) = self.foreign_refusal(parent).await {
            return Err(RuntimeError::InvalidState(reason));
        }
        let (req, lineage) = {
            let map = lock(&self.inner.sessions);
            let e = map
                .get(parent)
                .ok_or_else(|| RuntimeError::SessionNotFound(parent.to_string()))?;
            let snap = e.snapshot.borrow().clone();
            let native_session_id = fork_source(&snap, e.desc.as_ref())?;
            let req = CreateSession {
                driver: snap.driver.clone(),
                id: None,
                cwd: snap.cwd.clone(),
                model: e.file.spec.model.clone(),
                mode: Some(e.file.spec.mode.clone()).filter(|m| !m.is_empty()),
                first_prompt: None,
                resume: ResumeRequest::New,
                config: e.file.config.clone(),
                labels: BTreeMap::new(),
                name,
            };
            let lineage = ForkedFrom {
                session: parent.clone(),
                native_session_id,
            };
            (req, lineage)
        };
        self.launch(req, trace, Origin::Fork(lineage)).await
    }

    /// Creates and launches a session: the one place sessions are made, for `sessions.create`
    /// (`fork` is `None`) and `sessions.fork` (`fork` is the parent's lineage, which makes the
    /// session resume it as [`ResumeMode::Fork`]).
    async fn launch(
        &self,
        req: CreateSession,
        trace: Option<TraceId>,
        origin: Origin,
    ) -> Result<CreateSessionReply, RuntimeError> {
        // First, before anything is awaited, journaled, logged or spawned: from here on no text
        // recorded by this process can hold the session's secrets or its directory.
        crate::scrub::agent_config(&req.config);
        crate::scrub::session_cwd(req.cwd.as_deref());
        let cfg = &self.inner.cfg;
        let name = normalise_name(req.name.clone());
        let desc = cfg
            .registry
            .get(&req.driver)
            .map_err(|_| RuntimeError::UnknownDriver(req.driver.to_string()))?;
        let resume = match (&origin, &req.resume) {
            (Origin::Fork(lineage), _) => ResumeMode::Fork(lineage.native_session_id.clone()),
            (Origin::FreshUnder(_), _) | (Origin::Request, ResumeRequest::New) => ResumeMode::Fresh,
            (Origin::Request, ResumeRequest::Latest) => {
                if !desc.capabilities().continue_latest {
                    return Err(RuntimeError::Unsupported(format!(
                        "driver {} cannot continue its most recent session",
                        req.driver
                    )));
                }
                ResumeMode::Continue
            }
            (Origin::Request, ResumeRequest::Resume { native_session_id }) => {
                if !desc.capabilities().resume {
                    return Err(RuntimeError::Unsupported(format!(
                        "driver {} cannot resume sessions",
                        req.driver
                    )));
                }
                ResumeMode::Resume(native_session_id.clone())
            }
        };
        // The one normalisation of the project folder (see `crate::cwd`): everything below, and
        // everything that later reads this session, uses the result.
        let cwd = match &req.cwd {
            Some(given) => {
                let resolved = crate::cwd::resolve(given, cfg.home.as_deref())
                    .await
                    .map_err(|e| RuntimeError::WorkingDirectory(e.to_string()))?;
                crate::scrub::session_cwd(Some(&resolved));
                Some(resolved)
            }
            None => None,
        };
        let id = match &req.id {
            Some(id) => {
                let taken = lock(&self.inner.sessions).contains_key(id)
                    || tokio::fs::try_exists(self.session_dir(id))
                        .await
                        .unwrap_or(true);
                if taken {
                    return Err(RuntimeError::InvalidRequest(format!(
                        "session id {id} is already taken"
                    )));
                }
                id.clone()
            }
            None => loop {
                let id = SessionId::random();
                let taken = lock(&self.inner.sessions).contains_key(&id);
                if !taken
                    && !tokio::fs::try_exists(self.session_dir(&id))
                        .await
                        .unwrap_or(true)
                {
                    break id;
                }
            },
        };
        let dir = self.session_dir(&id);
        // A new conversation gets the id the runtime chooses when the agent accepts one: the
        // session knows its conversation from its creation, and ending it before the first
        // prompt loses nothing. Chosen here, journaled with the start, never drawn again.
        let native_session_id = match (&resume, &origin) {
            (ResumeMode::Fresh, Origin::FreshUnder(id)) => Some(id.clone()),
            (ResumeMode::Fresh, _) => desc.chosen_session_id(fastrand::u128(..).to_le_bytes()),
            (ResumeMode::Continue | ResumeMode::Resume(_) | ResumeMode::Fork(_), _) => None,
        };
        let mut spec = SpawnSpec {
            cwd,
            // The agent is told the name only when this session starts the conversation: the
            // title of a conversation that already exists (resumed, or the latest one) is the
            // user's, and a session's name is Marsad's.
            name: name.clone().filter(|_| resume == ResumeMode::Fresh),
            native_session_id,
            session_dir: Some(dir.to_string_lossy().into_owned()),
            model: req.model.clone().filter(|m| !m.is_empty()),
            mode: req.mode.clone().unwrap_or_default(),
            first_prompt: req.first_prompt.clone().filter(|p| !p.is_empty()),
            session_id: Some(id.to_string()),
            resume,
            ..SpawnSpec::default()
        };
        store::apply_override(cfg, &req.driver, &mut spec);
        let unsupported = desc.render_config(&req.config, &mut spec);
        // "Continue the most recent conversation here" is resolved by the runtime, from the
        // agent's own list of the conversations of the folder, and resumes that one by its id:
        // the agent's own "continue" would start a new conversation without a word when the
        // folder has none.
        if matches!(req.resume, ResumeRequest::Latest) {
            let folder = match &spec.cwd {
                Some(c) => c.clone(),
                None => std::env::current_dir()
                    .map(|p| p.to_string_lossy().into_owned())
                    .map_err(|e| io_err("the working directory", e))?,
            };
            match crate::discovery::latest_conversation(cfg, desc.as_ref(), &folder, &spec.env)
                .await
            {
                Ok(Some(found)) => spec.resume = ResumeMode::Resume(found.id),
                Ok(None) => return Err(RuntimeError::NothingToContinue(folder)),
                Err(e) => {
                    return Err(RuntimeError::Io(format!(
                        "cannot look for the most recent conversation in {folder}: {e}"
                    )))
                }
            }
        }
        // A conversation this session did not start has earlier history its journal lacks: the
        // runtime decides, before the agent writes to its storage again, how that reaches the
        // journal.
        let earlier = match &spec.resume {
            ResumeMode::Resume(native) => {
                crate::history::plan(cfg, desc.as_ref(), &spec, native).await
            }
            _ => None,
        };
        store::private_dir_all(&dir)
            .await
            .map_err(|e| io_err(&format!("create {}", dir.display()), e))?;
        let mut file = SessionFile::new(
            id.clone(),
            req.driver.clone(),
            store::now_ms(),
            req.labels.clone(),
            spec,
            unsupported.clone(),
        );
        file.display_name = name;
        file.earlier = earlier;
        file.config = req.config.clone();
        file.forked_from = match origin {
            Origin::Fork(lineage) => Some(lineage),
            Origin::Request | Origin::FreshUnder(_) => None,
        };
        let launched = async {
            store::write_generated(&dir, &file.spec).await?;
            store::write(&dir, &file)
                .await
                .map_err(|e| io_err("write session.json", e))?;
            let shim = store::shim_spec(cfg, desc.as_ref(), &dir, &file.spec)?;
            // The first generation is claimed like every later one (see `crate::claim`).
            crate::claim::claim_next_start(&dir, cfg.node.clone(), None, false)
                .await
                .map_err(|r| RuntimeError::InvalidState(r.reason))?;
            crate::owner::record_start(&id, &dir, cfg.node.as_ref()).await;
            wasit_shim::spawn_detached(&shim)
                .await
                .map_err(|e| RuntimeError::Spawn(e.to_string()))
        }
        .await;
        if let Err(e) = launched {
            if let Err(re) = tokio::fs::remove_dir_all(&dir).await {
                diag::cleanup_failed(&id, &re);
            }
            return Err(e);
        }
        let snap = Arc::new(blank_snapshot(
            &file.meta(),
            desc.as_ref(),
            Phase::Starting,
            true,
        ));
        let cwd = file.cwd.clone();
        self.insert(id.clone(), dir, file, desc, snap, trace).await;
        Ok(CreateSessionReply {
            id,
            cwd,
            unsupported,
        })
    }

    /// Registers a session and starts its actor; `start_trace` is journaled with its `start` note.
    async fn insert(
        &self,
        id: SessionId,
        dir: PathBuf,
        file: SessionFile,
        desc: Arc<dyn DriverDescriptor>,
        snap: Arc<SessionSnapshot>,
        start_trace: Option<TraceId>,
    ) {
        let (snapshot, _) = watch::channel(snap.clone());
        // Not in the map yet: nothing else can open this log meanwhile.
        let event_log = self.open_log(&dir).await;
        let mut entry = Entry {
            dir,
            file,
            desc,
            snapshot,
            actor: None,
            started: watch::channel(0).0,
            log: event_log.as_ref().map(EventLog::view),
            log_task: None,
            log_writer: None,
        };
        let handle = self.start_actor(&entry, start_trace, event_log);
        entry.attach(handle);
        lock(&self.inner.sessions).insert(id, entry);
        self.inner.feed.upsert(snap);
    }

    /// The session's derived event log; `None` (the actor runs without one) if it cannot be
    /// opened. The caller guarantees no other writer has it open.
    async fn open_log(&self, dir: &Path) -> Option<crate::eventlog::EventLog> {
        let journal_len = tokio::fs::metadata(dir.join("journal.ndjson"))
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        let journal = dir.join("journal.ndjson");
        let last_seq = tokio::task::spawn_blocking(move || last_complete_seq(&journal))
            .await
            .ok()
            .and_then(Result::ok)
            .flatten();
        crate::eventlog::EventLog::open(
            dir,
            self.inner.cfg.derivation.clone(),
            journal_len,
            last_seq,
        )
        .await
        .ok()
    }

    fn start_actor(
        &self,
        e: &Entry,
        start_trace: Option<TraceId>,
        event_log: Option<crate::eventlog::EventLog>,
    ) -> ActorHandle {
        let feed = self.inner.feed.clone();
        let mut actor = Actor::new(ActorInit {
            dir: e.dir.clone(),
            desc: e.desc.clone(),
            cfg: self.inner.cfg.clone(),
            file: e.file.clone(),
            snapshot: e.snapshot.clone(),
            notify: Arc::new(move |s| feed.upsert(s.clone())),
            start_trace,
            event_log,
            moved_to: e.snapshot.borrow().moved_to.clone(),
            replays: self.inner.replays.clone(),
        });
        let writer = actor.take_writer();
        let log_writer = actor.take_log_writer();
        let (tx, rx) = mpsc::channel(MAILBOX);
        crate::stats::actor_started();
        let task = tokio::spawn(actor.run(rx));
        ActorHandle {
            tx,
            task,
            writer,
            log_writer,
        }
    }

    /// Scan the data directory and adopt every session not yet known: attach actors to live
    /// shims (their full state, pending gates included, is rebuilt by replay) and rebuild the
    /// snapshots of finished sessions in the background.
    pub async fn adopt_all(&self) -> Result<AdoptReport, RuntimeError> {
        let sessions_dir = self.inner.cfg.sessions_dir();
        let mut rd = tokio::fs::read_dir(&sessions_dir)
            .await
            .map_err(|e| io_err(&format!("read {}", sessions_dir.display()), e))?;
        let mut report = AdoptReport::default();
        let mut found = Vec::new();
        loop {
            let ent = match rd.next_entry().await {
                Ok(Some(e)) => e,
                Ok(None) => break,
                Err(e) => return Err(io_err("scan sessions", e)),
            };
            let dir = ent.path();
            let name = ent.file_name().to_string_lossy().into_owned();
            // Not a session (e.g. the `.deleted` tombstones file).
            let Some(id) = SessionId::parse(&name) else {
                continue;
            };
            if lock(&self.inner.sessions).contains_key(&id) {
                continue;
            }
            if self.inner.tombstones.contains(&id) {
                // A delete was cut short after its tombstone was written: finish it rather than
                // bring back a session the user deleted.
                if let Err(e) = tokio::fs::remove_dir_all(&dir).await {
                    report
                        .errors
                        .push((dir, format!("remove a deleted session: {e}")));
                }
                continue;
            }
            // Newest first: offline builds queue for their permits in adoption order, so the
            // sessions a user most likely opens next are ready first. "Newest" is the last write
            // to the journal (the session directory when there is none).
            let modified = match tokio::fs::metadata(dir.join("journal.ndjson")).await {
                Ok(m) => m.modified().ok(),
                Err(_) => tokio::fs::metadata(&dir)
                    .await
                    .ok()
                    .and_then(|m| m.modified().ok()),
            };
            found.push((modified, id, dir));
        }
        found.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        for (_, id, dir) in found {
            match self.adopt_one(&id, &dir).await {
                Ok(true) => report.running.push(id),
                Ok(false) => report.finished.push(id),
                Err(e) => {
                    diag::adopt_failed(&id, &e);
                    report.errors.push((dir, e));
                }
            }
        }
        // Hand-overs made while this daemon was down, and its own hand-overs a crash cut short
        // (`refresh_foreign` also brings this node's sessions in line with their claims).
        self.refresh_foreign().await;
        Ok(report)
    }

    async fn adopt_one(&self, id: &SessionId, dir: &Path) -> Result<bool, String> {
        // A session an older build created may be readable by others: close it now. A failure
        // does not stop the adoption (the user's session still shows), it is reported.
        if let Err(e) = store::tighten_session(dir).await {
            diag::tighten_failed(id, &e);
        }
        let file = store::read(dir).await?;
        if &file.id != id {
            return Err(format!("session.json names {} instead", file.id));
        }
        // Before the session's actor exists: what a restarted daemon records about it must not
        // hold the values it was launched with or its directory.
        crate::scrub::spawn_env(&file.spec);
        crate::scrub::session_cwd(file.cwd.as_deref());
        let desc = self
            .inner
            .cfg
            .registry
            .get(&file.driver)
            .map_err(|e| e.to_string())?;
        let run = self.inner.cfg.session_run_dir(dir);
        // A generation this node started before a reboot is ended durably first, so that it
        // reads as stopped rather than as a shim that died (`crate::owner`).
        let rebooted = match &self.inner.cfg.node {
            Some(node) => crate::owner::end_if_rebooted(dir, &run, node)
                .await
                .unwrap_or_else(|e| {
                    // The plain probe below still decides: the session then reads as lost.
                    diag::adopt_failed(id, &format!("end the generation of an earlier boot: {e}"));
                    false
                }),
            None => false,
        };
        let state = wasit_shim::probe_at(dir, &run)
            .await
            .map_err(|e| e.to_string())?;
        let meta = file.meta();
        if state == ShimState::Running {
            let snap = Arc::new(blank_snapshot(&meta, desc.as_ref(), Phase::Starting, false));
            self.insert(id.clone(), dir.to_path_buf(), file, desc, snap, None)
                .await;
            return Ok(true);
        }
        let phase = match state {
            ShimState::Exited(info)
                if info.code == Some(0)
                    || rebooted
                    || crate::wire::terminating_signal(info.code, info.signal).is_some() =>
            {
                Phase::Exited { code: info.code }
            }
            ShimState::Exited(info) => Phase::Failed {
                reason: match (info.code, info.signal) {
                    (Some(c), _) => format!("the CLI exited with code {c}"),
                    (None, Some(s)) => format!("the CLI was killed by signal {s}"),
                    _ => "the CLI exited".into(),
                },
                stderr_tail: Vec::new(),
            },
            _ => Phase::Lost {
                reason: "the shim is gone and the journal has no exit record".into(),
            },
        };
        let journal_len = tokio::fs::metadata(dir.join("journal.ndjson"))
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        if let Some(mut sealed) = crate::eventlog::sealed_snapshot(dir, journal_len).await {
            // The log was sealed at the journal's present length: its snapshot is the session's,
            // with no replay and no log opened (the first read opens it).
            let mode_hints = self.inner.cfg.mode_hints.get(&meta.driver);
            refresh_descriptor_fields(&mut sealed, desc.as_ref(), &mode_hints);
            let snap = Arc::new(sealed);
            let (snapshot, _) = watch::channel(snap.clone());
            lock(&self.inner.sessions).insert(
                id.clone(),
                Entry {
                    dir: dir.to_path_buf(),
                    file,
                    desc,
                    snapshot,
                    actor: None,
                    started: watch::channel(0).0,
                    log: None,
                    log_task: None,
                    log_writer: None,
                },
            );
            self.inner.feed.upsert(snap);
            return Ok(false);
        }
        // Not sealed (or sealed under another build, or for a shorter journal): the snapshot
        // shown meanwhile is a placeholder until the offline build of the log replaces it.
        let snap = Arc::new(blank_snapshot(&meta, desc.as_ref(), phase, false));
        let (snapshot, _) = watch::channel(snap.clone());
        // Not in the map yet: nothing else can open this log meanwhile.
        let (log, log_task, log_writer) = match self.open_log(dir).await {
            Some(mut log) => {
                let view = log.view();
                let writer = log.take_writer();
                let build = OfflineBuild {
                    id: id.clone(),
                    dir: dir.to_path_buf(),
                    run_dir: run,
                    desc: desc.clone(),
                    meta: meta.clone(),
                    hints: self.inner.cfg.mode_hints.get(&meta.driver),
                    permits: self.inner.replays.clone(),
                    snapshot: snapshot.clone(),
                    feed: self.inner.feed.clone(),
                };
                (Some(view), Some(tokio::spawn(build.run(log))), writer)
            }
            None => {
                diag::snapshot_failed(id, "cannot open the event log");
                (None, None, None)
            }
        };
        lock(&self.inner.sessions).insert(
            id.clone(),
            Entry {
                dir: dir.to_path_buf(),
                file,
                desc,
                snapshot,
                actor: None,
                started: watch::channel(0).0,
                log,
                log_task,
                log_writer,
            },
        );
        self.inner.feed.upsert(snap);
        Ok(false)
    }

    // ── queries ─────────────────────────────────────────────────────────────

    /// Every session's current snapshot, oldest first: this node's, then the other nodes'
    /// as last scanned ([`Self::refresh_foreign`]).
    pub fn list(&self) -> Vec<SessionSnapshot> {
        let mut v: Vec<SessionSnapshot> = lock(&self.inner.sessions)
            .values()
            .map(|e| (**e.snapshot.borrow()).clone())
            .collect();
        v.extend(
            lock_foreign(&self.inner.foreign)
                .values()
                .map(|f| (*f.snapshot).clone()),
        );
        v.sort_by(|a, b| a.created_at_ms.cmp(&b.created_at_ms).then(a.id.cmp(&b.id)));
        v
    }

    pub fn snapshot(&self, id: &SessionId) -> Result<SessionSnapshot, RuntimeError> {
        if let Some(s) = lock(&self.inner.sessions)
            .get(id)
            .map(|e| (**e.snapshot.borrow()).clone())
        {
            return Ok(s);
        }
        lock_foreign(&self.inner.foreign)
            .get(id)
            .map(|f| (*f.snapshot).clone())
            .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))
    }

    // ── foreign sessions ────────────────────────────────────────────────────

    /// Scan the other nodes' session directories on the shared home (read-only, see
    /// [`crate::foreign`]) and publish what changed to the host feed. Called on demand: by the
    /// session list, a host-feed subscription, and a request naming a session not owned here.
    pub async fn refresh_foreign(&self) {
        let prev = lock_foreign(&self.inner.foreign).clone();
        let weak = Arc::downgrade(&self.inner);
        let is_local = move |id: &SessionId| {
            weak.upgrade()
                .is_some_and(|i| lock(&i.sessions).contains_key(id))
        };
        let mut now = crate::foreign::scan(&self.inner.cfg, &prev, is_local.clone()).await;
        if self.revoke_interrupted_handovers(&now).await {
            now = crate::foreign::scan(&self.inner.cfg, &now, is_local).await;
        }
        for (id, f) in &now {
            if prev
                .get(id)
                .is_none_or(|p| !Arc::ptr_eq(&p.snapshot, &f.snapshot))
            {
                self.inner.feed.upsert(f.snapshot.clone());
            }
        }
        for id in prev.keys().filter(|id| !now.contains_key(*id)) {
            self.inner.feed.remove(id);
        }
        *lock_foreign(&self.inner.foreign) = now;
        self.refresh_moved().await;
    }

    /// Revoke the hand-overs this node made whose launch never committed (see
    /// [`crate::claim`]): the latest claim of a foreign session names a successor under this
    /// node's key that has no `session.json` and is not being launched. Returns whether any was.
    async fn revoke_interrupted_handovers(
        &self,
        foreign: &BTreeMap<SessionId, crate::foreign::Foreign>,
    ) -> bool {
        let Some(node) = self.inner.cfg.node.clone() else {
            return false;
        };
        let dangling: Vec<(SessionId, PathBuf, MovedTo, PathBuf)> = {
            let launching = self
                .inner
                .handing_over
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            foreign
                .iter()
                .filter_map(|(id, f)| {
                    let to = f.snapshot.moved_to.as_ref()?;
                    (to.key == node.key && !launching.contains(&to.id)).then(|| {
                        (
                            id.clone(),
                            f.dir.clone(),
                            to.clone(),
                            self.session_dir(&to.id).join(store::SESSION_FILE),
                        )
                    })
                })
                .collect()
        };
        if dangling.is_empty() {
            return false;
        }
        let reason = format!("continue on {} was interrupted", node.hostname);
        tokio::task::spawn_blocking(move || {
            let mut any = false;
            for (id, dir, to, successor) in dangling {
                // A successor with its `session.json` was committed: the hand-over holds.
                if successor.exists() {
                    continue;
                }
                match crate::claim::revoke_if_still_moved(
                    &dir,
                    &to,
                    Some(node.clone()),
                    reason.clone(),
                ) {
                    Ok(done) => any |= done,
                    Err(e) => diag::persist_failed(&id, &e),
                }
            }
            any
        })
        .await
        .unwrap_or(false)
    }

    /// Bring this node's ended sessions in line with their claims: which another node
    /// continued, and which hand-overs were revoked (see [`crate::claim`]). The fact is kept by
    /// the session's core (`Msg::Moved`), so no later update of the actor loses it; a session
    /// without a running actor has its stored snapshot updated, which its next actor starts from.
    async fn refresh_moved(&self) {
        self.stop_taken_over().await;
        let ended: Vec<(SessionId, PathBuf, Option<MovedTo>)> = lock(&self.inner.sessions)
            .iter()
            .filter_map(|(id, e)| {
                let s = e.snapshot.borrow();
                (!s.phase.is_live()).then(|| (id.clone(), e.dir.clone(), s.moved_to.clone()))
            })
            .collect();
        let changed: Vec<(SessionId, Option<MovedTo>)> = tokio::task::spawn_blocking(move || {
            ended
                .into_iter()
                .filter_map(|(id, dir, shown)| {
                    let now = crate::claim::moved_to(&dir);
                    (now != shown).then_some((id, now))
                })
                .collect()
        })
        .await
        .unwrap_or_default();
        for (id, to) in changed {
            match self.running_mailbox(&id) {
                Ok(Some(tx)) => {
                    // A full mailbox drops it; the next refresh sends it again.
                    let _ = tx.try_send(Msg::Moved { to });
                }
                Ok(None) => {
                    let snap = {
                        let map = lock(&self.inner.sessions);
                        let Some(e) = map.get(&id) else { continue };
                        let mut s = (**e.snapshot.borrow()).clone();
                        s.moved_to = to.clone();
                        if to.is_some() {
                            s.continuable = false;
                            s.not_continuable = Some(NotContinuable::ContinuedElsewhere);
                        } else if s.not_continuable == Some(NotContinuable::ContinuedElsewhere) {
                            // A hand-over is made only of a continuable session: revoked, it is
                            // continuable again.
                            s.continuable = true;
                            s.not_continuable = None;
                        }
                        let s = Arc::new(s);
                        e.snapshot.send_replace(s.clone());
                        s
                    };
                    self.inner.feed.upsert(snap);
                }
                Err(_) => {}
            }
        }
    }

    /// Stop this node's running sessions another node took over (a `takeover` hand-over claim is
    /// their highest, see [`crate::claim`]). Until this runs both nodes drive the conversation:
    /// the accepted risk of a takeover, shortened by no timer.
    async fn stop_taken_over(&self) {
        let live: Vec<(SessionId, PathBuf)> = lock(&self.inner.sessions)
            .iter()
            .filter(|(_, e)| e.snapshot.borrow().phase.is_live())
            .map(|(id, e)| (id.clone(), e.dir.clone()))
            .collect();
        if live.is_empty() {
            return;
        }
        let taken: Vec<(SessionId, MovedTo, String)> = tokio::task::spawn_blocking(move || {
            live.into_iter()
                .filter_map(|(id, dir)| crate::claim::taken_over(&dir).map(|(to, by)| (id, to, by)))
                .collect()
        })
        .await
        .unwrap_or_default();
        for (id, to, by) in taken {
            if let Ok(Some(tx)) = self.running_mailbox(&id) {
                // A full mailbox drops it; the next refresh sends it again.
                let _ = tx.try_send(Msg::TakenOver { to, by });
            }
        }
    }

    /// The foreign session `id`, when it is one and not a session of this node (scanning the
    /// siblings first when it is neither known here nor as foreign).
    async fn foreign(&self, id: &SessionId) -> Option<crate::foreign::Foreign> {
        if lock(&self.inner.sessions).contains_key(id) {
            return None;
        }
        if let Some(f) = lock_foreign(&self.inner.foreign).get(id) {
            return Some(f.clone());
        }
        self.refresh_foreign().await;
        lock_foreign(&self.inner.foreign).get(id).cloned()
    }

    /// Why an operation that acts on session `id` is refused here: it belongs to another node.
    async fn foreign_refusal(&self, id: &SessionId) -> Option<String> {
        self.foreign(id).await.map(|f| f.refusal())
    }

    /// The read roots of a session: its directory (blobs, attachments) and its cwd.
    fn roots(&self, id: &SessionId) -> Result<crate::media::Roots, RuntimeError> {
        let map = lock(&self.inner.sessions);
        let e = map
            .get(id)
            .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?;
        let cwd = e
            .snapshot
            .borrow()
            .cwd
            .clone()
            .or_else(|| e.file.meta().cwd)
            .map(PathBuf::from);
        Ok(crate::media::Roots {
            session_dir: e.dir.clone(),
            cwd,
        })
    }

    /// `session.attachment.put`: one chunk of an upload into the session's attachments.
    pub async fn attachment_put(
        &self,
        r: &crate::media::AttachmentPut,
    ) -> Result<crate::media::AttachmentPutReply, RuntimeError> {
        let dir = self.roots(&r.id)?.session_dir;
        crate::media::put(&dir, r).await
    }

    /// `session.file.read`: a range of a blob or of a file inside the session's roots.
    pub async fn file_read(
        &self,
        r: &crate::media::FileReadRequest,
    ) -> Result<crate::media::FileChunk, RuntimeError> {
        let roots = self.roots(&r.id)?;
        if let Some(b) = &r.blob {
            if crate::media::stored_blob(&roots.session_dir, b)
                .await?
                .is_none()
            {
                // Not stored (yet): the journal has it, found by the session's recovery.
                self.recover_blob(&r.id, b).await?;
            }
        }
        crate::media::read(&roots, r).await
    }

    /// Waits until blob `blob` of session `id` is stored, by joining the session's recovery in
    /// flight or starting one. The wait ends as soon as this blob is found, not when the replay
    /// that finds it ends.
    async fn recover_blob(&self, id: &SessionId, blob: &str) -> Result<(), RuntimeError> {
        let mut rx = self.join_recovery(id)?;
        loop {
            {
                let st = rx.borrow_and_update();
                if st.found.contains(blob) {
                    return Ok(());
                }
                if let Some(e) = &st.error {
                    return Err(e.clone());
                }
                if st.ended {
                    return Err(RuntimeError::InvalidRequest(format!(
                        "no such blob: {blob}"
                    )));
                }
            }
            // The recovery task sends its final state before it drops the sender.
            rx.changed()
                .await
                .map_err(|_| RuntimeError::Io("the blob recovery stopped".into()))?;
        }
    }

    /// The session's recovery in flight, subscribed to; a new one is started if there is none.
    /// Both happen under the registry lock, which the finishing recovery also takes to end and
    /// unregister itself, so a subscriber never sees an ended recovery.
    fn join_recovery(&self, id: &SessionId) -> Result<watch::Receiver<Recovery>, RuntimeError> {
        let mut map = lock_recoveries(&self.inner.recoveries);
        if let Some(tx) = map.get(id) {
            return Ok(tx.subscribe());
        }
        let (dir, desc, meta) = {
            let sessions = lock(&self.inner.sessions);
            let e = sessions
                .get(id)
                .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?;
            (e.dir.clone(), e.desc.clone(), e.file.meta())
        };
        let (tx, rx) = watch::channel(Recovery::default());
        map.insert(id.clone(), tx.clone());
        let inner = self.inner.clone();
        let id = id.clone();
        // Not tied to the request that started it: the other requests wait for it too.
        tokio::spawn(async move {
            let mut done = RecoveryDone {
                inner: inner.clone(),
                id,
                tx,
                error: Some(RuntimeError::Io("the blob recovery stopped".into())),
            };
            done.error = run_recovery(&inner, &dir, desc, &meta, &done.tx)
                .await
                .err();
        });
        Ok(rx)
    }

    /// `session.files.stat`: which paths exist inside the session's roots.
    pub async fn files_stat(
        &self,
        r: &crate::media::FilesStatRequest,
    ) -> Result<crate::media::FilesStatReply, RuntimeError> {
        let roots = self.roots(&r.id)?;
        crate::media::stat(&roots, &r.paths).await
    }

    /// A `watch` of a session's snapshot (e.g. to await a phase).
    pub fn watch(
        &self,
        id: &SessionId,
    ) -> Result<watch::Receiver<Arc<SessionSnapshot>>, RuntimeError> {
        lock(&self.inner.sessions)
            .get(id)
            .map(|e| e.snapshot.subscribe())
            .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))
    }

    /// Subscribe to the session list (see [`crate::wire::HostEvent`]).
    pub fn subscribe_host(&self, from: Option<&str>) -> HostEventStream {
        // The other nodes' sessions reach the subscriber as upserts once scanned.
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let m = self.clone();
            rt.spawn(async move { m.refresh_foreign().await });
        }
        self.inner.feed.subscribe(from)
    }

    // ── actor plumbing ──────────────────────────────────────────────────────

    /// The actor's mailbox, starting the actor if the session had none.
    async fn mailbox(&self, id: &SessionId) -> Result<mpsc::Sender<Msg>, RuntimeError> {
        if let Some(tx) = self.running_mailbox(id)? {
            return Ok(tx);
        }
        let _restart = self.inner.restarts.lock().await;
        // Another request may have restarted it while this one waited.
        if let Some(tx) = self.running_mailbox(id)? {
            return Ok(tx);
        }
        // The entry stays in the map (readers, `list`, a concurrent `mailbox` all still see
        // it). The offline owners of its derived files, and the writer of the finished actor's
        // log, must be gone before the log is opened: they may be writing the same files.
        let (dir, tasks, writers) = {
            let mut map = lock(&self.inner.sessions);
            let e = map
                .get_mut(id)
                .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?;
            let mut writers: Vec<JoinHandle<()>> = e
                .actor
                .take()
                .and_then(|a| a.log_writer)
                .into_iter()
                .collect();
            writers.extend(e.log_writer.take());
            let tasks: Vec<JoinHandle<()>> = e.log_task.take().into_iter().collect();
            e.log = None;
            (e.dir.clone(), tasks, writers)
        };
        stop_derived(tasks, writers).await;
        let event_log = self.open_log(&dir).await;
        let mut map = lock(&self.inner.sessions);
        // `delete` holds `restarts` too, so the entry is still there.
        let e = map
            .get_mut(id)
            .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?;
        e.log = event_log.as_ref().map(EventLog::view);
        let handle = self.start_actor(e, None, event_log);
        let tx = handle.tx.clone();
        e.attach(handle);
        Ok(tx)
    }

    /// The mailbox of the session's actor if it runs; `None` if it must be (re)started.
    fn running_mailbox(&self, id: &SessionId) -> Result<Option<mpsc::Sender<Msg>>, RuntimeError> {
        let map = lock(&self.inner.sessions);
        let e = map
            .get(id)
            .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?;
        Ok(match &e.actor {
            Some(a) if !a.task.is_finished() => Some(a.tx.clone()),
            _ => None,
        })
    }

    async fn ask<T>(
        &self,
        id: &SessionId,
        make: impl FnOnce(oneshot::Sender<T>) -> Msg,
    ) -> Result<T, RuntimeError> {
        if let Some(reason) = self.foreign_refusal(id).await {
            return Err(RuntimeError::InvalidState(reason));
        }
        let tx = self.mailbox(id).await?;
        let (rtx, rrx) = oneshot::channel();
        let t = &self.inner.cfg.timeouts;
        match tokio::time::timeout(t.mailbox, tx.send(make(rtx))).await {
            Err(_) => {
                return Err(RuntimeError::Busy(format!(
                    "session {id} is not keeping up"
                )))
            }
            Ok(Err(_)) => return Err(RuntimeError::SessionNotFound(id.to_string())),
            Ok(Ok(())) => {}
        }
        // The actor answers every request within its own deadlines; this bound only guards
        // against a crashed actor.
        let bound = t.command + t.mailbox * 2;
        match tokio::time::timeout(bound, rrx).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(_)) => Err(RuntimeError::SessionNotFound(id.to_string())),
            Err(_) => Err(RuntimeError::Timeout(format!(
                "session {id} did not answer"
            ))),
        }
    }

    // ── commands ────────────────────────────────────────────────────────────

    /// Send a command; the result says whether it was written, queued by the protocol, or why
    /// not.
    pub async fn command(
        &self,
        id: &SessionId,
        command: wasit_core::Command,
    ) -> Result<CommandOutcome, CommandError> {
        self.command_traced(id, command, None).await
    }

    /// [`SessionManager::command`] for a request that carries a trace id: it is journaled with
    /// the command and shows on its `input` event. A command refused before it was journaled is
    /// recorded (`session.command_refused`) with the trace.
    pub async fn command_traced(
        &self,
        id: &SessionId,
        command: wasit_core::Command,
        trace: Option<TraceId>,
    ) -> Result<CommandOutcome, CommandError> {
        let origin = CommandOrigin {
            trace,
            ..CommandOrigin::default()
        };
        let reply = self.command_from(id, command, origin).await?;
        Ok(reply.outcome)
    }

    /// [`SessionManager::command_traced`] for a command from a known client: when `origin`
    /// names both the client and its id of the command, a resend of a command the session
    /// applied (within its last 256 such commands, across restarts)
    /// is answered with the first outcome, `replayed`, and is not applied again.
    pub async fn command_from(
        &self,
        id: &SessionId,
        mut command: wasit_core::Command,
        origin: CommandOrigin,
    ) -> Result<CommandReply, CommandError> {
        let intent = Intent::new(command.name(), origin.trace.clone());
        let refused = |e: CommandError| {
            diag::command_refused(id, &intent, &e);
            e
        };
        if let Some(reason) = self.foreign_refusal(id).await {
            return Err(refused(CommandError::Rejected { reason }));
        }
        if let wasit_core::Command::Prompt { attachments, .. } = &mut command {
            if !attachments.is_empty() {
                let (dir, input) = {
                    let map = lock(&self.inner.sessions);
                    let e = map.get(id).ok_or_else(|| {
                        refused(CommandError::SessionNotFound { id: id.to_string() })
                    })?;
                    (e.dir.clone(), e.desc.prompt_input())
                };
                crate::media::load_attachments(&dir, &input, attachments)
                    .await
                    .map_err(|e| {
                        refused(match e {
                            RuntimeError::Unsupported(operation) => {
                                CommandError::Unsupported { operation }
                            }
                            e => CommandError::Rejected {
                                reason: e.to_string(),
                            },
                        })
                    })?;
            }
        }
        match self
            .ask(id, |reply| Msg::Command {
                command,
                origin,
                reply,
            })
            .await
        {
            // The actor answered: what it refused before journaling it has recorded itself.
            Ok(r) => r,
            Err(RuntimeError::SessionNotFound(id)) => {
                Err(refused(CommandError::SessionNotFound { id }))
            }
            Err(RuntimeError::Busy(_)) => Err(refused(CommandError::Busy)),
            // Nobody answered within the bound: the requester gives up, the actor may still
            // journal the command.
            Err(RuntimeError::Timeout(_)) => {
                diag::command_timeout(id, &intent);
                Err(CommandError::Timeout)
            }
            Err(e) => Err(refused(CommandError::Rejected {
                reason: e.to_string(),
            })),
        }
    }

    /// Raise an *external* gate on a running session: a gate that does not come from the CLI
    /// (e.g. an orchestration handoff awaiting approval). It is journaled, so it appears in
    /// the snapshot's `pending_gates` and as a `gate_requested` event exactly like a CLI gate
    /// and survives a daemon restart (replay). It stays pending across turn ends until it is
    /// answered through the normal [`Command::AnswerGate`](wasit_core::Command::AnswerGate) /
    /// `AnswerQuestion` path — which journals the answer as an `input` event (the gate's owner
    /// watches the session's events for it) and writes nothing to the CLI — or withdrawn with
    /// [`SessionManager::resolve_gate`]. It ends with the process generation.
    ///
    /// Rejected when the request id is empty or already pending; `NotRunning` when no process
    /// runs (an external gate cannot be journaled without a live shim).
    pub async fn raise_gate(
        &self,
        id: &SessionId,
        gate: wasit_core::GateRequest,
    ) -> Result<(), CommandError> {
        self.gate_op(id, GateOp::Raise(Box::new(gate), None)).await
    }

    /// [`SessionManager::raise_gate`] for a request that belongs to the turn open when the
    /// raise is applied (an agent's tool call waiting for a human): the session itself resolves
    /// the gate, in the step that interrupts or ends that turn, ordered before the turn's own
    /// completion, with [`GateReason::TURN_INTERRUPTED`](wasit_core::GateReason::TURN_INTERRUPTED)
    /// or `TURN_ENDED` and the details of `binding`; the owner only observes `gate_resolved`.
    /// See [`TurnBinding`](wasit_core::TurnBinding) and ARCHITECTURE.md (external gates) for
    /// the exact rules, including a raise with no turn open. A `binding` whose details are not
    /// well formed ([`TurnBinding::check`](wasit_core::TurnBinding::check)) is refused.
    pub async fn raise_gate_for_turn(
        &self,
        id: &SessionId,
        gate: wasit_core::GateRequest,
        binding: wasit_core::TurnBinding,
    ) -> Result<(), CommandError> {
        if let Err(reason) = binding.check() {
            return Err(CommandError::Rejected { reason });
        }
        self.gate_op(id, GateOp::Raise(Box::new(gate), Some(binding)))
            .await
    }

    /// Take down a pending external gate without an answer (emits `gate_resolved`). `reason`
    /// is why, from the resolver: a machine word and optionally a short detail, journaled with
    /// the resolution and carried on the event. A reason that is not well formed
    /// ([`GateReason::check`]) is refused and nothing is resolved.
    pub async fn resolve_gate(
        &self,
        id: &SessionId,
        request_id: &str,
        reason: wasit_core::GateReason,
    ) -> Result<(), CommandError> {
        if let Err(reason) = reason.check() {
            return Err(CommandError::Rejected { reason });
        }
        self.gate_op(
            id,
            GateOp::Resolve {
                request_id: request_id.to_string(),
                reason,
            },
        )
        .await
    }

    async fn gate_op(&self, id: &SessionId, op: GateOp) -> Result<(), CommandError> {
        match self.ask(id, |reply| Msg::Gate { op, reply }).await {
            Ok(r) => r.map(|_| ()),
            Err(e) => Err(ask_error(e)),
        }
    }

    /// Request a graceful stop (Shutdown → close stdin → TERM → KILL, with the configured
    /// grace between steps). Returns once the request is journaled; the exit arrives as events.
    /// `already` when no process runs or its stop was requested before.
    pub async fn stop(&self, id: &SessionId) -> Result<Done, RuntimeError> {
        self.ask(id, |reply| Msg::Stop { reply }).await?
    }

    /// Start a new process generation for a session whose process has ended, resuming the
    /// CLI's conversation by its native session id. History and cursors continue.
    ///
    /// A session another node stopped is continued here instead, as a new session of this node
    /// that resumes the same conversation ([`Self::continue_elsewhere`]); the reply names it.
    pub async fn continue_session(&self, id: &SessionId) -> Result<ContinueReply, RuntimeError> {
        self.continue_session_with(id, false).await
    }

    /// [`Self::continue_session`]; with `takeover`, a session of another node that may still run
    /// there (`elsewhere`) or whose state is unknown (`unknown_elsewhere`) is handed over here
    /// too, and its owner stops its copy when it next refreshes (see [`crate::claim`]).
    pub async fn continue_session_with(
        &self,
        id: &SessionId,
        takeover: bool,
    ) -> Result<ContinueReply, RuntimeError> {
        if let Some(f) = self.foreign(id).await {
            let moved_to = self.continue_elsewhere(&f, takeover).await?;
            return Ok(ContinueReply {
                moved_to: Some(moved_to),
                already: false,
            });
        }
        let done = self.ask(id, |reply| Msg::Continue { reply }).await??;
        Ok(ContinueReply {
            moved_to: None,
            already: done.already,
        })
    }

    /// Continue another node's stopped session here: claim its next generation as moved to a
    /// new session of this node (the one write ever made in its directory, see
    /// [`crate::claim`]), then create that session resuming the same native conversation. A
    /// session still running there, or already continued elsewhere, is refused — unless
    /// `takeover` forces it (then its owner's own verdict is not known, and is not asked).
    async fn continue_elsewhere(
        &self,
        f: &crate::foreign::Foreign,
        takeover: bool,
    ) -> Result<MovedTo, RuntimeError> {
        let snap = &f.snapshot;
        // With no verdict sealed for a stopped session (the owner died before writing one), the
        // user may still force a resume at their own risk; an explicit verdict is never overridden.
        let unverdicted_stop = snap.placement == Placement::StoppedElsewhere
            && !snap.continuable
            && snap.not_continuable.is_none();
        let forced = takeover
            && (unverdicted_stop
                || matches!(
                    snap.placement,
                    Placement::Elsewhere | Placement::UnknownElsewhere
                ));
        if (snap.placement != Placement::StoppedElsewhere && !forced) || snap.moved_to.is_some() {
            return Err(RuntimeError::InvalidState(f.refusal()));
        }
        // The owner's verdict, from its sealed snapshot (see `crate::foreign`): a hand-over that
        // could not resume the conversation would close the session for nothing.
        if !forced && !snap.continuable {
            return Err(RuntimeError::InvalidState(match &snap.not_continuable {
                Some(NotContinuable::AgentCannotResume) => {
                    format!("the agent cannot resume sessions (driver {})", snap.driver)
                }
                Some(NotContinuable::NoConversationId) => {
                    "the CLI never reported a native session id; nothing to resume".into()
                }
                Some(NotContinuable::NothingSaved) => {
                    "the agent has not saved this conversation yet, so there is nothing to resume"
                        .into()
                }
                Some(
                    NotContinuable::NotEnded
                    | NotContinuable::Loading
                    | NotContinuable::ContinuedElsewhere,
                ) => f.refusal(),
                None => format!(
                    "this node can't confirm the conversation was saved ({}); use \"Continue anyway\" to resume it here at your own risk",
                    f.refusal()
                ),
            }));
        }
        let cfg = &self.inner.cfg;
        let Some(node) = cfg.node.clone() else {
            return Err(RuntimeError::InvalidState(
                "this daemon has no node identity, so it cannot take over another node's session"
                    .into(),
            ));
        };
        let file = store::read(&f.dir)
            .await
            .map_err(|e| io_err("read the session's session.json", e))?;
        let native_session_id = snap
            .native_session_id
            .clone()
            .or_else(|| file.native_session_id.clone())
            .ok_or_else(|| {
                RuntimeError::InvalidState(
                    "the CLI never reported a native session id; nothing to resume".into(),
                )
            })?;
        let desc = cfg
            .registry
            .get(&file.driver)
            .map_err(|_| RuntimeError::UnknownDriver(file.driver.to_string()))?;
        // Checked before the claim: a refusal after it would close the session for nothing.
        if !desc.capabilities().resume {
            return Err(RuntimeError::Unsupported(format!(
                "driver {} cannot resume sessions",
                file.driver
            )));
        }
        let new_id = loop {
            let id = SessionId::random();
            let taken = lock(&self.inner.sessions).contains_key(&id)
                || tokio::fs::try_exists(self.session_dir(&id))
                    .await
                    .unwrap_or(true);
            if !taken {
                break id;
            }
        };
        let moved_to = MovedTo {
            key: node.key.clone(),
            id: new_id.clone(),
            hostname: node.hostname.clone(),
        };
        // In flight until `launch` is done: a scan meanwhile must not take the missing
        // `session.json` for an interrupted hand-over.
        let _in_flight = HandingOver::new(&self.inner.handing_over, new_id.clone());
        let moved_gen = crate::claim::claim_next_start(
            &f.dir,
            Some(node.clone()),
            Some(moved_to.clone()),
            forced,
        )
        .await
        .map_err(|r| RuntimeError::InvalidState(r.reason))?;
        // The owner's plan (`Core::continue_plan`): resume a conversation the agent stored, or
        // start afresh under the id chosen for one it never stored. A takeover has no plan (the
        // owner's snapshot is not readable here) and resumes.
        let (resume, origin) = if !forced && snap.continue_starts_fresh {
            (ResumeRequest::New, Origin::FreshUnder(native_session_id))
        } else {
            (ResumeRequest::Resume { native_session_id }, Origin::Request)
        };
        let req = CreateSession {
            driver: file.driver.clone(),
            id: Some(new_id),
            cwd: file.cwd.clone(),
            model: file.spec.model.clone(),
            mode: Some(file.spec.mode.clone()).filter(|m| !m.is_empty()),
            first_prompt: None,
            resume,
            config: file.config.clone(),
            labels: file.labels.clone(),
            name: file.display_name.clone(),
        };
        if let Err(e) = self.launch(req, None, origin).await {
            // The successor does not exist: the hand-over is revoked at once, so the session
            // is continuable again (here or on any node) instead of pointing at nothing.
            let reason = format!("continue on {} failed: {e}", node.hostname);
            match crate::claim::revoke(&f.dir, moved_gen, Some(node), reason).await {
                Ok(crate::claim::Outcome::Won) => {}
                Ok(crate::claim::Outcome::Lost(_)) => diag::persist_failed(
                    &f.snapshot.id,
                    &io::Error::other("the hand-over's revocation was claimed by another start"),
                ),
                Err(re) => diag::persist_failed(&f.snapshot.id, &re),
            }
            self.refresh_foreign().await;
            return Err(e);
        }
        self.refresh_foreign().await;
        Ok(moved_to)
    }

    /// Set (or clear, with `None` or a blank name) the session's user-given display name. Only
    /// Marsad's name changes, never the agent's title of its conversation. Two agents could be
    /// told (claude 2.1.293 takes `/rename <name>` as a slash command over stream-json, which
    /// rewrites its transcript's title but is a turn of its own; codex has `thread/name/set`),
    /// and both need a live process; neither is wired, and nothing here pretends otherwise.
    /// `already` when the (normalised) name is the session's name now.
    pub async fn rename(&self, id: &SessionId, name: Option<String>) -> Result<Done, RuntimeError> {
        let name = normalise_name(name);
        self.ask(id, |reply| Msg::Rename { name, reply }).await?
    }

    /// Stop the session (waiting, bounded, for the process to exit) and remove its directory.
    /// `already` when this daemon deleted it before (a retry whose first reply was lost).
    pub async fn delete(&self, id: &SessionId) -> Result<Done, RuntimeError> {
        if let Some(reason) = self.foreign_refusal(id).await {
            return Err(RuntimeError::InvalidState(reason));
        }
        let mut watch = match self.watch(id) {
            Err(RuntimeError::SessionNotFound(_)) if self.inner.tombstones.contains(id) => {
                return Ok(Done::ALREADY)
            }
            other => other?,
        };
        if watch.borrow().phase.is_live() {
            self.stop(id).await?;
            let waited = tokio::time::timeout(
                self.inner.cfg.timeouts.delete,
                watch.wait_for(|s| !s.phase.is_live()),
            )
            .await;
            if waited.is_err() {
                return Err(RuntimeError::Timeout(format!(
                    "session {id} did not exit; not deleted"
                )));
            }
        }
        // Not while a restart awaits this session's loader or opens its log.
        let _restart = self.inner.restarts.lock().await;
        let entry = lock(&self.inner.sessions).remove(id);
        let Some(mut entry) = entry else {
            // A concurrent delete won the race.
            if self.inner.tombstones.contains(id) {
                return Ok(Done::ALREADY);
            }
            return Err(RuntimeError::SessionNotFound(id.to_string()));
        };
        // Nothing may write into the directory while it is removed: stop the actor and the
        // loader, then wait for them and for the actor's `session.json` writer to finish (an
        // update the exit caused is written by then; removing during that write fails with
        // "directory not empty").
        if let Some(a) = entry.actor.take() {
            a.task.abort();
            // Cancelled or finished: either way it no longer runs.
            let _ = a.task.await;
            if let Some(w) = a.writer {
                // The writer ends once the actor (its sender) is gone; a panic is logged by tokio.
                let _ = w.await;
            }
            if let Some(w) = a.log_writer {
                let _ = w.await;
            }
        }
        let tasks: Vec<JoinHandle<()>> = entry.log_task.take().into_iter().collect();
        let writers: Vec<JoinHandle<()>> = entry.log_writer.take().into_iter().collect();
        stop_derived(tasks, writers).await;
        self.inner.feed.remove(id);
        // Written before anything is removed (see `crate::tombstones`).
        self.inner
            .tombstones
            .record(id)
            .await
            .map_err(|e| io_err("record the deleted session's id", e))?;
        let run = self.inner.cfg.session_run_dir_for_spawn(&entry.dir);
        if run != entry.dir {
            match tokio::fs::remove_dir_all(&run).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io_err(&format!("remove {}", run.display()), e)),
            }
        }
        tokio::fs::remove_dir_all(&entry.dir)
            .await
            .map_err(|e| io_err(&format!("remove {}", entry.dir.display()), e))?;
        Ok(Done::NEW)
    }

    /// Test support: once the session has exited, stop its actor and wait until its event log
    /// writer has finished, so every record the exit caused (including the seal) is on disk.
    /// The seal is queued before the exit's phase is published, so waiting for a non-live phase
    /// is enough. The actor restarts with the next request.
    #[doc(hidden)]
    pub async fn close_log(&self, id: &SessionId) -> Result<(), RuntimeError> {
        let mut watch = self.watch(id)?;
        let waited = tokio::time::timeout(
            self.inner.cfg.timeouts.delete,
            watch.wait_for(|s| !s.phase.is_live()),
        )
        .await;
        match waited {
            Err(_) => return Err(RuntimeError::Timeout(format!("session {id} did not exit"))),
            // The guard is dropped here, before any await below.
            Ok(r) => r
                .map(|_| ())
                .map_err(|_| RuntimeError::SessionNotFound(id.to_string()))?,
        }
        // Not while a restart opens this session's log.
        let _restart = self.inner.restarts.lock().await;
        let actor = {
            let mut map = lock(&self.inner.sessions);
            map.get_mut(id)
                .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?
                .actor
                .take()
        };
        // Aborting drops the actor, and with it the log's sender: the writer drains its queue
        // (the seal included) and ends.
        let Some(a) = actor else {
            return Ok(());
        };
        a.task.abort();
        // Cancelled or finished: either way it no longer runs.
        let _ = a.task.await;
        if let Some(w) = a.log_writer {
            let _ = w.await;
        }
        Ok(())
    }

    // ── events ──────────────────────────────────────────────────────────────

    /// The last `limit` events with `cursor < before` (all when `None`), oldest first.
    pub async fn history(
        &self,
        id: &SessionId,
        before: Option<u64>,
        limit: usize,
    ) -> Result<HistoryPage, RuntimeError> {
        self.history_scoped(id, before, limit, HistoryScope::All)
            .await
    }

    /// [`Self::history`] restricted to `scope` ([`HistoryScope`]): the session's own transcript
    /// or one subagent's. The cursors are those of the full stream; the limit and `has_more`
    /// count only events of the scope.
    pub async fn history_scoped(
        &self,
        id: &SessionId,
        before: Option<u64>,
        limit: usize,
        scope: HistoryScope,
    ) -> Result<HistoryPage, RuntimeError> {
        self.history_page(id, before, limit, scope, false, None, None)
            .await
    }

    /// The last `limit` items of the conversation's *earlier* history (the part of the transcript
    /// before the session's own events: `wasit_core::AgentEvent::History` items) with
    /// `cursor < before`, oldest first, restricted to `scope` by what the items hold.
    pub async fn earlier_scoped(
        &self,
        id: &SessionId,
        before: Option<u64>,
        limit: usize,
        scope: HistoryScope,
    ) -> Result<HistoryPage, RuntimeError> {
        self.history_page(id, before, limit, scope, true, None, None)
            .await
    }

    /// `session.history` as requested on the wire, including its byte budget.
    pub async fn history_request(&self, r: HistoryRequest) -> Result<HistoryPage, RuntimeError> {
        self.history_page(
            &r.id,
            r.before,
            r.limit as usize,
            r.scope,
            r.earlier,
            r.max_bytes,
            r.after,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn history_page(
        &self,
        id: &SessionId,
        before: Option<u64>,
        limit: usize,
        scope: HistoryScope,
        earlier: bool,
        max_bytes: Option<u32>,
        after: Option<u64>,
    ) -> Result<HistoryPage, RuntimeError> {
        let file = if earlier {
            LogFile::Earlier
        } else {
            LogFile::Events
        };
        let limit = limit.clamp(1, MAX_HISTORY_PAGE);
        if let Some(f) = self.foreign(id).await {
            let pick = move |e: SessionEvent| scope.admits(&e).then_some(e);
            return foreign_history(id, &f, file, after, before, limit, max_bytes, pick).await;
        }
        let key = crate::scope_index::key_of(&scope);
        let pick = move |e: SessionEvent| scope.admits(&e).then_some(e);
        let (events, has_more, epoch) = match after {
            None => {
                self.log_page(id, file, key, before, limit, max_bytes, pick)
                    .await?
            }
            Some(after) => {
                let view = self.log_view(id).await?;
                let epoch = view.epoch().borrow().clone();
                let read = async {
                    view.flushed().await?;
                    view.page_forward(
                        file,
                        key,
                        after,
                        before,
                        limit,
                        page_budget(max_bytes),
                        pick,
                    )
                    .await
                };
                let (events, more) = read
                    .await
                    .map_err(|e| io_err(&format!("read the event log of session {id}"), e))?;
                (events, more, epoch)
            }
        };
        Ok(HistoryPage {
            events,
            has_more,
            epoch: Some(epoch),
        })
    }

    /// The last `limit` entries of the session's trail with `cursor < before` (all when
    /// `None`), oldest first: the content-free projection of the events `history` returns
    /// ([`crate::trail`]), read from the event log.
    pub async fn trail_page(
        &self,
        id: &SessionId,
        before: Option<u64>,
        limit: usize,
    ) -> Result<TrailPage, RuntimeError> {
        self.trail_bytes(id, before, limit, None).await
    }

    /// `session.trail.page` as requested on the wire, including its byte budget.
    pub async fn trail_request(&self, r: TrailRequest) -> Result<TrailPage, RuntimeError> {
        self.trail_bytes(&r.id, r.before, r.limit as usize, r.max_bytes)
            .await
    }

    async fn trail_bytes(
        &self,
        id: &SessionId,
        before: Option<u64>,
        limit: usize,
        max_bytes: Option<u32>,
    ) -> Result<TrailPage, RuntimeError> {
        let limit = limit.clamp(1, MAX_HISTORY_PAGE);
        let (entries, has_more, _) = self
            .log_page(id, LogFile::Events, None, before, limit, max_bytes, |e| {
                crate::trail::item(&e)
            })
            .await?;
        Ok(TrailPage { entries, has_more })
    }

    /// `session.export.start`: starts writing the export of a session (see [`ExportRequest`]).
    /// The session's log is opened for reads; no actor is started. The export runs in the
    /// background; its progress is on the topic [`crate::wire::topics::session_export`].
    pub async fn export_start(&self, r: ExportRequest) -> Result<ExportStarted, RuntimeError> {
        let plan = Plan::new(&r)?;
        let header = Header::of(&self.snapshot(&r.session)?);
        let dir = self
            .known_session_dir(&r.session)
            .ok_or_else(|| RuntimeError::SessionNotFound(r.session.to_string()))?;
        let view = self.log_view(&r.session).await?;
        let job = self.inner.exports.start(&r.session)?;
        let task = job.clone();
        tokio::spawn(async move {
            let outcome = export::run(task.clone(), view, plan, header, dir).await;
            task.finish(outcome);
        });
        Ok(ExportStarted {
            export_id: job.id.clone(),
        })
    }

    /// `session.export.cancel`: asks a running export to stop; it then removes what it wrote
    /// and reports `failed` with the reason `cancelled`. A finished export is left as it is.
    pub fn export_cancel(&self, export_id: &str) -> Result<(), RuntimeError> {
        self.export_job(export_id)?.cancel();
        Ok(())
    }

    /// The progress events of an export after `from` (exclusive), each with its index as cursor.
    pub fn export_subscribe(
        &self,
        export_id: &str,
        from: Option<u64>,
    ) -> Result<EventStream<(u64, ExportEvent)>, RuntimeError> {
        let job = self.export_job(export_id)?;
        Ok(EventStream::new(export::stream(job, from)))
    }

    /// `session.export.read`: a chunk of a finished export's file (see [`ExportReadRequest`]).
    pub async fn export_read(&self, r: ExportReadRequest) -> Result<ExportChunk, RuntimeError> {
        let file = self.export_job(&r.export_id)?.file(r.format)?;
        let path = std::path::PathBuf::from(file.path);
        tokio::task::spawn_blocking(move || export::read_chunk(&path, r.offset, r.len))
            .await
            .expect("spawn_blocking panicked")
    }

    fn export_job(&self, export_id: &str) -> Result<Arc<Job>, RuntimeError> {
        self.inner
            .exports
            .get(export_id)
            .ok_or_else(|| RuntimeError::InvalidRequest(format!("no such export: {export_id}")))
    }

    /// `session.search`: the hits of a request's query in the session's event log (see
    /// [`SearchRequest`]). The log is read once it has settled; no actor is started.
    pub async fn search_request(&self, r: SearchRequest) -> Result<SearchPage, RuntimeError> {
        let invalid = |why: String| RuntimeError::InvalidRequest(why);
        let query = Query::new(&r.query, r.scope.clone(), r.kinds.as_deref()).map_err(invalid)?;
        let resume = match r.resume.as_deref() {
            None => None,
            Some(token) => Some(Resume::parse(token).ok_or_else(|| {
                RuntimeError::InvalidRequest(format!("not a resume token: {token}"))
            })?),
        };
        if resume.is_some() && r.anchor.is_some() {
            return Err(RuntimeError::InvalidRequest(
                "give either an anchor or a resume token, not both".into(),
            ));
        }
        let limit = (r.limit as usize).clamp(1, search::MAX_HITS);
        let backward = r.direction == SearchDirection::Backward;
        // A token's record is examined again, its hits already returned skipped: so the
        // backward bound includes it, and the forward bound starts at it.
        let scan = match (backward, resume, r.anchor) {
            (true, Some(t), _) => Scan::Backward {
                before: Some(t.cursor.saturating_add(1)),
            },
            (true, None, anchor) => Scan::Backward { before: anchor },
            (false, Some(t), _) => Scan::Forward {
                from: Some(t.cursor),
            },
            (false, None, anchor) => Scan::Forward {
                from: anchor.map(|a| a.saturating_add(1)),
            },
        };
        let file = match r.part {
            SearchPart::Live => LogFile::Events,
            SearchPart::Earlier => LogFile::Earlier,
        };
        let view = self.log_view(&r.session).await?;
        let read = async {
            view.settled().await?;
            view.scan_records(file, scan, move |records| {
                search::run(records, &query, limit, resume)
            })
            .await
        };
        let found = match tokio::time::timeout(self.inner.cfg.timeouts.command, read).await {
            Err(_) => {
                return Err(RuntimeError::Timeout(format!(
                    "session {}'s event log is not ready",
                    r.session
                )))
            }
            Ok(res) => res.map_err(|e| {
                io_err(&format!("search the event log of session {}", r.session), e)
            })?,
        };
        let part = r.part;
        Ok(SearchPage {
            hits: found
                .hits
                .into_iter()
                .map(|h| SearchHit {
                    cursor: h.cursor,
                    part,
                    field: h.field.as_str().to_owned(),
                    snippet: h.snippet.text,
                    start: h.snippet.start as u32,
                    len: (h.snippet.end - h.snippet.start) as u32,
                    at: h.at,
                })
                .collect(),
            next: found.next.map(|t| t.encode()),
            scanned_bytes: found.scanned_bytes,
        })
    }

    /// One page of a session's event log: the items `pick` makes of the records of `file` with
    /// `cursor < before`. Reads serve what the log holds once the records already handed to its
    /// writer are on disk (so everything published is included), its durable prefix while it is
    /// being built: they never wait for it to catch up with the journal; they never go through the actor's
    /// mailbox, never replay the journal, and never start an actor.
    #[allow(clippy::too_many_arguments)]
    async fn log_page<T: Send + 'static>(
        &self,
        id: &SessionId,
        file: LogFile,
        scope: Option<String>,
        before: Option<u64>,
        limit: usize,
        max_bytes: Option<u32>,
        pick: impl FnMut(SessionEvent) -> Option<T> + Send + 'static,
    ) -> Result<(Vec<T>, bool, String), RuntimeError> {
        let view = self.log_view(id).await?;
        let epoch = view.epoch().borrow().clone();
        let read = async {
            view.flushed().await?;
            view.page(file, scope, before, limit, page_budget(max_bytes), pick)
                .await
        };
        read.await
            .map(|(items, has_more)| (items, has_more, epoch))
            .map_err(|e| io_err(&format!("read the event log of session {id}"), e))
    }

    /// The event log a read is served from. A session with a running actor reads the actor's
    /// log. Otherwise the log the session has (its last actor's, or one opened for reads) is
    /// used; a session with none gets one opened here, with no actor started. An unsealed log
    /// is completed by an offline build that reads wait for.
    pub(crate) async fn log_view(&self, id: &SessionId) -> Result<LogView, RuntimeError> {
        if let Some(v) = self.known_log(id)? {
            return Ok(v);
        }
        // One opener at a time: the restarts lock keeps two writers off one log.
        let _restart = self.inner.restarts.lock().await;
        let (dir, desc, meta, has_actor, snapshot) = {
            let map = lock(&self.inner.sessions);
            let e = map
                .get(id)
                .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?;
            if let Some(v) = &e.log {
                return Ok(v.clone());
            }
            (
                e.dir.clone(),
                e.desc.clone(),
                e.file.meta(),
                e.actor.as_ref().is_some_and(|a| !a.task.is_finished()),
                e.snapshot.clone(),
            )
        };
        if has_actor {
            return Err(RuntimeError::Io(format!("session {id} has no event log")));
        }
        let mut log = self.open_log(&dir).await.ok_or_else(|| {
            RuntimeError::Io(format!("cannot open the event log of session {id}"))
        })?;
        let view = log.view();
        let writer = log.take_writer();
        let build = OfflineBuild {
            id: id.clone(),
            run_dir: self.inner.cfg.session_run_dir(&dir),
            dir,
            desc,
            hints: self.inner.cfg.mode_hints.get(&meta.driver),
            meta,
            permits: self.inner.replays.clone(),
            snapshot,
            feed: self.inner.feed.clone(),
        };
        let build = tokio::spawn(build.run(log));
        let mut map = lock(&self.inner.sessions);
        match map.get_mut(id) {
            Some(e) => {
                e.log = Some(view.clone());
                e.log_task = Some(build);
                e.log_writer = writer;
                Ok(view)
            }
            None => {
                build.abort();
                Err(RuntimeError::SessionNotFound(id.to_string()))
            }
        }
    }

    /// The session's log view if it has one.
    fn known_log(&self, id: &SessionId) -> Result<Option<LogView>, RuntimeError> {
        let map = lock(&self.inner.sessions);
        let e = map
            .get(id)
            .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?;
        Ok(e.log.clone())
    }

    /// Test support: takes every replay permit, so no offline build of a log progresses until
    /// the returned permit is dropped (a log stays `Building` with the prefix it holds).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub async fn hold_replays(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.inner
            .replays
            .clone()
            .acquire_many_owned(REPLAY_CONCURRENCY as u32)
            .await
            .expect("the replay semaphore is never closed")
    }

    /// Test support: whether the session has a running actor (reads must not start one).
    #[doc(hidden)]
    pub fn actor_running(&self, id: &SessionId) -> bool {
        lock(&self.inner.sessions)
            .get(id)
            .is_some_and(|e| e.actor.as_ref().is_some_and(|a| !a.task.is_finished()))
    }

    /// Subscribe to a session's events strictly after `from` (from the beginning when `None`),
    /// then live, across the session's ends and continues ([`crate::subscribe`]). Gap- and
    /// duplicate-free, in journal order; ends with `Err(Lagged)` if the subscriber falls behind
    /// a running actor, and when the session is deleted or the manager dropped. Never starts an
    /// actor.
    pub async fn subscribe(
        &self,
        id: &SessionId,
        from: Option<u64>,
    ) -> Result<SessionEventStream, RuntimeError> {
        let feed = Feed::start(WeakManager(Arc::downgrade(&self.inner)), id.clone(), from).await?;
        Ok(EventStream::new(
            futures::stream::unfold(feed, |mut feed| async move {
                feed.next().await.map(|item| (item, feed))
            })
            .boxed(),
        ))
    }

    /// Where a subscription attaches now, taken under one lock: the session's actor-start
    /// counter (marked seen) and its running actor's mailbox, if it has one.
    pub(crate) fn attach_point(
        &self,
        id: &SessionId,
    ) -> Result<(watch::Receiver<u64>, Option<mpsc::Sender<Msg>>), RuntimeError> {
        let map = lock(&self.inner.sessions);
        let e = map
            .get(id)
            .ok_or_else(|| RuntimeError::SessionNotFound(id.to_string()))?;
        let actor = match &e.actor {
            Some(a) if !a.task.is_finished() => Some(a.tx.clone()),
            _ => None,
        };
        Ok((e.started.subscribe(), actor))
    }
}

impl Entry {
    /// Installs a started actor and counts the start, in one step under the map lock (or before
    /// the entry is in the map): a subscription that saw no actor is woken by the count.
    fn attach(&mut self, handle: ActorHandle) {
        self.actor = Some(handle);
        self.started.send_modify(|n| *n += 1);
    }
}

/// A history page of another node's session, read-only from its derived log
/// ([`crate::eventlog::foreign_page`]). Without one there is nothing to read here, and none is
/// built: the error says so.
#[allow(clippy::too_many_arguments)]
async fn foreign_history(
    id: &SessionId,
    f: &crate::foreign::Foreign,
    file: LogFile,
    after: Option<u64>,
    before: Option<u64>,
    limit: usize,
    max_bytes: Option<u32>,
    pick: impl FnMut(SessionEvent) -> Option<SessionEvent> + Send + 'static,
) -> Result<HistoryPage, RuntimeError> {
    let page = crate::eventlog::foreign_page(
        &f.dir,
        file,
        after,
        before,
        limit,
        page_budget(max_bytes),
        pick,
    )
    .await
    .map_err(|e| io_err(&format!("read the event log of session {id}"), e))?;
    match page {
        Some((events, has_more, epoch)) => Ok(HistoryPage {
            events,
            has_more,
            epoch,
        }),
        None => Err(RuntimeError::Io(format!(
            "session {id} has no event log to read here ({}); it is built only on its own node",
            f.refusal()
        ))),
    }
}
