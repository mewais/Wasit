//! `SessionActor`: one tokio task per session, the single owner of that session's shim
//! connection and protocol state ([`Core`]).
//!
//! Inputs: journal records from the shim (attached from the last applied seq; seq 1 on start, so
//! state is rebuilt by replay) and messages from a bounded mailbox. Outputs: [`SessionEvent`]s
//! (appended to the event log, then offered to per-subscriber bounded queues; a subscriber that
//! falls behind is dropped and told `Lagged`), the reduced snapshot (a `watch`), and replies to
//! requesters. Backlogs and pages are read from the event log, never kept in memory here.
//!
//! Every shim request (notes, writes, signals) goes through an ordered outbox executed one at a
//! time *inside* the actor's `select!`, so the actor keeps draining journal records while a
//! request is in flight (an ack queued behind unread records can never deadlock it).
//!
//! A command is journaled as a note first and applied when that note comes back through the
//! journal stream, i.e. in journal order — exactly as a replay will apply it. Its result is
//! delivered to the requester then. Right after attaching, the actor journals an `attach` note
//! with a fresh token; when it reads that note back it has reached the live end of the journal
//! (the *boundary*) and writes whatever the replayed protocol still owes the CLI.
//!
//! Timers (handshake deadline, graceful-stop escalation, command deadlines, reconnect backoff)
//! are real timers in the same `select!`. Nothing here kills a session for inactivity.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::FutureExt;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use wasit_control::TraceId;
use wasit_core::{
    ChangeStream, Conversation as HarnessConversation, Revision, SharedSource, SourceChange,
    SourceError,
};
use wasit_core::{Command, DriverDescriptor, ResumeMode, SpawnSpec};
use wasit_shim::{Error as ShimError, Record, RecordStream, ShimClient, ShimState, Sig};

use crate::config::RuntimeConfig;
use crate::continuation::{Continuation, Held};
use crate::core::{answer_request_id, ContinuePlan, Core};
use crate::diag::{self, Intent};
use crate::eventlog::{EventLog, LogView};
use crate::history::ImportMsg;
use crate::note::{classify, EarlierPlan, NoteKind, RuntimeNote};
use crate::store::{self, SessionFile};
use crate::stream::Subscriber;
use crate::wire::{
    CommandError, CommandOutcome, LocalShellRecord, NotContinuable, Phase, RuntimeError,
    SessionEvent, SessionId, SessionSnapshot,
};

/// Bound on commands awaiting their journal round trip, and on messages deferred while the
/// initial replay runs.
const MAX_PENDING: usize = 256;
/// Bound on queued shim requests.
const MAX_OUTBOX: usize = 8192;
/// Records drained per wake-up before yielding to other branches.
const DRAIN_BATCH: usize = 256;

pub(crate) type CommandReply = oneshot::Sender<Result<CommandOutcome, CommandError>>;
pub(crate) type UnitReply = oneshot::Sender<Result<(), RuntimeError>>;

/// Mailbox messages.
pub(crate) enum Msg {
    Command {
        command: Command,
        /// The trace id of the request that carried it, journaled with the command.
        trace: Option<TraceId>,
        reply: CommandReply,
    },
    /// Raise or withdraw an external gate (see [`RuntimeNote::RaiseGate`]).
    Gate {
        op: GateOp,
        reply: CommandReply,
    },
    /// Journal a shell command the host ran (see [`RuntimeNote::LocalShell`]).
    LocalShell {
        shell: Box<LocalShellRecord>,
        reply: CommandReply,
    },
    Stop {
        reply: UnitReply,
    },
    Continue {
        reply: UnitReply,
    },
    /// Set the user-given display name.
    Rename {
        name: Option<String>,
        reply: UnitReply,
    },
    /// Registers a live subscriber; the reply says how far the actor has published.
    Subscribe {
        reply: oneshot::Sender<SubscribeReply>,
    },
}

/// An external gate operation.
pub(crate) enum GateOp {
    Raise(wasit_core::GateRequest, Option<wasit_core::TurnBinding>),
    Resolve {
        request_id: String,
        reason: wasit_core::GateReason,
    },
}

impl GateOp {
    /// What the operation is called in the records about it.
    fn name(&self) -> &'static str {
        match self {
            GateOp::Raise(..) => "raise_gate",
            GateOp::Resolve { .. } => "resolve_gate",
        }
    }
}

/// A live subscription handed out by the actor.
pub(crate) struct SubscribeReply {
    /// The cursor of the last event published before the subscriber was registered (0: none).
    /// Every event at or below it is in the event log or queued for it (appended before it is
    /// published); `live` gets the events published after it.
    pub through: u64,
    /// The number of records the event log had been given at registration: once its written
    /// count reaches this, every event up to `through` is on disk.
    pub submitted: u64,
    /// The actor's event log (`None`: it has none, so events up to `through` cannot be read).
    pub log: Option<LogView>,
    pub live: mpsc::Receiver<SessionEvent>,
    pub lagged: Arc<AtomicBool>,
}

/// Called after the snapshot changed.
pub(crate) type SnapshotNotify = Arc<dyn Fn(&Arc<SessionSnapshot>) + Send + Sync>;

/// What a session actor starts with.
pub(crate) struct ActorInit {
    pub dir: PathBuf,
    pub desc: Arc<dyn DriverDescriptor>,
    pub cfg: Arc<RuntimeConfig>,
    pub file: SessionFile,
    pub snapshot: watch::Sender<Arc<SessionSnapshot>>,
    pub notify: SnapshotNotify,
    /// The trace id of the request that creates the session: journaled with its `start` note
    /// (`None` for a session adopted or restarted).
    pub start_trace: Option<TraceId>,
    pub event_log: Option<EventLog>,
}

enum Op {
    /// A note; `token` names the pending requester (command / stop) if any.
    Note {
        data: serde_json::Value,
        token: Option<String>,
        attach: bool,
    },
    /// A note of the import of the conversation's earlier history. Sent only when nothing else
    /// waits: a prompt never queues behind history.
    Earlier(serde_json::Value),
    Write(String),
    Close,
    Signal(Sig),
}

enum Reply {
    Command(CommandReply),
    Stop(UnitReply),
}

struct Pending {
    reply: Reply,
    /// The command was held behind a continue: when the process it was to run in is gone, that
    /// is the continue's failure, and the sender is told so ([`CommandError::ContinueFailed`]).
    continued: bool,
    /// The shim refused the note because the process had already exited (the error it said):
    /// the answer is how the process ended, which the journal tells.
    note_failed: Option<String>,
    deadline: Instant,
    /// What the request is, for the records about it (commands and gate operations; a stop has
    /// none).
    intent: Option<Intent>,
}

enum Source {
    Live(Arc<ShimClient>, RecordStream),
    Offline(RecordStream, ShimState),
    /// Could not reach a live shim; retry with backoff.
    Retry(String),
    /// A new process generation could not be spawned.
    SpawnFailed(String),
}

#[derive(Clone)]
struct SourceReadRequest {
    native_id: String,
    external: bool,
    expected_revision: Option<Revision>,
}

struct SourceReadResult {
    request: SourceReadRequest,
    result: Result<HarnessConversation, SourceError>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopStage {
    CloseStdin,
    Term,
    Kill,
}

pub(crate) struct Actor {
    id: SessionId,
    dir: PathBuf,
    desc: Arc<dyn DriverDescriptor>,
    cfg: Arc<RuntimeConfig>,
    core: Core,
    file: SessionFile,
    file_tx: mpsc::UnboundedSender<Persist>,
    /// The `session.json` writer; ends once `file_tx` is dropped and its last write is done.
    writer: Option<tokio::task::JoinHandle<()>>,
    /// Event log writer; ends once the log channel closes.
    log_writer: Option<tokio::task::JoinHandle<()>>,
    event_log: Option<EventLog>,
    snapshot_tx: watch::Sender<Arc<SessionSnapshot>>,
    notify: SnapshotNotify,
    snapshot_dirty: bool,

    /// The cursor of the last event published (0: none yet).
    last_published: u64,
    subs: Vec<Subscriber<SessionEvent>>,

    source: Option<BoxFuture<'static, Source>>,
    stream: Option<RecordStream>,
    stream_is_live: bool,
    offline_state: Option<ShimState>,
    client: Option<Arc<ShimClient>>,
    conversation_source: Option<SharedSource>,
    source_native_id: Option<String>,
    change_stream: Option<Box<dyn ChangeStream>>,
    source_stream_closed: bool,
    pending_source_reads: VecDeque<SourceReadRequest>,
    source_read: Option<BoxFuture<'static, SourceReadResult>>,
    active_read: Option<SourceReadRequest>,
    pending_read_revision: Option<Revision>,
    open_read_requested: bool,
    inflight: Option<BoxFuture<'static, (Op, Result<u64, ShimError>)>>,
    outbox: VecDeque<Op>,

    live: bool,
    loading: bool,
    attach_token: String,
    pending: HashMap<String, Pending>,
    deferred: VecDeque<Msg>,
    /// The seq of an exit record applied while loading: sealed by `finish_loading`, once the
    /// deferred messages (which may start a new generation) have been handled.
    seal_when_loaded: Option<u64>,
    /// The cursor of the last event already in the event log: replaying the journal on start
    /// re-derives those events, and only the ones beyond this are appended.
    log_cursor: u64,
    /// A continue under way: who waits for it, what is held behind it.
    continuation: Continuation,
    pending_spec: SpawnSpec,
    /// The trace id journaled with the `start` note of the first generation.
    start_trace: Option<TraceId>,
    /// How the conversation's earlier history reaches the journal, journaled with the `start`
    /// note of the first generation ([`EarlierPlan`]).
    start_earlier: Option<EarlierPlan>,
    /// The import of the agent's file under way: its messages arrive here, off the async path.
    import: Option<crate::history::ImportRun>,
    /// The next note of the import, taken from `import`, waiting for the shim to be free.
    import_note: Option<serde_json::Value>,
    /// The import was given up on in this process generation (a note was refused): it is not
    /// started again until the next one.
    import_aborted: bool,
    /// The import's last message (its end or its failure) was taken: nothing more comes from the
    /// channel, and the import stays recorded until the journal shows it ended.
    import_last: bool,

    handshake_deadline: Option<Instant>,
    stop_stage: Option<(Instant, StopStage)>,
    reconnect_at: Option<Instant>,
    reconnect_attempt: u32,
    /// The new generation's shim, to be spawned when the previous generation's shim has closed
    /// its connection (see `begin_continue`).
    spawn_after_close: Option<wasit_shim::ShimSpec>,
}

/// Why a continue could not start.
struct ContinueRefused {
    error: RuntimeError,
    /// The rule that forbids it, when that is why.
    blocked: Option<NotContinuable>,
}

impl ContinueRefused {
    fn state(blocked: NotContinuable, why: &str) -> Self {
        ContinueRefused {
            error: RuntimeError::InvalidState(why.to_string()),
            blocked: Some(blocked),
        }
    }
}

/// Which commands continue an ended session before they are applied: the product rule is that
/// a prompt (and a slash command) sent to an ended session carries on the conversation; every
/// other command to a session without a process keeps answering "not running".
fn continues_the_session(command: &Command) -> bool {
    matches!(command, Command::Prompt { .. } | Command::RunSlash { .. })
}

/// How an ended phase reads in an error.
fn describe_end(phase: &Phase) -> String {
    match phase {
        Phase::Failed {
            reason,
            stderr_tail,
        } => match stderr_tail.last() {
            Some(line) => format!("{reason}: {line}"),
            None => reason.clone(),
        },
        Phase::Exited { code: Some(c) } => format!("it exited with code {c}"),
        Phase::Exited { code: None } => "it exited".to_string(),
        Phase::Lost { reason } => reason.clone(),
        other => format!("it is {}", other.name()),
    }
}

fn token() -> String {
    format!("{:016x}", fastrand::u64(..))
}

async fn opt_fut<T>(f: &mut Option<BoxFuture<'static, T>>) -> T {
    match f {
        Some(f) => f.await,
        None => std::future::pending().await,
    }
}

async fn next_record(s: &mut Option<RecordStream>) -> Option<Result<Record, ShimError>> {
    match s {
        Some(s) => s.next().await,
        None => std::future::pending().await,
    }
}

async fn next_change(s: &mut Option<Box<dyn ChangeStream>>) -> Option<SourceChange> {
    match s {
        Some(s) => s.next().await,
        None => std::future::pending().await,
    }
}

/// The next message of the import under way, when the actor can take one (the previous is
/// journaled); never ready otherwise.
async fn recv_import(
    run: &mut Option<crate::history::ImportRun>,
    ready: bool,
) -> Option<ImportMsg> {
    match run {
        Some(run) if ready => run.rx.recv().await,
        _ => std::future::pending().await,
    }
}

async fn sleep_until_opt(t: Option<Instant>) {
    match t {
        Some(t) => tokio::time::sleep_until(t).await,
        None => std::future::pending().await,
    }
}

/// Connect to a live shim and attach from `from`, or read the journal of a finished one.
fn adopt_source(dir: PathBuf, run: PathBuf, from: u64) -> BoxFuture<'static, Source> {
    async move {
        match wasit_shim::probe_at(&dir, &run).await {
            Ok(ShimState::Running) => match ShimClient::connect(&run).await {
                Ok(c) => {
                    let c = Arc::new(c);
                    match c.attach(from).await {
                        Ok(s) => Source::Live(c, s),
                        Err(e) => Source::Retry(format!("attach: {e}")),
                    }
                }
                Err(e) => Source::Retry(format!("connect: {e}")),
            },
            Ok(state) => match wasit_shim::read_journal(&dir, from).await {
                Ok(s) => Source::Offline(s, state),
                Err(e) => Source::Retry(format!("read journal: {e}")),
            },
            Err(e) => Source::Retry(format!("probe: {e}")),
        }
    }
    .boxed()
}

fn reattach_source(client: Arc<ShimClient>, from: u64) -> BoxFuture<'static, Source> {
    async move {
        match client.attach(from).await {
            Ok(s) => Source::Live(client, s),
            Err(e) => Source::Retry(format!("re-attach: {e}")),
        }
    }
    .boxed()
}

fn spawn_source(spec: wasit_shim::ShimSpec, from: u64) -> BoxFuture<'static, Source> {
    async move {
        if let Err(e) = wasit_shim::spawn_detached(&spec).await {
            return Source::SpawnFailed(e.to_string());
        }
        match ShimClient::connect(spec.endpoint_dir()).await {
            Ok(c) => {
                let c = Arc::new(c);
                match c.attach(from).await {
                    Ok(s) => Source::Live(c, s),
                    Err(e) => Source::Retry(format!("attach: {e}")),
                }
            }
            Err(e) => Source::Retry(format!("connect: {e}")),
        }
    }
    .boxed()
}

/// Map a journal time (ms since the epoch) plus a delay to a monotonic deadline.
fn deadline_from_journal(t_ms: u64, after: Duration) -> Instant {
    let due = t_ms.saturating_add(after.as_millis() as u64);
    Instant::now() + Duration::from_millis(due.saturating_sub(store::now_ms()))
}

impl Actor {
    /// The `session.json` writer task, for whoever must wait until nothing writes into the
    /// session directory any more (delete): it ends after the actor is gone.
    pub(crate) fn take_writer(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        self.writer.take()
    }

    pub(crate) fn take_log_writer(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        self.log_writer.take()
    }

    pub(crate) fn new(init: ActorInit) -> Self {
        let meta = init.file.meta();
        let core = Core::for_session(
            init.desc.clone(),
            &meta,
            Some(init.cfg.mode_hints.get(&meta.driver)),
        );
        let (file_tx, file_rx) = mpsc::unbounded_channel();
        let writer = tokio::spawn(persist(init.dir.clone(), init.file.clone(), file_rx));
        let source = adopt_source(init.dir.clone(), init.cfg.session_run_dir(&init.dir), 1);
        let start_earlier = init.file.earlier.clone();
        let mut event_log = init.event_log;
        let log_writer = event_log.as_mut().and_then(|l| l.take_writer());
        let conversation_source = init.desc.conversation_source();
        Actor {
            id: meta.id,
            dir: init.dir,
            desc: init.desc,
            cfg: init.cfg,
            core,
            pending_spec: init.file.spec.clone(),
            file: init.file,
            file_tx,
            writer: Some(writer),
            log_writer,
            event_log,
            snapshot_tx: init.snapshot,
            notify: init.notify,
            snapshot_dirty: true,
            last_published: 0,
            subs: Vec::new(),
            source: Some(source),
            stream: None,
            stream_is_live: false,
            offline_state: None,
            client: None,
            conversation_source,
            source_native_id: None,
            change_stream: None,
            source_stream_closed: false,
            pending_source_reads: VecDeque::new(),
            source_read: None,
            active_read: None,
            pending_read_revision: None,
            open_read_requested: false,
            inflight: None,
            outbox: VecDeque::new(),
            live: false,
            loading: true,
            attach_token: token(),
            pending: HashMap::new(),
            deferred: VecDeque::new(),
            seal_when_loaded: None,
            log_cursor: 0,
            continuation: Continuation::Idle,
            start_trace: init.start_trace,
            start_earlier,
            import: None,
            import_note: None,
            import_aborted: false,
            import_last: false,
            handshake_deadline: None,
            stop_stage: None,
            reconnect_at: None,
            reconnect_attempt: 0,
            spawn_after_close: None,
        }
    }

    pub(crate) async fn run(mut self, mut rx: mpsc::Receiver<Msg>) {
        // WHY: the actor replays the journal from its first record, so the events of the
        // records the log already holds come again; they must not be appended twice. Same rule
        // as the offline build (`replay::build`): only events beyond the log's last cursor.
        if let Some(log) = self.event_log.as_ref() {
            match crate::replay::last_cursor(&log.paths()).await {
                Ok(c) => self.log_cursor = c,
                Err(e) => {
                    diag::persist_failed(&self.id, &e);
                    self.event_log = None;
                }
            }
        }
        loop {
            self.pump_ops();
            self.publish_snapshot();
            self.drive_conversation_source();
            let deadline = self.next_deadline();
            tokio::select! {
                r = opt_fut(&mut self.source) => {
                    self.source = None;
                    self.on_source(r);
                }
                change = next_change(&mut self.change_stream) => {
                    self.on_source_change(change);
                }
                item = next_record(&mut self.stream) => {
                    self.on_stream_item(item);
                    self.drain_ready();
                }
                msg = recv_import(
                    &mut self.import,
                    self.import_note.is_none() && !self.import_last
                ) => {
                    self.on_import_msg(msg);
                }
                r = opt_fut(&mut self.source_read) => {
                    self.on_source_read(r);
                }
                r = opt_fut(&mut self.inflight) => {
                    self.inflight = None;
                    self.on_op_done(r.0, r.1);
                }
                msg = rx.recv() => match msg {
                    Some(m) => self.on_msg(m),
                    None => break,
                },
                _ = sleep_until_opt(deadline) => self.on_timer(),
            }
        }
    }

    // ── sources and records ─────────────────────────────────────────────────

    fn drive_conversation_source(&mut self) {
        let Some(native_id) = self.core.snapshot().native_session_id.clone() else {
            return;
        };
        let Some(source) = self.conversation_source.clone() else {
            return;
        };
        if self.source_native_id.as_deref() != Some(native_id.as_str()) {
            self.source_native_id = Some(native_id.clone());
            self.source_stream_closed = false;
            self.change_stream = Some(source.changes(&native_id));
            self.pending_source_reads.clear();
            self.source_read = None;
            self.active_read = None;
            self.pending_read_revision = None;
            self.open_read_requested = false;
        } else if self.change_stream.is_none() && !self.source_stream_closed {
            self.change_stream = Some(source.changes(&native_id));
        }
        if !self.open_read_requested {
            self.enqueue_source_read(false, None);
            self.open_read_requested = true;
        }
        self.start_next_source_read();
    }

    fn enqueue_source_read(&mut self, external: bool, expected_revision: Option<Revision>) {
        if self.conversation_source.is_none() {
            return;
        }
        let Some(native_id) = self
            .source_native_id
            .clone()
            .or_else(|| self.core.snapshot().native_session_id.clone())
        else {
            return;
        };
        if let Some(rev) = expected_revision.as_ref() {
            if self.core.last_read_revision().is_some_and(|r| r == rev)
                || self.pending_read_revision.as_ref() == Some(rev)
                || self
                    .active_read
                    .as_ref()
                    .and_then(|r| r.expected_revision.as_ref())
                    == Some(rev)
                || self
                    .pending_source_reads
                    .iter()
                    .any(|r| r.expected_revision.as_ref() == Some(rev))
            {
                return;
            }
        } else if self
            .active_read
            .as_ref()
            .is_some_and(|r| r.expected_revision.is_none())
            || self
                .pending_source_reads
                .iter()
                .any(|r| r.expected_revision.is_none())
        {
            return;
        }
        self.pending_source_reads.push_back(SourceReadRequest {
            native_id,
            external,
            expected_revision,
        });
    }

    fn start_next_source_read(&mut self) {
        if self.source_read.is_some() {
            return;
        }
        let Some(req) = self.pending_source_reads.pop_front() else {
            return;
        };
        let Some(source) = self.conversation_source.clone() else {
            return;
        };
        let request = req.clone();
        let failed_req = req.clone();
        self.active_read = Some(req);
        self.source_read = Some(
            tokio::spawn(async move {
                let result = source.read(&request.native_id).await;
                SourceReadResult { request, result }
            })
            .map(move |r| match r {
                Ok(r) => r,
                Err(e) => SourceReadResult {
                    request: failed_req,
                    result: Err(SourceError::Failed(e.to_string())),
                },
            })
            .boxed(),
        );
    }

    /// Hint: whether a change from the harness likely came from outside the CLI. A change that
    /// arrives while a turn is running, or before the core has seen that turn end (requests in
    /// flight, pending replies, queued notes), is treated as ours and not external. The core
    /// still requires the read to contain at least one new item before it marks external
    /// activity.
    fn source_external(&self) -> bool {
        if self.core.snapshot().turn.is_some() {
            return false;
        }
        if self.inflight.is_some() || !self.pending.is_empty() {
            return false;
        }
        if self
            .outbox
            .iter()
            .any(|op| matches!(op, Op::Note { token: Some(_), .. }))
        {
            return false;
        }
        if !self.continuation.is_idle() {
            return false;
        }
        true
    }

    fn on_source_change(&mut self, change: Option<SourceChange>) {
        match change {
            Some(change) => {
                if self
                    .source_native_id
                    .as_deref()
                    .is_some_and(|id| id == change.native_id)
                {
                    let external = self.source_external();
                    self.enqueue_source_read(external, Some(change.revision));
                    self.start_next_source_read();
                }
            }
            None => {
                self.change_stream = None;
                self.source_stream_closed = true;
            }
        }
    }

    fn on_source_read(&mut self, res: SourceReadResult) {
        self.source_read = None;
        self.active_read = None;
        if self
            .source_native_id
            .as_deref()
            .is_some_and(|id| id != res.request.native_id)
        {
            self.start_next_source_read();
            return;
        }
        match res.result {
            Ok(conv) => {
                let rev = conv.revision.clone();
                if self.core.last_read_revision().is_some_and(|r| r == &rev)
                    || self.pending_read_revision.as_ref() == Some(&rev)
                {
                    self.start_next_source_read();
                    return;
                }

                let (delta, earlier) = self.core.unknown_items(&conv.items);
                let unchanged_facts = self
                    .core
                    .last_read_facts()
                    .is_some_and(|f| f == &conv.facts);
                if delta.is_empty() && unchanged_facts {
                    self.start_next_source_read();
                    return;
                }

                self.pending_read_revision = Some(rev.clone());
                self.push_op(Op::Note {
                    data: RuntimeNote::ConversationRead {
                        revision: rev,
                        items: delta,
                        earlier: Some(earlier),
                        facts: conv.facts,
                        external: res.request.external,
                    }
                    .to_value(),
                    token: None,
                    attach: false,
                });
            }
            Err(SourceError::NotFound(_)) => {}
            Err(SourceError::Failed(reason)) => {
                diag::conversation_read_failed(&self.id, &reason);
            }
        }
        self.start_next_source_read();
    }

    fn on_source(&mut self, s: Source) {
        match s {
            Source::Live(client, stream) => {
                self.client = Some(client);
                self.stream = Some(stream);
                self.stream_is_live = true;
                self.offline_state = None;
                self.live = false;
                self.attach_token = token();
                // An import under way belongs to the previous connection: the boundary starts
                // it again from what the journal holds.
                self.drop_import(false);
                // Requests of a previous connection: writes are re-derived from the owed queue
                // at the boundary; only requester notes survive.
                self.outbox
                    .retain(|op| matches!(op, Op::Note { token: Some(_), .. }));
                let data = RuntimeNote::Attach {
                    token: self.attach_token.clone(),
                }
                .to_value();
                self.outbox.push_front(Op::Note {
                    data,
                    token: None,
                    attach: true,
                });
                // A continue that was starting has its shim now: everybody who waited for it
                // is told, and the commands held behind it are journaled right after the
                // attach note, in the order they arrived (the generation's `start` note follows
                // at the boundary; the core applies them after it, as a replay does).
                let waiting = self.continuation.attached();
                for h in waiting.held {
                    self.journal_command(h.command, h.reply, h.intent, true);
                }
                for r in waiting.stops {
                    self.request_stop(r);
                }
            }
            Source::Offline(stream, state) => {
                self.stream = Some(stream);
                self.stream_is_live = false;
                self.offline_state = Some(state);
            }
            Source::Retry(reason) => {
                self.reconnect_attempt += 1;
                if self.reconnect_attempt > self.cfg.timeouts.reconnect_attempts {
                    diag::lost(&self.id, &reason);
                    // (Also ends a continue that was starting: see `lose`.)
                    self.lose(&format!("cannot reach the shim: {reason}"));
                    self.finish_loading();
                } else {
                    diag::retry(&self.id, self.reconnect_attempt, &reason);
                    let backoff = Duration::from_millis(50u64 << self.reconnect_attempt.min(6));
                    self.reconnect_at = Some(Instant::now() + backoff);
                }
            }
            Source::SpawnFailed(reason) => self.fail_continue(RuntimeError::Spawn(reason)),
        }
    }

    fn drain_ready(&mut self) {
        for _ in 0..DRAIN_BATCH {
            let Some(stream) = self.stream.as_mut() else {
                return;
            };
            match stream.next().now_or_never() {
                Some(item) => self.on_stream_item(item),
                None => return,
            }
        }
    }

    fn on_stream_item(&mut self, item: Option<Result<Record, ShimError>>) {
        match item {
            Some(Ok(rec)) => self.on_record(rec),
            Some(Err(ShimError::Lagged)) if self.stream_is_live => {
                self.stream = None;
                if let Some(c) = self.client.clone() {
                    self.source = Some(reattach_source(c, self.core.last_seq() + 1));
                }
            }
            Some(Err(ShimError::Replaced)) => {
                self.stream = None;
                self.drop_connection();
                self.lose("another controller attached to this session's shim");
                self.finish_loading();
            }
            Some(Err(e)) => {
                diag::stream_failed(&self.id, &e);
                self.stream_ended();
            }
            None => self.stream_ended(),
        }
    }

    fn stream_ended(&mut self) {
        self.stream = None;
        if self.stream_is_live {
            self.drop_connection();
            if self.core.process_ended() {
                // The journal is closed: every request still pending asked for a note that
                // never reached it (the connection ended with the note in flight or unsent),
                // and nothing can answer it any more.
                self.answer_unreached();
                self.finish_loading();
                // The old shim is gone (its connection closed after it let go of the lock and
                // the endpoint name): the continue that waited for that can start its shim.
                if let Some(spec) = self.spawn_after_close.take() {
                    self.source = Some(self.new_shim_source(spec));
                }
                return;
            }
            // The shim went away without us seeing `exited`: find out what happened.
            self.source = Some(adopt_source(
                self.dir.clone(),
                self.cfg.session_run_dir(&self.dir),
                self.core.last_seq() + 1,
            ));
        } else {
            let state = self.offline_state.take();
            if self.continuation.is_starting() {
                // The new shim had already finished when we looked for it: we never attached,
                // so nothing could be journaled for anybody who waited; its journal (read just
                // now) shows how it ended.
                let how = describe_end(&self.core.snapshot().phase);
                self.fail_continue(RuntimeError::Spawn(format!(
                    "the new process had already ended before the runtime could attach to it ({how})"
                )));
            }
            if !self.core.process_ended() {
                let reason = match state {
                    Some(ShimState::Exited(_)) => {
                        "the journal ends without the exit record the shim reported"
                    }
                    _ => "the shim is gone and the journal has no exit record",
                };
                self.lose(reason);
            }
            self.finish_loading();
        }
    }

    fn drop_connection(&mut self) {
        self.client = None;
        self.inflight = None;
        self.drop_import(false);
        self.live = false;
        self.handshake_deadline = None;
        self.stop_stage = None;
        if let Some(waiting) = self.continuation.connection_lost() {
            // What was journaled into the new shim's window before the core saw its `spawned`
            // record will not be applied: say so instead of waiting for the deadline.
            let why = "the new process's shim went away before the process started";
            for r in waiting {
                let _ = r.send(Err(RuntimeError::Spawn(why.into()))); // requester may have given up
            }
            self.fail_pending(why);
        }
    }

    fn lose(&mut self, reason: &str) {
        // A continue that cannot reach its shim ends here, with everybody who waited for it.
        self.fail_continue(RuntimeError::Spawn(format!(
            "could not reach the new process: {reason}"
        )));
        self.drop_import(false);
        let events = self.core.mark_lost(reason);
        if !events.is_empty() {
            self.snapshot_dirty = true;
            self.append_log(&events, &[]);
            self.publish(events);
        }
        self.fail_pending(reason);
        self.handshake_deadline = None;
        self.stop_stage = None;
    }

    /// A continue that was starting ended without a new process the runtime can talk to: the
    /// requests that asked for it get `error`; the commands held behind it were never journaled
    /// and get [`CommandError::ContinueFailed`] saying why.
    fn fail_continue(&mut self, error: RuntimeError) {
        self.spawn_after_close = None;
        let waiting = self.continuation.failed();
        for r in waiting.continues {
            let _ = r.send(Err(error.clone())); // requester may have given up
        }
        for h in waiting.held {
            self.refuse(
                &h.intent,
                h.reply,
                CommandError::ContinueFailed {
                    reason: error.to_string(),
                    blocked: None,
                },
            );
        }
        for r in waiting.stops {
            // There is no process: what a stop wants.
            let _ = r.send(Ok(())); // requester may have given up
        }
    }

    fn fail_pending(&mut self, reason: &str) {
        self.outbox.clear();
        let pending: Vec<Pending> = self.pending.drain().map(|(_, p)| p).collect();
        for p in pending {
            self.answer_not_running(p, reason);
        }
    }

    fn finish_loading(&mut self) {
        if !self.loading {
            return;
        }
        self.loading = false;
        self.snapshot_dirty = true;
        self.mark_log_ready();
        // Handled here, in arrival order and before any later record, so that their notes are
        // queued before the next `pump_ops` (see `run`).
        let deferred: Vec<Msg> = self.deferred.drain(..).collect();
        for m in deferred {
            self.on_msg(m);
        }
        // Only now is it known whether a continue is under way: a deferred Continue has
        // started (or is starting) the next generation, which unseals the log before its shim
        // can grow the journal. Sealing then would land after that unseal and leave the log
        // sealed while live.
        if let Some(seq) = self.seal_when_loaded.take() {
            if self.continuation.is_idle() && self.spawn_after_close.is_none() {
                self.seal_log(seq);
            }
        }
    }

    /// Declares the event log complete: the actor has applied the journal up to its end, so
    /// everything the log must hold is in it or queued ahead of this message. Readers wait for it.
    fn mark_log_ready(&mut self) {
        let Some(log) = self.event_log.as_ref() else {
            return;
        };
        if let Err(e) = log.mark_ready() {
            diag::persist_failed(&self.id, &e);
            self.event_log = None;
        }
    }

    fn on_record(&mut self, rec: Record) {
        let mut conversation_read_revision = None;
        if let wasit_shim::Kind::Note = rec.kind {
            if let NoteKind::Runtime(RuntimeNote::ConversationRead { revision, .. }) =
                classify(&rec.data)
            {
                conversation_read_revision = Some(revision);
            }
        }
        let mut out = self.core.apply(&rec);
        // Diagnostics for what this record changed: only a record applied live is new; a replay
        // of the journal makes the same facts again.
        if self.live {
            for fact in &out.gate_facts {
                diag::gate_fact(&self.id, fact);
            }
        }
        self.snapshot_dirty = true;
        for (id, bytes) in std::mem::take(&mut out.blobs) {
            crate::media::write_blob(&self.dir, id, bytes);
        }
        let resolved = out.resolved;
        let continued = if out.spawned {
            // A new process generation: an import given up on may go on with it.
            self.import_aborted = false;
            self.enqueue_source_read(false, None);
            // The core shows the new generation now.
            self.continuation.spawned()
        } else {
            Vec::new()
        };
        self.append_log(&out.events, &out.earlier);
        if !out.events.is_empty() {
            self.publish(out.events);
        }
        // Requesters answered below see the state their request produced.
        self.publish_snapshot();
        for r in continued {
            // The new process is up and attached, and the snapshot shows it.
            let _ = r.send(Ok(())); // requester may have given up
        }
        if let Some(revision) = conversation_read_revision {
            if self.pending_read_revision.as_ref() == Some(&revision) {
                self.pending_read_revision = None;
            }
        }
        for (tok, status) in resolved {
            if let Some(p) = self.pending.remove(&tok) {
                match p.reply {
                    Reply::Command(r) => {
                        let result = match status.into_result() {
                            // The process the command waited for ended before it started.
                            Err(CommandError::NotRunning { reason }) if p.continued => {
                                Err(CommandError::ContinueFailed {
                                    reason,
                                    blocked: None,
                                })
                            }
                            other => other,
                        };
                        let _ = r.send(result); // requester may have given up
                    }
                    Reply::Stop(r) => {
                        let _ = r.send(Ok(())); // requester may have given up
                    }
                }
            }
        }
        if self.live {
            for w in out.writes {
                self.push_op(Op::Write(w));
            }
            if out.close_stdin {
                self.push_op(Op::Close);
            }
            if out.started {
                self.arm_handshake();
            }
            if out.stop_applied {
                self.arm_stop();
            }
        }
        if out.attach.as_deref() == Some(self.attach_token.as_str()) {
            self.on_boundary();
        }
        if out.exited {
            // The history that was arriving will not, from this process.
            self.drop_import(false);
            self.answer_refused_notes();
            self.handshake_deadline = None;
            self.stop_stage = None;
            self.outbox
                .retain(|op| matches!(op, Op::Note { token: Some(_), .. }));
            // While loading, the seal waits for `finish_loading` (see there); a live exit seals
            // at once.
            if self.loading {
                self.seal_when_loaded = Some(rec.seq);
            } else {
                self.seal_log(rec.seq);
            }
            self.finish_loading();
        }
        if !self.core.handshake_pending() {
            self.handshake_deadline = None;
        }
        let native = self.core.snapshot().native_session_id.clone();
        if native.is_some() && native != self.file.native_session_id {
            self.file.native_session_id = native;
            self.save_file(None);
        }
        self.maybe_start_import();
    }

    // ── earlier history ─────────────────────────────────────────────────────

    /// Start (or carry on) reading the agent's file for the conversation's earlier history when
    /// the journal says it is being loaded that way and this actor is the one that can write the
    /// result into it. The session is not held back: the file is read on the blocking pool and
    /// its chunks are journaled one at a time, only when nothing else waits for the shim.
    fn maybe_start_import(&mut self) {
        if self.import.is_some() {
            // One whose last note is journaled stays until the journal shows it ended: the
            // note is read back a moment after it was sent, and the core says "loading" until
            // then.
            if self.import_last && self.import_note.is_none() && self.core.earlier_work().is_none()
            {
                self.drop_import(false);
            }
            return;
        }
        if !self.live || self.import_aborted {
            return;
        }
        let Some(work) = self.core.earlier_work() else {
            return;
        };
        self.import = Some(crate::history::spawn(
            self.desc.clone(),
            self.cfg.history,
            work,
        ));
    }

    /// Stop the import: its channel is dropped (the reader ends at its next send) and its
    /// pending note is forgotten. `aborted`: do not start it again in this process generation.
    fn drop_import(&mut self, aborted: bool) {
        self.import = None;
        self.import_note = None;
        self.import_last = false;
        if aborted {
            self.import_aborted = true;
        }
    }

    /// The import has a note for the journal.
    fn on_import_msg(&mut self, msg: Option<ImportMsg>) {
        let (note, last) = match msg {
            Some(ImportMsg::Chunk { first, events }) => (
                RuntimeNote::EarlierChunk { first, events }.to_value(),
                false,
            ),
            Some(ImportMsg::End(report)) => (RuntimeNote::EarlierEnd { report }.to_value(), true),
            Some(ImportMsg::Failed(reason)) => {
                (RuntimeNote::EarlierFailed { reason }.to_value(), true)
            }
            // The reading stopped without a word (its thread died): say that.
            None => (
                RuntimeNote::EarlierFailed {
                    reason: crate::wire::EarlierUnavailable::Failed {
                        detail: "the import stopped without finishing".into(),
                    },
                }
                .to_value(),
                true,
            ),
        };
        self.import_last = last;
        self.import_note = Some(note);
    }

    /// We read our own `attach` note: everything before it was history.
    fn on_boundary(&mut self) {
        self.live = true;
        self.reconnect_attempt = 0;
        let owed: Vec<String> = self.core.owed().cloned().collect();
        for w in owed {
            self.push_op(Op::Write(w));
        }
        if self.core.close_owed() {
            self.push_op(Op::Close);
        }
        if self.core.awaiting_start() {
            let data = RuntimeNote::Start {
                spec: Box::new(self.pending_spec.clone()),
                trace: self.start_trace.clone(),
                earlier: self.start_earlier.clone(),
            }
            .to_value();
            self.push_op(Op::Note {
                data,
                token: None,
                attach: false,
            });
        }
        if self.core.handshake_pending() {
            self.arm_handshake();
        }
        if self.core.stop_requested() && self.core.process_running() {
            self.arm_stop();
        }
        self.finish_loading();
    }

    fn arm_handshake(&mut self) {
        if let Some(t) = self.core.start_t() {
            if self.core.handshake_pending() {
                self.handshake_deadline =
                    Some(deadline_from_journal(t, self.cfg.timeouts.handshake));
            }
        }
    }

    fn arm_stop(&mut self) {
        if self.stop_stage.is_none() {
            self.stop_stage = Some((
                Instant::now() + self.cfg.timeouts.stop_grace,
                StopStage::CloseStdin,
            ));
        }
    }

    fn publish(&mut self, events: Vec<SessionEvent>) {
        // The snapshot first: a subscriber that reads the snapshot on an event must see a
        // state at least as new as that event.
        self.publish_snapshot();
        for e in &events {
            self.subs.retain(|s| s.offer(e.clone()));
        }
        if let Some(max) = events.iter().map(|e| e.cursor).max() {
            self.last_published = self.last_published.max(max);
        }
    }

    fn publish_snapshot(&mut self) {
        if !self.snapshot_dirty {
            return;
        }
        if self.loading && !self.snapshot_tx.borrow().loaded {
            // An adopted session is still being rebuilt from its journal: what the core shows
            // now is a placeholder (and says `loaded`). The snapshot stays as it is, `loaded:
            // false`, until `finish_loading` publishes the rebuilt one.
            return;
        }
        self.snapshot_dirty = false;
        let snap = Arc::new(self.core.snapshot().clone());
        self.snapshot_tx.send_replace(snap.clone());
        (self.notify)(&snap);
    }

    fn append_log(&mut self, events: &[SessionEvent], earlier: &[SessionEvent]) {
        let skip = self.log_cursor;
        let events: Vec<SessionEvent> =
            events.iter().filter(|e| e.cursor > skip).cloned().collect();
        let earlier: Vec<SessionEvent> = earlier
            .iter()
            .filter(|e| e.cursor > skip)
            .cloned()
            .collect();
        if events.is_empty() && earlier.is_empty() {
            return;
        }
        if let Some(log) = self.event_log.as_ref() {
            if let Err(e) = log.append(events, earlier) {
                diag::persist_failed(&self.id, &e);
                self.event_log = None;
            }
        }
    }

    fn seal_log(&mut self, last_seq: u64) {
        let Some(log) = self.event_log.as_ref() else {
            return;
        };
        let snapshot = self.core.snapshot().clone();
        let journal_len = std::fs::metadata(self.dir.join("journal.ndjson"))
            .map(|m| m.len())
            .unwrap_or(0);
        if let Err(e) = log.seal(snapshot, journal_len, last_seq) {
            diag::persist_failed(&self.id, &e);
            self.event_log = None;
        }
    }

    // ── shim requests ───────────────────────────────────────────────────────

    fn push_op(&mut self, op: Op) {
        if self.outbox.len() >= MAX_OUTBOX {
            diag::outbox_overflow(&self.id);
            if let Some(Op::Note { token: Some(t), .. }) = self.outbox.pop_front() {
                if let Some(p) = self.pending.remove(&t) {
                    self.answer_busy(p);
                }
            }
        }
        self.outbox.push_back(op);
    }

    fn pump_ops(&mut self) {
        if self.inflight.is_some() {
            return;
        }
        let Some(client) = self.client.clone() else {
            return;
        };
        let op = match self.outbox.pop_front() {
            Some(op) => op,
            // Nothing else waits: the next piece of the earlier history may go.
            None if self.live => match self.import_note.take() {
                Some(data) => Op::Earlier(data),
                None => return,
            },
            None => return,
        };
        self.inflight = Some(
            async move {
                let r = match &op {
                    Op::Note { data, .. } | Op::Earlier(data) => client.note(data.clone()).await,
                    Op::Write(line) => client.write(line).await,
                    Op::Close => client.close_stdin().await,
                    Op::Signal(sig) => client.signal(*sig).await,
                };
                (op, r)
            }
            .boxed(),
        );
    }

    fn on_op_done(&mut self, op: Op, r: Result<u64, ShimError>) {
        let Err(e) = r else {
            return;
        };
        match op {
            Op::Earlier(_) => {
                diag::op_refused(&self.id, "earlier", &e);
                // The history stops here, and the journal says so: the shim that refused this
                // note takes (or has taken) the process down, which ends the import there; when
                // it is only this note, the failure is journaled in its place.
                self.drop_import(true);
                self.push_op(Op::Note {
                    data: RuntimeNote::EarlierFailed {
                        reason: crate::wire::EarlierUnavailable::Failed {
                            detail: "the shim refused a note of the earlier history".into(),
                        },
                    }
                    .to_value(),
                    token: None,
                    attach: false,
                });
            }
            Op::Note { token: Some(t), .. } => {
                if let Some(mut p) = self.pending.remove(&t) {
                    if p.continued {
                        // Handed to the shim of a continue, which refused: its process is gone.
                        // How it ended is in the journal; the answer waits for that record
                        // (unless the core has it already).
                        if !self.continuation.is_attached() && self.core.process_ended() {
                            self.answer_ended_before_prompt(p);
                        } else {
                            p.note_failed = Some(e.to_string());
                            self.pending.insert(t, p);
                        }
                    } else {
                        self.answer_not_running(p, &e.to_string());
                    }
                }
            }
            Op::Note { attach: true, .. } => {
                diag::op_refused(&self.id, "attach", &e);
            }
            Op::Note { .. } => {
                diag::op_refused(&self.id, "note", &e);
            }
            Op::Write(_) => {
                diag::op_failed(&self.id, "write", None, &e);
            }
            Op::Close => {
                diag::op_refused(&self.id, "close", &e);
            }
            Op::Signal(sig) => {
                diag::op_failed(&self.id, "signal", Some(sig.as_str()), &e);
            }
        }
    }

    // ── timers ──────────────────────────────────────────────────────────────

    fn next_deadline(&self) -> Option<Instant> {
        [
            self.handshake_deadline,
            self.stop_stage.map(|(t, _)| t),
            self.reconnect_at,
            self.pending.values().map(|p| p.deadline).min(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn on_timer(&mut self) {
        let now = Instant::now();
        if self.handshake_deadline.is_some_and(|d| d <= now) {
            self.handshake_deadline = None;
            if self.core.handshake_pending() && self.live {
                let after_ms = self.cfg.timeouts.handshake.as_millis() as u64;
                self.push_op(Op::Note {
                    data: RuntimeNote::HandshakeTimeout { after_ms }.to_value(),
                    token: None,
                    attach: false,
                });
                self.push_op(Op::Signal(Sig::Term));
                self.stop_stage = Some((now + self.cfg.timeouts.stop_grace, StopStage::Kill));
            }
        }
        if let Some((t, stage)) = self.stop_stage {
            if t <= now {
                let grace = self.cfg.timeouts.stop_grace;
                self.stop_stage = None;
                if self.core.process_running() && self.client.is_some() {
                    match stage {
                        StopStage::CloseStdin => {
                            self.push_op(Op::Close);
                            self.stop_stage = Some((now + grace, StopStage::Term));
                        }
                        StopStage::Term => {
                            self.push_op(Op::Signal(Sig::Term));
                            self.stop_stage = Some((now + grace, StopStage::Kill));
                        }
                        StopStage::Kill => self.push_op(Op::Signal(Sig::Kill)),
                    }
                }
            }
        }
        if self.reconnect_at.is_some_and(|t| t <= now) {
            self.reconnect_at = None;
            self.source = Some(adopt_source(
                self.dir.clone(),
                self.cfg.session_run_dir(&self.dir),
                self.core.last_seq() + 1,
            ));
        }
        let expired: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(k, _)| k.clone())
            .collect();
        for k in expired {
            if let Some(p) = self.pending.remove(&k) {
                // The note may still be journaled and applied later: the trail shows it.
                if let Some(i) = &p.intent {
                    diag::command_timeout(&self.id, i);
                }
                match p.reply {
                    Reply::Command(r) => {
                        let _ = r.send(Err(CommandError::Timeout)); // requester may have given up
                    }
                    Reply::Stop(r) => {
                        let _ = r.send(Err(RuntimeError::Timeout(
                            "the stop request was not journaled in time".into(),
                        ))); // requester may have given up
                    }
                }
            }
        }
    }

    // ── mailbox ─────────────────────────────────────────────────────────────

    fn on_msg(&mut self, msg: Msg) {
        match msg {
            Msg::Subscribe { reply } => {
                let r = self.subscribe();
                let _ = reply.send(r); // requester may have given up
            }
            m if self.loading => {
                if self.deferred.len() >= MAX_PENDING {
                    self.answer_msg_busy(m);
                } else {
                    self.deferred.push_back(m);
                }
            }
            Msg::Command {
                command,
                trace,
                reply,
            } => self.command(command, trace, reply),
            Msg::Gate { op, reply } => self.gate(op, reply),
            Msg::LocalShell { shell, reply } => self.local_shell(*shell, reply),
            Msg::Stop { reply } => {
                if let Some(w) = self.continuation.waiting() {
                    // The process this stops is not there yet: the stop is journaled as soon as
                    // its shim is attached (or answered, if it never is).
                    w.stops.push(reply);
                } else if !self.takes_commands() {
                    let _ = reply.send(Ok(())); // requester may have given up
                } else {
                    self.request_stop(reply);
                }
            }
            Msg::Continue { reply } => self.continue_session(reply),
            Msg::Rename { name, reply } => {
                self.file.display_name = name.clone();
                // The reply is sent by the writer once `session.json` holds the new name:
                // a rename that returned survives a restart.
                self.save_file(Some(reply));
                self.core.set_display_name(name);
                self.snapshot_dirty = true;
                self.publish_snapshot();
            }
        }
    }

    /// Journal a stop of the running process; the reply comes when the core applies it.
    fn request_stop(&mut self, reply: UnitReply) {
        if self.pending.len() >= MAX_PENDING {
            let _ = reply.send(Err(RuntimeError::Busy("too many pending requests".into())));
            return;
        }
        let tok = token();
        self.push_op(Op::Note {
            data: RuntimeNote::Stop { token: tok.clone() }.to_value(),
            token: Some(tok.clone()),
            attach: false,
        });
        self.pending.insert(
            tok,
            Pending {
                reply: Reply::Stop(reply),
                continued: false,
                note_failed: None,
                deadline: Instant::now() + self.cfg.timeouts.command,
                intent: None,
            },
        );
    }

    /// Queue a write of the actor's copy of `session.json`; `done` is answered once it is on disk.
    fn save_file(&mut self, done: Option<oneshot::Sender<Result<(), RuntimeError>>>) {
        let sent = self.file_tx.send(Persist {
            file: self.file.clone(),
            done,
        });
        if let Err(mpsc::error::SendError(Persist {
            done: Some(done), ..
        })) = sent
        {
            let _ = done.send(Err(RuntimeError::Io("session.json writer stopped".into())));
            // requester may have given up
        }
    }

    fn command(&mut self, command: Command, trace: Option<TraceId>, reply: CommandReply) {
        let intent = Intent::new(command.name(), trace);
        let caps = self.desc.capabilities();
        let unsupported = match &command {
            Command::Interrupt => !caps.interrupt,
            Command::SetModel { .. } => !caps.set_model,
            Command::SetMode { .. } => !caps.set_mode,
            Command::RunSlash { .. } => !caps.slash_commands,
            Command::StopTask { .. } => !caps.stop_task,
            Command::SteerSubagent { .. } => !caps.subagents.steer,
            Command::Compact => !caps.compact,
            Command::RunShell { .. } => !caps.run_shell,
            _ => false,
        };
        if unsupported {
            self.refuse(
                &intent,
                reply,
                CommandError::Unsupported {
                    operation: command.name().to_string(),
                },
            );
            return;
        }
        // Compacting rewrites the context a running turn reads: it waits for the session to be
        // idle, as a fork does.
        if matches!(command, Command::Compact) && self.core.snapshot().phase.is_busy() {
            self.refuse(&intent, reply, CommandError::Busy);
            return;
        }
        if matches!(command, Command::Shutdown) {
            self.refuse(
                &intent,
                reply,
                CommandError::Rejected {
                    reason: "use sessions.stop to end a session".into(),
                },
            );
            return;
        }
        if !self.takes_commands() {
            if continues_the_session(&command) {
                self.continue_for(command, reply, intent);
            } else {
                // Nothing can be journaled while no process runs, so an answer is refused here
                // (a running session journals it: the core then says what became of it).
                if let Some((request_id, reason)) = self.core.answers_withdrawn(&command) {
                    diag::answer_rejected(&self.id, &request_id, "withdrawn");
                    let err = CommandError::GateWithdrawn {
                        request_id,
                        reason: Some(reason),
                    };
                    self.refuse(&intent, reply, err);
                    return;
                }
                if let Some(request_id) = answer_request_id(&command) {
                    diag::answer_rejected(&self.id, request_id, "not_running");
                }
                let reason = format!("the session is {}", self.core.snapshot().phase.name());
                self.refuse(&intent, reply, CommandError::NotRunning { reason });
            }
            return;
        }
        // A prompt journaled into the window of a continue is part of that continue: if its
        // process is gone, that is the continue's failure.
        let continued = self.continuation.is_attached() && continues_the_session(&command);
        self.journal_command(command, reply, intent, continued);
    }

    /// The journal takes commands for a process: the core shows one running, or the shim of a
    /// continue is attached (its `spawned` record is the next thing the core will apply).
    fn takes_commands(&self) -> bool {
        self.core.process_running() || self.continuation.is_attached()
    }

    /// Journal `command` as a note; its result is delivered when the note comes back through the
    /// journal and the core applies it, exactly as a replay will.
    fn journal_command(
        &mut self,
        command: Command,
        reply: CommandReply,
        intent: Intent,
        continued: bool,
    ) {
        if self.pending.len() >= MAX_PENDING {
            self.refuse(&intent, reply, CommandError::Busy);
            return;
        }
        let tok = token();
        self.push_op(Op::Note {
            data: RuntimeNote::Command {
                token: tok.clone(),
                command,
                trace: intent.trace.clone(),
            }
            .to_value(),
            token: Some(tok.clone()),
            attach: false,
        });
        self.pending.insert(
            tok,
            Pending {
                reply: Reply::Command(reply),
                continued,
                note_failed: None,
                deadline: Instant::now() + self.cfg.timeouts.command,
                intent: Some(intent),
            },
        );
    }

    /// A command that continues an ended session as its first step: starts the continue unless
    /// one is under way, and holds the command until its shim is attached. Nothing is journaled
    /// for the command until then; if the continue cannot start, the sender gets
    /// [`CommandError::ContinueFailed`] and the session is as it was.
    fn continue_for(&mut self, command: Command, reply: CommandReply, intent: Intent) {
        if self.pending.len() + self.continuation.held() >= MAX_PENDING {
            self.refuse(&intent, reply, CommandError::Busy);
            return;
        }
        if self.continuation.is_idle() {
            if let Err(refused) = self.begin_continue() {
                let err = if refused.blocked == Some(NotContinuable::NotEnded) {
                    // No process is shown, but nothing has ended either (the journal has no
                    // record of a process yet): there is nothing to continue.
                    CommandError::NotRunning {
                        reason: format!("the session is {}", self.core.snapshot().phase.name()),
                    }
                } else {
                    CommandError::ContinueFailed {
                        reason: refused.error.to_string(),
                        blocked: refused.blocked,
                    }
                };
                self.refuse(&intent, reply, err);
                return;
            }
        }
        if let Some(w) = self.continuation.waiting() {
            w.held.push(Held {
                command,
                reply,
                intent,
            });
        }
    }

    /// Answers a command-like request that cannot be journaled, and records that it was refused.
    fn refuse(&self, intent: &Intent, reply: CommandReply, err: CommandError) {
        diag::command_refused(&self.id, intent, &err);
        let _ = reply.send(Err(err)); // requester may have given up
    }

    /// A journaled-note request whose note could not be journaled: the session is not running.
    fn answer_not_running(&self, p: Pending, reason: &str) {
        match p.reply {
            Reply::Command(r) => {
                let err = if p.continued {
                    CommandError::ContinueFailed {
                        reason: reason.to_string(),
                        blocked: None,
                    }
                } else {
                    CommandError::NotRunning {
                        reason: reason.to_string(),
                    }
                };
                if let Some(i) = &p.intent {
                    diag::command_refused(&self.id, i, &err);
                }
                let _ = r.send(Err(err)); // requester may have given up
            }
            Reply::Stop(r) => {
                // The process is gone, which is what a stop wants.
                let _ = r.send(Ok(())); // requester may have given up
            }
        }
    }

    /// A command held behind a continue could not be given to the new process: it ended first.
    fn answer_ended_before_prompt(&self, p: Pending) {
        let how = describe_end(&self.core.snapshot().phase);
        self.answer_not_running(
            p,
            &format!("the new process ended before it could be given the command ({how})"),
        );
    }

    /// The core applied the exit of a process some held command could not be given to.
    fn answer_refused_notes(&mut self) {
        let refused: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, p)| p.note_failed.is_some())
            .map(|(t, _)| t.clone())
            .collect();
        for t in refused {
            if let Some(p) = self.pending.remove(&t) {
                self.answer_ended_before_prompt(p);
            }
        }
    }

    /// The process ended and its shim closed the journal: every request that is still pending
    /// had a note that did not reach it, and the requests queued behind them never will. Each is
    /// answered with how the process ended (the continue's failure for a held prompt).
    fn answer_unreached(&mut self) {
        self.outbox.clear();
        let how = describe_end(&self.core.snapshot().phase);
        let pending: Vec<Pending> = self.pending.drain().map(|(_, p)| p).collect();
        for p in pending {
            if p.continued {
                self.answer_ended_before_prompt(p);
            } else {
                self.answer_not_running(
                    p,
                    &format!("the process ended before the request reached it ({how})"),
                );
            }
        }
    }

    fn answer_busy(&self, p: Pending) {
        match p.reply {
            Reply::Command(r) => {
                if let Some(i) = &p.intent {
                    diag::command_refused(&self.id, i, &CommandError::Busy);
                }
                let _ = r.send(Err(CommandError::Busy)); // requester may have given up
            }
            Reply::Stop(r) => {
                let _ = r.send(Err(RuntimeError::Busy("request queue overflow".into())));
                // requester may have given up
            }
        }
    }

    /// A message that arrived while the session loads and could not even be deferred.
    fn answer_msg_busy(&self, m: Msg) {
        match m {
            Msg::Command {
                command,
                trace,
                reply,
            } => self.refuse(
                &Intent::new(command.name(), trace),
                reply,
                CommandError::Busy,
            ),
            Msg::Gate { op, reply } => {
                self.refuse(&Intent::new(op.name(), None), reply, CommandError::Busy)
            }
            Msg::LocalShell { reply, .. } => {
                self.refuse(&Intent::new("local_shell", None), reply, CommandError::Busy)
            }
            Msg::Stop { reply } | Msg::Continue { reply } | Msg::Rename { reply, .. } => {
                let _ = reply.send(Err(RuntimeError::Busy("session is loading".into())));
                // requester may have given up
            }
            Msg::Subscribe { .. } => {}
        }
    }

    fn gate(&mut self, op: GateOp, reply: CommandReply) {
        let intent = Intent::new(op.name(), None);
        if !self.core.process_running() {
            let reason = format!("the session is {}", self.core.snapshot().phase.name());
            self.refuse(&intent, reply, CommandError::NotRunning { reason });
            return;
        }
        if self.pending.len() >= MAX_PENDING {
            self.refuse(&intent, reply, CommandError::Busy);
            return;
        }
        let tok = token();
        let data = match op {
            GateOp::Raise(gate, binding) => RuntimeNote::RaiseGate {
                token: tok.clone(),
                gate: Box::new(gate),
                binding,
            },
            GateOp::Resolve { request_id, reason } => RuntimeNote::ResolveGate {
                token: tok.clone(),
                request_id,
                reason,
            },
        }
        .to_value();
        self.push_op(Op::Note {
            data,
            token: Some(tok.clone()),
            attach: false,
        });
        self.pending.insert(
            tok,
            Pending {
                reply: Reply::Command(reply),
                continued: false,
                note_failed: None,
                deadline: Instant::now() + self.cfg.timeouts.command,
                intent: Some(intent),
            },
        );
    }

    /// Journal a host-run shell command. Refused when no process runs, like an external gate:
    /// the shim that journals the note is gone (or refuses it) once the process has ended.
    fn local_shell(&mut self, shell: LocalShellRecord, reply: CommandReply) {
        let intent = Intent::new("local_shell", None);
        if !self.core.process_running() {
            let reason = format!("the session is {}", self.core.snapshot().phase.name());
            self.refuse(&intent, reply, CommandError::NotRunning { reason });
            return;
        }
        if self.pending.len() >= MAX_PENDING {
            self.refuse(&intent, reply, CommandError::Busy);
            return;
        }
        let tok = token();
        let LocalShellRecord {
            command,
            cwd,
            exit_code,
            output,
            output_truncated,
        } = shell;
        self.push_op(Op::Note {
            data: RuntimeNote::LocalShell {
                token: tok.clone(),
                command,
                cwd,
                exit_code,
                output,
                output_truncated,
            }
            .to_value(),
            token: Some(tok.clone()),
            attach: false,
        });
        self.pending.insert(
            tok,
            Pending {
                reply: Reply::Command(reply),
                continued: false,
                note_failed: None,
                deadline: Instant::now() + self.cfg.timeouts.command,
                intent: Some(intent),
            },
        );
    }

    /// `sessions.continue`: the new process is up and attached when this answers `Ok`. A
    /// continue already under way is joined, not refused.
    fn continue_session(&mut self, reply: UnitReply) {
        match &self.continuation {
            Continuation::Starting(_) => {
                if let Some(w) = self.continuation.waiting() {
                    w.continues.push(reply);
                }
            }
            Continuation::Attached(_) => {
                // The new shim is attached; the journal shows its process next.
                let _ = self.continuation.join_attached(reply);
            }
            Continuation::Idle => match self.begin_continue() {
                Ok(()) => {
                    if let Some(w) = self.continuation.waiting() {
                        w.continues.push(reply);
                    }
                }
                Err(refused) => {
                    let _ = reply.send(Err(refused.error)); // requester may have given up
                }
            },
        }
    }

    /// Start a new process generation of an ended session: the runtime's rule says whether it
    /// can be, and how (resume the agent's conversation if it holds it, else start it fresh under
    /// the id chosen for it), from the session's facts alone. On `Ok` the continuation is
    /// `Starting` and the shim is being spawned; the caller adds who waits for it.
    fn begin_continue(&mut self) -> Result<(), ContinueRefused> {
        let plan = self.core.continue_plan().map_err(|blocked| {
            let error = match blocked {
                NotContinuable::NotEnded => {
                    RuntimeError::InvalidState("the session is still running".into())
                }
                NotContinuable::Loading => {
                    RuntimeError::InvalidState("the session is still loading".into())
                }
                NotContinuable::AgentCannotResume => RuntimeError::Unsupported(format!(
                    "driver {} cannot resume sessions",
                    self.desc.id()
                )),
                NotContinuable::NoConversationId => RuntimeError::InvalidState(
                    "the CLI never reported a native session id; nothing to resume".into(),
                ),
                NotContinuable::NothingSaved => RuntimeError::InvalidState(
                    "the agent has not saved this conversation yet (it saves it with its first \
                     message), so there is nothing to resume"
                        .into(),
                ),
            };
            ContinueRefused {
                error,
                blocked: Some(blocked),
            }
        })?;
        // The previous generation's shim may still be on its way out (its last records are
        // synced, then it lets go of the endpoint and of `shim.lock`, in that order, and only
        // then closes its connections). The new shim takes the same lock and the same endpoint
        // name, so it starts when the old connection has ended: the end of the stream is what
        // says the old shim is gone. A finished shim's journal file has nothing to wait for.
        let old_shim_closing = self.stream.is_some() && self.stream_is_live;
        if self.stream.is_some() && !old_shim_closing {
            self.stream = None;
            self.drop_connection();
        }
        if self.source.is_some() {
            return Err(ContinueRefused::state(
                NotContinuable::Loading,
                "the session is still being read",
            ));
        }
        // One owner of the connection: a reconnect scheduled for the previous process has no
        // process to reach any more.
        self.reconnect_at = None;
        let mut spec = self.file.spec.clone();
        // The first prompt belongs to the first generation (its `start` note); a continued
        // session starts without one.
        spec.first_prompt = None;
        match plan {
            ContinuePlan::Resume(id) => {
                spec.resume = ResumeMode::Resume(id);
                spec.native_session_id = None;
                // The conversation has its title; the user may have renamed the session since.
                spec.name = None;
            }
            ContinuePlan::StartFresh(id) => {
                // The agent never stored the conversation: it starts now, under the id chosen for
                // it, and gets the session's name as it is today.
                spec.resume = ResumeMode::Fresh;
                spec.native_session_id = Some(id);
                spec.name = self.file.display_name.clone();
            }
        }
        // A session created before session ids gets one now: the new generation's protocol
        // starts fresh, so its lines may differ from the old generation's.
        if spec.session_id.is_none() {
            spec.session_id = Some(self.id.to_string());
        }
        let shim_spec =
            store::shim_spec(&self.cfg, self.desc.as_ref(), &self.dir, &spec).map_err(|error| {
                ContinueRefused {
                    error,
                    blocked: None,
                }
            })?;
        self.pending_spec = spec.clone();
        // The trace of the request that created the session belongs to its first generation, and
        // so does the plan for the conversation's earlier history (an interrupted one is
        // continued from the journal's own state).
        self.start_trace = None;
        if self.core.earlier_decided() {
            self.start_earlier = None;
            self.file.earlier = None;
        }
        self.file.spec = spec;
        self.save_file(None);
        self.reconnect_attempt = 0;
        self.continuation.begin();
        if old_shim_closing {
            self.spawn_after_close = Some(shim_spec);
        } else {
            self.source = Some(self.new_shim_source(shim_spec));
        }
        Ok(())
    }

    /// The source that spawns a new process generation's shim. The event log was sealed when
    /// the previous generation exited; it is unsealed before the new shim can grow the journal.
    /// The wait is part of the source future, polled by `run` like any other source, so the
    /// actor keeps handling records and messages while the log writer works.
    fn new_shim_source(&mut self, spec: wasit_shim::ShimSpec) -> BoxFuture<'static, Source> {
        let from = self.core.last_seq() + 1;
        let unsealed = match self.event_log.as_ref().map(EventLog::unseal_notify) {
            None => None,
            Some(Ok(rx)) => Some(rx),
            Some(Err(e)) => {
                // The writer is gone: the log is rebuilt at the next start.
                diag::persist_failed(&self.id, &e);
                self.event_log = None;
                None
            }
        };
        let id = self.id.clone();
        async move {
            if let Some(rx) = unsealed {
                // A failed unseal leaves the log `Failed` (rebuilt at the next start), and a
                // stale seal no longer matches the journal's length once the shim writes: the
                // new generation is not held back by it.
                let res = rx.await.unwrap_or_else(|_| {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "log writer stopped",
                    ))
                });
                if let Err(e) = res {
                    diag::persist_failed(&id, &e);
                }
            }
            spawn_source(spec, from).await
        }
        .boxed()
    }

    /// Registers a live subscriber at the actor's current position (see [`SubscribeReply`]).
    fn subscribe(&mut self) -> SubscribeReply {
        let (sub, rx) = Subscriber::new(self.cfg.subscriber_queue);
        let lagged = sub.lagged.clone();
        self.subs.push(sub);
        SubscribeReply {
            through: self.last_published,
            submitted: self.event_log.as_ref().map_or(0, EventLog::submitted),
            log: self.event_log.as_ref().map(EventLog::view),
            live: rx,
            lagged,
        }
    }
}

/// A request to write `session.json`; `done` is answered after the write.
pub(crate) struct Persist {
    file: SessionFile,
    done: Option<oneshot::Sender<Result<(), RuntimeError>>>,
}

/// Write `session.json` whenever the actor's copy changes. Queued requests are coalesced to the
/// newest copy; every waiter is answered only once that copy is on disk (durability first).
async fn persist(dir: PathBuf, initial: SessionFile, mut rx: mpsc::UnboundedReceiver<Persist>) {
    let mut last = initial;
    while let Some(first) = rx.recv().await {
        let mut current = first.file;
        let mut waiters: Vec<_> = first.done.into_iter().collect();
        while let Ok(next) = rx.try_recv() {
            current = next.file;
            waiters.extend(next.done);
        }
        let result = if current != last {
            match store::write(&dir, &current).await {
                Ok(()) => {
                    last = current;
                    Ok(())
                }
                Err(e) => {
                    diag::persist_failed(&current.id, &e);
                    Err(RuntimeError::Io(format!("write session.json: {e}")))
                }
            }
        } else {
            Ok(())
        };
        for w in waiters {
            let _ = w.send(result.clone()); // requester may have given up
        }
    }
}

#[cfg(test)]
struct FakeConversationSource {
    inner: std::sync::Mutex<FakeConversationInner>,
    changes_tx: tokio::sync::mpsc::UnboundedSender<Option<SourceChange>>,
    changes_rx:
        std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<Option<SourceChange>>>>,
}

#[cfg(test)]
#[derive(Clone)]
struct FakeConversationInner {
    conversation: Option<HarnessConversation>,
    reads: usize,
    fail_next: Option<SourceError>,
}

#[cfg(test)]
impl FakeConversationSource {
    fn new(conversation: HarnessConversation) -> Arc<Self> {
        let (changes_tx, changes_rx) = tokio::sync::mpsc::unbounded_channel();
        Arc::new(FakeConversationSource {
            inner: std::sync::Mutex::new(FakeConversationInner {
                conversation: Some(conversation),
                reads: 0,
                fail_next: None,
            }),
            changes_tx,
            changes_rx: std::sync::Mutex::new(Some(changes_rx)),
        })
    }

    fn set_conversation(&self, conversation: HarnessConversation) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.conversation = Some(conversation);
        }
    }

    fn fail_next(&self, error: SourceError) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.fail_next = Some(error);
        }
    }

    fn reads(&self) -> usize {
        self.inner.lock().map(|i| i.reads).unwrap_or(0)
    }

    fn change_sender(&self) -> tokio::sync::mpsc::UnboundedSender<Option<SourceChange>> {
        self.changes_tx.clone()
    }
}

#[cfg(test)]
struct FakeChangeStream {
    rx: Option<tokio::sync::mpsc::UnboundedReceiver<Option<SourceChange>>>,
}

#[cfg(test)]
impl ChangeStream for FakeChangeStream {
    fn next(&mut self) -> wasit_core::SourceFuture<'_, Option<SourceChange>> {
        Box::pin(async move {
            match &mut self.rx {
                Some(rx) => rx.recv().await.flatten(),
                None => None,
            }
        })
    }
}

#[cfg(test)]
impl wasit_core::ConversationSource for FakeConversationSource {
    fn read(
        &self,
        native_id: &str,
    ) -> wasit_core::SourceFuture<'_, Result<HarnessConversation, SourceError>> {
        let id = native_id.to_string();
        Box::pin(async move {
            let mut inner = self.inner.lock().unwrap();
            inner.reads += 1;
            if let Some(error) = inner.fail_next.take() {
                return Err(error);
            }
            match inner.conversation.clone() {
                Some(c) => Ok(c),
                None => Err(SourceError::NotFound(id)),
            }
        })
    }

    fn changes(&self, _native_id: &str) -> Box<dyn ChangeStream> {
        let mut guard = self.changes_rx.lock().unwrap();
        let rx = guard.take().unwrap_or_else(|| {
            let (_tx, rx) = tokio::sync::mpsc::unbounded_channel();
            rx
        });
        Box::new(FakeChangeStream { rx: Some(rx) })
    }
}

#[cfg(test)]
mod tests {
    //! Every way out of a continue that is under way, with the requests waiting for it. The
    //! actor's I/O is not involved: the test hands it the outcome of the spawn the way the run
    //! loop does (`on_source`, `on_stream_item`).

    use super::*;
    use crate::core::{Conversation, SessionMeta};
    use crate::wire::CommandOutcome;
    use wasit_core::{AgentEvent, ConversationItem, HarnessFacts};
    use wasit_shim::{ExitInfo, Kind};

    const U: &str = "3b241101-e2bb-4255-8caf-4136c566a962";

    /// A claude descriptor that says it can steer its subagents, and nothing else differs: what
    /// the capability check of a command reads.
    struct Steerable(Arc<dyn DriverDescriptor>);

    impl wasit_core::ConfigRenderer for Steerable {
        fn render_config(
            &self,
            c: &wasit_core::AgentConfig,
            s: &mut SpawnSpec,
        ) -> Vec<wasit_core::Unsupported> {
            self.0.render_config(c, s)
        }
    }

    impl DriverDescriptor for Steerable {
        fn id(&self) -> wasit_core::DriverId {
            self.0.id()
        }
        fn display_name(&self) -> &str {
            self.0.display_name()
        }
        fn default_binary(&self) -> &str {
            self.0.default_binary()
        }
        fn argv(&self, spec: &SpawnSpec) -> Vec<String> {
            self.0.argv(spec)
        }
        fn env(&self, spec: &SpawnSpec) -> Vec<(String, String)> {
            self.0.env(spec)
        }
        fn capabilities(&self) -> wasit_core::DriverCapabilities {
            let mut caps = self.0.capabilities();
            caps.subagents.steer = true;
            caps
        }
        fn saves_conversation(&self) -> wasit_core::SavesConversation {
            self.0.saves_conversation()
        }
        fn new_protocol(&self) -> Box<dyn wasit_core::Protocol> {
            self.0.new_protocol()
        }
        fn discovery(&self, ctx: &wasit_core::DiscoveryContext) -> Vec<wasit_core::DiscoveryProbe> {
            self.0.discovery(ctx)
        }
    }

    struct WithSource {
        inner: Arc<dyn DriverDescriptor>,
        source: Arc<FakeConversationSource>,
    }

    impl wasit_core::ConfigRenderer for WithSource {
        fn render_config(
            &self,
            c: &wasit_core::AgentConfig,
            s: &mut SpawnSpec,
        ) -> Vec<wasit_core::Unsupported> {
            self.inner.render_config(c, s)
        }
    }

    impl DriverDescriptor for WithSource {
        fn id(&self) -> wasit_core::DriverId {
            self.inner.id()
        }
        fn display_name(&self) -> &str {
            self.inner.display_name()
        }
        fn default_binary(&self) -> &str {
            self.inner.default_binary()
        }
        fn argv(&self, spec: &SpawnSpec) -> Vec<String> {
            self.inner.argv(spec)
        }
        fn env(&self, spec: &SpawnSpec) -> Vec<(String, String)> {
            self.inner.env(spec)
        }
        fn capabilities(&self) -> wasit_core::DriverCapabilities {
            self.inner.capabilities()
        }
        fn saves_conversation(&self) -> wasit_core::SavesConversation {
            self.inner.saves_conversation()
        }
        fn new_protocol(&self) -> Box<dyn wasit_core::Protocol> {
            self.inner.new_protocol()
        }
        fn discovery(&self, ctx: &wasit_core::DiscoveryContext) -> Vec<wasit_core::DiscoveryProbe> {
            self.inner.discovery(ctx)
        }
        fn conversation_source(&self) -> Option<SharedSource> {
            Some(self.source.clone())
        }
    }

    /// Steering a subagent is refused by the capability check when the driver does not claim it;
    /// when it does, the command goes on to the session (here, one that is not running).
    #[tokio::test]
    async fn steering_a_subagent_is_refused_only_when_the_driver_does_not_claim_it() {
        let steer = || Command::SteerSubagent {
            task_id: "a1".into(),
            text: "change course".into(),
        };
        let (mut a, _s) = ended();
        let (tx, mut rx) = oneshot::channel();
        a.command(steer(), None, tx);
        assert!(
            matches!(
                rx.try_recv(),
                Ok(Err(CommandError::Unsupported { operation })) if operation == "steer_subagent"
            ),
            "claude does not claim steering"
        );

        let (mut a, _s) = ended_with(Arc::new(Steerable(wasit_claude::descriptor())));
        let (tx, mut rx) = oneshot::channel();
        a.command(steer(), None, tx);
        assert!(
            matches!(rx.try_recv(), Ok(Err(CommandError::NotRunning { .. }))),
            "claimed: it reaches the session, which is not running"
        );
    }

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            // Best-effort removal of a scratch directory.
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// An actor of an ended claude session (its first process exited after a stop) with a chosen
    /// conversation id, not loading, with no I/O under way.
    fn ended() -> (Actor, Scratch) {
        ended_with(wasit_claude::descriptor())
    }

    fn ended_with(desc: Arc<dyn DriverDescriptor>) -> (Actor, Scratch) {
        let dir =
            std::env::temp_dir().join(format!("wact-{}-{}", std::process::id(), fastrand::u32(..)));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = Arc::new(RuntimeConfig::new(
            &dir,
            crate::config::ShimLauncher::binary("/nonexistent/wasit-shim"),
        ));
        let id = SessionId("aaaaaaaaaaaa".into());
        let spec = SpawnSpec {
            native_session_id: Some(U.into()),
            cwd: Some(dir.to_string_lossy().into_owned()),
            ..SpawnSpec::default()
        };
        let file = SessionFile::new(
            id.clone(),
            desc.id(),
            0,
            Default::default(),
            spec,
            Vec::new(),
        );
        let meta: SessionMeta = file.meta();
        assert_eq!(meta.conversation, Conversation::Chosen(U.into()));
        let (snapshot, _) = watch::channel(Arc::new(crate::core::blank_snapshot(
            &meta,
            desc.as_ref(),
            Phase::Starting,
            true,
        )));
        let mut a = Actor::new(ActorInit {
            dir: dir.clone(),
            desc,
            cfg,
            file,
            snapshot,
            notify: Arc::new(|_| {}),
            start_trace: None,
            event_log: None,
        });
        // The initial adoption is over: the first generation ended.
        a.source = None;
        a.loading = false;
        for (seq, kind, data) in [
            (
                1,
                Kind::Spawned,
                serde_json::json!({"pid": 7, "argv": ["claude"]}),
            ),
            (2, Kind::Exited, serde_json::json!({"code": 0})),
        ] {
            a.core.apply(&Record {
                seq,
                t: seq,
                kind,
                data,
                partial: false,
            });
        }
        assert!(
            a.core.snapshot().continuable,
            "{:?}",
            a.core.snapshot().not_continuable
        );
        (a, Scratch(dir))
    }

    type Answer = oneshot::Receiver<Result<CommandOutcome, CommandError>>;

    /// A prompt arrives at the actor; its eventual answer.
    fn prompt(a: &mut Actor, text: &str) -> Answer {
        let (reply, rx) = oneshot::channel();
        a.on_msg(Msg::Command {
            command: Command::prompt(text),
            trace: None,
            reply,
        });
        rx
    }

    fn explicit_continue(a: &mut Actor) -> oneshot::Receiver<Result<(), RuntimeError>> {
        let (reply, rx) = oneshot::channel();
        a.on_msg(Msg::Continue { reply });
        rx
    }

    /// Nothing was journaled for anybody, and nobody waits any more.
    fn assert_clean(a: &Actor) {
        assert!(a.continuation.is_idle());
        assert!(a.pending.is_empty());
        assert!(
            !a.outbox
                .iter()
                .any(|op| matches!(op, Op::Note { token: Some(_), .. })),
            "a command note was queued"
        );
    }

    fn continue_failed(
        r: Result<Result<CommandOutcome, CommandError>, oneshot::error::TryRecvError>,
    ) -> String {
        match r {
            Ok(Err(CommandError::ContinueFailed { reason, .. })) => reason,
            other => panic!("expected ContinueFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_prompt_to_an_ended_session_starts_a_continue_and_is_held_not_journaled() {
        let (mut a, _s) = ended();
        let mut one = prompt(&mut a, "one");
        let mut two = prompt(&mut a, "two");
        // One continue, two held prompts, in order; nothing journaled, nobody answered yet.
        assert!(a.continuation.is_starting());
        assert_eq!(a.continuation.held(), 2);
        assert!(a.source.is_some(), "the shim is being spawned");
        assert!(a.pending.is_empty());
        assert!(a.outbox.is_empty());
        assert!(one.try_recv().is_err() && two.try_recv().is_err());
        // The spec of the generation was decided from the facts: the conversation was never
        // stored, so it starts fresh under the chosen id and nothing else.
        assert_eq!(a.pending_spec.resume, ResumeMode::Fresh);
        assert_eq!(a.pending_spec.native_session_id.as_deref(), Some(U));
        assert!(a.pending_spec.first_prompt.is_none());
    }

    #[tokio::test]
    async fn a_spawn_that_fails_answers_everybody_and_journals_nothing() {
        let (mut a, _s) = ended();
        let mut waiter = explicit_continue(&mut a);
        let mut one = prompt(&mut a, "one");
        let mut two = prompt(&mut a, "two");
        a.source = None;
        a.on_source(Source::SpawnFailed("no such file".into()));
        assert!(
            matches!(waiter.try_recv(), Ok(Err(RuntimeError::Spawn(m))) if m == "no such file")
        );
        for rx in [&mut one, &mut two] {
            let reason = continue_failed(rx.try_recv());
            assert!(reason.contains("no such file"), "{reason}");
        }
        assert_clean(&a);
        // The session is as it was and can be continued again.
        assert!(a.core.snapshot().continuable);
        let _again = prompt(&mut a, "three");
        assert!(a.continuation.is_starting());
    }

    fn with_source(
        conversation: HarnessConversation,
    ) -> (Arc<dyn DriverDescriptor>, Arc<FakeConversationSource>) {
        let source = FakeConversationSource::new(conversation);
        let desc = Arc::new(WithSource {
            inner: wasit_claude::descriptor(),
            source: source.clone(),
        });
        (desc, source)
    }

    fn harness_conversation(rev: &str) -> HarnessConversation {
        HarnessConversation {
            revision: Revision::new(rev),
            items: vec![ConversationItem {
                native_id: U.to_string(),
                at_ms: Some(1),
                event: AgentEvent::AssistantDelta {
                    text: format!("assistant-{rev}"),
                    message_id: None,
                },
            }],
            facts: HarnessFacts::default(),
        }
    }

    /// [`harness_conversation`] at a later revision with one item more: a read of it has
    /// something new to journal (a read with nothing new journals nothing).
    fn grown_conversation(rev: &str) -> HarnessConversation {
        let mut conv = harness_conversation(rev);
        conv.items.push(ConversationItem {
            native_id: "m2".to_string(),
            at_ms: Some(2),
            event: AgentEvent::AssistantDelta {
                text: format!("assistant-{rev}-2"),
                message_id: None,
            },
        });
        conv
    }

    async fn drive_source_read(a: &mut Actor) {
        a.drive_conversation_source();
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }
    }

    fn pop_conversation_note(a: &mut Actor) -> RuntimeNote {
        match a.outbox.pop_back() {
            Some(Op::Note { data, .. }) => match classify(&data) {
                NoteKind::Runtime(n) => n,
                _ => panic!("expected runtime note"),
            },
            _ => panic!("expected a note"),
        }
    }

    fn journal_note(a: &mut Actor, note: RuntimeNote, seq: u64) {
        let seq = seq.max(a.core.last_seq() + 1);
        a.on_record(Record {
            seq,
            t: seq,
            kind: Kind::Note,
            data: note.to_value(),
            partial: false,
        });
    }

    #[tokio::test]
    async fn retries_that_run_out_answer_everybody_with_why() {
        let (mut a, _s) = ended();
        let mut waiter = explicit_continue(&mut a);
        let mut one = prompt(&mut a, "one");
        a.source = None;
        let attempts = a.cfg.timeouts.reconnect_attempts;
        for _ in 0..attempts {
            a.on_source(Source::Retry("connect: refused".into()));
            assert!(a.continuation.is_starting(), "still trying");
            a.source = None;
        }
        assert!(waiter.try_recv().is_err() && one.try_recv().is_err());
        a.on_source(Source::Retry("connect: refused".into()));
        assert!(
            matches!(waiter.try_recv(), Ok(Err(RuntimeError::Spawn(m))) if m.contains("connect: refused"))
        );
        let reason = continue_failed(one.try_recv());
        assert!(reason.contains("connect: refused"), "{reason}");
        assert_clean(&a);
        // The session did not become lost: it is the ended session it was.
        assert!(matches!(a.core.snapshot().phase, Phase::Exited { .. }));
        assert!(a.core.snapshot().continuable);
    }

    #[tokio::test]
    async fn a_new_shim_that_had_already_ended_answers_everybody_with_how_it_ended() {
        let (mut a, s) = ended();
        let mut waiter = explicit_continue(&mut a);
        let mut one = prompt(&mut a, "one");
        a.source = None;
        // What the shim journaled before it was reached: a process that died at once.
        let journal: String = [
            r#"{"seq":1,"t":1,"kind":"spawned","data":{"pid":7,"argv":["claude"]}}"#,
            r#"{"seq":2,"t":2,"kind":"exited","data":{"code":0}}"#,
            r#"{"seq":3,"t":3,"kind":"spawned","data":{"pid":8,"argv":["claude"]}}"#,
            r#"{"seq":4,"t":4,"kind":"err","data":"boom"}"#,
            r#"{"seq":5,"t":5,"kind":"exited","data":{"code":2}}"#,
        ]
        .map(|l| format!("{l}\n"))
        .concat();
        std::fs::write(s.0.join("journal.ndjson"), journal).unwrap();
        let stream = wasit_shim::read_journal(&s.0, 3).await.unwrap();
        a.on_source(Source::Offline(
            stream,
            ShimState::Exited(ExitInfo {
                code: Some(2),
                signal: None,
            }),
        ));
        // The records are read, then the stream ends.
        while a.continuation.is_starting() {
            let item = a.stream.as_mut().unwrap().next().await;
            a.on_stream_item(item);
        }
        assert!(
            matches!(waiter.try_recv(), Ok(Err(RuntimeError::Spawn(m))) if m.contains("code 2")),
            "waiter"
        );
        let reason = continue_failed(one.try_recv());
        assert!(reason.contains("code 2"), "{reason}");
        assert_clean(&a);
        // It ran and failed: the session shows that, and can be continued again.
        assert!(matches!(a.core.snapshot().phase, Phase::Failed { .. }));
        assert_eq!(a.core.snapshot().generation, 2);
        assert!(a.core.snapshot().continuable);
    }

    /// The previous generation's shim is still connected (finishing: it releases the lock and the
    /// endpoint name before it closes the connection): the new generation's shim is spawned when
    /// that connection has ended, not before, because it takes the same lock and the same name.
    #[tokio::test]
    async fn a_continue_spawns_its_shim_when_the_old_shim_has_closed_its_connection() {
        let (mut a, s) = ended();
        let journal: String = [
            r#"{"seq":1,"t":1,"kind":"spawned","data":{"pid":7,"argv":["claude"]}}"#,
            r#"{"seq":2,"t":2,"kind":"exited","data":{"code":0}}"#,
        ]
        .map(|l| format!("{l}\n"))
        .concat();
        std::fs::write(s.0.join("journal.ndjson"), journal).unwrap();
        // (The records are already applied: this stream only has its end left to deliver.)
        a.stream = Some(wasit_shim::read_journal(&s.0, 3).await.unwrap());
        a.stream_is_live = true;
        let mut waiter = explicit_continue(&mut a);
        let mut one = prompt(&mut a, "one");
        assert!(a.continuation.is_starting());
        assert!(
            a.source.is_none(),
            "spawned while the old shim was still connected"
        );
        assert!(a.spawn_after_close.is_some());
        assert!(a.stream.is_some(), "the old connection was let go");
        assert!(waiter.try_recv().is_err() && one.try_recv().is_err());
        // The old shim closes its connection: now the new one starts.
        let item = a.stream.as_mut().unwrap().next().await;
        assert!(item.is_none());
        a.on_stream_item(item);
        assert!(a.spawn_after_close.is_none());
        assert!(a.source.is_some(), "the new shim is being spawned");
        assert!(a.continuation.is_starting());
        // And a continue that fails answers everybody as before.
        a.source = None;
        a.on_source(Source::SpawnFailed("no such file".into()));
        assert!(matches!(waiter.try_recv(), Ok(Err(RuntimeError::Spawn(_)))));
        continue_failed(one.try_recv());
        assert_clean(&a);
    }

    /// An adopted session's snapshot says `loaded: false` until the journal is read: what the
    /// core holds meanwhile is a placeholder (a `Starting` generation 0 that claims to be
    /// loaded) and must not replace it.
    #[tokio::test]
    async fn a_session_being_loaded_publishes_nothing_until_it_is_rebuilt() {
        let (mut a, _s) = ended();
        let mut unloaded = a.core.snapshot().clone();
        unloaded.loaded = false;
        a.snapshot_tx.send_replace(Arc::new(unloaded));
        a.loading = true;
        a.snapshot_dirty = true;
        a.publish_snapshot();
        assert!(
            !a.snapshot_tx.borrow().loaded,
            "a placeholder was published"
        );
        assert!(a.snapshot_dirty, "nothing was lost");
        a.finish_loading();
        a.publish_snapshot();
        let shown = a.snapshot_tx.borrow().clone();
        assert!(shown.loaded);
        assert!(
            matches!(shown.phase, Phase::Exited { .. }),
            "{:?}",
            shown.phase
        );
    }

    /// A prompt journaled into the window of a continue whose process ends at once is refused by
    /// the shim ("the process had exited"): the answer is how it ended, whichever comes first,
    /// the refusal or the journal's `exited` record.
    #[tokio::test]
    async fn a_held_prompt_the_shim_refuses_is_answered_with_how_the_process_ended() {
        for refusal_first in [true, false] {
            let (mut a, _s) = ended();
            let mut one = prompt(&mut a, "one");
            // The new shim is attached: the held prompt is journaled (its note queued).
            let waiting = a.continuation.attached();
            for h in waiting.held {
                a.journal_command(h.command, h.reply, h.intent, true);
            }
            let Some(Op::Note {
                token: Some(tok), ..
            }) = a.outbox.pop_front()
            else {
                panic!("the held prompt's note was not queued");
            };
            let refusal = || Err(ShimError::Remote("the process has exited".into()));
            let note = || Op::Note {
                data: serde_json::Value::Null,
                token: Some(tok.clone()),
                attach: false,
            };
            let records = [
                (
                    3,
                    Kind::Spawned,
                    serde_json::json!({"pid": 8, "argv": ["claude"]}),
                ),
                (4, Kind::Err, serde_json::json!("boom")),
                (5, Kind::Exited, serde_json::json!({"code": 2})),
            ];
            let apply = |a: &mut Actor| {
                for (seq, kind, data) in records.clone() {
                    a.on_record(Record {
                        seq,
                        t: seq,
                        kind,
                        data,
                        partial: false,
                    });
                }
            };
            if refusal_first {
                let op = note();
                a.on_op_done(op, refusal());
                assert!(
                    one.try_recv().is_err(),
                    "answered before the journal said how"
                );
                apply(&mut a);
            } else {
                apply(&mut a);
                assert!(one.try_recv().is_err(), "nothing told it yet");
                let op = note();
                a.on_op_done(op, refusal());
            }
            let reason = continue_failed(one.try_recv());
            assert!(reason.contains("code 2"), "{refusal_first}: {reason}");
            assert_clean(&a);
        }
    }

    /// The shim of a process that ended closed its connection while a request's note was still
    /// on its way to it (in flight, or not yet sent): nothing will ever answer the note, so the
    /// close of the journal answers the request, with how the process ended.
    #[tokio::test]
    async fn a_connection_that_ends_after_the_process_answers_the_requests_it_never_took() {
        let (mut a, _s) = ended();
        a.core.apply(&Record {
            seq: 3,
            t: 3,
            kind: Kind::Spawned,
            data: serde_json::json!({"pid": 8, "argv": ["claude"]}),
            partial: false,
        });
        a.core.apply(&Record {
            seq: 4,
            t: 4,
            kind: Kind::Exited,
            data: serde_json::json!({"code": 2}),
            partial: false,
        });
        assert!(a.core.process_ended());
        // A prompt held behind a continue, one sent to the process directly, and a stop.
        let (held, mut held_rx) = oneshot::channel();
        a.journal_command(
            Command::prompt("held"),
            held,
            Intent::new("prompt", None),
            true,
        );
        let (direct, mut direct_rx) = oneshot::channel();
        a.journal_command(
            Command::prompt("direct"),
            direct,
            Intent::new("prompt", None),
            false,
        );
        assert_eq!((a.pending.len(), a.outbox.len()), (2, 2));
        a.stream_is_live = true;
        a.stream_ended();
        let reason = continue_failed(held_rx.try_recv());
        assert!(reason.contains("code 2"), "{reason}");
        match direct_rx.try_recv() {
            Ok(Err(CommandError::NotRunning { reason })) => {
                assert!(reason.contains("code 2"), "{reason}")
            }
            other => panic!("expected NotRunning, got {other:?}"),
        }
        // Nothing stays queued for a connection that is gone (the next generation's shim must
        // not be handed what its requesters were told failed).
        assert_clean(&a);
        assert!(a.outbox.is_empty());
    }

    #[tokio::test]
    async fn only_prompts_continue_an_ended_session() {
        let (mut a, _s) = ended();
        let (reply, mut rx) = oneshot::channel();
        a.on_msg(Msg::Command {
            command: Command::Interrupt,
            trace: None,
            reply,
        });
        assert!(matches!(
            rx.try_recv(),
            Ok(Err(CommandError::NotRunning { .. }))
        ));
        assert!(a.continuation.is_idle() && a.source.is_none());
    }

    #[tokio::test]
    async fn a_prompt_to_a_session_that_cannot_be_continued_says_why_and_starts_nothing() {
        let (mut a, _s) = ended();
        // The agent cannot resume what it never stored (a session of an older build, no id).
        a.core = Core::for_session(
            wasit_claude::descriptor(),
            &SessionMeta {
                conversation: Conversation::Unknown,
                ..a.file.meta()
            },
            None,
        );
        a.core.apply(&Record {
            seq: 1,
            t: 1,
            kind: Kind::Spawned,
            data: serde_json::json!({"pid": 7}),
            partial: false,
        });
        a.core.apply(&Record {
            seq: 2,
            t: 2,
            kind: Kind::Exited,
            data: serde_json::json!({"code": 0}),
            partial: false,
        });
        let mut rx = prompt(&mut a, "x");
        match rx.try_recv() {
            Ok(Err(CommandError::ContinueFailed { reason, blocked })) => {
                assert!(reason.contains("never reported"), "{reason}");
                assert_eq!(blocked, Some(crate::wire::NotContinuable::NoConversationId));
            }
            other => panic!("{other:?}"),
        }
        assert_clean(&a);
        assert!(a.source.is_none());
    }

    /// A stop that arrives while the continue is starting is not lost: it waits for the shim and
    /// is answered with the continue's outcome.
    #[tokio::test]
    async fn a_stop_during_a_continue_is_answered_when_the_continue_fails() {
        let (mut a, _s) = ended();
        let _waiter = explicit_continue(&mut a);
        let (reply, mut stop) = oneshot::channel();
        a.on_msg(Msg::Stop { reply });
        assert!(stop.try_recv().is_err(), "held, not answered yet");
        a.source = None;
        a.on_source(Source::SpawnFailed("gone".into()));
        assert!(matches!(stop.try_recv(), Ok(Ok(()))));
        assert_clean(&a);
    }

    #[tokio::test]
    async fn open_reads_source_once() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let note = pop_conversation_note(&mut a);
        match note {
            RuntimeNote::ConversationRead {
                revision, external, ..
            } => {
                assert_eq!(revision, Revision::new("r1"));
                assert!(!external);
            }
            other => panic!("unexpected note: {other:?}"),
        }
        assert_eq!(source.reads(), 1);
        a.drive_conversation_source();
        assert!(a.pending_source_reads.is_empty());
        assert!(a.source_read.is_none());
        assert_eq!(source.reads(), 1);
    }

    #[tokio::test]
    async fn change_event_triggers_read_and_journal() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let initial = pop_conversation_note(&mut a);
        journal_note(&mut a, initial, 1);

        source.set_conversation(grown_conversation("r2"));
        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r2"),
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }
        let note = pop_conversation_note(&mut a);
        match note {
            RuntimeNote::ConversationRead {
                revision,
                items,
                external,
                ..
            } => {
                assert_eq!(revision, Revision::new("r2"));
                let ids: Vec<_> = items.iter().map(|i| i.native_id.as_str()).collect();
                assert_eq!(ids, ["m2"]);
                assert!(external);
            }
            other => panic!("unexpected note: {other:?}"),
        }
        assert_eq!(source.reads(), 2);
    }

    #[tokio::test]
    async fn same_revision_is_ignored() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let initial = pop_conversation_note(&mut a);
        journal_note(&mut a, initial, 1);

        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r1"),
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        assert!(a.source_read.is_none());
        assert!(a.pending_source_reads.is_empty());
        assert!(a.outbox.is_empty());
        assert_eq!(source.reads(), 1);
    }

    #[tokio::test]
    async fn change_during_our_turn_is_not_external() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let initial = pop_conversation_note(&mut a);
        journal_note(&mut a, initial, 1);

        let (reply, _rx) = oneshot::channel();
        a.pending.insert(
            "tok".into(),
            Pending {
                reply: Reply::Command(reply),
                continued: false,
                note_failed: None,
                deadline: Instant::now(),
                intent: Some(Intent::new("prompt", None)),
            },
        );

        source.set_conversation(grown_conversation("r2"));
        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r2"),
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }
        let note = pop_conversation_note(&mut a);
        match note {
            RuntimeNote::ConversationRead { external, .. } => {
                assert!(!external);
            }
            other => panic!("unexpected note: {other:?}"),
        }
    }

    #[tokio::test]
    async fn change_while_idle_is_external() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let initial = pop_conversation_note(&mut a);
        journal_note(&mut a, initial, 1);

        source.set_conversation(grown_conversation("r2"));
        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r2"),
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }
        let note = pop_conversation_note(&mut a);
        match note {
            RuntimeNote::ConversationRead { external, .. } => assert!(external),
            other => panic!("unexpected note: {other:?}"),
        }
    }

    #[tokio::test]
    async fn stream_end_stops_listening() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let initial = pop_conversation_note(&mut a);
        journal_note(&mut a, initial, 1);

        let tx = source.change_sender();
        tx.send(None).unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        assert!(a.change_stream.is_none());
        assert!(a.source_stream_closed);

        let result = tx.send(Some(SourceChange {
            native_id: U.into(),
            revision: Revision::new("r2"),
        }));
        assert!(result.is_err());
        assert!(a.pending_source_reads.is_empty());
        assert!(a.source_read.is_none());
        assert_eq!(source.reads(), 1);
        a.drive_conversation_source();
        assert_eq!(source.reads(), 1);
    }

    #[tokio::test]
    async fn change_during_active_read_is_queued_not_overlapped() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);

        a.drive_conversation_source();
        assert!(a.source_read.is_some());
        tokio::task::yield_now().await;
        assert_eq!(source.reads(), 1);

        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r2"),
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);

        assert_eq!(source.reads(), 1, "second read must wait for the first");
        assert_eq!(a.pending_source_reads.len(), 1);

        let first = opt_fut(&mut a.source_read).await;
        a.on_source_read(first);
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }
        assert_eq!(source.reads(), 2);
    }

    #[tokio::test]
    async fn failed_read_then_next_change_reads_again() {
        let (desc, source) = with_source(harness_conversation("r1"));
        source.fail_next(SourceError::Failed("boom".into()));
        let (mut a, _s) = ended_with(desc);

        a.drive_conversation_source();
        let first = opt_fut(&mut a.source_read).await;
        a.on_source_read(first);
        assert_eq!(source.reads(), 1);

        source.set_conversation(harness_conversation("r2"));
        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r2"),
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }
        let note = pop_conversation_note(&mut a);
        match note {
            RuntimeNote::ConversationRead { revision, .. } => {
                assert_eq!(revision, Revision::new("r2"));
            }
            other => panic!("unexpected note: {other:?}"),
        }
        assert_eq!(source.reads(), 2);
    }

    #[tokio::test]
    async fn reopen_at_same_revision_journals_nothing() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let initial = pop_conversation_note(&mut a);
        journal_note(&mut a, initial, 1);

        assert_eq!(a.core.last_read_revision(), Some(&Revision::new("r1")));

        a.source_read = None;
        a.pending_source_reads.clear();
        a.change_stream = None;
        a.open_read_requested = false;

        drive_source_read(&mut a).await;
        assert!(a.outbox.is_empty());
        assert!(a.pending_source_reads.is_empty());
        assert!(a.source_read.is_none());
        assert_eq!(source.reads(), 2);
    }

    #[tokio::test]
    async fn unchanged_read_journals_nothing() {
        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let initial = pop_conversation_note(&mut a);
        journal_note(&mut a, initial, 1);

        source.set_conversation(harness_conversation("r2"));
        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r2"),
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }

        assert!(a.outbox.is_empty());
        assert_eq!(source.reads(), 2);
    }

    #[tokio::test]
    async fn delta_only_is_journaled() {
        let (desc, source) = with_source(conversation_of("r1", &[("a", "first")]));
        let (mut a, _s) = ended_with(desc);
        drive_source_read(&mut a).await;
        let initial = pop_conversation_note(&mut a);
        journal_note(&mut a, initial, 1);

        source.set_conversation(conversation_of("r2", &[("a", "first"), ("b", "second")]));
        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r2"),
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }
        let note = pop_conversation_note(&mut a);
        match note {
            RuntimeNote::ConversationRead { items, .. } => {
                assert_eq!(items.len(), 1);
                assert_eq!(items[0].native_id, "b");
            }
            other => panic!("unexpected note: {other:?}"),
        }
    }

    #[tokio::test]
    async fn run_loop_reads_source_and_change() {
        use tokio::time::{sleep, timeout};

        let (desc, source) = with_source(harness_conversation("r1"));
        let (mut a, _s) = ended_with(desc);
        a.source = None;
        a.loading = false;

        let (tx, rx) = mpsc::channel(1);
        let handle = tokio::spawn(async move { a.run(rx).await });

        timeout(Duration::from_secs(1), async {
            while source.reads() < 1 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("initial read");

        source.set_conversation(harness_conversation("r2"));
        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision: Revision::new("r2"),
            }))
            .unwrap();

        timeout(Duration::from_secs(1), async {
            while source.reads() < 2 {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("changed read");

        drop(tx);
        handle.await.unwrap();
    }

    // ── conversation reads seen by subscribers and by history paging ────────────────────────────

    use crate::eventlog::{EventLog, LogFile, LogView};
    use crate::wire::{SessionEvent, SessionEventKind};

    /// The byte budget of a page in these tests: far above anything they write.
    const PAGE_BYTES: u64 = 1 << 30;

    /// A conversation of assistant items, one per `(native id, text)`, in the order the agent
    /// holds them, under revision `rev`.
    fn conversation_of(rev: &str, items: &[(&str, &str)]) -> HarnessConversation {
        HarnessConversation {
            revision: Revision::new(rev),
            items: items
                .iter()
                .enumerate()
                .map(|(i, (id, text))| ConversationItem {
                    native_id: (*id).to_string(),
                    at_ms: Some(i as u64 + 1),
                    event: AgentEvent::AssistantDelta {
                        text: (*text).to_string(),
                        message_id: Some((*id).to_string()),
                    },
                })
                .collect(),
            facts: HarnessFacts::default(),
        }
    }

    /// The text of an agent item, whether it is a live event or an item of the earlier history.
    fn text_of(e: &SessionEvent) -> String {
        let SessionEventKind::Agent { event } = &e.kind else {
            panic!("not an agent event: {e:?}");
        };
        let inner = event.as_history().map_or(event, |(_, inner)| inner);
        match inner {
            AgentEvent::AssistantDelta { text, .. } => text.clone(),
            other => panic!("unexpected item: {other:?}"),
        }
    }

    /// The texts of the agent items among `events`. The events log also holds the loading
    /// status of the earlier history (`SessionEventKind::Earlier`) when a read adds earlier items;
    /// those are not items and are left out.
    fn texts(events: &[SessionEvent]) -> Vec<String> {
        events
            .iter()
            .filter(|e| matches!(e.kind, SessionEventKind::Agent { .. }))
            .map(text_of)
            .collect()
    }

    fn assert_increasing(events: &[SessionEvent]) {
        for w in events.windows(2) {
            assert!(w[0].cursor < w[1].cursor, "cursors not increasing: {w:?}");
        }
    }

    /// Drains what a subscriber has been sent so far.
    fn drain(rx: &mut tokio::sync::mpsc::Receiver<SessionEvent>) -> Vec<SessionEvent> {
        let mut out = Vec::new();
        while let Ok(e) = rx.try_recv() {
            out.push(e);
        }
        out
    }

    /// [`ended_with`] with its derived log open and ready, as a running manager has it: what the
    /// actor publishes is appended to the log, and the log is read back through its view.
    async fn ended_logged(desc: Arc<dyn DriverDescriptor>) -> (Actor, Scratch, LogView) {
        let (mut a, scratch) = ended_with(desc);
        let log = EventLog::open(&a.dir, "test", 0, None).await.unwrap();
        log.mark_ready().unwrap();
        let view = log.view();
        a.event_log = Some(log);
        (a, scratch, view)
    }

    /// The first read of the conversation (the one the session starts with), journaled at `seq`.
    async fn read_initial(a: &mut Actor, seq: u64) {
        drive_source_read(a).await;
        let note = pop_conversation_note(a);
        journal_note(a, note, seq);
    }

    /// A change of the conversation to `conversation`, read through the source and journaled at
    /// `seq`, the way the actor takes it.
    async fn read_changed(
        a: &mut Actor,
        source: &FakeConversationSource,
        conversation: HarnessConversation,
        seq: u64,
    ) {
        let revision = conversation.revision.clone();
        source.set_conversation(conversation);
        source
            .change_sender()
            .send(Some(SourceChange {
                native_id: U.into(),
                revision,
            }))
            .unwrap();
        let change = next_change(&mut a.change_stream).await;
        a.on_source_change(change);
        if a.source_read.is_some() {
            let res = opt_fut(&mut a.source_read).await;
            a.on_source_read(res);
        }
        let note = pop_conversation_note(a);
        journal_note(a, note, seq);
    }

    /// One page of `file` before `before` (all when `None`), once the log has settled.
    async fn page_of(
        view: &LogView,
        file: LogFile,
        before: Option<u64>,
        limit: usize,
    ) -> (Vec<SessionEvent>, bool) {
        view.settled().await.unwrap();
        view.page(file, before, limit, PAGE_BYTES, Some)
            .await
            .unwrap()
    }

    /// Every event of `file`, oldest first, read by walking back a page of `limit` at a time.
    async fn paged(view: &LogView, file: LogFile, limit: usize) -> Vec<SessionEvent> {
        let mut pages = Vec::new();
        let mut before = None;
        loop {
            let (page, more) = page_of(view, file, before, limit).await;
            assert!(page.len() <= limit, "{page:?}");
            let Some(first) = page.first() else {
                assert!(!more, "an empty page must reach the start");
                break;
            };
            before = Some(first.cursor);
            pages.push(page);
            if !more {
                break;
            }
        }
        pages.into_iter().rev().flatten().collect()
    }

    /// A subscriber attached before reads that bring new items is sent the replayed ones once
    /// each, in cursor order, continuing the events already in the log. The items before the
    /// first known one are earlier history: paged back from the earlier log, never sent to the
    /// subscriber.
    #[tokio::test]
    async fn subscriber_sees_read_items_without_gap() {
        let (desc, source) = with_source(conversation_of("r1", &[("a", "first")]));
        let (mut a, _s, view) = ended_logged(desc).await;
        read_initial(&mut a, 3).await;
        // "x" is new and before the known "a": earlier history. "c" is new after it: replayed.
        read_changed(
            &mut a,
            &source,
            conversation_of("r2", &[("x", "second"), ("a", "first"), ("c", "third")]),
            4,
        )
        .await;
        let before = page_of(&view, LogFile::Events, None, 100).await.0;
        assert_eq!(texts(&before), ["third"]);

        // Attached before the next read.
        let sub = a.subscribe();
        let mut live = sub.live;
        // "x" and "a" are known and "c" is delivered: "d" and "e" are the new replayed items.
        read_changed(
            &mut a,
            &source,
            conversation_of(
                "r3",
                &[
                    ("x", "second"),
                    ("a", "first"),
                    ("c", "third"),
                    ("d", "fourth"),
                    ("e", "fifth"),
                ],
            ),
            5,
        )
        .await;

        let got = drain(&mut live);
        assert_eq!(texts(&got), ["fourth", "fifth"]);
        assert!(got.iter().all(|e| e.replayed), "{got:?}");
        assert_increasing(&got);
        // No gap and no duplicate: what the subscriber got is exactly the log's events after
        // what it had before it attached, the same records in the same order.
        let logged = paged(&view, LogFile::Events, 1).await;
        assert_eq!(
            logged[..before.len()],
            before[..],
            "the events before the subscriber are not repeated"
        );
        assert_eq!(logged[before.len()..], got[..]);

        // The earlier items, "first" and "second", are reachable through the earlier log in
        // cursor order, and the subscriber was never sent them.
        let earlier = paged(&view, LogFile::Earlier, 1).await;
        assert_eq!(texts(&earlier), ["first", "second"]);
        assert_increasing(&earlier);
        let (newest, more) = page_of(&view, LogFile::Earlier, Some(earlier[1].cursor), 10).await;
        assert_eq!(texts(&newest), ["first"]);
        assert!(!more);
        assert!(got
            .iter()
            .chain(logged.iter())
            .all(|e| !matches!(&e.kind, SessionEventKind::Agent { event } if event.as_history().is_some())));
    }

    /// History pages fetched before and after a read agree on every cursor they share, and the
    /// items the read adds appear only after them.
    #[tokio::test]
    async fn paging_before_and_after_read_is_consistent() {
        let (desc, source) = with_source(conversation_of("r1", &[("a", "first")]));
        let (mut a, _s, view) = ended_logged(desc).await;
        read_initial(&mut a, 3).await;
        read_changed(
            &mut a,
            &source,
            conversation_of("r2", &[("a", "first"), ("c", "third"), ("d", "fourth")]),
            4,
        )
        .await;

        let (events_before, _) = page_of(&view, LogFile::Events, None, 100).await;
        let (earlier_before, _) = page_of(&view, LogFile::Earlier, None, 100).await;
        let older_before =
            page_of(&view, LogFile::Events, Some(events_before[1].cursor), 100).await;
        assert_eq!(texts(&events_before), ["third", "fourth"]);
        assert_eq!(texts(&earlier_before), ["first"]);

        // "x" is new before the known "a" (earlier history); "e" is new after the known "d".
        read_changed(
            &mut a,
            &source,
            conversation_of(
                "r3",
                &[
                    ("x", "second"),
                    ("a", "first"),
                    ("c", "third"),
                    ("d", "fourth"),
                    ("e", "fifth"),
                ],
            ),
            5,
        )
        .await;

        // Overlapping cursors agree exactly; the new event is last and nothing before it moved.
        let (events_after, more) = page_of(&view, LogFile::Events, None, 100).await;
        assert!(!more);
        let new = &events_after[events_before.len()..];
        assert_eq!(events_after[..events_before.len()], events_before[..]);
        assert_eq!(texts(new), ["fifth"], "{new:?}");
        let last_before = events_before.last().unwrap().cursor;
        assert!(new.iter().all(|e| e.cursor > last_before), "{new:?}");
        assert_eq!(
            page_of(&view, LogFile::Events, Some(events_before[1].cursor), 100).await,
            older_before,
            "a page of older events is the same after the read"
        );

        let (earlier_after, _) = page_of(&view, LogFile::Earlier, None, 100).await;
        assert_eq!(earlier_after[..earlier_before.len()], earlier_before[..]);
        assert_eq!(texts(&earlier_after), ["first", "second"]);
        assert!(earlier_after[1].cursor > earlier_before[0].cursor);

        // Walking back a page at a time gives the same lists as the single pages.
        assert_eq!(paged(&view, LogFile::Events, 1).await, events_after);
        assert_eq!(paged(&view, LogFile::Earlier, 1).await, earlier_after);
    }
}
