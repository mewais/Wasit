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
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use wasit_control::TraceId;
use wasit_core::{Command, DriverDescriptor, ResumeMode, SpawnSpec};
use wasit_shim::{Error as ShimError, Record, RecordStream, ShimClient, ShimState, Sig};

use crate::config::RuntimeConfig;
use crate::continuation::{Continuation, Held};
use crate::core::{answer_request_id, ContinuePlan, Core};
use crate::diag::{self, Intent};
use crate::eventlog::{EventLog, LogView};
use crate::history::ImportMsg;
use crate::host_shell::HostShell;
use crate::note::{EarlierPlan, RuntimeNote};
use crate::store::{self, SessionFile};
use crate::stream::Subscriber;
use crate::wire::{
    CommandError, CommandOrigin, CommandOutcome, Done, LocalShellRecord, NotContinuable, Phase,
    RuntimeError, SessionEvent, SessionId, SessionSnapshot,
};

/// Outcome of a shell the runtime ran on the host.
struct ShellResult {
    record: LocalShellRecord,
    reply: CommandAnswer,
}

/// Bound on commands awaiting their journal round trip, and on messages deferred while the
/// initial replay runs.
const MAX_PENDING: usize = 256;
/// Bound on queued shim requests.
const MAX_OUTBOX: usize = 8192;
/// Records drained per wake-up before yielding to other branches.
const DRAIN_BATCH: usize = 256;

/// `(client, command_id)` of a de-duplicated command (see `CommandOrigin::key`).
pub(crate) type CommandKey = (String, crate::wire::CommandId);

/// The answer to a command-like request (a command, a gate operation, a `!` shell line).
pub(crate) type CommandAnswer = oneshot::Sender<Result<crate::wire::CommandReply, CommandError>>;
/// The answer to an idempotent operation (stop, continue, rename): `already` when there was
/// nothing left to do.
pub(crate) type DoneReply = oneshot::Sender<Result<Done, RuntimeError>>;

/// Mailbox messages.
pub(crate) enum Msg {
    Command {
        command: Command,
        /// Who sent it: the trace is journaled with the command, and a `(client, command_id)`
        /// pair de-duplicates it (see `Core::remembered`).
        origin: CommandOrigin,
        reply: CommandAnswer,
    },
    /// Raise or withdraw an external gate (see [`RuntimeNote::RaiseGate`]).
    Gate {
        op: GateOp,
        reply: CommandAnswer,
    },
    Stop {
        reply: DoneReply,
    },
    Continue {
        reply: DoneReply,
    },
    /// Another node continued the session (`Some`), or its hand-over was revoked (`None`), as
    /// the session's claims say (see `crate::claim`).
    Moved {
        to: Option<crate::wire::MovedTo>,
    },
    /// Another node took the running session over (`to`, from host `by`): stop this copy.
    TakenOver {
        to: crate::wire::MovedTo,
        by: String,
    },
    /// Set the user-given display name.
    Rename {
        name: Option<String>,
        reply: DoneReply,
    },
    /// Registers a live subscriber; the reply says how far the actor has published, or that
    /// a loading actor holds the subscription (see [`Subscription::Held`]).
    Subscribe {
        reply: oneshot::Sender<Subscription>,
    },
    /// A subscription a loading actor holds with its deferred messages, registered once it has
    /// loaded (`Busy` when too many messages are held). Made only by the actor itself.
    HeldSubscribe {
        reply: oneshot::Sender<Result<SubscribeReply, RuntimeError>>,
    },
}

/// An external gate operation.
pub(crate) enum GateOp {
    Raise(
        Box<wasit_core::GateRequest>,
        Option<wasit_core::TurnBinding>,
    ),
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

/// The answer to [`Msg::Subscribe`].
pub(crate) enum Subscription {
    /// Registered now.
    Now(SubscribeReply),
    /// The actor is loading: it is silent until it has loaded, and answers here then (so a
    /// subscriber never sees the replay). Meanwhile the subscriber reads the log's prefix.
    Held(oneshot::Receiver<Result<SubscribeReply, RuntimeError>>),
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
    /// The session's hand-over to another node, as its stored snapshot last showed it.
    pub moved_to: Option<crate::wire::MovedTo>,
    /// The manager's offline-replay permits: a catch-up from the journal file takes one, so
    /// that a boot adopting many running sessions reads few journals at once.
    pub replays: Arc<Semaphore>,
}

/// Where a loading actor reads history from (design C1/C2).
enum Catchup {
    /// From its source as it comes: a shim's attach stream, or a finished session's journal.
    Source,
    /// From the journal file of a running shim, at disk speed; at the file's end the actor
    /// attaches the shim from the next seq for the live tail. The permit is held until then.
    File(OwnedSemaphorePermit),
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
    Command(CommandAnswer),
    Stop(DoneReply),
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
    /// A live shim's stream, and the journal's last seq when it was attached from an adoption
    /// (`None` for a re-attach or a new shim): the catch-up target, see `Actor::catchup_to`.
    Live(Arc<ShimClient>, RecordStream, Option<u64>),
    Offline(RecordStream, ShimState),
    /// The journal file of a running shim, read from its first record (see [`Catchup::File`]).
    Catchup(RecordStream, OwnedSemaphorePermit),
    /// Could not reach a live shim; retry with backoff.
    Retry(String),
    /// A new process generation could not be spawned.
    SpawnFailed(String),
    /// The new process generation was not started: its claim was refused (`crate::claim`).
    Refused(crate::claim::Refusal),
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
    inflight: Option<BoxFuture<'static, (Op, Result<u64, ShimError>)>>,
    /// The signal lane: an [`Op::Signal`] in flight. Apart from `inflight` so a TERM or KILL
    /// goes out while a note waits for its ack (which the shim holds until the note is
    /// written); every other op stays in the ordered lane.
    signal_inflight: Option<BoxFuture<'static, (Op, Result<u64, ShimError>)>>,
    plan_future: Option<BoxFuture<'static, Option<EarlierPlan>>>,
    pending_spawn: Option<(wasit_shim::ShimSpec, bool)>,
    outbox: VecDeque<Op>,
    /// A shell command the runtime is running on the host. Only one runs at a time; a second
    /// `RunShell` while one is in flight is refused as [`CommandError::Busy`].
    shell: Option<BoxFuture<'static, ShellResult>>,

    live: bool,
    loading: bool,
    attach_token: String,
    pending: HashMap<String, Pending>,
    deferred: VecDeque<Msg>,
    /// The seq of an exit record applied while loading: sealed by `finish_loading`, once the
    /// deferred messages (which may start a new generation) have been handled.
    seal_when_loaded: Option<u64>,
    /// The catch-up target while loading from a live shim: the seq of the journal's last record
    /// when the adoption attached. Everything up to it is history, so nothing a record says
    /// ends the load before it (a session can have exited and been continued many times
    /// over); only the boundary, the stream's end, or an `exited` record at or beyond it
    /// (after which the attach note can never be journaled) does.
    catchup_to: Option<u64>,
    catchup: Catchup,
    replays: Arc<Semaphore>,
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
    /// When the stop ladder's next rung, `stop_step`, is due (see [`Actor::arm_stop`]).
    stop_stage: Option<Instant>,
    stop_step: StopStage,
    /// The stop of the current process has acted (stdin closed, TERM queued): a later arming,
    /// such as the read-back of the stop note, does nothing.
    stop_armed: bool,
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

/// Connect to a live shim and attach from `from`, or read the journal of a finished one. A
/// running shim's whole history (`from == 1`) is read from its journal file first instead:
/// the shim serves an attach at the pace of one socket and cuts off a slow reader, while the
/// file reads at disk speed (the attach follows at its end, see [`Catchup::File`]).
fn adopt_source(
    dir: PathBuf,
    run: PathBuf,
    from: u64,
    replays: Arc<Semaphore>,
) -> BoxFuture<'static, Source> {
    async move {
        match wasit_shim::probe_at(&dir, &run).await {
            Ok(ShimState::Running) if from == 1 => {
                // The semaphore is never closed.
                let Ok(permit) = replays.acquire_owned().await else {
                    return Source::Retry("replay permits closed".into());
                };
                match wasit_shim::read_journal(&dir, 1).await {
                    Ok(s) => Source::Catchup(s, permit),
                    Err(e) => Source::Retry(format!("read journal: {e}")),
                }
            }
            Ok(ShimState::Running) => match ShimClient::connect(&run).await {
                Ok(c) => {
                    let c = Arc::new(c);
                    // Read before attaching, so the target never lies beyond our attach note.
                    let journal = dir.join("journal.ndjson");
                    let target = tokio::task::spawn_blocking(move || {
                        crate::manager::last_complete_seq(&journal)
                    })
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .flatten();
                    match c.attach(from).await {
                        Ok(s) => Source::Live(c, s, target),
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
            Ok(s) => Source::Live(client, s, None),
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
                    Ok(s) => Source::Live(c, s, None),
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
        let mut core = Core::for_session(
            init.desc.clone(),
            &meta,
            Some(init.cfg.mode_hints.get(&meta.driver)),
        );
        if init.moved_to.is_some() {
            core.set_moved(init.moved_to);
        }
        let (file_tx, file_rx) = mpsc::unbounded_channel();
        let writer = tokio::spawn(persist(init.dir.clone(), init.file.clone(), file_rx));
        let source = adopt_source(
            init.dir.clone(),
            init.cfg.session_run_dir(&init.dir),
            1,
            init.replays.clone(),
        );
        let start_earlier = init.file.earlier.clone();
        let mut event_log = init.event_log;
        let log_writer = event_log.as_mut().and_then(|l| l.take_writer());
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
            inflight: None,
            signal_inflight: None,
            plan_future: None,
            pending_spawn: None,
            outbox: VecDeque::new(),
            shell: None,
            live: false,
            loading: true,
            attach_token: token(),
            pending: HashMap::new(),
            deferred: VecDeque::new(),
            seal_when_loaded: None,
            catchup_to: None,
            catchup: Catchup::Source,
            replays: init.replays,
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
            stop_step: StopStage::CloseStdin,
            stop_armed: false,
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
            let deadline = self.next_deadline();
            tokio::select! {
                r = opt_fut(&mut self.source) => {
                    self.source = None;
                    self.on_source(r);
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
                r = opt_fut(&mut self.inflight) => {
                    self.inflight = None;
                    self.on_op_done(r.0, r.1);
                }
                r = opt_fut(&mut self.signal_inflight) => {
                    self.signal_inflight = None;
                    self.on_op_done(r.0, r.1);
                }
                plan = opt_fut(&mut self.plan_future) => {
                    self.plan_future = None;
                    self.on_plan_ready(plan);
                }
                result = opt_fut(&mut self.shell) => {
                    self.shell = None;
                    self.local_shell(result.record, result.reply);
                }
                msg = rx.recv() => match msg {
                    Some(m) => self.on_msg(m),
                    None => break,
                },
                _ = sleep_until_opt(deadline) => self.on_timer(),
            }
        }
    }

    fn on_source(&mut self, s: Source) {
        match s {
            Source::Live(client, stream, target) => {
                // A re-attach keeps the adoption's target: seqs are the journal's own.
                self.catchup_to = target.or(self.catchup_to);
                // The file catch-up already applied the journal's end, an exit after which no
                // attach note can follow: there is nothing more to wait for.
                if self.loading
                    && self.core.process_ended()
                    && target.is_some_and(|t| t <= self.core.last_seq())
                {
                    self.finish_loading();
                }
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
                    self.journal_command(h.command, h.key, h.reply, h.intent, true);
                }
                for r in waiting.stops {
                    self.request_stop(r);
                }
            }
            Source::Catchup(stream, permit) => {
                self.stream = Some(stream);
                self.stream_is_live = false;
                self.offline_state = None;
                self.catchup = Catchup::File(permit);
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
            Source::Refused(refusal) => {
                if refusal.moved_to.is_some() {
                    self.set_moved(refusal.moved_to);
                }
                // The start unsealed the log before its claim was refused; nothing was appended
                // since, so the log is sealed again as it was (foreign readers need the seal).
                self.seal_log(self.core.last_seq());
                self.fail_continue(RuntimeError::InvalidState(refusal.reason));
            }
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

    fn on_plan_ready(&mut self, plan: Option<EarlierPlan>) {
        self.start_earlier = plan;
        self.file.earlier = None;
        if let Some((shim_spec, old_shim_closing)) = self.pending_spawn.take() {
            if old_shim_closing && self.stream_is_live && self.stream.is_some() {
                self.spawn_after_close = Some(shim_spec);
            } else {
                self.source = Some(self.new_shim_source(shim_spec));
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
        if let Catchup::File(permit) = std::mem::replace(&mut self.catchup, Catchup::Source) {
            // The end of the file, not of the shim: attach it for what follows (or, if it has
            // gone meanwhile, read the rest of its journal offline).
            drop(permit);
            self.source = Some(adopt_source(
                self.dir.clone(),
                self.cfg.session_run_dir(&self.dir),
                self.core.last_seq() + 1,
                self.replays.clone(),
            ));
            return;
        }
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
                self.replays.clone(),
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
        self.signal_inflight = None;
        self.drop_import(false);
        self.live = false;
        self.handshake_deadline = None;
        self.stop_stage = None;
        self.stop_armed = false;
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
        self.stop_armed = false;
    }

    /// A continue that was starting ended without a new process the runtime can talk to: the
    /// requests that asked for it get `error`; the commands held behind it were never journaled
    /// and get [`CommandError::ContinueFailed`] saying why.
    fn fail_continue(&mut self, error: RuntimeError) {
        self.spawn_after_close = None;
        self.pending_spawn = None;
        self.plan_future = None;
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
            let _ = r.send(Ok(Done::ALREADY)); // requester may have given up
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
        // A seal also needs the process to have ended now: an exit read on the way to the end
        // of a journal whose next generation still runs must never seal (see `on_record`).
        if let Some(seq) = self.seal_when_loaded.take() {
            if self.core.process_ended()
                && self.continuation.is_idle()
                && self.spawn_after_close.is_none()
            {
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
        let mut out = self.core.apply(&rec);
        // Diagnostics for what this record changed: only a record applied live is new; a replay
        // of the journal makes the same facts again.
        if self.live {
            for fact in &out.gate_facts {
                diag::gate_fact(&self.id, fact);
            }
        }
        self.snapshot_dirty = true;
        // A catch-up over a log that already holds this record's events wrote its blobs then:
        // writing them again is only disk work (a blob is its content's id).
        let derived = self.loading
            && out
                .events
                .iter()
                .chain(&out.earlier)
                .map(|e| e.cursor)
                .max()
                .is_some_and(|c| c <= self.log_cursor);
        if derived {
            out.blobs.clear();
        }
        for (id, bytes) in std::mem::take(&mut out.blobs) {
            crate::media::write_blob(&self.dir, id, bytes);
        }
        let resolved = out.resolved;
        let continued = if out.spawned {
            // A new process generation: an import given up on may go on with it.
            self.import_aborted = false;
            // An exit read earlier in the journal is no longer how the session ends.
            self.seal_when_loaded = None;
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
            let _ = r.send(Ok(Done::NEW)); // requester may have given up
        }
        for (tok, status) in resolved {
            if let Some(p) = self.pending.remove(&tok) {
                let replayed = out.replayed.contains(&tok);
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
                        let result =
                            result.map(|outcome| crate::wire::CommandReply { outcome, replayed });
                        let _ = r.send(result); // requester may have given up
                    }
                    Reply::Stop(r) => {
                        let _ = r.send(Ok(Done::NEW)); // requester may have given up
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
            self.stop_armed = false;
            self.outbox
                .retain(|op| matches!(op, Op::Note { token: Some(_), .. }));
            // While loading, the seal waits for `finish_loading` (see there); a live exit seals
            // at once. An exit only ends the load at the catch-up target: before it, a later
            // generation may follow (the load then ends at the boundary or the stream's end).
            if self.loading {
                self.seal_when_loaded = Some(rec.seq);
                if self.catchup_to.is_some_and(|t| rec.seq >= t) {
                    self.finish_loading();
                }
            } else {
                self.seal_log(rec.seq);
            }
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

    /// Starts the stop ladder: close stdin after the grace period, TERM after another, KILL
    /// after a third. Idempotent per process and connection: the stop is armed by the request
    /// itself (so a stalled journal cannot hold it up) and again by its note's read-back or a
    /// re-attach, and only the first starts the ladder. TERM and KILL go out in the signal lane,
    /// so a note whose ack the shim withholds does not delay them.
    fn arm_stop(&mut self) {
        if self.stop_armed {
            return;
        }
        self.stop_armed = true;
        self.stop_step = StopStage::CloseStdin;
        self.stop_stage = Some(Instant::now() + self.cfg.timeouts.stop_grace);
    }

    fn publish(&mut self, events: Vec<SessionEvent>) {
        // The snapshot first: a subscriber that reads the snapshot on an event must see a
        // state at least as new as that event.
        self.publish_snapshot();
        // A loading actor is silent: its subscribers are registered only once it has loaded
        // (see `on_msg`), and read what it publishes meanwhile from the log.
        if !self.loading {
            for e in &events {
                self.subs.retain(|s| s.offer(e.clone()));
            }
        }
        if let Some(max) = events.iter().map(|e| e.cursor).max() {
            self.last_published = self.last_published.max(max);
        }
    }

    fn publish_snapshot(&mut self) {
        if !self.snapshot_dirty {
            return;
        }
        if self.loading {
            // A session being rebuilt is silent: the snapshot stays as the offline/adopted one
            // until `finish_loading` publishes the rebuilt state.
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
        let Some(client) = self.client.clone() else {
            return;
        };
        if self.signal_inflight.is_none() {
            if let Some(i) = self
                .outbox
                .iter()
                .position(|op| matches!(op, Op::Signal(_)))
            {
                if let Some(Op::Signal(sig)) = self.outbox.remove(i) {
                    let client = client.clone();
                    self.signal_inflight =
                        Some(async move { (Op::Signal(sig), client.signal(sig).await) }.boxed());
                }
            }
        }
        if self.inflight.is_some() {
            return;
        }
        let next = self
            .outbox
            .iter()
            .position(|op| !matches!(op, Op::Signal(_)));
        let op = match next.and_then(|i| self.outbox.remove(i)) {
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
                    // Signals have their own lane (above); kept for completeness of the match.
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

    fn cwd(&self) -> &std::path::Path {
        self.pending_spec
            .cwd
            .as_deref()
            .map(std::path::Path::new)
            .unwrap_or_else(|| self.dir.as_path())
    }

    fn next_deadline(&self) -> Option<Instant> {
        [
            self.handshake_deadline,
            self.stop_stage,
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
                // A live process that is still starting is flagged, never killed: it may yet
                // complete its handshake, and only the user decides to stop it.
                let after_ms = self.cfg.timeouts.handshake.as_millis() as u64;
                self.push_op(Op::Note {
                    data: RuntimeNote::StillStarting { after_ms }.to_value(),
                    token: None,
                    attach: false,
                });
            }
        }
        if self.stop_stage.is_some_and(|t| t <= now) {
            let grace = self.cfg.timeouts.stop_grace;
            self.stop_stage = None;
            // `live`: attached past the boundary; a dropped connection re-arms on re-attach.
            if self.core.process_running() && self.live {
                match self.stop_step {
                    StopStage::CloseStdin => {
                        self.push_op(Op::Close);
                        self.stop_step = StopStage::Term;
                        self.stop_stage = Some(now + grace);
                    }
                    StopStage::Term => {
                        self.push_op(Op::Signal(Sig::Term));
                        self.stop_step = StopStage::Kill;
                        self.stop_stage = Some(now + grace);
                    }
                    StopStage::Kill => self.push_op(Op::Signal(Sig::Kill)),
                }
            }
        }
        if self.reconnect_at.is_some_and(|t| t <= now) {
            self.reconnect_at = None;
            self.source = Some(adopt_source(
                self.dir.clone(),
                self.cfg.session_run_dir(&self.dir),
                self.core.last_seq() + 1,
                self.replays.clone(),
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
            Msg::Subscribe { reply } if self.loading => {
                let (held, answer) = oneshot::channel();
                let _ = reply.send(Subscription::Held(answer)); // requester may have given up
                self.on_msg(Msg::HeldSubscribe { reply: held });
            }
            m if self.loading => {
                if self.deferred.len() >= MAX_PENDING {
                    self.answer_msg_busy(m);
                } else {
                    self.deferred.push_back(m);
                }
            }
            Msg::Subscribe { reply } => {
                let r = self.subscribe();
                let _ = reply.send(Subscription::Now(r)); // requester may have given up
            }
            Msg::HeldSubscribe { reply } => {
                let r = self.subscribe();
                let _ = reply.send(Ok(r)); // requester may have given up
            }
            Msg::Command {
                command,
                origin,
                reply,
            } => self.command(command, origin, reply),
            Msg::Gate { op, reply } => self.gate(op, reply),
            Msg::Stop { reply } => {
                if let Some(w) = self.continuation.waiting() {
                    // The process this stops is not there yet: the stop is journaled as soon as
                    // its shim is attached (or answered, if it never is).
                    w.stops.push(reply);
                } else if !self.takes_commands() || self.core.stop_requested() {
                    // No process, or its stop is journaled already: nothing left to do.
                    let _ = reply.send(Ok(Done::ALREADY)); // requester may have given up
                } else {
                    self.request_stop(reply);
                }
            }
            Msg::Continue { reply } => self.continue_session(reply),
            Msg::Moved { to } => self.set_moved(to),
            Msg::TakenOver { to, by } => self.taken_over(to, by),
            Msg::Rename { name, reply } => {
                if self.file.display_name == name {
                    let _ = reply.send(Ok(Done::ALREADY)); // requester may have given up
                    return;
                }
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

    /// Keep what the claims say of a hand-over in the snapshot (see [`Msg::Moved`]).
    fn set_moved(&mut self, to: Option<crate::wire::MovedTo>) {
        if self.core.snapshot().moved_to == to {
            return;
        }
        self.core.set_moved(to);
        self.snapshot_dirty = true;
        self.publish_snapshot();
    }

    /// Another node took the session over: record the move and stop the running process with
    /// the existing graceful stop (close stdin → TERM → KILL). Re-sent by every refresh while the
    /// session runs, so a stop already under way is not asked again.
    fn taken_over(&mut self, to: crate::wire::MovedTo, by: String) {
        self.set_moved(Some(to));
        if self.core.stop_requested()
            || self.continuation.waiting().is_some()
            || !self.takes_commands()
        {
            return;
        }
        let (reply, _) = oneshot::channel();
        self.request_stop_for(reply, Some(format!("taken over by {by}")));
    }

    /// Journal a stop of the running process; the reply comes when the core applies it.
    fn request_stop(&mut self, reply: DoneReply) {
        self.request_stop_for(reply, None);
    }

    /// [`Self::request_stop`], with why the runtime stops it on its own.
    fn request_stop_for(&mut self, reply: DoneReply, reason: Option<String>) {
        if self.pending.len() >= MAX_PENDING {
            let _ = reply.send(Err(RuntimeError::Busy("too many pending requests".into())));
            return;
        }
        let tok = token();
        self.push_op(Op::Note {
            data: RuntimeNote::Stop {
                token: tok.clone(),
                reason,
            }
            .to_value(),
            token: Some(tok.clone()),
            attach: false,
        });
        // Act now, not when the note is read back: a stalled journal must not hold up a stop.
        if self.live && self.core.process_running() {
            self.arm_stop();
        }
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
    fn save_file(&mut self, done: Option<DoneReply>) {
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

    fn command(&mut self, command: Command, origin: CommandOrigin, reply: CommandAnswer) {
        let key = origin.key();
        // A resend of a command the session applied: its first outcome, without journaling it
        // again. The core makes the same decision when it applies a note (two sends in flight
        // at once are both journaled); answering here only spares the journal the duplicate.
        if let Some(status) = key.as_ref().and_then(|k| self.core.remembered(k)) {
            let result = status
                .into_result()
                .map(|outcome| crate::wire::CommandReply {
                    outcome,
                    replayed: true,
                });
            let _ = reply.send(result); // requester may have given up
            return;
        }
        let intent = Intent::new(command.name(), origin.trace);
        let caps = self.desc.capabilities();
        let unsupported = match &command {
            Command::Interrupt => !caps.interrupt,
            Command::SetModel { .. } => !caps.set_model,
            Command::SetMode { .. } => !caps.set_mode,
            Command::RunSlash { .. } => !caps.slash_commands,
            Command::StopTask { .. } => !caps.stop_task,
            Command::SteerSubagent { .. } => !caps.subagents.steer,
            Command::Compact => !caps.compact,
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
        if matches!(&command, Command::RunShell { line, .. } if line.trim().is_empty()) {
            self.refuse(
                &intent,
                reply,
                CommandError::Invalid {
                    reason: "the command is empty".into(),
                },
            );
            return;
        }
        // A native-shell driver runs `!` through its own CLI: it goes down the normal dispatch.
        if let (Command::RunShell { line, timeout_ms }, true) =
            (&command, caps.run_shell_mode.is_runtime())
        {
            let (line, timeout_ms) = (line.clone(), *timeout_ms);
            if self.shell.is_some() {
                self.refuse(&intent, reply, CommandError::Busy);
                return;
            }
            if !self.core.process_running() {
                let reason = format!("the session is {}", self.core.snapshot().phase.name());
                self.refuse(&intent, reply, CommandError::NotRunning { reason });
                return;
            }
            self.shell = Some(Self::run_shell(
                line,
                self.cwd().to_path_buf(),
                timeout_ms,
                reply,
            ));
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
                self.continue_for(command, key, reply, intent);
            } else if self.core.answers_answered(&command).is_some() {
                // Answering twice is harmless: said so without a process to journal it for.
                let _ = reply.send(Ok(crate::wire::CommandReply {
                    outcome: CommandOutcome::AlreadyAnswered,
                    replayed: false,
                })); // requester may have given up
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
        self.journal_command(command, key, reply, intent, continued);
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
        key: Option<CommandKey>,
        reply: CommandAnswer,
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
                client: key.as_ref().map(|(c, _)| c.clone()),
                command_id: key.map(|(_, id)| id),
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
    fn continue_for(
        &mut self,
        command: Command,
        key: Option<CommandKey>,
        reply: CommandAnswer,
        intent: Intent,
    ) {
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
                key,
                reply,
                intent,
            });
        }
    }

    /// Answers a command-like request that cannot be journaled, and records that it was refused.
    fn refuse(&self, intent: &Intent, reply: CommandAnswer, err: CommandError) {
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
                let _ = r.send(Ok(Done::ALREADY)); // requester may have given up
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
                origin,
                reply,
            } => self.refuse(
                &Intent::new(command.name(), origin.trace),
                reply,
                CommandError::Busy,
            ),
            Msg::Gate { op, reply } => {
                self.refuse(&Intent::new(op.name(), None), reply, CommandError::Busy)
            }
            Msg::Stop { reply } | Msg::Continue { reply } | Msg::Rename { reply, .. } => {
                let _ = reply.send(Err(RuntimeError::Busy("session is loading".into())));
                // requester may have given up
            }
            Msg::HeldSubscribe { reply } => {
                let _ = reply.send(Err(RuntimeError::Busy("session is loading".into())));
                // requester may have given up
            }
            // Re-sent by the manager's next refresh while the snapshot does not show it.
            Msg::Moved { .. } | Msg::TakenOver { .. } => {}
            // Never deferred: answered `Held` at once.
            Msg::Subscribe { reply } => {
                let (held, answer) = oneshot::channel();
                let _ = held.send(Err(RuntimeError::Busy("session is loading".into())));
                let _ = reply.send(Subscription::Held(answer)); // requester may have given up
            }
        }
    }

    fn gate(&mut self, op: GateOp, reply: CommandAnswer) {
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
                gate,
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

    /// Journal a host-run or runtime-run shell command. Refused when no process runs, like an
    /// external gate: the shim that journals the note is gone (or refuses it) once the process
    /// has ended.
    fn local_shell(&mut self, shell: LocalShellRecord, reply: CommandAnswer) {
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

    /// Start `line` on the host and return the future the select loop polls for its outcome.
    /// The process starts now; its output is collected off the actor loop (see [`HostShell`]).
    fn run_shell(
        line: String,
        cwd: PathBuf,
        timeout_ms: Option<u64>,
        reply: CommandAnswer,
    ) -> BoxFuture<'static, ShellResult> {
        // `Some(0)` is no limit, like `None`.
        let timeout = timeout_ms.filter(|&ms| ms > 0).map(Duration::from_millis);
        match HostShell::start(line, cwd) {
            Ok(shell) => async move {
                let record = shell.finish(timeout).await;
                ShellResult { record, reply }
            }
            .boxed(),
            Err(record) => std::future::ready(ShellResult { record, reply }).boxed(),
        }
    }

    /// `sessions.continue`: the new process is up and attached when this answers `Ok`. A
    /// continue already under way is joined, not refused.
    fn continue_session(&mut self, reply: DoneReply) {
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
            // A retried continue of a session that is running already: nothing to start.
            Continuation::Idle if self.core.process_running() => {
                let _ = reply.send(Ok(Done::ALREADY)); // requester may have given up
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
                NotContinuable::ContinuedElsewhere => {
                    RuntimeError::InvalidState(self.core.snapshot().moved_to.as_ref().map_or_else(
                        || "the session was continued on another node".into(),
                        crate::claim::moved_refusal,
                    ))
                }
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
        // The trace of the request that created the session belongs to its first generation.
        // The plan for the conversation's earlier history of the first generation does too (an
        // interrupted one is continued from the journal's own state); every later connect
        // reloads the agent's file, which the core places by native id against the journal.
        self.start_trace = None;
        self.start_earlier = None;
        if self.core.earlier_decided() {
            self.file.earlier = None;
        }
        let spec_for_plan = spec.clone();
        self.file.spec = spec;
        self.save_file(None);
        self.reconnect_attempt = 0;
        self.continuation.begin();

        let plan_future = if self.core.earlier_decided() {
            match &spec_for_plan.resume {
                ResumeMode::Resume(native) => {
                    let cfg = self.cfg.clone();
                    let desc = self.desc.clone();
                    let spec_for_plan = spec_for_plan.clone();
                    let native = native.clone();
                    Some(Box::pin(async move {
                        crate::history::plan(&cfg, desc.as_ref(), &spec_for_plan, &native).await
                    }))
                }
                _ => None,
            }
        } else {
            None
        };

        self.pending_spawn = Some((shim_spec, old_shim_closing));
        if let Some(fut) = plan_future {
            self.plan_future = Some(fut);
        } else {
            self.on_plan_ready(None);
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
        let dir = self.dir.clone();
        let node = self.cfg.node.clone();
        async move {
            // Before anything else of the generation: a start that loses its claim (another
            // node continued the session) must leave no trace here.
            if let Err(refusal) =
                crate::claim::claim_next_start(&dir, node.clone(), None, false).await
            {
                return Source::Refused(refusal);
            }
            crate::owner::record_start(&id, &dir, node.as_ref()).await;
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
    done: Option<DoneReply>,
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
            let _ = w.send(result.clone().map(|()| Done::NEW)); // requester may have given up
        }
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
    #[cfg(unix)]
    use crate::wire::LocalShellRecord;
    use futures::future;
    use wasit_core::{GateChoice, GateChoiceKind, GateOwner, GateReason, GateRequest};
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
        a.command(steer(), CommandOrigin::default(), tx);
        assert!(
            matches!(
                rx.try_recv(),
                Ok(Err(CommandError::Unsupported { operation })) if operation == "steer_subagent"
            ),
            "claude does not claim steering"
        );

        let (mut a, _s) = ended_with(Arc::new(Steerable(wasit_claude::descriptor())));
        let (tx, mut rx) = oneshot::channel();
        a.command(steer(), CommandOrigin::default(), tx);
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

    /// Like [`ended_with`], but the first process is still running.
    fn running_with(desc: Arc<dyn DriverDescriptor>) -> (Actor, Scratch) {
        let (mut a, s) = ended_with(desc);
        a.core.apply(&Record {
            seq: 3,
            t: 3,
            kind: Kind::Spawned,
            data: serde_json::json!({"pid": 8, "argv": ["claude"]}),
            partial: false,
        });
        assert!(a.core.process_running());
        (a, s)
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
            moved_to: None,
            replays: Arc::new(Semaphore::new(1)),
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

    type Answer = oneshot::Receiver<Result<crate::wire::CommandReply, CommandError>>;

    /// A prompt arrives at the actor; its eventual answer.
    fn prompt(a: &mut Actor, text: &str) -> Answer {
        let (reply, rx) = oneshot::channel();
        a.on_msg(Msg::Command {
            command: Command::prompt(text),
            origin: CommandOrigin::default(),
            reply,
        });
        rx
    }

    fn explicit_continue(a: &mut Actor) -> oneshot::Receiver<Result<Done, RuntimeError>> {
        let (reply, rx) = oneshot::channel();
        a.on_msg(Msg::Continue { reply });
        rx
    }

    /// Nothing was journaled for anybody, and nobody waits any more.
    fn assert_clean(a: &Actor) {
        assert!(a.continuation.is_idle());
        assert!(a.pending.is_empty());
        assert!(a.shell.is_none(), "a shell is still running");
        assert!(
            !a.outbox
                .iter()
                .any(|op| matches!(op, Op::Note { token: Some(_), .. })),
            "a command note was queued"
        );
    }

    fn continue_failed(
        r: Result<Result<crate::wire::CommandReply, CommandError>, oneshot::error::TryRecvError>,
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

    /// A session restarted over a snapshot that already says `loaded: true` must not publish the
    /// intermediate states it rebuilds from the journal: pending gates and earlier phases must
    /// never flash while loading.
    #[tokio::test]
    async fn replay_over_a_loaded_snapshot_is_silent() {
        let (mut a, _s) = ended();
        let meta = a.file.meta();

        let request_id = "g1".to_string();
        let gate = GateRequest::Permission {
            request_id: request_id.clone(),
            tool_name: "shell".into(),
            kind: None,
            command: "echo hi".into(),
            cwd: "/tmp".into(),
            explanation: "needs approval".into(),
            choices: vec![GateChoice::agent(
                "allow_once",
                "Allow once",
                GateChoiceKind::AllowOnce,
            )],
            raw_input: serde_json::Value::Null,
            owner: GateOwner::default(),
        };
        let token = token();
        let records = vec![
            Record {
                seq: 1,
                t: 1,
                kind: Kind::Spawned,
                data: serde_json::json!({"pid": 7, "argv": ["claude"]}),
                partial: false,
            },
            Record {
                seq: 2,
                t: 2,
                kind: Kind::Note,
                data: RuntimeNote::RaiseGate {
                    token: token.clone(),
                    gate: Box::new(gate.clone()),
                    binding: None,
                }
                .to_value(),
                partial: false,
            },
            Record {
                seq: 3,
                t: 3,
                kind: Kind::Note,
                data: RuntimeNote::ResolveGate {
                    token: token.clone(),
                    request_id,
                    reason: GateReason::new("answered"),
                }
                .to_value(),
                partial: false,
            },
            Record {
                seq: 4,
                t: 4,
                kind: Kind::Exited,
                data: serde_json::json!({"code": 0}),
                partial: false,
            },
        ];

        let mut expected_core = Core::for_session(
            a.desc.clone(),
            &meta,
            Some(a.cfg.mode_hints.get(&meta.driver)),
        );
        for rec in &records {
            expected_core.apply(rec);
        }
        let expected = Arc::new(expected_core.snapshot().clone());

        // The actor restarts with the offline snapshot already loaded, and rebuilds from the
        // journal.
        a.core = Core::for_session(
            a.desc.clone(),
            &meta,
            Some(a.cfg.mode_hints.get(&meta.driver)),
        );
        a.snapshot_tx.send_replace(expected.clone());
        a.loading = true;
        a.snapshot_dirty = true;

        let shown = a.snapshot_tx.subscribe();

        a.publish_snapshot();
        assert_eq!(shown.borrow().phase, expected.phase);

        for (i, rec) in records.into_iter().enumerate() {
            a.on_record(rec);
            if i == 1 {
                // The replay builds a pending gate that must not be published while loading.
                assert!(!a.core.snapshot().pending_gates.is_empty());
                assert!(shown.borrow().pending_gates.is_empty());
            }
            a.publish_snapshot();
            assert!(shown.borrow().pending_gates.is_empty());
        }

        a.finish_loading();
        a.publish_snapshot();

        let final_snapshot = shown.borrow().clone();
        assert_eq!(*final_snapshot, *expected);
        assert!(final_snapshot.pending_gates.is_empty());
    }

    /// A loading actor offers nothing to subscribers: a subscription that arrives while it
    /// loads is held and answered once it has loaded, positioned after everything the replay
    /// published (which the subscriber reads from the log). Held like any deferred message, so
    /// bounded: beyond the bound it is refused with `Busy`.
    #[tokio::test]
    async fn a_loading_actor_answers_a_subscription_once_loaded() {
        let (mut a, _s) = ended();
        a.core = Core::for_session(
            a.desc.clone(),
            &a.file.meta(),
            Some(a.cfg.mode_hints.get(&a.file.meta().driver)),
        );
        a.loading = true;
        let (reply, mut first) = oneshot::channel();
        a.on_msg(Msg::Subscribe { reply });
        let Ok(Subscription::Held(mut answer)) = first.try_recv() else {
            panic!("a loading actor answered with a registration");
        };
        assert!(a.subs.is_empty(), "registered while loading");
        a.on_record(Record {
            seq: 1,
            t: 1,
            kind: Kind::Spawned,
            data: serde_json::json!({"pid": 7, "argv": ["claude"]}),
            partial: false,
        });
        assert!(a.last_published > 0, "the replay published nothing");
        assert!(answer.try_recv().is_err(), "answered while loading");
        // The journal's exit record, its last one when the adoption attached, ends the load.
        a.catchup_to = Some(2);
        a.on_record(Record {
            seq: 2,
            t: 2,
            kind: Kind::Exited,
            data: serde_json::json!({"code": 0}),
            partial: false,
        });
        assert!(!a.loading);
        let r = answer.try_recv().expect("answered once loaded").unwrap();
        assert_eq!(r.through, a.last_published);
        let mut live = r.live;
        assert!(
            live.try_recv().is_err(),
            "the replay reached the subscriber"
        );

        // Bounded like the other held messages.
        a.loading = true;
        for _ in 0..MAX_PENDING {
            let (reply, _keep) = oneshot::channel();
            a.deferred.push_back(Msg::Rename { name: None, reply });
        }
        let (reply, mut first) = oneshot::channel();
        a.on_msg(Msg::Subscribe { reply });
        let Ok(Subscription::Held(mut refused)) = first.try_recv() else {
            panic!("a loading actor answered with a registration");
        };
        assert!(matches!(refused.try_recv(), Ok(Err(RuntimeError::Busy(_)))));
        a.deferred.clear();
        a.loading = false;
    }

    /// A record of `kind` at `seq`, as the shim journals it.
    fn rec(seq: u64, kind: Kind, data: serde_json::Value) -> Record {
        Record {
            seq,
            t: seq,
            kind,
            data,
            partial: false,
        }
    }

    /// Two generations: the first exits (seq 3), the second is spawned and still runs, with a
    /// gate pending in the first that a later record resolves.
    fn two_generations() -> Vec<Record> {
        vec![
            rec(
                1,
                Kind::Spawned,
                serde_json::json!({"pid": 7, "argv": ["claude"]}),
            ),
            rec(2, Kind::Err, serde_json::json!("one")),
            rec(3, Kind::Exited, serde_json::json!({"code": 0})),
            rec(
                4,
                Kind::Spawned,
                serde_json::json!({"pid": 8, "argv": ["claude"]}),
            ),
            rec(5, Kind::Err, serde_json::json!("two")),
            rec(6, Kind::Err, serde_json::json!("three")),
        ]
    }

    /// An actor that is loading the journal from its start into a fresh core, with an event log
    /// and a live subscriber, as an adoption of a running session does.
    async fn loading_with_log() -> (Actor, Scratch, mpsc::Receiver<SessionEvent>) {
        let (mut a, s) = ended();
        a.core = Core::for_session(
            a.desc.clone(),
            &a.file.meta(),
            Some(a.cfg.mode_hints.get(&a.file.meta().driver)),
        );
        let mut log = EventLog::open(&s.0, "test", 0, None).await.unwrap();
        a.log_writer = log.take_writer();
        a.event_log = Some(log);
        a.loading = true;
        a.stream_is_live = true;
        let (sub, rx) = Subscriber::new(1 << 16);
        a.subs.push(sub);
        (a, s, rx)
    }

    /// The seal the actor's event log ended up with: `(journal_len, last_seq)` from `meta.json`,
    /// once the writer has finished.
    async fn written_seal(a: &mut Actor, dir: &std::path::Path) -> Option<u64> {
        a.event_log = None;
        if let Some(w) = a.log_writer.take() {
            w.await.unwrap();
        }
        let meta: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("derived").join("meta.json")).unwrap())
                .unwrap();
        meta["seal"]["last_seq"].as_u64()
    }

    /// The bug this guards: an `exited` of the first generation ended the load at once, so the
    /// actor published every later intermediate state and sealed the log with the first
    /// generation's snapshot while the second ran.
    #[tokio::test]
    async fn two_generation_journal_stays_silent_until_end() {
        let (mut a, s, mut sub) = loading_with_log().await;
        a.catchup_to = Some(6);
        let shown = a.snapshot_tx.subscribe();
        let before = shown.borrow().clone();
        let records = two_generations();
        let last = records.len() - 1;
        let mut flips = 0;
        for (i, r) in records.into_iter().enumerate() {
            let was = a.loading;
            a.on_record(r);
            a.publish_snapshot();
            if was && !a.loading {
                flips += 1;
            }
            if i < last {
                assert!(a.loading, "loading ended at record {}", i + 1);
                assert!(
                    Arc::ptr_eq(&shown.borrow(), &before),
                    "published while loading"
                );
                assert!(
                    sub.try_recv().is_err(),
                    "offered to a subscriber while loading"
                );
            }
        }
        // The attach note at the target + 1 is the boundary: the load ends there, once.
        a.on_boundary();
        assert_eq!(flips, 0);
        assert!(!a.loading);
        a.publish_snapshot();
        assert_eq!(shown.borrow().generation, 2);
        assert!(a.core.process_running());
        assert!(a.seal_when_loaded.is_none());
        assert_eq!(
            written_seal(&mut a, &s.0).await,
            None,
            "sealed while generation 2 runs"
        );
    }

    /// The same journal read offline (the shim gone): the load ends at the stream's end, not at
    /// the first generation's exit, and nothing is sealed for a process that never exited.
    #[tokio::test]
    async fn two_generation_offline_journal_ends_loading_at_its_end() {
        let (mut a, s, _sub) = loading_with_log().await;
        a.stream_is_live = false;
        for r in two_generations() {
            a.on_record(r);
            assert!(a.loading);
        }
        a.stream_ended();
        assert!(!a.loading);
        assert_eq!(written_seal(&mut a, &s.0).await, None);
    }

    /// A live shim whose process has exited cannot journal the attach note: the exit that is the
    /// journal's last record at the catch-up target ends the load, and seals.
    #[tokio::test]
    async fn exit_as_last_record_still_finishes_loading() {
        let (mut a, s, _sub) = loading_with_log().await;
        let mut records = two_generations();
        records.push(rec(7, Kind::Exited, serde_json::json!({"code": 0})));
        a.catchup_to = Some(7);
        for r in records {
            assert!(a.loading);
            a.on_record(r);
        }
        assert!(!a.loading, "the last exit did not end the load");
        assert_eq!(a.core.snapshot().generation, 2);
        assert_eq!(written_seal(&mut a, &s.0).await, Some(7));
    }

    /// One generation, ended: loads and seals as before.
    #[tokio::test]
    async fn single_generation_unchanged() {
        let (mut a, s, _sub) = loading_with_log().await;
        a.catchup_to = Some(3);
        let records = two_generations().into_iter().take(3).collect::<Vec<_>>();
        for r in records {
            assert!(a.loading);
            a.on_record(r);
        }
        assert!(!a.loading);
        a.publish_snapshot();
        assert!(matches!(a.snapshot_tx.borrow().phase, Phase::Exited { .. }));
        assert_eq!(written_seal(&mut a, &s.0).await, Some(3));
    }

    /// A claude journal whose tool result carries an inline image (a blob), then more output.
    fn journal_with_a_blob() -> Vec<Record> {
        let data = wasit_core::content::b64_encode(&[7u8; 4096]);
        let image = serde_json::json!({"type": "user", "message": {"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "t1", "content": [
                {"type": "image", "source": {"type": "base64", "data": data, "media_type": "image/png"}}
            ]}
        ]}});
        let text = serde_json::json!({"type": "assistant", "message": {"id": "m1", "role": "assistant",
            "content": [{"type": "text", "text": "seen"}]}});
        let call = serde_json::json!({"type": "assistant", "message": {"id": "m0", "role": "assistant",
            "content": [{"type": "tool_use", "id": "t1", "name": "Read", "input": {"file_path": "a.png"}}]}});
        let start = RuntimeNote::Start {
            spec: Box::new(SpawnSpec::default()),
            trace: None,
            earlier: None,
        };
        vec![
            rec(
                1,
                Kind::Spawned,
                serde_json::json!({"pid": 7, "argv": ["claude"]}),
            ),
            rec(2, Kind::Note, start.to_value()),
            rec(3, Kind::Out, serde_json::json!(call.to_string())),
            rec(4, Kind::Out, serde_json::json!(image.to_string())),
            rec(5, Kind::Out, serde_json::json!(text.to_string())),
            rec(6, Kind::Exited, serde_json::json!({"code": 0})),
        ]
    }

    /// Every file under the session's blob store.
    fn blob_files(dir: &std::path::Path) -> Vec<PathBuf> {
        std::fs::read_dir(crate::media::blobs_dir(dir))
            .map(|d| d.map(|e| e.unwrap().path()).collect())
            .unwrap_or_default()
    }

    /// An actor catching up over an event log that already holds every event of the journal
    /// (a restart) redoes none of the derived work: no blob written, nothing appended.
    #[tokio::test]
    async fn catch_up_with_complete_derived_log_writes_no_blobs_and_no_log_appends() {
        // First load: the log and the blob store are derived.
        let (mut a, s, _sub) = loading_with_log().await;
        a.catchup_to = Some(6);
        for r in journal_with_a_blob() {
            a.on_record(r);
        }
        assert!(!a.loading);
        assert_eq!(written_seal(&mut a, &s.0).await, Some(6));
        let deadline = Instant::now() + Duration::from_secs(5);
        while blob_files(&s.0).is_empty() {
            assert!(Instant::now() < deadline, "the first load wrote no blob");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let paths = crate::eventlog::Paths::new(&s.0);
        let events = std::fs::read(&paths.events).unwrap();
        assert!(!events.is_empty());
        std::fs::remove_dir_all(crate::media::blobs_dir(&s.0)).unwrap();

        // The restart: a fresh core over the complete log.
        a.core = Core::for_session(
            a.desc.clone(),
            &a.file.meta(),
            Some(a.cfg.mode_hints.get(&a.file.meta().driver)),
        );
        let mut log = EventLog::open(&s.0, "test", 0, None).await.unwrap();
        a.log_writer = log.take_writer();
        a.event_log = Some(log);
        a.log_cursor = crate::replay::last_cursor(&paths).await.unwrap();
        assert!(a.log_cursor > 0);
        a.loading = true;
        a.catchup_to = None;
        for r in journal_with_a_blob() {
            a.on_record(r);
        }
        a.event_log = None;
        if let Some(w) = a.log_writer.take() {
            w.await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(blob_files(&s.0).is_empty(), "a blob was written again");
        assert_eq!(
            std::fs::read(&paths.events).unwrap(),
            events,
            "the log was appended to"
        );
    }

    /// A claude journal of `n` records with a realistic mix: prompts, assistant text, tool calls
    /// with large results (a few very large), subagent scopes, and a new process generation
    /// every quarter. Returns its size in bytes.
    fn write_realistic_journal(path: &std::path::Path, n: u64) -> u64 {
        use std::io::Write as _;
        struct Journal {
            w: std::io::BufWriter<std::fs::File>,
            seq: u64,
            bytes: u64,
        }
        impl Journal {
            fn put(&mut self, kind: Kind, data: serde_json::Value) {
                self.seq += 1;
                let line = serde_json::to_string(&rec(self.seq, kind, data)).unwrap();
                writeln!(self.w, "{line}").unwrap();
                self.bytes += line.len() as u64 + 1;
            }
        }
        let mut j = Journal {
            w: std::io::BufWriter::new(std::fs::File::create(path).unwrap()),
            seq: 0,
            bytes: 0,
        };
        let generation_every = (n / 4).max(8);
        let start = || {
            RuntimeNote::Start {
                spec: Box::new(SpawnSpec::default()),
                trace: None,
                earlier: None,
            }
            .to_value()
        };
        let out = |v: serde_json::Value| serde_json::json!(v.to_string());
        let filler = "lorem ipsum dolor sit amet, consectetur adipiscing elit. ".repeat(80);
        j.put(
            Kind::Spawned,
            serde_json::json!({"pid": 7, "argv": ["claude"]}),
        );
        j.put(Kind::Note, start());
        let mut i = 0u64;
        while j.seq < n - 1 {
            i += 1;
            if j.seq.is_multiple_of(generation_every) && j.seq + 3 < n {
                j.put(Kind::Exited, serde_json::json!({"code": 0}));
                j.put(
                    Kind::Spawned,
                    serde_json::json!({"pid": 7 + i, "argv": ["claude"]}),
                );
                j.put(Kind::Note, start());
                continue;
            }
            let call = format!("toolu_{i}");
            let line = match i % 10 {
                0 => serde_json::json!({"type": "user", "message": {"role": "user",
                    "content": [{"type": "text", "text": format!("prompt {i}")}]}}),
                1..=3 => {
                    serde_json::json!({"type": "assistant", "message": {"id": format!("m{i}"),
                    "role": "assistant", "content": [{"type": "text", "text": &filler[..400]}]}})
                }
                4 => serde_json::json!({"type": "assistant", "message": {"id": format!("m{i}"),
                    "role": "assistant", "content": [{"type": "tool_use", "id": call,
                    "name": "Bash", "input": {"command": "cat big.log"}}]}}),
                5 => {
                    // Mostly ~4 KB results, one in fifty a large one (~45 KB).
                    let size = if i % 500 == 5 {
                        filler.len() * 10
                    } else {
                        4000
                    };
                    let text: String = filler.chars().cycle().take(size).collect();
                    serde_json::json!({"type": "user", "message": {"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": format!("toolu_{}", i - 1), "content": text}]}})
                }
                6 => serde_json::json!({"type": "assistant", "message": {"id": format!("m{i}"),
                    "role": "assistant", "content": [{"type": "tool_use", "id": call,
                    "name": "Task", "input": {"description": "sub", "prompt": "look"}}]}}),
                7 => {
                    serde_json::json!({"type": "assistant", "parent_tool_use_id": format!("toolu_{}", i - 1),
                    "message": {"id": format!("m{i}"), "content": [{"type": "text", "text": &filler[..600]}]}})
                }
                8 => {
                    serde_json::json!({"type": "user", "parent_tool_use_id": format!("toolu_{}", i - 2),
                    "message": {"role": "user", "content": [{"type": "tool_result",
                    "tool_use_id": format!("toolu_{}", i - 2), "content": &filler[..1200]}]}})
                }
                _ => serde_json::json!({"type": "assistant", "message": {"id": format!("m{i}"),
                    "role": "assistant", "content": [{"type": "text", "text": &filler[..200]}]}}),
            };
            j.put(Kind::Out, out(line));
        }
        j.put(Kind::Exited, serde_json::json!({"code": 0}));
        j.w.flush().unwrap();
        j.bytes
    }

    /// Time to read and parse the journal alone, and to load it through the actor as an
    /// adoption of a running session does (file catch-up, with an event log): `(parse, load)`.
    async fn measure_load(n: u64) -> (Duration, Duration, u64) {
        let (mut a, s, _sub) = loading_with_log().await;
        a.subs.clear();
        a.stream_is_live = false;
        let bytes = write_realistic_journal(&s.0.join("journal.ndjson"), n);

        let t = std::time::Instant::now();
        let mut stream = wasit_shim::read_journal(&s.0, 1).await.unwrap();
        let mut count = 0u64;
        while let Some(r) = stream.next().await {
            r.unwrap();
            count += 1;
        }
        let parse = t.elapsed();
        assert_eq!(count, n);

        let t = std::time::Instant::now();
        let permit = a.replays.clone().acquire_owned().await.unwrap();
        a.on_source(Source::Catchup(
            wasit_shim::read_journal(&s.0, 1).await.unwrap(),
            permit,
        ));
        // As `run` drives it: records, then the source that follows the file's end (no shim
        // runs here, so the rest of the journal is read offline and ends the load).
        while a.loading {
            if a.stream.is_some() {
                let item = next_record(&mut a.stream).await;
                a.on_stream_item(item);
            } else if let Some(src) = a.source.take() {
                let src = src.await;
                a.on_source(src);
            } else {
                panic!("loading with nothing to read");
            }
        }
        let load = t.elapsed();
        assert_eq!(a.core.last_seq(), n);
        assert!(
            a.core.snapshot().generation >= 4,
            "{}",
            a.core.snapshot().generation
        );
        drop(s);
        (parse, load, bytes)
    }

    /// B4 of the transcript-loading design: a 300k-record (~300 MB) journal. Run with
    /// `cargo test --release -p wasit-runtime --lib -- --ignored load_300k_records`.
    #[tokio::test]
    #[ignore = "measurement: ~300 MB journal, run in release"]
    async fn load_300k_records() {
        let (parse, load, bytes) = measure_load(300_000).await;
        eprintln!(
            "300k records, {} MB: read+parse {parse:?}, load (parse+apply+log) {load:?}, apply ~{:?}",
            bytes / 1_000_000,
            load.saturating_sub(parse)
        );
    }

    /// The CI guard of [`load_300k_records`]: 30k records load in under 2 s (release; a
    /// debug build is given ten times that).
    #[tokio::test]
    async fn load_30k_records_quickly() {
        let (parse, load, bytes) = measure_load(30_000).await;
        let budget = if cfg!(debug_assertions) {
            Duration::from_secs(20)
        } else {
            Duration::from_secs(2)
        };
        assert!(
            load < budget,
            "30k records ({bytes} B): parse {parse:?}, load {load:?} over {budget:?}"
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
                a.journal_command(h.command, h.key, h.reply, h.intent, true);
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
            None,
            held,
            Intent::new("prompt", None),
            true,
        );
        let (direct, mut direct_rx) = oneshot::channel();
        a.journal_command(
            Command::prompt("direct"),
            None,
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
            origin: CommandOrigin::default(),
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
        // No process came up: nothing to stop.
        assert!(matches!(stop.try_recv(), Ok(Ok(Done::ALREADY))));
        assert_clean(&a);
    }

    /// Stop note read-back must not re-arm or double-send TERM/KILL.
    #[tokio::test]
    async fn stop_readback_does_not_double_signal() {
        let (mut a, _s) = running_with(wasit_claude::descriptor());
        a.live = true;
        let (reply, _rx) = oneshot::channel();
        a.on_msg(Msg::Stop { reply });
        let token = match a.outbox.front() {
            Some(Op::Note { token: Some(t), .. }) => t.clone(),
            _ => panic!("stop note not queued"),
        };

        let rec = Record {
            seq: 5,
            t: 5,
            kind: Kind::Note,
            data: RuntimeNote::Stop {
                token: token.clone(),
                reason: None,
            }
            .to_value(),
            partial: false,
        };

        a.on_stream_item(Some(Ok(rec.clone())));
        a.on_timer();

        // Drive ladder: close (t0), TERM (t1), KILL (t2).
        if let Some(t) = a.stop_stage.as_mut() {
            *t = Instant::now() - Duration::from_millis(1);
        }
        a.on_timer();
        assert!(
            a.outbox.iter().any(|op| matches!(op, Op::Close)),
            "close stdin not queued"
        );

        if let Some(t) = a.stop_stage.as_mut() {
            *t = Instant::now() - Duration::from_millis(1);
        }
        a.on_timer();
        let term_count = a
            .outbox
            .iter()
            .filter(|op| matches!(op, Op::Signal(Sig::Term)))
            .count();
        assert_eq!(term_count, 1, "TERM must be queued once");

        // Read back the stop note mid-ladder: must not add another TERM.
        a.on_stream_item(Some(Ok(rec.clone())));
        a.on_timer();
        let term_count_after = a
            .outbox
            .iter()
            .filter(|op| matches!(op, Op::Signal(Sig::Term)))
            .count();
        assert_eq!(term_count_after, term_count, "stop note re-armed TERM");

        // Final stage: KILL once.
        a.stop_stage = Some(Instant::now() - Duration::from_millis(1));
        a.on_timer();
        let kill_count = a
            .outbox
            .iter()
            .filter(|op| matches!(op, Op::Signal(Sig::Kill)))
            .count();
        assert!(kill_count <= 1, "KILL duplicated");
    }

    /// Interrupt stays journal-first: a stalled journal queues only a note, no signal inline.
    #[tokio::test]
    async fn interrupt_is_journal_first_even_when_blocked() {
        let (mut a, _s) = running_with(wasit_claude::descriptor());
        a.live = true;
        let (reply, mut rx) = oneshot::channel();
        a.on_msg(Msg::Command {
            command: Command::Interrupt,
            origin: CommandOrigin::default(),
            reply,
        });
        assert!(
            rx.try_recv().is_err(),
            "interrupt answered without journal round-trip"
        );
        assert!(
            a.outbox.iter().all(|op| matches!(op, Op::Note { .. })),
            "interrupt queued non-note ops"
        );
        a.on_timer();
        assert!(
            a.outbox.iter().all(|op| matches!(op, Op::Note { .. })),
            "signal sent before note applied"
        );
    }

    /// Stop arms the ladder immediately even if a note is stuck: close stdin first, TERM after the grace, then KILL.
    #[tokio::test]
    async fn stop_signals_even_with_inflight_note() {
        let (mut a, _s) = running_with(wasit_claude::descriptor());
        a.live = true;
        // Simulate a request already in flight that will never resolve.
        a.inflight = Some(Box::pin(async {
            future::pending::<(Op, Result<u64, ShimError>)>().await
        }));

        let (reply, mut rx) = oneshot::channel();
        a.on_msg(Msg::Stop { reply });
        assert!(
            rx.try_recv().is_err(),
            "stop answered before journal reflex"
        );
        assert!(a.stop_stage.is_some(), "stop ladder not armed");

        // First grace: close stdin queued, no TERM yet.
        if let Some(t) = a.stop_stage.as_mut() {
            *t = Instant::now() - Duration::from_millis(1);
        }
        a.on_timer();
        assert!(
            a.outbox.iter().any(|op| matches!(op, Op::Close)),
            "close stdin not queued"
        );
        assert!(
            !a.outbox
                .iter()
                .any(|op| matches!(op, Op::Signal(Sig::Term))),
            "TERM sent before stop_grace"
        );

        // Second stage: TERM fires even though ordered lane is stuck.
        if let Some(t) = a.stop_stage.as_mut() {
            *t = Instant::now() - Duration::from_millis(1);
        }
        a.on_timer();
        assert!(
            a.outbox
                .iter()
                .any(|op| matches!(op, Op::Signal(Sig::Term))),
            "TERM not queued after grace with inflight note"
        );

        // Third stage: KILL after another grace.
        a.stop_stage = Some(Instant::now() - Duration::from_millis(1));
        a.on_timer();
        assert!(
            a.outbox
                .iter()
                .any(|op| matches!(op, Op::Signal(Sig::Kill))),
            "KILL not queued after second grace"
        );
    }

    /// `RunShell` on a driver with `run_shell_mode == Runtime` is executed by the runtime and
    /// journaled as a `LocalShell` event.
    #[tokio::test]
    async fn runtime_runs_shell_when_driver_cannot() {
        let (mut a, _s) = running_with(wasit_claude::descriptor());
        let (reply, mut rx) = oneshot::channel();
        a.on_msg(Msg::Command {
            command: Command::RunShell {
                line: "echo hi".into(),
                timeout_ms: None,
            },
            origin: CommandOrigin::default(),
            reply,
        });
        assert!(a.shell.is_some(), "shell future was spawned");
        assert!(rx.try_recv().is_err(), "not answered yet");

        // Drive the shell future to completion outside the actor loop.
        let ShellResult { record, reply } = a.shell.take().unwrap().await;
        a.local_shell(record, reply);

        // The note is journaled and answered once the core applies it.
        let Some(Op::Note {
            data,
            token: Some(tok),
            ..
        }) = a.outbox.pop_front()
        else {
            panic!("no local_shell note was queued");
        };
        let note: RuntimeNote = serde_json::from_value(data).unwrap();
        let RuntimeNote::LocalShell {
            command,
            output,
            exit_code,
            ..
        } = note
        else {
            panic!("expected LocalShell note, got {note:?}");
        };
        assert_eq!(command, "echo hi");
        assert_eq!(output.trim(), "hi");
        assert_eq!(exit_code, Some(0));

        // Simulate the journal round trip: the note is acked, then the record comes back.
        a.on_op_done(
            Op::Note {
                data: RuntimeNote::LocalShell {
                    token: tok.clone(),
                    command: command.clone(),
                    cwd: None,
                    exit_code,
                    output: output.clone(),
                    output_truncated: false,
                }
                .to_value(),
                token: Some(tok.clone()),
                attach: false,
            },
            Ok(42),
        );
        a.on_record(Record {
            seq: 4,
            t: 4,
            kind: Kind::Note,
            data: RuntimeNote::LocalShell {
                token: tok,
                command,
                cwd: None,
                exit_code,
                output,
                output_truncated: false,
            }
            .to_value(),
            partial: false,
        });
        assert_eq!(
            rx.try_recv().unwrap().unwrap().outcome,
            CommandOutcome::Sent
        );
        assert_clean(&a);
    }

    /// A fifo in the scratch dir and its write end, held open by the test: `head -n 1` of the
    /// fifo runs until the test writes a line, a command whose lifetime the test controls with
    /// no sleeps; `cat` of it runs until killed. Opening read+write does not block on Linux.
    #[cfg(unix)]
    fn fifo(s: &Scratch) -> (PathBuf, std::fs::File) {
        let path = s.0.join(format!("fifo-{}", fastrand::u32(..)));
        let st = std::process::Command::new("mkfifo")
            .arg(&path)
            .status()
            .expect("mkfifo");
        assert!(st.success());
        let w = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        (path, w)
    }

    #[cfg(unix)]
    /// Await the running shell; the timeout only guards against a hang failing silently.
    async fn shell_done(a: &mut Actor) -> ShellResult {
        let f = a.shell.take().expect("a shell is running");
        tokio::time::timeout(Duration::from_secs(10), f)
            .await
            .expect("shell did not finish")
    }

    #[cfg(unix)]
    fn run_shell(
        a: &mut Actor,
        line: String,
        timeout_ms: Option<u64>,
    ) -> oneshot::Receiver<Result<crate::wire::CommandReply, CommandError>> {
        let (reply, rx) = oneshot::channel();
        a.on_msg(Msg::Command {
            command: Command::RunShell { line, timeout_ms },
            origin: CommandOrigin::default(),
            reply,
        });
        rx
    }

    /// A second `RunShell` while one is running is refused as busy.
    #[cfg(unix)]
    #[tokio::test]
    async fn second_shell_while_one_runs_is_busy() {
        let (mut a, s) = running_with(wasit_claude::descriptor());
        let (path, mut w) = fifo(&s);
        let _rx1 = run_shell(&mut a, format!("head -n 1 {}", path.display()), None);
        assert!(a.shell.is_some());

        let mut rx2 = run_shell(&mut a, "echo hi".into(), None);
        assert!(
            matches!(rx2.try_recv(), Ok(Err(CommandError::Busy))),
            "second shell should be refused as busy"
        );

        // The line stays in the fifo while `w` is open, whenever `head` opens it.
        std::io::Write::write_all(&mut w, b"done\n").unwrap();
        let ShellResult { record, .. } = shell_done(&mut a).await;
        assert_eq!(record.exit_code, Some(0), "{record:?}");
        assert_eq!(record.output, "done\n");
    }

    /// A long-running shell does not hold up the actor: a prompt is journaled while it runs,
    /// and the shell's own outcome arrives after.
    #[cfg(unix)]
    #[tokio::test]
    async fn long_running_shell_does_not_block_actor() {
        let (mut a, s) = running_with(wasit_claude::descriptor());
        let (path, mut w) = fifo(&s);
        let mut rx = run_shell(&mut a, format!("head -n 1 {}", path.display()), None);
        assert!(a.shell.is_some(), "shell future was spawned");

        let _prompt_rx = prompt(&mut a, "hello");
        assert!(
            a.outbox
                .iter()
                .any(|op| matches!(op, Op::Note { token: Some(_), .. })),
            "prompt was journaled while shell runs"
        );
        assert!(
            rx.try_recv().is_err(),
            "the shell is not answered before it ends"
        );

        std::io::Write::write_all(&mut w, b"done\n").unwrap();
        let ShellResult { record, .. } = shell_done(&mut a).await;
        assert_eq!(record.exit_code, Some(0), "{record:?}");
    }

    /// A handshake deadline that passes while the process is alive journals a non-fatal note and
    /// no signal: nothing is sent to the process, and the stop escalation is not armed. The note,
    /// applied, flags the session slow and leaves it starting.
    #[tokio::test]
    async fn slow_start_is_flagged_not_killed() {
        use crate::wire::{NoticeCode, SessionEventKind};
        let (mut a, _s) = running_with(wasit_claude::descriptor());
        a.core.apply(&Record {
            seq: 4,
            t: 4,
            kind: Kind::Note,
            data: RuntimeNote::Start {
                spec: Box::default(),
                trace: None,
                earlier: None,
            }
            .to_value(),
            partial: false,
        });
        assert!(a.core.handshake_pending());
        a.live = true;
        a.handshake_deadline = Some(Instant::now() - Duration::from_millis(1));
        a.on_timer();
        assert!(!a.outbox.iter().any(|op| matches!(op, Op::Signal(_))));
        assert!(a.stop_stage.is_none());
        let data = match a.outbox.front() {
            Some(Op::Note { data, .. }) => data.clone(),
            _ => panic!("no note journaled at the deadline"),
        };
        assert!(matches!(
            serde_json::from_value::<RuntimeNote>(data.clone()),
            Ok(RuntimeNote::StillStarting { .. })
        ));
        let out = a.core.apply(&Record {
            seq: 5,
            t: 5,
            kind: Kind::Note,
            data,
            partial: false,
        });
        assert_eq!(a.core.snapshot().phase, Phase::Starting);
        assert!(a.core.snapshot().slow_start);
        assert!(out.events.iter().any(|e| matches!(
            &e.kind,
            SessionEventKind::Notice {
                code: NoticeCode::StillStarting,
                ..
            }
        )));
    }

    /// A shell that exceeds its timeout is killed and recorded with no exit code.
    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_kills_the_command() {
        let (mut a, s) = running_with(wasit_claude::descriptor());
        let (path, _w) = fifo(&s);
        let _rx = run_shell(
            &mut a,
            format!("echo before; cat {}", path.display()),
            Some(50),
        );
        let ShellResult { record, .. } = shell_done(&mut a).await;
        assert_eq!(record.exit_code, None, "{record:?}");
        assert_eq!(record.output, "before\n[killed by timeout]");
    }

    /// The shell's exit ends the read even when a background child keeps the pipes open.
    #[cfg(unix)]
    #[tokio::test]
    async fn background_child_does_not_hold_the_shell_open() {
        let (mut a, s) = running_with(wasit_claude::descriptor());
        let (path, _w) = fifo(&s);
        let _rx = run_shell(
            &mut a,
            format!("cat {} & echo started", path.display()),
            None,
        );
        let ShellResult { record, .. } = shell_done(&mut a).await;
        assert_eq!(record.exit_code, Some(0), "{record:?}");
        assert_eq!(record.output, "started\n");
    }

    /// A grandchild that leaves the command's process group (`setsid`) and holds the pipes does
    /// not hold the command open: the shell's output is returned at once. The shell blocks on a
    /// ready fifo that the escaped process writes to after `setsid`, so the group kill cannot
    /// reach it before it escapes. The test holds the output fifo's writer, so the grandchild
    /// blocks until the test closes it, and then exits.
    #[cfg(unix)]
    #[tokio::test]
    async fn escaped_grandchild_does_not_hold_the_shell_open() {
        let (mut a, s) = running_with(wasit_claude::descriptor());
        let (path, writer) = fifo(&s);
        let ready = s.0.join("ready");
        let line = format!(
            "mkfifo {r}; setsid sh -c 'echo x > {r}; exec cat {f}' & read x < {r}; echo done",
            r = ready.display(),
            f = path.display(),
        );
        let _rx = run_shell(&mut a, line, None);
        let ShellResult { record, .. } = shell_done(&mut a).await;
        assert_eq!(record.exit_code, Some(0), "{record:?}");
        assert_eq!(record.output, "done\n");
        // Closing the last writer ends the escaped `cat`.
        drop(writer);
    }

    /// Output past the cap is cut and marked, and the command still runs to completion.
    #[cfg(unix)]
    #[tokio::test]
    async fn output_is_capped() {
        let (mut a, _s) = running_with(wasit_claude::descriptor());
        let n = LocalShellRecord::OUTPUT_MAX + 4096;
        let _rx = run_shell(
            &mut a,
            format!("head -c {n} /dev/zero | tr '\\0' x; echo; exit 3"),
            None,
        );
        let ShellResult { record, .. } = shell_done(&mut a).await;
        assert_eq!(record.exit_code, Some(3));
        assert!(record.output_truncated);
        assert_eq!(record.output.len(), LocalShellRecord::OUTPUT_MAX);
    }
}
