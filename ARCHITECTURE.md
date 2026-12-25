# Marsad / Wasl / Wasit — Target Architecture (v2)

Authoritative. Supersedes every older ARCHITECTURE/DESIGN/GAPS/handoff/spec doc in the three
repos; where an old doc disagrees, this wins and the old doc gets deleted as its area is rebuilt.
Breaking changes to every wire format, store format and config format are allowed; nothing is
migrated.

## 0. Product

- **Layer 1 — dashboard.** One place to launch, continue, watch and steer many coding-agent CLI
  sessions (Claude Code, Codex, OpenCode, Kilo Code) on the local machine and on remote machines.
  At a glance: what is working, what needs an answer, what failed, what finished.
- **Layer 2 — orchestration.** Sessions wired into workstreams across machines; an agent can
  delegate to other agents (pre-declared or spawned on demand), with human gates on handoffs.
- Platforms: Linux, Windows and macOS, each as GUI machine and as session host; WSL as session host only.
  Mobile is parked (do not design it out: any client speaks the control
  protocol in §4).

## 1. Non-negotiable engineering rules

1. **Nothing blocks.** All I/O is async (tokio). No thread may wait on I/O while holding a lock
   or while it is the only thing that can serve other sessions. Every external wait has a
   deadline. The UI never waits synchronously on the backend: commands return immediately,
   results arrive as events.
2. **No sleeps or polls as synchronisation.** Readiness is signalled (a line, a frame, a
   resolved future). `sleep` is allowed only inside a backoff schedule.
3. **One owner per piece of state.** Each session has exactly one actor that owns its transport,
   its pending gates, its status. Everybody else sends it messages.
4. **No silent errors.** A failed operation produces an error response to the request that
   caused it and, when user-relevant, a user-visible event. `let _ =` / `.ok()` on a fallible
   I/O result needs a comment justifying it.
5. **No duplication.** One parser per CLI, one handshake per CLI, one event model, one session
   runtime, one control protocol, one set of wire types — defined once, depended on everywhere.
   No copied DTOs.
6. **No driver names in control flow.** Outside the driver's own crate and the registry that
   lists drivers, code never matches on `"claude"`/`"codex"`/…; it asks the driver descriptor
   for capabilities. An unknown driver id is an error, never a fallback.
7. **No preset client knowledge.** Models, modes, slash commands and resumable sessions are
   discovered live from each CLI.
8. **Never parse rendered terminal output.** Structured protocols only.
9. **Marsad never decides for the human.** Gates are answered by a human click or by a policy
   the human explicitly set (e.g. "always allow on this edge").
10. **Tests exercise real processes.** Every driver and the runtime are tested against a
    scriptable fake CLI binary speaking the real wire protocol, and against the real CLI where
    one is installed. A live test whose binary is missing is reported as skipped by the harness
    (`#[ignore]` + opt-in env/feature), never as a silent pass. No coverage-percentage gate and
    no `cfg(not(coverage))`.

## 2. Repos and layering

```
Wasit   driver + session-runtime library      (knows CLIs; knows nothing about A2A or UI)
Wasl    agent-to-agent layer on top of Wasit  (tasks, peers, handoff gates, MCP tools)
Marsad  product: host daemon binary, GUI core, desktop UI (uses Wasit + Wasl)
```

Dependencies are pinned cargo **git** dependencies (Marsad → Wasl, Wasit; Wasl → Wasit), one
resolved copy of Wasit in any build. Local development uses a `[patch]` section in an untracked
`.cargo/config.toml` pointing at sibling checkouts. No nested checkouts, no submodules.

### 2.1 Wasit crates

| Crate | Role |
|---|---|
| `wasit-core` | `AgentEvent`, gate/usage/mode types, `DriverDescriptor`, `DriverRegistry`, `Protocol` trait (§3.1). No I/O. |
| `wasit-claude`, `wasit-codex`, `wasit-opencode` | One `Protocol` impl each. `wasit-opencode` is parameterised by a flavor so Kilo Code is a second descriptor over the same implementation. |
| `wasit-shim` | Per-session process holder (lib + `wasit-shim` binary entry) (§3.2). |
| `wasit-runtime` | Session actor, journal reader, session state reducer, host-level session manager (§3.3). |
| `wasit-control` | Control protocol: wire types, framing, client, server, link supervisor (§4). |
| `wasit-fake-cli` | Scriptable fake agent CLI speaking each real wire protocol, for tests. |
| `wasit-diag` | Content-free diagnostics (§9): `diag_events!`/`diag_enum!`, the `DiagValue` field types, `DiagText` + the scrubber registry, the one sink per process (bounded queue, writer thread, rotation, ring + tail, reader), panic hook, counts-only `tracing` layer. |
| `wasit-process` | The ONLY place processes are created, in all three repos: `command` / `std_command` (`CREATE_NO_WINDOW` on Windows: no console window ever flashes) and `detached_command` + `spawn_detached` for daemons; `decode_console_output` (UTF-16LE from `wsl.exe`); the process-wide **base environment** (`set_base_env`) every command starts from (§3.5). A source-scan test per repo fails on any other `Command::new`. |

### 2.2 Wasl crates (after rebuild)

`wasl-proto` (task/peer/gate-policy types), `wasl-node` (the A2A layer: peer table, task
engine, handoff gates, router; embeddable library), `wasl-mcp` (the stdio MCP tool server an
agent CLI attaches to; thin client of the local node), `wasl-audit` (+ file sink), and a small
standalone binary. Everything else (one-shot adapters, `wasl-runtime*`, `wasl-session`,
`wasl-operator`, legacy dispatch/registry/server/gate crates) is deleted or folded in.

### 2.3 Marsad crates (after rebuild)

| Crate | Role |
|---|---|
| `marsad-agent` | The **host daemon** binary: `wasit-runtime` host + embedded `wasl-node` + Marsad services (git changes/commit, pty terminal, capability discovery, config rendering) served over `wasit-control`. Same binary on every machine; subcommands `serve`, `bridge` (stdio↔daemon for SSH), `shim` (wasit-shim entry), `mcp` (wasl-mcp entry). |
| `marsad-core` | GUI-side client: connection to the local daemon, view-model state, commands. |
| `marsad-store` | Persistence of Marsad-level data (hosts, workstreams, config layers, settings, seen-markers). |
| `marsad-viewmodel`, `marsad-diff`, `marsad-format` | Pure presentation logic. |
| `apps/desktop` | Tauri shell + React UI. |

Deleted: `marsad-transport`, `marsad-lifecycle`, `marsad-winshim`, `marsad-hosts` (ssh-script
plumbing), `marsad-wasl`, `marsad-wasl-session`, `marsad-events` (reducer moves to
`wasit-runtime`), `marsad-gates`, `marsad-notify` (logic moves next to the one notifier), tmux,
FIFOs, `apps/ios`, `apps/android` (parked; removed from tree).

## 3. Session runtime (Wasit)

### 3.1 Protocol = pure, transport-free driver

```rust
pub trait Protocol: Send {
    /// Lines to write right after the process starts (handshake), given the spawn spec.
    fn start(&mut self, spec: &SpawnSpec) -> Vec<OutLine>;
    /// Feed one line the CLI wrote; get events plus any lines to write back (handshake
    /// continuation, protocol-level acks).
    fn on_line(&mut self, line: &str) -> Step;          // Step { events, write }
    /// Encode a command; `input` is its identity. Err(Unsupported) only when the descriptor says so.
    fn encode(&mut self, input: InputId, cmd: Command) -> Result<Vec<OutLine>, DriverError>;
}
```

`Command` = Prompt, AnswerGate, AnswerQuestion, Interrupt, SetModel, SetMode, RunSlash,
Shutdown. The state machine is deterministic in its inputs (start spec, lines read, commands
encoded), so replaying a journal reproduces state exactly. Request ids are counters inside the
protocol state, never clock-derived.

Every journaled command is an *input*: `InputId` = the journal seq of the note that carried it.
A session's first prompt is journaled inside the generation's `start` note and is applied as
that generation's first input through the same path as any later prompt (protocols never read
it from the spec). The driver is the one owner of what happens to a command it holds or writes
and says so in the event model: `InputSent` (left its queue), `InputAcknowledged` (only on the
CLI's own report about that input), `InputDropped{reason}` (interrupt, shutdown, unencodable,
refused), `TurnStarted{input}`; the runtime adds what only the journal knows (`written`,
`write_failed`, `InputDropped{process_ended}`). `DriverDescriptor` carries: id, display name, default
binary name, `argv(spec)`, `env(spec)`, capabilities, a `new_protocol()` factory, discovery
hooks (list models, list resumable sessions, version), how the earlier history of a resumed
conversation is read (§3.8) and a `ConfigRenderer` (§6).

**An inventory is bounded by design.** `drivers.inventory` (reply and topic) is one frame of at
most 8 MiB, and what is in it comes from the user's data (a conversation's first prompt can be a
pasted file; a host can have thousands of conversations and skills). So `wasit_core::bounds`
states a maximum for every free-text field (`limits::*_CHARS`: cut on a character boundary, ending
with `…`) and for every list (`limits::SESSIONS`, `CONFIG_ITEMS`, `MODELS`, `MODES`, an MCP
server's entries); drivers apply the text limits where they read the text, and the runtime applies
`Discovered::bounded` to every probe result whatever the driver did. What a list leaves out is
counted, never dropped silently: `DriverInventory.not_listed` (also the files a `ListFiles` probe
found beyond its `max_files`). A driver's whole entry also has a size budget
(`discovery::ENTRY_BYTES`, 192 KiB: 32 drivers make 6 MiB); if the lists within their maxima still
exceed it, items are left out from the end of config, sessions, models, modes, and counted. The
worst case (every list over its maximum, every text over its limit, in the characters JSON writes
as six bytes) is a unit test (`the_worst_inventory_fits_a_frame`). Each refresh records its entry's
size and biggest section (`inventory.sized`, `inventory.shed`), so a peer's `frame_too_large` can
be traced to a section from an export.

### 3.2 Shim = the only process that owns a CLI

One small process per session, detached from whoever started it (new session/process group on
Unix; `DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP` + job object on Windows). It:

- spawns the CLI with piped stdio in the session directory `<data>/sessions/<session_id>/`;
- appends every stdout line, stderr line, every line written to stdin, and lifecycle records
  (`spawned {pid, argv, started_at}`, `exited {code|signal}`) to `journal.ndjson`, each record
  `{seq, t, kind, data}` with a per-session monotonically increasing `seq`, fsync on a short
  coalescing timer;
- listens on a local endpoint (`<run>/ctl.sock`; named pipe `\\.\pipe\wasit-<session_id>` on Windows)
  for ONE controller at a time: `attach {from_seq}` → streams journal records from `from_seq`
  then live, with no gap and no duplicate; `write {line}`, `signal {int|term|kill}`, `close`;
- holds an exclusive lock on `<run>/shim.lock` for its lifetime (liveness = lock held; no pidfile
  guessing), and exits once the CLI has exited and the final record is durable. The lock is also
  the right to the endpoint's name: on the way out the shim takes its endpoint down while still
  holding the lock, then releases the lock, then closes its connections — so the next generation
  of the session, which binds the same name the moment the lock is free, never meets (or loses) a
  stale one, and a controller whose stream ended finds the lock free.
- `<run>` (`--run`) is the session's directory in the **machine-local runtime directory**
  (§4.2); the journal directory may be on a home shared by several machines, where Unix
  sockets are per-kernel and advisory locks unreliable. The journal there is append + fsync
  only and never relies on a lock (one writer per session: the shim of the machine that owns
  the session directory). Without `--run` everything stays in the session directory.

The shim knows nothing about any CLI protocol and should almost never need to change, which is
what lets the daemon be upgraded/restarted while sessions run.

### 3.3 Runtime = one actor per session

`SessionActor` (tokio task) owns the shim connection and the `Protocol` state. Inputs: journal
records from the shim, commands from its mailbox (bounded). Outputs: `SessionEvent`s
(`{cursor, AgentEvent | StateChanged | …}`, cursor derived from journal seq) on a broadcast with
replay-from-cursor, and a continuously reduced `SessionSnapshot` (phase, pending gates,
usage/cost/context, model/mode, subagents, last activity, exit). Rules:

- Phase is derived only from facts: journal says the process exited ⇒ `Exited{code}` (shown as
  Done/Failed), shim gone without an exit record ⇒ `Lost`; never "working" for a dead process;
  `Working` while a turn is open or a background task runs (§3.6).
- Pending gates are part of reduced state, so they survive daemon restart via replay.
- Transcript = the journal. Backfill = replay from cursor. No separate transcript store, no
  1 MiB caps; paging by cursor.
- Every command gets a result (ok / typed error) delivered to the requester.
- Watchdogs are timers owned by the actor (not checked opportunistically on message arrival).

`SessionManager` (per daemon): create (spawn shim), continue (new shim with driver resume),
re-adopt on daemon start (scan session dirs, attach to live shims, replay finished ones lazily),
stop, delete. It persists `session.json` (spec, driver id, native session id, labels) beside the
journal.

Lifecycle facts, each decided in one place on the session's host:

- **Working directory.** `wasit_runtime::cwd` normalises the project folder once, where the
  session is created: a leading `~` is the home of the user the daemon runs as (`HOME`,
  `USERPROFILE` on Windows), the result must be absolute, and it is resolved to the canonical
  directory the agent process sees (refused, naming the path as given, if it is not one). The
  spawn, `session.json`, the snapshot and discovery of resumable sessions use that one value.
- **Conversation id.** The agent's own conversation id is known from creation when the driver can
  take a caller-chosen one (`DriverDescriptor::chosen_session_id`: the runtime draws the entropy
  and journals the id with the `start` note), or the session resumes one. When the agent's storage
  holds a conversation is the driver's fact too (`saves_conversation`): the runtime resumes a
  conversation that is stored, starts one that is not stored yet fresh under its chosen id, and
  never tries one and falls back to the other.
- **`continuable`.** The snapshot says whether `sessions.continue` can start a new generation,
  and when not, why (`not_continuable`); only the runtime derives it (core, from the driver's
  capabilities and the replayed state). `resume_command` is the argv (and directory) with which
  the user opens the conversation in their own CLI, when the driver has one.
- **A prompt (or slash command) to an ended session** continues it and then delivers it, as one
  operation owned by the session actor (`continuation`): the prompt waits until the new shim is
  attached, is then journaled as an ordinary `command` note of the new generation, and replays
  as one. If the continue cannot start, nothing is journaled and the sender gets
  `CommandError::ContinueFailed`. Every way out of a continue answers everybody who waited for it.

### 3.4 Images and files

- **One model** (`wasit-core::content`): `ContentPart` = text | image {mime, source, dims} |
  file {source, name, mime, uri} | diff {path, old_text?, new_text, hunk?} (a file edit a tool
  call made, attached to its result by the driver when it applied); `MediaSource` = inline (protocol → runtime only) | blob {sha256,
  size} | url | path. Carried by `ToolCallUpdated/Finished.parts`, `AssistantContent`,
  `UserContent`; prompts carry `Attachment`s; descriptors say what they take (`PromptInput`).
- **Blobs**: the pure core decodes inline media, names it by SHA-256, replaces it by a blob ref and
  scrubs base64 from raw JSON before an event is published; the actor writes
  `<session>/blobs/<sha256>` once. The journal stays the truth: replays derive the same ids and a
  missing blob is rebuilt by replaying the journal.
- **Methods**: `session.attachment.put` (chunked upload into `<session>/attachments/`, limits),
  `session.file.read` (blob or path; ranges ≤ 4 MiB; mime sniffed on the host; canonical paths
  confined to the cwd, attachments and blobs unless `outside`), `session.files.stat`. They travel
  over the existing control link, so remote hosts need nothing else. A prompt's attachments must
  be uploads of that session; the runtime loads the bytes a driver embeds before journaling it.

### 3.5 Host environment

A daemon started by ssh, `wsl.exe` or a GUI has a bare non-login environment, so tools on paths
that shell startup files add (nvm/fnm, npm-global, `~/.local/bin`, `~/.bun/bin`, cargo,
Homebrew, `module load`) are invisible. `wasit_runtime::environment::HostEnv` captures the
user's environment once per daemon start (before discovery and sessions) and on
`host.environment.refresh`: `$SHELL -l -i -c` printing `env -0` between random markers (stdin
closed, deadline 6 s, whole process group killed at the deadline, chatter outside the markers
ignored) → `-l -c` (4 s) → the daemon's own environment (csh/tcsh, where `-l` must stand alone: `-c`, which reads `.cshrc`/`.tcshrc`, sourcing `/etc/csh.login` and `~/.login`), with reasons in `notes`; Windows: the
process's variables plus those only the registry has; PATH = the process's entries, then registry entries it lacks. The result is installed
with `wasit_process::set_base_env`, so every process created through `wasit-process` (probes,
shims → agent CLIs, git) starts from it; terminals apply it explicitly; discovery resolves
binaries on that PATH and names the searched PATH when one is missing. `host.environment`
reports source, shell, PATH, timing and notes (never other values).

The host's configuration (`HostEnvConfig`, owned by whoever manages the host — Marsad's hub —
and sent with `host.environment.configure {config, revision}`, kept in memory by the daemon)
is applied on top, in this order: captured → **setup commands** (Unix: the login shell in the
mode the capture succeeded with, so functions such as `module` exist, from the captured
environment, stdin closed, output between markers, deadline 30 s, process group killed; fish
runs them as fish, and POSIX shells run them in the shell itself, both after a parse with `-n`
(a syntax error runs nothing); csh, tcsh and bsd-csh run them in their own syntax, from an
owner-only file that the same `-c` shell (the one that sources `/etc/csh.login` and `~/.login`)
`source`s, so aliases such as `module` exist; nu, elvish, xonsh and pwsh run them with `/bin/sh`,
parsed first too. csh and bsd-csh have no parse-only mode, so the commands before a syntax error
have already run. tcsh parses the file with `-n` first, but only when a probe identifies the
shell as tcsh, and that finds lexical errors only (quotes, parentheses): the commands before any
other error have already run. A failed csh-family run that reached the commands says so in its
error (`csh-family shells cannot check commands without running them`). A file that did not reach
its last line (an error or `exit` ends it early) leaves the captured environment; native Windows: PowerShell `-NoProfile`, its
`$env:` changes taken; the environment the commands leave is taken, keeping the capture's PATH
entries after theirs; a failure is reported as `SetupReport {ok, exit_code, error, output tail,
applied}` and a setup that did not finish leaves the captured environment) → **variables** (set
as given) → **agent commands** (`AgentCommands`: per driver a name or path that stands in for
the CLI, read by discovery and launches at use time, winning over `DriverOverride.binary`; the
driver's version probe must answer like that CLI, else `DriverInventory.warning`). Changes apply
to processes started afterwards (a continued session keeps its stored command); agents are
detected again when the result changed. `host.environment.test` applies again (setup re-run)
and returns the report plus the settled inventory. Secret variables are never reported: texts
are scrubbed of their values and `EnvVar`'s `Debug` hides them.

### 3.6 Turns, background work and subagents

What the session says it is doing is what the agent says it is doing, never what we infer from
what we wrote. Verified against claude 2.1.293 (recordings in `wasit-claude/tests/fixtures`,
`wasit-fake-cli/reference/claude`): the CLI backgrounds subagents and shell commands even when told
to wait, the tool result returns at once, the turn ends, the work goes on, and when it ends the CLI
starts a turn by itself.

- **A turn is the agent's.** `TurnStarted` and `TurnCompleted` are the agent's own edges, whoever
  started the turn (claude: `system/init` … `result`; codex: `turn/started`/`turn/completed`; ACP:
  the prompt request). A `TurnCompleted` never arrives without its `TurnStarted`. `TurnStarted.input`
  names the input only on the agent's own report (claude: the `command_lifecycle started` frame
  that comes just before `system/init`), `trigger` says why: `input`, `agent` (the agent started it
  itself, e.g. after a background task ended; `TurnCompleted.origin` then says why, in its words) or
  `unreported` (the driver cannot tell: a CLI that reports no message lifecycle — never a guess, so
  a turn is never attributed to the wrong prompt). An input a turn joined is acknowledged
  `steered`.
- **One prompt, one turn.** The claude driver writes a prompt only when no turn is open (the CLI's
  own turn counts), none is starting, and the CLI holds none of ours queued; others wait in the
  driver's queue and `Interrupt` drops them. (No timeouts: the CLI's own `started` / `result`
  release them.)
- **Background work is state.** The agent's tasks (`TaskStarted`/`TaskProgress`/`TaskUpdated`/
  `TaskEnded`, and `BackgroundTasksChanged`, the agent's own list of what runs in the background:
  the authority) are folded by one function, `wasit_core::tasks::apply`, used by the runtime's
  reducer (`snapshot.tasks`, `snapshot.background_running`) and by every consumer that follows the
  events itself (Wasl). **`Phase::Working` ⇔ a turn is open or a background task runs; `Idle` only
  when neither.** There is no separate phase: a client that treats `working` as busy is right in
  both cases, and `snapshot.turn == None` says only background work remains. The phase cause is
  `TurnStarted{input, trigger}`, `TaskStarted` or `TaskEnded`. The agent gives no notice before it
  starts the turn that answers a finished task (it starts one for a finished subagent or command,
  none for a command that was stopped), so for the instant between the task's end frames and that
  turn (10–100 ms in the recordings) the phase honestly reads `idle`: a consumer that must not act
  in that instant keys on events (a turn that completes with no task running), never on a phase
  it read.
- **Subagents are attributed.** A line the CLI tags as a subagent's own conversation is
  `AgentEvent::Scoped{scope:{call_id, agent_id}, event}` (`call_id`: the tool call that spawned
  it). A consumer that knows nothing of scopes shows no subagent text in the session's
  conversation. `snapshot.subagents[*].running` holds from the start until the agent says the task
  ended (not until the spawning tool call returned); activity of a subagent the session knows is
  accounted for, so `Anomaly{ActivityWhileIdle}` only reports what nothing explains. Usage is what
  the CLI reports: the session's `usage` is its cumulative total (subagents included); a subagent's
  messages never feed the session's `live_usage` / `context_pct`; `TaskInfo.usage` is the task's.
- **Transcripts are filters of one stream.** `session.history {id, before, limit, scope}` takes
  `scope`: `{"kind":"all"}` (default, everything), `{"kind":"main"}` (the session's own transcript:
  every event except the scoped ones) or `{"kind":"subagent","call_id":…}` (that subagent's
  conversation and the start and end of its task). Cursors are those of the full stream, `before`
  pages exactly as without a scope, `limit`/`has_more` count events of the scope. There is no
  second store.
- **Stopping.** `Interrupt` stops the turn that runs (also one the agent started itself); when no
  turn runs but background tasks do, it stops them (the CLI's own `interrupt` does not).
  `StopTask{task_id}` stops one task (`capabilities.stop_task`; an id that is not running is
  refused, the CLI would answer success to anything).

### 3.7 External gates

A session can carry gates that the agent CLI did not raise: requests for the human made by code
around it (Wasl's handoff and spawn gates, Marsad's `ask_user` question). They are raised with
`SessionManager::raise_gate` (journaled as a `raise_gate` note, shown as `gate_requested` and in
`pending_gates` like a CLI gate), answered through the normal command path (an `input` event the
owner watches for; nothing is written to the CLI), taken down by their owner with `resolve_gate`
(a `GateReason{code, detail?}`), and ended by the runtime with the process generation
(`process_ended`, or `session_stopped` when a stop was requested). The session's reducer
(`Core`) is the one owner of all of this; whoever raised a gate only *observes* `gate_resolved`.

**A gate bound to a turn.** A request that exists because a turn is waiting for it (an agent's
tool call blocked on a human) must not outlive that turn. Raise it with
`raise_gate_for_turn(id, gate, TurnBinding)`; the binding is journaled in the note, and `Core`
resolves the gate itself, in the same step that interrupts or ends the turn, so the order is
a property of the journal and replays identically. Nothing watches events to do it. Rules:

- *Which turn:* the turn open when the raise note is applied (journal order, not when the caller
  looked). Every bound gate therefore belongs to the turn open now; a gate is never bound to a
  later turn.
- *What ends the binding.* `TurnBinding::Interrupt` ends with an **applied interrupt** of the
  turn only; a turn that ends normally leaves the gate pending and it then belongs to the session
  (a handoff outlives the delegating turn). `TurnBinding::Turn` also ends when the turn ends
  without an answer. An interrupt is *applied* when its `input` is accepted (`Sent`) while a turn
  is open, which is before the CLI confirms; the gates go at that moment and the confirmation
  adds nothing. If the CLI ends the turn normally anyway (the race), the gate was still the
  interrupted turn's: it was resolved by the interrupt and is not resolved again. A turn the CLI
  reports as interrupted that no applied interrupt preceded resolves its gates as interrupted
  when it completes.
- *Raised in the window* between an applied interrupt and the turn's completion: the turn is as
  good as over, so the gate is resolved at once with `turn_interrupted`, in the raising record,
  right behind its `gate_requested`.
- *Raised with no turn open* (between turns, while only background work runs, before the first
  turn): the gate belongs to the session, whatever the binding. There is no turn to follow, and
  refusing would make a request that is legitimate outside a turn (a handoff raised between
  turns) impossible. The residual race: a request whose own turn ended before the raise is
  applied finds no turn (and is the session's); one whose turn was already replaced by the next
  is bound to that next turn. Both are the owner's to settle by its own means (cancel, caller
  gone, deadline), as before.
- *Reasons* are runtime-owned codes, next to `process_ended` and `session_stopped`:
  `turn_interrupted` and `turn_ended` (`GateReason::TURN_INTERRUPTED` / `TURN_ENDED`). The
  *detail* is the raiser's own wording, supplied in the binding (`TurnBinding::check` refuses a
  malformed one before anything is journaled) and carried on the event. Wasl's `EndCode` uses the
  same two words with the same meaning: it maps the runtime's code to its own ending and never
  redefines it.
- *Order guaranteed.* Interrupt: `input{interrupt}` → `gate_resolved{turn_interrupted}` (one per
  bound gate, in raise order, the same record) → the driver's own events → `turn_completed`
  (`was_interrupted`). Turn end: `gate_resolved{turn_ended}` → `turn_completed`, in the
  completing record. A session never reports a finished turn with one of its bound gates
  pending. A gate answered or resolved by its owner first is not resolved again.
- *Without a binding* (`raise_gate`) the gate belongs to the session and lives until it is
  answered, resolved by its owner, or the process ends. A `raise_gate` note journaled before
  bindings existed has no `binding` and replays as one.

### 3.8 Earlier history: a resumed conversation shows what came before it

A session that resumes a conversation its own journal has not seen (a conversation the user
started in their terminal, or one of a deleted session) shows that conversation's earlier messages
before its live events. The agent's own storage stays the agent's: Marsad only reads it.

- **When history is missing** is decided from journaled facts alone. The journal covers a
  conversation's beginning exactly when the session's *first* process generation started it
  (`ResumeMode::Fresh`). A session whose first generation resumed (`Resume(id)`; "continue most
  recent" is resolved to a `Resume(id)` at create, below) lacks everything before that point, and
  gets it until it is complete. Later generations of a session that started its conversation have
  nothing to import; a later generation of one that resumed continues an interrupted history and
  otherwise does nothing. Journals of builds before this change carry no plan and no history
  facts: they replay as before (no history, no error), except that a recorded codex / ACP replay
  now shows in them, because the protocols turn it into history when the journal is replayed.
- **Events.** The conversation's earlier messages are the events that already describe a
  conversation (user text, attachments, assistant text, thinking, tool calls and results,
  `Scoped` subagent output, compaction), each wrapped in `AgentEvent::History {at_ms, event}`
  (`at_ms`: when the agent's records say it happened, else absent: never guessed;
  `AgentEvent::UserMessage` is the one addition: the text of a user message). Nothing in history
  ever changes the session's phase, turn, gates, tasks, subagents, usage or cost (the agent
  reports its totals itself), raises a notification, counts as agent activity or reaches Wasl:
  the core keeps history items **out of the reducer and out of the live event stream**
  (`Output::earlier`), the in-memory tail and the trail.
- **Two shapes of delivery**, per driver (`DriverCapabilities::earlier_history`):
  - `Wire` (codex `thread/resume` result, ACP `session/load` replay): the *protocol* turns what
    the agent sends into `History` events; they arrive as ordinary journaled CLI output, so replay
    is exact by construction. The core accepts them while the conversation's history is open:
    from the first generation's start until the agent's `SessionInit`; a replay that arrives
    again (every continue reloads the conversation) is ignored and counted
    (`earlier.gaps.replays_ignored`); a replay interrupted by the process ending resumes in the
    next generation, skipping the items the journal already holds.
  - `Storage` (claude): the driver *describes* the source and the parse, the runtime executes it,
    exactly as discovery executes a probe: `DriverDescriptor::history_storage` names the file
    (derived from the conversation id and the normalised cwd with the rules the listing of
    resumable sessions uses), `history_parser` makes a pure `HistoryParser` (a state machine over
    the lines of the files; claude follows the leaf's `parentUuid` chain, jumping compaction
    boundaries by `logicalParentUuid`, and asks for the subagents' own files). Before the process
    starts, `SessionManager::create` looks at the file and journals a plan with the first `start`
    note (`EarlierPlan::Storage {path, len}` or `Unavailable {reason}`): the history is the first
    `len` bytes, the file as it was before the agent appends to it again. The actor then reads the
    file on the blocking pool, line by line, parses it, and journals the result in notes
    (`earlier_chunk` {first item number, events}, about 1 MiB each, then `earlier_end` with the
    parser's counts, or `earlier_failed`), **one note at a time and only when nothing else waits
    for the shim**: a prompt is never queued behind history, and a session is usable (prompts
    delivered, turns completed) while a huge history is still loading. Chunks are numbered by the
    first item they hold, so a note journaled twice or an import resumed after a daemon restart
    (the new actor re-reads the same prefix and sends from the journal's item count) never
    duplicates anything.
- **Journal, not reference — the decision.** The imported history is copied into the journal
  (bounded records, media externalised to blobs like any other). Referencing the agent's file would
  keep one source of truth and make a 30 MB transcript cost nothing here, but replay would no
  longer be exact: the agent's file grows with the live conversation (the resumed process appends
  to the *same* file), can be rewritten or deleted, and cannot be paged by journal cursors or
  projected to the trail without reading it again. The cost of copying is journal size and replay
  time (a 30 MB transcript measured at 10 MB of history events, read once per replay like any
  journal); it is bounded: the import takes the most recent `HistoryLimits::window_bytes` (64 MiB,
  one budget for the conversation's files together), cuts items at `item_bytes` (256 KiB), replaces
  an item above `max_event_bytes` (4 MiB, so every record stays far below the 8 MiB cap) by a
  notice, and reads at most `max_source_bytes` (1 GiB) of the main file. What is left
  out is visible, never silent: `earlier.gaps.omitted` counts the older messages (the agent's own
  history still has them, and loading them on demand is **not available**), and the transcript's
  first history item says so; cut items are counted (`shortened`); lines that are not records
  (`unreadable`), records of kinds the driver does not know (`unrecognised`, with their kind
  names), files it could not read (`missing_files`) and a last line that was cut while the agent
  wrote it (`truncated_tail`) are counted too.
- **State** (`SessionSnapshot::earlier`, and `SessionEventKind::Earlier` in the stream whenever it
  moves): `none` (the conversation began here, or the session predates this), `loading`,
  `loaded {complete}` (`complete: false`: see `gaps`) and `unavailable {reason}` (`source_missing`,
  `source_unreadable`, `too_large`, `format_not_understood {record}`, `not_offered`, `failed`). A
  process that ends before all of it arrived leaves `loaded {complete: false}` with
  `gaps.interrupted`; the next generation continues. The trail has one content-free
  `earlier.history` entry per move (state, counts, source, reason).
- **Ordering contract for a client.** History is a separate list: the transcript is
  `earlier items` then `live events`. Live events keep their journal cursors and
  `session.history {before, limit, scope}` (default `earlier: false`) pages them exactly as before;
  history items are paged with `session.history {earlier: true, before, limit, scope}`: the last
  `limit` items with `cursor < before`, oldest first, `has_more` while older ones exist, `scope`
  applied to what the items hold (`subagent {call_id}` pages one subagent's earlier conversation).
  Item cursors are journal cursors, in the order of the conversation among themselves, and
  greater than the cursors of live events that were shown before the history arrived: render the
  earlier list above the live one, never merge them by cursor. The live subscription carries the
  progress (`kind: "earlier"`, the snapshot's `earlier`) and never an item: on `loading` /
  `loaded` the client pages `earlier: true` (again from the newest, `before` unset) and shows
  "loading earlier messages" / the gaps / the unavailable reason from `earlier`. Times of items
  are `History.at_ms`, not the event's `t` (which is when it was journaled).
- **"Continue most recent" is truthful.** The runtime resolves it itself at create, from the
  agent's own list of the folder's conversations (`DriverDescriptor::conversations_in_project`:
  the sessions probe discovery runs, run now; claude lists `projects/<folder>/`, codex narrows its
  host-wide rollouts to the folder's, ACP agents list the project they run in) taking the one
  touched last, and resumes it by id (`Started.resume = resume`, `resume_id`). A folder with none
  fails the create with `RuntimeError::NothingToContinue` (code `nothing_to_continue`); nothing is
  created and no new conversation is started in its place. The agents' own "continue" paths
  (`--continue`, `thread/list`, `session/list`) remain only for journals that already used them.

## 4. Control protocol (`wasit-control`)

One protocol for GUI↔daemon, daemon↔daemon and (later) phone↔daemon.

- Framing: newline-delimited JSON over any duplex byte stream. Transports: Unix socket / Windows
  named pipe (local), child-process stdio (SSH).
- `Hello {protocol, build, host_id, capabilities}` both ways first; incompatible major ⇒ typed
  refusal the UI can explain ("helper on host X is older; updating").
- Admission (`wasit-control` `Admission`, `ControlServer::with_admission`; used by the Wasl
  daemon): a server with a policy reads the client's hello first, runs `admit`, and only then
  sends its own. A refusal is a `Goodbye` with the reason in place of the server's hello:
  `UPDATE_REQUIRED` (not retryable: the client must be updated) or `RESTARTING` (retryable). A
  server without a policy keeps the write-first exchange, so clients that send their hello
  without waiting still interoperate. In-process peers never consult admission.
- `Request {id, method, params}` → `Response {id, result | error{code,message}}`; long-running
  work replies immediately with an operation id and finishes with an event. A request may carry
  a `trace` (`TraceId`, `[A-Za-z0-9_-]{8,40}`): the id of the user intent it serves, chosen by
  whoever originates the intent, forwarded by the router, handed to services in
  `CallContext::trace`, recorded (`rpc.traced`) by every connection that serves a request that
  has one, and journaled by the runtime with the command or the session start it carried (it
  shows on the `Input` event, so the session trail names it). Peers that predate it ignore it.
- `Subscribe {topic, from_cursor}` → `Event {sub, cursor, payload}` …; topics: host (session
  list + snapshots, link states, capability inventory), session (events), task/edge (Wasl).
  Resubscribing with the last cursor is the whole reconnect story.
- Bounded per-connection queues. A subscriber that falls behind is disconnected with a
  `Lagged` close and simply resubscribes from its cursor. No unbounded buffers.
- Single-instance: the daemon holds an exclusive lock file next to its socket (both in the
  machine-local runtime directory, §4.2); a second instance on the same machine exits.
- Lifecycle (`wasit_control::lifecycle`), the contract every local daemon follows: `serve`
  takes a starting lock on its endpoint, then binds it under the instance lock; another holder
  ⇒ exit `EXIT_ANOTHER_INSTANCE` with nothing on stdout. Once it accepts connections it writes
  one `Readiness` JSON line on stdout and drops the starting lock. Starters use
  `start_detached` (stderr appended to a capped log; no deadline, dropping it cancels),
  `open_log`, and `stop_daemon` (asks for exit, waits for the instance lock to be free).
  `wasit-hostd` and the Wasl daemon both use it.
- `Hello.machine` carries the sender's machine key, so a hub tells hosts apart even when two
  aliases (or two machines' shared home) would otherwise look alike.
- A link whose far bridge keeps answering `bridge_unavailable` (it ran, but could not start or
  reach its daemon) parks as `Failed` after 3 consecutive attempts with a plain message; only
  genuine drops keep retrying with backoff.

### 4.1 Topology

- Every machine that hosts sessions runs one machine daemon, started on demand (detached): the
  `wasl-daemon` core of Wasl with the product's parts. `wasl serve` has no parts;
  `marsad-agent serve` has `marsad.host` on every machine and `marsad.hub` (`--hub`) on the GUI
  machine. Never two daemons per machine. No daemon belongs to a hub: the hub is a part of the
  GUI machine's daemon, and its links to remote hosts are not daemons (Wasl ARCHITECTURE,
  "Daemon").
- The GUI talks only to its **local** daemon. The local daemon's hub part is the **hub**: for
  each remote host it keeps one long-lived `ssh <host> marsad-agent bridge` child whose stdio
  carries the control protocol to that host's daemon. Requests carry a `host_id`; the hub routes.
  *Current behaviour, not yet replaced: node-to-node messages still travel over these links
  (the hub relays them). Direct node-to-node links replace the relay in a later block; this
  subsection is updated with them.*
- `LinkSupervisor` per remote host: explicit state machine
  (`Connecting → Provisioning → Connected → Reconnecting{attempt, next_at} | AuthNeeded |
  Failed{reason}`), exponential backoff, state published as events. ssh runs with
  `BatchMode=yes`, `ServerAliveInterval`, no ControlMaster; anything interactive (password,
  host-key confirmation) surfaces as `AuthNeeded` with an action in the UI, never a hang.
  A product whose links ask a person for something at every connect (a code, a push approval)
  says so through `LinkConnector::hold` / `SupervisorHooks::hold`: asked before every attempt
  the supervisor would start by itself (first, after a drop, after a backoff), `Some(detail)`
  parks the link as `AuthNeeded { held: true, cause }` until `reconnect_now`: no attempt, no
  "reconnecting" it will not do, and `cause` keeps why the link had been down.
- **Provisioning:** on connect the hub runs one bounded probe (`marsad-agent --version` + OS/arch).
  Missing or different build ⇒ copy the matching binary over the same ssh (scp/sftp, or stdin
  upload) into `~/.marsad/bin/` (`%LOCALAPPDATA%\Marsad\bin`), atomically renamed, then start.
  Running sessions are unaffected (they are held by shims). Binaries for other targets come from
  the app's bundled resources / release assets; in development from `MARSAD_AGENT_BIN_DIR`.
- Windows hosts are reached with the same mechanism via OpenSSH for Windows; WSL distros are
  hosts reached via `wsl.exe -d <distro> -- marsad-agent bridge`. The transport is "a command
  whose stdio is the link" — ssh, wsl and (later) anything else are just different commands.
- `wasit-control` owns everything about such a link that is not product-specific: starting the
  command, why a connect failed (`classify_command_failure` for what the words say,
  `classify_helper_exit` for what the end of the command means per transport: for `ssh` a status
  of 1..=254 is the remote program's own, so a helper that ended by itself with nothing
  recognisable is `HelperFailed` and parks the link; `wsl.exe` and any other command have no
  verified status contract and stay retryable), the state machine and its records. A product
  connector that talks to the child before the hello (a bootstrap) still starts the child with
  `CommandTransport::spawn`, runs `ControlClient::connect` itself, explains a failed hello with
  `ChildHandle::explain_handshake_failure` (the same code `CommandTransport::connect` uses),
  records its failure with `ConnectDiag::of`, and tells the supervisor where it is
  (`Attempt::reached`, and `CommandSpec::traced(link, &attempt)` for the transport): when the
  connect bound runs out and the connector's future is dropped, the link state carries that
  step and the transport's stderr tail so far.
- **Identity.** A daemon's host id is its own: chosen on its first start and kept in its
  `node.json` (Wasl ARCHITECTURE "Daemon"); a hub never imposes one. A product may know a host by
  its own **alias** (the hub's link id) and learns the daemon's id from the link's
  `Hello.host_id`. A client installation has a **client id** (`ClientId`, created once with
  `client_id::load_or_create`) carried in its `Hello` (`with_client`). A server sees it as
  `CallContext.client`; a router forwards the caller's (`RequestOpts.client` /
  `SubscribeOpts.client`), and the next hop trusts a frame's client only on a connection whose
  hello names one (`ConnConfig::trust_frame_client`). A daemon's own requests carry none.
- **Host-id routing.** `Hub::route` and `Uplink::via_hub` resolve a target host by the exact link
  id, else by the unique live link whose remote `Hello.host_id` is that host; two live links
  reporting it are ambiguous (`host_unknown` naming both). The forwarded `host` stays the
  caller's value, so peers that only know daemon host ids (Wasl agents) and products that know
  aliases reach the same daemon through one router.
- **Idempotence.** `session.command` may carry a `command_id`: the session applies each
  `(client, command_id)` once and answers a repeat with the first outcome (`replayed: true`), so
  a client that lost a reply resends with the same id. Outcomes include `already_answered` (a
  gate answered before, by anyone) and `already` (nothing to do: an interrupt with no turn, a
  stop of a stopped session); interrupt, stop, continue (`already`), rename and delete are safe
  to repeat. These are successes, not errors.

### 4.2 On-disk layout (per machine)

A home directory may be shared by several machines (NFS and similar). The layout is Wasl's
(`wasl_daemon::layout`, identity and runtime dir from `wasit_runtime::machine`) and every daemon
built on `wasl-daemon` uses it. A product's other files keep the product's own root (the helper
cache is Marsad's).

```text
~/.marsad/bin/<os>-<arch>/marsad-agent     Marsad's helper cache, shared (install: unique temp + rename)
~/.wasl/machines/<key>/                    durable data of ONE machine (Windows %LOCALAPPDATA%\Wasl)
    sessions/<id>/{session.json, journal.ndjson, blobs/, attachments/, shim.log, generated}
    wasl/                                  Wasl node journal and audit trail
    parts/<part>/                          a part's own data (Marsad's hub: parts/marsad.hub/store/)
    diag/                                  daemon.ndjson, aux.ndjson (directory 0700, files 0600)
    daemon.log                             the daemon's raw stderr (never a record)
<run>/ = <runtime base>/<8 hex of the data root>/   machine-local, 0700, owner-checked
    daemon.sock, daemon.sock.lock          daemon endpoint + single-instance lock
    peer.sock                              reserved for direct peer links (not bound yet)
    sessions/<id>/{ctl.sock, shim.lock}    each shim's endpoint + liveness lock
    ssh/                                   shared ssh connections
```

- `<key>`: SHA-256 of the OS machine id (Linux `/etc/machine-id`, macOS `IOPlatformUUID`,
  Windows `MachineGuid`; else the host name), 16 hex. On Linux the host name is mixed in, so
  cloned login nodes that share a machine id split (`machine::resolve_key`); an existing key is
  kept. Overrides: `WASL_MACHINE_KEY` (`wasit-hostd`: `WASIT_MACHINE_KEY`) and the host name
  `WASL_NODE_HOSTNAME` (`wasit-hostd`: `WASIT_NODE_HOSTNAME`).
- Runtime base (override `WASL_RUNTIME_DIR`), from machine facts only (never the calling
  session's environment, so a desktop-started daemon and an ssh bridge agree): Linux
  `/run/user/<uid>/wasl` only when the user has systemd lingering — `/run/user/<uid>` is removed when the last login ends (e.g. the
  ssh session that started a detached daemon), which would delete the sockets of daemons and
  shims that keep running — else `/tmp/wasl-<uid>`; macOS `<getconf DARWIN_USER_TEMP_DIR>/wasl`; Windows
  `%LOCALAPPDATA%\Wasl\run` (pipes are machine-wide names derived from these paths). Refused
  unless a real directory owned by the user with no group/other access. Shims hold a shared
  `flock` on their runtime directory (systemd-tmpfiles skips locked directories when aging).
- After a daemon restart, sessions are re-found by scanning `machines/<key>/sessions/` and
  probing each `<run>/sessions/<id>/shim.lock`; after a reboot the runtime directory is gone,
  every shim is dead, and the journals replay as finished/lost sessions.
- Migration from the builds before this layout (Marsad's `~/.marsad`; only for the default root,
  and only where that install exists): on its first start a daemon moves
  `~/.marsad/machines/<key>` into `~/.wasl/machines/<key>` when the machine has no data there yet
  and no legacy shim is alive (`wasl-daemon/src/data_move.rs`). Otherwise it stays on the legacy
  data and runtime directories for that run and tries again at the next start. The flat layout
  of those builds (`~/.marsad/{sessions,wasl,store,marsad.sock}`) is adopted by renames
  (`wasl-daemon/src/adopt.rs`): a foreign live daemon's layout is left alone, and stale socket or
  lock files are removed only once nothing is left to protect. While a legacy daemon holds its
  lock, the new daemon serves the legacy endpoint (`marsad.sock`) as an alias, so old clients
  still reach it.
- `wasit-hostd` (Wasit's own minimal daemon, for tests and by hand) keeps the flat layout of its
  `--data <dir>`: `<dir>/hostd.sock`, with `<socket>.lock` and `<socket>.starting` next to it.

## 5. Orchestration (Wasl on Wasit)

- **Addressing:** a peer is a *session* — `AgentId` ↔ `(host_id, session_id)`. The node's peer
  table is live (updated over the control protocol), never baked into a config file.
- **Routing:** node-to-node messages travel over the control links (worker host → hub → target
  host). No listening TCP ports, no extra auth. A `PeerTransport` trait keeps direct HTTP
  possible for standalone Wasl, but the relay is the default and the only one Marsad uses.
- **Tasks are asynchronous and durable.** MCP tools offered to an agent:
  `list_peers`, `delegate(peer|peers, instruction, mode: consult|command) → task_id(s)`,
  `task_status(ids)`, `task_wait(ids, timeout) → results`, `task_cancel(id)`,
  `message(peer, text)` (fire-and-forget), `spawn_agent(spec) → peer` (phase 2),
  `transfer(...)` (reworked last). `consult` remains as sugar for delegate + wait. Task state is
  journaled by the node; results are structured (`status`, `summary`, `artifacts`, `usage`).
  Fan-out never serialises: no lock is held across a delegation.
- **Delivery:** a task for a session is a turn submitted to that session's actor with a
  provenance header (it waits for the session to be `idle`); progress events stream back to the
  task; completion = the result of the turn that ran the input (matched by `TurnStarted.input`, or
  by `InputAcknowledged{steered}` when it joined a running turn) — and, when the receiver still
  works in the background at that turn's end, the turn that ends the work (§3.6). Cancelling a
  task whose receiver only waits for background work stops that work.
- **Handoff gates:** raised by the *sender's* node as a gate on the sending session (kind
  `Handoff`), so they surface through the same pipeline as any tool permission, for every CLI,
  with no dependence on MCP elicitation. Policy per edge: `ask` (default) / `always_allow` /
  `deny`; "always allow" chosen in a gate writes the edge policy. Standalone Wasl (no
  supervisor) falls back to MCP elicitation, else deny.
- **Safety:** hop count and causation chain are propagated and enforced (cycle ⇒ rejected with a
  clear error to the agent); per-task deadline (a delegated task inherits what is left of the deadline of the task its sender works on); optional per-workstream budget.
- Workstream graph (Marsad) ⇒ peer table + edge policies pushed to the nodes. Agents spawned on
  demand appear as new nodes attached to their spawner.

## 6. Agent configuration layers

`AgentConfig { mcp_servers, skills, plugins, extra_instructions, env, tool_policy }`, stored by
Marsad in layers **Global → Host → Workstream node → Session**; each layer can add, override or
disable an item. The effective config (with provenance per item) is computed in one pure
function and rendered by the driver's `ConfigRenderer` into launch-time injection only (flags,
env, generated files in the session directory). The user's own CLI config files are never
edited. A driver that cannot honour an item reports it as unsupported with a reason; the UI
shows that, the launch does not fail. The Wasl MCP server is just an item injected by the
orchestration layer through the same path.

## 7. GUI side

- `marsad-core`: one async connection to the local daemon under a supervisor (reconnect +
  resubscribe from cursors); state is a projection of daemon events; every command is
  `request → response`, surfaced errors go to a toast/event channel. No fake fallback backend in
  production paths (the mock backend is a separate, explicit dev/test mode).
- Tauri commands are async and never hold a lock across an await on I/O.
- "Seen" markers (finished/failed since last look) and notification preferences live in
  `marsad-store` and are honoured by the single notifier.
- Notifications: needs-you, failed, finished, host lost — each individually switchable.

## 8. Build order

1. **Wasit**: Protocol refactor + registry + Kilo flavor; shim; control; runtime; fake CLI.
2. **Marsad daemon + core** on the new runtime (local, then remote links + provisioning);
   delete old plumbing. Layer 1 complete here.
3. **Wasl** rebuilt on Wasit runtime; tasks, relay routing, handoff gates. Marsad workstreams
   wired to it. Layer 2 complete here.
4. **UI** rebuilt screen by screen from owner-approved mockups, in parallel from step 2 on.
5. Windows verification on CI runners throughout; packaging/release assets last.

## 9. Diagnostics (`wasit-diag`)

Always on, every process, every user; status only (ids, sizes, counts, timings, states,
reasons), never content.

- **One typed event model.** A log record is a variant of an enum declared with
  `diag_events!` (name, level, rate budget, typed fields). A field's type must implement
  `DiagValue`: numbers, `Ms`/`Bytes`/`TimeMs`, `Ident`, `Code`, `Fp`, `ErrorInfo`, `DiagText`,
  `HomePath`, `ProjectPath`, `SrcLocation`, `Option`/bounded `Vec` of those, `diag_enum!` enums,
  and newtypes registered with `diag_value!`. `String`, `&str`, paths, JSON values and
  `Debug`/`Display` output are not values. New field types and every `diag_value!` /
  `DiagText::new` / `ErrorInfo::ours` (free text from any `Display`) site outside `wasit-diag`
  are reviewed changes to an allow-list (`wasit-diag/tests/value_sites.rs`).
- **Per data category:** prompts, responses, thinking, tool input/output, plans, answers, gate
  free text, attachments, file contents, CLI stdout: never — sizes and counts only. CLI/peer
  error text: `ErrorInfo::foreign` (codes + length + fingerprint, no text). Secrets (host secret
  variables, MCP env/headers, layer env, askpass answers): never; registered with the scrubber
  where they become known. Env variable names: `Code`. argv: `argc` + flag names only. Project
  paths and cwd: `ProjectPath` (hashed today). Marsad's own paths: `HomePath`. Host, session,
  driver, model, mode, native ids: `Ident`/`Code`. ssh targets: their shape only. Session names,
  titles, workstream names: never (people type the task into them). Transport stderr: bounded,
  scrubbed `DiagText(Transport)`. Env capture notes / setup errors: first line only. Panics:
  location, thread, payload kind and length; text only of a static payload.
- **The session trail** (`wasit_runtime::trail`) is a typed, content-free projection of a
  session's events — `TrailEntry`, declared with `diag_data!` (the same field-type rule as a log
  record, plus serde and TypeScript from the one declaration) and computed by `project` on the
  session's host, never written to a log file: topic `session.trail:<id>` (the cursors of
  `session.events:<id>`, so a resume is exact, also after a daemon restart) and method
  `session.trail.page`. Sizes and counts instead of content, tool names as `Code`, argv as
  flag names, CLI error text as length + fingerprint.
- **Free text** exists only as `DiagText::new(Origin, &str)`: registered secrets and project
  paths replaced, home → `~`, token-shaped runs redacted, control characters escaped, bounded.
- **Who may read.** Session directories are `0700` and everything written in them
  (`journal.ndjson`, `session.json`, `shim.log`, the shim's stderr file, uploads, blobs,
  generated files) and the `diag/` directory and its files are `0600`/`0700` on Unix (nothing is
  done on Windows); one definition (`wasit_diag::private`), applied when a file is created and,
  for what an older build left wider, when a session is adopted or a sink opens its file.
- **The shim's files.** `shim.log` is the shim's own diagnostics sink (NDJSON, 256 KiB, one
  older generation); its writer thread is the only writer. The shim's stderr is a separate
  `shim.stderr` (raw crash output, cut to nothing when over 64 KiB at the next start, never
  exported). Neither is ever on the path of the journal, stdin or the exit sequence.
- **Emitting never waits:** `emit` = budget check + serialize + ring push + `try_send`; a full
  queue drops and counts (`diag.dropped`). One writer thread per process owns the file:
  batched writes, no fsync per record, size rotation with generations.

Must not:
1. Write a file, take an async lock or await anything for diagnostics on a session's path.
2. Log per streamed delta, per stdout line or per event of a turn; live records are
   lifecycle-level (connect, adopt, refuse, lose, retry). Trails are computed from the journal.
3. Create unbounded per-session or per-attempt files.
4. Accept `Debug`/`Display` of a value as a field, or add `DiagValue` for `String`.
5. Log RPC error *messages* generically: only the `code`; a message only for codes our own code
   produces without parameters.
6. Export the journal, `session.json`, stores, Wasl data or the stderr log.
7. Fsync per record.
8. Read remote logs inside a request handler of the UI (the exporter is a task).
9. Let the webview write free text into the app log (the shell deserializes typed events).
10. Merge clocks precisely across machines or rewrite timestamps in the files.
