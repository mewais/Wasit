//! ACP (Agent Client Protocol, JSON-RPC 2.0 over NDJSON) as a pure
//! [`Protocol`], shared by the OpenCode and Kilo Code flavors.
//!
//! Wire facts (verified against `opencode acp` 1.19.6 and `kilo acp` 7.8.27):
//! - Handshake: `initialize {protocolVersion: 1}` → `session/new {cwd,
//!   mcpServers}` | `session/load {sessionId, cwd, mcpServers}`. The result
//!   carries `configOptions` (`model`, `mode`, kilo also `effort`).
//!   `ResumeMode::Continue` uses `session/list {cwd}` and loads the most
//!   recently updated session. `session/load` replays the conversation as `session/update`
//!   notifications before it answers: they become [`AgentEvent::History`] events (a user
//!   message's chunks are one `UserMessage`; no replay carries a time); the replayed usage and
//!   plan are the past's and are dropped, and nothing replayed acknowledges a prompt or leaves
//!   state behind.
//! - Model / mode: `session/set_config_option {sessionId, configId, value}`;
//!   the agent also pushes `config_option_update` / `current_mode_update`.
//!   The launch model / mode are applied this way right after the session
//!   opens (`opencode acp` has no `--model`).
//! - Turns: `session/prompt` (one at a time) → `session/update`
//!   notifications → the prompt result `{stopReason, usage}`. Prompts sent
//!   during a turn are held by this protocol. Text starting with `/name`
//!   runs that command / skill. A prompt is acknowledged by the first `session/update` that is
//!   the agent working on it (message / thought chunk, tool call, plan; for this session) or
//!   by the prompt's result, whichever comes first; an error answering a prompt nothing had
//!   acknowledged is [`AgentEvent::InputDropped`] `Refused`.
//! - Interrupt: `session/cancel` (a notification); pending permission
//!   requests are answered `{"outcome":{"outcome":"cancelled"}}` first.
//! - Native ids (the ids Kilo/OpenCode store, so reads deduplicate against live events; the
//!   same on live and replayed items, checked against `reference/*/load.jsonl` and
//!   `kilo/subagent_bg.acp.jsonl`):
//!   - `agent_message_chunk` / `agent_thought_chunk` carry `messageId` (`msg_…`) →
//!     `message_id` of the assistant content, deltas and thinking.
//!   - `tool_call` / `tool_call_update` carry `toolCallId` → `call_id`.
//!   - `user_message_chunk` (replayed by `session/load`, and a subagent's, which Kilo's load
//!     replays the same way) carries the user message's `messageId` → `native_id` of
//!     `UserMessage` / `UserContent`.
//!   - Not on the wire, so `None` (never invented): a live prompt's user message id (no
//!     notification or result echoes it, so the prompt is an `input` event with no native id),
//!     and a turn id (ACP has none; `TurnStarted.native_turn_id` is `None`).
//! - Gates: `session/request_permission {toolCall, options}` answered with
//!   `{"outcome":{"outcome":"selected","optionId":…}}`.
//!   Each option becomes a [`GateChoice`] with the option's id, its `name` as the label
//!   (the agent's own wording) and its `kind` mapped one to one; `AnswerGate` selects the
//!   chosen option by id. ACP has no question requests, so `AnswerQuestion` is refused.

use std::collections::{HashMap, HashSet, VecDeque};

use serde_json::{json, Value};
use wasit_core::content::{
    b64_decode, b64_encode, base_name, file_uri_path, is_text_mime, path_file_uri,
};
use wasit_core::wire::{
    id_text, opt_s, rpc_error, rpc_notification, rpc_request, rpc_result, s, u, RpcIn,
};
use wasit_core::{
    AgentEvent, Attachment, Command, CompactionInfo, ContentPart, DriverError, Encoded, EndReason,
    GateChoice, GateChoiceKind, GateDecision, GateOwner, GateReason, GateRequest, InputDropReason,
    InputId, LocalShellOrigin, MediaSource, ModelInfo, ModelUsage, OutLine, PlanEntry, Protocol,
    QuestionAnswer, QuestionPrompt, ResumeMode, SessionMode, SlashCommandInfo, SpawnSpec, Step,
    ToolKind, TurnTrigger, Usage,
};

use crate::subagents::track::{Effects, Spend, Tasks};
use crate::subagents::{self, Note};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    New,
    Handshaking,
    Ready,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Req {
    Initialize,
    List,
    Open,
    SetModel,
    SetMode,
    /// `session/prompt` for this input.
    Prompt(InputId),
    /// `session/load` of a subagent's session, so its events and permissions reach ACP.
    LoadChild(String),
}

impl Req {
    fn command(&self) -> &'static str {
        match self {
            Req::Initialize => "initialize",
            Req::List => "continue",
            Req::Open => "session/open",
            Req::SetModel => "set_model",
            Req::SetMode => "set_mode",
            Req::Prompt(_) => "prompt",
            Req::LoadChild(_) => "load_subagent",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct PendingGate {
    routing_id: String,
    raw_id: Value,
    choices: Vec<GateChoice>,
    owner: GateOwner,
}

#[derive(Debug, Clone, PartialEq)]
struct QuestionGate {
    questions: Vec<QuestionPrompt>,
    owner: GateOwner,
    session: String,
}

/// The ACP protocol state machine.
#[derive(Debug)]
pub struct AcpProtocol {
    client_name: &'static str,
    phase: Phase,
    next_id: u64,
    outstanding: HashMap<u64, Req>,
    queue: VecDeque<(InputId, Command)>,
    spec: SpawnSpec,
    session_id: Option<String>,
    can_list: bool,
    /// `session/load` in flight: its history replay is not live activity.
    loading: bool,
    /// The user message being replayed (its `messageId` and the text of its chunks so far),
    /// emitted as one event when the replay moves on.
    replay_user: Option<(Option<String>, String)>,
    prompt_active: bool,
    /// The written `session/prompt` the CLI has not shown any sign of taking yet.
    awaiting_ack: Option<InputId>,
    cancel_sent: bool,
    model: Option<String>,
    mode: Option<String>,
    gates: Vec<PendingGate>,
    questions: HashMap<String, QuestionGate>,
    tools: HashMap<String, String>,
    subagents: HashSet<String>,
    subagents_started: HashSet<String>,
    /// `promptCapabilities` from `initialize`.
    prompt_image: bool,
    prompt_embedded: bool,
    /// The bridge's observations are used (Kilo): subagents, background work, the steer, stop
    /// and interrupt commands. Without it, none of them is reported and none is possible.
    bridged: bool,
    /// The subagents of this session (`bridged` only).
    tasks: Tasks,
    /// A turn the agent started by itself (Kilo delivering a background result) is running.
    driver_turn: bool,
    /// The running turn was interrupted by us: its end is reported as interrupted.
    turn_interrupted: bool,
    /// Kilo's cumulative usage for this session (from `usage_update` or the bridge). Absent until
    /// Kilo reports it; we never synthesize a total from local prompts.
    session_usage: Option<Usage>,
    /// Cumulative usage snapshot when the current turn started, so a per-turn usage can be
    /// derived from Kilo's own counters if it does not give one explicitly.
    turn_usage_base: Option<Usage>,
    /// The session's cost in USD as the CLI last reported it (non-bridge).
    session_cost: Option<f64>,
    /// The tokens this process's prompts have spent (non-bridge).
    session_tokens: Usage,
    /// The session cost as of the last turn's end (non-bridge).
    cost_base: Option<f64>,
    /// Cumulative per-model spend for this process. Key is "providerID/modelID". Each message id
    /// is counted once (the latest report wins), so streaming updates do not inflate totals.
    per_model: HashMap<String, HashMap<String, Spend>>,
}

impl AcpProtocol {
    /// `client_name` is announced in `initialize.clientInfo.name`.
    pub fn new(client_name: &'static str) -> Self {
        Self::build(client_name, false)
    }

    /// The protocol for a CLI run behind the bridge (`kilo-bridge`): its subagents, background
    /// work and control commands are used.
    pub fn with_bridge(client_name: &'static str) -> Self {
        Self::build(client_name, true)
    }

    fn build(client_name: &'static str, bridged: bool) -> Self {
        let mut tasks = Tasks::default();
        if bridged {
            tasks.disable_fifo_pairing();
        }
        AcpProtocol {
            bridged,
            tasks,
            driver_turn: false,
            turn_interrupted: false,
            client_name,
            phase: Phase::New,
            next_id: 1,
            outstanding: HashMap::new(),
            queue: VecDeque::new(),
            spec: SpawnSpec::default(),
            session_id: None,
            can_list: false,
            loading: false,
            replay_user: None,
            prompt_active: false,
            awaiting_ack: None,
            cancel_sent: false,
            model: None,
            mode: None,
            gates: Vec::new(),
            questions: HashMap::new(),
            tools: HashMap::new(),
            subagents: HashSet::new(),
            prompt_image: false,
            prompt_embedded: false,
            subagents_started: HashSet::new(),
            session_usage: None,
            turn_usage_base: None,
            session_cost: None,
            session_tokens: Usage::default(),
            cost_base: None,
            per_model: HashMap::new(),
        }
    }

    fn request(&mut self, req: Req, method: &str, params: Value) -> OutLine {
        let id = self.next_id;
        self.next_id += 1;
        self.outstanding.insert(id, req);
        rpc_request(id, method, params)
    }

    fn sid(&self) -> String {
        self.session_id.clone().unwrap_or_default()
    }

    /// Take the owner session's own ACP gates, leaving the subagents' gates pending: a subagent's
    /// request outlives the owner's turn and its interrupt, and ends with the subagent.
    fn take_session_gates(&mut self) -> Vec<PendingGate> {
        let (ours, children) = std::mem::take(&mut self.gates)
            .into_iter()
            .partition(|g| g.owner.is_main());
        self.gates = children;
        ours
    }

    fn take_session_questions(&mut self) -> Vec<(String, QuestionGate)> {
        let mut ours = Vec::new();
        self.questions.retain(|id, q| {
            if q.owner.is_main() {
                ours.push((id.clone(), q.clone()));
                false
            } else {
                true
            }
        });
        ours
    }

    /// A subagent `step` ends takes its unanswered ACP requests with it: each is withdrawn
    /// right behind the subagent's end, as the bridge's own requests are.
    fn withdraw_ended_child_gates(&mut self, step: &mut Step) {
        let ended: Vec<String> = step
            .events
            .iter()
            .filter_map(|e| match e {
                AgentEvent::TaskEnded { task_id, .. } => Some(task_id.clone()),
                _ => None,
            })
            .collect();
        for task_id in ended {
            let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.gates)
                .into_iter()
                .partition(|g| g.owner.session.as_deref() == Some(task_id.as_str()));
            self.gates = kept;
            let at = step
                .events
                .iter()
                .position(
                    |e| matches!(e, AgentEvent::TaskEnded { task_id: t, .. } if *t == task_id),
                )
                .map_or(step.events.len(), |i| i + 1);
            let resolved = gone.into_iter().map(|g| AgentEvent::GateResolved {
                request_id: g.routing_id,
                reason: Some(
                    GateReason::new(GateReason::WITHDRAWN)
                        .with_detail("the subagent ended without the request being answered"),
                ),
            });
            step.events.splice(at..at, resolved);

            let mut gone_q = Vec::new();
            self.questions.retain(|req, q| {
                if q.owner.session.as_deref() == Some(task_id.as_str()) {
                    gone_q.push(req.clone());
                    false
                } else {
                    true
                }
            });
            let resolved_q = gone_q.into_iter().map(|id| AgentEvent::GateResolved {
                request_id: id,
                reason: Some(
                    GateReason::new(GateReason::WITHDRAWN)
                        .with_detail("the subagent ended without the request being answered"),
                ),
            });
            let at = step
                .events
                .iter()
                .position(
                    |e| matches!(e, AgentEvent::TaskEnded { task_id: t, .. } if *t == task_id),
                )
                .map_or(step.events.len(), |i| i + 1);
            step.events.splice(at..at, resolved_q);
        }
    }

    // ── handshake ───────────────────────────────────────────────────────────

    fn on_initialized(&mut self, result: &Value) -> Step {
        let caps = result
            .get("agentCapabilities")
            .cloned()
            .unwrap_or(Value::Null);
        let pc = caps.get("promptCapabilities");
        let flag = |k: &str| pc.and_then(|p| p.get(k)).and_then(Value::as_bool) == Some(true);
        self.prompt_image = flag("image");
        self.prompt_embedded = flag("embeddedContext");
        self.can_list = caps
            .get("sessionCapabilities")
            .and_then(|c| c.get("list"))
            .is_some();
        let line = match self.spec.resume.clone() {
            ResumeMode::Resume(id) => self.session_load(&id),
            ResumeMode::Continue if self.can_list => self.request(
                Req::List,
                "session/list",
                json!({"cwd": self.spec.cwd_or_dot()}),
            ),
            ResumeMode::Continue => {
                let line = self.session_new();
                return Step {
                    events: vec![AgentEvent::CommandRejected {
                        command: "continue".into(),
                        message: "the agent cannot list sessions; started a new one".into(),
                    }],
                    write: vec![line],
                    close_stdin: false,
                };
            }
            ResumeMode::Fresh => self.session_new(),
            // Nothing asks for a fork before the fork capability is implemented: start a new
            // session and say so, rather than loading (and so writing to) the source.
            ResumeMode::Fork(_) => {
                let line = self.session_new();
                return Step {
                    events: vec![AgentEvent::CommandRejected {
                        command: "fork".into(),
                        message: "forking is not supported; started a new session".into(),
                    }],
                    write: vec![line],
                    close_stdin: false,
                };
            }
        };
        Step {
            write: vec![line],
            ..Step::default()
        }
    }

    fn session_new(&mut self) -> OutLine {
        let params = json!({"cwd": self.spec.cwd_or_dot(), "mcpServers": []});
        self.request(Req::Open, "session/new", params)
    }

    fn session_load(&mut self, id: &str) -> OutLine {
        self.session_id = Some(id.to_string());
        self.loading = true;
        let params = json!({"sessionId": id, "cwd": self.spec.cwd_or_dot(), "mcpServers": []});
        self.request(Req::Open, "session/load", params)
    }

    fn on_opened(&mut self, result: &Value) -> Step {
        // The replay is over: the last replayed message is complete, and the tool calls it
        // showed are not running (nothing replayed may leave state behind).
        let replayed = self.flush_replayed_user();
        let loaded = self.loading;
        if self.loading {
            self.tools.clear();
            self.subagents.clear();
            self.subagents_started.clear();
        } else {
            // A new session has spent nothing yet; a loaded one's cost is not known from here.
            self.cost_base = Some(0.0);
            self.session_cost = Some(0.0);
        }
        self.session_usage = None;
        // A new session's first turn spent from zero; a loaded session's baseline is unknown.
        self.turn_usage_base = (!self.loading).then(Usage::default);
        self.session_tokens = Usage::default();
        self.loading = false;
        if let Some(id) = opt_s(result, "sessionId") {
            self.session_id = Some(id);
        }
        if let Some(id) = self.session_id.clone() {
            self.tasks.set_parent(&id);
        }
        let (modes, mode) = config_modes(result);
        let (models, model) = config_models(result);
        self.model = model.clone();
        self.mode = mode.clone();
        let mut opened = replayed;
        opened.push(AgentEvent::SessionInit {
            native_session_id: self.session_id.clone(),
            model,
            cwd: self.spec.cwd.clone(),
            tools: vec![],
            mcp_servers: vec![],
            slash_commands: vec![],
            available_modes: modes,
            current_mode: mode.unwrap_or_default(),
            cli_version: String::new(),
        });
        let mut step = events(opened);
        // A loaded conversation's earlier spend (the owner's and its subagents') is only in its
        // stored messages: the bridge reports them so the per-model totals are the lifetime's.
        if let (true, true, Some(session)) = (self.bridged, loaded, self.session_id.clone()) {
            step.write
                .push(subagents::control_line(&subagents::Command::SeedSpend {
                    session,
                }));
        }
        if !models.is_empty() {
            step.events.push(AgentEvent::ModelsUpdated {
                models,
                current: self.model.clone(),
            });
        }
        if let Some(m) = self.spec.model.clone().filter(|m| !m.is_empty()) {
            if self.model.as_deref() != Some(m.as_str()) {
                let line = self.set_option(Req::SetModel, "model", &m);
                step.write.push(line);
            }
        }
        if !self.spec.mode.is_empty() && self.mode.as_deref() != Some(self.spec.mode.as_str()) {
            let mode = self.spec.mode.clone();
            let line = self.set_option(Req::SetMode, "mode", &mode);
            step.write.push(line);
        }
        self.phase = Phase::Ready;
        step.extend(self.drain());
        step
    }

    fn set_option(&mut self, req: Req, id: &str, value: &str) -> OutLine {
        let params = json!({"sessionId": self.sid(), "configId": id, "value": value});
        self.request(req, "session/set_config_option", params)
    }

    // ── commands ────────────────────────────────────────────────────────────

    fn must_queue(&self, cmd: &Command) -> bool {
        let prompt = matches!(cmd, Command::Prompt { .. } | Command::RunSlash { .. });
        match self.phase {
            Phase::New | Phase::Handshaking => {
                prompt || matches!(cmd, Command::SetModel { .. } | Command::SetMode { .. })
            }
            Phase::Ready => prompt && (self.prompt_active || !self.queue.is_empty()),
            Phase::Closed => false,
        }
    }

    fn encode_now(&mut self, input: InputId, cmd: Command) -> Result<Step, DriverError> {
        let mut step = Step::default();
        match cmd {
            Command::Prompt { text, attachments } => step = self.prompt(input, &text, &attachments),
            Command::RunSlash { name, args } => {
                let name = name.trim_start_matches('/');
                let text = if args.trim().is_empty() {
                    format!("/{name}")
                } else {
                    format!("/{name} {}", args.trim())
                };
                step = self.prompt(input, &text, &[]);
            }
            Command::AnswerGate {
                request_id,
                decision,
            } => {
                if !self.gates.iter().any(|g| g.routing_id == request_id) {
                    if let Some(answer) = self.tasks.answer_gate(&request_id, &decision) {
                        step.write.push(subagents::control_line(&answer?));
                        return Ok(step);
                    }
                }
                let gate = self.take_gate(&request_id)?;
                if let Err(detail) = check_choice(&gate.choices, &request_id, &decision) {
                    self.gates.push(gate);
                    return Err(DriverError::Invalid { detail });
                }
                step.write.push(selected(&gate.raw_id, &decision.choice));
            }
            Command::AnswerQuestion { request_id, answer } => {
                if self.gates.iter().any(|g| g.routing_id == request_id) {
                    return Err(DriverError::Invalid {
                        detail: format!("gate {request_id} is not a question"),
                    });
                }
                let Some(gate) = self.questions.get(&request_id) else {
                    return Err(DriverError::NotFound {
                        detail: format!("no pending question {request_id}"),
                    });
                };
                let answers = map_question_answers(&gate.questions, &answer);
                let reject = answers.iter().all(|a| a.is_empty());
                let cmd = if reject {
                    subagents::Command::RejectQuestion {
                        id: request_id.clone(),
                    }
                } else {
                    subagents::Command::ReplyQuestion {
                        id: request_id.clone(),
                        answers,
                    }
                };
                step.write.push(subagents::control_line(&cmd));
            }
            Command::StopTask { task_id } => {
                if !self.bridged {
                    return Err(DriverError::Unsupported {
                        operation: "stop_task".into(),
                    });
                }
                let cmd = self.tasks.stop_task(&task_id)?;
                step.write.push(subagents::control_line(&cmd));
            }
            Command::SteerSubagent { task_id, text } => {
                if !self.bridged {
                    return Err(DriverError::Unsupported {
                        operation: "steer_subagent".into(),
                    });
                }
                let cmd = self.tasks.steer(&task_id, &text)?;
                step.write.push(subagents::control_line(&cmd));
            }
            Command::Interrupt => step = self.interrupt(),
            Command::SetModel { model } => {
                let line = self.set_option(Req::SetModel, "model", &model);
                step.write.push(line);
            }
            Command::SetMode { mode } => {
                let line = self.set_option(Req::SetMode, "mode", &mode);
                step.write.push(line);
            }
            Command::Compact => {
                return Err(DriverError::Unsupported {
                    operation: "compact".into(),
                })
            }
            Command::RunShell { line, timeout_ms } => {
                if !self.bridged {
                    return Err(DriverError::Unsupported {
                        operation: "run_shell".into(),
                    });
                }
                if timeout_ms.is_some() {
                    return Err(DriverError::Invalid {
                        detail: "run_shell timeout is not supported by kilo".into(),
                    });
                }
                // Kilo's `!` runs as the session's current agent, so the agent must be the
                // mode the session actually reports. Guessing one would run the command under
                // an agent that may not exist, so refuse instead.
                let agent = self
                    .mode
                    .clone()
                    .filter(|m| !m.trim().is_empty())
                    .ok_or_else(|| DriverError::Invalid {
                        detail: "run_shell needs the session's current mode, but kilo has not reported one"
                            .into(),
                    })?;
                let model = self.model.clone().filter(|m| !m.trim().is_empty());
                let cmd = subagents::Command::RunShell {
                    session: self.sid(),
                    agent,
                    model,
                    command: line.clone(),
                };
                step.write.push(subagents::control_line(&cmd));
            }
            Command::Shutdown => {
                self.phase = Phase::Closed;
                step.events = std::mem::take(&mut self.queue)
                    .into_iter()
                    .map(|(input, _)| dropped(input, InputDropReason::Shutdown))
                    .collect();
                step.close_stdin = true;
            }
        }
        Ok(step)
    }

    fn prompt(&mut self, input: InputId, text: &str, attachments: &[Attachment]) -> Step {
        self.prompt_active = true;
        self.turn_interrupted = false;
        self.awaiting_ack = Some(input);
        self.cancel_sent = false;
        // A figure Kilo has not reported yet keeps the baseline the session started with (zero
        // for a new session), so the turn's cost is measured from the start, not unknown.
        if let Some(now) = self.cumulative_usage() {
            self.turn_usage_base = Some(now);
        }
        let blocks = prompt_blocks(text, attachments, self.prompt_image, self.prompt_embedded);
        let line = self.request(
            Req::Prompt(input),
            "session/prompt",
            json!({"sessionId": self.sid(), "prompt": blocks}),
        );
        Step {
            events: vec![AgentEvent::turn_started(None, Some(input))],
            write: vec![line],
            close_stdin: false,
        }
    }

    fn take_gate(&mut self, routing_id: &str) -> Result<PendingGate, DriverError> {
        let pos = self
            .gates
            .iter()
            .position(|g| g.routing_id == routing_id)
            .ok_or_else(|| DriverError::NotFound {
                detail: format!("no pending gate {routing_id}"),
            })?;
        Ok(self.gates.remove(pos))
    }

    /// Take the queued prompts out of the queue: one `InputDropped` each, in queue order.
    fn drop_queued_prompts(&mut self, reason: InputDropReason) -> Vec<AgentEvent> {
        let (prompts, rest): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.queue)
            .into_iter()
            .partition(|(_, c)| matches!(c, Command::Prompt { .. } | Command::RunSlash { .. }));
        self.queue = rest;
        prompts
            .into_iter()
            .map(|(input, _)| dropped(input, reason))
            .collect()
    }

    fn can_interrupt_now(&self) -> bool {
        !self.queue.is_empty()
            || !self.gates.is_empty()
            || !self.questions.is_empty()
            || ((self.prompt_active || self.driver_turn) && !self.cancel_sent)
    }

    fn interrupt(&mut self) -> Step {
        if !self.can_interrupt_now() {
            return Step::default();
        }
        let mut step = events(self.drop_queued_prompts(InputDropReason::Interrupted));
        for g in self.take_session_gates() {
            step.write.push(cancelled(&g.raw_id));
            step.events.push(AgentEvent::GateResolved {
                request_id: g.routing_id,
                reason: None,
            });
        }
        for (id, _) in self.take_session_questions() {
            step.events.push(AgentEvent::GateResolved {
                request_id: id,
                reason: None,
            });
        }
        if self.bridged {
            step.extend(self.interrupt_bridged());
        } else if self.prompt_active && !self.cancel_sent {
            self.cancel_sent = true;
            step.write.push(rpc_notification(
                "session/cancel",
                Some(json!({"sessionId": self.sid()})),
            ));
        }
        step
    }

    /// Interrupt through the bridge. Never `session/cancel`: on Kilo that also aborts the
    /// background subagents. The interrupt always aborts the parent session alone
    /// (`scope=session`): its running turn ends, its background subagents keep running. Stopping
    /// a subagent is its own Stop. With no turn running there is nothing to interrupt.
    fn interrupt_bridged(&mut self) -> Step {
        if !(self.prompt_active || self.driver_turn) || self.cancel_sent {
            return Step::default();
        }
        let Some(sid) = self.session_id.clone() else {
            return Step::default();
        };
        self.cancel_sent = true;
        self.turn_interrupted = true;
        Step {
            write: vec![subagents::control_line(&subagents::Command::Abort {
                session: sid,
                scope: subagents::Scope::Session,
            })],
            ..Step::default()
        }
    }

    fn drain(&mut self) -> Step {
        let mut step = Step::default();
        while let Some((_, cmd)) = self.queue.front() {
            let prompt = matches!(cmd, Command::Prompt { .. } | Command::RunSlash { .. });
            if self.phase != Phase::Ready || (prompt && self.prompt_active) {
                break;
            }
            let (input, cmd) = self.queue.pop_front().expect("front exists");
            match self.encode_now(input, cmd) {
                Ok(s) => {
                    step.events.push(AgentEvent::InputSent { input });
                    step.extend(s);
                }
                Err(e) => step.events.push(AgentEvent::InputDropped {
                    input,
                    reason: InputDropReason::Unencodable,
                    error: Some(e.to_string()),
                }),
            }
        }
        step
    }

    // ── incoming ────────────────────────────────────────────────────────────

    fn on_response(&mut self, id: &Value, result: Value) -> Step {
        let Some(req) = id.as_u64().and_then(|n| self.outstanding.remove(&n)) else {
            return events(vec![AgentEvent::Unknown {
                raw: json!({"id": id, "result": result}),
            }]);
        };
        match req {
            Req::Initialize => self.on_initialized(&result),
            Req::List => {
                let latest = result
                    .get("sessions")
                    .and_then(Value::as_array)
                    .and_then(|a| {
                        a.iter()
                            .filter(|x| opt_s(x, "sessionId").is_some())
                            .max_by(|a, b| s(a, "updatedAt").cmp(s(b, "updatedAt")))
                    })
                    .and_then(|x| opt_s(x, "sessionId"));
                let line = match latest {
                    Some(id) => self.session_load(&id),
                    None => self.session_new(),
                };
                Step {
                    write: vec![line],
                    ..Step::default()
                }
            }
            Req::Open => self.on_opened(&result),
            Req::SetModel | Req::SetMode => events(self.on_config(&result)),
            Req::Prompt(input) => self.on_prompt_result(input, &result),
            Req::LoadChild(session) => events(self.tasks.load_result(&session, None)),
        }
    }

    fn on_error(&mut self, id: &Value, code: i64, message: String, data: Option<&Value>) -> Step {
        let Some(req) = id.as_u64().and_then(|n| self.outstanding.remove(&n)) else {
            return events(vec![AgentEvent::Unknown {
                raw: json!({"id": id, "error": {"message": message}}),
            }]);
        };
        match req {
            Req::Prompt(input) => {
                self.prompt_active = false;
                self.cancel_sent = false;
                self.turn_interrupted = false;
                let mut step = Step::default();
                // Refused: the CLI never showed a sign of taking the prompt (an error after it
                // streamed something is the turn failing, not the prompt being refused).
                if self.awaiting_ack == Some(input) {
                    self.awaiting_ack = None;
                    step.events.push(AgentEvent::InputDropped {
                        input,
                        reason: InputDropReason::Refused,
                        error: Some(message.clone()),
                    });
                }
                let (usage, turn_usage) = self.close_turn(&Value::Null);
                step.events.push(AgentEvent::TurnCompleted {
                    end_reason: Some(EndReason::ExecutionError),
                    was_interrupted: false,
                    num_turns: 0,
                    usage,
                    turn_usage,
                    per_model: self.per_model_usage(),
                    reply: Some(message),
                    origin: None,
                });
                step.extend(self.drain());
                step
            }
            Req::List => {
                let line = self.session_new();
                Step {
                    events: vec![AgentEvent::CommandRejected {
                        command: req.command().into(),
                        message,
                    }],
                    write: vec![line],
                    close_stdin: false,
                }
            }
            Req::LoadChild(session) => events(self.tasks.load_result(&session, Some(&message))),
            // Kilo answers a `session/load` of a conversation whose data is gone (its folder was
            // cleaned) with a bare internal error from its `session` service. The structured
            // code and service identify that case; the message text is not matched.
            Req::Open if self.loading && is_missing_session_refusal(code, data) => {
                events(vec![AgentEvent::CommandRejected {
                    command: Req::Open.command().into(),
                    message: MISSING_SESSION_REASON.into(),
                }])
            }
            other => events(vec![AgentEvent::CommandRejected {
                command: other.command().into(),
                message,
            }]),
        }
    }

    fn on_prompt_result(&mut self, input: InputId, result: &Value) -> Step {
        let stop = s(result, "stopReason");
        let cancelled = stop == "cancelled";
        let end_reason = match stop {
            "cancelled" => Some(EndReason::Cancelled),
            "max_turn_requests" => Some(EndReason::MaxTurns),
            "refusal" => Some(EndReason::ExecutionError),
            _ => None,
        };
        let usage = result.get("usage").cloned().unwrap_or(Value::Null);
        self.prompt_active = false;
        self.cancel_sent = false;
        self.turn_interrupted = false;
        let mut step = Step::default();
        // A result is the CLI's own answer to the prompt, even for a turn that produced nothing.
        step.events.extend(self.acknowledge(input));
        for g in self.take_session_gates() {
            step.events.push(AgentEvent::GateResolved {
                request_id: g.routing_id,
                reason: None,
            });
        }
        for (id, _) in self.take_session_questions() {
            step.events.push(AgentEvent::GateResolved {
                request_id: id,
                reason: None,
            });
        }
        let (usage, turn_usage) = self.close_turn(&usage);
        step.events.push(AgentEvent::TurnCompleted {
            end_reason,
            was_interrupted: cancelled,
            num_turns: 0,
            usage,
            turn_usage,
            per_model: self.per_model_usage(),
            reply: None,
            origin: None,
        });
        step.extend(self.drain());
        step
    }

    /// Every known message's latest spend by model: the owner's (live and stored) and its
    /// subagents' (live from the tracker, stored from the history). A message is counted once.
    fn spend_by_message(&self) -> HashMap<&str, HashMap<&str, &Spend>> {
        let mut merged: HashMap<&str, HashMap<&str, &Spend>> = HashMap::new();
        for (model, messages) in &self.per_model {
            let bucket = merged.entry(model.as_str()).or_default();
            for (msg, spend) in messages {
                bucket.insert(msg.as_str(), spend);
            }
        }
        for (model, msg, spend) in self.tasks.spend_by_message() {
            merged.entry(model).or_default().insert(msg, spend);
        }
        merged
    }

    /// The public per-model map: the conversation's lifetime spend, subagents included.
    fn per_model_usage(&self) -> HashMap<String, ModelUsage> {
        self.spend_by_message()
            .into_iter()
            .map(|(model, messages)| {
                let mut row = ModelUsage::default();
                for s in messages.values() {
                    row.input_tokens += s.input;
                    row.output_tokens += s.output;
                    row.cost_usd += s.cost;
                }
                (model.to_string(), row)
            })
            .collect()
    }

    /// The session's cumulative usage. With per-message spend (the bridge), it is the sum of it,
    /// so the total includes the subagents and equals the sum of [`Self::per_model_usage`];
    /// Kilo's own `usage_update` cost counts the owner session only. Without it, Kilo's figure.
    fn cumulative_usage(&self) -> Option<Usage> {
        let spend = self.spend_by_message();
        if spend.is_empty() {
            return self.session_usage.clone();
        }
        let mut total = Usage::default();
        for s in spend.values().flat_map(|m| m.values()) {
            total.input_tokens += s.input;
            total.output_tokens += s.output;
            total.cache_read_tokens += s.cache_read;
            total.cache_creation_tokens += s.cache_write;
            total.cost_usd += s.cost;
        }
        Some(total)
    }

    /// Closes a turn's usage: `tokens` is the prompt result's `usage` (`Null` when the prompt
    /// produced none). Returns Kilo's cumulative usage (if any) and this turn's usage.
    fn close_turn(&mut self, tokens: &Value) -> (Usage, Option<Usage>) {
        if !self.bridged {
            let prompt = tokens.is_object().then(|| Usage {
                input_tokens: u(tokens, "inputTokens"),
                output_tokens: u(tokens, "outputTokens"),
                cache_read_tokens: u(tokens, "cachedReadTokens"),
                cache_creation_tokens: u(tokens, "cachedWriteTokens"),
                cost_usd: 0.0,
            });
            let turn_cost = match (self.cost_base, self.session_cost) {
                (Some(base), Some(now)) => (now >= base).then_some(now - base),
                _ => None,
            };

            let cost_known = self.session_cost.is_some();
            if cost_known {
                if let Some(p) = &prompt {
                    self.session_tokens.input_tokens += p.input_tokens;
                    self.session_tokens.output_tokens += p.output_tokens;
                    self.session_tokens.cache_read_tokens += p.cache_read_tokens;
                    self.session_tokens.cache_creation_tokens += p.cache_creation_tokens;
                }
            }

            let turn = match (prompt, turn_cost) {
                (Some(p), Some(cost)) => Some(Usage {
                    cost_usd: cost,
                    ..p
                }),
                _ => None,
            };

            if self.session_cost.is_some() {
                self.cost_base = self.session_cost;
            }

            let cumulative = if cost_known {
                Usage {
                    cost_usd: self.session_cost.unwrap_or(0.0),
                    ..self.session_tokens.clone()
                }
            } else {
                Usage::default()
            };

            return (cumulative, turn);
        }

        let turn_usage_from_result = tokens.is_object().then(|| Usage {
            input_tokens: u(tokens, "inputTokens"),
            output_tokens: u(tokens, "outputTokens"),
            cache_read_tokens: u(tokens, "cachedReadTokens"),
            cache_creation_tokens: u(tokens, "cachedWriteTokens"),
            cost_usd: 0.0,
        });
        let Some(cumulative) = self.cumulative_usage() else {
            // No cumulative figure from Kilo yet: keep turn usage unknown and avoid a synthetic $0.
            self.turn_usage_base = None;
            return (Usage::default(), None);
        };

        let turn_cost = self
            .turn_usage_base
            .as_ref()
            .and_then(|base| cumulative.since(base))
            .map(|u| u.cost_usd);

        let turn_usage = match (turn_cost, turn_usage_from_result) {
            (Some(cost), Some(mut turn)) => {
                turn.cost_usd = cost;
                Some(turn)
            }
            (Some(cost), None) => Some(Usage {
                cost_usd: cost,
                ..Usage::default()
            }),
            _ => None,
        };

        self.turn_usage_base = Some(cumulative.clone());

        (cumulative, turn_usage)
    }

    /// Events for a changed `configOptions` set (only what changed).
    fn on_config(&mut self, container: &Value) -> Vec<AgentEvent> {
        let mut out = Vec::new();
        let (_, model) = config_models(container);
        if let Some(m) = model {
            if self.model.as_deref() != Some(m.as_str()) {
                self.model = Some(m.clone());
                out.push(AgentEvent::ModelChanged { model: m });
            }
        }
        let (_, mode) = config_modes(container);
        if let Some(m) = mode {
            if self.mode.as_deref() != Some(m.as_str()) {
                self.mode = Some(m.clone());
                out.push(AgentEvent::ModesUpdated {
                    available_modes: vec![],
                    current_mode: Some(m),
                });
            }
        }
        out
    }

    fn task_background(&self, raw_input: &Value, update: &Value) -> bool {
        raw_input
            .get("background")
            .and_then(Value::as_bool)
            .or_else(|| {
                update
                    .get("rawOutput")
                    .and_then(|r| r.get("metadata"))
                    .and_then(|m| m.get("background"))
                    .and_then(Value::as_bool)
            })
            .unwrap_or(false)
    }

    fn task_child_session(&self, update: &Value, _content: &[Value]) -> Option<String> {
        // Recorded Kilo bridge traffic (7.8.8, 7.8.27) always carries the child id in
        // `rawOutput.metadata.sessionId`; string matching on the output text is not needed and
        // risks false positives.
        update
            .get("rawOutput")
            .and_then(|r| r.get("metadata"))
            .and_then(|m| m.get("sessionId"))
            .and_then(Value::as_str)
            .map(str::to_string)
    }

    fn on_request(&mut self, id: Value, method: String, params: Value) -> Step {
        if method != "session/request_permission" {
            // We declare no client capabilities (fs, terminal), so these are
            // unexpected; answer with an error so the agent never waits.
            let raw = json!({"id": id, "method": method, "params": params});
            return Step {
                events: vec![AgentEvent::Unknown { raw }],
                write: vec![rpc_error(
                    &id,
                    -32601,
                    &format!("method not supported: {method}"),
                )],
                close_stdin: false,
            };
        }
        let tool = params.get("toolCall").cloned().unwrap_or(Value::Null);
        let routing_id =
            opt_s(&tool, "toolCallId").unwrap_or_else(|| format!("acp:{}", id_text(&id)));
        let choices: Vec<GateChoice> = params
            .get("options")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(acp_choice).collect())
            .unwrap_or_default();
        let kind = s(&tool, "kind");
        let title = s(&tool, "title");
        let target = permission_target(&tool);
        let session_id = params.get("sessionId").and_then(Value::as_str);
        // A subagent's request is named by the subagent, since a gate cannot be scoped to it.
        let owner_name = session_id
            .filter(|sid| self.tasks.is_child(sid))
            .map(|sid| self.tasks.who(sid));
        let gate_owner = session_id
            .and_then(|sid| self.tasks.gate_owner(sid))
            .unwrap_or_default();
        // The target is what the user approves, so it is the command; the explanation keeps the
        // title (and kind) as the human-readable summary.
        let base = if kind.is_empty() {
            title.to_string()
        } else {
            format!("{kind}: {title}")
        };
        let gate = GateRequest::Permission {
            request_id: routing_id.clone(),
            tool_name: self
                .tools
                .get(&routing_id)
                .cloned()
                .unwrap_or_else(|| if kind.is_empty() { "tool" } else { kind }.to_string()),
            kind: Self::map_tool_kind(kind, self.tools.get(&routing_id).map(String::as_str)),
            command: if target.is_empty() {
                title.to_string()
            } else {
                target
            },
            cwd: tool
                .get("rawInput")
                .map(|r| s(r, "cwd").to_string())
                .unwrap_or_default(),
            explanation: match owner_name {
                Some(who) => format!("{who}: {base}"),
                None => base,
            },
            choices: choices.clone(),
            raw_input: tool.get("rawInput").cloned().unwrap_or(Value::Null),
            owner: gate_owner.clone(),
        };
        self.gates.push(PendingGate {
            routing_id,
            raw_id: id,
            choices,
            owner: gate_owner,
        });
        events(vec![AgentEvent::GateRequested { gate }])
    }

    /// The CLI took the prompt written as `input` (the first sign of it, or its result): report
    /// it once.
    fn acknowledge(&mut self, input: InputId) -> Vec<AgentEvent> {
        if self.awaiting_ack != Some(input) {
            return vec![];
        }
        self.awaiting_ack = None;
        vec![AgentEvent::InputAcknowledged {
            input,
            steered: false,
        }]
    }

    /// `session/update`: the events it carries, after the acknowledgement it may be the first
    /// sign of.
    ///
    /// Only updates that are the agent working on the prompt acknowledge it, and only for this
    /// session: `available_commands_update` and `config_option_update` follow `session/new` and
    /// `set_config_option` and arrive after the prompt was written whether or not it is taken
    /// (all recordings), and `usage_update` precedes the error of a prompt kilo refuses
    /// (`reference/kilo/error.jsonl`, `kilo-refused.ndjson`: "You need to sign in to use this
    /// model."). History replayed by `session/load` is never activity. An update from the
    /// previous prompt cannot arrive after this one was written: ACP sends all of a turn's
    /// updates before its result (every recording), and one prompt is in flight at a time here.
    fn on_update(&mut self, params: &Value) -> Vec<AgentEvent> {
        let kind = params
            .get("update")
            .and_then(|u| u.get("sessionUpdate"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if let Some(child) = params
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|sid| self.tasks.is_child(sid))
            .map(str::to_string)
        {
            // A subagent's own conversation: it never acknowledges the owner's prompt, and it
            // never touches the owner's usage, plan or mode.
            let update = params.get("update").cloned().unwrap_or(Value::Null);
            let events = self.child_update(&update);
            return self.tasks.child_events(&child, events);
        }
        let ours = params.get("sessionId").and_then(Value::as_str) == self.session_id.as_deref();
        // The owner's own turn (Kilo delivering a background result) can show on ACP before its
        // `busy` note comes over the bridge: the owner's update is the start of it, as the note is.
        let working = matches!(
            kind,
            "agent_message_chunk"
                | "agent_thought_chunk"
                | "tool_call"
                | "tool_call_update"
                | "plan"
        );
        let mut out = if self.bridged && ours && working && !self.prompt_active && !self.loading {
            self.owner_busy().events
        } else {
            Vec::new()
        };
        let acked = match self.awaiting_ack {
            Some(input)
                if !self.loading
                    && ours
                    && matches!(
                        kind,
                        "agent_message_chunk"
                            | "agent_thought_chunk"
                            | "tool_call"
                            | "tool_call_update"
                            | "plan"
                    ) =>
            {
                self.acknowledge(input)
            }
            _ => vec![],
        };
        out.extend(acked);
        out.extend(self.update_events(params));
        out
    }

    /// The events of one update of a subagent's conversation: its messages and tool calls only.
    fn child_update(&mut self, update: &Value) -> Vec<AgentEvent> {
        match s(update, "sessionUpdate") {
            kind @ ("agent_message_chunk" | "agent_thought_chunk") => chunk_events(kind, update),
            "user_message_chunk" => {
                let parts: Vec<ContentPart> = match text_of(update) {
                    Some(text) => vec![ContentPart::Text { text }],
                    None => update
                        .get("content")
                        .and_then(acp_part)
                        .into_iter()
                        .collect(),
                };
                if parts.is_empty() {
                    Vec::new()
                } else {
                    vec![AgentEvent::UserContent {
                        parts,
                        native_id: opt_s(update, "messageId"),
                    }]
                }
            }
            "tool_call" => self.on_tool_call(update),
            "tool_call_update" => self.on_tool_update(update),
            _ => Vec::new(),
        }
    }

    /// One bridge note. The owner's own turn is the protocol's; the subagents are the tracker's.
    fn on_note(&mut self, params: &Value) -> Step {
        let Some(note) = subagents::parse_note(params) else {
            return Step::default();
        };
        let owner = self.session_id.clone();
        match note {
            Note::SessionStatus { session, status }
                if owner.as_deref() == Some(session.as_str()) =>
            {
                match status.as_str() {
                    "busy" | "retry" => self.owner_busy(),
                    "idle" => self.owner_idle(),
                    _ => Step::default(),
                }
            }
            Note::SessionIdle { session } if owner.as_deref() == Some(session.as_str()) => {
                self.owner_idle()
            }
            Note::CommandFailed {
                command,
                reason,
                status,
            } => {
                let status = status.map(|s| format!(", HTTP {s}")).unwrap_or_default();
                events(vec![AgentEvent::CommandRejected {
                    command: control_name(&command).into(),
                    message: format!("{} failed ({reason}{status})", control_name(&command)),
                }])
            }
            Note::ShellResult {
                command,
                exit,
                output,
                truncated,
            } => events(vec![AgentEvent::LocalShell {
                command,
                cwd: None,
                exit_code: exit,
                output,
                output_truncated: truncated,
                origin: LocalShellOrigin::Driver,
            }]),
            Note::ShellError { command, message } => events(vec![AgentEvent::Notice {
                message: format!("run_shell ({command}) failed: {message}"),
            }]),
            Note::CommandResult { .. } => Step::default(),
            Note::StateLost { .. } if self.phase == Phase::Closed => Step::default(),
            Note::QuestionAsked {
                id,
                session,
                questions,
                call_id,
            } => {
                let mut owner = if self.session_id.as_deref() == Some(session.as_str()) {
                    GateOwner::default()
                } else {
                    self.tasks
                        .gate_owner(&session)
                        .unwrap_or_else(|| GateOwner::session(session.clone(), call_id.clone()))
                };
                if !owner.is_main() && owner.call_id.is_none() {
                    owner.call_id = call_id.clone();
                }
                let gate = GateRequest::Question {
                    request_id: id.clone(),
                    questions: questions.clone(),
                    owner: owner.clone(),
                };
                self.questions.insert(
                    id.clone(),
                    QuestionGate {
                        questions,
                        owner,
                        session,
                    },
                );
                events(vec![AgentEvent::GateRequested { gate }])
            }
            Note::QuestionReplied { request_id } => {
                self.questions.remove(&request_id);
                events(vec![AgentEvent::GateResolved {
                    request_id,
                    reason: None,
                }])
            }
            Note::QuestionRejected { request_id } => {
                self.questions.remove(&request_id);
                events(vec![AgentEvent::GateResolved {
                    request_id,
                    reason: None,
                }])
            }
            Note::Tokens {
                session,
                message,
                model,
                input,
                output,
                reasoning,
                cache_read,
                cache_write,
                cost,
            } => {
                if self.session_id.as_deref() == Some(session.as_str()) {
                    self.record_per_model(
                        &model,
                        &message,
                        Spend {
                            input,
                            output,
                            reasoning,
                            cache_read,
                            cache_write,
                            cost,
                            model: Some(model.clone()).filter(|m| !m.is_empty()),
                        },
                    );
                }
                let fx = self.tasks.note(Note::Tokens {
                    session,
                    message,
                    model,
                    input,
                    output,
                    reasoning,
                    cache_read,
                    cache_write,
                    cost,
                });
                self.with_effects(fx)
            }
            Note::HistoryTokens {
                session: _,
                message,
                model,
                input,
                output,
                reasoning,
                cache_read,
                cache_write,
                cost,
            } => {
                // Message ids are unique across sessions, so a stored message of a subagent and
                // its live updates (through the tracker) are merged by id in `spend_by_message`.
                self.record_per_model(
                    &model,
                    &message,
                    Spend {
                        input,
                        output,
                        reasoning,
                        cache_read,
                        cache_write,
                        cost,
                        model: Some(model.clone()).filter(|m| !m.is_empty()),
                    },
                );
                Step::default()
            }
            note => {
                let fx = self.tasks.note(note);
                self.with_effects(fx)
            }
        }
    }

    /// Record or replace one message's spend under its model. Latest value wins per message id.
    fn record_per_model(&mut self, model: &str, message: &str, spend: Spend) {
        if model.is_empty() || message.is_empty() {
            return;
        }
        self.per_model
            .entry(model.to_string())
            .or_default()
            .insert(message.to_string(), spend);
    }

    /// The step for a tracker effect: its events, and a load request per child it names.
    fn with_effects(&mut self, fx: Effects) -> Step {
        let write = fx.load.into_iter().map(|id| self.load_child(&id)).collect();
        Step {
            events: fx.events,
            write,
            close_stdin: false,
        }
    }

    fn load_child(&mut self, session: &str) -> OutLine {
        let params = json!({"sessionId": session, "cwd": self.spec.cwd_or_dot(), "mcpServers": []});
        self.request(Req::LoadChild(session.to_string()), "session/load", params)
    }

    /// The owner's session started working on its own (no prompt of ours): the turn Kilo runs to
    /// deliver a background result. A prompt of ours is already a turn, so this is not one.
    fn owner_busy(&mut self) -> Step {
        if self.driver_turn || self.prompt_active || self.phase != Phase::Ready {
            return Step::default();
        }
        self.driver_turn = true;
        self.turn_interrupted = false;
        self.turn_usage_base = self.cumulative_usage();
        events(vec![AgentEvent::TurnStarted {
            native_turn_id: None,
            input: None,
            trigger: TurnTrigger::Agent,
        }])
    }

    fn owner_idle(&mut self) -> Step {
        // The owner's idle during our prompt is not the end of the driver's turn: the prompt's
        // result is.
        if !self.driver_turn {
            return Step::default();
        }
        self.driver_turn = false;
        self.cancel_sent = false;
        let interrupted = std::mem::take(&mut self.turn_interrupted);
        let (usage, turn_usage) = self.close_turn(&Value::Null);
        let mut step = events(vec![AgentEvent::TurnCompleted {
            end_reason: None,
            was_interrupted: interrupted,
            num_turns: 0,
            usage,
            turn_usage,
            per_model: self.per_model_usage(),
            reply: None,
            origin: None,
        }]);
        step.extend(self.drain());
        step
    }

    fn update_events(&mut self, params: &Value) -> Vec<AgentEvent> {
        let Some(update) = params.get("update") else {
            return vec![];
        };
        let kind = update
            .get("sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or("");
        if self.loading {
            if let Some(history) = self.replayed(kind, update) {
                return history;
            }
        }
        match kind {
            "agent_message_chunk" | "agent_thought_chunk" => chunk_events(kind, update),
            "user_message_chunk" => vec![],
            "tool_call" => self.on_tool_call(update),
            "tool_call_update" => self.on_tool_update(update),
            "usage_update" => {
                let reported = reported_usage(update);
                if let Some(cost_only) = reported.clone() {
                    match &mut self.session_usage {
                        Some(u) => u.cost_usd = cost_only.cost_usd,
                        None => self.session_usage = Some(cost_only),
                    }
                }
                if !self.bridged {
                    if let Some(cost) = reported_cost(update) {
                        self.session_cost = Some(cost);
                    }
                }
                let size = u(update, "size");
                // Reported on the same basis as the turn's cumulative usage (subagents
                // included), so a live figure never undercuts the turn's.
                let usage = match reported {
                    Some(_) if self.bridged => self.cumulative_usage().unwrap_or_default(),
                    other => other.unwrap_or_default(),
                };
                vec![AgentEvent::UsageUpdate {
                    usage,
                    context_pct: (size > 0)
                        .then(|| (u(update, "used") as f64 * 100.0 / size as f64) as f32),
                }]
            }
            "plan" => vec![AgentEvent::PlanUpdated {
                entries: update
                    .get("entries")
                    .or_else(|| update.get("plan").and_then(|p| p.get("entries")))
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .map(|e| PlanEntry {
                                content: s(e, "content").to_string(),
                                priority: s(e, "priority").to_string(),
                                status: s(e, "status").to_string(),
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
            }],
            "available_commands_update" => vec![AgentEvent::SlashCommandsUpdated {
                commands: update
                    .get("availableCommands")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|c| {
                                Some(SlashCommandInfo {
                                    name: opt_s(c, "name")?,
                                    description: s(c, "description").to_string(),
                                    argument_hint: c
                                        .get("input")
                                        .map(|i| s(i, "hint").to_string())
                                        .unwrap_or_default(),
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
            }],
            "current_mode_update" => match opt_s(update, "currentModeId") {
                Some(m) if self.mode.as_deref() != Some(m.as_str()) => {
                    self.mode = Some(m.clone());
                    vec![AgentEvent::ModesUpdated {
                        available_modes: vec![],
                        current_mode: Some(m),
                    }]
                }
                _ => vec![],
            },
            "config_option_update" => self.on_config(update),
            "context_compaction" => vec![AgentEvent::Compaction {
                info: CompactionInfo::default(),
            }],
            _ => vec![AgentEvent::Unknown {
                raw: update.clone(),
            }],
        }
    }

    /// What `session/load` replays of the conversation, as history; `None` for an update that is
    /// not part of the replay (it is handled like any other). Replayed usage and plans are the
    /// past's: they change nothing and are not shown. Chunks of one user message are one event.
    fn replayed(&mut self, kind: &str, update: &Value) -> Option<Vec<AgentEvent>> {
        let message_id = opt_s(update, "messageId");
        let mut out = Vec::new();
        if kind == "user_message_chunk" {
            let content = update.get("content");
            let text = content.and_then(|_| text_of(update));
            let part = content.and_then(acp_part);
            if self
                .replay_user
                .as_ref()
                .is_some_and(|(id, _)| *id != message_id)
            {
                out.extend(self.flush_replayed_user());
            }
            let native_id = message_id.clone();
            if let Some(t) = text {
                match &mut self.replay_user {
                    Some((_, buf)) => buf.push_str(&t),
                    None => self.replay_user = Some((message_id, t)),
                }
            }
            if let Some(part) = part {
                out.extend(self.flush_replayed_user());
                out.push(
                    AgentEvent::UserContent {
                        parts: vec![part],
                        native_id,
                    }
                    .earlier(None),
                );
            }
            return Some(out);
        }
        let replayed = matches!(
            kind,
            "agent_message_chunk"
                | "agent_thought_chunk"
                | "tool_call"
                | "tool_call_update"
                | "plan"
                | "usage_update"
        );
        if !replayed {
            return None;
        }
        out.extend(self.flush_replayed_user());
        let events = match kind {
            "agent_message_chunk" | "agent_thought_chunk" => chunk_events(kind, update),
            "tool_call" => self.on_tool_call(update),
            "tool_call_update" => self.on_tool_update(update),
            // The past's plan and usage are not the session's.
            _ => Vec::new(),
        };
        out.extend(events.into_iter().map(|e| e.earlier(None)));
        Some(out)
    }

    /// The replayed user message, once complete.
    fn flush_replayed_user(&mut self) -> Vec<AgentEvent> {
        match self.replay_user.take() {
            Some((native_id, text)) if !text.is_empty() => {
                vec![AgentEvent::UserMessage { text, native_id }.earlier(None)]
            }
            _ => Vec::new(),
        }
    }

    fn on_tool_call(&mut self, update: &Value) -> Vec<AgentEvent> {
        let id = s(update, "toolCallId").to_string();
        let title = s(update, "title");
        let name = if title.is_empty() {
            s(update, "kind").to_string()
        } else {
            title.to_string()
        };
        if name == "task" {
            // Subagents are announced once their description is known.
            self.subagents.insert(id);
            return vec![];
        }
        self.tools.insert(id.clone(), name.clone());
        let summary = Self::tool_summary(title, &name);
        let kind = Self::map_tool_kind(s(update, "kind"), Some(&name));
        let locations = Self::tool_locations(update);
        vec![AgentEvent::ToolCallStarted {
            name,
            call_id: id,
            summary,
            kind,
            locations,
            input: update.get("rawInput").cloned().unwrap_or(Value::Null),
            is_subagent: false,
            subagent_model: None,
            subagent_type: None,
            description: None,
        }]
    }

    fn on_tool_update(&mut self, update: &Value) -> Vec<AgentEvent> {
        let id = s(update, "toolCallId").to_string();
        let status = s(update, "status");
        let title = s(update, "title");
        let content: Vec<Value> = update
            .get("content")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let terminal = matches!(status, "completed" | "failed");
        if self.subagents.contains(&id) {
            return self.on_subagent_update(&id, status, update, content);
        }
        let name = self.tools.get(&id).cloned().unwrap_or_else(|| {
            let t = s(update, "title");
            if t.is_empty() {
                s(update, "kind").to_string()
            } else {
                t.to_string()
            }
        });
        let parts = tool_parts(&content);
        if terminal {
            self.tools.remove(&id);
            let ok = status == "completed";
            return vec![AgentEvent::ToolCallFinished {
                call_id: id,
                name,
                ok,
                result: (!content.is_empty()).then_some(Value::Array(content)),
                parts: without_diffs_unless(parts, ok),
            }];
        }
        // The arguments come in an update (the start carries only `cwd`, say).
        let input = update
            .get("rawInput")
            .filter(|v| v.as_object().is_some_and(|o| !o.is_empty()))
            .cloned();
        let summary = Self::tool_summary(title, &name);
        let kind = Self::map_tool_kind(s(update, "kind"), Some(&name));
        let locations = Self::tool_locations(update);
        vec![AgentEvent::ToolCallUpdated {
            call_id: id,
            name,
            summary,
            kind,
            locations,
            content,
            status: (!status.is_empty()).then(|| status.to_string()),
            input,
            parts,
        }]
    }

    fn on_subagent_update(
        &mut self,
        id: &str,
        status: &str,
        update: &Value,
        content: Vec<Value>,
    ) -> Vec<AgentEvent> {
        let raw_input = update.get("rawInput").cloned().unwrap_or(Value::Null);
        let title = s(update, "title");
        let name = opt_s(&raw_input, "description")
            .or_else(|| opt_s(update, "title").filter(|t| t != "task"));
        let description = opt_s(&raw_input, "description").map(|d| d.to_string());
        let mut out = Vec::new();
        let terminal = matches!(status, "completed" | "failed");
        if (name.is_some() || terminal) && self.subagents_started.insert(id.to_string()) {
            let name = name.clone().unwrap_or_else(|| "subagent".into());
            out.push(AgentEvent::ToolCallStarted {
                name: name.clone(),
                call_id: id.to_string(),
                summary: Self::tool_summary(title, &name),
                kind: Some(ToolKind::Subagent),
                locations: Self::tool_locations(update),
                input: raw_input.clone(),
                is_subagent: true,
                subagent_model: None,
                subagent_type: opt_s(&raw_input, "subagent_type").map(|s| s.to_string()),
                description,
            });
        }
        if self.bridged {
            let child = self.task_child_session(update, &content);
            let description = opt_s(&raw_input, "description")
                .map(|s| s.to_string())
                .unwrap_or_default();
            let background = self.task_background(&raw_input, update);
            let subagent_type = opt_s(&raw_input, "subagent_type").map(|s| s.to_string());
            if child.is_some() || !description.is_empty() {
                out.extend(self.tasks.task_call(
                    id,
                    &description,
                    background,
                    subagent_type,
                    child.as_deref(),
                ));
            }
            if terminal {
                out.extend(self.tasks.task_result(id, status == "completed"));
            }
        }
        if terminal {
            self.subagents.remove(id);
            self.subagents_started.remove(id);
            out.push(AgentEvent::ToolCallFinished {
                call_id: id.to_string(),
                name: name.unwrap_or_else(|| "subagent".into()),
                ok: status == "completed",
                parts: without_diffs_unless(tool_parts(&content), status == "completed"),
                result: (!content.is_empty()).then_some(Value::Array(content)),
            });
        }
        out
    }

    fn tool_summary(title: &str, name: &str) -> Option<String> {
        if title.is_empty() || title == name {
            None
        } else {
            Some(title.to_string())
        }
    }

    fn tool_locations(update: &Value) -> Vec<String> {
        update
            .get("locations")
            .and_then(Value::as_array)
            .map(|locs| {
                locs.iter()
                    .filter_map(|l| opt_s(l, "path").map(|p| p.to_string()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The [`ToolKind`] of a call. `tool` is the call's identity: the tool name OpenCode/Kilo
    /// give as the title of the call's first `tool_call` (recorded in `self.tools`), never a
    /// later title, which is display text. ACP's `kind` cannot tell a question or a task apart
    /// (both are `other`), so those two come from the identity.
    fn map_tool_kind(kind: &str, tool: Option<&str>) -> Option<ToolKind> {
        match tool {
            Some("task") => return Some(ToolKind::Subagent),
            Some("question") => return Some(ToolKind::Question),
            _ => {}
        }
        match kind {
            "read" => Some(ToolKind::Read),
            "edit" => Some(ToolKind::Edit),
            "write" => Some(ToolKind::Write),
            "delete" => Some(ToolKind::Delete),
            "move" => Some(ToolKind::Move),
            "search" => Some(ToolKind::Search),
            "execute" => Some(ToolKind::Execute),
            "fetch" => Some(ToolKind::Fetch),
            "think" => Some(ToolKind::Think),
            "switch_mode" | "other" => Some(ToolKind::Other),
            "" => None,
            _ => Some(ToolKind::Other),
        }
    }
}

impl Protocol for AcpProtocol {
    fn start(&mut self, spec: &SpawnSpec) -> Step {
        self.spec = spec.clone();
        self.phase = Phase::Handshaking;
        let line = self.request(
            Req::Initialize,
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": {"name": self.client_name, "version": env!("CARGO_PKG_VERSION")},
            }),
        );
        Step {
            write: vec![line],
            ..Step::default()
        }
    }

    fn on_line(&mut self, line: &str) -> Step {
        let line = line.trim();
        if line.is_empty() {
            return Step::default();
        }
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            return events(vec![AgentEvent::Unknown {
                raw: Value::String(line.to_string()),
            }]);
        };
        let mut step = match RpcIn::classify(&v) {
            Some(RpcIn::Response { id, result }) => self.on_response(&id, result),
            Some(RpcIn::Error {
                id,
                code,
                message,
                data,
            }) => self.on_error(&id, code, message, data.as_ref()),
            Some(RpcIn::Request { id, method, params }) => self.on_request(id, method, params),
            Some(RpcIn::Notification { method, params }) if method == "session/update" => {
                events(self.on_update(&params))
            }
            // The channel-B bridge's observations (and its command results): private to the
            // bridge's stdout and never ACP, so consumed here. Reducing them into state is the
            // subagent layer's job (see `subagents`).
            Some(RpcIn::Notification { method, params }) if method == subagents::METHOD => {
                if self.bridged {
                    self.on_note(&params)
                } else {
                    Step::default()
                }
            }
            _ => events(vec![AgentEvent::Unknown { raw: v }]),
        };
        self.withdraw_ended_child_gates(&mut step);
        step
    }

    fn is_ready(&self) -> bool {
        self.phase == Phase::Ready
    }

    fn can_interrupt(&self) -> Option<bool> {
        Some(self.can_interrupt_now())
    }

    fn encode(&mut self, input: InputId, cmd: Command) -> Result<Encoded, DriverError> {
        if self.phase == Phase::Closed {
            return Err(DriverError::Shutdown);
        }
        if matches!(cmd, Command::Interrupt) && !self.can_interrupt_now() {
            return Err(DriverError::NotRunning {
                reason: "nothing to interrupt".into(),
            });
        }
        if matches!(cmd, Command::Interrupt) && self.phase != Phase::Ready {
            // Nothing is running yet: what the interrupt clears is the queued prompts.
            let dropped = self.drop_queued_prompts(InputDropReason::Interrupted);
            return Ok(Encoded::Sent(events(dropped)));
        }
        if self.must_queue(&cmd) {
            self.queue.push_back((input, cmd));
            return Ok(Encoded::Queued);
        }
        self.encode_now(input, cmd).map(Encoded::Sent)
    }
}

/// The session cost a `usage_update` reports, in USD. A reported zero is a known cost (kilo
/// sends `amount: 0` for a session that has spent nothing), so the turn's usage is known. Absent,
/// non-USD and non-finite costs are unknown, not zero. A falling cost is kept as reported: the
/// turn's cost is then unknown (see `close_turn`), never a negative or fabricated zero.
fn reported_cost(update: &Value) -> Option<f64> {
    let cost = update.get("cost")?;
    if s(cost, "currency") != "USD" {
        return None;
    }
    cost.get("amount")
        .and_then(Value::as_f64)
        .filter(|amount| amount.is_finite() && *amount >= 0.0)
}

/// Kilo's cumulative usage figure from `usage_update`: `used/size` is the live context fill and
/// does not carry token counts for the turn or the session (Kilo does not report cumulative
/// tokens). Cost is cumulative USD when present; token fields stay at their last reported values.
fn reported_usage(update: &Value) -> Option<Usage> {
    let cost = reported_cost(update);

    cost.map(|cost| Usage {
        cost_usd: cost,
        ..Usage::default()
    })
}

fn chunk_events(kind: &str, update: &Value) -> Vec<AgentEvent> {
    let message_id = opt_s(update, "messageId");
    if kind == "agent_thought_chunk" {
        return text_of(update)
            .map(|text| AgentEvent::ThinkingDelta { text, message_id })
            .into_iter()
            .collect();
    }
    match update.get("content").and_then(acp_part) {
        Some(part) => vec![AgentEvent::AssistantContent {
            parts: vec![part],
            message_id,
        }],
        None => text_of(update)
            .map(|text| AgentEvent::AssistantDelta { text, message_id })
            .into_iter()
            .collect(),
    }
}

/// The reason reported when Kilo cannot load a conversation that no longer exists on this machine.
const MISSING_SESSION_REASON: &str = "Kilo could not load this conversation — it may no longer exist on this machine (for example its data folder was cleaned); start a new session in this folder.";

/// Kilo's refusal of a `session/load` whose conversation is gone: JSON-RPC internal error
/// (-32603) with `data.service == "session"`.
fn is_missing_session_refusal(code: i64, data: Option<&Value>) -> bool {
    code == -32603 && data.and_then(|d| d.get("service")).and_then(Value::as_str) == Some("session")
}

/// The name a bridge control command goes by in the events (`CommandRejected`).
fn control_name(command: &str) -> &str {
    match command {
        "steer" => "steer_subagent",
        "reply_permission" => "answer_gate",
        other => other,
    }
}

fn events(events: Vec<AgentEvent>) -> Step {
    Step {
        events,
        ..Step::default()
    }
}

fn dropped(input: InputId, reason: InputDropReason) -> AgentEvent {
    AgentEvent::InputDropped {
        input,
        reason,
        error: None,
    }
}

/// The non-text part an ACP content block carries (`image`, `audio`, `resource`,
/// `resource_link`); `None` for text and unknown blocks.
pub(crate) fn acp_part(block: &Value) -> Option<ContentPart> {
    let mime = opt_s(block, "mimeType");
    match s(block, "type") {
        "image" => {
            let source = match (opt_s(block, "data"), opt_s(block, "uri")) {
                (Some(data), _) => MediaSource::Inline { data },
                (None, Some(uri)) => uri_source(&uri),
                (None, None) => return None,
            };
            Some(ContentPart::Image {
                mime: mime.unwrap_or_else(|| "image/png".into()),
                source,
                width: None,
                height: None,
                alt: None,
            })
        }
        "audio" => Some(ContentPart::File {
            source: MediaSource::Inline {
                data: opt_s(block, "data")?,
            },
            name: None,
            mime,
            uri: None,
        }),
        "resource" => {
            let r = block.get("resource")?;
            let uri = opt_s(r, "uri");
            let data = match (opt_s(r, "blob"), r.get("text").and_then(Value::as_str)) {
                (Some(b), _) => b,
                (None, Some(t)) => b64_encode(t.as_bytes()),
                (None, None) => return None,
            };
            Some(ContentPart::File {
                source: MediaSource::Inline { data },
                name: uri.as_deref().map(base_name),
                mime: opt_s(r, "mimeType"),
                uri,
            })
        }
        "resource_link" => {
            let uri = opt_s(block, "uri")?;
            Some(ContentPart::File {
                source: uri_source(&uri),
                name: opt_s(block, "name").or_else(|| Some(base_name(&uri))),
                mime,
                uri: Some(uri),
            })
        }
        _ => None,
    }
}

fn uri_source(uri: &str) -> MediaSource {
    match file_uri_path(uri) {
        Some(path) => MediaSource::Path { path },
        None => MediaSource::Url {
            url: uri.to_string(),
        },
    }
}

/// The non-text parts of ACP tool call content (`{"type":"content","content":{block}}`).
fn tool_parts(content: &[Value]) -> Vec<ContentPart> {
    content
        .iter()
        .filter_map(|c| match s(c, "type") {
            "content" => c.get("content").and_then(acp_part),
            "diff" => acp_diff(c),
            _ => None,
        })
        .collect()
}

/// An ACP `diff` block (`{"type":"diff","path","oldText","newText"}`) as a diff part; `oldText`
/// is absent or null for a file the call created.
fn acp_diff(block: &Value) -> Option<ContentPart> {
    Some(ContentPart::Diff {
        path: opt_s(block, "path")?,
        old_text: block
            .get("oldText")
            .and_then(Value::as_str)
            .map(str::to_string),
        new_text: block.get("newText").and_then(Value::as_str)?.to_string(),
        hunk: None,
    })
}

/// Drops the diff parts of a call that did not complete: a failed edit changed nothing.
fn without_diffs_unless(mut parts: Vec<ContentPart>, completed: bool) -> Vec<ContentPart> {
    if !completed {
        parts.retain(|p| !matches!(p, ContentPart::Diff { .. }));
    }
    parts
}

/// The `session/prompt` blocks for a prompt: the text, then each attachment as an `image`
/// block (when the agent takes images), an embedded `resource` (text files, when the agent
/// takes embedded context) or a `resource_link` to the uploaded copy (every ACP agent takes
/// links).
pub(crate) fn prompt_blocks(
    text: &str,
    attachments: &[Attachment],
    image: bool,
    embedded: bool,
) -> Vec<Value> {
    let mut blocks = vec![json!({"type": "text", "text": text})];
    for a in attachments {
        let uri = path_file_uri(&a.path);
        let block = match a.data.as_deref() {
            Some(data) if image && a.mime.starts_with("image/") => {
                json!({"type": "image", "mimeType": a.mime, "data": data, "uri": uri})
            }
            Some(data) if embedded && is_text_mime(&a.mime) => {
                match b64_decode(data).and_then(|b| String::from_utf8(b).ok()) {
                    Some(t) => json!({"type": "resource", "resource": {
                        "uri": uri, "mimeType": a.mime, "text": t}}),
                    None => resource_link(a, &uri),
                }
            }
            _ => resource_link(a, &uri),
        };
        blocks.push(block);
    }
    blocks
}

fn resource_link(a: &Attachment, uri: &str) -> Value {
    json!({"type": "resource_link", "uri": uri, "name": a.name, "mimeType": a.mime, "size": a.size})
}

fn text_of(update: &Value) -> Option<String> {
    let c = update.get("content")?;
    if s(c, "type") != "text" {
        return None;
    }
    opt_s(c, "text")
}

fn config_group<'a>(container: &'a Value, id: &str) -> Option<&'a Value> {
    container
        .get("configOptions")
        .and_then(Value::as_array)?
        .iter()
        .find(|o| s(o, "id") == id)
}

/// `(available modes, current mode)` from a `configOptions` container.
pub fn config_modes(container: &Value) -> (Vec<SessionMode>, Option<String>) {
    let Some(g) = config_group(container, "mode") else {
        return (vec![], None);
    };
    let modes = g
        .get("options")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|o| {
                    let id = opt_s(o, "value")?;
                    Some(SessionMode {
                        label: opt_s(o, "name").unwrap_or_else(|| id.clone()),
                        description: s(o, "description").to_string(),
                        id,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    (modes, opt_s(g, "currentValue"))
}

/// The compact label for a Kilo/OpenCode model display name. Kilo names models
/// `"<provider>/<model>"` (e.g. `"Example Gateway (Anthropic native)/Claude Opus 5.5"`); the composer
/// bar shows only the part after the LAST `/`. `None` when there is no `/`, or nothing follows it
/// (a trailing slash), so the full name is kept rather than an empty label.
pub(crate) fn short_model_name(display_name: &str) -> Option<String> {
    let (_, model) = display_name.rsplit_once('/')?;
    let model = model.trim();
    (!model.is_empty()).then(|| model.to_string())
}

/// `(available models, current model)` from a `configOptions` container.
pub fn config_models(container: &Value) -> (Vec<ModelInfo>, Option<String>) {
    let Some(g) = config_group(container, "model") else {
        return (vec![], None);
    };
    let models = g
        .get("options")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|o| {
                    let id = opt_s(o, "value")?;
                    let display_name = opt_s(o, "name").unwrap_or_else(|| id.clone());
                    Some(ModelInfo {
                        short_name: short_model_name(&display_name),
                        display_name,
                        description: s(o, "description").to_string(),
                        is_default: false,
                        id,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    (models, opt_s(g, "currentValue"))
}

/// One ACP `PermissionOption` (`{optionId, name, kind}`) as a choice: the agent's own id,
/// wording and kind.
/// What a permission asks about, for the user to read before approving: the command line of a
/// shell call (`rawInput.command`), else the paths the call touches (`locations`). Empty when the
/// request names neither; the caller then falls back to the title. Nothing is inferred.
pub(crate) fn permission_target(tool: &Value) -> String {
    let command = tool.get("rawInput").map_or("", |raw| s(raw, "command"));
    if !command.is_empty() {
        return command.to_string();
    }
    let paths: Vec<String> = tool
        .get("locations")
        .and_then(Value::as_array)
        .map(|locations| {
            locations
                .iter()
                .filter_map(|l| l.get("path").and_then(Value::as_str).map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    join_targets(&paths)
}

/// Joins what a permission asks about, distinct and non-empty: all of up to two items, then how
/// many more there are (`a, b (+2 more)`).
pub(crate) fn join_targets(items: &[String]) -> String {
    let mut unique: Vec<&str> = Vec::new();
    for item in items.iter().map(String::as_str).filter(|i| !i.is_empty()) {
        if !unique.contains(&item) {
            unique.push(item);
        }
    }
    match unique.as_slice() {
        [] => String::new(),
        [a] => a.to_string(),
        [a, b] => format!("{a}, {b}"),
        [a, b, rest @ ..] => format!("{a}, {b} (+{} more)", rest.len()),
    }
}

fn acp_choice(o: &Value) -> Option<GateChoice> {
    let id = opt_s(o, "optionId")?;
    let kind = match s(o, "kind") {
        "allow_always" => GateChoiceKind::AllowAlways,
        "reject_once" => GateChoiceKind::RejectOnce,
        "reject_always" => GateChoiceKind::RejectAlways,
        // `allow_once`; an unknown kind is treated as the narrowest allow.
        _ => GateChoiceKind::AllowOnce,
    };
    Some(match opt_s(o, "name") {
        Some(name) => GateChoice::agent(id, name, kind),
        None => GateChoice::neutral(id.clone(), id, kind),
    })
}

/// `Ok` when `decision` names one of `choices`.
fn check_choice(
    choices: &[GateChoice],
    request_id: &str,
    decision: &GateDecision,
) -> Result<(), String> {
    if choices.iter().any(|c| c.id == decision.choice) {
        Ok(())
    } else {
        Err(format!(
            "gate {request_id} offers no option {:?} (offers: {})",
            decision.choice,
            choices
                .iter()
                .map(|c| c.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))
    }
}

fn selected(id: &Value, option: &str) -> OutLine {
    rpc_result(
        id,
        json!({"outcome": {"outcome": "selected", "optionId": option}}),
    )
}

fn cancelled(id: &Value) -> OutLine {
    rpc_result(id, json!({"outcome": {"outcome": "cancelled"}}))
}

fn map_question_answers(prompts: &[QuestionPrompt], answer: &QuestionAnswer) -> Vec<Vec<String>> {
    prompts
        .iter()
        .map(|q| answer.answers.get(&q.id).cloned().unwrap_or_default())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn child_session_question_is_owned_by_child() {
        let mut p = AcpProtocol::with_bridge("wasit-kilo");
        p.session_id = Some("ses_parent".into());
        p.tasks.set_parent("ses_parent");
        let child_created =
            json!({"kind": "session.created", "session": "ses_child", "parent": "ses_parent"});
        p.on_note(&child_created);
        let question = json!({
            "kind": "question.asked",
            "id": "q1",
            "session": "ses_child",
            "questions": [{
                "id": "q1",
                "question": "Pick one",
                "header": "h",
                "multi_select": false,
                "options": [{"label": "A", "description": ""}],
                "allow_other": false,
                "secret": false
            }],
            "call_id": "call_child",
        });
        let step = p.on_note(&question);
        let gate = step
            .events
            .iter()
            .find_map(|e| match e {
                AgentEvent::GateRequested { gate } => Some(gate.clone()),
                _ => None,
            })
            .expect("gate requested");
        match gate {
            GateRequest::Question { owner, .. } => {
                assert_eq!(owner.session.as_deref(), Some("ses_child"));
                assert_eq!(owner.call_id.as_deref(), Some("call_child"));
            }
            _ => panic!("not a question gate"),
        }
    }

    /// A `configOptions` container with one model group holding the given `(value, name)` pairs.
    fn model_container(options: &[(&str, &str)]) -> Value {
        let options: Vec<Value> = options
            .iter()
            .map(|(value, name)| json!({"value": value, "name": name, "description": ""}))
            .collect();
        json!({"configOptions": [{"id": "model", "options": options}]})
    }

    /// The composer shows the part after the LAST `/`; the list keeps the full name.
    #[test]
    fn long_provider_name_shortens_to_model_part() {
        let c = model_container(&[(
            "amd/claude-opus-5.5",
            "Example Gateway (Anthropic native)/Claude Opus 5.5",
        )]);
        let (models, _) = config_models(&c);
        assert_eq!(models.len(), 1);
        assert_eq!(
            models[0].display_name,
            "Example Gateway (Anthropic native)/Claude Opus 5.5"
        );
        assert_eq!(models[0].short_name.as_deref(), Some("Claude Opus 5.5"));

        // Several slashes: only the segment after the last one is the model.
        assert_eq!(
            short_model_name("a/b/ Model X ").as_deref(),
            Some("Model X")
        );
    }

    #[test]
    fn name_without_slash_has_no_short_name() {
        let c = model_container(&[("gpt-5", "GPT 5")]);
        let (models, _) = config_models(&c);
        assert_eq!(models[0].display_name, "GPT 5");
        assert_eq!(models[0].short_name, None);

        // No name given: the id stands in as the display name, and without a slash no short name.
        let c = json!({"configOptions": [{"id": "model", "options": [{"value": "plain"}]}]});
        let (models, _) = config_models(&c);
        assert_eq!(models[0].display_name, "plain");
        assert_eq!(models[0].short_name, None);
    }

    /// A trailing slash leaves nothing after it: keep the full name, no empty short label.
    #[test]
    fn trailing_slash_keeps_full_name() {
        let c = model_container(&[("p/m", "Provider/")]);
        let (models, _) = config_models(&c);
        assert_eq!(models[0].display_name, "Provider/");
        assert_eq!(models[0].short_name, None);

        assert_eq!(short_model_name("Provider/   "), None);
    }
}
