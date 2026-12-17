//! Channel B: Kilo's own loopback HTTP + SSE server, observed by the driver.
//!
//! # Design note: why a bridge process
//!
//! The driver's [`crate::AcpProtocol`] is a pure line reducer: it sees only the lines the shim
//! journals from the CLI's stdout, and it writes only lines to the CLI's stdin. Channel B
//! (`GET /global/event`, `GET /kilocode/background-jobs`, `POST …/abort`, …) needs real I/O, and
//! the shim is CLI-agnostic, so nothing in the existing pipeline can talk HTTP. A protocol cannot
//! do it either, since it must stay pure and replayable.
//!
//! The choice: the session's process is `<host> kilo-bridge -- kilo acp …` ([`SUBCOMMAND`]), where
//! the host is the daemon binary itself (the same binary that runs the shim), so a host ships one
//! helper binary. The runtime launches it through [`Wrapper`] and [`subcommand_main`] runs
//! [`run_bridge`].
//! - The bridge spawns `kilo acp` with `--port <free> --hostname 127.0.0.1` and a random
//!   `KILO_SERVER_PASSWORD`, and forwards ACP stdin and stdout unchanged.
//! - Its own observations go into the same stdout as JSON-RPC notifications with method
//!   [`METHOD`] (`_wasit/kilo`). The shim journals them like any other line, so a replay
//!   reproduces them and the protocol reduces them as it reduces ACP.
//! - Commands go the other way: the protocol writes lines with method [`METHOD`] to the CLI's
//!   stdin. The bridge runs them as HTTP calls and never forwards them to `kilo acp`. Each result
//!   comes back as a notification.
//!
//! Details, each chosen to avoid sleeps, polling and retries:
//! - **Port.** `kilo acp --port 0` does not announce its port, so the bridge reserves one by
//!   binding `127.0.0.1:0` and releasing it. There is a small race with other processes; a lost
//!   race shows up as `state_lost` with reason `connect`.
//! - **Readiness.** The SSE stream opens when the first JSON-RPC response from `kilo acp` goes by.
//!   The recorded fixtures show `server.connected` about 12 ms after the `initialize` reply.
//! - **Loss.** An SSE stream that closes or errors emits `state_lost`. The bridge never reconnects
//!   and never reports the state as idle. A stream that ends after the protocol closed the
//!   bridge's stdin is a normal shutdown: no `state_lost`.
//! - **Content-free.** Notifications carry ids, statuses, counts and token numbers. Prompts,
//!   message text, tool input, job titles and metadata never leave the bridge. The exceptions
//!   are shell output, `question.asked` and `permission.asked` `patterns`: `_wasit/kilo` may
//!   carry the user's own `!` command result (stdout/stderr) so the transcript can show it, the
//!   questions the agent asked so the user can read and answer them, and the patterns a
//!   permission asks for (the command line or the paths) so the user can see what they approve.
//! - **Background jobs** are fetched when a session event shows that a child of a session is
//!   changing, not on a timer.
//!
//! # Notification kinds (`params.kind`)
//!
//! `session.created {session, parent?}`, `session.status {session, status}`,
//! `session.idle {session}`, `tokens {session, input, output, reasoning, cache_read,
//! cache_write, cost}`, `history_tokens {…same as tokens}` (a stored message's
//! spend, reported once per message by `seed_spend`), `permission.asked {id, session, permission, patterns}`,
//! `background_jobs {session, jobs:[{id,type,status}]}`, `background_jobs_failed {session}`,
//! `state_lost {reason}` (`connect` | `stream_closed` | `stream_error`), `command_result
//! {command, status}`, `command_failed {command, reason, status?}`.

use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Write};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{json, Value};
use wasit_core::{wire::rpc_notification, QuestionOption, QuestionPrompt};

use crate::http::{self, is_path_id, Endpoint};

/// The host subcommand that runs the bridge (`<host> kilo-bridge -- kilo acp …`).
pub const SUBCOMMAND: &str = "kilo-bridge";

/// [`SUBCOMMAND`]'s entry point: `args` is the CLI argv (`kilo acp …`). Returns the exit code.
pub fn subcommand_main(args: &[String]) -> i32 {
    match run_bridge(args) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("kilo-bridge: {e}");
            2
        }
    }
}

/// JSON-RPC method of every bridge notification and of every control line (in both directions).
pub const METHOD: &str = "_wasit/kilo";

/// The basic-auth user the bridge gives `kilo acp`.
const USERNAME: &str = "wasit";

/// Upper bound for one command's HTTP exchange. Not a retry: the command fails once.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

/// Serialized, line-atomic writer for the bridge's stdout (shared by its threads).
pub struct Out<W: Write>(Mutex<W>);

impl<W: Write> Out<W> {
    pub fn new(writer: W) -> Self {
        Out(Mutex::new(writer))
    }

    /// Write one bridge notification with `params`.
    pub fn notify(&self, params: &Value) {
        let line = rpc_notification(METHOD, Some(params.clone()));
        self.raw(line.as_str());
    }

    /// Write one complete line (a newline is added when missing).
    pub fn raw(&self, line: &str) {
        let mut w = self.0.lock().unwrap_or_else(|e| e.into_inner());
        // A closed stdout means the shim is gone; the bridge then ends with the CLI.
        let _ = w.write_all(line.as_bytes());
        if !line.ends_with('\n') {
            let _ = w.write_all(b"\n");
        }
        let _ = w.flush();
    }

    /// Run `f` with the writer (used by tests to read what was written).
    pub fn with<R>(&self, f: impl FnOnce(&mut W) -> R) -> R {
        f(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

fn str_of(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(Value::as_str).map(str::to_string)
}

/// The string items of a JSON array (non-strings dropped), as a JSON array.
fn strings_of(v: Option<&Value>) -> Value {
    let items: Vec<&str> = v
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    json!(items)
}

fn num_of(v: Option<&Value>, key: &str) -> Value {
    json!(v
        .and_then(|x| x.get(key))
        .and_then(Value::as_f64)
        .unwrap_or(0.0))
}

fn questions_of(v: Option<&Value>) -> Option<Vec<QuestionPrompt>> {
    let mut out = Vec::new();
    let list = v.and_then(Value::as_array)?;
    for (i, q) in list.iter().enumerate() {
        let question = q
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        // Kilo answers questions by position, so the position is the id: two questions with the
        // same text stay two answers.
        let id = i.to_string();
        let header = q
            .get("header")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let multi = q.get("multiple").and_then(Value::as_bool).unwrap_or(false);
        let options = q
            .get("options")
            .and_then(Value::as_array)
            .map(|opts| {
                opts.iter()
                    .filter_map(|o| {
                        Some(QuestionOption {
                            label: o.get("label")?.as_str()?.to_string(),
                            description: o
                                .get("description")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_string(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        out.push(QuestionPrompt {
            id,
            question,
            header,
            multi_select: multi,
            options,
            allow_other: false,
            secret: false,
        });
    }
    Some(out)
}

fn state_lost(reason: &str) -> Value {
    json!({"kind": "state_lost", "reason": reason})
}

/// What one SSE event turned into: notifications, and a session whose background jobs changed.
#[derive(Debug, Default, PartialEq)]
pub struct Mapped {
    pub notes: Vec<Value>,
    pub refresh_jobs_of: Option<String>,
}

/// Maps the SSE events to notifications. Remembers which session is a child of which, so that a
/// change in a child asks for its parent's background jobs.
#[derive(Debug, Default)]
pub struct Tracker {
    parent_of: HashMap<String, String>,
}

impl Tracker {
    /// `payload` is one SSE event's `payload` object: `{type, properties}`.
    pub fn on_event(&mut self, payload: &Value) -> Mapped {
        let kind = payload.get("type").and_then(Value::as_str).unwrap_or("");
        let props = payload.get("properties").unwrap_or(&Value::Null);
        let mut m = Mapped::default();
        match kind {
            "session.created" => {
                let info = props.get("info");
                let session =
                    str_of(props, "sessionID").or_else(|| info.and_then(|i| str_of(i, "id")));
                let Some(session) = session else { return m };
                let mut note = json!({"kind": "session.created", "session": session});
                if let Some(parent) = info.and_then(|i| str_of(i, "parentID")) {
                    self.parent_of.insert(session.clone(), parent.clone());
                    note["parent"] = json!(parent);
                    m.refresh_jobs_of = Some(parent);
                }
                m.notes.push(note);
            }
            "session.status" => {
                let Some(session) = str_of(props, "sessionID") else {
                    return m;
                };
                let status = props
                    .get("status")
                    .and_then(|s| str_of(s, "type"))
                    .unwrap_or_default();
                m.notes
                    .push(json!({"kind": "session.status", "session": session, "status": status}));
                m.refresh_jobs_of = self.parent_of.get(&session).cloned();
            }
            "session.idle" => {
                let Some(session) = str_of(props, "sessionID") else {
                    return m;
                };
                m.notes
                    .push(json!({"kind": "session.idle", "session": session}));
                m.refresh_jobs_of = self.parent_of.get(&session).cloned();
            }
            "message.updated" => {
                let Some(info) = props.get("info") else {
                    return m;
                };
                m.notes
                    .extend(spend_note("tokens", info, str_of(props, "sessionID")));
            }
            "permission.asked" => {
                let (Some(id), Some(session)) = (str_of(props, "id"), str_of(props, "sessionID"))
                else {
                    return m;
                };
                // The patterns are what the user approves (a command line or paths), so they
                // travel as the one content exception for permissions. Metadata does not.
                m.notes.push(json!({
                    "kind": "permission.asked",
                    "id": id,
                    "session": session,
                    "permission": str_of(props, "permission").unwrap_or_default(),
                    "patterns": strings_of(props.get("patterns")),
                }));
            }
            "question.asked" => {
                let (Some(id), Some(session)) = (str_of(props, "id"), str_of(props, "sessionID"))
                else {
                    return m;
                };
                let Some(questions) = questions_of(props.get("questions")) else {
                    return m;
                };
                let mut note = json!({
                    "kind": "question.asked",
                    "id": id,
                    "session": session,
                    "questions": questions,
                });
                if let Some(tool) = props.get("tool") {
                    if let Some(call_id) = str_of(tool, "callID") {
                        note["call_id"] = json!(call_id);
                    }
                }
                m.notes.push(note);
            }
            "question.replied" => {
                if let Some(request) = str_of(props, "requestID") {
                    m.notes
                        .push(json!({"kind": "question.replied", "request_id": request}));
                }
            }
            "question.rejected" => {
                if let Some(request) = str_of(props, "requestID") {
                    m.notes
                        .push(json!({"kind": "question.rejected", "request_id": request}));
                }
            }
            _ => {}
        }
        m
    }
}

/// The notification for a `GET /kilocode/background-jobs` answer: ids, types and statuses only.
pub fn jobs_note(parent: &str, body: &Value) -> Option<Value> {
    let jobs: Vec<Value> = body
        .as_array()?
        .iter()
        .filter_map(|j| {
            Some(json!({
                "id": str_of(j, "id")?,
                "type": str_of(j, "type").unwrap_or_default(),
                "status": str_of(j, "status").unwrap_or_default(),
            }))
        })
        .collect();
    Some(json!({"kind": "background_jobs", "session": parent, "jobs": jobs}))
}

/// One background job as the bridge reports it (`background_jobs` lists them all).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub id: String,
    /// Kilo's job type (`task` for a subagent).
    pub kind: String,
    /// Kilo's status word: `running`, `completed`, `error` or `cancelled`.
    pub status: String,
}

/// A bridge notification, as the protocol reads it. What the bridge does not report (a job
/// list that failed, a notification of another kind) is `None` from [`parse_note`].
#[derive(Debug, Clone, PartialEq)]
pub enum Note {
    /// A session was created; `parent` is set for a child (a subagent's session).
    SessionCreated {
        session: String,
        parent: Option<String>,
    },
    /// `busy`, `retry`, `idle` or `offline` (Kilo's `session.status`).
    SessionStatus {
        session: String,
        status: String,
    },
    /// The session went idle (Kilo's `session.idle`).
    SessionIdle {
        session: String,
    },
    /// One assistant message's tokens and cost, as the message reports them so far.
    Tokens {
        session: String,
        message: String,
        /// The model that produced the message, as "providerID/modelID".
        model: String,
        input: u64,
        output: u64,
        reasoning: u64,
        cache_read: u64,
        cache_write: u64,
        cost: f64,
    },
    /// One stored assistant message's spend, from the conversation's history (`seed_spend`):
    /// the owner's or any session under it. Same fields as [`Note::Tokens`].
    HistoryTokens {
        session: String,
        message: String,
        model: String,
        input: u64,
        output: u64,
        reasoning: u64,
        cache_read: u64,
        cache_write: u64,
        cost: f64,
    },
    /// A permission request is waiting for an answer (`POST /permission/{id}/reply`).
    PermissionAsked {
        id: String,
        session: String,
        permission: String,
        /// What the request asks for: the command line or the paths, as Kilo states them.
        patterns: Vec<String>,
    },
    QuestionAsked {
        id: String,
        session: String,
        questions: Vec<QuestionPrompt>,
        call_id: Option<String>,
    },
    QuestionReplied {
        request_id: String,
    },
    QuestionRejected {
        request_id: String,
    },
    /// The background jobs of `session`, as they are now.
    BackgroundJobs {
        session: String,
        jobs: Vec<Job>,
    },
    /// The bridge lost the server's event stream (`connect`, `stream_closed`, `stream_error`).
    StateLost {
        reason: String,
    },
    /// A control command succeeded (HTTP `status`).
    CommandResult {
        command: String,
        status: u64,
    },
    /// A control command failed; `status` is the HTTP status when there was one.
    CommandFailed {
        command: String,
        reason: String,
        status: Option<u64>,
    },
    /// Result of a native shell (`POST /session/{session}/shell`). Output is already capped.
    ShellResult {
        command: String,
        exit: Option<i32>,
        output: String,
        truncated: bool,
    },
    /// The shell request failed (HTTP / IO / refusal).
    ShellError {
        command: String,
        message: String,
    },
}

/// A `kind` note (`tokens` or `history_tokens`) for one message `info` (Kilo's `MessageV2.Info`):
/// `None` unless it is an assistant message with tokens. `session` is used when the info names
/// none.
fn spend_note(kind: &str, info: &Value, session: Option<String>) -> Option<Value> {
    let tokens = info.get("tokens")?;
    let session = str_of(info, "sessionID").or(session)?;
    if info.get("role").and_then(Value::as_str) != Some("assistant") {
        return None;
    }
    let cache = tokens.get("cache");
    let provider = str_of(info, "providerID").unwrap_or_default();
    let model = str_of(info, "modelID").unwrap_or_default();
    let model_id = if !provider.is_empty() && !model.is_empty() {
        format!("{provider}/{model}")
    } else {
        String::new()
    };
    Some(json!({
        "kind": kind,
        "session": session,
        // The assistant message the figures belong to: a message is reported several times
        // while it streams, and the reducer must not add them up twice.
        "message": str_of(info, "id").unwrap_or_default(),
        "model": model_id,
        "input": num_of(Some(tokens), "input"),
        "output": num_of(Some(tokens), "output"),
        "reasoning": num_of(Some(tokens), "reasoning"),
        "cache_read": num_of(cache, "read"),
        "cache_write": num_of(cache, "write"),
        "cost": num_of(Some(info), "cost"),
    }))
}

/// Read one bridge notification's params. `None` for an unknown kind or a malformed one.
pub fn parse_note(params: &Value) -> Option<Note> {
    let text = |k: &str| str_of(params, k);
    let count = |k: &str| {
        params
            .get(k)
            .and_then(Value::as_f64)
            .map_or(0, |n| n.max(0.0) as u64)
    };
    Some(match text("kind")?.as_str() {
        "session.created" => Note::SessionCreated {
            session: text("session")?,
            parent: text("parent"),
        },
        "session.status" => Note::SessionStatus {
            session: text("session")?,
            status: text("status").unwrap_or_default(),
        },
        "session.idle" => Note::SessionIdle {
            session: text("session")?,
        },
        "tokens" => Note::Tokens {
            session: text("session")?,
            message: text("message").unwrap_or_default(),
            model: text("model").unwrap_or_default(),
            input: count("input"),
            output: count("output"),
            reasoning: count("reasoning"),
            cache_read: count("cache_read"),
            cache_write: count("cache_write"),
            cost: params.get("cost").and_then(Value::as_f64).unwrap_or(0.0),
        },
        "history_tokens" => Note::HistoryTokens {
            session: text("session")?,
            message: text("message").unwrap_or_default(),
            model: text("model").unwrap_or_default(),
            input: count("input"),
            output: count("output"),
            reasoning: count("reasoning"),
            cache_read: count("cache_read"),
            cache_write: count("cache_write"),
            cost: params.get("cost").and_then(Value::as_f64).unwrap_or(0.0),
        },
        "permission.asked" => Note::PermissionAsked {
            id: text("id")?,
            session: text("session")?,
            permission: text("permission").unwrap_or_default(),
            patterns: params
                .get("patterns")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(|p| p.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default(),
        },
        "question.asked" => Note::QuestionAsked {
            id: text("id")?,
            session: text("session")?,
            questions: serde_json::from_value(params.get("questions")?.clone()).ok()?,
            call_id: text("call_id"),
        },
        "question.replied" => Note::QuestionReplied {
            request_id: text("request_id")?,
        },
        "question.rejected" => Note::QuestionRejected {
            request_id: text("request_id")?,
        },
        "background_jobs" => Note::BackgroundJobs {
            session: text("session")?,
            jobs: params
                .get("jobs")?
                .as_array()?
                .iter()
                .filter_map(|j| {
                    Some(Job {
                        id: str_of(j, "id")?,
                        kind: str_of(j, "type").unwrap_or_default(),
                        status: str_of(j, "status").unwrap_or_default(),
                    })
                })
                .collect(),
        },
        "state_lost" => Note::StateLost {
            reason: text("reason").unwrap_or_default(),
        },
        "command_result" => Note::CommandResult {
            command: text("command")?,
            status: count("status"),
        },
        "command_failed" => Note::CommandFailed {
            command: text("command")?,
            reason: text("reason").unwrap_or_default(),
            status: params.get("status").and_then(Value::as_u64),
        },
        "shell" => Note::ShellResult {
            command: text("command")?,
            exit: params
                .get("exit")
                .and_then(Value::as_i64)
                .and_then(|v| i32::try_from(v).ok()),
            output: text("output").unwrap_or_default(),
            truncated: params
                .get("truncated")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        },
        "shell_error" => Note::ShellError {
            command: text("command")?,
            message: text("message").unwrap_or_default(),
        },
        _ => return None,
    })
}

/// Which children an abort reaches: `Session` only the named session; `Tree` it and its children.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Session,
    Tree,
}

/// The answer to a permission request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    Once,
    Always,
    Reject,
}

/// A control command from the protocol (params of a [`METHOD`] line on the bridge's stdin).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Message a running child session; it takes the text at its next step.
    Steer { session: String, text: String },
    /// `POST /session/{session}/abort?scope=…`.
    Abort { session: String, scope: Scope },
    /// `POST /permission/{id}/reply`.
    ReplyPermission { id: String, reply: Reply },
    /// `POST /question/{id}/reply`.
    ReplyQuestion {
        id: String,
        answers: Vec<Vec<String>>,
    },
    /// `POST /question/{id}/reject`.
    RejectQuestion { id: String },
    /// Report the spend of every stored assistant message of `session` and of the sessions under
    /// it, as `history_tokens` notes. A loaded conversation's earlier
    /// spend is known only from its stored messages (ACP replays no usage).
    SeedSpend { session: String },
    /// `POST /session/{session}/shell`.
    RunShell {
        session: String,
        agent: String,
        model: Option<String>,
        command: String,
    },
}

impl Command {
    /// The params of this command's control line: the inverse of [`parse_control`].
    pub fn to_params(&self) -> Value {
        let scope = |s: &Scope| match s {
            Scope::Session => "session",
            Scope::Tree => "tree",
        };
        match self {
            Command::Steer { session, text } => {
                json!({"command": "steer", "session": session, "text": text})
            }
            Command::Abort { session, scope: s } => {
                json!({"command": "abort", "session": session, "scope": scope(s)})
            }
            Command::ReplyPermission { id, reply } => {
                let reply = match reply {
                    Reply::Once => "once",
                    Reply::Always => "always",
                    Reply::Reject => "reject",
                };
                json!({"command": "reply_permission", "id": id, "reply": reply})
            }
            Command::ReplyQuestion { id, answers } => {
                json!({"command": "reply_question", "id": id, "answers": answers})
            }
            Command::RejectQuestion { id } => {
                json!({"command": "reject_question", "id": id})
            }
            Command::SeedSpend { session } => {
                json!({"command": "seed_spend", "session": session})
            }
            Command::RunShell {
                session,
                agent,
                model,
                command,
            } => {
                let mut params = json!({
                    "command": "run_shell",
                    "session": session,
                    "agent": agent,
                    "shell": command,
                });
                if let Some(m) = model {
                    params["model"] = json!(m);
                }
                params
            }
        }
    }

    /// The name reported in `command_result` and `command_failed`.
    pub fn name(&self) -> &'static str {
        match self {
            Command::Steer { .. } => "steer",
            Command::Abort { .. } => "abort",
            Command::ReplyPermission { .. } => "reply_permission",
            Command::ReplyQuestion { .. } => "reply_question",
            Command::RejectQuestion { .. } => "reject_question",
            Command::RunShell { .. } => "run_shell",
            Command::SeedSpend { .. } => "seed_spend",
        }
    }
}

/// One HTTP exchange a command performs.
#[derive(Debug, Clone, PartialEq)]
pub struct Exchange {
    pub method: &'static str,
    pub path: String,
    pub body: Option<Value>,
}

/// The HTTP call for a command. Ids that are not plain identifiers, and empty steer text, are
/// refused before anything is sent. `SeedSpend` walks a session tree (see [`seed_spend`]), so it
/// has no single exchange and is refused here.
pub fn exchange_for(cmd: &Command) -> Result<Exchange, String> {
    match cmd {
        Command::Steer { session, text } => {
            check_id(session)?;
            if text.trim().is_empty() {
                return Err("steer text is empty".into());
            }
            // The part's metadata marks it as a steer, as Kilo's own UI does.
            Ok(Exchange {
                method: "POST",
                path: format!("/session/{session}/prompt_async"),
                body: Some(json!({"parts": [{
                    "type": "text",
                    "text": text,
                    "metadata": {"kind": "subagent_steer"},
                }]})),
            })
        }
        Command::Abort { session, scope } => {
            check_id(session)?;
            let scope = match scope {
                Scope::Session => "session",
                Scope::Tree => "tree",
            };
            Ok(Exchange {
                method: "POST",
                path: format!("/session/{session}/abort?scope={scope}"),
                body: None,
            })
        }
        Command::ReplyPermission { id, reply } => {
            check_id(id)?;
            let reply = match reply {
                Reply::Once => "once",
                Reply::Always => "always",
                Reply::Reject => "reject",
            };
            Ok(Exchange {
                method: "POST",
                path: format!("/permission/{id}/reply"),
                body: Some(json!({"reply": reply})),
            })
        }
        Command::ReplyQuestion { id, answers } => {
            check_id(id)?;
            Ok(Exchange {
                method: "POST",
                path: format!("/question/{id}/reply"),
                body: Some(json!({"answers": answers})),
            })
        }
        Command::RejectQuestion { id } => {
            check_id(id)?;
            Ok(Exchange {
                method: "POST",
                path: format!("/question/{id}/reject"),
                body: None,
            })
        }
        Command::SeedSpend { .. } => Err("seed_spend is not one exchange".into()),
        Command::RunShell {
            session,
            agent,
            model,
            command,
        } => {
            check_id(session)?;
            if command.trim().is_empty() {
                return Err("shell command is empty".into());
            }
            if agent.trim().is_empty() {
                return Err("shell agent is empty".into());
            }
            let mut body = json!({"agent": agent, "command": command});
            // Kilo's ShellInput takes `model` as {providerID, modelID}; the control line carries
            // "provider/model". An id without a provider part cannot be expressed, so it is
            // omitted and Kilo applies its own default rather than receiving a malformed model.
            if let Some(model_ref) = model.as_deref().and_then(kilo_model_ref) {
                body["model"] = model_ref;
            }
            Ok(Exchange {
                method: "POST",
                path: format!("/session/{session}/shell"),
                body: Some(body),
            })
        }
    }
}

/// Split a "provider/model" id into Kilo's `ModelRef` shape. The provider is the part before the
/// first `/`; model ids may themselves contain slashes. Returns `None` if either part is missing.
fn kilo_model_ref(id: &str) -> Option<Value> {
    let (provider, model) = id.split_once('/')?;
    if provider.trim().is_empty() || model.trim().is_empty() {
        return None;
    }
    Some(json!({"providerID": provider, "modelID": model}))
}

fn check_id(id: &str) -> Result<(), String> {
    if is_path_id(id) {
        Ok(())
    } else {
        Err("id is not a plain identifier".into())
    }
}

/// The control line that carries `cmd` to the bridge (written to the CLI's stdin).
pub fn control_line(cmd: &Command) -> wasit_core::OutLine {
    rpc_notification(METHOD, Some(cmd.to_params()))
}

/// Parse a stdin line: `None` when it is not a control line (it goes to `kilo acp` unchanged),
/// `Some(Err)` when it is one but malformed. The error text is fixed, never the input.
pub fn parse_control(line: &str) -> Option<Result<Command, String>> {
    if !line.contains(METHOD) {
        return None;
    }
    let v: Value = serde_json::from_str(line).ok()?;
    if v.get("method").and_then(Value::as_str) != Some(METHOD) {
        return None;
    }
    let params = v.get("params").cloned().unwrap_or(Value::Null);
    Some(command_from_params(&params).ok_or_else(|| "invalid control command".into()))
}

/// `{"command": "steer" | "abort" | "reply_permission", …fields}`. Field values are never
/// echoed into errors.
fn command_from_params(p: &Value) -> Option<Command> {
    let field = |k: &str| p.get(k).and_then(Value::as_str).map(str::to_string);
    match p.get("command")?.as_str()? {
        "steer" => Some(Command::Steer {
            session: field("session")?,
            text: field("text")?,
        }),
        "abort" => Some(Command::Abort {
            session: field("session")?,
            scope: match field("scope")?.as_str() {
                "session" => Scope::Session,
                "tree" => Scope::Tree,
                _ => return None,
            },
        }),
        "reply_permission" => Some(Command::ReplyPermission {
            id: field("id")?,
            reply: match field("reply")?.as_str() {
                "once" => Reply::Once,
                "always" => Reply::Always,
                "reject" => Reply::Reject,
                _ => return None,
            },
        }),
        "reply_question" => Some(Command::ReplyQuestion {
            id: field("id")?,
            answers: p
                .get("answers")?
                .as_array()?
                .iter()
                .map(|a| {
                    a.as_array()
                        .map(|inner| {
                            inner
                                .iter()
                                .filter_map(|s| s.as_str().map(str::to_string))
                                .collect()
                        })
                        .unwrap_or_default()
                })
                .collect(),
        }),
        "reject_question" => Some(Command::RejectQuestion { id: field("id")? }),
        "seed_spend" => Some(Command::SeedSpend {
            session: field("session")?,
        }),
        "run_shell" => Some(Command::RunShell {
            session: field("session")?,
            agent: field("agent")?,
            model: field("model"),
            command: field("shell")?,
        }),
        _ => None,
    }
}

/// Run a command: its HTTP exchange, reported as `command_result` (2xx) or `command_failed`.
pub fn execute<W: Write>(ep: &Endpoint, cmd: &Command, out: &Out<W>) {
    if let Command::SeedSpend { session } = cmd {
        return seed_spend(ep, session, out);
    }
    let name = cmd.name();
    let exchange = match exchange_for(cmd) {
        Ok(x) => x,
        Err(_) => {
            if matches!(cmd, Command::RunShell { .. }) {
                out.notify(&json!({"kind": "shell_error", "command": name, "message": "invalid"}));
            } else {
                out.notify(
                    &json!({"kind": "command_failed", "command": name, "reason": "invalid"}),
                );
            }
            return;
        }
    };
    match http::request(
        ep,
        exchange.method,
        &exchange.path,
        exchange.body.as_ref(),
        COMMAND_TIMEOUT,
    ) {
        Ok(r) if r.is_success() => {
            if let Command::RunShell { command, .. } = cmd {
                let parsed = r.json().unwrap_or(Value::Null);
                let (output, truncated) = cap_output(extract_output(&parsed));
                out.notify(&json!({
                    "kind": "shell",
                    "command": command,
                    // Kilo's shell endpoint never reports an exit code (see
                    // reference/kilo/shell_exit.json), so the exit is unknown here, not zero.
                    "exit": null,
                    "output": output,
                    "truncated": truncated,
                }));
            } else {
                out.notify(&json!({
                    "kind": "command_result", "command": name, "status": r.status,
                }));
            }
        }
        Ok(r) => {
            if matches!(cmd, Command::RunShell { .. }) {
                out.notify(&json!({
                    "kind": "shell_error",
                    "command": name,
                    "message": format!("http {status}", status = r.status),
                }));
            } else {
                out.notify(&json!({
                    "kind": "command_failed", "command": name, "reason": "http", "status": r.status,
                }));
            }
        }
        Err(_) => {
            if matches!(cmd, Command::RunShell { .. }) {
                out.notify(&json!({"kind": "shell_error", "command": name, "message": "io"}));
            } else {
                out.notify(&json!({"kind": "command_failed", "command": name, "reason": "io"}));
            }
        }
    }
}

/// The most sessions [`seed_spend`] visits: a bound on a malformed or cyclic tree.
const SEED_SESSIONS_MAX: usize = 1000;

/// Report the stored spend of `root` and every session under it (`GET /session/{id}/message`,
/// `GET /session/{id}/children`), one `history_tokens` note per assistant message, or
/// `command_failed` when the root's messages could not be read. Children
/// that cannot be read are skipped: their spend stays unknown rather than failing the owner's.
fn seed_spend<W: Write>(ep: &Endpoint, root: &str, out: &Out<W>) {
    let failed = |reason: &str| {
        out.notify(&json!({"kind": "command_failed", "command": "seed_spend", "reason": reason}));
    };
    if !is_path_id(root) {
        return failed("invalid");
    }
    let get = |path: String| -> Option<Value> {
        http::request(ep, "GET", &path, None, COMMAND_TIMEOUT)
            .ok()
            .filter(|r| r.is_success())
            .and_then(|r| r.json())
    };
    let mut queue = std::collections::VecDeque::from([root.to_string()]);
    let mut seen = std::collections::HashSet::new();
    while let Some(id) = queue.pop_front() {
        if seen.len() >= SEED_SESSIONS_MAX || !is_path_id(&id) || !seen.insert(id.clone()) {
            continue;
        }
        match get(format!("/session/{id}/message")) {
            Some(Value::Array(messages)) => {
                for m in &messages {
                    if let Some(note) = m
                        .get("info")
                        .and_then(|info| spend_note("history_tokens", info, Some(id.clone())))
                    {
                        out.notify(&note);
                    }
                }
            }
            _ if id == root => return failed("http"),
            _ => continue,
        }
        if let Some(Value::Array(children)) = get(format!("/session/{id}/children")) {
            queue.extend(children.iter().filter_map(|c| str_of(c, "id")));
        }
    }
}

const SHELL_OUTPUT_MAX: usize = 1024 * 1024;

fn cap_output(mut output: String) -> (String, bool) {
    if output.len() <= SHELL_OUTPUT_MAX {
        return (output, false);
    }
    let cut = (0..=SHELL_OUTPUT_MAX)
        .rev()
        .find(|&i| output.is_char_boundary(i))
        .unwrap_or(SHELL_OUTPUT_MAX);
    output.truncate(cut);
    (output, true)
}

fn extract_output(v: &Value) -> String {
    if let Some(s) = v.get("output").and_then(Value::as_str) {
        return s.to_string();
    }
    if let Some(parts) = v.get("parts").and_then(Value::as_array) {
        for p in parts {
            if let Some(state) = p.get("state") {
                if let Some(o) = state.get("output").and_then(Value::as_str) {
                    return o.to_string();
                }
                if let Some(meta) = state.get("metadata") {
                    if let Some(o) = meta.get("output").and_then(Value::as_str) {
                        return o.to_string();
                    }
                }
            }
        }
    }
    String::new()
}

/// Read the server's event stream until it ends, reporting every mapped event. Background jobs
/// are fetched for the parent whose child changed. A stream that ends or fails ends the loop with
/// `state_lost`, unless `closing` is set: it is set once the protocol has closed the bridge's
/// stdin, and the CLI's server going away after that is the normal shutdown. Nothing reconnects.
pub fn run_events<W: Write + Send>(ep: &Endpoint, out: &Out<W>, closing: &AtomicBool) {
    let lost = |reason: &str| {
        if !closing.load(Ordering::SeqCst) {
            out.notify(&state_lost(reason));
        }
    };
    let mut stream = match http::open_events(ep, "/global/event") {
        Ok(s) => s,
        Err(_) => return lost("connect"),
    };
    let mut tracker = Tracker::default();
    loop {
        match stream.next_data() {
            Ok(Some(data)) => {
                // Each SSE data is the envelope `{directory, project, payload}`.
                let Some(payload) = serde_json::from_str::<Value>(&data)
                    .ok()
                    .and_then(|v| v.get("payload").cloned())
                else {
                    continue;
                };
                let mapped = tracker.on_event(&payload);
                for note in &mapped.notes {
                    out.notify(note);
                }
                if let Some(parent) = mapped.refresh_jobs_of {
                    refresh_jobs(ep, &parent, out);
                }
            }
            Ok(None) => return lost("stream_closed"),
            Err(_) => return lost("stream_error"),
        }
    }
}

fn refresh_jobs<W: Write>(ep: &Endpoint, parent: &str, out: &Out<W>) {
    let failed = json!({"kind": "background_jobs_failed", "session": parent});
    if !is_path_id(parent) {
        return out.notify(&failed);
    }
    let path = format!("/kilocode/background-jobs?sessionID={parent}");
    match http::request(ep, "GET", &path, None, COMMAND_TIMEOUT) {
        Ok(r) if r.is_success() => match r.json().and_then(|b| jobs_note(parent, &b)) {
            Some(note) => out.notify(&note),
            None => out.notify(&failed),
        },
        _ => out.notify(&failed),
    }
}

/// The bridge process: `kilo_argv` is `[kilo, "acp", …]`. Returns the CLI's exit code.
pub fn run_bridge(kilo_argv: &[String]) -> io::Result<i32> {
    let (program, args) = kilo_argv
        .split_first()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no CLI command given"))?;
    let port = free_port()?;
    let password = random_password()?;
    let mut child = wasit_process::std_command(program)
        .args(args)
        .args(["--port", &port.to_string(), "--hostname", "127.0.0.1"])
        .env("KILO_SERVER_USERNAME", USERNAME)
        .env("KILO_SERVER_PASSWORD", &password)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let mut kilo_in = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("no stdin pipe to the CLI"))?;
    let kilo_out = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("no stdout pipe from the CLI"))?;

    let out = Arc::new(Out::new(io::stdout()));
    let ep = Endpoint {
        port,
        basic: Some((USERNAME.to_string(), password)),
    };
    let (cmd_tx, cmd_rx) = mpsc::channel::<Command>();
    // Both the event stream and the command worker wait for the CLI's first response, when its
    // HTTP server is known to be listening. A CLI that exits first closes these channels.
    let (events_ready_tx, events_ready_rx) = mpsc::channel::<()>();
    let (cmds_ready_tx, cmds_ready_rx) = mpsc::channel::<()>();
    // Set once the protocol closes stdin: from then on the CLI's exit is not a loss.
    let closing = Arc::new(AtomicBool::new(false));

    {
        let (ep, out, closing) = (ep.clone(), out.clone(), closing.clone());
        // Ends without events when the CLI never answered.
        thread::spawn(move || {
            if events_ready_rx.recv().is_ok() {
                run_events(&ep, &*out, &closing);
            }
        });
    }
    {
        let (ep, out) = (ep.clone(), out.clone());
        thread::spawn(move || {
            let running = cmds_ready_rx.recv().is_ok();
            for cmd in cmd_rx {
                if running {
                    execute(&ep, &cmd, &*out);
                } else {
                    out.notify(&json!({
                        "kind": "command_failed", "command": cmd.name(), "reason": "not_running",
                    }));
                }
            }
        });
    }
    let pump = {
        let out = out.clone();
        thread::spawn(move || forward_stdout(kilo_out, &*out, vec![events_ready_tx, cmds_ready_tx]))
    };
    {
        let (out, closing) = (out.clone(), closing.clone());
        // Not joined: it blocks on the bridge's own stdin until the shim closes it.
        thread::spawn(move || {
            forward_stdin(io::stdin().lock(), &mut kilo_in, &cmd_tx, &*out);
            // Before `kilo_in` drops, so the CLI can only exit after this is visible.
            closing.store(true, Ordering::SeqCst);
        });
    }
    let status = child.wait()?;
    let _ = pump.join();
    Ok(status.code().unwrap_or(1))
}

/// Copy the CLI's stdout to the bridge's, line by line. The first JSON-RPC response releases
/// `ready` (one signal per waiter).
fn forward_stdout<W: Write>(
    kilo_out: std::process::ChildStdout,
    out: &Out<W>,
    ready: Vec<mpsc::Sender<()>>,
) {
    let mut reader = BufReader::new(kilo_out);
    let mut ready = Some(ready);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        if ready.is_some() && is_response(&line) {
            for tx in ready.take().unwrap_or_default() {
                let _ = tx.send(());
            }
        }
        out.raw(&line);
    }
}

fn is_response(line: &str) -> bool {
    serde_json::from_str::<Value>(line).is_ok_and(|v| {
        v.get("id").is_some()
            && v.get("method").is_none()
            && (v.get("result").is_some() || v.get("error").is_some())
    })
}

/// Copy the protocol's stdin to the CLI's, except control lines, which go to `cmds`.
fn forward_stdin<R: BufRead, W: Write, C: Write>(
    input: R,
    kilo_in: &mut C,
    cmds: &mpsc::Sender<Command>,
    out: &Out<W>,
) {
    for line in input.lines() {
        let Ok(line) = line else { break };
        match parse_control(&line) {
            Some(Ok(cmd)) => {
                let _ = cmds.send(cmd);
            }
            Some(Err(detail)) => out.notify(&json!({
                "kind": "command_failed", "command": "unknown", "reason": "invalid",
                "detail": detail,
            })),
            None => {
                if writeln!(kilo_in, "{line}")
                    .and_then(|()| kilo_in.flush())
                    .is_err()
                {
                    break;
                }
            }
        }
    }
}

fn free_port() -> io::Result<u16> {
    Ok(std::net::TcpListener::bind(("127.0.0.1", 0))?
        .local_addr()?
        .port())
}

/// 24 random bytes as hex, from the OS random source (`getrandom`: the same call on every
/// platform, including Windows).
fn random_password() -> io::Result<String> {
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes).map_err(|e| io::Error::other(format!("random source: {e}")))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// The subagents' state machine the protocol runs on the bridge's notifications.
pub(crate) mod track;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod replay_tests;
