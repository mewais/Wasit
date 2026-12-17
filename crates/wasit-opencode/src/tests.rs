use super::*;
use serde_json::json;
use std::collections::HashMap;
use wasit_core::{
    AgentEvent, Command, ContentPart, DriverError, Encoded, EndReason, GateDecision, GateRequest,
    InputDropReason, InputId, LocalShellOrigin, McpServerConfig, McpTransport, QuestionAnswer,
    ResumeMode, RunShellMode, SkillRef, Step, ToolKind, Usage,
};

// API requirements these tests assume:
// - TurnCompleted.per_model is populated cumulatively from bridge token notes for both the owner
//   and its subagents, keyed by model id as "provider/model".

fn w(step: &Step) -> Vec<Value> {
    step.write
        .iter()
        .map(|l| serde_json::from_str(&l.0).unwrap())
        .collect()
}

fn sent(r: Result<Encoded, DriverError>) -> Step {
    match r.expect("encode ok") {
        Encoded::Sent(s) => s,
        Encoded::Queued => panic!("queued"),
    }
}

const SESSION_NEW: &str = r#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"ses_1","configOptions":[{"id":"model","currentValue":"opencode/big-pickle","options":[{"value":"opencode/big-pickle","name":"Big Pickle"},{"value":"opencode/free","name":"Free"}]},{"id":"mode","currentValue":"build","options":[{"value":"build","name":"build"},{"value":"plan","name":"plan","description":"read only"}]}]}}"#;

fn ready() -> AcpProtocol {
    let mut p = AcpProtocol::new("wasit-opencode");
    p.start(&SpawnSpec::default());
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"list":{}}}}}"#);
    p.on_line(SESSION_NEW);
    p
}

fn ready_with_bridge() -> AcpProtocol {
    let mut p = AcpProtocol::with_bridge("wasit-kilo");
    p.start(&SpawnSpec::default());
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"list":{}}}}}"#);
    p.on_line(SESSION_NEW);
    p
}

#[test]
fn handshake_applies_launch_model_and_mode_then_first_prompt() {
    let mut p = AcpProtocol::new("wasit-kilo");
    let (spec, first) = SpawnSpec {
        cwd: Some("/c".into()),
        model: Some("opencode/free".into()),
        mode: "plan".into(),
        first_prompt: Some("hi".into()),
        ..SpawnSpec::default()
    }
    .split_first_prompt();
    let step = p.start(&spec);
    // The first prompt is the first input, encoded right after start.
    assert_eq!(
        p.encode(InputId(1), first.unwrap()).unwrap(),
        Encoded::Queued
    );
    assert_eq!(
        w(&step)[0],
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"wasit-kilo","version":env!("CARGO_PKG_VERSION")}}})
    );
    let step = p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}"#);
    assert_eq!(
        w(&step)[0],
        json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/c","mcpServers":[]}})
    );
    let step = p.on_line(SESSION_NEW);
    match &step.events[0] {
        AgentEvent::SessionInit {
            native_session_id,
            model,
            available_modes,
            current_mode,
            ..
        } => {
            assert_eq!(native_session_id.as_deref(), Some("ses_1"));
            assert_eq!(model.as_deref(), Some("opencode/big-pickle"));
            assert_eq!(available_modes.len(), 2);
            assert_eq!(available_modes[1].description, "read only");
            assert_eq!(current_mode, "build");
        }
        e => panic!("{e:?}"),
    }
    assert!(
        matches!(&step.events[1], AgentEvent::ModelsUpdated { models, current: Some(c) } if models.len() == 2 && c == "opencode/big-pickle")
    );
    let lines = w(&step);
    assert_eq!(
        lines[0]["params"],
        json!({"sessionId":"ses_1","configId":"model","value":"opencode/free"})
    );
    assert_eq!(
        lines[1]["params"],
        json!({"sessionId":"ses_1","configId":"mode","value":"plan"})
    );
    assert_eq!(lines[2]["method"], "session/prompt");
    assert_eq!(
        step.events[step.events.len() - 2..],
        [
            AgentEvent::InputSent { input: InputId(1) },
            AgentEvent::turn_started(None, Some(InputId(1)))
        ]
    );
}

#[test]
fn resume_loads_and_turns_the_history_replay_into_history_events() {
    let mut p = AcpProtocol::new("x");
    p.start(&SpawnSpec {
        resume: ResumeMode::Resume("ses_old".into()),
        ..SpawnSpec::default()
    });
    let step = p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#);
    assert_eq!(w(&step)[0]["method"], "session/load");
    assert_eq!(w(&step)[0]["params"]["sessionId"], "ses_old");
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"old"}}}}"#).events;
    // What `session/load` replays is the conversation's earlier history, not live activity.
    assert_eq!(
        ev,
        vec![AgentEvent::AssistantDelta {
            text: "old".into(),
            message_id: None
        }
        .earlier(None)]
    );
    let ev = p
        .on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"configOptions":[]}}"#)
        .events;
    assert!(
        matches!(&ev[0], AgentEvent::SessionInit { native_session_id: Some(id), .. } if id == "ses_old")
    );
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"new"}}}}"#).events;
    assert_eq!(ev.len(), 1);
}

const LOAD_GONE: &str = "Kilo could not load this conversation — it may no longer exist on this machine (for example its data folder was cleaned); start a new session in this folder.";

/// The reason a refused `session/load` (or `session/new`) reports, from the one error reply.
fn open_refusal(id: u64, error: &str) -> String {
    let mut p = loading(SpawnSpec::default());
    let step = p.on_line(&format!(r#"{{"jsonrpc":"2.0","id":{id},"error":{error}}}"#));
    match step.events.as_slice() {
        [AgentEvent::CommandRejected { command, message }] => {
            assert_eq!(command, "session/open");
            message.clone()
        }
        other => panic!("expected one open refusal, got {other:?}"),
    }
}

/// Kilo refuses `session/load` of a conversation whose data is gone with a bare internal error
/// naming the `session` service: the reason says the conversation is gone and what to do.
#[test]
fn refused_session_load_with_session_service_says_the_conversation_is_gone() {
    let error = r#"{"code":-32603,"message":"Internal error: OpenCode service failure","data":{"service":"session"}}"#;
    assert_eq!(open_refusal(2, error), LOAD_GONE);
}

/// The same code without the `session` service detail keeps the agent's own message.
#[test]
fn refused_session_load_without_service_data_is_unchanged() {
    let error = r#"{"code":-32603,"message":"Internal error: OpenCode service failure"}"#;
    assert_eq!(
        open_refusal(2, error),
        "Internal error: OpenCode service failure"
    );
}

/// Another code, even naming the `session` service, is not the missing-conversation case.
#[test]
fn refused_session_load_with_another_code_is_unchanged() {
    let error = r#"{"code":-32602,"message":"Invalid params","data":{"service":"session"}}"#;
    assert_eq!(open_refusal(2, error), "Invalid params");
}

/// A refused `session/new` is not a load: the missing-conversation reason never applies.
#[test]
fn refused_session_new_with_session_service_is_unchanged() {
    let error = r#"{"code":-32603,"message":"Internal error: OpenCode service failure","data":{"service":"session"}}"#;
    let mut p = AcpProtocol::new("x");
    p.start(&SpawnSpec::default());
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#);
    let step = p.on_line(&format!(r#"{{"jsonrpc":"2.0","id":2,"error":{error}}}"#));
    assert!(matches!(
        step.events.as_slice(),
        [AgentEvent::CommandRejected { message, .. }] if message == "Internal error: OpenCode service failure"
    ));
}

#[test]
fn continue_lists_then_loads_latest() {
    let mut p = AcpProtocol::new("x");
    p.start(&SpawnSpec {
        cwd: Some("/c".into()),
        resume: ResumeMode::Continue,
        ..SpawnSpec::default()
    });
    let step = p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{"agentCapabilities":{"sessionCapabilities":{"list":{}}}}}"#);
    assert_eq!(w(&step)[0]["method"], "session/list");
    let step = p.on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"sessions":[{"sessionId":"a","updatedAt":"2026-01-01"},{"sessionId":"b","updatedAt":"2026-02-01"}]}}"#);
    assert_eq!(w(&step)[0]["params"]["sessionId"], "b");
}

#[test]
fn prompt_turn_usage_and_queueing() {
    let mut p = ready();
    let step = sent(p.encode(InputId(101), Command::prompt("a")));
    assert_eq!(w(&step)[0]["params"]["prompt"][0]["text"], "a");
    assert_eq!(
        p.encode(InputId(102), Command::prompt("b")).unwrap(),
        Encoded::Queued
    );
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"Hi"}}}}"#).events;
    assert_eq!(
        ev,
        vec![AgentEvent::AssistantDelta {
            text: "Hi".into(),
            message_id: Some("m".into())
        }]
    );
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.25,"currency":"USD"}}}}"#).events;
    assert!(
        matches!(&ev[0], AgentEvent::UsageUpdate { usage, context_pct: Some(p) } if usage.cost_usd == 0.25 && (*p - 25.0).abs() < 1e-3)
    );
    let step = p.on_line(r#"{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn","usage":{"inputTokens":136,"outputTokens":10,"cachedReadTokens":11136}}}"#);
    // (The updates above carry no session id, so they are not known to be ours: the result is
    // what acknowledges the prompt, ahead of the turn's end.)
    assert!(matches!(
        &step.events[0],
        AgentEvent::InputAcknowledged { .. }
    ));
    assert!(
        matches!(&step.events[1], AgentEvent::TurnCompleted { end_reason: None, usage, .. } if usage.input_tokens == 136 && usage.cache_read_tokens == 11136)
    );
    // The held prompt goes out now.
    assert_eq!(w(&step)[0]["params"]["prompt"][0]["text"], "b");
}

#[test]
fn per_model_usage_is_cumulative_and_deduplicated_per_message() {
    let mut p = ready_with_bridge();
    let step = sent(p.encode(InputId(1010), Command::prompt("go")));
    let id = prompt_id(&step);

    p.on_line(&kilo_tokens(
        "ses_1",
        "msg_owner",
        "fake/model-a",
        100,
        10,
        0.5,
    ));
    // Repeats of the same message replace the prior totals.
    p.on_line(&kilo_tokens(
        "ses_1",
        "msg_owner",
        "fake/model-a",
        150,
        20,
        0.75,
    ));

    let ev = p.on_line(&prompt_result(id)).events;
    let map = per_model(&ev);
    let a = map.get("fake/model-a").expect("owner model recorded");
    assert_eq!(a.input_tokens, 150);
    assert_eq!(a.output_tokens, 20);
    assert_eq!(a.cost_usd, 0.75);
    assert!(!a.estimated);

    let step = sent(p.encode(InputId(1011), Command::prompt("next")));
    let id = prompt_id(&step);
    p.on_line(&kilo_tokens(
        "ses_1",
        "msg_owner_2",
        "fake/model-b",
        10,
        5,
        0.2,
    ));
    let ev = p.on_line(&prompt_result(id)).events;
    let map = per_model(&ev);
    let a = map.get("fake/model-a").expect("model a carried forward");
    assert_eq!(a.input_tokens, 150);
    assert_eq!(a.output_tokens, 20);
    assert_eq!(a.cost_usd, 0.75);
    let b = map.get("fake/model-b").expect("second model added");
    assert_eq!(b.input_tokens, 10);
    assert_eq!(b.output_tokens, 5);
    assert_eq!(b.cost_usd, 0.2);
}

/// The session's cumulative usage counts its subagents' spend, as its per-model map does, so the
/// total equals the sum of the per-model rows.
#[test]
fn subagent_usage_is_in_the_total_and_per_model() {
    let mut p = ready_with_bridge();
    let step = p.on_line(
        r#"{"jsonrpc":"2.0","method":"_wasit/kilo","params":{"kind":"session.created","session":"ses_child","parent":"ses_1"}}"#,
    );
    let load_id = w(&step)[0]["id"].as_u64().unwrap();
    p.on_line(&format!(
        r#"{{"jsonrpc":"2.0","id":{load_id},"result":{{}}}}"#
    ));

    let step = sent(p.encode(InputId(1012), Command::prompt("child")));
    let id = prompt_id(&step);
    p.on_line(&kilo_tokens(
        "ses_child",
        "msg_child",
        "fake/sub-model",
        50,
        5,
        1.0,
    ));
    let ev = p.on_line(&prompt_result(id)).events;
    let usage = turn_usage(&ev);
    assert_eq!(usage.input_tokens, 50);
    assert_eq!(usage.output_tokens, 5);
    assert_eq!(usage.cost_usd, 1.0);
    let map = per_model(&ev);
    let child = map
        .get("fake/sub-model")
        .expect("child model reported in per_model");
    assert_eq!(child.input_tokens, 50);
    assert_eq!(child.output_tokens, 5);
    assert_eq!(child.cost_usd, 1.0);
}

#[test]
fn per_model_map_survives_cancelled_turn() {
    let mut p = ready_with_bridge();
    let step = sent(p.encode(InputId(1013), Command::prompt("go")));
    let id = prompt_id(&step);
    p.on_line(&kilo_tokens(
        "ses_1",
        "msg_cancelled",
        "fake/model-c",
        12,
        3,
        0.33,
    ));
    let ev = p
        .on_line(&format!(
            r#"{{"jsonrpc":"2.0","id":{id},"result":{{"stopReason":"cancelled"}}}}"#
        ))
        .events;
    let map = per_model(&ev);
    let entry = map
        .get("fake/model-c")
        .expect("per_model carried on cancel");
    assert_eq!(entry.input_tokens, 12);
    assert_eq!(entry.output_tokens, 3);
    assert_eq!(entry.cost_usd, 0.33);
}

#[test]
fn per_model_map_survives_error_turn() {
    let mut p = ready_with_bridge();
    let step = sent(p.encode(InputId(1014), Command::prompt("boom")));
    let id = prompt_id(&step);
    p.on_line(&kilo_tokens(
        "ses_1",
        "msg_error",
        "fake/model-d",
        20,
        4,
        0.4,
    ));
    let ev = p
        .on_line(&format!(
            r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32603,"message":"fail"}}}}"#
        ))
        .events;
    let map = per_model(&ev);
    let entry = map.get("fake/model-d").expect("per_model carried on error");
    assert_eq!(entry.input_tokens, 20);
    assert_eq!(entry.output_tokens, 4);
    assert_eq!(entry.cost_usd, 0.4);
}

#[test]
fn permission_gate_options_and_answers() {
    let mut p = ready();
    p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"c1","title":"bash","kind":"execute","status":"pending","rawInput":{}}}}"#);
    let gate = r#"{"jsonrpc":"2.0","id":0,"method":"session/request_permission","params":{"sessionId":"ses_1","toolCall":{"toolCallId":"c1","title":"touch a","kind":"execute","rawInput":{"command":"touch a"}},"options":[{"optionId":"once","kind":"allow_once","name":"Allow once"},{"optionId":"always","kind":"allow_always","name":"Always allow"},{"optionId":"reject","kind":"reject_once","name":"Reject"}]}}"#;
    let ev = p.on_line(gate).events;
    match &ev[0] {
        AgentEvent::GateRequested {
            gate:
                GateRequest::Permission {
                    request_id,
                    tool_name,
                    command,
                    choices,
                    raw_input,
                    ..
                },
        } => {
            assert_eq!(request_id, "c1");
            assert_eq!(tool_name, "bash");
            assert_eq!(command, "touch a");
            assert_eq!(choices.len(), 3);
            assert_eq!(choices[0].id, "once");
            assert_eq!(choices[0].label, "Allow once");
            assert!(!choices[0].neutral_label);
            assert_eq!(choices[1].kind, wasit_core::GateChoiceKind::AllowAlways);
            assert_eq!(choices[2].kind, wasit_core::GateChoiceKind::RejectOnce);
            assert_eq!(raw_input["command"], "touch a");
        }
        e => panic!("{e:?}"),
    }
    let step = sent(p.encode(
        InputId(103),
        Command::AnswerGate {
            request_id: "c1".into(),
            decision: GateDecision::choose("once"),
        },
    ));
    assert_eq!(
        w(&step)[0],
        json!({"jsonrpc":"2.0","id":0,"result":{"outcome":{"outcome":"selected","optionId":"once"}}})
    );
    for id in ["reject", "always"] {
        p.on_line(gate);
        let step = sent(p.encode(
            InputId(104),
            Command::AnswerGate {
                request_id: "c1".into(),
                decision: GateDecision::choose(id),
            },
        ));
        assert_eq!(w(&step)[0]["result"]["outcome"]["optionId"], id);
    }
    // An id the agent did not offer is refused and the gate stays pending.
    p.on_line(gate);
    assert!(matches!(
        p.encode(
            InputId(105),
            Command::AnswerGate {
                request_id: "c1".into(),
                decision: GateDecision::choose("nope"),
            }
        ),
        Err(DriverError::Invalid { .. })
    ));
    let step = sent(p.encode(
        InputId(106),
        Command::AnswerGate {
            request_id: "c1".into(),
            decision: GateDecision::choose("once"),
        },
    ));
    assert_eq!(w(&step)[0]["result"]["outcome"]["optionId"], "once");
    // ACP has no question requests.
    p.on_line(gate);
    assert!(matches!(
        p.encode(
            InputId(107),
            Command::AnswerQuestion {
                request_id: "c1".into(),
                answer: QuestionAnswer::default()
            }
        ),
        Err(DriverError::Invalid { .. })
    ));
}

#[test]
fn interrupt_cancels_gates_then_sends_cancel_notification() {
    let mut p = ready();
    sent(p.encode(InputId(108), Command::prompt("a")));
    p.on_line(r#"{"jsonrpc":"2.0","id":7,"method":"session/request_permission","params":{"toolCall":{"toolCallId":"c2"},"options":[]}}"#);
    let step = sent(p.encode(InputId(109), Command::Interrupt));
    let lines = w(&step);
    assert_eq!(
        lines[0],
        json!({"jsonrpc":"2.0","id":7,"result":{"outcome":{"outcome":"cancelled"}}})
    );
    assert_eq!(
        lines[1],
        json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"ses_1"}})
    );
    assert_eq!(
        step.events,
        vec![AgentEvent::GateResolved {
            request_id: "c2".into(),
            reason: None,
        }]
    );
    let ev = p
        .on_line(r#"{"jsonrpc":"2.0","id":3,"result":{"stopReason":"cancelled"}}"#)
        .events;
    // The result acknowledges the prompt (nothing else did), then the turn ends.
    assert!(matches!(&ev[0], AgentEvent::InputAcknowledged { .. }));
    assert!(matches!(
        &ev[1],
        AgentEvent::TurnCompleted {
            end_reason: Some(EndReason::Cancelled),
            was_interrupted: true,
            ..
        }
    ));
}

#[test]
fn opencode_flavor_keeps_question_tool_disabled() {
    let opencode = crate::opencode().capabilities();
    let kilo = crate::kilo().capabilities();
    assert!(!opencode.questions);
    assert!(kilo.questions);
}

#[test]
fn config_updates_tools_subagents_and_slash() {
    let mut p = ready();
    let step = sent(p.encode(
        InputId(110),
        Command::SetMode {
            mode: "plan".into(),
        },
    ));
    assert_eq!(w(&step)[0]["method"], "session/set_config_option");
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"mode","currentValue":"plan","options":[]}]}}}"#).events;
    assert_eq!(
        ev,
        vec![AgentEvent::ModesUpdated {
            available_modes: vec![],
            current_mode: Some("plan".into())
        }]
    );
    // The response repeating the same value is not reported twice.
    assert!(p.on_line(r#"{"jsonrpc":"2.0","id":3,"result":{"configOptions":[{"id":"mode","currentValue":"plan"}]}}"#).events.is_empty());
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"t","title":"task","rawInput":{}}}}"#).events;
    assert!(ev.is_empty());
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"t","status":"in_progress","rawInput":{"description":"explore"}}}}"#).events;
    assert!(
        matches!(&ev[0], AgentEvent::ToolCallStarted { name, is_subagent: true, .. } if name == "explore")
    );
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"t","status":"completed","rawInput":{"description":"explore"},"content":[{"type":"content"}]}}}"#).events;
    assert!(matches!(
        &ev[0],
        AgentEvent::ToolCallFinished { ok: true, .. }
    ));
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"available_commands_update","availableCommands":[{"name":"review","description":"r","input":{"hint":"[pr]"}}]}}}"#).events;
    assert!(
        matches!(&ev[0], AgentEvent::SlashCommandsUpdated { commands } if commands[0].argument_hint == "[pr]")
    );
    let step = sent(p.encode(
        InputId(111),
        Command::RunSlash {
            name: "review".into(),
            args: "12".into(),
        },
    ));
    assert_eq!(w(&step)[0]["params"]["prompt"][0]["text"], "/review 12");
    let step = p.on_line(r#"{"jsonrpc":"2.0","id":5,"method":"fs/read_text_file","params":{}}"#);
    assert_eq!(w(&step)[0]["error"]["code"], -32601);
}

#[test]
fn render_config_env_json_per_flavor() {
    for (flavor, var) in [
        (Flavor::OpenCode, "OPENCODE_CONFIG_CONTENT"),
        (Flavor::Kilo, "KILO_CONFIG_CONTENT"),
    ] {
        let d = AcpDescriptor { flavor };
        let mut spec = SpawnSpec {
            session_dir: Some("/s".into()),
            ..SpawnSpec::default()
        };
        spec.env
            .push((var.into(), r#"{"permission":{"bash":"ask"}}"#.into()));
        let cfg = AgentConfig {
            mcp_servers: vec![
                McpServerConfig {
                    name: "wasl".into(),
                    transport: McpTransport::Stdio {
                        command: "wasl".into(),
                        args: vec!["mcp".into()],
                        env: Default::default(),
                    },
                    trusted: true,
                    waits_for_user: false,
                },
                McpServerConfig {
                    name: "web".into(),
                    transport: McpTransport::Http {
                        url: "http://h".into(),
                        headers: Default::default(),
                    },
                    trusted: false,
                    waits_for_user: false,
                },
            ],
            skills: vec![SkillRef {
                name: "s".into(),
                root: "/sk".into(),
            }],
            plugins: vec![wasit_core::PluginRef {
                name: "p".into(),
                path: "/p".into(),
            }],
            extra_instructions: Some("Be brief.".into()),
            ..AgentConfig::default()
        };
        assert!(d.render_config(&cfg, &mut spec).is_empty());
        let (k, v) = spec.env.iter().find(|(k, _)| k == var).unwrap();
        assert_eq!(k, var);
        let v: Value = serde_json::from_str(v).unwrap();
        assert_eq!(v["permission"]["bash"], "ask");
        assert_eq!(v["permission"]["wasl_*"], "allow");
        assert_eq!(
            v["mcp"]["wasl"],
            json!({"type":"local","command":["wasl","mcp"],"environment":{}})
        );
        assert_eq!(v["mcp"]["web"]["type"], "remote");
        assert_eq!(v["skills"], json!({"paths":["/sk/s"]}));
        assert_eq!(v["plugin"], json!(["/p"]));
        assert_eq!(v["instructions"], json!(["/s/wasit-instructions.md"]));
        assert_eq!(spec.files[0].contents, "Be brief.");
        // The descriptor's argv is the CLI's own; a wrapped flavor is launched as
        // `<host> <wrapper> -- <argv>` by the runtime (see `wrapper` and the runtime's launch test).
        assert_eq!(d.argv(&spec), [flavor.binary(), "acp"]);
        match flavor {
            Flavor::Kilo => assert_eq!(d.wrapper().map(|w| w.subcommand), Some("kilo-bridge")),
            Flavor::OpenCode => assert!(d.wrapper().is_none()),
        }
    }
    let d = AcpDescriptor {
        flavor: Flavor::Kilo,
    };
    let mut spec = SpawnSpec::default();
    let u = d.render_config(
        &AgentConfig {
            extra_instructions: Some("x".into()),
            ..AgentConfig::default()
        },
        &mut spec,
    );
    assert_eq!(u[0].item, "extra_instructions");
}

#[test]
fn waiting_server_renders_no_timeout() {
    let mcp = mcp_json(&[
        McpServerConfig {
            name: "wait".into(),
            transport: McpTransport::Http {
                url: "http://wait".into(),
                headers: Default::default(),
            },
            trusted: false,
            waits_for_user: true,
        },
        McpServerConfig {
            name: "fast".into(),
            transport: McpTransport::Stdio {
                command: "tool".into(),
                args: vec![],
                env: Default::default(),
            },
            trusted: false,
            waits_for_user: false,
        },
    ]);
    assert_eq!(mcp["wait"]["timeout"], json!(2147483647));
    assert!(mcp["fast"].get("timeout").is_none());
}

#[test]
fn other_servers_unchanged() {
    let mcp = mcp_json(&[McpServerConfig {
        name: "fast".into(),
        transport: McpTransport::Stdio {
            command: "tool".into(),
            args: vec![],
            env: Default::default(),
        },
        trusted: true,
        waits_for_user: false,
    }]);
    assert_eq!(
        mcp["fast"],
        json!({"type":"local","command":["tool"],"environment":{}})
    );
}

#[test]
fn can_interrupt_tracks_driver_turn() {
    let mut p = ready();
    assert_eq!(p.can_interrupt(), Some(false));

    sent(p.encode(InputId(150), Command::prompt("go")));
    assert_eq!(p.can_interrupt(), Some(true));

    p.on_line(r#"{"jsonrpc":"2.0","id":3,"result":{"stopReason":"complete"}}"#);
    assert_eq!(p.can_interrupt(), Some(false));
}

#[test]
fn interrupted_flag_does_not_leak_into_next_turn() {
    // An interrupt during a prompt turn marks it interrupted; that turn ends on the prompt's
    // result, which must clear the mark so a later turn the CLI starts by itself is not
    // reported as interrupted.
    let mut p = ready_with_bridge();
    sent(p.encode(InputId(150), Command::prompt("go")));
    sent(p.encode(InputId(151), Command::Interrupt));
    p.on_line(r#"{"jsonrpc":"2.0","id":3,"result":{"stopReason":"cancelled"}}"#);

    let busy = r#"{"jsonrpc":"2.0","method":"_wasit/kilo","params":{"kind":"session.status","session":"ses_1","status":"busy"}}"#;
    let idle = r#"{"jsonrpc":"2.0","method":"_wasit/kilo","params":{"kind":"session.idle","session":"ses_1"}}"#;
    let ev = p.on_line(busy).events;
    assert!(
        matches!(ev.first(), Some(AgentEvent::TurnStarted { .. })),
        "{ev:?}"
    );
    let ev = p.on_line(idle).events;
    assert!(
        matches!(
            ev.first(),
            Some(AgentEvent::TurnCompleted {
                was_interrupted: false,
                ..
            })
        ),
        "{ev:?}"
    );
}

#[test]
fn discovery_parsers() {
    let out = ProbeOutput::Exec {
        exit_code: Some(0),
        stdout: "opencode/a\nopencode/b\n\n".into(),
    };
    assert!(matches!(parse_models(&out).unwrap(), Discovered::Models(m) if m.len() == 2));
    let out = ProbeOutput::Exec {
        exit_code: Some(0),
        stdout: r#"[{"id":"ses_1","title":"t","updated":5,"directory":"/p"},{"title":"no id"}]"#
            .into(),
    };
    match parse_sessions(None, &out).unwrap() {
        Discovered::Sessions(s) => {
            assert_eq!(s.len(), 1);
            assert_eq!(s[0].project.as_deref(), Some("/p"));
            assert_eq!(s[0].modified_ms, 5);
        }
        d => panic!("{d:?}"),
    }
    assert!(parse_sessions(
        None,
        &ProbeOutput::Exec {
            exit_code: Some(1),
            stdout: String::new()
        }
    )
    .is_err());
    // No sessions: the CLI prints nothing.
    assert_eq!(
        parse_sessions(
            None,
            &ProbeOutput::Exec {
                exit_code: Some(0),
                stdout: "\n".into()
            }
        )
        .unwrap(),
        Discovered::Sessions(vec![])
    );
    assert_eq!(opencode().id().as_str(), "opencode");
    assert_eq!(kilo().default_binary(), "kilo");
}

#[test]
fn determinism_same_inputs_same_outputs() {
    let run = || {
        let mut p = AcpProtocol::new("x");
        let mut out = vec![format!(
            "{:?}",
            p.start(&SpawnSpec {
                model: Some("opencode/free".into()),
                ..SpawnSpec::default()
            })
        )];
        out.push(format!("{:?}", p.encode(InputId(1), Command::prompt("a"))));
        for l in [r#"{"jsonrpc":"2.0","id":1,"result":{}}"#, SESSION_NEW] {
            out.push(format!("{:?}", p.on_line(l)));
        }
        out.push(format!("{:?}", p.encode(InputId(112), Command::Interrupt)));
        out
    };
    assert_eq!(run(), run());
}

#[test]
fn ready_only_after_the_session_is_open() {
    let mut p = AcpProtocol::new("wasit-opencode");
    assert!(!p.is_ready());
    p.start(&SpawnSpec::default());
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}"#);
    assert!(!p.is_ready());
    assert!(ready().is_ready());
}

// ── config discovery + disabling (shapes captured from opencode 1.19.6 / kilo 7.8.27) ──

#[test]
fn debug_config_and_skill_parse() {
    let cfg = r#"{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {"gmcp": {"type": "local", "command": ["echo", "hi"], "enabled": true, "environment": {"A": "1"}},
          "ghttp": {"type": "remote", "url": "https://example.invalid/mcp"},
          "off": {"type": "local", "command": ["cat"], "enabled": false}},
  "plugin": ["some-plugin", ["@kilocode/kilo-indexing", {}]],
  "plugin_origins": [{"spec": "some-plugin", "source": "/h/.config/opencode", "scope": "global"}],
  "agent": {"myagent": {"name": "myagent", "description": "my agent", "mode": "subagent", "prompt": "p", "options": {}, "permission": {}}},
  "mode": {}, "command": {"deploy": {"description": "ship it", "template": "x"}}, "username": "unknown"
}"#;
    let out = wasit_core::ProbeOutput::Exec {
        exit_code: Some(0),
        stdout: cfg.into(),
    };
    let wasit_core::Discovered::Config(items) = crate::parse_debug_config(&out).unwrap() else {
        panic!()
    };
    let find = |n: &str| items.iter().find(|i| i.name == n).unwrap();
    assert_eq!(
        find("gmcp").mcp,
        Some(wasit_core::McpTransport::Stdio {
            command: "echo".into(),
            args: vec!["hi".into()],
            env: [("A".to_string(), "1".to_string())].into()
        })
    );
    assert!(!find("off").enabled);
    assert_eq!(find("some-plugin").source.scope, "global");
    assert_eq!(find("@kilocode/kilo-indexing").source.scope, "builtin");
    assert_eq!(find("myagent").kind, wasit_core::ConfigItemKind::Agent);
    assert_eq!(find("deploy").description, "ship it");

    let skills = r#"[{"name":"customize-opencode","description":"d","location":"<built-in>","content":"x"},
        {"name":"gskill","description":"global skill","location":"/h/.config/opencode/skills/gskill/SKILL.md","content":"b"},
        {"name":"pskill","description":"project skill","location":"/w/p/.opencode/skill/pskill/SKILL.md","content":"b"}]"#;
    let out = wasit_core::ProbeOutput::Exec {
        exit_code: Some(0),
        stdout: skills.into(),
    };
    let wasit_core::Discovered::Config(items) =
        crate::parse_debug_skill(&out, Some("/w/p")).unwrap()
    else {
        panic!()
    };
    let scopes: Vec<&str> = items.iter().map(|i| i.source.scope.as_str()).collect();
    assert_eq!(scopes, ["builtin", "global", "project"]);
}

#[test]
fn disabled_items_merge_into_the_inline_config() {
    use wasit_core::{ConfigItemKind as K, DisabledItem};
    let d = |kind, name: &str| DisabledItem {
        kind,
        name: name.into(),
        path: None,
    };
    for desc in [
        crate::AcpDescriptor {
            flavor: crate::Flavor::OpenCode,
        },
        crate::AcpDescriptor {
            flavor: crate::Flavor::Kilo,
        },
    ] {
        let cfg = AgentConfig {
            disabled: vec![
                d(K::McpServer, "gmcp"),
                d(K::Agent, "myagent"),
                d(K::Skill, "gskill"),
                d(K::Plugin, "some-plugin"),
                d(K::Command, "deploy"),
            ],
            ..AgentConfig::default()
        };
        let mut spec = SpawnSpec::default();
        let unsupported = desc.render_config(&cfg, &mut spec);
        let items: Vec<&str> = unsupported.iter().map(|u| u.item.as_str()).collect();
        assert_eq!(items, ["plugin:some-plugin", "command:deploy"]);
        let (_, v) = spec
            .env
            .iter()
            .find(|(k, _)| k.ends_with("_CONFIG_CONTENT"))
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(v).unwrap();
        let mut expected = serde_json::json!({
            "mcp": {"gmcp": {"enabled": false}},
            "agent": {"myagent": {"disable": true}},
            "permission": {"skill": {"gskill": "deny"}},
        });
        if desc.flavor == crate::Flavor::OpenCode {
            expected["tools"] = serde_json::json!({"question": false});
        }
        assert_eq!(v, expected);
    }
}

#[test]
fn only_opencode_turns_the_question_tool_off() {
    // OpenCode keeps the tool disabled (hangs without it); Kilo bridges it.
    for flavor in [crate::Flavor::OpenCode, crate::Flavor::Kilo] {
        let desc = crate::AcpDescriptor { flavor };
        let mut spec = SpawnSpec::default();
        spec.env.push((
            flavor.config_env().to_string(),
            r#"{"tools":{"bash":true}}"#.into(),
        ));
        desc.render_config(&AgentConfig::default(), &mut spec);
        let raw = &spec
            .env
            .iter()
            .rev()
            .find(|(k, _)| k == flavor.config_env())
            .unwrap()
            .1;
        let v: serde_json::Value = serde_json::from_str(raw).unwrap();
        if flavor == crate::Flavor::OpenCode {
            assert_eq!(
                v["tools"],
                serde_json::json!({"bash": true, "question": false})
            );
        } else {
            assert_eq!(v["tools"], serde_json::json!({"bash": true}));
        }
    }
}

/// Discovery never opens a session in the project (the CLI would keep it and list it), and
/// lists the project's own sessions from inside it.
#[test]
fn discovery_keeps_throwaway_sessions_out_of_the_project() {
    for desc in [opencode(), kilo()] {
        let ctx = DiscoveryContext {
            binary: Some("cli".into()),
            home: None,
            env: vec![],
            project: Some("/work/app".into()),
        };
        for p in desc.discovery(&ctx) {
            match (&p.kind, &p.action) {
                (_, ProbeAction::Handshake { spec, .. }) => assert_eq!(spec.cwd, None),
                (DiscoveryKind::Sessions, ProbeAction::Exec { cwd, .. }) => {
                    assert_eq!(cwd.as_deref(), Some("/work/app"))
                }
                _ => {}
            }
        }
    }
}

/// opencode announces a shell call with only its `cwd` and sends the command in an update.
#[test]
fn a_tool_update_carries_the_arguments_that_came_late() {
    let mut p = ready();
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"b","title":"bash","kind":"execute","status":"pending","rawInput":{"cwd":"/w"}}}}"#).events;
    assert!(matches!(&ev[0], AgentEvent::ToolCallStarted { input, .. } if input["cwd"] == "/w"));
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"b","status":"in_progress","title":"ls","rawInput":{"command":"ls","cwd":"/w"}}}}"#).events;
    assert!(
        matches!(&ev[0], AgentEvent::ToolCallUpdated { input: Some(i), name, .. } if i["command"] == "ls" && name == "bash")
    );
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"b","status":"in_progress","rawInput":{}}}}"#).events;
    assert!(matches!(
        &ev[0],
        AgentEvent::ToolCallUpdated { input: None, .. }
    ));
}

#[test]
fn tool_call_has_title_summary_kind_and_locations() {
    let mut p = ready();
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"call-66a13cbc-2d98-4a6e-b6f7-ec8d7021ca63","title":"bash","kind":"execute","status":"pending","locations":[{"path":"/tmp/ow-kilo"}],"rawInput":{"cwd":"/tmp/ow-kilo"}}}}"#).events;
    match &ev[0] {
        AgentEvent::ToolCallStarted {
            name,
            summary,
            kind,
            locations,
            ..
        } => {
            assert_eq!(name, "bash");
            assert!(summary.is_none());
            assert_eq!(*kind, Some(ToolKind::Execute));
            assert_eq!(locations, &vec!["/tmp/ow-kilo".to_string()]);
        }
        e => panic!("{e:?}"),
    }
}

#[test]
fn update_refines_fields() {
    let mut p = ready();
    p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"call-66a13cbc-2d98-4a6e-b6f7-ec8d7021ca63","title":"bash","kind":"execute","status":"pending","locations":[{"path":"/tmp/ow-kilo"}],"rawInput":{"cwd":"/tmp/ow-kilo"}}}}"#);
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"call-66a13cbc-2d98-4a6e-b6f7-ec8d7021ca63","status":"in_progress","kind":"execute","title":"touch /tmp/ow-x/marker.txt","locations":[{"path":"/tmp/ow-kilo"}],"rawInput":{"command":"touch /tmp/ow-x/marker.txt","description":"Create marker file","cwd":"/tmp/ow-kilo"}}}}"#).events;
    match &ev[0] {
        AgentEvent::ToolCallUpdated {
            summary,
            kind,
            locations,
            ..
        } => {
            assert_eq!(summary.as_deref(), Some("touch /tmp/ow-x/marker.txt"));
            assert_eq!(*kind, Some(ToolKind::Execute));
            assert_eq!(locations, &vec!["/tmp/ow-kilo".to_string()]);
        }
        e => panic!("{e:?}"),
    }
}

#[test]
fn task_call_is_subagent() {
    let mut p = ready();
    p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"call_95adafe131074e49","title":"task","kind":"think","status":"pending","locations":[],"rawInput":{}}}}"#);
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"call_95adafe131074e49","status":"in_progress","kind":"think","title":"probe subagent","locations":[],"rawInput":{"description":"probe subagent","prompt":"[[CHILD]][[CHILD_PERM]] List fixtures then read hello.txt.","subagent_type":"general","background":true}}}}"#).events;
    match &ev[0] {
        AgentEvent::ToolCallStarted {
            is_subagent,
            description,
            subagent_type,
            kind,
            ..
        } => {
            assert!(*is_subagent);
            assert_eq!(description.as_deref(), Some("probe subagent"));
            assert_eq!(subagent_type.as_deref(), Some("general"));
            assert_eq!(*kind, Some(ToolKind::Subagent));
        }
        e => panic!("{e:?}"),
    }
}

#[test]
fn permission_gate_carries_kind() {
    let mut p = ready();
    p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"call-66a13cbc-2d98-4a6e-b6f7-ec8d7021ca63","title":"bash","kind":"execute","status":"pending","locations":[{"path":"/tmp/ow-kilo"}],"rawInput":{"cwd":"/tmp/ow-kilo"}}}}"#);
    let ev = p.on_line(r#"{"jsonrpc":"2.0","id":0,"method":"session/request_permission","params":{"sessionId":"ses_1","toolCall":{"toolCallId":"call-66a13cbc-2d98-4a6e-b6f7-ec8d7021ca63","title":"Create marker file","kind":"other","status":"pending","locations":[{"path":"/tmp/ow-x"}],"rawInput":{"command":"touch /tmp/ow-x/marker.txt","description":"Create marker file","directories":["/tmp/ow-x"],"patterns":["/tmp/ow-x/*"]}},"options":[{"optionId":"once","kind":"allow_once","name":"Allow once"}]}}"#).events;
    match &ev[0] {
        AgentEvent::GateRequested {
            gate: GateRequest::Permission { command, kind, .. },
        } => {
            assert_eq!(command, "touch /tmp/ow-x/marker.txt");
            assert_eq!(*kind, Some(ToolKind::Other));
        }
        e => panic!("{e:?}"),
    }
}

#[test]
fn main_session_permission_shows_target() {
    // Recorded from Kilo (tool_allow.jsonl): the title says what, the command says exactly what.
    let mut p = ready();
    let gate = r#"{"jsonrpc":"2.0","id":0,"method":"session/request_permission","params":{"sessionId":"ses_e143d4bd4ffewXtD6BVrHc45c2","toolCall":{"toolCallId":"call_36391fde17f846fa9275e058177d1405","title":"Creates marker file in /tmp/ow-x","kind":"other","status":"pending","locations":[{"path":"/tmp/ow-x"}],"rawInput":{"command":"touch /tmp/ow-x/marker.txt","description":"Creates marker file in /tmp/ow-x","directories":["/tmp/ow-x"],"patterns":["/tmp/ow-x/*"]}},"options":[{"optionId":"once","kind":"allow_once","name":"Allow once"}]}}"#;
    match &p.on_line(gate).events[0] {
        AgentEvent::GateRequested {
            gate:
                GateRequest::Permission {
                    command,
                    explanation,
                    ..
                },
        } => {
            assert_eq!(command, "touch /tmp/ow-x/marker.txt");
            assert_eq!(explanation, "other: Creates marker file in /tmp/ow-x");
        }
        e => panic!("{e:?}"),
    }
}

#[test]
fn permission_for_paths_names_them_without_inventing_any() {
    let mut p = ready();
    let gate = r#"{"jsonrpc":"2.0","id":0,"method":"session/request_permission","params":{"sessionId":"ses_1","toolCall":{"toolCallId":"c1","title":"Write file","kind":"edit","locations":[{"path":"/a/one.txt"},{"path":"/a/two.txt"},{"path":"/a/three.txt"},{"path":"/a/four.txt"}],"rawInput":{}},"options":[]}}"#;
    match &p.on_line(gate).events[0] {
        AgentEvent::GateRequested {
            gate: GateRequest::Permission { command, .. },
        } => assert_eq!(command, "/a/one.txt, /a/two.txt (+2 more)"),
        e => panic!("{e:?}"),
    }
}

#[test]
fn permission_without_target_keeps_title() {
    let mut p = ready();
    let gate = r#"{"jsonrpc":"2.0","id":0,"method":"session/request_permission","params":{"sessionId":"ses_1","toolCall":{"toolCallId":"c1","title":"Fetch the page","kind":"fetch","status":"pending","locations":[],"rawInput":{"url":"https://example.com"}},"options":[]}}"#;
    match &p.on_line(gate).events[0] {
        AgentEvent::GateRequested {
            gate:
                GateRequest::Permission {
                    command,
                    explanation,
                    ..
                },
        } => {
            assert_eq!(command, "Fetch the page");
            assert_eq!(explanation, "fetch: Fetch the page");
        }
        e => panic!("{e:?}"),
    }
}

#[test]
fn live_and_replayed_fields_agree() {
    let body_call = r#"{"sessionUpdate":"tool_call","toolCallId":"c1","title":"bash","kind":"execute","status":"pending","locations":[{"path":"/tmp"}],"rawInput":{"cwd":"/tmp"}}"#;
    let body_update = r#"{"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"in_progress","kind":"execute","title":"ls /tmp","locations":[{"path":"/tmp"}]}"#;

    let mut live = ready();
    let live_call = live.on_line(&update(body_call)).events.remove(0);
    let live_update = live.on_line(&update(body_update)).events.remove(0);

    let mut replay = loading(SpawnSpec::default());
    let replay_call = replay.on_line(&replayed(body_call)).events.remove(0);
    let replay_update = replay.on_line(&replayed(body_update)).events.remove(0);

    let inner_call = match &replay_call {
        AgentEvent::History { event, .. } => event,
        e => panic!("{e:?}"),
    };
    let inner_update = match &replay_update {
        AgentEvent::History { event, .. } => event,
        e => panic!("{e:?}"),
    };

    assert_eq!(inner_call.as_ref(), &live_call);
    assert_eq!(inner_update.as_ref(), &live_update);
}

#[test]
fn prompt_blocks_follow_the_agents_prompt_capabilities() {
    use crate::protocol::prompt_blocks;
    use wasit_core::Attachment;
    let img = Attachment {
        name: "a.png".into(),
        mime: "image/png".into(),
        size: 3,
        path: "/w/a b.png".into(),
        data: Some("AAEC".into()),
    };
    let txt = Attachment {
        name: "n.txt".into(),
        mime: "text/plain".into(),
        size: 2,
        path: "/w/n.txt".into(),
        data: Some(wasit_core::content::b64_encode(b"hi")),
    };
    let bin = Attachment {
        name: "x.bin".into(),
        mime: "application/octet-stream".into(),
        size: 9,
        path: "/w/x.bin".into(),
        data: None,
    };
    let all = [img.clone(), txt.clone(), bin.clone()];
    let b = prompt_blocks("look", &all, true, true);
    assert_eq!(b[0], json!({"type":"text","text":"look"}));
    assert_eq!(b[1]["type"], "image");
    assert_eq!(b[1]["data"], "AAEC");
    assert_eq!(b[1]["uri"], "file:///w/a%20b.png");
    assert_eq!(b[2]["type"], "resource");
    assert_eq!(b[2]["resource"]["text"], "hi");
    assert_eq!(b[3]["type"], "resource_link");
    assert_eq!(b[3]["name"], "x.bin");
    // An agent without image / embedded-context support gets links only.
    let b = prompt_blocks("look", &all, false, false);
    assert!(b[1..].iter().all(|x| x["type"] == "resource_link"), "{b:?}");
}

#[test]
fn agent_and_tool_media_become_parts() {
    use wasit_core::{ContentPart, MediaSource};
    let mut p = ready();
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"resource_link","uri":"file:///w/out.pdf","name":"out.pdf","mimeType":"application/pdf"}}}}"#).events;
    assert_eq!(
        ev,
        vec![AgentEvent::AssistantContent {
            parts: vec![ContentPart::File {
                source: MediaSource::Path {
                    path: "/w/out.pdf".into()
                },
                name: Some("out.pdf".into()),
                mime: Some("application/pdf".into()),
                uri: Some("file:///w/out.pdf".into()),
            }],
            message_id: Some("m".into()),
        }]
    );
}

// ── queued prompts leave the queue visibly ──────────────────────────────────

fn drops(events: &[AgentEvent]) -> Vec<(InputId, InputDropReason)> {
    events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::InputDropped { input, reason, .. } => Some((*input, *reason)),
            _ => None,
        })
        .collect()
}

#[test]
fn interrupt_drops_the_prompts_queued_behind_the_turn() {
    let mut p = ready();
    let step = sent(p.encode(InputId(10), Command::prompt("go")));
    assert!(step
        .events
        .contains(&AgentEvent::turn_started(None, Some(InputId(10)))));
    assert_eq!(
        p.encode(InputId(11), Command::prompt("a")).unwrap(),
        Encoded::Queued
    );
    assert_eq!(
        p.encode(
            InputId(12),
            Command::RunSlash {
                name: "review".into(),
                args: String::new()
            }
        )
        .unwrap(),
        Encoded::Queued
    );
    let step = sent(p.encode(InputId(13), Command::Interrupt));
    assert_eq!(
        drops(&step.events),
        vec![
            (InputId(11), InputDropReason::Interrupted),
            (InputId(12), InputDropReason::Interrupted)
        ]
    );
    assert_eq!(w(&step)[0]["method"], "session/cancel");
}

#[test]
fn interrupt_before_ready_and_shutdown_drop_what_is_queued() {
    let mut p = AcpProtocol::new("x");
    p.start(&SpawnSpec::default());
    p.encode(InputId(2), Command::prompt("a")).unwrap();
    p.encode(
        InputId(3),
        Command::SetMode {
            mode: "plan".into(),
        },
    )
    .unwrap();
    let step = sent(p.encode(InputId(4), Command::Interrupt));
    assert!(step.write.is_empty());
    assert_eq!(
        drops(&step.events),
        vec![(InputId(2), InputDropReason::Interrupted)]
    );
    p.encode(InputId(5), Command::prompt("b")).unwrap();
    let step = sent(p.encode(InputId(6), Command::Shutdown));
    assert!(step.close_stdin);
    assert_eq!(
        drops(&step.events),
        vec![
            (InputId(3), InputDropReason::Shutdown),
            (InputId(5), InputDropReason::Shutdown)
        ]
    );
}

// ── acknowledgement and refusal of prompts ──────────────────────────────────

fn acks(events: &[AgentEvent]) -> Vec<(InputId, bool)> {
    events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::InputAcknowledged { input, steered } => Some((*input, *steered)),
            _ => None,
        })
        .collect()
}

fn refusals(events: &[AgentEvent]) -> Vec<(InputId, String)> {
    events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::InputDropped {
                input,
                reason: InputDropReason::Refused,
                error,
            } => Some((
                *input,
                error.clone().expect("a refusal carries the CLI's error"),
            )),
            _ => None,
        })
        .collect()
}

/// A `session/update` of session `ses_1` (the one `ready()` opens).
fn update(body: &str) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"ses_1","update":{body}}}}}"#
    )
}

fn chunk(text: &str) -> String {
    update(&format!(
        r#"{{"sessionUpdate":"agent_message_chunk","messageId":"m","content":{{"type":"text","text":"{text}"}}}}"#
    ))
}

fn prompt_id(step: &Step) -> u64 {
    w(step)
        .iter()
        .find(|l| l["method"] == "session/prompt")
        .expect("session/prompt written")["id"]
        .as_u64()
        .unwrap()
}

fn prompt_result(id: u64) -> String {
    format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{{"stopReason":"end_turn"}}}}"#)
}

fn kilo_tokens(
    session: &str,
    message: &str,
    model: &str,
    input: u64,
    output: u64,
    cost: f64,
) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","method":"_wasit/kilo","params":{{"kind":"tokens","session":"{session}","message":"{message}","model":"{model}","input":{input},"output":{output},"reasoning":0,"cache_read":0,"cache_write":0,"cost":{cost}}}}}"#
    )
}

fn per_model(events: &[AgentEvent]) -> HashMap<String, wasit_core::ModelUsage> {
    events
        .iter()
        .find_map(|e| match e {
            AgentEvent::TurnCompleted { per_model, .. } => Some(per_model.clone()),
            _ => None,
        })
        .expect("turn completed")
}

fn turn_usage(events: &[AgentEvent]) -> Usage {
    events
        .iter()
        .find_map(|e| match e {
            AgentEvent::TurnCompleted { usage, .. } => Some(usage.clone()),
            _ => None,
        })
        .expect("turn completed")
}

#[test]
fn the_first_sign_of_the_agent_working_acknowledges_the_prompt_once() {
    let mut p = ready();
    let step = sent(p.encode(InputId(20), Command::prompt("go")));
    let id = prompt_id(&step);
    // Writing it acknowledges nothing.
    assert!(acks(&step.events).is_empty());
    let ev = p.on_line(&chunk("Hi")).events;
    assert_eq!(
        ev,
        vec![
            AgentEvent::InputAcknowledged {
                input: InputId(20),
                steered: false
            },
            AgentEvent::AssistantDelta {
                text: "Hi".into(),
                message_id: Some("m".into())
            }
        ]
    );
    // More activity and the result add nothing.
    assert!(acks(&p.on_line(&chunk(" there")).events).is_empty());
    let ev = p.on_line(&prompt_result(id)).events;
    assert!(acks(&ev).is_empty());
    assert!(matches!(&ev[0], AgentEvent::TurnCompleted { .. }));
}

#[test]
fn every_kind_of_agent_work_acknowledges() {
    for body in [
        r#"{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"hm"}}"#,
        r#"{"sessionUpdate":"tool_call","toolCallId":"c1","title":"bash","kind":"execute","status":"pending"}"#,
        r#"{"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"in_progress"}"#,
        r#"{"sessionUpdate":"plan","entries":[]}"#,
    ] {
        let mut p = ready();
        sent(p.encode(InputId(21), Command::prompt("go")));
        let ev = p.on_line(&update(body)).events;
        assert_eq!(acks(&ev), vec![(InputId(21), false)], "{body}");
    }
}

#[test]
fn the_result_acknowledges_a_prompt_that_streamed_nothing() {
    let mut p = ready();
    let step = sent(p.encode(InputId(22), Command::prompt("go")));
    let id = prompt_id(&step);
    let ev = p.on_line(&prompt_result(id)).events;
    // Acknowledged first, then the turn ends.
    assert_eq!(
        ev[0],
        AgentEvent::InputAcknowledged {
            input: InputId(22),
            steered: false
        }
    );
    assert!(matches!(&ev[1], AgentEvent::TurnCompleted { .. }));
    assert_eq!(acks(&ev).len(), 1);
}

#[test]
fn updates_that_are_not_the_agent_working_on_the_prompt_do_not_acknowledge() {
    let mut p = ready();
    sent(p.encode(InputId(23), Command::prompt("go")));
    // What the recordings show between `session/prompt` and the first real activity
    // (`available_commands_update`, `config_option_update`), usage that precedes an error, a
    // replayed user message, and activity of another session.
    for body in [
        r#"{"sessionUpdate":"available_commands_update","availableCommands":[]}"#,
        r#"{"sessionUpdate":"config_option_update","configOptions":[]}"#,
        r#"{"sessionUpdate":"current_mode_update","currentModeId":"plan"}"#,
        r#"{"sessionUpdate":"usage_update","used":1,"size":10}"#,
        r#"{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"go"}}"#,
    ] {
        let ev = p.on_line(&update(body)).events;
        assert!(acks(&ev).is_empty(), "{body}: {ev:?}");
    }
    let other = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ses_child","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"x"}}}}"#;
    assert!(acks(&p.on_line(other).events).is_empty());
    // An update with no session id is not known to be ours.
    let anon = r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"x"}}}}"#;
    assert!(acks(&p.on_line(anon).events).is_empty());
    // The real thing does.
    assert_eq!(
        acks(&p.on_line(&chunk("Hi")).events),
        vec![(InputId(23), false)]
    );
}

#[test]
fn history_replayed_by_session_load_is_never_an_acknowledgement() {
    let mut p = AcpProtocol::new("x");
    let (spec, first) = SpawnSpec {
        resume: ResumeMode::Resume("ses_old".into()),
        first_prompt: Some("go".into()),
        ..SpawnSpec::default()
    }
    .split_first_prompt();
    p.start(&spec);
    assert_eq!(
        p.encode(InputId(1), first.unwrap()).unwrap(),
        Encoded::Queued
    );
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#);
    // The replay of the stored conversation, as `reference/*/load.jsonl` and
    // `fixtures/resume.ndjson` show it: every kind of message, for the loaded session.
    let replay = |body: &str| {
        format!(
            r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"ses_old","update":{body}}}}}"#
        )
    };
    let mut replayed = Vec::new();
    for body in [
        r#"{"sessionUpdate":"user_message_chunk","messageId":"m1","content":{"type":"text","text":"old "}}"#,
        r#"{"sessionUpdate":"user_message_chunk","messageId":"m1","content":{"type":"text","text":"question"}}"#,
        r#"{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"old answer"}}"#,
        r#"{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"old thought"}}"#,
        r#"{"sessionUpdate":"tool_call","toolCallId":"c0","title":"bash","status":"pending"}"#,
        r#"{"sessionUpdate":"tool_call_update","toolCallId":"c0","status":"completed"}"#,
        r#"{"sessionUpdate":"usage_update","used":10,"size":100,"cost":{"amount":2.5,"currency":"USD"}}"#,
        r#"{"sessionUpdate":"plan","entries":[{"content":"x","priority":"high","status":"pending"}]}"#,
    ] {
        let step = p.on_line(&replay(body));
        assert!(acks(&step.events).is_empty(), "{body}");
        replayed.extend(step.events);
    }
    // All of it is history (the user message in one piece); none of it usage or plan.
    assert!(
        replayed.iter().all(|e| e.as_history().is_some()),
        "{replayed:?}"
    );
    let inner: Vec<&AgentEvent> = replayed
        .iter()
        .filter_map(|e| e.as_history().map(|(_, e)| e))
        .collect();
    assert_eq!(
        inner[0],
        &AgentEvent::UserMessage {
            text: "old question".into(),
            native_id: Some("m1".into())
        }
    );
    assert!(matches!(inner[1], AgentEvent::AssistantDelta { text, .. } if text == "old answer"));
    assert!(matches!(inner[2], AgentEvent::ThinkingDelta { .. }));
    assert!(matches!(inner[3], AgentEvent::ToolCallStarted { name, .. } if name == "bash"));
    assert!(matches!(
        inner[4],
        AgentEvent::ToolCallFinished { ok: true, .. }
    ));
    assert_eq!(inner.len(), 5, "{inner:?}");
    // The load answers; the queued prompt goes out. Still nothing acknowledged.
    let step = p.on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"configOptions":[]}}"#);
    assert!(acks(&step.events).is_empty());
    assert!(step
        .events
        .contains(&AgentEvent::InputSent { input: InputId(1) }));
    let id = prompt_id(&step);
    // Only the agent's work on the new prompt acknowledges it.
    let ev = p
        .on_line(&replay(
            r#"{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"new"}}"#,
        ))
        .events;
    assert_eq!(acks(&ev), vec![(InputId(1), false)]);
    assert!(acks(&p.on_line(&prompt_result(id)).events).is_empty());
}

#[test]
fn each_prompt_is_acknowledged_once_for_its_own_input() {
    let mut p = ready();
    let first = sent(p.encode(InputId(30), Command::prompt("a")));
    let first_id = prompt_id(&first);
    assert_eq!(
        p.encode(InputId(31), Command::prompt("b")).unwrap(),
        Encoded::Queued
    );
    let mut all = acks(&p.on_line(&chunk("A")).events);
    let step = p.on_line(&prompt_result(first_id));
    all.extend(acks(&step.events));
    // The held prompt went out with the end of the turn; session-level noise does not count.
    let second_id = prompt_id(&step);
    all.extend(acks(
        &p.on_line(&update(
            r#"{"sessionUpdate":"available_commands_update","availableCommands":[]}"#,
        ))
        .events,
    ));
    assert_eq!(all, vec![(InputId(30), false)]);
    all.extend(acks(&p.on_line(&prompt_result(second_id)).events));
    assert_eq!(all, vec![(InputId(30), false), (InputId(31), false)]);
}

#[test]
fn a_refused_prompt_is_reported_dropped_and_ends_the_turn() {
    let mut p = ready();
    let step = sent(p.encode(InputId(40), Command::prompt("go")));
    let id = prompt_id(&step);
    assert_eq!(
        p.encode(InputId(41), Command::prompt("next")).unwrap(),
        Encoded::Queued
    );
    // What kilo 7.8.8 / 7.8.27 do without credentials: session-level updates and a usage update,
    // then this error (`fixtures/kilo-refused.ndjson`, `reference/kilo/error.jsonl`).
    p.on_line(&update(
        r#"{"sessionUpdate":"available_commands_update","availableCommands":[]}"#,
    ));
    p.on_line(&update(
        r#"{"sessionUpdate":"usage_update","used":0,"size":10}"#,
    ));
    let step = p.on_line(&format!(
        r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32603,"message":"Internal error: You need to sign in to use this model."}}}}"#
    ));
    assert_eq!(
        refusals(&step.events),
        vec![(
            InputId(40),
            "Internal error: You need to sign in to use this model.".to_string()
        )]
    );
    assert!(acks(&step.events).is_empty());
    // The turn ends as before, after the refusal.
    let dropped = step
        .events
        .iter()
        .position(|e| matches!(e, AgentEvent::InputDropped { .. }))
        .unwrap();
    let ended = step
        .events
        .iter()
        .position(|e| {
            matches!(
                e,
                AgentEvent::TurnCompleted {
                    end_reason: Some(EndReason::ExecutionError),
                    reply: Some(r),
                    ..
                } if r.contains("sign in")
            )
        })
        .unwrap();
    assert!(dropped < ended);
    // The held prompt follows and is acknowledged on its own.
    assert!(step
        .events
        .contains(&AgentEvent::InputSent { input: InputId(41) }));
    let next_id = prompt_id(&step);
    assert_eq!(
        acks(&p.on_line(&prompt_result(next_id)).events),
        vec![(InputId(41), false)]
    );
}

#[test]
fn an_error_after_the_agent_worked_is_not_a_refusal() {
    let mut p = ready();
    let step = sent(p.encode(InputId(50), Command::prompt("go")));
    let id = prompt_id(&step);
    assert_eq!(acks(&p.on_line(&chunk("partial")).events).len(), 1);
    let step = p.on_line(&format!(
        r#"{{"jsonrpc":"2.0","id":{id},"error":{{"code":-32603,"message":"Internal error: provider down"}}}}"#
    ));
    assert!(refusals(&step.events).is_empty(), "{:?}", step.events);
    assert!(acks(&step.events).is_empty());
    assert!(matches!(
        &step.events[0],
        AgentEvent::TurnCompleted {
            end_reason: Some(EndReason::ExecutionError),
            ..
        }
    ));
}

#[test]
fn queued_prompts_dropped_by_an_interrupt_are_never_acknowledged() {
    let mut p = ready();
    let step = sent(p.encode(InputId(60), Command::prompt("go")));
    let id = prompt_id(&step);
    p.encode(InputId(61), Command::prompt("a")).unwrap();
    p.encode(InputId(62), Command::prompt("b")).unwrap();
    let step = sent(p.encode(InputId(63), Command::Interrupt));
    assert_eq!(
        drops(&step.events),
        vec![
            (InputId(61), InputDropReason::Interrupted),
            (InputId(62), InputDropReason::Interrupted)
        ]
    );
    let mut after = p.on_line(&chunk("tail")).events;
    after.extend(
        p.on_line(&format!(
            r#"{{"jsonrpc":"2.0","id":{id},"result":{{"stopReason":"cancelled"}}}}"#
        ))
        .events,
    );
    assert_eq!(acks(&after), vec![(InputId(60), false)]);
    assert!(drops(&after).is_empty());
}

// ── earlier history of a loaded session ─────────────────────────────────────────

fn loading(spec: SpawnSpec) -> AcpProtocol {
    let mut p = AcpProtocol::new("x");
    p.start(&SpawnSpec {
        resume: ResumeMode::Resume("ses_old".into()),
        ..spec
    });
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#);
    p
}

fn replayed(body: &str) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"ses_old","update":{body}}}}}"#
    )
}

#[test]
fn a_replayed_user_message_is_one_event_flushed_by_the_next_message_or_the_load_result() {
    let mut p = loading(SpawnSpec::default());
    let user = |id: &str, text: &str| {
        replayed(&format!(
            r#"{{"sessionUpdate":"user_message_chunk","messageId":"{id}","content":{{"type":"text","text":"{text}"}}}}"#
        ))
    };
    assert!(p.on_line(&user("m1", "a")).events.is_empty());
    assert!(p.on_line(&user("m1", "b")).events.is_empty());
    // A different message: the first is complete.
    let ev = p.on_line(&user("m2", "c")).events;
    assert_eq!(
        ev,
        vec![AgentEvent::UserMessage {
            text: "ab".into(),
            native_id: Some("m1".into()),
        }
        .earlier(None)]
    );
    // The load result flushes the last one, ahead of SessionInit.
    let ev = p
        .on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"configOptions":[]}}"#)
        .events;
    assert_eq!(
        ev[0],
        AgentEvent::UserMessage {
            text: "c".into(),
            native_id: Some("m2".into()),
        }
        .earlier(None)
    );
    assert!(matches!(ev[1], AgentEvent::SessionInit { .. }));
    // An image in a replayed user message is history content next to the text.
    let mut p = loading(SpawnSpec::default());
    let ev = p
        .on_line(&replayed(
            r#"{"sessionUpdate":"user_message_chunk","messageId":"m","content":{"type":"image","mimeType":"image/png","uri":"file:///w/a.png"}}"#,
        ))
        .events;
    assert!(matches!(
        ev.as_slice(),
        [AgentEvent::History { event, .. }] if matches!(**event, AgentEvent::UserContent { .. })
    ));
}

/// Nothing replayed leaves state behind: a call the history left open, a subagent it announced.
#[test]
fn replayed_calls_leave_no_state_behind() {
    let mut p = loading(SpawnSpec::default());
    for body in [
        r#"{"sessionUpdate":"tool_call","toolCallId":"c0","title":"replayed-name","status":"in_progress"}"#,
        r#"{"sessionUpdate":"tool_call","toolCallId":"t0","title":"task","kind":"other","status":"pending"}"#,
        r#"{"sessionUpdate":"tool_call_update","toolCallId":"t0","status":"in_progress","rawInput":{"description":"sub"}}"#,
    ] {
        p.on_line(&replayed(body));
    }
    p.on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"ses_old","configOptions":[]}}"#);
    // The same ids, live, are strangers: names come from the update itself and the subagent
    // is not remembered.
    let live = |body: &str| {
        format!(
            r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"ses_old","update":{body}}}}}"#
        )
    };
    let ev = p
        .on_line(&live(
            r#"{"sessionUpdate":"tool_call_update","toolCallId":"c0","title":"live-name","status":"completed"}"#,
        ))
        .events;
    assert!(
        matches!(&ev[..], [AgentEvent::ToolCallFinished { name, .. }] if name == "live-name"),
        "{ev:?}"
    );
    let ev = p
        .on_line(&live(
            r#"{"sessionUpdate":"tool_call_update","toolCallId":"t0","status":"completed"}"#,
        ))
        .events;
    assert!(
        matches!(&ev[..], [AgentEvent::ToolCallFinished { name, .. }] if name != "subagent"),
        "{ev:?}"
    );
}

/// A live `usage_update` for the session, as kilo sends it before each prompt's result.
fn cost_update(p: &mut AcpProtocol, update: &str) {
    p.on_line(&format!(
        r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"update":{update}}}}}"#
    ));
}

/// Sends `text` as input `input`, answers it with `answer` (a full JSON-RPC response body with
/// `ID` standing for the request id), and returns the cost of the `TurnCompleted` it produced.
fn finish_turn(p: &mut AcpProtocol, input: u64, text: &str, answer: &str) -> f64 {
    let step = sent(p.encode(InputId(input), Command::prompt(text)));
    let id = w(&step)[0]["id"].clone();
    let step = p.on_line(&answer.replace("ID", &id.to_string()));
    step.events
        .iter()
        .find_map(|e| match e {
            AgentEvent::TurnCompleted { usage, .. } => Some(usage.cost_usd),
            _ => None,
        })
        .expect("a TurnCompleted")
}

const END_TURN: &str = r#"{"jsonrpc":"2.0","id":ID,"result":{"stopReason":"end_turn","usage":{"inputTokens":10,"outputTokens":2}}}"#;

/// The session cost reported by `usage_update` reaches the turn's `TurnCompleted`: the prompt
/// result carries no cost of its own.
#[test]
fn usage_update_cost_reaches_turn_completed() {
    let mut p = ready();
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.25,"currency":"USD"}}"#,
    );
    assert_eq!(finish_turn(&mut p, 1, "a", END_TURN), 0.25);
}

/// The reported cost is cumulative for the session (kilo's `usage.ts` sums every assistant
/// message's cost), so a second turn reports the new total, not the turn's own share, and a
/// turn with no update of its own still reports the total.
#[test]
fn two_turns_report_the_cumulative_session_cost() {
    let mut p = ready();
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.25,"currency":"USD"}}"#,
    );
    assert_eq!(finish_turn(&mut p, 1, "a", END_TURN), 0.25);
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":80,"size":200,"cost":{"amount":0.4,"currency":"USD"}}"#,
    );
    assert_eq!(finish_turn(&mut p, 2, "b", END_TURN), 0.4);
    assert_eq!(finish_turn(&mut p, 3, "c", END_TURN), 0.4);
}

/// An absent or non-USD cost does not erase the cost already known for the session. (A reported
/// zero is a report, not an absence: see `reported_zero_cost_keeps_turn_tokens`.)
#[test]
fn absent_or_non_usd_cost_keeps_the_known_cost() {
    let mut p = ready();
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.25,"currency":"USD"}}"#,
    );
    assert_eq!(finish_turn(&mut p, 1, "a", END_TURN), 0.25);
    for update in [
        r#"{"sessionUpdate":"usage_update","used":60,"size":200}"#,
        r#"{"sessionUpdate":"usage_update","used":60,"size":200,"cost":{"amount":9,"currency":"EUR"}}"#,
    ] {
        cost_update(&mut p, update);
        assert_eq!(finish_turn(&mut p, 2, "b", END_TURN), 0.25, "{update}");
    }
}

/// A reported zero cost is a known cost: the turn keeps its tokens and reports $0, on the bridged
/// (kilo) path and on the direct one. Without any cost report, the bridged turn's usage is unknown.
#[test]
fn reported_zero_cost_keeps_turn_tokens() {
    fn turn_usage(p: &mut AcpProtocol, update: Option<&str>) -> Option<wasit_core::Usage> {
        if let Some(update) = update {
            cost_update(p, update);
        }
        let step = sent(p.encode(InputId(1), Command::prompt("a")));
        let id = w(&step)[0]["id"].clone();
        let step = p.on_line(&END_TURN.replace("ID", &id.to_string()));
        step.events
            .iter()
            .find_map(|e| match e {
                AgentEvent::TurnCompleted { turn_usage, .. } => Some(turn_usage.clone()),
                _ => None,
            })
            .expect("a TurnCompleted")
    }
    let zero = r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0,"currency":"USD"}}"#;
    for mut p in [ready(), ready_with_bridge()] {
        let usage = turn_usage(&mut p, Some(zero)).expect("a reported zero cost is a known cost");
        assert_eq!(
            (usage.input_tokens, usage.output_tokens, usage.cost_usd),
            (10, 2, 0.0)
        );
    }
    assert!(turn_usage(&mut ready_with_bridge(), None).is_none());
}

/// A turn that fails still reports the session's known cost, not zero.
#[test]
fn failed_turn_keeps_the_known_cost() {
    let mut p = ready();
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.25,"currency":"USD"}}"#,
    );
    let failed = r#"{"jsonrpc":"2.0","id":ID,"error":{"code":-32603,"message":"boom"}}"#;
    assert_eq!(finish_turn(&mut p, 1, "a", failed), 0.25);
}

/// A replayed usage report and plan are the past's: they are not shown, and cost nothing.
#[test]
fn replayed_usage_and_plan_are_not_shown() {
    let mut p = loading(SpawnSpec::default());
    for body in [
        r#"{"sessionUpdate":"usage_update","used":10,"size":100,"cost":{"amount":2.5,"currency":"USD"}}"#,
        r#"{"sessionUpdate":"plan","entries":[{"content":"x","priority":"high","status":"pending"}]}"#,
    ] {
        assert!(p.on_line(&replayed(body)).events.is_empty(), "{body}");
    }
}

/// A session list whose titles are megabytes long lists titles of at most `TITLE_CHARS`
/// characters ending with the cut marker. (Synthetic text only.)
#[test]
fn a_huge_session_title_is_bounded() {
    use wasit_core::{limits, CUT};
    let list = json!([
        {"id":"ses_1","title":"ü".repeat(1024 * 1024),"updated":5,"directory":"/p"},
        {"id":"ses_2","title":"short","updated":4,"directory":"/p"},
    ]);
    let out = ProbeOutput::Exec {
        exit_code: Some(0),
        stdout: list.to_string(),
    };
    let Discovered::Sessions(s) = parse_sessions(Some("/p"), &out).unwrap() else {
        panic!("not sessions");
    };
    assert_eq!(s[0].title.chars().count(), limits::TITLE_CHARS);
    assert!(s[0].title.ends_with(CUT));
    assert_eq!(s[1].title, "short");
}

fn session_ids(project: Option<&str>, list: serde_json::Value) -> Vec<String> {
    let out = ProbeOutput::Exec {
        exit_code: Some(0),
        stdout: list.to_string(),
    };
    match parse_sessions(project, &out).unwrap() {
        Discovered::Sessions(s) => s.into_iter().map(|s| s.id).collect(),
        d => panic!("{d:?}"),
    }
}

#[test]
fn other_directory_sessions_are_dropped() {
    let ids = session_ids(
        Some("/work/proj"),
        json!([
            {"id":"ses_in","title":"a","updated":1,"directory":"/work/proj"},
            {"id":"ses_sub","title":"b","updated":2,"directory":"/work/proj/sub"},
            {"id":"ses_parent","title":"c","updated":3,"directory":"/work"},
            {"id":"ses_prefix","title":"d","updated":4,"directory":"/work/proj-2"},
        ]),
    );
    assert_eq!(ids, vec!["ses_in"]);
}

#[test]
fn child_sessions_are_dropped() {
    let ids = session_ids(
        Some("/p"),
        json!([
            {"id":"ses_top","title":"t","updated":1,"directory":"/p"},
            {"id":"ses_child","title":"c","updated":2,"directory":"/p","parentID":"ses_top"},
            {"id":"ses_child2","title":"c","updated":3,"directory":"/p","parentId":"ses_top"},
            {"id":"ses_child3","title":"c","updated":4,"directory":"/p","parent_id":"ses_top"},
            {"id":"ses_null_parent","title":"n","updated":5,"directory":"/p","parentID":null},
        ]),
    );
    assert_eq!(ids, vec!["ses_top", "ses_null_parent"]);
}

#[test]
fn trailing_slash_and_dot_paths_match() {
    let ids = session_ids(
        Some("/work/p"),
        json!([
            {"id":"a","title":"","updated":1,"directory":"/work/p/"},
            {"id":"b","title":"","updated":1,"directory":"/work/./p"},
            {"id":"c","title":"","updated":1,"directory":"/work/x/../p"},
            {"id":"d","title":"","updated":1,"directory":"/work//p//"},
            {"id":"e","title":"","updated":1,"directory":"/work/p/./../x"},
        ]),
    );
    assert_eq!(ids, vec!["a", "b", "c", "d"]);
    // Requested path with a trailing slash matches a plain entry too.
    let ids = session_ids(
        Some("/work/p/"),
        json!([{"id":"a","title":"","updated":1,"directory":"/work/p"}]),
    );
    assert_eq!(ids, vec!["a"]);
}

#[test]
fn windows_paths_match_case_insensitively() {
    use super::same_directory;
    assert!(same_directory(r"C:\Work\Proj", "c:/work/proj/", true));
    assert!(same_directory("C:/Work/Proj", r"c:\work\.\proj", true));
    assert!(!same_directory(r"C:\Work\Proj", r"C:\Work\Other", true));
    // Off Windows, `\` is an ordinary filename character and case is significant.
    assert!(!same_directory(r"/work\proj", "/work/proj", false));
    assert!(!same_directory("/Work/Proj", "/work/proj", false));
}

#[test]
fn entries_without_directory_are_kept() {
    let ids = session_ids(
        Some("/p"),
        json!([
            {"id":"old","title":"no dir","updated":1},
            {"id":"nul","title":"null dir","updated":2,"directory":null},
            {"id":"other","title":"x","updated":3,"directory":"/elsewhere"},
        ]),
    );
    assert_eq!(ids, vec!["old", "nul"]);
}

#[test]
fn compact_is_unsupported_and_run_shell_needs_bridge() {
    let mut p = ready();
    assert_eq!(
        p.encode(InputId(130), Command::Compact),
        Err(DriverError::Unsupported {
            operation: "compact".into()
        })
    );
    assert_eq!(
        p.encode(
            InputId(131),
            Command::RunShell {
                line: "ls".into(),
                timeout_ms: None
            }
        ),
        Err(DriverError::Unsupported {
            operation: "run_shell".into()
        })
    );

    let mut bridged = ready_with_bridge();
    let step = sent(bridged.encode(
        InputId(132),
        Command::RunShell {
            line: "pwd".into(),
            timeout_ms: None,
        },
    ));
    let params = &w(&step)[0]["params"];
    assert_eq!(params["command"], "run_shell");
    assert_eq!(params["session"], "ses_1");
    assert_eq!(params["shell"], "pwd");
    assert_eq!(params["agent"], "build");
    assert_eq!(params["model"], "opencode/big-pickle");
    assert!(params.get("message_id").is_none());
    assert!(step.events.is_empty());
}

#[test]
fn no_mode_known_refuses_shell() {
    // A session whose configOptions carry no `mode` group: no agent is known, so no shell
    // request may be sent under a guessed agent.
    let mut p = AcpProtocol::with_bridge("wasit-kilo");
    p.start(&SpawnSpec::default());
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"list":{}}}}}"#);
    p.on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"ses_1","configOptions":[{"id":"model","currentValue":"opencode/big-pickle","options":[{"value":"opencode/big-pickle","name":"Big Pickle"}]}]}}"#);
    let err = p
        .encode(
            InputId(140),
            Command::RunShell {
                line: "pwd".into(),
                timeout_ms: None,
            },
        )
        .expect_err("shell must be refused without a known mode");
    match err {
        DriverError::Invalid { detail } => assert!(detail.contains("mode"), "{detail}"),
        other => panic!("expected Invalid, got {other:?}"),
    }
}

#[test]
fn run_shell_timeout_is_rejected() {
    let mut p = ready_with_bridge();
    assert!(matches!(
        p.encode(
            InputId(133),
            Command::RunShell {
                line: "ls".into(),
                timeout_ms: Some(1)
            }
        ),
        Err(DriverError::Invalid { .. })
    ));
}

#[test]
fn shell_result_note_becomes_local_shell_event() {
    let mut p = ready_with_bridge();
    let ev = p
        .on_line(r#"{"jsonrpc":"2.0","method":"_wasit/kilo","params":{"kind":"shell","command":"echo hi","exit":0,"output":"hi\n","truncated":false}}"#)
        .events;
    assert_eq!(
        ev,
        vec![AgentEvent::LocalShell {
            command: "echo hi".into(),
            cwd: None,
            exit_code: Some(0),
            output: "hi\n".into(),
            output_truncated: false,
            origin: LocalShellOrigin::Driver,
        }]
    );
}

#[test]
fn shell_error_note_is_reported() {
    let mut p = ready_with_bridge();
    let ev = p
        .on_line(r#"{"jsonrpc":"2.0","method":"_wasit/kilo","params":{"kind":"shell_error","command":"run_shell","message":"http 500"}}"#)
        .events;
    assert!(matches!(&ev[0], AgentEvent::Notice { message } if message.contains("http 500")));
}

#[test]
fn opencode_flavor_still_runtime_mode() {
    let caps_open = AcpDescriptor {
        flavor: Flavor::OpenCode,
    }
    .capabilities();
    assert_eq!(caps_open.run_shell_mode, RunShellMode::Runtime);
    let caps_kilo = AcpDescriptor {
        flavor: Flavor::Kilo,
    }
    .capabilities();
    assert_eq!(caps_kilo.run_shell_mode, RunShellMode::Native);
}

/// An ACP `diff` content block is a diff part of the call's result; a failed call keeps none.
#[test]
fn acp_diff_blocks_become_diff_parts_of_the_result() {
    let mut p = ready();
    p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"d","title":"edit","kind":"edit","status":"pending","rawInput":{}}}}"#);
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"d","status":"completed","content":[{"type":"diff","path":"/w/a.rs","oldText":"x","newText":"y"},{"type":"diff","path":"/w/n.txt","oldText":null,"newText":"new\n"}]}}}"#).events;
    assert_eq!(
        ev,
        vec![AgentEvent::ToolCallFinished {
            call_id: "d".into(),
            name: "edit".into(),
            ok: true,
            result: Some(json!([
                {"type":"diff","path":"/w/a.rs","oldText":"x","newText":"y"},
                {"type":"diff","path":"/w/n.txt","oldText":null,"newText":"new\n"}
            ])),
            parts: vec![
                ContentPart::Diff {
                    path: "/w/a.rs".into(),
                    old_text: Some("x".into()),
                    new_text: "y".into(),
                    hunk: None,
                },
                ContentPart::Diff {
                    path: "/w/n.txt".into(),
                    old_text: None,
                    new_text: "new\n".into(),
                    hunk: None,
                },
            ],
        }]
    );
    p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"f","title":"edit","kind":"edit","status":"pending","rawInput":{}}}}"#);
    let ev = p.on_line(r#"{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"f","status":"failed","content":[{"type":"diff","path":"/w/a.rs","oldText":"x","newText":"y"}]}}}"#).events;
    assert!(
        matches!(&ev[0], AgentEvent::ToolCallFinished { ok: false, parts, .. } if parts.is_empty())
    );
}

/// The `usage` and `turn_usage` of the `TurnCompleted` of a finished prompt.
fn finished(p: &mut AcpProtocol, input: u64, text: &str, answer: &str) -> (Usage, Option<Usage>) {
    let step = sent(p.encode(InputId(input), Command::prompt(text)));
    let id = w(&step)[0]["id"].clone();
    let step = p.on_line(&answer.replace("ID", &id.to_string()));
    match step
        .events
        .iter()
        .find(|e| matches!(e, AgentEvent::TurnCompleted { .. }))
    {
        Some(AgentEvent::TurnCompleted {
            usage, turn_usage, ..
        }) => (usage.clone(), turn_usage.clone()),
        _ => panic!("no TurnCompleted in {:?}", step.events),
    }
}

/// A prompt result with its own per-prompt tokens (kilo's `usage` of a prompt result is that
/// prompt's, not a running total).
fn prompt_tokens_result(input: u64, output: u64, cached: u64) -> String {
    format!(
        r#"{{"jsonrpc":"2.0","id":ID,"result":{{"stopReason":"end_turn","usage":{{"inputTokens":{input},"outputTokens":{output},"cachedReadTokens":{cached}}}}}}}"#
    )
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-9
}

/// Each prompt's tokens are its own and its cost is what the session cost grew by during it;
/// the cumulative `usage` is the sum of the prompts' tokens and the session's cost.
#[test]
fn turn_usage_is_each_prompts_own_and_sums_to_the_cumulative_usage() {
    let mut p = ready();
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.25,"currency":"USD"}}"#,
    );
    let (u1, t1) = finished(&mut p, 1, "a", &prompt_tokens_result(10, 2, 5));
    assert_eq!(
        (u1.input_tokens, u1.output_tokens, u1.cache_read_tokens),
        (10, 2, 5)
    );
    let t1 = t1.expect("turn 1 usage");
    assert_eq!(
        (t1.input_tokens, t1.output_tokens, t1.cache_read_tokens),
        (10, 2, 5)
    );
    assert!(close(t1.cost_usd, 0.25));

    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":80,"size":200,"cost":{"amount":0.4,"currency":"USD"}}"#,
    );
    let (u2, t2) = finished(&mut p, 2, "b", &prompt_tokens_result(20, 3, 7));
    let t2 = t2.expect("turn 2 usage");
    assert_eq!(
        (t2.input_tokens, t2.output_tokens, t2.cache_read_tokens),
        (20, 3, 7)
    );
    assert!(close(t2.cost_usd, 0.15), "{}", t2.cost_usd);
    assert_eq!(
        (u2.input_tokens, u2.output_tokens, u2.cache_read_tokens),
        (30, 5, 12)
    );
    assert!(close(u2.cost_usd, 0.4));
    assert_eq!(t1.input_tokens + t2.input_tokens, u2.input_tokens);
    assert_eq!(t1.output_tokens + t2.output_tokens, u2.output_tokens);
    assert!(close(t1.cost_usd + t2.cost_usd, u2.cost_usd));
}

/// A loaded session's cost before its first turn is not known from here, so that turn's cost,
/// and with it its usage, is unknown. The turn after it is counted from the cost then known.
#[test]
fn a_loaded_session_has_no_turn_usage_until_its_cost_baseline_is_known() {
    let mut p = loading(SpawnSpec::default());
    p.on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"ses_old","configOptions":[]}}"#);
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.25,"currency":"USD"}}"#,
    );
    let (u1, t1) = finished(&mut p, 1, "a", &prompt_tokens_result(10, 2, 5));
    assert_eq!(t1, None);
    assert!(close(u1.cost_usd, 0.25));
    assert_eq!(u1.input_tokens, 10);

    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":80,"size":200,"cost":{"amount":0.4,"currency":"USD"}}"#,
    );
    let (_, t2) = finished(&mut p, 2, "b", &prompt_tokens_result(20, 3, 7));
    let t2 = t2.expect("counted from the known cost");
    assert_eq!(t2.input_tokens, 20);
    assert!(close(t2.cost_usd, 0.15));
}

/// A new session has spent nothing: its first turn's cost is what the session reported, and a
/// turn whose cost is never reported is free (0.0), not unknown.
#[test]
fn a_new_session_and_an_unpriced_turn_have_known_turn_usage() {
    let mut p = ready();
    let (_, t) = finished(&mut p, 1, "a", &prompt_tokens_result(10, 2, 5));
    let t = t.expect("no cost reported: 0.0 is the answer");
    assert_eq!(t.cost_usd, 0.0);
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.25,"currency":"USD"}}"#,
    );
    let (_, t) = finished(&mut p, 2, "b", &prompt_tokens_result(4, 1, 0));
    assert!(close(t.expect("known").cost_usd, 0.25));
}

/// No usage in the prompt result means no turn usage (the tokens are not known), and the
/// session's cumulative tokens do not move; the next turn still reports its own tokens.
#[test]
fn a_prompt_result_without_usage_has_no_turn_usage() {
    let mut p = ready();
    let (u, t) = finished(
        &mut p,
        1,
        "a",
        r#"{"jsonrpc":"2.0","id":ID,"result":{"stopReason":"end_turn"}}"#,
    );
    assert_eq!(t, None);
    assert_eq!(u.input_tokens, 0);
    let (u, t) = finished(&mut p, 2, "b", &prompt_tokens_result(4, 1, 0));
    assert_eq!(t.expect("own tokens").input_tokens, 4);
    assert_eq!(u.input_tokens, 4);
}

/// A session cost that falls is not a usage: the turn's cost is unknown, not negative.
#[test]
fn a_falling_session_cost_gives_no_negative_turn_usage() {
    let mut p = ready();
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":50,"size":200,"cost":{"amount":0.5,"currency":"USD"}}"#,
    );
    finished(&mut p, 1, "a", &prompt_tokens_result(10, 2, 0));
    cost_update(
        &mut p,
        r#"{"sessionUpdate":"usage_update","used":60,"size":200,"cost":{"amount":0.3,"currency":"USD"}}"#,
    );
    let (_, t) = finished(&mut p, 2, "b", &prompt_tokens_result(10, 2, 0));
    assert_eq!(t, None);
}

/// A tool call's `toolCallId` is its `call_id`, live and replayed alike (the line is the one
/// `reference/kilo/subagent_bg.acp.jsonl` records for a child's glob call).
#[test]
fn a_tool_call_carries_its_tool_call_id_live_and_replayed() {
    let call = r#"{"sessionUpdate":"tool_call","toolCallId":"call_bc9d4c995b294f52","title":"glob","kind":"search","status":"pending","locations":[],"rawInput":{}}"#;
    let mut live = ready();
    let ev = live
        .on_line(&format!(
            r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"ses_1","update":{call}}}}}"#
        ))
        .events;
    let started = AgentEvent::ToolCallStarted {
        name: "glob".into(),
        call_id: "call_bc9d4c995b294f52".into(),
        summary: None,
        kind: Some(ToolKind::Search),
        locations: Vec::new(),
        input: json!({}),
        is_subagent: false,
        subagent_model: None,
        subagent_type: None,
        description: None,
    };
    assert_eq!(ev, vec![started.clone()]);
    let mut p = loading(SpawnSpec::default());
    let ev = p.on_line(&replayed(call)).events;
    assert_eq!(ev, vec![started.earlier(None)]);
}

/// A subagent's user message carries the message id Kilo stores for it. The child is paired with
/// its `task` call first (the tracker holds a child's events until then), as the bridge reports it.
#[test]
fn a_subagents_user_message_carries_its_message_id() {
    let mut p = AcpProtocol::with_bridge("wasit-kilo");
    p.start(&SpawnSpec::default());
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"list":{}}}}}"#);
    p.on_line(SESSION_NEW);
    p.on_line(
        r#"{"jsonrpc":"2.0","method":"_wasit/kilo","params":{"kind":"session.created","session":"ses_c","parent":"ses_1"}}"#,
    );
    p.on_line(
        r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ses_1","update":{"sessionUpdate":"tool_call","toolCallId":"call_t","title":"task","status":"pending"}}}"#,
    );
    let started = p
        .on_line(
            r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ses_1","update":{"sessionUpdate":"tool_call_update","toolCallId":"call_t","status":"in_progress","rawInput":{"description":"probe","subagent_type":"explore"},"rawOutput":{"metadata":{"sessionId":"ses_c"}}}}}"#,
        )
        .events;
    assert!(
        started
            .iter()
            .any(|e| matches!(e, AgentEvent::TaskStarted { task_id, .. } if task_id == "ses_c")),
        "{started:?}"
    );
    let ev = p
        .on_line(
            r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ses_c","update":{"sessionUpdate":"user_message_chunk","messageId":"msg_2110be8fc001ReEXCx05L9Aw4z","content":{"type":"text","text":"probe the files"}}}}"#,
        )
        .events;
    assert!(
        ev.iter().any(|e| matches!(
            e,
            AgentEvent::Scoped { event, .. }
                if matches!(&**event, AgentEvent::UserContent { native_id: Some(id), .. }
                    if id == "msg_2110be8fc001ReEXCx05L9Aw4z")
        )),
        "{ev:?}"
    );
}

/// A bridged session resumed from an earlier process: its load result is answered, and nothing
/// of the earlier process's usage is carried over here.
fn loaded_bridged() -> AcpProtocol {
    let mut p = AcpProtocol::with_bridge("wasit-kilo");
    p.start(&SpawnSpec {
        resume: ResumeMode::Resume("ses_old".into()),
        ..SpawnSpec::default()
    });
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#);
    p.on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"ses_old","configOptions":[]}}"#);
    p
}

/// Kilo's usage report as `usage_update` with its `used` tokens and a USD cost.
fn kilo_usage(used: u64, cost: f64) -> String {
    format!(
        r#"{{"sessionUpdate":"usage_update","used":{used},"size":200,"cost":{{"amount":{cost},"currency":"USD"}}}}"#
    )
}

/// The tokens of a `TurnCompleted`'s `turn_usage` (cost ignored).
fn turn_tokens(turn: &Option<Usage>) -> Option<(u64, u64, u64, u64)> {
    turn.as_ref().map(|t| {
        (
            t.input_tokens,
            t.output_tokens,
            t.cache_read_tokens,
            t.cache_creation_tokens,
        )
    })
}

/// After a reload, the session's cost is Kilo's next reported cumulative figure: it is neither
/// reset to zero nor added to the cost the earlier process had reported.
#[test]
fn reload_keeps_kilos_cumulative_cost() {
    let mut p = ready_with_bridge();
    cost_update(&mut p, &kilo_usage(50, 0.25));
    assert_eq!(finish_turn(&mut p, 1, "a", END_TURN), 0.25);

    let mut p = loaded_bridged();
    cost_update(&mut p, &kilo_usage(80, 0.4));
    assert_eq!(finish_turn(&mut p, 2, "b", END_TURN), 0.4);

    let mut p = loaded_bridged();
    cost_update(&mut p, &kilo_usage(80, 0.4));
    assert_eq!(finish_turn(&mut p, 3, "c", END_TURN), 0.4);
}

/// A reloaded bridged session emits no usage until Kilo reports some: a prompt that finishes
/// first produces no `UsageUpdate` and no turn usage, so nothing replaces a known figure with 0.
#[test]
fn no_usage_before_kilo_reports() {
    let mut p = loaded_bridged();
    let step = sent(p.encode(InputId(1), Command::prompt("a")));
    let id = w(&step)[0]["id"].clone();
    let step = p.on_line(
        &r#"{"jsonrpc":"2.0","id":ID,"result":{"stopReason":"end_turn"}}"#
            .replace("ID", &id.to_string()),
    );
    assert!(
        !step
            .events
            .iter()
            .any(|e| matches!(e, AgentEvent::UsageUpdate { .. })),
        "{:?}",
        step.events
    );
    let turn = step.events.iter().find_map(|e| match e {
        AgentEvent::TurnCompleted { turn_usage, .. } => Some(turn_usage.clone()),
        _ => None,
    });
    assert_eq!(turn, Some(None), "{:?}", step.events);
}

/// A turn ending before any Kilo usage figure reaches us leaves cumulative usage unknown but still
/// reports the turn's own tokens (cost unknown).
#[test]
fn no_turn_usage_cost_before_kilo_reports() {
    let mut p = loaded_bridged();
    let (usage, turn_usage) = finished(&mut p, 1, "a", &prompt_tokens_result(5, 1, 0));

    assert_eq!(usage, Usage::default());
    assert_eq!(turn_usage, None);
}

#[test]
fn unknown_cost_emits_no_turn_usage_nonbridged() {
    let mut p = loading(SpawnSpec::default());
    p.on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"ses_old","configOptions":[]}}"#);
    let (usage, turn_usage) = finished(&mut p, 1, "a", &prompt_tokens_result(5, 1, 0));

    assert_eq!(usage, Usage::default(), "{usage:?}");
    assert_eq!(turn_usage, None);
}

#[test]
fn unknown_cost_emits_no_turn_usage_bridged() {
    let mut p = loaded_bridged();
    let (usage, turn_usage) = finished(&mut p, 1, "a", &prompt_tokens_result(5, 1, 0));

    assert_eq!(usage, Usage::default());
    assert_eq!(turn_usage, None);
}

#[test]
fn unknown_cost_turncompleted_is_json_serializable() {
    let mut p = loaded_bridged();
    let step = sent(p.encode(InputId(1), Command::prompt("a")));
    let id = w(&step)[0]["id"].clone();

    let events = p
        .on_line(&prompt_tokens_result(5, 1, 0).replace("ID", &id.to_string()))
        .events;

    let turn = events.iter().find_map(|e| match e {
        AgentEvent::TurnCompleted {
            usage, turn_usage, ..
        } => Some((usage.clone(), turn_usage.clone(), e)),
        _ => None,
    });
    let (usage, turn_usage, event) = turn.expect("turn completed");

    assert_eq!(usage, Usage::default());
    assert_eq!(turn_usage, None);
    serde_json::to_value(event).expect("event must serialize without NaN");
}

/// A turn's tokens are Kilo's prompt-result `usage` for that turn, exactly, and not a running
/// sum of earlier turns.
#[test]
fn turn_tokens_are_kilos_per_turn_figure() {
    let mut p = ready_with_bridge();
    cost_update(&mut p, &kilo_usage(50, 0.25));
    let (_, t1) = finished(&mut p, 1, "a", &prompt_tokens_result(10, 2, 5));
    assert_eq!(turn_tokens(&t1), Some((10, 2, 5, 0)));

    cost_update(&mut p, &kilo_usage(80, 0.4));
    let (cumulative, t2) = finished(&mut p, 2, "b", &prompt_tokens_result(20, 3, 7));
    assert_eq!(turn_tokens(&t2), Some((20, 3, 7, 0)));
    assert_ne!(cumulative.input_tokens, 30, "turns must not be summed");
}

/// Two process generations: the second process's figures do not include the first's token
/// counts unless Kilo itself reported them in a usage figure.
#[test]
fn cumulative_tokens_never_summed_across_processes() {
    let mut p = ready_with_bridge();
    cost_update(&mut p, &kilo_usage(50, 0.25));
    let (_, t1) = finished(&mut p, 1, "a", &prompt_tokens_result(10, 2, 5));
    assert_eq!(turn_tokens(&t1), Some((10, 2, 5, 0)));

    let mut p = loaded_bridged();
    let (before, t2) = finished(&mut p, 2, "b", &prompt_tokens_result(20, 3, 7));
    assert_eq!(t2, None);
    assert_ne!(
        before.input_tokens, 30,
        "first process's input must not be carried"
    );
    assert_ne!(
        before.output_tokens, 5,
        "first process's output must not be carried"
    );
    assert_ne!(
        before.cache_read_tokens, 12,
        "first process's cache must not be carried"
    );

    cost_update(&mut p, &kilo_usage(110, 0.4));
    let (after, t3) = finished(&mut p, 3, "c", &prompt_tokens_result(4, 1, 0));
    assert_eq!(turn_tokens(&t3), Some((4, 1, 0, 0)));
    assert_ne!(
        after.input_tokens,
        110 + 30 + 4,
        "Wasit must not add counts to Kilo's figure"
    );
}

/// `used` in Kilo's `usage_update` is the live context fill, not cumulative input tokens.
#[test]
fn used_is_context_not_input_tokens() {
    let mut p = ready_with_bridge();
    let step = sent(p.encode(InputId(1), Command::prompt("a")));
    let id = w(&step)[0]["id"].clone();

    let ev = p
        .on_line(&format!(
            r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"update":{}}}}}"#,
            kilo_usage(50, 0.25)
        ))
        .events;

    assert!(matches!(
        &ev[0],
        AgentEvent::UsageUpdate {
            usage,
            context_pct: Some(pct)
        } if usage.input_tokens == 0 && close(*pct as f64, 25.0)
    ));

    let step = p.on_line(&prompt_tokens_result(10, 2, 5).replace("ID", &id.to_string()));
    let (cumulative, _) = step
        .events
        .iter()
        .find_map(|e| match e {
            AgentEvent::TurnCompleted {
                usage, turn_usage, ..
            } => Some((usage.clone(), turn_usage.clone())),
            _ => None,
        })
        .expect("TurnCompleted missing");

    assert_eq!(cumulative.input_tokens, 0);
    assert!(cumulative.cost_usd > 0.0);
}

/// A subagent's usage is its own: it is not added into the parent's cost or tokens.
#[test]
fn subagent_cost_not_added_to_parent() {
    let mut p = ready_with_bridge();
    cost_update(&mut p, &kilo_usage(50, 0.25));
    p.on_line(
        r#"{"jsonrpc":"2.0","method":"_wasit/kilo","params":{"kind":"session.created","session":"ses_c","parent":"ses_1"}}"#,
    );
    let child = p.on_line(&format!(
        r#"{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"ses_c","update":{}}}}}"#,
        kilo_usage(900, 0.9)
    ));
    assert!(
        !child.events.iter().any(|e| matches!(
            e,
            AgentEvent::UsageUpdate { usage, .. } if usage.cost_usd > 0.5
        )),
        "{:?}",
        child.events
    );
    assert_eq!(finish_turn(&mut p, 1, "a", END_TURN), 0.25);

    cost_update(&mut p, &kilo_usage(80, 0.3));
    assert_eq!(finish_turn(&mut p, 2, "b", END_TURN), 0.3);
}

// ── Seeding a loaded conversation's spend from its stored messages ──────────────────────────

fn history_tokens(session: &str, message: &str, model: &str, input: u64, cost: f64) -> String {
    kilo_tokens(session, message, model, input, 1, cost)
        .replace(r#""kind":"tokens""#, r#""kind":"history_tokens""#)
}

/// Loading a conversation asks the bridge for its stored spend; a new one has none to ask for.
#[test]
fn a_loaded_session_asks_the_bridge_to_seed_its_spend() {
    let mut p = AcpProtocol::with_bridge("wasit-kilo");
    p.start(&SpawnSpec {
        resume: ResumeMode::Resume("ses_old".into()),
        ..SpawnSpec::default()
    });
    p.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{}}"#);
    let step = p
        .on_line(r#"{"jsonrpc":"2.0","id":2,"result":{"sessionId":"ses_old","configOptions":[]}}"#);
    let seeds: Vec<Value> = w(&step)
        .into_iter()
        .filter(|l| l["method"] == subagents::METHOD)
        .collect();
    assert_eq!(seeds.len(), 1, "{seeds:?}");
    assert_eq!(seeds[0]["params"]["command"], "seed_spend");
    assert_eq!(seeds[0]["params"]["session"], "ses_old");

    let mut fresh = AcpProtocol::with_bridge("wasit-kilo");
    fresh.start(&SpawnSpec::default());
    fresh.on_line(r#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"list":{}}}}}"#);
    let step = fresh.on_line(SESSION_NEW);
    assert!(
        w(&step)
            .iter()
            .all(|l| l["params"]["command"] != "seed_spend"),
        "a new session has no stored spend"
    );
}

/// Stored messages (the owner's and its subagents') seed the lifetime per-model spend and the
/// total; a stored message that is reported again live (owner or subagent) is counted once.
#[test]
fn stored_spend_seeds_per_model_and_a_message_is_counted_once() {
    let mut p = loaded_bridged();
    p.on_line(&history_tokens("ses_old", "msg_o1", "fake/owner", 100, 1.0));
    p.on_line(&history_tokens("ses_old", "msg_o2", "fake/owner", 10, 0.2));
    p.on_line(&history_tokens("ses_child", "msg_c1", "fake/sub", 40, 0.5));

    // The child is reloaded and streams its stored message again, then a new one.
    let step = p.on_line(
        r#"{"jsonrpc":"2.0","method":"_wasit/kilo","params":{"kind":"session.created","session":"ses_child","parent":"ses_old"}}"#,
    );
    let load_id = w(&step)[0]["id"].as_u64().unwrap();
    p.on_line(&format!(
        r#"{{"jsonrpc":"2.0","id":{load_id},"result":{{}}}}"#
    ));

    let step = sent(p.encode(InputId(2001), Command::prompt("go")));
    let id = prompt_id(&step);
    // The owner's stored message reported live again, with its final figures.
    p.on_line(&kilo_tokens("ses_old", "msg_o2", "fake/owner", 10, 1, 0.2));
    p.on_line(&kilo_tokens("ses_old", "msg_o3", "fake/owner", 5, 1, 0.3));
    p.on_line(&kilo_tokens("ses_child", "msg_c1", "fake/sub", 40, 1, 0.5));
    p.on_line(&kilo_tokens("ses_child", "msg_c2", "fake/sub", 20, 1, 0.25));
    let ev = p.on_line(&prompt_result(id)).events;

    let map = per_model(&ev);
    let owner = &map["fake/owner"];
    assert_eq!(owner.input_tokens, 115);
    assert!((owner.cost_usd - 1.5).abs() < 1e-9, "{owner:?}");
    let sub = &map["fake/sub"];
    assert_eq!(sub.input_tokens, 60);
    assert!((sub.cost_usd - 0.75).abs() < 1e-9, "{sub:?}");

    let total = turn_usage(&ev);
    let per_sum: f64 = map.values().map(|m| m.cost_usd).sum();
    assert!((total.cost_usd - 2.25).abs() < 1e-9, "{total:?}");
    assert!((total.cost_usd - per_sum).abs() < 1e-9);
}

/// The bridge's note and command shapes for seeding round-trip.
#[test]
fn seed_spend_command_and_history_note_parse() {
    let cmd = subagents::Command::SeedSpend {
        session: "ses_old".into(),
    };
    let line = subagents::control_line(&cmd);
    assert_eq!(subagents::parse_control(&line.0), Some(Ok(cmd)));

    let v: Value = serde_json::from_str(&history_tokens("ses_c", "m", "p/x", 7, 0.5)).unwrap();
    match subagents::parse_note(&v["params"]) {
        Some(subagents::Note::HistoryTokens {
            session,
            message,
            model,
            input,
            cost,
            ..
        }) => {
            assert_eq!(
                (session.as_str(), message.as_str(), model.as_str()),
                ("ses_c", "m", "p/x")
            );
            assert_eq!(input, 7);
            assert_eq!(cost, 0.5);
        }
        other => panic!("{other:?}"),
    }
}
