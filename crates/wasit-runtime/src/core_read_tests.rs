//! A connect's reload of the conversation, driven the way a live session drives it: the agent's
//! file is imported again at a second connect (`EarlierChunk` notes), and what the journal lacks
//! is placed by native id. Every test replays its journal into a fresh core and gets the same
//! session back.

use serde_json::json;
use wasit_core::{AgentEvent, GateRequest, HistoryReport, Scope, TurnTrigger, Usage};
use wasit_shim::Kind;

use super::{NativeIdKey, MAX_NATIVE_IDS};
use crate::core_earlier_tests::{appended, plan, reply, storage_sim, Sim};
use crate::note::RuntimeNote;
use crate::wire::SessionEventKind;

/// The id of the item the first connect imported: the journal knows it.
const ANCHOR: &str = "anchor";

/// A first connect that imports one known reply ([`ANCHOR`]) and exits.
fn first_connect() -> (Sim, crate::core::SessionMeta, wasit_core::SpawnSpec) {
    let (mut sim, m, spec) = storage_sim();
    import(&mut sim, vec![reply(ANCHOR, "earlier answer")]);
    sim.exit();
    let mut next = spec;
    next.first_prompt = None;
    (sim, m, next)
}

/// The whole of the agent's file, as one chunk, and the end of the import.
fn import(sim: &mut Sim, events: Vec<AgentEvent>) {
    sim.note(RuntimeNote::EarlierChunk { first: 0, events });
    sim.note(RuntimeNote::EarlierEnd {
        report: HistoryReport::default(),
    });
}

/// A second connect whose import of the agent's file holds `events`. Returns where the
/// session's events stood before the connect.
fn second_connect(sim: &mut Sim, next: &wasit_core::SpawnSpec, events: Vec<AgentEvent>) -> usize {
    let from = sim.events.len();
    sim.start(next, Some(plan()));
    import(sim, events);
    from
}

/// A gate the agent asked for in its own CLI is history by the time a connect reloads it: it is
/// shown as a replayed event, never pending, and the session does not need the human for it.
#[test]
fn replayed_gates_are_inert() {
    let (mut sim, m, next) = first_connect();
    let gate = AgentEvent::GateRequested {
        gate: GateRequest::Question {
            request_id: "g1".into(),
            owner: Default::default(),
            questions: vec![],
        },
    };
    let from = second_connect(
        &mut sim,
        &next,
        vec![
            reply(ANCHOR, "earlier answer"),
            gate.clone().earlier(Some(30)),
        ],
    );
    assert_eq!(appended(&sim, from), vec![gate]);
    assert!(sim.snap().pending_gates.is_empty());
    assert_ne!(sim.snap().phase.name(), "needs_you");
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A turn the reload shows started but not ended (a CLI session cut off) does not make this
/// session busy: no turn, no tool, the phase the connect had.
#[test]
fn replayed_unfinished_turn_leaves_session_idle() {
    let (mut sim, m, next) = first_connect();
    sim.start(&next, Some(plan()));
    let before = sim.snap();
    let from = sim.events.len();
    import(
        &mut sim,
        vec![
            reply(ANCHOR, "earlier answer"),
            AgentEvent::TurnStarted {
                native_turn_id: Some("turn-1".into()),
                input: None,
                trigger: TurnTrigger::Agent,
            }
            .earlier(Some(31)),
            AgentEvent::ToolCallStarted {
                name: "read".into(),
                call_id: "tool-1".into(),
                summary: None,
                kind: None,
                locations: Vec::new(),
                input: json!({"path": "/tmp"}),
                is_subagent: false,
                subagent_model: None,
                subagent_type: None,
                description: None,
            }
            .earlier(Some(32)),
        ],
    );
    assert_eq!(appended(&sim, from).len(), 2);
    let snap = sim.snap();
    assert!(snap.turn.is_none(), "{:?}", snap.turn);
    assert_eq!(snap.phase, before.phase);
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A live turn reported cumulative usage X. A reload that holds a later turn end with the same
/// cumulative usage leaves the session's usage X and its turn count as they were.
#[test]
fn replayed_usage_is_not_counted_twice() {
    let (mut sim, m, spec) = storage_sim();
    import(&mut sim, vec![reply(ANCHOR, "earlier answer")]);
    sim.feed(
        Kind::Out,
        json!(r#"{"type":"system","subtype":"init","session_id":"s1","model":"haiku"}"#),
    );
    sim.feed(
        Kind::Out,
        json!(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","num_turns":1,"total_cost_usd":0.1,"modelUsage":{"haiku":{"inputTokens":7,"outputTokens":3,"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"costUSD":0.1}}}"#
        ),
    );
    let live = sim.snap();
    assert_eq!(live.usage.input_tokens, 7);
    sim.exit();
    let mut next = spec;
    next.first_prompt = None;
    let from = second_connect(
        &mut sim,
        &next,
        vec![
            reply(ANCHOR, "earlier answer"),
            AgentEvent::TurnCompleted {
                end_reason: None,
                was_interrupted: false,
                num_turns: 1,
                usage: Usage {
                    input_tokens: 7,
                    output_tokens: 3,
                    cost_usd: 0.1,
                    ..Usage::default()
                },
                turn_usage: None,
                per_model: Default::default(),
                reply: Some("ok".into()),
                origin: None,
            }
            .earlier(Some(40)),
        ],
    );
    assert_eq!(appended(&sim, from).len(), 1);
    assert_eq!(
        sim.snap().usage,
        live.usage,
        "usage must stay X, not double"
    );
    assert_eq!(sim.snap().turns_completed, live.turns_completed);
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A subagent's message under the same native id as a known message of the main conversation is
/// another item: it is appended, not taken for the known one.
#[test]
fn scoped_ids_do_not_shadow_main_ids() {
    let (mut sim, m, next) = first_connect();
    let scoped = AgentEvent::Scoped {
        scope: Scope {
            call_id: "call-1".into(),
            agent_id: Some("sub".into()),
        },
        event: Box::new(AgentEvent::AssistantDelta {
            text: "scoped".into(),
            message_id: Some(ANCHOR.into()),
        }),
    };
    let from = second_connect(
        &mut sim,
        &next,
        vec![
            reply(ANCHOR, "earlier answer"),
            scoped.clone().earlier(Some(30)),
        ],
    );
    assert_eq!(appended(&sim, from), vec![scoped]);
    assert!(sim.core.known_native_ids.contains(&NativeIdKey {
        scope: Some("call-1".into()),
        id: ANCHOR.into(),
    }));
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// The ids the session knows are bounded: the oldest is forgotten first.
#[test]
fn id_set_is_bounded() {
    let (mut sim, m, _) = storage_sim();
    let replies = (0..=MAX_NATIVE_IDS)
        .map(|i| reply(&format!("id-{i}"), "a"))
        .collect();
    import(&mut sim, replies);
    let key = |i: usize| NativeIdKey {
        scope: None,
        id: format!("id-{i}"),
    };
    let known = &sim.core.known_native_ids;
    assert_eq!(known.len(), MAX_NATIVE_IDS);
    assert_eq!(sim.core.known_native_ids_order.len(), MAX_NATIVE_IDS);
    assert!(!known.contains(&key(0)));
    assert!(known.contains(&key(1)));
    assert!(known.contains(&key(MAX_NATIVE_IDS)));
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// Items beyond the native-id bound are remembered as "accounted for": a reconnect with the
/// whole transcript does not re-emit the evicted prefix.
#[test]
fn evicted_ids_are_not_reemitted_on_reconnect() {
    let (mut sim, m, spec) = storage_sim();
    let total = MAX_NATIVE_IDS + 5;
    let replies: Vec<_> = (0..total)
        .map(|i| reply(&format!("id-{i}"), "earlier answer"))
        .collect();
    import(&mut sim, replies.clone());
    sim.exit();
    let mut next = spec;
    next.first_prompt = None;
    let from = second_connect(&mut sim, &next, replies);
    assert!(appended(&sim, from).is_empty());
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A session found lost while its process ran is not lost once a connect brings the process
/// back and reloads the conversation. (The lost line was cleared by an out-of-band read of the
/// agent's record before; on this path the connect's spawn is what proves the agent alive, and
/// the reload it brings must not mark it lost again.)
#[test]
fn a_stale_lost_is_cleared_by_the_reconnect_and_its_reload() {
    let (mut sim, m, spec) = storage_sim();
    import(&mut sim, vec![reply(ANCHOR, "earlier answer")]);
    sim.mark_lost("shim gone");
    assert_eq!(sim.snap().phase.name(), "lost");
    let mut next = spec;
    next.first_prompt = None;
    let from = second_connect(
        &mut sim,
        &next,
        vec![
            reply(ANCHOR, "earlier answer"),
            reply("m2", "done in the CLI"),
        ],
    );
    assert_ne!(sim.snap().phase.name(), "lost");
    assert!(sim.events[from..]
        .iter()
        .all(|e| !matches!(e.kind, SessionEventKind::Lost { .. })));
    assert_eq!(appended(&sim, from).len(), 1);
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// Work the reload holds after the first known item was done outside this session: the session
/// says when it learned of it. A reload with nothing new says nothing.
#[test]
fn external_activity_is_set_only_when_a_connect_places_new_work() {
    let (mut sim, m, next) = first_connect();
    second_connect(&mut sim, &next, vec![reply(ANCHOR, "earlier answer")]);
    assert_eq!(sim.snap().external_activity_at, None);

    sim.exit();
    second_connect(
        &mut sim,
        &next,
        vec![
            reply(ANCHOR, "earlier answer"),
            reply("m2", "done in the CLI"),
        ],
    );
    let end_t = sim.events.last().map(|e| e.t).expect("events");
    assert_eq!(sim.snap().external_activity_at, Some(end_t));
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}
