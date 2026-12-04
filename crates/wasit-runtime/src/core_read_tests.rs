//! The core's handling of a conversation read from the harness's own record: deduplication
//! against live events, routing older items to earlier history, and replaying newer items as
//! live events so the derived log is a pure function of the journal.

use std::sync::Arc;

use serde_json::json;
use wasit_core::{
    AgentEvent, ConversationItem, DriverDescriptor, GateRequest, HarnessFacts, ResumeMode,
    Revision, Scope, SlashCommandInfo, SpawnSpec, TurnTrigger, Usage,
};
use wasit_shim::{Kind, Record};

use crate::core::{Conversation, Core, Output, SessionMeta};
use crate::note::{EarlierPlan, RuntimeNote};
use crate::wire::{EarlierState, SessionEvent, SessionEventKind, SessionId, SessionSnapshot};

fn meta(driver: &str, spec: &SpawnSpec) -> SessionMeta {
    SessionMeta {
        id: SessionId("aaaaaaaaaaaa".into()),
        driver: driver.into(),
        cwd: None,
        labels: Default::default(),
        created_at_ms: 0,
        display_name: None,
        command: None,
        conversation: Conversation::of_spec(spec),
        forked_from: None,
    }
}

/// A core fed a journal the way a live actor feeds it, remembering everything it said.
struct Sim {
    core: Core,
    seq: u64,
    journal: Vec<Record>,
    events: Vec<SessionEvent>,
    earlier: Vec<SessionEvent>,
    lost_after_seq: Option<u64>,
    lost_reason: Option<String>,
}

impl Sim {
    fn new(desc: Arc<dyn DriverDescriptor>, meta: &SessionMeta) -> Sim {
        Sim {
            core: Core::new(desc, meta),
            seq: 0,
            journal: vec![],
            events: vec![],
            earlier: vec![],
            lost_after_seq: None,
            lost_reason: None,
        }
    }

    fn rec(&mut self, kind: Kind, data: serde_json::Value) -> Output {
        self.seq += 1;
        let r = Record {
            seq: self.seq,
            t: 1_000 + self.seq,
            kind,
            data,
            partial: false,
        };
        self.journal.push(r.clone());
        let out = self.core.apply(&r);
        self.events.extend(out.events.clone());
        self.earlier.extend(out.earlier.clone());
        out
    }

    fn mark_lost(&mut self, reason: &str) -> Vec<SessionEvent> {
        let events = self.core.mark_lost(reason);
        self.events.extend(events.clone());
        self.lost_after_seq = Some(self.seq);
        self.lost_reason = Some(reason.to_string());
        events
    }

    fn note(&mut self, n: RuntimeNote) -> Output {
        self.rec(Kind::Note, n.to_value())
    }

    /// Make `ids` known through the journal: a read of a conversation holding them (as earlier
    /// history, when nothing is known yet). A replay of the journal knows them the same way.
    fn know_by_read(&mut self, ids: &[&str]) {
        let items = ids
            .iter()
            .enumerate()
            .map(|(i, id)| {
                item(
                    id,
                    i as u64 + 1,
                    AgentEvent::AssistantDelta {
                        text: format!("known {id}"),
                        message_id: Some((*id).to_string()),
                    },
                )
            })
            .collect();
        self.note(read_note(items));
    }

    /// Make `id` known through a live line of the agent: an assistant message with that id.
    fn know_by_live_reply(&mut self, id: &str, text: &str) {
        let line = json!({
            "type": "assistant",
            "message": {"id": id, "content": [{"type": "text", "text": text}]},
        })
        .to_string();
        self.rec(Kind::Out, json!(line));
    }

    fn spawn(&mut self) {
        self.rec(Kind::Spawned, json!({"pid": 7, "argv": ["agent"]}));
    }

    fn start(&mut self, spec: &SpawnSpec) -> Output {
        self.spawn();
        self.note(RuntimeNote::Start {
            spec: Box::new(spec.clone()),
            trace: None,
            earlier: None,
        })
    }

    fn snap(&self) -> SessionSnapshot {
        self.core.snapshot().clone()
    }

    /// A fresh core over this journal: the same events, items and snapshot.
    fn assert_replays_exactly(&self, desc: Arc<dyn DriverDescriptor>, meta: &SessionMeta) {
        let mut again = Sim::new(desc, meta);
        for r in &self.journal {
            let out = again.core.apply(r);
            again.events.extend(out.events);
            again.earlier.extend(out.earlier);
            if self.lost_after_seq == Some(r.seq) {
                let events = again
                    .core
                    .mark_lost(self.lost_reason.as_deref().unwrap_or("shim gone"));
                again.events.extend(events);
            }
        }
        assert_eq!(again.events, self.events, "events");
        assert_eq!(again.earlier, self.earlier, "earlier items");
        assert_eq!(again.snap(), self.snap(), "snapshot");
    }
}

fn item(native_id: &str, at_ms: u64, event: AgentEvent) -> ConversationItem {
    ConversationItem {
        native_id: native_id.into(),
        at_ms: Some(at_ms),
        event,
    }
}

fn read_note(items: Vec<ConversationItem>) -> RuntimeNote {
    RuntimeNote::ConversationRead {
        revision: Revision::new("r1"),
        items,
        earlier: None,
        facts: HarnessFacts::default(),
        external: false,
    }
}

fn read_note_with(
    items: Vec<ConversationItem>,
    facts: HarnessFacts,
    external: bool,
) -> RuntimeNote {
    RuntimeNote::ConversationRead {
        revision: Revision::new("r1"),
        items,
        earlier: None,
        facts,
        external,
    }
}

fn claude_spec(resume: ResumeMode) -> SpawnSpec {
    SpawnSpec {
        resume,
        session_id: Some("aaaaaaaaaaaa".into()),
        ..SpawnSpec::default()
    }
}

/// Items the journal never saw, because they happened in another CLI, arrive as earlier history
/// through a conversation read.
#[test]
fn read_pulls_cli_work_the_journal_never_saw() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);
    let out = sim.note(read_note(vec![
        item(
            "m1",
            1,
            AgentEvent::UserMessage {
                text: "hello".into(),
                native_id: None,
            },
        ),
        item(
            "m2",
            2,
            AgentEvent::AssistantDelta {
                text: "hi".into(),
                message_id: Some("m2".into()),
            },
        ),
    ]));
    assert_eq!(out.earlier.len(), 2, "{out:?}");
    assert!(out.events.iter().all(|e| !matches!(
        e.kind,
        SessionEventKind::Agent {
            event: AgentEvent::History { .. }
        }
    )));
    let snap = sim.snap();
    assert_eq!(snap.earlier.items, 2);
    // The source is not agent replay: a read is the runtime's own import of the harness record.
    assert_eq!(snap.earlier.state, EarlierState::Loaded { complete: true });
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A read that arrives after generation 1 (when the old gate would have ignored replays) still
/// applies its items as earlier history.
#[test]
fn read_after_generation_one_still_applies() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);
    sim.rec(Kind::Exited, json!({"code": 0}));
    let mut next = spec.clone();
    next.first_prompt = None;
    sim.start(&next);
    let out = sim.note(read_note(vec![item(
        "m1",
        1,
        AgentEvent::UserMessage {
            text: "earlier".into(),
            native_id: None,
        },
    )]));
    assert_eq!(out.earlier.len(), 1);
    assert_eq!(sim.snap().earlier.items, 1);
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// Live events carry native ids; a read that includes the same item does not duplicate it.
#[test]
fn read_dedupes_items_seen_live() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);
    // A live turn with a message id the read will also report.
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"system","subtype":"init","session_id":"s1","model":"haiku"}"#),
    );
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"assistant","message":{"id":"m2","content":[{"type":"text","text":"live"}]}}"#),
    );
    sim.rec(
        Kind::Out,
        json!(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","num_turns":1}"#
        ),
    );
    let before = sim.events.len();
    let out = sim.note(read_note(vec![
        item(
            "m1",
            1,
            AgentEvent::UserMessage {
                text: "earlier".into(),
                native_id: None,
            },
        ),
        item(
            "m2",
            2,
            AgentEvent::AssistantDelta {
                text: "live".into(),
                message_id: Some("m2".into()),
            },
        ),
    ]));
    // m1 is before the first known item (m2) and goes to earlier history; m2 is skipped.
    assert_eq!(out.earlier.len(), 1);
    assert!(
        out.events
            .iter()
            .all(|e| !matches!(e.kind, SessionEventKind::Agent { .. })),
        "no live events expected: {out:?}"
    );
    assert_eq!(sim.events.len(), before + out.events.len());
    assert_eq!(sim.snap().earlier.items, 1);
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// Items after the first known one are replayed live, not added to earlier history.
#[test]
fn read_items_after_the_known_one_are_replayed_live() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);
    // A live message that establishes a known native id (m2).
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"system","subtype":"init","session_id":"s1","model":"haiku"}"#),
    );
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"assistant","message":{"id":"m2","content":[{"type":"text","text":"live"}]}}"#),
    );
    let before = sim.events.len();
    let out = sim.note(read_note(vec![
        item(
            "m1",
            1,
            AgentEvent::UserMessage {
                text: "earlier".into(),
                native_id: None,
            },
        ),
        item(
            "m2",
            2,
            AgentEvent::AssistantDelta {
                text: "live".into(),
                message_id: Some("m2".into()),
            },
        ),
        item(
            "m3",
            3,
            AgentEvent::AssistantDelta {
                text: "after".into(),
                message_id: Some("m3".into()),
            },
        ),
    ]));
    assert_eq!(out.earlier.len(), 1, "m1 should be earlier history");
    let agent_events: Vec<(bool, &AgentEvent)> = out
        .events
        .iter()
        .filter_map(|e| match &e.kind {
            SessionEventKind::Agent { event } => Some((e.replayed, event)),
            _ => None,
        })
        .collect();
    assert_eq!(agent_events.len(), 1, "m3 should be replayed live: {out:?}");
    assert!(agent_events[0].0, "replayed flag should be set");
    match agent_events[0].1 {
        AgentEvent::AssistantDelta {
            message_id, text, ..
        } => {
            assert_eq!(message_id.as_deref(), Some("m3"));
            assert_eq!(text, "after");
        }
        other => panic!("unexpected event: {other:?}"),
    }
    assert!(out
        .events
        .iter()
        .any(|e| matches!(e.kind, SessionEventKind::Earlier { .. })));
    assert_eq!(sim.events.len(), before + out.events.len());
    assert_eq!(sim.snap().earlier.items, 1);
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// The derived event log after a conversation read equals an offline rebuild from the same
/// journal.
#[test]
fn derived_log_after_read_equals_offline_rebuild() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);
    sim.note(read_note(vec![
        item(
            "m1",
            1,
            AgentEvent::UserMessage {
                text: "one".into(),
                native_id: None,
            },
        ),
        item(
            "m2",
            2,
            AgentEvent::UserMessage {
                text: "two".into(),
                native_id: None,
            },
        ),
    ]));
    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// Replayed gate requests (scoped or not) are inert: no pending gate, no needs-you phase, but
/// events are still replayed.
#[test]
fn history_gates_are_inert() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    // Establish a known native id so the gates are treated as replayed (later items).
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"system","subtype":"init","session_id":"s1","model":"haiku"}"#),
    );
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"assistant","message":{"id":"known","content":[{"type":"text","text":"live"}]}}"#),
    );

    let gate = GateRequest::Question {
        request_id: "g1".into(),
        questions: vec![],
    };
    let scoped_gate = AgentEvent::Scoped {
        scope: Scope {
            call_id: "c1".into(),
            agent_id: Some("sub".into()),
        },
        event: Box::new(AgentEvent::GateRequested {
            gate: GateRequest::Question {
                request_id: "g2".into(),
                questions: vec![],
            },
        }),
    };

    let out = sim.note(read_note(vec![
        item(
            "known",
            1,
            AgentEvent::AssistantDelta {
                text: "again".into(),
                message_id: Some("known".into()),
            },
        ),
        item("g1", 1, AgentEvent::GateRequested { gate }),
        item("g2", 2, scoped_gate),
    ]));

    assert!(
        sim.snap().pending_gates.is_empty(),
        "replayed gates must not pend"
    );
    assert_ne!(
        sim.snap().phase.name(),
        "needs_you",
        "phase must stay non-blocking"
    );

    // Events are replayed, not dropped.
    assert!(out
        .events
        .iter()
        .any(|e| e.replayed && matches!(e.kind, SessionEventKind::Agent { .. })));

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A read clears a stale lost line when the process is still running.
#[test]
fn read_clears_stale_lost_line() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    // Mark lost while the generation is running.
    let lost_events = sim.mark_lost("shim gone");
    assert!(
        lost_events
            .iter()
            .any(|e| matches!(e.kind, SessionEventKind::Lost { .. })),
        "lost was not marked"
    );
    assert_eq!(sim.snap().phase.name(), "lost");

    let out = sim.note(read_note(vec![]));

    assert_ne!(
        sim.snap().phase.name(),
        "lost",
        "lost must be cleared by read"
    );
    assert!(
        out.events
            .iter()
            .all(|e| !matches!(e.kind, SessionEventKind::Lost { .. })),
        "read must not re-emit lost"
    );

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A read never fabricates lost when the session is healthy.
#[test]
fn read_never_marks_lost() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    let out = sim.note(read_note(vec![]));

    assert_ne!(sim.snap().phase.name(), "lost");
    assert!(
        out.events
            .iter()
            .all(|e| !matches!(e.kind, SessionEventKind::Lost { .. })),
        "read must not mark lost"
    );

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// External reads stamp the snapshot's external activity time.
#[test]
fn external_read_sets_external_activity_at() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    sim.note(read_note_with(
        vec![item(
            "m1",
            1,
            AgentEvent::UserMessage {
                text: "external".into(),
                native_id: None,
            },
        )],
        HarnessFacts::default(),
        true,
    ));

    assert_eq!(
        sim.snap().external_activity_at,
        Some(1_003),
        "external activity time set"
    );

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// External reads that apply nothing leave external_activity_at unset.
#[test]
fn external_only_when_new_items_applied() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    sim.note(read_note_with(vec![], HarnessFacts::default(), true));

    assert!(sim.snap().external_activity_at.is_none());

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// Own (non-external) reads leave external_activity_at unset.
#[test]
fn own_read_leaves_external_activity_unset() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    sim.note(read_note_with(vec![], HarnessFacts::default(), false));

    assert!(sim.snap().external_activity_at.is_none());

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// Harness facts override the snapshot's derived fields.
#[test]
fn harness_facts_override_snapshot() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    let facts = HarnessFacts {
        title: Some("new title".into()),
        usage: Some(Usage {
            input_tokens: 7,
            output_tokens: 3,
            ..Usage::default()
        }),
        model: Some("mixtral".into()),
        mode: Some("fast".into()),
        slash_commands: Some(vec![SlashCommandInfo {
            name: "do".into(),
            description: "run".into(),
            argument_hint: "args".into(),
        }]),
    };

    sim.note(read_note_with(vec![], facts.clone(), false));

    let snap = sim.snap();
    let expected_usage = facts.usage.clone().unwrap();
    let expected_slash = facts.slash_commands.clone().unwrap();

    assert_eq!(snap.title.as_deref(), facts.title.as_deref());
    assert_eq!(snap.usage, expected_usage);
    assert_eq!(snap.model.as_deref(), facts.model.as_deref());
    assert_eq!(snap.mode.as_deref(), facts.mode.as_deref());
    assert_eq!(snap.slash_commands, expected_slash);

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

#[test]
fn own_prompt_and_streamed_reply_are_not_duplicated() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    // No driver reports a native id for a prompt it echoes live, so the prompt's id is made
    // known by an earlier journaled read; the reply's id comes from the live stream.
    sim.know_by_read(&["prompt-1-native-id"]);
    sim.know_by_live_reply("reply-1-message-id", "streamed reply");

    let out = sim.note(read_note(vec![
        item(
            "prompt-1-native-id",
            1,
            AgentEvent::UserMessage {
                text: "live prompt".into(),
                native_id: Some("prompt-1-native-id".into()),
            },
        ),
        item(
            "reply-1-message-id",
            2,
            AgentEvent::AssistantDelta {
                text: "streamed reply".into(),
                message_id: Some("reply-1-message-id".into()),
            },
        ),
    ]));

    assert!(out.events.is_empty());
    assert!(out.earlier.is_empty());

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

#[test]
fn scoped_ids_do_not_shadow_main_ids() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    sim.know_by_live_reply("shared-id", "main reply");
    let scope = Scope {
        call_id: "call-1".into(),
        agent_id: Some("sub".into()),
    };

    let out = sim.note(read_note(vec![ConversationItem {
        native_id: "shared-id".into(),
        at_ms: Some(1),
        event: AgentEvent::Scoped {
            scope: scope.clone(),
            event: Box::new(AgentEvent::AssistantDelta {
                text: "scoped event".into(),
                message_id: Some("shared-id".into()),
            }),
        },
    }]));

    assert_eq!(out.events.len(), 1, "scoped item should apply as replayed");
    let e = &out.events[0];
    assert!(e.replayed);
    match &e.kind {
        SessionEventKind::Agent { event } => match event {
            AgentEvent::Scoped { scope: s, event } => {
                assert_eq!(s.call_id, scope.call_id);
                match event.as_ref() {
                    AgentEvent::AssistantDelta {
                        message_id, text, ..
                    } => {
                        assert_eq!(message_id.as_deref(), Some("shared-id"));
                        assert_eq!(text, "scoped event");
                    }
                    other => panic!("unexpected inner event: {other:?}"),
                }
            }
            other => panic!("unexpected agent event: {other:?}"),
        },
        other => panic!("unexpected session event: {other:?}"),
    }
}

#[test]
fn id_set_is_bounded() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    let ids: Vec<String> = (0..=(crate::core::MAX_NATIVE_IDS as u32))
        .map(|i| format!("id-{i}"))
        .collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    sim.know_by_read(&ids);

    assert_eq!(
        sim.core.native_id_count_for_test(),
        crate::core::MAX_NATIVE_IDS
    );
    assert!(
        !sim.core.has_native_id_for_test(None, "id-0"),
        "oldest evicted"
    );
    assert!(
        sim.core
            .has_native_id_for_test(None, &format!("id-{}", crate::core::MAX_NATIVE_IDS)),
        "most recent kept"
    );
}

/// Replayed events that would start a turn or a tool call must not change live state: the
/// session stays idle and no turn/tool is opened.
#[test]
fn replayed_unfinished_turn_leaves_session_idle() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);
    // Complete the handshake so the session is idle before the read.
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"control_response","response":{"request_id":"req_1","subtype":"success","response":{"commands":[],"models":[]}}}"#),
    );
    assert_eq!(sim.snap().phase.name(), "idle");

    // Establish a known native id so the replayed items are treated as "later" (replayed live),
    // not as earlier history.
    sim.know_by_read(&["anchor-turn-started"]);
    assert_eq!(sim.core.native_id_count_for_test(), 1);

    let out = sim.note(read_note(vec![
        item(
            "turn-1",
            1,
            AgentEvent::TurnStarted {
                native_turn_id: Some("turn-1".into()),
                input: None,
                trigger: TurnTrigger::Agent,
            },
        ),
        item(
            "tool-1",
            2,
            AgentEvent::ToolCallStarted {
                name: "read".into(),
                call_id: "tool-1".into(),
                input: serde_json::json!({"path": "/x"}),
                is_subagent: false,
                subagent_model: None,
            },
        ),
    ]));

    let snap = sim.snap();
    assert_eq!(snap.phase.name(), "idle", "phase must stay idle: {snap:?}");
    assert!(
        snap.turn.is_none(),
        "a replayed turn must not open a turn: {snap:?}"
    );
    assert!(
        snap.turn
            .as_ref()
            .map(|t| t.current_tool.as_ref())
            .is_none(),
        "a replayed tool call must not become current: {snap:?}"
    );
    assert!(
        out.events.iter().all(|e| matches!(
            e.kind,
            SessionEventKind::Agent { .. } | SessionEventKind::Phase { .. }
        )),
        "only transcript and possible phase events expected: {out:?}"
    );
    assert!(
        out.events.iter().all(|e| e.replayed),
        "all returned events should be replayed: {out:?}"
    );

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A live turn already reported usage X; a read that replays the same cumulative usage must not
/// make the snapshot usage larger than X.
#[test]
fn replayed_usage_not_double_counted() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    // Live handshake + turn end with cumulative usage X.
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"control_response","response":{"request_id":"req_1","subtype":"success","response":{"commands":[],"models":[]}}}"#),
    );
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"system","subtype":"init","session_id":"s1","model":"haiku"}"#),
    );
    sim.rec(
        Kind::Out,
        json!(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","num_turns":1,"total_cost_usd":0.1,"modelUsage":{"haiku":{"inputTokens":7,"outputTokens":3,"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"costUSD":0.1}}}"#
        ),
    );

    let live_usage = Usage {
        input_tokens: 7,
        output_tokens: 3,
        cost_usd: 0.1,
        ..Usage::default()
    };
    assert_eq!(sim.snap().usage, live_usage);

    // Establish a known native id so the replayed turn-end is treated as "later" and replayed.
    sim.know_by_read(&["anchor-turn-completed"]);

    // A read replays a turn-end/usage event with the same cumulative usage.
    sim.note(read_note_with(
        vec![item(
            "turn-1",
            1,
            AgentEvent::TurnCompleted {
                end_reason: None,
                was_interrupted: false,
                num_turns: 1,
                usage: live_usage.clone(),
                turn_usage: None,
                per_model: Default::default(),
                reply: Some("ok".into()),
                origin: None,
            },
        )],
        HarnessFacts {
            usage: Some(live_usage.clone()),
            ..HarnessFacts::default()
        },
        false,
    ));

    assert_eq!(
        sim.snap().usage,
        live_usage,
        "usage must stay X, not double"
    );
    assert_eq!(
        sim.snap().turns_completed,
        1,
        "live turn count must not increase"
    );

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// When the live session already knows usage X, a harness fact reporting a lower usage is ignored
/// and the live value is kept.
#[test]
fn harness_usage_never_goes_backwards() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    // Live usage X.
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"control_response","response":{"request_id":"req_1","subtype":"success","response":{"commands":[],"models":[]}}}"#),
    );
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"system","subtype":"init","session_id":"s1","model":"haiku"}"#),
    );
    sim.rec(
        Kind::Out,
        json!(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","num_turns":1,"total_cost_usd":0.1,"modelUsage":{"haiku":{"inputTokens":7,"outputTokens":3,"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"costUSD":0.1}}}"#
        ),
    );

    let live_usage = Usage {
        input_tokens: 7,
        output_tokens: 3,
        cost_usd: 0.1,
        ..Usage::default()
    };
    assert_eq!(sim.snap().usage, live_usage);

    // Harness reports a lower cumulative usage in one field.
    let stale = Usage {
        input_tokens: 5,
        output_tokens: 3,
        cost_usd: 0.1,
        ..Usage::default()
    };
    sim.note(read_note_with(
        vec![],
        HarnessFacts {
            usage: Some(stale),
            ..HarnessFacts::default()
        },
        false,
    ));

    assert_eq!(
        sim.snap().usage,
        live_usage,
        "live usage must be kept when facts go backwards"
    );

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A running generation's live title T is not overwritten by a harness fact title U; after the
/// generation exits, a read with U applies it.
#[test]
fn harness_title_does_not_replace_live_title_while_running() {
    let mut spec = claude_spec(ResumeMode::Fresh);
    spec.first_prompt = Some("T".into());
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    // Live handshake opens a turn; the first prompt sets the title T.
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"control_response","response":{"request_id":"req_1","subtype":"success","response":{"commands":[],"models":[]}}}"#),
    );
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"system","subtype":"init","session_id":"s1","model":"haiku"}"#),
    );
    assert_eq!(sim.snap().phase.name(), "working");
    assert_eq!(sim.snap().title.as_deref(), Some("T"));

    // Harness says the title is U while the generation is still running.
    sim.note(read_note_with(
        vec![],
        HarnessFacts {
            title: Some("U".into()),
            ..HarnessFacts::default()
        },
        false,
    ));
    assert_eq!(
        sim.snap().title.as_deref(),
        Some("T"),
        "running title must not be replaced by harness fact"
    );

    // End the generation.
    sim.rec(
        Kind::Out,
        json!(
            r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","num_turns":1}"#
        ),
    );
    sim.rec(Kind::Exited, json!({"code": 0}));
    assert_eq!(sim.snap().phase.name(), "exited");

    // After exit, a read with U sets the title.
    sim.note(read_note_with(
        vec![],
        HarnessFacts {
            title: Some("U".into()),
            ..HarnessFacts::default()
        },
        false,
    ));
    assert_eq!(sim.snap().title.as_deref(), Some("U"));

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// A conversation read that adds earlier items while an import is still running must not close the
/// import: the state stays Loading.
#[test]
fn read_does_not_close_running_import() {
    let spec = claude_spec(ResumeMode::Resume(
        "3b241101-e2bb-4255-8caf-4136c566a962".into(),
    ));
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.spawn();
    sim.note(RuntimeNote::Start {
        spec: Box::new(spec.clone()),
        trace: None,
        earlier: Some(EarlierPlan::Storage {
            path: "/agent/projects/x/id.jsonl".into(),
            len: 1234,
        }),
    });

    assert_eq!(sim.snap().earlier.state, EarlierState::Loading);

    // A read with items before any known id arrives while the import is still loading.
    let out = sim.note(read_note(vec![
        item(
            "m1",
            1,
            AgentEvent::UserMessage {
                text: "earlier".into(),
                native_id: None,
            },
        ),
        item(
            "m2",
            2,
            AgentEvent::AssistantDelta {
                text: "hi".into(),
                message_id: Some("m2".into()),
            },
        ),
    ]));

    assert_eq!(
        sim.snap().earlier.state,
        EarlierState::Loading,
        "import must stay loading: {snap:?}",
        snap = sim.snap()
    );
    assert_eq!(sim.snap().earlier.items, 2, "read items were added");
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e.kind, SessionEventKind::Earlier { .. })),
        "earlier progress event expected: {out:?}"
    );

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

/// When the session is lost while a generation is running, a read that proves the process is still
/// alive clears lost and emits a phase-change event.
#[test]
fn lost_clear_emits_phase_change() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    // Get into a running generation.
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"control_response","response":{"request_id":"req_1","subtype":"success","response":{"commands":[],"models":[]}}}"#),
    );
    sim.rec(
        Kind::Out,
        json!(r#"{"type":"system","subtype":"init","session_id":"s1","model":"haiku"}"#),
    );
    assert_eq!(sim.snap().phase.name(), "working");

    // Mark lost.
    let lost_events = sim.mark_lost("shim gone");
    assert!(lost_events
        .iter()
        .any(|e| matches!(e.kind, SessionEventKind::Lost { .. })));
    assert_eq!(sim.snap().phase.name(), "lost");

    // A read with a live item clears lost and must emit a phase change.
    let out = sim.note(read_note(vec![item(
        "m1",
        1,
        AgentEvent::AssistantDelta {
            text: "still here".into(),
            message_id: Some("m1".into()),
        },
    )]));

    assert_ne!(sim.snap().phase.name(), "lost", "lost must be cleared");
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e.kind, SessionEventKind::Phase { .. })),
        "lost clearing must emit a phase change: {out:?}"
    );

    sim.assert_replays_exactly(wasit_claude::descriptor(), &m);
}

#[test]
fn id_less_items_are_not_applied() {
    let spec = claude_spec(ResumeMode::Fresh);
    let m = meta("claude", &spec);
    let mut sim = Sim::new(wasit_claude::descriptor(), &m);
    sim.start(&spec);

    let out = sim.note(RuntimeNote::ConversationRead {
        revision: Revision::new("r-idless"),
        items: vec![ConversationItem {
            native_id: String::new(),
            at_ms: Some(1),
            event: AgentEvent::UserMessage {
                text: "missing id".into(),
                native_id: None,
            },
        }],
        earlier: None,
        facts: HarnessFacts::default(),
        external: false,
    });

    assert!(out.events.is_empty());
    assert!(out.earlier.is_empty());
    assert_eq!(sim.snap().earlier.gaps.omitted, 1);
    assert_eq!(sim.core.native_id_count_for_test(), 0);
}
