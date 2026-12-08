//! Journals and clients written before tool calls carried `summary`, `kind`, `locations`, and
//! the subagent fields must still deserialize.

use serde_json::json;
use wasit_core::{AgentEvent, GateRequest, ToolKind};

#[test]
fn old_tool_event_json_still_parses() {
    // ToolCallStarted as written before the new fields existed.
    let started: AgentEvent = serde_json::from_value(json!({
        "type": "tool_call_started",
        "name": "Bash",
        "call_id": "c1",
        "input": {"command": "ls"}
    }))
    .expect("old ToolCallStarted parses");
    match started {
        AgentEvent::ToolCallStarted {
            name,
            call_id,
            summary,
            kind,
            locations,
            input,
            is_subagent,
            subagent_model,
            subagent_type,
            description,
        } => {
            assert_eq!(name, "Bash");
            assert_eq!(call_id, "c1");
            assert_eq!(summary, None);
            assert_eq!(kind, None);
            assert!(locations.is_empty());
            assert_eq!(input, json!({"command": "ls"}));
            assert!(!is_subagent);
            assert_eq!(subagent_model, None);
            assert_eq!(subagent_type, None);
            assert_eq!(description, None);
        }
        e => panic!("{e:?}"),
    }

    // ToolCallUpdated as written before the new fields existed.
    let updated: AgentEvent = serde_json::from_value(json!({
        "type": "tool_call_updated",
        "call_id": "c1",
        "name": "Bash"
    }))
    .expect("old ToolCallUpdated parses");
    match updated {
        AgentEvent::ToolCallUpdated {
            summary,
            kind,
            locations,
            ..
        } => {
            assert_eq!(summary, None);
            assert_eq!(kind, None);
            assert!(locations.is_empty());
        }
        e => panic!("{e:?}"),
    }

    // GateRequest::Permission as written before `kind` existed.
    let gate: GateRequest = serde_json::from_value(json!({
        "gate_type": "permission",
        "request_id": "g1",
        "tool_name": "Bash",
        "command": "ls",
        "cwd": "/w",
        "choices": []
    }))
    .expect("old Permission gate parses");
    match gate {
        GateRequest::Permission { kind, .. } => assert_eq!(kind, None),
        g => panic!("{g:?}"),
    }
}

#[test]
fn new_tool_fields_round_trip_and_absent_ones_stay_off_the_wire() {
    let ev = AgentEvent::ToolCallStarted {
        name: "Edit".into(),
        call_id: "c2".into(),
        summary: Some("/w/a.rs".into()),
        kind: Some(ToolKind::Edit),
        locations: vec!["/w/a.rs".into()],
        input: json!({"file_path": "/w/a.rs"}),
        is_subagent: false,
        subagent_model: None,
        subagent_type: None,
        description: None,
    };
    let v = serde_json::to_value(&ev).unwrap();
    assert_eq!(v["kind"], json!("edit"));
    assert_eq!(v["locations"], json!(["/w/a.rs"]));
    assert_eq!(serde_json::from_value::<AgentEvent>(v).unwrap(), ev);

    let bare = AgentEvent::ToolCallStarted {
        name: "Bash".into(),
        call_id: "c3".into(),
        summary: None,
        kind: None,
        locations: vec![],
        input: json!({}),
        is_subagent: false,
        subagent_model: None,
        subagent_type: None,
        description: None,
    };
    let v = serde_json::to_value(&bare).unwrap();
    assert!(v.get("kind").is_none());
    assert!(v.get("locations").is_none());
    assert!(v.get("summary").is_none());
}
