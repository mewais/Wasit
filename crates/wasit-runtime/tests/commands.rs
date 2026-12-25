//! Command idempotence, de-duplication and replay.

mod common;

use common::*;
use wasit_core::{Command, GateChoice, GateChoiceKind, GateDecision, GateRequest};
use wasit_fake_cli::scenario::{Scenario, Turn};
use wasit_runtime::wire::{
    CommandId, CommandOrigin, CommandOutcome, Done, SessionEventKind, SessionId,
};
use wasit_runtime::SessionManager;

fn origin(client: &str, command_id: &str) -> CommandOrigin {
    CommandOrigin {
        client: Some(client.to_string()),
        command_id: Some(CommandId::new(command_id).unwrap()),
        trace: None,
    }
}

fn gate_request(id: &str) -> GateRequest {
    GateRequest::Handoff {
        request_id: id.into(),
        task_id: "task-1".into(),
        from: "owner".into(),
        to: "worker".into(),
        mode: "consult".into(),
        instruction: "let me in".into(),
        details: serde_json::Value::Null,
        choices: vec![GateChoice::agent(
            "allow_once",
            "Allow once",
            GateChoiceKind::AllowOnce,
        )],
        owner: Default::default(),
    }
}

async fn start_session(mgr: &SessionManager, dir: &std::path::Path) -> SessionId {
    let sc = Scenario::builder()
        .turn(Turn::builder().say("ok").usage(1, 1))
        .build();
    let id = mgr.create(create(dir, "claude", &sc)).await.unwrap().id;
    wait_phase(mgr, &id, "idle").await;
    id
}

fn input_texts(events: &[wasit_runtime::wire::SessionEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match &e.kind {
            SessionEventKind::Input { command, .. } => {
                if let Command::Prompt { text, .. } = command {
                    Some(text.clone())
                } else {
                    None
                }
            }
            _ => None,
        })
        .collect()
}

fn gate_inputs(events: &[wasit_runtime::wire::SessionEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match &e.kind {
            SessionEventKind::Input { command, .. } => {
                if let Command::AnswerGate { request_id, .. } = command {
                    Some(request_id.clone())
                } else {
                    None
                }
            }
            _ => None,
        })
        .collect()
}

// ── ordering ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn interleaved_clients_share_journal_order() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = start_session(&mgr, d.path()).await;

    let mut s1 = mgr.subscribe(&id, None).await.unwrap();
    let mut s2 = mgr.subscribe(&id, None).await.unwrap();

    let (r1, r2) = tokio::join!(
        mgr.command_from(&id, Command::prompt("first"), origin("a", "1")),
        mgr.command_from(&id, Command::prompt("second"), origin("b", "2")),
    );
    for r in [r1.unwrap().outcome, r2.unwrap().outcome] {
        assert!(matches!(r, CommandOutcome::Sent | CommandOutcome::Queued));
    }

    let mut seen1 = Vec::new();
    let mut seen2 = Vec::new();
    while seen1.len() < 2 {
        let e = next(&mut s1).await;
        if let Some(text) = input_texts(std::slice::from_ref(&e)).pop() {
            seen1.push(text);
        }
    }
    while seen2.len() < 2 {
        let e = next(&mut s2).await;
        if let Some(text) = input_texts(std::slice::from_ref(&e)).pop() {
            seen2.push(text);
        }
    }
    assert_eq!(seen1, seen2, "both subscribers must see the same order");
}

// ── de-duplication & replay ────────────────────────────────────────────────

#[tokio::test]
async fn duplicate_command_id_is_replayed_after_restart() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = start_session(&mgr, d.path()).await;
    let mut sub = mgr.subscribe(&id, None).await.unwrap();

    let o = origin("cli", "repeat");
    let first = mgr
        .command_from(&id, Command::prompt("once"), o.clone())
        .await
        .unwrap();
    assert_eq!(first.outcome, CommandOutcome::Sent);
    assert!(!first.replayed);

    let dup = mgr
        .command_from(&id, Command::prompt("twice"), o.clone())
        .await
        .unwrap();
    assert_eq!(dup.outcome, first.outcome);
    assert!(dup.replayed);

    let events = until(&mut sub, is_turn_completed).await;
    assert_eq!(input_texts(&events), vec!["once".to_string()]);
    drop(mgr);

    let mgr = manager(d.path()).await;
    mgr.adopt_all().await.unwrap();
    let mut sub = mgr.subscribe(&id, None).await.unwrap();
    let replay = mgr
        .command_from(&id, Command::prompt("thrice"), o)
        .await
        .unwrap();
    assert_eq!(replay.outcome, CommandOutcome::Sent);
    assert!(replay.replayed);

    let events = until(&mut sub, is_turn_completed).await;
    assert_eq!(input_texts(&events), vec!["once".to_string()]);
}

// ── gates ──────────────────────────────────────────────────────────────────

#[tokio::test]
async fn answering_a_gate_is_idempotent_even_after_restart() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = start_session(&mgr, d.path()).await;

    mgr.raise_gate(&id, gate_request("g-1")).await.unwrap();
    wait_phase(&mgr, &id, "needs_you").await;
    let mut sub = mgr.subscribe(&id, None).await.unwrap();

    let allow = GateDecision::choose("allow_once");
    let ok = mgr
        .command_from(
            &id,
            Command::AnswerGate {
                request_id: "g-1".into(),
                decision: allow.clone(),
            },
            origin("a", "gate-1"),
        )
        .await
        .unwrap();
    assert_eq!(ok.outcome, CommandOutcome::Sent);
    assert!(!ok.replayed);

    let dupe = mgr
        .command_from(
            &id,
            Command::AnswerGate {
                request_id: "g-1".into(),
                decision: allow.clone(),
            },
            origin("b", "gate-2"),
        )
        .await
        .unwrap();
    assert_eq!(dupe.outcome, CommandOutcome::AlreadyAnswered);

    let events = until(&mut sub, |e| {
        matches!(e.kind, SessionEventKind::Input { .. })
    })
    .await;
    let inputs = gate_inputs(&events);
    assert_eq!(inputs, vec!["g-1".to_string()]);
    drop(mgr);

    let mgr = manager(d.path()).await;
    mgr.adopt_all().await.unwrap();
    // Subscribe from the live cursor (skip replay).
    let cursor = mgr.snapshot(&id).unwrap().cursor;
    let mut sub = mgr.subscribe(&id, Some(cursor)).await.unwrap();
    let replay_same = mgr
        .command_from(
            &id,
            Command::AnswerGate {
                request_id: "g-1".into(),
                decision: allow.clone(),
            },
            origin("a", "gate-1"),
        )
        .await
        .unwrap();
    assert_eq!(replay_same.outcome, CommandOutcome::Sent);
    assert!(replay_same.replayed);

    let replay_other = mgr
        .command_from(
            &id,
            Command::AnswerGate {
                request_id: "g-1".into(),
                decision: allow,
            },
            origin("c", "gate-3"),
        )
        .await
        .unwrap();
    assert_eq!(replay_other.outcome, CommandOutcome::AlreadyAnswered);
    assert!(!replay_other.replayed);

    use std::time::{Duration, Instant};
    let deadline = Instant::now() + Duration::from_millis(500);
    loop {
        match tokio::time::timeout(Duration::from_millis(100), sub.next()).await {
            Err(_) => break,
            Ok(None) => break,
            Ok(Some(Ok(ev))) => {
                if let SessionEventKind::Input { .. } = &ev.kind {
                    let ids = gate_inputs(std::slice::from_ref(&ev));
                    if ids != ["g-1".to_string()] {
                        panic!(
                            "unexpected input after replay: {ids:?} replayed={}",
                            ev.replayed
                        );
                    }
                }
            }
            Ok(Some(Err(e))) => panic!("stream error: {e}"),
        }
        if Instant::now() >= deadline {
            break;
        }
    }
}

// ── idempotent management operations ───────────────────────────────────────

#[tokio::test]
async fn management_ops_report_already_on_second_try() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = start_session(&mgr, d.path()).await;

    let interrupt = mgr
        .command_from(&id, Command::Interrupt, origin("cli", "int"))
        .await
        .unwrap();
    assert_eq!(interrupt.outcome, CommandOutcome::Already);

    let stop = mgr.stop(&id).await.unwrap();
    assert_eq!(stop, Done { already: false });
    let stop_again = mgr.stop(&id).await.unwrap();
    assert_eq!(stop_again, Done { already: true });

    let id2 = start_session(&mgr, d.path()).await;
    let rename = mgr.rename(&id2, Some("new-name".into())).await.unwrap();
    assert_eq!(rename, Done { already: false });
    let rename_again = mgr.rename(&id2, Some("new-name".into())).await.unwrap();
    assert_eq!(rename_again, Done { already: true });

    let del = mgr.delete(&id2).await.unwrap();
    assert_eq!(del, Done { already: false });
    let del_again = mgr.delete(&id2).await.unwrap();
    assert_eq!(del_again, Done { already: true });

    let id3 = start_session(&mgr, d.path()).await;
    let cont = mgr.continue_session(&id3).await.unwrap();
    assert!(cont.already);
}
