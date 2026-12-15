//! `Command::RunShell` (`!`) for a driver whose shell is run by the runtime (claude, through the
//! fake CLI): the command is run by the runtime and journaled as a host-origin `LocalShell`
//! event, its context reaches the next prompt, and it is refused when the session cannot run it.

mod common;

use std::path::Path;

use common::*;
use wasit_core::{AgentEvent, Command, LocalShellOrigin};
use wasit_fake_cli::scenario::Scenario;
use wasit_runtime::wire::{
    CommandError, LocalShellRecord, SessionEvent, SessionEventKind, SessionId,
};
use wasit_runtime::SessionManager;

// ── helpers ─────────────────────────────────────────────────────────────────

async fn idle(mgr: &SessionManager, d: &Path) -> SessionId {
    let id = mgr
        .create(create(d, "claude", &Scenario::default()))
        .await
        .unwrap()
        .id;
    wait_phase(mgr, &id, "idle").await;
    id
}

async fn events(mgr: &SessionManager, id: &SessionId) -> Vec<SessionEvent> {
    mgr.history(id, None, 2000).await.unwrap().events
}

/// The `LocalShell` events of a session, in journal order.
fn local_shells(evs: &[SessionEvent]) -> Vec<&SessionEvent> {
    evs.iter()
        .filter(|e| is_agent(e, |a| matches!(a, AgentEvent::LocalShell { .. })))
        .collect()
}

/// The prompt text the transcript recorded for each user input, in order.
fn prompt_inputs(evs: &[SessionEvent]) -> Vec<String> {
    evs.iter()
        .filter_map(|e| match &e.kind {
            SessionEventKind::Input {
                command: Command::Prompt { text, .. },
                ..
            } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

/// Run `line` through `!` and wait until its result is journaled (the command is answered once
/// the note is applied, so the event is in the history when this returns).
async fn run_shell(mgr: &SessionManager, id: &SessionId, line: &str) {
    mgr.command(
        id,
        Command::RunShell {
            line: line.into(),
            timeout_ms: None,
        },
    )
    .await
    .unwrap();
}

// ── tests ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn runtime_shell_is_journaled_and_replays() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = idle(&mgr, d.path()).await;

    run_shell(&mgr, &id, "echo replayed").await;
    let before = events(&mgr, &id).await;
    let shells = local_shells(&before);
    assert_eq!(shells.len(), 1, "{before:#?}");
    match &shells[0].kind {
        SessionEventKind::Agent {
            event:
                AgentEvent::LocalShell {
                    command,
                    exit_code,
                    output,
                    output_truncated,
                    origin,
                    ..
                },
        } => {
            assert_eq!(command, "echo replayed");
            assert_eq!(*exit_code, Some(0));
            assert_eq!(output.trim(), "replayed");
            assert!(!output_truncated);
            assert_eq!(*origin, LocalShellOrigin::Host);
        }
        other => panic!("not a LocalShell event: {other:?}"),
    }
    let shell_event = shells[0].clone();

    // Stop, then reopen the data directory: the same event comes back at the same cursor.
    mgr.stop(&id).await.unwrap();
    wait_snapshot(&mgr, &id, "exit", |s| !s.phase.is_live()).await;
    drop(mgr);
    let mgr = manager(d.path()).await;
    mgr.adopt_all().await.unwrap();
    wait_snapshot(&mgr, &id, "reloaded", |s| s.loaded).await;

    let after = events(&mgr, &id).await;
    let replayed = local_shells(&after);
    assert_eq!(replayed.len(), 1, "{after:#?}");
    assert_eq!(replayed[0], &shell_event, "same event");
    assert_eq!(replayed[0].cursor, shell_event.cursor, "same cursor");
}

/// The exit code of a successful runtime-run shell command is recorded.
#[tokio::test]
async fn runtime_shell_exit_code_is_kept() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = idle(&mgr, d.path()).await;

    run_shell(&mgr, &id, "true").await;

    let evs = events(&mgr, &id).await;
    let shells = local_shells(&evs);
    assert_eq!(shells.len(), 1, "{evs:#?}");
    match &shells[0].kind {
        SessionEventKind::Agent {
            event: AgentEvent::LocalShell { exit_code, .. },
        } => assert_eq!(*exit_code, Some(0)),
        other => panic!("not a LocalShell event: {other:?}"),
    }
}

#[tokio::test]
async fn runtime_shell_output_is_capped() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = idle(&mgr, d.path()).await;
    let cap = LocalShellRecord::OUTPUT_MAX;

    // More output than the cap: `yes` writes until head has read cap+1000 bytes.
    run_shell(&mgr, &id, &format!("yes | head -c {}", cap + 1000)).await;

    let evs = events(&mgr, &id).await;
    let shells = local_shells(&evs);
    assert_eq!(shells.len(), 1, "{evs:#?}");
    match &shells[0].kind {
        SessionEventKind::Agent {
            event:
                AgentEvent::LocalShell {
                    output,
                    output_truncated,
                    exit_code,
                    ..
                },
        } => {
            assert_eq!(output.len(), cap, "output is cut to the cap");
            assert!(output_truncated, "the cut is reported");
            assert_eq!(*exit_code, Some(0), "head exits normally");
        }
        other => panic!("not a LocalShell event: {other:?}"),
    }
}

#[tokio::test]
async fn shell_context_reaches_next_prompt() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = idle(&mgr, d.path()).await;

    run_shell(&mgr, &id, "echo ctx-marker").await;

    // The fake CLI echoes the prompt it received, so the reply shows what the agent was sent.
    let mut s = mgr.subscribe(&id, None).await.unwrap();
    mgr.command(&id, Command::prompt("the real question"))
        .await
        .unwrap();
    let turn_events = until(&mut s, is_turn_completed).await;
    let reply = assistant_text(&turn_events);
    assert!(
        reply.contains("The user ran these shell commands before this message:"),
        "{reply}"
    );
    assert!(reply.contains("$ echo ctx-marker"), "{reply}");
    assert!(reply.contains("[exit 0]"), "{reply}");
    assert!(reply.contains("the real question"), "{reply}");

    // The transcript keeps the user's original text, not the context block.
    let evs = events(&mgr, &id).await;
    assert_eq!(prompt_inputs(&evs), vec!["the real question".to_string()]);
}

#[tokio::test]
async fn ended_session_refuses_shell() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = idle(&mgr, d.path()).await;

    mgr.stop(&id).await.unwrap();
    wait_snapshot(&mgr, &id, "exit", |s| !s.phase.is_live()).await;

    let err = mgr
        .command(
            &id,
            Command::RunShell {
                line: "echo late".into(),
                timeout_ms: None,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, CommandError::NotRunning { .. }), "{err:?}");
    assert!(local_shells(&events(&mgr, &id).await).is_empty());
}

#[tokio::test]
async fn blank_shell_line_is_refused() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = idle(&mgr, d.path()).await;

    for line in ["", "   \t "] {
        let err = mgr
            .command(
                &id,
                Command::RunShell {
                    line: line.into(),
                    timeout_ms: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            err,
            CommandError::Invalid {
                reason: "the command is empty".into()
            },
            "line {line:?}"
        );
    }
    assert!(local_shells(&events(&mgr, &id).await).is_empty());
}

/// A driver that runs `!` natively (codex, through the fake CLI) receives the command: codex
/// reports it as its own `userShell` tool call, and the runtime runs nothing on the host.
#[tokio::test]
async fn native_shell_goes_to_the_driver() {
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = mgr
        .create(create(d.path(), "codex", &Scenario::default()))
        .await
        .unwrap()
        .id;
    wait_phase(&mgr, &id, "idle").await;
    let mut s = mgr.subscribe(&id, None).await.unwrap();

    // Run on the host, this would create the marker; the fake codex does not run it.
    let marker = d.path().join("host-ran-it");
    let line = format!("touch {}", marker.display());
    run_shell(&mgr, &id, &line).await;

    until(&mut s, |e| {
        is_agent(e, |a| {
            matches!(a, AgentEvent::ToolCallStarted { name, input, .. }
                if *name == line && input["source"] == "userShell")
        })
    })
    .await;
    assert!(!marker.exists(), "the runtime ran the command on the host");
    let evs = events(&mgr, &id).await;
    assert!(
        !evs.iter().any(|e| is_agent(e, |a| matches!(
            a,
            AgentEvent::LocalShell {
                origin: LocalShellOrigin::Host,
                ..
            }
        ))),
        "a host-origin local shell was journaled"
    );
}
