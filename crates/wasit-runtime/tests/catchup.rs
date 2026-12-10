//! Adopting a running session catches up from its journal file, then attaches the shim once for
//! the live tail (design transcript-loading-v2, C2). Real shim, fake CLI.

mod common;

use std::time::Duration;

use common::*;
use wasit_core::Command;
use wasit_fake_cli::scenario::{Scenario, Turn};

const CHUNKS: usize = 40;

fn chunk(i: usize) -> String {
    format!("chunk-{i:03}.")
}

/// A turn that keeps writing for a couple of seconds, so that the shim journals records while
/// the next manager reads the file and attaches.
fn streaming_scenario() -> Scenario {
    let mut turn = Turn::builder();
    for i in 0..CHUNKS {
        turn = turn.say(chunk(i)).sleep_ms(50);
    }
    Scenario::builder()
        .turn(Turn::builder().say("ready"))
        .turn(turn)
        .build()
}

/// The `from_seq` of every `attached` controller event in the session's shim log.
fn attaches(session_dir: &std::path::Path) -> Vec<u64> {
    let text = std::fs::read_to_string(session_dir.join(wasit_shim::LOG_FILE)).unwrap();
    text.lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|v| v["event"] == "attached")
        .filter_map(|v| v["from_seq"].as_u64())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopt_running_session_catches_up_from_file_then_attaches_once() {
    let d = TempDir::new();
    let req = create(d.path(), "claude", &streaming_scenario());
    let id = {
        let mgr = manager(d.path()).await;
        let id = mgr.create(req).await.unwrap().id;
        wait_phase(&mgr, &id, "idle").await;
        mgr.command(&id, Command::prompt("one")).await.unwrap();
        wait_phase(&mgr, &id, "idle").await;
        mgr.command(&id, Command::prompt("stream")).await.unwrap();
        // Let the turn get going, then let go of the shim mid-turn.
        tokio::time::sleep(Duration::from_millis(300)).await;
        id
    };
    let session_dir = d.path().join("sessions").join(id.as_str());
    let before = attaches(&session_dir);

    let mgr = manager(d.path()).await;
    let report = mgr.adopt_all().await.unwrap();
    assert_eq!(report.running, vec![id.clone()]);
    wait_snapshot_within(&mgr, &id, "loaded and idle", Duration::from_secs(30), |s| {
        s.loaded && s.phase.name() == "idle"
    })
    .await;

    // Exactly one attach after the restart, from just past what the file catch-up read.
    let after = attaches(&session_dir)[before.len()..].to_vec();
    assert_eq!(after.len(), 1, "attaches after the restart: {after:?}");
    assert!(after[0] > 1, "attached from the journal's start: {after:?}");
    // The turn was still writing: records the file did not hold came through the attach.
    let journal = std::fs::read_to_string(session_dir.join("journal.ndjson")).unwrap();
    let last: serde_json::Value = serde_json::from_str(journal.lines().last().unwrap()).unwrap();
    assert!(
        last["seq"].as_u64().unwrap() >= after[0],
        "nothing was journaled after the file catch-up (attach from {}, journal ends at {})",
        after[0],
        last["seq"]
    );

    // Every chunk arrived once and in order: those the file held and those journaled live.
    let full = mgr.history(&id, None, 5000).await.unwrap().events;
    assert_monotonic(&full);
    let text = assistant_text(&full);
    let mut at = 0;
    for i in 0..CHUNKS {
        let c = chunk(i);
        assert_eq!(text.matches(&c).count(), 1, "{c} in {text}");
        let pos = text.find(&c).unwrap();
        assert!(pos >= at, "{c} out of order in {text}");
        at = pos;
    }
}
