//! Blobs missing from the store are recovered from the journal: one replay restores every blob
//! it meets, concurrent requests share that replay, and each request resolves when its own blob
//! is back, not when the replay ends.

mod common;

use common::*;
use serde_json::json;
use wasit_core::content::{b64_decode, b64_encode};
use wasit_core::{AgentEvent, ContentPart, MediaSource};
use wasit_fake_cli::scenario::{ImageStep, Scenario, Step, ToolStep, Turn};
use wasit_runtime::media::FileReadRequest;
use wasit_runtime::stats::{counters, Counters};
use wasit_runtime::wire::{RuntimeError, SessionEvent, SessionEventKind, SessionId};
use wasit_runtime::SessionManager;

/// Serializes the tests of this file: they read the process-wide replay counter.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Tool calls in the journal between the images (several journal records each).
const GAP: usize = 300;
/// A journal long enough that a replay outlasts a request's wake-up by a wide margin.
const LONG_GAP: usize = 3_000;

fn gap(n: usize) -> Vec<Step> {
    (0..n)
        .map(|i| {
            Step::Tool(ToolStep {
                name: "Read".into(),
                input: json!({"file_path": format!("f{i}.txt")}),
                ..ToolStep::default()
            })
        })
        .collect()
}

fn image(data: &[u8]) -> Step {
    Step::Tool(ToolStep {
        name: "Read".into(),
        input: json!({"file_path": "shot.png"}),
        image: Some(ImageStep {
            mime: Some("image/png".into()),
            path: None,
            data: Some(b64_encode(data)),
        }),
        ..ToolStep::default()
    })
}

/// A PNG that differs from [`png`] by its trailing bytes (so it has its own blob id).
fn other_png(tag: u8) -> Vec<u8> {
    let mut v = png();
    v.push(tag);
    v
}

/// The blob ids of the session's images, in journal order.
fn blob_ids(events: &[SessionEvent]) -> Vec<(String, u64)> {
    events
        .iter()
        .filter_map(|e| match &e.kind {
            SessionEventKind::Agent {
                event: AgentEvent::ToolCallFinished { parts, .. },
            } => Some(parts.iter().filter_map(|p| match p {
                ContentPart::Image {
                    source: MediaSource::Blob { id, size },
                    ..
                } => Some((id.clone(), *size)),
                _ => None,
            })),
            _ => None,
        })
        .flatten()
        .collect()
}

/// A session whose one turn holds two images, `a` then `b`. `early` puts `gap_len` tool calls
/// before `a` and between the images (`b` is the journal's last image); otherwise `gap_len` tool
/// calls come before both, so the images are near the journal's end. Returns the session id and
/// the two blob ids.
async fn record(
    mgr: &SessionManager,
    dir: &std::path::Path,
    early: bool,
    gap_len: usize,
) -> (SessionId, String, String) {
    let (a, b) = (other_png(1), other_png(2));
    let mut steps = Vec::new();
    if !early {
        steps.extend(gap(gap_len));
    }
    steps.push(image(&a));
    steps.push(image(&b));
    let sc = Scenario::builder().turn(Turn { when: None, steps }).build();
    let id = mgr.create(create(dir, "claude", &sc)).await.unwrap().id;
    wait_phase(mgr, &id, "idle").await;
    let mut s = mgr.subscribe(&id, None).await.unwrap();
    mgr.command(&id, wasit_core::Command::prompt("look"))
        .await
        .unwrap();
    let events = until(&mut s, is_turn_completed).await;
    let ids = blob_ids(&events);
    assert_eq!(ids.len(), 2, "two images in the turn");
    assert_eq!(ids[0].1, a.len() as u64);
    assert_eq!(ids[1].1, b.len() as u64);
    drop(s);
    (id, ids[0].0.clone(), ids[1].0.clone())
}

/// Forgets the blobs `ids` of the session's store, so that they are missing, as after a store
/// that was lost. The session keeps running: a restart would append to the journal (the adopted
/// agent's own records), and a later pass would then not cost the same as this one.
async fn forget_blobs(mgr: &SessionManager, dir: &std::path::Path, id: &SessionId, ids: &[&str]) {
    // Every write of the recording is over once these reads return (a read waits for a write in
    // progress), so no write can land after the removal.
    for blob in ids {
        read_blob(mgr, id, blob).await;
    }
    let blobs = dir.join("sessions").join(id.as_str()).join("blobs");
    std::fs::remove_dir_all(&blobs).unwrap();
}

fn read_req(id: &SessionId, blob: &str) -> FileReadRequest {
    FileReadRequest {
        id: id.clone(),
        blob: Some(blob.into()),
        path: None,
        offset: 0,
        length: None,
        outside: false,
    }
}

async fn read_blob(mgr: &SessionManager, id: &SessionId, blob: &str) -> Vec<u8> {
    let c = mgr.file_read(&read_req(id, blob)).await.expect("blob read");
    assert!(c.eof);
    b64_decode(&c.data).unwrap()
}

/// Journal records applied by offline replays since `before`.
fn replayed_since(before: Counters) -> u64 {
    counters().journal_records_replayed - before.journal_records_replayed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_missing_blobs_cost_one_replay() {
    let _serial = SERIAL.lock().await;
    let d = TempDir::new();
    // The images are near the journal's end: were each lookup to replay up to its own blob, the
    // two would cost about two passes.
    let mgr = manager(d.path()).await;
    let (id, a, b) = record(&mgr, d.path(), false, GAP).await;

    // One pass for one missing blob, as the baseline (the last image's lookup).
    forget_blobs(&mgr, d.path(), &id, &[&a, &b]).await;
    let before = counters();
    assert_eq!(read_blob(&mgr, &id, &b).await, other_png(2));
    let one_pass = replayed_since(before);
    assert!(
        one_pass > 0,
        "the lookup replayed nothing: the blob was not missing"
    );

    // Two missing blobs, read one after the other.
    forget_blobs(&mgr, d.path(), &id, &[&a, &b]).await;
    let before = counters();
    assert_eq!(read_blob(&mgr, &id, &a).await, other_png(1));
    assert_eq!(read_blob(&mgr, &id, &b).await, other_png(2));
    let two = replayed_since(before);
    assert!(
        two < one_pass + one_pass / 4,
        "two missing blobs replayed {two} records, one pass is {one_pass}"
    );
    mgr.stop(&id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_requests_share_one_recovery() {
    let _serial = SERIAL.lock().await;
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let (id, a, b) = record(&mgr, d.path(), false, GAP).await;
    forget_blobs(&mgr, d.path(), &id, &[&a, &b]).await;

    let before = counters();
    let (ra, rb) = (read_req(&id, &a), read_req(&id, &b));
    let (x, y, z) = tokio::join!(mgr.file_read(&ra), mgr.file_read(&rb), mgr.file_read(&ra),);
    assert_eq!(b64_decode(&x.unwrap().data).unwrap(), other_png(1));
    assert_eq!(b64_decode(&y.unwrap().data).unwrap(), other_png(2));
    assert_eq!(b64_decode(&z.unwrap().data).unwrap(), other_png(1));
    let shared = replayed_since(before);

    // A single pass covers all of them: about the journal's length, not three times it.
    forget_blobs(&mgr, d.path(), &id, &[&a, &b]).await;
    let before = counters();
    assert_eq!(read_blob(&mgr, &id, &b).await, other_png(2));
    let one_pass = replayed_since(before);
    assert!(
        shared < one_pass + one_pass / 2,
        "three concurrent requests replayed {shared} records, one pass is {one_pass}"
    );
    mgr.stop(&id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiter_resolves_before_replay_ends() {
    let _serial = SERIAL.lock().await;
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    // The first image is at the journal's start, the second at its end.
    let (id, a, b) = record(&mgr, d.path(), true, LONG_GAP).await;
    forget_blobs(&mgr, d.path(), &id, &[&a, &b]).await;

    assert_eq!(read_blob(&mgr, &id, &a).await, other_png(1));
    // The replay is still thousands of records short of the second image, so that image is not
    // stored yet: the first request was resolved by its own blob, not by the end of the replay.
    let blobs = d.path().join("sessions").join(id.as_str()).join("blobs");
    assert!(
        !blobs.join(&b).exists(),
        "the first request waited for the whole replay"
    );
    assert_eq!(read_blob(&mgr, &id, &b).await, other_png(2));
    mgr.stop(&id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_blob_still_errors() {
    let _serial = SERIAL.lock().await;
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let (id, a, b) = record(&mgr, d.path(), true, GAP).await;
    forget_blobs(&mgr, d.path(), &id, &[&a, &b]).await;

    // A well-formed id that no journal record holds.
    let unknown = "0".repeat(64);
    let err = mgr.file_read(&read_req(&id, &unknown)).await.unwrap_err();
    assert!(
        matches!(&err, RuntimeError::InvalidRequest(m) if m.contains("no such blob")),
        "unexpected error: {err:?}"
    );
    // The known blobs still come back after the failed lookup.
    assert_eq!(read_blob(&mgr, &id, &b).await, other_png(2));
    mgr.stop(&id).await.unwrap();
}
