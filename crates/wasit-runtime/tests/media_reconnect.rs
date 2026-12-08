//! Media in resumed conversations: prompt attachments (on the input event) and the agent's
//! images (blobs) survive reloads, each exactly once.

mod common;

use std::collections::{HashMap, HashSet};

use common::*;
use serde_json::json;
use wasit_core::content::b64_encode;
use wasit_core::{AgentEvent, Attachment, Command, ContentPart, DriverId, MediaSource};
use wasit_fake_cli::scenario::{ImageStep, Scenario, Step, ToolStep, Turn, WriteFileStep};
use wasit_fake_cli::transcript::Writer;
use wasit_runtime::media::AttachmentPut;
use wasit_runtime::wire::{HistoryScope, SessionEvent, SessionEventKind, SessionId};
use wasit_runtime::SessionManager;

/// A manager whose history reading sees the agents' storage where the fakes keep it (as
/// `earlier_history.rs` does): without it a claude/codex reload has no agent file to re-import,
/// and the reload path under test is never exercised.
async fn manager(d: &std::path::Path) -> SessionManager {
    let mut cfg = config(d, timeouts());
    let state = d.join("agent-state");
    for (driver, var, dir) in [
        ("claude", "CLAUDE_CONFIG_DIR", state.join("claude-config")),
        ("codex", "CODEX_HOME", state.join("codex-home")),
    ] {
        cfg.overrides
            .get_mut(&DriverId::new(driver))
            .unwrap()
            .env
            .push((var.into(), dir.to_string_lossy().into_owned()));
    }
    SessionManager::new(cfg).await.unwrap()
}

async fn earlier_all(mgr: &SessionManager, id: &SessionId) -> Vec<SessionEvent> {
    let mut all = Vec::new();
    let mut before = None;
    loop {
        let page = mgr
            .earlier_scoped(id, before, 50, HistoryScope::All)
            .await
            .unwrap();
        let first = page.events.first().map(|e| e.cursor);
        let mut chunk = page.events;
        chunk.extend(std::mem::take(&mut all));
        all = chunk;
        if page.has_more {
            before = first;
        } else {
            break;
        }
    }
    all
}

async fn read_blob(mgr: &SessionManager, id: &SessionId, blob: &str) -> Vec<u8> {
    let r = mgr
        .file_read(&wasit_runtime::media::FileReadRequest {
            id: id.clone(),
            blob: Some(blob.into()),
            path: None,
            offset: 0,
            length: None,
            outside: false,
        })
        .await
        .expect("blob readable");
    assert!(r.eof, "blob read was not complete");
    wasit_core::content::b64_decode(&r.data).unwrap()
}

async fn upload(
    mgr: &SessionManager,
    id: &SessionId,
    upload: &str,
    name: &str,
    data: &[u8],
) -> Attachment {
    let size = data.len() as u64;
    mgr.attachment_put(&AttachmentPut {
        id: id.clone(),
        upload: upload.into(),
        name: name.into(),
        size,
        offset: 0,
        data: b64_encode(data),
        last: true,
    })
    .await
    .unwrap()
    .attachment
    .unwrap()
}

fn scenario(agent_image_b64: &str, file_text: &str) -> Scenario {
    Scenario::builder()
        .turn(Turn {
            when: None,
            steps: vec![
                Step::Tool(ToolStep {
                    name: "Read".into(),
                    input: json!({"file_path": "agent.png"}),
                    result_if_allowed: Some("look".into()),
                    image: Some(ImageStep {
                        mime: Some("image/png".into()),
                        path: None,
                        data: Some(agent_image_b64.into()),
                    }),
                    write_file: Some(WriteFileStep {
                        path: "artifact.txt".into(),
                        content: file_text.into(),
                    }),
                    ..ToolStep::default()
                }),
                Step::Say {
                    text: "done".into(),
                    chunks: None,
                },
            ],
        })
        .build()
}

/// The transcript file the fake claude keeps for `native` (under the test's agent state).
fn claude_transcript(d: &TempDir, native: &str) -> std::path::PathBuf {
    fn walk(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
        for e in std::fs::read_dir(dir).ok()?.flatten() {
            let p = e.path();
            if p.is_dir() {
                if let Some(f) = walk(&p, name) {
                    return Some(f);
                }
            } else if p.file_name().is_some_and(|n| n == name) {
                return Some(p);
            }
        }
        None
    }
    walk(&d.path().join("agent-state"), &format!("{native}.jsonl"))
        .expect("claude transcript of the session")
}

/// A turn done with the claude CLI outside Marsad (after the session stopped): a tool whose
/// result is `image`, appended to the conversation's transcript.
fn claude_outside_turn(d: &TempDir, native: &str, image: &[u8]) {
    let path = claude_transcript(d, native);
    let cwd = std::fs::canonicalize(d.path())
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let mut w = Writer::open(path, native, &cwd);
    w.begin_turn(json!("look at this outside"));
    let input = json!({"file_path": "outside.png"});
    let (call, uuid) = w.tool_use("Read", &input);
    w.tool_result(
        &call,
        json!([{"type":"image","source":{"type":"base64","data":b64_encode(image),
            "media_type":"image/png"}}]),
        false,
        json!({"type":"image"}),
        &uuid,
    );
    w.assistant_text(None, "seen outside");
    w.end_turn();
    w.flush().unwrap();
}

/// Every image the agent's events carry, by blob id, in order.
fn agent_image_blobs(events: &[SessionEvent]) -> Vec<String> {
    let mut out = Vec::new();
    for e in events {
        let SessionEventKind::Agent { event } = &e.kind else {
            continue;
        };
        let event = event.as_history().map_or(event, |(_, inner)| inner);
        let parts = match event {
            AgentEvent::UserContent { parts, .. } | AgentEvent::ToolCallFinished { parts, .. } => {
                parts
            }
            _ => continue,
        };
        for p in parts {
            if let ContentPart::Image { source, .. } = p {
                match source {
                    MediaSource::Blob { id, size } => {
                        assert!(*size > 0);
                        out.push(id.clone());
                    }
                    other => panic!("image not externalised: {other:?}"),
                }
            }
        }
    }
    out
}

/// The attachments of the prompts the session sent (its `input` events).
fn prompt_attachments(events: &[SessionEvent]) -> Vec<Vec<Attachment>> {
    events
        .iter()
        .filter_map(|e| match &e.kind {
            SessionEventKind::Input {
                command: Command::Prompt { attachments, .. },
                ..
            } if !attachments.is_empty() => Some(attachments.clone()),
            _ => None,
        })
        .collect()
}

async fn read_path(mgr: &SessionManager, id: &SessionId, path: &str) -> Vec<u8> {
    let r = mgr
        .file_read(&wasit_runtime::media::FileReadRequest {
            id: id.clone(),
            blob: None,
            path: Some(path.into()),
            offset: 0,
            length: None,
            outside: false,
        })
        .await
        .expect("attachment readable");
    assert!(r.eof, "attachment read was not complete");
    wasit_core::content::b64_decode(&r.data).unwrap()
}

async fn all_events(mgr: &SessionManager, id: &SessionId) -> Vec<SessionEvent> {
    let mut events = mgr.history(id, None, 2000).await.unwrap().events;
    events.extend(earlier_all(mgr, id).await);
    assert_monotonic(&events);
    events
}

/// The prompt's attachments are on its `input` event, exactly once, without bytes, and their
/// stored copies read back as what was uploaded.
async fn check_prompt(
    mgr: &SessionManager,
    id: &SessionId,
    events: &[SessionEvent],
    expected: &[(&Attachment, &[u8])],
) {
    let sent = prompt_attachments(events);
    assert_eq!(
        sent.len(),
        1,
        "the prompt's attachments, exactly once: {sent:?}"
    );
    let sent = &sent[0];
    assert_eq!(sent.len(), expected.len());
    for (att, bytes) in expected {
        let got = sent
            .iter()
            .find(|a| a.name == att.name)
            .unwrap_or_else(|| panic!("attachment {} not on the prompt", att.name));
        assert!(got.data.is_none(), "the input event carries no bytes");
        assert_eq!(&read_path(mgr, id, &got.path).await, bytes);
    }
}

/// The images the agent's events show: exactly `expected`, each once, as blobs.
async fn check_agent_images(
    mgr: &SessionManager,
    id: &SessionId,
    events: &[SessionEvent],
    expected: &[&[u8]],
) -> Vec<String> {
    let blobs = agent_image_blobs(events);
    let set: HashSet<_> = blobs.iter().cloned().collect();
    assert_eq!(blobs.len(), set.len(), "image blobs duplicated: {blobs:?}");
    assert_eq!(blobs.len(), expected.len(), "agent images: {blobs:?}");
    let mut seen: HashMap<Vec<u8>, usize> = HashMap::new();
    for b in &blobs {
        *seen.entry(read_blob(mgr, id, b).await).or_default() += 1;
    }
    for e in expected {
        assert_eq!(seen.get(*e), Some(&1), "an expected agent image is missing");
    }
    blobs
}

// The prompt's own image and file are NOT agent-event blobs: a prompt is the session's `input`
// event (its attachments stored under the session's attachments folder, published without
// bytes), and on a reload the CLI's replayed copy of our own prompt is deduplicated away. So the
// prompt's media is checked on the input event (read through `file.read` by path), and only the
// agent's images are checked as blobs.
async fn media_survives_reload(driver: &str, outside: bool) {
    let d = TempDir::new();
    let user_image = png();
    let mut agent_image = png();
    let tweak = agent_image.len() - 10;
    agent_image[tweak] ^= 1; // distinct bytes from the prompt image.
    let mut outside_image = png();
    outside_image[tweak] ^= 2;
    let file_bytes = b"note from user".to_vec();

    let sc = scenario(&b64_encode(&agent_image), "artifact content");
    let mgr = manager(d.path()).await;
    let req = create(d.path(), driver, &sc);
    let sid = mgr.create(req).await.unwrap().id;
    wait_phase(&mgr, &sid, "idle").await;

    let user_img_att = upload(&mgr, &sid, "up1abcde", "prompt.png", &user_image).await;
    let user_file_att = upload(&mgr, &sid, "up2abcde", "prompt.txt", &file_bytes).await;
    let prompt: [(&Attachment, &[u8]); 2] =
        [(&user_img_att, &user_image), (&user_file_att, &file_bytes)];

    let mut sub = mgr.subscribe(&sid, None).await.unwrap();
    mgr.command(
        &sid,
        Command::Prompt {
            text: "show media".into(),
            attachments: vec![user_img_att.clone(), user_file_att.clone()],
        },
    )
    .await
    .unwrap();
    let _ = until(&mut sub, is_turn_completed).await;
    let native = mgr.snapshot(&sid).unwrap().native_session_id.clone();

    let before = all_events(&mgr, &sid).await;
    check_prompt(&mgr, &sid, &before, &prompt).await;
    let before_blobs = check_agent_images(&mgr, &sid, &before, &[&agent_image]).await;

    mgr.stop(&sid).await.unwrap();
    wait_snapshot(&mgr, &sid, "stopped", |s| !s.phase.is_live()).await;
    drop(sub);
    drop(mgr);

    if outside {
        claude_outside_turn(&d, native.as_deref().expect("a native id"), &outside_image);
    }

    let mgr = manager(d.path()).await;
    mgr.adopt_all().await.unwrap();
    mgr.continue_session(&sid).await.unwrap();
    // The re-import of the agent's file finishes after the handshake (idle); work done outside
    // is placed when it does, and says so by `external_activity_at`.
    let snap = wait_snapshot(&mgr, &sid, "reloaded", |s| {
        s.loaded && s.phase.name() == "idle" && (!outside || s.external_activity_at.is_some())
    })
    .await;
    assert_eq!(
        snap.native_session_id, native,
        "native id changed after reload"
    );

    let events = all_events(&mgr, &sid).await;
    check_prompt(&mgr, &sid, &events, &prompt).await;
    let mut agent: Vec<&[u8]> = vec![&agent_image];
    if outside {
        agent.push(&outside_image);
    }
    let image_set = check_agent_images(&mgr, &sid, &events, &agent).await;
    assert!(
        before_blobs.iter().all(|b| image_set.contains(b)),
        "the agent image changed blob across the reload"
    );

    let needles = [
        b64_encode(&user_image),
        b64_encode(&agent_image),
        b64_encode(&outside_image),
        b64_encode(&file_bytes),
    ];
    let trail = mgr.trail_page(&sid, None, 2000).await.unwrap();
    let events_json = serde_json::to_string(&events).unwrap();
    let trail_json = serde_json::to_string(&trail.entries).unwrap();
    // Not checked in the journal: it is the source of truth that holds the raw CLI lines with
    // their bytes, which is what rebuilds a lost blob store below (see `media.rs`).
    for n in &needles {
        assert!(!events_json.contains(n), "events carried inline data");
        assert!(!trail_json.contains(n), "trail carried inline data");
    }

    // Delete the blob store and ensure the bytes are rebuilt from history.
    drop(mgr);
    let blob_dir = d.path().join("sessions").join(sid.as_str()).join("blobs");
    if blob_dir.exists() {
        std::fs::remove_dir_all(&blob_dir).unwrap();
    }
    let mgr = manager(d.path()).await;
    mgr.adopt_all().await.unwrap();
    let _ = wait_snapshot(&mgr, &sid, "adopted", |s| s.loaded).await;
    for blob in &image_set {
        let rebuilt = read_blob(&mgr, &sid, blob).await;
        assert!(
            agent.contains(&rebuilt.as_slice()),
            "rebuilt blob does not match known data"
        );
    }
    mgr.stop(&sid).await.unwrap();
}

#[tokio::test]
async fn claude_media_survives_reload() {
    media_survives_reload("claude", false).await;
}

#[tokio::test]
async fn codex_media_survives_reload() {
    media_survives_reload("codex", false).await;
}

#[tokio::test]
async fn opencode_media_survives_reload() {
    media_survives_reload("opencode", false).await;
}

#[tokio::test]
async fn kilo_media_survives_reload() {
    media_survives_reload("kilo", false).await;
}

#[tokio::test]
async fn claude_media_done_outside_survives_reload() {
    media_survives_reload("claude", true).await;
}
