//! Foreign sessions: a daemon on node A lists node B's sessions on the shared home
//! (`machines/<key>/sessions`) read-only, from their durable files alone (real shims, fake CLI;
//! temporary homes only). APIs covered here: foreign `SessionManager::continue_session_with`
//! (including `takeover`) and the handling of sealed vs. unsealed derived logs when a stopped
//! session is continued elsewhere.

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use common::*;
use wasit_core::Command;
use wasit_fake_cli::scenario::Scenario;
use wasit_runtime::wire::{
    CommandError, HistoryScope, NodeIdentity, Placement, RuntimeError, SessionId, SessionNode,
};
use wasit_runtime::SessionManager;

fn node(key: &str) -> NodeIdentity {
    NodeIdentity {
        key: key.into(),
        hostname: format!("host-{key}"),
        boot_id: Some("boot-1".into()),
    }
}

/// A shared home with two nodes' data directories: `machines/a` and `machines/b`.
struct Home {
    _tmp: TempDir,
    a: PathBuf,
    b: PathBuf,
}

fn home() -> Home {
    let tmp = TempDir::new();
    let a = tmp.path().join("machines").join("a");
    let b = tmp.path().join("machines").join("b");
    std::fs::create_dir_all(&a).unwrap();
    std::fs::create_dir_all(&b).unwrap();
    Home { _tmp: tmp, a, b }
}

async fn manager_on(dir: &Path, key: &str) -> SessionManager {
    manager_with(config(dir, timeouts()), key).await
}

async fn manager_with(mut cfg: wasit_runtime::RuntimeConfig, key: &str) -> SessionManager {
    cfg.node = Some(node(key));
    let m = SessionManager::new(cfg).await.unwrap();
    m.adopt_all().await.unwrap();
    m
}

async fn idle_session(mgr: &SessionManager, dir: &Path) -> SessionId {
    let id = mgr
        .create(create(dir, "codex", &Scenario::default()))
        .await
        .unwrap()
        .id;
    wait_phase(mgr, &id, "idle").await;
    id
}

/// A session of node B that ran and stopped there, its log sealed.
async fn stopped_session(mgr: &SessionManager, dir: &Path) -> SessionId {
    let id = idle_session(mgr, dir).await;
    mgr.stop(&id).await.unwrap();
    wait_snapshot(mgr, &id, "exited", |s| !s.phase.is_live()).await;
    mgr.close_log(&id).await.unwrap();
    id
}

async fn listed(mgr: &SessionManager, id: &SessionId) -> wasit_runtime::wire::SessionSnapshot {
    mgr.refresh_foreign().await;
    mgr.list()
        .into_iter()
        .find(|s| &s.id == id)
        .unwrap_or_else(|| panic!("{id} not listed"))
}

/// Every file and directory under `root`: its bytes (files), length and modification time.
fn tree(root: &Path) -> BTreeMap<PathBuf, (Option<Vec<u8>>, u64, SystemTime)> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir).unwrap() {
            let e = e.unwrap();
            let p = e.path();
            let m = std::fs::symlink_metadata(&p).unwrap();
            let bytes = if m.is_file() {
                Some(std::fs::read(&p).unwrap())
            } else {
                None
            };
            if m.is_dir() {
                stack.push(p.clone());
            }
            out.insert(p, (bytes, m.len(), m.modified().unwrap()));
        }
    }
    out
}

/// Rewrite the last `exited` record of `session_dir`'s journal so it is complete, and drop the
/// seal from `derived/meta.json`: the next scan reads it as an unsealed, unverdict session that
/// stopped elsewhere.
fn unseal_stopped_session(session_dir: &Path) {
    let journal = session_dir.join("journal.ndjson");
    let mut lines: Vec<String> = std::fs::read_to_string(&journal)
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect();
    let last: serde_json::Value =
        serde_json::from_str(lines.pop().expect("journal not empty").as_str()).unwrap();
    assert_eq!(last["kind"], "exited", "{last}");
    lines.push(serde_json::to_string(&last).unwrap());
    let mut out = lines.join("\n");
    out.push('\n');
    std::fs::write(journal, out).unwrap();

    let meta = session_dir.join("derived").join("meta.json");
    let mut v: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&meta).unwrap()).expect("derived/meta.json");
    v["seal"] = serde_json::Value::Null;
    std::fs::write(&meta, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

/// Remove every stored native id from `session.json` (both the field and the spawn spec's copy).
fn strip_native_id(session_dir: &Path) {
    let session = session_dir.join("session.json");
    let mut v: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&session).unwrap()).unwrap();
    v["native_session_id"] = serde_json::Value::Null;
    if let Some(spec) = v.get_mut("spec") {
        spec["native_session_id"] = serde_json::Value::Null;
    }
    std::fs::write(&session, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

/// Force a sealed, explicit verdict into the snapshot stored in `derived/meta.json`.
fn seal_not_continuable(session_dir: &Path, verdict: &str) {
    let meta = session_dir.join("derived").join("meta.json");
    let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&meta).unwrap()).unwrap();
    let snap = v
        .get_mut("seal")
        .and_then(|s| s.get_mut("snapshot"))
        .and_then(|s| s.as_object_mut())
        .expect("sealed snapshot");
    snap.insert("continuable".into(), serde_json::Value::Bool(false));
    snap.insert(
        "not_continuable".into(),
        serde_json::Value::String(verdict.to_string()),
    );
    std::fs::write(&meta, serde_json::to_vec_pretty(&v).unwrap()).unwrap();
}

#[tokio::test]
async fn foreign_stopped_session_listed_as_stopped() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_session(&b, &h.b).await;
    drop(b);

    let a = manager_on(&h.a, "a").await;
    let s = listed(&a, &id).await;
    assert_eq!(s.placement, Placement::StoppedElsewhere);
    assert_eq!(
        s.node,
        Some(SessionNode {
            key: "b".into(),
            hostname: Some("host-b".into())
        })
    );
    assert!(!s.phase.is_live(), "{:?}", s.phase);
    assert!(!s.continuable);
    assert_eq!(
        a.snapshot(&id).unwrap().placement,
        Placement::StoppedElsewhere
    );
    // The wire carries it.
    let v = serde_json::to_value(&s).unwrap();
    assert_eq!(v["placement"], "stopped_elsewhere");
    assert_eq!(v["node"]["hostname"], "host-b");
}

#[tokio::test]
async fn foreign_running_session_listed_elsewhere_with_node() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = idle_session(&b, &h.b).await;

    let a = manager_on(&h.a, "a").await;
    let s = listed(&a, &id).await;
    assert_eq!(s.placement, Placement::Elsewhere);
    assert_eq!(s.node.as_ref().unwrap().hostname.as_deref(), Some("host-b"));
    assert_eq!(s.node.as_ref().unwrap().key, "b");
    assert_eq!(s.pid, None);
    assert!(!s.continuable && !s.can_interrupt);
    // A's own sessions stay local, and B's are not A's.
    let own = idle_session(&a, &h.a).await;
    let mine = listed(&a, &own).await;
    assert_eq!(mine.placement, Placement::Local);
    assert_eq!(mine.node, None);
    assert!(serde_json::to_value(&mine)
        .unwrap()
        .get("placement")
        .is_none());
    a.delete(&own).await.unwrap();
    b.delete(&id).await.unwrap();
}

#[tokio::test]
async fn sibling_dir_never_written() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let stopped = stopped_session(&b, &h.b).await;
    let no_log = stopped_session(&b, &h.b).await;
    let running = idle_session(&b, &h.b).await;
    // A session whose derived log is missing (an older build, or never read on its node).
    std::fs::remove_dir_all(h.b.join("sessions").join(no_log.as_str()).join("derived")).unwrap();
    // B's daemon is gone; its running session's shim stays (as on a node A cannot reach).
    drop(b);
    // B's last writes (its session.json writer, the shim's log) finish on their own: wait until
    // the tree is quiet, so what changes afterwards can only be A's doing.
    let mut before = tree(&h.b);
    for _ in 0..50 {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let now = tree(&h.b);
        if now == before {
            break;
        }
        before = now;
    }

    let a = manager_on(&h.a, "a").await;
    // A continue of a stopped session is a hand-over: its one write is checked by
    // `continue_stopped_foreign_session_moves_it`. Of a running one it is refused.
    let _ = a.continue_session(&running).await;
    for id in [&stopped, &no_log, &running] {
        listed(&a, id).await;
        let _ = a.snapshot(id);
        let _ = a.history(id, None, 50).await;
        let _ = a.command(id, Command::prompt("hi")).await;
        let _ = a.command(id, Command::Interrupt).await;
        let _ = a.stop(id).await;
        let _ = a.rename(id, Some("x".into())).await;
        let _ = a.delete(id).await;
    }
    let missing = a.history(&no_log, None, 50).await.unwrap_err();
    assert!(missing.to_string().contains("no event log"), "{missing}");
    drop(a);

    let after = tree(&h.b);
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>()
    );
    for (p, b) in &before {
        assert!(
            after[p] == *b,
            "{} changed ({:?} -> {:?}; stopped {stopped}, no log {no_log}, running {running})",
            p.display(),
            (b.1, b.2),
            (after[p].1, after[p].2)
        );
    }

    // Clean up the shim that kept running.
    let b = manager_on(&h.b, "b").await;
    b.delete(&running).await.unwrap();
}

#[tokio::test]
async fn foreign_history_readable() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_session(&b, &h.b).await;
    let owned = b.history(&id, None, 500).await.unwrap();
    assert!(!owned.events.is_empty());
    drop(b);

    let a = manager_on(&h.a, "a").await;
    let read = a.history(&id, None, 500).await.unwrap();
    assert_eq!(read.events, owned.events);
    assert_eq!(read.has_more, owned.has_more);
    assert!(read.epoch.is_some());
    // Paging back works as on the owner.
    let last = owned.events.last().unwrap().cursor;
    let older = a
        .history_scoped(&id, Some(last), 1, HistoryScope::All)
        .await
        .unwrap();
    assert_eq!(older.events.len(), 1);
    assert!(older.events[0].cursor < last);
}

#[tokio::test]
async fn commands_on_foreign_session_refused() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let running = idle_session(&b, &h.b).await;
    let stopped = stopped_session(&b, &h.b).await;

    // A fresh daemon that never listed: naming the session is enough to find it.
    let a = manager_on(&h.a, "a").await;
    match a.command(&running, Command::prompt("hi")).await {
        Err(CommandError::Rejected { reason }) => {
            assert!(reason.contains("runs on host-b"), "{reason}");
            assert!(reason.contains("switch to that node"), "{reason}");
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(
        a.command(&running, Command::Interrupt).await,
        Err(CommandError::Rejected { .. })
    ));
    for r in [
        a.stop(&running).await.map(|_| ()),
        a.continue_session(&running).await.map(|_| ()),
        a.rename(&stopped, Some("x".into())).await.map(|_| ()),
        a.delete(&stopped).await.map(|_| ()),
    ] {
        match r {
            Err(RuntimeError::InvalidState(reason)) => {
                assert!(reason.contains("host-b"), "{reason}");
                assert!(reason.contains("switch to that node"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
    }
    match a.rename(&stopped, Some("x".into())).await {
        Err(RuntimeError::InvalidState(reason)) => {
            assert!(reason.contains("stopped on host-b"), "{reason}")
        }
        other => panic!("{other:?}"),
    }
    // Nothing happened to the session on its node.
    assert!(b.snapshot(&running).unwrap().phase.is_live());
    assert!(b.snapshot(&stopped).is_ok());
    b.delete(&running).await.unwrap();
}

/// A session of node B that stopped there and can be resumed (opencode resumes a conversation
/// that was never prompted).
async fn stopped_resumable(mgr: &SessionManager, dir: &Path) -> SessionId {
    stopped_continuable(mgr, dir, "opencode").await
}

/// A session of `driver` that ran and stopped on the node of `mgr`, continuable there.
async fn stopped_continuable(mgr: &SessionManager, dir: &Path, driver: &str) -> SessionId {
    let id = mgr
        .create(create(dir, driver, &Scenario::default()))
        .await
        .unwrap()
        .id;
    wait_phase(mgr, &id, "idle").await;
    mgr.stop(&id).await.unwrap();
    let s = wait_snapshot(mgr, &id, "exited", |s| !s.phase.is_live()).await;
    assert!(s.continuable, "{:?}", s.not_continuable);
    mgr.close_log(&id).await.unwrap();
    id
}

/// The tests' fake agent keeps its conversations under each data directory; a real agent's
/// storage is in the shared home. Copy B's to A, as node A would see it.
fn share_agent_state(from: &Path, to: &Path) {
    let (from, to) = (from.join("agent-state"), to.join("agent-state"));
    if !from.exists() {
        return; // the agent stored nothing
    }
    let mut stack = vec![PathBuf::new()];
    while let Some(rel) = stack.pop() {
        std::fs::create_dir_all(to.join(&rel)).unwrap();
        for e in std::fs::read_dir(from.join(&rel)).unwrap() {
            let e = e.unwrap();
            let r = rel.join(e.file_name());
            if e.file_type().unwrap().is_dir() {
                stack.push(r);
            } else {
                std::fs::copy(e.path(), to.join(&r)).unwrap();
            }
        }
    }
}

/// Every path under `root`, relative.
fn paths(root: &Path) -> Vec<PathBuf> {
    tree(root)
        .into_keys()
        .map(|p| p.strip_prefix(root).unwrap().to_path_buf())
        .collect()
}

#[tokio::test]
async fn continue_stopped_foreign_session_moves_it() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_resumable(&b, &h.b).await;
    let native = b.snapshot(&id).unwrap().native_session_id.unwrap();
    drop(b);
    let old_dir = h.b.join("sessions").join(id.as_str());
    // B's last writes finish on their own (see `sibling_dir_never_written`).
    let mut before = tree(&old_dir);
    for _ in 0..50 {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let now = tree(&old_dir);
        if now == before {
            break;
        }
        before = now;
    }

    share_agent_state(&h.b, &h.a);
    let a = manager_on(&h.a, "a").await;
    let reply = a.continue_session(&id).await.unwrap();
    let moved = reply.moved_to.expect("continued as a new session here");
    assert_eq!(moved.key, "a");
    assert_eq!(moved.hostname, "host-a");
    assert_ne!(moved.id, id);
    // The new session is A's and resumes the same conversation.
    assert!(h.a.join("sessions").join(moved.id.as_str()).is_dir());
    let new = wait_phase(&a, &moved.id, "idle").await;
    assert_eq!(new.placement, Placement::Local);
    assert_eq!(new.native_session_id.as_deref(), Some(native.as_str()));

    // The old session reads as a closed stub naming its successor.
    let stub = listed(&a, &id).await;
    assert_eq!(stub.moved_to.as_ref(), Some(&moved));
    assert!(!stub.continuable);
    assert_eq!(
        serde_json::to_value(&stub).unwrap()["moved_to"]["hostname"],
        "host-a"
    );
    match a.continue_session(&id).await {
        Err(RuntimeError::InvalidState(reason)) => {
            assert!(reason.contains("continued on host-a"), "{reason}")
        }
        other => panic!("{other:?}"),
    }

    // The one write in B's directory: a single new file under claims/, the rest untouched.
    let after = tree(&old_dir);
    let new_paths: Vec<_> = after.keys().filter(|p| !before.contains_key(*p)).collect();
    assert_eq!(new_paths.len(), 1, "{new_paths:?}");
    assert_eq!(new_paths[0].parent().unwrap(), old_dir.join("claims"));
    for (p, v) in &before {
        if p == &old_dir.join("claims") {
            continue; // the directory's own mtime changed with the new entry
        }
        assert!(after.get(p) == Some(v), "{} changed", p.display());
    }
    assert!(paths(&old_dir)
        .iter()
        .all(|p| !p.to_string_lossy().contains("tmp")));
    a.delete(&moved.id).await.unwrap();
}

#[tokio::test]
async fn owner_continue_after_handoff_refused_naming_successor() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_resumable(&b, &h.b).await;

    share_agent_state(&h.b, &h.a);
    let a = manager_on(&h.a, "a").await;
    let moved = a.continue_session(&id).await.unwrap().moved_to.unwrap();

    // B, the owner, still holds the session: its continue loses the claim.
    match b.continue_session(&id).await {
        Err(RuntimeError::InvalidState(reason)) => {
            assert!(reason.contains("continued on host-a"), "{reason}");
            assert!(reason.contains(moved.id.as_str()), "{reason}");
        }
        other => panic!("{other:?}"),
    }
    assert!(!b.snapshot(&id).unwrap().phase.is_live());
    // B lists it as the stub.
    b.refresh_foreign().await;
    let stub = b.snapshot(&id).unwrap();
    assert_eq!(stub.moved_to, Some(moved.clone()));
    assert!(!stub.continuable);
    a.delete(&moved.id).await.unwrap();
}

#[tokio::test]
async fn running_foreign_session_cannot_be_continued() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = idle_session(&b, &h.b).await;

    let a = manager_on(&h.a, "a").await;
    match a.continue_session(&id).await {
        Err(RuntimeError::InvalidState(reason)) => {
            assert!(reason.contains("runs on host-b"), "{reason}")
        }
        other => panic!("{other:?}"),
    }
    assert!(!h
        .b
        .join("sessions")
        .join(id.as_str())
        .join("claims/2")
        .exists());
    assert!(a
        .list()
        .iter()
        .all(|s| s.id == id || s.placement != Placement::Local));
    b.delete(&id).await.unwrap();
}

fn claim_files(session: &Path) -> Vec<serde_json::Value> {
    let mut names: Vec<u64> = std::fs::read_dir(session.join("claims"))
        .unwrap()
        .filter_map(|e| e.unwrap().file_name().to_str()?.parse().ok())
        .collect();
    names.sort();
    names
        .into_iter()
        .map(|n| {
            serde_json::from_slice(
                &std::fs::read(session.join("claims").join(n.to_string())).unwrap(),
            )
            .unwrap()
        })
        .collect()
}

#[tokio::test]
async fn failed_handover_launch_revokes_and_session_stays_continuable() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_resumable(&b, &h.b).await;
    drop(b);
    share_agent_state(&h.b, &h.a);
    let old_dir = h.b.join("sessions").join(id.as_str());

    // Node A's shim cannot be started: the new session's launch fails after the claim.
    let mut cfg = config(&h.a, timeouts());
    cfg.launcher = wasit_runtime::ShimLauncher::subcommand(h.a.join("no-such-hostd"), "shim");
    let broken = manager_with(cfg, "a").await;
    let err = broken.continue_session(&id).await.unwrap_err();
    assert!(matches!(err, RuntimeError::Spawn(_)), "{err:?}");
    let claims = claim_files(&old_dir);
    assert_eq!(claims.len(), 3, "{claims:?}");
    assert_eq!(claims[1]["moved_to"]["hostname"], "host-a");
    let revoked = claims[2]["revoked"].as_str().unwrap();
    assert!(
        revoked.starts_with("continue on host-a failed: "),
        "{revoked}"
    );
    assert_eq!(claims[2]["node"]["key"], "a");
    // Nothing of the failed successor is left on A.
    assert!(broken
        .list()
        .iter()
        .all(|s| s.placement != Placement::Local));

    // Still the stopped session it was: continuable, from any node.
    let s = listed(&broken, &id).await;
    assert_eq!(s.moved_to, None);
    assert!(s.continuable, "{:?}", s.not_continuable);
    drop(broken);
    let a = manager_on(&h.a, "a").await;
    let moved = a.continue_session(&id).await.unwrap().moved_to.unwrap();
    assert_eq!(claim_files(&old_dir).len(), 4);
    wait_phase(&a, &moved.id, "idle").await;
    a.delete(&moved.id).await.unwrap();
}

#[tokio::test]
async fn handover_starts_a_never_stored_conversation_fresh_like_its_owner() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    // claude: the runtime chose the conversation's id; never prompted, the agent stored nothing.
    let id = stopped_continuable(&b, &h.b, "claude").await;
    let stopped = b.snapshot(&id).unwrap();
    assert!(stopped.continue_starts_fresh);
    let native = stopped.native_session_id.unwrap();
    drop(b);
    share_agent_state(&h.b, &h.a);

    let a = manager_on(&h.a, "a").await;
    let moved = a.continue_session(&id).await.unwrap().moved_to.unwrap();
    let new = wait_phase(&a, &moved.id, "idle").await;
    assert_eq!(new.native_session_id.as_deref(), Some(native.as_str()));
    let argv = a
        .history(&moved.id, None, 2000)
        .await
        .unwrap()
        .events
        .iter()
        .find_map(|e| match &e.kind {
            wasit_runtime::wire::SessionEventKind::Spawned { argv, .. } => Some(argv.clone()),
            _ => None,
        })
        .unwrap();
    assert!(
        argv.windows(2)
            .any(|w| w[0] == "--session-id" && w[1] == native),
        "{argv:?}"
    );
    assert!(!argv.contains(&"--resume".to_string()), "{argv:?}");
    a.delete(&moved.id).await.unwrap();
}

#[tokio::test]
async fn owner_snapshot_keeps_moved_to_after_actor_update() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_resumable(&b, &h.b).await;
    share_agent_state(&h.b, &h.a);
    let a = manager_on(&h.a, "a").await;
    let moved = a.continue_session(&id).await.unwrap().moved_to.unwrap();

    // The session's actor runs (a rename starts it): the refresh tells the actor.
    b.rename(&id, Some("first".into())).await.unwrap();
    b.refresh_foreign().await;
    let s = wait_snapshot(&b, &id, "moved_to", |s| s.moved_to.is_some()).await;
    assert_eq!(s.moved_to.as_ref(), Some(&moved));
    assert!(!s.continuable);
    // The actor publishes a new snapshot: the hand-over stays in it.
    b.rename(&id, Some("renamed".into())).await.unwrap();
    let s = wait_snapshot(&b, &id, "renamed", |s| {
        s.display_name.as_deref() == Some("renamed")
    })
    .await;
    assert_eq!(s.moved_to.as_ref(), Some(&moved));
    assert!(!s.continuable);
    assert_eq!(
        s.not_continuable,
        Some(wasit_runtime::wire::NotContinuable::ContinuedElsewhere)
    );
    // And across a restart of the owner's daemon.
    drop(b);
    let b = manager_on(&h.b, "b").await;
    let s = wait_snapshot(&b, &id, "moved_to after restart", |s| {
        s.moved_to.is_some() && s.loaded
    })
    .await;
    assert_eq!(s.moved_to, Some(moved.clone()));
    assert!(!s.continuable);
    a.delete(&moved.id).await.unwrap();
}

/// Write the hand-over claim `gen` of the session in `session`, as a daemon that died right
/// after it would have left it.
fn write_moved_claim(session: &Path, gen: u64, key: &str, to: &SessionId) {
    let claim = serde_json::json!({
        "node": node(key),
        "nonce": format!("test-{gen}-{to}"),
        "moved_to": {"key": key, "id": to, "hostname": format!("host-{key}")},
    });
    std::fs::write(
        session.join("claims").join(gen.to_string()),
        serde_json::to_vec(&claim).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn interrupted_handover_is_revoked_on_restart() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let dangling = stopped_resumable(&b, &h.b).await;
    let committed = stopped_resumable(&b, &h.b).await;
    let others = stopped_resumable(&b, &h.b).await;
    drop(b);
    let dir = |id: &SessionId| h.b.join("sessions").join(id.as_str());

    // A real successor on node A for `committed`.
    let a = manager_on(&h.a, "a").await;
    let successor = idle_session(&a, &h.a).await;
    drop(a);
    let nowhere = SessionId::random();
    write_moved_claim(&dir(&dangling), 2, "a", &nowhere);
    write_moved_claim(&dir(&committed), 2, "a", &successor);
    write_moved_claim(&dir(&others), 2, "c", &SessionId::random());

    share_agent_state(&h.b, &h.a);
    // Node A's daemon starts again: only its own hand-over to nothing is revoked.
    let a = manager_on(&h.a, "a").await;
    let claims = claim_files(&dir(&dangling));
    assert_eq!(claims.len(), 3, "{claims:?}");
    assert_eq!(claims[2]["node"]["key"], "a");
    assert_eq!(
        claims[2]["revoked"], "continue on host-a was interrupted",
        "{claims:?}"
    );
    let s = listed(&a, &dangling).await;
    assert_eq!(s.moved_to, None);
    assert!(s.continuable, "{:?}", s.not_continuable);

    assert_eq!(claim_files(&dir(&committed)).len(), 2);
    assert_eq!(listed(&a, &committed).await.moved_to.unwrap().id, successor);
    // Another node's hand-over is that node's to repair, on any refresh.
    a.refresh_foreign().await;
    assert_eq!(claim_files(&dir(&others)).len(), 2);
    assert_eq!(
        listed(&a, &others).await.moved_to.unwrap().hostname,
        "host-c"
    );

    // The repaired session continues normally.
    let moved = a
        .continue_session(&dangling)
        .await
        .unwrap()
        .moved_to
        .unwrap();
    assert_eq!(claim_files(&dir(&dangling)).len(), 4);
    wait_phase(&a, &moved.id, "idle").await;
    a.delete(&moved.id).await.unwrap();
    a.delete(&successor).await.unwrap();
}

/// A running session of node B made to look like one from before owner records existed.
async fn ownerless_session(b: &SessionManager, h: &Home) -> SessionId {
    let id = idle_session(b, &h.b).await;
    std::fs::remove_file(h.b.join("sessions").join(id.as_str()).join("owner.json")).unwrap();
    id
}

#[tokio::test]
async fn sibling_without_owner_record_is_unknown_not_running() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = ownerless_session(&b, &h).await;
    // B's machine record is gone too (a node whose daemon predates it): nothing names it.
    std::fs::remove_file(h.b.join("node.json")).unwrap();

    let a = manager_on(&h.a, "a").await;
    let s = listed(&a, &id).await;
    assert_eq!(s.placement, Placement::UnknownElsewhere);
    // The key is known (it names the directory); the host name is not, and is not the key.
    assert_eq!(
        s.node,
        Some(SessionNode {
            key: "b".into(),
            hostname: None,
        })
    );
    assert_eq!(s.pid, None);
    assert!(!s.continuable && !s.can_interrupt);
    assert_eq!(
        serde_json::to_value(&s).unwrap()["placement"],
        "unknown_elsewhere"
    );
    drop(a);
    b.delete(&id).await.unwrap();
}

#[tokio::test]
async fn node_json_written_at_boot_and_named_by_siblings() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let rec: serde_json::Value =
        serde_json::from_slice(&std::fs::read(h.b.join("node.json")).unwrap()).unwrap();
    assert_eq!(rec["key"], "b");
    assert_eq!(rec["hostname"], "host-b");
    assert_eq!(rec["boot_id"], "boot-1");
    assert!(rec["last_seen_ms"].as_u64().unwrap() > 0, "{rec}");
    // No temporary file is left beside it.
    let names: Vec<_> = std::fs::read_dir(&h.b)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(!names.iter().any(|n| n.ends_with(".tmp")), "{names:?}");
    let id = ownerless_session(&b, &h).await;

    let a = manager_on(&h.a, "a").await;
    assert!(h.a.join("node.json").exists());
    let s = listed(&a, &id).await;
    assert_eq!(s.placement, Placement::UnknownElsewhere);
    assert_eq!(
        s.node,
        Some(SessionNode {
            key: "b".into(),
            hostname: Some("host-b".into())
        })
    );
    drop(a);
    b.delete(&id).await.unwrap();
}

#[tokio::test]
async fn node_json_keeps_keys_another_owner_stored() {
    let h = home();
    // Wasl's daemon keeps its `host_id` in the same file, with Wasit's own fields alongside it.
    std::fs::write(
        h.b.join("node.json"),
        r#"{"host_id":"x","key":"stale","hostname":"stale-host","boot_id":null,"last_seen_ms":1}"#,
    )
    .unwrap();
    let b = manager_on(&h.b, "b").await;
    let rec: serde_json::Value =
        serde_json::from_slice(&std::fs::read(h.b.join("node.json")).unwrap()).unwrap();
    assert_eq!(rec["host_id"], "x", "{rec}");
    // Wasit's own keys are still updated, not kept from the stale file.
    assert_eq!(rec["key"], "b");
    assert_eq!(rec["hostname"], "host-b");
    assert_eq!(rec["boot_id"], "boot-1");
    assert!(rec["last_seen_ms"].as_u64().unwrap() > 1, "{rec}");
    // Siblings still read the record: the extra key does not break it.
    let id = ownerless_session(&b, &h).await;
    let a = manager_on(&h.a, "a").await;
    let s = listed(&a, &id).await;
    assert_eq!(
        s.node,
        Some(SessionNode {
            key: "b".into(),
            hostname: Some("host-b".into())
        })
    );
    drop(a);
    b.delete(&id).await.unwrap();
}

#[tokio::test]
async fn unknown_elsewhere_refuses_commands() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = ownerless_session(&b, &h).await;
    let dir = h.b.join("sessions").join(id.as_str());

    let a = manager_on(&h.a, "a").await;
    assert_eq!(listed(&a, &id).await.placement, Placement::UnknownElsewhere);
    let before = tree(&dir);
    match a.command(&id, Command::prompt("hi")).await {
        Err(CommandError::Rejected { reason }) => {
            assert!(reason.contains("open it there"), "{reason}");
            assert!(reason.contains("host-b"), "{reason}");
            assert!(!reason.contains("runs on"), "{reason}");
        }
        other => panic!("{other:?}"),
    }
    for r in [
        a.stop(&id).await,
        a.rename(&id, Some("x".into())).await,
        a.delete(&id).await,
    ] {
        match r {
            Err(RuntimeError::InvalidState(reason)) => {
                assert!(reason.contains("state is unknown"), "{reason}")
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(a.continue_session(&id).await.is_err());
    // Its history stays readable.
    a.history(&id, None, 50).await.unwrap();
    assert!(dir.exists());
    assert_eq!(tree(&dir), before);
    drop(a);
    b.delete(&id).await.unwrap();
}

// ── takeover (P4) ───────────────────────────────────────────────────────────

/// An idle (running) opencode session of node B: resumable, so it can be taken over.
async fn running_resumable(b: &SessionManager, dir: &Path) -> SessionId {
    let id = b
        .create(create(dir, "opencode", &Scenario::default()))
        .await
        .unwrap()
        .id;
    let s = wait_phase(b, &id, "idle").await;
    assert!(s.native_session_id.is_some());
    id
}

fn refused(r: Result<wasit_runtime::wire::ContinueReply, RuntimeError>) -> String {
    match r {
        Err(RuntimeError::InvalidState(reason)) => reason,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn takeover_refused_without_flag() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let running = running_resumable(&b, &h.b).await;
    let unknown = running_resumable(&b, &h.b).await;
    std::fs::remove_file(
        h.b.join("sessions")
            .join(unknown.as_str())
            .join("owner.json"),
    )
    .unwrap();
    share_agent_state(&h.b, &h.a);
    let a = manager_on(&h.a, "a").await;
    assert_eq!(
        listed(&a, &unknown).await.placement,
        Placement::UnknownElsewhere
    );
    let r = refused(a.continue_session_with(&running, false).await);
    assert!(r.contains("runs on host-b"), "{r}");
    let r = refused(a.continue_session_with(&unknown, false).await);
    assert!(r.contains("state is unknown"), "{r}");
    for id in [&running, &unknown] {
        let claims = claim_files(&h.b.join("sessions").join(id.as_str()));
        assert_eq!(claims.len(), 1, "{claims:?}");
    }
    assert!(a.list().iter().all(|s| s.placement != Placement::Local));
    b.refresh_foreign().await;
    assert!(b.snapshot(&running).unwrap().phase.is_live());
    b.delete(&running).await.unwrap();
    b.delete(&unknown).await.unwrap();
}

#[tokio::test]
async fn forced_takeover_of_unsealed_stopped_session_resumes_by_native_id() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    // claude, prompted once so the agent saved the conversation and a continue resumes it.
    let id = b
        .create(create(&h.b, "claude", &Scenario::default()))
        .await
        .unwrap()
        .id;
    wait_phase(&b, &id, "idle").await;
    b.command(&id, Command::prompt("hi")).await.unwrap();
    wait_snapshot(&b, &id, "turn", |s| s.turns_completed == 1).await;
    b.stop(&id).await.unwrap();
    wait_snapshot(&b, &id, "exited", |s| !s.phase.is_live()).await;
    let native = b.snapshot(&id).unwrap().native_session_id.unwrap();
    // Everything the owner would have written is on disk.
    b.close_log(&id).await.unwrap();
    let dir = h.b.join("sessions").join(id.as_str());
    unseal_stopped_session(&dir);
    drop(b);
    share_agent_state(&h.b, &h.a);

    let a = manager_on(&h.a, "a").await;
    let snap = listed(&a, &id).await;
    assert_eq!(snap.placement, Placement::StoppedElsewhere);
    assert!(!snap.continuable);
    assert_eq!(snap.not_continuable, None);

    let moved = a
        .continue_session_with(&id, true)
        .await
        .unwrap()
        .moved_to
        .unwrap();
    assert_eq!(moved.key, "a");
    let new = wait_phase(&a, &moved.id, "idle").await;
    assert_eq!(new.native_session_id.as_deref(), Some(native.as_str()));
    let argv = a
        .history(&moved.id, None, 2000)
        .await
        .unwrap()
        .events
        .iter()
        .find_map(|e| match &e.kind {
            wasit_runtime::wire::SessionEventKind::Spawned { argv, .. } => Some(argv.clone()),
            _ => None,
        })
        .unwrap();
    assert!(
        argv.windows(2)
            .any(|w| w[0] == "--resume" && w[1] == native),
        "{argv:?}"
    );
    assert!(
        !argv
            .windows(2)
            .any(|w| w[0] == "--session-id" && w[1] == native),
        "{argv:?}"
    );
    a.delete(&moved.id).await.unwrap();
}

#[tokio::test]
async fn forced_takeover_without_native_id_is_refused() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_resumable(&b, &h.b).await;
    b.close_log(&id).await.unwrap();
    let dir = h.b.join("sessions").join(id.as_str());
    unseal_stopped_session(&dir);
    strip_native_id(&dir);
    drop(b);
    share_agent_state(&h.b, &h.a);

    let a = manager_on(&h.a, "a").await;
    let snap = listed(&a, &id).await;
    assert_eq!(snap.placement, Placement::StoppedElsewhere);
    assert_eq!(snap.not_continuable, None);
    match a.continue_session_with(&id, true).await {
        Err(RuntimeError::InvalidState(reason)) => {
            assert!(reason.contains("native session id"), "{reason}")
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn non_forced_continue_refuses_unsealed_stopped_session_with_hint() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_resumable(&b, &h.b).await;
    b.close_log(&id).await.unwrap();
    let dir = h.b.join("sessions").join(id.as_str());
    unseal_stopped_session(&dir);
    drop(b);
    share_agent_state(&h.b, &h.a);

    let a = manager_on(&h.a, "a").await;
    let snap = listed(&a, &id).await;
    assert_eq!(snap.placement, Placement::StoppedElsewhere);
    match a.continue_session(&id).await {
        Err(RuntimeError::InvalidState(reason)) => {
            assert!(reason.contains("Continue anyway"), "{reason}")
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn forced_takeover_respects_sealed_verdict() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = stopped_resumable(&b, &h.b).await;
    b.close_log(&id).await.unwrap();
    let dir = h.b.join("sessions").join(id.as_str());
    seal_not_continuable(&dir, "agent_cannot_resume");
    drop(b);
    share_agent_state(&h.b, &h.a);

    let a = manager_on(&h.a, "a").await;
    let snap = listed(&a, &id).await;
    assert_eq!(snap.placement, Placement::StoppedElsewhere);
    assert_eq!(
        snap.not_continuable,
        Some(wasit_runtime::wire::NotContinuable::AgentCannotResume)
    );
    match a.continue_session_with(&id, true).await {
        Err(RuntimeError::InvalidState(reason)) => {
            assert!(reason.contains("agent cannot resume"), "{reason}")
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn takeover_of_unknown_elsewhere_hands_over() {
    let h = home();
    let b = manager_on(&h.b, "b").await;
    let id = running_resumable(&b, &h.b).await;
    let native = b.snapshot(&id).unwrap().native_session_id.unwrap();
    let dir = h.b.join("sessions").join(id.as_str());
    std::fs::remove_file(dir.join("owner.json")).unwrap();
    share_agent_state(&h.b, &h.a);
    let a = manager_on(&h.a, "a").await;
    assert_eq!(listed(&a, &id).await.placement, Placement::UnknownElsewhere);

    let moved = a
        .continue_session_with(&id, true)
        .await
        .unwrap()
        .moved_to
        .expect("handed over");
    assert_eq!(moved.hostname, "host-a");
    let new = wait_phase(&a, &moved.id, "idle").await;
    assert_eq!(new.placement, Placement::Local);
    assert_eq!(new.native_session_id.as_deref(), Some(native.as_str()));
    let claims = claim_files(&dir);
    assert_eq!(claims.len(), 2, "{claims:?}");
    assert_eq!(claims[1]["takeover"], true);
    assert_eq!(claims[1]["node"]["key"], "a");
    assert_eq!(claims[1]["moved_to"]["id"], moved.id.as_str());
    assert_eq!(listed(&a, &id).await.moved_to.as_ref(), Some(&moved));
    a.delete(&moved.id).await.unwrap();
    b.delete(&id).await.unwrap();
}

/// B runs a session; A takes it over. Returns (B, A, the session, its successor).
async fn taken_over_running(
    h: &Home,
) -> (
    SessionManager,
    SessionManager,
    SessionId,
    wasit_runtime::wire::MovedTo,
) {
    let b = manager_on(&h.b, "b").await;
    let id = running_resumable(&b, &h.b).await;
    share_agent_state(&h.b, &h.a);
    let a = manager_on(&h.a, "a").await;
    assert_eq!(listed(&a, &id).await.placement, Placement::Elsewhere);
    let moved = a
        .continue_session_with(&id, true)
        .await
        .unwrap()
        .moved_to
        .expect("handed over");
    wait_phase(&a, &moved.id, "idle").await;
    (b, a, id, moved)
}

#[tokio::test]
async fn takeover_of_running_elsewhere_hands_over_and_owner_stops_its_copy_on_refresh() {
    let h = home();
    let (b, a, id, moved) = taken_over_running(&h).await;
    assert_eq!(moved.key, "a");
    // Until B refreshes, its copy runs on (the accepted risk).
    assert!(b.snapshot(&id).unwrap().phase.is_live());
    b.refresh_foreign().await;
    let s = wait_snapshot(&b, &id, "stopped", |s| !s.phase.is_live()).await;
    let exit = s.exit.as_ref().expect("exit summary");
    assert!(exit.requested, "{exit:?}");
    assert_eq!(exit.reason.as_deref(), Some("taken over by host-a"));
    assert_eq!(s.moved_to.as_ref(), Some(&moved));
    assert!(!s.continuable);
    // The successor is untouched.
    assert!(a.snapshot(&moved.id).unwrap().phase.is_live());
    a.delete(&moved.id).await.unwrap();
    b.delete(&id).await.unwrap();
}

#[tokio::test]
async fn owner_continue_after_takeover_refused_naming_successor() {
    let h = home();
    let (b, a, id, moved) = taken_over_running(&h).await;
    b.refresh_foreign().await;
    wait_snapshot(&b, &id, "stopped", |s| !s.phase.is_live()).await;
    let r = refused(b.continue_session(&id).await);
    assert!(r.contains("continued on host-a"), "{r}");
    assert!(r.contains(moved.id.as_str()), "{r}");
    assert!(!b.snapshot(&id).unwrap().phase.is_live());
    a.delete(&moved.id).await.unwrap();
    b.delete(&id).await.unwrap();
}

#[tokio::test]
async fn two_takeovers_race_one_wins() {
    let h = home();
    let c_dir = h.a.parent().unwrap().join("c");
    std::fs::create_dir_all(&c_dir).unwrap();
    let b = manager_on(&h.b, "b").await;
    let id = running_resumable(&b, &h.b).await;
    share_agent_state(&h.b, &h.a);
    share_agent_state(&h.b, &c_dir);
    let a = manager_on(&h.a, "a").await;
    let c = manager_on(&c_dir, "c").await;
    a.refresh_foreign().await;
    c.refresh_foreign().await;
    let (ra, rc) = tokio::join!(
        a.continue_session_with(&id, true),
        c.continue_session_with(&id, true)
    );
    let won: Vec<_> = [&ra, &rc].into_iter().filter(|r| r.is_ok()).collect();
    assert_eq!(won.len(), 1, "{ra:?} / {rc:?}");
    let moved = won[0].as_ref().unwrap().moved_to.clone().unwrap();
    let loser = if ra.is_ok() { rc } else { ra };
    let r = refused(loser);
    assert!(r.contains(&moved.hostname), "{r}");
    let claims = claim_files(&h.b.join("sessions").join(id.as_str()));
    assert_eq!(claims.len(), 2, "{claims:?}");
    assert_eq!(claims[1]["moved_to"]["id"], moved.id.as_str());
    let (winner, other) = if moved.key == "a" { (&a, &c) } else { (&c, &a) };
    wait_phase(winner, &moved.id, "idle").await;
    assert!(other.list().iter().all(|s| s.placement != Placement::Local));
    winner.delete(&moved.id).await.unwrap();
    b.refresh_foreign().await;
    wait_snapshot(&b, &id, "stopped", |s| !s.phase.is_live()).await;
    b.delete(&id).await.unwrap();
}
