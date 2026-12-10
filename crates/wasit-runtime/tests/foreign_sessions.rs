//! Foreign sessions: a daemon on node A lists node B's sessions on the shared home
//! (`machines/<key>/sessions`) read-only, from their durable files alone (real shims, fake CLI;
//! temporary homes only).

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
    let mut cfg = config(dir, timeouts());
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
            hostname: "host-b".into()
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
    assert_eq!(s.node.as_ref().unwrap().hostname, "host-b");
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
    for id in [&stopped, &no_log, &running] {
        listed(&a, id).await;
        let _ = a.snapshot(id);
        let _ = a.history(id, None, 50).await;
        let _ = a.command(id, Command::prompt("hi")).await;
        let _ = a.command(id, Command::Interrupt).await;
        let _ = a.continue_session(id).await;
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
        a.stop(&running).await,
        a.continue_session(&stopped).await,
        a.rename(&stopped, Some("x".into())).await,
        a.delete(&stopped).await,
    ] {
        match r {
            Err(RuntimeError::InvalidState(reason)) => {
                assert!(reason.contains("host-b"), "{reason}");
                assert!(reason.contains("switch to that node"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
    }
    match a.continue_session(&stopped).await {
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
