//! Node identity: the owner record a generation start writes, and what a daemon starting in
//! another boot of the same node makes of a generation it finds (real shims, fake CLI; the boot
//! id is the test's, never the machine's).

mod common;

use std::path::Path;

use common::*;
use wasit_fake_cli::scenario::Scenario;
use wasit_runtime::wire::{NodeIdentity, Phase, SessionId};
use wasit_runtime::SessionManager;

fn node(boot: &str) -> NodeIdentity {
    NodeIdentity {
        key: "testnode".into(),
        hostname: "test-host".into(),
        boot_id: Some(boot.into()),
    }
}

async fn manager_on(dir: &Path, node: NodeIdentity) -> SessionManager {
    let mut cfg = config(dir, timeouts());
    cfg.node = Some(node);
    SessionManager::new(cfg).await.unwrap()
}

fn owner(dir: &Path, id: &SessionId) -> Option<NodeIdentity> {
    let bytes = std::fs::read(dir.join("sessions").join(id.as_str()).join("owner.json")).ok()?;
    Some(serde_json::from_slice(&bytes).unwrap())
}

/// The last journal record of the session.
fn last_record(dir: &Path, id: &SessionId) -> serde_json::Value {
    let journal = std::fs::read_to_string(
        dir.join("sessions")
            .join(id.as_str())
            .join("journal.ndjson"),
    )
    .unwrap();
    serde_json::from_str(journal.lines().last().unwrap()).unwrap()
}

/// Pids of the processes whose command line mentions `dir` (the session's shim).
fn shim_pids(dir: &Path) -> Vec<u32> {
    #[cfg(unix)]
    let out = std::process::Command::new("pgrep")
        .args(["-f", &dir.display().to_string()])
        .output()
        .unwrap();
    #[cfg(windows)]
    let out = std::process::Command::new("powershell")
        .args([
            "-NoProfile",
            "-Command",
            &format!(
                "Get-CimInstance Win32_Process | Where-Object {{ $_.CommandLine -like '*{}*' -and $_.Name -like 'wasit-hostd*' }} | ForEach-Object {{ $_.ProcessId }}",
                dir.display()
            ),
        ])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| l.trim().parse().ok())
        .collect()
}

/// A session started by a manager on `boot`, idle; returns the manager and the session.
async fn idle_session(dir: &Path, boot: &str) -> (SessionManager, SessionId) {
    let mgr = manager_on(dir, node(boot)).await;
    let id = mgr
        .create(create(dir, "codex", &Scenario::default()))
        .await
        .unwrap()
        .id;
    wait_phase(&mgr, &id, "idle").await;
    (mgr, id)
}

/// The session's shim dies without an `exited` record, as at a power cut.
fn kill_shim(dir: &Path, id: &SessionId) {
    let pids = shim_pids(&dir.join("sessions").join(id.as_str()));
    assert!(!pids.is_empty(), "no shim process found");
    for p in pids {
        kill_pid(p.into());
    }
}

#[tokio::test]
async fn owner_record_written_at_generation_start() {
    let d = TempDir::new();
    let (mgr, id) = idle_session(d.path(), "boot-1").await;
    assert_eq!(owner(d.path(), &id), Some(node("boot-1")));
    // No temporary file is left next to it.
    let leftovers: Vec<_> = std::fs::read_dir(d.path().join("sessions").join(id.as_str()))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains("owner") && n != "owner.json")
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
    mgr.delete(&id).await.unwrap();

    // Without a configured node nothing is written.
    let d = TempDir::new();
    let mgr = manager(d.path()).await;
    let id = mgr
        .create(create(d.path(), "codex", &Scenario::default()))
        .await
        .unwrap()
        .id;
    wait_phase(&mgr, &id, "idle").await;
    assert_eq!(owner(d.path(), &id), None);
    mgr.delete(&id).await.unwrap();
}

#[tokio::test]
async fn reboot_detected_marks_session_ended() {
    let d = TempDir::new();
    let (mgr, id) = idle_session(d.path(), "boot-1").await;
    kill_shim(d.path(), &id);
    wait_phase(&mgr, &id, "lost").await;
    drop(mgr);

    let mgr = manager_on(d.path(), node("boot-2")).await;
    let report = mgr.adopt_all().await.unwrap();
    assert_eq!(report.finished, vec![id.clone()]);
    let rec = last_record(d.path(), &id);
    assert_eq!(rec["kind"], "exited", "{rec}");
    assert_eq!(rec["data"]["lost"], "node rebooted", "{rec}");
    wait_snapshot(&mgr, &id, "stopped after a reboot", |s| {
        s.loaded && matches!(s.phase, Phase::Exited { .. })
    })
    .await;
    drop(mgr);

    // Durable: the next start (same boot as the last) neither appends again nor reads it lost.
    let mgr = manager_on(d.path(), node("boot-2")).await;
    mgr.adopt_all().await.unwrap();
    assert_eq!(last_record(d.path(), &id), rec);
    wait_snapshot(&mgr, &id, "still stopped", |s| {
        s.loaded && matches!(s.phase, Phase::Exited { .. })
    })
    .await;
}

#[tokio::test]
async fn same_boot_keeps_probe_behaviour() {
    let d = TempDir::new();
    let (mgr, id) = idle_session(d.path(), "boot-1").await;
    kill_shim(d.path(), &id);
    wait_phase(&mgr, &id, "lost").await;
    drop(mgr);

    let mgr = manager_on(d.path(), node("boot-1")).await;
    mgr.adopt_all().await.unwrap();
    assert_ne!(last_record(d.path(), &id)["kind"], "exited");
    wait_snapshot(&mgr, &id, "lost after adopt", |s| {
        s.loaded && matches!(s.phase, Phase::Lost { .. })
    })
    .await;
}

#[tokio::test]
async fn a_live_shim_is_never_ended_by_a_boot_mismatch() {
    let d = TempDir::new();
    let (mgr, id) = idle_session(d.path(), "boot-1").await;
    drop(mgr);
    // The recorded boot differs, but the shim holds its lock: it runs, whatever the record says.
    let mgr = manager_on(d.path(), node("boot-2")).await;
    let report = mgr.adopt_all().await.unwrap();
    assert_eq!(report.running, vec![id.clone()]);
    assert_ne!(last_record(d.path(), &id)["kind"], "exited");
    wait_phase(&mgr, &id, "idle").await;
    mgr.delete(&id).await.unwrap();
}
