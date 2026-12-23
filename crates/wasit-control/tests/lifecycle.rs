//! Lifecycle API behaviour that can be exercised without a dedicated helper binary.
#![cfg(unix)]

mod common;

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use common::scratch_dir;
use serde_json::Value;
use tokio::time::timeout;
use wasit_control::lifecycle::{
    open_log, start_detached, stop_daemon, StartFailure, StartSpec, StopError, StopSpec,
};
use wasit_control::InstanceLock;
use wasit_control::{
    bind_local_exclusive, local_endpoint, lock_path_for, Admission, ConnConfig, ConnectError,
    ControlServer, Hello, NoService, RpcError,
};

const SHUTDOWN_METHOD: &str = "daemon.shutdown";

fn sh_spec(dir: &Path, script: &str) -> StartSpec {
    StartSpec {
        env: Vec::new(),
        exe: "/bin/sh".into(),
        args: vec![OsString::from("-c"), OsString::from(script)],
        log: dir.join("daemon.log"),
        log_max_bytes: 64 * 1024,
        socket: dir.join("daemon.sock"),
    }
}

#[tokio::test]
async fn start_detached_reports_exit_before_readiness() {
    let dir = scratch_dir("lifecycle-exit");
    let spec = sh_spec(&dir, "exit 1");
    let err = start_detached(spec).await.expect_err("start must fail");
    assert!(matches!(err.reason, StartFailure::ExitedBeforeReady));
    assert_eq!(err.exit, Some(1));
}

#[tokio::test]
async fn start_detached_rejects_malformed_readiness() {
    let dir = scratch_dir("lifecycle-bad-readiness");
    let spec = sh_spec(&dir, "echo not-json");
    let err = start_detached(spec).await.expect_err("start must fail");
    assert!(matches!(err.reason, StartFailure::BadReadiness));
}

#[tokio::test]
async fn start_detached_reports_spawn_failures() {
    let dir = scratch_dir("lifecycle-spawn");
    let spec = StartSpec {
        env: Vec::new(),
        exe: PathBuf::from("/nonexistent/wasit-missing-exe"),
        args: Vec::new(),
        log: dir.join("daemon.log"),
        log_max_bytes: 1024,
        socket: dir.join("daemon.sock"),
    };
    let err = start_detached(spec).await.expect_err("start must fail");
    assert!(matches!(err.reason, StartFailure::SpawnFailed));
}

#[tokio::test]
async fn start_detached_surfaces_log_open_failures() {
    let dir = scratch_dir("lifecycle-log-open");
    let spec = StartSpec {
        env: Vec::new(),
        exe: "/bin/sh".into(),
        args: vec![OsString::from("-c"), OsString::from("exit 0")],
        log: PathBuf::from("/root/wasit-log-deny/log"),
        log_max_bytes: 1024,
        socket: dir.join("daemon.sock"),
    };
    let err = start_detached(spec).await.expect_err("start must fail");
    assert!(matches!(err.reason, StartFailure::LogOpenFailed));
}

#[tokio::test]
async fn open_log_cuts_files_over_the_limit_and_appends_otherwise() {
    use std::io::Write;
    let dir = scratch_dir("lifecycle-log");
    let log = dir.join("daemon.log");
    let max = 32u64;

    {
        let mut f = open_log(&log, max).unwrap();
        f.write_all(b"first\n").unwrap();
    }
    {
        let mut f = open_log(&log, max).unwrap();
        f.write_all(b"second\n").unwrap();
    }
    assert_eq!(std::fs::read_to_string(&log).unwrap(), "first\nsecond\n");

    std::fs::write(&log, vec![b'x'; (max + 1) as usize]).unwrap();
    drop(open_log(&log, max).unwrap());
    assert_eq!(std::fs::metadata(&log).unwrap().len(), 0);

    std::fs::write(&log, vec![b'y'; max as usize]).unwrap();
    drop(open_log(&log, max).unwrap());
    assert_eq!(std::fs::metadata(&log).unwrap().len(), max);
}

struct DenyAdmission;

impl Admission for DenyAdmission {
    fn admit(&self, _client: &Hello) -> Result<(), RpcError> {
        Err(RpcError::new("denied", "no"))
    }
}

#[tokio::test]
async fn stop_daemon_reports_admission_refusals_as_unreachable() {
    let dir = scratch_dir("lifecycle-stop-refused");
    let socket = dir.join("daemon.sock");
    let endpoint = local_endpoint(&socket);
    let listener = bind_local_exclusive(&socket).await.unwrap();
    let server = ControlServer::new(
        Arc::new(NoService),
        Hello::new("build", "refused", "daemon"),
        ConnConfig::default(),
    )
    .with_admission(Arc::new(DenyAdmission));
    let server_task = tokio::spawn(async move { server.serve(listener).await.unwrap() });

    let stop = StopSpec {
        endpoint,
        lock: lock_path_for(&socket),
        hello: Hello::new("build", "client", "test"),
        method: SHUTDOWN_METHOD,
        params: Value::Null,
    };
    let err = stop_daemon(stop, |_| {}).await.expect_err("stop must fail");
    match err {
        StopError::Unreachable(ConnectError::Refused(r)) => {
            assert_eq!(r.code, "denied");
        }
        other => panic!("unexpected stop result: {other:?}"),
    }

    server_task.abort();
}

#[tokio::test]
async fn wait_free_returns_immediately_without_a_lock_file() {
    let dir = scratch_dir("lifecycle-wait-none");
    let lock_path = lock_path_for(&dir.join("daemon.sock"));
    InstanceLock::wait_free(&lock_path)
        .await
        .expect("no lock means nothing to wait for");
    assert!(
        !lock_path.exists(),
        "wait_free must not create the lock file"
    );
}

#[tokio::test]
async fn wait_free_completes_after_the_lock_is_released() {
    let dir = scratch_dir("lifecycle-wait");
    let lock_path = lock_path_for(&dir.join("daemon.sock"));
    let lock = InstanceLock::try_acquire(&lock_path)
        .await
        .expect("take lock");

    let mut waiting = tokio::spawn(InstanceLock::wait_free(&lock_path));
    let early = timeout(Duration::from_millis(200), &mut waiting).await;
    assert!(early.is_err(), "wait returned before the lock was released");

    drop(lock);
    waiting
        .await
        .expect("task joined")
        .expect("wait ends when the lock is free");
}
