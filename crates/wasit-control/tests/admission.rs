//! Admission handling on the control server.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::task::JoinHandle;
use wasit_control::demo::DemoService;
use wasit_control::wire::Frame;
use wasit_control::{
    bind_local_exclusive, local_endpoint, Admission, ClientOptions, ConnClose, ConnConfig,
    ConnectError, ControlClient, ControlServer, Hello, ProtocolVersion, RpcError, RESTARTING,
    UPDATE_REQUIRED,
};

const D: Duration = Duration::from_secs(10);

async fn start(
    dir: &str,
    host: &str,
    admission: Option<Arc<dyn Admission>>,
) -> (
    ControlServer,
    JoinHandle<std::io::Result<()>>,
    std::path::PathBuf,
) {
    let base = scratch_dir(dir);
    let path = base.join("ctrl.sock");
    let listener = bind_local_exclusive(&path).await.expect("bind");
    let server = ControlServer::new(Arc::new(DemoService::new(host)), hello(host), cfg());
    let server = match admission {
        Some(a) => server.with_admission(a),
        None => server,
    };
    let s2 = server.clone();
    let task = tokio::spawn(async move { s2.serve(listener).await });
    (server, task, path)
}

#[derive(Clone)]
struct Allow {
    seen: Arc<AtomicUsize>,
}

impl Admission for Allow {
    fn admit(&self, _client: &Hello) -> Result<(), RpcError> {
        self.seen.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Clone)]
struct Refuse {
    reason: RpcError,
    seen: Arc<AtomicUsize>,
}

impl Admission for Refuse {
    fn admit(&self, _client: &Hello) -> Result<(), RpcError> {
        self.seen.fetch_add(1, Ordering::SeqCst);
        Err(self.reason.clone())
    }
}

#[tokio::test]
async fn refusing_admission_surfaces_as_connect_error_refused() {
    let seen = Arc::new(AtomicUsize::new(0));
    let reason = RpcError::new(UPDATE_REQUIRED, "please update your client");
    let (server, task, path) = start(
        "admission-refuse",
        "srv-refuse",
        Some(Arc::new(Refuse {
            reason: reason.clone(),
            seen: seen.clone(),
        })),
    )
    .await;

    let err =
        ControlClient::connect_endpoint(&local_endpoint(&path), ClientOptions::new(hello("c")))
            .await
            .unwrap_err();
    assert_eq!(err, ConnectError::Refused(reason.clone()));
    assert_eq!(seen.load(Ordering::SeqCst), 1);

    server.shutdown(D).await;
    within(task).await.unwrap().unwrap();
}

#[tokio::test]
async fn admitting_client_allows_requests() {
    let seen = Arc::new(AtomicUsize::new(0));
    let (server, task, path) = start(
        "admission-ok",
        "srv-ok",
        Some(Arc::new(Allow { seen: seen.clone() })),
    )
    .await;

    let client = ControlClient::connect_endpoint(
        &local_endpoint(&path),
        ClientOptions::new(hello("client")),
    )
    .await
    .unwrap();
    let who: String = client
        .request("whoami", serde_json::Value::Null, D)
        .await
        .unwrap();
    assert_eq!(who, "srv-ok");
    assert_eq!(seen.load(Ordering::SeqCst), 1);

    server.shutdown(D).await;
    within(task).await.unwrap().unwrap();
}

#[tokio::test]
async fn incompatible_protocol_never_calls_admission() {
    let seen = Arc::new(AtomicUsize::new(0));
    let (server, task, path) = start(
        "admission-incompatible",
        "srv-incompat",
        Some(Arc::new(Allow { seen: seen.clone() })),
    )
    .await;

    let mut hello = hello("client");
    hello.protocol = ProtocolVersion { major: 9, minor: 1 };
    let err = ControlClient::connect_endpoint(&local_endpoint(&path), ClientOptions::new(hello))
        .await
        .unwrap_err();
    assert_eq!(seen.load(Ordering::SeqCst), 0);
    assert!(matches!(
        err,
        ConnectError::Incompatible {
            ours: ProtocolVersion { major: 9, minor: 1 },
            theirs: ProtocolVersion { major: 1, minor: 0 },
        }
    ));

    server.shutdown(D).await;
    within(task).await.unwrap().unwrap();
}

#[tokio::test]
async fn without_admission_server_still_sends_hello_first() {
    let (server, task, path) = start("admission-hello-first", "srv-hello", None).await;

    let raw = local_endpoint(&path).connect().await.expect("connect");
    let (r, _w) = tokio::io::split(raw);
    let mut lines = BufReader::new(r).lines();
    let first = within(lines.next_line()).await.unwrap().unwrap();
    let frame = wasit_control::wire::decode(first.as_bytes())
        .unwrap()
        .unwrap();
    match frame {
        Frame::Hello(h) => assert_eq!(h.host_id.as_str(), "srv-hello"),
        other => panic!("expected hello frame, got {other:?}"),
    }

    server.shutdown(D).await;
    within(task).await.unwrap().unwrap();
}

#[tokio::test]
async fn in_process_connections_bypass_admission() {
    let seen = Arc::new(AtomicUsize::new(0));
    let server = ControlServer::in_process(
        Arc::new(DemoService::new("srv-inproc")),
        Hello::new("b1", "srv-inproc", "daemon"),
        ConnConfig::default(),
    )
    .with_admission(Arc::new(Refuse {
        reason: RpcError::new(UPDATE_REQUIRED, "should be bypassed"),
        seen: seen.clone(),
    }));

    let client = mem_connect(&server, ClientOptions::new(hello("peer")))
        .await
        .unwrap();
    let who: String = client
        .request("whoami", serde_json::Value::Null, D)
        .await
        .unwrap();
    assert_eq!(who, "srv-inproc");
    assert_eq!(seen.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn after_ready_handshake_completes_with_admission() {
    let seen = Arc::new(AtomicUsize::new(0));
    let (server, task, path) = start(
        "admission-after-ready",
        "srv-after-ready",
        Some(Arc::new(Allow { seen: seen.clone() })),
    )
    .await;

    let mut opts = ClientOptions::new(hello("after"));
    opts.await_ready = true;
    let client = ControlClient::connect_endpoint(&local_endpoint(&path), opts)
        .await
        .unwrap();
    let v: String = client
        .request("whoami", serde_json::Value::Null, D)
        .await
        .unwrap();
    assert_eq!(v, "srv-after-ready");
    assert_eq!(seen.load(Ordering::SeqCst), 1);

    server.shutdown(D).await;
    within(task).await.unwrap().unwrap();
}

#[tokio::test]
async fn shutdown_with_restarting_sends_retryable_goodbye() {
    let (server, task, path) = start("admission-restarting", "srv-restart", None).await;
    let client =
        ControlClient::connect_endpoint(&local_endpoint(&path), ClientOptions::new(hello("c")))
            .await
            .unwrap();

    let reason = RpcError::new(RESTARTING, "daemon restarting");
    server
        .shutdown_with(reason.clone(), Duration::from_millis(50))
        .await;

    match within(client.closed()).await {
        ConnClose::Goodbye { reason: got } => {
            assert_eq!(got.code, RESTARTING);
            assert!(got.is_retryable());
        }
        other => panic!("unexpected close {other:?}"),
    }

    within(task).await.unwrap().unwrap();
}
