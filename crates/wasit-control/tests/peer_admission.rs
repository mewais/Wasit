//! Peer admission overrides, wrong-host parking, and bridge preambles.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::{hello, within};
#[cfg(unix)]
use std::io::Cursor;
#[cfg(unix)]
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::mpsc;
#[cfg(unix)]
use wasit_control::bridge::{bridge, BridgeOptions};
use wasit_control::demo::DemoService;
#[cfg(unix)]
use wasit_control::transport::local_endpoint;
use wasit_control::transport::memory_pair;
use wasit_control::wire::{codes, Hello as WireHello, RpcError};
use wasit_control::{
    connector, Admission, ClientOptions, ConnConfig, ConnectError, ControlClient, ControlServer,
    LinkState, Supervised, SupervisedConfig, SupervisedOptions,
};

#[derive(Clone)]
struct CountingAdmission {
    allow_host: &'static str,
    seen: Arc<AtomicUsize>,
}

impl Admission for CountingAdmission {
    fn admit(&self, client: &WireHello) -> Result<(), RpcError> {
        self.seen.fetch_add(1, Ordering::SeqCst);
        if client.host_id.as_str() == self.allow_host {
            Ok(())
        } else {
            Err(RpcError::new(codes::HOST_UNKNOWN, "unexpected host"))
        }
    }
}

#[tokio::test]
async fn per_connection_admission_refuses_without_touching_server_default() {
    let global_seen = Arc::new(AtomicUsize::new(0));
    let server = ControlServer::new(
        Arc::new(DemoService::new("srv")),
        hello("srv"),
        ConnConfig::default(),
    )
    .with_admission(Arc::new(CountingAdmission {
        allow_host: "ok",
        seen: global_seen.clone(),
    }));

    // The per-connection admission rejects the hello without consulting the server-wide one.
    let (client_io, server_io) = memory_pair(64 * 1024);
    let override_seen = Arc::new(AtomicUsize::new(0));
    let handle = server.serve_connection_with(
        server_io,
        Arc::new(CountingAdmission {
            allow_host: "allowed-only",
            seen: override_seen.clone(),
        }),
    );
    let err = ControlClient::connect(client_io, ClientOptions::new(hello("bad")))
        .await
        .unwrap_err();
    assert!(matches!(err, ConnectError::Refused(_)));
    assert_eq!(override_seen.load(Ordering::SeqCst), 1);
    assert_eq!(global_seen.load(Ordering::SeqCst), 0);
    // The refusal task should end cleanly.
    let outcome = within(handle).await.unwrap();
    assert!(
        matches!(
            outcome,
            Err(ConnectError::Refused(_)) | Err(ConnectError::Rejected(_))
        ),
        "unexpected outcome: {:?}",
        outcome
    );

    // A normal connection still goes through the server's admission.
    let (client_io, server_io) = memory_pair(64 * 1024);
    server.serve_connection(server_io);
    let mut opts = ClientOptions::new(hello("ok"));
    opts.await_ready = true;
    let client = ControlClient::connect(client_io, opts).await.unwrap();
    let who: String = client
        .request("whoami", serde_json::Value::Null, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(who, "srv");
    assert_eq!(global_seen.load(Ordering::SeqCst), 1);

    server.shutdown(Duration::from_secs(1)).await;
}

fn tapped_opts(
    config: SupervisedConfig,
) -> (SupervisedOptions, mpsc::UnboundedReceiver<LinkState>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let opts = SupervisedOptions {
        config,
        hooks: None,
        on_state: Some(Arc::new(move |s: &LinkState| {
            let _ = tx.send(s.clone());
        })),
        diag: None,
        diag_host: None,
    };
    (opts, rx)
}

#[tokio::test(start_paused = true)]
async fn wrong_host_refusal_parks_failed_and_never_retries() {
    let (opts, mut rx) = tapped_opts(SupervisedConfig::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let sup = Supervised::spawn(
        connector(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            async {
                Err(ConnectError::Refused(RpcError::new(
                    codes::WRONG_HOST,
                    "refused by peer",
                )))
            }
        }),
        opts,
    );

    // The first attempt parks immediately as Failed with the refusal's message.
    let failed = loop {
        let state = rx.recv().await.expect("state channel closed");
        if matches!(state, LinkState::Failed { .. }) {
            break state;
        }
    };
    let LinkState::Failed { reason, problem } = failed else {
        unreachable!();
    };
    assert_eq!(reason, "refused by peer");
    assert!(problem.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Advancing time does not schedule another attempt.
    tokio::time::advance(Duration::from_secs(3600)).await;
    tokio::task::yield_now().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(rx.try_recv().is_err());

    sup.stop().await;
}

#[tokio::test(start_paused = true)]
async fn hop_failed_refusal_parks_failed_and_never_retries() {
    let (opts, mut rx) = tapped_opts(SupervisedConfig::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let sup = Supervised::spawn(
        connector(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            async {
                Err(ConnectError::Refused(RpcError::new(
                    codes::HOP_FAILED,
                    "refused by peer",
                )))
            }
        }),
        opts,
    );

    let failed = loop {
        let state = rx.recv().await.expect("state channel closed");
        if matches!(state, LinkState::Failed { .. }) {
            break state;
        }
    };
    let LinkState::Failed { reason, problem } = failed else {
        unreachable!();
    };
    assert_eq!(reason, "refused by peer");
    assert!(problem.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    tokio::time::advance(Duration::from_secs(3600)).await;
    tokio::task::yield_now().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(rx.try_recv().is_err());

    sup.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn bridge_preamble_is_written_before_any_payload() {
    let base = common::scratch_dir("bridge-preamble");
    let path = base.join("daemon.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let endpoint = local_endpoint(&path);

    let accept = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut first = String::new();
        reader.read_line(&mut first).await.unwrap();
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).await.unwrap();
        (first, rest)
    });

    let stdin = Cursor::new(b"payload\n".to_vec());
    let stdout = tokio::io::sink();
    let opts = BridgeOptions {
        preamble: Some(b"hello\n".to_vec()),
        drain_timeout: Duration::from_secs(1),
    };

    bridge(stdin, stdout, &endpoint, || async { Ok(()) }, opts)
        .await
        .unwrap();

    let (first, rest) = accept.await.unwrap();
    assert_eq!(first.as_bytes(), b"hello\n");
    assert_eq!(rest, b"payload\n");
}
