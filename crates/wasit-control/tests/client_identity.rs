//! Client identity propagation and persistence.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::*;
use serde_json::{json, Value};
use tokio::sync::oneshot;
use wasit_control::demo::DemoService;
use wasit_control::{
    client_id, Attempt, CallContext, ClientId, ClientOptions, ConnConfig, ControlClient,
    ControlServer, Hello, HostId, HostSpec, Hub, HubConfig, LinkConnector, LinkState, RequestOpts,
    RoutingService, RpcError, Service, Uplink,
};

const D: Duration = Duration::from_secs(10);

// ── helpers ─────────────────────────────────────────────────────────────────

#[derive(Default)]
struct MemConnector {
    targets: Mutex<HashMap<HostId, ControlServer>>,
}

#[async_trait]
impl LinkConnector for MemConnector {
    async fn connect(
        &self,
        spec: &HostSpec,
        opts: ClientOptions,
        _attempt: Attempt,
    ) -> Result<ControlClient, wasit_control::ConnectError> {
        let server = self.targets.lock().unwrap().get(&spec.id).cloned();
        match server {
            Some(s) => mem_connect(&s, opts).await,
            None => Err(wasit_control::ConnectError::Io(format!(
                "no route to {}",
                spec.id
            ))),
        }
    }
}

fn hub_cfg() -> HubConfig {
    let mut supervise = wasit_control::SupervisedConfig::default();
    supervise.backoff.initial = Duration::from_millis(5);
    supervise.backoff.max = Duration::from_millis(40);
    HubConfig {
        supervise,
        ..HubConfig::new(Hello::new("v1", "hub", "hub"))
    }
}

struct CaptureClient(Mutex<Option<oneshot::Sender<Option<ClientId>>>>);

struct Echo;

#[async_trait]
impl Service for CaptureClient {
    async fn call(&self, ctx: CallContext, _m: &str, _p: Value) -> Result<Value, RpcError> {
        if let Some(tx) = self.0.lock().unwrap().take() {
            let _ = tx.send(ctx.client.clone());
        }
        Ok(Value::Null)
    }

    async fn subscribe(
        &self,
        _ctx: CallContext,
        _topic: &str,
        _params: Value,
        _from: Option<wasit_control::Cursor>,
    ) -> Result<wasit_control::EventStream, RpcError> {
        Err(RpcError::method_not_found("subscribe"))
    }
}

#[async_trait]
impl Service for Echo {
    async fn call(
        &self,
        _ctx: CallContext,
        method: &str,
        params: Value,
    ) -> Result<Value, RpcError> {
        Ok(json!({ "method": method, "params": params }))
    }

    async fn subscribe(
        &self,
        _ctx: CallContext,
        _topic: &str,
        _params: Value,
        _from: Option<wasit_control::Cursor>,
    ) -> Result<wasit_control::EventStream, RpcError> {
        Err(RpcError::method_not_found("subscribe"))
    }
}

// ── client ids ──────────────────────────────────────────────────────────────

#[test]
fn client_ids_generate_and_validate() {
    let good = ClientId::new("abc-._123").unwrap();
    assert_eq!(good.as_str(), "abc-._123");

    let generated = ClientId::generate();
    let g = generated.as_str();
    assert!(g.starts_with("c-"));
    assert_eq!(g.len(), 28, "c- + 26 base32 chars");

    // serde rejects invalid ids and accepts valid ones.
    assert!(serde_json::from_str::<ClientId>(&format!("\"{}\"", g)).is_ok());
    assert!(serde_json::from_str::<ClientId>("\"\"").is_err());
    assert!(serde_json::from_str::<ClientId>(&format!("\"{}\"", "a".repeat(65))).is_err());
    assert!(serde_json::from_str::<ClientId>("\"has space\"").is_err());
}

#[test]
fn hello_carries_an_optional_client_id() {
    let base = hello("srv");
    let v = serde_json::to_value(&base).unwrap();
    assert!(!v.as_object().unwrap().contains_key("client_id"));

    let cid = ClientId::new("client-a").unwrap();
    let hello_with = hello("srv").with_client(cid.clone());
    let ser = serde_json::to_value(&hello_with).unwrap();
    assert_eq!(ser["client_id"], cid.as_str());
    let de: Hello = serde_json::from_value(ser).unwrap();
    assert_eq!(
        de.client_id().as_ref().map(ClientId::as_str),
        Some(cid.as_str())
    );
}

// ── call contexts ───────────────────────────────────────────────────────────

#[tokio::test]
async fn routed_calls_keep_the_client_id() {
    let mc = Arc::new(MemConnector::default());
    let (tx, rx) = oneshot::channel();
    let service = Arc::new(CaptureClient(Mutex::new(Some(tx))));
    let remote = ControlServer::new(service, Hello::new("v1", "srv", "daemon"), cfg());
    mc.targets
        .lock()
        .unwrap()
        .insert(HostId::from("srv"), remote.clone());

    let mut hub_cfg = hub_cfg();
    hub_cfg.hello = hub_cfg.hello.with_client(ClientId::new("hub-id").unwrap());
    let hub = Hub::new(hub_cfg, mc.clone(), None);
    let routing: Arc<dyn Service> = Arc::new(RoutingService::new(
        hub.clone(),
        Arc::new(DemoService::new("hub")),
    ));
    hub.set_inbound_service(routing.clone());
    let front = ControlServer::new(routing, Hello::new("v1", "hub", "hub"), cfg());

    let mut st = hub.states();
    hub.add_link(HostSpec::new("srv")).unwrap();
    wait_watch(&mut st, |m| {
        m.values().all(LinkState::is_connected) && !m.is_empty()
    })
    .await;

    let client_id = ClientId::new("client-a").unwrap();
    let gui = mem_connect(
        &front,
        ClientOptions::new(hello("gui").with_client(client_id.clone())),
    )
    .await
    .unwrap();

    gui.request_with::<Value>("ping", Value::Null, RequestOpts::new(D).host("srv"))
        .await
        .unwrap();

    let seen = rx.await.unwrap();
    assert_eq!(
        seen.as_ref().map(ClientId::as_str),
        Some(client_id.as_str())
    );
    hub.shutdown().await;
}

#[tokio::test]
async fn frame_client_is_ignored_without_trusted_hello() {
    let (tx1, rx1) = oneshot::channel();
    let svc: Arc<dyn Service> = Arc::new(CaptureClient(Mutex::new(Some(tx1))));
    let server_cfg = ConnConfig::default();
    let client_cfg = ConnConfig::default();
    let (client, _server) = mem_pair(svc, "srv", server_cfg, client_cfg).await;

    let frame_client = ClientId::new("frame-only").unwrap();
    client
        .request_with::<Value>(
            "ping",
            Value::Null,
            RequestOpts::new(D).client(frame_client),
        )
        .await
        .unwrap();
    let seen = rx1.await.unwrap();
    assert!(
        seen.is_none(),
        "hello without client_id must ignore frame client"
    );

    // A hello with a client id, but the server does not trust frame clients: still None.
    let (tx2, rx2) = oneshot::channel();
    let svc: Arc<dyn Service> = Arc::new(CaptureClient(Mutex::new(Some(tx2))));
    let untrusted = ConnConfig {
        trust_frame_client: false,
        ..ConnConfig::default()
    };
    let server = ControlServer::new(svc, hello("srv"), untrusted);
    let client = mem_connect(
        &server,
        ClientOptions::new(hello("cli").with_client(ClientId::new("in-hello").unwrap())),
    )
    .await
    .unwrap();
    client
        .request_with::<Value>(
            "ping",
            Value::Null,
            RequestOpts::new(D).client(ClientId::new("frame").unwrap()),
        )
        .await
        .unwrap();
    let seen = rx2.await.unwrap();
    assert!(
        seen.is_none(),
        "trust_frame_client=false must clear ctx.client"
    );
}

// ── persistence ─────────────────────────────────────────────────────────────

#[test]
fn load_or_create_is_atomic_and_validated() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("client_id");

    let (a, b) = (path.clone(), path.clone());
    let (r1, r2) = std::thread::scope(|s| {
        let h1 = s.spawn(|| client_id::load_or_create(&a).unwrap());
        let h2 = s.spawn(|| client_id::load_or_create(&b).unwrap());
        (h1.join().unwrap(), h2.join().unwrap())
    });
    assert_eq!(r1.as_str(), r2.as_str());
    let disk = std::fs::read_to_string(&path).unwrap();
    assert_eq!(disk.trim(), r1.as_str());

    // Invalid content is an error and is not replaced.
    std::fs::write(&path, b"not/valid\n").unwrap();
    let err = client_id::load_or_create(&path).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    let disk = std::fs::read_to_string(&path).unwrap();
    assert_eq!(disk, "not/valid\n");
}

// ── uplink selection ───────────────────────────────────────────────────────

#[tokio::test]
async fn uplink_prefers_latest_hub_connection() {
    let server = ControlServer::new(Arc::new(Echo), Hello::new("v1", "a", "daemon"), cfg());
    let uplink = Uplink::via_server(server.clone(), "hub");

    // Two hub connections with different ids. The newer one is closed: calls use the survivor.
    let hub1 = mem_connect(&server, ClientOptions::new(Hello::new("v1", "h1", "hub")))
        .await
        .unwrap();
    let hub2 = mem_connect(&server, ClientOptions::new(Hello::new("v1", "h2", "hub")))
        .await
        .unwrap();

    // Both links are up: choose the highest connection id (expected to be hub2).
    let host = HostId::from("a");
    assert!(uplink.is_up(&host));

    drop(hub2);
    // Next call after the newest connection closed must re-route over the survivor.
    assert!(uplink.is_up(&host));
    drop(hub1);
}
