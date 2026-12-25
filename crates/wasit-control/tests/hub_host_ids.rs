//! Routing by link ids vs remote host ids.

mod common;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::*;
use serde_json::Value;
use tokio::task::JoinHandle;
use wasit_control::demo::DemoService;
use wasit_control::{
    bind_local_exclusive, codes, local_endpoint, Attempt, CallError, ClientOptions, ConnectError,
    ControlClient, ControlServer, Hello, HostId, HostSpec, Hub, HubConfig, LinkConnector,
    LinkState, RequestOpts, RoutingService, Service, Uplink,
};

const D: Duration = Duration::from_secs(10);

#[derive(Default)]
struct SocketConnector {
    addrs: Mutex<HashMap<HostId, PathBuf>>, // link id → socket path
}

impl SocketConnector {
    fn set_target(&self, link: &str, path: PathBuf) {
        self.addrs.lock().unwrap().insert(link.into(), path);
    }
}

#[async_trait]
impl LinkConnector for SocketConnector {
    async fn connect(
        &self,
        spec: &HostSpec,
        opts: ClientOptions,
        _attempt: Attempt,
    ) -> Result<ControlClient, ConnectError> {
        let path = self.addrs.lock().unwrap().get(&spec.id).cloned();
        match path {
            Some(p) => ControlClient::connect_endpoint(&local_endpoint(&p), opts).await,
            None => Err(ConnectError::Io(format!("no route to {}", spec.id))),
        }
    }

    async fn hold(&self, _spec: &HostSpec) -> Option<String> {
        None
    }
}

fn hub_cfg(host: &str) -> HubConfig {
    let mut c = HubConfig::new(Hello::new("v1", host, "hub"));
    c.supervise.backoff.initial = Duration::from_millis(5);
    c.supervise.backoff.max = Duration::from_millis(40);
    c
}

async fn serve_demo(path: PathBuf, host: &str) -> (ControlServer, JoinHandle<std::io::Result<()>>) {
    let listener = bind_local_exclusive(&path).await.expect("bind");
    let server = ControlServer::new(
        Arc::new(DemoService::new(host)),
        Hello::new("v1", host, "daemon"),
        cfg(),
    );
    let s = server.clone();
    let task = tokio::spawn(async move { s.serve(listener).await });
    (server, task)
}

async fn serve_front(
    path: PathBuf,
    service: Arc<dyn Service>,
) -> (ControlServer, JoinHandle<std::io::Result<()>>) {
    let listener = bind_local_exclusive(&path).await.expect("bind");
    let server = ControlServer::new(service, Hello::new("v1", "hub", "hub"), cfg());
    let s = server.clone();
    let task = tokio::spawn(async move { s.serve(listener).await });
    (server, task)
}

fn to(host: &str) -> RequestOpts {
    RequestOpts::new(D).host(host)
}

#[tokio::test]
async fn routing_reaches_by_link_id_and_remote_host_id() {
    let dir = scratch_dir("hub-host-ids-1");
    let link_path = dir.join("link.sock");
    let (remote, remote_task) = serve_demo(link_path.clone(), "y").await;

    let connector = Arc::new(SocketConnector::default());
    connector.set_target("x", link_path.clone());
    let hub = Hub::new(hub_cfg("hub"), connector.clone(), None);
    let routing: Arc<dyn Service> = Arc::new(RoutingService::new(
        hub.clone(),
        Arc::new(DemoService::new("hub")),
    ));
    hub.set_inbound_service(routing.clone());
    let front_path = dir.join("front.sock");
    let (front, front_task) = serve_front(front_path.clone(), routing).await;

    hub.add_link(HostSpec::new("x")).unwrap();
    let mut st = hub.states();
    wait_watch(&mut st, |m| {
        m.get(&HostId::from("x"))
            .is_some_and(LinkState::is_connected)
    })
    .await;

    let gui = ControlClient::connect_endpoint(
        &local_endpoint(&front_path),
        ClientOptions::new(hello("gui")),
    )
    .await
    .unwrap();

    let who_x: String = gui
        .request_with("whoami", Value::Null, to("x"))
        .await
        .unwrap();
    assert_eq!(who_x, "y");
    let who_y: String = gui
        .request_with("whoami", Value::Null, to("y"))
        .await
        .unwrap();
    assert_eq!(who_y, "y");

    let up = Uplink::via_hub(hub.clone());
    let who: String = serde_json::from_value(
        up.call(&HostId::from("y"), "whoami", Value::Null, D)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(who, "y");

    hub.shutdown().await;
    front.shutdown(D).await;
    within(front_task).await.unwrap().unwrap();
    remote.shutdown(D).await;
    within(remote_task).await.unwrap().unwrap();
}

#[tokio::test]
async fn duplicate_remote_host_id_errors_and_link_ids_still_route() {
    let dir = scratch_dir("hub-host-ids-2");
    let p1 = dir.join("x1.sock");
    let p2 = dir.join("x2.sock");
    let (r1, t1) = serve_demo(p1.clone(), "y").await;
    let (r2, t2) = serve_demo(p2.clone(), "y").await;

    let connector = Arc::new(SocketConnector::default());
    connector.set_target("x1", p1.clone());
    connector.set_target("x2", p2.clone());

    let hub = Hub::new(hub_cfg("hub"), connector.clone(), None);
    let routing: Arc<dyn Service> = Arc::new(RoutingService::new(
        hub.clone(),
        Arc::new(DemoService::new("hub")),
    ));
    hub.set_inbound_service(routing.clone());
    let front_path = dir.join("front.sock");
    let (front, front_task) = serve_front(front_path.clone(), routing).await;

    hub.add_link(HostSpec::new("x1")).unwrap();
    hub.add_link(HostSpec::new("x2")).unwrap();
    let mut st = hub.states();
    wait_watch(&mut st, |m| {
        m.len() == 2 && m.values().all(LinkState::is_connected)
    })
    .await;

    let gui = ControlClient::connect_endpoint(
        &local_endpoint(&front_path),
        ClientOptions::new(hello("gui")),
    )
    .await
    .unwrap();

    let who_x1: String = gui
        .request_with("whoami", Value::Null, to("x1"))
        .await
        .unwrap();
    assert_eq!(who_x1, "y");

    let err = gui
        .request_with::<Value>("whoami", Value::Null, to("y"))
        .await
        .unwrap_err();
    match err {
        CallError::Rpc(r) => {
            assert_eq!(r.code, codes::HOST_UNKNOWN);
            let msg = r.message.to_lowercase();
            assert!(msg.contains("x1"), "{}", r.message);
            assert!(msg.contains("x2"), "{}", r.message);
        }
        other => panic!("unexpected {other:?}"),
    }

    hub.shutdown().await;
    front.shutdown(D).await;
    within(front_task).await.unwrap().unwrap();
    r1.shutdown(D).await;
    r2.shutdown(D).await;
    within(t1).await.unwrap().unwrap();
    within(t2).await.unwrap().unwrap();
}

#[tokio::test]
async fn uplink_change_wakes_waiting_sender_when_remote_host_id_connects() {
    let dir = scratch_dir("hub-host-ids-3");
    let link_path = dir.join("alias.sock");
    let (remote, task) = serve_demo(link_path.clone(), "y").await;

    let connector = Arc::new(SocketConnector::default());
    connector.set_target("alias", link_path.clone());

    let hub = Hub::new(hub_cfg("hub"), connector.clone(), None);
    let uplink = Uplink::via_hub(hub.clone());
    let host_y = HostId::from("y");
    assert!(!uplink.is_up(&host_y));
    let mut changes = uplink.changes();
    let changed = changes.changed();

    hub.add_link(HostSpec::new("alias")).unwrap();
    let mut st = hub.states();
    wait_watch(&mut st, |m| {
        m.values().all(LinkState::is_connected) && m.len() == 1
    })
    .await;
    within(changed).await;
    assert!(uplink.is_up(&host_y));

    let who: String = serde_json::from_value(
        uplink
            .call(&host_y, "whoami", Value::Null, D)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(who, "y");

    hub.shutdown().await;
    remote.shutdown(D).await;
    within(task).await.unwrap().unwrap();
}
