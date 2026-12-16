//! Backoff and retry scheduling.

mod common;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use common::{hello, mem_connect};
use tokio::sync::mpsc;
use wasit_control::demo::DemoService;
use wasit_control::{
    connector, connector_with_attempt, ClientOptions, ConnConfig, ConnectError, ControlServer,
    Hello, LinkState, Supervised, SupervisedConfig, SupervisedOptions, SupervisorHooks,
};

fn opts(config: SupervisedConfig) -> (SupervisedOptions, mpsc::UnboundedReceiver<LinkState>) {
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

async fn next_reconnecting(rx: &mut mpsc::UnboundedReceiver<LinkState>) -> LinkState {
    loop {
        let s = rx.recv().await.expect("state channel closed");
        if matches!(s, LinkState::Reconnecting { .. }) {
            return s;
        }
    }
}

async fn next_connected(rx: &mut mpsc::UnboundedReceiver<LinkState>) -> LinkState {
    loop {
        let s = rx.recv().await.expect("state channel closed");
        if matches!(s, LinkState::Connected { .. }) {
            return s;
        }
    }
}

fn approx(actual: Duration, expected: Duration) {
    let diff = actual.abs_diff(expected);
    assert!(
        diff <= Duration::from_millis(50),
        "delay {:?} not within 50ms of {:?}",
        actual,
        expected
    );
}

#[tokio::test(start_paused = true)]
async fn retries_double_then_stop_past_the_cap_until_user_reconnects() {
    let mut cfg = SupervisedConfig::default();
    cfg.backoff.initial = Duration::from_secs(5);
    cfg.backoff.jitter = 0.0;
    let (opts, mut rx) = opts(cfg);
    let tries = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let counted = tries.clone();
    let sup = Supervised::spawn(
        connector(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async { Err(ConnectError::Timeout) }
        }),
        opts,
    );

    // 5 s doubling; the next (1280 s) would exceed the 15 min cap, so 640 s is the last wait.
    let expected = [5u64, 10, 20, 40, 80, 160, 320, 640].map(Duration::from_secs);
    for (i, delay) in expected.into_iter().enumerate() {
        let LinkState::Reconnecting {
            attempt, next_at, ..
        } = next_reconnecting(&mut rx).await
        else {
            unreachable!();
        };
        assert_eq!(attempt, (i + 1) as u32);
        approx(
            next_at
                .duration_since(SystemTime::now())
                .unwrap_or_default(),
            delay,
        );
        tokio::time::advance(delay).await;
        tokio::task::yield_now().await;
    }

    let stopped = loop {
        let s = rx.recv().await.expect("state channel closed");
        assert!(
            !matches!(s, LinkState::Reconnecting { .. }),
            "retried past the cap: {s:?}"
        );
        if matches!(s, LinkState::Failed { .. }) {
            break s;
        }
    };
    let LinkState::Failed { reason, .. } = stopped else {
        unreachable!()
    };
    assert!(
        reason.starts_with("Stopped retrying after 9 attempts: "),
        "{reason}"
    );
    let tried = tries.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(tried, 9);

    // Hours pass: no further attempt, no state change.
    for _ in 0..10 {
        tokio::time::advance(Duration::from_secs(3600)).await;
        tokio::task::yield_now().await;
    }
    assert_eq!(tries.load(std::sync::atomic::Ordering::SeqCst), tried);
    assert!(rx.try_recv().is_err());

    // A person's Connect starts again from the base delay.
    sup.reconnect_now();
    let LinkState::Reconnecting {
        attempt, next_at, ..
    } = next_reconnecting(&mut rx).await
    else {
        unreachable!()
    };
    assert_eq!(attempt, 1);
    assert_eq!(tries.load(std::sync::atomic::Ordering::SeqCst), tried + 1);
    approx(
        next_at
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
        Duration::from_secs(5),
    );

    sup.stop().await;
}

fn scripted_connector(
    server: ControlServer,
    script: Vec<Result<(), ConnectError>>,
) -> wasit_control::Connector {
    let script = Arc::new(Mutex::new(VecDeque::from(script)));
    connector_with_attempt(move |_attempt| {
        let server = server.clone();
        let script = script.clone();
        async move {
            let next = { script.lock().unwrap().pop_front() };
            match next {
                Some(Err(e)) => Err(e),
                _ => {
                    mem_connect(
                        &server,
                        ClientOptions::new(hello("server")).config(ConnConfig::default()),
                    )
                    .await
                }
            }
        }
    })
}

fn demo_server() -> ControlServer {
    ControlServer::in_process(
        Arc::new(DemoService::new("peer")),
        Hello::new("b", "peer", "daemon"),
        ConnConfig::default(),
    )
}

#[tokio::test(start_paused = true)]
async fn success_resets_backoff_and_user_reconnect_is_immediate() {
    let mut cfg = SupervisedConfig::default();
    cfg.backoff.initial = Duration::from_secs(10);
    cfg.backoff.max = Duration::from_secs(900);
    cfg.backoff.jitter = 0.0;
    let (opts, mut rx) = opts(cfg);
    let sup = Supervised::spawn(
        scripted_connector(
            demo_server(),
            vec![
                Err(ConnectError::Timeout),
                Err(ConnectError::Timeout),
                Ok(()),
                Err(ConnectError::Timeout),
            ],
        ),
        opts,
    );

    let first = next_reconnecting(&mut rx).await;
    let LinkState::Reconnecting {
        attempt, next_at, ..
    } = first
    else {
        unreachable!()
    };
    assert_eq!(attempt, 1);
    approx(
        next_at
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
        Duration::from_secs(10),
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    tokio::task::yield_now().await;

    let second = next_reconnecting(&mut rx).await;
    let LinkState::Reconnecting {
        attempt, next_at, ..
    } = second
    else {
        unreachable!()
    };
    assert_eq!(attempt, 2);
    approx(
        next_at
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
        Duration::from_secs(20),
    );
    tokio::time::advance(Duration::from_secs(20)).await;
    tokio::task::yield_now().await;

    let _ = next_connected(&mut rx).await;

    // User reconnect tears down immediately and should reset the backoff counter.
    sup.reconnect_now();
    tokio::task::yield_now().await;

    let LinkState::Reconnecting {
        attempt, next_at, ..
    } = next_reconnecting(&mut rx).await
    else {
        unreachable!()
    };
    assert_eq!(attempt, 1);
    approx(
        next_at
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
        Duration::from_secs(10),
    );

    sup.stop().await;
}

struct Hold;

#[async_trait]
impl SupervisorHooks for Hold {
    async fn hold(&self) -> Option<String> {
        Some("need a person".into())
    }
}

#[tokio::test(start_paused = true)]
async fn held_states_do_not_retry() {
    let mut cfg = SupervisedConfig::default();
    cfg.backoff.initial = Duration::from_secs(5);
    cfg.backoff.jitter = 0.0;
    let (mut opts, mut rx) = opts(cfg);
    opts.hooks = Some(Arc::new(Hold));
    let sup = Supervised::spawn(connector(|| async { Err(ConnectError::Timeout) }), opts);

    let held_state = loop {
        let s = rx.recv().await.expect("state channel closed");
        if matches!(s, LinkState::AuthNeeded { .. }) {
            break s;
        }
    };
    let LinkState::AuthNeeded { held, .. } = held_state else {
        unreachable!()
    };
    assert!(held);

    // Advancing time does not trigger retries while held.
    tokio::time::advance(Duration::from_secs(300)).await;
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());

    sup.stop().await;
}
