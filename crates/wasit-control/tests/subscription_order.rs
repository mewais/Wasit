//! A subscription that ends is reported to the peer (`subscription_closed` with `Ended`) strictly
//! before any goodbye the server sends on the same connection, over real sockets.

mod common;

use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use common::*;
use futures::StreamExt;
use serde_json::{json, Value};
use wasit_control::{
    bind_local_exclusive, local_endpoint, CallContext, ClientOptions, CloseReason, ConnClose,
    Connection, ControlClient, ControlServer, Cursor, EventStream, RpcError, Service, RESTARTING,
};

const ROUNDS: usize = 200;

/// The stream of one subscription: one event, then the end. Dropping it (which a pump does
/// right after the end) sends the goodbye, so the goodbye is issued from inside the window
/// between the stream's end and the close frame for it.
struct OneEventThenEnd {
    peer: Connection,
}

impl Drop for OneEventThenEnd {
    fn drop(&mut self) {
        self.peer
            .goodbye(RpcError::new(RESTARTING, "daemon restarting"));
    }
}

struct EventThenEndService;

#[async_trait]
impl Service for EventThenEndService {
    async fn call(
        &self,
        _ctx: CallContext,
        method: &str,
        _params: Value,
    ) -> Result<Value, RpcError> {
        Err(RpcError::method_not_found(method))
    }

    async fn subscribe(
        &self,
        ctx: CallContext,
        _topic: &str,
        _params: Value,
        _from: Option<Cursor>,
    ) -> Result<EventStream, RpcError> {
        let event: Result<(Cursor, Value), CloseReason> = Ok((Cursor::new("1"), json!({ "n": 1 })));
        let guard = OneEventThenEnd { peer: ctx.peer };
        // The guard lives in the stream state: it drops when the pump drops the stream, which
        // is after the stream reported its end.
        let stream = futures::stream::iter(vec![event]).chain(futures::stream::poll_fn({
            let mut guard = Some(guard);
            move |_| {
                // Sent when the stream is finished: the goodbye is then owed after the close.
                let _ = guard.take();
                Poll::Ready(None)
            }
        }));
        Ok(stream.boxed())
    }
}

#[tokio::test]
async fn stream_end_is_written_before_the_goodbye_in_every_round() {
    let base = scratch_dir("suborder");
    for round in 0..ROUNDS {
        let path = base.join(format!("r{round}.sock"));
        let listener = bind_local_exclusive(&path).await.expect("bind");
        let server = ControlServer::new(Arc::new(EventThenEndService), hello("srv"), cfg());
        let s2 = server.clone();
        let serving = tokio::spawn(async move { s2.serve(listener).await });

        let client = within(ControlClient::connect_endpoint(
            &local_endpoint(&path),
            ClientOptions::new(hello("c")),
        ))
        .await
        .expect("connect");
        let mut sub = within(client.subscribe("topic", None))
            .await
            .expect("subscribe");

        let (cursor, payload) = within(sub.next())
            .await
            .expect("event before the stream end");
        assert_eq!(cursor, Cursor::new("1"), "round {round}");
        assert_eq!(payload, json!({ "n": 1 }), "round {round}");

        // The stream end must reach the client as a normal close...
        assert!(
            within(sub.next()).await.is_none(),
            "round {round}: stream must end after its event"
        );
        assert_eq!(
            sub.close_reason(),
            Some(&CloseReason::Ended),
            "round {round}: stream end must arrive before the goodbye (a goodbye first \
             would surface as HostLost)"
        );
        // ...and only then the connection's goodbye.
        match within(client.closed()).await {
            ConnClose::Goodbye { reason } => {
                assert_eq!(reason.code, RESTARTING, "round {round}");
            }
            other => panic!("round {round}: unexpected close {other:?}"),
        }
        // The server keeps serving; only this connection was told to go away.
        serving.abort();
    }
}

/// Plain service: one event, then the stream simply ends.
struct PlainEventThenEnd;

#[async_trait]
impl Service for PlainEventThenEnd {
    async fn call(
        &self,
        _ctx: CallContext,
        method: &str,
        _params: Value,
    ) -> Result<Value, RpcError> {
        Err(RpcError::method_not_found(method))
    }

    async fn subscribe(
        &self,
        _ctx: CallContext,
        _topic: &str,
        _params: Value,
        _from: Option<Cursor>,
    ) -> Result<EventStream, RpcError> {
        let event: Result<(Cursor, Value), CloseReason> = Ok((Cursor::new("1"), json!({ "n": 1 })));
        Ok(futures::stream::iter(vec![event]).boxed())
    }
}

/// The public shape of the scenario: the client has the event, then the server is shut down with
/// `RESTARTING` while the stream is ending.
#[tokio::test]
async fn shutdown_with_restarting_after_an_ended_stream_is_ordered_in_every_round() {
    let base = scratch_dir("suborder2");
    for round in 0..ROUNDS {
        let path = base.join(format!("r{round}.sock"));
        let listener = bind_local_exclusive(&path).await.expect("bind");
        let server = ControlServer::new(Arc::new(PlainEventThenEnd), hello("srv"), cfg());
        let s2 = server.clone();
        let serving = tokio::spawn(async move { s2.serve(listener).await });

        let client = within(ControlClient::connect_endpoint(
            &local_endpoint(&path),
            ClientOptions::new(hello("c")),
        ))
        .await
        .expect("connect");
        let mut sub = within(client.subscribe("topic", None))
            .await
            .expect("subscribe");
        let (cursor, _) = within(sub.next()).await.expect("event");
        assert_eq!(cursor, Cursor::new("1"), "round {round}");

        server
            .shutdown_with(
                RpcError::new(RESTARTING, "daemon restarting"),
                Duration::from_secs(1),
            )
            .await;

        assert!(
            within(sub.next()).await.is_none(),
            "round {round}: stream must end"
        );
        assert_eq!(
            sub.close_reason(),
            Some(&CloseReason::Ended),
            "round {round}: stream end must arrive before the goodbye"
        );
        match within(client.closed()).await {
            ConnClose::Goodbye { reason } => assert_eq!(reason.code, RESTARTING, "round {round}"),
            other => panic!("round {round}: unexpected close {other:?}"),
        }
        serving.abort();
    }
}
