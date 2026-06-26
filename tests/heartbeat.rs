mod proto_fixture;
use proto_fixture::TestProto;

use std::sync::Arc;

use futures::StreamExt as _;
use http::HeaderMap;
use tokio_tungstenite::{accept_async, client_async};
use wstunnel::{TunnelError, testing::NoopAuthenticator};

/// Connect a relay to a raw WS client that reads frames but never sends PONGs.
/// With paused time, advance past ping-interval (20s) + pong-deadline (10s).
/// The relay must surface HeartbeatTimeout (or Disconnected) on any pending call.
#[tokio::test]
async fn heartbeat_timeout_drops_pending_calls() {
    tokio::time::pause();

    let (server_half, client_half) = tokio::io::duplex(256 * 1024);

    let (server_ws, client_ws) = tokio::join!(
        accept_async(server_half),
        client_async("ws://test.local", client_half),
    );
    let server_ws = server_ws.expect("server handshake");
    let (client_ws, _) = client_ws.expect("client handshake");

    let relay = Arc::new(
        wstunnel::TunnelRelay::<TestProto>::new(server_ws, HeaderMap::new(), NoopAuthenticator)
            .await
            .expect("relay"),
    );

    // Consume frames on the client side but never send PONGs.
    tokio::spawn(async move {
        let (_, mut source) = client_ws.split();
        while source.next().await.is_some() {}
    });

    // Issue a call — it hangs because there's no agent handler.
    let relay_clone = Arc::clone(&relay);
    let call_task = tokio::spawn(async move {
        relay_clone
            .call(proto_fixture::Cmd(0))
            .await
    });

    // Let the call register in the dispatch table.
    tokio::task::yield_now().await;

    // Advance past PING interval (20 s) + PONG deadline (10 s) = 30 s.
    tokio::time::advance(std::time::Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let result = call_task.await.expect("join");
    assert!(
        matches!(
            result,
            Err(TunnelError::HeartbeatTimeout | TunnelError::Disconnected)
        ),
        "expected heartbeat or disconnect error, got {result:?}",
    );
}
