use std::sync::Arc;

use futures::StreamExt;
use http::HeaderMap;
use tokio::sync::mpsc;
use tokio_tungstenite::{accept_async, client_async};

use crate::{
    agent::{AgentConfig, BoxSink, BoxSource, DialFn, TunnelAgent},
    error::{AuthError, TunnelError},
    proto::{Authenticator, Protocol},
    relay::TunnelRelay,
};

pub struct NoopAuthenticator;

impl Authenticator for NoopAuthenticator {
    async fn authenticate(&self, _headers: &HeaderMap) -> Result<(), AuthError> {
        Ok(())
    }
}

pub struct TestHarness<P: Protocol> {
    pub agent: TunnelAgent<P>,
    conn_tx: mpsc::Sender<(BoxSink, BoxSource)>,
}

impl<P: Protocol> TestHarness<P> {
    pub async fn new() -> (Self, TunnelRelay<P>) {
        let (conn_tx, conn_rx) = mpsc::channel::<(BoxSink, BoxSource)>(8);
        let conn_rx_shared = Arc::new(tokio::sync::Mutex::new(conn_rx));

        let dial_fn: DialFn = {
            let rx = Arc::clone(&conn_rx_shared);
            Arc::new(move || {
                let rx = Arc::clone(&rx);
                Box::pin(async move {
                    rx.lock().await.recv().await.ok_or(TunnelError::Disconnected)
                })
            })
        };

        let agent = TunnelAgent::with_dial_fn(dial_fn, AgentConfig::default());

        let (server_half, client_half) = tokio::io::duplex(256 * 1024);
        let (server_ws, client_ws) = tokio::join!(
            accept_async(server_half),
            client_async("ws://test.local", client_half),
        );
        let server_ws = server_ws.expect("server ws handshake");
        let (client_ws, _) = client_ws.expect("client ws handshake");

        let relay = TunnelRelay::new(server_ws, HeaderMap::new(), NoopAuthenticator)
            .await
            .expect("relay new");

        let (client_sink, client_source) = client_ws.split();
        conn_tx
            .send((Box::new(client_sink), Box::new(client_source)))
            .await
            .expect("send initial connection");

        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        (Self { agent, conn_tx }, relay)
    }

    /// Creates a fresh relay and feeds the agent side of the new connection to the agent's
    /// reconnect loop. Use after dropping the previous relay.
    pub async fn accept_relay(&self) -> TunnelRelay<P> {
        let (server_half, client_half) = tokio::io::duplex(256 * 1024);
        let (server_ws, client_ws) = tokio::join!(
            accept_async(server_half),
            client_async("ws://test.local", client_half),
        );
        let server_ws = server_ws.expect("server ws handshake");
        let (client_ws, _) = client_ws.expect("client ws handshake");

        let relay = TunnelRelay::new(server_ws, HeaderMap::new(), NoopAuthenticator)
            .await
            .expect("relay new");

        let (sink, source) = client_ws.split();
        self.conn_tx
            .send((Box::new(sink), Box::new(source)))
            .await
            .expect("send reconnect connection");

        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        relay
    }
}
