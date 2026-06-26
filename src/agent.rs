use std::{marker::PhantomData, sync::Arc, time::Duration};

use futures::{Future, SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::{
    error::TunnelError,
    frame::{Frame, FrameKind, close_code},
    proto::{Decode, Encode, Protocol},
    stream::StreamSink,
};

pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

type CallHandler<C, R> =
    Arc<dyn Fn(C) -> BoxFuture<'static, R> + Send + Sync + 'static>;
type StreamHandler<C, E> =
    Arc<dyn Fn(C, StreamSink<E>) -> BoxFuture<'static, ()> + Send + Sync + 'static>;

pub struct AgentConfig {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(30),
        }
    }
}

struct AgentShared<P: Protocol> {
    call_handler: std::sync::Mutex<Option<CallHandler<P::Command, P::Response>>>,
    stream_handler: std::sync::Mutex<Option<StreamHandler<P::Command, P::Event>>>,
}

pub struct TunnelAgent<P: Protocol> {
    shared: Arc<AgentShared<P>>,
    _phantom: PhantomData<P>,
}

pub type DialFn = Arc<
    dyn Fn() -> BoxFuture<'static, Result<(BoxSink, BoxSource), TunnelError>>
        + Send
        + Sync
        + 'static,
>;

pub type BoxSink = Box<
    dyn futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
        + Send
        + Unpin
        + 'static,
>;
pub type BoxSource = Box<
    dyn futures::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Send
        + Unpin
        + 'static,
>;

impl<P: Protocol> TunnelAgent<P> {
    pub async fn connect(
        url: &str,
        headers: http::HeaderMap,
        config: AgentConfig,
    ) -> Result<Self, TunnelError> {
        use tokio_tungstenite::{connect_async, tungstenite::client::IntoClientRequest};
        let url = url.to_owned();
        let dial_fn: DialFn = Arc::new(move || {
            let url = url.clone();
            let headers = headers.clone();
            Box::pin(async move {
                let mut req = url.into_client_request()?;
                req.headers_mut().extend(headers);
                let (ws, _) = connect_async(req).await?;
                let (sink, source) = futures::StreamExt::split(ws);
                Ok((Box::new(sink) as BoxSink, Box::new(source) as BoxSource))
            })
        });
        Ok(Self::with_dial_fn(dial_fn, config))
    }

    pub fn with_dial_fn(dial_fn: DialFn, config: AgentConfig) -> Self {
        let shared = Arc::new(AgentShared {
            call_handler: std::sync::Mutex::new(None),
            stream_handler: std::sync::Mutex::new(None),
        });
        let shared_clone = Arc::clone(&shared);
        tokio::spawn(reconnect_loop(shared_clone, dial_fn, config));
        Self {
            shared,
            _phantom: PhantomData,
        }
    }

    pub fn on_call<H>(&self, handler: H)
    where
        H: Fn(P::Command) -> BoxFuture<'static, P::Response> + Send + Sync + 'static,
    {
        *self.shared.call_handler.lock().unwrap() = Some(Arc::new(handler));
    }

    pub fn on_call_streamed<H>(&self, handler: H)
    where
        H: Fn(P::Command, StreamSink<P::Event>) -> BoxFuture<'static, ()>
            + Send
            + Sync
            + 'static,
    {
        *self.shared.stream_handler.lock().unwrap() = Some(Arc::new(handler));
    }
}

async fn reconnect_loop<P: Protocol>(
    shared: Arc<AgentShared<P>>,
    dial_fn: DialFn,
    config: AgentConfig,
) {
    let mut backoff = config.initial_backoff;
    loop {
        match dial_fn().await {
            Ok((sink, source)) => {
                backoff = config.initial_backoff;
                run_connection(Arc::clone(&shared), sink, source).await;
            }
            Err(e) => {
                eprintln!("wstunnel agent: dial failed: {e}");
            }
        }
        let sleep_ms = jitter(backoff);
        tokio::time::sleep(sleep_ms).await;
        backoff = (backoff * 2).min(config.max_backoff);
    }
}

fn jitter(d: Duration) -> Duration {
    let ms = d.as_millis() as i64;
    // pct in -20..=20 using subsecond nanos as cheap pseudo-random source
    let pct = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos()
        % 41) as i64
        - 20;
    let jittered = (ms + ms * pct / 100).max(1) as u64;
    Duration::from_millis(jittered)
}

async fn run_connection<P: Protocol>(
    shared: Arc<AgentShared<P>>,
    sink: BoxSink,
    source: BoxSource,
) {
    let (write_tx, write_rx) = mpsc::channel::<Vec<u8>>(64);

    tokio::spawn(async move {
        let mut sink = sink;
        let mut write_rx = write_rx;
        while let Some(bytes) = write_rx.recv().await {
            if SinkExt::send(&mut *sink, Message::Binary(bytes))
                .await
                .is_err()
            {
                break;
            }
        }
    });

    let mut source = source;
    while let Some(msg) = source.next().await {
        match msg {
            Ok(Message::Binary(data)) => {
                let frame = match Frame::decode(bytes::Bytes::from(data)) {
                    Ok(f) => f,
                    Err(e) => {
                        eprintln!("wstunnel agent: frame decode error: {e}");
                        break;
                    }
                };
                dispatch_agent_frame(Arc::clone(&shared), frame, write_tx.clone()).await;
            }
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(_) => {}
        }
    }
}

async fn dispatch_agent_frame<P: Protocol>(
    shared: Arc<AgentShared<P>>,
    frame: Frame,
    write_tx: mpsc::Sender<Vec<u8>>,
) {
    match frame.kind {
        FrameKind::Command => {
            let stream_id = frame.stream_id;
            let expects_stream = frame.expects_stream();

            let cmd = match P::Command::decode(frame.payload) {
                Ok(c) => c,
                Err(_) => {
                    let _ = write_tx
                        .send(Frame::close(stream_id, close_code::ERROR).encode())
                        .await;
                    return;
                }
            };

            if expects_stream {
                let handler = shared.stream_handler.lock().unwrap().clone();
                if let Some(handler) = handler {
                    let sink = StreamSink::new(stream_id, write_tx);
                    tokio::spawn(async move {
                        handler(cmd, sink).await;
                    });
                } else {
                    let _ = write_tx
                        .send(Frame::close(stream_id, close_code::ERROR).encode())
                        .await;
                }
            } else {
                let handler = shared.call_handler.lock().unwrap().clone();
                if let Some(handler) = handler {
                    tokio::spawn(async move {
                        let result = tokio::spawn(handler(cmd)).await;
                        match result {
                            Ok(resp) => {
                                let frame = Frame::response(stream_id, resp.encode());
                                let _ = write_tx.send(frame.encode()).await;
                            }
                            Err(_) => {
                                let _ = write_tx
                                    .send(Frame::close(stream_id, close_code::ERROR).encode())
                                    .await;
                            }
                        }
                    });
                } else {
                    let _ = write_tx
                        .send(Frame::close(stream_id, close_code::ERROR).encode())
                        .await;
                }
            }
        }

        FrameKind::Ping => {
            let _ = write_tx.send(Frame::pong().encode()).await;
        }

        _ => {}
    }
}
