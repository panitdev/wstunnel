use std::{
    collections::HashMap,
    marker::PhantomData,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use bytes::Bytes;
use futures::SinkExt;
use http::HeaderMap;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::Message,
};
use futures::StreamExt;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{
    error::TunnelError,
    frame::{Frame, FrameKind, close_code},
    proto::{Authenticator, Decode, Encode, Protocol},
    stream::EventStream,
};

const PING_INTERVAL: Duration = Duration::from_secs(20);
const PONG_DEADLINE: Duration = Duration::from_secs(10);
const WRITE_CHAN_CAP: usize = 64;
const EVENT_CHAN_CAP: usize = 64;

struct PendingStream {
    tx: mpsc::Sender<Result<Bytes, TunnelError>>,
    expected_event_id: u64,
}

struct RelayInner {
    pending_calls: Mutex<HashMap<u32, oneshot::Sender<Result<Bytes, TunnelError>>>>,
    pending_streams: Mutex<HashMap<u32, PendingStream>>,
    next_stream_id: AtomicU32,
    write_tx: mpsc::Sender<Vec<u8>>,
    pong_notify: Arc<Notify>,
}

impl RelayInner {
    fn cleanup_disconnected(&self) {
        let mut calls = self.pending_calls.lock().unwrap();
        for (_, tx) in calls.drain() {
            let _ = tx.send(Err(TunnelError::Disconnected));
        }
        let mut streams = self.pending_streams.lock().unwrap();
        for (_, ps) in streams.drain() {
            let _ = ps.tx.try_send(Err(TunnelError::Disconnected));
        }
    }

    fn cleanup_heartbeat_timeout(&self) {
        let mut calls = self.pending_calls.lock().unwrap();
        for (_, tx) in calls.drain() {
            let _ = tx.send(Err(TunnelError::HeartbeatTimeout));
        }
        let mut streams = self.pending_streams.lock().unwrap();
        for (_, ps) in streams.drain() {
            let _ = ps.tx.try_send(Err(TunnelError::HeartbeatTimeout));
        }
    }
}

struct AbortOnDrop(Vec<tokio::task::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for h in &self.0 {
            h.abort();
        }
    }
}

pub struct TunnelRelay<P: Protocol> {
    inner: Arc<RelayInner>,
    _abort: AbortOnDrop,
    _phantom: PhantomData<P>,
}

impl<P: Protocol> TunnelRelay<P> {
    pub async fn new(
        ws: WebSocketStream<impl AsyncRead + AsyncWrite + Unpin + Send + 'static>,
        headers: HeaderMap,
        auth: impl Authenticator,
    ) -> Result<Self, TunnelError> {
        auth.authenticate(&headers)
            .await
            .map_err(|_| TunnelError::AuthRejected)?;

        let (write_tx, write_rx) = mpsc::channel::<Vec<u8>>(WRITE_CHAN_CAP);
        let pong_notify = Arc::new(Notify::new());

        let inner = Arc::new(RelayInner {
            pending_calls: Mutex::new(HashMap::new()),
            pending_streams: Mutex::new(HashMap::new()),
            next_stream_id: AtomicU32::new(1),
            write_tx: write_tx.clone(),
            pong_notify: pong_notify.clone(),
        });

        let (sink, stream) = ws.split();

        let write_handle = spawn_write_task(sink, write_rx);
        let read_handle = spawn_read_task(stream, Arc::clone(&inner), write_tx.clone());
        let hb_handle = spawn_heartbeat_task(Arc::clone(&inner), write_tx);

        Ok(Self {
            inner,
            _abort: AbortOnDrop(vec![write_handle, read_handle, hb_handle]),
            _phantom: PhantomData,
        })
    }

    pub async fn call(&self, cmd: P::Command) -> Result<P::Response, TunnelError> {
        let stream_id = self.inner.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let (resp_tx, resp_rx) = oneshot::channel();

        {
            let mut calls = self.inner.pending_calls.lock().unwrap();
            calls.insert(stream_id, resp_tx);
        }

        let frame = Frame::command(stream_id, cmd.encode(), false);
        self.inner
            .write_tx
            .send(frame.encode())
            .await
            .map_err(|_| TunnelError::Disconnected)?;

        let bytes = resp_rx
            .await
            .map_err(|_| TunnelError::Disconnected)??;

        P::Response::decode(bytes).map_err(TunnelError::Decode)
    }

    pub async fn call_streamed(
        &self,
        cmd: P::Command,
    ) -> Result<EventStream<P::Event>, TunnelError> {
        let stream_id = self.inner.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let (evt_tx, evt_rx) = mpsc::channel(EVENT_CHAN_CAP);

        {
            let mut streams = self.inner.pending_streams.lock().unwrap();
            streams.insert(
                stream_id,
                PendingStream {
                    tx: evt_tx,
                    expected_event_id: 0,
                },
            );
        }

        let frame = Frame::command(stream_id, cmd.encode(), true);
        if self.inner.write_tx.send(frame.encode()).await.is_err() {
            self.inner.pending_streams.lock().unwrap().remove(&stream_id);
            return Err(TunnelError::Disconnected);
        }

        Ok(EventStream::new(evt_rx))
    }
}

fn spawn_write_task(
    mut sink: impl futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
        + Unpin
        + Send
        + 'static,
    mut write_rx: mpsc::Receiver<Vec<u8>>,
) -> tokio::task::AbortHandle {
    tokio::spawn(async move {
        while let Some(bytes) = write_rx.recv().await {
            if sink.send(Message::Binary(bytes)).await.is_err() {
                break;
            }
        }
        let _ = sink.close().await;
    })
    .abort_handle()
}

fn spawn_read_task(
    mut stream: impl futures::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + Unpin
        + Send
        + 'static,
    inner: Arc<RelayInner>,
    write_tx: mpsc::Sender<Vec<u8>>,
) -> tokio::task::AbortHandle {
    tokio::spawn(async move {
        while let Some(msg) = stream.next().await {
            match msg {
                Ok(Message::Binary(data)) => {
                    let frame = match Frame::decode(Bytes::from(data)) {
                        Ok(f) => f,
                        Err(e) => {
                            eprintln!("wstunnel relay: frame decode error: {e}");
                            break;
                        }
                    };
                    dispatch_relay_frame(&inner, &write_tx, frame).await;
                }
                Ok(Message::Close(_)) | Err(_) => break,
                Ok(_) => {}
            }
        }
        inner.cleanup_disconnected();
    })
    .abort_handle()
}

async fn dispatch_relay_frame(
    inner: &RelayInner,
    write_tx: &mpsc::Sender<Vec<u8>>,
    frame: Frame,
) {
    match frame.kind {
        FrameKind::Response => {
            let tx = inner
                .pending_calls
                .lock()
                .unwrap()
                .remove(&frame.stream_id);
            if let Some(tx) = tx {
                let _ = tx.send(Ok(frame.payload));
            }
        }

        FrameKind::Event => {
            let result = (|| -> Result<(), TunnelError> {
                let (event_id, body) = frame.event_id_and_body()?;
                let mut streams = inner.pending_streams.lock().unwrap();
                if let Some(ps) = streams.get_mut(&frame.stream_id) {
                    if event_id != ps.expected_event_id {
                        return Err(TunnelError::Protocol(format!(
                            "out-of-order event_id: expected {}, got {event_id}",
                            ps.expected_event_id
                        )));
                    }
                    ps.expected_event_id += 1;
                    let _ = ps.tx.try_send(Ok(body));
                }
                Ok(())
            })();

            if let Err(e) = result {
                let tx = inner
                    .pending_streams
                    .lock()
                    .unwrap()
                    .remove(&frame.stream_id);
                if let Some(ps) = tx {
                    let _ = ps.tx.try_send(Err(TunnelError::Protocol(e.to_string())));
                }
                let close = Frame::close(frame.stream_id, close_code::ERROR);
                let _ = write_tx.send(close.encode()).await;
            }
        }

        FrameKind::Close => {
            let code = match frame.close_code() {
                Ok(c) => c,
                Err(_) => close_code::ERROR,
            };

            {
                let mut calls = inner.pending_calls.lock().unwrap();
                if let Some(tx) = calls.remove(&frame.stream_id) {
                    let err = if code == close_code::ERROR {
                        TunnelError::StreamReset
                    } else {
                        TunnelError::Disconnected
                    };
                    let _ = tx.send(Err(err));
                }
            }

            {
                let mut streams = inner.pending_streams.lock().unwrap();
                if let Some(ps) = streams.remove(&frame.stream_id) {
                    // on ERROR, surface the error before the channel closes naturally
                    if code == close_code::ERROR {
                        let _ = ps.tx.try_send(Err(TunnelError::StreamReset));
                    }
                }
            }
        }

        FrameKind::Pong => {
            inner.pong_notify.notify_one();
        }

        FrameKind::Ping => {
            let _ = write_tx.send(Frame::pong().encode()).await;
        }

        FrameKind::Command => {}
    }
}

fn spawn_heartbeat_task(
    inner: Arc<RelayInner>,
    write_tx: mpsc::Sender<Vec<u8>>,
) -> tokio::task::AbortHandle {
    tokio::spawn(async move {
        // Delay first tick so the connection is established before the first PING.
        let start = tokio::time::Instant::now() + PING_INTERVAL;
        let mut interval = tokio::time::interval_at(start, PING_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;

            let notified = inner.pong_notify.notified();
            if write_tx.send(Frame::ping().encode()).await.is_err() {
                break;
            }

            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(PONG_DEADLINE) => {
                    inner.cleanup_heartbeat_timeout();
                    break;
                }
            }
        }
    })
    .abort_handle()
}
