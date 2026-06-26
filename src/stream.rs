use std::{
    marker::PhantomData,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
};



use bytes::Bytes;
use futures::Stream;
use tokio::sync::mpsc;

use crate::{
    error::TunnelError,
    frame::{Frame, close_code},
    proto::{Decode, Encode},
};

pub struct EventStream<E> {
    rx: mpsc::Receiver<Result<Bytes, TunnelError>>,
    _phantom: PhantomData<E>,
}

// EventStream holds no pin-sensitive fields; the Receiver is heap-allocated.
impl<E> Unpin for EventStream<E> {}

impl<E> EventStream<E> {
    pub(crate) fn new(rx: mpsc::Receiver<Result<Bytes, TunnelError>>) -> Self {
        Self {
            rx,
            _phantom: PhantomData,
        }
    }
}

impl<E: Decode + Send + 'static> Stream for EventStream<E> {
    type Item = Result<E, TunnelError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut().rx.poll_recv(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                Poll::Ready(Some(E::decode(bytes).map_err(TunnelError::Decode)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub struct StreamSink<E> {
    stream_id: u32,
    event_id: AtomicU64,
    write_tx: mpsc::Sender<Vec<u8>>,
    _phantom: PhantomData<E>,
}

impl<E: Encode + Send + 'static> StreamSink<E> {
    pub(crate) fn new(stream_id: u32, write_tx: mpsc::Sender<Vec<u8>>) -> Self {
        Self {
            stream_id,
            event_id: AtomicU64::new(0),
            write_tx,
            _phantom: PhantomData,
        }
    }

    pub async fn emit(&self, event: E) -> Result<(), TunnelError> {
        let eid = self.event_id.fetch_add(1, Ordering::Relaxed);
        let frame = Frame::event(self.stream_id, eid, event.encode());
        self.write_tx
            .send(frame.encode())
            .await
            .map_err(|_| TunnelError::Disconnected)
    }

    pub async fn close(self) -> Result<(), TunnelError> {
        let frame = Frame::close(self.stream_id, close_code::CLEAN);
        self.write_tx
            .send(frame.encode())
            .await
            .map_err(|_| TunnelError::Disconnected)
    }

    pub async fn close_err(self) -> Result<(), TunnelError> {
        let frame = Frame::close(self.stream_id, close_code::ERROR);
        self.write_tx
            .send(frame.encode())
            .await
            .map_err(|_| TunnelError::Disconnected)
    }
}
