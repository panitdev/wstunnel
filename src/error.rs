use thiserror::Error;

#[derive(Debug, Error, Clone)]
pub enum DecodeError {
    #[error("buffer too short: need {need}, have {have}")]
    TooShort { need: usize, have: usize },
    #[error("invalid data: {0}")]
    Invalid(String),
}

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("{0}")]
    Rejected(String),
}

#[derive(Debug, Error)]
pub enum TunnelError {
    #[error("websocket error: {0}")]
    WebSocket(Box<tokio_tungstenite::tungstenite::Error>),
    #[error("auth rejected")]
    AuthRejected,
    #[error("decode error: {0}")]
    Decode(#[from] DecodeError),
    #[error("stream reset by remote")]
    StreamReset,
    #[error("connection lost")]
    Disconnected,
    #[error("heartbeat timeout")]
    HeartbeatTimeout,
    #[error("protocol violation: {0}")]
    Protocol(String),
}

impl From<tokio_tungstenite::tungstenite::Error> for TunnelError {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::WebSocket(Box::new(e))
    }
}
