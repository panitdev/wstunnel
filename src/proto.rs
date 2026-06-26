use bytes::Bytes;
use http::HeaderMap;

use crate::error::{AuthError, DecodeError};

pub trait Protocol: Send + Sync + 'static {
    type Command: Encode + Decode + Send + 'static;
    type Response: Encode + Decode + Send + 'static;
    type Event: Encode + Decode + Send + 'static;
}

pub trait Encode {
    fn encode(&self) -> Bytes;
}

pub trait Decode: Sized {
    fn decode(buf: Bytes) -> Result<Self, DecodeError>;
}

pub trait Authenticator: Send + Sync + 'static {
    fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> impl std::future::Future<Output = Result<(), AuthError>> + Send;
}
