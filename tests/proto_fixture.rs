//! Shared test protocol. Each test file includes this via `mod proto_fixture;`.

use bytes::Bytes;
use wstunnel::{Decode, DecodeError, Encode, Protocol};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cmd(pub u8);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resp(pub u8);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evt(pub u8);

impl Encode for Cmd {
    fn encode(&self) -> Bytes {
        Bytes::copy_from_slice(&[self.0])
    }
}
impl Decode for Cmd {
    fn decode(buf: Bytes) -> Result<Self, DecodeError> {
        if buf.is_empty() {
            return Err(DecodeError::TooShort { need: 1, have: 0 });
        }
        Ok(Cmd(buf[0]))
    }
}

impl Encode for Resp {
    fn encode(&self) -> Bytes {
        Bytes::copy_from_slice(&[self.0])
    }
}
impl Decode for Resp {
    fn decode(buf: Bytes) -> Result<Self, DecodeError> {
        if buf.is_empty() {
            return Err(DecodeError::TooShort { need: 1, have: 0 });
        }
        Ok(Resp(buf[0]))
    }
}

impl Encode for Evt {
    fn encode(&self) -> Bytes {
        Bytes::copy_from_slice(&[self.0])
    }
}
impl Decode for Evt {
    fn decode(buf: Bytes) -> Result<Self, DecodeError> {
        if buf.is_empty() {
            return Err(DecodeError::TooShort { need: 1, have: 0 });
        }
        Ok(Evt(buf[0]))
    }
}

pub struct TestProto;

impl Protocol for TestProto {
    type Command = Cmd;
    type Response = Resp;
    type Event = Evt;
}
