use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::TunnelError;

pub const HEADER_LEN: usize = 10;
pub const FLAG_EXPECTS_STREAM: u8 = 0x01;

pub mod close_code {
    pub const CLEAN: u8 = 0x00;
    pub const ERROR: u8 = 0x01;
    pub const TIMEOUT: u8 = 0x02;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    Command,
    Response,
    Event,
    Close,
    Ping,
    Pong,
}

impl FrameKind {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::Command => 0x01,
            Self::Response => 0x02,
            Self::Event => 0x03,
            Self::Close => 0x04,
            Self::Ping => 0x05,
            Self::Pong => 0x06,
        }
    }

    pub fn from_u8(b: u8) -> Result<Self, TunnelError> {
        match b {
            0x01 => Ok(Self::Command),
            0x02 => Ok(Self::Response),
            0x03 => Ok(Self::Event),
            0x04 => Ok(Self::Close),
            0x05 => Ok(Self::Ping),
            0x06 => Ok(Self::Pong),
            _ => Err(TunnelError::Protocol(format!("unknown frame type: {b:#04x}"))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Frame {
    pub stream_id: u32,
    pub kind: FrameKind,
    pub flags: u8,
    pub payload: Bytes,
}

impl Frame {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = BytesMut::with_capacity(HEADER_LEN + self.payload.len());
        buf.put_u32_le(self.stream_id);
        buf.put_u8(self.kind.as_u8());
        buf.put_u8(self.flags);
        buf.put_u32_le(self.payload.len() as u32);
        buf.put_slice(&self.payload);
        buf.to_vec()
    }

    pub fn decode(buf: Bytes) -> Result<Self, TunnelError> {
        if buf.len() < HEADER_LEN {
            return Err(TunnelError::Protocol(format!(
                "frame too short: {} bytes",
                buf.len()
            )));
        }
        let mut cur = buf;
        let stream_id = cur.get_u32_le();
        let type_byte = cur.get_u8();
        let flags = cur.get_u8();
        let len = cur.get_u32_le() as usize;
        if cur.remaining() < len {
            return Err(TunnelError::Protocol(format!(
                "payload too short: expected {len}, got {}",
                cur.remaining()
            )));
        }
        let payload = cur.copy_to_bytes(len);
        let kind = FrameKind::from_u8(type_byte)?;
        Ok(Frame {
            stream_id,
            kind,
            flags,
            payload,
        })
    }

    pub fn expects_stream(&self) -> bool {
        self.flags & FLAG_EXPECTS_STREAM != 0
    }

    pub fn command(stream_id: u32, payload: Bytes, expects_stream: bool) -> Self {
        let flags = if expects_stream { FLAG_EXPECTS_STREAM } else { 0 };
        Self {
            stream_id,
            kind: FrameKind::Command,
            flags,
            payload,
        }
    }

    pub fn response(stream_id: u32, payload: Bytes) -> Self {
        Self {
            stream_id,
            kind: FrameKind::Response,
            flags: 0,
            payload,
        }
    }

    pub fn event(stream_id: u32, event_id: u64, payload: Bytes) -> Self {
        let mut buf = BytesMut::with_capacity(8 + payload.len());
        buf.put_u64_le(event_id);
        buf.put_slice(&payload);
        Self {
            stream_id,
            kind: FrameKind::Event,
            flags: 0,
            payload: buf.freeze(),
        }
    }

    pub fn close(stream_id: u32, code: u8) -> Self {
        Self {
            stream_id,
            kind: FrameKind::Close,
            flags: 0,
            payload: Bytes::copy_from_slice(&[code]),
        }
    }

    pub fn ping() -> Self {
        Self {
            stream_id: 0,
            kind: FrameKind::Ping,
            flags: 0,
            payload: Bytes::new(),
        }
    }

    pub fn pong() -> Self {
        Self {
            stream_id: 0,
            kind: FrameKind::Pong,
            flags: 0,
            payload: Bytes::new(),
        }
    }

    pub fn event_id_and_body(&self) -> Result<(u64, Bytes), TunnelError> {
        if self.payload.len() < 8 {
            return Err(TunnelError::Protocol("EVENT payload too short".into()));
        }
        let mut cur = self.payload.clone();
        let event_id = cur.get_u64_le();
        Ok((event_id, cur))
    }

    pub fn close_code(&self) -> Result<u8, TunnelError> {
        if self.payload.is_empty() {
            return Err(TunnelError::Protocol("CLOSE payload empty".into()));
        }
        Ok(self.payload[0])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_command() {
        let f = Frame::command(42, Bytes::from_static(b"hello"), false);
        let encoded = f.encode();
        let decoded = Frame::decode(Bytes::from(encoded)).unwrap();
        assert_eq!(decoded.stream_id, 42);
        assert_eq!(decoded.kind, FrameKind::Command);
        assert!(!decoded.expects_stream());
        assert_eq!(decoded.payload, Bytes::from_static(b"hello"));
    }

    #[test]
    fn roundtrip_event() {
        let f = Frame::event(7, 99, Bytes::from_static(b"data"));
        let encoded = f.encode();
        let decoded = Frame::decode(Bytes::from(encoded)).unwrap();
        let (eid, body) = decoded.event_id_and_body().unwrap();
        assert_eq!(eid, 99);
        assert_eq!(body, Bytes::from_static(b"data"));
    }

    #[test]
    fn roundtrip_close() {
        let f = Frame::close(1, close_code::ERROR);
        let encoded = f.encode();
        let decoded = Frame::decode(Bytes::from(encoded)).unwrap();
        assert_eq!(decoded.close_code().unwrap(), close_code::ERROR);
    }

    #[test]
    fn decode_too_short() {
        let result = Frame::decode(Bytes::from_static(b"\x00\x01\x02"));
        assert!(matches!(result, Err(TunnelError::Protocol(_))));
    }
}
