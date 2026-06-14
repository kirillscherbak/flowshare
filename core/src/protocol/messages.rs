//! Strongly-typed FlowShare protocol messages.
//!
//! The actual structs are generated from `flowshare.proto` by `prost-build`
//! and included verbatim from `$OUT_DIR`. This module adds:
//!   * a unified [`ProtocolError`] for encode/decode failures,
//!   * convenience `encode_envelope` / `decode_envelope` helpers, and
//!   * a small builder API for the most common payloads.

use prost::Message;
use thiserror::Error;

#[allow(clippy::all, missing_debug_implementations)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/flowshare.v1.rs"));
}

// Re-export every generated top-level type, plus the two `oneof` enums that
// prost emits inside dedicated submodules (`Envelope::payload`,
// `TransferOffer::kind`). Other messages don't have nested oneofs, so no
// submodule is generated for them.
pub use generated::{envelope::Payload, transfer_offer::Kind as TransferKind, *};

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),

    #[error("protobuf encode error: {0}")]
    Encode(#[from] prost::EncodeError),

    #[error("envelope had no payload set")]
    EmptyEnvelope,

    #[error("unexpected message: expected {expected}, got {got}")]
    Unexpected {
        expected: &'static str,
        got: &'static str,
    },
}

/// Encode an [`Envelope`] to a freshly allocated byte buffer.
pub fn encode_envelope(env: &Envelope) -> Result<Vec<u8>, ProtocolError> {
    let mut buf = Vec::with_capacity(env.encoded_len());
    env.encode(&mut buf)?;
    Ok(buf)
}

/// Decode bytes (typically the payload of one frame) into an [`Envelope`].
/// Empty envelopes (no `payload` oneof set) are rejected as a protocol error.
pub fn decode_envelope(bytes: &[u8]) -> Result<Envelope, ProtocolError> {
    let env = Envelope::decode(bytes)?;
    if env.payload.is_none() {
        return Err(ProtocolError::EmptyEnvelope);
    }
    Ok(env)
}

// ---------------------------------------------------------------------------
//  Convenience constructors
// ---------------------------------------------------------------------------

impl Envelope {
    pub fn from_payload(payload: Payload) -> Self {
        Self {
            payload: Some(payload),
        }
    }

    pub fn hello(msg: Hello) -> Self {
        Self::from_payload(Payload::Hello(msg))
    }

    pub fn hello_ack(msg: HelloAck) -> Self {
        Self::from_payload(Payload::HelloAck(msg))
    }

    pub fn close(code: CloseCode, reason: impl Into<String>) -> Self {
        Self::from_payload(Payload::Close(Close {
            code: code as u32,
            reason: reason.into(),
        }))
    }

    /// Static name of the variant, useful for error messages and tracing.
    pub fn variant_name(&self) -> &'static str {
        match &self.payload {
            None => "<empty>",
            Some(Payload::Hello(_)) => "Hello",
            Some(Payload::HelloAck(_)) => "HelloAck",
            Some(Payload::AuthOk(_)) => "AuthOk",
            Some(Payload::TransferOffer(_)) => "TransferOffer",
            Some(Payload::TransferAccept(_)) => "TransferAccept",
            Some(Payload::TransferReject(_)) => "TransferReject",
            Some(Payload::Chunk(_)) => "Chunk",
            Some(Payload::ChunkAck(_)) => "ChunkAck",
            Some(Payload::ChunkNack(_)) => "ChunkNack",
            Some(Payload::TransferComplete(_)) => "TransferComplete",
            Some(Payload::TransferConfirmed(_)) => "TransferConfirmed",
            Some(Payload::ClipboardData(_)) => "ClipboardData",
            Some(Payload::TextMessage(_)) => "TextMessage",
            Some(Payload::Close(_)) => "Close",
            Some(Payload::Ping(_)) => "Ping",
            Some(Payload::Pong(_)) => "Pong",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_round_trip_hello() {
        let hello = Hello {
            protocol_version: crate::PROTOCOL_VERSION.to_string(),
            session_id: bytes::Bytes::from_static(&[7u8; 16]),
            ephemeral_pubkey: bytes::Bytes::from_static(&[42u8; 32]),
            device_id: "550e8400-e29b-41d4-a716-446655440000".into(),
            device_name: "MacBook Pro".into(),
            platform: "macos".into(),
            capabilities: 0,
        };
        let env = Envelope::hello(hello.clone());
        let bytes = encode_envelope(&env).expect("encode");
        let back = decode_envelope(&bytes).expect("decode");

        match back.payload {
            Some(Payload::Hello(h)) => assert_eq!(h, hello),
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn empty_envelope_rejected() {
        let env = Envelope { payload: None };
        let bytes = encode_envelope(&env).expect("encode");
        let res = decode_envelope(&bytes);
        assert!(matches!(res, Err(ProtocolError::EmptyEnvelope)));
    }

    #[test]
    fn close_helper_sets_code_and_reason() {
        let env = Envelope::close(CloseCode::CloseNonceOverflow, "nonce wrap");
        match env.payload {
            Some(Payload::Close(c)) => {
                assert_eq!(c.code, CloseCode::CloseNonceOverflow as u32);
                assert_eq!(c.reason, "nonce wrap");
            }
            _ => panic!("expected close"),
        }
    }
}
