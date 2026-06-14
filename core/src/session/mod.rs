//! Session-level state machine, AEAD-sealed framing and chunk flow control.
//!
//! Layered on top of `protocol::framing` (length-prefixed frames) and
//! `crypto::handshake` (X25519 + ChaCha20-Poly1305). Generic over any
//! `AsyncRead + AsyncWrite` stream so the same code drives TCP today and
//! WebRTC DataChannels tomorrow.

pub mod manager;

pub use manager::{
    ChunkWindow, DeviceInfo, Role, Session, SessionError, SessionEvent, SessionRx, SessionState,
    SessionTx, DEFAULT_CHUNK_SIZE, DEFAULT_WINDOW_SIZE,
};
