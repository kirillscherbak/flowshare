//! `flowshare-core` — protocol, cryptography, transport, discovery and session
//! state machine for the FlowShare v1.1 P2P file-sharing application.
//!
//! Phase 1 of the implementation exposes:
//!   * [`protocol`] — wire framing (4-byte BE length prefix, max 16 MiB) and
//!     the prost-generated message types from `flowshare.proto`.
//!   * [`crypto`]   — X25519 ephemeral handshake, HKDF-SHA256 key schedule,
//!     ChaCha20-Poly1305 AEAD and the human-displayable session fingerprint.
//!
//! Phase 2 adds `transport`, `discovery` and `session`; the `session` module
//! is generic over `AsyncRead + AsyncWrite` so the same code drives the
//! native TCP transport today and a future WebRTC DataChannel transport
//! without refactoring.

#![deny(rust_2018_idioms)]
#![warn(missing_debug_implementations)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod crypto;
pub mod discovery;
pub mod protocol;
pub mod session;
pub mod transport;

/// Wire-level protocol version negotiated in `Hello`.
pub const PROTOCOL_VERSION: &str = "fs:v1";

pub use crypto::handshake::{
    AeadDirection, CryptoError, Fingerprint, Initiator, Responder, SessionKeys,
    DIRECTION_INITIATOR, DIRECTION_RESPONDER, KEY_LEN, NONCE_LEN, SESSION_ID_LEN,
};
pub use discovery::{
    DiscoveredDevice, Discovery, DiscoveryError, DiscoveryEvent, FLOWSHARE_SERVICE_TYPE,
};
pub use protocol::framing::{read_frame, write_frame, FrameError, MAX_FRAME_SIZE};
pub use protocol::messages::{decode_envelope, encode_envelope, ProtocolError};
pub use session::{
    ChunkWindow, DeviceInfo, Role, Session, SessionError, SessionEvent, SessionRx, SessionState,
    SessionTx, DEFAULT_CHUNK_SIZE, DEFAULT_WINDOW_SIZE,
};
pub use transport::{dial, TcpConnection, TcpListener};
