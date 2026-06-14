//! Cryptography primitives for FlowShare v1.1.
//!
//! Currently exposes [`handshake`], which implements the X25519 ephemeral
//! key agreement, the HKDF-SHA256 key schedule and the ChaCha20-Poly1305
//! AEAD wrapper used for every post-handshake frame.

pub mod handshake;
