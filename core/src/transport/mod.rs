//! Transport layer.
//!
//! Phase 2 ships only the TCP transport (`tcp`). The session layer is generic
//! over `AsyncRead + AsyncWrite`, so the same code paths will host the
//! WebRTC DataChannel transport in a later phase without refactoring.

pub mod tcp;

pub use tcp::{dial, TcpConnection, TcpListener};
