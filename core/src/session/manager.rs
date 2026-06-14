//! Session manager.
//!
//! ```text
//!   Idle ─► Connecting ─► Authenticated ─► Ready ─► Transferring ─► Ready
//!                                              └────► Closed
//!                                              └────► Failed
//! ```
//!
//! The state machine is intentionally lightweight — we don't try to be a
//! transport-level QoS engine. We hand events to the application and accept
//! commands from it. Sliding-window flow control is exposed as an
//! independent helper (`ChunkWindow`) so callers can plug it into their own
//! reader/writer loops.

use bytes::Bytes;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tracing::{debug, instrument, trace};

use crate::crypto::handshake::{
    AeadDirection, CryptoError, Fingerprint, Initiator, Responder, DIRECTION_INITIATOR,
    DIRECTION_RESPONDER, KEY_LEN, PUBKEY_LEN, SESSION_ID_LEN,
};
use crate::protocol::framing::{read_frame, write_frame, FrameError};
use crate::protocol::messages::{
    decode_envelope, encode_envelope, AuthOk, Chunk, ChunkAck, ChunkNack, ClipboardData, Close,
    CloseCode, Envelope, Hello, HelloAck, Payload, Ping, Pong, ProtocolError, TextMessage,
    TransferAccept, TransferComplete, TransferConfirmed, TransferOffer, TransferReject,
};
use crate::PROTOCOL_VERSION;

/// Default chunk size for file transfers (256 KiB) — well below the 16 MiB
/// frame limit and friendly to typical TCP windows.
pub const DEFAULT_CHUNK_SIZE: u32 = 256 * 1024;

/// Default sliding window size in chunks (per FlowShare v1.1 §6).
pub const DEFAULT_WINDOW_SIZE: u32 = 8;

// ---------------------------------------------------------------------------
//  Public types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Initiator,
    Responder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    Idle,
    Connecting,
    Authenticated,
    Ready,
    Transferring,
    Closed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceInfo {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub capabilities: u32,
}

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("frame: {0}")]
    Frame(#[from] FrameError),

    #[error("protocol: {0}")]
    Protocol(#[from] ProtocolError),

    #[error("crypto: {0}")]
    Crypto(#[from] CryptoError),

    #[error("protocol violation: {0}")]
    Violation(&'static str),

    #[error("version mismatch: peer reports {0:?}")]
    VersionMismatch(String),

    #[error("AuthOk verifier mismatch — possible MITM")]
    AuthFailed,

    #[error("peer closed: code={code}, reason={reason}")]
    PeerClosed { code: u32, reason: String },

    #[error("session is in terminal state: {0:?}")]
    Terminated(SessionState),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone)]
pub enum SessionEvent {
    OfferReceived(TransferOffer),
    OfferAccepted {
        transfer_id: String,
        resume_offset: u64,
    },
    OfferRejected {
        transfer_id: String,
        reason: String,
    },
    ChunkReceived(Chunk),
    ChunkAcked {
        transfer_id: String,
        sequence: u32,
    },
    ChunkNacked {
        transfer_id: String,
        sequence: u32,
        expected_offset: u64,
    },
    TransferComplete(TransferComplete),
    TransferConfirmed(TransferConfirmed),
    Clipboard(ClipboardData),
    Text(TextMessage),
    Ping(u64),
    Pong(u64),
    Closed(Close),
}

// ---------------------------------------------------------------------------
//  Session
// ---------------------------------------------------------------------------

pub struct Session<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    reader: R,
    writer: W,
    aead_tx: AeadDirection,
    aead_rx: AeadDirection,
    fingerprint: Fingerprint,
    peer: DeviceInfo,
    role: Role,
    state: SessionState,
}

impl<R, W> std::fmt::Debug for Session<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("role", &self.role)
            .field("state", &self.state)
            .field("fingerprint", &self.fingerprint)
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

impl<R, W> Session<R, W>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    /// Drive the initiator side of the handshake to completion.
    #[instrument(name = "session.initiator", skip_all, fields(device = %ours.device_id))]
    pub async fn initiator(
        mut reader: R,
        mut writer: W,
        ours: DeviceInfo,
    ) -> Result<Self, SessionError> {
        let initiator = Initiator::new();
        let session_id = initiator.session_id;
        let our_pub = *initiator.public.as_bytes();

        // 1. Plaintext Hello.
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION.into(),
            session_id: Bytes::copy_from_slice(&session_id),
            ephemeral_pubkey: Bytes::copy_from_slice(&our_pub),
            device_id: ours.device_id.clone(),
            device_name: ours.device_name.clone(),
            platform: ours.platform.clone(),
            capabilities: ours.capabilities,
        };
        write_envelope_plain(&mut writer, &Envelope::hello(hello)).await?;

        // 2. Plaintext HelloAck.
        let env = read_envelope_plain(&mut reader).await?;
        let ack = match env.payload {
            Some(Payload::HelloAck(a)) => a,
            _ => return Err(SessionError::Violation("expected HelloAck")),
        };
        if ack.ephemeral_pubkey.len() != PUBKEY_LEN {
            return Err(CryptoError::InvalidPubkeyLen(ack.ephemeral_pubkey.len()).into());
        }
        let peer = DeviceInfo {
            device_id: ack.device_id,
            device_name: ack.device_name,
            platform: ack.platform,
            capabilities: ack.capabilities,
        };

        // 3. Derive keys.
        let keys = initiator.finalize(&ack.ephemeral_pubkey)?;
        let fingerprint = keys.fingerprint();
        let session_key_copy = keys.session_key;
        let (mut aead_tx, mut aead_rx) = keys.into_aead_pair();

        // 4. Sealed AuthOk (initiator → responder).
        let our_verifier = compute_verifier(&session_key_copy, &DIRECTION_INITIATOR);
        let auth = Envelope::from_payload(Payload::AuthOk(AuthOk {
            verifier: Bytes::copy_from_slice(&our_verifier),
        }));
        write_envelope_sealed(&mut writer, &mut aead_tx, &auth).await?;

        // 5. Sealed AuthOk (responder → initiator).
        let their = read_envelope_sealed(&mut reader, &mut aead_rx).await?;
        let auth_in = match their.payload {
            Some(Payload::AuthOk(ok)) => ok,
            _ => return Err(SessionError::Violation("expected sealed AuthOk")),
        };
        let expected = compute_verifier(&session_key_copy, &DIRECTION_RESPONDER);
        if auth_in.verifier.as_ref() != expected.as_slice() {
            return Err(SessionError::AuthFailed);
        }

        debug!(fingerprint = %fingerprint, peer = ?peer, "initiator handshake complete");
        Ok(Self {
            reader,
            writer,
            aead_tx,
            aead_rx,
            fingerprint,
            peer,
            role: Role::Initiator,
            state: SessionState::Ready,
        })
    }

    /// Drive the responder side of the handshake to completion.
    #[instrument(name = "session.responder", skip_all, fields(device = %ours.device_id))]
    pub async fn responder(
        mut reader: R,
        mut writer: W,
        ours: DeviceInfo,
    ) -> Result<Self, SessionError> {
        // 1. Read Hello.
        let env = read_envelope_plain(&mut reader).await?;
        let hello = match env.payload {
            Some(Payload::Hello(h)) => h,
            _ => return Err(SessionError::Violation("expected Hello")),
        };
        if hello.protocol_version != PROTOCOL_VERSION {
            // Best-effort notify the peer before bailing.
            let _ = write_envelope_plain(
                &mut writer,
                &Envelope::close(CloseCode::CloseVersionMismatch, "version mismatch"),
            )
            .await;
            return Err(SessionError::VersionMismatch(hello.protocol_version));
        }
        if hello.ephemeral_pubkey.len() != PUBKEY_LEN {
            return Err(CryptoError::InvalidPubkeyLen(hello.ephemeral_pubkey.len()).into());
        }
        if hello.session_id.len() != SESSION_ID_LEN {
            return Err(CryptoError::InvalidSessionIdLen(hello.session_id.len()).into());
        }
        let peer = DeviceInfo {
            device_id: hello.device_id,
            device_name: hello.device_name,
            platform: hello.platform,
            capabilities: hello.capabilities,
        };

        // 2. Send HelloAck.
        let responder = Responder::new();
        let our_pub = *responder.public.as_bytes();
        let ack = HelloAck {
            ephemeral_pubkey: Bytes::copy_from_slice(&our_pub),
            device_id: ours.device_id.clone(),
            device_name: ours.device_name.clone(),
            platform: ours.platform.clone(),
            capabilities: ours.capabilities,
        };
        write_envelope_plain(&mut writer, &Envelope::hello_ack(ack)).await?;

        // 3. Derive keys.
        let keys = responder.finalize(&hello.ephemeral_pubkey, &hello.session_id)?;
        let fingerprint = keys.fingerprint();
        let session_key_copy = keys.session_key;
        let (mut aead_tx, mut aead_rx) = keys.into_aead_pair();

        // 4. Read sealed AuthOk from initiator.
        let their = read_envelope_sealed(&mut reader, &mut aead_rx).await?;
        let auth_in = match their.payload {
            Some(Payload::AuthOk(ok)) => ok,
            _ => return Err(SessionError::Violation("expected sealed AuthOk")),
        };
        let expected = compute_verifier(&session_key_copy, &DIRECTION_INITIATOR);
        if auth_in.verifier.as_ref() != expected.as_slice() {
            return Err(SessionError::AuthFailed);
        }

        // 5. Send our sealed AuthOk.
        let our_verifier = compute_verifier(&session_key_copy, &DIRECTION_RESPONDER);
        let auth_out = Envelope::from_payload(Payload::AuthOk(AuthOk {
            verifier: Bytes::copy_from_slice(&our_verifier),
        }));
        write_envelope_sealed(&mut writer, &mut aead_tx, &auth_out).await?;

        debug!(fingerprint = %fingerprint, peer = ?peer, "responder handshake complete");
        Ok(Self {
            reader,
            writer,
            aead_tx,
            aead_rx,
            fingerprint,
            peer,
            role: Role::Responder,
            state: SessionState::Ready,
        })
    }

    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }
    pub fn peer(&self) -> &DeviceInfo {
        &self.peer
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn state(&self) -> SessionState {
        self.state
    }

    /// Pull the next post-handshake event from the wire.
    pub async fn next_event(&mut self) -> Result<SessionEvent, SessionError> {
        if matches!(self.state, SessionState::Closed | SessionState::Failed) {
            return Err(SessionError::Terminated(self.state));
        }
        let env = match read_envelope_sealed(&mut self.reader, &mut self.aead_rx).await {
            Ok(e) => e,
            Err(e) => {
                self.state = SessionState::Failed;
                return Err(e);
            }
        };
        let event = dispatch_envelope(env)?;
        self.update_state_for_event(&event);
        Ok(event)
    }

    fn update_state_for_event(&mut self, ev: &SessionEvent) {
        self.state = match (self.state, ev) {
            (_, SessionEvent::Closed(_)) => SessionState::Closed,
            (SessionState::Ready, SessionEvent::OfferReceived(_)) => SessionState::Transferring,
            (SessionState::Transferring, SessionEvent::TransferConfirmed(_)) => SessionState::Ready,
            (s, _) => s,
        };
    }

    pub async fn send_offer(&mut self, offer: TransferOffer) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::TransferOffer(offer)))
            .await?;
        if matches!(self.state, SessionState::Ready) {
            self.state = SessionState::Transferring;
        }
        Ok(())
    }
    pub async fn accept_offer(
        &mut self,
        transfer_id: impl Into<String>,
        resume_offset: u64,
    ) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::TransferAccept(
            TransferAccept {
                transfer_id: transfer_id.into(),
                resume_offset,
            },
        )))
        .await
    }
    pub async fn reject_offer(
        &mut self,
        transfer_id: impl Into<String>,
        reason: impl Into<String>,
    ) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::TransferReject(
            TransferReject {
                transfer_id: transfer_id.into(),
                reason: reason.into(),
            },
        )))
        .await
    }
    pub async fn send_chunk(&mut self, chunk: Chunk) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::Chunk(chunk)))
            .await
    }
    pub async fn ack_chunk(
        &mut self,
        transfer_id: impl Into<String>,
        sequence: u32,
    ) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::ChunkAck(ChunkAck {
            transfer_id: transfer_id.into(),
            sequence,
        })))
        .await
    }
    pub async fn nack_chunk(
        &mut self,
        transfer_id: impl Into<String>,
        sequence: u32,
        expected_offset: u64,
    ) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::ChunkNack(ChunkNack {
            transfer_id: transfer_id.into(),
            sequence,
            expected_offset,
        })))
        .await
    }
    pub async fn send_complete(
        &mut self,
        transfer_id: impl Into<String>,
        total_hash: Bytes,
    ) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::TransferComplete(
            TransferComplete {
                transfer_id: transfer_id.into(),
                total_hash,
            },
        )))
        .await
    }
    pub async fn send_confirmed(
        &mut self,
        transfer_id: impl Into<String>,
        ok: bool,
        error: impl Into<String>,
    ) -> Result<(), SessionError> {
        let confirmed = TransferConfirmed {
            transfer_id: transfer_id.into(),
            ok,
            error: error.into(),
        };
        self.send_envelope(&Envelope::from_payload(Payload::TransferConfirmed(
            confirmed,
        )))
        .await?;
        if matches!(self.state, SessionState::Transferring) {
            self.state = SessionState::Ready;
        }
        Ok(())
    }
    pub async fn send_clipboard(&mut self, data: ClipboardData) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::ClipboardData(data)))
            .await
    }
    pub async fn send_text(&mut self, text: TextMessage) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::TextMessage(text)))
            .await
    }
    pub async fn ping(&mut self, nonce: u64) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::Ping(Ping { nonce })))
            .await
    }
    pub async fn pong(&mut self, nonce: u64) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::Pong(Pong { nonce })))
            .await
    }
    pub async fn close(
        &mut self,
        code: CloseCode,
        reason: impl Into<String>,
    ) -> Result<(), SessionError> {
        let env = Envelope::close(code, reason);
        self.send_envelope(&env).await?;
        self.state = SessionState::Closed;
        let _ = self.writer.shutdown().await;
        Ok(())
    }

    /// Send an arbitrary envelope sealed under the outgoing AEAD direction.
    pub async fn send_envelope(&mut self, env: &Envelope) -> Result<(), SessionError> {
        if matches!(self.state, SessionState::Closed | SessionState::Failed) {
            return Err(SessionError::Terminated(self.state));
        }
        write_envelope_sealed(&mut self.writer, &mut self.aead_tx, env).await
    }

    /// Split into independent halves so the application can read and write
    /// concurrently (required for proper sliding-window flow control).
    pub fn split(self) -> (SessionTx<W>, SessionRx<R>) {
        (
            SessionTx {
                writer: self.writer,
                aead: self.aead_tx,
                fingerprint: self.fingerprint,
                role: self.role,
            },
            SessionRx {
                reader: self.reader,
                aead: self.aead_rx,
                fingerprint: self.fingerprint,
                role: self.role,
            },
        )
    }
}

// ---------------------------------------------------------------------------
//  Split halves
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct SessionTx<W> {
    writer: W,
    aead: AeadDirection,
    fingerprint: Fingerprint,
    role: Role,
}

#[derive(Debug)]
pub struct SessionRx<R> {
    reader: R,
    aead: AeadDirection,
    fingerprint: Fingerprint,
    role: Role,
}

impl<W> SessionTx<W>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }
    pub fn role(&self) -> Role {
        self.role
    }

    pub async fn send_envelope(&mut self, env: &Envelope) -> Result<(), SessionError> {
        write_envelope_sealed(&mut self.writer, &mut self.aead, env).await
    }
    pub async fn send_chunk(&mut self, chunk: Chunk) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::Chunk(chunk)))
            .await
    }
    pub async fn ack_chunk(
        &mut self,
        transfer_id: impl Into<String>,
        sequence: u32,
    ) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::ChunkAck(ChunkAck {
            transfer_id: transfer_id.into(),
            sequence,
        })))
        .await
    }
    pub async fn nack_chunk(
        &mut self,
        transfer_id: impl Into<String>,
        sequence: u32,
        expected_offset: u64,
    ) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::from_payload(Payload::ChunkNack(ChunkNack {
            transfer_id: transfer_id.into(),
            sequence,
            expected_offset,
        })))
        .await
    }
    pub async fn close(
        &mut self,
        code: CloseCode,
        reason: impl Into<String>,
    ) -> Result<(), SessionError> {
        self.send_envelope(&Envelope::close(code, reason)).await?;
        let _ = self.writer.shutdown().await;
        Ok(())
    }
}

impl<R> SessionRx<R>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }
    pub fn role(&self) -> Role {
        self.role
    }

    pub async fn next_event(&mut self) -> Result<SessionEvent, SessionError> {
        let env = read_envelope_sealed(&mut self.reader, &mut self.aead).await?;
        dispatch_envelope(env)
    }
}

// ---------------------------------------------------------------------------
//  Sliding-window helper
// ---------------------------------------------------------------------------

/// Sender-side flow-control window for one in-flight transfer.
///
/// Tracks how many chunks have been put on the wire without an ACK, what the
/// next sequence number / file offset should be, and whether the receiver
/// has requested a resume via `CHUNK_NACK`.
///
/// The struct is **passive**: it never touches the wire. Drive it from your
/// reader/writer loops:
///
/// ```ignore
/// let mut win = ChunkWindow::new();
/// while !done || win.in_flight() > 0 {
///     while win.can_send() && !done { tx.send_chunk(...).await?; win.note_sent(len); }
///     match rx.next_event().await? {
///         SessionEvent::ChunkAcked { .. } => win.note_acked(),
///         SessionEvent::ChunkNacked { expected_offset, .. } => win.note_nacked(expected_offset),
///         _ => {}
///     }
/// }
/// ```
#[derive(Debug)]
pub struct ChunkWindow {
    size: u32,
    in_flight: u32,
    next_sequence: u32,
    next_offset: u64,
    bytes_sent: u64,
    pending_resume: Option<u64>,
}

impl Default for ChunkWindow {
    fn default() -> Self {
        Self::new()
    }
}

impl ChunkWindow {
    pub fn new() -> Self {
        Self::with_size(DEFAULT_WINDOW_SIZE)
    }

    pub fn with_size(size: u32) -> Self {
        assert!(size > 0, "window size must be > 0");
        Self {
            size,
            in_flight: 0,
            next_sequence: 0,
            next_offset: 0,
            bytes_sent: 0,
            pending_resume: None,
        }
    }

    pub fn size(&self) -> u32 {
        self.size
    }
    pub fn in_flight(&self) -> u32 {
        self.in_flight
    }
    pub fn next_sequence(&self) -> u32 {
        self.next_sequence
    }
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }
    pub fn bytes_sent(&self) -> u64 {
        self.bytes_sent
    }
    pub fn pending_resume(&self) -> Option<u64> {
        self.pending_resume
    }

    /// True iff a fresh chunk may be put on the wire right now.
    pub fn can_send(&self) -> bool {
        self.pending_resume.is_none() && self.in_flight < self.size
    }

    /// Call after writing a chunk of `chunk_len` bytes to the wire.
    pub fn note_sent(&mut self, chunk_len: usize) {
        self.in_flight = self.in_flight.saturating_add(1);
        self.next_sequence = self.next_sequence.wrapping_add(1);
        self.next_offset = self.next_offset.saturating_add(chunk_len as u64);
        self.bytes_sent = self.bytes_sent.saturating_add(chunk_len as u64);
    }

    /// Call when `ChunkAck` arrives.
    pub fn note_acked(&mut self) {
        self.in_flight = self.in_flight.saturating_sub(1);
    }

    /// Call when `ChunkNack` arrives. The window enters "resume requested"
    /// mode and refuses to send until [`Self::confirm_resume`] is called.
    pub fn note_nacked(&mut self, expected_offset: u64) {
        self.pending_resume = Some(expected_offset);
    }

    /// Apply the receiver-requested resume: rewind `next_offset`, clear
    /// in-flight (those packets are abandoned), keep `next_sequence`
    /// monotonically growing per spec §6.
    pub fn confirm_resume(&mut self) -> Option<u64> {
        let off = self.pending_resume.take()?;
        self.in_flight = 0;
        self.next_offset = off;
        Some(off)
    }
}

// ---------------------------------------------------------------------------
//  Internal helpers
// ---------------------------------------------------------------------------

async fn write_envelope_plain<W: AsyncWrite + Unpin>(
    writer: &mut W,
    env: &Envelope,
) -> Result<(), SessionError> {
    let bytes = encode_envelope(env)?;
    write_frame(writer, &bytes).await?;
    writer.flush().await?;
    trace!(variant = env.variant_name(), "→ plain");
    Ok(())
}

async fn read_envelope_plain<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Envelope, SessionError> {
    let frame = read_frame(reader).await?;
    let env = decode_envelope(&frame)?;
    trace!(variant = env.variant_name(), "← plain");
    Ok(env)
}

async fn write_envelope_sealed<W: AsyncWrite + Unpin>(
    writer: &mut W,
    aead: &mut AeadDirection,
    env: &Envelope,
) -> Result<(), SessionError> {
    let pt = encode_envelope(env)?;
    let ct = aead.seal(b"", &pt)?;
    write_frame(writer, &ct).await?;
    writer.flush().await?;
    trace!(
        variant = env.variant_name(),
        counter = aead.counter(),
        "→ sealed"
    );
    Ok(())
}

async fn read_envelope_sealed<R: AsyncRead + Unpin>(
    reader: &mut R,
    aead: &mut AeadDirection,
) -> Result<Envelope, SessionError> {
    let frame = read_frame(reader).await?;
    let pt = aead.open(b"", &frame)?;
    let env = decode_envelope(&pt)?;
    trace!(
        variant = env.variant_name(),
        counter = aead.counter(),
        "← sealed"
    );
    Ok(env)
}

fn dispatch_envelope(env: Envelope) -> Result<SessionEvent, SessionError> {
    Ok(match env.payload {
        Some(Payload::TransferOffer(o)) => SessionEvent::OfferReceived(o),
        Some(Payload::TransferAccept(a)) => SessionEvent::OfferAccepted {
            transfer_id: a.transfer_id,
            resume_offset: a.resume_offset,
        },
        Some(Payload::TransferReject(r)) => SessionEvent::OfferRejected {
            transfer_id: r.transfer_id,
            reason: r.reason,
        },
        Some(Payload::Chunk(c)) => SessionEvent::ChunkReceived(c),
        Some(Payload::ChunkAck(a)) => SessionEvent::ChunkAcked {
            transfer_id: a.transfer_id,
            sequence: a.sequence,
        },
        Some(Payload::ChunkNack(n)) => SessionEvent::ChunkNacked {
            transfer_id: n.transfer_id,
            sequence: n.sequence,
            expected_offset: n.expected_offset,
        },
        Some(Payload::TransferComplete(c)) => SessionEvent::TransferComplete(c),
        Some(Payload::TransferConfirmed(c)) => SessionEvent::TransferConfirmed(c),
        Some(Payload::ClipboardData(c)) => SessionEvent::Clipboard(c),
        Some(Payload::TextMessage(t)) => SessionEvent::Text(t),
        Some(Payload::Ping(p)) => SessionEvent::Ping(p.nonce),
        Some(Payload::Pong(p)) => SessionEvent::Pong(p.nonce),
        Some(Payload::Close(c)) => SessionEvent::Closed(c),
        // Hello / HelloAck / AuthOk are handshake-only and must never appear
        // after the session reaches `Authenticated`.
        Some(_) => return Err(SessionError::Violation("post-handshake handshake message")),
        None => return Err(SessionError::Protocol(ProtocolError::EmptyEnvelope)),
    })
}

fn compute_verifier(session_key: &[u8; KEY_LEN], direction: &[u8; 8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(session_key);
    h.update(direction);
    h.finalize().into()
}

// ---------------------------------------------------------------------------
//  Tests (unit only — full E2E lives in `tests/end_to_end.rs`)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_starts_open_and_tracks_in_flight() {
        let mut w = ChunkWindow::new();
        assert_eq!(w.size(), DEFAULT_WINDOW_SIZE);
        assert!(w.can_send());
        for i in 0..DEFAULT_WINDOW_SIZE {
            assert!(w.can_send(), "iter {i}");
            w.note_sent(1024);
        }
        assert_eq!(w.in_flight(), DEFAULT_WINDOW_SIZE);
        assert!(!w.can_send(), "window full");
        w.note_acked();
        assert!(w.can_send(), "freed by ack");
    }

    #[test]
    fn window_increments_offset_and_sequence() {
        let mut w = ChunkWindow::with_size(4);
        w.note_sent(100);
        w.note_sent(50);
        assert_eq!(w.next_sequence(), 2);
        assert_eq!(w.next_offset(), 150);
        assert_eq!(w.bytes_sent(), 150);
    }

    #[test]
    fn window_blocks_until_resume_confirmed() {
        let mut w = ChunkWindow::with_size(4);
        w.note_sent(100);
        w.note_sent(100);
        // mid-flight NACK from receiver
        w.note_nacked(80);
        assert!(!w.can_send(), "blocked while resume pending");
        let off = w.confirm_resume().expect("had pending resume");
        assert_eq!(off, 80);
        assert_eq!(w.next_offset(), 80);
        assert_eq!(w.in_flight(), 0);
        // Sequence keeps growing per spec §6.
        assert_eq!(w.next_sequence(), 2);
        assert!(w.can_send());
    }

    #[test]
    fn window_confirm_without_pending_returns_none() {
        let mut w = ChunkWindow::new();
        assert!(w.confirm_resume().is_none());
    }
}
