//! Per-peer session driver task.
//!
//! Each accepted/dialed session runs inside an independent tokio task that
//! owns the `Session` halves. A bounded `mpsc::Sender<SessionCommand>` is
//! handed back to [`AppState::sessions`] so Tauri commands can drive the
//! session without ever touching the wire directly.
//!
//! Wire reads happen on a dedicated sub-task that pumps decoded events into
//! a channel — this avoids the cancellation-correctness pitfalls of
//! `tokio::select!` over a futures-mid-decrypt frame.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use flowshare_core::protocol::messages::{
    transfer_offer::Kind as TransferKindMsg, Chunk, ClipboardData, CloseCode, FileInfo,
    TextMessage, TransferOffer,
};
use flowshare_core::session::{ChunkWindow, Session, SessionEvent, SessionTx};
use flowshare_core::SessionError;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tauri::{AppHandle, Emitter, Manager};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use crate::state::{
    AppState, PendingOffer, PendingOfferKind, SessionCommand, SessionHandle, SessionPeer,
};

const COMMAND_QUEUE_DEPTH: usize = 64;
const EVENT_QUEUE_DEPTH: usize = 64;

// ---------------------------------------------------------------------------
//  Driver entrypoint
// ---------------------------------------------------------------------------

/// Spawn the driver task for an established session and return a handle the
/// app can store in [`AppState::sessions`].
pub fn spawn_session_driver(
    session: Session<OwnedReadHalf, OwnedWriteHalf>,
    peer: SessionPeer,
    app: AppHandle,
    state: Arc<AppState>,
) -> SessionHandle {
    let fingerprint = session.fingerprint().to_string();
    let (cmd_tx, cmd_rx) = mpsc::channel::<SessionCommand>(COMMAND_QUEUE_DEPTH);
    let device_id = peer.device_id.clone();

    let handle = SessionHandle {
        peer: peer.clone(),
        fingerprint: fingerprint.clone(),
        commands: cmd_tx,
    };

    let app_for_task = app.clone();
    let state_for_task = state.clone();
    tokio::spawn(async move {
        let outcome = run_driver(
            session,
            peer.clone(),
            cmd_rx,
            app_for_task.clone(),
            state_for_task.clone(),
        )
        .await;
        // Cleanup: remove from state and notify UI on exit.
        state_for_task.remove_session(&device_id);
        let payload = SessionDisconnected {
            device_id: device_id.clone(),
            reason: match &outcome {
                Ok(()) => "closed".into(),
                Err(e) => format!("{e}"),
            },
        };
        let _ = app_for_task.emit("session-disconnected", &payload);
        if let Err(e) = outcome {
            warn!(%device_id, error = %e, "session driver exited with error");
        } else {
            debug!(%device_id, "session driver exited normally");
        }
    });

    handle
}

async fn run_driver(
    session: Session<OwnedReadHalf, OwnedWriteHalf>,
    peer: SessionPeer,
    mut commands: mpsc::Receiver<SessionCommand>,
    app: AppHandle,
    _state: Arc<AppState>,
) -> Result<(), SessionError> {
    let device_id = peer.device_id.clone();
    let (mut tx, mut rx) = session.split();

    // Pump events into a channel. This decouples the decryption loop from
    // command handling and avoids losing partially-read frames if the driver
    // is dropped (`tokio::select!` cancellation safety).
    let (event_tx, mut event_rx) =
        mpsc::channel::<Result<SessionEvent, SessionError>>(EVENT_QUEUE_DEPTH);
    let read_task = tokio::spawn(async move {
        loop {
            match rx.next_event().await {
                Ok(ev) => {
                    if event_tx.send(Ok(ev)).await.is_err() {
                        return;
                    }
                }
                Err(e) => {
                    let _ = event_tx.send(Err(e)).await;
                    return;
                }
            }
        }
    });

    let mut active: HashMap<String, ActiveTransfer> = HashMap::new();

    let result: Result<(), SessionError> = loop {
        // Push as many chunks as the window allows for every active sender.
        if let Err(e) = push_pending_chunks(&mut tx, &mut active, &app, &device_id).await {
            break Err(e);
        }

        tokio::select! {
            ev = event_rx.recv() => {
                let Some(result) = ev else { break Ok(()); };
                match result {
                    Ok(event) => {
                        if let Err(e) = handle_event(&mut tx, &mut active, &app, &device_id, &peer, event).await {
                            break Err(e);
                        }
                    }
                    Err(e) => break Err(e),
                }
            }
            cmd = commands.recv() => {
                let Some(cmd) = cmd else { break Ok(()); };
                if let Err(e) = handle_command(&mut tx, &mut active, &app, &device_id, cmd).await {
                    error!(error = ?e, "session command failed");
                }
            }
        }
    };

    // Best-effort: tear down the read task so we close our half of the socket.
    read_task.abort();
    let _ = tx.close(CloseCode::CloseNormal, "driver exit").await;
    result
}

// ---------------------------------------------------------------------------
//  Active transfer state
// ---------------------------------------------------------------------------

#[derive(Debug)]
enum ActiveTransfer {
    Sending(SendingTransfer),
    Receiving(ReceivingTransfer),
}

#[derive(Debug)]
struct SendingTransfer {
    transfer_id: String,
    file: File,
    bytes_total: u64,
    chunk_size: u32,
    window: ChunkWindow,
    paused: bool,
    accepted: bool,
    /// True after the *last* chunk has been put on the wire.
    sent_last: bool,
    hasher: Sha256,
    last_progress_emit_bytes: u64,
}

#[derive(Debug)]
struct ReceivingTransfer {
    transfer_id: String,
    file: File,
    save_path: PathBuf,
    bytes_total: u64,
    bytes_received: u64,
    hasher: Sha256,
    paused: bool,
    last_progress_emit_bytes: u64,
}

const PROGRESS_EMIT_BYTES: u64 = 256 * 1024; // 256 KiB resolution

// ---------------------------------------------------------------------------
//  Event → app emit
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct SessionDisconnected {
    device_id: String,
    reason: String,
}

#[derive(Debug, Serialize)]
struct TransferProgress<'a> {
    transfer_id: &'a str,
    device_id: &'a str,
    direction: &'a str,
    bytes_done: u64,
    bytes_total: u64,
}

#[derive(Debug, Serialize)]
struct TransferCompleted<'a> {
    transfer_id: &'a str,
    device_id: &'a str,
    direction: &'a str,
    ok: bool,
    error: Option<String>,
    save_path: Option<String>,
}

#[derive(Debug, Serialize)]
struct TransferAcceptedEvent<'a> {
    transfer_id: &'a str,
    device_id: &'a str,
    resume_offset: u64,
}

#[derive(Debug, Serialize)]
struct TransferRejectedEvent<'a> {
    transfer_id: &'a str,
    device_id: &'a str,
    reason: &'a str,
}

#[derive(Debug, Serialize)]
struct TextReceived<'a> {
    from_device_id: &'a str,
    content: String,
    mime_type: String,
}

#[derive(Debug, Serialize)]
struct ClipboardReceivedEvent<'a> {
    from_device_id: &'a str,
    mime_type: String,
    data_base64: String,
}

// ---------------------------------------------------------------------------
//  Wire-event handler
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn handle_event(
    tx: &mut SessionTx<OwnedWriteHalf>,
    active: &mut HashMap<String, ActiveTransfer>,
    app: &AppHandle,
    device_id: &str,
    peer: &SessionPeer,
    event: SessionEvent,
) -> Result<(), SessionError> {
    match event {
        SessionEvent::OfferReceived(offer) => {
            let (transfer_id, kind) = describe_offer(&offer);
            let pending = PendingOffer {
                transfer_id: transfer_id.clone(),
                from_device_id: device_id.to_string(),
                from_device_name: peer.device_name.clone(),
                kind,
            };
            let _ = app.emit("transfer-offered", &pending);
            // Stash for `accept_transfer` / `reject_transfer` later.
            if let Some(state) = app.try_state::<Arc<AppState>>() {
                state.insert_pending_offer(pending);
            }
        }
        SessionEvent::OfferAccepted {
            transfer_id,
            resume_offset,
        } => {
            if let Some(ActiveTransfer::Sending(s)) = active.get_mut(&transfer_id) {
                s.accepted = true;
                if resume_offset > 0 {
                    s.file
                        .seek(std::io::SeekFrom::Start(resume_offset))
                        .await
                        .map_err(SessionError::Io)?;
                    s.window.note_nacked(resume_offset);
                    let _ = s.window.confirm_resume();
                }
                let _ = app.emit(
                    "transfer-accepted",
                    &TransferAcceptedEvent {
                        transfer_id: &transfer_id,
                        device_id,
                        resume_offset,
                    },
                );
            }
        }
        SessionEvent::OfferRejected {
            transfer_id,
            reason,
        } => {
            active.remove(&transfer_id);
            let _ = app.emit(
                "transfer-rejected",
                &TransferRejectedEvent {
                    transfer_id: &transfer_id,
                    device_id,
                    reason: &reason,
                },
            );
        }
        SessionEvent::ChunkReceived(c) => {
            let Some(ActiveTransfer::Receiving(r)) = active.get_mut(&c.transfer_id) else {
                warn!(transfer_id = %c.transfer_id, "chunk for unknown receive transfer");
                return Ok(());
            };
            r.file.write_all(&c.data).await.map_err(SessionError::Io)?;
            r.hasher.update(&c.data);
            r.bytes_received = r.bytes_received.saturating_add(c.data.len() as u64);
            tx.ack_chunk(c.transfer_id.clone(), c.sequence).await?;
            maybe_emit_progress_recv(app, device_id, r);
            if c.last {
                r.file.flush().await.map_err(SessionError::Io)?;
            }
        }
        SessionEvent::ChunkAcked { transfer_id, .. } => {
            if let Some(ActiveTransfer::Sending(s)) = active.get_mut(&transfer_id) {
                s.window.note_acked();
                maybe_emit_progress_send(app, device_id, s);
                if s.sent_last && s.window.in_flight() == 0 {
                    finish_send(tx, active, app, device_id, &transfer_id).await?;
                }
            }
        }
        SessionEvent::ChunkNacked {
            transfer_id,
            expected_offset,
            ..
        } => {
            if let Some(ActiveTransfer::Sending(s)) = active.get_mut(&transfer_id) {
                s.window.note_nacked(expected_offset);
                if let Some(off) = s.window.confirm_resume() {
                    s.file
                        .seek(std::io::SeekFrom::Start(off))
                        .await
                        .map_err(SessionError::Io)?;
                    s.sent_last = false;
                }
            }
        }
        SessionEvent::TransferComplete(c) => {
            let Some(ActiveTransfer::Receiving(r)) = active.remove(&c.transfer_id) else {
                warn!(transfer_id = %c.transfer_id, "complete for unknown receive transfer");
                return Ok(());
            };
            let actual: [u8; 32] = r.hasher.clone().finalize().into();
            let ok = c.total_hash.as_ref() == actual.as_slice();
            tx.send_envelope(&flowshare_core::protocol::messages::Envelope::from_payload(
                flowshare_core::protocol::messages::Payload::TransferConfirmed(
                    flowshare_core::protocol::messages::TransferConfirmed {
                        transfer_id: c.transfer_id.clone(),
                        ok,
                        error: if ok {
                            String::new()
                        } else {
                            "hash mismatch".into()
                        },
                    },
                ),
            ))
            .await?;
            let _ = app.emit(
                "transfer-completed",
                &TransferCompleted {
                    transfer_id: &c.transfer_id,
                    device_id,
                    direction: "recv",
                    ok,
                    error: if ok {
                        None
                    } else {
                        Some("hash mismatch".into())
                    },
                    save_path: Some(r.save_path.display().to_string()),
                },
            );
        }
        SessionEvent::TransferConfirmed(c) => {
            active.remove(&c.transfer_id);
            let _ = app.emit(
                "transfer-completed",
                &TransferCompleted {
                    transfer_id: &c.transfer_id,
                    device_id,
                    direction: "send",
                    ok: c.ok,
                    error: if c.ok { None } else { Some(c.error) },
                    save_path: None,
                },
            );
        }
        SessionEvent::Clipboard(c) => {
            use base64::{engine::general_purpose::STANDARD, Engine as _};
            let data_base64 = STANDARD.encode(c.data.as_ref());
            let _ = app.emit(
                "clipboard-received",
                &ClipboardReceivedEvent {
                    from_device_id: device_id,
                    mime_type: c.mime_type,
                    data_base64,
                },
            );
        }
        SessionEvent::Text(t) => {
            let _ = app.emit(
                "text-received",
                &TextReceived {
                    from_device_id: device_id,
                    content: t.content,
                    mime_type: t.mime_type,
                },
            );
        }
        SessionEvent::Ping(nonce) => {
            tx.send_envelope(&flowshare_core::protocol::messages::Envelope::from_payload(
                flowshare_core::protocol::messages::Payload::Pong(
                    flowshare_core::protocol::messages::Pong { nonce },
                ),
            ))
            .await?;
        }
        SessionEvent::Pong(_) => {}
        SessionEvent::Closed(c) => {
            return Err(SessionError::PeerClosed {
                code: c.code,
                reason: c.reason,
            });
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
//  Command handler
// ---------------------------------------------------------------------------

async fn handle_command(
    tx: &mut SessionTx<OwnedWriteHalf>,
    active: &mut HashMap<String, ActiveTransfer>,
    app: &AppHandle,
    device_id: &str,
    cmd: SessionCommand,
) -> Result<(), SessionError> {
    match cmd {
        SessionCommand::SendText { content, mime_type } => {
            let env = flowshare_core::protocol::messages::Envelope::from_payload(
                flowshare_core::protocol::messages::Payload::TextMessage(TextMessage {
                    content,
                    mime_type,
                }),
            );
            tx.send_envelope(&env).await?;
        }
        SessionCommand::SendClipboard { mime_type, data } => {
            let env = flowshare_core::protocol::messages::Envelope::from_payload(
                flowshare_core::protocol::messages::Payload::ClipboardData(ClipboardData {
                    mime_type,
                    data: Bytes::from(data),
                }),
            );
            tx.send_envelope(&env).await?;
        }
        SessionCommand::SendFileOffer {
            transfer_id,
            path,
            size,
            chunk_size,
        } => {
            let file = File::open(&path).await.map_err(SessionError::Io)?;
            let name = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("unnamed")
                .to_string();
            let offer = TransferOffer {
                transfer_id: transfer_id.clone(),
                kind: Some(TransferKindMsg::File(FileInfo {
                    name,
                    size,
                    chunk_size,
                    file_hash: Bytes::new(),
                    mime_type: "application/octet-stream".into(),
                    modified_ts: 0,
                })),
            };
            tx.send_envelope(&flowshare_core::protocol::messages::Envelope::from_payload(
                flowshare_core::protocol::messages::Payload::TransferOffer(offer),
            ))
            .await?;
            active.insert(
                transfer_id.clone(),
                ActiveTransfer::Sending(SendingTransfer {
                    transfer_id,
                    file,
                    bytes_total: size,
                    chunk_size,
                    window: ChunkWindow::new(),
                    paused: false,
                    accepted: false,
                    sent_last: false,
                    hasher: Sha256::new(),
                    last_progress_emit_bytes: 0,
                }),
            );
        }
        SessionCommand::AcceptOffer {
            transfer_id,
            save_path,
        } => {
            // Pre-create / truncate the destination file.
            if let Some(parent) = save_path.parent() {
                let _ = tokio::fs::create_dir_all(parent).await;
            }
            let file = tokio::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&save_path)
                .await
                .map_err(SessionError::Io)?;

            // We need the file size — pull from the pending offer the UI
            // supplied via app state. If unknown, default to 0 and we'll
            // discover it via TransferComplete.
            let bytes_total = app
                .try_state::<Arc<AppState>>()
                .and_then(|st| {
                    st.pending_offers.lock().ok().and_then(|m| {
                        m.get(&transfer_id).map(|p| match &p.kind {
                            PendingOfferKind::File { size, .. } => *size,
                            PendingOfferKind::Text { size, .. } => *size,
                            PendingOfferKind::Clipboard { size, .. } => *size,
                        })
                    })
                })
                .unwrap_or(0);

            active.insert(
                transfer_id.clone(),
                ActiveTransfer::Receiving(ReceivingTransfer {
                    transfer_id: transfer_id.clone(),
                    file,
                    save_path,
                    bytes_total,
                    bytes_received: 0,
                    hasher: Sha256::new(),
                    paused: false,
                    last_progress_emit_bytes: 0,
                }),
            );

            // Tell the peer it can start sending.
            tx.send_envelope(&flowshare_core::protocol::messages::Envelope::from_payload(
                flowshare_core::protocol::messages::Payload::TransferAccept(
                    flowshare_core::protocol::messages::TransferAccept {
                        transfer_id,
                        resume_offset: 0,
                    },
                ),
            ))
            .await?;
        }
        SessionCommand::RejectOffer {
            transfer_id,
            reason,
        } => {
            tx.send_envelope(&flowshare_core::protocol::messages::Envelope::from_payload(
                flowshare_core::protocol::messages::Payload::TransferReject(
                    flowshare_core::protocol::messages::TransferReject {
                        transfer_id,
                        reason,
                    },
                ),
            ))
            .await?;
        }
        SessionCommand::PauseTransfer { transfer_id } => {
            if let Some(t) = active.get_mut(&transfer_id) {
                match t {
                    ActiveTransfer::Sending(s) => s.paused = true,
                    ActiveTransfer::Receiving(r) => r.paused = true,
                }
            }
        }
        SessionCommand::ResumeTransfer { transfer_id } => {
            if let Some(t) = active.get_mut(&transfer_id) {
                match t {
                    ActiveTransfer::Sending(s) => s.paused = false,
                    ActiveTransfer::Receiving(r) => r.paused = false,
                }
            }
        }
        SessionCommand::CancelTransfer {
            transfer_id,
            reason,
        } => {
            active.remove(&transfer_id);
            // Best-effort notify peer; we don't have a dedicated abort message
            // so we send a Reject — which is a no-op if the peer already
            // accepted, but at least signals our intent. A real abort would
            // need a protocol extension; for v1.1 we treat cancel as fatal
            // for the transfer, but the session stays alive.
            let _ = tx
                .send_envelope(&flowshare_core::protocol::messages::Envelope::from_payload(
                    flowshare_core::protocol::messages::Payload::TransferReject(
                        flowshare_core::protocol::messages::TransferReject {
                            transfer_id: transfer_id.clone(),
                            reason: reason.clone(),
                        },
                    ),
                ))
                .await;
            let _ = app.emit(
                "transfer-completed",
                &TransferCompleted {
                    transfer_id: &transfer_id,
                    device_id,
                    direction: "send",
                    ok: false,
                    error: Some(format!("cancelled: {reason}")),
                    save_path: None,
                },
            );
        }
        SessionCommand::Close { reason } => {
            tx.close(CloseCode::CloseUserCancelled, reason).await?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
//  Sender chunk pump
// ---------------------------------------------------------------------------

async fn push_pending_chunks(
    tx: &mut SessionTx<OwnedWriteHalf>,
    active: &mut HashMap<String, ActiveTransfer>,
    app: &AppHandle,
    device_id: &str,
) -> Result<(), SessionError> {
    // Iterate over the keys to avoid double-borrow; collect ids first.
    let ids: Vec<String> = active
        .iter()
        .filter_map(|(id, t)| match t {
            ActiveTransfer::Sending(s)
                if s.accepted && !s.paused && !s.sent_last && s.window.can_send() =>
            {
                Some(id.clone())
            }
            _ => None,
        })
        .collect();
    for id in ids {
        while let Some(ActiveTransfer::Sending(s)) = active.get_mut(&id) {
            if s.paused || s.sent_last || !s.window.can_send() {
                break;
            }
            // Read next chunk from file.
            let mut buf = vec![0u8; s.chunk_size as usize];
            let n = read_until_full(&mut s.file, &mut buf)
                .await
                .map_err(SessionError::Io)?;
            buf.truncate(n);
            let bytes_after = s.window.next_offset() + n as u64;
            let last = bytes_after >= s.bytes_total || n == 0;
            s.hasher.update(&buf);
            let chunk = Chunk {
                transfer_id: s.transfer_id.clone(),
                offset: s.window.next_offset(),
                sequence: s.window.next_sequence(),
                data: Bytes::from(buf),
                last,
            };
            tx.send_chunk(chunk).await?;
            s.window.note_sent(n);
            if last {
                s.sent_last = true;
                maybe_emit_progress_send(app, device_id, s);
                break;
            }
        }
    }
    Ok(())
}

/// `tokio::fs::File::read` may return short reads even when more data is
/// available. Loop until the buffer is filled or EOF is reached.
async fn read_until_full(file: &mut File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = file.read(&mut buf[filled..]).await?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}

async fn finish_send(
    tx: &mut SessionTx<OwnedWriteHalf>,
    active: &mut HashMap<String, ActiveTransfer>,
    _app: &AppHandle,
    _device_id: &str,
    transfer_id: &str,
) -> Result<(), SessionError> {
    let Some(ActiveTransfer::Sending(s)) = active.get(transfer_id) else {
        return Ok(());
    };
    let total_hash: [u8; 32] = s.hasher.clone().finalize().into();
    tx.send_envelope(&flowshare_core::protocol::messages::Envelope::from_payload(
        flowshare_core::protocol::messages::Payload::TransferComplete(
            flowshare_core::protocol::messages::TransferComplete {
                transfer_id: transfer_id.into(),
                total_hash: Bytes::copy_from_slice(&total_hash),
            },
        ),
    ))
    .await?;
    info!(transfer_id, "all chunks acked, sent TransferComplete");
    Ok(())
}

// ---------------------------------------------------------------------------
//  Helpers
// ---------------------------------------------------------------------------

fn describe_offer(offer: &TransferOffer) -> (String, PendingOfferKind) {
    let kind = match &offer.kind {
        Some(TransferKindMsg::File(f)) => PendingOfferKind::File {
            name: f.name.clone(),
            size: f.size,
            chunk_size: f.chunk_size,
            mime_type: f.mime_type.clone(),
        },
        Some(TransferKindMsg::Text(t)) => PendingOfferKind::Text {
            size: t.size,
            mime_type: t.mime_type.clone(),
        },
        Some(TransferKindMsg::Clipboard(c)) => PendingOfferKind::Clipboard {
            size: c.size,
            mime_type: c.mime_type.clone(),
        },
        None => PendingOfferKind::Text {
            size: 0,
            mime_type: "application/octet-stream".into(),
        },
    };
    (offer.transfer_id.clone(), kind)
}

fn maybe_emit_progress_send(app: &AppHandle, device_id: &str, s: &mut SendingTransfer) {
    let now = s.window.bytes_sent();
    if now >= s.last_progress_emit_bytes + PROGRESS_EMIT_BYTES || s.sent_last {
        s.last_progress_emit_bytes = now;
        let _ = app.emit(
            "transfer-progress",
            &TransferProgress {
                transfer_id: &s.transfer_id,
                device_id,
                direction: "send",
                bytes_done: now,
                bytes_total: s.bytes_total,
            },
        );
    }
}

fn maybe_emit_progress_recv(app: &AppHandle, device_id: &str, r: &mut ReceivingTransfer) {
    let now = r.bytes_received;
    if now >= r.last_progress_emit_bytes + PROGRESS_EMIT_BYTES {
        r.last_progress_emit_bytes = now;
        let _ = app.emit(
            "transfer-progress",
            &TransferProgress {
                transfer_id: &r.transfer_id,
                device_id,
                direction: "recv",
                bytes_done: now,
                bytes_total: r.bytes_total,
            },
        );
    }
}
