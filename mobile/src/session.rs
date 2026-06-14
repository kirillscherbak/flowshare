//! Per-peer session driver. Adapted 1:1 from `tauri/src/session.rs`,
//! but emits TransferSnapshot events through the registered listener
//! instead of `app.emit(...)`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use sha2::{Digest, Sha256};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;

use flowshare_core::protocol::messages::{
    transfer_offer::Kind as TransferKindMsg, Chunk, CloseCode, Envelope, FileInfo, Payload,
    Pong, TransferAccept, TransferComplete, TransferConfirmed, TransferOffer, TransferReject,
};
use flowshare_core::session::{ChunkWindow, Session, SessionEvent, SessionTx};
use flowshare_core::SessionError;

use crate::{
    Inner, PendingOffer, TransferDirection, TransferSnapshot, TransferStatus,
};

const COMMAND_QUEUE_DEPTH: usize = 64;
const EVENT_QUEUE_DEPTH: usize = 64;
const PROGRESS_EMIT_BYTES: u64 = 256 * 1024;

#[derive(Clone, Debug)]
pub struct SessionPeer {
    pub device_id: String,
    pub device_name: String,
    // Stored for completeness (used when emitting peer-updated snapshots);
    // kept on the struct for symmetry with `tauri::state::SessionPeer`.
    #[allow(dead_code)]
    pub platform: String,
    #[allow(dead_code)]
    pub address: std::net::SocketAddr,
}

#[derive(Debug)]
pub enum SessionCommand {
    SendFileOffer {
        transfer_id: String,
        path: PathBuf,
        size: u64,
        chunk_size: u32,
    },
    AcceptOffer {
        transfer_id: String,
        save_path: PathBuf,
    },
    RejectOffer {
        transfer_id: String,
        reason: String,
    },
    PauseTransfer {
        transfer_id: String,
    },
    ResumeTransfer {
        transfer_id: String,
    },
    CancelTransfer {
        transfer_id: String,
        reason: String,
    },
    Close {
        reason: String,
    },
}

#[derive(Debug)]
pub struct SessionHandle {
    // Kept for diagnostics / future use (e.g. exposing fingerprint to UI on demand).
    #[allow(dead_code)]
    pub peer: SessionPeer,
    #[allow(dead_code)]
    pub fingerprint: String,
    pub commands: mpsc::Sender<SessionCommand>,
}

pub fn spawn_session_driver(
    session: Session<OwnedReadHalf, OwnedWriteHalf>,
    peer: SessionPeer,
    inner: Arc<Inner>,
) -> SessionHandle {
    let fingerprint = session.fingerprint().to_string();
    let (cmd_tx, cmd_rx) = mpsc::channel::<SessionCommand>(COMMAND_QUEUE_DEPTH);
    let device_id = peer.device_id.clone();

    let handle = SessionHandle {
        peer: peer.clone(),
        fingerprint: fingerprint.clone(),
        commands: cmd_tx,
    };

    let inner_for_task = inner.clone();
    inner.runtime.spawn(async move {
        let outcome = run_driver(session, peer, cmd_rx, inner_for_task.clone()).await;
        inner_for_task.sessions.lock().remove(&device_id);
        if let Err(e) = outcome {
            log::warn!("session driver for {device_id} exited with error: {e}");
        }
    });

    handle
}

async fn run_driver(
    session: Session<OwnedReadHalf, OwnedWriteHalf>,
    peer: SessionPeer,
    mut commands: mpsc::Receiver<SessionCommand>,
    inner: Arc<Inner>,
) -> Result<(), SessionError> {
    let device_id = peer.device_id.clone();
    let (mut tx, mut rx) = session.split();

    let (event_tx, mut event_rx) =
        mpsc::channel::<Result<SessionEvent, SessionError>>(EVENT_QUEUE_DEPTH);
    let read_task = inner.runtime.spawn(async move {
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
        if let Err(e) = push_pending_chunks(&mut tx, &mut active, &inner, &device_id).await {
            break Err(e);
        }

        tokio::select! {
            ev = event_rx.recv() => {
                let Some(decoded) = ev else { break Ok(()); };
                match decoded {
                    Ok(event) => {
                        if let Err(e) = handle_event(&mut tx, &mut active, &inner, &device_id, &peer, event).await {
                            break Err(e);
                        }
                    }
                    Err(e) => break Err(e),
                }
            }
            cmd = commands.recv() => {
                let Some(cmd) = cmd else { break Ok(()); };
                if let Err(e) = handle_command(&mut tx, &mut active, &inner, &device_id, cmd).await {
                    log::error!("session command failed: {e:?}");
                }
            }
        }
    };

    read_task.abort();
    let _ = tx.close(CloseCode::CloseNormal, "driver exit").await;
    result
}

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
    sent_last: bool,
    hasher: Sha256,
    last_progress_emit_bytes: u64,
    file_name: String,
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

async fn handle_event(
    tx: &mut SessionTx<OwnedWriteHalf>,
    active: &mut HashMap<String, ActiveTransfer>,
    inner: &Arc<Inner>,
    device_id: &str,
    _peer: &SessionPeer,
    event: SessionEvent,
) -> Result<(), SessionError> {
    match event {
        SessionEvent::OfferReceived(offer) => {
            // Only file offers are supported on mobile v1; text/clipboard ignored.
            let kind_info = match &offer.kind {
                Some(TransferKindMsg::File(f)) => Some((f.name.clone(), f.size, f.chunk_size)),
                _ => None,
            };
            let Some((file_name, size, chunk_size)) = kind_info else {
                return Ok(());
            };
            let pending = PendingOffer {
                transfer_id: offer.transfer_id.clone(),
                peer_id: device_id.to_string(),
                file_name: file_name.clone(),
                size,
                chunk_size,
            };
            inner
                .pending_offers
                .lock()
                .insert(offer.transfer_id.clone(), pending);
            inner
                .transfer_to_device
                .lock()
                .insert(offer.transfer_id.clone(), device_id.to_string());
            emit(
                inner,
                TransferSnapshot {
                    id: offer.transfer_id,
                    peer_id: device_id.to_string(),
                    direction: TransferDirection::Incoming,
                    file_name,
                    total_bytes: size,
                    transferred_bytes: 0,
                    instant_bps: 0,
                    status: TransferStatus::Negotiating,
                    error_code: None,
                    local_path: None,
                },
            );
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
                emit(
                    inner,
                    TransferSnapshot {
                        id: transfer_id,
                        peer_id: device_id.to_string(),
                        direction: TransferDirection::Outgoing,
                        file_name: s.file_name.clone(),
                        total_bytes: s.bytes_total,
                        transferred_bytes: resume_offset,
                        instant_bps: 0,
                        status: TransferStatus::InProgress,
                        error_code: None,
                        local_path: None,
                    },
                );
            }
        }
        SessionEvent::OfferRejected {
            transfer_id,
            reason,
        } => {
            let snapshot_total = match active.remove(&transfer_id) {
                Some(ActiveTransfer::Sending(s)) => (s.bytes_total, s.file_name),
                _ => (0, String::new()),
            };
            emit(
                inner,
                TransferSnapshot {
                    id: transfer_id,
                    peer_id: device_id.to_string(),
                    direction: TransferDirection::Outgoing,
                    file_name: snapshot_total.1,
                    total_bytes: snapshot_total.0,
                    transferred_bytes: 0,
                    instant_bps: 0,
                    status: TransferStatus::Cancelled,
                    error_code: Some(reason),
                    local_path: None,
                },
            );
        }
        SessionEvent::ChunkReceived(c) => {
            let Some(ActiveTransfer::Receiving(r)) = active.get_mut(&c.transfer_id) else {
                log::warn!("chunk for unknown receive transfer {}", c.transfer_id);
                return Ok(());
            };
            r.file.write_all(&c.data).await.map_err(SessionError::Io)?;
            r.hasher.update(&c.data);
            r.bytes_received = r.bytes_received.saturating_add(c.data.len() as u64);
            tx.ack_chunk(c.transfer_id.clone(), c.sequence).await?;
            maybe_emit_progress_recv(inner, device_id, r);
            if c.last {
                r.file.flush().await.map_err(SessionError::Io)?;
            }
        }
        SessionEvent::ChunkAcked { transfer_id, .. } => {
            if let Some(ActiveTransfer::Sending(s)) = active.get_mut(&transfer_id) {
                s.window.note_acked();
                maybe_emit_progress_send(inner, device_id, s);
                if s.sent_last && s.window.in_flight() == 0 {
                    finish_send(tx, active, &transfer_id).await?;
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
                log::warn!(
                    "TransferComplete for unknown receive transfer {}",
                    c.transfer_id
                );
                return Ok(());
            };
            let actual: [u8; 32] = r.hasher.clone().finalize().into();
            let ok = c.total_hash.as_ref() == actual.as_slice();
            tx.send_envelope(&Envelope::from_payload(Payload::TransferConfirmed(
                TransferConfirmed {
                    transfer_id: c.transfer_id.clone(),
                    ok,
                    error: if ok {
                        String::new()
                    } else {
                        "hash mismatch".into()
                    },
                },
            )))
            .await?;
            let file_name = r
                .save_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("")
                .to_string();
            emit(
                inner,
                TransferSnapshot {
                    id: c.transfer_id,
                    peer_id: device_id.to_string(),
                    direction: TransferDirection::Incoming,
                    file_name,
                    total_bytes: r.bytes_total.max(r.bytes_received),
                    transferred_bytes: r.bytes_received,
                    instant_bps: 0,
                    status: if ok {
                        TransferStatus::Completed
                    } else {
                        TransferStatus::Failed
                    },
                    error_code: if ok {
                        None
                    } else {
                        Some("hash_mismatch".into())
                    },
                    local_path: Some(r.save_path.display().to_string()),
                },
            );
        }
        SessionEvent::TransferConfirmed(c) => {
            let snap = active.remove(&c.transfer_id);
            let (total, file_name) = match snap {
                Some(ActiveTransfer::Sending(s)) => (s.bytes_total, s.file_name),
                _ => (0, String::new()),
            };
            emit(
                inner,
                TransferSnapshot {
                    id: c.transfer_id,
                    peer_id: device_id.to_string(),
                    direction: TransferDirection::Outgoing,
                    file_name,
                    total_bytes: total,
                    transferred_bytes: total,
                    instant_bps: 0,
                    status: if c.ok {
                        TransferStatus::Completed
                    } else {
                        TransferStatus::Failed
                    },
                    error_code: if c.ok { None } else { Some(c.error) },
                    local_path: None,
                },
            );
        }
        SessionEvent::Clipboard(_) | SessionEvent::Text(_) | SessionEvent::Pong(_) => {}
        SessionEvent::Ping(nonce) => {
            tx.send_envelope(&Envelope::from_payload(Payload::Pong(Pong { nonce })))
                .await?;
        }
        SessionEvent::Closed(c) => {
            return Err(SessionError::PeerClosed {
                code: c.code,
                reason: c.reason,
            });
        }
    }
    Ok(())
}

async fn handle_command(
    tx: &mut SessionTx<OwnedWriteHalf>,
    active: &mut HashMap<String, ActiveTransfer>,
    inner: &Arc<Inner>,
    device_id: &str,
    cmd: SessionCommand,
) -> Result<(), SessionError> {
    match cmd {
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
                .unwrap_or("file")
                .to_string();
            let offer = TransferOffer {
                transfer_id: transfer_id.clone(),
                kind: Some(TransferKindMsg::File(FileInfo {
                    name: name.clone(),
                    size,
                    chunk_size,
                    file_hash: Bytes::new(),
                    mime_type: "application/octet-stream".into(),
                    modified_ts: 0,
                })),
            };
            tx.send_envelope(&Envelope::from_payload(Payload::TransferOffer(offer)))
                .await?;
            active.insert(
                transfer_id.clone(),
                ActiveTransfer::Sending(SendingTransfer {
                    transfer_id: transfer_id.clone(),
                    file,
                    bytes_total: size,
                    chunk_size,
                    window: ChunkWindow::new(),
                    paused: false,
                    accepted: false,
                    sent_last: false,
                    hasher: Sha256::new(),
                    last_progress_emit_bytes: 0,
                    file_name: name.clone(),
                }),
            );
            emit(
                inner,
                TransferSnapshot {
                    id: transfer_id,
                    peer_id: device_id.to_string(),
                    direction: TransferDirection::Outgoing,
                    file_name: name,
                    total_bytes: size,
                    transferred_bytes: 0,
                    instant_bps: 0,
                    status: TransferStatus::Queued,
                    error_code: None,
                    local_path: None,
                },
            );
        }
        SessionCommand::AcceptOffer {
            transfer_id,
            save_path,
        } => {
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
            let pending = inner.pending_offers.lock().get(&transfer_id).cloned();
            let bytes_total = pending.as_ref().map(|p| p.size).unwrap_or(0);
            let file_name = pending
                .as_ref()
                .map(|p| p.file_name.clone())
                .unwrap_or_else(|| transfer_id.clone());
            active.insert(
                transfer_id.clone(),
                ActiveTransfer::Receiving(ReceivingTransfer {
                    transfer_id: transfer_id.clone(),
                    file,
                    save_path: save_path.clone(),
                    bytes_total,
                    bytes_received: 0,
                    hasher: Sha256::new(),
                    paused: false,
                    last_progress_emit_bytes: 0,
                }),
            );
            tx.send_envelope(&Envelope::from_payload(Payload::TransferAccept(
                TransferAccept {
                    transfer_id: transfer_id.clone(),
                    resume_offset: 0,
                },
            )))
            .await?;
            emit(
                inner,
                TransferSnapshot {
                    id: transfer_id,
                    peer_id: device_id.to_string(),
                    direction: TransferDirection::Incoming,
                    file_name,
                    total_bytes: bytes_total,
                    transferred_bytes: 0,
                    instant_bps: 0,
                    status: TransferStatus::InProgress,
                    error_code: None,
                    local_path: None,
                },
            );
        }
        SessionCommand::RejectOffer {
            transfer_id,
            reason,
        } => {
            tx.send_envelope(&Envelope::from_payload(Payload::TransferReject(
                TransferReject {
                    transfer_id: transfer_id.clone(),
                    reason: reason.clone(),
                },
            )))
            .await?;
            emit(
                inner,
                TransferSnapshot {
                    id: transfer_id,
                    peer_id: device_id.to_string(),
                    direction: TransferDirection::Incoming,
                    file_name: String::new(),
                    total_bytes: 0,
                    transferred_bytes: 0,
                    instant_bps: 0,
                    status: TransferStatus::Cancelled,
                    error_code: Some(reason),
                    local_path: None,
                },
            );
        }
        SessionCommand::PauseTransfer { transfer_id } => {
            if let Some(t) = active.get_mut(&transfer_id) {
                match t {
                    ActiveTransfer::Sending(s) => s.paused = true,
                    ActiveTransfer::Receiving(r) => r.paused = true,
                }
                emit_status(inner, &transfer_id, device_id, TransferStatus::Paused);
            }
        }
        SessionCommand::ResumeTransfer { transfer_id } => {
            if let Some(t) = active.get_mut(&transfer_id) {
                match t {
                    ActiveTransfer::Sending(s) => s.paused = false,
                    ActiveTransfer::Receiving(r) => r.paused = false,
                }
                emit_status(inner, &transfer_id, device_id, TransferStatus::InProgress);
            }
        }
        SessionCommand::CancelTransfer {
            transfer_id,
            reason,
        } => {
            active.remove(&transfer_id);
            let _ = tx
                .send_envelope(&Envelope::from_payload(Payload::TransferReject(
                    TransferReject {
                        transfer_id: transfer_id.clone(),
                        reason: reason.clone(),
                    },
                )))
                .await;
            emit(
                inner,
                TransferSnapshot {
                    id: transfer_id,
                    peer_id: device_id.to_string(),
                    direction: TransferDirection::Outgoing,
                    file_name: String::new(),
                    total_bytes: 0,
                    transferred_bytes: 0,
                    instant_bps: 0,
                    status: TransferStatus::Cancelled,
                    error_code: Some(reason),
                    local_path: None,
                },
            );
        }
        SessionCommand::Close { reason } => {
            tx.close(CloseCode::CloseUserCancelled, reason).await?;
        }
    }
    Ok(())
}

async fn push_pending_chunks(
    tx: &mut SessionTx<OwnedWriteHalf>,
    active: &mut HashMap<String, ActiveTransfer>,
    inner: &Arc<Inner>,
    device_id: &str,
) -> Result<(), SessionError> {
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
                maybe_emit_progress_send(inner, device_id, s);
                break;
            }
        }
    }
    Ok(())
}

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
    transfer_id: &str,
) -> Result<(), SessionError> {
    let Some(ActiveTransfer::Sending(s)) = active.get(transfer_id) else {
        return Ok(());
    };
    let total_hash: [u8; 32] = s.hasher.clone().finalize().into();
    tx.send_envelope(&Envelope::from_payload(Payload::TransferComplete(
        TransferComplete {
            transfer_id: transfer_id.into(),
            total_hash: Bytes::copy_from_slice(&total_hash),
        },
    )))
    .await?;
    log::info!("all chunks acked, sent TransferComplete for {transfer_id}");
    Ok(())
}

fn emit(inner: &Arc<Inner>, snap: TransferSnapshot) {
    if let Some(l) = inner.transfer_listener.lock().clone() {
        l.on_transfer_update(snap);
    }
}

fn emit_status(inner: &Arc<Inner>, transfer_id: &str, peer_id: &str, status: TransferStatus) {
    emit(
        inner,
        TransferSnapshot {
            id: transfer_id.to_string(),
            peer_id: peer_id.to_string(),
            direction: TransferDirection::Outgoing,
            file_name: String::new(),
            total_bytes: 0,
            transferred_bytes: 0,
            instant_bps: 0,
            status,
            error_code: None,
            local_path: None,
        },
    );
}

fn maybe_emit_progress_send(inner: &Arc<Inner>, device_id: &str, s: &mut SendingTransfer) {
    let now = s.window.bytes_sent();
    if now >= s.last_progress_emit_bytes + PROGRESS_EMIT_BYTES || s.sent_last {
        s.last_progress_emit_bytes = now;
        emit(
            inner,
            TransferSnapshot {
                id: s.transfer_id.clone(),
                peer_id: device_id.to_string(),
                direction: TransferDirection::Outgoing,
                file_name: s.file_name.clone(),
                total_bytes: s.bytes_total,
                transferred_bytes: now,
                instant_bps: 0,
                status: TransferStatus::InProgress,
                error_code: None,
                local_path: None,
            },
        );
    }
}

fn maybe_emit_progress_recv(inner: &Arc<Inner>, device_id: &str, r: &mut ReceivingTransfer) {
    let now = r.bytes_received;
    if now >= r.last_progress_emit_bytes + PROGRESS_EMIT_BYTES {
        r.last_progress_emit_bytes = now;
        emit(
            inner,
            TransferSnapshot {
                id: r.transfer_id.clone(),
                peer_id: device_id.to_string(),
                direction: TransferDirection::Incoming,
                file_name: String::new(),
                total_bytes: r.bytes_total,
                transferred_bytes: now,
                instant_bps: 0,
                status: TransferStatus::InProgress,
                error_code: None,
                local_path: None,
            },
        );
    }
}
