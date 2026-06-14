//! Tauri command surface invoked from the React UI.
//!
//! Every command is a `#[tauri::command] async fn -> Result<T, String>`.
//! Errors are converted to plain strings so the JS side can simply `try/await`.

use std::path::PathBuf;
use std::sync::Arc;

use flowshare_core::{
    dial, DeviceInfo as CoreDeviceInfo, DiscoveredDevice, Discovery, DiscoveryEvent, Session,
    TcpListener, DEFAULT_CHUNK_SIZE,
};
use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, State};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::config::AppConfig;
use crate::session::spawn_session_driver;
use crate::state::{AppState, PendingOffer, SessionCommand, SessionInfo, SessionPeer};

/// Identity & runtime address surfaced to the UI on startup.
#[derive(Debug, Serialize)]
pub struct SelfInfo {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub fingerprint: Option<String>,
    pub listen_port: Option<u16>,
    pub downloads_dir: String,
}

// ---------------------------------------------------------------------------
//  Identity & status
// ---------------------------------------------------------------------------

#[tauri::command]
pub async fn get_self_info(state: State<'_, Arc<AppState>>) -> Result<SelfInfo, String> {
    let listen_port = state
        .listener_addr
        .lock()
        .map_err(|e| e.to_string())?
        .as_ref()
        .map(|a| a.port());
    let cfg = state.config_snapshot();
    Ok(SelfInfo {
        device_id: cfg.device_id,
        device_name: cfg.device_name,
        platform: cfg.platform,
        fingerprint: None,
        listen_port,
        downloads_dir: cfg.downloads_dir.display().to_string(),
    })
}

#[tauri::command]
pub async fn list_devices(
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<DiscoveredDevice>, String> {
    Ok(state.snapshot_devices())
}

#[tauri::command]
pub async fn list_sessions(state: State<'_, Arc<AppState>>) -> Result<Vec<SessionInfo>, String> {
    Ok(state.snapshot_sessions())
}

#[tauri::command]
pub async fn list_pending_offers(
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<PendingOffer>, String> {
    Ok(state
        .pending_offers
        .lock()
        .map_err(|e| e.to_string())?
        .values()
        .cloned()
        .collect())
}

// ---------------------------------------------------------------------------
//  Discovery + listener lifecycle
// ---------------------------------------------------------------------------

#[tauri::command]
pub async fn start_discovery(
    state: State<'_, Arc<AppState>>,
    app: AppHandle,
) -> Result<u16, String> {
    {
        let lock = state.discovery.lock().map_err(|e| e.to_string())?;
        if lock.is_some() {
            return Err("discovery already started".into());
        }
    }

    let cfg = state.config_snapshot();

    // Bind the TCP listener first so we can publish a real port via mDNS.
    let listener = TcpListener::bind(("0.0.0.0", cfg.listen_port))
        .await
        .map_err(|e| e.to_string())?;
    let listen_addr = listener.local_addr();
    *state.listener_addr.lock().map_err(|e| e.to_string())? = Some(listen_addr);

    // Spawn the accept loop.
    spawn_accept_loop(listener, app.clone(), state.inner().clone());

    // Register with mDNS.
    let discovery = Discovery::start(
        &cfg.device_id,
        &cfg.device_name,
        &cfg.platform,
        0,
        listen_addr.port(),
    )
    .map_err(|e| e.to_string())?;

    let mut events = discovery.events().map_err(|e| e.to_string())?;
    *state.discovery.lock().map_err(|e| e.to_string())? = Some(discovery);

    // Forward discovery events into Tauri events + maintain devices map.
    let app_for_events = app.clone();
    let state_for_events = state.inner().clone();
    tokio::spawn(async move {
        while let Some(ev) = events.recv().await {
            match ev {
                DiscoveryEvent::Found(d) => {
                    state_for_events.insert_device(d.clone());
                    let _ = app_for_events.emit("device-found", &d);
                }
                DiscoveryEvent::Lost { device_id } => {
                    state_for_events.remove_device(&device_id);
                    let _ = app_for_events.emit("device-lost", &device_id);
                }
            }
        }
        debug!("discovery event pump exiting");
    });

    info!(port = listen_addr.port(), "discovery started");
    Ok(listen_addr.port())
}

#[tauri::command]
pub async fn stop_discovery(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let d = state.discovery.lock().map_err(|e| e.to_string())?.take();
    if let Some(d) = d {
        d.shutdown().map_err(|e| e.to_string())?;
    }
    state.devices.lock().map_err(|e| e.to_string())?.clear();
    Ok(())
}

fn spawn_accept_loop(listener: TcpListener, app: AppHandle, state: Arc<AppState>) {
    tokio::spawn(async move {
        loop {
            let conn = match listener.accept().await {
                Ok(c) => c,
                Err(e) => {
                    error!(error = %e, "tcp accept failed");
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    continue;
                }
            };
            let peer_addr = conn.peer_addr();
            let app_for_session = app.clone();
            let state_for_session = state.clone();
            let our_info = our_device_info(&state);
            tokio::spawn(async move {
                let (r, w) = conn.into_split();
                match Session::responder(r, w, our_info).await {
                    Ok(session) => {
                        on_session_established(
                            session,
                            peer_addr,
                            app_for_session,
                            state_for_session,
                        );
                    }
                    Err(e) => warn!(peer = %peer_addr, error = %e, "responder handshake failed"),
                }
            });
        }
    });
}

fn our_device_info(state: &AppState) -> CoreDeviceInfo {
    let cfg = state.config_snapshot();
    CoreDeviceInfo {
        device_id: cfg.device_id,
        device_name: cfg.device_name,
        platform: cfg.platform,
        capabilities: 0,
    }
}

fn on_session_established(
    session: Session<tokio::net::tcp::OwnedReadHalf, tokio::net::tcp::OwnedWriteHalf>,
    peer_addr: std::net::SocketAddr,
    app: AppHandle,
    state: Arc<AppState>,
) {
    let peer_dev = session.peer().clone();
    let peer = SessionPeer {
        device_id: peer_dev.device_id.clone(),
        device_name: peer_dev.device_name,
        platform: peer_dev.platform,
        address: peer_addr,
    };
    let fingerprint = session.fingerprint().to_string();

    // Refuse a second session for an already-connected peer.
    if state
        .sessions
        .lock()
        .ok()
        .map(|m| m.contains_key(&peer.device_id))
        .unwrap_or(false)
    {
        warn!(device_id = %peer.device_id, "session already exists, ignoring duplicate");
        return;
    }

    let handle = spawn_session_driver(session, peer.clone(), app.clone(), state.clone());
    state.insert_session(handle);

    let _ = app.emit(
        "session-ready",
        &SessionReadyEvent {
            device_id: peer.device_id.clone(),
            fingerprint,
            peer,
        },
    );
}

#[derive(Debug, Serialize)]
struct SessionReadyEvent {
    device_id: String,
    fingerprint: String,
    peer: SessionPeer,
}

// ---------------------------------------------------------------------------
//  Settings
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct SettingsPatch {
    pub device_name: Option<String>,
    pub downloads_dir: Option<String>,
}

#[tauri::command]
pub async fn update_settings(
    patch: SettingsPatch,
    state: State<'_, Arc<AppState>>,
    app: AppHandle,
) -> Result<SelfInfo, String> {
    let before = state.config_snapshot();
    let after = state.update_settings(
        patch.device_name.clone(),
        patch.downloads_dir.clone().map(PathBuf::from),
    );
    persist_config(&after).map_err(|e| e.to_string())?;

    // If the user renamed the device, the mDNS service record has to be
    // re-published; otherwise peers will keep seeing the old name.
    if before.device_name != after.device_name {
        info!(
            old = %before.device_name,
            new = %after.device_name,
            "renaming device — restarting discovery"
        );
        let _ = stop_discovery(state.clone()).await;
        let _ = start_discovery(state, app).await?;
    }
    Ok(SelfInfo {
        device_id: after.device_id,
        device_name: after.device_name,
        platform: after.platform,
        fingerprint: None,
        listen_port: None,
        downloads_dir: after.downloads_dir.display().to_string(),
    })
}

fn persist_config(cfg: &AppConfig) -> Result<(), crate::config::ConfigError> {
    cfg.save()
}

// ---------------------------------------------------------------------------
//  Connect / disconnect
// ---------------------------------------------------------------------------

#[tauri::command]
pub async fn connect_to(
    device_id: String,
    state: State<'_, Arc<AppState>>,
    app: AppHandle,
) -> Result<String, String> {
    if state
        .sessions
        .lock()
        .map_err(|e| e.to_string())?
        .contains_key(&device_id)
    {
        return Err("session already established".into());
    }
    let device = {
        let devices = state.devices.lock().map_err(|e| e.to_string())?;
        devices
            .get(&device_id)
            .cloned()
            .ok_or_else(|| format!("device {device_id} not in discovered list"))?
    };

    let conn = dial(device.address).await.map_err(|e| e.to_string())?;
    let peer_addr = conn.peer_addr();
    let (r, w) = conn.into_split();

    let info = our_device_info(state.inner());
    let session = Session::initiator(r, w, info)
        .await
        .map_err(|e| e.to_string())?;
    let fingerprint = session.fingerprint().to_string();

    on_session_established(session, peer_addr, app, state.inner().clone());
    Ok(fingerprint)
}

#[tauri::command]
pub async fn disconnect(device_id: String, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let sender = state.session_sender(&device_id);
    if let Some(sender) = sender {
        let _ = sender
            .send(SessionCommand::Close {
                reason: "user disconnected".into(),
            })
            .await;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
//  Sending
// ---------------------------------------------------------------------------

#[tauri::command]
pub async fn send_text(
    device_id: String,
    content: String,
    mime_type: Option<String>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let sender = require_session(&state, &device_id)?;
    sender
        .send(SessionCommand::SendText {
            content,
            mime_type: mime_type.unwrap_or_else(|| "text/plain".into()),
        })
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn send_clipboard(
    device_id: String,
    mime_type: String,
    data_base64: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let data = STANDARD
        .decode(&data_base64)
        .map_err(|e| format!("invalid base64: {e}"))?;
    let sender = require_session(&state, &device_id)?;
    sender
        .send(SessionCommand::SendClipboard { mime_type, data })
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn send_file(
    device_id: String,
    path: String,
    state: State<'_, Arc<AppState>>,
) -> Result<String, String> {
    let path = PathBuf::from(path);
    let meta = tokio::fs::metadata(&path)
        .await
        .map_err(|e| e.to_string())?;
    if !meta.is_file() {
        return Err("not a regular file".into());
    }
    let size = meta.len();
    let transfer_id = Uuid::new_v4().to_string();
    let sender = require_session(&state, &device_id)?;
    sender
        .send(SessionCommand::SendFileOffer {
            transfer_id: transfer_id.clone(),
            path,
            size,
            chunk_size: DEFAULT_CHUNK_SIZE,
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(transfer_id)
}

// ---------------------------------------------------------------------------
//  Inbound transfer control
// ---------------------------------------------------------------------------

#[tauri::command]
pub async fn accept_transfer(
    transfer_id: String,
    save_path: Option<String>,
    state: State<'_, Arc<AppState>>,
) -> Result<String, String> {
    let pending = state
        .take_pending_offer(&transfer_id)
        .ok_or_else(|| format!("no pending offer with id {transfer_id}"))?;
    let device_id = pending.from_device_id.clone();
    let suggested_name = match &pending.kind {
        crate::state::PendingOfferKind::File { name, .. } => name.clone(),
        _ => format!("{transfer_id}.bin"),
    };
    let save_path = save_path
        .map(PathBuf::from)
        .unwrap_or_else(|| state.config_snapshot().downloads_dir.join(suggested_name));
    let sender = require_session(&state, &device_id)?;
    sender
        .send(SessionCommand::AcceptOffer {
            transfer_id,
            save_path: save_path.clone(),
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(save_path.display().to_string())
}

#[tauri::command]
pub async fn reject_transfer(
    transfer_id: String,
    reason: Option<String>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let pending = state
        .take_pending_offer(&transfer_id)
        .ok_or_else(|| format!("no pending offer with id {transfer_id}"))?;
    let sender = require_session(&state, &pending.from_device_id)?;
    sender
        .send(SessionCommand::RejectOffer {
            transfer_id,
            reason: reason.unwrap_or_else(|| "user rejected".into()),
        })
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn pause_transfer(
    device_id: String,
    transfer_id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let sender = require_session(&state, &device_id)?;
    sender
        .send(SessionCommand::PauseTransfer { transfer_id })
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn resume_transfer(
    device_id: String,
    transfer_id: String,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let sender = require_session(&state, &device_id)?;
    sender
        .send(SessionCommand::ResumeTransfer { transfer_id })
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn cancel_transfer(
    device_id: String,
    transfer_id: String,
    reason: Option<String>,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let sender = require_session(&state, &device_id)?;
    sender
        .send(SessionCommand::CancelTransfer {
            transfer_id,
            reason: reason.unwrap_or_else(|| "user cancelled".into()),
        })
        .await
        .map_err(|e| e.to_string())
}

// ---------------------------------------------------------------------------
//  Helpers
// ---------------------------------------------------------------------------

fn require_session(
    state: &State<'_, Arc<AppState>>,
    device_id: &str,
) -> Result<mpsc::Sender<SessionCommand>, String> {
    state
        .session_sender(device_id)
        .ok_or_else(|| format!("no active session for device {device_id}"))
}
