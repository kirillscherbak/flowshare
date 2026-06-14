//! Shared runtime state for the Tauri app.
//!
//! The app keeps:
//!   * the active mDNS [`Discovery`] handle (drop = stop advertising)
//!   * the local TCP listen address (so we publish a real port via mDNS)
//!   * the rolling map of discovered peers, indexed by device id
//!   * the map of live sessions indexed by peer device id
//!   * pending inbound transfer offers, indexed by transfer id
//!
//! Session bodies are not stored directly — each session runs in its own
//! tokio task that owns its `SessionTx`/`SessionRx`. The state only keeps a
//! [`SessionHandle`] which exposes a `mpsc::Sender<SessionCommand>` for the
//! UI commands to drive the task.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Mutex;

use flowshare_core::{DiscoveredDevice, Discovery};
use serde::Serialize;
use tokio::sync::mpsc;

use crate::config::AppConfig;

// ---------------------------------------------------------------------------
//  AppState
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct AppState {
    /// Persistent identity + user-tunable settings. Wrapped in a [`Mutex`] so
    /// the UI can mutate `device_name` / `downloads_dir` at runtime via the
    /// `update_settings` command.
    pub config: Mutex<AppConfig>,
    pub discovery: Mutex<Option<Discovery>>,
    pub listener_addr: Mutex<Option<SocketAddr>>,
    pub devices: Mutex<HashMap<String, DiscoveredDevice>>,
    pub sessions: Mutex<HashMap<String, SessionHandle>>,
    pub pending_offers: Mutex<HashMap<String, PendingOffer>>,
}

impl AppState {
    pub fn new(config: AppConfig) -> Self {
        Self {
            config: Mutex::new(config),
            discovery: Mutex::new(None),
            listener_addr: Mutex::new(None),
            devices: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            pending_offers: Mutex::new(HashMap::new()),
        }
    }

    /// Cheap snapshot of the current config (clone of small string fields).
    /// Prefer this over locking inline so we never hold a sync `Mutex` guard
    /// across `await` points.
    pub fn config_snapshot(&self) -> AppConfig {
        self.config.lock().expect("config mutex poisoned").clone()
    }

    /// Apply a settings patch and return the updated snapshot. The caller is
    /// responsible for any side-effects that flow from a changed name (e.g.
    /// re-registering mDNS).
    pub fn update_settings(
        &self,
        new_device_name: Option<String>,
        new_downloads_dir: Option<std::path::PathBuf>,
    ) -> AppConfig {
        let mut cfg = self.config.lock().expect("config mutex poisoned");
        if let Some(name) = new_device_name {
            if !name.trim().is_empty() {
                cfg.device_name = name.trim().to_string();
            }
        }
        if let Some(dir) = new_downloads_dir {
            cfg.downloads_dir = dir;
        }
        cfg.clone()
    }

    pub fn snapshot_devices(&self) -> Vec<DiscoveredDevice> {
        self.devices
            .lock()
            .expect("devices mutex poisoned")
            .values()
            .cloned()
            .collect()
    }

    pub fn snapshot_sessions(&self) -> Vec<SessionInfo> {
        self.sessions
            .lock()
            .expect("sessions mutex poisoned")
            .values()
            .map(SessionInfo::from)
            .collect()
    }

    pub fn insert_device(&self, device: DiscoveredDevice) {
        self.devices
            .lock()
            .expect("devices mutex poisoned")
            .insert(device.device_id.clone(), device);
    }

    pub fn remove_device(&self, device_id: &str) {
        self.devices
            .lock()
            .expect("devices mutex poisoned")
            .remove(device_id);
    }

    pub fn insert_session(&self, handle: SessionHandle) {
        self.sessions
            .lock()
            .expect("sessions mutex poisoned")
            .insert(handle.peer.device_id.clone(), handle);
    }

    pub fn remove_session(&self, device_id: &str) -> Option<SessionHandle> {
        self.sessions
            .lock()
            .expect("sessions mutex poisoned")
            .remove(device_id)
    }

    pub fn session_sender(&self, device_id: &str) -> Option<mpsc::Sender<SessionCommand>> {
        self.sessions
            .lock()
            .expect("sessions mutex poisoned")
            .get(device_id)
            .map(|h| h.commands.clone())
    }

    pub fn insert_pending_offer(&self, offer: PendingOffer) {
        self.pending_offers
            .lock()
            .expect("pending_offers mutex poisoned")
            .insert(offer.transfer_id.clone(), offer);
    }

    pub fn take_pending_offer(&self, transfer_id: &str) -> Option<PendingOffer> {
        self.pending_offers
            .lock()
            .expect("pending_offers mutex poisoned")
            .remove(transfer_id)
    }
}

// ---------------------------------------------------------------------------
//  Sessions
// ---------------------------------------------------------------------------

/// Info about the remote peer of a session, surfaced to the UI.
#[derive(Debug, Clone, Serialize)]
pub struct SessionPeer {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub address: SocketAddr,
}

/// Lightweight handle stored in [`AppState::sessions`]. The real `Session` is
/// owned by the driver task spawned in `session::spawn_session_driver`.
#[derive(Debug)]
pub struct SessionHandle {
    pub peer: SessionPeer,
    pub fingerprint: String,
    pub commands: mpsc::Sender<SessionCommand>,
}

/// Subset of [`SessionHandle`] that's safe to ship to the UI.
#[derive(Debug, Clone, Serialize)]
pub struct SessionInfo {
    pub peer: SessionPeer,
    pub fingerprint: String,
}

impl From<&SessionHandle> for SessionInfo {
    fn from(h: &SessionHandle) -> Self {
        Self {
            peer: h.peer.clone(),
            fingerprint: h.fingerprint.clone(),
        }
    }
}

/// Commands sent from Tauri command handlers to the per-session driver task.
/// Driving these via a channel decouples request/response handling and keeps
/// every wire-level operation in one place.
#[derive(Debug)]
pub enum SessionCommand {
    SendText {
        content: String,
        mime_type: String,
    },
    SendClipboard {
        mime_type: String,
        data: Vec<u8>,
    },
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

// ---------------------------------------------------------------------------
//  Pending offers (inbound)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PendingOfferKind {
    File {
        name: String,
        size: u64,
        chunk_size: u32,
        mime_type: String,
    },
    Text {
        size: u64,
        mime_type: String,
    },
    Clipboard {
        size: u64,
        mime_type: String,
    },
}

#[derive(Debug, Clone, Serialize)]
pub struct PendingOffer {
    pub transfer_id: String,
    pub from_device_id: String,
    pub from_device_name: String,
    pub kind: PendingOfferKind,
}
