//! FlowShare mobile FFI shim.
//!
//! Re-exports the engine surface defined in `flowshare_core.udl` so
//! `uniffi-bindgen` can generate Kotlin (and later Swift) bindings.
//!
//! Architecture mirrors `tauri/src/{state,session,commands}.rs` but emits
//! events through callback interfaces instead of `app.emit(...)`.

#![allow(clippy::too_many_arguments)]

mod session;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use once_cell::sync::OnceCell;
use parking_lot::Mutex;

use flowshare_core::{
    dial, DeviceInfo as CoreDeviceInfo, DiscoveredDevice, Discovery, DiscoveryEvent, Session,
    TcpListener, DEFAULT_CHUNK_SIZE,
};

pub(crate) use session::{spawn_session_driver, SessionCommand, SessionHandle, SessionPeer};

uniffi::include_scaffolding!("flowshare_core");

// ============================================================================
//  Mirror of UDL types
// ============================================================================

#[derive(Clone, Copy, Debug)]
pub enum NativeLogLevel {
    Debug,
    Info,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferControl {
    Pause,
    Resume,
    Cancel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferDirection {
    Incoming,
    Outgoing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferStatus {
    Queued,
    Negotiating,
    InProgress,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug)]
pub struct SessionConfig {
    pub session_id: String,
    pub display_name: String,
}

#[derive(Clone, Debug)]
pub struct SelfInfo {
    pub device_id: String,
    pub display_name: String,
    pub platform: String,
    pub listen_port: Option<u16>,
}

#[derive(Clone, Debug)]
pub struct FileSpec {
    pub path: String,
    pub display_name: String,
    pub mime_type: String,
    pub size_bytes: u64,
}

#[derive(Clone, Debug)]
pub struct TransferRequest {
    pub peer_id: String,
    pub files: Vec<FileSpec>,
}

#[derive(Clone, Debug)]
pub struct PeerSnapshot {
    pub id: String,
    pub display_name: String,
    pub address: String,
    pub port: u32,
    pub rtt_ms: Option<u64>,
    pub verified: bool,
    pub fingerprint: Option<String>,
}

#[derive(Clone, Debug)]
pub struct TransferSnapshot {
    pub id: String,
    pub peer_id: String,
    pub direction: TransferDirection,
    pub file_name: String,
    pub total_bytes: u64,
    pub transferred_bytes: u64,
    pub instant_bps: u64,
    pub status: TransferStatus,
    pub error_code: Option<String>,
    pub local_path: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum FlowShareException {
    #[error("io")]
    Io,
    #[error("network")]
    Network,
    #[error("handshake")]
    Handshake,
    #[error("timeout")]
    Timeout,
    #[error("peer unreachable")]
    PeerUnreachable,
    #[error("crypto")]
    Crypto,
    #[error("invalid key")]
    InvalidKey,
    #[error("session expired")]
    SessionExpired,
    #[error("cancelled")]
    Cancelled,
    #[error("internal")]
    Internal,
}

pub trait PeerEventListener: Send + Sync {
    fn on_peer_discovered(&self, peer: PeerSnapshot);
    fn on_peer_lost(&self, peer_id: String);
    fn on_peer_updated(&self, peer: PeerSnapshot);
}

pub trait TransferEventListener: Send + Sync {
    fn on_transfer_update(&self, snapshot: TransferSnapshot);
}

// ============================================================================
//  init_logging
// ============================================================================

static LOG_INIT: OnceCell<()> = OnceCell::new();

pub fn init_logging(level: NativeLogLevel) {
    LOG_INIT.get_or_init(|| {
        let lvl = match level {
            NativeLogLevel::Debug => log::LevelFilter::Debug,
            NativeLogLevel::Info => log::LevelFilter::Info,
        };
        #[cfg(target_os = "android")]
        {
            android_logger::init_once(
                android_logger::Config::default()
                    .with_max_level(lvl)
                    .with_tag("flowshare"),
            );
        }
        #[cfg(not(target_os = "android"))]
        {
            let _ = env_logger::Builder::new().filter_level(lvl).try_init();
        }
        log::info!("flowshare-mobile logging initialised");
    });
}

// ============================================================================
//  Engine internals (shared across modules)
// ============================================================================

#[derive(Clone, Debug)]
pub(crate) struct PendingOffer {
    // Stored alongside the map key for symmetry; not read directly because
    // accept_offer/reject_offer already receive the id from Kotlin.
    #[allow(dead_code)]
    pub transfer_id: String,
    pub peer_id: String,
    pub file_name: String,
    pub size: u64,
    #[allow(dead_code)]
    pub chunk_size: u32,
}

pub(crate) struct RuntimeCfg {
    pub device_id: String,
    pub display_name: String,
}

pub(crate) struct Inner {
    pub runtime: tokio::runtime::Runtime,
    pub cfg: Mutex<Option<RuntimeCfg>>,
    pub discovery: Mutex<Option<Discovery>>,
    pub listener_addr: Mutex<Option<std::net::SocketAddr>>,
    pub devices: Mutex<HashMap<String, DiscoveredDevice>>,
    pub sessions: Mutex<HashMap<String, SessionHandle>>,
    pub pending_offers: Mutex<HashMap<String, PendingOffer>>,
    pub transfer_to_device: Mutex<HashMap<String, String>>,
    pub peer_listener: Mutex<Option<Arc<dyn PeerEventListener>>>,
    pub transfer_listener: Mutex<Option<Arc<dyn TransferEventListener>>>,
    pub accept_loop_abort: Mutex<Option<tokio::task::AbortHandle>>,
    pub discovery_pump_abort: Mutex<Option<tokio::task::AbortHandle>>,
}

// ============================================================================
//  NativeEngine
// ============================================================================

pub struct NativeEngine {
    inner: Arc<Inner>,
}

impl Default for NativeEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl NativeEngine {
    pub fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(2)
            .thread_name("flowshare-mobile")
            .build()
            .expect("build tokio runtime");
        Self {
            inner: Arc::new(Inner {
                runtime,
                cfg: Mutex::new(None),
                discovery: Mutex::new(None),
                listener_addr: Mutex::new(None),
                devices: Mutex::new(HashMap::new()),
                sessions: Mutex::new(HashMap::new()),
                pending_offers: Mutex::new(HashMap::new()),
                transfer_to_device: Mutex::new(HashMap::new()),
                peer_listener: Mutex::new(None),
                transfer_listener: Mutex::new(None),
                accept_loop_abort: Mutex::new(None),
                discovery_pump_abort: Mutex::new(None),
            }),
        }
    }

    pub fn attach_peer_listener(&self, listener: Box<dyn PeerEventListener>) {
        // Box<dyn Trait + Send + Sync> → Arc<dyn Trait + Send + Sync>.
        let arc: Arc<dyn PeerEventListener> = Arc::from(listener);
        *self.inner.peer_listener.lock() = Some(arc);
    }

    pub fn attach_transfer_listener(&self, listener: Box<dyn TransferEventListener>) {
        let arc: Arc<dyn TransferEventListener> = Arc::from(listener);
        *self.inner.transfer_listener.lock() = Some(arc);
    }

    pub fn self_info(&self) -> Result<SelfInfo, FlowShareException> {
        let cfg = self
            .inner
            .cfg
            .lock()
            .as_ref()
            .map(|c| (c.device_id.clone(), c.display_name.clone()))
            .ok_or(FlowShareException::SessionExpired)?;
        let listen_port = self.inner.listener_addr.lock().map(|a| a.port());
        Ok(SelfInfo {
            device_id: cfg.0,
            display_name: cfg.1,
            platform: "android".into(),
            listen_port,
        })
    }

    pub fn request_peer_snapshot(&self) {
        let listener = self.inner.peer_listener.lock().clone();
        let Some(listener) = listener else { return };
        let devices: Vec<DiscoveredDevice> = self.inner.devices.lock().values().cloned().collect();
        for dev in devices {
            listener.on_peer_discovered(to_snapshot(&dev, false, None));
        }
    }

    pub fn start_session(&self, config: SessionConfig) -> Result<(), FlowShareException> {
        if self.inner.cfg.lock().is_some() {
            // Idempotent: already started.
            return Ok(());
        }

        let listener = self
            .inner
            .runtime
            .block_on(async { TcpListener::bind(("0.0.0.0", 0u16)).await })
            .map_err(|e| {
                log::error!("TcpListener::bind failed: {e}");
                FlowShareException::Network
            })?;
        let local_addr = listener.local_addr();
        *self.inner.listener_addr.lock() = Some(local_addr);
        *self.inner.cfg.lock() = Some(RuntimeCfg {
            device_id: config.session_id,
            display_name: config.display_name,
        });

        let inner = self.inner.clone();
        let handle = self.inner.runtime.spawn(async move {
            run_accept_loop(listener, inner).await;
        });
        *self.inner.accept_loop_abort.lock() = Some(handle.abort_handle());
        log::info!("session started on port {}", local_addr.port());
        Ok(())
    }

    pub fn stop_session(&self) -> Result<(), FlowShareException> {
        let _ = self.stop_discovery();
        if let Some(h) = self.inner.accept_loop_abort.lock().take() {
            h.abort();
        }
        let senders: Vec<_> = self
            .inner
            .sessions
            .lock()
            .values()
            .map(|h| h.commands.clone())
            .collect();
        for sender in senders {
            let _ = self.inner.runtime.block_on(async move {
                sender
                    .send(SessionCommand::Close {
                        reason: "stop_session".into(),
                    })
                    .await
            });
        }
        self.inner.sessions.lock().clear();
        self.inner.devices.lock().clear();
        self.inner.pending_offers.lock().clear();
        self.inner.transfer_to_device.lock().clear();
        *self.inner.listener_addr.lock() = None;
        *self.inner.cfg.lock() = None;
        Ok(())
    }

    pub fn start_discovery(&self, _service_name: String) -> Result<(), FlowShareException> {
        let cfg_snap = self
            .inner
            .cfg
            .lock()
            .as_ref()
            .map(|c| (c.device_id.clone(), c.display_name.clone()));
        let (device_id, display_name) = cfg_snap.ok_or(FlowShareException::SessionExpired)?;
        let port = self
            .inner
            .listener_addr
            .lock()
            .map(|a| a.port())
            .ok_or(FlowShareException::SessionExpired)?;
        if self.inner.discovery.lock().is_some() {
            return Ok(());
        }
        let discovery =
            Discovery::start(&device_id, &display_name, "android", 0, port).map_err(|e| {
                log::error!("Discovery::start failed: {e}");
                FlowShareException::Network
            })?;
        let mut events = discovery.events().map_err(|e| {
            log::error!("Discovery::events failed: {e}");
            FlowShareException::Network
        })?;
        *self.inner.discovery.lock() = Some(discovery);

        let inner = self.inner.clone();
        let handle = self.inner.runtime.spawn(async move {
            while let Some(ev) = events.recv().await {
                match ev {
                    DiscoveryEvent::Found(d) => {
                        inner.devices.lock().insert(d.device_id.clone(), d.clone());
                        if let Some(l) = inner.peer_listener.lock().clone() {
                            l.on_peer_discovered(to_snapshot(&d, false, None));
                        }
                    }
                    DiscoveryEvent::Lost { device_id } => {
                        inner.devices.lock().remove(&device_id);
                        if let Some(l) = inner.peer_listener.lock().clone() {
                            l.on_peer_lost(device_id);
                        }
                    }
                }
            }
            log::debug!("discovery pump exiting");
        });
        *self.inner.discovery_pump_abort.lock() = Some(handle.abort_handle());
        Ok(())
    }

    pub fn stop_discovery(&self) -> Result<(), FlowShareException> {
        if let Some(h) = self.inner.discovery_pump_abort.lock().take() {
            h.abort();
        }
        if let Some(d) = self.inner.discovery.lock().take() {
            let _ = d.shutdown();
        }
        Ok(())
    }

    pub fn connect_peer(&self, peer_id: String) -> Result<(), FlowShareException> {
        let device = self
            .inner
            .devices
            .lock()
            .get(&peer_id)
            .cloned()
            .ok_or(FlowShareException::PeerUnreachable)?;
        let cfg_snap = self
            .inner
            .cfg
            .lock()
            .as_ref()
            .map(|c| (c.device_id.clone(), c.display_name.clone()));
        let (device_id, display_name) = cfg_snap.ok_or(FlowShareException::SessionExpired)?;
        if self.inner.sessions.lock().contains_key(&peer_id) {
            return Ok(());
        }
        let info = CoreDeviceInfo {
            device_id,
            device_name: display_name,
            platform: "android".into(),
            capabilities: 0,
        };
        let inner = self.inner.clone();
        self.inner.runtime.block_on(async move {
            let conn = dial(device.address)
                .await
                .map_err(|e| { log::error!("dial failed: {e}"); FlowShareException::Network })?;
            let peer_addr = conn.peer_addr();
            let (r, w) = conn.into_split();
            let session = Session::initiator(r, w, info)
                .await
                .map_err(|e| { log::error!("initiator handshake failed: {e}"); FlowShareException::Handshake })?;
            let peer_dev = session.peer().clone();
            let peer = SessionPeer {
                device_id: peer_dev.device_id.clone(),
                device_name: peer_dev.device_name,
                platform: peer_dev.platform,
                address: peer_addr,
            };
            let fingerprint = session.fingerprint().to_string();
            let handle = spawn_session_driver(session, peer.clone(), inner.clone());
            inner.sessions.lock().insert(peer.device_id.clone(), handle);
            if let Some(l) = inner.peer_listener.lock().clone() {
                l.on_peer_updated(PeerSnapshot {
                    id: peer.device_id.clone(),
                    display_name: peer.device_name.clone(),
                    address: peer_addr.ip().to_string(),
                    port: peer_addr.port() as u32,
                    rtt_ms: None,
                    verified: true,
                    fingerprint: Some(fingerprint),
                });
            }
            Ok(())
        })
    }

    pub fn disconnect_peer(&self, peer_id: String) -> Result<(), FlowShareException> {
        let sender = self
            .inner
            .sessions
            .lock()
            .get(&peer_id)
            .map(|h| h.commands.clone());
        if let Some(sender) = sender {
            let _ = self.inner.runtime.block_on(async move {
                sender
                    .send(SessionCommand::Close {
                        reason: "user disconnect".into(),
                    })
                    .await
            });
        }
        Ok(())
    }

    pub fn begin_transfer(&self, request: TransferRequest) -> Result<String, FlowShareException> {
        if request.files.is_empty() {
            log::warn!("begin_transfer called with zero files");
            return Err(FlowShareException::Internal);
        }
        let peer_id = request.peer_id;
        let mut first_id: Option<String> = None;
        for file in request.files {
            let id = self.begin_transfer_single(&peer_id, file)?;
            if first_id.is_none() {
                first_id = Some(id);
            }
        }
        Ok(first_id.expect("non-empty batch"))
    }

    fn begin_transfer_single(
        &self,
        peer_id: &str,
        file: FileSpec,
    ) -> Result<String, FlowShareException> {
        let sender = self
            .inner
            .sessions
            .lock()
            .get(peer_id)
            .map(|h| h.commands.clone())
            .ok_or(FlowShareException::SessionExpired)?;
        let transfer_id = uuid::Uuid::new_v4().to_string();
        self.inner
            .transfer_to_device
            .lock()
            .insert(transfer_id.clone(), peer_id.to_string());
        let id_clone = transfer_id.clone();
        self.inner
            .runtime
            .block_on(async move {
                sender
                    .send(SessionCommand::SendFileOffer {
                        transfer_id: id_clone,
                        path: PathBuf::from(file.path),
                        size: file.size_bytes,
                        chunk_size: DEFAULT_CHUNK_SIZE,
                    })
                    .await
            })
            .map_err(|e| {
                log::error!("send SendFileOffer command failed: {e}");
                FlowShareException::Internal
            })?;
        Ok(transfer_id)
    }

    pub fn accept_offer(
        &self,
        transfer_id: String,
        save_path: String,
    ) -> Result<(), FlowShareException> {
        let pending = self
            .inner
            .pending_offers
            .lock()
            .remove(&transfer_id)
            .ok_or(FlowShareException::Internal)?;
        let sender = self
            .inner
            .sessions
            .lock()
            .get(&pending.peer_id)
            .map(|h| h.commands.clone())
            .ok_or(FlowShareException::SessionExpired)?;
        self.inner
            .runtime
            .block_on(async move {
                sender
                    .send(SessionCommand::AcceptOffer {
                        transfer_id,
                        save_path: PathBuf::from(save_path),
                    })
                    .await
            })
            .map_err(|e| {
                log::error!("send AcceptOffer failed: {e}");
                FlowShareException::Internal
            })?;
        Ok(())
    }

    pub fn reject_offer(
        &self,
        transfer_id: String,
        reason: String,
    ) -> Result<(), FlowShareException> {
        let pending = self
            .inner
            .pending_offers
            .lock()
            .remove(&transfer_id)
            .ok_or(FlowShareException::Internal)?;
        let sender = self
            .inner
            .sessions
            .lock()
            .get(&pending.peer_id)
            .map(|h| h.commands.clone())
            .ok_or(FlowShareException::SessionExpired)?;
        self.inner
            .runtime
            .block_on(async move {
                sender
                    .send(SessionCommand::RejectOffer {
                        transfer_id,
                        reason,
                    })
                    .await
            })
            .map_err(|_| FlowShareException::Internal)?;
        Ok(())
    }

    pub fn control_transfer(
        &self,
        transfer_id: String,
        control: TransferControl,
    ) -> Result<(), FlowShareException> {
        let device_id = self
            .inner
            .transfer_to_device
            .lock()
            .get(&transfer_id)
            .cloned()
            .ok_or(FlowShareException::SessionExpired)?;
        let sender = self
            .inner
            .sessions
            .lock()
            .get(&device_id)
            .map(|h| h.commands.clone())
            .ok_or(FlowShareException::SessionExpired)?;
        let cmd = match control {
            TransferControl::Pause => SessionCommand::PauseTransfer { transfer_id },
            TransferControl::Resume => SessionCommand::ResumeTransfer { transfer_id },
            TransferControl::Cancel => SessionCommand::CancelTransfer {
                transfer_id,
                reason: "user cancelled".into(),
            },
        };
        self.inner
            .runtime
            .block_on(async move { sender.send(cmd).await })
            .map_err(|_| FlowShareException::Internal)?;
        Ok(())
    }

    pub fn shutdown(&self) -> Result<(), FlowShareException> {
        self.stop_session()
    }
}

// ============================================================================
//  Helpers
// ============================================================================

pub(crate) fn to_snapshot(
    d: &DiscoveredDevice,
    verified: bool,
    fingerprint: Option<String>,
) -> PeerSnapshot {
    PeerSnapshot {
        id: d.device_id.clone(),
        display_name: d.device_name.clone(),
        address: d.address.ip().to_string(),
        port: d.address.port() as u32,
        rtt_ms: None,
        verified,
        fingerprint,
    }
}

async fn run_accept_loop(listener: TcpListener, inner: Arc<Inner>) {
    loop {
        let conn = match listener.accept().await {
            Ok(c) => c,
            Err(e) => {
                log::warn!("tcp accept failed: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                continue;
            }
        };
        let peer_addr = conn.peer_addr();
        let inner2 = inner.clone();
        inner.runtime.spawn(async move {
            let cfg_snap = inner2
                .cfg
                .lock()
                .as_ref()
                .map(|c| (c.device_id.clone(), c.display_name.clone()));
            let Some((device_id, display_name)) = cfg_snap else { return };
            let info = CoreDeviceInfo {
                device_id,
                device_name: display_name,
                platform: "android".into(),
                capabilities: 0,
            };
            let (r, w) = conn.into_split();
            match Session::responder(r, w, info).await {
                Ok(session) => {
                    let peer_dev = session.peer().clone();
                    let peer = SessionPeer {
                        device_id: peer_dev.device_id.clone(),
                        device_name: peer_dev.device_name,
                        platform: peer_dev.platform,
                        address: peer_addr,
                    };
                    let fingerprint = session.fingerprint().to_string();
                    if inner2.sessions.lock().contains_key(&peer.device_id) {
                        log::warn!("duplicate session from {}, ignoring", peer.device_id);
                        return;
                    }
                    let handle = spawn_session_driver(session, peer.clone(), inner2.clone());
                    inner2.sessions.lock().insert(peer.device_id.clone(), handle);
                    if let Some(l) = inner2.peer_listener.lock().clone() {
                        l.on_peer_updated(PeerSnapshot {
                            id: peer.device_id.clone(),
                            display_name: peer.device_name.clone(),
                            address: peer_addr.ip().to_string(),
                            port: peer_addr.port() as u32,
                            rtt_ms: None,
                            verified: true,
                            fingerprint: Some(fingerprint),
                        });
                    }
                }
                Err(e) => log::warn!("responder handshake from {peer_addr} failed: {e}"),
            }
        });
    }
}
