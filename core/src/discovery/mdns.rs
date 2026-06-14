//! mDNS-based peer discovery.
//!
//! * **Advertise** — register `_flowshare._tcp.local.` with TXT records
//!   describing the device (id, name, platform, protocol version,
//!   capabilities). Local addresses are auto-detected and kept in sync with
//!   network changes via `ServiceInfo::enable_addr_auto`.
//! * **Browse** — yield [`DiscoveryEvent`]s through a `tokio::sync::mpsc`
//!   channel. The underlying `mdns-sd` receiver is a `flume::Receiver`,
//!   which we bridge to the async world via a dedicated OS thread (safe to
//!   call from JNI / outside a Tokio runtime).

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::PROTOCOL_VERSION;

/// DNS-SD service type used for FlowShare peers on the local network.
pub const FLOWSHARE_SERVICE_TYPE: &str = "_flowshare._tcp.local.";

/// TXT keys.
const TXT_DEVICE_ID: &str = "id";
const TXT_DEVICE_NAME: &str = "name";
const TXT_PLATFORM: &str = "plat";
const TXT_PROTO: &str = "proto";
const TXT_CAPS: &str = "caps";

#[derive(Debug, Error)]
pub enum DiscoveryError {
    #[error("mdns: {0}")]
    Mdns(#[from] mdns_sd::Error),

    #[error("device id is empty")]
    EmptyDeviceId,

    #[error("daemon channel closed")]
    Closed,
}

/// Information published / discovered over mDNS.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscoveredDevice {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub protocol_version: String,
    pub capabilities: u32,
    /// First reachable address advertised by the peer (IPv4 preferred).
    pub address: SocketAddr,
}

/// Events surfaced by [`Discovery::events`].
#[derive(Debug, Clone)]
pub enum DiscoveryEvent {
    Found(DiscoveredDevice),
    Lost { device_id: String },
}

/// Active mDNS handle. Keep alive while you want the device to be
/// discoverable; calling [`Self::shutdown`] (or letting it drop) stops both
/// advertisement and browsing cleanly.
pub struct Discovery {
    daemon: ServiceDaemon,
    instance_name: String,
}

impl std::fmt::Debug for Discovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Discovery")
            .field("instance_name", &self.instance_name)
            .finish_non_exhaustive()
    }
}

impl Discovery {
    /// Start a discovery daemon and immediately register this device. The
    /// `port` is the TCP port the session layer listens on (used by peers
    /// to dial back).
    pub fn start(
        device_id: &str,
        device_name: &str,
        platform: &str,
        capabilities: u32,
        port: u16,
    ) -> Result<Self, DiscoveryError> {
        if device_id.is_empty() {
            return Err(DiscoveryError::EmptyDeviceId);
        }

        let daemon = ServiceDaemon::new()?;

        // Instance name is what shows up in "DNS-SD browse" output.
        let instance_name = format!("{device_name}-{}", &device_id[..8.min(device_id.len())]);
        let host_name = format!("{}.local.", sanitize_host(&instance_name));

        let mut props: HashMap<String, String> = HashMap::with_capacity(5);
        props.insert(TXT_DEVICE_ID.into(), device_id.into());
        props.insert(TXT_DEVICE_NAME.into(), device_name.into());
        props.insert(TXT_PLATFORM.into(), platform.into());
        props.insert(TXT_PROTO.into(), PROTOCOL_VERSION.into());
        props.insert(TXT_CAPS.into(), capabilities.to_string());

        let info = ServiceInfo::new(
            FLOWSHARE_SERVICE_TYPE,
            &instance_name,
            &host_name,
            "", // ip — populated by enable_addr_auto
            port,
            props,
        )?
        .enable_addr_auto();

        daemon.register(info)?;
        info!(
            instance = %instance_name,
            port,
            "flowshare service registered via mDNS"
        );

        Ok(Self {
            daemon,
            instance_name,
        })
    }

    /// Begin browsing for peers. Returns a tokio mpsc receiver that yields
    /// [`DiscoveryEvent`]s. Drop the receiver to stop the bridge thread
    /// (the underlying mdns-sd browse continues in the daemon).
    pub fn events(&self) -> Result<mpsc::Receiver<DiscoveryEvent>, DiscoveryError> {
        // Use the unbounded sync receiver from mdns-sd / flume and bridge to a
        // bounded tokio channel so back-pressure is well-defined.
        let raw = self.daemon.browse(FLOWSHARE_SERVICE_TYPE)?;
        let (tx, rx) = mpsc::channel::<DiscoveryEvent>(64);

        let our_instance = Arc::new(self.instance_name.clone());

        std::thread::spawn(move || {
            // Track which device IDs are currently visible so we can emit
            // `Lost` exactly once when their fullname disappears.
            let mut fullname_to_id: HashMap<String, String> = HashMap::new();
            // Suppress duplicate `Found` events for the same (id, address).
            let mut seen: HashSet<(String, SocketAddr)> = HashSet::new();

            while let Ok(event) = raw.recv() {
                match event {
                    ServiceEvent::ServiceResolved(info) => {
                        // Filter out our own registration so the local peer
                        // doesn't show up in its own browse list.
                        if info.get_fullname().contains(our_instance.as_str()) {
                            continue;
                        }

                        let Some(device) = parse_service(&info) else {
                            warn!(
                                fullname = %info.get_fullname(),
                                "skipped peer with malformed TXT records"
                            );
                            continue;
                        };

                        if !seen.insert((device.device_id.clone(), device.address)) {
                            continue;
                        }
                        fullname_to_id
                            .insert(info.get_fullname().to_string(), device.device_id.clone());

                        debug!(?device, "peer found");
                        if tx.blocking_send(DiscoveryEvent::Found(device)).is_err() {
                            break;
                        }
                    }
                    ServiceEvent::ServiceRemoved(_, fullname) => {
                        if let Some(device_id) = fullname_to_id.remove(&fullname) {
                            seen.retain(|(id, _)| id != &device_id);
                            debug!(%device_id, "peer lost");
                            if tx
                                .blocking_send(DiscoveryEvent::Lost { device_id })
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    _ => {}
                }
            }
        });

        Ok(rx)
    }

    /// Stop advertising and close the daemon. Equivalent to dropping `self`,
    /// but lets callers observe the result.
    pub fn shutdown(self) -> Result<(), DiscoveryError> {
        // shutdown() returns a Receiver of DaemonStatus; we don't wait for
        // confirmation here — callers usually don't care during process exit.
        let _ = self.daemon.shutdown()?;
        Ok(())
    }
}

impl Drop for Discovery {
    fn drop(&mut self) {
        // Best-effort cleanup; ignore errors during teardown.
        let _ = self.daemon.shutdown();
    }
}

fn parse_service(info: &ServiceInfo) -> Option<DiscoveredDevice> {
    let props = info.get_properties();
    let device_id = props.get_property_val_str(TXT_DEVICE_ID)?.to_string();
    let device_name = props
        .get_property_val_str(TXT_DEVICE_NAME)
        .unwrap_or("unknown")
        .to_string();
    let platform = props
        .get_property_val_str(TXT_PLATFORM)
        .unwrap_or("unknown")
        .to_string();
    let protocol_version = props
        .get_property_val_str(TXT_PROTO)
        .unwrap_or("unknown")
        .to_string();
    let capabilities = props
        .get_property_val_str(TXT_CAPS)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0u32);

    // Pick the first IPv4 address; fall back to first IPv6 if none.
    let port = info.get_port();
    let v4 = info.get_addresses_v4().into_iter().next();
    let address: SocketAddr = if let Some(ip) = v4 {
        SocketAddr::new(std::net::IpAddr::V4(*ip), port)
    } else {
        let any = info.get_addresses().iter().next()?;
        SocketAddr::new(*any, port)
    };

    Some(DiscoveredDevice {
        device_id,
        device_name,
        platform,
        protocol_version,
        capabilities,
        address,
    })
}

/// mDNS hostnames must be DNS-safe; replace anything that isn't
/// [A-Za-z0-9-] with '-'.
fn sanitize_host(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_replaces_unsafe_chars() {
        assert_eq!(sanitize_host("My MacBook Pro!"), "My-MacBook-Pro-");
        assert_eq!(sanitize_host("device-1"), "device-1");
        assert_eq!(sanitize_host("ünicode"), "-nicode");
    }

    #[test]
    fn empty_device_id_is_rejected() {
        let err = Discovery::start("", "n", "linux", 0, 0).unwrap_err();
        assert!(matches!(err, DiscoveryError::EmptyDeviceId));
    }

    /// Live multicast on the loopback interface is unreliable across CI
    /// runners, so we only assert that the daemon starts and stops cleanly.
    /// Real cross-host discovery is exercised manually.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn discovery_starts_and_stops() {
        let Ok(d) = Discovery::start("test-device-1234567890", "Test Device", "test", 0, 12345)
        else {
            // Some sandboxed CI environments have no multicast socket; skip.
            return;
        };
        // Just ensure events() returns Ok and doesn't panic.
        let _rx = d.events().expect("events");
        d.shutdown().expect("shutdown");
    }
}
