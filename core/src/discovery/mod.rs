//! Local-network device discovery.
//!
//! Uses multicast DNS (RFC 6762) via the pure-Rust `mdns-sd` crate. No
//! external mDNS responder (Avahi / Bonjour) is required.

pub mod mdns;

pub use mdns::{
    DiscoveredDevice, Discovery, DiscoveryError, DiscoveryEvent, FLOWSHARE_SERVICE_TYPE,
};
