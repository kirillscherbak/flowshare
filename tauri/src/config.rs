//! Persistent app configuration.
//!
//! Stores the FlowShare device identity (UUID + display name + listen port)
//! in the OS-appropriate config dir (`dirs::config_dir()`), plus the
//! downloads directory used for inbound transfers. The file is generated on
//! first launch and never overwritten unless explicitly invalidated.

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

const APP_DIR_NAME: &str = "flowshare";
const CONFIG_FILE_NAME: &str = "config.json";

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("could not locate the OS config directory")]
    NoConfigDir,

    #[error("could not locate the OS download directory")]
    NoDownloadDir,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    /// TCP port to publish via mDNS. `0` means "let the OS pick on bind".
    pub listen_port: u16,
    /// Where inbound files are written.
    pub downloads_dir: PathBuf,
}

impl AppConfig {
    pub fn config_path() -> Result<PathBuf, ConfigError> {
        let base = dirs::config_dir().ok_or(ConfigError::NoConfigDir)?;
        Ok(base.join(APP_DIR_NAME).join(CONFIG_FILE_NAME))
    }

    /// Load config from disk, creating a fresh one with a random device_id
    /// if no file exists yet.
    pub fn load_or_create() -> Result<Self, ConfigError> {
        let path = Self::config_path()?;
        if path.exists() {
            let bytes = fs::read(&path)?;
            let cfg: Self = serde_json::from_slice(&bytes)?;
            tracing::info!(
                config = %path.display(),
                device_id = %cfg.device_id,
                "loaded existing config"
            );
            return Ok(cfg);
        }
        let cfg = Self::fresh()?;
        cfg.save_to(&path)?;
        tracing::info!(
            config = %path.display(),
            device_id = %cfg.device_id,
            "wrote fresh config"
        );
        Ok(cfg)
    }

    fn fresh() -> Result<Self, ConfigError> {
        let device_id = Uuid::new_v4().to_string();
        let host = hostname().unwrap_or_else(|| "FlowShare".into());
        let downloads = dirs::download_dir()
            .ok_or(ConfigError::NoDownloadDir)?
            .join("FlowShare");
        Ok(Self {
            device_id,
            device_name: host,
            platform: detect_platform().into(),
            listen_port: 0,
            downloads_dir: downloads,
        })
    }

    /// Persist current settings to the OS config dir. Wired to the
    /// `update_settings` Tauri command.
    pub fn save(&self) -> Result<(), ConfigError> {
        let path = Self::config_path()?;
        self.save_to(&path)
    }

    fn save_to(&self, path: &Path) -> Result<(), ConfigError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::create_dir_all(&self.downloads_dir)?;
        let bytes = serde_json::to_vec_pretty(self)?;
        fs::write(path, bytes)?;
        Ok(())
    }
}

fn hostname() -> Option<String> {
    // `hostname` crate is overkill — read from env / sysinfo at the OS level.
    if let Ok(s) = std::env::var("HOSTNAME") {
        if !s.is_empty() {
            return Some(s);
        }
    }
    if let Ok(s) = std::env::var("COMPUTERNAME") {
        if !s.is_empty() {
            return Some(s);
        }
    }
    None
}

const fn detect_platform() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos"
    } else if cfg!(target_os = "linux") {
        "linux"
    } else if cfg!(target_os = "windows") {
        "windows"
    } else if cfg!(target_os = "ios") {
        "ios"
    } else if cfg!(target_os = "android") {
        "android"
    } else {
        "unknown"
    }
}
