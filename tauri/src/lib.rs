//! FlowShare desktop app — Tauri v2 entry.

#![deny(rust_2018_idioms)]

use std::sync::Arc;

use tauri::Manager;

mod commands;
mod config;
mod session;
mod state;

use crate::commands::{
    accept_transfer, cancel_transfer, connect_to, disconnect, get_self_info, list_devices,
    list_pending_offers, list_sessions, pause_transfer, reject_transfer, resume_transfer,
    send_clipboard, send_file, send_text, start_discovery, stop_discovery, update_settings,
};
use crate::config::AppConfig;
use crate::state::AppState;

/// Run the Tauri desktop app. Called from `main.rs` on desktop and from the
/// generated mobile entry point on iOS/Android.
#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let _ = init_tracing();

    let config = AppConfig::load_or_create().unwrap_or_else(|e| {
        // Falling back to a memory-only config keeps the UI usable even when
        // the OS config dir is unavailable (e.g. sandbox without
        // $XDG_CONFIG_HOME). The user just won't have a persistent device id.
        eprintln!("flowshare: failed to load/create config: {e}; using ephemeral defaults");
        let downloads = dirs::download_dir()
            .unwrap_or_else(std::env::temp_dir)
            .join("FlowShare");
        AppConfig {
            device_id: uuid::Uuid::new_v4().to_string(),
            device_name: "FlowShare".into(),
            platform: detect_platform().into(),
            listen_port: 0,
            downloads_dir: downloads,
        }
    });

    let app_state = Arc::new(AppState::new(config));

    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_fs::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .plugin(tauri_plugin_shell::init())
        .manage(app_state)
        .setup(|app| {
            // Auto-start discovery so the device immediately becomes visible.
            // Errors are logged but not fatal — the user can manually retry
            // from the UI via `start_discovery`.
            let handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                if let Err(e) = autostart_discovery(handle).await {
                    eprintln!("flowshare: autostart discovery failed: {e}");
                }
            });
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            get_self_info,
            list_devices,
            list_sessions,
            list_pending_offers,
            start_discovery,
            stop_discovery,
            connect_to,
            disconnect,
            send_text,
            send_clipboard,
            send_file,
            accept_transfer,
            reject_transfer,
            pause_transfer,
            resume_transfer,
            cancel_transfer,
            update_settings,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}

async fn autostart_discovery(app: tauri::AppHandle) -> Result<(), String> {
    let state = app
        .try_state::<Arc<AppState>>()
        .ok_or_else(|| "AppState not managed".to_string())?;
    crate::commands::start_discovery(state, app.clone())
        .await
        .map(|_port| ())
}

fn init_tracing() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use tracing_subscriber::{fmt, EnvFilter};
    fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,flowshare_core=info,flowshare_app=info")),
        )
        .with_target(false)
        .try_init()?;
    Ok(())
}

const fn detect_platform() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos"
    } else if cfg!(target_os = "linux") {
        "linux"
    } else if cfg!(target_os = "windows") {
        "windows"
    } else {
        "unknown"
    }
}
