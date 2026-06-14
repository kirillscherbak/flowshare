// Prevents an extra console window from showing up on Windows release builds.
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    flowshare_app_lib::run();
}
