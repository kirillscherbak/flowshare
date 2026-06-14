fn main() {
    let dist_index = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../ui/dist/index.html");
    if !dist_index.exists() {
        println!(
            "cargo:warning=ui/dist is missing — build the frontend with `npm --prefix ui run build` or use `cd tauri && cargo tauri dev`"
        );
    }
    tauri_build::build();
}
