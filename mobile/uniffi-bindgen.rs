// Standalone uniffi-bindgen CLI for the FlowShare mobile FFI crate.
//
// Built as `flowshare-mobile`'s `uniffi-bindgen` binary (see Cargo.toml).
// Gradle invokes it to (re)generate Kotlin bindings from
// `src/flowshare_core.udl`.

fn main() {
    uniffi::uniffi_bindgen_main()
}
