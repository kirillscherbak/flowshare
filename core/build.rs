//! Compiles the FlowShare protobuf schema into Rust types.
//!
//! Uses `protox` (pure-Rust) to parse the `.proto` file into a
//! `FileDescriptorSet`, then hands it to `prost-build` for codegen. No
//! external `protoc` binary is required, so the project builds out of the
//! box on every supported platform.
//!
//! Generated code lands in `$OUT_DIR/flowshare.v1.rs` and is included from
//! `src/protocol/messages.rs`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto = "src/protocol/proto/flowshare.proto";
    println!("cargo:rerun-if-changed={proto}");
    println!("cargo:rerun-if-changed=build.rs");

    let file_descriptors = protox::compile([proto], ["src/protocol/proto"])?;

    let mut config = prost_build::Config::new();
    config.bytes(["."]); // map all `bytes` fields to `bytes::Bytes` for zero-copy
    config.compile_fds(file_descriptors)?;

    Ok(())
}
