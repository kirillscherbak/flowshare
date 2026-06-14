# FlowShare

Local-network P2P file, text and clipboard sharing — fully end-to-end encrypted, no
cloud, no telemetry. The app speaks the FlowShare v1.1 protocol over native TCP, with
mDNS-based zero-config discovery and an X25519 + ChaCha20-Poly1305 secure session.

> **Status:** the protocol stack and Tauri shell are feature-complete. Mobile builds
> are scaffolded but not yet shipped; bundle icons are placeholders pending a real
> asset pass.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                          flowshare/ (workspace)                  │
│                                                                  │
│  core/   ── Rust library: protocol + crypto + transport          │
│            • protobuf (prost) wire framing                       │
│            • X25519 → HKDF → ChaCha20-Poly1305 AEAD              │
│            • SessionTx / SessionRx, ChunkWindow flow control     │
│            • mdns-sd discovery (no protoc needed; pure-Rust      │
│              protox compiler)                                    │
│                                                                  │
│  tauri/  ── Tauri v2 desktop binary                              │
│            • per-peer driver task drains commands + events       │
│            • Tauri commands: connect / send / accept / settings  │
│            • emits typed events to the React UI                  │
│                                                                  │
│  ui/     ── Vite + React 18 + Tailwind 3 + zustand + zod         │
│            • Zod-validated invoke wrappers                       │
│            • DeviceList, TransferProgress, FingerprintModal,     │
│              SettingsModal, SendActions, Inbox, Toasts           │
└──────────────────────────────────────────────────────────────────┘
```

### Wire flow

```
peer A                                                       peer B
 │  Hello (plain)            ─────────────────────────────►   │
 │  HelloAck (plain)         ◄─────────────────────────────   │
 │     ↑ X25519 + HKDF complete; both sides flip to AEAD      │
 │  AuthOk (sealed)          ─────────────────────────────►   │
 │  AuthOk (sealed)          ◄─────────────────────────────   │
 │     ↑ session ready; fingerprint shown to user             │
 │  TransferOffer / Accept / Chunk / ChunkAck / NACK / …      │
```

The session machine is generic over `AsyncRead + AsyncWrite`, so the same code
runs over the in-memory duplex used in tests today and a future WebRTC
DataChannel transport tomorrow.

---

## Prerequisites

| Tool      | Version | Notes                                                       |
| --------- | ------- | ----------------------------------------------------------- |
| Rust      | ≥ 1.82  | `rust-toolchain.toml` is not pinned; install via `rustup`.  |
| Node.js   | ≥ 18    | Required by Vite 5; we tested with 20.6.                    |
| npm       | ≥ 9     | (Bundled with Node.)                                        |

The Tauri 2 toolchain handles platform-specific WebView bindings automatically:

- **macOS** — uses the system WebKit; no extra installs needed.
- **Linux** — install `libwebkit2gtk-4.1-dev`, `librsvg2-dev`, `libayatana-appindicator3-dev`.
- **Windows** — install the [Microsoft WebView2 Evergreen Runtime](https://developer.microsoft.com/microsoft-edge/webview2/).

---

## Quick start

```bash
git clone https://github.com/flowshare/flowshare.git
cd flowshare

# 1. JS deps
cd ui && npm ci && cd ..

# 2a. Dev mode with live UI reload (recommended while hacking the UI):
cargo install tauri-cli --version '^2'   # one-time
cd tauri && cargo tauri dev
# (`beforeDevCommand` runs from the repo root; requires Node ≥ 18 / npm ≥ 9)

# 2b. Or run the Rust binary directly (serves the prebuilt UI from ui/dist):
cd ui && npm install && npm run build && cd ..
cargo run -p flowshare-app
```

On first launch FlowShare generates a persistent UUID (`config.json` under your OS
config dir) and starts advertising over mDNS. Open the app on a second machine on
the same network — it shows up under **Nearby devices** within a few seconds.

### Production build

```bash
# Build the Tauri bundle (DMG on macOS, AppImage/.deb on Linux, MSI on Windows).
# Run from the `tauri` crate so beforeBuildCommand resolves correctly.
cargo install tauri-cli --version '^2'        # one-time
cd tauri && cargo tauri build
```

For a real release you also want to replace `tauri/icons/icon.png` with a proper
asset and run `cargo tauri icon path/to/source.png` to generate the per-platform
sets that go in `tauri.conf.json#bundle.icon`.

---

## Tests

```bash
cargo test -p flowshare-core            # 30 unit + 5 e2e (handshake, transfer, NACK, close)
cargo clippy --workspace --all-targets -- -D warnings
cd ui && npm run typecheck && npm run build
```

The end-to-end suite drives a real loopback TCP session and exercises the full
sliding-window pipeline including a NACK-triggered resume.

---

## Project layout

```
flowshare/
├── core/                     pure-Rust library (no Tauri deps)
│   ├── build.rs              compiles flowshare.proto via `protox`
│   └── src/
│       ├── crypto/           X25519 + HKDF + ChaCha20-Poly1305
│       ├── protocol/         framing.rs, messages.rs (.proto)
│       ├── transport/        tokio TCP listener + dialer
│       ├── discovery/        mdns-sd bridge → tokio mpsc
│       └── session/          state machine + ChunkWindow
│
├── tauri/                    Tauri v2 binary
│   ├── tauri.conf.json
│   ├── capabilities/         IPC permission policy
│   └── src/
│       ├── lib.rs            Tauri builder + plugins
│       ├── main.rs           thin shim (mobile-friendly layout)
│       ├── config.rs         persistent device identity
│       ├── state.rs          AppState + SessionHandle + commands enum
│       ├── session.rs        per-peer driver task
│       └── commands.rs       16 #[tauri::command] handlers
│
├── ui/                       React 18 + TS + Tailwind front-end
│   ├── package.json
│   ├── vite.config.ts
│   └── src/
│       ├── App.tsx
│       ├── lib/{api,types}.ts     zod-validated invoke wrappers
│       ├── store/transferStore.ts zustand store
│       └── components/            Header, DeviceList, TransferProgress, …
│
├── deny.toml                 cargo-deny policy
├── .github/workflows/ci.yml  fmt + clippy + tests + UI build
└── Cargo.toml                workspace manifest
```

---

## Security model in one paragraph

Every connection runs an X25519 ephemeral key exchange, derives independent send
and receive AEAD keys via HKDF-SHA256, and uses a fresh per-direction nonce
counter so out-of-order frames are rejected. The session shows a 12-character
human-readable fingerprint computed from `SHA-256(session_key)[0..3]` so users
can trivially verify the channel out-of-band; mismatched fingerprints mean a MITM
and the peer should be disconnected.

The wire format includes an explicit `protocol_version` and a 16 MiB hard frame
size; the AEAD direction byte makes nonce reuse across roles impossible by
construction.

---

## License

Apache 2.0. See [`LICENSE`](LICENSE).
