//! FlowShare v1.1 handshake and AEAD layer.
//!
//! Protocol summary (spec §2–§4):
//!
//! ```text
//!   Initiator                                         Responder
//!   ─────────                                         ─────────
//!   x_i  ← X25519 keygen                              x_r ← X25519 keygen
//!   sid  ← rand(16)                                   ─
//!   ───────── Hello{sid, X_i, ...} ──────────────►    ─
//!                                                     ◄─ HelloAck{X_r, ...}
//!   shared = ECDH(x_i, X_r)                          shared = ECDH(x_r, X_i)
//!
//!   ┌── HKDF-SHA256(salt = sid, info = "fs:v1") ──┐
//!   │  K_i→r  (32 B) │  K_r→i  (32 B) │  K_sess  │
//!   └─────────────────────────────────────────────┘
//!
//!   nonce = direction_id (8 B) ‖ counter_be (4 B)   // 12-byte ChaCha20 nonce
//!   counter strictly increments; overflow ⇒ kill the session.
//!
//!   fingerprint = SHA256(K_sess)[0..3] → "XX:XX:XX" (shown to user).
//! ```
//!
//! Key material is stored only in RAM and zeroized on drop via `zeroize`. The
//! ephemeral X25519 secret is consumed by `finalize` and never copied.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use hkdf::Hkdf;
use rand::rngs::OsRng;
use rand::RngCore;
use sha2::{Digest, Sha256};
use thiserror::Error;
use x25519_dalek::{EphemeralSecret, PublicKey};
use zeroize::{Zeroize, ZeroizeOnDrop};

// ---------------------------------------------------------------------------
//  Constants
// ---------------------------------------------------------------------------

/// Length of the random session identifier (HKDF salt).
pub const SESSION_ID_LEN: usize = 16;

/// Length of an X25519 public key.
pub const PUBKEY_LEN: usize = 32;

/// Length of a derived AEAD key.
pub const KEY_LEN: usize = 32;

/// Length of the constant 8-byte direction prefix in the ChaCha20 nonce.
pub const DIRECTION_ID_LEN: usize = 8;

/// Length of the per-direction monotonic counter (big-endian u32).
pub const COUNTER_LEN: usize = 4;

/// Total ChaCha20-Poly1305 nonce length (12 bytes).
pub const NONCE_LEN: usize = DIRECTION_ID_LEN + COUNTER_LEN;

/// Length of a Poly1305 authentication tag.
pub const TAG_LEN: usize = 16;

/// HKDF info string — pinned to the protocol version.
pub const HKDF_INFO: &[u8] = b"fs:v1";

/// 8-byte direction prefix used by the initiator → responder stream.
pub const DIRECTION_INITIATOR: [u8; DIRECTION_ID_LEN] = *b"fs:i->r ";

/// 8-byte direction prefix used by the responder → initiator stream.
pub const DIRECTION_RESPONDER: [u8; DIRECTION_ID_LEN] = *b"fs:r->i ";

// ---------------------------------------------------------------------------
//  Errors
// ---------------------------------------------------------------------------

#[derive(Debug, Error)]
pub enum CryptoError {
    #[error("invalid public key length: expected {PUBKEY_LEN}, got {0}")]
    InvalidPubkeyLen(usize),

    #[error("invalid session id length: expected {SESSION_ID_LEN}, got {0}")]
    InvalidSessionIdLen(usize),

    #[error("HKDF expansion failed")]
    HkdfExpand,

    #[error("AEAD encryption failed")]
    Encrypt,

    #[error("AEAD decryption / tag verification failed")]
    Decrypt,

    /// Sentinel that callers MUST translate into a session shutdown
    /// (`CloseCode::CLOSE_NONCE_OVERFLOW`). The counter is a 32-bit BE field;
    /// reusing a (key, nonce) pair would catastrophically break ChaCha20.
    #[error("nonce counter overflow — session must terminate")]
    CounterOverflow,
}

// ---------------------------------------------------------------------------
//  Fingerprint
// ---------------------------------------------------------------------------

/// Three-byte truncation of `SHA256(session_key)`, displayed to the user as
/// `XX:XX:XX` so that both peers can verbally confirm they share the same
/// channel before any data leaves the device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fingerprint(pub [u8; 3]);

impl Fingerprint {
    pub fn from_session_key(session_key: &[u8; KEY_LEN]) -> Self {
        let h = Sha256::digest(session_key);
        Self([h[0], h[1], h[2]])
    }
}

impl std::fmt::Display for Fingerprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:02X}:{:02X}:{:02X}", self.0[0], self.0[1], self.0[2])
    }
}

// ---------------------------------------------------------------------------
//  SessionKeys
// ---------------------------------------------------------------------------

/// All key material derived from one handshake, scoped to a single session.
/// Implements `ZeroizeOnDrop`, so dropping it wipes the keys from memory.
#[derive(ZeroizeOnDrop)]
pub struct SessionKeys {
    /// Outgoing-direction AEAD key (this peer encrypts with it).
    pub tx_key: [u8; KEY_LEN],
    /// Incoming-direction AEAD key (this peer decrypts with it).
    pub rx_key: [u8; KEY_LEN],
    /// Constant nonce prefix used when sending.
    #[zeroize(skip)]
    pub tx_dir: [u8; DIRECTION_ID_LEN],
    /// Constant nonce prefix used when receiving.
    #[zeroize(skip)]
    pub rx_dir: [u8; DIRECTION_ID_LEN],
    /// Independent key used **only** for fingerprint derivation; never put on
    /// the wire and never used as an AEAD key.
    pub session_key: [u8; KEY_LEN],
}

impl std::fmt::Debug for SessionKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionKeys")
            .field("tx_key", &"<redacted>")
            .field("rx_key", &"<redacted>")
            .field("tx_dir", &self.tx_dir)
            .field("rx_dir", &self.rx_dir)
            .field("fingerprint", &self.fingerprint())
            .finish()
    }
}

impl SessionKeys {
    pub fn fingerprint(&self) -> Fingerprint {
        Fingerprint::from_session_key(&self.session_key)
    }

    /// Build the two AEAD direction wrappers. Consumes `self` so that the keys
    /// only ever live inside the wrappers afterwards.
    pub fn into_aead_pair(self) -> (AeadDirection, AeadDirection) {
        let tx = AeadDirection::new(&self.tx_key, self.tx_dir);
        let rx = AeadDirection::new(&self.rx_key, self.rx_dir);
        // `self` is dropped here → ZeroizeOnDrop wipes the raw key bytes.
        (tx, rx)
    }
}

// ---------------------------------------------------------------------------
//  Initiator / Responder
// ---------------------------------------------------------------------------

/// Initiator side of the handshake. Owns its X25519 ephemeral secret and the
/// random `session_id` that doubles as the HKDF salt.
pub struct Initiator {
    secret: EphemeralSecret,
    pub public: PublicKey,
    pub session_id: [u8; SESSION_ID_LEN],
}

impl std::fmt::Debug for Initiator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Initiator")
            .field("public", &hex_short(self.public.as_bytes()))
            .field("session_id", &hex_short(&self.session_id))
            .finish()
    }
}

impl Default for Initiator {
    fn default() -> Self {
        Self::new()
    }
}

impl Initiator {
    pub fn new() -> Self {
        let mut session_id = [0u8; SESSION_ID_LEN];
        OsRng.fill_bytes(&mut session_id);
        let secret = EphemeralSecret::random_from_rng(OsRng);
        let public = PublicKey::from(&secret);
        Self {
            secret,
            public,
            session_id,
        }
    }

    /// Consume the initiator state and derive [`SessionKeys`] from the peer's
    /// ephemeral public key (received in `HelloAck`).
    pub fn finalize(self, peer_pub: &[u8]) -> Result<SessionKeys, CryptoError> {
        if peer_pub.len() != PUBKEY_LEN {
            return Err(CryptoError::InvalidPubkeyLen(peer_pub.len()));
        }
        let mut peer_arr = [0u8; PUBKEY_LEN];
        peer_arr.copy_from_slice(peer_pub);
        let peer = PublicKey::from(peer_arr);
        let shared = self.secret.diffie_hellman(&peer);
        derive_keys(shared.as_bytes(), &self.session_id, true)
    }
}

/// Responder side of the handshake. Owns its X25519 ephemeral secret. The
/// `session_id` is taken from the peer's `Hello`.
pub struct Responder {
    secret: EphemeralSecret,
    pub public: PublicKey,
}

impl std::fmt::Debug for Responder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Responder")
            .field("public", &hex_short(self.public.as_bytes()))
            .finish()
    }
}

impl Default for Responder {
    fn default() -> Self {
        Self::new()
    }
}

impl Responder {
    pub fn new() -> Self {
        let secret = EphemeralSecret::random_from_rng(OsRng);
        let public = PublicKey::from(&secret);
        Self { secret, public }
    }

    pub fn finalize(self, peer_pub: &[u8], session_id: &[u8]) -> Result<SessionKeys, CryptoError> {
        if peer_pub.len() != PUBKEY_LEN {
            return Err(CryptoError::InvalidPubkeyLen(peer_pub.len()));
        }
        if session_id.len() != SESSION_ID_LEN {
            return Err(CryptoError::InvalidSessionIdLen(session_id.len()));
        }
        let mut peer_arr = [0u8; PUBKEY_LEN];
        peer_arr.copy_from_slice(peer_pub);
        let peer = PublicKey::from(peer_arr);
        let shared = self.secret.diffie_hellman(&peer);
        let mut sid = [0u8; SESSION_ID_LEN];
        sid.copy_from_slice(session_id);
        let keys = derive_keys(shared.as_bytes(), &sid, false);
        sid.zeroize();
        keys
    }
}

// ---------------------------------------------------------------------------
//  HKDF schedule
// ---------------------------------------------------------------------------

fn derive_keys(
    shared: &[u8],
    session_id: &[u8; SESSION_ID_LEN],
    is_initiator: bool,
) -> Result<SessionKeys, CryptoError> {
    // 96 bytes of output:  [K_i->r | K_r->i | K_sess]
    let hk = Hkdf::<Sha256>::new(Some(session_id), shared);
    let mut okm = [0u8; KEY_LEN * 3];
    hk.expand(HKDF_INFO, &mut okm)
        .map_err(|_| CryptoError::HkdfExpand)?;

    let mut k_ir = [0u8; KEY_LEN];
    let mut k_ri = [0u8; KEY_LEN];
    let mut k_sess = [0u8; KEY_LEN];
    k_ir.copy_from_slice(&okm[0..KEY_LEN]);
    k_ri.copy_from_slice(&okm[KEY_LEN..KEY_LEN * 2]);
    k_sess.copy_from_slice(&okm[KEY_LEN * 2..KEY_LEN * 3]);
    okm.zeroize();

    let (tx_key, rx_key, tx_dir, rx_dir) = if is_initiator {
        (k_ir, k_ri, DIRECTION_INITIATOR, DIRECTION_RESPONDER)
    } else {
        (k_ri, k_ir, DIRECTION_RESPONDER, DIRECTION_INITIATOR)
    };

    Ok(SessionKeys {
        tx_key,
        rx_key,
        tx_dir,
        rx_dir,
        session_key: k_sess,
    })
}

// ---------------------------------------------------------------------------
//  AEAD direction wrapper
// ---------------------------------------------------------------------------

/// Encrypts/decrypts frames in **one** direction with strictly monotonic
/// counter-based nonces.
///
/// Each instance owns a single ChaCha20-Poly1305 cipher and the constant
/// 8-byte nonce prefix for its direction. The 4-byte counter starts at zero
/// and increments by 1 per call; reaching `u32::MAX` returns
/// [`CryptoError::CounterOverflow`] which the caller MUST treat as fatal.
pub struct AeadDirection {
    cipher: ChaCha20Poly1305,
    direction: [u8; DIRECTION_ID_LEN],
    counter: u32,
}

impl std::fmt::Debug for AeadDirection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AeadDirection")
            .field("direction", &self.direction)
            .field("counter", &self.counter)
            .finish_non_exhaustive()
    }
}

impl AeadDirection {
    pub fn new(key: &[u8; KEY_LEN], direction: [u8; DIRECTION_ID_LEN]) -> Self {
        let cipher = ChaCha20Poly1305::new(Key::from_slice(key));
        Self {
            cipher,
            direction,
            counter: 0,
        }
    }

    /// Current counter value (i.e. counter that will be used for the *next*
    /// `seal` / `open` call).
    pub fn counter(&self) -> u32 {
        self.counter
    }

    fn next_nonce(&mut self) -> Result<Nonce, CryptoError> {
        if self.counter == u32::MAX {
            return Err(CryptoError::CounterOverflow);
        }
        let mut nonce = [0u8; NONCE_LEN];
        nonce[..DIRECTION_ID_LEN].copy_from_slice(&self.direction);
        nonce[DIRECTION_ID_LEN..].copy_from_slice(&self.counter.to_be_bytes());
        self.counter = self
            .counter
            .checked_add(1)
            .ok_or(CryptoError::CounterOverflow)?;
        Ok(*Nonce::from_slice(&nonce))
    }

    /// Authenticated encryption with optional additional data.
    pub fn seal(&mut self, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let nonce = self.next_nonce()?;
        self.cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|_| CryptoError::Encrypt)
    }

    /// Authenticated decryption with optional additional data.
    pub fn open(&mut self, aad: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let nonce = self.next_nonce()?;
        self.cipher
            .decrypt(
                &nonce,
                Payload {
                    msg: ciphertext,
                    aad,
                },
            )
            .map_err(|_| CryptoError::Decrypt)
    }
}

// ---------------------------------------------------------------------------
//  Helpers
// ---------------------------------------------------------------------------

fn hex_short(bytes: &[u8]) -> String {
    const N: usize = 4;
    let prefix: String = bytes.iter().take(N).map(|b| format!("{b:02x}")).collect();
    if bytes.len() > N {
        format!("{prefix}…({} bytes)", bytes.len())
    } else {
        prefix
    }
}

// ---------------------------------------------------------------------------
//  Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Drive a full handshake between two in-memory peers and return their
    /// derived key bundles.
    fn make_pair() -> (SessionKeys, SessionKeys) {
        let initiator = Initiator::new();
        let i_pub = *initiator.public.as_bytes();
        let session_id = initiator.session_id;

        let responder = Responder::new();
        let r_pub = *responder.public.as_bytes();

        let init_keys = initiator.finalize(&r_pub).expect("initiator finalize");
        let resp_keys = responder
            .finalize(&i_pub, &session_id)
            .expect("responder finalize");
        (init_keys, resp_keys)
    }

    #[test]
    fn handshake_derives_mirrored_keys() {
        let (i, r) = make_pair();

        // Initiator's tx == Responder's rx, and vice versa.
        assert_eq!(i.tx_key, r.rx_key, "i.tx == r.rx");
        assert_eq!(i.rx_key, r.tx_key, "i.rx == r.tx");

        // Direction prefixes are mirrored.
        assert_eq!(i.tx_dir, DIRECTION_INITIATOR);
        assert_eq!(i.rx_dir, DIRECTION_RESPONDER);
        assert_eq!(r.tx_dir, DIRECTION_RESPONDER);
        assert_eq!(r.rx_dir, DIRECTION_INITIATOR);

        // The independent fingerprint key is shared.
        assert_eq!(i.session_key, r.session_key);
    }

    #[test]
    fn fingerprints_match_and_format_correctly() {
        let (i, r) = make_pair();
        let fp_i = i.fingerprint();
        let fp_r = r.fingerprint();
        assert_eq!(fp_i, fp_r);

        let s = fp_i.to_string();
        assert_eq!(s.len(), 8); // "XX:XX:XX"
        assert_eq!(&s[2..3], ":");
        assert_eq!(&s[5..6], ":");
        assert!(s
            .chars()
            .filter(|c| *c != ':')
            .all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn aead_round_trip_in_both_directions() {
        let (i, r) = make_pair();
        let (mut i_tx, mut i_rx) = i.into_aead_pair();
        let (mut r_tx, mut r_rx) = r.into_aead_pair();

        let aad = b"associated";

        // initiator → responder
        let ct = i_tx.seal(aad, b"hello from initiator").expect("seal");
        let pt = r_rx.open(aad, &ct).expect("open");
        assert_eq!(pt, b"hello from initiator");

        // responder → initiator
        let ct = r_tx.seal(aad, b"hi back").expect("seal");
        let pt = i_rx.open(aad, &ct).expect("open");
        assert_eq!(pt, b"hi back");
    }

    #[test]
    fn aead_counter_increments_and_diverges_from_peer() {
        let (i, r) = make_pair();
        let (mut i_tx, _i_rx) = i.into_aead_pair();
        let (_r_tx, mut r_rx) = r.into_aead_pair();

        for n in 0u32..5 {
            assert_eq!(i_tx.counter(), n);
            let ct = i_tx.seal(b"", &[n as u8; 16]).unwrap();
            let pt = r_rx.open(b"", &ct).unwrap();
            assert_eq!(pt, [n as u8; 16]);
        }
        assert_eq!(i_tx.counter(), 5);
    }

    #[test]
    fn out_of_order_decrypt_fails() {
        // FlowShare requires strict in-order decryption per direction. Skipping
        // a counter (e.g. dropping the first ciphertext) MUST fail.
        let (i, r) = make_pair();
        let (mut i_tx, _) = i.into_aead_pair();
        let (_, mut r_rx) = r.into_aead_pair();

        let _ct0 = i_tx.seal(b"", b"first").unwrap();
        let ct1 = i_tx.seal(b"", b"second").unwrap();

        // Try to open ct1 first → r_rx is at counter 0, ct1 used counter 1.
        let res = r_rx.open(b"", &ct1);
        assert!(matches!(res, Err(CryptoError::Decrypt)));
    }

    #[test]
    fn tampered_ciphertext_fails() {
        let (i, r) = make_pair();
        let (mut i_tx, _) = i.into_aead_pair();
        let (_, mut r_rx) = r.into_aead_pair();

        let mut ct = i_tx.seal(b"", b"payload").unwrap();
        let last = ct.len() - 1;
        ct[last] ^= 0x01;
        let res = r_rx.open(b"", &ct);
        assert!(matches!(res, Err(CryptoError::Decrypt)));
    }

    #[test]
    fn rejects_invalid_pubkey_length() {
        let initiator = Initiator::new();
        let res = initiator.finalize(&[0u8; 31]);
        assert!(matches!(res, Err(CryptoError::InvalidPubkeyLen(31))));

        let responder = Responder::new();
        let res = responder.finalize(&[0u8; 32], &[0u8; 8]);
        assert!(matches!(res, Err(CryptoError::InvalidSessionIdLen(8))));
    }

    #[test]
    fn aead_counter_overflow_is_signalled() {
        let key = [0u8; KEY_LEN];
        let mut dir = AeadDirection::new(&key, DIRECTION_INITIATOR);
        // Fast-forward to the boundary.
        dir.counter = u32::MAX;
        let res = dir.seal(b"", b"x");
        assert!(matches!(res, Err(CryptoError::CounterOverflow)));
    }

    #[test]
    fn fingerprint_is_deterministic() {
        let key = [0xAAu8; KEY_LEN];
        let f1 = Fingerprint::from_session_key(&key);
        let f2 = Fingerprint::from_session_key(&key);
        assert_eq!(f1, f2);

        // Sanity-check against an independent SHA-256 of the same input.
        let h = Sha256::digest(key);
        assert_eq!(f1.0, [h[0], h[1], h[2]]);
    }

    #[test]
    fn nonce_layout_matches_spec() {
        let key = [0u8; KEY_LEN];
        let mut dir = AeadDirection::new(&key, DIRECTION_INITIATOR);
        dir.counter = 0x0102_0304;
        let nonce = dir.next_nonce().unwrap();
        let bytes = nonce.as_slice();
        assert_eq!(bytes.len(), NONCE_LEN);
        assert_eq!(&bytes[..DIRECTION_ID_LEN], &DIRECTION_INITIATOR);
        assert_eq!(&bytes[DIRECTION_ID_LEN..], &[0x01, 0x02, 0x03, 0x04]);
    }
}
