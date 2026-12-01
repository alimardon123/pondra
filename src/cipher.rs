//! AES, as Spark SQL's `aes_encrypt` and `aes_decrypt` take it (`sparksql::aes`): a base word, which the platform gives
//! the process (`crypto::Aes`, aws-lc-rs's) at its first node's start (`node::run`), as it gives the machine and the
//! network. A process that installed none has no AES, and says so: a page's module has none.
use anyhow::Result;
use std::sync::OnceLock;

/// AES under a key of 16, 24 or 32 bytes (AES-128, -192 or -256).
pub trait Cipher: Send + Sync {
    /// `data` encrypted in place in GCM under `nonce` and `aad`, its 16-byte tag appended.
    fn gcm_seal(&self, key: &[u8], nonce: [u8; 12], aad: &[u8], data: &mut Vec<u8>) -> Result<()>;
    /// `data` (as `gcm_seal` writes it, tag last) decrypted in place: the plain text, or an error where it doesn't open
    /// under `key`, `nonce` and `aad`.
    fn gcm_open<'a>(&self, key: &[u8], nonce: [u8; 12], aad: &[u8], data: &'a mut [u8]) -> Result<&'a [u8]>;
    /// `data` padded (PKCS #7) and encrypted in place: in CBC from `iv`, or in ECB without one.
    fn pkcs7_encrypt(&self, key: &[u8], iv: Option<[u8; 16]>, data: &mut Vec<u8>) -> Result<()>;
    /// `data` (as `pkcs7_encrypt` writes it) decrypted in place and its padding taken off: the plain text, or an error
    /// where it doesn't decrypt under `key` (and `iv`, for CBC).
    fn pkcs7_decrypt<'a>(&self, key: &[u8], iv: Option<[u8; 16]>, data: &'a mut [u8]) -> Result<&'a [u8]>;
    /// Fills `buf` with random bytes (an IV left empty).
    fn random(&self, buf: &mut [u8]) -> Result<()>;
}

// (the process's AES: installed once by its first node's start, as the machine is)
static INSTALLED: OnceLock<&'static dyn Cipher> = OnceLock::new();

/// Installs the process's AES, once: a second install keeps the first.
pub fn install(cipher: &'static dyn Cipher) {
    let _ = INSTALLED.set(cipher);
}

/// The process's AES: the one its node's start installed, else an error that says there is none (0A000).
pub fn process() -> Result<&'static dyn Cipher> {
    INSTALLED.get().copied().ok_or_else(|| crate::codes::coded("0A000", "this process has no AES (a page's module has none): aes_encrypt and aes_decrypt run on a node"))
}
