//! The keys of encrypted stores, made at run time. So the repository holds
//! no key.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use zoe_core::crypt::WrappingKey;
use zoe_core::{Options, Store};

use super::spawn_lock;

/// Return a new key text: 64 hexadecimal digits from the clock, the
/// process and `n`.
pub fn key_text(n: u8) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let mut state = nanos ^ u64::from(std::process::id()) ^ (u64::from(n) << 56);
    (0..32)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            format!("{:02x}", (state >> 56) as u8)
        })
        .collect()
}

/// Return a new key.
pub fn key() -> WrappingKey {
    WrappingKey::parse(key_text(0).as_bytes()).unwrap()
}

/// Open the store in `dir` with the key `key`, or make a new one there.
pub fn open_encrypted(dir: &Path, key: &WrappingKey) -> Store {
    let _spawn = spawn_lock();
    let options = Options {
        encryption_key: Some(key.clone()),
        ..Options::default()
    };
    Store::open_with(dir, options).unwrap()
}

/// Write the key text `hex` with a line feed in the file `path`.
pub fn write_key(path: &Path, hex: &str) {
    std::fs::write(path, format!("{hex}\n")).unwrap();
}

/// Return the standard base64 of `bytes`, with its padding.
pub fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        for i in 0..4 {
            if i <= chunk.len() {
                text.push(ALPHABET[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                text.push('=');
            }
        }
    }
    text
}
