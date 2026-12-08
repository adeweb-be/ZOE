//! The declarations of encryption at rest (ADR 0065, section "What format
//! 5 declares"; ADR 0067). This module is a red zone.
//!
//! The row `encryption` of `meta` holds the wrapped data key, 70 bytes:
//! the version of the row (`0x01`), the algorithm (`0x01`, AES-256-GCM),
//! the key id of the wrapping key (8 bytes), the nonce (12 bytes), the data
//! key sealed under the wrapping key (32 bytes), then the tag (16 bytes).
//! The key id is the first 8 bytes of `blake3::derive_key` with
//! `WRAPPING_KEY_ID_CONTEXT` and the wrapping key. The associated data of
//! the seal is `DATA_KEY_LABEL`, then bytes 0 to 9 of the row.
//!
//! In a store with the row, every frame has the flag `0x01` and the sealed
//! form. Its header is the header of a frame, with the codec of the plain
//! payload and the stored length of the sealed payload. The stored payload
//! is the nonce (12 bytes: 9 bytes of prefix, then a counter of 3 bytes
//! big-endian), the codec payload sealed with AES-256-GCM under the frame
//! key, then the tag (16 bytes). So a sealed frame is 28 bytes longer. The
//! frame key is `blake3::derive_key` with `FRAME_KEY_CONTEXT` and the data
//! key. The associated data is the tag of the key space, the key, then
//! header bytes 0 to 23.
//!
//! A sealed blob file is not a frame. It is the magic `ZOEBLOB` and the
//! byte `0x01`, a salt of 32 bytes, the chunks, then the BLAKE3 hash of
//! every byte before it. Chunk `i` is up to 65,536 bytes of the blob
//! sealed with AES-256-GCM, then its tag. Every chunk but the last holds
//! 65,536 bytes of the blob, the last holds 0 to 65,536, and a blob has at
//! least one chunk. The key of the file is `blake3::keyed_hash` of the
//! blob key and the salt, and the blob key is `blake3::derive_key` with
//! `BLOB_KEY_CONTEXT` and the data key. The associated data of each chunk
//! is bytes 0 to 39 of the file. Its blob record is a sealed frame of the
//! tag 2 whose payload keeps the hash and the size of the plain blob.
//!
//! `crate::crypt` wraps the data key in the row and seals the chunks of a
//! blob file, `super::Frames` seals and opens the frames, and
//! `super::blob` gives the head of a sealed blob file.

use super::KeySpace;

/// The `meta` row of the wrapped data key.
pub const ENCRYPTION: &str = "encryption";

/// The length of the row `encryption`.
pub const ROW_LEN: usize = 70;

/// The version of the row `encryption`, its byte 0.
pub const ROW_VERSION: u8 = 0x01;

/// The algorithm AES-256-GCM, byte 1 of the row `encryption`.
pub const AES_256_GCM: u8 = 0x01;

/// The start of the associated data of the seal of the data key: 21 bytes
/// of ASCII.
pub const DATA_KEY_LABEL: &[u8; 21] = b"ZOE format 5 data key";

/// The context of the key id of the wrapping key.
pub const WRAPPING_KEY_ID_CONTEXT: &str = "ZOE format 5 wrapping key id";

/// The context of the frame key.
pub const FRAME_KEY_CONTEXT: &str = "ZOE format 5 frame key";

/// The context of the blob key.
pub const BLOB_KEY_CONTEXT: &str = "ZOE format 5 blob key";

/// The length of a nonce of AES-256-GCM.
pub const NONCE_LEN: usize = 12;

/// The length of a tag of AES-256-GCM.
pub const TAG_LEN: usize = 16;

/// The bytes that a seal adds to a payload: the nonce and the tag.
pub const SEAL_OVERHEAD: usize = NONCE_LEN + TAG_LEN;

/// The number of values of the counter of a frame nonce: 3 bytes.
pub const FRAME_COUNTERS: u32 = 1 << 24;

/// The magic of a sealed blob file: `ZOEBLOB`, then the byte `0x01`.
pub const BLOB_MAGIC: [u8; 8] = *b"ZOEBLOB\x01";

/// The length of the salt of a sealed blob file.
pub const SALT_LEN: usize = 32;

/// The length of the head of a sealed blob file: the magic and the salt.
/// It is the associated data of each chunk.
pub const BLOB_HEAD_LEN: usize = BLOB_MAGIC.len() + SALT_LEN;

/// The most bytes of the blob in one chunk.
pub const CHUNK_LEN: usize = 65_536;

/// The length of the trailer of a sealed blob file: a BLAKE3 hash.
pub const TRAILER_LEN: usize = 32;

/// The row `encryption`, without its version and its algorithm, which
/// are fixed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EncryptionRow {
    /// The key id of the wrapping key.
    pub key_id: [u8; 8],
    /// The nonce of the seal of the data key.
    pub nonce: [u8; NONCE_LEN],
    /// The data key, sealed under the wrapping key.
    pub sealed_key: [u8; 32],
    /// The tag of the seal.
    pub tag: [u8; TAG_LEN],
}

impl EncryptionRow {
    /// Encode the row.
    pub fn encode(&self) -> [u8; ROW_LEN] {
        let mut row = [0; ROW_LEN];
        row[0] = ROW_VERSION;
        row[1] = AES_256_GCM;
        row[2..10].copy_from_slice(&self.key_id);
        row[10..22].copy_from_slice(&self.nonce);
        row[22..54].copy_from_slice(&self.sealed_key);
        row[54..].copy_from_slice(&self.tag);
        row
    }

    /// Decode the row. A row of another length, version or algorithm
    /// gives `None`.
    pub fn decode(row: &[u8]) -> Option<Self> {
        let row: &[u8; ROW_LEN] = row.try_into().ok()?;
        if row[0] != ROW_VERSION || row[1] != AES_256_GCM {
            return None;
        }
        Some(Self {
            key_id: row[2..10].try_into().unwrap(),
            nonce: row[10..22].try_into().unwrap(),
            sealed_key: row[22..54].try_into().unwrap(),
            tag: row[54..].try_into().unwrap(),
        })
    }
}

/// Return the associated data of the seal of the data key in `row`:
/// `DATA_KEY_LABEL`, then bytes 0 to 9 of the row.
pub fn row_associated_data(row: &[u8; ROW_LEN]) -> [u8; 31] {
    let mut data = [0; 31];
    data[..21].copy_from_slice(DATA_KEY_LABEL);
    data[21..].copy_from_slice(&row[..10]);
    data
}

/// Return the nonce of a sealed frame: the 9 bytes of `prefix`, then
/// `counter` in 3 bytes big-endian. A counter of `FRAME_COUNTERS` or more
/// gives `None`.
pub fn frame_nonce(prefix: [u8; 9], counter: u32) -> Option<[u8; NONCE_LEN]> {
    if counter >= FRAME_COUNTERS {
        return None;
    }
    let mut nonce = [0; NONCE_LEN];
    nonce[..9].copy_from_slice(&prefix);
    nonce[9..].copy_from_slice(&counter.to_be_bytes()[1..]);
    Some(nonce)
}

/// Return the associated data of the seal of the frame of the row `key`
/// of `space`, whose header starts with `header`: the tag of the key
/// space, the key, then header bytes 0 to 23.
pub fn frame_associated_data(space: KeySpace, key: &[u8], header: &[u8; 24]) -> Vec<u8> {
    let mut data = Vec::with_capacity(1 + key.len() + header.len());
    data.push(space.tag());
    data.extend_from_slice(key);
    data.extend_from_slice(header);
    data
}

/// Return the nonce of chunk `index` of a sealed blob file: 7 zero bytes,
/// the index as a `u32` big-endian, then `0x01` for the last chunk and
/// `0x00` for the others.
pub fn chunk_nonce(index: u32, last: bool) -> [u8; NONCE_LEN] {
    let mut nonce = [0; NONCE_LEN];
    nonce[7..11].copy_from_slice(&index.to_be_bytes());
    nonce[11] = u8::from(last);
    nonce
}

/// Return the length of the sealed blob file of a blob of `size` bytes:
/// 72 + `size` + 16 × max(1, ⌈`size` / 65,536⌉).
pub fn sealed_blob_len(size: u64) -> u64 {
    let chunks = size.div_ceil(CHUNK_LEN as u64).max(1);
    (BLOB_HEAD_LEN + TRAILER_LEN) as u64 + size + TAG_LEN as u64 * chunks
}
