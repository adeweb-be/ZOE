//! The declarations of forks (ADR 0063, section "What format 5
//! declares"; ADR 0067). This module is a red zone.
//!
//! A fork is an overlay store over a base store at the fork tid F. The
//! `meta` of an overlay holds five rows that no other store holds:
//! `fork_base`, `fork_tid`, `fork_base_txn`, `fork_branch` and, only when
//! the blob directory of the base is not `blobs` in the folder of the base,
//! `fork_base_blob_dir`. Numbers there are 8 bytes big-endian, as in the
//! other rows of `meta`. A path is UTF-8 with no terminator: `fork_base`
//! is absolute or relative to the folder of the fork, and
//! `fork_base_blob_dir` is absolute.
//!
//! Each frame of an overlay holds the branch id of the overlay in header
//! bytes 4 to 7, a `u32` little-endian: the value of `fork_branch`, 1 to
//! 2^32 − 1. The ephemeral marker of a namespace is a row of
//! `kv_ephemeral` with the empty key. Its frame has the tag 7, the codec 0,
//! the previous serial 0 and the branch id of the overlay. Its payload is
//! the payload of an ephemeral row with the expiry `u64::MAX` and an empty
//! value. It has no key in `kv_expiry`. In a store with the row
//! `encryption`, the marker is sealed, as every frame (ADR 0067, section
//! 7).
//!
//! The module `fork` of the core opens a store with the rows as a fork.
//! Each read of a frame checks its branch id against the branch id of the
//! store that holds it: another branch id is a damaged frame
//! (`FrameError::Branch`).

use xxhash_rust::xxh3::Xxh3;

use super::{KV_U64_LEN, encode_kv_ephemeral, kv_key};
use crate::types::Tid;

/// The `meta` row of the folder of the base: a path, UTF-8.
pub const FORK_BASE: &str = "fork_base";

/// The `meta` row of the fork tid F: 8 bytes big-endian, 0 for a fork of
/// an empty base.
pub const FORK_TID: &str = "fork_tid";

/// The `meta` row of the proof of the base: `base_txn`, 8 bytes
/// big-endian.
pub const FORK_BASE_TXN: &str = "fork_base_txn";

/// The `meta` row of the branch id of the overlay: 8 bytes big-endian, 1
/// to 2^32 − 1.
pub const FORK_BRANCH: &str = "fork_branch";

/// The `meta` row of the blob directory of the base: an absolute path,
/// UTF-8.
pub const FORK_BASE_BLOB_DIR: &str = "fork_base_blob_dir";

/// The expiry in the payload of the ephemeral marker.
pub const MARKER_EXPIRY: u64 = u64::MAX;

/// Return the value of `fork_base_txn`: the xxh3-64 hash, seed 0, of F as
/// 8 bytes big-endian, then for the user, the description and the
/// extension of the transaction row of the base at F, in this order, the
/// length as 8 bytes big-endian and the bytes. A fork tid of 0 gives 0.
pub fn base_txn(fork_tid: Tid, user: &[u8], description: &[u8], extension: &[u8]) -> u64 {
    if fork_tid == Tid::ZERO {
        return 0;
    }
    let mut hasher = Xxh3::new();
    hasher.update(&fork_tid.0.to_be_bytes());
    for field in [user, description, extension] {
        hasher.update(&(field.len() as u64).to_be_bytes());
        hasher.update(field);
    }
    hasher.digest()
}

/// Encode the value of `fork_branch`. The branch id 0 is the branch of a
/// store that is not a fork, so it gives `None`.
pub fn encode_branch(branch: u32) -> Option<[u8; 8]> {
    (branch != 0).then(|| u64::from(branch).to_be_bytes())
}

/// Decode the value of `fork_branch`. A value that is not 8 bytes, or not
/// 1 to 2^32 − 1, gives `None`.
pub fn decode_branch(value: &[u8]) -> Option<u32> {
    let value = u64::from_be_bytes(value.try_into().ok()?);
    u32::try_from(value).ok().filter(|&branch| branch != 0)
}

/// Return the key of the ephemeral marker of the namespace `name`: the
/// length of the name, the name, and the empty key. The name is 1 to 255
/// bytes.
pub fn marker_key(name: &[u8]) -> Vec<u8> {
    kv_key(name, b"")
}

/// Tell if `key`, a key of `kv_ephemeral`, is the key of an ephemeral
/// marker: a name of 1 to 255 bytes and the empty key.
pub fn is_marker_key(key: &[u8]) -> bool {
    match key.split_first() {
        Some((&len, name)) => len != 0 && name.len() == usize::from(len),
        None => false,
    }
}

/// Return the payload of the ephemeral marker: the expiry `u64::MAX`,
/// little-endian, then an empty value.
pub fn marker_payload() -> [u8; KV_U64_LEN] {
    encode_kv_ephemeral(MARKER_EXPIRY, b"")
        .try_into()
        .expect("an expiry is 8 bytes")
}
