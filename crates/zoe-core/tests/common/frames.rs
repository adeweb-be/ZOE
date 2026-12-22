//! The stored frames, the damage of a frame, the walk of a store and the
//! scrub.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use xxhash_rust::xxh3::Xxh3;
use zoe_core::testing;
use zoe_core::vfs::MemVfs;
use zoe_core::{Oid, ScrubReport, Scrubbed, Store, Tid};

use super::files::{blob_files, file_bytes};

/// The tag of the key space, the key and the bytes of a frame.
pub type Frame = (u8, Vec<u8>, Vec<u8>);

/// Return every frame of the tables of `store`, as stored.
pub fn all_frames(store: &Store) -> Vec<Frame> {
    testing::stored_frames(store)
        .unwrap()
        .into_iter()
        .map(|frame| (frame.space.tag(), frame.key, frame.frame))
        .collect()
}

/// Return the key of the kept revision of `oid` at `tid`: the key of its
/// record.
pub fn kept_key(oid: Oid, tid: Tid) -> Vec<u8> {
    let mut key = oid.0.to_be_bytes().to_vec();
    key.extend_from_slice(&tid.0.to_be_bytes());
    key
}

/// Return `bytes` with the bit `bit` of the byte `byte` flipped.
pub fn flip(bytes: &[u8], byte: usize, bit: usize) -> Vec<u8> {
    let mut flipped = bytes.to_vec();
    flipped[byte] ^= 1 << bit;
    flipped
}

/// Write the checksum of `frame` again: the frame of the row `key` of the
/// key space with the tag `tag`, without typed-field slots.
pub fn seal(tag: u8, key: &[u8], frame: &mut [u8]) {
    let mut hasher = Xxh3::new();
    hasher.update(&[tag]);
    hasher.update(key);
    hasher.update(&frame[..24]);
    hasher.update(&frame[32..]);
    frame[24..32].copy_from_slice(&hasher.digest().to_le_bytes());
}

/// A walk of a store: frames of its tables, the keys of its two indexes,
/// the blob files with their bytes, the object count, the pack watermark
/// and the last tid.
#[derive(Debug, PartialEq, Eq)]
pub struct Walk {
    pub frames: Vec<Frame>,
    pub index: Vec<Vec<u8>>,
    pub blobs: BTreeMap<String, Vec<u8>>,
    pub objects: Option<u64>,
    pub watermark: Tid,
    pub last: Tid,
}

impl Walk {
    /// Return the walk of `store`, whose files `vfs` holds, with the frames
    /// `frames`.
    pub fn new(store: &Store, vfs: &MemVfs, frames: Vec<Frame>) -> Self {
        Self {
            frames,
            index: testing::index_keys(store).unwrap(),
            blobs: blob_files(vfs)
                .into_iter()
                .map(|name| {
                    let bytes = file_bytes(vfs, &name);
                    (name, bytes)
                })
                .collect(),
            objects: store.object_count(),
            watermark: store.pack_watermark().unwrap(),
            last: store.last_transaction(),
        }
    }
}

/// Scrub `store` to the end and return the report.
pub fn scrub(store: &Store) -> ScrubReport {
    match store.scrub(&mut |_| ControlFlow::Continue(())) {
        Scrubbed::Done(report) => report,
        Scrubbed::Stopped(_) => panic!("nothing stopped the walk"),
    }
}
