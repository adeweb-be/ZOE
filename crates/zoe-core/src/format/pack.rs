//! The keys and the payloads of the pack-safety spike: the retention
//! window (`pack_window`), the marks (`pack_marks`) and the kept revisions
//! (`pack_kept`). Numbers in keys are big-endian, numbers in payloads
//! little-endian.

use crate::types::{Oid, Tid};

/// The first byte of the key of a window header row.
pub const HEADER: u8 = 0;

/// The state of a window that a revert did not start.
pub const OPEN: u8 = 0;

/// The state of a window whose revert started.
pub const REVERTING: u8 = 1;

/// The length of the payload of a window header.
pub const HEADER_LEN: usize = 17;

/// Return the key of the header of the window of the pack at `pack`.
pub fn header_key(pack: Tid) -> Vec<u8> {
    window_key(HEADER, pack, &[])
}

/// Return the key of a window row: the tag of the key space of the row,
/// the pack tid, then the key of the row in its key space.
pub fn window_key(tag: u8, pack: Tid, key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + key.len());
    out.push(tag);
    out.extend_from_slice(&pack.0.to_be_bytes());
    out.extend_from_slice(key);
    out
}

/// Split a window key into its tag, its pack tid and the key of the row.
pub fn split_window_key(key: &[u8]) -> Option<(u8, Tid, &[u8])> {
    let tag = *key.first()?;
    let pack = Tid(u64::from_be_bytes(key.get(1..9)?.try_into().ok()?));
    Some((tag, pack, &key[9..]))
}

/// The header of a window: the time of the pack in milliseconds since the
/// Unix epoch, the pack watermark before the pack, and the state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    /// The time of the pack, in milliseconds since the Unix epoch.
    pub time_ms: u64,
    /// The pack watermark before the pack.
    pub previous: Tid,
    /// `OPEN` or `REVERTING`.
    pub state: u8,
}

/// Encode a window header.
pub fn encode_header(header: &Header) -> [u8; HEADER_LEN] {
    let mut out = [0; HEADER_LEN];
    out[..8].copy_from_slice(&header.time_ms.to_le_bytes());
    out[8..16].copy_from_slice(&header.previous.0.to_le_bytes());
    out[16] = header.state;
    out
}

/// Decode a window header.
pub fn decode_header(payload: &[u8]) -> Option<Header> {
    if payload.len() != HEADER_LEN || payload[16] > REVERTING {
        return None;
    }
    Some(Header {
        time_ms: u64::from_le_bytes(payload[..8].try_into().ok()?),
        previous: Tid(u64::from_le_bytes(payload[8..16].try_into().ok()?)),
        state: payload[16],
    })
}

/// Encode the payload of a moved record: the length of the record frame as
/// a `u32`, the record frame, then the frame of its blob record, if any.
pub fn encode_moved(record: &[u8], blob: Option<&[u8]>) -> Vec<u8> {
    let len = u32::try_from(record.len()).expect("a record frame fits in 4 GiB");
    let mut out = Vec::with_capacity(4 + record.len() + blob.map_or(0, <[u8]>::len));
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(record);
    if let Some(blob) = blob {
        out.extend_from_slice(blob);
    }
    out
}

/// Split the payload of a moved record into the record frame and the blob
/// frame.
pub fn decode_moved(payload: &[u8]) -> Option<(&[u8], Option<&[u8]>)> {
    let len = u32::from_le_bytes(payload.get(..4)?.try_into().ok()?) as usize;
    let record = payload.get(4..4 + len)?;
    let rest = &payload[4 + len..];
    Some((record, (!rest.is_empty()).then_some(rest)))
}

/// Return the key of a mark: the oid, the tid, the length of the name of
/// its owner (1 to 255), then that name.
pub fn mark_key(oid: Oid, tid: Tid, owner: &[u8]) -> Vec<u8> {
    let len = u8::try_from(owner.len()).expect("an owner has at most 255 bytes");
    assert!(len > 0, "an owner has at least one byte");
    let mut out = Vec::with_capacity(17 + owner.len());
    out.extend_from_slice(&oid.0.to_be_bytes());
    out.extend_from_slice(&tid.0.to_be_bytes());
    out.push(len);
    out.extend_from_slice(owner);
    out
}

/// Return the oid and the tid of the key of a mark or of a kept revision.
pub fn split_revision(key: &[u8]) -> Option<(Oid, Tid)> {
    let oid = Oid(u64::from_be_bytes(key.get(..8)?.try_into().ok()?));
    let tid = Tid(u64::from_be_bytes(key.get(8..16)?.try_into().ok()?));
    Some((oid, tid))
}
