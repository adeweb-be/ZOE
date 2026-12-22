//! The declarations of pack safety: the retention window, the marks and
//! the kept revisions (ADR 0066, section "What format 5 declares"; ADR
//! 0067). This module is a red zone.
//!
//! Numbers in keys are big-endian, numbers in payloads little-endian.
//! Each value is a frame of its tag with the codec 0 and the previous
//! serial 0. A frame inside a payload is the stored frame, byte for byte.
//!
//! `pack_window` holds the windows, with the tag 13. The key of the header
//! of the window of the pack at P is the byte 0, then P. Its payload is 25
//! bytes: the time of the pack in milliseconds since the Unix epoch, the
//! pack watermark that a revert sets (0 for none), the state (1 byte: 0
//! open, 1 reverting) and the close time in milliseconds since the Unix
//! epoch. That watermark is the one before the pack, or the tid of a later
//! raise of the watermark. The key of a row of the window is the tag of the
//! key space that the row comes from (1 `records`, 3 `txns`, 9
//! `text_deltas`, 14 `pack_marks`, 15 `pack_kept`), then P, then the key of
//! the row in its key space. The payload of a record is the length of the
//! record frame (`u32`), the record frame, then the frame of its blob
//! record or nothing. The payload of another row is its frame.
//!
//! `pack_marks` holds the marks, with the tag 14. Its key is the oid, the
//! tid, the length of the owner (1 byte, 1 to 255) and the owner (UTF-8).
//! Its payload is the tid of the commit that set the mark. The op 11 of an
//! entry of the log holds a mark, and the op 12 the removal of a mark
//! (`declared::op`).
//!
//! `pack_kept` holds the kept revisions, with the tag 15. Its key is the
//! key of the record: the oid, then the tid. Its payload is the pack tid
//! that moved it, then the payload of a record of the window.
//!
//! This build has the retention window, the marks and the kept
//! revisions. Every open reads the header of each window: a header that
//! does not decode fails it with `Format`, and so does a window whose
//! revert started, except for the open of `zoe pack --revert`.

use super::{KeySpace, record_key, split_record_key};
use crate::types::{Oid, Tid};

/// The table of the retention windows.
pub const WINDOW: &str = "pack_window";

/// The table of the marks.
pub const MARKS: &str = "pack_marks";

/// The table of the kept revisions.
pub const KEPT: &str = "pack_kept";

/// The length of the payload of the header of a window.
pub const HEADER_LEN: usize = 25;

/// The milliseconds of a day of retention.
pub const DAY_MILLIS: u64 = 86_400_000;

/// Return the key of the header of the window of the pack at `pack`: the
/// byte 0, then the tid.
pub fn header_key(pack: Tid) -> [u8; 9] {
    let mut key = [0; 9];
    key[1..].copy_from_slice(&pack.0.to_be_bytes());
    key
}

/// The state of a window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowState {
    /// The window keeps the rows of its pack: the byte 0.
    Open,
    /// A revert puts the rows back: the byte 1.
    Reverting,
}

/// The header of a window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowHeader {
    /// The time of the pack, in milliseconds since the Unix epoch.
    pub time: u64,
    /// The pack watermark that a revert sets, or `Tid::ZERO` for none: the
    /// watermark before the pack, or the tid of a later raise.
    pub watermark: Tid,
    /// The state of the window.
    pub state: WindowState,
    /// The close time, in milliseconds since the Unix epoch.
    pub close: u64,
}

impl WindowHeader {
    /// Encode the payload of the header.
    pub fn encode(&self) -> [u8; HEADER_LEN] {
        let mut payload = [0; HEADER_LEN];
        payload[..8].copy_from_slice(&self.time.to_le_bytes());
        payload[8..16].copy_from_slice(&self.watermark.0.to_le_bytes());
        payload[16] = match self.state {
            WindowState::Open => 0,
            WindowState::Reverting => 1,
        };
        payload[17..].copy_from_slice(&self.close.to_le_bytes());
        payload
    }

    /// Decode the payload of a header. A payload of another length, or
    /// another state byte, gives `None`: the open fails with `Format`.
    pub fn decode(payload: &[u8]) -> Option<Self> {
        let payload: &[u8; HEADER_LEN] = payload.try_into().ok()?;
        let state = match payload[16] {
            0 => WindowState::Open,
            1 => WindowState::Reverting,
            _ => return None,
        };
        Some(Self {
            time: u64::from_le_bytes(payload[..8].try_into().unwrap()),
            watermark: Tid(u64::from_le_bytes(payload[8..16].try_into().unwrap())),
            state,
            close: u64::from_le_bytes(payload[17..].try_into().unwrap()),
        })
    }
}

/// Return the close time of a window: the time of its pack plus `days` of
/// retention, saturating at 2^64 − 1.
pub fn close_time(time: u64, days: u64) -> u64 {
    time.saturating_add(days.saturating_mul(DAY_MILLIS))
}

/// Return the length of the key of a row of `space` in a window, or
/// `None` for a key space whose rows a window does not keep. `Some(None)`
/// is a key of any length.
fn row_key_len(space: KeySpace) -> Option<Option<usize>> {
    match space {
        KeySpace::Records | KeySpace::PackKept => Some(Some(16)),
        KeySpace::Txns => Some(Some(8)),
        KeySpace::TextDeltas | KeySpace::PackMarks => Some(None),
        _ => None,
    }
}

/// Return the key of a row of the window of the pack at `pack`: the tag of
/// `space`, the tid, then `key`, the key of the row in `space`. A key
/// space whose rows a window does not keep, or a key of another length
/// than its key space gives, gives `None`.
pub fn row_key(space: KeySpace, pack: Tid, key: &[u8]) -> Option<Vec<u8>> {
    if row_key_len(space)?.is_some_and(|len| len != key.len()) {
        return None;
    }
    let mut bytes = Vec::with_capacity(9 + key.len());
    bytes.push(space.tag());
    bytes.extend_from_slice(&pack.0.to_be_bytes());
    bytes.extend_from_slice(key);
    Some(bytes)
}

/// Read the key of a row of a window: the key space of the row, the tid
/// of the pack and the key of the row. The key of a header, and a key that
/// breaks the rules of the format, give `None`.
pub fn split_row_key(key: &[u8]) -> Option<(KeySpace, Tid, &[u8])> {
    let (&tag, rest) = key.split_first()?;
    let space = [
        KeySpace::Records,
        KeySpace::Txns,
        KeySpace::TextDeltas,
        KeySpace::PackMarks,
        KeySpace::PackKept,
    ]
    .into_iter()
    .find(|space| space.tag() == tag)?;
    let (pack, row) = rest.split_first_chunk::<8>()?;
    if row_key_len(space)?.is_some_and(|len| len != row.len()) {
        return None;
    }
    Some((space, Tid(u64::from_be_bytes(*pack)), row))
}

/// Encode the payload of a record in a window or in `pack_kept`: the
/// length of `record` as a `u32`, `record`, then `blob` or nothing.
pub fn encode_record(record: &[u8], blob: Option<&[u8]>) -> Vec<u8> {
    let len = u32::try_from(record.len()).expect("a frame fits in 4 GiB");
    let blob = blob.unwrap_or_default();
    let mut payload = Vec::with_capacity(4 + record.len() + blob.len());
    payload.extend_from_slice(&len.to_le_bytes());
    payload.extend_from_slice(record);
    payload.extend_from_slice(blob);
    payload
}

/// Decode the payload of a record in a window or in `pack_kept`: the
/// record frame, and the frame of its blob record or `None`. A length that
/// runs past the payload gives `None`.
pub fn decode_record(payload: &[u8]) -> Option<(&[u8], Option<&[u8]>)> {
    let (len, rest) = payload.split_first_chunk::<4>()?;
    let (record, blob) = rest.split_at_checked(u32::from_le_bytes(*len) as usize)?;
    Some((record, (!blob.is_empty()).then_some(blob)))
}

/// Return the key of `pack_marks` of the mark of `owner` on the revision
/// of `oid` at `tid`. An owner of 0 or of more than 255 bytes gives
/// `None`.
pub fn mark_key(oid: Oid, tid: Tid, owner: &str) -> Option<Vec<u8>> {
    let len = u8::try_from(owner.len()).ok().filter(|&len| len != 0)?;
    let mut key = Vec::with_capacity(17 + owner.len());
    key.extend_from_slice(&record_key(oid, tid));
    key.push(len);
    key.extend_from_slice(owner.as_bytes());
    Some(key)
}

/// Read a key of `pack_marks`: the oid, the tid and the owner. A key that
/// breaks the rules of the format gives `None`.
pub fn split_mark_key(key: &[u8]) -> Option<(Oid, Tid, &str)> {
    let (revision, rest) = key.split_first_chunk::<16>()?;
    let (oid, tid) = split_record_key(revision);
    let (&len, owner) = rest.split_first()?;
    if len == 0 || owner.len() != usize::from(len) {
        return None;
    }
    Some((oid, tid, std::str::from_utf8(owner).ok()?))
}

/// Encode the payload of a mark: the tid of the commit that set it.
pub fn encode_mark(tid: Tid) -> [u8; 8] {
    tid.0.to_le_bytes()
}

/// Decode the payload of a mark. A payload of another length gives
/// `None`.
pub fn decode_mark(payload: &[u8]) -> Option<Tid> {
    Some(Tid(u64::from_le_bytes(payload.try_into().ok()?)))
}

/// Return the key of `pack_kept` of the revision of `oid` at `tid`: the
/// key of the record.
pub fn kept_key(oid: Oid, tid: Tid) -> [u8; 16] {
    record_key(oid, tid)
}

/// Encode the payload of a kept revision: the pack tid that moved it, then
/// the payload of the record (`encode_record`).
pub fn encode_kept(pack: Tid, record: &[u8], blob: Option<&[u8]>) -> Vec<u8> {
    let mut payload = pack.0.to_le_bytes().to_vec();
    payload.extend_from_slice(&encode_record(record, blob));
    payload
}

/// A kept revision: the pack tid that moved it, the record frame, and the
/// frame of its blob record or `None`.
pub type Kept<'a> = (Tid, &'a [u8], Option<&'a [u8]>);

/// Decode the payload of a kept revision.
pub fn decode_kept(payload: &[u8]) -> Option<Kept<'_>> {
    let (pack, rest) = payload.split_first_chunk::<8>()?;
    let (record, blob) = decode_record(rest)?;
    Some((Tid(u64::from_le_bytes(*pack)), record, blob))
}
