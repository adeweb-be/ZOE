//! The table of the retention windows in the redb backend (ADR 0066,
//! sections 1 to 6; ADR 0067).
//!
//! `pack_window` holds the header of each window and the rows that its
//! pack moved, one frame each, under the keys of `format::window`. The
//! first pack with a retention creates the table, so a store that never
//! packs with one has none. A read or a removal in a write transaction
//! creates no table.

use std::ops::Bound;

use redb::{ReadTransaction, ReadableTable, WriteTransaction};

use super::declared::tables::{PACK_KEPT, PACK_MARKS, PACK_WINDOW};
use super::marks::has_table;
use super::text::TEXT_DELTAS;
use super::write::new_frame;
use super::{BLOBS, Db, Purpose, RECORDS, TXNS, backend, open_optional, rows};
use crate::backend::{Bytes, Windowed};
use crate::error::{Result, ZoeError};
use crate::format::window::{self, WindowHeader, WindowState};
use crate::format::{self, FrameError, Frames, KeySpace};
use crate::types::Tid;

/// Stage the row `key` of `pack_window` with `payload` in `txn`, in a
/// frame as `frames` write it. Return the change of the bytes of the rows.
pub(super) fn put(
    txn: &WriteTransaction,
    key: &[u8],
    payload: &[u8],
    frames: &Frames,
) -> Result<rows::Change> {
    let frame = new_frame(KeySpace::PackWindow, key, frames, payload);
    let mut table = txn.open_table(PACK_WINDOW).map_err(backend)?;
    let old = table
        .insert(key, frame.as_slice())
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::put(key.len(), frame.len(), old))
}

/// Stage the removal of the row `key` of `pack_window` in `txn`. Return
/// the change of the bytes of the rows.
pub(super) fn remove(txn: &WriteTransaction, key: &[u8]) -> Result<rows::Change> {
    if !has_table(txn, window::WINDOW)? {
        return Ok(rows::Change::default());
    }
    let mut table = txn.open_table(PACK_WINDOW).map_err(backend)?;
    let old = table
        .remove(key)
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::removed(key.len(), old))
}

/// Return the key of the row of `row` in the window of the pack at `pack`
/// and the payload of that row: the stored frames of `row` in `txn`. A
/// missing record or transaction row is `CorruptTxn`, and a missing delta
/// `CorruptText`. A missing mark or kept revision gives `None`.
pub(super) fn moved(
    txn: &WriteTransaction,
    row: Windowed<'_>,
    pack: Tid,
) -> Result<Option<(Bytes, Bytes)>> {
    let row_key = |space, key: &[u8]| {
        window::row_key(space, pack, key)
            .ok_or_else(|| ZoeError::Backend("a key that a window does not keep".into()))
    };
    match row {
        Windowed::Record(oid, tid) => {
            let key = format::record_key(oid, tid);
            let record = {
                let records = txn.open_table(RECORDS).map_err(backend)?;
                let value = records
                    .get(&key)
                    .map_err(backend)?
                    .ok_or(ZoeError::CorruptTxn { tid })?;
                value.value().to_vec()
            };
            let blob = {
                let blobs = txn.open_table(BLOBS).map_err(backend)?;
                let value = blobs.get(&key).map_err(backend)?;
                value.map(|value| value.value().to_vec())
            };
            let payload = window::encode_record(&record, blob.as_deref());
            Ok(Some((row_key(KeySpace::Records, &key)?, payload)))
        }
        Windowed::Txn(tid) => {
            let key = format::txn_key(tid);
            let txns = txn.open_table(TXNS).map_err(backend)?;
            let value = txns
                .get(&key)
                .map_err(backend)?
                .ok_or(ZoeError::CorruptTxn { tid })?;
            let frame = value.value().to_vec();
            Ok(Some((row_key(KeySpace::Txns, &key)?, frame)))
        }
        Windowed::Text(key) => {
            let deltas = txn.open_table(TEXT_DELTAS).map_err(backend)?;
            let value = deltas
                .get(key)
                .map_err(backend)?
                .ok_or_else(|| crate::text::corrupt_key(key))?;
            let frame = value.value().to_vec();
            Ok(Some((row_key(KeySpace::TextDeltas, key)?, frame)))
        }
        Windowed::Mark(key) => {
            if !has_table(txn, window::MARKS)? {
                return Ok(None);
            }
            let marks = txn.open_table(PACK_MARKS).map_err(backend)?;
            let value = marks.get(key).map_err(backend)?;
            let Some(frame) = value.map(|value| value.value().to_vec()) else {
                return Ok(None);
            };
            Ok(Some((row_key(KeySpace::PackMarks, key)?, frame)))
        }
        Windowed::Kept(oid, tid) => {
            if !has_table(txn, window::KEPT)? {
                return Ok(None);
            }
            let key = window::kept_key(oid, tid);
            let kept = txn.open_table(PACK_KEPT).map_err(backend)?;
            let value = kept.get(&key).map_err(backend)?;
            let Some(frame) = value.map(|value| value.value().to_vec()) else {
                return Ok(None);
            };
            Ok(Some((row_key(KeySpace::PackKept, &key)?, frame)))
        }
    }
}

/// Return the rows of `pack_window` of `db` from `from` to `to`, at most
/// `limit`: each key with its frame.
pub(super) fn rows(
    db: &Db,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    limit: usize,
) -> Result<Vec<(Bytes, Bytes)>> {
    if limit == 0 || super::text::empty_range(from, to) {
        return Ok(Vec::new());
    }
    let txn = db.begin_read().map_err(backend)?;
    let Some(table) = open_optional(&txn, PACK_WINDOW)? else {
        return Ok(Vec::new());
    };
    let mut rows = Vec::new();
    for entry in table.range((from, to)).map_err(backend)? {
        let (key, value) = entry.map_err(backend)?;
        rows.push((key.value().to_vec(), value.value().to_vec()));
        if rows.len() == limit {
            break;
        }
    }
    Ok(rows)
}

/// Check the header of each window of the snapshot `txn`, as `frames`
/// read them, for an open for `purpose` (ADR 0066, section 3).
///
/// A header that does not read fails with `Format`, whose message names
/// the pack tid and `zoe scrub`: its frame fails, or its payload does not
/// decode, as a state byte that is not 0 or 1. The check of the tools
/// lets it pass, and the tools report it. A window whose revert started
/// fails with `Format`, whose message names `zoe pack --revert`, unless
/// the open is the revert. A writer open thus refuses both, each with its
/// own message. An open without the key of an encrypted store checks each
/// header by its checksum and its flag alone.
pub(super) fn check_headers(
    txn: &ReadTransaction,
    frames: &Frames,
    purpose: Purpose,
) -> Result<()> {
    let Some(table) = open_optional(txn, PACK_WINDOW)? else {
        return Ok(());
    };
    // The keys of the headers start with the byte 0, and no key of a row
    // does.
    let headers = table.range(&[0u8][..]..&[1u8][..]).map_err(backend)?;
    for entry in headers {
        let (key, value) = entry.map_err(backend)?;
        let key = key.value();
        let pack = key
            .get(1..)
            .and_then(|tid| <[u8; 8]>::try_from(tid).ok())
            .map(|tid| Tid(u64::from_be_bytes(tid)));
        let header = match frames.decode(KeySpace::PackWindow, key, value.value()) {
            Ok(frame) => WindowHeader::decode(&frame.data),
            Err(FrameError::KeyRequired) => continue,
            Err(_) => None,
        };
        let (Some(pack), Some(header)) = (pack, header) else {
            if purpose == Purpose::Check {
                continue;
            }
            let header = match pack {
                Some(pack) => format!(
                    "the header of the retention window of the pack at {}",
                    pack.hex()
                ),
                None => format!("a header of the retention window in `{}`", window::WINDOW),
            };
            return Err(ZoeError::Format(format!(
                "{header} does not read: run `zoe scrub --path STORE` to find the damage"
            )));
        };
        if header.state == WindowState::Reverting && purpose != Purpose::Revert {
            return Err(ZoeError::Format(format!(
                "the revert of the pack at {pack:?} did not end: run `zoe pack --revert --path STORE`"
            )));
        }
    }
    Ok(())
}

/// Write `bytes` as the stored frame of `key` in `pack_window`, or remove
/// the row when `bytes` is `None`, in `txn`. Only the test hook calls it.
#[cfg(feature = "testing")]
pub(super) fn write_stored(txn: &WriteTransaction, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
    let mut table = txn.open_table(PACK_WINDOW).map_err(backend)?;
    match bytes {
        Some(bytes) => table.insert(key, bytes).map(drop),
        None => table.remove(key).map(drop),
    }
    .map_err(backend)
}
