//! The tables of the marks and of the kept revisions in the redb backend
//! (ADR 0066, section 7; ADR 0067).
//!
//! `pack_marks` holds the marks, one frame each, under the keys of
//! `format::window::mark_key`. `pack_kept` holds the kept revisions, one
//! frame each, under the key of the record. The first mark creates
//! `pack_marks`, and the first move of a pack creates `pack_kept`, so a
//! store that never takes a mark has neither. A read or a removal in a
//! write transaction creates no table.

use std::ops::Bound;

use redb::{ReadableTable, WriteTransaction};

use super::declared::tables::{PACK_KEPT, PACK_MARKS};
use super::derivation::empty;
use super::write::new_frame;
use super::{BLOBS, Db, RECORDS, backend, open_optional, rows};
use crate::backend::Bytes;
use crate::error::{Result, ZoeError};
use crate::format::{Frames, KeySpace, window};
use crate::types::{Oid, Tid};

/// Tell if `txn` has the table `name`.
pub(super) fn has_table(txn: &WriteTransaction, name: &str) -> Result<bool> {
    Ok(txn
        .list_tables()
        .map_err(backend)?
        .any(|table| redb::TableHandle::name(&table) == name))
}

/// Stage the mark `key` with `payload` in `txn`, in a frame as `frames`
/// write it. Return the change of the bytes of the rows.
pub(super) fn put(
    txn: &WriteTransaction,
    key: &[u8],
    payload: &[u8],
    frames: &Frames,
) -> Result<rows::Change> {
    let frame = new_frame(KeySpace::PackMarks, key, frames, payload);
    put_frame(txn, key, &frame)
}

/// Stage the mark `key` with its stored frame `frame` in `txn`. Return the
/// change of the bytes of the rows.
pub(super) fn put_frame(txn: &WriteTransaction, key: &[u8], frame: &[u8]) -> Result<rows::Change> {
    let mut table = txn.open_table(PACK_MARKS).map_err(backend)?;
    let old = table
        .insert(key, frame)
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::put(key.len(), frame.len(), old))
}

/// Stage the removal of the mark `key` in `txn`. Return the change of the
/// bytes of the rows.
pub(super) fn remove(txn: &WriteTransaction, key: &[u8]) -> Result<rows::Change> {
    if !has_table(txn, window::MARKS)? {
        return Ok(rows::Change::default());
    }
    let mut table = txn.open_table(PACK_MARKS).map_err(backend)?;
    let old = table
        .remove(key)
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::removed(key.len(), old))
}

/// Move the record of `oid` at `tid` and its blob record into
/// `pack_kept` in `txn`, in one frame with the pack tid `pack`, as
/// `frames` write it. The frames inside are the stored frames, byte for
/// byte. The record and the blob record stay in their tables:
/// the caller removes them. Return the change of the bytes of the rows. A
/// missing record is `CorruptTxn`, as a missing index key is for
/// `remove_record`.
pub(super) fn keep(
    txn: &WriteTransaction,
    oid: Oid,
    tid: Tid,
    pack: Tid,
    frames: &Frames,
) -> Result<rows::Change> {
    let key = window::kept_key(oid, tid);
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
    let payload = window::encode_kept(pack, &record, blob.as_deref());
    let frame = new_frame(KeySpace::PackKept, &key, frames, &payload);
    put_kept(txn, &key, &frame)
}

/// Stage the kept revision `key` with its stored frame `frame` in `txn`.
/// Return the change of the bytes of the rows. The quota does not count
/// the blob file of a kept revision (ADR 0066, section 10).
pub(super) fn put_kept(
    txn: &WriteTransaction,
    key: &[u8; 16],
    frame: &[u8],
) -> Result<rows::Change> {
    let mut table = txn.open_table(PACK_KEPT).map_err(backend)?;
    let old = table
        .insert(key, frame)
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::put(key.len(), frame.len(), old))
}

/// Stage the removal of the kept revision `key` in `txn`. Return the
/// change of the bytes of the rows.
pub(super) fn remove_kept(txn: &WriteTransaction, key: &[u8; 16]) -> Result<rows::Change> {
    if !has_table(txn, window::KEPT)? {
        return Ok(rows::Change::default());
    }
    let mut table = txn.open_table(PACK_KEPT).map_err(backend)?;
    let old = table
        .remove(key)
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::removed(key.len(), old))
}

/// Return the marks of `db` from `from` to `to`, at most `limit`: each key
/// with its frame.
pub(super) fn marks(
    db: &Db,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    limit: usize,
) -> Result<Vec<(Bytes, Bytes)>> {
    if limit == 0 || empty(from, to) {
        return Ok(Vec::new());
    }
    let txn = db.begin_read().map_err(backend)?;
    let Some(table) = open_optional(&txn, PACK_MARKS)? else {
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

/// Return the kept revisions of `db` from `from` to `to`, at most `limit`:
/// each key with its frame.
pub(super) fn kept(
    db: &Db,
    from: Bound<&[u8; 16]>,
    to: Bound<&[u8; 16]>,
    limit: usize,
) -> Result<Vec<([u8; 16], Bytes)>> {
    let backwards = match (from, to) {
        (Bound::Included(from), Bound::Included(to)) => from > to,
        (Bound::Included(from) | Bound::Excluded(from), Bound::Excluded(to))
        | (Bound::Excluded(from), Bound::Included(to)) => from >= to,
        _ => false,
    };
    if limit == 0 || backwards {
        return Ok(Vec::new());
    }
    let txn = db.begin_read().map_err(backend)?;
    let Some(table) = open_optional(&txn, PACK_KEPT)? else {
        return Ok(Vec::new());
    };
    let mut rows = Vec::new();
    for entry in table.range((from, to)).map_err(backend)? {
        let (key, value) = entry.map_err(backend)?;
        rows.push((*key.value(), value.value().to_vec()));
        if rows.len() == limit {
            break;
        }
    }
    Ok(rows)
}

/// Return the stored frame of the kept revision of `oid` at `tid` in the
/// snapshot `txn`, or `None`.
pub(super) fn kept_of(txn: &redb::ReadTransaction, oid: Oid, tid: Tid) -> Result<Option<Bytes>> {
    let Some(table) = open_optional(txn, PACK_KEPT)? else {
        return Ok(None);
    };
    let value = table.get(&window::kept_key(oid, tid)).map_err(backend)?;
    Ok(value.map(|value| value.value().to_vec()))
}

/// Tell if `db` has the table `pack_marks`.
pub(super) fn has_marks(db: &Db) -> Result<bool> {
    let txn = db.begin_read().map_err(backend)?;
    Ok(open_optional(&txn, PACK_MARKS)?.is_some())
}

/// Write `bytes` as the stored frame of `key` in `pack_marks`, or in
/// `pack_kept` when `kept` is true, or remove the row when `bytes` is
/// `None`, in `txn`. Only the test hook calls it.
#[cfg(feature = "testing")]
pub(super) fn write_stored(
    txn: &WriteTransaction,
    kept: bool,
    key: &[u8],
    bytes: Option<&[u8]>,
) -> Result<()> {
    if kept {
        let key: [u8; 16] = key
            .try_into()
            .map_err(|_| ZoeError::Backend("a key of pack_kept is 16 bytes".into()))?;
        let mut table = txn.open_table(PACK_KEPT).map_err(backend)?;
        match bytes {
            Some(bytes) => table.insert(&key, bytes).map(drop),
            None => table.remove(&key).map(drop),
        }
        .map_err(backend)
    } else {
        let mut table = txn.open_table(PACK_MARKS).map_err(backend)?;
        match bytes {
            Some(bytes) => table.insert(key, bytes).map(drop),
            None => table.remove(key).map(drop),
        }
        .map_err(backend)
    }
}

/// Return the pack tid, the record frame and the blob frame of the kept
/// revision `frame`, a stored frame of `pack_kept` under the key of `oid`
/// at `tid`, read as `frames` read it. A frame that fails gives
/// `corrupt`.
pub(crate) fn split_kept(
    oid: Oid,
    tid: Tid,
    frame: &[u8],
    frames: &Frames,
    corrupt: ZoeError,
) -> Result<(Tid, Bytes, Option<Bytes>)> {
    let key = window::kept_key(oid, tid);
    let row = format!("kept revision of oid {oid:?}, tid {tid:?}");
    let outer = match frames.decode(KeySpace::PackKept, &key, frame) {
        Ok(outer) => outer,
        Err(e) => return Err(super::refused(e, &row, corrupt)),
    };
    let Some((pack, record, blob)) = window::decode_kept(&outer.data) else {
        return Err(corrupt);
    };
    Ok((pack, record.to_vec(), blob.map(<[u8]>::to_vec)))
}
