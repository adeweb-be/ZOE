//! The tables of the outbox in the redb backend (ADR 0064, sections 1 to 5;
//! ADR 0067).
//!
//! `outbox` holds the messages, one frame each, under the keys of
//! `format::outbox::message_key`. `outbox_consumers` holds the consumers,
//! one frame each, under the keys of `format::outbox::consumer_key`. The
//! first message creates `outbox`, and the first subscribe creates
//! `outbox_consumers`, so a store that never uses the outbox has neither.
//! A read or a removal in a write transaction creates no table.

use std::ops::Bound;

use redb::{ReadableTable, TableDefinition, WriteTransaction};

use super::declared::tables::{OUTBOX, OUTBOX_CONSUMERS};
use super::derivation::empty;
use super::write::new_frame;
use super::{Db, backend, open_optional, rows};
use crate::backend::Bytes;
use crate::error::Result;
use crate::format::{self, Compression, KeySpace, outbox};
use crate::types::Tid;

/// A table of the outbox: its keys and its frames are bytes.
type Table = TableDefinition<'static, &'static [u8], &'static [u8]>;

/// Tell if `txn` has the table `name`.
fn has_table(txn: &WriteTransaction, name: &str) -> Result<bool> {
    Ok(txn
        .list_tables()
        .map_err(backend)?
        .any(|table| redb::TableHandle::name(&table) == name))
}

/// Stage the message `key` with `payload` in `txn`, in a frame with the
/// branch id `branch`, encoded with `compression`. Return the change of
/// the bytes of the rows.
pub(super) fn put(
    txn: &WriteTransaction,
    key: &[u8],
    payload: &[u8],
    branch: u32,
    compression: Compression,
) -> Result<i64> {
    let frame = format::encode_frame_with(
        KeySpace::Outbox,
        key,
        branch,
        Tid::ZERO,
        payload,
        compression,
    );
    put_frame(txn, key, &frame)
}

/// Stage the message `key` with its stored frame `frame` in `txn`. Return
/// the change of the bytes of the rows.
pub(super) fn put_frame(txn: &WriteTransaction, key: &[u8], frame: &[u8]) -> Result<i64> {
    let mut table = txn.open_table(OUTBOX).map_err(backend)?;
    let old = table
        .insert(key, frame)
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::put(key.len(), frame.len(), old))
}

/// Return the keys of `outbox` in `txn` from `from` to `to`, at most
/// `limit`.
pub(super) fn keys(
    txn: &WriteTransaction,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    limit: usize,
) -> Result<Vec<Bytes>> {
    if limit == 0 || empty(from, to) || !has_table(txn, outbox::MESSAGES)? {
        return Ok(Vec::new());
    }
    let table = txn.open_table(OUTBOX).map_err(backend)?;
    let mut keys = Vec::new();
    for entry in table.range::<&[u8]>((from, to)).map_err(backend)? {
        let (key, _) = entry.map_err(backend)?;
        keys.push(key.value().to_vec());
        if keys.len() == limit {
            break;
        }
    }
    Ok(keys)
}

/// Stage the removal of the message `key` in `txn`. Return the change of
/// the bytes of the rows.
pub(super) fn remove(txn: &WriteTransaction, key: &[u8]) -> Result<i64> {
    remove_row(txn, OUTBOX, outbox::MESSAGES, key).map(|(_, change)| change)
}

/// Return the stored frame of the consumer `key` in `txn`.
pub(super) fn consumer(txn: &WriteTransaction, key: &[u8]) -> Result<Option<Bytes>> {
    if !has_table(txn, outbox::CONSUMERS)? {
        return Ok(None);
    }
    let table = txn.open_table(OUTBOX_CONSUMERS).map_err(backend)?;
    let value = table.get(key).map_err(backend)?;
    Ok(value.map(|value| value.value().to_vec()))
}

/// Return every row of `outbox_consumers` in `txn`.
pub(super) fn consumers(txn: &WriteTransaction) -> Result<Vec<(Bytes, Bytes)>> {
    if !has_table(txn, outbox::CONSUMERS)? {
        return Ok(Vec::new());
    }
    let table = txn.open_table(OUTBOX_CONSUMERS).map_err(backend)?;
    let mut rows = Vec::new();
    for entry in table.iter().map_err(backend)? {
        let (key, value) = entry.map_err(backend)?;
        rows.push((key.value().to_vec(), value.value().to_vec()));
    }
    Ok(rows)
}

/// Stage the consumer `key` with `payload` in `txn`, in a frame with the
/// branch id `branch`. Return the change of the bytes of the rows.
pub(super) fn put_consumer(
    txn: &WriteTransaction,
    key: &[u8],
    payload: &[u8],
    branch: u32,
) -> Result<i64> {
    let frame = new_frame(KeySpace::OutboxConsumers, key, branch, payload);
    let mut table = txn.open_table(OUTBOX_CONSUMERS).map_err(backend)?;
    let old = table
        .insert(key, frame.as_slice())
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::put(key.len(), frame.len(), old))
}

/// Stage the removal of the consumer `key` in `txn`. Return true when the
/// row existed, and the change of the bytes of the rows.
pub(super) fn remove_consumer(txn: &WriteTransaction, key: &[u8]) -> Result<(bool, i64)> {
    remove_row(txn, OUTBOX_CONSUMERS, outbox::CONSUMERS, key)
}

/// Stage the removal of `key` from the table `definition` of `txn`, whose
/// name is `name`. A store without the table removes nothing.
fn remove_row(
    txn: &WriteTransaction,
    definition: Table,
    name: &str,
    key: &[u8],
) -> Result<(bool, i64)> {
    if !has_table(txn, name)? {
        return Ok((false, 0));
    }
    let mut table = txn.open_table(definition).map_err(backend)?;
    let old = table
        .remove(key)
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok((old.is_some(), rows::removed(key.len(), old)))
}

/// Return the rows of the table `definition` of `db` from `from` to `to`,
/// at most `limit`: each key with its frame, or with no bytes when
/// `frames` is false.
fn rows_of(
    db: &Db,
    definition: Table,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    limit: usize,
    frames: bool,
) -> Result<Vec<(Bytes, Bytes)>> {
    if limit == 0 || empty(from, to) {
        return Ok(Vec::new());
    }
    let txn = db.begin_read().map_err(backend)?;
    let Some(table) = open_optional(&txn, definition)? else {
        return Ok(Vec::new());
    };
    let mut rows = Vec::new();
    for entry in table.range::<&[u8]>((from, to)).map_err(backend)? {
        let (key, value) = entry.map_err(backend)?;
        let frame = if frames {
            value.value().to_vec()
        } else {
            Vec::new()
        };
        rows.push((key.value().to_vec(), frame));
        if rows.len() == limit {
            break;
        }
    }
    Ok(rows)
}

/// Return the messages of `db` from `from` to `to`, as
/// `Backend::outbox_rows` tells for the tables.
pub(super) fn messages(
    db: &Db,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    limit: usize,
    frames: bool,
) -> Result<Vec<(Bytes, Bytes)>> {
    rows_of(db, OUTBOX, from, to, limit, frames)
}

/// Return the consumers of `db` from `from` to `to`, as
/// `Backend::consumer_rows` tells.
pub(super) fn consumer_rows(
    db: &Db,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    limit: usize,
) -> Result<Vec<(Bytes, Bytes)>> {
    rows_of(db, OUTBOX_CONSUMERS, from, to, limit, true)
}

/// Tell if `db` has the table `outbox` or `outbox_consumers`.
pub(super) fn has(db: &Db) -> Result<bool> {
    let txn = db.begin_read().map_err(backend)?;
    Ok(open_optional(&txn, OUTBOX)?.is_some() || open_optional(&txn, OUTBOX_CONSUMERS)?.is_some())
}

/// Write `bytes` as the stored frame of `key` in `outbox`, or in
/// `outbox_consumers` when `consumers` is true, or remove the row when
/// `bytes` is `None`, in `txn`. Only the test hook calls it.
#[cfg(feature = "testing")]
pub(super) fn write_stored(
    txn: &WriteTransaction,
    consumers: bool,
    key: &[u8],
    bytes: Option<&[u8]>,
) -> Result<()> {
    let definition = if consumers { OUTBOX_CONSUMERS } else { OUTBOX };
    let mut table = txn.open_table(definition).map_err(backend)?;
    match bytes {
        Some(bytes) => table.insert(key, bytes).map(drop),
        None => table.remove(key).map(drop),
    }
    .map_err(backend)
}
