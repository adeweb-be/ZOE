//! The table of the vectors in the redb backend (ADR 0071, sections 3, 4,
//! 7 and 8).
//!
//! `vectors` holds one frame for each passage of a text delta and a
//! model, under the keys of `format::vectors`. The first put creates the
//! table, so a store that never takes a put has none. A put and a drop are
//! each a redb write of its own, with no sync, outside the commit
//! sequencer: the next durable commit of the store makes them durable.
//! They do not mark the tables unsynced, so the next commit batch still
//! goes to the log.
//!
//! redb has one writer. A commit batch that goes to the log does not take
//! it, so it does not wait for a put. A direct batch, a slice of the fold
//! and a pack batch wait for the end of the put that runs.

use std::ops::Bound::{self, Excluded, Included, Unbounded};

use redb::{ReadableTable, WriteTransaction};

use super::declared::tables::VECTORS;
use super::derivation::{Backlog, Writer, empty};
use super::text::TEXT_DELTAS;
use super::{Db, backend, open_optional, rows};
use crate::backend::{Bytes, Rows, VectorWrite};
use crate::error::Result;
use crate::format::{text, vectors as stored};
use crate::vectors::{after, check_offsets, delta_text, no_delta};

/// Return the bounds of the keys that start with `prefix`.
fn prefixed(prefix: &[u8]) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    (
        Included(prefix.to_vec()),
        after(prefix).map_or(Unbounded, Excluded),
    )
}

/// Tell if `txn` has the table `vectors`.
fn has_table(txn: &WriteTransaction) -> Result<bool> {
    Ok(txn
        .list_tables()
        .map_err(backend)?
        .any(|table| redb::TableHandle::name(&table) == stored::VECTORS))
}

/// Check, in `txn`, that the delta `delta` exists in `text_deltas` or in
/// `backlog`, that it is a text delta with a text, and that `offsets` fall
/// inside its text. An overlay holds no delta at or before its fork tid:
/// the fork checks such a delta in its base before this write (ADR 0063).
///
/// The write holds the single writer of redb, so no slice of the fold and
/// no pack batch commits during it. A delta of the backlog is not in the
/// tables yet, so no pack can remove it before this write commits.
fn check_delta(
    txn: &WriteTransaction,
    backlog: &dyn Backlog,
    writer: Writer<'_>,
    delta: &[u8],
    offsets: &[(u32, u32)],
) -> Result<()> {
    let tid = text::key_tid(delta).ok_or_else(|| no_delta(delta))?;
    if writer.fork_tid.is_some_and(|fork_tid| tid <= fork_tid) {
        return Ok(());
    }
    let stored = {
        let deltas = txn.open_table(TEXT_DELTAS).map_err(backend)?;
        let value = deltas.get(delta).map_err(backend)?;
        value.map(|value| value.value().to_vec())
    };
    let frame = match stored {
        Some(frame) => frame,
        None => backlog.text(delta).ok_or_else(|| no_delta(delta))?,
    };
    let text = delta_text(delta, &frame, writer.frames)?;
    check_offsets(&text, offsets)
}

/// Remove, from the table of `txn`, every row from `from` to `to`. Return
/// the number of rows and the change of the bytes of the rows.
fn remove_range(
    txn: &WriteTransaction,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
) -> Result<(u64, u64, rows::Change)> {
    if empty(from, to) {
        return Ok((0, 0, rows::Change::default()));
    }
    let mut table = txn.open_table(VECTORS).map_err(backend)?;
    let keys: Vec<Bytes> = {
        let mut keys = Vec::new();
        for entry in table.range((from, to)).map_err(backend)? {
            let (key, _) = entry.map_err(backend)?;
            keys.push(key.value().to_vec());
        }
        keys
    };
    let (mut count, mut bytes) = (0, 0);
    let mut change = rows::Change::default();
    for key in &keys {
        let old = table
            .remove(key.as_slice())
            .map_err(backend)?
            .map(|old| old.value().len());
        count += 1;
        bytes += old.unwrap_or(0) as u64;
        change += rows::removed(key.len(), old);
    }
    Ok((count, bytes, change))
}

/// Stage the removal of every row of the delta `delta`, a key of
/// `text_deltas`, in `txn`: the rows whose key starts with it. A store
/// without the table has none. Return the number of rows, the bytes of
/// their frames and the change of the bytes of the rows.
pub(super) fn remove_of_delta(
    txn: &WriteTransaction,
    delta: &[u8],
) -> Result<(u64, u64, rows::Change)> {
    if !has_table(txn)? {
        return Ok((0, 0, rows::Change::default()));
    }
    let (from, to) = prefixed(delta);
    remove_range(txn, as_slice(&from), as_slice(&to))
}

/// Return the borrowed bound of `bound`.
fn as_slice(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    bound.as_ref().map(Vec::as_slice)
}

/// Stage `write` in `txn` of the store `writer`. Return the rows that it
/// removed, the key of the last row that a drop read, and the change of
/// the bytes of the rows.
pub(super) fn stage(
    txn: &WriteTransaction,
    write: &VectorWrite<'_>,
    backlog: &dyn Backlog,
    writer: Writer<'_>,
) -> Result<(u64, Option<Bytes>, rows::Change)> {
    match *write {
        VectorWrite::Put {
            delta,
            prefix,
            offsets,
            rows: new_rows,
            before_commit,
        } => {
            check_delta(txn, backlog, writer, delta, offsets)?;
            let mut removed = 0;
            let mut change = rows::Change::default();
            // A put with no row creates no table.
            if !new_rows.is_empty() || has_table(txn)? {
                let (from, to) = prefixed(prefix);
                let (count, _, more) = remove_range(txn, as_slice(&from), as_slice(&to))?;
                removed += count;
                change += more;
                let mut table = txn.open_table(VECTORS).map_err(backend)?;
                for (key, frame) in new_rows {
                    let old = table
                        .insert(key.as_slice(), frame.as_slice())
                        .map_err(backend)?
                        .map(|old| old.value().len());
                    change += rows::put(key.len(), frame.len(), old);
                }
            }
            if let Some(hook) = before_commit {
                hook();
            }
            Ok((removed, None, change))
        }
        VectorWrite::Drop { .. } if !has_table(txn)? => Ok((0, None, rows::Change::default())),
        VectorWrite::Drop {
            catalog,
            models,
            indexes,
            after: start,
            limit,
            read,
        } => {
            let first = catalog.0.to_be_bytes();
            let from = match start {
                Some(start) if start >= &first[..] => Excluded(start),
                _ => Included(&first[..]),
            };
            let end = after(&first);
            let to = end.as_deref().map_or(Unbounded, Excluded);
            if empty(from, to) {
                return Ok((0, None, rows::Change::default()));
            }
            let mut doomed: Vec<Bytes> = Vec::new();
            let mut last: Option<Bytes> = None;
            {
                let table = txn.open_table(VECTORS).map_err(backend)?;
                for entry in table.range((from, to)).map_err(backend)?.take(read) {
                    let (key, _) = entry.map_err(backend)?;
                    let key = key.value();
                    // A key that does not parse stays, as evidence.
                    if let Some(parsed) = stored::split_key(key)
                        && (!models.contains(&parsed.model) || !indexes.contains(&parsed.index))
                    {
                        doomed.push(key.to_vec());
                    }
                    last = Some(key.to_vec());
                    if doomed.len() == limit {
                        break;
                    }
                }
            }
            let mut table = txn.open_table(VECTORS).map_err(backend)?;
            let mut change = rows::Change::default();
            for key in &doomed {
                let old = table
                    .remove(key.as_slice())
                    .map_err(backend)?
                    .map(|old| old.value().len());
                change += rows::removed(key.len(), old);
            }
            Ok((doomed.len() as u64, last, change))
        }
    }
}

/// Return the rows from `from` to `to` of `db`, at most `limit`, as
/// `Backend::vector_rows` tells.
pub(super) fn rows_of(
    db: &Db,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    limit: usize,
) -> Result<Vec<(Bytes, Bytes)>> {
    if limit == 0 || empty(from, to) {
        return Ok(Vec::new());
    }
    let txn = db.begin_read().map_err(backend)?;
    let Some(table) = open_optional(&txn, VECTORS)? else {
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

/// Return the rows of `text_deltas` and the rows of `vectors` from `from`
/// to `to` of `db`, from one read transaction.
pub(super) fn deltas_and_rows(
    db: &Db,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
) -> Result<(Rows, Rows)> {
    if empty(from, to) {
        return Ok((Vec::new(), Vec::new()));
    }
    let txn = db.begin_read().map_err(backend)?;
    let mut deltas = Vec::new();
    if let Some(table) = open_optional(&txn, TEXT_DELTAS)? {
        for entry in table.range((from, to)).map_err(backend)? {
            let (key, value) = entry.map_err(backend)?;
            deltas.push((key.value().to_vec(), value.value().to_vec()));
        }
    }
    let mut rows = Vec::new();
    if let Some(table) = open_optional(&txn, VECTORS)? {
        for entry in table.range((from, to)).map_err(backend)? {
            let (key, value) = entry.map_err(backend)?;
            rows.push((key.value().to_vec(), value.value().to_vec()));
        }
    }
    Ok((deltas, rows))
}

/// Tell if `db` has the table `vectors`.
pub(super) fn has(db: &Db) -> Result<bool> {
    let txn = db.begin_read().map_err(backend)?;
    Ok(open_optional(&txn, VECTORS)?.is_some())
}
