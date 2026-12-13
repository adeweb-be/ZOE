//! The table of the vectors in the redb backend (prototype of the spike of
//! the passages).
//!
//! `vectors` holds one frame for each passage of a text delta and each
//! model, under the keys of `format::vectors::vector_key`. The first put
//! creates the table. A write of the vectors is a redb write of its own,
//! with no sync, outside the commit sequencer, as a write of the
//! derivations.

use std::ops::Bound::{self, Excluded, Included, Unbounded};

use redb::{ReadableTable, TableDefinition, WriteTransaction};

use super::text::TEXT_DELTAS;
use super::{Db, backend, open_optional};
use crate::backend::{Bytes, VectorWrite};
use crate::error::{Result, ZoeError};
use crate::format::{Frames, KeySpace, text, vectors};

/// The vectors of the passages of the text deltas.
pub(crate) const VECTORS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("vectors");

/// The text deltas of the backlog of the write-ahead log, which a put
/// reads beside the tables.
pub(crate) trait TextBacklog {
    /// Return the frame of the delta `key` in the backlog, or `None`.
    fn delta(&self, key: &[u8]) -> Option<Vec<u8>>;
}

/// The backlog of a store without a write-ahead log.
pub(crate) struct NoTextBacklog;

impl TextBacklog for NoTextBacklog {
    fn delta(&self, _: &[u8]) -> Option<Vec<u8>> {
        None
    }
}

/// Return the first key after every key that starts with `prefix`.
fn after(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut next = prefix.to_vec();
    while let Some(last) = next.pop() {
        if last < u8::MAX {
            next.push(last + 1);
            return Some(next);
        }
    }
    None
}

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
        .any(|table| redb::TableHandle::name(&table) == "vectors"))
}

/// Return the keys of `txn` from `from` to `to` that `keep` accepts, at
/// most `limit` of them.
fn keys(
    txn: &WriteTransaction,
    (from, to): (Bound<Vec<u8>>, Bound<Vec<u8>>),
    limit: usize,
    mut keep: impl FnMut(&[u8]) -> bool,
) -> Result<Vec<Vec<u8>>> {
    if !has_table(txn)? {
        return Ok(Vec::new());
    }
    let table = txn.open_table(VECTORS).map_err(backend)?;
    let range = (
        from.as_ref().map(Vec::as_slice),
        to.as_ref().map(Vec::as_slice),
    );
    let mut found = Vec::new();
    for entry in table.range::<&[u8]>(range).map_err(backend)? {
        let (key, _) = entry.map_err(backend)?;
        if keep(key.value()) {
            found.push(key.value().to_vec());
            if found.len() >= limit {
                break;
            }
        }
    }
    Ok(found)
}

/// Remove `keys` from `vectors` of `txn`. Return the change in the bytes
/// of the rows.
fn remove(txn: &WriteTransaction, keys: &[Vec<u8>]) -> Result<i64> {
    if keys.is_empty() {
        return Ok(0);
    }
    let mut table = txn.open_table(VECTORS).map_err(backend)?;
    let mut change = 0;
    for key in keys {
        let old = table
            .remove(key.as_slice())
            .map_err(backend)?
            .map(|old| old.value().len());
        change += super::rows::removed(key.len(), old);
    }
    Ok(change)
}

/// Remove every row of `txn` whose key starts with `prefix`. Return the
/// number of rows removed and the change in the bytes of the rows.
pub(super) fn remove_prefixed(txn: &WriteTransaction, prefix: &[u8]) -> Result<(u64, i64)> {
    let doomed = keys(txn, prefixed(prefix), usize::MAX, |_| true)?;
    let change = remove(txn, &doomed)?;
    Ok((doomed.len() as u64, change))
}

/// Return the text of the delta frame `frame` of `key`, or the error of a
/// put of a missing delta.
fn delta_text(frames: &Frames, key: &[u8], frame: &[u8]) -> Result<String> {
    let decoded = frames
        .decode(KeySpace::TextDeltas, key, frame)
        .map_err(|_| crate::text::corrupt_key(key))?;
    match text::decode_payload(&decoded.data) {
        Ok(Some((_, text))) => Ok(text.to_owned()),
        Ok(None) => Err(ZoeError::InvalidVector("the delta is an unindex")),
        Err(()) => Err(crate::text::corrupt_key(key)),
    }
}

/// Stage `write` in `txn`. Return the number of rows that it removed and
/// the change in the bytes of the rows.
pub(super) fn stage(
    txn: &WriteTransaction,
    write: &VectorWrite<'_>,
    backlog: &dyn TextBacklog,
    frames: &Frames,
) -> Result<(u64, i64)> {
    match write {
        VectorWrite::Put { delta, model, rows } => {
            let frame = {
                let deltas = txn.open_table(TEXT_DELTAS).map_err(backend)?;
                let stored = deltas
                    .get(*delta)
                    .map_err(backend)?
                    .map(|v| v.value().to_vec());
                stored.or_else(|| backlog.delta(delta))
            };
            let Some(frame) = frame else {
                return Err(ZoeError::NoDelta);
            };
            let text = delta_text(frames, delta, &frame)?;
            for (_, _, start, end) in rows.iter() {
                let (start, end) = (*start as usize, *end as usize);
                if end > text.len() || !text.is_char_boundary(start) || !text.is_char_boundary(end)
                {
                    return Err(ZoeError::InvalidVector("a passage is outside its text"));
                }
            }
            let prefix = vectors::model_prefix(delta, model);
            let (removed, mut change) = remove_prefixed(txn, &prefix)?;
            let mut table = txn.open_table(VECTORS).map_err(backend)?;
            for (key, frame, _, _) in rows.iter() {
                let old = table
                    .insert(key.as_slice(), frame.as_slice())
                    .map_err(backend)?
                    .map(|old| old.value().len());
                change += super::rows::put(key.len(), frame.len(), old);
            }
            Ok((removed, change))
        }
        VectorWrite::Drop { model, limit } => {
            let doomed = keys(txn, (Unbounded, Unbounded), *limit, |key| {
                vectors::delta_len(key)
                    .and_then(|len| vectors::split_key(key, len))
                    .is_some_and(|(_, m, _)| m == *model)
            })?;
            let change = remove(txn, &doomed)?;
            Ok((doomed.len() as u64, change))
        }
    }
}

/// Return the rows of `vectors` from `from` to `to`, at most `limit`, from
/// one snapshot.
pub(super) fn rows(
    db: &Db,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    limit: usize,
) -> Result<Vec<(Bytes, Bytes)>> {
    let txn = db.begin_read().map_err(backend)?;
    let Some(table) = open_optional(&txn, VECTORS)? else {
        return Ok(Vec::new());
    };
    if limit == 0 || super::derivation::empty(from, to) {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in table.range::<&[u8]>((from, to)).map_err(backend)? {
        let (key, value) = entry.map_err(backend)?;
        out.push((key.value().to_vec(), value.value().to_vec()));
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}
