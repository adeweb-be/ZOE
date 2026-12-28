//! The table of the derivations in the redb backend (ADR 0064, sections 6
//! to 8; ADR 0067).
//!
//! `derivations` holds the parts of the values, one frame each, under the
//! keys of `format::outbox::derivation_key`. The first put creates the
//! table, so a store that never takes a put has none. A write of the
//! derivations is a redb write of its own, with no sync, outside the
//! commit sequencer: the next durable commit of the store makes it
//! durable. It does not mark the tables unsynced, so the next commit
//! batch still goes to the log.

use std::collections::BTreeMap;
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use redb::{ReadableTable, WriteTransaction};

use super::declared::tables::DERIVATIONS;
use super::{Db, RECORDS, backend, open_optional, refused, rows};
use crate::backend::{Bytes, DerivationWrite};
use crate::error::{Result, ZoeError};
use crate::format::{self, Frames, KeySpace, outbox};
use crate::types::{Oid, Tid};

/// The records and the deltas of the backlog of the write-ahead log, which
/// a put reads beside the tables.
pub(crate) trait Backlog {
    /// Tell if the backlog holds the record of `oid` at `tid`: `Some(true)`
    /// for a deletion, `Some(false)` for another record, `None` when the
    /// backlog does not hold it. A frame that fails its checksum is
    /// `CorruptRecord`.
    fn record(&self, oid: Oid, tid: Tid) -> Result<Option<bool>>;

    /// Return the tid of the first record of `oid` after `tid` in the
    /// backlog.
    fn next_after(&self, oid: Oid, tid: Tid) -> Option<Tid>;

    /// Return the stored frame of the delta `key`, a key of `text_deltas`,
    /// when the backlog holds it. A put of vectors reads it.
    fn text(&self, key: &[u8]) -> Option<Bytes>;
}

/// The backlog of a store without a write-ahead log: it holds no record.
pub(crate) struct NoBacklog;

impl Backlog for NoBacklog {
    fn record(&self, _: Oid, _: Tid) -> Result<Option<bool>> {
        Ok(None)
    }

    fn next_after(&self, _: Oid, _: Tid) -> Option<Tid> {
        None
    }

    fn text(&self, _: &[u8]) -> Option<Bytes> {
        None
    }
}

/// Return the first key after every key that starts with `prefix`, or
/// `None` when no key comes after them.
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
    let end = after(prefix).map_or(Unbounded, Excluded);
    (Included(prefix.to_vec()), end)
}

/// Return the keys of `txn` from `from` to `to` that `keep` accepts.
fn keys(
    txn: &WriteTransaction,
    (from, to): (Bound<Vec<u8>>, Bound<Vec<u8>>),
    mut keep: impl FnMut(&[u8]) -> bool,
) -> Result<Vec<Vec<u8>>> {
    let table = txn.open_table(DERIVATIONS).map_err(backend)?;
    let mut found = Vec::new();
    let range = (
        from.as_ref().map(Vec::as_slice),
        to.as_ref().map(Vec::as_slice),
    );
    for entry in table.range(range).map_err(backend)? {
        let (key, _) = entry.map_err(backend)?;
        if keep(key.value()) {
            found.push(key.value().to_vec());
        }
    }
    Ok(found)
}

/// Remove `keys` from the table of `txn`. Return the change of the bytes
/// of the rows.
fn remove(txn: &WriteTransaction, keys: &[Vec<u8>]) -> Result<rows::Change> {
    let mut table = txn.open_table(DERIVATIONS).map_err(backend)?;
    let mut change = rows::Change::default();
    for key in keys {
        let old = table
            .remove(key.as_slice())
            .map_err(backend)?
            .map(|old| old.value().len());
        change += rows::removed(key.len(), old);
    }
    Ok(change)
}

/// Return the number of values that `keys`, in key order, hold: the keys
/// of one value differ only in the number of the part.
fn values(keys: &[Vec<u8>]) -> u64 {
    let mut count = 0;
    let mut last: Option<&[u8]> = None;
    for key in keys {
        let value = &key[..key.len().saturating_sub(4)];
        if last != Some(value) {
            count += 1;
            last = Some(value);
        }
    }
    count
}

/// The store of a write of the derivations: how it reads its frames (the
/// branch id and the seal), and the fork tid of an overlay.
#[derive(Clone, Copy)]
pub(super) struct Writer<'a> {
    pub(super) frames: &'a Frames,
    pub(super) fork_tid: Option<Tid>,
}

/// Check, in `txn`, that the record of `oid` at `tid` exists and is not a
/// deletion, in `records` or else in `backlog`. Else fail with `NoRecord`.
/// An overlay holds no record at or before its fork tid: the fork checks
/// such a record in its base before this write (ADR 0063).
///
/// The write holds the single writer of redb, so no slice of the fold and
/// no pack batch commits during it. A record of the backlog is not in the
/// tables yet, so no pack can remove it before this write commits.
fn check_record(
    txn: &WriteTransaction,
    backlog: &dyn Backlog,
    writer: Writer<'_>,
    oid: Oid,
    tid: Tid,
) -> Result<()> {
    if writer.fork_tid.is_some_and(|fork_tid| tid <= fork_tid) {
        return Ok(());
    }
    let key = format::record_key(oid, tid);
    let stored = {
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let value = records.get(&key).map_err(backend)?;
        value.map(|value| value.value().to_vec())
    };
    let deletion = match stored {
        Some(bytes) => {
            let frame = writer
                .frames
                .decode(KeySpace::Records, &key, &bytes)
                .map_err(|e| {
                    refused(
                        e,
                        &format!("record of oid {oid:?}, tid {tid:?}"),
                        ZoeError::CorruptRecord { oid, tid },
                    )
                })?;
            frame.data.is_empty()
        }
        None => match backlog.record(oid, tid)? {
            Some(deletion) => deletion,
            None => return Err(ZoeError::NoRecord { oid, tid }),
        },
    };
    if deletion {
        return Err(ZoeError::NoRecord { oid, tid });
    }
    Ok(())
}

/// Return the tid of the first record of `oid` after `tid`, in
/// `records` of `txn` or in `backlog`.
fn next_record(
    txn: &WriteTransaction,
    backlog: &dyn Backlog,
    oid: Oid,
    tid: Tid,
) -> Result<Option<Tid>> {
    let from_log = backlog.next_after(oid, tid);
    if tid == Tid::MAX {
        return Ok(from_log);
    }
    let start = format::record_key(oid, Tid(tid.0 + 1));
    let end = format::record_key(oid, Tid::MAX);
    let records = txn.open_table(RECORDS).map_err(backend)?;
    let mut scan = records.range(&start..=&end).map_err(backend)?;
    let from_tables = match scan.next() {
        Some(entry) => {
            let (key, _) = entry.map_err(backend)?;
            let (key_oid, key_tid) = format::split_record_key(key.value());
            // A damaged branch page can give a key outside the scan: such a
            // key names no next record, so the value stays.
            (key_oid == oid && key_tid > tid).then_some(key_tid)
        }
        None => None,
    };
    Ok(match (from_tables, from_log) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    })
}

/// Stage `write` in `txn` of the store `writer`. Return the number of
/// values that it removed and the change of the bytes of the rows.
pub(super) fn stage(
    txn: &WriteTransaction,
    write: &DerivationWrite<'_>,
    backlog: &dyn Backlog,
    writer: Writer<'_>,
) -> Result<(u64, rows::Change)> {
    match *write {
        DerivationWrite::Put {
            oid,
            tid,
            kind,
            prefix,
            parts,
            dead_before,
            before_commit,
        } => {
            check_record(txn, backlog, writer, oid, tid)?;
            let mut change = remove(txn, &keys(txn, prefixed(prefix), |_| true)?)?;
            {
                let mut table = txn.open_table(DERIVATIONS).map_err(backend)?;
                for (key, frame) in parts {
                    let old = table
                        .insert(key.as_slice(), frame.as_slice())
                        .map_err(backend)?
                        .map(|old| old.value().len());
                    change += rows::put(key.len(), frame.len(), old);
                }
            }
            let mut removed = 0;
            if let Some(dead_before) = dead_before {
                let (count, more) = retain(txn, backlog, oid, tid, kind, dead_before)?;
                removed += count;
                change += more;
            }
            if let Some(hook) = before_commit {
                hook();
            }
            Ok((removed, change))
        }
        DerivationWrite::Delete { .. } | DerivationWrite::Drop { .. } if !has_table(txn)? => {
            // A store without the table keeps none: the write creates none.
            Ok((0, rows::Change::default()))
        }
        DerivationWrite::Delete { prefix } => {
            let found = keys(txn, prefixed(prefix), |_| true)?;
            Ok((values(&found), remove(txn, &found)?))
        }
        DerivationWrite::Drop { kind, limit } => {
            let mut taken = 0;
            let mut last: Option<Vec<u8>> = None;
            let found = keys(txn, (Unbounded, Unbounded), |key| {
                let Some(parsed) = outbox::split_derivation_key(key) else {
                    return false;
                };
                if parsed.kind != kind {
                    return false;
                }
                let value = &key[..key.len() - 4];
                if last.as_deref() != Some(value) {
                    if taken == limit {
                        return false;
                    }
                    taken += 1;
                    last = Some(value.to_vec());
                }
                true
            })?;
            Ok((values(&found), remove(txn, &found)?))
        }
    }
}

/// Remove, in `txn`, each value of `oid` and `kind` of a tid other than
/// `tid` whose next record of `oid` is before `dead_before`: its death is
/// older than the retention of its kind (ADR 0064, section 8). A key that
/// does not parse stays, as evidence. Return the number of values and the
/// change of the bytes of the rows.
fn retain(
    txn: &WriteTransaction,
    backlog: &dyn Backlog,
    oid: Oid,
    tid: Tid,
    kind: &str,
    dead_before: Tid,
) -> Result<(u64, rows::Change)> {
    let candidates = keys(txn, prefixed(&oid.0.to_be_bytes()), |key| {
        outbox::split_derivation_key(key)
            .is_some_and(|parsed| parsed.kind == kind && parsed.tid != tid)
    })?;
    let mut deaths: BTreeMap<Tid, Option<Tid>> = BTreeMap::new();
    let mut dead = Vec::new();
    for key in candidates {
        let Some(parsed) = outbox::split_derivation_key(&key) else {
            continue;
        };
        let death = match deaths.get(&parsed.tid) {
            Some(death) => *death,
            None => {
                let death = next_record(txn, backlog, oid, parsed.tid)?;
                deaths.insert(parsed.tid, death);
                death
            }
        };
        if death.is_some_and(|death| death < dead_before) {
            dead.push(key);
        }
    }
    Ok((values(&dead), remove(txn, &dead)?))
}

/// Stage the removal of every part of every value of the record of `oid`
/// at `tid` in `txn`. Return the number of values and the change of the
/// bytes of the rows. A store without the table removes nothing.
pub(super) fn remove_record_values(
    txn: &WriteTransaction,
    oid: Oid,
    tid: Tid,
) -> Result<(u64, rows::Change)> {
    if !has_table(txn)? {
        return Ok((0, rows::Change::default()));
    }
    let found = keys(txn, prefixed(&format::record_key(oid, tid)), |_| true)?;
    Ok((values(&found), remove(txn, &found)?))
}

/// Tell if `txn` has the table `derivations`.
fn has_table(txn: &WriteTransaction) -> Result<bool> {
    Ok(txn
        .list_tables()
        .map_err(backend)?
        .any(|table| redb::TableHandle::name(&table) == outbox::DERIVATIONS))
}

/// Return the parts from `from` to `to` of `db`, at most `limit`, as
/// `Backend::derivation_rows` tells.
pub(super) fn rows_of(
    db: &Db,
    from: Bound<&[u8]>,
    to: Bound<&[u8]>,
    reverse: bool,
    limit: usize,
) -> Result<Vec<(Bytes, Bytes)>> {
    if limit == 0 || empty(from, to) {
        return Ok(Vec::new());
    }
    let txn = db.begin_read().map_err(backend)?;
    let Some(table) = open_optional(&txn, DERIVATIONS)? else {
        return Ok(Vec::new());
    };
    let range = table.range((from, to)).map_err(backend)?;
    let scan: Box<dyn Iterator<Item = _>> = if reverse {
        Box::new(range.rev())
    } else {
        Box::new(range)
    };
    let mut rows = Vec::new();
    for entry in scan {
        let (key, value) = entry.map_err(backend)?;
        rows.push((key.value().to_vec(), value.value().to_vec()));
        if rows.len() == limit {
            break;
        }
    }
    Ok(rows)
}

/// Tell if no key can be inside the bounds `from` and `to`. redb panics on
/// a range whose start is after its end.
pub(super) fn empty(from: Bound<&[u8]>, to: Bound<&[u8]>) -> bool {
    match (from, to) {
        (Included(from), Included(to)) => from > to,
        (Included(from) | Excluded(from), Excluded(to)) | (Excluded(from), Included(to)) => {
            from >= to
        }
        _ => false,
    }
}

/// Tell if `db` has the table `derivations`.
pub(super) fn has(db: &Db) -> Result<bool> {
    let txn = db.begin_read().map_err(backend)?;
    Ok(open_optional(&txn, DERIVATIONS)?.is_some())
}

/// Write `bytes` as the stored frame of the part `key`, or remove the part
/// when `bytes` is `None`, in `txn`. Only the test hook calls it.
#[cfg(feature = "testing")]
pub(super) fn write_stored(txn: &WriteTransaction, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
    let mut table = txn.open_table(DERIVATIONS).map_err(backend)?;
    match bytes {
        Some(bytes) => table.insert(key, bytes).map(drop),
        None => table.remove(key).map(drop),
    }
    .map_err(backend)
}
