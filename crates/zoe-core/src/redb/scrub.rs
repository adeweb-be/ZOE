//! The reads of the scrub in the redb backend: the rows of a table after a
//! key, as they are stored, with the check of their links in the same read
//! transaction.

use std::ops::Bound::{Excluded, Unbounded};
use std::panic::{AssertUnwindSafe, catch_unwind};

use redb::{ReadTransaction, TableDefinition};

use super::declared::tables::{
    DERIVATIONS, OUTBOX, OUTBOX_CONSUMERS, PACK_KEPT, PACK_MARKS, PACK_WINDOW, VECTORS,
};
use super::text::{TEXT_DELTAS, TEXT_TXN};
use super::{
    BLOBS, Db, RECORDS, RedbBackend, SEQUENCES, TXN_OIDS, TXNS, backend, kv, open_optional,
};
use crate::error::{Result, ZoeError};
use crate::format::{self, text, vectors};
use crate::scrub::{Missing, ScanRow, Table};

impl RedbBackend {
    /// Return the rows of `table` after `after`, as `Backend::scrub_rows`
    /// tells.
    pub(super) fn scrub_chunk(
        &self,
        table: Table,
        after: Option<&[u8]>,
        limit: usize,
        bytes: usize,
    ) -> Result<Vec<ScanRow>> {
        chunk(&self.db, table, after, limit.max(1), bytes)
    }
}

/// The bounds of one chunk.
struct Bounds<'a> {
    after: Option<&'a [u8]>,
    limit: usize,
    bytes: usize,
}

/// Read one chunk of `table` in `db`.
fn chunk(
    db: &Db,
    table: Table,
    after: Option<&[u8]>,
    limit: usize,
    bytes: usize,
) -> Result<Vec<ScanRow>> {
    let txn = db.begin_read().map_err(backend)?;
    let bounds = Bounds {
        after,
        limit,
        bytes,
    };
    match table {
        Table::Records => {
            let index = open_optional(&txn, TXN_OIDS)?;
            scan(&txn, RECORDS, &bounds, |key| {
                let (oid, tid) = format::split_record_key(fixed(key)?);
                let indexed = match &index {
                    Some(index) => index
                        .get(&format::txn_oid_key(tid, oid))
                        .map_err(backend)?
                        .is_some(),
                    None => false,
                };
                Ok((!indexed).then_some(Missing::IndexKey))
            })
        }
        Table::Blobs => scan(&txn, BLOBS, &bounds, |_| Ok(None)),
        Table::Txns => scan(&txn, TXNS, &bounds, |_| Ok(None)),
        Table::TxnOids => {
            let records = open_optional(&txn, RECORDS)?;
            let txns = open_optional(&txn, TXNS)?;
            scan(&txn, TXN_OIDS, &bounds, |key| {
                let (tid, oid) = format::split_txn_oid_key(fixed(key)?);
                let has_record = match &records {
                    Some(records) => records
                        .get(&format::record_key(oid, tid))
                        .map_err(backend)?
                        .is_some(),
                    None => false,
                };
                if !has_record {
                    return Ok(Some(Missing::Record));
                }
                let has_row = match &txns {
                    Some(txns) => txns.get(&format::txn_key(tid)).map_err(backend)?.is_some(),
                    None => false,
                };
                Ok((!has_row).then_some(Missing::TxnRow))
            })
        }
        Table::Sequences => scan(&txn, SEQUENCES, &bounds, |_| Ok(None)),
        Table::Kv(flavour) => scan(&txn, kv::table(flavour), &bounds, |_| Ok(None)),
        Table::TextDeltas => {
            let index = open_optional(&txn, TEXT_TXN)?;
            scan(&txn, TEXT_DELTAS, &bounds, |key| {
                let Some(index_key) = text::txn_key_of(key) else {
                    return Ok(Some(Missing::TextKey));
                };
                let indexed = match &index {
                    Some(index) => index.get(index_key.as_slice()).map_err(backend)?.is_some(),
                    None => false,
                };
                Ok((!indexed).then_some(Missing::TextKey))
            })
        }
        Table::Vectors => {
            let deltas = open_optional(&txn, TEXT_DELTAS)?;
            scan(&txn, VECTORS, &bounds, |key| {
                // A key that does not parse names no delta.
                let Some(parsed) = vectors::split_key(key) else {
                    return Ok(None);
                };
                let found = match &deltas {
                    Some(deltas) => deltas.get(parsed.delta).map_err(backend)?.is_some(),
                    None => false,
                };
                Ok((!found).then_some(Missing::VectorDelta))
            })
        }
        Table::Outbox => scan(&txn, OUTBOX, &bounds, |_| Ok(None)),
        Table::OutboxConsumers => scan(&txn, OUTBOX_CONSUMERS, &bounds, |_| Ok(None)),
        Table::Derivations => scan(&txn, DERIVATIONS, &bounds, |_| Ok(None)),
        Table::PackWindow => scan(&txn, PACK_WINDOW, &bounds, |_| Ok(None)),
        Table::PackMarks => scan(&txn, PACK_MARKS, &bounds, |_| Ok(None)),
        Table::PackKept => scan(&txn, PACK_KEPT, &bounds, |_| Ok(None)),
        Table::TextTxn => {
            let deltas = open_optional(&txn, TEXT_DELTAS)?;
            scan(&txn, TEXT_TXN, &bounds, |key| {
                let Some((tid, prefix)) = text::split_txn_key(key) else {
                    return Ok(Some(Missing::Delta));
                };
                let delta = text::delta_key(prefix, tid);
                let found = match &deltas {
                    Some(deltas) => deltas.get(delta.as_slice()).map_err(backend)?.is_some(),
                    None => false,
                };
                Ok((!found).then_some(Missing::Delta))
            })
        }
    }
}

/// Return `key` as a key of `N` bytes, or a `Backend` error.
fn fixed<const N: usize>(key: &[u8]) -> Result<&[u8; N]> {
    key.try_into()
        .map_err(|_| ZoeError::Backend(format!("a key of {} bytes, not {N}", key.len()).into()))
}

/// Read the rows of `definition` in `txn` after `bounds.after`, with the
/// check `link` of each key. A store without the table has no row.
///
/// redb decodes a `&str` key with `from_utf8(..).unwrap()`, so a flipped
/// bit in the key of a sequence row panics there. The call turns that
/// panic into an error, as `sequence_names` does.
fn scan<K, V>(
    txn: &ReadTransaction,
    definition: TableDefinition<K, V>,
    bounds: &Bounds<'_>,
    mut link: impl FnMut(&[u8]) -> Result<Option<Missing>>,
) -> Result<Vec<ScanRow>>
where
    K: redb::Key + 'static,
    V: redb::Value + 'static,
{
    let Some(table) = open_optional(txn, definition)? else {
        return Ok(Vec::new());
    };
    let mut rows: Vec<ScanRow> = Vec::new();
    let scanned = catch_unwind(AssertUnwindSafe(|| -> Result<()> {
        let range = match bounds.after {
            Some(after) => {
                table.range::<K::SelfType<'_>>((Excluded(K::from_bytes(after)), Unbounded))
            }
            None => table.range::<K::SelfType<'_>>(..),
        }
        .map_err(backend)?;
        let mut taken = 0;
        for entry in range {
            let (key, value) = entry.map_err(backend)?;
            let key = K::as_bytes(&key.value()).as_ref().to_vec();
            // redb seeks the start of a scan through the branch pages, and a
            // damaged page can move the seek. Each key must come after the
            // key before it, so the walk never goes back.
            let before = rows.last().map(|row| row.key.as_slice()).or(bounds.after);
            if before.is_some_and(|before| key.as_slice() <= before) {
                return Err(ZoeError::Backend(
                    "the scan gives a key that does not come after the key before it".into(),
                ));
            }
            let value = V::as_bytes(&value.value()).as_ref().to_vec();
            taken += key.len() + value.len();
            let missing = link(&key)?;
            rows.push(ScanRow {
                key,
                value,
                missing,
            });
            if rows.len() >= bounds.limit || taken >= bounds.bytes {
                break;
            }
        }
        Ok(())
    }));
    match scanned {
        Ok(result) => result.map(|()| rows),
        Err(_) => Err(backend(redb::StorageError::Corrupted(
            "a key of the table does not decode".to_owned(),
        ))),
    }
}
