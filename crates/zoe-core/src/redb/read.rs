//! The `Backend` trait of the redb backend: the reads, the barrier
//! `sync`, the start of a write transaction and the test hooks.

use std::collections::BTreeMap;
use std::ops::Bound::{self, Included, Unbounded};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use redb::{OwnedAccessGuard, ReadableTable};

#[cfg(feature = "testing")]
use super::KV_EXPIRY;
use super::write::RedbWrite;
use super::{
    BLOBS, Bounds, Db, META, META_PACK_WATERMARK, RECORDS, RedbBackend, SEQUENCES, TXN_OIDS, TXNS,
    backend, corrupt_index, corrupt_record, corrupt_txn, derivation, inside, kv, marks, newest,
    open_optional, outbox, refused, text, vectors, window,
};
use crate::backend::{
    Backend, BeforeSync, BlobRecord, Bytes, DerivationWrite, Pickle, Record, RecordEncoding,
    RecordMeta, Rows, TxnIter, TxnMeta, TxnRecords, VectorWrite, Walk, WriteTxn,
};
use crate::clock::Clock;
use crate::error::{Result, ZoeError};
use crate::format::declared::StoredFormat;
use crate::format::pair::PairRows;
use crate::format::{self, Frames, KeySpace};
use crate::kv::Flavour;
use crate::types::{Oid, Tid};

/// The frame of a row in a page of the cache of redb. It keeps the read
/// transaction, so the page stays as it is.
struct StoredFrame(OwnedAccessGuard<&'static [u8]>);

impl AsRef<[u8]> for StoredFrame {
    fn as_ref(&self) -> &[u8] {
        self.0.value()
    }
}

impl Backend for RedbBackend {
    fn load_before(&self, oid: Oid, tid: Tid) -> Result<Option<Record>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let start = format::record_key(oid, Tid::ZERO);
        let end = format::record_key(oid, tid);
        newest(&records, oid, &start..&end, |key, value| {
            self.record(oid, key, value)
        })
    }

    fn current_serials(&self, oids: &mut dyn Iterator<Item = Oid>) -> Result<Vec<Option<Tid>>> {
        // One read transaction serves every oid. The key of the newest
        // record gives its tid, so no value is read or decoded.
        let txn = self.db.begin_read().map_err(backend)?;
        let records = txn.open_table(RECORDS).map_err(backend)?;
        oids.map(|oid| {
            let start = format::record_key(oid, Tid::ZERO);
            let end = format::record_key(oid, Tid::MAX);
            newest(&records, oid, &start..&end, |key, _| {
                Ok(format::split_record_key(key).1)
            })
        })
        .collect()
    }

    fn load_serial(&self, oid: Oid, tid: Tid) -> Result<Option<Bytes>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let key = format::record_key(oid, tid);
        if let Some(value) = records.get(&key).map_err(backend)? {
            return Ok(Some(self.record(oid, &key, value.value())?.data));
        }
        // A pack moves a marked revision into `pack_kept`.
        let Some(kept) = marks::kept_of(&txn, oid, tid)? else {
            return Ok(None);
        };
        let corrupt = ZoeError::CorruptRecord { oid, tid };
        let (_, record, _) = marks::split_kept(oid, tid, &kept, self.frames(), corrupt)?;
        Ok(Some(self.record(oid, &key, &record)?.data))
    }

    fn record_info(&self, oid: Oid, tid: Tid) -> Result<Option<RecordEncoding>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let key = format::record_key(oid, tid);
        let Some(value) = records.get(&key).map_err(backend)? else {
            return Ok(None);
        };
        let (_, frame) = self.frame(oid, &key, value.value())?;
        Ok(Some(RecordEncoding {
            codec: frame.codec,
            stored_len: frame.stored_len as u64,
            data_len: frame.data.len() as u64,
        }))
    }

    fn load_blob(&self, oid: Oid, tid: Tid) -> Result<Option<BlobRecord>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let key = format::record_key(oid, tid);
        let stored = match open_optional(&txn, BLOBS)? {
            Some(blobs) => blobs
                .get(&key)
                .map_err(backend)?
                .map(|value| value.value().to_vec()),
            None => None,
        };
        let value = match stored {
            Some(value) => value,
            // A pack moves the blob record of a marked revision into
            // `pack_kept`.
            None => {
                let Some(kept) = marks::kept_of(&txn, oid, tid)? else {
                    return Ok(None);
                };
                let corrupt = ZoeError::CorruptBlob { oid, tid };
                match marks::split_kept(oid, tid, &kept, self.frames(), corrupt)? {
                    (_, _, Some(blob)) => blob,
                    (_, _, None) => return Ok(None),
                }
            }
        };
        let blob = self
            .frames()
            .decode(KeySpace::Blobs, &key, &value)
            .and_then(|frame| format::blob::decode_blob(&frame.data))
            .map_err(|e| {
                let row = format!("blob record of oid {oid:?}, tid {tid:?}");
                refused(e, &row, ZoeError::CorruptBlob { oid, tid })
            })?;
        Ok(Some(blob))
    }

    fn has_blobs(&self) -> Result<bool> {
        let txn = self.db.begin_read().map_err(backend)?;
        match open_optional(&txn, BLOBS)? {
            Some(blobs) => Ok(blobs.first().map_err(backend)?.is_some()),
            // A store written before the blob table has no blob record.
            None => Ok(false),
        }
    }

    fn first_blobs(&self, limit: usize) -> Result<Vec<(Oid, Tid)>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let Some(blobs) = open_optional(&txn, BLOBS)? else {
            return Ok(Vec::new());
        };
        let rows = blobs.iter().map_err(backend)?;
        rows.take(limit)
            .map(|row| {
                let (key, _) = row.map_err(backend)?;
                Ok(format::split_record_key(key.value()))
            })
            .collect()
    }

    fn last_tid(&self) -> Tid {
        Tid(self.last_tid.load(Ordering::Acquire))
    }

    fn frames(&self) -> &Frames {
        RedbBackend::frames(self)
    }

    fn begin_write(&self) -> Result<Box<dyn WriteTxn + '_>> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        Ok(Box::new(RedbWrite::new(txn, self)))
    }

    fn iter_txns(&self, from: Tid, to: Tid) -> TxnIter<'_> {
        let (start, end) = (format::txn_key(from), format::txn_key(to));
        let range = self
            .db
            .begin_read()
            .map_err(backend)
            .and_then(|txn| txn.open_table(TXNS).map_err(backend))
            .and_then(|txns| txns.range_owned(&start..=&end).map_err(backend));
        let mut range = match range {
            Ok(range) => range,
            Err(e) => return Box::new(std::iter::once(Err(e))),
        };
        // The range keeps its snapshot. It reads one row at a time, so the
        // memory does not grow with the range. Each key is after the key
        // before it. A failed scan gives its error and ends the iterator.
        let mut bounds = Bounds::new(Included(start), Included(end));
        let mut failed = false;
        Box::new(std::iter::from_fn(move || {
            if failed {
                return None;
            }
            let row = range.next()?.map_err(backend).and_then(|(key, value)| {
                bounds.next(key.value(), corrupt_txn)?;
                Ok(self.txn_row(key.value(), value.value()))
            });
            Some(row.unwrap_or_else(|e| {
                failed = true;
                Err(e)
            }))
        }))
    }

    fn txns_before(&self, before: Tid, limit: usize) -> Result<Vec<TxnMeta>> {
        if before == Tid::ZERO || limit == 0 {
            return Ok(Vec::new());
        }
        let (start, end) = (
            format::txn_key(Tid::ZERO),
            format::txn_key(Tid(before.0 - 1)),
        );
        let txn = self.db.begin_read().map_err(backend)?;
        let txns = txn.open_table(TXNS).map_err(backend)?;
        let mut rows = Vec::new();
        // Each key is before the key before it.
        let mut bounds = Bounds::new(Included(start), Included(end));
        for entry in txns
            .range(&start..=&end)
            .map_err(backend)?
            .rev()
            .take(limit)
        {
            let (key, value) = entry.map_err(backend)?;
            bounds.next_back(key.value(), corrupt_txn)?;
            rows.push(self.txn_row(key.value(), value.value())?);
        }
        Ok(rows)
    }

    fn history(&self, oid: Oid, limit: usize) -> Result<Vec<RecordMeta>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let start = format::record_key(oid, Tid::ZERO);
        let end = format::record_key(oid, Tid::MAX);
        let mut history = Vec::new();
        // Each key is before the key before it.
        let mut bounds = Bounds::new(Included(start), Included(end));
        for entry in records
            .range(&start..=&end)
            .map_err(backend)?
            .rev()
            .take(limit)
        {
            let (key, value) = entry.map_err(backend)?;
            bounds.next_back(key.value(), corrupt_record(oid))?;
            let record = self.record(oid, key.value(), value.value())?;
            history.push(RecordMeta {
                tid: record.tid,
                prev: record.prev,
                size: record.data.len() as u64,
            });
        }
        Ok(history)
    }

    fn load_before_next(
        &self,
        oid: Oid,
        tid: Tid,
    ) -> Result<(Option<Record<Pickle>>, Option<Tid>)> {
        let txn = self.db.begin_read().map_err(backend)?;
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let start = format::record_key(oid, Tid::ZERO);
        let split = format::record_key(oid, tid);
        let end = format::record_key(oid, Tid::MAX);
        let before = match records
            .range_owned(&start..&split)
            .map_err(backend)?
            .next_back()
        {
            Some(entry) => {
                let (key, value) = entry.map_err(backend)?;
                let key = key.value();
                inside(key, start..split, corrupt_record(oid))?;
                let (_, tid) = format::split_record_key(key);
                Some(Record::held(tid, StoredFrame(value), |bytes| {
                    Ok(self.frame(oid, key, bytes)?.1)
                })?)
            }
            None => None,
        };
        // The key of the next record gives its serial. Its frame is
        // verified and not decoded: the load returns no byte of it.
        let next = match records.range(&split..=&end).map_err(backend)?.next() {
            Some(entry) => {
                let (key, value) = entry.map_err(backend)?;
                inside(key.value(), split..=end, corrupt_record(oid))?;
                Some(self.verified(oid, key.value(), value.value())?)
            }
            None => None,
        };
        Ok((before, next))
    }

    fn txn_oids(&self, from: Tid, to: Tid) -> Result<BTreeMap<Tid, Vec<Oid>>> {
        let mut oids: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
        if from > to {
            return Ok(oids);
        }
        let txn = self.db.begin_read().map_err(backend)?;
        let index = txn.open_table(TXN_OIDS).map_err(backend)?;
        // The scan reads only the index keys of the range, and no record.
        // Each key is inside the range and after the key before it, so no
        // oid comes twice.
        let start = format::txn_oid_key(from, Oid(0));
        let end = format::txn_oid_key(to, Oid(u64::MAX));
        let mut bounds = Bounds::new(Included(start), Included(end));
        for entry in index.range(&start..=&end).map_err(backend)? {
            let (key, _) = entry.map_err(backend)?;
            bounds.next(key.value(), corrupt_index)?;
            let (tid, oid) = format::split_txn_oid_key(key.value());
            oids.entry(tid).or_default().push(oid);
        }
        Ok(oids)
    }

    fn indexed_tids(&self, from: Tid, to: Tid, limit: usize) -> Result<Vec<Tid>> {
        let mut tids: Vec<Tid> = Vec::new();
        if from > to || limit == 0 {
            return Ok(tids);
        }
        let txn = self.db.begin_read().map_err(backend)?;
        let index = txn.open_table(TXN_OIDS).map_err(backend)?;
        // The scan keeps only the tids. Each key is inside the range and
        // after the key before it, as in `txn_oids`.
        let start = format::txn_oid_key(from, Oid(0));
        let end = format::txn_oid_key(to, Oid(u64::MAX));
        let mut bounds = Bounds::new(Included(start), Included(end));
        for entry in index.range(&start..=&end).map_err(backend)? {
            let (key, _) = entry.map_err(backend)?;
            bounds.next(key.value(), corrupt_index)?;
            let (tid, _) = format::split_txn_oid_key(key.value());
            if tids.last() != Some(&tid) {
                if tids.len() == limit {
                    break;
                }
                tids.push(tid);
            }
        }
        Ok(tids)
    }

    fn current_from(&self, from: Oid) -> Result<Option<(Oid, Record)>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let start = format::record_key(from, Tid::ZERO);
        let oid = match records.range(&start..).map_err(backend)?.next() {
            Some(entry) => {
                let key = *entry.map_err(backend)?.0.value();
                inside(&key, start.., corrupt_record(from))?;
                format::split_record_key(&key).0
            }
            None => return Ok(None),
        };
        let first = format::record_key(oid, Tid::ZERO);
        let last = format::record_key(oid, Tid::MAX);
        newest(&records, oid, &first..=&last, |key, value| {
            Ok((oid, self.record(oid, key, value)?))
        })
    }

    fn pack_watermark(&self) -> Result<Tid> {
        let txn = self.db.begin_read().map_err(backend)?;
        let meta = txn.open_table(META).map_err(backend)?;
        match meta.get(META_PACK_WATERMARK).map_err(backend)? {
            None => Ok(Tid::ZERO),
            Some(value) => format::decode_u64(value.value())
                .map(Tid)
                .ok_or_else(|| ZoeError::Format("pack watermark is not 8 bytes".to_owned())),
        }
    }

    fn pair_rows(&self) -> Result<PairRows> {
        let txn = self.db.begin_read().map_err(backend)?;
        let meta = txn.open_table(META).map_err(backend)?;
        PairRows::read(|key| Ok(meta.get(key).map_err(backend)?.map(|v| v.value().to_vec())))
    }

    fn stored_format(&self) -> Result<Option<StoredFormat>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let name = {
            let meta = txn.open_table(META).map_err(backend)?;
            let name = meta.get(super::META_FORMAT).map_err(backend)?;
            name.map(|v| String::from_utf8_lossy(v.value()).into_owned())
                .unwrap_or_default()
        };
        let held = super::declared::held(&txn, false)?;
        Ok(Some(StoredFormat { name, held }))
    }

    fn object_count(&self) -> Option<u64> {
        Some(self.object_count.load(Ordering::Acquire))
    }

    fn stored_bytes(&self, clock: &Arc<dyn Clock>) -> Option<(u64, Walk)> {
        Some(RedbBackend::stored_bytes(self, clock))
    }

    fn record_keys(&self, from: Oid, limit: usize) -> Result<Vec<(Oid, Tid)>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let start = format::record_key(from, Tid::ZERO);
        let mut keys: Vec<(Oid, Tid)> = Vec::new();
        // Each key is at or after the start, and after the key before it.
        let mut bounds = Bounds::new(Included(start), Unbounded);
        for entry in records.range(&start..).map_err(backend)? {
            let (key, _) = entry.map_err(backend)?;
            let (oid, tid) = format::split_record_key(key.value());
            bounds.next(key.value(), corrupt_record(oid))?;
            if keys.len() >= limit && keys.last().is_some_and(|&(last, _)| last != oid) {
                break;
            }
            keys.push((oid, tid));
        }
        Ok(keys)
    }

    fn txn_records(&self, tid: Tid) -> Result<Option<TxnRecords>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let index = txn.open_table(TXN_OIDS).map_err(backend)?;
        let start = format::txn_oid_key(tid, Oid(0));
        let end = format::txn_oid_key(tid, Oid(u64::MAX));
        // Each key has the tid `tid` and comes after the key before it, so
        // no oid of another transaction comes in, and no oid comes twice.
        let mut oids = Vec::new();
        let mut bounds = Bounds::new(Included(start), Included(end));
        for entry in index.range(&start..=&end).map_err(backend)? {
            let (key, _) = entry.map_err(backend)?;
            bounds.next(key.value(), corrupt_index)?;
            oids.push(format::split_txn_oid_key(key.value()).1);
        }
        let txns = txn.open_table(TXNS).map_err(backend)?;
        let key = format::txn_key(tid);
        let row = match txns.get(&key).map_err(backend)? {
            Some(value) => self.txn_row(&key, value.value())?,
            // A pack removes a row in the write that removes its last
            // index key.
            None if oids.is_empty() => return Ok(None),
            None => return Err(ZoeError::CorruptTxn { tid }),
        };
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let mut found = Vec::with_capacity(oids.len());
        for oid in oids {
            let key = format::record_key(oid, tid);
            let value = records
                .get(&key)
                .map_err(backend)?
                .ok_or(ZoeError::CorruptTxn { tid })?;
            found.push((oid, self.record(oid, &key, value.value())?.data));
        }
        Ok(Some((row, found)))
    }

    fn txn_data_lens(&self, tid: Tid) -> Result<Vec<(Oid, u64)>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let index = txn.open_table(TXN_OIDS).map_err(backend)?;
        let start = format::txn_oid_key(tid, Oid(0));
        let end = format::txn_oid_key(tid, Oid(u64::MAX));
        // Each key has the tid `tid` and comes after the key before it, as
        // in `txn_records`.
        let mut oids = Vec::new();
        let mut bounds = Bounds::new(Included(start), Included(end));
        for entry in index.range(&start..=&end).map_err(backend)? {
            let (key, _) = entry.map_err(backend)?;
            bounds.next(key.value(), corrupt_index)?;
            oids.push(format::split_txn_oid_key(key.value()).1);
        }
        let records = txn.open_table(RECORDS).map_err(backend)?;
        let mut lens = Vec::with_capacity(oids.len());
        for oid in oids {
            let key = format::record_key(oid, tid);
            // A pack removes a record and its index key in one write.
            let value = records
                .get(&key)
                .map_err(backend)?
                .ok_or(ZoeError::CorruptTxn { tid })?;
            lens.push((oid, self.data_len(oid, &key, value.value())?));
        }
        Ok(lens)
    }

    fn sync(&self) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Ok(());
        };
        self.before_sync()?;
        // An empty write transaction with the default durability syncs
        // the file. So the commits without durability before it become
        // durable too.
        db.begin_write()
            .map_err(backend)?
            .commit()
            .map_err(backend)?;
        self.unsynced.store(false, Ordering::Release);
        Ok(())
    }

    fn set_before_sync(&self, hook: Arc<dyn BeforeSync>) {
        let _ = self.before_sync.set(hook);
    }

    fn abandon(&self) {
        self.keep_open();
    }

    #[cfg(feature = "testing")]
    fn read_stored(&self, key: crate::testing::Key) -> Result<Option<Bytes>> {
        use crate::testing::Key;
        let txn = self.db.begin_read().map_err(backend)?;
        let value = match key {
            Key::Record(oid, tid) | Key::Blob(oid, tid) => {
                let table = if matches!(key, Key::Record(..)) {
                    RECORDS
                } else {
                    BLOBS
                };
                let table = txn.open_table(table).map_err(backend)?;
                let value = table.get(&format::record_key(oid, tid)).map_err(backend)?;
                value.map(|v| v.value().to_vec())
            }
            Key::Txn(tid) => {
                let table = txn.open_table(TXNS).map_err(backend)?;
                let value = table.get(&format::txn_key(tid)).map_err(backend)?;
                value.map(|v| v.value().to_vec())
            }
            Key::Sequence(name) => {
                let table = txn.open_table(SEQUENCES).map_err(backend)?;
                let value = table.get(name).map_err(backend)?;
                value.map(|v| v.value().to_vec())
            }
        };
        Ok(value)
    }

    #[cfg(feature = "testing")]
    fn write_stored(&self, key: crate::testing::Key, bytes: &[u8]) -> Result<()> {
        use crate::testing::Key;
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        match key {
            Key::Record(oid, tid) | Key::Blob(oid, tid) => {
                let table = if matches!(key, Key::Record(..)) {
                    RECORDS
                } else {
                    BLOBS
                };
                let mut table = txn.open_table(table).map_err(backend)?;
                table
                    .insert(&format::record_key(oid, tid), bytes)
                    .map_err(backend)?;
            }
            Key::Txn(tid) => {
                let mut table = txn.open_table(TXNS).map_err(backend)?;
                table
                    .insert(&format::txn_key(tid), bytes)
                    .map_err(backend)?;
            }
            Key::Sequence(name) => {
                let mut table = txn.open_table(SEQUENCES).map_err(backend)?;
                table.insert(name, bytes).map_err(backend)?;
            }
        }
        txn.commit().map_err(backend)
    }

    #[cfg(feature = "testing")]
    fn write_kv_stored(
        &self,
        flavour: Option<Flavour>,
        row: &[u8],
        bytes: Option<&[u8]>,
    ) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        match flavour {
            Some(flavour) => {
                let mut table = txn.open_table(kv::table(flavour)).map_err(backend)?;
                match bytes {
                    Some(bytes) => table.insert(row, bytes).map(drop),
                    None => table.remove(row).map(drop),
                }
                .map_err(backend)?;
            }
            None => {
                let mut index = txn.open_table(KV_EXPIRY).map_err(backend)?;
                match bytes {
                    Some(_) => index.insert(row, ()).map(drop),
                    None => index.remove(row).map(drop),
                }
                .map_err(backend)?;
            }
        }
        txn.commit().map_err(backend)
    }

    #[cfg(feature = "testing")]
    fn write_meta_stored(&self, key: &str, value: Option<&[u8]>) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        {
            let mut meta = txn.open_table(META).map_err(backend)?;
            match value {
                Some(value) => {
                    meta.insert(key, value).map_err(backend)?;
                }
                None => {
                    if meta.remove(key).map_err(backend)?.is_none() {
                        return Err(ZoeError::Backend(format!("no meta row {key:?}").into()));
                    }
                }
            }
        }
        txn.commit().map_err(backend)
    }

    #[cfg(feature = "testing")]
    fn remove_index_key_for_test(&self, tid: Tid, oid: Oid) -> Result<()> {
        self.remove_for_test(TXN_OIDS, &format::txn_oid_key(tid, oid), oid)
    }

    #[cfg(feature = "testing")]
    fn remove_record_for_test(&self, oid: Oid, tid: Tid) -> Result<()> {
        self.remove_for_test(RECORDS, &format::record_key(oid, tid), oid)
    }

    fn sequence_end(&self, name: &str) -> Result<Option<u64>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let Some(sequences) = open_optional(&txn, SEQUENCES)? else {
            return Ok(None);
        };
        let Some(value) = sequences.get(name).map_err(backend)? else {
            return Ok(None);
        };
        let end = self
            .frames()
            .decode(KeySpace::Sequences, name.as_bytes(), value.value())
            .and_then(|frame| format::decode_sequence(&frame.data))
            .map_err(|e| {
                let corrupt = ZoeError::CorruptSequence {
                    name: name.to_owned(),
                };
                refused(e, &format!("sequence row {name:?}"), corrupt)
            })?;
        Ok(Some(end))
    }

    fn scrub_rows(
        &self,
        table: crate::scrub::Table,
        after: Option<&[u8]>,
        limit: usize,
        bytes: usize,
    ) -> Result<Vec<crate::scrub::ScanRow>> {
        self.scrub_chunk(table, after, limit, bytes)
    }

    fn sequence_names(&self) -> Result<Vec<String>> {
        let txn = self.db.begin_read().map_err(backend)?;
        let Some(sequences) = open_optional(&txn, SEQUENCES)? else {
            return Ok(Vec::new());
        };
        let mut names = Vec::new();
        // redb decodes a `&str` key with `from_utf8(..).unwrap()`. A flipped
        // bit can make a stored name invalid UTF-8, and then the decode
        // panics. The catch changes that panic into a corruption error. The
        // default panic hook still prints the message to stderr.
        let scan = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> Result<()> {
            for entry in sequences.iter().map_err(backend)? {
                let (key, _) = entry.map_err(backend)?;
                names.push(key.value().to_owned());
            }
            Ok(())
        }));
        match scan {
            Ok(scanned) => scanned.map(|()| names),
            Err(_) => {
                let at = match names.last() {
                    Some(name) => format!("after {name:?}"),
                    None => "at the start".to_owned(),
                };
                Err(backend(redb::StorageError::Corrupted(format!(
                    "the key of a sequence row {at} does not decode"
                ))))
            }
        }
    }

    fn kv_row(&self, flavour: Flavour, row: &[u8]) -> Result<Option<Bytes>> {
        kv::row(&self.db, flavour, row)
    }

    fn write_derivations(&self, write: &DerivationWrite<'_>) -> Result<u64> {
        self.write_derivations_with(write, &derivation::NoBacklog)
    }

    fn derivation_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        derivation::rows_of(&self.db, from, to, reverse, limit)
    }

    fn has_derivations(&self) -> Result<bool> {
        derivation::has(&self.db)
    }

    fn write_vectors(&self, write: &VectorWrite<'_>) -> Result<(u64, Option<Bytes>)> {
        self.write_vectors_with(write, &derivation::NoBacklog)
    }

    fn vector_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        vectors::rows_of(&self.db, from, to, limit)
    }

    fn text_and_vector_rows(&self, from: Bound<&[u8]>, to: Bound<&[u8]>) -> Result<(Rows, Rows)> {
        vectors::deltas_and_rows(&self.db, from, to)
    }

    fn has_vectors(&self) -> Result<bool> {
        vectors::has(&self.db)
    }

    #[cfg(feature = "testing")]
    fn write_derivation_stored(&self, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        derivation::write_stored(&txn, key, bytes)?;
        txn.commit().map_err(backend)
    }

    fn outbox_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
        frames: bool,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        outbox::messages(&self.db, from, to, limit, frames)
    }

    fn consumer_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        outbox::consumer_rows(&self.db, from, to, limit)
    }

    fn has_outbox(&self) -> Result<bool> {
        outbox::has(&self.db)
    }

    fn mark_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        marks::marks(&self.db, from, to, limit)
    }

    fn has_marks(&self) -> Result<bool> {
        marks::has_marks(&self.db)
    }

    fn kept_rows(
        &self,
        from: Bound<&[u8; 16]>,
        to: Bound<&[u8; 16]>,
        limit: usize,
    ) -> Result<Vec<([u8; 16], Bytes)>> {
        marks::kept(&self.db, from, to, limit)
    }

    #[cfg(feature = "testing")]
    fn write_mark_stored(&self, kept: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        marks::write_stored(&txn, kept, key, bytes)?;
        txn.commit().map_err(backend)
    }

    fn window_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        window::rows(&self.db, from, to, limit)
    }

    #[cfg(feature = "testing")]
    fn write_window_stored(&self, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        window::write_stored(&txn, key, bytes)?;
        txn.commit().map_err(backend)
    }

    #[cfg(feature = "testing")]
    fn write_vector_stored(&self, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        {
            let mut table = txn
                .open_table(super::declared::tables::VECTORS)
                .map_err(backend)?;
            match bytes {
                Some(bytes) => table.insert(key, bytes).map(drop),
                None => table.remove(key).map(drop),
            }
            .map_err(backend)?;
        }
        txn.commit().map_err(backend)
    }

    #[cfg(feature = "testing")]
    fn write_outbox_stored(&self, consumers: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        outbox::write_stored(&txn, consumers, key, bytes)?;
        txn.commit().map_err(backend)
    }

    fn kv_rows(
        &self,
        flavour: Flavour,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        kv::rows(&self.db, flavour, from, to, limit)
    }

    fn kv_expiry_has(&self, key: &[u8]) -> Result<bool> {
        kv::expiry_has(&self.db, key)
    }

    fn has_kv(&self, flavour: Flavour) -> Result<bool> {
        kv::has(&self.db, flavour)
    }

    fn text_newest(&self, prefix: &[u8], before: Tid) -> Result<Option<(Bytes, Bytes)>> {
        text::newest(&self.db, prefix, before)
    }

    fn text_newest_key(&self, prefix: &[u8], before: Tid) -> Result<Option<Bytes>> {
        text::newest_key(&self.db, prefix, before)
    }

    fn text_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        text::rows(&self.db, from, to, limit)
    }

    fn text_txn_keys(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Bytes>> {
        text::txn_keys(&self.db, from, to, limit)
    }

    #[cfg(feature = "testing")]
    fn write_text_stored(&self, index: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        text::write_stored(&txn, index, key, bytes)?;
        txn.commit().map_err(backend)
    }

    #[cfg(feature = "testing")]
    fn write_previous_format_for_test(&self) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        txn.delete_table(text::TEXT_DELTAS).map_err(backend)?;
        txn.delete_table(text::TEXT_TXN).map_err(backend)?;
        {
            let mut meta = txn.open_table(META).map_err(backend)?;
            meta.insert(super::META_FORMAT, format::FORMAT_3_NAME)
                .map_err(backend)?;
        }
        txn.commit().map_err(backend)
    }

    #[cfg(feature = "testing")]
    fn create_table_for_test(&self, name: &str) -> Result<()> {
        use super::declared::tables;
        use crate::format::{outbox, vectors, window};
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        match name {
            vectors::VECTORS => txn.open_table(tables::VECTORS).map(drop),
            outbox::MESSAGES => txn.open_table(tables::OUTBOX).map(drop),
            outbox::CONSUMERS => txn.open_table(tables::OUTBOX_CONSUMERS).map(drop),
            outbox::DERIVATIONS => txn.open_table(tables::DERIVATIONS).map(drop),
            window::WINDOW => txn.open_table(tables::PACK_WINDOW).map(drop),
            window::MARKS => txn.open_table(tables::PACK_MARKS).map(drop),
            window::KEPT => txn.open_table(tables::PACK_KEPT).map(drop),
            _ => {
                return Err(ZoeError::Backend(
                    format!("no format declares the table {name}").into(),
                ));
            }
        }
        .map_err(backend)?;
        txn.commit().map_err(backend)
    }
}
