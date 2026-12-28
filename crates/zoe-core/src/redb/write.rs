//! The write transaction of the redb backend.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use redb::ReadableTable;

use super::derivation::{self, Backlog};
use super::rows::{self, Rows};
use super::{
    BLOBS, META, META_LAST_TID, META_NEXT_OID, META_OBJECT_COUNT, META_PACK_WATERMARK, RECORDS,
    RedbBackend, SEQUENCES, TXN_OIDS, TXNS, backend, blob_size, decode_object_count, has_records,
    has_records_from, kv, marks, outbox, refused, text, vectors, window,
};
use crate::backend::{
    Back, BeforeSync, BlobRecord, DerivationWrite, Framed, NewPayload, NewRecord, Payload, TxnMeta,
    TxnStatus, VectorWrite, Windowed, WriteTxn,
};
use crate::error::{Result, ZoeError};
use crate::format::{self, Compression, Frames, KeySpace};
use crate::kv::{Flavour, Swept};
use crate::types::{Oid, Tid};

/// Return the frame of `payload` under `key` in the key space `space`,
/// as `frames` write it, with no previous serial. The blob records,
/// the transaction rows, the sequence rows and the namespace rows have
/// such frames.
pub(super) fn new_frame(space: KeySpace, key: &[u8], frames: &Frames, payload: &[u8]) -> Vec<u8> {
    frames.encode(space, key, Tid::ZERO, payload, Compression::None)
}

/// How a write commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    /// With a sync.
    Durable,
    /// Without a sync. The write marks the tables unsynced, so the next
    /// durable commit runs the hook `BeforeSync` first.
    Deferred,
    /// Without a sync, and without the mark: a write of the derivations or
    /// of the vectors.
    Lazy,
}

/// One redb write transaction.
pub(super) struct RedbWrite<'a> {
    txn: redb::WriteTransaction,
    last_tid: &'a AtomicU64,
    object_count: &'a AtomicU64,
    unsynced: &'a AtomicBool,
    before_sync: &'a OnceLock<Arc<dyn BeforeSync>>,
    compression: Compression,
    /// The bytes of the rows of the store.
    rows: &'a Rows,
    /// The change of the rows of the tables and of their bytes that the write
    /// makes, from the lengths of the rows that it puts and removes, and
    /// of the old rows that redb gives back.
    change: rows::Change,
    /// The bytes of the rows that the write-ahead log counted already for
    /// the frames of a slice of the fold.
    logged: u64,
    /// The records of the write that the write-ahead log counted already
    /// as new oids: the frames with the previous serial `Tid::ZERO` that
    /// `put_frame` stores.
    counted: u64,
    written_tid: Option<Tid>,
    max_oid: Option<Oid>,
    pack_watermark: Option<Tid>,
    /// True when the write removes `pack_watermark` from `meta`: the last
    /// batch of a revert after a pack of a store never packed before.
    no_watermark: bool,
    /// Each oid that the write puts or removes a record of.
    touched: BTreeMap<Oid, Touched>,
    /// The next oid that `meta` held when the write began, read at the
    /// first put. No record has this oid or a greater one.
    fresh: Option<Oid>,
    /// How the write makes its frames: the branch id of the store and the
    /// seal of an encrypted store.
    frames: &'a Frames,
    /// The fork tid of an overlay. A put whose previous serial is at or
    /// before it changes an object of the base.
    fork_tid: Option<Tid>,
}

/// What a write did to the records of one oid.
#[derive(Clone, Copy)]
struct Touched {
    /// The oid had a record before the write touched it.
    before: bool,
    /// The write removed a record of the oid.
    removed: bool,
}

impl<'a> RedbWrite<'a> {
    /// Return a new write of `backend` in the redb write transaction
    /// `txn`.
    pub(super) fn new(txn: redb::WriteTransaction, backend: &'a RedbBackend) -> Self {
        Self {
            txn,
            last_tid: &backend.last_tid,
            object_count: &backend.object_count,
            unsynced: &backend.unsynced,
            before_sync: &backend.before_sync,
            compression: backend.compression,
            rows: &backend.rows,
            change: rows::Change::default(),
            logged: 0,
            counted: 0,
            written_tid: None,
            max_oid: None,
            pack_watermark: None,
            no_watermark: false,
            touched: BTreeMap::new(),
            fresh: None,
            frames: backend.frames(),
            fork_tid: backend.fork_tid(),
        }
    }

    /// Set the bytes of the rows that the log counted for the commits of
    /// a slice of the fold that this write writes.
    pub(super) fn logged(mut self, bytes: u64) -> Self {
        self.logged = bytes;
        self
    }

    /// Note that the write touches `oid`, before it changes a record of
    /// the oid. The first note of an oid reads if the oid has a record.
    fn touch(
        touched: &mut BTreeMap<Oid, Touched>,
        records: &impl ReadableTable<&'static [u8; 16], &'static [u8]>,
        oid: Oid,
        removed: bool,
    ) -> Result<()> {
        Self::touch_put(touched, records, oid, Tid::ZERO, None, None, removed)
    }

    /// Note that the write touches `oid`, as `touch` does. `prev` is the
    /// serial of the previous record of the put, or `Tid::ZERO`. An oid at
    /// or after `fresh`, the next oid of `meta`, has no record, so the
    /// note reads nothing for it. In an overlay whose fork tid is
    /// `fork_tid`, a previous serial at or before the fork tid is a record
    /// of the base: the oid has a record in the view of the fork.
    #[allow(clippy::too_many_arguments)]
    fn touch_put(
        touched: &mut BTreeMap<Oid, Touched>,
        records: &impl ReadableTable<&'static [u8; 16], &'static [u8]>,
        oid: Oid,
        prev: Tid,
        fresh: Option<Oid>,
        fork_tid: Option<Tid>,
        removed: bool,
    ) -> Result<()> {
        let entry = match touched.entry(oid) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let in_base = prev != Tid::ZERO && fork_tid.is_some_and(|tid| prev <= tid);
                let before = in_base
                    || match fresh {
                        Some(fresh) if oid >= fresh => false,
                        _ => has_records_from(records, oid, prev)?,
                    };
                entry.insert(Touched {
                    before,
                    removed: false,
                })
            }
        };
        entry.removed |= removed;
        Ok(())
    }

    /// Return the next oid that `meta` held when the write began. It
    /// reads the row once. A row that does not decode gives `None`, and
    /// then each note reads the records.
    fn fresh(&mut self) -> Result<Option<Oid>> {
        if self.fresh.is_none() {
            let meta = self.txn.open_table(META).map_err(backend)?;
            let value = meta.get(META_NEXT_OID).map_err(backend)?;
            self.fresh = value.and_then(|v| format::decode_u64(v.value())).map(Oid);
        }
        Ok(self.fresh)
    }

    /// Stage the frame `frame` of the blob record under `key`, which records
    /// a blob file of `size` bytes.
    fn put_blob_frame(&mut self, key: &[u8; 16], frame: &[u8], size: u64) -> Result<()> {
        let mut blobs = self.txn.open_table(BLOBS).map_err(backend)?;
        let old = blobs
            .insert(key, frame)
            .map_err(backend)?
            .map(|old| (old.value().len(), blob_size(key, old.value(), self.frames)));
        let file = size as i64 - old.map_or(0, |(_, size)| size) as i64;
        self.change += rows::put(key.len(), frame.len(), old.map(|(len, _)| len));
        self.change.bytes += file;
        Ok(())
    }

    /// Stage the frame `frame` of the transaction row under `key`.
    fn put_txn_frame(&mut self, key: &[u8; 8], frame: &[u8]) -> Result<()> {
        let mut txns = self.txn.open_table(TXNS).map_err(backend)?;
        let old = txns
            .insert(key, frame)
            .map_err(backend)?
            .map(|old| old.value().len());
        self.change += rows::put(key.len(), frame.len(), old);
        Ok(())
    }

    /// Stage the frame `frame` of the record of `oid` at `tid` as it is,
    /// with its key in the transaction index. The previous serial comes
    /// from the frame. With `logged`, a frame with the previous serial
    /// `Tid::ZERO` is a new oid that the log counted already.
    fn put_record_frame(&mut self, oid: Oid, tid: Tid, frame: &[u8], logged: bool) -> Result<()> {
        let fresh = self.fresh()?;
        let prev = format::frame_prev(frame);
        let mut records = self.txn.open_table(RECORDS).map_err(backend)?;
        let fork_tid = self.fork_tid;
        Self::touch_put(
            &mut self.touched,
            &records,
            oid,
            prev,
            fresh,
            fork_tid,
            false,
        )?;
        let old = records
            .insert(&format::record_key(oid, tid), frame)
            .map_err(backend)?
            .map(|old| old.value().len());
        self.change += rows::put(16, frame.len(), old);
        let mut index = self.txn.open_table(TXN_OIDS).map_err(backend)?;
        let old = index
            .insert(&format::txn_oid_key(tid, oid), ())
            .map_err(backend)?
            .map(|_| 0);
        self.change += rows::put(16, 0, old);
        self.max_oid = self.max_oid.max(Some(oid));
        if logged && prev == Tid::ZERO {
            self.counted += 1;
        }
        Ok(())
    }

    /// Stage `write`, a write of the derivations. Return the number of
    /// values that it removed.
    pub(super) fn stage_derivations(
        &mut self,
        write: &DerivationWrite<'_>,
        backlog: &dyn Backlog,
    ) -> Result<u64> {
        let writer = derivation::Writer {
            frames: self.frames,
            fork_tid: self.fork_tid,
        };
        let (removed, change) = derivation::stage(&self.txn, write, backlog, writer)?;
        self.change += change;
        Ok(removed)
    }

    /// Stage `write`, a write of the vectors, and read the deltas of
    /// `backlog` beside the tables. Return the rows that it removed and,
    /// for a drop, the key of the last row that it read.
    pub(super) fn stage_vectors(
        &mut self,
        write: &VectorWrite<'_>,
        backlog: &dyn Backlog,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        let writer = derivation::Writer {
            frames: self.frames,
            fork_tid: self.fork_tid,
        };
        let (removed, last, change) = vectors::stage(&self.txn, write, backlog, writer)?;
        self.change += change;
        Ok((removed, last))
    }

    /// Commit the staged writes as `mode` says.
    pub(super) fn finish(mut self: Box<Self>, mode: Mode) -> Result<()> {
        if mode != Mode::Durable {
            // redb does not sync a commit without durability. The next
            // durable commit makes it durable.
            self.txn
                .set_durability(redb::Durability::None)
                .map_err(backend)?;
        }
        // A write that changes no record writes no count: a sequence
        // reservation, a sweep step and the barrier of `sync`.
        let counts = if self.touched.is_empty() {
            None
        } else {
            let stored = {
                let meta = self.txn.open_table(META).map_err(backend)?;
                let value = meta.get(META_OBJECT_COUNT).map_err(backend)?;
                decode_object_count(value.as_ref().map(|v| v.value()))?
            };
            Some((stored, self.count_after(stored)?))
        };
        {
            let mut meta = self.txn.open_table(META).map_err(backend)?;
            let next_oid = match self.max_oid {
                Some(oid) => {
                    let stored = meta
                        .get(META_NEXT_OID)
                        .map_err(backend)?
                        .and_then(|v| format::decode_u64(v.value()))
                        .unwrap_or(1);
                    Some(stored.max(oid.0 + 1))
                }
                None => None,
            };
            let values = [
                (META_OBJECT_COUNT, counts.map(|(_, count)| count)),
                (META_PACK_WATERMARK, self.pack_watermark.map(|tid| tid.0)),
                (META_LAST_TID, self.written_tid.map(|tid| tid.0)),
                (META_NEXT_OID, next_oid),
            ];
            for (key, value) in values {
                let Some(value) = value else {
                    continue;
                };
                let old = meta
                    .insert(key, &format::encode_u64(value)[..])
                    .map_err(backend)?
                    .map(|old| old.value().len());
                self.change += rows::put(key.len(), 8, old);
            }
            if self.no_watermark {
                let old = meta
                    .remove(META_PACK_WATERMARK)
                    .map_err(backend)?
                    .map(|old| old.value().len());
                self.change += rows::removed(META_PACK_WATERMARK.len(), old);
            }
            // A write that changes no row and no last tid leaves the count
            // as it is, and writes nothing here.
            if self.change != rows::Change::default() || self.written_tid.is_some() {
                let tables = self.rows.tables().map(|tables| tables + self.change);
                self.change += rows::put_count(&mut meta, tables)?;
            }
        }
        match mode {
            // Set before the commit: a durable commit that takes the writer
            // after it must run the hook.
            Mode::Deferred => self.unsynced.store(true, Ordering::Release),
            Mode::Durable => super::before_sync(self.unsynced, self.before_sync)?,
            // A lost write of the derivations is a miss: it needs no hook,
            // and the tables stay as synced as they were.
            Mode::Lazy => {}
        }
        // The change counts from here on, also when the commit fails: the
        // outcome of a failed commit is unknown.
        self.rows.writes(self.change, self.logged);
        self.txn.commit().map_err(backend)?;
        if mode == Mode::Durable {
            self.unsynced.store(false, Ordering::Release);
        }
        if let Some((stored, count)) = counts {
            // The writes that change records commit one at a time, since
            // redb has one writer, but their additions can come in any
            // order. The sum is the same.
            let change = count.wrapping_sub(stored).wrapping_sub(self.counted);
            self.object_count.fetch_add(change, Ordering::AcqRel);
        }
        if let Some(tid) = self.written_tid {
            self.last_tid.fetch_max(tid.0, Ordering::AcqRel);
        }
        Ok(())
    }

    /// Return the object count after this write: the stored count, plus
    /// each touched oid that has a record now and had none before, less
    /// each touched oid that had a record before and has none now.
    fn count_after(&self, stored: u64) -> Result<u64> {
        let records = self.txn.open_table(RECORDS).map_err(backend)?;
        let mut count = stored;
        for (&oid, touched) in &self.touched {
            // A write that only put records of the oid leaves a record.
            let after = !touched.removed || has_records(&records, oid)?;
            // Only a damaged count can be lower than the oids that it
            // counts. `zoe verify` finds such a count, so the write does
            // not fail for it.
            match (touched.before, after) {
                (false, true) => count = count.saturating_add(1),
                (true, false) => count = count.saturating_sub(1),
                _ => {}
            }
        }
        Ok(count)
    }
}

impl WriteTxn for RedbWrite<'_> {
    fn put_record(&mut self, oid: Oid, tid: Tid, prev: Tid, data: &[u8]) -> Result<()> {
        let data = Cow::Borrowed(data);
        self.put_records(tid, &mut std::iter::once(Ok((oid, prev, data))))
    }

    fn put_records(
        &mut self,
        tid: Tid,
        new: &mut dyn Iterator<Item = Result<NewRecord<'_>>>,
    ) -> Result<()> {
        let mut payloads =
            new.map(|record| record.map(|(oid, prev, data)| (oid, prev, Payload::Pickle(data))));
        self.put_payloads(tid, &mut payloads)
    }

    fn put_payloads(
        &mut self,
        tid: Tid,
        new: &mut dyn Iterator<Item = Result<NewPayload<'_>>>,
    ) -> Result<()> {
        let fresh = self.fresh()?;
        let fork_tid = self.fork_tid;
        // The two tables stay open for all the records of the call.
        let mut records = self.txn.open_table(RECORDS).map_err(backend)?;
        let mut index = self.txn.open_table(TXN_OIDS).map_err(backend)?;
        for record in new {
            let (oid, prev, payload) = record?;
            Self::touch_put(
                &mut self.touched,
                &records,
                oid,
                prev,
                fresh,
                fork_tid,
                false,
            )?;
            let key = format::record_key(oid, tid);
            let (space, frames) = (KeySpace::Records, self.frames);
            let frame = match payload {
                Payload::Pickle(data) => frames.encode(space, &key, prev, &data, self.compression),
                Payload::Encoded(codec, stored) => {
                    frames.encode_payload(space, &key, prev, codec, &stored)
                }
            };
            let old = records
                .insert(&key, frame.as_slice())
                .map_err(backend)?
                .map(|old| old.value().len());
            self.change += rows::put(key.len(), frame.len(), old);
            let old = index
                .insert(&format::txn_oid_key(tid, oid), ())
                .map_err(backend)?
                .map(|_| 0);
            self.change += rows::put(16, 0, old);
            self.max_oid = self.max_oid.max(Some(oid));
        }
        Ok(())
    }

    fn put_blob(&mut self, oid: Oid, tid: Tid, blob: &BlobRecord) -> Result<()> {
        let key = format::record_key(oid, tid);
        let payload = format::blob::encode_blob(blob);
        let frame = new_frame(KeySpace::Blobs, &key, self.frames, &payload);
        self.put_blob_frame(&key, &frame, blob.size)?;
        self.max_oid = self.max_oid.max(Some(oid));
        Ok(())
    }

    /// Store the frame as it is. Only the fold of the write-ahead log calls
    /// it, so a record with the previous serial `Tid::ZERO` is a new oid
    /// that the log counted already: the commit leaves it out of its
    /// change of the count in memory.
    fn put_frame(&mut self, row: Framed<'_>) -> Result<()> {
        match row {
            Framed::Record(oid, tid, frame) => self.put_record_frame(oid, tid, frame, true),
            Framed::Blob(oid, tid, frame) => {
                let key = format::record_key(oid, tid);
                self.put_blob_frame(&key, frame, blob_size(&key, frame, self.frames))?;
                self.max_oid = self.max_oid.max(Some(oid));
                Ok(())
            }
            Framed::Txn(tid, frame) => {
                self.put_txn_frame(&format::txn_key(tid), frame)?;
                self.written_tid = Some(tid);
                Ok(())
            }
            Framed::Kv(flavour, row, frame) => {
                self.change += kv::put_frame(&self.txn, flavour, row, frame)?;
                Ok(())
            }
            Framed::Text(key, frame) => {
                self.change += text::put_frame(&self.txn, key, frame)?;
                Ok(())
            }
            Framed::Message(key, frame) => {
                self.change += outbox::put_frame(&self.txn, key, frame)?;
                Ok(())
            }
            Framed::Mark(key, frame) => {
                self.change += marks::put_frame(&self.txn, key, frame)?;
                Ok(())
            }
        }
    }

    fn put_txn(&mut self, meta: &TxnMeta) -> Result<()> {
        debug_assert_eq!(meta.status, TxnStatus::Committed);
        let key = format::txn_key(meta.tid);
        let payload = format::encode_txn(meta);
        let frame = new_frame(KeySpace::Txns, &key, self.frames, &payload);
        self.put_txn_frame(&key, &frame)?;
        self.written_tid = Some(meta.tid);
        Ok(())
    }

    fn remove_record(&mut self, oid: Oid, tid: Tid) -> Result<()> {
        let mut records = self.txn.open_table(RECORDS).map_err(backend)?;
        Self::touch(&mut self.touched, &records, oid, true)?;
        let old = records
            .remove(&format::record_key(oid, tid))
            .map_err(backend)?
            .map(|old| old.value().len());
        self.change += rows::removed(16, old);
        let mut index = self.txn.open_table(TXN_OIDS).map_err(backend)?;
        let removed = index
            .remove(&format::txn_oid_key(tid, oid))
            .map_err(backend)?
            .is_some();
        self.change += rows::removed(16, removed.then_some(0));
        // A record without its index key is a damaged store. The removal
        // fails, so the write does not erase the evidence.
        if !removed {
            return Err(ZoeError::CorruptTxn { tid });
        }
        Ok(())
    }

    fn remove_blob(&mut self, oid: Oid, tid: Tid) -> Result<()> {
        let key = format::record_key(oid, tid);
        let mut blobs = self.txn.open_table(BLOBS).map_err(backend)?;
        let old = blobs
            .remove(&key)
            .map_err(backend)?
            .map(|old| (old.value().len(), blob_size(&key, old.value(), self.frames)));
        let file = old.map_or(0, |(_, size)| size) as i64;
        self.change += rows::removed(key.len(), old.map(|(len, _)| len));
        self.change.bytes -= file;
        Ok(())
    }

    fn replace_txn(&mut self, meta: &TxnMeta) -> Result<()> {
        let key = format::txn_key(meta.tid);
        let mut txns = self.txn.open_table(TXNS).map_err(backend)?;
        // The new frame keeps the branch id and the previous serial of the
        // row, and takes a new seal in an encrypted store. This code writes
        // no typed-field slots, so it refuses to rewrite a row that has
        // some.
        let prev = {
            let tid = meta.tid;
            let old = txns
                .get(&key)
                .map_err(backend)?
                .ok_or(ZoeError::CorruptTxn { tid })?;
            let frame = self
                .frames
                .decode(KeySpace::Txns, &key, old.value())
                .map_err(|e| {
                    refused(
                        e,
                        &format!("transaction row {tid:?}"),
                        ZoeError::CorruptTxn { tid },
                    )
                })?;
            if !frame.slots.is_empty() {
                return Err(ZoeError::Format(format!(
                    "transaction row {tid:?} has typed-field slots, which this build cannot rewrite"
                )));
            }
            frame.prev
        };
        let payload = format::encode_txn(meta);
        let frame = self
            .frames
            .encode(KeySpace::Txns, &key, prev, &payload, Compression::None);
        let old = txns
            .insert(&key, frame.as_slice())
            .map_err(backend)?
            .map(|old| old.value().len());
        self.change += rows::put(key.len(), frame.len(), old);
        Ok(())
    }

    fn remove_txn(&mut self, tid: Tid) -> Result<()> {
        let key = format::txn_key(tid);
        let mut txns = self.txn.open_table(TXNS).map_err(backend)?;
        let old = txns
            .remove(&key)
            .map_err(backend)?
            .map(|old| old.value().len());
        self.change += rows::removed(key.len(), old);
        Ok(())
    }

    fn put_pack_watermark(&mut self, tid: Tid) -> Result<()> {
        self.pack_watermark = Some(tid);
        self.no_watermark = false;
        Ok(())
    }

    fn remove_pack_watermark(&mut self) -> Result<()> {
        self.pack_watermark = None;
        self.no_watermark = true;
        Ok(())
    }

    fn put_sequence_end(&mut self, name: &str, end: u64) -> Result<()> {
        let payload = format::encode_sequence(end);
        let frame = new_frame(KeySpace::Sequences, name.as_bytes(), self.frames, &payload);
        let mut sequences = self.txn.open_table(SEQUENCES).map_err(backend)?;
        let old = sequences
            .insert(name, frame.as_slice())
            .map_err(backend)?
            .map(|old| old.value().len());
        self.change += rows::put(name.len(), frame.len(), old);
        Ok(())
    }

    fn put_kv(&mut self, flavour: Flavour, row: &[u8], payload: &[u8]) -> Result<()> {
        self.change += kv::put(&self.txn, flavour, row, payload, self.frames)?;
        Ok(())
    }

    fn remove_kv(&mut self, flavour: Flavour, row: &[u8]) -> Result<()> {
        self.change += kv::remove(&self.txn, flavour, row)?;
        Ok(())
    }

    fn put_kv_expiry(&mut self, key: &[u8]) -> Result<()> {
        self.change += kv::put_expiry(&self.txn, key)?;
        Ok(())
    }

    fn sweep_kv(&mut self, now: u64, limit: usize) -> Result<Swept> {
        let (swept, change) = kv::sweep(&self.txn, now, limit, self.frames)?;
        self.change += change;
        Ok(swept)
    }

    fn put_text(&mut self, key: &[u8], prev: Tid, payload: &[u8]) -> Result<()> {
        let (compression, frames) = (self.compression, self.frames);
        self.change += text::put(&self.txn, key, prev, payload, compression, frames)?;
        Ok(())
    }

    fn remove_text(&mut self, key: &[u8]) -> Result<()> {
        self.change += text::remove(&self.txn, key)?;
        self.remove_vectors(key)
    }

    fn remove_vectors(&mut self, key: &[u8]) -> Result<()> {
        let (_, _, change) = vectors::remove_of_delta(&self.txn, key)?;
        self.change += change;
        Ok(())
    }

    fn migrate_format(&mut self) -> Result<()> {
        text::create(&self.txn)?;
        let mut meta = self.txn.open_table(META).map_err(backend)?;
        let old = meta
            .insert(super::META_FORMAT, format::FORMAT_NAME)
            .map_err(backend)?
            .map(|old| old.value().len());
        let key = super::META_FORMAT.len();
        self.change += rows::put(key, format::FORMAT_NAME.len(), old);
        self.change += super::put_missing_identity(&mut meta)?;
        Ok(())
    }

    fn put_pair_row(&mut self, row: &'static str, value: Option<&[u8]>) -> Result<()> {
        let mut meta = self.txn.open_table(META).map_err(backend)?;
        let len = |old: redb::AccessGuard<'_, &[u8]>| old.value().len();
        self.change += match value {
            Some(value) => {
                let old = meta.insert(row, value).map_err(backend)?.map(len);
                rows::put(row.len(), value.len(), old)
            }
            None => {
                let old = meta.remove(row).map_err(backend)?.map(len);
                rows::removed(row.len(), old)
            }
        };
        Ok(())
    }

    fn remove_derivations(&mut self, oid: Oid, tid: Tid) -> Result<u64> {
        let (removed, change) = derivation::remove_record_values(&self.txn, oid, tid)?;
        self.change += change;
        Ok(removed)
    }

    fn put_message(&mut self, key: &[u8], payload: &[u8]) -> Result<()> {
        self.change += outbox::put(&self.txn, key, payload, self.frames, self.compression)?;
        Ok(())
    }

    fn message_keys(
        &self,
        from: std::ops::Bound<&[u8]>,
        to: std::ops::Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>> {
        outbox::keys(&self.txn, from, to, limit)
    }

    fn remove_message(&mut self, key: &[u8]) -> Result<()> {
        self.change += outbox::remove(&self.txn, key)?;
        Ok(())
    }

    fn consumer(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        outbox::consumer(&self.txn, key)
    }

    fn consumers(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        outbox::consumers(&self.txn)
    }

    fn put_consumer(&mut self, key: &[u8], payload: &[u8]) -> Result<()> {
        self.change += outbox::put_consumer(&self.txn, key, payload, self.frames)?;
        Ok(())
    }

    fn remove_consumer(&mut self, key: &[u8]) -> Result<bool> {
        let (removed, change) = outbox::remove_consumer(&self.txn, key)?;
        self.change += change;
        Ok(removed)
    }

    fn put_vectors(&mut self, write: &VectorWrite<'_>) -> Result<()> {
        self.stage_vectors(write, &derivation::NoBacklog)?;
        Ok(())
    }

    fn put_derivations(&mut self, write: &DerivationWrite<'_>) -> Result<()> {
        self.stage_derivations(write, &derivation::NoBacklog)?;
        Ok(())
    }

    fn put_mark(&mut self, key: &[u8], payload: &[u8]) -> Result<()> {
        self.change += marks::put(&self.txn, key, payload, self.frames)?;
        Ok(())
    }

    fn remove_mark(&mut self, key: &[u8]) -> Result<()> {
        self.change += marks::remove(&self.txn, key)?;
        Ok(())
    }

    fn keep_record(&mut self, oid: Oid, tid: Tid, pack: Tid) -> Result<()> {
        self.change += marks::keep(&self.txn, oid, tid, pack, self.frames)?;
        self.remove_record(oid, tid)?;
        self.remove_blob(oid, tid)
    }

    fn put_kept(
        &mut self,
        oid: Oid,
        tid: Tid,
        pack: Tid,
        data: &[u8],
        blob: Option<&BlobRecord>,
    ) -> Result<()> {
        let key = format::record_key(oid, tid);
        let (space, frames) = (KeySpace::Records, self.frames);
        let record = frames.encode(space, &key, Tid::ZERO, data, self.compression);
        let blob = blob.map(|blob| {
            let payload = format::blob::encode_blob(blob);
            new_frame(KeySpace::Blobs, &key, frames, &payload)
        });
        let payload = format::window::encode_kept(pack, &record, blob.as_deref());
        let frame = new_frame(KeySpace::PackKept, &key, frames, &payload);
        self.change += marks::put_kept(&self.txn, &key, &frame)?;
        Ok(())
    }

    fn remove_kept(&mut self, oid: Oid, tid: Tid) -> Result<()> {
        self.change += marks::remove_kept(&self.txn, &format::record_key(oid, tid))?;
        Ok(())
    }

    fn window_move(&mut self, row: Windowed<'_>, pack: Tid) -> Result<()> {
        let Some((key, payload)) = window::moved(&self.txn, row, pack)? else {
            return Ok(());
        };
        self.change += window::put(&self.txn, &key, &payload, self.frames)?;
        match row {
            Windowed::Record(oid, tid) => {
                self.remove_record(oid, tid)?;
                self.remove_blob(oid, tid)
            }
            Windowed::Txn(tid) => self.remove_txn(tid),
            Windowed::Text(key) => self.remove_text(key),
            Windowed::Mark(key) => self.remove_mark(key),
            Windowed::Kept(oid, tid) => self.remove_kept(oid, tid),
        }
    }

    fn put_window_header(&mut self, pack: Tid, payload: &[u8]) -> Result<()> {
        let key = format::window::header_key(pack);
        self.change += window::put(&self.txn, &key, payload, self.frames)?;
        Ok(())
    }

    fn remove_window_row(&mut self, key: &[u8]) -> Result<()> {
        self.change += window::remove(&self.txn, key)?;
        Ok(())
    }

    fn window_back(&mut self, row: Back<'_>) -> Result<()> {
        match row {
            Back::Record(oid, tid, record, blob) => {
                self.put_record_frame(oid, tid, record, false)?;
                if let Some(blob) = blob {
                    let key = format::record_key(oid, tid);
                    self.put_blob_frame(&key, blob, blob_size(&key, blob, self.frames))?;
                }
            }
            Back::Txn(frame, meta) => {
                self.put_txn_frame(&format::txn_key(meta.tid), frame)?;
                self.replace_txn(meta)?;
            }
            Back::Text(key, frame) => self.change += text::put_frame(&self.txn, key, frame)?,
            Back::Mark(key, frame) => self.change += marks::put_frame(&self.txn, key, frame)?,
            Back::Kept(key, frame) => self.change += marks::put_kept(&self.txn, key, frame)?,
        }
        Ok(())
    }

    fn commit(self: Box<Self>) -> Result<()> {
        self.finish(Mode::Durable)
    }

    fn commit_deferred(self: Box<Self>) -> Result<()> {
        self.finish(Mode::Deferred)
    }
}
