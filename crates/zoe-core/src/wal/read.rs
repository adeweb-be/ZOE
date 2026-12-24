//! The read paths of the logged backend (ADR 0056, section 8).
//!
//! Each read loads the published tid P first, and ignores each version,
//! row, key and commit of the table after it. When the backlog holds no
//! commit, a read takes no lock: it reads one counter and goes to the
//! tables. Else it reads the table first, then the tables: a commit leaves
//! the table only after the tables hold it, so a read that misses a commit
//! in the table finds it in the tables. A scan merges the two sources in
//! key order, and a commit or a version that both give counts once. Each
//! frame of the table passes its checksum before a read uses it.
//!
//! While the store waits for a standby, a read that no caller bounds with a
//! tid ignores each commit after the confirmed tid too (`confirmed_view`).

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{self, Excluded, Included};
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLockReadGuard};

use crate::backend::{
    Backend, BatchPlan, BeforeSync, BlobRecord, Bytes, DerivationWrite, Pickle, Record,
    RecordEncoding, RecordMeta, Rows, TxnIter, TxnMeta, TxnRecords, VectorWrite, Walk, WriteTxn,
};
use crate::clock::Clock;
use crate::commit::Observer;
use crate::error::{Result, ZoeError};
use crate::format::declared::StoredFormat;
use crate::format::pair::PairRows;
use crate::format::wal::OpKind;
use crate::format::{self, Frame, Frames, KeySpace};
use crate::kv::Flavour;
use crate::redb::derivation::Backlog;
use crate::stream::Commit;
use crate::types::{Oid, Tid};

use super::table::{LogEntry, Picked, Table};
use super::{Core, Logged};

/// Decode the record frame `bytes` of `oid` at `tid`, and check it with
/// the frames `frames` of the store.
pub(super) fn record(oid: Oid, tid: Tid, bytes: &[u8], frames: &Frames) -> Result<Record> {
    let frame = record_frame(oid, tid, bytes, frames)?;
    Ok(Record {
        tid,
        prev: frame.prev,
        data: frame.data.into_owned(),
    })
}

/// Decode the record frame `bytes` as `record` does, and copy no data that
/// the frame holds as it is.
fn record_frame<'a>(oid: Oid, tid: Tid, bytes: &'a [u8], frames: &Frames) -> Result<Frame<'a>> {
    let key = format::record_key(oid, tid);
    frames.decode(KeySpace::Records, &key, bytes).map_err(|e| {
        refused(
            e,
            &format!("record of oid {oid:?}, tid {tid:?}"),
            ZoeError::CorruptRecord { oid, tid },
        )
    })
}

/// Decode the blob record `bytes` of `oid` at `tid`, and check it with the
/// frames `frames` of the store.
pub(super) fn blob(oid: Oid, tid: Tid, bytes: &[u8], frames: &Frames) -> Result<BlobRecord> {
    let key = format::record_key(oid, tid);
    frames
        .decode(KeySpace::Blobs, &key, bytes)
        .and_then(|frame| format::blob::decode_blob(&frame.data))
        .map_err(|e| {
            refused(
                e,
                &format!("blob record of oid {oid:?}, tid {tid:?}"),
                ZoeError::CorruptBlob { oid, tid },
            )
        })
}

/// Verify the record frame `bytes` that `tid` wrote for `oid` and return
/// the length of its data, without a decode of its payload.
fn data_len(oid: Oid, tid: Tid, bytes: &[u8], frames: &Frames) -> Result<u64> {
    let key = format::record_key(oid, tid);
    let len = frames
        .data_len(KeySpace::Records, &key, bytes)
        .map_err(|e| {
            refused(
                e,
                &format!("record of oid {oid:?}, tid {tid:?}"),
                ZoeError::CorruptRecord { oid, tid },
            )
        })?;
    Ok(len as u64)
}

/// Return the error for a frame that `Frames::decode` refused: a frame of
/// a newer format is a format error, a sealed frame of a store opened
/// without its key is `KeyRequired`, any other refusal is `corrupt`.
fn refused(error: format::FrameError, row: &str, corrupt: ZoeError) -> ZoeError {
    error.or_damaged(row, corrupt)
}

/// Decode the transaction row of the commit `tid` of the backlog, and
/// check it with the frames `frames` of the store.
pub(super) fn txn_row(
    entry: &LogEntry,
    ops: &std::ops::Range<usize>,
    tid: Tid,
    frames: &Frames,
) -> Result<TxnMeta> {
    let op = &entry.ops[ops.start];
    debug_assert_eq!(op.kind, OpKind::Txn);
    let key = format::txn_key(tid);
    frames
        .decode(KeySpace::Txns, &key, entry.frame(op))
        .and_then(|frame| format::decode_txn(tid, &frame.data))
        .map_err(|e| {
            refused(
                e,
                &format!("transaction row {tid:?}"),
                ZoeError::CorruptTxn { tid },
            )
        })
}

impl Core {
    /// Return the published tid and the read lock of the table, or `None`
    /// when the backlog holds no commit: the read then goes to the tables
    /// alone, with no lock.
    fn view(&self) -> Option<(Tid, RwLockReadGuard<'_, Table>)> {
        let p = self.published();
        if self.empty() {
            return None;
        }
        Some((p, self.read_table()))
    }

    /// Return the last tid that a reader sees: the published tid, or the
    /// confirmed tid when it is before it.
    pub(super) fn readable(&self) -> Tid {
        self.published().min(self.confirmed())
    }

    /// Return the view of a read that never gives a commit that waits for
    /// the confirmation of a standby. The tables hold no such commit, so the
    /// bound of the table is enough.
    fn confirmed_view(&self) -> Option<(Tid, RwLockReadGuard<'_, Table>)> {
        let (p, table) = self.view()?;
        Some((p.min(self.confirmed()), table))
    }
}

/// Return the lower of two serials, or the one that exists.
fn lower(a: Option<Tid>, b: Option<Tid>) -> Option<Tid> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The transaction rows of the tables merged with those of the backlog, in
/// tid order. The backlog rows are a copy of the backlog in the range,
/// taken before the snapshot of the tables: a row of the tables in their
/// tids is the same commit, which a slice moved. A row of the copy is
/// decoded when the iterator gives it.
struct Merged<'a> {
    tables: TxnIter<'a>,
    backlog: VecDeque<Picked>,
    first: Tid,
    last: Tid,
    /// A row of the tables after the backlog, held until the backlog rows
    /// are given.
    held: Option<Result<TxnMeta>>,
    tables_done: bool,
    /// How the store reads its frames.
    frames: &'a Frames,
}

impl Iterator for Merged<'_> {
    type Item = Result<TxnMeta>;

    fn next(&mut self) -> Option<Result<TxnMeta>> {
        loop {
            if self.held.is_some() || self.tables_done {
                if let Some(commit) = self.backlog.pop_front() {
                    return Some(txn_row(&commit.entry, &commit.ops, commit.tid, self.frames));
                }
                if let Some(held) = self.held.take() {
                    return Some(held);
                }
                if self.tables_done {
                    return None;
                }
            }
            match self.tables.next() {
                None => self.tables_done = true,
                Some(Ok(row)) if row.tid < self.first => return Some(Ok(row)),
                Some(Ok(row)) if row.tid <= self.last => {}
                Some(Ok(row)) => self.held = Some(Ok(row)),
                Some(Err(error)) => return Some(Err(error)),
            }
        }
    }
}

/// The backlog of the log, as a put of a derivation or of vectors reads it
/// beside the tables.
struct LogBacklog<'a>(&'a Core);

impl Backlog for LogBacklog<'_> {
    fn record(&self, oid: Oid, tid: Tid) -> Result<Option<bool>> {
        let Some((p, table)) = self.0.view() else {
            return Ok(None);
        };
        match table.record(oid, tid, p) {
            Some(frame) => record(oid, tid, frame, self.0.redb.frames())
                .map(|record| Some(record.data.is_empty())),
            None => Ok(None),
        }
    }

    fn next_after(&self, oid: Oid, tid: Tid) -> Option<Tid> {
        let (p, table) = self.0.view()?;
        let after = Tid(tid.0.checked_add(1)?);
        table.first_from(oid, after, p)
    }

    fn text(&self, key: &[u8]) -> Option<Bytes> {
        let (p, table) = self.0.view()?;
        let mut rows = table.text_rows(Included(key), Included(key), p, 1);
        rows.pop().map(|(_, frame)| frame)
    }
}

impl Backend for Logged {
    fn load_before(&self, oid: Oid, tid: Tid) -> Result<Option<Record>> {
        let core = &self.core;
        if let Some((p, table)) = core.view()
            && let Some((serial, frame)) = table.newest_before(oid, tid, p)
        {
            return record(oid, serial, frame, self.frames()).map(Some);
        }
        core.redb.load_before(oid, tid)
    }

    fn current_serials(&self, oids: &mut dyn Iterator<Item = Oid>) -> Result<Vec<Option<Tid>>> {
        let core = &self.core;
        let Some((p, table)) = core.view() else {
            return core.redb.current_serials(oids);
        };
        let mut serials = Vec::new();
        let mut missing = Vec::new();
        for oid in oids {
            match table.newest_before(oid, Tid::MAX, p) {
                Some((serial, _)) => serials.push(Some(serial)),
                None => {
                    missing.push((serials.len(), oid));
                    serials.push(None);
                }
            }
        }
        drop(table);
        if missing.is_empty() {
            return Ok(serials);
        }
        let found = core
            .redb
            .current_serials(&mut missing.iter().map(|&(_, oid)| oid))?;
        if found.len() != missing.len() {
            return Err(ZoeError::Backend(
                format!(
                    "the backend gave {} current serials for {} oids",
                    found.len(),
                    missing.len()
                )
                .into(),
            ));
        }
        for ((at, _), serial) in missing.into_iter().zip(found) {
            serials[at] = serial;
        }
        Ok(serials)
    }

    fn load_serial(&self, oid: Oid, tid: Tid) -> Result<Option<Bytes>> {
        let core = &self.core;
        if let Some((p, table)) = core.view()
            && let Some(frame) = table.record(oid, tid, p)
        {
            return record(oid, tid, frame, self.frames()).map(|record| Some(record.data));
        }
        core.redb.load_serial(oid, tid)
    }

    fn record_info(&self, oid: Oid, tid: Tid) -> Result<Option<RecordEncoding>> {
        let core = &self.core;
        if let Some((p, table)) = core.view()
            && let Some(bytes) = table.record(oid, tid, p)
        {
            let key = format::record_key(oid, tid);
            let frames = self.frames();
            let frame = frames.decode(KeySpace::Records, &key, bytes).map_err(|e| {
                refused(
                    e,
                    &format!("record of oid {oid:?}, tid {tid:?}"),
                    ZoeError::CorruptRecord { oid, tid },
                )
            })?;
            return Ok(Some(RecordEncoding {
                codec: frame.codec,
                stored_len: frame.stored_len as u64,
                data_len: frame.data.len() as u64,
            }));
        }
        core.redb.record_info(oid, tid)
    }

    fn load_blob(&self, oid: Oid, tid: Tid) -> Result<Option<BlobRecord>> {
        let core = &self.core;
        if let Some((p, table)) = core.view()
            && let Some(bytes) = table.blob(oid, tid, p)
        {
            return blob(oid, tid, bytes, self.frames()).map(Some);
        }
        core.redb.load_blob(oid, tid)
    }

    fn has_blobs(&self) -> Result<bool> {
        let core = &self.core;
        if core
            .counters
            .blobs
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            return Ok(true);
        }
        core.redb.has_blobs()
    }

    fn first_blobs(&self, limit: usize) -> Result<Vec<(Oid, Tid)>> {
        let core = &self.core;
        // The backlog comes first: a slice of the fold can move its blob
        // records into the tables between the two reads.
        let mut keys = core
            .view()
            .map_or_else(Vec::new, |(p, table)| table.first_blobs(limit, p));
        keys.extend(core.redb.first_blobs(limit)?);
        keys.sort_unstable();
        keys.dedup();
        keys.truncate(limit);
        Ok(keys)
    }

    fn last_tid(&self) -> Tid {
        self.core.redb.last_tid().max(self.core.published())
    }

    fn frames(&self) -> &Frames {
        self.core.redb.frames()
    }

    fn begin_write(&self) -> Result<Box<dyn WriteTxn + '_>> {
        self.core.redb.begin_write()
    }

    fn write_derivations(&self, write: &DerivationWrite<'_>) -> Result<u64> {
        self.core
            .redb
            .write_derivations_with(write, &LogBacklog(&self.core))
    }

    fn derivation_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.core.redb.derivation_rows(from, to, reverse, limit)
    }

    fn has_derivations(&self) -> Result<bool> {
        self.core.redb.has_derivations()
    }

    #[cfg(feature = "testing")]
    fn write_derivation_stored(&self, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.core.redb.write_derivation_stored(key, bytes)
    }

    fn write_vectors(&self, write: &VectorWrite<'_>) -> Result<(u64, Option<Bytes>)> {
        self.core
            .redb
            .write_vectors_with(write, &LogBacklog(&self.core))
    }

    fn vector_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.core.redb.vector_rows(from, to, limit)
    }

    /// The deltas of the backlog, then the deltas and the vectors of the
    /// tables in one snapshot. A vector is never in the log.
    fn text_and_vector_rows(&self, from: Bound<&[u8]>, to: Bound<&[u8]>) -> Result<(Rows, Rows)> {
        let core = &self.core;
        // The table first: a commit leaves it only after the tables hold
        // it, so the read of the tables after it misses no commit.
        let backlog = match core.view() {
            Some((p, table)) => table.text_rows(from, to, p, usize::MAX),
            None => Vec::new(),
        };
        let (deltas, vectors) = core.redb.text_and_vector_rows(from, to)?;
        if backlog.is_empty() {
            return Ok((deltas, vectors));
        }
        let mut merged: BTreeMap<Bytes, Bytes> = deltas.into_iter().collect();
        merged.extend(backlog);
        Ok((merged.into_iter().collect(), vectors))
    }

    fn has_vectors(&self) -> Result<bool> {
        self.core.redb.has_vectors()
    }

    fn begin_batch(&self, plan: &BatchPlan) -> Result<Box<dyn WriteTxn + '_>> {
        self.batch(plan)
    }

    fn fold(&self, tid: Tid) -> Result<()> {
        let core = &self.core;
        core.wait_for(tid, |core| core.folded_to(tid)).map(drop)
    }

    fn confirmed(&self) -> Tid {
        self.core.confirmed()
    }

    fn confirm(&self, tid: Tid) {
        self.core.confirm(tid);
    }

    fn await_standby(&self, last: Tid) {
        self.core.confirmed.store(last.0, Ordering::SeqCst);
    }

    fn has_room(&self, bytes: u64) -> bool {
        self.core.has_room(bytes)
    }

    fn wait_for_room(&self, bytes: u64) -> Result<()> {
        let core = &self.core;
        let waited = core.wait_for(core.published(), |core| core.has_room(bytes))?;
        core.waited(waited);
        Ok(())
    }

    fn backlog_bytes(&self) -> u64 {
        self.core.backlog_bytes()
    }

    fn logged_commits(&self, after: Tid, to: Tid, bytes: u64) -> Result<Option<Vec<Commit>>> {
        self.commits_after(after, to, bytes)
    }

    fn frozen(&self) -> Result<Box<dyn Backend>> {
        self.core.redb.frozen()
    }

    fn cut_at_open(&self) -> Option<(Tid, Tid)> {
        self.cut
    }

    fn fold_failed(&self) -> bool {
        self.core.failed.load(std::sync::atomic::Ordering::Acquire)
    }

    fn set_observer(&self, observer: Arc<dyn Observer>) {
        let _ = self.core.observer.set(observer);
    }

    fn close(&self, fold: bool) {
        if self.closed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        self.stop();
        if !fold || self.fold_failed() {
            return;
        }
        if let Err(error) = self.fold_all() {
            tracing::warn!(
                %error,
                "the close could not fold the write-ahead log: the next open replays it"
            );
        }
    }

    fn iter_txns(&self, from: Tid, to: Tid) -> TxnIter<'_> {
        let core = &self.core;
        let backlog: VecDeque<Picked> = match core.view() {
            None => VecDeque::new(),
            Some((p, table)) => table.commit_refs(from, to, p).into(),
        };
        let (Some(first), Some(last)) = (
            backlog.front().map(|commit| commit.tid),
            backlog.back().map(|commit| commit.tid),
        ) else {
            return core.redb.iter_txns(from, to);
        };
        Box::new(Merged {
            tables: core.redb.iter_txns(from, to),
            backlog,
            first,
            last,
            held: None,
            tables_done: false,
            frames: core.redb.frames(),
        })
    }

    fn txns_before(&self, before: Tid, limit: usize) -> Result<Vec<TxnMeta>> {
        let core = &self.core;
        if before == Tid::ZERO || limit == 0 {
            return Ok(Vec::new());
        }
        let mut rows = Vec::new();
        let mut first = before;
        if let Some((p, table)) = core.confirmed_view() {
            for (entry, commit) in table.commits(Tid::ZERO, Tid(before.0 - 1), p).rev() {
                if rows.len() == limit {
                    break;
                }
                rows.push(txn_row(entry, &commit.ops, commit.tid, self.frames())?);
                first = commit.tid;
            }
        }
        if rows.len() < limit {
            rows.extend(core.redb.txns_before(first, limit - rows.len())?);
        }
        Ok(rows)
    }

    fn history(&self, oid: Oid, limit: usize) -> Result<Vec<RecordMeta>> {
        let core = &self.core;
        let mut history = Vec::new();
        let mut oldest = Tid::MAX;
        if let Some((p, table)) = core.confirmed_view() {
            for (tid, frame) in table.versions(oid, p).rev() {
                if history.len() == limit {
                    return Ok(history);
                }
                let read = record(oid, tid, frame, self.frames())?;
                history.push(RecordMeta {
                    tid,
                    prev: read.prev,
                    size: read.data.len() as u64,
                });
                oldest = tid;
            }
        }
        if history.len() < limit {
            // The tables can hold the versions of the table too, while a
            // slice moves them: those come once.
            let left = limit - history.len();
            history.extend(
                core.redb
                    .history(oid, limit)?
                    .into_iter()
                    .filter(|version| version.tid < oldest)
                    .take(left),
            );
        }
        Ok(history)
    }

    fn load_before_next(
        &self,
        oid: Oid,
        tid: Tid,
    ) -> Result<(Option<Record<Pickle>>, Option<Tid>)> {
        let core = &self.core;
        let mut next = None;
        let mut newest = None;
        if let Some((p, table)) = core.confirmed_view() {
            next = table.first_from(oid, tid, p);
            newest = table.newest_held(oid, tid, p);
        }
        if let Some((serial, frame)) = newest {
            // The versions of the table are newer than each version that
            // only the tables hold: no lookup in redb. The decode holds no
            // lock of the table.
            let record = Record::held(serial, frame, |bytes| {
                record_frame(oid, serial, bytes, self.frames())
            })?;
            return Ok((Some(record), next));
        }
        let (before, after) = core.redb.load_before_next(oid, tid)?;
        Ok((before, lower(next, after)))
    }

    fn txn_oids(&self, from: Tid, to: Tid) -> Result<BTreeMap<Tid, Vec<Oid>>> {
        let core = &self.core;
        let mut backlog: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
        if from <= to
            && let Some((p, table)) = core.view()
        {
            for (entry, commit) in table.commits(from, to, p) {
                let mut oids: Vec<Oid> = entry.ops[commit.ops.clone()]
                    .iter()
                    .filter(|op| op.kind == OpKind::Record)
                    .map(|op| op.oid)
                    .collect();
                if !oids.is_empty() {
                    oids.sort_unstable();
                    backlog.insert(commit.tid, oids);
                }
            }
        }
        let mut oids = core.redb.txn_oids(from, to)?;
        oids.extend(backlog);
        Ok(oids)
    }

    fn indexed_tids(&self, from: Tid, to: Tid, limit: usize) -> Result<Vec<Tid>> {
        let core = &self.core;
        let mut backlog = Vec::new();
        if from <= to
            && limit > 0
            && let Some((p, table)) = core.view()
        {
            for (_, commit) in table.commits(from, to, p) {
                if commit.records > 0 {
                    backlog.push(commit.tid);
                    if backlog.len() == limit {
                        break;
                    }
                }
            }
        }
        let mut tids = core.redb.indexed_tids(from, to, limit)?;
        if backlog.is_empty() {
            return Ok(tids);
        }
        tids.extend(backlog);
        tids.sort_unstable();
        tids.dedup();
        tids.truncate(limit);
        Ok(tids)
    }

    fn current_from(&self, from: Oid) -> Result<Option<(Oid, Record)>> {
        let core = &self.core;
        let mut found: Option<(Oid, Record)> = None;
        if let Some((p, table)) = core.confirmed_view()
            && let Some(oid) = table.first_oid_from(from, p)
        {
            let (serial, frame) = table
                .newest_before(oid, Tid::MAX, p)
                .expect("the oid has a version");
            found = Some((oid, record(oid, serial, frame, self.frames())?));
        }
        if let Some((oid, _)) = &found
            && *oid == from
        {
            return Ok(found);
        }
        let tables = core.redb.current_from(from)?;
        Ok(match (found, tables) {
            (Some(table), Some(tables)) if tables.0 < table.0 => Some(tables),
            (Some(table), _) => Some(table),
            (None, tables) => tables,
        })
    }

    fn pack_watermark(&self) -> Result<Tid> {
        self.core.redb.pack_watermark()
    }

    fn object_count(&self) -> Option<u64> {
        self.core.redb.object_count()
    }

    fn stored_bytes(&self, clock: &Arc<dyn Clock>) -> Option<(u64, Walk)> {
        Some(self.core.redb.stored_bytes(clock))
    }

    fn record_keys(&self, from: Oid, limit: usize) -> Result<Vec<(Oid, Tid)>> {
        let core = &self.core;
        let backlog = match core.view() {
            Some((p, table)) => table.keys(from, limit, p),
            None => Vec::new(),
        };
        let tables = core.redb.record_keys(from, limit)?;
        if backlog.is_empty() {
            return Ok(tables);
        }
        let mut merged: Vec<(Oid, Tid)> = Vec::with_capacity(tables.len() + backlog.len());
        let (mut a, mut b) = (
            tables.into_iter().peekable(),
            backlog.into_iter().peekable(),
        );
        loop {
            let key = match (a.peek(), b.peek()) {
                (Some(x), Some(y)) if x == y => {
                    b.next();
                    a.next()
                }
                (Some(x), Some(y)) if x < y => a.next(),
                (Some(_), Some(_)) | (None, Some(_)) => b.next(),
                (Some(_), None) => a.next(),
                (None, None) => break,
            };
            let key = key.expect("a key");
            if merged.len() >= limit && merged.last().is_some_and(|&(last, _)| last != key.0) {
                break;
            }
            merged.push(key);
        }
        Ok(merged)
    }

    fn txn_records(&self, tid: Tid) -> Result<Option<TxnRecords>> {
        let core = &self.core;
        if let Some((p, table)) = core.view()
            && let Some((entry, commit)) = table.commit(tid, p)
        {
            let row = txn_row(entry, &commit.ops, tid, self.frames())?;
            let mut records = Vec::with_capacity(commit.records);
            for op in &entry.ops[commit.ops.clone()] {
                if op.kind == OpKind::Record {
                    let read = record(op.oid, tid, entry.frame(op), self.frames())?;
                    records.push((op.oid, read.data));
                }
            }
            records.sort_by_key(|&(oid, _)| oid);
            return Ok(Some((row, records)));
        }
        core.redb.txn_records(tid)
    }

    fn txn_data_lens(&self, tid: Tid) -> Result<Vec<(Oid, u64)>> {
        let core = &self.core;
        // A whole commit comes from one source: the unfolded table, else
        // the tables.
        if let Some((p, table)) = core.view()
            && let Some((entry, commit)) = table.commit(tid, p)
        {
            let mut lens = Vec::with_capacity(commit.records);
            for op in &entry.ops[commit.ops.clone()] {
                if op.kind == OpKind::Record {
                    let len = data_len(op.oid, tid, entry.frame(op), self.frames())?;
                    lens.push((op.oid, len));
                }
            }
            lens.sort_unstable_by_key(|&(oid, _)| oid);
            return Ok(lens);
        }
        core.redb.txn_data_lens(tid)
    }

    fn sync(&self) -> Result<()> {
        self.core.redb.sync()
    }

    fn set_before_sync(&self, hook: Arc<dyn BeforeSync>) {
        self.core.redb.set_before_sync(hook);
    }

    fn abandon(&self) {
        Backend::close(self, false);
        self.core.redb.keep_open();
    }

    #[cfg(feature = "testing")]
    fn read_stored(&self, key: crate::testing::Key) -> Result<Option<Bytes>> {
        self.core.redb.read_stored(key)
    }

    #[cfg(feature = "testing")]
    fn write_stored(&self, key: crate::testing::Key, bytes: &[u8]) -> Result<()> {
        self.core.redb.write_stored(key, bytes)
    }

    #[cfg(feature = "testing")]
    fn write_meta_stored(&self, key: &str, value: Option<&[u8]>) -> Result<()> {
        self.core.redb.write_meta_stored(key, value)
    }

    #[cfg(feature = "testing")]
    fn write_kv_stored(
        &self,
        flavour: Option<Flavour>,
        row: &[u8],
        bytes: Option<&[u8]>,
    ) -> Result<()> {
        self.core.redb.write_kv_stored(flavour, row, bytes)
    }

    #[cfg(feature = "testing")]
    fn remove_index_key_for_test(&self, tid: Tid, oid: Oid) -> Result<()> {
        self.core.redb.remove_index_key_for_test(tid, oid)
    }

    #[cfg(feature = "testing")]
    fn remove_record_for_test(&self, oid: Oid, tid: Tid) -> Result<()> {
        self.core.redb.remove_record_for_test(oid, tid)
    }

    fn sequence_end(&self, name: &str) -> Result<Option<u64>> {
        self.core.redb.sequence_end(name)
    }

    fn sequence_names(&self) -> Result<Vec<String>> {
        self.core.redb.sequence_names()
    }

    fn scrub_rows(
        &self,
        table: crate::scrub::Table,
        after: Option<&[u8]>,
        limit: usize,
        bytes: usize,
    ) -> Result<Vec<crate::scrub::ScanRow>> {
        // The tables alone: `scrub_log` reads the entries of the backlog
        // from the disk.
        self.core.redb.scrub_rows(table, after, limit, bytes)
    }

    fn scrub_log(
        &self,
        each: &mut dyn FnMut(crate::scrub::LogItem) -> std::ops::ControlFlow<()>,
    ) -> std::ops::ControlFlow<()> {
        self.scrub(each)
    }

    fn kv_row(&self, flavour: Flavour, row: &[u8]) -> Result<Option<Bytes>> {
        let core = &self.core;
        if let Some((p, table)) = core.confirmed_view()
            && let Some(op) = table.row(flavour, row, p)
        {
            return Ok(op.map(<[u8]>::to_vec));
        }
        core.redb.kv_row(flavour, row)
    }

    fn kv_rows(
        &self,
        flavour: Flavour,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let core = &self.core;
        if limit == 0 {
            return Ok(Vec::new());
        }
        // The table first: its ops up to `limit` writes.
        let (ops, cut) = match core.confirmed_view() {
            Some((p, table)) => table.rows(flavour, from, to, p, limit),
            None => (Vec::new(), false),
        };
        if ops.is_empty() {
            return core.redb.kv_rows(flavour, from, to, limit);
        }
        // When the table gave `limit` writes, no row after the last of them
        // can be in the result.
        let last_op = ops.last().map(|(key, _)| key.clone()).expect("an op");
        let bound: Bound<&[u8]> = if cut { Included(&last_op) } else { to };
        let mut out: Vec<(Bytes, Bytes)> = Vec::new();
        let mut ops = ops.into_iter().peekable();
        let mut chunk: VecDeque<(Bytes, Bytes)> = VecDeque::new();
        let mut cursor: Option<Bytes> = None;
        let mut tables_done = false;
        while out.len() < limit {
            if chunk.is_empty() && !tables_done {
                let start = match &cursor {
                    Some(key) => Excluded(key.as_slice()),
                    None => from,
                };
                let rows = if super::table::empty_range(start, bound) {
                    Vec::new()
                } else {
                    core.redb.kv_rows(flavour, start, bound, limit)?
                };
                tables_done = rows.len() < limit;
                if let Some((key, _)) = rows.last() {
                    cursor = Some(key.clone());
                }
                chunk.extend(rows);
            }
            let take_op = match (chunk.front(), ops.peek()) {
                (None, None) => break,
                (Some(row), Some((key, _))) => {
                    if row.0 == *key {
                        chunk.pop_front();
                        true
                    } else {
                        row.0 > *key
                    }
                }
                (None, Some(_)) => true,
                (Some(_), None) => false,
            };
            if take_op {
                let (key, frame) = ops.next().expect("an op");
                if let Some(frame) = frame {
                    out.push((key, frame));
                }
            } else {
                out.push(chunk.pop_front().expect("a row"));
            }
        }
        Ok(out)
    }

    fn text_newest(&self, prefix: &[u8], before: Tid) -> Result<Option<(Bytes, Bytes)>> {
        let core = &self.core;
        if let Some((p, table)) = core.view()
            && let Some((key, frame)) = table.text_newest(prefix, before, p)
        {
            return Ok(Some((key.to_vec(), frame.to_vec())));
        }
        core.redb.text_newest(prefix, before)
    }

    fn text_newest_key(&self, prefix: &[u8], before: Tid) -> Result<Option<Bytes>> {
        let core = &self.core;
        if let Some((p, table)) = core.view()
            && let Some((key, _)) = table.text_newest(prefix, before, p)
        {
            return Ok(Some(key.to_vec()));
        }
        core.redb.text_newest_key(prefix, before)
    }

    fn text_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let core = &self.core;
        if limit == 0 {
            return Ok(Vec::new());
        }
        // The table first: a commit leaves it only after the tables hold
        // it, so the read of the tables after it misses no commit.
        let backlog = match core.view() {
            Some((p, table)) => table.text_rows(from, to, p, limit),
            None => Vec::new(),
        };
        let tables = core.redb.text_rows(from, to, limit)?;
        if backlog.is_empty() {
            return Ok(tables);
        }
        let mut merged: BTreeMap<Bytes, Bytes> = tables.into_iter().collect();
        merged.extend(backlog);
        Ok(merged.into_iter().take(limit).collect())
    }

    fn text_txn_keys(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Bytes>> {
        let core = &self.core;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let backlog = match core.view() {
            Some((p, table)) => table.text_txn_keys(from, to, p, limit),
            None => Vec::new(),
        };
        let mut keys = core.redb.text_txn_keys(from, to, limit)?;
        if backlog.is_empty() {
            return Ok(keys);
        }
        keys.extend(backlog);
        keys.sort_unstable();
        keys.dedup();
        keys.truncate(limit);
        Ok(keys)
    }

    #[cfg(feature = "testing")]
    fn write_text_stored(&self, index: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.core.redb.write_text_stored(index, key, bytes)
    }

    #[cfg(feature = "testing")]
    fn write_previous_format_for_test(&self) -> Result<()> {
        self.core.redb.write_previous_format_for_test()
    }

    #[cfg(feature = "testing")]
    fn create_table_for_test(&self, name: &str) -> Result<()> {
        self.core.redb.create_table_for_test(name)
    }

    fn pair_rows(&self) -> Result<PairRows> {
        self.core.redb.pair_rows()
    }

    fn stored_format(&self) -> Result<Option<StoredFormat>> {
        self.core.redb.stored_format()
    }

    fn kv_expiry_has(&self, key: &[u8]) -> Result<bool> {
        let core = &self.core;
        if let Some((p, table)) = core.confirmed_view()
            && table.has_expiry(key, p)
        {
            return Ok(true);
        }
        core.redb.kv_expiry_has(key)
    }

    fn outbox_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
        frames: bool,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let core = &self.core;
        if limit == 0 {
            return Ok(Vec::new());
        }
        // The table first: a commit leaves it only after the tables hold
        // it, so the read of the tables after it misses no commit.
        let backlog = match core.view() {
            Some((p, table)) => table.messages(from, to, p, limit, frames),
            None => Vec::new(),
        };
        let tables = core.redb.outbox_rows(from, to, limit, frames)?;
        if backlog.is_empty() {
            return Ok(tables);
        }
        let mut merged: BTreeMap<Bytes, Bytes> = tables.into_iter().collect();
        merged.extend(backlog);
        Ok(merged.into_iter().take(limit).collect())
    }

    fn consumer_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.core.redb.consumer_rows(from, to, limit)
    }

    fn has_outbox(&self) -> Result<bool> {
        let core = &self.core;
        if core
            .counters
            .messages
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            return Ok(true);
        }
        core.redb.has_outbox()
    }

    #[cfg(feature = "testing")]
    fn write_outbox_stored(&self, consumers: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.core.redb.write_outbox_stored(consumers, key, bytes)
    }

    fn mark_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        let core = &self.core;
        if limit == 0 {
            return Ok(Vec::new());
        }
        // The table first: a commit leaves it only after the tables hold
        // it, so the read of the tables after it misses no commit.
        let backlog = match core.confirmed_view() {
            Some((p, table)) => table.marks(from, to, p),
            None => Vec::new(),
        };
        if backlog.is_empty() {
            return core.redb.mark_rows(from, to, limit);
        }
        // Each removal of the backlog hides at most one row of the tables,
        // so the first `limit` rows after the merge are in this read.
        let removals = backlog.iter().filter(|(_, frame)| frame.is_none()).count();
        let tables = core
            .redb
            .mark_rows(from, to, limit.saturating_add(removals))?;
        let mut merged: BTreeMap<Bytes, Bytes> = tables.into_iter().collect();
        for (key, frame) in backlog {
            match frame {
                Some(frame) => merged.insert(key, frame),
                None => merged.remove(&key),
            };
        }
        Ok(merged.into_iter().take(limit).collect())
    }

    fn has_marks(&self) -> Result<bool> {
        let core = &self.core;
        if core
            .counters
            .marks
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            return Ok(true);
        }
        core.redb.has_marks()
    }

    fn kept_rows(
        &self,
        from: Bound<&[u8; 16]>,
        to: Bound<&[u8; 16]>,
        limit: usize,
    ) -> Result<Vec<([u8; 16], Bytes)>> {
        self.core.redb.kept_rows(from, to, limit)
    }

    #[cfg(feature = "testing")]
    fn write_mark_stored(&self, kept: bool, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.core.redb.write_mark_stored(kept, key, bytes)
    }

    fn window_rows(
        &self,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        self.core.redb.window_rows(from, to, limit)
    }

    #[cfg(feature = "testing")]
    fn write_window_stored(&self, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.core.redb.write_window_stored(key, bytes)
    }

    #[cfg(feature = "testing")]
    fn write_vector_stored(&self, key: &[u8], bytes: Option<&[u8]>) -> Result<()> {
        self.core.redb.write_vector_stored(key, bytes)
    }

    fn has_kv(&self, flavour: Flavour) -> Result<bool> {
        let core = &self.core;
        let index = match flavour {
            Flavour::Ephemeral => 0,
            Flavour::Durable => 1,
        };
        if core.counters.kv[index].load(std::sync::atomic::Ordering::Acquire) > 0 {
            return Ok(true);
        }
        core.redb.has_kv(flavour)
    }
}
