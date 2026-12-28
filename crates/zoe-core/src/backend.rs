//! The storage trait that backends implement.
//!
//! The core, not the backend, implements locking, two-phase commit,
//! conflict resolution, invalidations and blobs. A backend stores and
//! reads bytes under the keys of the data model.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::ops::{Bound, ControlFlow, Deref};
use std::sync::Arc;

use crate::clock::Clock;
use crate::commit::Observer;
use crate::error::{Result, ZoeError};
use crate::format::declared::StoredFormat;
use crate::format::pair::PairRows;
use crate::format::{self, Codec, Frame, Frames, KeySpace};
use crate::kv::{Flavour, Swept};
pub(crate) use crate::redb::Walk;
use crate::scrub::{LogItem, ScanRow, Table};
use crate::stream::Commit;
use crate::types::{Oid, Tid};

/// The bytes of a pickle or of a metadata field.
pub type Bytes = Vec<u8>;

/// The number of rows of `pack_kept` that one read of `kept_history` asks
/// for.
const KEPT_HISTORY_CHUNK: usize = 256;

/// Rows of a table, each key with its frame as stored, in key order.
pub(crate) type Rows = Vec<(Bytes, Bytes)>;

/// An iterator over the transaction log, in tid order.
pub type TxnIter<'a> = Box<dyn Iterator<Item = Result<TxnMeta>> + 'a>;

/// The row of a transaction and its records, as `(oid, pickle)`, from one
/// snapshot.
pub type TxnRecords = (TxnMeta, Vec<(Oid, Bytes)>);

/// The length from which `Pickle` holds the bytes of the backend. A copy of
/// a shorter pickle costs less than the reference.
const HELD_PICKLE: usize = 16 << 10;

/// The pickle of a record that a load found.
///
/// A long pickle that the store holds as it is stays in its place: a page of
/// the cache or an entry of the log. So a caller that copies the pickle
/// makes the only copy. The reference keeps that memory and the snapshot of
/// the read, also after the drop of the store. Drop it soon, and before the
/// store: the close of the database waits for it, and it writes to the file.
pub struct Pickle(Place);

/// Where the bytes of a `Pickle` are.
enum Place {
    Owned(Bytes),
    /// The last `len` bytes of a frame that the backend holds.
    Held {
        frame: Box<dyn AsRef<[u8]> + Send + Sync>,
        len: usize,
    },
}

impl Pickle {
    /// Tell if the pickle refers to memory of the store.
    pub fn is_held(&self) -> bool {
        matches!(self.0, Place::Held { .. })
    }
}

impl Deref for Pickle {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match &self.0 {
            Place::Owned(data) => data,
            Place::Held { frame, len } => {
                let frame = (**frame).as_ref();
                &frame[frame.len() - len..]
            }
        }
    }
}

impl From<Bytes> for Pickle {
    fn from(data: Bytes) -> Self {
        Self(Place::Owned(data))
    }
}

impl From<Pickle> for Bytes {
    fn from(pickle: Pickle) -> Self {
        match pickle.0 {
            Place::Owned(data) => data,
            Place::Held { .. } => pickle.to_vec(),
        }
    }
}

impl fmt::Debug for Pickle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        (**self).fmt(f)
    }
}

/// One version of one object: a row of the `records` key space.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record<D = Bytes> {
    /// The tid that wrote this version. It is the serial of the record.
    pub tid: Tid,
    /// The serial of the previous version of the object.
    pub prev: Tid,
    /// The pickle bytes. An empty value marks a deletion by
    /// `deleteObject`. Pack removes records and writes no deletion.
    pub data: D,
}

impl Record<Pickle> {
    /// Return the version `tid` whose record frame is `frame`. `decode`
    /// checks the frame and decodes it. The payload is the end of a frame,
    /// so the data that a decode borrows is the end too.
    pub(crate) fn held<F>(
        tid: Tid,
        frame: F,
        decode: impl for<'a> FnOnce(&'a [u8]) -> Result<Frame<'a>>,
    ) -> Result<Self>
    where
        F: AsRef<[u8]> + Send + Sync + 'static,
    {
        let Frame { prev, data, .. } = decode(frame.as_ref())?;
        let len = match data {
            Cow::Borrowed(data) if data.len() >= HELD_PICKLE => data.len(),
            data => {
                return Ok(Self {
                    tid,
                    prev,
                    data: data.into_owned().into(),
                });
            }
        };
        let frame = Box::new(frame);
        Ok(Self {
            tid,
            prev,
            data: Pickle(Place::Held { frame, len }),
        })
    }
}

impl From<Record> for Record<Pickle> {
    fn from(record: Record) -> Self {
        Self {
            tid: record.tid,
            prev: record.prev,
            data: record.data.into(),
        }
    }
}

/// The blob record of one blob file: a row of the `blobs` key space. The
/// file itself is in the blob store, at the path of its `(oid, tid)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlobRecord {
    /// The BLAKE3 hash of the bytes of the blob file.
    pub hash: [u8; 32],
    /// The size of the blob file in bytes.
    pub size: u64,
}

/// The metadata of one version of one object, for `history`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordMeta {
    /// The tid that wrote this version.
    pub tid: Tid,
    /// The serial of the previous version of the object.
    pub prev: Tid,
    /// The size of the pickle in bytes.
    pub size: u64,
}

/// How one version of one object is stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordEncoding {
    /// The codec of the stored payload.
    pub codec: Codec,
    /// The length of the payload as stored.
    pub stored_len: u64,
    /// The length of the pickle.
    pub data_len: u64,
}

/// The state of a transaction in the transaction log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnStatus {
    /// The finish record of the transaction is not written yet. The format
    /// declares this status, and nothing writes it.
    Committing,
    /// The transaction is complete and durable.
    Committed,
}

/// A row of the `txns` key space: one transaction of the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnMeta {
    /// The tid of the transaction.
    pub tid: Tid,
    /// The user name that ZODB gives to the transaction.
    pub user: Bytes,
    /// The description that ZODB gives to the transaction.
    pub description: Bytes,
    /// The pickled extension data of the transaction.
    pub extension: Bytes,
    /// The number of objects that the transaction wrote.
    pub oid_count: u64,
    /// The state of the transaction.
    pub status: TxnStatus,
}

/// The plan of a commit batch: what the leader knows of the batch before it
/// encodes anything (ADR 0056). The lengths come from the index of the
/// staging of each member, so the plan reads no pickle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchPlan {
    /// The last tid of the store before the batch.
    pub(crate) previous: Tid,
    /// The bytes of the pickles of the records of the batch.
    pub(crate) pickle_bytes: u64,
    /// The bytes of the pickles of its large records.
    pub(crate) large_bytes: u64,
    /// The size of the batch in the backlog of the log. On a plain store,
    /// it is never below the size that the batch takes there. It does not
    /// count the bytes that the seals of an encrypted store add.
    pub(crate) estimate: u64,
    /// True when each member of the batch with a tid is a deferred
    /// restore.
    pub(crate) deferred: bool,
    /// True when the batch is one commit.
    pub(crate) alone: bool,
    /// True when the pause before the batch was longer than the last batch
    /// of large records took. So the disk has the time to write the batch
    /// twice.
    pub(crate) rested: bool,
}

impl BatchPlan {
    /// Tell if the large records hold at least half of the pickle bytes.
    pub(crate) fn is_large(&self) -> bool {
        self.large_bytes > 0 && self.large_bytes.saturating_mul(2) >= self.pickle_bytes
    }
}

/// The work that a backend runs before a durable commit that makes deferred
/// commits durable. The blob store places the blobs that wait for that
/// commit, so a durable blob record always has its file.
pub trait BeforeSync: Send + Sync {
    /// Make durable what the deferred commits need before they become
    /// durable. An error fails the durable commit.
    fn before_sync(&self) -> Result<()>;
}

/// A durable store of records and transactions.
///
/// The trait is dyn-compatible, so that the configuration can select the
/// backend when the store opens.
pub trait Backend: Send + Sync {
    /// Return the newest version of `oid` with a tid lower than `tid`.
    fn load_before(&self, oid: Oid, tid: Tid) -> Result<Option<Record>>;

    /// Return the serial of the current version of each oid of `oids`, in
    /// the order of `oids`: the tid of its newest record, or `None` for an
    /// oid without a record. A backend can read them all in one snapshot,
    /// from the keys of the records alone, so the call decodes no record.
    ///
    /// This default loads each current record with `load_before` at
    /// `Tid::MAX`.
    fn current_serials(&self, oids: &mut dyn Iterator<Item = Oid>) -> Result<Vec<Option<Tid>>> {
        oids.map(|oid| Ok(self.load_before(oid, Tid::MAX)?.map(|record| record.tid)))
            .collect()
    }

    /// Return the pickle that `tid` wrote for `oid`.
    fn load_serial(&self, oid: Oid, tid: Tid) -> Result<Option<Bytes>>;

    /// Return how the record that `tid` wrote for `oid` is stored.
    fn record_info(&self, oid: Oid, tid: Tid) -> Result<Option<RecordEncoding>>;

    /// Return the blob record that `tid` wrote for `oid`.
    fn load_blob(&self, oid: Oid, tid: Tid) -> Result<Option<BlobRecord>>;

    /// Tell if the store holds at least one blob record.
    fn has_blobs(&self) -> Result<bool>;

    /// Return the oid and the tid of the first blob records of the store,
    /// in key order, at most `limit`. The call reads the keys alone, so it
    /// needs no key of an encrypted store. The open looks for the files of
    /// these records in the blob directory. This default gives none, and
    /// the open then takes any blob directory with a layout file.
    fn first_blobs(&self, limit: usize) -> Result<Vec<(Oid, Tid)>> {
        let _ = limit;
        Ok(Vec::new())
    }

    /// Return the tid of the last committed transaction.
    fn last_tid(&self) -> Tid;

    /// Return how the store writes and reads its frames: the branch id
    /// that each frame carries, the branch id of an overlay (ADR 0063) or
    /// `MAIN_BRANCH` for a store that is not a fork, and the seal of an
    /// encrypted store (ADR 0065). A reader of a frame that the backend
    /// gives as it is checks and decodes the frame with it. This default
    /// gives the frames of a plain store that is not a fork.
    fn frames(&self) -> &Frames {
        static MAIN: Frames = Frames::plain(format::MAIN_BRANCH);
        &MAIN
    }

    /// Return the backend of the overlay of a fork (ADR 0063), or `None`
    /// for a store that is not a fork. The pack of a fork and `zoe verify`
    /// read the rows of the overlay alone with it. This default gives
    /// `None`.
    fn overlay(&self) -> Option<&dyn Backend> {
        None
    }

    /// Open a write transaction of the tables. These use it: a direct
    /// batch, a pack batch, a batch of a revert, a write of the close of
    /// the retention windows, a sequence reservation, a sweep step, a write
    /// of a consumer of the outbox, a write of the rows of `format::pair`,
    /// and a restore of durable rows, of marks, of the end of a sequence or
    /// of the pack watermark. `sync`, a slice of
    /// the fold, and a write of derivations or of vectors do not use it.
    fn begin_write(&self) -> Result<Box<dyn WriteTxn + '_>>;

    /// Return the write of the commit batch that `plan` describes. The
    /// leader calls it under the commit sequencer, after it gave the tids
    /// and before it places the blob files.
    ///
    /// A backend with a write-ahead log chooses the path of the batch and
    /// runs its waits for the fold (ADR 0056): the write appends the batch
    /// to the log, or writes it into the tables. This default returns
    /// `begin_write`: each batch goes into the tables.
    fn begin_batch(&self, plan: &BatchPlan) -> Result<Box<dyn WriteTxn + '_>> {
        let _ = plan;
        self.begin_write()
    }

    /// Fold each commit up to `tid` into the tables, and wait until no
    /// commit up to `tid` is left in the log alone (ADR 0056). A failed
    /// fold gives `Halted`. This default has no log: it returns at once.
    fn fold(&self, tid: Tid) -> Result<()> {
        let _ = tid;
        Ok(())
    }

    /// Return the last tid that a standby confirmed, or `Tid::MAX` for a
    /// store that waits for no standby (ADR 0075, section 3). The fold takes
    /// no commit after it, and these reads give nothing of one:
    /// `load_before_next`, `history`, `txns_before`, `current_from`,
    /// `kv_row`, `kv_rows`, `kv_expiry_has` and `mark_rows`. The other reads
    /// serve the commit path too, so they give each commit of the log.
    /// This default waits for no standby.
    fn confirmed(&self) -> Tid {
        Tid::MAX
    }

    /// Raise the confirmed tid to `tid`. `Tid::MAX` ends the wait for a
    /// standby. A lower tid changes nothing.
    fn confirm(&self, tid: Tid) {
        let _ = tid;
    }

    /// Wait for a standby from now on: set the confirmed tid to `last`, the
    /// last tid of the store. The caller holds the commit sequencer.
    fn await_standby(&self, last: Tid) {
        let _ = last;
    }

    /// Tell if the backlog of the log has room for a commit batch of `bytes`
    /// bytes, so that `begin_batch` does not wait for the fold. This default
    /// has no log.
    fn has_room(&self, bytes: u64) -> bool {
        let _ = bytes;
        true
    }

    /// Wait until `has_room` is true. A failed fold gives `Halted`. The
    /// caller holds no lock: the wait can be as long as the wait for a
    /// standby.
    fn wait_for_room(&self, bytes: u64) -> Result<()> {
        let _ = bytes;
        Ok(())
    }

    /// Return the bytes of the backlog of the log (ADR 0056). This default
    /// has no log: it gives 0.
    fn backlog_bytes(&self) -> u64 {
        0
    }

    /// Return the whole commits after `after` and at or before `to` that the
    /// log did not fold yet, in tid order, until the bytes of their ops
    /// reach `bytes`, and at least one when there is one. `None` tells that
    /// the log does not hold each of them: then the tables do. This default
    /// has no log: it gives `None`.
    fn logged_commits(&self, _after: Tid, _to: Tid, _bytes: u64) -> Result<Option<Vec<Commit>>> {
        Ok(None)
    }

    /// Return a backend for reads over one snapshot of the tables. It reads
    /// neither the log nor a later write, and its `last_tid` is the last tid
    /// of the snapshot. While it exists, the writes make the database file
    /// longer. This default has no such snapshot: it fails.
    fn frozen(&self) -> Result<Box<dyn Backend>> {
        Err(ZoeError::Unsupported("the backend gives no snapshot"))
    }

    /// Return the previous tid and the last tid of the entry of the log
    /// that the open cut while its header passed (ADR 0056, section 12).
    /// This default has no log: it gives `None`.
    fn cut_at_open(&self) -> Option<(Tid, Tid)> {
        None
    }

    /// Tell if the fold of the log failed. The store then halts at the next
    /// lock of the commit sequencer. This default has no log: it gives
    /// false.
    fn fold_failed(&self) -> bool {
        false
    }

    /// Give the backend the observer of the store, for the metrics of the
    /// fold. This default keeps nothing.
    fn set_observer(&self, observer: Arc<dyn Observer>) {
        let _ = observer;
    }

    /// Close the log before the database closes (ADR 0056, section 13).
    /// With `fold`, fold the whole backlog and mark each segment spare;
    /// without it, as for a halted store, leave the log to the next open.
    /// This default has no log: it does nothing.
    fn close(&self, fold: bool) {
        let _ = fold;
    }

    /// Iterate over the transactions from `from` to `to`, both included,
    /// in tid order. A row that does not decode gives its error, and the
    /// iterator goes on. A failed scan gives its error and ends the
    /// iterator. A backend can read the rows as the iterator goes, from
    /// one snapshot.
    fn iter_txns(&self, from: Tid, to: Tid) -> TxnIter<'_>;

    /// Return at most `limit` versions of `oid`, newest first.
    fn history(&self, oid: Oid, limit: usize) -> Result<Vec<RecordMeta>>;

    /// Return the rows of at most `limit` transactions with a tid lower
    /// than `before`, newest first, from one snapshot. A row that does not
    /// decode fails the call. The undo log reads the transactions with it.
    ///
    /// This default reads every row before `before` with `iter_txns`, so
    /// its cost grows with the log. The redb backend reads back from
    /// `before`, and its cost is the size of its result.
    fn txns_before(&self, before: Tid, limit: usize) -> Result<Vec<TxnMeta>> {
        if before == Tid::ZERO || limit == 0 {
            return Ok(Vec::new());
        }
        let rows: Vec<TxnMeta> = self
            .iter_txns(Tid::ZERO, Tid(before.0 - 1))
            .collect::<Result<_>>()?;
        Ok(rows.into_iter().rev().take(limit).collect())
    }

    /// Return the newest version of `oid` with a tid lower than `tid`, and
    /// the serial of the oldest version of `oid` with a tid at or after
    /// `tid`. One snapshot gives both.
    fn load_before_next(&self, oid: Oid, tid: Tid)
    -> Result<(Option<Record<Pickle>>, Option<Tid>)>;

    /// Return the oids that each transaction from `from` to `to` wrote,
    /// both bounds included. The oids of a transaction are in ascending
    /// order. One snapshot gives the whole map.
    ///
    /// The map comes from the transaction index. The call reads only the
    /// index keys of the range and no record, so its cost is the size of
    /// the result. A key outside the range, or a key that does not come
    /// after the key before it, is `CorruptTxn`. The iterator takes only
    /// the tids of the map: `txn_records` reads the oids of each
    /// transaction with their records.
    fn txn_oids(&self, from: Tid, to: Tid) -> Result<BTreeMap<Tid, Vec<Oid>>>;

    /// Return the tids from `from` to `to`, both included, that have keys
    /// in the transaction index, in tid order. The list stops at `limit`
    /// tids. One snapshot gives the list. The call reads only the index. A
    /// key outside the range, or a key that does not come after the key
    /// before it, is `CorruptTxn`, as in `txn_oids`.
    ///
    /// This default calls `txn_oids`, which holds every oid of the range.
    /// So its memory grows with the range. A backend must override this
    /// method to bound the memory of the transaction iterator: the
    /// override keeps only the tids, at most `limit` of them. The redb
    /// backend does this.
    fn indexed_tids(&self, from: Tid, to: Tid, limit: usize) -> Result<Vec<Tid>> {
        Ok(self.txn_oids(from, to)?.into_keys().take(limit).collect())
    }

    /// Return the first oid at or after `from` that has a version, with
    /// its newest version.
    fn current_from(&self, from: Oid) -> Result<Option<(Oid, Record)>>;

    /// Return the tid of the last pack, from `pack_watermark` in `meta`.
    /// A store that was never packed gives `Tid::ZERO`.
    fn pack_watermark(&self) -> Result<Tid>;

    /// Return the object count of the store, `object_count` in `meta`:
    /// the number of distinct oids that have at least one record, a
    /// deletion included. The value is the count of the last write that
    /// changed records. A store without a count gives `None`. This default
    /// gives `None`. A backend that keeps no count uses this default.
    fn object_count(&self) -> Option<u64> {
        None
    }

    /// Return the bytes that the store holds, as its quota counts them,
    /// and the state of the walk of the tables. Start the walk on a thread
    /// of `clock` when it did not start and the store keeps no count that is
    /// right. This default gives `None`. A
    /// backend that keeps no such number uses this default.
    fn stored_bytes(&self, clock: &Arc<dyn Clock>) -> Option<(u64, Walk)> {
        let _ = clock;
        None
    }

    /// Return the keys of the records of the oids from `from` up, in key
    /// order. The list stops after the first oid that brings it to `limit`
    /// keys or more, so it holds all the keys of each oid in it. One
    /// snapshot gives the list.
    fn record_keys(&self, from: Oid, limit: usize) -> Result<Vec<(Oid, Tid)>>;

    /// Return the transaction row of `tid` and the records that the
    /// transaction index gives for `tid`, in oid order, in one snapshot.
    /// Return `None` when the row does not exist and no index key of `tid`
    /// is left.
    ///
    /// An index key without its record is `CorruptTxn`. Index keys of a
    /// `tid` that has no row are `CorruptTxn` too, and so is a key of
    /// another tid or a key that does not come after the key before it.
    /// The caller compares the records with the oid count of the row.
    fn txn_records(&self, tid: Tid) -> Result<Option<TxnRecords>>;

    /// Return the oid and the data length of each record that the
    /// transaction index gives for `tid`, in oid order. A deletion has the
    /// length 0. The call verifies each record frame and decodes no
    /// payload (`Frames::data_len`): a zstd payload states its data length,
    /// and only a sealed payload opens.
    ///
    /// A backend reads the index keys and the records in one snapshot, as
    /// `txn_records` does, so an index key without its record is
    /// `CorruptTxn`. This default reads the index with `txn_oids` and each
    /// record with `record_info`, which decodes it, each in a snapshot of
    /// its own: a record that is gone at its read adds nothing.
    fn txn_data_lens(&self, tid: Tid) -> Result<Vec<(Oid, u64)>> {
        let oids = self.txn_oids(tid, tid)?.remove(&tid).unwrap_or_default();
        let mut lens = Vec::with_capacity(oids.len());
        for oid in oids {
            if let Some(record) = self.record_info(oid, tid)? {
                lens.push((oid, record.data_len));
            }
        }
        Ok(lens)
    }

    /// Make all committed writes durable, the commits of
    /// `WriteTxn::commit_deferred` included. `Store::sync` calls this
    /// barrier under the commit sequencer. A read-only backend has nothing
    /// to make durable.
    fn sync(&self) -> Result<()>;

    /// Run `hook` before each durable commit that makes deferred commits
    /// durable: `sync`, and each durable commit of a write while a commit
    /// of `WriteTxn::commit_deferred` is not durable yet. The store sets it
    /// once, when it opens. This default runs nothing: a backend that
    /// cannot defer a commit has nothing to run it for.
    fn set_before_sync(&self, hook: Arc<dyn BeforeSync>) {
        let _ = hook;
    }

    /// Leave the deferred commits that are not durable to the next open:
    /// stop the work of the backend, and never make them durable, not even
    /// at the close. The store calls it when it cannot place the waiting
    /// blobs of those commits. This default does nothing: a backend that
    /// cannot defer a commit has none.
    fn abandon(&self) {}

    /// Return the bytes stored under `key`, as stored. Only the test hook
    /// `testing` calls it. A backend without the hook gives a `Backend`
    /// error.
    #[cfg(feature = "testing")]
    fn read_stored(&self, key: crate::testing::Key) -> Result<Option<Bytes>> {
        Err(ZoeError::Backend(
            format!("no test hook to read {key:?}").into(),
        ))
    }

    /// Store `bytes` under `key`, with no check, in a write transaction of
    /// its own. Only the test hook `testing` calls it. A backend without
    /// the hook gives a `Backend` error.
    #[cfg(feature = "testing")]
    fn write_stored(&self, key: crate::testing::Key, bytes: &[u8]) -> Result<()> {
        let _ = bytes;
        Err(ZoeError::Backend(
            format!("no test hook to write {key:?}").into(),
        ))
    }

    /// Store `value` in the row `key` of `meta`, or remove the row when
    /// `value` is `None`, with no check, in a write transaction of its own.
    /// The open state of the backend does not change. Only the test hook
    /// `testing` calls it. A backend without the hook gives a `Backend`
    /// error.
    #[cfg(feature = "testing")]
    fn write_meta_stored(&self, key: &str, value: Option<&[u8]>) -> Result<()> {
        let _ = value;
        Err(ZoeError::Backend(
            format!("no test hook to write the meta row {key:?}").into(),
        ))
    }

    /// Store `bytes` in the row `row` of the namespaces of `flavour`, or in
    /// the index of the expiries for `None`, with no check, in a write
    /// transaction of its own. `None` for `bytes` removes the row. Only
    /// the test hook `testing` calls it. A backend without the hook gives
    /// a `Backend` error.
    #[cfg(feature = "testing")]
    fn write_kv_stored(
        &self,
        flavour: Option<Flavour>,
        row: &[u8],
        bytes: Option<&[u8]>,
    ) -> Result<()> {
        let _ = (flavour, row, bytes);
        Err(ZoeError::Backend(
            "no test hook to write a namespace row".into(),
        ))
    }

    /// Remove the key `(tid, oid)` of the transaction index and keep the
    /// record. A test uses it to damage a store. Fail with `NotFound` when
    /// the key does not exist.
    #[cfg(feature = "testing")]
    fn remove_index_key_for_test(&self, _tid: Tid, _oid: Oid) -> Result<()> {
        Err(ZoeError::Backend("this backend has no test hooks".into()))
    }

    /// Remove the record of `oid` at `tid` and keep its key in the
    /// transaction index. A test uses it to damage a store. Fail with
    /// `NotFound` when the record does not exist.
    #[cfg(feature = "testing")]
    fn remove_record_for_test(&self, _oid: Oid, _tid: Tid) -> Result<()> {
        Err(ZoeError::Backend("this backend has no test hooks".into()))
    }

    /// Return the rows of `table` after the key `after`, or from its first
    /// key for `None`, in key order, as they are stored: at most `limit`
    /// rows, and no row after the one that brings their bytes to `bytes`.
    /// The scrub reads the tables with it. One snapshot of the tables gives
    /// the rows and the check of their links (`scrub::Table`). A key that
    /// does not come after the key before it fails the call. The call reads
    /// the tables alone: `scrub_log` reads the log. This default fails.
    fn scrub_rows(
        &self,
        table: Table,
        after: Option<&[u8]>,
        limit: usize,
        bytes: usize,
    ) -> Result<Vec<ScanRow>> {
        let _ = (table, after, limit, bytes);
        Err(ZoeError::Backend("this backend has no scrub".into()))
    }

    /// Read the entries of the write-ahead log after the folded tid from
    /// the disk, check each, and give each entry and each fault to `each`.
    /// A `Break` of `each` stops the call. The scrub calls it. This default
    /// has no log: it gives nothing.
    fn scrub_log(&self, each: &mut dyn FnMut(LogItem) -> ControlFlow<()>) -> ControlFlow<()> {
        let _ = each;
        ControlFlow::Continue(())
    }

    /// Return the end of the reserved values of the sequence `name`: the
    /// first value that the store has not reserved. Return `None` when the
    /// sequence has no row.
    fn sequence_end(&self, name: &str) -> Result<Option<u64>>;

    /// Return the names of the sequences that have a row, in key order.
    /// One snapshot gives the list. The call reads only the keys, not the
    /// frames: `sequence_end` reads and checks the row of a name. A key
    /// that does not decode, such as a name that is not UTF-8, fails the
    /// whole call with an error, not a panic.
    fn sequence_names(&self) -> Result<Vec<String>>;

    /// Return the stored bytes of the row `row` of the namespaces of
    /// `flavour`, as stored: the caller checks the frame. A store without
    /// the table of the flavour has no row.
    fn kv_row(&self, flavour: Flavour, row: &[u8]) -> Result<Option<Bytes>>;

    /// Return the rows of the namespaces of `flavour` from `from` to `to`,
    /// in key order, at most `limit` of them, with their stored bytes. One
    /// snapshot gives the list. A key outside the bounds, or a key that
    /// does not come after the key before it, is `CorruptKv`. A store
    /// without the table of the flavour has no row.
    fn kv_rows(
        &self,
        flavour: Flavour,
        from: Bound<&[u8]>,
        to: Bound<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>>;

    /// Tell if the index of the expiries holds `key`.
    fn kv_expiry_has(&self, key: &[u8]) -> Result<bool>;

    /// Tell if the store has the table of the namespaces of `flavour`. The
    /// first commit that writes a key of the flavour creates it.
    fn has_kv(&self, flavour: Flavour) -> Result<bool>;

    /// Return the newest delta of `prefix`, a key of `text_deltas` without
    /// its tid, whose tid is before `before`: its key and its frame, as
    /// stored. The caller checks the frame. A key that the scan gives
    /// outside the prefix is `CorruptText`. The default has no delta.
    fn text_newest(&self, _prefix: &[u8], _before: Tid) -> Result<Option<(Bytes, Bytes)>> {
        Ok(None)
    }

    /// Return the key of the newest delta of `prefix` whose tid is before
    /// `before`, as `text_newest` gives it, without its frame. The default
    /// reads it through `text_newest`.
    fn text_newest_key(&self, prefix: &[u8], before: Tid) -> Result<Option<Bytes>> {
        Ok(self.text_newest(prefix, before)?.map(|(key, _)| key))
    }

    /// Return the rows of `text_deltas` from `from` to `to`, in key order,
    /// at most `limit` of them: the key and the frame of each, as stored.
    /// One snapshot gives the list. A key outside the bounds, or a key that
    /// does not come after the key before it, is `CorruptText`. The
    /// default has no delta.
    fn text_rows(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(Vec::new())
    }

    /// Return the keys of `text_txn` from `from` to `to`, in key order, at
    /// most `limit` of them. One snapshot gives the list. A key outside the
    /// bounds, or out of order, is `CorruptTxn` with the tid of the key.
    /// The default has no key.
    fn text_txn_keys(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<Bytes>> {
        Ok(Vec::new())
    }

    /// Store `bytes` under `key` in `text_deltas`, or in `text_txn` when
    /// `index` is true, or remove the row for `None`, as they are. The
    /// test hook damages a store with it. The default fails.
    #[cfg(feature = "testing")]
    fn write_text_stored(&self, _index: bool, _key: &[u8], _bytes: Option<&[u8]>) -> Result<()> {
        Err(ZoeError::Backend("no text deltas in this backend".into()))
    }

    /// Remove the tables of the deltas and write `ZOE format 3` in `meta`,
    /// as a store of format 3 has them. The test hook makes such a store
    /// with it. The default fails.
    #[cfg(feature = "testing")]
    fn write_previous_format_for_test(&self) -> Result<()> {
        Err(ZoeError::Backend("no text deltas in this backend".into()))
    }

    /// Return the identity of the store and its rows of a pair of servers
    /// (ADR 0075). The rows of a fork are those of its overlay. The default
    /// fails.
    fn pair_rows(&self) -> Result<PairRows> {
        Err(ZoeError::Backend("no identity in this backend".into()))
    }

    /// Return the format of the store: the name in the row `format`, and
    /// the declarations of format 5 and of format 6 that the store holds
    /// (ADR 0067, ADR 0071). The default gives `None`: a backend without
    /// the row.
    fn stored_format(&self) -> Result<Option<StoredFormat>> {
        Ok(None)
    }

    /// Create the declared table `name` of format 5 or of format 6, empty,
    /// in a write transaction of its own. A name that neither format
    /// declares is a `Backend` error. Only the test hook calls it. The
    /// default fails.
    #[cfg(feature = "testing")]
    fn create_table_for_test(&self, name: &str) -> Result<()> {
        Err(ZoeError::Backend(
            format!("no test hook to create the table {name}").into(),
        ))
    }

    /// Run `write` in one backend write of its own, outside the commit
    /// sequencer, with no sync (ADR 0064, section 7). The next durable
    /// commit of the store makes it durable. The write does not mark the
    /// tables unsynced. Return the number of values that it removed. The
    /// default fails: the backend keeps no derivation.
    fn write_derivations(&self, _write: &DerivationWrite<'_>) -> Result<u64> {
        Err(ZoeError::Backend("no derivations in this backend".into()))
    }

    /// Return the parts of the derivations from `from` to `to`, at most
    /// `limit`, from one snapshot: each key with its frame as stored. With
    /// `reverse`, the scan starts at `to`. The call checks no key: the
    /// caller checks that each key is inside the scan and in its order. A
    /// store without the table `derivations` gives none, and so does the
    /// default.
    fn derivation_rows(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _reverse: bool,
        _limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(Vec::new())
    }

    /// Tell if the store has the table `derivations`: a put wrote it once.
    /// The default gives false.
    fn has_derivations(&self) -> Result<bool> {
        Ok(false)
    }

    /// Write `bytes` as the stored frame of the part `key` of
    /// `derivations`, or remove the part when `bytes` is `None`, in a
    /// write transaction of its own. Only the test hook calls it. The
    /// default fails.
    #[cfg(feature = "testing")]
    fn write_derivation_stored(&self, _key: &[u8], _bytes: Option<&[u8]>) -> Result<()> {
        Err(ZoeError::Backend("no test hook for the derivations".into()))
    }

    /// Return the messages of `outbox` from `from` to `to`, in key order,
    /// at most `limit`: each key with its frame as stored, or with no bytes
    /// when `frames` is false. The tables and the backlog of the log give
    /// them: a message of the backlog counts when its commit is at or
    /// before the published tid of the log. The call checks no key: the
    /// caller checks that each key is inside the scan and in its order. A
    /// store without the table gives none, and so does the default.
    fn outbox_rows(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _limit: usize,
        _frames: bool,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(Vec::new())
    }

    /// Return the rows of `outbox_consumers` from `from` to `to`, in key
    /// order, at most `limit`, from one snapshot: each key with its frame
    /// as stored. The call checks no key. A store without the table gives
    /// none, and so does the default.
    fn consumer_rows(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(Vec::new())
    }

    /// Tell if the store has the table `outbox` or `outbox_consumers`, or
    /// a message in the backlog of the log. The default gives false.
    fn has_outbox(&self) -> Result<bool> {
        Ok(false)
    }

    /// Write `bytes` as the stored frame of `key` in `outbox`, or in
    /// `outbox_consumers` when `consumers` is true, or remove the row when
    /// `bytes` is `None`, in a write transaction of its own. Only the test
    /// hook calls it. The default fails.
    #[cfg(feature = "testing")]
    fn write_outbox_stored(
        &self,
        _consumers: bool,
        _key: &[u8],
        _bytes: Option<&[u8]>,
    ) -> Result<()> {
        Err(ZoeError::Backend("no test hook for the outbox".into()))
    }

    /// Return the marks of `pack_marks` from `from` to `to`, in key order,
    /// at most `limit`: each key with its frame as stored (ADR 0066,
    /// section 7). The tables and the backlog of the log give them: an op
    /// of the backlog counts when its commit is at or before the published
    /// tid of the log, and the last op on a key wins. The call checks no
    /// key. A store without the table gives none, and so does the default.
    fn mark_rows(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(Vec::new())
    }

    /// Tell if the store has the table `pack_marks`, or an op of the marks
    /// in the backlog of the log. The default gives false.
    fn has_marks(&self) -> Result<bool> {
        Ok(false)
    }

    /// Return the kept revisions of `pack_kept` from `from` to `to`, in key
    /// order, at most `limit`, from one snapshot: each key with its frame as
    /// stored. The call checks no key. A store without the table gives
    /// none, and so does the default.
    fn kept_rows(
        &self,
        _from: Bound<&[u8; 16]>,
        _to: Bound<&[u8; 16]>,
        _limit: usize,
    ) -> Result<Vec<([u8; 16], Bytes)>> {
        Ok(Vec::new())
    }

    /// Return the kept revisions of `oid` whose tids are from `from` to
    /// `to`, both included (ADR 0069, section 6): the newest `limit` of
    /// them, newest first, each with the length of its pickle.
    ///
    /// The default reads the rows of `kept_rows` and decodes them with
    /// `frames`. A key outside the range or out of order is
    /// `CorruptRecord`, and so is a row that does not decode. A store
    /// without the table gives none.
    fn kept_history(&self, oid: Oid, from: Tid, to: Tid, limit: usize) -> Result<Vec<(Tid, u64)>> {
        if from > to || limit == 0 {
            return Ok(Vec::new());
        }
        let start = format::record_key(oid, from);
        let end = format::record_key(oid, to);
        // The rows come in key order, oldest first. Keep the newest
        // `limit` of them, and decode only those.
        let mut newest: std::collections::VecDeque<([u8; 16], Bytes)> =
            std::collections::VecDeque::new();
        let mut last: Option<[u8; 16]> = None;
        loop {
            let from = last
                .as_ref()
                .map_or(Bound::Included(&start), Bound::Excluded);
            let rows = self.kept_rows(from, Bound::Included(&end), KEPT_HISTORY_CHUNK)?;
            let full = rows.len() == KEPT_HISTORY_CHUNK;
            for (key, bytes) in rows {
                let (found, tid) = format::split_record_key(&key);
                if found != oid || key < start || key > end || last.is_some_and(|last| key <= last)
                {
                    return Err(ZoeError::CorruptRecord { oid: found, tid });
                }
                last = Some(key);
                newest.push_back((key, bytes));
                if newest.len() > limit {
                    newest.pop_front();
                }
            }
            if !full {
                break;
            }
        }
        newest
            .into_iter()
            .rev()
            .map(|(key, bytes)| {
                let (_, tid) = format::split_record_key(&key);
                let kept = crate::mark::decode_kept(oid, tid, &bytes, self.frames())?;
                Ok((tid, kept.data.len() as u64))
            })
            .collect()
    }

    /// Write `bytes` as the stored frame of `key` in `pack_marks`, or in
    /// `pack_kept` when `kept` is true, or remove the row when `bytes` is
    /// `None`, in a write transaction of its own. Only the test hook calls
    /// it. The default fails.
    #[cfg(feature = "testing")]
    fn write_mark_stored(&self, _kept: bool, _key: &[u8], _bytes: Option<&[u8]>) -> Result<()> {
        Err(ZoeError::Backend("no test hook for the marks".into()))
    }

    /// Return the rows of `pack_window` from `from` to `to`, in key order,
    /// at most `limit`, from one snapshot: each key with its frame as
    /// stored (ADR 0066, section 1). The log never holds a row of the
    /// window. The call checks no key. A store without the table gives
    /// none, and so does the default.
    fn window_rows(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(Vec::new())
    }

    /// Write `bytes` as the stored frame of `key` in `pack_window`, or
    /// remove the row when `bytes` is `None`, in a write transaction of its
    /// own. Only the test hook calls it. The default fails.
    #[cfg(feature = "testing")]
    fn write_window_stored(&self, _key: &[u8], _bytes: Option<&[u8]>) -> Result<()> {
        Err(ZoeError::Backend("no test hook for the window".into()))
    }

    /// Write `bytes` as the stored frame of `key` in `vectors`, or remove
    /// the row when `bytes` is `None`, in a write transaction of its own.
    /// The write creates the table when the store has none. Only the test
    /// hook calls it. The default fails.
    #[cfg(feature = "testing")]
    fn write_vector_stored(&self, _key: &[u8], _bytes: Option<&[u8]>) -> Result<()> {
        Err(ZoeError::Backend("no test hook for the vectors".into()))
    }

    /// Run `write` in one backend write of its own, outside the commit
    /// sequencer, with no sync (ADR 0071, sections 4 and 7). The next
    /// durable commit of the store makes it durable. The write does not
    /// mark the tables unsynced. Return the rows that it removed and, for
    /// a drop, the key of the last row that it read. The default fails:
    /// the backend keeps no vector.
    fn write_vectors(&self, _write: &VectorWrite<'_>) -> Result<(u64, Option<Bytes>)> {
        Err(ZoeError::Backend("no vectors in this backend".into()))
    }

    /// Return the rows of `vectors` from `from` to `to`, at most `limit`,
    /// in key order, from one snapshot: each key with its frame as stored.
    /// The call checks no key: the caller checks that each key is inside
    /// the scan and in its order. A store without the table gives none,
    /// and so does the default.
    fn vector_rows(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(Vec::new())
    }

    /// Return the rows of `text_deltas` and the rows of `vectors` from
    /// `from` to `to`, in key order, each key with its frame as stored. A
    /// backend that can reads both in one snapshot. The default reads them
    /// with `text_rows` and `vector_rows`.
    fn text_and_vector_rows(&self, from: Bound<&[u8]>, to: Bound<&[u8]>) -> Result<(Rows, Rows)> {
        let deltas = self.text_rows(from, to, usize::MAX)?;
        let vectors = self.vector_rows(from, to, usize::MAX)?;
        Ok((deltas, vectors))
    }

    /// Tell if the store has the table `vectors`: a put wrote it once. The
    /// default gives false.
    fn has_vectors(&self) -> Result<bool> {
        Ok(false)
    }
}

/// A write of the vectors: one backend write of its own, outside the
/// commit sequencer (ADR 0071, sections 4 and 7).
pub enum VectorWrite<'a> {
    /// Put the vectors of one text delta for one model. The write checks
    /// that the delta `delta`, a key of `text_deltas`, exists in the
    /// tables or in the backlog of the log, else it fails with `NoDelta`.
    /// Its frame passes its checksum, else the write fails with
    /// `CorruptText`. It is a text, not an unindex, else the write fails
    /// with `InvalidVector`. Each pair of `offsets` falls inside the text,
    /// on characters, else the write fails with `InvalidVector`. Then the
    /// write removes every row whose key starts with `prefix`, and writes
    /// `rows`.
    Put {
        /// The key of the delta in `text_deltas`.
        delta: &'a [u8],
        /// The key of the delta, the length of the model id and the model
        /// id: the first bytes of each key of `rows`.
        prefix: &'a [u8],
        /// The start and the end of each passage, in order.
        offsets: &'a [(u32, u32)],
        /// The key and the frame of each row, from the number 0.
        rows: &'a [(Vec<u8>, Vec<u8>)],
        /// A test hook that runs in the write, before its commit.
        before_commit: Option<&'a (dyn Fn() + Send + Sync)>,
    },
    /// Remove at most `limit` rows of the catalog `catalog` after the key
    /// `after` whose model is not in `models` or whose index is not in
    /// `indexes`. The write reads at most `read` rows. A key that does not
    /// parse stays, as evidence.
    Drop {
        catalog: Oid,
        models: &'a [&'a str],
        indexes: &'a [&'a str],
        after: Option<&'a [u8]>,
        limit: usize,
        read: usize,
    },
}

/// A write of the derivations: one backend write of its own, outside the
/// commit sequencer (ADR 0064, section 7).
pub enum DerivationWrite<'a> {
    /// Put the value of one key. The write checks that the record of
    /// `oid` at `tid` exists and is not a deletion, in the tables or in
    /// the backlog of the log, or fails with `NoRecord`. It removes the
    /// parts of the key, then writes `parts`. With `dead_before`, it also
    /// removes each value of `oid` and `kind` of another tid whose next
    /// record of `oid` is before `dead_before`.
    Put {
        oid: Oid,
        tid: Tid,
        kind: &'a str,
        /// The key of the value without the number of the part.
        prefix: &'a [u8],
        /// The key and the frame of each part, from part 0.
        parts: &'a [(Vec<u8>, Vec<u8>)],
        dead_before: Option<Tid>,
        /// A test hook that runs in the write, before its commit.
        before_commit: Option<&'a (dyn Fn() + Send + Sync)>,
    },
    /// Remove every part of the value whose key without the number of the
    /// part is `prefix`.
    Delete { prefix: &'a [u8] },
    /// Remove every part of at most `limit` values of `kind`, in key
    /// order.
    Drop { kind: &'a str, limit: usize },
}

/// A version that a commit writes: the oid, the serial of the previous
/// version and the pickle.
pub type NewRecord<'a> = (Oid, Tid, Cow<'a, [u8]>);

/// The payload of a version that a commit writes.
#[derive(Clone, Debug)]
pub enum Payload<'a> {
    /// The pickle. The backend encodes it with its own compression.
    Pickle(Cow<'a, [u8]>),
    /// The pickle that the core encoded already: the codec and the payload
    /// of the frame. The backend writes it as it is.
    Encoded(Codec, Cow<'a, [u8]>),
}

/// A version that a commit writes: the oid, the serial of the previous
/// version and the payload.
pub type NewPayload<'a> = (Oid, Tid, Payload<'a>);

/// A row that a write stores as a frame that is ready: the frame that
/// the tables store under the key of the row, byte for byte (ADR 0056).
#[derive(Clone, Copy, Debug)]
pub enum Framed<'a> {
    /// The transaction row of a tid.
    Txn(Tid, &'a [u8]),
    /// The record of an oid at a tid.
    Record(Oid, Tid, &'a [u8]),
    /// The blob record of an oid at a tid.
    Blob(Oid, Tid, &'a [u8]),
    /// A row of the namespaces of a flavour, under the key of the row.
    Kv(Flavour, &'a [u8], &'a [u8]),
    /// A delta, under its key in `text_deltas`.
    Text(&'a [u8], &'a [u8]),
    /// A message, under its key in `outbox`.
    Message(&'a [u8], &'a [u8]),
    /// A mark, under its key in `pack_marks`.
    Mark(&'a [u8], &'a [u8]),
}

/// A row that a pack moves into its retention window (ADR 0066, section
/// 1). The write copies the stored frames of the row into `pack_window`,
/// byte for byte, then removes the row as the pack removes it without a
/// window.
#[derive(Clone, Copy, Debug)]
pub enum Windowed<'a> {
    /// The record of an oid at a tid, with its blob record: the record and
    /// its key in the transaction index go as `remove_record` removes them,
    /// and the blob record as `remove_blob` removes it.
    Record(Oid, Tid),
    /// The transaction row of a tid, as `remove_txn` removes it.
    Txn(Tid),
    /// A delta, under its key in `text_deltas`, as `remove_text` removes
    /// it. Its rows of `vectors` go for good: the window holds none.
    Text(&'a [u8]),
    /// A mark, under its key in `pack_marks`, as `remove_mark` removes it.
    Mark(&'a [u8]),
    /// The kept revision of an oid at a tid, as `remove_kept` removes it.
    Kept(Oid, Tid),
}

/// A row that a revert puts back from a retention window (ADR 0066,
/// section 3): the stored frames, byte for byte.
#[derive(Clone, Copy, Debug)]
pub enum Back<'a> {
    /// The frame of the record of an oid at a tid, with its key in the
    /// transaction index, and the frame of its blob record. The write
    /// counts the oid in `object_count` as a commit does.
    Record(Oid, Tid, &'a [u8], Option<&'a [u8]>),
    /// The frame of a transaction row. The write then stages `meta` over
    /// it, as `replace_txn` does, and does not change the last tid.
    Txn(&'a [u8], &'a TxnMeta),
    /// A delta under its key, with its key in `text_txn`.
    Text(&'a [u8], &'a [u8]),
    /// A mark under its key.
    Mark(&'a [u8], &'a [u8]),
    /// A kept revision under its key.
    Kept(&'a [u8; 16], &'a [u8]),
}

/// One backend write transaction. It holds the records, their keys in
/// the transaction index, the blob records, the transaction rows, the
/// namespace writes and the meta update of the commits of one commit
/// batch or of one slice of the fold, or the sequence row of one
/// reservation, or one sweep step.
pub trait WriteTxn {
    /// Stage the version of `oid` that `tid` writes, and its key
    /// `(tid, oid)` in the transaction index. `prev` is the serial of the
    /// previous version.
    fn put_record(&mut self, oid: Oid, tid: Tid, prev: Tid, data: &[u8]) -> Result<()>;

    /// Stage each version that `tid` writes, as `put_record` does.
    /// `records` gives the oid, the serial of the previous version and the
    /// pickle of each version. An error of `records` stops the call with
    /// that error.
    fn put_records(
        &mut self,
        tid: Tid,
        records: &mut dyn Iterator<Item = Result<NewRecord<'_>>>,
    ) -> Result<()> {
        for record in records {
            let (oid, prev, data) = record?;
            self.put_record(oid, tid, prev, &data)?;
        }
        Ok(())
    }

    /// Stage each version that `tid` writes, as `put_records` does, from
    /// its payload. An encoded payload goes into the frame as it is, so the
    /// frame is the frame that the backend makes from the pickle with the
    /// same compression. An error of `records` stops the call with that
    /// error.
    ///
    /// The default decodes an encoded payload and calls `put_record`.
    fn put_payloads(
        &mut self,
        tid: Tid,
        records: &mut dyn Iterator<Item = Result<NewPayload<'_>>>,
    ) -> Result<()> {
        for record in records {
            let (oid, prev, payload) = record?;
            let data = match payload {
                Payload::Pickle(data) => data,
                Payload::Encoded(codec, stored) => crate::format::decode_payload(codec, &stored)
                    .map_err(|_| {
                        let text =
                            format!("the encoded payload of oid {:#x} does not decode", oid.0);
                        ZoeError::Backend(text.into())
                    })?
                    .into_owned()
                    .into(),
            };
            self.put_record(oid, tid, prev, &data)?;
        }
        Ok(())
    }

    /// Stage the blob record of the version of `oid` that `tid` writes.
    /// It has no key of its own in the transaction index: the record of
    /// the same version has it.
    fn put_blob(&mut self, oid: Oid, tid: Tid, blob: &BlobRecord) -> Result<()>;

    /// Stage `row`, a frame that is ready, as it is: a record with its key
    /// in the transaction index, a blob record, a transaction row or a
    /// namespace row. The fold of the log writes its frames with it.
    ///
    /// The default checks and decodes the frame, then calls `put_record`,
    /// `put_blob`, `put_txn` or `put_kv`. A frame that fails its check
    /// gives the corruption error of its key space.
    fn put_frame(&mut self, row: Framed<'_>) -> Result<()> {
        match row {
            Framed::Txn(tid, bytes) => {
                let key = format::txn_key(tid);
                let meta = format::decode_frame(KeySpace::Txns, &key, bytes)
                    .and_then(|frame| format::decode_txn(tid, &frame.data))
                    .map_err(|_| ZoeError::CorruptTxn { tid })?;
                self.put_txn(&meta)
            }
            Framed::Record(oid, tid, bytes) => {
                let key = format::record_key(oid, tid);
                let frame = format::decode_frame(KeySpace::Records, &key, bytes)
                    .map_err(|_| ZoeError::CorruptRecord { oid, tid })?;
                self.put_record(oid, tid, frame.prev, &frame.data)
            }
            Framed::Blob(oid, tid, bytes) => {
                let key = format::record_key(oid, tid);
                let blob = format::decode_frame(KeySpace::Blobs, &key, bytes)
                    .and_then(|frame| format::blob::decode_blob(&frame.data))
                    .map_err(|_| ZoeError::CorruptBlob { oid, tid })?;
                self.put_blob(oid, tid, &blob)
            }
            Framed::Kv(flavour, row, bytes) => {
                let frame = format::decode_frame(flavour.space(), row, bytes)
                    .map_err(|_| crate::kv::corrupt(flavour, row))?;
                self.put_kv(flavour, row, &frame.data)
            }
            Framed::Text(key, bytes) => {
                let frame = format::decode_frame(KeySpace::TextDeltas, key, bytes)
                    .map_err(|_| crate::text::corrupt_key(key))?;
                self.put_text(key, frame.prev, &frame.data)
            }
            Framed::Message(key, bytes) => {
                let frame = format::decode_frame(KeySpace::Outbox, key, bytes)
                    .map_err(|_| crate::outbox::corrupt_message(key))?;
                self.put_message(key, &frame.data)
            }
            Framed::Mark(key, bytes) => {
                let frame = format::decode_frame(KeySpace::PackMarks, key, bytes)
                    .map_err(|_| crate::mark::corrupt_mark(key))?;
                self.put_mark(key, &frame.data)
            }
        }
    }

    /// Stage the transaction row.
    fn put_txn(&mut self, meta: &TxnMeta) -> Result<()>;

    /// Stage the removal of the record of `oid` that `tid` wrote, and of
    /// its key `(tid, oid)` in the transaction index. Pack uses this. A
    /// missing index key is `CorruptTxn`, so the write does not erase the
    /// evidence of a damaged store.
    fn remove_record(&mut self, oid: Oid, tid: Tid) -> Result<()>;

    /// Stage the removal of the blob record of `oid` that `tid` wrote.
    /// Pack uses this.
    fn remove_blob(&mut self, oid: Oid, tid: Tid) -> Result<()>;

    /// Stage a new value of the existing transaction row of `meta.tid`.
    /// Unlike `put_txn`, it does not change the last tid. Pack uses this
    /// to lower the oid count of a row.
    fn replace_txn(&mut self, meta: &TxnMeta) -> Result<()>;

    /// Stage the removal of the transaction row of `tid`. Pack uses this
    /// when no record of the transaction is left.
    fn remove_txn(&mut self, tid: Tid) -> Result<()>;

    /// Stage `pack_watermark` in `meta`: the tid of the last pack.
    fn put_pack_watermark(&mut self, tid: Tid) -> Result<()>;

    /// Stage the row of the sequence `name` with `end`, the first value
    /// that the store has not reserved.
    fn put_sequence_end(&mut self, name: &str, end: u64) -> Result<()>;

    /// Stage the row `row` of the namespaces of `flavour` with `payload`, in
    /// a frame of the key space of the flavour. Create the table of the
    /// flavour when the store has none.
    fn put_kv(&mut self, flavour: Flavour, row: &[u8], payload: &[u8]) -> Result<()>;

    /// Stage the removal of the row `row` of the namespaces of `flavour`. A
    /// row that does not exist stays absent.
    fn remove_kv(&mut self, flavour: Flavour, row: &[u8]) -> Result<()>;

    /// Stage `key` in the index of the expiries. Create the index when the
    /// store has none.
    fn put_kv_expiry(&mut self, key: &[u8]) -> Result<()>;

    /// Stage one sweep step at the time `now`, in milliseconds since the
    /// Unix epoch. Take the keys of the index of the expiries whose expiry
    /// is at or before `now`, at most `limit`, in key order, and remove each
    /// one. Remove the ephemeral row of each key when the row passes its
    /// checksum and its own expiry is at or before `now`. Every other row
    /// stays.
    fn sweep_kv(&mut self, now: u64, limit: usize) -> Result<Swept>;

    /// Stage the delta `key`, a key of `text_deltas` that ends in the tid
    /// of its commit, with `payload` and the previous serial `prev`, and
    /// its key in `text_txn`. The backend encodes the payload with its own
    /// compression. The default fails: the backend keeps no delta.
    fn put_text(&mut self, _key: &[u8], _prev: Tid, _payload: &[u8]) -> Result<()> {
        Err(ZoeError::Backend("no text deltas in this backend".into()))
    }

    /// Stage `write`, a write of the vectors, in this write. It finds the
    /// deltas of the tables and of this write, never those of the backlog
    /// of the log. The default fails: the backend keeps no vector.
    fn put_vectors(&mut self, _write: &VectorWrite<'_>) -> Result<()> {
        Err(ZoeError::Backend("no vectors in this backend".into()))
    }

    /// Stage `write`, a write of the derivations, in this write, as
    /// `put_vectors` does for the vectors. The default fails.
    fn put_derivations(&mut self, _write: &DerivationWrite<'_>) -> Result<()> {
        Err(ZoeError::Backend("no derivations in this backend".into()))
    }

    /// Stage the removal of the delta `key`, a key of `text_deltas`, of
    /// its key in `text_txn`, and of its rows in `vectors` (ADR 0071,
    /// section 8). Pack uses this. A missing row or index key is
    /// `CorruptText`, so the write does not erase the evidence of a damaged
    /// store. The default fails: the backend keeps no delta.
    fn remove_text(&mut self, _key: &[u8]) -> Result<()> {
        Err(ZoeError::Backend("no text deltas in this backend".into()))
    }

    /// Stage the removal of each vector of the delta `key`, a key of
    /// `text_deltas`. The delta can be missing: the cut of the log uses
    /// this (`Store::cut`). The default removes nothing: the backend keeps
    /// no vector.
    fn remove_vectors(&mut self, _key: &[u8]) -> Result<()> {
        Ok(())
    }

    /// Stage the move of a store of format 4 or of format 3 to this
    /// format: the row `format` of `meta`, a new identity, and the tables of
    /// the deltas, empty, when the store has none. A store of format 4 has
    /// the tables, so the move writes only the two rows. Only `zoe migrate`
    /// calls it. The default fails.
    fn migrate_format(&mut self) -> Result<()> {
        Err(ZoeError::Backend("no migration in this backend".into()))
    }

    /// Stage the row `row` of `format::pair` with `value`, or its removal
    /// for `None`. A row that does not exist stays absent. The default
    /// fails.
    fn put_pair_row(&mut self, _row: &'static str, _value: Option<&[u8]>) -> Result<()> {
        Err(ZoeError::Backend("no identity in this backend".into()))
    }

    /// Stage the removal of every part of every derivation of the record
    /// of `oid` at `tid`. Return the number of values. A pack batch calls
    /// it for each record that it removes. The default removes nothing: the
    /// backend keeps no derivation.
    fn remove_derivations(&mut self, _oid: Oid, _tid: Tid) -> Result<u64> {
        Ok(0)
    }

    /// Stage the message `key`, a key of `outbox`, with `payload`. The
    /// backend encodes the payload with its own compression. Create the
    /// table when the store has none. The default fails: the backend keeps
    /// no message.
    fn put_message(&mut self, _key: &[u8], _payload: &[u8]) -> Result<()> {
        Err(ZoeError::Backend("no outbox in this backend".into()))
    }

    /// Return the keys of `outbox` from `from` to `to`, in key order, at
    /// most `limit`, as the write sees them. The tables give them, never
    /// the backlog of the log. A store without the table has none, and so
    /// has the default.
    fn message_keys(
        &self,
        _from: Bound<&[u8]>,
        _to: Bound<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<Bytes>> {
        Ok(Vec::new())
    }

    /// Stage the removal of the message `key`. A missing row stays absent.
    /// The default fails.
    fn remove_message(&mut self, _key: &[u8]) -> Result<()> {
        Err(ZoeError::Backend("no outbox in this backend".into()))
    }

    /// Return the stored frame of the consumer `key` of `outbox_consumers`,
    /// as the write sees it. The default has none.
    fn consumer(&self, _key: &[u8]) -> Result<Option<Bytes>> {
        Ok(None)
    }

    /// Return every row of `outbox_consumers`, as the write sees them: the
    /// key and the stored frame of each, in key order. The default has
    /// none.
    fn consumers(&self) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(Vec::new())
    }

    /// Stage the consumer `key` with `payload`, in a frame of its key
    /// space. Create the table when the store has none. The default fails.
    fn put_consumer(&mut self, _key: &[u8], _payload: &[u8]) -> Result<()> {
        Err(ZoeError::Backend("no outbox in this backend".into()))
    }

    /// Stage the removal of the consumer `key`. Return true when the row
    /// existed. The default fails.
    fn remove_consumer(&mut self, _key: &[u8]) -> Result<bool> {
        Err(ZoeError::Backend("no outbox in this backend".into()))
    }

    /// Stage the mark `key`, a key of `pack_marks`, with `payload`, in a
    /// frame of its key space. Create the table when the store has none.
    /// The default fails: the backend keeps no mark.
    fn put_mark(&mut self, _key: &[u8], _payload: &[u8]) -> Result<()> {
        Err(ZoeError::Backend("no marks in this backend".into()))
    }

    /// Stage the removal of the mark `key`. A missing row stays absent. The
    /// default fails.
    fn remove_mark(&mut self, _key: &[u8]) -> Result<()> {
        Err(ZoeError::Backend("no marks in this backend".into()))
    }

    /// Stage the move of the record of `oid` at `tid`, and of its blob
    /// record, into `pack_kept` with the pack tid `pack`: the stored frames
    /// byte for byte, in a frame of `pack_kept`. The record and its key in
    /// the transaction index leave `records` as `remove_record` removes
    /// them, and the blob record leaves `blobs`. Create the table when the
    /// store has none. A missing record or index key is `CorruptTxn`, as
    /// for `remove_record`. A pack batch calls it. The default fails.
    fn keep_record(&mut self, _oid: Oid, _tid: Tid, _pack: Tid) -> Result<()> {
        Err(ZoeError::Backend(
            "no kept revisions in this backend".into(),
        ))
    }

    /// Stage the kept revision of `oid` at `tid` with the pack tid `pack`:
    /// a record frame of `data` with the previous serial `Tid::ZERO`, and
    /// the frame of the blob record `blob`, if any. Create the table when
    /// the store has none. A restore of dumps calls it. The default fails.
    fn put_kept(
        &mut self,
        _oid: Oid,
        _tid: Tid,
        _pack: Tid,
        _data: &[u8],
        _blob: Option<&BlobRecord>,
    ) -> Result<()> {
        Err(ZoeError::Backend(
            "no kept revisions in this backend".into(),
        ))
    }

    /// Stage the removal of the kept revision of `oid` at `tid`. A missing
    /// row stays absent. The default fails.
    fn remove_kept(&mut self, _oid: Oid, _tid: Tid) -> Result<()> {
        Err(ZoeError::Backend(
            "no kept revisions in this backend".into(),
        ))
    }

    /// Stage the move of `row` into the window of the pack at `pack`: a
    /// row of `pack_window` under the key of `format::window::row_key`,
    /// whose payload holds the stored frames of the row. Then stage the
    /// removal of the row. Create the table when the store has none. A
    /// missing record or transaction row is `CorruptTxn`, and a missing
    /// delta `CorruptText`. A missing mark or kept revision moves nothing.
    /// The default fails: the backend keeps no window.
    fn window_move(&mut self, _row: Windowed<'_>, _pack: Tid) -> Result<()> {
        Err(ZoeError::Backend(
            "no retention window in this backend".into(),
        ))
    }

    /// Stage the header of the window of the pack at `pack` with
    /// `payload`, in a frame of `pack_window`. Create the table when the
    /// store has none. The default fails.
    fn put_window_header(&mut self, _pack: Tid, _payload: &[u8]) -> Result<()> {
        Err(ZoeError::Backend(
            "no retention window in this backend".into(),
        ))
    }

    /// Stage the removal of the row `key` of `pack_window`, a header or a
    /// row. A missing row stays absent. The default fails.
    fn remove_window_row(&mut self, _key: &[u8]) -> Result<()> {
        Err(ZoeError::Backend(
            "no retention window in this backend".into(),
        ))
    }

    /// Stage `row`, a row that a revert puts back. The default fails.
    fn window_back(&mut self, _row: Back<'_>) -> Result<()> {
        Err(ZoeError::Backend(
            "no retention window in this backend".into(),
        ))
    }

    /// Stage the removal of `pack_watermark` from `meta`, so the store
    /// reads as never packed. Only the last batch of a revert calls it.
    /// The default fails.
    fn remove_pack_watermark(&mut self) -> Result<()> {
        Err(ZoeError::Backend(
            "no retention window in this backend".into(),
        ))
    }

    /// Commit the staged writes. The writes are durable when this returns.
    fn commit(self: Box<Self>) -> Result<()>;

    /// Commit the staged writes without a sync. The writes are visible
    /// when this returns. They become durable with the next `commit`. A
    /// crash before it loses them, and the store then ends at the last
    /// durable commit. A backend that cannot defer a sync keeps this
    /// default, which calls `commit`.
    fn commit_deferred(self: Box<Self>) -> Result<()> {
        self.commit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A backend that stores nothing. It shows that the traits work as
    /// trait objects.
    struct NullBackend;

    struct NullWrite;

    impl WriteTxn for NullWrite {
        fn put_record(&mut self, _: Oid, _: Tid, _: Tid, _: &[u8]) -> Result<()> {
            Ok(())
        }

        fn put_blob(&mut self, _: Oid, _: Tid, _: &BlobRecord) -> Result<()> {
            Ok(())
        }

        fn put_txn(&mut self, _: &TxnMeta) -> Result<()> {
            Ok(())
        }

        fn remove_record(&mut self, _: Oid, _: Tid) -> Result<()> {
            Ok(())
        }

        fn remove_blob(&mut self, _: Oid, _: Tid) -> Result<()> {
            Ok(())
        }

        fn replace_txn(&mut self, _: &TxnMeta) -> Result<()> {
            Ok(())
        }

        fn remove_txn(&mut self, _: Tid) -> Result<()> {
            Ok(())
        }

        fn put_pack_watermark(&mut self, _: Tid) -> Result<()> {
            Ok(())
        }

        fn put_sequence_end(&mut self, _: &str, _: u64) -> Result<()> {
            Ok(())
        }

        fn put_kv(&mut self, _: Flavour, _: &[u8], _: &[u8]) -> Result<()> {
            Ok(())
        }

        fn remove_kv(&mut self, _: Flavour, _: &[u8]) -> Result<()> {
            Ok(())
        }

        fn put_kv_expiry(&mut self, _: &[u8]) -> Result<()> {
            Ok(())
        }

        fn sweep_kv(&mut self, _: u64, _: usize) -> Result<Swept> {
            Ok(Swept::default())
        }

        fn commit(self: Box<Self>) -> Result<()> {
            Ok(())
        }
    }

    impl Backend for NullBackend {
        fn load_before(&self, _: Oid, _: Tid) -> Result<Option<Record>> {
            Ok(None)
        }

        fn load_serial(&self, _: Oid, _: Tid) -> Result<Option<Bytes>> {
            Ok(None)
        }

        fn record_info(&self, _: Oid, _: Tid) -> Result<Option<RecordEncoding>> {
            Ok(None)
        }

        fn load_blob(&self, _: Oid, _: Tid) -> Result<Option<BlobRecord>> {
            Ok(None)
        }

        fn has_blobs(&self) -> Result<bool> {
            Ok(false)
        }

        fn last_tid(&self) -> Tid {
            Tid(0)
        }

        fn begin_write(&self) -> Result<Box<dyn WriteTxn + '_>> {
            Ok(Box::new(NullWrite))
        }

        fn iter_txns(&self, _: Tid, _: Tid) -> TxnIter<'_> {
            Box::new(std::iter::empty())
        }

        fn history(&self, _: Oid, _: usize) -> Result<Vec<RecordMeta>> {
            Ok(Vec::new())
        }

        fn load_before_next(
            &self,
            _: Oid,
            _: Tid,
        ) -> Result<(Option<Record<Pickle>>, Option<Tid>)> {
            Ok((None, None))
        }

        fn txn_oids(&self, _: Tid, _: Tid) -> Result<BTreeMap<Tid, Vec<Oid>>> {
            Ok(BTreeMap::new())
        }

        fn current_from(&self, _: Oid) -> Result<Option<(Oid, Record)>> {
            Ok(None)
        }

        fn pack_watermark(&self) -> Result<Tid> {
            Ok(Tid::ZERO)
        }

        fn record_keys(&self, _: Oid, _: usize) -> Result<Vec<(Oid, Tid)>> {
            Ok(Vec::new())
        }

        fn txn_records(&self, _: Tid) -> Result<Option<TxnRecords>> {
            Ok(None)
        }

        fn sync(&self) -> Result<()> {
            Ok(())
        }

        fn sequence_end(&self, _: &str) -> Result<Option<u64>> {
            Ok(None)
        }

        fn sequence_names(&self) -> Result<Vec<String>> {
            Ok(Vec::new())
        }

        fn kv_row(&self, _: Flavour, _: &[u8]) -> Result<Option<Bytes>> {
            Ok(None)
        }

        fn kv_rows(
            &self,
            _: Flavour,
            _: Bound<&[u8]>,
            _: Bound<&[u8]>,
            _: usize,
        ) -> Result<Vec<(Bytes, Bytes)>> {
            Ok(Vec::new())
        }

        fn kv_expiry_has(&self, _: &[u8]) -> Result<bool> {
            Ok(false)
        }

        fn has_kv(&self, _: Flavour) -> Result<bool> {
            Ok(false)
        }
    }

    #[test]
    fn backend_is_dyn_compatible() {
        let backend: Box<dyn Backend> = Box::new(NullBackend);
        let mut txn = backend.begin_write().unwrap();
        txn.put_record(Oid(1), Tid(2), Tid(0), b"pickle").unwrap();
        txn.commit().unwrap();
        assert_eq!(backend.load_before(Oid(1), Tid(3)).unwrap(), None);
        assert_eq!(backend.iter_txns(Tid(0), Tid(3)).count(), 0);
    }
}
