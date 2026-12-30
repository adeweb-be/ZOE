//! The bytes of the rows of a store: the number that the quota counts.
//!
//! The number is the bytes of the keys and the values of every table, the
//! bytes of the blob files from the sizes of the blob records, and the
//! rows that the unfolded commits of the write-ahead log become. It is
//! below the disk use by the overhead of redb: the branch pages, the free
//! space in the pages and the free pages.
//!
//! The backend keeps the number in memory. Each write transaction adds
//! its change from the lengths that it holds: redb gives the old value of
//! a key at each insert and each removal, so a write reads no row for the
//! count. The log adds the rows of a batch when it publishes the batch,
//! and the write of a slice of the fold subtracts them again.
//!
//! The row `stored_bytes` of `meta` keeps the count of the tables
//! (`format::count`). Each write that changes them writes the row in the
//! same transaction (`put_count`), so the row is exact after a crash too.
//! The open reads it (`stored`), and then no walk runs.
//!
//! The walk counts the tables of a store without a count that is right,
//! once, on a thread, in one snapshot. Then it writes the row. Until it
//! ends, the length of the database file at the open stands in for the
//! tables. A write adds its change to the count of the tables while it
//! holds the writer of redb, before its commit. The walk holds the writer
//! while it takes its snapshot, so the count of the tables at the snapshot
//! is the count of the writes that the snapshot holds.

use std::ops::{Add, AddAssign, Sub};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use redb::{ReadTransaction, ReadableTable, ReadableTableMetadata, TableDefinition};

use super::{
    BLOBS, Db, KV_DURABLE, KV_EPHEMERAL, KV_EXPIRY, META, META_LAST_TID, RECORDS, Reading,
    SEQUENCES, TXN_OIDS, TXNS, backend, open_optional, text,
};
use crate::clock::{Clock, Waiter};
use crate::error::{Result, ZoeError};
use crate::format::count::{self, STORED_BYTES, StoredBytes};
use crate::format::{self, Frames, KeySpace};
use crate::types::Tid;

/// The name of the thread of the walk.
const WALK_THREAD: &str = "zoe-count";

/// The walk reads the stop flag after this many rows.
const STOP_ROWS: usize = 1024;

/// The bytes and the rows of the tables: a count, or the change that a
/// write makes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Change {
    /// The bytes of the keys and the values, and of the blob files.
    pub(super) bytes: i64,
    /// The number of rows.
    pub(super) rows: i64,
}

impl Add for Change {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            bytes: self.bytes.saturating_add(other.bytes),
            rows: self.rows.saturating_add(other.rows),
        }
    }
}

impl AddAssign for Change {
    fn add_assign(&mut self, other: Self) {
        *self = *self + other;
    }
}

impl Sub for Change {
    type Output = Self;

    fn sub(self, other: Self) -> Self {
        Self {
            bytes: self.bytes.saturating_sub(other.bytes),
            rows: self.rows.saturating_sub(other.rows),
        }
    }
}

/// A `Change` that threads share. Only the holder of the writer of redb
/// changes it, so the two numbers agree for a reader that holds the writer.
#[derive(Default)]
struct Shared {
    bytes: AtomicI64,
    rows: AtomicI64,
}

impl Shared {
    fn load(&self) -> Change {
        Change {
            bytes: self.bytes.load(Ordering::Acquire),
            rows: self.rows.load(Ordering::Acquire),
        }
    }

    fn store(&self, value: Change) {
        self.bytes.store(value.bytes, Ordering::Release);
        self.rows.store(value.rows, Ordering::Release);
    }

    fn add(&self, change: Change) {
        self.bytes.fetch_add(change.bytes, Ordering::AcqRel);
        self.rows.fetch_add(change.rows, Ordering::AcqRel);
    }
}

/// The state of the walk of the tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Walk {
    /// No walk started.
    Idle,
    /// The walk runs. The number holds the stand-in of the tables.
    Walking,
    /// The walk ended, or the open read the count of the store. The number
    /// is exact.
    Counted,
    /// The walk failed. The number keeps the stand-in of the tables.
    Failed,
}

impl Walk {
    fn of(value: u8) -> Self {
        match value {
            0 => Walk::Idle,
            1 => Walk::Walking,
            2 => Walk::Counted,
            _ => Walk::Failed,
        }
    }

    fn value(self) -> u8 {
        match self {
            Walk::Idle => 0,
            Walk::Walking => 1,
            Walk::Counted => 2,
            Walk::Failed => 3,
        }
    }
}

/// The number of a store and the state of its walk.
#[derive(Default)]
pub(crate) struct Rows {
    /// The change of the tables since the open. A write adds its change
    /// while it holds the writer of redb, before its commit.
    tables: Shared,
    /// Each change of the bytes since the open: of the tables and of the
    /// log.
    changes: AtomicI64,
    /// The count before the changes: the count that the open read, or the
    /// walk less `tables` at its snapshot. Until the walk ends, its bytes
    /// are the length of the database file at the open.
    base: Shared,
    /// The state of the walk, a value of `Walk`.
    state: AtomicU8,
    /// The drop of the backend asks the walk to stop.
    stop: AtomicBool,
    /// The thread of the walk ended and dropped its database.
    done: AtomicBool,
    /// The waiter of the drop, which the end of the walk wakes.
    ended: OnceLock<Arc<dyn Waiter>>,
}

impl Rows {
    /// Return the number of a store whose database file holds `len` bytes
    /// at the open.
    pub(super) fn new(len: u64) -> Self {
        let rows = Self::default();
        rows.base.bytes.store(to_i64(len), Ordering::Release);
        rows
    }

    /// Return the number of a store whose tables hold `count` at the open.
    fn counted(count: Change) -> Self {
        let rows = Self::default();
        rows.base.store(count);
        rows.state.store(Walk::Counted.value(), Ordering::Release);
        rows
    }

    /// Return the number now. It does not go below 0.
    pub(crate) fn bytes(&self) -> u64 {
        let base = self.base.bytes.load(Ordering::Acquire);
        let changes = self.changes.load(Ordering::Acquire);
        u64::try_from(base.saturating_add(changes)).unwrap_or(0)
    }

    /// Return the state of the walk.
    pub(crate) fn walk(&self) -> Walk {
        Walk::of(self.state.load(Ordering::Acquire))
    }

    /// Return the number now, and the state of the walk. The walk sets its
    /// state after the count, so the read takes the state first: a number
    /// with the state `Counted` is exact.
    pub(super) fn now(&self) -> (u64, Walk) {
        let walk = self.walk();
        (self.bytes(), walk)
    }

    /// Return the count of the tables, or `None` before the end of the walk.
    /// The caller holds the writer of redb.
    pub(super) fn tables(&self) -> Option<Change> {
        (self.walk() == Walk::Counted).then(|| self.base.load() + self.tables.load())
    }

    /// Add `bytes`, the rows of a batch that the log published.
    pub(crate) fn add_logged(&self, bytes: u64) {
        if bytes > 0 {
            self.changes.fetch_add(to_i64(bytes), Ordering::AcqRel);
        }
    }

    /// Add the change `change` of the tables of a write, and subtract
    /// `logged`, the rows that the log counted for the frames of the
    /// write. The write holds the writer of redb, and commits after the
    /// call.
    pub(super) fn writes(&self, change: Change, logged: u64) {
        self.tables.add(change);
        self.changes.fetch_add(
            change.bytes.saturating_sub(to_i64(logged)),
            Ordering::AcqRel,
        );
    }

    /// Count from `base` on: the walk of the tables ended.
    pub(super) fn count_from(&self, base: Change) {
        self.base.store(base);
        self.state.store(Walk::Counted.value(), Ordering::Release);
    }

    /// Start the walk of the tables of `db`, whose frames `frames` read, on
    /// a thread of `clock`, once. A thread that does not start makes the
    /// walk fail.
    pub(super) fn start(self: &Arc<Self>, db: &Db, frames: &Frames, clock: &Arc<dyn Clock>) {
        let started = self.state.compare_exchange(
            Walk::Idle.value(),
            Walk::Walking.value(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        if started.is_err() {
            return;
        }
        let ended = clock.waiter();
        let _ = self.ended.set(Arc::clone(&ended));
        let (rows, db) = (Arc::clone(self), db.clone());
        let frames = frames.clone();
        let work = Box::new(move || run(&rows, db, &frames, &*ended));
        if let Err(error) = clock.spawn(WALK_THREAD, work) {
            tracing::warn!(%error, "the count of the stored bytes did not start");
            self.state.store(Walk::Failed.value(), Ordering::Release);
            self.done.store(true, Ordering::Release);
        }
    }

    /// Stop a walk that runs, and wait until its thread dropped its
    /// database.
    pub(super) fn stop(&self) {
        let Some(ended) = self.ended.get() else {
            return;
        };
        self.stop.store(true, Ordering::Release);
        while !self.done.load(Ordering::Acquire) {
            ended.wait(Duration::MAX);
        }
    }
}

/// The number of a store, as its backend holds it. Its drop stops the walk
/// and waits for its end, so that the database closes with the backend.
#[derive(Default)]
pub(super) struct Number(Arc<Rows>);

impl Number {
    /// Return the number of a store whose database file holds `len` bytes
    /// at the open.
    pub(super) fn new(len: u64) -> Self {
        Self(Arc::new(Rows::new(len)))
    }

    /// Return the number of a store whose tables hold `count` at the open.
    pub(super) fn counted(count: Change) -> Self {
        Self(Arc::new(Rows::counted(count)))
    }
}

impl std::ops::Deref for Number {
    type Target = Arc<Rows>;

    fn deref(&self) -> &Arc<Rows> {
        &self.0
    }
}

impl Drop for Number {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Return `bytes` as an `i64`, at most `i64::MAX`.
fn to_i64(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

/// Run the walk of `db` on its thread, then wake `ended`.
fn run(rows: &Rows, db: Db, frames: &Frames, ended: &dyn Waiter) {
    let counted = count(rows, &db, frames).map(|base| {
        if let Err(error) = keep(rows, &db, base) {
            tracing::warn!(%error, "the store does not keep the count of its bytes");
        }
        rows.count_from(base);
    });
    drop(db);
    match counted {
        Ok(()) => {}
        Err(ZoeError::Closed) => {
            rows.state.store(Walk::Failed.value(), Ordering::Release);
        }
        Err(error) => {
            tracing::warn!(%error, "the count of the stored bytes failed");
            rows.state.store(Walk::Failed.value(), Ordering::Release);
        }
    }
    rows.done.store(true, Ordering::Release);
    ended.wake();
}

/// Write the count of the store of `db` into its tables, and let the number
/// count from `base` in the same step of the writer: a write before it
/// keeps no count, and a write after it goes on from this one. The commit
/// has no sync. A crash that loses it leaves a store without a count. A
/// read-only store keeps none.
fn keep(rows: &Rows, db: &Db, base: Change) -> Result<()> {
    let Db::ReadWrite(db) = db else {
        return Ok(());
    };
    let mut txn = db.begin_write().map_err(backend)?;
    txn.set_durability(redb::Durability::None)
        .map_err(backend)?;
    let change = {
        let mut meta = txn.open_table(META).map_err(backend)?;
        put_count(&mut meta, Some(base + rows.tables.load()))?
    };
    rows.writes(change, 0);
    rows.count_from(base);
    txn.commit().map_err(backend)
}

/// Write the row `stored_bytes` into `meta`, the last row that a write
/// changes there. `tables` is the count of the tables after the write,
/// without the change of this row. A write without a count removes the row,
/// so that no count of an older state stays. Return the change that the
/// row makes.
pub(super) fn put_count(
    meta: &mut redb::Table<'_, &'static str, &'static [u8]>,
    tables: Option<Change>,
) -> Result<Change> {
    let len = |old: redb::AccessGuard<'_, &[u8]>| old.value().len();
    let held = meta.get(STORED_BYTES).map_err(backend)?.map(len);
    let last_tid = meta
        .get(META_LAST_TID)
        .map_err(backend)?
        .and_then(|value| format::decode_u64(value.value()));
    let own = put(STORED_BYTES.len(), count::LEN, held);
    let row = tables.and_then(|tables| {
        let total = tables + own;
        Some(StoredBytes {
            bytes: u64::try_from(total.bytes).ok()?,
            rows: u64::try_from(total.rows).ok()?,
            last_tid: Tid(last_tid?),
        })
    });
    match row {
        Some(row) => {
            meta.insert(STORED_BYTES, &row.encode()[..])
                .map_err(backend)?;
            Ok(own)
        }
        None if held.is_some() => {
            meta.remove(STORED_BYTES).map_err(backend)?;
            Ok(removed(STORED_BYTES.len(), held))
        }
        None => Ok(Change::default()),
    }
}

/// Write the row `stored_bytes` into `meta`, the only table with rows of a
/// new store.
pub(super) fn put_first_count(
    meta: &mut redb::Table<'_, &'static str, &'static [u8]>,
) -> Result<()> {
    let mut tables = Change::default();
    for entry in meta.iter().map_err(backend)? {
        let (key, value) = entry.map_err(backend)?;
        tables += put(key.value().len(), value.value().len(), None);
    }
    put_count(meta, Some(tables)).map(drop)
}

/// Return the count that the row `stored_bytes` of the store of `txn`
/// holds, or `None` when the store has none that is right: a build that
/// does not know the row wrote to the store. The call reads the number of
/// rows of each table, and no row.
pub(super) fn stored(txn: &ReadTransaction) -> Result<Option<Change>> {
    let meta = txn.open_table(META).map_err(backend)?;
    let row = meta.get(STORED_BYTES).map_err(backend)?;
    let Some(row) = row.and_then(|value| StoredBytes::decode(value.value())) else {
        return Ok(None);
    };
    let last_tid = meta.get(META_LAST_TID).map_err(backend)?;
    if last_tid.and_then(|value| format::decode_u64(value.value())) != Some(row.last_tid.0) {
        return Ok(None);
    }
    let mut rows = 0;
    for table in txn.list_tables().map_err(backend)? {
        let table = txn.open_untyped_table(table).map_err(backend)?;
        rows += table.len().map_err(backend)?;
    }
    Ok((rows == row.rows).then(|| Change {
        bytes: to_i64(row.bytes),
        rows: to_i64(row.rows),
    }))
}

/// Count the tables of `db` in one snapshot. Return the count less the
/// change of the tables that the snapshot holds. A stop gives `Closed`.
fn count(rows: &Rows, db: &Db, frames: &Frames) -> Result<Change> {
    let (txn, tables) = snapshot(rows, db)?;
    let walk = Walker {
        stop: &rows.stop,
        frames,
    };
    let mut counted = Change::default();
    counted += walk.table(&txn, RECORDS)?;
    counted += walk.table(&txn, TXN_OIDS)?;
    counted += walk.blobs(&txn)?;
    counted += walk.table(&txn, TXNS)?;
    counted += walk.table(&txn, SEQUENCES)?;
    counted += walk.table(&txn, META)?;
    counted += walk.table(&txn, KV_EPHEMERAL)?;
    counted += walk.table(&txn, KV_DURABLE)?;
    counted += walk.table(&txn, KV_EXPIRY)?;
    counted += walk.table(&txn, text::TEXT_DELTAS)?;
    counted += walk.table(&txn, text::TEXT_TXN)?;
    counted += walk.table(&txn, super::declared::tables::DERIVATIONS)?;
    counted += walk.table(&txn, super::declared::tables::OUTBOX)?;
    counted += walk.table(&txn, super::declared::tables::OUTBOX_CONSUMERS)?;
    counted += walk.table(&txn, super::declared::tables::VECTORS)?;
    counted += walk.table(&txn, super::declared::tables::PACK_WINDOW)?;
    counted += walk.table(&txn, super::declared::tables::PACK_MARKS)?;
    counted += walk.table(&txn, super::declared::tables::PACK_KEPT)?;
    Ok(counted - tables)
}

/// Take a snapshot of `db` and return it with the change of the tables that
/// it holds. The call holds the writer of redb, so no write is between its
/// change and its commit. The empty write that holds it writes nothing.
fn snapshot(rows: &Rows, db: &Db) -> Result<(Reading, Change)> {
    let writer = match db {
        Db::ReadWrite(db) => Some(db.begin_write().map_err(backend)?),
        Db::ReadOnly(_) | Db::Frozen(_) => None,
    };
    let tables = rows.tables.load();
    let txn = db.begin_read().map_err(backend)?;
    if let Some(writer) = writer {
        writer.abort().map_err(backend)?;
    }
    Ok((txn, tables))
}

/// The walk of the tables of one snapshot.
struct Walker<'a> {
    stop: &'a AtomicBool,
    /// How the store reads its blob records.
    frames: &'a Frames,
}

impl Walker<'_> {
    /// Fail with `Closed` when the drop asks the walk to stop.
    fn check(&self, rows: usize) -> Result<()> {
        if rows.is_multiple_of(STOP_ROWS) && self.stop.load(Ordering::Acquire) {
            return Err(ZoeError::Closed);
        }
        Ok(())
    }

    /// Return the count of `table`: the bytes of its keys and its values,
    /// and its rows. A missing table holds none.
    fn table<K: redb::Key + 'static, V: redb::Value + 'static>(
        &self,
        txn: &ReadTransaction,
        table: TableDefinition<K, V>,
    ) -> Result<Change> {
        let Some(table) = open_optional(txn, table)? else {
            return Ok(Change::default());
        };
        let mut counted = Change::default();
        for (rows, entry) in table.iter().map_err(backend)?.enumerate() {
            self.check(rows)?;
            let (key, value) = entry.map_err(backend)?;
            let key_len = K::as_bytes(&key.value()).as_ref().len();
            let value_len = V::as_bytes(&value.value()).as_ref().len();
            counted += put(key_len, value_len, None);
        }
        Ok(counted)
    }

    /// Return the count of `blobs`, with the bytes of the blob files that
    /// its rows record.
    fn blobs(&self, txn: &ReadTransaction) -> Result<Change> {
        let Some(table) = open_optional(txn, BLOBS)? else {
            return Ok(Change::default());
        };
        let mut counted = Change::default();
        for (rows, entry) in table.iter().map_err(backend)?.enumerate() {
            self.check(rows)?;
            let (key, value) = entry.map_err(backend)?;
            let (key, value) = (key.value(), value.value());
            counted += put(key.len(), value.len(), None);
            counted.bytes += to_i64(blob_size(key, value, self.frames));
        }
        Ok(counted)
    }
}

/// Return the change that an insert of a row makes: a key of `key` bytes
/// and a value of `value` bytes, over a value of `old` bytes when the key
/// had one.
pub(super) fn put(key: usize, value: usize, old: Option<usize>) -> Change {
    match old {
        Some(old) => Change {
            bytes: value as i64 - old as i64,
            rows: 0,
        },
        None => Change {
            bytes: (key + value) as i64,
            rows: 1,
        },
    }
}

/// Return the change that a removal of a row makes: a key of `key` bytes
/// with a value of `old` bytes, or no row.
pub(super) fn removed(key: usize, old: Option<usize>) -> Change {
    old.map_or_else(Change::default, |old| Change {
        bytes: -((key + old) as i64),
        rows: -1,
    })
}

/// Return the size of the blob file that the frame `frame` of the blob
/// record under `key` records, as `frames`, the frames of the store, read
/// it. A frame that does not decode records 0 bytes, in the walk and in
/// each write alike. An encrypted store opened without its key reads no
/// blob record, so it counts no blob file.
pub(crate) fn blob_size(key: &[u8], frame: &[u8], frames: &Frames) -> u64 {
    frames
        .decode(KeySpace::Blobs, key, frame)
        .ok()
        .and_then(|frame| format::blob::decode_blob(&frame.data).ok())
        .map_or(0, |blob| blob.size)
}
