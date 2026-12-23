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
//! The walk counts the tables once, on a thread, in one snapshot. Until it
//! ends, the length of the database file at the open stands in for the
//! tables. A write adds its change to the count of the tables while it
//! holds the writer of redb, before its commit, between two steps of
//! `writing`. The walk takes its snapshot only when no write is between
//! these steps, so the count of the tables at the snapshot is the count of
//! the writes that the snapshot holds.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use redb::{ReadTransaction, TableDefinition};

use super::{
    BLOBS, Db, KV_DURABLE, KV_EPHEMERAL, KV_EXPIRY, META, RECORDS, Reading, SEQUENCES, TXN_OIDS,
    TXNS, backend, open_optional, text,
};
use crate::clock::{Clock, Waiter};
use crate::error::{Result, ZoeError};
use crate::format::{self, Frames, KeySpace};

/// The name of the thread of the walk.
const WALK_THREAD: &str = "zoe-count";

/// The walk reads the stop flag after this many rows.
const STOP_ROWS: usize = 1024;

/// The pause of the walk while a write adds its change and commits.
const PAUSE: Duration = Duration::from_millis(1);

/// The state of the walk of the tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Walk {
    /// No walk started.
    Idle,
    /// The walk runs. The number holds the stand-in of the tables.
    Walking,
    /// The walk ended. The number is exact.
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
    tables: AtomicI64,
    /// Each change since the open: of the tables and of the log.
    changes: AtomicI64,
    /// The bytes before `changes`: the length of the database file at the
    /// open until the walk ends, then the walk less `tables` at its
    /// snapshot.
    base: AtomicI64,
    /// Odd while a write adds its change and commits.
    writing: AtomicU64,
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
        rows.base.store(to_i64(len), Ordering::Release);
        rows
    }

    /// Return the number now. It does not go below 0.
    pub(crate) fn bytes(&self) -> u64 {
        let base = self.base.load(Ordering::Acquire);
        let changes = self.changes.load(Ordering::Acquire);
        u64::try_from(base.saturating_add(changes)).unwrap_or(0)
    }

    /// Return the state of the walk.
    pub(crate) fn walk(&self) -> Walk {
        Walk::of(self.state.load(Ordering::Acquire))
    }

    /// Add `bytes`, the rows of a batch that the log published.
    pub(crate) fn add_logged(&self, bytes: u64) {
        if bytes > 0 {
            self.changes.fetch_add(to_i64(bytes), Ordering::AcqRel);
        }
    }

    /// Add the change `change` of the tables of a write, and subtract
    /// `logged`, the rows that the log counted for the frames of the
    /// write. The write holds the writer of redb and calls `wrote` after
    /// its commit.
    pub(super) fn writes(&self, change: i64, logged: u64) {
        self.writing.fetch_add(1, Ordering::SeqCst);
        self.tables.fetch_add(change, Ordering::SeqCst);
        self.changes
            .fetch_add(change.saturating_sub(to_i64(logged)), Ordering::SeqCst);
    }

    /// End the step that `writes` began.
    pub(super) fn wrote(&self) {
        self.writing.fetch_add(1, Ordering::SeqCst);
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
        let (rows, db, thread_clock) = (Arc::clone(self), db.clone(), Arc::clone(clock));
        let frames = frames.clone();
        let work = Box::new(move || run(&rows, db, &frames, &*thread_clock, &*ended));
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
fn run(rows: &Rows, db: Db, frames: &Frames, clock: &dyn Clock, ended: &dyn Waiter) {
    let counted = count(rows, &db, frames, clock);
    drop(db);
    match counted {
        Ok(base) => {
            rows.base.store(base, Ordering::Release);
            rows.state.store(Walk::Counted.value(), Ordering::Release);
        }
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

/// Count the tables of `db` in one snapshot. Return the count less the
/// change of the tables that the snapshot holds. A stop gives `Closed`.
fn count(rows: &Rows, db: &Db, frames: &Frames, clock: &dyn Clock) -> Result<i64> {
    let (txn, tables) = snapshot(rows, db, clock)?;
    let walk = Walker {
        stop: &rows.stop,
        frames,
    };
    let mut bytes = 0;
    bytes += walk.table(&txn, RECORDS)?;
    bytes += walk.table(&txn, TXN_OIDS)?;
    bytes += walk.blobs(&txn)?;
    bytes += walk.table(&txn, TXNS)?;
    bytes += walk.table(&txn, SEQUENCES)?;
    bytes += walk.table(&txn, META)?;
    bytes += walk.table(&txn, KV_EPHEMERAL)?;
    bytes += walk.table(&txn, KV_DURABLE)?;
    bytes += walk.table(&txn, KV_EXPIRY)?;
    bytes += walk.table(&txn, text::TEXT_DELTAS)?;
    bytes += walk.table(&txn, text::TEXT_TXN)?;
    bytes += walk.table(&txn, super::declared::tables::DERIVATIONS)?;
    bytes += walk.table(&txn, super::declared::tables::OUTBOX)?;
    bytes += walk.table(&txn, super::declared::tables::OUTBOX_CONSUMERS)?;
    bytes += walk.table(&txn, super::declared::tables::VECTORS)?;
    bytes += walk.table(&txn, super::declared::tables::PACK_WINDOW)?;
    bytes += walk.table(&txn, super::declared::tables::PACK_MARKS)?;
    bytes += walk.table(&txn, super::declared::tables::PACK_KEPT)?;
    Ok(to_i64(bytes).saturating_sub(tables))
}

/// Take a snapshot of `db` when no write is between its two steps, and
/// return it with the change of the tables that it holds.
fn snapshot(rows: &Rows, db: &Db, clock: &dyn Clock) -> Result<(Reading, i64)> {
    let pause = clock.waiter();
    loop {
        if rows.stop.load(Ordering::Acquire) {
            return Err(ZoeError::Closed);
        }
        let step = rows.writing.load(Ordering::SeqCst);
        if step.is_multiple_of(2) {
            let tables = rows.tables.load(Ordering::SeqCst);
            let txn = db.begin_read().map_err(backend)?;
            if rows.writing.load(Ordering::SeqCst) == step {
                return Ok((txn, tables));
            }
        }
        pause.wait(PAUSE);
    }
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

    /// Return the bytes of the keys and the values of `table`. A missing
    /// table holds none.
    fn table<K: redb::Key + 'static, V: redb::Value + 'static>(
        &self,
        txn: &ReadTransaction,
        table: TableDefinition<K, V>,
    ) -> Result<u64> {
        let Some(table) = open_optional(txn, table)? else {
            return Ok(0);
        };
        let mut bytes = 0;
        for (rows, entry) in redb::ReadableTable::iter(&table)
            .map_err(backend)?
            .enumerate()
        {
            self.check(rows)?;
            let (key, value) = entry.map_err(backend)?;
            let key_len = K::as_bytes(&key.value()).as_ref().len();
            let value_len = V::as_bytes(&value.value()).as_ref().len();
            bytes += (key_len + value_len) as u64;
        }
        Ok(bytes)
    }

    /// Return the bytes of the rows of `blobs` and of the blob files that
    /// they record.
    fn blobs(&self, txn: &ReadTransaction) -> Result<u64> {
        let Some(table) = open_optional(txn, BLOBS)? else {
            return Ok(0);
        };
        let mut bytes = 0;
        for (rows, entry) in redb::ReadableTable::iter(&table)
            .map_err(backend)?
            .enumerate()
        {
            self.check(rows)?;
            let (key, value) = entry.map_err(backend)?;
            let (key, value) = (key.value(), value.value());
            bytes += row(key.len(), value.len()) + blob_size(key, value, self.frames);
        }
        Ok(bytes)
    }
}

/// Return the bytes of a row with a key of `key` bytes and a value of
/// `value` bytes.
fn row(key: usize, value: usize) -> u64 {
    (key + value) as u64
}

/// Return the change that an insert of a row makes: a key of `key` bytes
/// and a value of `value` bytes, over a value of `old` bytes when the key
/// had one.
pub(super) fn put(key: usize, value: usize, old: Option<usize>) -> i64 {
    match old {
        Some(old) => value as i64 - old as i64,
        None => row(key, value) as i64,
    }
}

/// Return the change that a removal of a row makes: a key of `key` bytes
/// with a value of `old` bytes, or no row.
pub(super) fn removed(key: usize, old: Option<usize>) -> i64 {
    old.map_or(0, |old| -(row(key, old) as i64))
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
