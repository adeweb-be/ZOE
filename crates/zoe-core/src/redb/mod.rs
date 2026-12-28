//! The redb backend.
//!
//! Six tables hold the key spaces of the object graph: `records`,
//! `txn_oids`, `blobs`, `txns`, `sequences` and `meta`. Three more hold
//! the KV namespaces: `kv_ephemeral`, `kv_durable` and `kv_expiry`. The
//! first write of a flavour creates its tables, so a store that never
//! writes a namespace has none of them. Two more hold the text deltas:
//! `text_deltas` and `text_txn` (`text`, ADR 0060). `initialise` and the
//! move of `zoe migrate` create them. `format` says how keys and
//! values are written. `txn_oids` is the transaction index: `put_record`
//! writes the index key of each record in the write transaction of the
//! record, and `remove_record` removes the key with the record.
//! `initialise` creates all six, so a new store has an empty `blobs`
//! table and an empty `sequences` table. A store written before one of
//! these tables has none until its first blob commit or its first
//! reservation creates it. Until then it reads as a store without blob
//! records or without sequences.
//!
//! The row `object_count` of `meta` counts the oids that have a record.
//! `initialise` writes it, and each write that puts or removes records
//! updates it.
//!
//! The row `stored_bytes` of `meta` counts the bytes of the rows
//! (`rows`). `initialise` writes it, and each write that changes a row
//! updates it.
//!
//! `ZOE format 5` declares six more tables and six more rows of `meta`
//! (ADR 0067). This backend writes the five rows of a fork when it
//! creates an overlay (`initialise_fork`, ADR 0063), the table
//! `derivations` at the first put of a derivation (`derivation`), `outbox`
//! at the first message and `outbox_consumers` at the first subscribe
//! (`outbox`). `ZOE format 6` declares the table `vectors` (ADR 0071),
//! which this backend writes at the first put of vectors with a passage
//! (`vectors`). An open refuses a store that holds a declaration of a
//! mechanism that the build does not have, after the row `format` and
//! before any other read (`declared`), and an encrypted store that holds
//! the table `vectors`. An open of an overlay
//! reads its fork rows, and checks each frame against the branch id of
//! `fork_branch`. The row `encryption` (ADR 0065) holds the data key of an
//! encrypted store: `initialise` writes it with the row `format`, and each
//! open reads it before any frame (`crypt::frames`). `ZOE format 7` declares
//! the row `identity`, which `initialise` writes too, and the rows of a pair
//! of servers (`format::pair`, ADR 0075).
//!
//! `read` holds the `Backend` trait of the backend, `write` its write
//! transaction, `kv` the tables of the KV namespaces, `text` the tables
//! of the text deltas and `declared` the declared tables and the check of
//! the declarations. `rows` keeps the bytes of the rows of the
//! store, the number that the quota counts, and walks the tables once to
//! count them.

use std::ops::Bound::{self, Excluded};
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use redb::{
    Database, KeyRange, ReadOnlyDatabase, ReadTransaction, ReadableDatabase, ReadableTable,
    TableDefinition,
};

use crate::backend::{BeforeSync, Record, TxnMeta};
use crate::clock::Clock;
use crate::crypt::{self, Given, WrappingKey};
use crate::error::{Result, ZoeError};
use crate::fork::ForkInfo;
use crate::format::pair::{self, Identity, PairRows};
use crate::format::seal::{ENCRYPTION, ROW_LEN};
use crate::format::{self, Compression, Frames, KeySpace};
use crate::types::{Oid, Tid};

mod declared;
pub(crate) mod derivation;
mod kv;
pub(crate) mod marks;
mod outbox;
mod read;
mod rows;
mod scrub;
#[cfg(test)]
mod tests;
pub(crate) mod text;
mod vectors;
mod window;
mod write;

pub(crate) use rows::{Walk, blob_size};

const RECORDS: TableDefinition<&[u8; 16], &[u8]> = TableDefinition::new("records");
const TXN_OIDS: TableDefinition<&[u8; 16], ()> = TableDefinition::new("txn_oids");
const BLOBS: TableDefinition<&[u8; 16], &[u8]> = TableDefinition::new("blobs");
const TXNS: TableDefinition<&[u8; 8], &[u8]> = TableDefinition::new("txns");
const SEQUENCES: TableDefinition<&str, &[u8]> = TableDefinition::new("sequences");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const KV_EPHEMERAL: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv_ephemeral");
const KV_DURABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv_durable");
const KV_EXPIRY: TableDefinition<&[u8], ()> = TableDefinition::new("kv_expiry");

/// The names of the older formats whose log is the log of this format. The
/// move of such a store folds nothing (`RedbBackend::migrate_unfolded`).
pub(crate) const UNFOLDED: [&[u8]; 2] = [format::FORMAT_6_NAME, format::FORMAT_5_NAME];

const META_FORMAT: &str = "format";
const META_LAST_TID: &str = "last_tid";
const META_NEXT_OID: &str = "next_oid";
const META_PACK_WATERMARK: &str = "pack_watermark";
const META_OBJECT_COUNT: &str = "object_count";

/// Run `hook`, when it is set, if `unsynced` tells that the tables hold a
/// deferred commit that no sync covered.
fn before_sync(unsynced: &AtomicBool, hook: &OnceLock<Arc<dyn BeforeSync>>) -> Result<()> {
    match hook.get() {
        Some(hook) if unsynced.load(Ordering::Acquire) => hook.before_sync(),
        _ => Ok(()),
    }
}

/// Wrap a redb error.
fn backend(error: impl Into<redb::Error>) -> ZoeError {
    ZoeError::Backend(Box::new(error.into()))
}

/// Return the error for the frame of `row` that a decode refused. A frame
/// of a newer format is a format error, and a sealed frame of a store
/// opened without its key is `KeyRequired`. Any other refusal is
/// `corrupt`.
fn refused(error: format::FrameError, row: &str, corrupt: ZoeError) -> ZoeError {
    error.or_damaged(row, corrupt)
}

/// Check that `key`, which a scan gave, is inside `range`. A key outside
/// it raises the error that `corrupt` makes from the key.
///
/// redb seeks each end of a scan through the branch pages, and it checks
/// only the bound of the other end. So a damaged branch page can move the
/// seek and give a key outside the range. The frame of that key is intact
/// and passes its checksum, so only this check stops it.
fn inside<const N: usize>(
    key: &[u8; N],
    range: impl RangeBounds<[u8; N]>,
    corrupt: impl FnOnce(&[u8; N]) -> ZoeError,
) -> Result<()> {
    if range.contains(key) {
        return Ok(());
    }
    Err(corrupt(key))
}

/// Return the error of a key of `records` outside the scan of a read of
/// `oid`: `CorruptRecord` with `oid` and the tid of the key.
fn corrupt_record(oid: Oid) -> impl FnOnce(&[u8; 16]) -> ZoeError {
    move |key| {
        let (_, tid) = format::split_record_key(key);
        ZoeError::CorruptRecord { oid, tid }
    }
}

/// Return the error of a key of `txns` outside its scan: `CorruptTxn` with
/// the tid of the key.
fn corrupt_txn(key: &[u8; 8]) -> ZoeError {
    let tid = Tid(u64::from_be_bytes(*key));
    ZoeError::CorruptTxn { tid }
}

/// Return the error of a key of the transaction index outside its scan:
/// `CorruptTxn` with the tid of the key.
fn corrupt_index(key: &[u8; 16]) -> ZoeError {
    let (tid, _) = format::split_txn_oid_key(key);
    ZoeError::CorruptTxn { tid }
}

/// The bounds of a scan, for the check of each key that it gives. Each key
/// must be inside the range of the scan and after the key before it, in
/// the order of the scan.
struct Bounds<const N: usize> {
    low: Bound<[u8; N]>,
    high: Bound<[u8; N]>,
}

impl<const N: usize> Bounds<N> {
    /// Return the bounds of a scan from `low` to `high`.
    fn new(low: Bound<[u8; N]>, high: Bound<[u8; N]>) -> Self {
        Self { low, high }
    }

    /// Check `key`, the next key of a forward scan, as `inside` does. Then
    /// the next key must come after it.
    fn next(&mut self, key: &[u8; N], corrupt: impl FnOnce(&[u8; N]) -> ZoeError) -> Result<()> {
        inside(key, (self.low, self.high), corrupt)?;
        self.low = Excluded(*key);
        Ok(())
    }

    /// Check `key`, the next key of a backward scan, as `inside` does. Then
    /// the next key must come before it.
    fn next_back(
        &mut self,
        key: &[u8; N],
        corrupt: impl FnOnce(&[u8; N]) -> ZoeError,
    ) -> Result<()> {
        inside(key, (self.low, self.high), corrupt)?;
        self.high = Excluded(*key);
        Ok(())
    }
}

/// Read the newest record of `oid` in `range`: the last key of a scan of
/// `records`. Give its key and its stored bytes to `read`, and return what
/// `read` returns. Return `None` when the scan gives no key. A key outside
/// `range` raises `CorruptRecord` with `oid` and the tid of the key.
fn newest<T>(
    records: &impl ReadableTable<&'static [u8; 16], &'static [u8]>,
    oid: Oid,
    range: impl KeyRange<&'static [u8; 16]> + RangeBounds<[u8; 16]> + Clone,
    read: impl FnOnce(&[u8; 16], &[u8]) -> Result<T>,
) -> Result<Option<T>> {
    let mut scan = records.range(range.clone()).map_err(backend)?;
    let Some(entry) = scan.next_back() else {
        return Ok(None);
    };
    let (key, value) = entry.map_err(backend)?;
    inside(key.value(), range, corrupt_record(oid))?;
    read(key.value(), value.value()).map(Some)
}

/// Open the table `table` of `txn` for reads. Return `None` when the store
/// has no such table: a missing table is empty.
fn open_optional<K: redb::Key + 'static, V: redb::Value + 'static>(
    txn: &ReadTransaction,
    table: TableDefinition<K, V>,
) -> Result<Option<redb::ReadOnlyTable<K, V>>> {
    match txn.open_table(table) {
        Ok(table) => Ok(Some(table)),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(backend(e)),
    }
}

/// Tell if `oid` has at least one record in `records`. `prev` is the
/// serial of a record of `oid` that can exist, or `Tid::ZERO`. A point read
/// of that record answers first, and the scan runs only when it finds
/// none.
fn has_records_from(
    records: &impl ReadableTable<&'static [u8; 16], &'static [u8]>,
    oid: Oid,
    prev: Tid,
) -> Result<bool> {
    if prev != Tid::ZERO
        && records
            .get(&format::record_key(oid, prev))
            .map_err(backend)?
            .is_some()
    {
        return Ok(true);
    }
    has_records(records, oid)
}

/// Tell if `oid` has at least one record in `records`.
fn has_records(
    records: &impl ReadableTable<&'static [u8; 16], &'static [u8]>,
    oid: Oid,
) -> Result<bool> {
    let start = format::record_key(oid, Tid::ZERO);
    let end = format::record_key(oid, Tid::MAX);
    let mut scan = records.range(&start..=&end).map_err(backend)?;
    match scan.next() {
        None => Ok(false),
        Some(entry) => {
            let (key, _) = entry.map_err(backend)?;
            inside(key.value(), start..=end, corrupt_record(oid))?;
            Ok(true)
        }
    }
}

/// Decode the row `object_count` of `meta`. A store of the current format
/// without the row, or with a row that is not 8 bytes, is a `Format`
/// error.
fn decode_object_count(value: Option<&[u8]>) -> Result<u64> {
    value
        .and_then(format::decode_u64)
        .ok_or_else(|| ZoeError::Format("the object count is missing or is not 8 bytes".to_owned()))
}

/// Write a new identity into `meta`, for a store that has none. An identity
/// that decodes stays, so the file `.identity` of the blob directory stays
/// right. Return the change of the bytes of the rows.
fn put_missing_identity(
    meta: &mut redb::Table<'_, &'static str, &'static [u8]>,
) -> Result<rows::Change> {
    let held = meta.get(pair::IDENTITY).map_err(backend)?;
    if held.is_some_and(|value| pair::decode_identity(value.value()).is_some()) {
        return Ok(rows::Change::default());
    }
    let identity = Identity::random()?;
    let value = &identity.as_bytes()[..];
    let old = meta
        .insert(pair::IDENTITY, value)
        .map_err(backend)?
        .map(|old| old.value().len());
    Ok(rows::put(pair::IDENTITY.len(), value.len(), old))
}

/// Why an open opens a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Purpose {
    /// The reads and the writes of a store of this format.
    Use,
    /// `zoe migrate`: a store of format 4 or 3 opens too.
    Migrate,
    /// `zoe pack --revert`: a window whose revert started opens too.
    Revert,
    /// `zoe scrub` and `zoe verify`: a header of a window that does not
    /// read opens too, so that the tools report it.
    Check,
}

/// The redb database of a store. The walk of the tables holds a share of
/// it until its end.
#[derive(Clone)]
enum Db {
    /// The database is open for reads and writes. `RedbBackend::abandon`
    /// keeps a share of it, so that it never closes.
    ReadWrite(Arc<Database>),
    /// The database file is open read-only. Every write fails.
    ReadOnly(Arc<ReadOnlyDatabase>),
    /// One snapshot of the database. Every write fails.
    Frozen(Arc<ReadTransaction>),
}

/// The read transaction of one read: a new one, or a share of the one
/// snapshot of a frozen database.
enum Reading {
    New(ReadTransaction),
    Frozen(Arc<ReadTransaction>),
}

impl std::ops::Deref for Reading {
    type Target = ReadTransaction;

    fn deref(&self) -> &ReadTransaction {
        match self {
            Self::New(txn) => txn,
            Self::Frozen(txn) => txn,
        }
    }
}

impl Db {
    fn begin_read(&self) -> std::result::Result<Reading, redb::TransactionError> {
        match self {
            Db::ReadWrite(db) => db.begin_read().map(Reading::New),
            Db::ReadOnly(db) => db.begin_read().map(Reading::New),
            Db::Frozen(txn) => Ok(Reading::Frozen(Arc::clone(txn))),
        }
    }

    /// Return the database as it is now, in one snapshot.
    fn frozen(&self) -> std::result::Result<Self, redb::TransactionError> {
        Ok(Self::Frozen(match self.begin_read()? {
            Reading::New(txn) => Arc::new(txn),
            Reading::Frozen(txn) => txn,
        }))
    }
}

/// A store in one redb database.
pub(crate) struct RedbBackend {
    /// The bytes of the rows of the store, the number that the quota
    /// counts. It drops before `db`, so the walk of the tables stops while
    /// the backend holds the database, and the database closes on the
    /// thread that drops the backend.
    rows: rows::Number,
    db: Db,
    last_tid: AtomicU64,
    /// The object count in memory. Each write that changes records adds
    /// its change of the count after its commit, less the new oids that
    /// the write-ahead log counted already for the records of the write.
    /// The log adds the new oids of a batch when it publishes the batch
    /// (ADR 0056, section 19).
    object_count: AtomicU64,
    /// True while the tables hold a deferred commit that no sync covered.
    unsynced: AtomicBool,
    /// The work to run before a durable commit makes a deferred commit
    /// durable. The store sets it once.
    before_sync: OnceLock<Arc<dyn BeforeSync>>,
    /// How new records are written.
    compression: Compression,
    /// The fork rows of an overlay, or `None` for a store that is not a
    /// fork. Each frame of the store carries the branch id of the rows.
    fork: Option<ForkInfo>,
    /// How the store writes and reads its frames: the branch id of the
    /// fork rows, or 0, and the seal of an encrypted store.
    frames: Frames,
}

impl RedbBackend {
    /// Write the tables and the `meta` rows of an empty store, with a new
    /// identity and the row `encryption` `encryption` of an encrypted store.
    pub(crate) fn initialise(db: &Database, encryption: Option<&[u8; ROW_LEN]>) -> Result<()> {
        let txn = db.begin_write().map_err(backend)?;
        {
            txn.open_table(RECORDS).map_err(backend)?;
            txn.open_table(TXN_OIDS).map_err(backend)?;
            txn.open_table(BLOBS).map_err(backend)?;
            txn.open_table(TXNS).map_err(backend)?;
            txn.open_table(SEQUENCES).map_err(backend)?;
            text::create(&txn)?;
            let mut meta = txn.open_table(META).map_err(backend)?;
            meta.insert(META_FORMAT, format::FORMAT_NAME)
                .map_err(backend)?;
            meta.insert(META_LAST_TID, &format::encode_u64(0)[..])
                .map_err(backend)?;
            meta.insert(META_NEXT_OID, &format::encode_u64(1)[..])
                .map_err(backend)?;
            meta.insert(META_OBJECT_COUNT, &format::encode_u64(0)[..])
                .map_err(backend)?;
            put_missing_identity(&mut meta)?;
            if let Some(row) = encryption {
                meta.insert(ENCRYPTION, &row[..]).map_err(backend)?;
            }
            rows::put_first_count(&mut meta)?;
        }
        txn.commit().map_err(backend)
    }

    /// Write the tables and the `meta` rows of a new overlay (ADR 0063,
    /// section 1): the rows of `initialise` with the last tid `last_tid`,
    /// the next oid `next_oid` and the object count `object_count` of the
    /// base at the fork tid, then the fork rows `rows` and the row
    /// `encryption` of an encrypted overlay, in one write transaction. The
    /// overlay has its own identity.
    pub(crate) fn initialise_fork(
        db: &Database,
        last_tid: Tid,
        next_oid: Oid,
        object_count: u64,
        rows: &ForkInfo,
        encryption: Option<&[u8; ROW_LEN]>,
    ) -> Result<()> {
        let txn = db.begin_write().map_err(backend)?;
        {
            txn.open_table(RECORDS).map_err(backend)?;
            txn.open_table(TXN_OIDS).map_err(backend)?;
            txn.open_table(BLOBS).map_err(backend)?;
            txn.open_table(TXNS).map_err(backend)?;
            txn.open_table(SEQUENCES).map_err(backend)?;
            text::create(&txn)?;
            let mut meta = txn.open_table(META).map_err(backend)?;
            meta.insert(META_FORMAT, format::FORMAT_NAME)
                .map_err(backend)?;
            meta.insert(META_LAST_TID, &format::encode_u64(last_tid.0)[..])
                .map_err(backend)?;
            meta.insert(META_NEXT_OID, &format::encode_u64(next_oid.0)[..])
                .map_err(backend)?;
            meta.insert(META_OBJECT_COUNT, &format::encode_u64(object_count)[..])
                .map_err(backend)?;
            put_missing_identity(&mut meta)?;
            for (key, value) in rows.encode()? {
                meta.insert(key, &value[..]).map_err(backend)?;
            }
            if let Some(row) = encryption {
                meta.insert(ENCRYPTION, &row[..]).map_err(backend)?;
            }
            rows::put_first_count(&mut meta)?;
        }
        txn.commit().map_err(backend)
    }

    /// Wrap the data key of the store in `db` under `new`, with a new
    /// random nonce, and write the row `encryption` in one write with a
    /// sync (ADR 0065, section 7). `current` must open the row. No frame
    /// changes. A store of another format fails with `Format`, and a store
    /// without the row with `NotEncrypted`.
    pub(crate) fn rekey(db: &Database, current: &WrappingKey, new: &WrappingKey) -> Result<()> {
        let txn = db.begin_write().map_err(backend)?;
        {
            let mut meta = txn.open_table(META).map_err(backend)?;
            let name = meta.get(META_FORMAT).map_err(backend)?;
            let name = name.map(|v| v.value().to_vec()).unwrap_or_default();
            if name != format::FORMAT_NAME {
                let name = String::from_utf8_lossy(&name).into_owned();
                return Err(ZoeError::Format(name));
            }
            let row = meta.get(ENCRYPTION).map_err(backend)?;
            let row = row.map(|v| v.value().to_vec());
            let row = row.ok_or(ZoeError::NotEncrypted)?;
            let data = crypt::unwrap(current, &row)?;
            let row = crypt::wrap(new, &data)?;
            meta.insert(ENCRYPTION, &row[..]).map_err(backend)?;
        }
        txn.commit().map_err(backend)
    }

    /// Return the fork rows of the store, or `None` for a store that is
    /// not a fork.
    pub(crate) fn fork_rows(&self) -> Option<&ForkInfo> {
        self.fork.as_ref()
    }

    /// Return how the store writes and reads its frames: the branch id of
    /// its fork rows, or 0 for a store that is not a fork, and its seal.
    pub(crate) fn frames(&self) -> &Frames {
        &self.frames
    }

    /// Return the fork tid of an overlay, or `None` for a store that is
    /// not a fork.
    pub(crate) fn fork_tid(&self) -> Option<Tid> {
        self.fork.as_ref().map(|rows| rows.tid)
    }

    /// Open a store that `initialise` wrote, with the key `given`, and
    /// check its format.
    pub(crate) fn open(db: Database, given: Given<'_>) -> Result<Self> {
        Self::open_db(Db::ReadWrite(Arc::new(db)), Purpose::Use, given)
    }

    /// Open a store as `open` does, for `purpose`.
    pub(crate) fn open_for(db: Database, purpose: Purpose, given: Given<'_>) -> Result<Self> {
        Self::open_db(Db::ReadWrite(Arc::new(db)), purpose, given)
    }

    /// Let `len`, the length of the database file at the open, stand in
    /// for the bytes of the tables until the walk of the tables ends. A
    /// store that keeps its count needs none.
    pub(crate) fn with_file_len(mut self, len: u64) -> Self {
        if self.rows.walk() != Walk::Counted {
            self.rows = rows::Number::new(len);
        }
        self
    }

    /// Return the name in the row `format` of the store in `db`, or the
    /// empty name when the row is missing. The call reads no other row:
    /// `zoe migrate` reads the name first (ADR 0067, section 2).
    pub(crate) fn read_format(db: &impl ReadableDatabase) -> Result<Vec<u8>> {
        let txn = db.begin_read().map_err(backend)?;
        let meta = txn.open_table(META).map_err(backend)?;
        let name = meta.get(META_FORMAT).map_err(backend)?;
        Ok(name.map(|v| v.value().to_vec()).unwrap_or_default())
    }

    /// Move the store of format 6 or of format 5 in `db` to this format, for
    /// `zoe migrate` (ADR 0075, section "What format 7 declares"): write the
    /// row `identity` and the row `format`, in one write with a sync. The
    /// log of these formats is the log of this format, so the call folds
    /// nothing. It reads no frame and needs no key, so an encrypted store
    /// moves too. A store of another format fails with `Format`. A store of
    /// format 5 that holds the table `vectors` fails with `Format` that
    /// names the vectors: format 5 does not declare it. Neither gets a
    /// write.
    pub(crate) fn migrate_unfolded(db: &Database) -> Result<()> {
        use redb::TableHandle;

        let txn = db.begin_write().map_err(backend)?;
        let vectors = txn
            .list_tables()
            .map_err(backend)?
            .any(|table| table.name() == format::vectors::VECTORS);
        {
            let mut meta = txn.open_table(META).map_err(backend)?;
            let name = meta.get(META_FORMAT).map_err(backend)?;
            let name = name.map(|v| v.value().to_vec()).unwrap_or_default();
            if !UNFOLDED.contains(&&name[..]) {
                return Err(ZoeError::Format(
                    String::from_utf8_lossy(&name).into_owned(),
                ));
            }
            if vectors && name == format::FORMAT_5_NAME {
                return Err(ZoeError::Format(format!(
                    "the store of {} holds the table `{}`, and that format does not declare \
                     the vectors",
                    String::from_utf8_lossy(&name),
                    format::vectors::VECTORS
                )));
            }
            put_missing_identity(&mut meta)?;
            meta.insert(META_FORMAT, format::FORMAT_NAME)
                .map_err(backend)?;
        }
        txn.commit().map_err(backend)
    }

    /// Return the fork rows of the store in `db`, or `None` for a store
    /// that is not a fork. The call reads no other row.
    pub(crate) fn read_fork_rows(db: &impl ReadableDatabase) -> Result<Option<ForkInfo>> {
        let txn = db.begin_read().map_err(backend)?;
        let meta = txn.open_table(META).map_err(backend)?;
        ForkInfo::read(|key| Ok(meta.get(key).map_err(backend)?.map(|v| v.value().to_vec())))
    }

    /// Open a store for `zoe migrate`: a store of `FORMAT_4_NAME` or of
    /// `FORMAT_3_NAME` opens too, with the rules of its format.
    pub(crate) fn open_migrating(db: Database) -> Result<Self> {
        Self::open_db(
            Db::ReadWrite(Arc::new(db)),
            Purpose::Migrate,
            Given::Nothing,
        )
    }

    /// Open a store that `initialise` wrote, for reads only, for
    /// `purpose`, with the key `given`, and check its format. `begin_write`
    /// fails with `ReadOnly`.
    pub(crate) fn open_read_only(
        db: ReadOnlyDatabase,
        purpose: Purpose,
        given: Given<'_>,
    ) -> Result<Self> {
        Self::open_db(Db::ReadOnly(Arc::new(db)), purpose, given)
    }

    /// Open the store in `db` and check its format.
    ///
    /// The open reads the row `format` first. A store of `FORMAT_6_NAME`,
    /// `FORMAT_5_NAME`, `FORMAT_4_NAME` or `FORMAT_3_NAME` fails with
    /// `Format`, and the message names `zoe migrate`. With `migrating`, a
    /// store of format 4 or 3 opens. Any other format name fails the open
    /// with `Format`. Then
    /// the open refuses a store that holds a declaration whose mechanism
    /// this build does not have (`declared`), with `Format` that names the
    /// mechanism, before it reads any other row. Every open refuses an
    /// encrypted store that holds the table `vectors`.
    ///
    /// The open reads the header of each retention window (ADR 0066,
    /// section 3). A header that does not read fails it with `Format`,
    /// whose message names `zoe scrub`, unless `purpose` is the check of
    /// the tools. A window whose revert started fails it with `Format`,
    /// whose message names `zoe pack --revert`, unless `purpose` is the
    /// revert.
    ///
    /// A store without the transaction index is not in this format. Its
    /// records have no index keys, so the open fails with `Format`.
    ///
    /// The last tid is the greater of `last_tid` in `meta` and the tid of
    /// the last transaction row. So a damaged `last_tid` cannot give a tid
    /// a second time. The row counts only when its frame passes the
    /// checksum under its key. So a damaged key cannot raise the last tid.
    ///
    /// A store must have `object_count` and `identity`. A row of
    /// `format::pair` that does not decode fails the open with `Format`,
    /// and the message names the row.
    ///
    /// The open reads the fork rows of an overlay (`ForkInfo::read`). A
    /// fork row that is missing or does not decode fails the open with
    /// `Fork`. So does an overlay whose last transaction row passes its
    /// checksum with a branch id other than the branch id of its rows.
    ///
    /// The open reads the row `encryption` with the key `given` before any
    /// frame (ADR 0065, section 2): `crypt::frames` gives the frames of the
    /// store, or `KeyRequired`, `NotEncrypted`, `WrongKey` or `Format`.
    ///
    /// The open reads the count of the stored bytes (`rows::stored`). A
    /// store without one that is right opens too, and counts its rows
    /// later.
    fn open_db(db: Db, purpose: Purpose, given: Given<'_>) -> Result<Self> {
        let migrating = purpose == Purpose::Migrate;
        let (last_tid, object_count, fork, frames, rows) = {
            let txn = db.begin_read().map_err(backend)?;
            let meta = txn.open_table(META).map_err(backend)?;
            let read = |key: &str| -> Result<Option<Vec<u8>>> {
                Ok(meta.get(key).map_err(backend)?.map(|v| v.value().to_vec()))
            };
            let format_name = read(META_FORMAT)?.unwrap_or_default();
            // The step from format 6 or 5 opens no store
            // (`migrate_unfolded`).
            let folded = [format::FORMAT_4_NAME, format::FORMAT_3_NAME].contains(&&format_name[..]);
            let older = folded || UNFOLDED.contains(&&format_name[..]);
            if older && !(migrating && folded) {
                return Err(ZoeError::Format(format!(
                    "{}: run `zoe migrate STORE` to move the store to {}",
                    String::from_utf8_lossy(&format_name),
                    String::from_utf8_lossy(format::FORMAT_NAME)
                )));
            }
            if format_name != format::FORMAT_NAME && !older {
                return Err(ZoeError::Format(
                    String::from_utf8_lossy(&format_name).into_owned(),
                ));
            }
            declared::refuse_held(&txn)?;
            declared::refuse_sealed_vectors(&txn)?;
            if !older {
                PairRows::read(read)?;
            }
            let fork = ForkInfo::read(read)?;
            let branch = fork
                .as_ref()
                .map_or(format::MAIN_BRANCH, |rows| rows.branch);
            let frames = crypt::frames(read(ENCRYPTION)?.as_deref(), given, branch)?;
            window::check_headers(&txn, &frames, purpose)?;

            let object_count = decode_object_count(read(META_OBJECT_COUNT)?.as_deref())?;
            match txn.open_table(TXN_OIDS) {
                Ok(_) => {}
                Err(redb::TableError::TableDoesNotExist(_)) => {
                    return Err(ZoeError::Format("no transaction index".to_owned()));
                }
                Err(e) => return Err(backend(e)),
            }
            let stored = read(META_LAST_TID)?
                .as_deref()
                .and_then(format::decode_u64)
                .ok_or_else(|| ZoeError::Format("no last tid".to_owned()))?;
            let txns = txn.open_table(TXNS).map_err(backend)?;
            let mut last_row = None;
            if let Some((key, value)) = txns.last().map_err(backend)? {
                // A frame of a newer format, or of another branch, passed
                // the checksum too. The check opens no seal.
                match frames.verify(KeySpace::Txns, key.value(), value.value()) {
                    Ok(_) | Err(format::FrameError::Unsupported { .. }) => {
                        last_row = Some(u64::from_be_bytes(*key.value()));
                    }
                    Err(format::FrameError::Branch(other)) => match &fork {
                        Some(rows) => {
                            return Err(ZoeError::Fork(format!(
                                "the transaction rows of the overlay carry the branch id {other}, \
                                 and its row `{}` gives {}",
                                format::fork::FORK_BRANCH,
                                rows.branch
                            )));
                        }
                        None => last_row = Some(u64::from_be_bytes(*key.value())),
                    },
                    Err(_) => {}
                }
            }
            let last_tid = stored.max(last_row.unwrap_or(0));
            let rows =
                rows::stored(&txn)?.map_or_else(rows::Number::default, rows::Number::counted);
            (last_tid, object_count, fork, frames, rows)
        };
        let backend = Self {
            db,
            last_tid: AtomicU64::new(last_tid),
            object_count: AtomicU64::new(object_count),
            unsynced: AtomicBool::new(false),
            before_sync: OnceLock::new(),
            compression: Compression::default(),
            rows,
            fork,
            frames,
        };
        Ok(backend)
    }

    /// Return a backend over one snapshot of the tables, as
    /// `Backend::frozen` tells. The write of a commit writes its last tid,
    /// so the last tid of the snapshot is the last commit that it holds.
    pub(crate) fn frozen(&self) -> Result<Box<dyn crate::backend::Backend>> {
        let db = self.db.frozen().map_err(backend)?;
        let last_tid = {
            let txn = db.begin_read().map_err(backend)?;
            let meta = txn.open_table(META).map_err(backend)?;
            let value = meta.get(META_LAST_TID).map_err(backend)?;
            value
                .and_then(|value| format::decode_u64(value.value()))
                .ok_or_else(|| ZoeError::Format("no last tid".to_owned()))?
        };
        Ok(Box::new(Self {
            db,
            last_tid: AtomicU64::new(last_tid),
            object_count: AtomicU64::new(self.object_count.load(Ordering::Acquire)),
            unsynced: AtomicBool::new(false),
            before_sync: OnceLock::new(),
            compression: self.compression,
            rows: rows::Number::default(),
            fork: self.fork.clone(),
            frames: self.frames.clone(),
        }))
    }

    /// Tell if the tables hold a deferred commit that no sync covered yet.
    pub(crate) fn unsynced(&self) -> bool {
        self.unsynced.load(Ordering::Acquire)
    }

    /// Run the work that a durable commit needs first, when a deferred
    /// commit is not durable yet.
    fn before_sync(&self) -> Result<()> {
        before_sync(&self.unsynced, &self.before_sync)
    }

    /// Keep the database open until the process ends. The close of redb
    /// commits with a sync, which makes the deferred commits durable. After
    /// this call, the drop of the backend does not close the database, so
    /// those commits stay not durable, and the next open of the store ends
    /// at the last durable commit. That open can be in this process: the
    /// lock file of the store drops with the store, redb takes no lock on
    /// an `OsFile`, and the kept database runs no thread and writes nothing.
    pub(crate) fn keep_open(&self) {
        if let Db::ReadWrite(db) = &self.db {
            std::mem::forget(Arc::clone(db));
        }
    }

    /// Add `oids` new oids to the object count in memory. The log counts
    /// the new oids of a batch with it.
    pub(crate) fn add_objects(&self, oids: u64) {
        if oids > 0 {
            self.object_count.fetch_add(oids, Ordering::AcqRel);
        }
    }

    /// Run `write`, a write of the derivations, in one redb write of its
    /// own with no sync, and read the records of `backlog` beside the
    /// tables. Return the number of values that it removed.
    pub(crate) fn write_derivations_with(
        &self,
        write: &crate::backend::DerivationWrite<'_>,
        backlog: &dyn derivation::Backlog,
    ) -> Result<u64> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        let mut write_txn = Box::new(write::RedbWrite::new(txn, self));
        let removed = write_txn.stage_derivations(write, backlog)?;
        write_txn.finish(write::Mode::Lazy)?;
        Ok(removed)
    }

    /// Run `write`, a write of the vectors, in one redb write of its own
    /// with no sync, and read the deltas of `backlog` beside the tables.
    /// Return the rows that it removed and, for a drop, the key of the last
    /// row that it read.
    pub(crate) fn write_vectors_with(
        &self,
        write: &crate::backend::VectorWrite<'_>,
        backlog: &dyn derivation::Backlog,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        let mut write_txn = Box::new(write::RedbWrite::new(txn, self));
        let done = write_txn.stage_vectors(write, backlog)?;
        write_txn.finish(write::Mode::Lazy)?;
        Ok(done)
    }

    /// Return the compression of the records that the backend writes.
    pub(crate) fn compression(&self) -> Compression {
        self.compression
    }

    /// Write new records with `compression`. The backend reads records of
    /// every codec, whatever this setting.
    pub(crate) fn with_compression(self, compression: Compression) -> Self {
        Self {
            compression,
            ..self
        }
    }

    /// Add `bytes`, the rows that the log counts for a batch that it
    /// publishes, to the bytes of the rows of the store.
    pub(crate) fn add_logged(&self, bytes: u64) {
        self.rows.add_logged(bytes);
    }

    /// Return the bytes of the rows of the store now, and the state of the
    /// walk of the tables. Start the walk on a thread of `clock` when it
    /// did not start and the open read no count.
    pub(crate) fn stored_bytes(&self, clock: &Arc<dyn Clock>) -> (u64, rows::Walk) {
        self.rows.start(&self.db, &self.frames, clock);
        (self.rows.bytes(), self.rows.walk())
    }

    /// Begin a write of a slice of the fold. `logged` is the bytes of the
    /// rows that the log counted for the commits of the slice: the commit
    /// of the write subtracts them.
    pub(crate) fn begin_fold(&self, logged: u64) -> Result<Box<dyn crate::backend::WriteTxn + '_>> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        Ok(Box::new(write::RedbWrite::new(txn, self).logged(logged)))
    }

    /// Return the next oid that no committed record uses.
    pub(crate) fn next_oid(&self) -> Result<Oid> {
        let txn = self.db.begin_read().map_err(backend)?;
        let meta = txn.open_table(META).map_err(backend)?;
        let value = meta.get(META_NEXT_OID).map_err(backend)?;
        value
            .and_then(|v| format::decode_u64(v.value()))
            .map(Oid)
            .ok_or_else(|| ZoeError::Format("no next oid".to_owned()))
    }

    /// Read the record frame stored under `key` for `oid`.
    fn record(&self, oid: Oid, key: &[u8; 16], bytes: &[u8]) -> Result<Record> {
        let (tid, frame) = self.frame(oid, key, bytes)?;
        Ok(Record {
            tid,
            prev: frame.prev,
            data: frame.data.into_owned(),
        })
    }

    /// Decode and verify the transaction row stored under `key`.
    fn txn_row(&self, key: &[u8; 8], bytes: &[u8]) -> Result<TxnMeta> {
        let tid = Tid(u64::from_be_bytes(*key));
        let corrupt = ZoeError::CorruptTxn { tid };
        self.frames
            .decode(KeySpace::Txns, key, bytes)
            .and_then(|frame| format::decode_txn(tid, &frame.data))
            .map_err(|e| refused(e, &format!("transaction row {tid:?}"), corrupt))
    }

    /// Verify the record frame stored under `key` for `oid` without
    /// decoding it. Return the tid of the key.
    fn verified(&self, oid: Oid, key: &[u8; 16], bytes: &[u8]) -> Result<Tid> {
        let (_, tid) = format::split_record_key(key);
        self.frames
            .verify(KeySpace::Records, key, bytes)
            .map_err(|e| {
                let row = format!("record of oid {oid:?}, tid {tid:?}");
                refused(e, &row, ZoeError::CorruptRecord { oid, tid })
            })?;
        Ok(tid)
    }

    /// Decode and verify the record frame stored under `key` for `oid`.
    /// Return the tid of the key and the frame.
    fn frame<'a>(
        &self,
        oid: Oid,
        key: &[u8; 16],
        bytes: &'a [u8],
    ) -> Result<(Tid, format::Frame<'a>)> {
        let (_, tid) = format::split_record_key(key);
        let frame = self
            .frames
            .decode(KeySpace::Records, key, bytes)
            .map_err(|e| {
                let row = format!("record of oid {oid:?}, tid {tid:?}");
                refused(e, &row, ZoeError::CorruptRecord { oid, tid })
            })?;
        Ok((tid, frame))
    }

    /// Verify the record frame stored under `key` for `oid` and return the
    /// length of its data, without a decode of its payload.
    fn data_len(&self, oid: Oid, key: &[u8; 16], bytes: &[u8]) -> Result<u64> {
        let (_, tid) = format::split_record_key(key);
        let len = self
            .frames
            .data_len(KeySpace::Records, key, bytes)
            .map_err(|e| {
                let row = format!("record of oid {oid:?}, tid {tid:?}");
                refused(e, &row, ZoeError::CorruptRecord { oid, tid })
            })?;
        Ok(len as u64)
    }

    /// Remove `key` from `table` in a write transaction of its own. Fail
    /// with `NotFound` for `oid` when the key does not exist.
    #[cfg(feature = "testing")]
    fn remove_for_test<V: redb::Value + 'static>(
        &self,
        table: TableDefinition<&[u8; 16], V>,
        key: &[u8; 16],
        oid: Oid,
    ) -> Result<()> {
        let Db::ReadWrite(db) = &self.db else {
            return Err(ZoeError::ReadOnly);
        };
        let txn = db.begin_write().map_err(backend)?;
        let removed = txn
            .open_table(table)
            .map_err(backend)?
            .remove(key)
            .map_err(backend)?
            .is_some();
        if !removed {
            return Err(ZoeError::NotFound { oid });
        }
        txn.commit().map_err(backend)
    }
}
