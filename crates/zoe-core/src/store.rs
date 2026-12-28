//! A ZOE store: the entry point of the core.

use std::io;
use std::ops::Deref;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::backend::{Backend, BlobRecord, RecordEncoding, Walk};
use crate::blob::{self, BlobFile, BlobReader, BlobStore, CheckedBlob, PendingBlob};
use crate::clock::{Clock, SystemClock};
use crate::commit::{GroupCommit, StagingArea, Txn};
use crate::crypt::{self, Given, WrappingKey};
use crate::error::{Result, ZoeError};
use crate::fork::{ForkBackend, ForkInfo, ForkLink};
use crate::format::Compression;
use crate::format::blob::BLOB_DIR;
use crate::format::pair::{PairRows, Standby};
use crate::format::seal::ROW_LEN;
use crate::guard::Guardrails;
use crate::lock::LockManager;
use crate::merge::StructuralMerges;
use crate::merge::policy::{Policy, PolicyCache};
use crate::pack::{PackCap, PackState};
use crate::redb::{Purpose, RedbBackend, UNFOLDED};
use crate::sequence::{Sequence, Sequences};
use crate::types::{Oid, Tid};
use crate::vfs::{Dir, MemVfs, OsVfs, Vfs};
use crate::wal::Logged;

/// The name of the database file in the store directory.
pub(crate) const DATABASE: &str = "zoe.redb";

/// The name under which a new database is written before it is renamed.
const NEW_DATABASE: &str = "zoe.redb.new";

/// Open the database file `path` read-only, with a page cache of
/// `cache_size` bytes, or the default of redb.
fn read_only_database(
    path: &Path,
    cache_size: Option<usize>,
) -> std::result::Result<redb::ReadOnlyDatabase, redb::DatabaseError> {
    let mut builder = redb::Builder::new();
    if let Some(bytes) = cache_size {
        builder.set_cache_size(bytes);
    }
    builder.open_read_only(path)
}

/// Open the database file `path` for writes, with a page cache of
/// `cache_size` bytes, or the default of redb.
///
/// redb repairs the file when it opens it for writes. The open creates no
/// file. The drop of the database closes it cleanly: it writes the
/// allocator state and clears the recovery flag.
fn open_for_repair(path: &Path, cache_size: Option<usize>) -> Result<redb::Database> {
    let mut builder = redb::Builder::new();
    if let Some(bytes) = cache_size {
        builder.set_cache_size(bytes);
    }
    builder.open(path).map_err(repair_failed)
}

/// Repair the database file `path` that a writer left open, with a page
/// cache of `cache_size` bytes, or the default of redb.
#[cfg(test)]
fn repair_database(path: &Path, cache_size: Option<usize>) -> Result<()> {
    drop(open_for_repair(path, cache_size)?);
    Ok(())
}

/// Repair the store in `dir`, whose database file is `path`: open the
/// database for writes, which repairs it, then fold the log into its tables
/// slice by slice (ADR 0056, section 14). Write only the database file. A
/// damaged log fails with `CorruptTxn` after the repair of the database,
/// and folds nothing. The log of a store that is not whole does not count
/// (`cut::drop_unfolded`), so the call does not fold it.
fn repair_store(dir: &Path, path: &Path, options: &Options) -> Result<()> {
    let db = open_for_repair(path, options.cache_size)?;
    let backend = RedbBackend::open_for(db, reading(options), Given::of(options))?;
    if backend.pair_rows()?.standby == Some(Standby::Copying) {
        return Ok(());
    }
    crate::wal::fold_into(dir, &backend, options.write_log.slice_bytes)
}

/// Return why a read-only open with `options` opens a store: for the check
/// of `zoe scrub` and `zoe verify` with `Options::damaged_headers`, else
/// for its reads.
fn reading(options: &Options) -> Purpose {
    match options.damaged_headers {
        true => Purpose::Check,
        false => Purpose::Use,
    }
}

/// How a read-only open treats the write-ahead log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reader {
    /// Refuse a store whose database or log a writer left open.
    Strict,
    /// Repair the database and fold the log first.
    Repairing,
    /// Refuse a store whose database a writer left open, and read no log.
    Tables,
}

/// Return the `RepairFailed` error of the redb error `error`. An error of
/// the system stays as it is, so the text gives it without the words of
/// redb.
fn repair_failed(error: redb::DatabaseError) -> ZoeError {
    match error {
        redb::DatabaseError::Storage(redb::StorageError::Io(e)) => {
            ZoeError::RepairFailed(Box::new(e))
        }
        e => ZoeError::RepairFailed(Box::new(e)),
    }
}

/// Return the directory that holds the blob directory `blob_dir`, and the
/// name of the blob directory there.
///
/// A relative path is taken from the current directory. The path must end
/// in a name that is UTF-8, as every name of the core. An existing entry at
/// `blob_dir` must be a directory. The call creates nothing.
fn blob_location(blob_dir: &Path) -> Result<(PathBuf, String)> {
    let invalid = |message: &str| {
        let message = format!("blob directory {}: {message}", blob_dir.display());
        ZoeError::Io(io::Error::new(io::ErrorKind::InvalidInput, message))
    };
    let blob_dir = std::path::absolute(blob_dir)?;
    let (Some(parent), Some(name)) = (blob_dir.parent(), blob_dir.file_name()) else {
        return Err(invalid("the path does not end in a name"));
    };
    let name = name
        .to_str()
        .ok_or_else(|| invalid("the name is not UTF-8"))?;
    match std::fs::metadata(&blob_dir) {
        Ok(metadata) if !metadata.is_dir() => Err(invalid("not a directory")),
        Ok(_) => Ok((parent.to_owned(), name.to_owned())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok((parent.to_owned(), name.to_owned())),
        Err(e) => Err(e.into()),
    }
}

/// The directory that holds the blob directory of a store, and the name of
/// the blob directory there. `None` keeps the blob files in `blobs` in the
/// store directory.
pub(crate) type Relocation = Option<(Box<dyn Dir>, String)>;

/// Return the relocation of the blob directory that `options` gives, with
/// `open` to open the directory that holds it. Without `blob_dir`, return
/// `None` and open nothing. `blob_location` checks the path first.
pub(crate) fn relocation(
    options: &Options,
    open: impl FnOnce(PathBuf) -> Result<Box<dyn Dir>>,
) -> Result<Relocation> {
    let Some(blob_dir) = options.blob_dir.as_deref() else {
        return Ok(None);
    };
    let (parent, name) = blob_location(blob_dir)?;
    Ok(Some((open(parent)?, name)))
}

/// Return the directory that holds the blob directory of the store in
/// `dir`. The blob store shares `dir` with the store, or gets the place that
/// `relocated` gives.
pub(crate) fn blob_dir(dir: &Arc<dyn Dir>, relocated: Relocation) -> Arc<dyn Dir> {
    match relocated {
        Some((parent, name)) => Arc::new(blob::Relocated::new(Arc::clone(dir), parent, name)),
        None => Arc::clone(dir),
    }
}

/// Return the absolute path of `path`, with no `..` and with no symbolic
/// link in the part of it that exists. The call creates nothing.
fn resolved(path: &Path) -> Result<PathBuf> {
    let mut found = PathBuf::new();
    for part in std::path::absolute(path)?.components() {
        // The part before a `..` holds no link, so its parent is the folder
        // that the `..` names.
        if part == Component::ParentDir {
            found.pop();
            continue;
        }
        found.push(part);
        if let Ok(real) = std::fs::canonicalize(&found) {
            found = real;
        }
    }
    Ok(found)
}

/// Check that the folder `fork` of a new fork is outside `directories`, the
/// directories of the bases of the fork, else fail with `Fork`. The check
/// resolves the symbolic links of each path and writes nothing.
fn outside_bases(fork: &Path, directories: &[PathBuf]) -> Result<()> {
    let target = resolved(fork)?;
    for directory in directories {
        if target.starts_with(resolved(directory)?) {
            return Err(ZoeError::Fork(format!(
                "the folder {} is in {}, a directory of a base of the fork: pick a folder \
                 outside it",
                fork.display(),
                directory.display()
            )));
        }
    }
    Ok(())
}

/// Return `error`, an error of the open of the store in the folder
/// `folder`, with the folder in a `WrongKey` that names none (ADR 0065,
/// section 5).
pub(crate) fn in_folder(folder: &Path, error: ZoeError) -> ZoeError {
    match error {
        ZoeError::WrongKey {
            store,
            given,
            folder: None,
        } => ZoeError::WrongKey {
            store,
            given,
            folder: Some(folder.to_path_buf()),
        },
        error => error,
    }
}

/// The message of the refusal of a blob file by its path on an encrypted
/// store.
const NO_PLAIN_BLOB_FILES: &str = "an encrypted store takes no blob file by its path: encryption at rest seals each blob file as its bytes come";

/// Return `error`, an error of the open of the base of the fork in the
/// folder `fork`, with the folder of the fork in the text of a `Fork`.
fn in_fork(fork: &Path, error: ZoeError) -> ZoeError {
    match error {
        ZoeError::Fork(text) => ZoeError::Fork(format!("the fork {}: {text}", fork.display())),
        error => error,
    }
}

/// The options of a store.
///
/// Build it from the defaults, for example
/// `Options { lock_timeout, ..Options::default() }`. Then a new option does
/// not break the caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// The longest time that a vote waits for its locks. A longer wait
    /// fails the vote with `Conflict`. This is `lock-timeout` in the
    /// configuration.
    pub lock_timeout: Duration,
    /// How the store writes new records. The default is `None`: the records
    /// are raw (ADR 0020, section 6).
    /// The store reads records of every codec, whatever this option.
    pub compression: Compression,
    /// The most bytes of staged pickles that one transaction keeps in
    /// memory. The other pickles of the transaction go to a spill file
    /// under `staging/` in the store directory. This is `staging-memory`
    /// in the configuration.
    ///
    /// The limit counts the staged pickles only. A payload that a skin
    /// attaches with `Txn::set_encoded` comes in addition. `zoe serve`
    /// also holds a copy of each pickle in memory until its compression
    /// job runs. So the memory of one transaction of `zoe serve` can reach
    /// about three times this limit: the pickles, their copies in the
    /// queue, and the encoded payloads, which zstd keeps only when they are
    /// smaller than their pickles.
    pub staging_memory: usize,
    /// The longest pickle that `store` and `store_blob` take, in bytes. A
    /// longer pickle fails with `TooLarge`. `None`, the default, sets no
    /// limit. This is `max-record-size` in the configuration.
    pub max_record_size: Option<u64>,
    /// The largest sum of the pickles that `store` and `store_blob` stage
    /// in one transaction, in bytes. Blob bytes do not count. The call
    /// that goes past it fails with `TooLarge`. `None`, the default, sets
    /// no limit. This is `max-transaction-size` in the configuration.
    pub max_transaction_size: Option<u64>,
    /// The longest blob that `store_blob` takes, in bytes. A longer blob
    /// fails with `TooLarge`. `None`, the default, sets no limit. This is
    /// `max-blob-size` in the configuration.
    pub max_blob_size: Option<u64>,
    /// The most bytes that the store holds, as `Store::stored_bytes`
    /// counts them. While the store holds this many bytes or more, a vote
    /// that stores a record or a blob fails with `QuotaExceeded`, also in
    /// a restore transaction, and so does a put of vectors. Nothing else
    /// checks it: not a read, a deletion, an undo, a namespace write, a
    /// text delta, a put of a derivation, a pack or a sweep. `None`, the
    /// default, sets no quota. This is `quota` in the configuration.
    pub quota: Option<u64>,
    /// A lock held longer than this is logged when it is released, with
    /// its oid and the time that it was held. `None`, the default, logs no
    /// lock. This is `lock-warn` in the configuration.
    pub lock_warn: Option<Duration>,
    /// A transaction open longer than this is logged when it ends, with
    /// the time that it was open. `None`, the default, logs no
    /// transaction. This is `transaction-warn` in the configuration.
    pub transaction_warn: Option<Duration>,
    /// The directory of the blob files. `None` is `blobs` in the store
    /// directory. This is `blob-dir` in the configuration.
    ///
    /// The store does not record this directory: each open must give the
    /// same one. A writer open refuses a store with blob records whose
    /// blob directory has no layout file, with `MissingBlobDir`, and one
    /// whose blob directory is the one of another store, with
    /// `ForeignBlobDir`.
    pub blob_dir: Option<PathBuf>,
    /// The most bytes that the page cache of the database holds: the pages
    /// that reads keep, and the pages that a write buffers before it goes
    /// to the file. `None`, the default, keeps the default of redb, 1 GiB.
    /// This is `cache-size` in the configuration.
    pub cache_size: Option<usize>,
    /// Pack with garbage collection when true, the default. When false, a
    /// pack removes old revisions only: of each object, it keeps the
    /// newest record at or before the pack tid, also when no reader can
    /// reach the object. When that record is a deletion, the object goes.
    /// Such a pack reads no reference. The store does not record this
    /// option. This is `pack-gc` in the configuration.
    pub pack_gc: bool,
    /// Keep the marked revisions when true, the default (ADR 0066,
    /// section 7). When false, a pack obeys no mark of the table: it
    /// removes every mark, every kept revision and every revision that
    /// only such a mark kept. A keep that a finish commits during the pack
    /// still keeps its revision. The store does not record this option.
    /// This is `zoe pack --keep`; the other packs keep.
    pub pack_keep: bool,
    /// The days of the retention window of a pack (ADR 0066, sections 1
    /// and 6). 0, the default, opens no window: a pack removes for good.
    /// Above 0, a pack at a tid after the pack watermark moves each row
    /// that it removes into its window, and `Store::pack_revert` gives the
    /// rows back until the close time: the time of the pack plus these
    /// days. A close removes each window that is due, whatever this
    /// option. The store does not record it. This is `pack-retention` in
    /// the configuration.
    pub pack_retention: u64,
    /// The most rows of one step of a pack (ADR 0066, section 8): the
    /// records, the text deltas and their vectors, the kept revisions or
    /// the empty transaction rows that one backend write under the commit
    /// sequencer removes, and the rows of a window that one step of the
    /// close removes. A commit waits for at most one step. 0 is a step
    /// of 1. No size makes the pack reserve memory for that size. The
    /// default is 100. `Store::pack`, `Store::pack_until` and
    /// `Store::close_windows` take it; `Store::pack_full` does not. The
    /// store does not record it. This is `pack-step` in the
    /// configuration, 1 or more.
    pub pack_step: usize,
    /// The pause after each step of a pack and of the close, with no lock
    /// and no backend transaction held, so the commits that waited run.
    /// The default is 2 ms. A pause longer than `MAX_PACK_PAUSE`, 1 s,
    /// pauses 1 s. A wake of `Store::pack_waker` ends a pause at once.
    /// `Store::pack`, `Store::pack_until` and `Store::close_windows` take
    /// it; `Store::pack_full` does not. The store does not record it. This
    /// is `pack-pause` in the configuration, in milliseconds, 0 to 1,000.
    pub pack_pause: Duration,
    /// Open a store whose revert stopped, for `zoe pack --revert` (ADR
    /// 0066, section 3). Every other open of such a store fails with
    /// `Format`. The open reads the header of each window before it opens
    /// the database for writes, so a header that does not read refuses it
    /// with no write. False by default.
    pub pack_revert: bool,
    /// The structural merges (tier 1) of the conflict resolution: the
    /// mode of their classes, and the rules of ADR 0042. The default is
    /// tier 1 on for every class, and the rules off.
    pub structural_merges: StructuralMerges,
    /// The write-ahead log of the store (ADR 0056). The skins do not
    /// expose these settings: tests and benchmarks set them.
    pub write_log: WriteLog,
    /// The wrapping key of an encrypted store (ADR 0065). `None`, the
    /// default, opens a plain store. The open of an encrypted store needs
    /// it, and an open that creates a store with it makes an encrypted
    /// store. An open of a plain store with it fails with `NotEncrypted`.
    /// A fork of an encrypted store opens each level with it.
    /// `crypt::resolve` reads it from its source: `encryption-key-file`,
    /// `encryption-key-command` or `ZOE_ENCRYPTION_KEY` in the
    /// configuration.
    pub encryption_key: Option<crypt::WrappingKey>,
    /// Open an encrypted store without its key, for `zoe scrub`: each frame
    /// then checks by its checksum and its flag, and a read of a payload
    /// fails with `KeyRequired`. Only a read-only open takes it: a writer
    /// open of an encrypted store without a key fails with `KeyRequired`.
    /// False by default.
    pub without_key: bool,
    /// Open a store whose header of a retention window does not read, for
    /// `zoe scrub` and `zoe verify`, which report the header (ADR 0066,
    /// section 3). Only a read-only open takes it: a writer open fails
    /// with `Format` whatever this option, and the message names the pack
    /// tid and `zoe scrub`. A header in the state reverting still fails
    /// the open. False by default.
    pub damaged_headers: bool,
    /// Open a store that is a standby for writes (ADR 0075). Only a server
    /// with a peer sets it: it writes what its leader sends and nothing
    /// else. Every other writer open of a standby fails with `Standby`. A
    /// read-only open does not need it. False by default.
    pub open_standby: bool,
    /// Hold each commit back until a standby confirms it (ADR 0075, section
    /// 3): the fold and the readers take a commit only after
    /// `Store::confirm`. Only a server that leads a pair sets it. The hold
    /// starts with the open, so a commit that the open finds in the log
    /// waits too. A store with the row `solo` or with the row `standby`, and
    /// a read-only open, hold nothing back. False by default.
    pub await_standby: bool,
    /// The age at which a sweep step drops a consumer of the outbox: a
    /// message after its position, or a commit for a consumer of the
    /// feed, whose tid is older than this (ADR 0064, section 4). The
    /// default is 7 days. This is `outbox-max-age` in the configuration.
    pub outbox_max_age: Duration,
    /// Not an option. This field makes `..Options::default()` necessary
    /// when a caller sets every option.
    #[doc(hidden)]
    pub _more: (),
}

/// The settings of the write-ahead log of a store (ADR 0056).
///
/// A finish appends its commit batch to the log and syncs the log. The
/// fold writes the commits of the log into the tables later, in slices.
/// The open checks the settings: an open with settings that do not hold
/// together fails with an `InvalidInput` I/O error.
///
/// Build it from the defaults, for example
/// `WriteLog { fold_bytes, ..WriteLog::default() }`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteLog {
    /// True, the default, sends commit batches to the log. False writes
    /// each batch into the tables, as a direct batch. The open replays a
    /// log that exists, also when this is false.
    pub enabled: bool,
    /// The size at which a segment file stops to grow and the next batch
    /// goes into another segment. A segment holds at least one entry, so
    /// a larger entry makes its segment larger. At least 4,096. The
    /// default is 64 MiB.
    pub segment_bytes: u64,
    /// The backlog at which the fold starts: the bytes of the commits that
    /// the log holds and the tables do not. The fold waits for a pause of
    /// the commits while the backlog is below half of `backlog_bytes`. The
    /// default is 16 MiB.
    pub fold_bytes: u64,
    /// The age of the oldest commit of the backlog at which the fold
    /// starts, on the monotonic time of the store clock. It bounds the time
    /// that a commit stays in the log alone. The default is 5 s.
    pub fold_age: Duration,
    /// The cost at which one backend write of the fold ends: the bytes of
    /// its log entries, and 4 KiB for each object that it changes. A new
    /// object counts its bytes only. A slice takes at least one commit. The
    /// default is 4 MiB.
    pub slice_bytes: u64,
    /// The bound of the backlog. A finish that would go past it waits for
    /// the fold. At least `fold_bytes`. The default is 256 MiB.
    pub backlog_bytes: u64,
    /// The pickle size from which a record is large. A batch whose large
    /// records hold at least half of its pickle bytes goes into the tables
    /// directly when the backlog is empty, unless a pause came before it.
    /// The default is 64 KiB.
    pub large_record: u64,
    /// Not an option. This field makes `..WriteLog::default()` necessary
    /// when a caller sets every option.
    #[doc(hidden)]
    pub _more: (),
}

impl Default for WriteLog {
    fn default() -> Self {
        Self {
            enabled: true,
            segment_bytes: 64 << 20,
            fold_bytes: 16 << 20,
            fold_age: Duration::from_secs(5),
            slice_bytes: 4 << 20,
            backlog_bytes: 256 << 20,
            large_record: 64 << 10,
            _more: (),
        }
    }
}

impl Default for Options {
    fn default() -> Self {
        Self {
            lock_timeout: Duration::from_secs(10),
            compression: Compression::None,
            staging_memory: 16 << 20,
            max_record_size: None,
            max_transaction_size: None,
            max_blob_size: None,
            quota: None,
            lock_warn: None,
            transaction_warn: None,
            blob_dir: None,
            cache_size: None,
            pack_gc: true,
            pack_keep: true,
            pack_retention: 0,
            pack_step: crate::pack::DEFAULT_STEP,
            pack_pause: crate::pack::DEFAULT_PAUSE,
            pack_revert: false,
            structural_merges: StructuralMerges::default(),
            write_log: WriteLog::default(),
            encryption_key: None,
            without_key: false,
            damaged_headers: false,
            open_standby: false,
            await_standby: false,
            outbox_max_age: crate::outbox::DEFAULT_MAX_AGE,
            _more: (),
        }
    }
}

/// What `Store::migrate` did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Migrated {
    /// The store had an earlier format that the call moves, and has this
    /// format now.
    Moved,
    /// The store had this format already. The call changed nothing.
    Current,
}

/// The open database of a store, its blob store and its staging area.
/// The blob store and the staging area share the directory, and the
/// directory holds the lock of the store. Nothing else holds the
/// directory.
///
/// The fields drop in the order of their declaration. So the database
/// closes, and writes its last bytes, before the directory releases the
/// lock. The base of a fork closes after the overlay.
pub(crate) struct Opened {
    backend: Box<dyn Backend>,
    pub(crate) blobs: BlobStore,
    pub(crate) staging: StagingArea,
    /// The base of a fork, or `None` for a store that is not a fork.
    pub(crate) fork: Option<ForkLink>,
}

impl Opened {
    /// Return the blob store that holds the blob file of a record at
    /// `tid`: the blob store of the base for a tid at or before the fork
    /// tid, else the blob store of this store.
    pub(crate) fn blob_store(&self, tid: Tid) -> &BlobStore {
        match &self.fork {
            Some(link) if tid <= link.info.tid => link.base.blob_store(tid),
            _ => &self.blobs,
        }
    }

    /// Tell if this store or a base below it holds a blob record. The
    /// backend of a fork counts the blob records of its overlay only.
    fn has_blobs_below(&self) -> Result<bool> {
        if self.backend.has_blobs()? {
            return Ok(true);
        }
        match &self.fork {
            Some(link) => link.base.has_blobs_below(),
            None => Ok(false),
        }
    }

    /// Return the branch id of this store and of each level below it.
    fn branches(&self) -> Vec<u32> {
        let mut branches = vec![self.backend.frames().branch()];
        if let Some(link) = &self.fork {
            branches.extend(link.base.branches());
        }
        branches
    }

    /// Return the directories that hold the files of this store, whose
    /// folder is `folder` and whose blob directory is `blob_dir`, then those
    /// of each base below it, as `Store::directories` does. Without
    /// `blob_dir`, the blob directory is `blobs` in the folder. A store in
    /// memory has no folder.
    fn directories(
        &self,
        mut folder: Option<PathBuf>,
        mut blob_dir: Option<PathBuf>,
    ) -> Vec<PathBuf> {
        let mut found = Vec::new();
        let mut level = self;
        loop {
            let blobs = blob_dir.or_else(|| Some(folder.as_ref()?.join(BLOB_DIR)));
            found.extend(folder.clone());
            found.extend(blobs);
            let Some(link) = &level.fork else {
                return found;
            };
            // The rows give an empty path for a base in memory, and a
            // relative path from the folder of the fork.
            let base = &link.info.base;
            folder = (!base.as_os_str().is_empty()).then(|| folder.unwrap_or_default().join(base));
            blob_dir = link.info.base_blob_dir.clone();
            level = &link.base;
        }
    }
}

/// A new overlay that the open writes in place of a new store (ADR 0063,
/// section 1): its fork rows, and the next oid and the object count of the
/// base at the fork tid.
struct NewOverlay {
    info: ForkInfo,
    next_oid: Oid,
    count: u64,
}

/// The open base of a new fork, and the cap of its packs when this
/// process holds the base open as a store.
struct Shared {
    base: Arc<Opened>,
    cap: Option<PackCap>,
}

impl Deref for Opened {
    type Target = dyn Backend;

    fn deref(&self) -> &Self::Target {
        &*self.backend
    }
}

/// An open store.
pub struct Store {
    /// The database, the blob store and the directory. A transaction
    /// iterator and a blob file hold only a weak reference, so dropping
    /// the `Store` closes the store.
    pub(crate) backend: Arc<Opened>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) locks: LockManager,
    pub(crate) lock_timeout: Duration,
    pub(crate) guardrails: Guardrails,
    /// The compression of the records that the store writes.
    compression: Compression,
    /// The tid of the last commit. Its lock is the commit sequencer. It is
    /// `None` after a failed finish, because the outcome of that commit is
    /// unknown.
    sequencer: Mutex<Option<Tid>>,
    /// The commit batches. A batch leader takes the commit sequencer.
    pub(crate) group: GroupCommit,
    next_oid: AtomicU64,
    /// True when the store is open for reads only.
    read_only: bool,
    /// True when a pack collects garbage. This is `Options::pack_gc`.
    pub(crate) pack_gc: bool,
    /// True when a pack keeps the marked revisions. This is
    /// `Options::pack_keep`.
    pub(crate) pack_keep: bool,
    /// The days of the retention window of the packs of this open. This
    /// is `Options::pack_retention`.
    pub(crate) pack_retention: u64,
    /// The most rows of one step of a pack. This is `Options::pack_step`.
    pub(crate) pack_step: usize,
    /// The pause after each step of a pack. This is `Options::pack_pause`.
    pub(crate) pack_pause: Duration,
    /// True when the open repaired the store.
    repaired: bool,
    /// The state that a pack shares with the finishes. A finish takes its
    /// lock under the commit sequencer.
    pub(crate) packing: PackState,
    /// The reserved values of the sequences that this store uses.
    pub(crate) sequences: Sequences,
    /// The structural merges (tier 1) of the conflict resolution.
    pub(crate) structural_merges: StructuralMerges,
    /// The merge policy that the store read last (ADR 0046).
    policy: Mutex<PolicyCache>,
    /// The settings of the write-ahead log. The leader reads the size of a
    /// large record from them.
    pub(crate) write_log: WriteLog,
    /// The keys of the text deltas that the votes reserve (ADR 0060).
    pub(crate) text_reservations: crate::text::Reservations,
    /// The clear deltas of the indexes that the reads asked for.
    pub(crate) text_clears: crate::text::Clears,
    /// The folder of the store, or `None` for a store in memory. A fork of
    /// the store names it in its rows.
    folder: Option<PathBuf>,
    /// The blob directory of `Options::blob_dir`, as an absolute path. A
    /// fork of the store names it in its rows.
    blob_dir: Option<PathBuf>,
    /// The writes of the derivations that no sync covered yet (ADR 0064,
    /// section 7). A sweep step then commits with a sync.
    pub(crate) derivations: crate::derivation::Pending,
    /// The wrapping key that opened the store, or `None` for a plain store.
    /// A fork of the store wraps the data key of its overlay with it (ADR
    /// 0065, section 5).
    wrapping: Option<WrappingKey>,
    /// The shared state of the outbox (ADR 0064, sections 1 to 5).
    pub(crate) outbox: crate::outbox::State,
    /// The notes of the writes for the streams of the store (ADR 0075).
    pub(crate) notes: Arc<crate::stream::Notes>,
    /// The identity of the store and its rows of a pair of servers, as the
    /// tables hold them. A write takes this lock under the commit
    /// sequencer.
    pub(crate) pair: Mutex<PairRows>,
    /// True from an open outside the pair of the store to its first commit,
    /// which writes the row `solo` first (`Store::leave_pair`).
    pub(crate) leaves_pair: AtomicBool,
}

impl Store {
    /// Tell if the directory `dir` holds a store: its database file is a
    /// regular file. A read-only open of a directory without one fails.
    pub fn exists(dir: impl AsRef<Path>) -> bool {
        dir.as_ref().join(DATABASE).is_file()
    }

    /// Open the store in the directory `dir` with the default options, and
    /// create it if necessary.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(dir, Options::default())
    }

    /// Open the store in the directory `dir` with `options`, and create it
    /// if necessary.
    ///
    /// With `options.blob_dir`, the blob files live in that directory. The
    /// call checks it before it creates anything: the path must end in a
    /// name, and an existing entry must be a directory. Then it creates the
    /// directory that holds the blob directory, and then the store
    /// directory, each with its missing parents. So a blob directory that
    /// fails leaves no lock file and no database. The blob directory itself
    /// comes with the first blob.
    pub fn open_with(dir: impl AsRef<Path>, options: Options) -> Result<Self> {
        let relocated = relocation(&options, |parent| Ok(Box::new(OsVfs::unlocked(&parent)?)))?;
        let vfs = OsVfs::new(dir.as_ref())?;
        Self::open_parts(vfs, SystemClock, options, relocated)
    }

    /// Open the store in the simulated filesystem `vfs`, and create it if
    /// necessary.
    pub fn open_vfs(vfs: MemVfs) -> Result<Self> {
        Self::open_in(vfs, SystemClock)
    }

    /// Open the store in `vfs` with the clock `clock` and the default
    /// options, and create it if necessary.
    pub fn open_in<V: Vfs>(vfs: V, clock: impl Clock + 'static) -> Result<Self> {
        Self::open_full(vfs, clock, Options::default())
    }

    /// Open the store in the simulated filesystem `vfs` with no page
    /// cache, and create it if necessary. Each page that a read needs then
    /// comes from the file, so a test can count the bytes that a read
    /// costs. Only the feature `testing` builds it.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn open_vfs_uncached(vfs: MemVfs) -> Result<Self> {
        let options = Options {
            cache_size: Some(0),
            ..Options::default()
        };
        Self::open_full(vfs, SystemClock, options)
    }

    /// Open the store in the simulated filesystem `vfs`, with its blob
    /// directory `name` in the simulated filesystem `parent`.
    #[cfg(test)]
    pub(crate) fn open_relocated(vfs: MemVfs, parent: MemVfs, name: &str) -> Result<Self> {
        let parent: Box<dyn Dir> = Box::new(parent);
        let relocated = Some((parent, name.to_owned()));
        Self::open_parts(vfs, SystemClock, Options::default(), relocated)
    }

    /// Open the store in `vfs` with the clock `clock` and `options`, and
    /// create it if necessary. The store reads the time only from `clock`:
    /// the tids, and the durations of `lock-warn` and `transaction-warn`.
    ///
    /// A new store is written under a temporary name and renamed into place
    /// after it is durable, so a crash during the creation leaves either
    /// no store or a complete empty one.
    pub fn open_full<V: Vfs>(
        vfs: V,
        clock: impl Clock + 'static,
        options: Options,
    ) -> Result<Self> {
        Self::open_parts(vfs, clock, options, None)
    }

    /// Open the store in `vfs` as `open_full` does. `relocated` is the
    /// directory that holds the blob directory, and the name of the blob
    /// directory there. `None` keeps the blob files in `blobs` in `vfs`.
    pub(crate) fn open_parts<V: Vfs>(
        vfs: V,
        clock: impl Clock + 'static,
        options: Options,
        relocated: Relocation,
    ) -> Result<Self> {
        Self::open_overlay(vfs, clock, options, relocated, None, None)
    }

    /// Write the database of an empty store under a temporary name with
    /// `initialise`, then rename it into its place, over the database that
    /// is there. The caller syncs the directory.
    ///
    /// `initialise` gets the row `encryption`. A store, or an overlay, made
    /// with a key is encrypted from its creation: the row comes in the write
    /// of the row `format`, with a data key of its own.
    fn place_database<V: Vfs>(
        vfs: &V,
        key: Option<&WrappingKey>,
        initialise: impl FnOnce(redb::Database, Option<&[u8; ROW_LEN]>) -> Result<()>,
    ) -> Result<()> {
        if vfs.exists(NEW_DATABASE)? {
            vfs.remove(NEW_DATABASE)?;
        }
        let row = match key {
            Some(key) => Some(crypt::wrap(key, &crypt::DataKey::new()?)?),
            None => None,
        };
        let db = redb::Builder::new()
            .create_with_backend(vfs.open(NEW_DATABASE)?)
            .map_err(|e| ZoeError::Backend(Box::new(e)))?;
        initialise(db, row.as_ref())?;
        vfs.rename(NEW_DATABASE, DATABASE)?;
        Ok(())
    }

    /// Replace the standby in the directory `dir` by an empty one, and open
    /// it with `options`, as `renew_standby_in` does.
    pub fn renew_standby(dir: impl AsRef<Path>, options: Options) -> Result<Self> {
        let vfs = OsVfs::new(dir.as_ref())?;
        let parent = |parent: PathBuf| Ok(Box::new(OsVfs::unlocked(&parent)?) as Box<dyn Dir>);
        let relocated = || relocation(&options, parent);
        Self::renew_parts(vfs, || SystemClock, &options, relocated)
    }

    /// Replace the standby in `vfs` by an empty one, and open it (ADR 0075,
    /// sections 2 and 5). The leader said that its stream does not go on
    /// from the last tid of the standby, so a new copy starts.
    ///
    /// The new store keeps the identity and the terms, and its row
    /// `standby` says that it is not whole. One rename replaces the store,
    /// so a crash leaves the store of before or an empty standby. The blob
    /// files go after the rename. When a crash stops their removal, the next
    /// open of the store that is not whole removes the rest.
    ///
    /// A store without the row `standby` fails with `Protocol` and stays as
    /// it is. The directory must hold a store that no process has open.
    pub fn renew_standby_in<V: Vfs>(
        vfs: V,
        clock: impl Clock + Clone + 'static,
        options: Options,
    ) -> Result<Self> {
        Self::renew_parts(vfs, || clock.clone(), &options, || Ok(None))
    }

    fn renew_parts<V: Vfs, C: Clock + 'static>(
        vfs: V,
        clock: impl Fn() -> C,
        options: &Options,
        relocated: impl Fn() -> Result<Relocation>,
    ) -> Result<Self> {
        // The clones hold the lock of the directory between the two opens.
        let vfs = Arc::new(vfs);
        let old = Self::open_parts(Arc::clone(&vfs), clock(), options.clone(), relocated()?)?;
        if old.standby().is_none() {
            return Err(ZoeError::Protocol("only a standby starts a new copy"));
        }
        let rows = PairRows {
            identity: old.identity(),
            terms: old.terms(),
            standby: Some(Standby::Copying),
            solo: None,
        };
        // An empty store reads each entry of the log as one that the tables
        // do not hold. So the log goes first, after its fold.
        old.fold()?;
        drop(old);
        crate::wal::remove_segments(&*vfs)?;
        let key = options.encryption_key.as_ref();
        Self::place_database(&*vfs, key, |db, row| {
            RedbBackend::initialise(&db, row)?;
            let backend = RedbBackend::open(db, key.map_or(Given::Nothing, Given::Key))?;
            let mut write = backend.begin_write()?;
            for (row, value) in rows.changes_from(&backend.pair_rows()?) {
                write.put_pair_row(row, value.as_deref())?;
            }
            write.commit()
        })?;
        Self::open_parts(vfs, clock(), options.clone(), relocated()?)
    }

    /// Open the store in `vfs` as `open_parts` does, also when it is a fork
    /// (ADR 0063, section 2).
    ///
    /// `new` writes a new overlay in place of a new store. `given` is the
    /// open base of the fork. Without it, the open of a fork opens its base
    /// from its folder: read-only, with a shared lock. The open checks the
    /// base before it opens the log of the overlay, so a refused fork gets
    /// no write. A store that is not a fork, with `given`, fails with
    /// `Fork`.
    fn open_overlay<V: Vfs>(
        vfs: V,
        clock: impl Clock + 'static,
        options: Options,
        relocated: Relocation,
        new: Option<NewOverlay>,
        given: Option<Shared>,
    ) -> Result<Self> {
        crate::wal::check_settings(&options.write_log)?;
        if !vfs.exists(DATABASE)? {
            let key = options.encryption_key.as_ref();
            Self::place_database(&vfs, key, |db, row| match &new {
                Some(new) => RedbBackend::initialise_fork(
                    &db,
                    new.info.tid,
                    new.next_oid,
                    new.count,
                    &new.info,
                    row,
                ),
                None => RedbBackend::initialise(&db, row),
            })?;
        }
        // An earlier open can stop after the rename and before its sync.
        // This sync makes that rename durable. It also covers a new store.
        vfs.sync_dir()?;

        let folder = vfs.path("");
        let key = options
            .encryption_key
            .as_ref()
            .map_or(Given::Nothing, Given::Key);
        // redb writes its own state into the file of a database that it
        // opens for writes. So the revert first checks the store on a
        // read-only database, and a refusal there writes no byte: a header
        // that does not read, for example. A database that a writer left
        // open does not open read-only: the open for writes repairs it,
        // then checks the store.
        if options.pack_revert
            && let Ok(db) = redb::Builder::new().open_read_only_with_backend(vfs.open(DATABASE)?)
        {
            RedbBackend::open_read_only(db, Purpose::Revert, key)
                .map_err(|e| in_folder(&folder, e))?;
        }
        let mut builder = redb::Builder::new();
        if let Some(bytes) = options.cache_size {
            builder.set_cache_size(bytes);
        }
        let file = vfs.open(DATABASE)?;
        let file_len = redb::StorageBackend::len(&file)?;
        let db = builder
            .create_with_backend(file)
            .map_err(|e| ZoeError::Backend(Box::new(e)))?;
        // The open checks the format of the database and the key before it
        // creates anything for the log. The length of the file stands in
        // for the bytes of the tables until their walk ends. A writer open
        // never opens an encrypted store without its key.
        let opened = match options.pack_revert {
            true => RedbBackend::open_for(db, Purpose::Revert, key),
            false => RedbBackend::open(db, key),
        };
        let backend = opened
            .map_err(|e| in_folder(&folder, e))?
            .with_compression(options.compression)
            .with_file_len(file_len);
        // The refusal comes before the open creates anything for the log.
        let pair = backend.pair_rows()?;
        if !options.open_standby && pair.standby.is_some() {
            return Err(ZoeError::Standby);
        }
        let awaits = options.await_standby && pair.standby.is_none() && pair.solo.is_none();
        if awaits && backend.fork_rows().is_some() {
            return Err(ZoeError::Unsupported("a fork has no standby"));
        }
        let link = match (backend.fork_rows().cloned(), given) {
            (None, None) => None,
            (None, Some(_)) => {
                return Err(ZoeError::Fork(format!(
                    "{} holds a store that is not a fork",
                    folder.display()
                )));
            }
            (Some(info), Some(Shared { base, cap })) => {
                if let Some(cap) = &cap {
                    cap.advance(info.tid);
                }
                crate::fork::check_base(&**base, &info, &info.base)
                    .map_err(|e| in_fork(&folder, e))?;
                if base.frames().is_sealed() != backend.frames().is_sealed() {
                    return Err(ZoeError::Fork(format!(
                        "the fork {}: the fork and its base are not both encrypted",
                        folder.display()
                    )));
                }
                Some(ForkLink {
                    info,
                    base,
                    _cap: cap,
                })
            }
            (Some(info), None) => Some(Self::link(&folder, info, key)?),
        };
        let clock: Arc<dyn Clock> = Arc::new(clock);
        let dir: Arc<dyn Dir> = Arc::new(vfs);
        let blob_dir = self::blob_dir(&dir, relocated);
        if pair.standby == Some(Standby::Copying) {
            crate::cut::drop_unfolded(&backend, &pair, &*dir, &blob_dir)?;
        }
        let logged = Logged::open(
            backend,
            Arc::clone(&dir),
            Arc::clone(&clock),
            options.write_log.clone(),
            awaits,
        )?;
        let next_oid = logged.next_oid();
        let backend: Box<dyn Backend> = match &link {
            Some(link) => Box::new(ForkBackend::new(
                Box::new(logged),
                Arc::clone(&link.base),
                link.info.tid,
            )),
            None => Box::new(logged),
        };
        let store = Self::assemble(
            backend, next_oid, dir, clock, options, false, blob_dir, link,
        )?;
        // A new copy that stopped leaves blob files of the store that it
        // replaced.
        if pair.standby == Some(Standby::Copying)
            && let Err(error) = store.blobs().remove_unknown(&**store.backend)
        {
            tracing::warn!(%error, "some blob files of a replaced standby stay");
        }
        Ok(store)
    }

    /// Open the base of the fork in the folder `folder` whose rows are
    /// `info`, from the folder of the base, with the key `key`, and check it
    /// (ADR 0063, section 2). A refusal names the fork.
    fn link(folder: &Path, info: ForkInfo, key: Given<'_>) -> Result<ForkLink> {
        let open = || {
            let path = crate::fork::base_path(folder, &info)?;
            let (base, _) = Self::open_base(&path, info.base_blob_dir.clone(), key)?;
            crate::fork::check_base(&**base, &info, &path)?;
            Ok(base)
        };
        let base = open().map_err(|e| in_fork(folder, e))?;
        Ok(ForkLink {
            info,
            base,
            _cap: None,
        })
    }

    /// Open the store in the folder `dir` as the base of a fork, with its
    /// blob directory `blob_dir`, and return it with its next oid.
    ///
    /// The base opens for reads only, under a shared lock, so other forks
    /// read it at the same time and no writer opens it. It opens from its
    /// tables alone: a base that a writer left open, or whose log holds a
    /// commit that the tables do not hold, fails with `Fork`, as a missing
    /// base does. A base that is a fork opens its own base. A format that
    /// this build does not open fails with the error of the base, with its
    /// path. The key `key` opens the base: one key opens every level of a
    /// fork, and a level whose row does not open under it fails with
    /// `WrongKey`, which names its folder (ADR 0065, section 5). The open
    /// writes nothing in the base.
    fn open_base(
        dir: &Path,
        blob_dir: Option<PathBuf>,
        key: Given<'_>,
    ) -> Result<(Arc<Opened>, Oid)> {
        let options = Options {
            blob_dir,
            encryption_key: match key {
                Given::Key(key) => Some(key.clone()),
                _ => None,
            },
            without_key: matches!(key, Given::Locked),
            ..Options::default()
        };
        let relocated = relocation(&options, |parent| {
            Ok(Box::new(blob::ReadOnlyDir::new(parent)))
        })?;
        let vfs = match OsVfs::existing_shared(dir, DATABASE) {
            Ok(vfs) => vfs,
            Err(ZoeError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
                let text = format!("the base {} is missing", dir.display());
                return Err(ZoeError::Fork(text));
            }
            Err(e) => return Err(e),
        };
        let unclean = || {
            ZoeError::Fork(format!(
                "the base {} was not closed cleanly: open it once with a writer",
                dir.display()
            ))
        };
        let path = vfs.path(DATABASE);
        let db = match read_only_database(&path, None) {
            Ok(db) => db,
            Err(redb::DatabaseError::RepairAborted) => return Err(unclean()),
            Err(e) => return Err(ZoeError::Backend(Box::new(e))),
        };
        let backend = RedbBackend::open_read_only(db, Purpose::Use, key).map_err(|e| match e {
            ZoeError::Format(text) => {
                ZoeError::Format(format!("the base {}: {text}", dir.display()))
            }
            e => in_folder(dir, e),
        })?;
        if crate::wal::read_only_check(dir, crate::backend::Backend::last_tid(&backend))? {
            return Err(unclean());
        }
        let next_oid = backend.next_oid()?;
        let backend = backend.with_file_len(std::fs::metadata(&path)?.len());
        let link = match backend.fork_rows().cloned() {
            Some(info) => Some(Self::link(dir, info, key)?),
            None => None,
        };
        let backend: Box<dyn Backend> = match &link {
            Some(link) => Box::new(ForkBackend::new(
                Box::new(backend),
                Arc::clone(&link.base),
                link.info.tid,
            )),
            None => Box::new(backend),
        };
        let dir: Arc<dyn Dir> = Arc::new(vfs);
        let blob_dir = self::blob_dir(&dir, relocated);
        let store = Self::assemble(
            backend,
            next_oid,
            dir,
            Arc::new(SystemClock),
            options,
            true,
            blob_dir,
            link,
        )?;
        Ok((Arc::clone(&store.backend), next_oid))
    }

    /// Make a fork of the store in the folder `base`, in the new folder
    /// `fork`, and return its fork tid (ADR 0063, section 2). This is `zoe
    /// fork`.
    ///
    /// The fork tid F is the newest tid of the base at or before `at`, or
    /// its last tid without `at`. A base that holds transactions and none
    /// at or before `at` fails with `Fork`, and so does a base packed
    /// after F, and a base that is a standby and not whole (ADR 0075).
    /// `base_blob_dir` is the blob directory of the base when it
    /// is not `blobs` in the folder of the base.
    ///
    /// A `fork` in a directory of the base fails with `Fork`, before the
    /// call creates a folder: the folder and the blob directory of the base,
    /// and those of each base below it. A writer open of a store removes
    /// the files of its `staging/`, and can refuse a blob directory that holds
    /// other files. The check resolves symbolic links.
    ///
    /// The call opens the base as the open of a fork does: read-only,
    /// under a shared lock. It writes only the new folder, which must be
    /// missing or empty, and no byte of the base. Its time grows with the
    /// commits of the base after F, not with the base: it reads the
    /// transaction row at F, the rows of `meta` and the transaction index
    /// after F. The new overlay gets a random branch id, F as its last tid,
    /// and the next oid and the object count of the base at F.
    pub fn create_fork(
        base: impl AsRef<Path>,
        fork: impl AsRef<Path>,
        at: Option<Tid>,
        base_blob_dir: Option<&Path>,
    ) -> Result<Tid> {
        Self::create_fork_with(base, fork, at, base_blob_dir, None)
    }

    /// Make a fork of the store in the folder `base` as `create_fork` does,
    /// with the wrapping key `key` of an encrypted base (ADR 0065, section
    /// 5). The key opens every level of the base, and wraps the data key
    /// of the new overlay, which is encrypted as its base is.
    pub fn create_fork_with(
        base: impl AsRef<Path>,
        fork: impl AsRef<Path>,
        at: Option<Tid>,
        base_blob_dir: Option<&Path>,
        key: Option<&WrappingKey>,
    ) -> Result<Tid> {
        let (base, fork) = (base.as_ref(), fork.as_ref());
        match std::fs::read_dir(fork) {
            Ok(mut entries) => {
                if entries.next().is_some() {
                    let text = format!("{} exists and is not empty", fork.display());
                    return Err(io::Error::new(io::ErrorKind::AlreadyExists, text).into());
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let base = std::path::absolute(base)?;
        let base_blob_dir = base_blob_dir.map(std::path::absolute).transpose()?;
        let given = key.map_or(Given::Nothing, Given::Key);
        let (opened, next_oid) = Self::open_base(&base, base_blob_dir.clone(), given)?;
        let directories = opened.directories(Some(base.clone()), base_blob_dir.clone());
        outside_bases(fork, &directories)?;
        if opened.pair_rows()?.standby == Some(Standby::Copying) {
            return Err(ZoeError::Fork(format!(
                "the base {} is a standby that is not whole: it does not hold each write of its \
                 leader yet",
                base.display()
            )));
        }
        let last = opened.last_tid();
        let (tid, proof) = crate::fork::fork_point(&**opened, at.unwrap_or(last))?;
        // A pack after the fork tid can have removed the transactions at or
        // before it, so the watermark comes first.
        let watermark = opened.pack_watermark()?;
        if watermark > tid {
            return Err(ZoeError::Fork(format!(
                "the base {} was packed at {}, after the fork tid {}",
                base.display(),
                watermark.hex(),
                tid.hex()
            )));
        }
        if let Some(at) = at
            && tid == Tid::ZERO
            && last != Tid::ZERO
        {
            return Err(ZoeError::Fork(format!(
                "the base {} holds no transaction at or before {}",
                base.display(),
                at.hex()
            )));
        }
        let count = opened.object_count().unwrap_or_default();
        let count = crate::fork::count_at(&**opened, tid, last, count)?;
        let new = NewOverlay {
            info: ForkInfo {
                base,
                tid,
                base_txn: proof,
                branch: crate::fork::new_branch(&opened.branches()),
                base_blob_dir,
            },
            next_oid,
            count,
        };
        let given = Shared {
            base: opened,
            cap: None,
        };
        let options = Options {
            encryption_key: key.cloned(),
            ..Options::default()
        };
        let store = Self::open_overlay(
            OsVfs::new(fork)?,
            SystemClock,
            options,
            None,
            Some(new),
            Some(given),
        )?;
        drop(store);
        Ok(tid)
    }

    /// Make a fork of this open store at its last tid, in the folder
    /// `path`, and return the open fork (ADR 0063, section 2). This is
    /// `zoe.Storage.fork`.
    ///
    /// The fork shares this open store as its base: it takes no lock of
    /// it, and it reads it as of the fork tid while the store commits.
    /// Each pack of the store stops at the fork tid while the fork is open.
    /// The rows name the folder of the store, so the folder of the fork
    /// opens later from its folder, when the store is closed. A folder that
    /// holds a fork of this store opens again: the open checks its rows
    /// against the store. A new fork in one of the `directories` of this
    /// store fails with `Fork`, as in `create_fork`, and the call creates
    /// nothing. `options` are the options of the fork; its
    /// `blob_dir` is the blob directory of the overlay. With `durable`
    /// false, the fork syncs no file and no directory: a crash can leave it
    /// in any state, so only a fork that a test throws away takes it.
    pub fn fork_to(&self, path: impl AsRef<Path>, options: Options, durable: bool) -> Result<Self> {
        let path = path.as_ref();
        if !Self::exists(path) {
            outside_bases(path, &self.directories())?;
        }
        let relocated = relocation(&options, |parent| Ok(Box::new(OsVfs::unlocked(&parent)?)))?;
        let vfs = if durable {
            OsVfs::new(path)?
        } else {
            OsVfs::unsynced(path)?
        };
        self.fork_parts(vfs, SystemClock, options, relocated)
    }

    /// Make a fork of this open store at its last tid in `vfs`, with the
    /// clock `clock` and `options`, as `fork_to` does. `vfs` is empty, or
    /// holds a fork of this store, which opens again.
    pub fn fork_in<V: Vfs>(
        &self,
        vfs: V,
        clock: impl Clock + 'static,
        options: Options,
    ) -> Result<Self> {
        self.fork_parts(vfs, clock, options, None)
    }

    /// Make a fork of this open store at its last tid in `vfs`, as
    /// `fork_in` does, with the blob directory `relocated`.
    ///
    /// The cap of the packs comes first, at 0, so no pack that starts now
    /// passes the fork tid. The fork tid, the object count and the next oid
    /// come under the commit sequencer, so they agree. The open of the
    /// overlay moves the cap to the fork tid of its rows.
    ///
    /// The overlay of an encrypted store is encrypted: the wrapping key that
    /// opened this store wraps its data key and opens it, whatever key
    /// `options` give (ADR 0065, section 5).
    fn fork_parts<V: Vfs>(
        &self,
        vfs: V,
        clock: impl Clock + 'static,
        options: Options,
        relocated: Relocation,
    ) -> Result<Self> {
        let options = Options {
            encryption_key: self.wrapping.clone(),
            without_key: false,
            ..options
        };
        let cap = self.pack_cap(Tid::ZERO);
        let (tid, proof, count, next_oid) = {
            let sequencer = self.lock_sequencer();
            let last = (*sequencer).ok_or(ZoeError::Halted)?;
            let (tid, proof) = crate::fork::fork_point(&**self.backend, last)?;
            let count = self.backend.object_count().unwrap_or_default();
            let count = crate::fork::count_at(&**self.backend, tid, last, count)?;
            let next_oid = Oid(self.next_oid.load(Ordering::Relaxed));
            (tid, proof, count, next_oid)
        };
        let base = self.folder.clone().unwrap_or_default();
        let new = NewOverlay {
            info: ForkInfo {
                base,
                tid,
                base_txn: proof,
                branch: crate::fork::new_branch(&self.backend.branches()),
                base_blob_dir: self.blob_dir.clone(),
            },
            next_oid,
            count,
        };
        let given = Shared {
            base: Arc::clone(&self.backend),
            cap: Some(cap),
        };
        Self::open_overlay(vfs, clock, options, relocated, Some(new), Some(given))
    }

    /// Return the fork rows of the store, or `None` for a store that is not
    /// a fork.
    pub fn fork_info(&self) -> Option<&ForkInfo> {
        self.backend.fork.as_ref().map(|link| &link.info)
    }

    /// Move the store in the directory `dir` to the format of this build:
    /// the work of `zoe migrate` (ADR 0060, section 2; ADR 0067, section
    /// 2; ADR 0075, section "What format 7 declares"). The call takes the
    /// lock of the store, so a store that another process holds fails with
    /// `Locked`, and a directory without a store fails and gets nothing.
    ///
    /// The call reads the row `format` first, from a read-only database. A
    /// store of this format gives `Migrated::Current`, whatever it holds:
    /// the call reads no other row and writes nothing. A store that a crash
    /// left open is repaired first, as by a writer open.
    ///
    /// The store gets a new identity in the write of the row `format`. A
    /// store that holds an identity already keeps it. The next writer open
    /// writes the identity into the blob directory.
    ///
    /// A store of format 6 or of format 5, encrypted or not, has the log of
    /// this format: the call folds nothing, reads no frame and needs no key.
    /// It checks that a store of format 5 holds no table `vectors`, then
    /// writes the two rows in one backend write with a sync. The next writer
    /// open replays the log.
    ///
    /// A store of format 4 or of format 3 opens with the rules of its
    /// format. The call folds its write-ahead log, then writes the two rows,
    /// and for format 3 creates the tables of the text deltas, in one
    /// backend write with a sync.
    ///
    /// A crash before the write of the row leaves the store in its format,
    /// and a crash after it a store of this format. Any other format, a
    /// store of format 5 that holds the table `vectors`, and a store of
    /// format 4 or 3 that holds a declaration of format 5 or of format 6,
    /// fail with `Format` and get no write.
    ///
    /// A fork moves after its base. Before any write to a fork of format 6
    /// or of format 5, the call reads the format of the base with the
    /// read-only database of redb, and fails with `Fork` that names the base
    /// when the base has another format than this build. After the move, or
    /// for a fork of this format, it reads the format of the base again and
    /// fails the same way. The call never writes the base (ADR 0063, section
    /// 10).
    pub fn migrate(dir: impl AsRef<Path>) -> Result<Migrated> {
        let dir = dir.as_ref();
        if !Self::exists(dir) {
            let text = format!("no store in {}", dir.display());
            return Err(ZoeError::Io(io::Error::new(io::ErrorKind::NotFound, text)));
        }
        let migrated = Self::migrate_at(OsVfs::new(dir)?, SystemClock, Some(dir))?;
        crate::fork::check_base_format(dir)?;
        Ok(migrated)
    }

    /// Move the store in `vfs` to the format of this build, as `migrate`
    /// does, with the clock `clock`. The call moves no fork of format 6 or
    /// of format 5: it cannot read the base of a fork outside a folder.
    pub fn migrate_in<V: Vfs>(vfs: V, clock: impl Clock + 'static) -> Result<Migrated> {
        Self::migrate_at(vfs, clock, None)
    }

    /// Move the store in `vfs`, in the folder `dir` when it has one, to the
    /// format of this build, as `migrate` does.
    fn migrate_at<V: Vfs>(
        vfs: V,
        clock: impl Clock + 'static,
        dir: Option<&Path>,
    ) -> Result<Migrated> {
        if !vfs.exists(DATABASE)? {
            let text = "no store in the directory";
            return Err(ZoeError::Io(io::Error::new(io::ErrorKind::NotFound, text)));
        }
        // A read-only database reads the name and writes nothing. It fails
        // on a store that a crash left open: the open for writes below
        // repairs such a store, then reads the name again.
        if let Ok(db) = redb::Builder::new().open_read_only_with_backend(vfs.open(DATABASE)?) {
            let name = RedbBackend::read_format(&db)?;
            if name == crate::format::FORMAT_NAME {
                return Ok(Migrated::Current);
            }
            // A fork moves after its base. The check comes before the open
            // for writes, so a refused fork gets no write.
            if UNFOLDED.contains(&&name[..])
                && let Some(rows) = RedbBackend::read_fork_rows(&db)?
            {
                crate::fork::check_base_to_move(dir, &rows)?;
            }
        }
        let db = redb::Builder::new()
            .create_with_backend(vfs.open(DATABASE)?)
            .map_err(|e| ZoeError::Backend(Box::new(e)))?;
        let name = RedbBackend::read_format(&db)?;
        if name == crate::format::FORMAT_NAME {
            return Ok(Migrated::Current);
        }
        if UNFOLDED.contains(&&name[..]) {
            if let Some(rows) = RedbBackend::read_fork_rows(&db)? {
                crate::fork::check_base_to_move(dir, &rows)?;
            }
            RedbBackend::migrate_unfolded(&db)?;
            return Ok(Migrated::Moved);
        }
        let backend = RedbBackend::open_migrating(db)?;
        let clock: Arc<dyn Clock> = Arc::new(clock);
        let dir: Arc<dyn Dir> = Arc::new(vfs);
        let logged = Logged::open(backend, dir, clock, WriteLog::default(), false)?;
        logged.fold(logged.last_tid())?;
        logged.close(true);
        if logged.fold_failed() || logged.backlog_bytes() != 0 {
            return Err(ZoeError::Halted);
        }
        // The backlog is empty, so this write goes to the tables alone.
        let mut write = logged.begin_write()?;
        write.migrate_format()?;
        write.commit()?;
        drop(logged);
        Ok(Migrated::Moved)
    }

    /// Open the existing store in the directory `dir` for reads only.
    ///
    /// The call takes the lock of the store, so a writer that opens the
    /// store later gets `Locked`. It opens the database file read-only and
    /// changes no byte in `dir`. It creates the lock file only when the
    /// store has none. A directory without a store fails, and the call
    /// creates nothing in it. Every write call of the store fails with
    /// `ReadOnly`.
    ///
    /// redb opens a database read-only only from a path. So this call
    /// reaches the files directly, not through a `Vfs`. A store that a
    /// crash left open fails with `NotClosedCleanly`: a writer open
    /// rebuilds the free-space map of its database. This open is strict:
    /// it never repairs, so it tells if a store was closed cleanly. A tool
    /// that reads a store uses `open_read_only_repairing`.
    pub fn open_read_only(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_read_only_with(dir, Options::default())
    }

    /// Open the existing store in the directory `dir` for reads only, with
    /// `options`, as `open_read_only` does. `options.cache_size` bounds the
    /// page cache of the read-only database too.
    ///
    /// With `options.blob_dir`, the store reads its blob files in that
    /// directory. The call changes no byte and creates nothing in the blob
    /// directory or in the directory that holds it, and neither need exist.
    /// The path must end in a name that is UTF-8, and an existing entry
    /// there must be a directory. As `open_read_only`, the call does not
    /// check that the blob directory is the one of the store:
    /// `check_blob_dir` does.
    pub fn open_read_only_with(dir: impl AsRef<Path>, options: Options) -> Result<Self> {
        Self::open_reader(dir.as_ref(), options, Reader::Strict)
    }

    /// Open the existing store in the directory `dir` for reads only, with
    /// `options`, as `open_read_only_with` does, and read no byte of its
    /// write-ahead log (ADR 0056, section 14). The store gives the commits
    /// of its tables alone. A store that a writer left open fails with
    /// `NotClosedCleanly`.
    ///
    /// `zoe verify` and `zoe scrub` call it: when the log is damaged, they
    /// report the damage and check the tables with this open.
    pub fn open_read_only_tables(dir: impl AsRef<Path>, options: Options) -> Result<Self> {
        Self::open_reader(dir.as_ref(), options, Reader::Tables)
    }

    /// Open the existing store in the directory `dir` for reads only, with
    /// `options`, as `open_read_only_with` does. Repair the store first
    /// when a writer left it open.
    ///
    /// The call takes the lock of the store before it reads the database,
    /// and the store holds the lock until it closes. So no other open comes
    /// between the repair and the read-only open. On a store that was
    /// closed cleanly, the call is `open_read_only_with`: it changes no
    /// byte. On a store that a writer left open, the read-only open of redb
    /// fails. Then the call opens `zoe.redb` for writes, and redb repairs
    /// the file. The call closes that database, which writes the allocator
    /// state and clears the recovery flag. Then it opens the store
    /// read-only. `repaired` tells that the open repaired the store. The
    /// core logs nothing for it: the caller tells the operator.
    ///
    /// The repair writes only `zoe.redb`, and keeps every commit that was
    /// durable. It runs no recovery of the store: it removes no
    /// `zoe.redb.new` and no file in `blobs/tmp/` or `staging/`, replays
    /// no intent file, and writes nothing in the blob directory. The next
    /// writer open does these. The repair reads every page of the database
    /// file, with `options.cache_size` as its page cache.
    ///
    /// A failure of the open for writes or of the repair fails with
    /// `RepairFailed`. A read-only file system, or a database file without
    /// write permission, fails the open for writes before redb writes a
    /// byte. Another holder of the lock fails the call with `Locked`
    /// before any write.
    pub fn open_read_only_repairing(dir: impl AsRef<Path>, options: Options) -> Result<Self> {
        Self::open_reader(dir.as_ref(), options, Reader::Repairing)
    }

    /// Open the existing store in `dir` for reads only, with `options`, as
    /// `reader` tells.
    ///
    /// The strict open refuses a store whose database a writer left open,
    /// or whose log holds a commit after the folded tid, with
    /// `NotClosedCleanly`, and a damaged log with `CorruptTxn`. The open of
    /// the tools repairs the database and folds the log into it first, as
    /// `open_read_only_repairing` tells. The open of the tables reads no
    /// log.
    fn open_reader(dir: &Path, options: Options, reader: Reader) -> Result<Self> {
        let relocated = relocation(&options, |parent| {
            Ok(Box::new(blob::ReadOnlyDir::new(parent)))
        })?;
        let vfs = OsVfs::existing(dir, DATABASE)?;
        let path = vfs.path(DATABASE);
        let repair = reader == Reader::Repairing;
        let mut repaired = false;
        let db = match read_only_database(&path, options.cache_size) {
            Ok(db) => db,
            Err(redb::DatabaseError::RepairAborted) if repair => {
                repair_store(dir, &path, &options)?;
                repaired = true;
                read_only_database(&path, options.cache_size).map_err(repair_failed)?
            }
            Err(redb::DatabaseError::RepairAborted) => return Err(ZoeError::NotClosedCleanly),
            Err(e) => return Err(ZoeError::Backend(Box::new(e))),
        };
        let key = Given::of(&options);
        let purpose = reading(&options);
        let mut backend =
            RedbBackend::open_read_only(db, purpose, key).map_err(|e| in_folder(dir, e))?;
        if reader != Reader::Tables
            && crate::wal::read_only_check(dir, crate::backend::Backend::last_tid(&backend))?
        {
            // A halted writer closed its database cleanly and left commits
            // in its log.
            if !repair {
                return Err(ZoeError::NotClosedCleanly);
            }
            drop(backend);
            repair_store(dir, &path, &options)?;
            repaired = true;
            let db = read_only_database(&path, options.cache_size).map_err(repair_failed)?;
            backend = RedbBackend::open_read_only(db, purpose, key)?;
        }
        let next_oid = backend.next_oid()?;
        let backend = backend.with_file_len(std::fs::metadata(&path)?.len());
        let link = match backend.fork_rows().cloned() {
            Some(info) => Some(Self::link(dir, info, key)?),
            None => None,
        };
        let backend: Box<dyn Backend> = match &link {
            Some(link) => Box::new(ForkBackend::new(
                Box::new(backend),
                Arc::clone(&link.base),
                link.info.tid,
            )),
            None => Box::new(backend),
        };
        let dir: Arc<dyn Dir> = Arc::new(vfs);
        let blob_dir = self::blob_dir(&dir, relocated);
        let mut store = Self::assemble(
            backend,
            next_oid,
            dir,
            Arc::new(SystemClock),
            options,
            true,
            blob_dir,
            link,
        )?;
        store.repaired = repaired;
        Ok(store)
    }

    /// Tell if the open of this store repaired it:
    /// `open_read_only_repairing` found a store that a writer left open,
    /// and repaired its database file. Every other open gives false.
    pub fn repaired(&self) -> bool {
        self.repaired
    }

    /// Return the message of the repair of the store in `dir`, for the
    /// line that a tool writes when `repaired` is true:
    /// `<dir>: the store was not closed cleanly: repaired the store`.
    pub fn repair_message(dir: impl AsRef<Path>) -> String {
        format!(
            "{}: the store was not closed cleanly: repaired the store",
            dir.as_ref().display()
        )
    }

    /// Make a store from an open backend and the directory that holds its
    /// lock. The staging area uses the directory, and so does the blob store
    /// when `blob_dir` is that directory (`blob_dir`). The store directory is
    /// held once. `fork` is the base of a fork, whose backend reads it.
    #[allow(clippy::too_many_arguments)]
    fn assemble(
        backend: Box<dyn Backend>,
        next_oid: Oid,
        dir: Arc<dyn Dir>,
        clock: Arc<dyn Clock>,
        options: Options,
        read_only: bool,
        blob_dir: Arc<dyn Dir>,
        fork: Option<ForkLink>,
    ) -> Result<Self> {
        let last_tid = backend.last_tid();
        let frames = backend.frames().clone();
        let pair = backend.pair_rows()?;
        let leaves_pair = !pair.terms.is_empty()
            && pair.standby.is_none()
            && pair.solo.is_none()
            && !(options.await_standby || read_only || fork.is_some());
        // A store in memory gives its database file a path without a
        // folder.
        let folder = dir
            .path(DATABASE)
            .parent()
            .filter(|folder| !folder.as_os_str().is_empty())
            .map(|folder| std::path::absolute(folder).unwrap_or_else(|_| folder.to_path_buf()));
        let blob_path = options
            .blob_dir
            .as_deref()
            .and_then(|path| std::path::absolute(path).ok());
        let sealed = frames.is_sealed();
        let opened = Arc::new(Opened {
            backend,
            blobs: BlobStore::new_in(blob_dir, frames, pair.identity),
            staging: StagingArea::new(dir, options.staging_memory, read_only, sealed),
            fork,
        });
        // `Opened` holds the database and the directory here, so an error
        // drops them in order: the database closes before the lock goes.
        opened.blobs.open(&**opened, read_only)?;
        opened.backend.set_before_sync(opened.blobs.before_sync());
        // The staging area of a read-only store removes no leftover and
        // creates no spill file.
        opened.staging.open()?;
        // A store with a quota counts its bytes from the open on.
        if options.quota.is_some() {
            opened.backend.stored_bytes(&clock);
        }
        // The waiter of the pauses of the packs. The open makes it, so a
        // later wake never calls the clock.
        let pauses = clock.waiter();
        Ok(Self {
            backend: opened,
            clock,
            locks: LockManager::default(),
            lock_timeout: options.lock_timeout,
            guardrails: Guardrails::new(&options),
            compression: options.compression,
            sequencer: Mutex::new(Some(last_tid)),
            group: GroupCommit::default(),
            next_oid: AtomicU64::new(next_oid.0),
            read_only,
            pack_gc: options.pack_gc,
            pack_keep: options.pack_keep,
            pack_retention: options.pack_retention,
            pack_step: options.pack_step,
            pack_pause: options.pack_pause,
            repaired: false,
            packing: PackState::new(pauses),
            sequences: Sequences::default(),
            structural_merges: options.structural_merges,
            policy: Mutex::new(PolicyCache::default()),
            write_log: options.write_log,
            text_reservations: crate::text::Reservations::default(),
            text_clears: crate::text::Clears::default(),
            folder,
            blob_dir: blob_path,
            derivations: crate::derivation::Pending::default(),
            wrapping: options.encryption_key,
            outbox: crate::outbox::State::new(options.outbox_max_age),
            notes: Arc::default(),
            pair: Mutex::new(pair),
            leaves_pair: AtomicBool::new(leaves_pair),
        })
    }

    /// Wrap the data key of the encrypted store in the directory `dir`
    /// under the wrapping key `new`: the work of `zoe rekey` (ADR 0065,
    /// section 7). The call takes the lock of the store, so a store that
    /// another process holds fails with `Locked`.
    ///
    /// `current` must open the row `encryption`: another key fails with
    /// `WrongKey`, and a plain store with `NotEncrypted`. The call writes
    /// the row in one backend write with a sync, with the same data key
    /// under a new random nonce. No frame changes, and the call reads no
    /// other folder: on a fork, run it on each level.
    pub fn rekey(dir: impl AsRef<Path>, current: &WrappingKey, new: &WrappingKey) -> Result<()> {
        let dir = dir.as_ref();
        Self::rekey_in(OsVfs::existing(dir, DATABASE)?, current, new).map_err(|e| in_folder(dir, e))
    }

    /// Wrap the data key of the encrypted store in `vfs` under `new`, as
    /// `rekey` does.
    pub fn rekey_in<V: Vfs>(vfs: V, current: &WrappingKey, new: &WrappingKey) -> Result<()> {
        if !vfs.exists(DATABASE)? {
            let text = "no store in the directory";
            return Err(ZoeError::Io(io::Error::new(io::ErrorKind::NotFound, text)));
        }
        // An open for writes repairs a store that a crash left open.
        let db = redb::Builder::new()
            .create_with_backend(vfs.open(DATABASE)?)
            .map_err(|e| ZoeError::Backend(Box::new(e)))?;
        RedbBackend::rekey(&db, current, new)
    }

    /// Fail with `Protocol` when the store is encrypted: another program
    /// writes the file of a blob that a path names in plain bytes, so an
    /// encrypted store takes none (ADR 0065, section 8).
    pub(crate) fn refuse_blob_paths(&self) -> Result<()> {
        if self.backend.frames().is_sealed() {
            return Err(ZoeError::Protocol(NO_PLAIN_BLOB_FILES));
        }
        Ok(())
    }

    /// Tell if the store is encrypted (ADR 0065).
    pub fn is_encrypted(&self) -> bool {
        self.backend.frames().is_sealed()
    }

    /// Return the wrapping key that opened the store, or `None`: a plain
    /// store, and an encrypted store that opened without its key. A sealed
    /// dump wraps its dump key under it (ADR 0065, section 11).
    pub fn wrapping_key(&self) -> Option<&WrappingKey> {
        self.wrapping.as_ref()
    }

    /// Return the merge policy of the store (ADR 0046): the object
    /// `root['zoe.merge_policy']`. The store reads it again when the serial
    /// of the root or of the policy changed since its last read. A commit
    /// without a conflict and without a waiter for its locks never calls
    /// this.
    pub(crate) fn merge_policy(&self) -> Result<Option<Arc<Policy>>> {
        crate::lock(&self.policy).get(&**self.backend, &self.structural_merges)
    }

    /// Return the version of the merge policy of the store, or `None`
    /// without a policy. The record of a conflict and `zoe replay` compare
    /// it (ADR 0068). The read is the read of a vote with a conflict.
    pub fn merge_policy_version(&self) -> Result<Option<u64>> {
        Ok(self.merge_policy()?.map(|policy| policy.version))
    }

    /// Return the quota of the store, `Options::quota`.
    pub fn quota(&self) -> Option<u64> {
        self.guardrails.quota()
    }

    /// Return the bytes that the store holds, as its quota counts them: the
    /// keys and the values of the rows of every key space, the rows that
    /// the commits of the write-ahead log become before the fold writes
    /// them, and the blob files, from the sizes of their blob records. The
    /// number is below the disk use by the overhead of redb: its branch
    /// pages, the free space in its pages and its free pages.
    ///
    /// The store keeps the count of its tables in `meta` and the number in
    /// memory, and each write updates both, so the call reads no row. A
    /// store without a count that is right walks every table once, on a
    /// thread: at the open of a store with a quota, else at the first call.
    /// Then it keeps the count. Until the walk ends, the length of the
    /// database file at the open stands in for the tables.
    pub fn stored_bytes(&self) -> u64 {
        self.backend
            .stored_bytes(&self.clock)
            .map_or(0, |(bytes, _)| bytes)
    }

    /// Return the bytes that the store holds, as `stored_bytes` does, after
    /// the walk of the tables ended. Start the walk when it did not start,
    /// and wait for its end. A walk that failed gives a `Backend` error,
    /// and the log holds its error.
    pub fn count_stored_bytes(&self) -> Result<u64> {
        let pause = self.clock.waiter();
        loop {
            match self.backend.stored_bytes(&self.clock) {
                None => return Ok(0),
                Some((bytes, Walk::Counted)) => return Ok(bytes),
                Some((_, Walk::Failed)) => {
                    let text = "the walk that counts the stored bytes failed";
                    return Err(ZoeError::Backend(text.into()));
                }
                Some(_) => pause.wait(Duration::from_millis(5)),
            }
        }
    }

    /// Fail with `QuotaExceeded` when the store has a quota and holds that
    /// many bytes or more.
    pub(crate) fn check_quota(&self) -> Result<()> {
        let Some(quota) = self.guardrails.quota() else {
            return Ok(());
        };
        let bytes = self.stored_bytes();
        if bytes >= quota {
            return Err(ZoeError::QuotaExceeded { bytes, quota });
        }
        Ok(())
    }

    /// Fail with `ReadOnly` when the store is open for reads only.
    pub(crate) fn writable(&self) -> Result<()> {
        if self.read_only {
            return Err(ZoeError::ReadOnly);
        }
        Ok(())
    }

    /// Return a new oid. An oid that no commit uses can come back after
    /// the store reopens. When no oid below `u64::MAX` is left, fail with
    /// `Protocol`. A read-only store fails with `ReadOnly`.
    pub fn new_oid(&self) -> Result<Oid> {
        self.writable()?;
        self.next_oid
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                (next < u64::MAX).then(|| next + 1)
            })
            .map(Oid)
            .map_err(|_| ZoeError::Protocol("no oid is left"))
    }

    /// Return the sequence `name` of the store.
    ///
    /// `Sequence::next` gives values that are unique and strictly
    /// increasing per store and per name, from 1. Each crash or reopen can
    /// skip up to 100 values, and the skips of reopens in a row add up. An
    /// allocation is not part of a transaction: an abort does not give its
    /// values back.
    pub fn sequence(&self, name: &str) -> Sequence<'_> {
        Sequence::new(self, name)
    }

    /// Begin a transaction that borrows the store, driven by the calling
    /// thread. `Txn::begin` with an `Arc<Store>` gives a transaction that
    /// borrows nothing. A read-only store fails with `ReadOnly`.
    pub fn tpc_begin(
        &self,
        user: &[u8],
        description: &[u8],
        extension: &[u8],
    ) -> Result<Txn<&Self>> {
        self.writable()?;
        Ok(Txn::begin(self, user, description, extension))
    }

    /// Begin a restore transaction that borrows the store: a copy of a
    /// transaction with its own tid. `finish` commits it under `tid` and
    /// allocates no tid.
    ///
    /// `tid` must be after the last tid of the store. Otherwise the call
    /// fails with `Protocol`. `finish` checks this again under the commit
    /// sequencer. A read-only store fails with `ReadOnly`.
    pub fn tpc_begin_restore(
        &self,
        tid: Tid,
        user: &[u8],
        description: &[u8],
        extension: &[u8],
    ) -> Result<Txn<&Self>> {
        self.writable()?;
        Txn::begin_restore(self, tid, user, description, extension)
    }

    /// Begin a restore transaction that borrows the store, as
    /// `tpc_begin_restore` does, whose finish commits without a sync of
    /// the database file. `Txn::begin_restore_deferred` tells what the
    /// finish does. `sync` makes the commit durable.
    pub fn tpc_begin_restore_deferred(
        &self,
        tid: Tid,
        user: &[u8],
        description: &[u8],
        extension: &[u8],
    ) -> Result<Txn<&Self>> {
        self.writable()?;
        Txn::begin_restore_deferred(self, tid, user, description, extension)
    }

    /// Begin a restore transaction that borrows the store, as
    /// `tpc_begin_restore_deferred` does, whose blobs also wait for the
    /// next durable commit. `Txn::begin_restore_deferred_blobs` tells what
    /// the finish does. `sync` makes the commit and its blobs durable.
    pub fn tpc_begin_restore_deferred_blobs(
        &self,
        tid: Tid,
        user: &[u8],
        description: &[u8],
        extension: &[u8],
    ) -> Result<Txn<&Self>> {
        self.writable()?;
        Txn::begin_restore_deferred_blobs(self, tid, user, description, extension)
    }

    /// Make every commit before this call durable.
    ///
    /// The call runs the barrier `Backend::sync` under the commit
    /// sequencer: one backend write transaction of its own, committed with
    /// a sync. It writes no record, no transaction row and
    /// no last tid, so the last tid does not change. Then it removes the
    /// intent files that the deferred commits kept in `blobs/tmp/`.
    ///
    /// A read-only store fails with `ReadOnly`, and a halted store with
    /// `Halted`. Another error leaves the store halted, as a failed
    /// `finish` does.
    pub fn sync(&self) -> Result<()> {
        self.writable()?;
        let mut sequencer = self.lock_sequencer();
        let Some(last) = *sequencer else {
            return Err(ZoeError::Halted);
        };
        // The sequencer stays empty if the commit below fails.
        *sequencer = None;
        // The waiting blobs are durable in their place before their
        // records.
        self.blobs().place_waiting()?;
        self.backend.sync()?;
        *sequencer = Some(last);
        self.blobs().release_kept();
        Ok(())
    }

    /// Raise the pack watermark to `tid`, the tid of the last pack of the
    /// source, for a restore or a conversion that copied the transactions
    /// of that source. The store then refuses each undo that the source
    /// refuses.
    ///
    /// The call never lowers the watermark, and no pack lowers it later: a
    /// pack that runs keeps the higher tid. A revert of a pack at or after
    /// `tid` sets it to `tid` at least: a window of such a pack whose header
    /// holds a lower watermark gets `tid`. A call that raises nothing
    /// writes nothing. The write is one backend write of its own under the
    /// commit sequencer, with a sync, so each commit before the call is
    /// durable too. The caller runs no revert at the same time: the last
    /// batch of a revert sets the watermark that its start read.
    ///
    /// A `tid` after the last tid fails with `Protocol`, because no pack
    /// has such a tid. A read-only store fails with `ReadOnly`, and a
    /// halted store with `Halted`. A failed write leaves the store halted,
    /// as a failed `sync` does.
    pub fn restore_pack_watermark(&self, tid: Tid) -> Result<()> {
        self.writable()?;
        let mut sequencer = self.lock_sequencer();
        let last = (*sequencer).ok_or(ZoeError::Halted)?;
        if tid > last {
            return Err(ZoeError::Protocol("a pack watermark after the last tid"));
        }
        let raises = tid > self.backend.pack_watermark()?;
        let headers = self.headers_raised_to(tid)?;
        if !raises && headers.is_empty() {
            return Ok(());
        }
        self.backend.fold(last)?;
        // The sequencer stays empty if the write below fails.
        *sequencer = None;
        let mut write = self.backend.begin_write()?;
        if raises {
            write.put_pack_watermark(tid)?;
        }
        for (pack, header) in headers {
            write.put_window_header(pack, &header.encode())?;
        }
        write.commit()?;
        *sequencer = Some(last);
        Ok(())
    }

    /// Fold every commit that the log holds into the tables, and wait for
    /// the end of that fold (ADR 0056). The commits after the call can
    /// stay in the log, and so does each commit that waits for the
    /// confirmation of a standby.
    ///
    /// A store with nothing to fold, a read-only store included, returns
    /// at once. A store that halted, or whose fold failed, fails with
    /// `Halted`.
    pub fn fold(&self) -> Result<()> {
        if self.read_only {
            return Ok(());
        }
        let last = {
            let sequencer = self.lock_sequencer();
            (*sequencer).ok_or(ZoeError::Halted)?
        };
        let last = last.max(self.last_committed());
        self.backend.fold(last.min(self.backend.confirmed()))
    }

    /// Return the bytes of the backlog: the commits that the log holds and
    /// the tables do not, as the bound `WriteLog::backlog_bytes` counts
    /// them (ADR 0056). The call reads no file.
    pub fn backlog_bytes(&self) -> u64 {
        self.backend.backlog_bytes()
    }

    /// Return the tids of the log entry that the open cut while its header
    /// passed and its body did not: the previous tid and the last tid of
    /// the entry (ADR 0056, section 12). The commits of that entry are lost:
    /// a crash stopped their finish, or a damage of the disk destroyed
    /// them after their sync. The open cannot tell which. `None` when the
    /// open cut no such entry.
    pub fn cut_at_open(&self) -> Option<(Tid, Tid)> {
        self.backend.cut_at_open()
    }

    /// Return the current pickle of `oid` and its serial.
    pub fn load(&self, oid: Oid) -> Result<(Vec<u8>, Tid)> {
        let before = Tid(self.backend.confirmed().0.saturating_add(1));
        match self.backend.load_before(oid, before)? {
            Some(record) if !record.data.is_empty() => Ok((record.data, record.tid)),
            _ => Err(ZoeError::NotFound { oid }),
        }
    }

    /// Return how the record that `tid` wrote for `oid` is stored: its
    /// codec, its stored length and the length of its pickle.
    pub fn record_info(&self, oid: Oid, tid: Tid) -> Result<RecordEncoding> {
        self.backend
            .record_info(oid, tid)?
            .ok_or(ZoeError::NotFound { oid })
    }

    /// Return the compression of the records that the store writes: the
    /// `compression` option of its open. `Encoded::encode` with it gives
    /// the payload that the finish writes.
    pub fn compression(&self) -> Compression {
        self.compression
    }

    /// Return the tid of the last committed transaction. A transaction that
    /// waits for the confirmation of a standby does not count (ADR 0075,
    /// section 3).
    pub fn last_transaction(&self) -> Tid {
        self.last_committed().min(self.backend.confirmed())
    }

    /// Return the tid of the last transaction that the store holds with a
    /// sync, confirmed or not. The commit path, the stream of a standby and
    /// the leader read it: no reader gets it.
    pub fn last_committed(&self) -> Tid {
        self.backend.last_tid()
    }

    /// Remove the key `(tid, oid)` of the transaction index and keep the
    /// record. A test uses it to damage the store. Fail with `NotFound`
    /// when the key does not exist. Only the feature `testing` builds it.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn remove_index_key_for_test(&self, tid: Tid, oid: Oid) -> Result<()> {
        self.fold()?;
        self.backend.remove_index_key_for_test(tid, oid)
    }

    /// Remove the record of `oid` at `tid` and keep its key in the
    /// transaction index. A test uses it to damage the store. Fail with
    /// `NotFound` when the record does not exist. Only the feature
    /// `testing` builds it.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn remove_record_for_test(&self, oid: Oid, tid: Tid) -> Result<()> {
        self.fold()?;
        self.backend.remove_record_for_test(oid, tid)
    }

    /// Tell if no transaction holds or waits for a lock. The method changes
    /// nothing.
    ///
    /// The lock table of a store that the process just opened is empty, so
    /// it holds no stale entry. For this reason, the readiness of
    /// `zoe serve` reads the method once after the open of each store. A
    /// running transaction holds locks, and these locks are not stale. The
    /// lock table lives in the memory of one process, so the method tells
    /// nothing about other processes.
    pub fn lock_table_is_empty(&self) -> bool {
        self.locks.is_empty()
    }

    /// Return a new, empty blob file. Write the blob into it, then give it
    /// to `Txn::store_blob`. Dropping a file that no transaction took
    /// removes it. A read-only store fails with `ReadOnly`, and creates
    /// nothing. On an encrypted store, the file seals the bytes as they
    /// come, so no plain byte of the blob reaches it.
    pub fn new_blob_file(&self) -> Result<BlobFile> {
        self.writable()?;
        self.blobs().new_file(Arc::downgrade(&self.backend))
    }

    /// Return the path of the blob temporary directory, `blobs/tmp/`.
    ///
    /// A client can write a new blob into a file there and give its path to
    /// `Txn::store_blob_at` or `Txn::restore_blob_at`, which take the file
    /// by rename. The call creates the blob store when it does not exist. A
    /// read-only store fails with `ReadOnly`, and an encrypted store with
    /// `Protocol`, and they create nothing: an encrypted store takes no
    /// file by its path.
    pub fn blob_temp_dir(&self) -> Result<PathBuf> {
        self.writable()?;
        self.refuse_blob_paths()?;
        self.blobs().temp_dir()
    }

    /// Take the file at `path` in the blob temporary directory by rename,
    /// and return the blob, ready for a commit. A read-only store fails with
    /// `ReadOnly`, and an encrypted store with `Protocol`.
    /// `BlobStore::take` tells which files it takes.
    pub(crate) fn take_blob_file(&self, path: &Path) -> Result<PendingBlob> {
        self.writable()?;
        self.refuse_blob_paths()?;
        self.blobs().take(Arc::downgrade(&self.backend), path)
    }

    /// Open the blob that `tid` wrote for `oid`.
    ///
    /// The reader checks the size and the BLAKE3 hash of the blob when it
    /// reaches the end of the file. A mismatch fails that read with
    /// `InvalidData`. A missing file is `CorruptBlob`.
    ///
    /// On an encrypted store, the open reads the sealed file once and
    /// checks its stored bytes: the magic, its length and its trailer. A
    /// file that fails is `CorruptBlob`. Then the reader opens each chunk
    /// before it gives its bytes, and a chunk that does not open fails the
    /// read as a mismatch does.
    pub fn open_blob(&self, oid: Oid, tid: Tid) -> Result<BlobReader> {
        let record = self.blob_record(oid, tid)?;
        self.backend.blob_store(tid).reader(oid, tid, record)
    }

    /// Open the blob that `tid` wrote for `oid` from the byte `offset` of
    /// the blob, as `open_blob` does. An offset at or after the size of the
    /// blob gives no byte. The reader checks the size of the blob at the
    /// end of the file, and not its hash. On an encrypted store, the read
    /// starts at the chunk that holds `offset`.
    pub fn open_blob_from(&self, oid: Oid, tid: Tid, offset: u64) -> Result<BlobReader> {
        let record = self.blob_record(oid, tid)?;
        self.backend
            .blob_store(tid)
            .reader_from(oid, tid, record, offset)
    }

    /// Read the whole blob that `tid` wrote for `oid`, and check its size
    /// and its BLAKE3 hash. A mismatch is `CorruptBlob`. The call reads the
    /// blob file once, as `check_blob` does.
    pub fn verify_blob(&self, oid: Oid, tid: Tid) -> Result<()> {
        self.check_blob(oid, tid).map(drop)
    }

    /// Read the whole blob that `tid` wrote for `oid` once, and check its
    /// size and its BLAKE3 hash. A mismatch is `CorruptBlob`. Give the
    /// checked blob to `open_checked_blob` to read it.
    ///
    /// On an encrypted store, the same read checks the stored bytes of the
    /// sealed file (the magic, the length and the trailer) and opens each
    /// chunk. A file that fails is `CorruptBlob`.
    pub fn check_blob(&self, oid: Oid, tid: Tid) -> Result<CheckedBlob> {
        let record = self.blob_record(oid, tid)?;
        self.backend.blob_store(tid).check(oid, tid, record)
    }

    /// Open the blob that `check_blob` checked, as `open_blob` does. So a
    /// check and a read of the blob read its file twice.
    ///
    /// On an encrypted store, the open checks no trailer, because the
    /// check did. A sealed file whose head is not the head that the check
    /// read is `CorruptBlob`. The reader opens each chunk under the key of
    /// the checked file before it gives its bytes, so a file that changed
    /// after the check fails the read before it gives a changed byte.
    ///
    /// The open reads the blob record again, so a blob that a pack removed
    /// after the check is `NotFound`, as for `open_blob`.
    pub fn open_checked_blob(&self, checked: &CheckedBlob) -> Result<BlobReader> {
        let (oid, tid) = checked.key();
        self.blob_record(oid, tid)?;
        self.backend.blob_store(tid).checked_reader(checked)
    }

    /// Return the path of the blob file that `tid` wrote for `oid`. The
    /// file is read-only. A read through the path checks no hash. On an
    /// encrypted store, the file holds the sealed form of the blob: read
    /// the blob with `open_blob`.
    pub fn blob_path(&self, oid: Oid, tid: Tid) -> Result<PathBuf> {
        self.blob_record(oid, tid)?;
        self.backend.blob_store(tid).path(oid, tid)
    }

    /// Fail with `MissingBlobDir` when the store has blob records and its
    /// blob directory has no layout file. Then the blob directory of the
    /// open is not the one of the store: the option is missing or wrong, or
    /// the directory is not mounted. Fail with `ForeignBlobDir` when the
    /// directory holds the identity of another store, or when the store has
    /// blob records and the blob files are the ones of another store. The
    /// call changes nothing.
    ///
    /// A writer open makes these checks itself. A read-only open does not,
    /// so a reader that needs the blob files calls this. On a fork, the call
    /// checks the blob directory of the overlay.
    pub fn check_blob_dir(&self) -> Result<()> {
        let blobs = self.blobs();
        blobs.check_present(&**self.backend)?;
        blobs.check_identity()?;
        blobs.check_owner(&**self.backend)
    }

    /// Return the directories that hold the files of this store, as
    /// absolute paths: its folder and its blob directory, then those of
    /// each base below it, the nearest first. A tool that writes a file of
    /// its own keeps it out of each one.
    ///
    /// The blob directory of this store is the one of the open, and the one
    /// of a base is the one that the fork rows name: `blobs` in the folder
    /// when they name none. A store in memory has no folder. The call reads
    /// no row, opens nothing and resolves no symbolic link.
    pub fn directories(&self) -> Vec<PathBuf> {
        self.backend
            .directories(self.folder.clone(), self.blob_dir.clone())
    }

    /// Tell if the store holds a blob record. A fork counts the blob
    /// records of its overlay and of each base below it, also those after
    /// its fork tid. This reads no blob file.
    pub fn has_blobs(&self) -> Result<bool> {
        self.backend.has_blobs_below()
    }

    /// Tell if the blob file that `tid` wrote for `oid` exists. This reads
    /// no byte of the file. A missing blob record is `NotFound`.
    pub fn has_blob_file(&self, oid: Oid, tid: Tid) -> Result<bool> {
        self.blob_record(oid, tid)?;
        self.backend.blob_store(tid).has_file(oid, tid)
    }

    /// Walk the whole store and check every checksum: the work of
    /// `zoe scrub` (N13). Return the faults, each once, with the key space
    /// and the key of each, never a payload.
    ///
    /// The walk reads each table in key order, a chunk at a time: the
    /// records with their keys in the transaction index, the blob records
    /// with their blob files, the transaction rows, the keys of the
    /// transaction index with their records and rows, the sequence rows,
    /// the rows of the namespaces, the deltas and the keys of `text_txn`.
    /// Then it reads the entries of the write-ahead log after the folded
    /// tid from the disk. It stops at no fault.
    ///
    /// The walk writes nothing and never takes the commit sequencer, so a
    /// commit never waits for it, and a commit or a pack beside it makes
    /// no fault. It needs no key. After each chunk, it calls `progress`
    /// with the frames and the bytes that it read and the faults that it
    /// found since the call before. `progress` paces the walk, with
    /// [`crate::Pace`], and a `Break` stops it: the walk then gives
    /// `Scrubbed::Stopped`.
    pub fn scrub(
        &self,
        progress: &mut dyn FnMut(&crate::Progress<'_>) -> std::ops::ControlFlow<()>,
    ) -> crate::Scrubbed {
        crate::scrub::walk(self, progress)
    }

    /// Return the blob store.
    pub(crate) fn blobs(&self) -> &BlobStore {
        &self.backend.blobs
    }

    /// Stage the committed blob of `oid` at `tid`, whose blob record is
    /// `record`, as a new blob of this store: the undo of a blob. A blob
    /// file of this store gets a hard link (`BlobStore::link`). A blob file
    /// of the base of a fork gets a copy, never a link (ADR 0063, section
    /// 6).
    pub(crate) fn stage_committed_blob(
        &self,
        oid: Oid,
        tid: Tid,
        record: BlobRecord,
    ) -> Result<PendingBlob> {
        let store = Arc::downgrade(&self.backend);
        let source = self.backend.blob_store(tid);
        if std::ptr::eq(source, self.blobs()) {
            self.blobs().link(store, oid, tid, record)
        } else {
            self.blobs().copy_from(store, source, oid, tid, record)
        }
    }

    /// Return the blob record that `tid` wrote for `oid`, or `NotFound`.
    fn blob_record(&self, oid: Oid, tid: Tid) -> Result<BlobRecord> {
        self.backend
            .load_blob(oid, tid)?
            .ok_or(ZoeError::NotFound { oid })
    }

    /// Lock the commit sequencer. A failed fold of the log halts the store
    /// here: the outcome of its slice is unknown.
    pub(crate) fn lock_sequencer(&self) -> MutexGuard<'_, Option<Tid>> {
        let mut sequencer = crate::lock(&self.sequencer);
        if sequencer.is_some() && self.backend.fold_failed() {
            *sequencer = None;
        }
        sequencer
    }

    /// Make the next oid greater than `oid`, so that `new_oid` never gives
    /// an oid that a commit wrote.
    pub(crate) fn raise_next_oid(&self, oid: Oid) {
        self.next_oid
            .fetch_max(oid.0.saturating_add(1), Ordering::Relaxed);
    }
}

/// The close of a store (ADR 0056, section 13). A store that did not halt
/// folds its log and marks each segment spare. Each store stops the fold
/// thread and waits for its end, so the database closes when the last
/// reference to it drops.
impl Drop for Store {
    fn drop(&mut self) {
        // The close of the database makes the deferred commits durable, so
        // their waiting blobs go into their place first. When they cannot,
        // the database stays open until the process ends, and those commits
        // never become durable.
        if let Err(error) = self.blobs().place_waiting() {
            tracing::error!(
                %error,
                "cannot place the waiting blob files: the store leaves its deferred commits to the next open"
            );
            self.backend.abandon();
            return;
        }
        let halted = crate::lock(&self.sequencer).is_none() || self.backend.fold_failed();
        self.backend.close(!halted);
    }
}

/// The text of a compression setting: `none`, `zstd` (zstd at its default
/// level), or `zstd:LEVEL` with a whole level, in any case. `zoe serve`
/// and the in-process storage take it.
impl std::str::FromStr for Compression {
    type Err = String;

    fn from_str(text: &str) -> std::result::Result<Self, String> {
        match text.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "zstd" => Ok(Self::default()),
            other => other
                .strip_prefix("zstd:")
                .and_then(|level| level.parse::<i32>().ok())
                .map(|level| Self::Zstd { level })
                .ok_or_else(|| format!("{text} is not none, zstd or zstd:LEVEL")),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    #[test]
    fn a_compression_parses_from_none_zstd_or_zstd_and_a_level() {
        for (text, compression) in [
            ("none", Compression::None),
            (" NONE ", Compression::None),
            ("zstd", Compression::default()),
            ("zstd:1", Compression::Zstd { level: 1 }),
            ("ZSTD:-3", Compression::Zstd { level: -3 }),
        ] {
            assert_eq!(text.parse::<Compression>(), Ok(compression), "{text}");
        }
        for text in ["", "lz4", "zstd:", "zstd:high", "zstd 3"] {
            let error = text.parse::<Compression>().unwrap_err();
            assert!(error.contains("none, zstd or zstd:LEVEL"), "{error}");
        }
    }

    use super::*;
    use crate::backend::{
        BlobRecord, Bytes, Pickle, Record, RecordMeta, TxnIter, TxnRecords, WriteTxn,
    };
    use crate::format;
    use crate::format::Codec;
    use crate::kv::{Flavour, Swept};
    use crate::testing::{commit_root, fresh_dir, try_commit as commit};
    use crate::vfs::LOCK;

    /// A clock that never moves.
    struct FrozenClock;

    impl Clock for FrozenClock {
        fn now(&self) -> SystemTime {
            UNIX_EPOCH + Duration::from_secs(1_000_000_000)
        }
    }

    /// The faults that a test turns on and off.
    #[derive(Default)]
    pub(crate) struct Faults {
        /// `load_before` fails.
        load: AtomicBool,
        /// `begin_write` fails.
        write: AtomicBool,
        /// `iter_txns` fails as a whole.
        rows: AtomicBool,
        /// `indexed_tids` fails.
        index: AtomicBool,
        /// The commit of a write transaction writes, then fails.
        landed: AtomicBool,
        /// `current_serials` gives one serial fewer than it got oids.
        short: AtomicBool,
        /// `pack_watermark` panics.
        pub(crate) watermark: AtomicBool,
    }

    /// A backend that fails when a test turns a fault on.
    struct Faulty {
        inner: Arc<Opened>,
        faults: Arc<Faults>,
    }

    fn injected() -> ZoeError {
        ZoeError::Backend("injected fault".into())
    }

    /// A write transaction whose commit writes, then fails.
    struct Landed<'a>(Box<dyn WriteTxn + 'a>);

    impl WriteTxn for Landed<'_> {
        fn put_record(&mut self, oid: Oid, tid: Tid, prev: Tid, data: &[u8]) -> Result<()> {
            self.0.put_record(oid, tid, prev, data)
        }

        fn put_blob(&mut self, oid: Oid, tid: Tid, blob: &BlobRecord) -> Result<()> {
            self.0.put_blob(oid, tid, blob)
        }

        fn put_txn(&mut self, meta: &crate::backend::TxnMeta) -> Result<()> {
            self.0.put_txn(meta)
        }

        fn remove_record(&mut self, oid: Oid, tid: Tid) -> Result<()> {
            self.0.remove_record(oid, tid)
        }

        fn remove_blob(&mut self, oid: Oid, tid: Tid) -> Result<()> {
            self.0.remove_blob(oid, tid)
        }

        fn replace_txn(&mut self, meta: &crate::backend::TxnMeta) -> Result<()> {
            self.0.replace_txn(meta)
        }

        fn remove_txn(&mut self, tid: Tid) -> Result<()> {
            self.0.remove_txn(tid)
        }

        fn put_pack_watermark(&mut self, tid: Tid) -> Result<()> {
            self.0.put_pack_watermark(tid)
        }

        fn put_sequence_end(&mut self, name: &str, end: u64) -> Result<()> {
            self.0.put_sequence_end(name, end)
        }

        fn put_kv(&mut self, flavour: Flavour, row: &[u8], payload: &[u8]) -> Result<()> {
            self.0.put_kv(flavour, row, payload)
        }

        fn remove_kv(&mut self, flavour: Flavour, row: &[u8]) -> Result<()> {
            self.0.remove_kv(flavour, row)
        }

        fn put_kv_expiry(&mut self, key: &[u8]) -> Result<()> {
            self.0.put_kv_expiry(key)
        }

        fn sweep_kv(&mut self, now: u64, limit: usize) -> Result<Swept> {
            self.0.sweep_kv(now, limit)
        }

        fn commit(self: Box<Self>) -> Result<()> {
            self.0.commit()?;
            Err(injected())
        }
    }

    impl Backend for Faulty {
        fn load_before(&self, oid: Oid, tid: Tid) -> Result<Option<Record>> {
            if self.faults.load.load(Ordering::Relaxed) {
                return Err(injected());
            }
            self.inner.load_before(oid, tid)
        }

        fn current_serials(&self, oids: &mut dyn Iterator<Item = Oid>) -> Result<Vec<Option<Tid>>> {
            let mut serials: Vec<_> = oids
                .map(|oid| Ok(self.load_before(oid, Tid::MAX)?.map(|record| record.tid)))
                .collect::<Result<_>>()?;
            if self.faults.short.load(Ordering::Relaxed) {
                serials.pop();
            }
            Ok(serials)
        }

        fn load_serial(&self, oid: Oid, tid: Tid) -> Result<Option<Bytes>> {
            self.inner.load_serial(oid, tid)
        }

        fn record_info(&self, oid: Oid, tid: Tid) -> Result<Option<RecordEncoding>> {
            self.inner.record_info(oid, tid)
        }

        fn load_blob(&self, oid: Oid, tid: Tid) -> Result<Option<BlobRecord>> {
            self.inner.load_blob(oid, tid)
        }

        fn has_blobs(&self) -> Result<bool> {
            self.inner.has_blobs()
        }

        fn last_tid(&self) -> Tid {
            self.inner.last_tid()
        }

        fn begin_write(&self) -> Result<Box<dyn WriteTxn + '_>> {
            if self.faults.write.load(Ordering::Relaxed) {
                return Err(injected());
            }
            let write = self.inner.begin_write()?;
            if self.faults.landed.load(Ordering::Relaxed) {
                return Ok(Box::new(Landed(write)));
            }
            Ok(write)
        }

        // A commit batch takes the path of the inner store, the log or the
        // tables, with the faults of `begin_write`.
        fn begin_batch(&self, plan: &crate::backend::BatchPlan) -> Result<Box<dyn WriteTxn + '_>> {
            if self.faults.write.load(Ordering::Relaxed) {
                return Err(injected());
            }
            let write = self.inner.begin_batch(plan)?;
            if self.faults.landed.load(Ordering::Relaxed) {
                return Ok(Box::new(Landed(write)));
            }
            Ok(write)
        }

        fn fold(&self, tid: Tid) -> Result<()> {
            self.inner.fold(tid)
        }

        fn backlog_bytes(&self) -> u64 {
            self.inner.backlog_bytes()
        }

        fn fold_failed(&self) -> bool {
            self.inner.fold_failed()
        }

        fn set_observer(&self, observer: Arc<dyn crate::Observer>) {
            self.inner.set_observer(observer);
        }

        fn close(&self, fold: bool) {
            self.inner.close(fold);
        }

        fn iter_txns(&self, from: Tid, to: Tid) -> TxnIter<'_> {
            if self.faults.rows.load(Ordering::Relaxed) {
                return Box::new(std::iter::once(Err(injected())));
            }
            self.inner.iter_txns(from, to)
        }

        fn history(&self, oid: Oid, limit: usize) -> Result<Vec<RecordMeta>> {
            self.inner.history(oid, limit)
        }

        fn load_before_next(
            &self,
            oid: Oid,
            tid: Tid,
        ) -> Result<(Option<Record<Pickle>>, Option<Tid>)> {
            self.inner.load_before_next(oid, tid)
        }

        fn txn_oids(&self, from: Tid, to: Tid) -> Result<BTreeMap<Tid, Vec<Oid>>> {
            self.inner.txn_oids(from, to)
        }

        fn indexed_tids(&self, from: Tid, to: Tid, limit: usize) -> Result<Vec<Tid>> {
            if self.faults.index.load(Ordering::Relaxed) {
                return Err(injected());
            }
            self.inner.indexed_tids(from, to, limit)
        }

        fn current_from(&self, from: Oid) -> Result<Option<(Oid, Record)>> {
            self.inner.current_from(from)
        }

        fn pack_watermark(&self) -> Result<Tid> {
            assert!(
                !self.faults.watermark.load(Ordering::Relaxed),
                "a damaged page"
            );
            self.inner.pack_watermark()
        }

        fn record_keys(&self, from: Oid, limit: usize) -> Result<Vec<(Oid, Tid)>> {
            self.inner.record_keys(from, limit)
        }

        fn txn_records(&self, tid: Tid) -> Result<Option<TxnRecords>> {
            self.inner.txn_records(tid)
        }

        fn sync(&self) -> Result<()> {
            if self.faults.write.load(Ordering::Relaxed) {
                return Err(injected());
            }
            self.inner.sync()
        }

        fn sequence_end(&self, name: &str) -> Result<Option<u64>> {
            if self.faults.load.load(Ordering::Relaxed) {
                return Err(injected());
            }
            self.inner.sequence_end(name)
        }

        fn sequence_names(&self) -> Result<Vec<String>> {
            if self.faults.load.load(Ordering::Relaxed) {
                return Err(injected());
            }
            self.inner.sequence_names()
        }

        fn kv_row(&self, flavour: Flavour, row: &[u8]) -> Result<Option<Bytes>> {
            self.inner.kv_row(flavour, row)
        }

        fn kv_rows(
            &self,
            flavour: Flavour,
            from: std::ops::Bound<&[u8]>,
            to: std::ops::Bound<&[u8]>,
            limit: usize,
        ) -> Result<Vec<(Bytes, Bytes)>> {
            self.inner.kv_rows(flavour, from, to, limit)
        }

        fn kv_expiry_has(&self, key: &[u8]) -> Result<bool> {
            self.inner.kv_expiry_has(key)
        }

        fn has_kv(&self, flavour: Flavour) -> Result<bool> {
            self.inner.has_kv(flavour)
        }
    }

    /// Open a store whose backend fails when a test turns a fault on.
    pub(crate) fn faulty_store() -> (Store, Arc<Faults>) {
        let mut store = Store::open_vfs(MemVfs::new()).unwrap();
        let faults = Arc::new(Faults::default());
        // The inner store keeps the directory. The tests of this store use
        // no blob, so its blob store has an empty directory of its own. So
        // has its staging area, which spills each pickle.
        let faulty = Faulty {
            inner: Arc::clone(&store.backend),
            faults: Arc::clone(&faults),
        };
        store.backend = Arc::new(Opened {
            backend: Box::new(faulty),
            blobs: BlobStore::new(Arc::new(MemVfs::new())),
            staging: StagingArea::new(Arc::new(MemVfs::new()), 0, false, false),
            fork: None,
        });
        (store, faults)
    }

    /// An observer that keeps the count of each `intent_locks_acquired`.
    #[derive(Default)]
    struct Intents(std::sync::Mutex<Vec<usize>>);

    impl crate::Observer for Intents {
        fn intent_locks_acquired(&self, locks: usize, _: std::time::Duration) {
            self.0.lock().unwrap().push(locks);
        }
    }

    #[test]
    fn a_failed_read_of_the_serials_keeps_and_counts_no_intent_lock() {
        let (store, faults) = faulty_store();
        let observed = Arc::new(Intents::default());
        assert!(store.set_observer(observed.clone()));
        let oid = store.new_oid().unwrap();
        let tid = commit(&store, oid, Tid::ZERO, b"a").unwrap();
        let mut intents = crate::IntentLocks::new(&store);
        faults.load.store(true, Ordering::Relaxed);
        assert!(matches!(intents.lock(&[oid]), Err(ZoeError::Backend(_))));
        assert!(intents.is_empty());
        assert!(store.lock_table_is_empty());
        faults.load.store(false, Ordering::Relaxed);
        assert_eq!(intents.lock(&[oid]).unwrap(), vec![tid]);
        assert_eq!(*observed.0.lock().unwrap(), vec![0, 1]);
        intents.release();
        assert!(store.lock_table_is_empty());
    }

    #[test]
    fn tids_increase_when_the_clock_stands_still() {
        let store = Store::open_in(MemVfs::new(), FrozenClock).unwrap();
        let oid = store.new_oid().unwrap();
        let first = commit(&store, oid, Tid::ZERO, b"a").unwrap();
        let second = commit(&store, oid, first, b"b").unwrap();
        assert_eq!(second, Tid(first.0 + 1));
    }

    #[test]
    fn a_stale_serial_is_a_conflict() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let oid = store.new_oid().unwrap();
        commit(&store, oid, Tid::ZERO, b"a").unwrap();
        let error = commit(&store, oid, Tid::ZERO, b"b");
        assert!(matches!(error, Err(ZoeError::Conflict { .. })));
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_vote_fails_when_the_backend_skips_a_current_record() {
        let (store, faults) = faulty_store();
        let (low, high) = (store.new_oid().unwrap(), store.new_oid().unwrap());
        commit(&store, low, Tid::ZERO, b"a").unwrap();
        commit(&store, high, Tid::ZERO, b"b").unwrap();
        // The serial of `high` is stale, and the backend skips its record.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(low, store.load(low).unwrap().1, b"c").unwrap();
        txn.store(high, Tid::ZERO, b"d").unwrap();
        faults.short.store(true, Ordering::Relaxed);
        let error = txn.vote().unwrap_err();
        assert!(matches!(error, ZoeError::Backend(_)), "{error}");
        assert_eq!(
            error.to_string(),
            "backend error: the backend gave 1 current serials for 2 oids"
        );
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_backend_error_in_vote_releases_the_locks() {
        let (mut store, faults) = faulty_store();
        // A zero lock timeout turns every wait into a conflict.
        store.lock_timeout = Duration::ZERO;
        let oid = store.new_oid().unwrap();
        let mut failed = store.tpc_begin(b"", b"", b"").unwrap();
        failed.store(oid, Tid::ZERO, b"a").unwrap();
        faults.load.store(true, Ordering::Relaxed);
        assert!(matches!(failed.vote(), Err(ZoeError::Backend(_))));
        assert!(store.locks.is_empty());
        faults.load.store(false, Ordering::Relaxed);

        // Another transaction locks the same oid at once.
        let mut other = store.tpc_begin(b"", b"", b"").unwrap();
        other.store(oid, Tid::ZERO, b"b").unwrap();
        other.vote().unwrap();
        other.abort();

        // A second vote does not wait on a lock of the first one.
        failed.vote().unwrap();
        failed.finish().unwrap();
    }

    #[test]
    fn a_failed_transaction_log_gives_one_iterator_error() {
        let (store, faults) = faulty_store();
        let oid = store.new_oid().unwrap();
        let first = commit(&store, oid, Tid::ZERO, b"a").unwrap();
        commit(&store, oid, first, b"b").unwrap();
        faults.rows.store(true, Ordering::Relaxed);
        let txns: Vec<_> = store.iterator(None, None).unwrap().collect();
        assert!(matches!(txns[..], [Err(ZoeError::Backend(_))]), "{txns:?}");
    }

    /// Commit five transactions of one object. Return their tids.
    fn five_commits(store: &Store) -> Vec<Tid> {
        let oid = store.new_oid().unwrap();
        let mut tids = vec![commit(store, oid, Tid::ZERO, b"a").unwrap()];
        for data in [b"b", b"c", b"d", b"e"] {
            let serial = *tids.last().unwrap();
            tids.push(commit(store, oid, serial, data).unwrap());
        }
        tids
    }

    /// Iterate over every transaction of `store`, with slices of `slice`
    /// or, for `None`, the slices of `Store::iterator`. The scan of the
    /// index fails in each call after the iterator gave `before` items.
    /// Check that the iterator gives the transactions of `tids` before the
    /// fault, the error once, the transactions after it, then the end.
    fn one_error_for_a_failed_index_scan(
        store: &Store,
        faults: &Faults,
        tids: &[Tid],
        slice: Option<usize>,
        before: usize,
    ) {
        faults.index.store(false, Ordering::Relaxed);
        let mut iterator = match slice {
            Some(slice) => store.iterator_in_slices(None, None, slice),
            None => store.iterator(None, None).unwrap(),
        };
        let mut given = Vec::new();
        loop {
            faults.index.store(given.len() >= before, Ordering::Relaxed);
            let Some(txn) = iterator.next() else {
                break;
            };
            given.push(txn.map(|txn| txn.tid).map_err(|e| e.to_string()));
        }
        assert!(iterator.next().is_none());
        let mut expected: Vec<_> = tids.iter().map(|&tid| Ok(tid)).collect();
        expected.insert(before, Err(injected().to_string()));
        assert_eq!(given, expected, "slices of {slice:?}, fault after {before}");
    }

    #[test]
    fn a_failed_index_scan_gives_one_iterator_error_and_the_rest_of_the_range() {
        let (store, faults) = faulty_store();
        let tids = five_commits(&store);
        // The first index scan fails, so the error comes first.
        one_error_for_a_failed_index_scan(&store, &faults, &tids, None, 0);
        one_error_for_a_failed_index_scan(&store, &faults, &tids, Some(1), 0);
    }

    #[test]
    fn a_failed_scan_of_a_later_index_slice_gives_the_rows_around_its_error() {
        let (store, faults) = faulty_store();
        let tids = five_commits(&store);
        // The scan of the second index slice fails, or of a later one.
        one_error_for_a_failed_index_scan(&store, &faults, &tids, Some(1), 1);
        one_error_for_a_failed_index_scan(&store, &faults, &tids, Some(1), 3);
        one_error_for_a_failed_index_scan(&store, &faults, &tids, Some(2), 2);
        one_error_for_a_failed_index_scan(&store, &faults, &tids, Some(2), 4);
    }

    #[test]
    fn a_failed_finish_halts_the_store() {
        let (store, faults) = faulty_store();
        let oid = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, b"a").unwrap();
        txn.vote().unwrap();
        faults.write.store(true, Ordering::Relaxed);
        assert!(matches!(txn.finish(), Err(ZoeError::Backend(_))));
        assert!(store.locks.is_empty());

        faults.write.store(false, Ordering::Relaxed);
        let error = commit(&store, oid, Tid::ZERO, b"b");
        assert!(matches!(error, Err(ZoeError::Halted)), "{error:?}");
        assert!(store.locks.is_empty());
        assert!(matches!(store.load(oid), Err(ZoeError::NotFound { .. })));
    }

    #[test]
    fn a_failed_sync_halts_the_store() {
        let (store, faults) = faulty_store();
        let oid = store.new_oid().unwrap();
        let first = commit(&store, oid, Tid::ZERO, b"a").unwrap();
        faults.write.store(true, Ordering::Relaxed);
        assert!(matches!(store.sync(), Err(ZoeError::Backend(_))));
        faults.write.store(false, Ordering::Relaxed);

        assert!(matches!(store.sync(), Err(ZoeError::Halted)));
        let error = commit(&store, oid, first, b"b");
        assert!(matches!(error, Err(ZoeError::Halted)), "{error:?}");
        assert_eq!(store.last_transaction(), first);
    }

    #[test]
    fn a_failed_restore_of_the_pack_watermark_halts_the_store() {
        let (store, faults) = faulty_store();
        let oid = store.new_oid().unwrap();
        let first = commit(&store, oid, Tid::ZERO, b"a").unwrap();
        faults.write.store(true, Ordering::Relaxed);
        let error = store.restore_pack_watermark(first);
        assert!(matches!(error, Err(ZoeError::Backend(_))), "{error:?}");
        faults.write.store(false, Ordering::Relaxed);

        let error = store.restore_pack_watermark(first);
        assert!(matches!(error, Err(ZoeError::Halted)), "{error:?}");
        let error = commit(&store, oid, first, b"b");
        assert!(matches!(error, Err(ZoeError::Halted)), "{error:?}");
    }

    #[test]
    fn a_halted_store_refuses_a_pack() {
        let (store, faults) = faulty_store();
        let oid = store.new_oid().unwrap();
        let first = commit(&store, oid, Tid::ZERO, b"a").unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, first, b"b").unwrap();
        txn.vote().unwrap();
        faults.write.store(true, Ordering::Relaxed);
        assert!(txn.finish().is_err());
        faults.write.store(false, Ordering::Relaxed);

        let error = store.pack(Tid::MAX);
        assert!(matches!(error, Err(ZoeError::Halted)), "{error:?}");
        let error = store.pack_dry_run(Tid::MAX);
        assert!(matches!(error, Err(ZoeError::Halted)), "{error:?}");
        assert_eq!(store.load(oid).unwrap(), (b"a".to_vec(), first));
    }

    #[test]
    fn a_failed_pack_write_halts_the_store() {
        let (store, faults) = faulty_store();
        commit_root(&store);
        let oid = store.new_oid().unwrap();
        let first = commit(&store, oid, Tid::ZERO, b"a").unwrap();
        let second = commit(&store, oid, first, b"b").unwrap();
        faults.write.store(true, Ordering::Relaxed);
        let error = store.pack(second);
        assert!(matches!(error, Err(ZoeError::Backend(_))), "{error:?}");
        faults.write.store(false, Ordering::Relaxed);

        // The outcome of the pack write is unknown, as after a failed
        // finish.
        let error = commit(&store, oid, second, b"c");
        assert!(matches!(error, Err(ZoeError::Halted)), "{error:?}");
        assert!(matches!(store.pack(second), Err(ZoeError::Halted)));
        assert!(store.locks.is_empty());
    }

    #[test]
    fn an_aborted_transaction_leaves_nothing() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let oid = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, b"a").unwrap();
        txn.vote().unwrap();
        txn.abort();
        assert!(matches!(store.load(oid), Err(ZoeError::NotFound { .. })));
        assert!(store.locks.is_empty());
        assert_eq!(store.last_transaction(), Tid::ZERO);
    }

    #[test]
    fn a_dropped_transaction_releases_its_locks() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let oid = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.check_current_serial(Oid(oid.0 + 1), Tid::ZERO).unwrap();
        txn.store(oid, Tid::ZERO, b"a").unwrap();
        txn.vote().unwrap();
        assert!(!store.locks.is_empty());
        drop(txn);
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_lock_timeout_in_vote_releases_every_lock() {
        let mut store = Store::open_vfs(MemVfs::new()).unwrap();
        store.lock_timeout = Duration::ZERO;
        let (low, high) = (store.new_oid().unwrap(), store.new_oid().unwrap());
        let mut holder = store.tpc_begin(b"", b"", b"").unwrap();
        holder.store(high, Tid::ZERO, b"a").unwrap();
        holder.vote().unwrap();

        // The vote takes the lock on `low`, then waits for `high`.
        let mut waiter = store.tpc_begin(b"", b"", b"").unwrap();
        waiter.check_current_serial(low, Tid::ZERO).unwrap();
        waiter.store(high, Tid::ZERO, b"b").unwrap();
        let error = waiter.vote();
        assert!(
            matches!(error, Err(ZoeError::Conflict { oid }) if oid == high),
            "{error:?}"
        );

        // The lock on `low` is free.
        let mut other = store.tpc_begin(b"", b"", b"").unwrap();
        other.store(low, Tid::ZERO, b"c").unwrap();
        other.vote().unwrap();
        other.abort();
        holder.abort();
        assert!(store.locks.is_empty());
    }

    #[test]
    fn an_oid_read_and_written_takes_an_exclusive_lock() {
        let mut store = Store::open_vfs(MemVfs::new()).unwrap();
        store.lock_timeout = Duration::ZERO;
        let oid = store.new_oid().unwrap();
        let mut writer = store.tpc_begin(b"", b"", b"").unwrap();
        writer.check_current_serial(oid, Tid::ZERO).unwrap();
        writer.store(oid, Tid::ZERO, b"a").unwrap();
        writer.vote().unwrap();

        let mut reader = store.tpc_begin(b"", b"", b"").unwrap();
        reader.check_current_serial(oid, Tid::ZERO).unwrap();
        assert!(matches!(reader.vote(), Err(ZoeError::Conflict { .. })));
        writer.finish().unwrap();
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_stale_written_serial_wins_over_a_stale_read_serial() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let (low, high) = (store.new_oid().unwrap(), store.new_oid().unwrap());
        let mut create = store.tpc_begin(b"", b"", b"").unwrap();
        create.store(low, Tid::ZERO, b"a").unwrap();
        create.store(high, Tid::ZERO, b"a").unwrap();
        create.vote().unwrap();
        create.finish().unwrap();

        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.check_current_serial(low, Tid::ZERO).unwrap();
        txn.store(high, Tid::ZERO, b"b").unwrap();
        let error = txn.vote();
        assert!(
            matches!(error, Err(ZoeError::Conflict { oid }) if oid == high),
            "{error:?}"
        );
        assert!(store.locks.is_empty());
    }

    #[test]
    fn calls_after_the_vote_are_refused() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let oid = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, b"a").unwrap();
        txn.vote().unwrap();
        assert!(matches!(txn.vote(), Err(ZoeError::Protocol(_))));
        assert!(matches!(
            txn.store(oid, Tid::ZERO, b"b"),
            Err(ZoeError::Protocol(_))
        ));
        assert!(matches!(
            txn.check_current_serial(oid, Tid::ZERO),
            Err(ZoeError::Protocol(_))
        ));
        txn.finish().unwrap();
    }

    #[test]
    fn oids_continue_after_a_reopen() {
        let vfs = MemVfs::new();
        let last = {
            let store = Store::open_vfs(vfs.clone()).unwrap();
            let oid = store.new_oid().unwrap();
            commit(&store, oid, Tid::ZERO, b"a").unwrap();
            oid
        };
        let store = Store::open_vfs(vfs).unwrap();
        assert!(store.new_oid().unwrap() > last);
    }

    #[test]
    fn the_transaction_row_is_in_the_log() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let oid = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"user", b"description", b"").unwrap();
        txn.store(oid, Tid::ZERO, b"a").unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();

        let rows: Vec<_> = store.backend.iter_txns(Tid::ZERO, Tid::MAX).collect();
        assert_eq!(rows.len(), 1);
        let row = rows[0].as_ref().unwrap();
        assert_eq!((row.tid, row.oid_count), (tid, 1));
        assert_eq!(row.user, b"user");
        assert_eq!(store.backend.history(oid, 10).unwrap().len(), 1);
    }

    #[test]
    fn new_oid_fails_when_no_oid_is_left() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        store.next_oid.store(u64::MAX - 1, Ordering::Relaxed);
        assert_eq!(store.new_oid().unwrap(), Oid(u64::MAX - 1));
        for _ in 0..2 {
            assert!(matches!(store.new_oid(), Err(ZoeError::Protocol(_))));
        }
    }

    #[test]
    fn record_info_of_a_missing_record_is_not_found() {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        let oid = store.new_oid().unwrap();
        let tid = commit(&store, oid, Tid::ZERO, b"a").unwrap();
        let info = store.record_info(oid, tid).unwrap();
        assert_eq!(info.codec, Codec::None);
        assert_eq!((info.stored_len, info.data_len), (1, 1));
        let error = store.record_info(oid, Tid(tid.0 + 1));
        assert!(matches!(error, Err(ZoeError::NotFound { .. })), "{error:?}");
    }

    #[test]
    fn a_zstd_record_that_states_no_data_is_corrupt_not_deleted() {
        let records: redb::TableDefinition<&[u8; 16], &[u8]> =
            redb::TableDefinition::new("records");
        for payload in format::EMPTY_ZSTD_PAYLOADS {
            let vfs = MemVfs::new();
            let (oid, tid) = {
                let store = Store::open_vfs(vfs.clone()).unwrap();
                let oid = store.new_oid().unwrap();
                (oid, commit(&store, oid, Tid::ZERO, b"pickle").unwrap())
            };
            let db = redb::Builder::new()
                .create_with_backend(vfs.file("zoe.redb"))
                .unwrap();
            let txn = db.begin_write().unwrap();
            let key = format::record_key(oid, tid);
            let frame = format::encode_stored_frame(
                format::KeySpace::Records,
                &key,
                format::CODEC_ZSTD,
                payload,
            );
            txn.open_table(records)
                .unwrap()
                .insert(&key, frame.as_slice())
                .unwrap();
            txn.commit().unwrap();
            drop(db);

            let store = Store::open_vfs(vfs).unwrap();
            let error = store.load(oid);
            assert!(
                matches!(error, Err(ZoeError::CorruptRecord { .. })),
                "{payload:02x?}: {error:?}"
            );
        }
    }

    #[test]
    fn a_reservation_that_fails_before_its_write_loses_no_value() {
        let (store, faults) = faulty_store();
        let sequence = store.sequence("intids");
        // The first use reads the stored end, then the reservation writes.
        for fault in [&faults.load, &faults.write] {
            fault.store(true, Ordering::Relaxed);
            let error = sequence.next();
            assert!(matches!(error, Err(ZoeError::Backend(_))), "{error:?}");
            fault.store(false, Ordering::Relaxed);
        }
        let values: Vec<u64> = (0..101).map(|_| sequence.next().unwrap()).collect();
        assert_eq!(values, (1..=101).collect::<Vec<_>>());

        // A reservation that fails at the block end keeps the next value.
        for _ in 102..=200 {
            sequence.next().unwrap();
        }
        faults.write.store(true, Ordering::Relaxed);
        assert!(sequence.next().is_err());
        faults.write.store(false, Ordering::Relaxed);
        assert_eq!(sequence.next().unwrap(), 201);
    }

    #[test]
    fn a_reservation_that_fails_after_its_write_loses_no_value() {
        let (store, faults) = faulty_store();
        let sequence = store.sequence("intids");
        faults.landed.store(true, Ordering::Relaxed);
        for _ in 0..2 {
            assert!(matches!(sequence.next(), Err(ZoeError::Backend(_))));
        }
        faults.landed.store(false, Ordering::Relaxed);
        // The retries wrote the same end, so a crash now skips at most one
        // block.
        assert_eq!(store.backend.sequence_end("intids").unwrap(), Some(101));
        assert_eq!(sequence.next().unwrap(), 1);
        assert_eq!(store.backend.sequence_end("intids").unwrap(), Some(101));
    }

    #[test]
    fn a_second_process_cannot_open_a_locked_store() {
        let dir = fresh_dir("locked");
        let _store = Store::open(&dir).unwrap();
        assert!(matches!(Store::open(&dir), Err(ZoeError::Locked)));
    }

    /// Write a store with one object to `dir` and close it. Return the oid
    /// and the tid of the commit.
    fn write_store(dir: &Path) -> (Oid, Tid) {
        let store = Store::open(dir).unwrap();
        let oid = store.new_oid().unwrap();
        (oid, commit(&store, oid, Tid::ZERO, b"a").unwrap())
    }

    /// Return the bytes of each file under `dir`, the files of `wal/`
    /// included, by path in `dir`.
    fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
        let mut files = BTreeMap::new();
        let mut todo = vec![PathBuf::new()];
        while let Some(sub) = todo.pop() {
            for entry in std::fs::read_dir(dir.join(&sub)).unwrap() {
                let entry = entry.unwrap();
                let name = sub.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    todo.push(name);
                } else {
                    let bytes = std::fs::read(entry.path()).unwrap();
                    files.insert(name.to_string_lossy().into_owned(), bytes);
                }
            }
        }
        files
    }

    #[test]
    fn a_read_only_store_reads_and_changes_no_byte() {
        let dir = fresh_dir("read-only");
        let (oid, tid) = write_store(&dir);
        let before = files(&dir);

        let store = Store::open_read_only(&dir).unwrap();
        assert_eq!(store.last_transaction(), tid);
        assert_eq!(store.load(oid).unwrap(), (b"a".to_vec(), tid));
        assert_eq!(store.history(oid, 10).unwrap().len(), 1);
        assert_eq!(store.iterator(None, None).unwrap().count(), 1);
        drop(store);

        assert!(files(&dir) == before, "the read-only store changed a file");
    }

    #[test]
    fn a_read_only_store_refuses_every_write() {
        let dir = fresh_dir("read-only-writes");
        let (_, tid) = write_store(&dir);
        let store = Store::open_read_only(&dir).unwrap();
        assert!(matches!(store.new_oid(), Err(ZoeError::ReadOnly)));
        assert!(matches!(
            store.tpc_begin(b"", b"", b""),
            Err(ZoeError::ReadOnly)
        ));
        assert!(matches!(
            store.tpc_begin_restore(Tid(tid.0 + 1), b"", b"", b""),
            Err(ZoeError::ReadOnly)
        ));
        assert!(matches!(
            store.backend.begin_write(),
            Err(ZoeError::ReadOnly)
        ));
        assert!(matches!(
            store.tpc_begin_restore_deferred(Tid(tid.0 + 1), b"", b"", b""),
            Err(ZoeError::ReadOnly)
        ));
        assert!(matches!(store.sync(), Err(ZoeError::ReadOnly)));
        assert!(matches!(
            store.restore_pack_watermark(tid),
            Err(ZoeError::ReadOnly)
        ));
        assert!(matches!(
            store.sequence("intids").next(),
            Err(ZoeError::ReadOnly)
        ));
        // A transaction that a skin begins on the store itself votes no.
        let mut txn = Txn::begin(&store, b"", b"", b"");
        txn.store(Oid(1), tid, b"b").unwrap();
        assert!(matches!(txn.vote(), Err(ZoeError::ReadOnly)));
        assert!(matches!(txn.vote_resolving(), Err(ZoeError::ReadOnly)));
        assert!(store.locks.is_empty());
    }

    #[test]
    fn a_read_only_store_refuses_a_pack() {
        let dir = fresh_dir("read-only-pack");
        // The root does not decode, so a pack that reads it fails with
        // another error.
        let tid = {
            let store = Store::open(&dir).unwrap();
            commit(&store, Oid(0), Tid::ZERO, b"a").unwrap()
        };
        let before = files(&dir);

        let store = Store::open_read_only(&dir).unwrap();
        let error = store.pack(Tid::MAX);
        assert!(matches!(error, Err(ZoeError::ReadOnly)), "{error:?}");
        assert_eq!(store.load(Oid(0)).unwrap(), (b"a".to_vec(), tid));
        drop(store);
        assert!(files(&dir) == before, "the refused pack changed a file");
    }

    #[test]
    fn a_read_only_store_and_a_writer_exclude_each_other() {
        let dir = fresh_dir("read-only-lock");
        write_store(&dir);

        let reader = Store::open_read_only(&dir).unwrap();
        assert!(matches!(Store::open(&dir), Err(ZoeError::Locked)));
        assert!(matches!(Store::open_read_only(&dir), Err(ZoeError::Locked)));
        drop(reader);

        let writer = Store::open(&dir).unwrap();
        assert!(matches!(Store::open_read_only(&dir), Err(ZoeError::Locked)));
        drop(writer);
        Store::open_read_only(&dir).unwrap();
    }

    #[test]
    fn a_read_only_open_without_a_store_fails_and_creates_nothing() {
        let dir = fresh_dir("read-only-none");
        let missing = dir.join("missing");
        assert!(Store::open_read_only(&missing).is_err());
        assert!(!missing.exists());

        assert!(Store::open_read_only(&dir).is_err());
        assert!(files(&dir).is_empty());

        let file = dir.join("file");
        std::fs::write(&file, b"data").unwrap();
        assert!(Store::open_read_only(&file).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"data");
    }

    #[test]
    fn a_store_left_open_opens_read_only_only_after_a_writer() {
        let open = fresh_dir("read-only-open");
        let copy = fresh_dir("read-only-copy");
        let (oid, _) = write_store(&open);
        // A copy of the database of an open store is what a crash leaves.
        let store = Store::open(&open).unwrap();
        std::fs::copy(open.join(DATABASE), copy.join(DATABASE)).unwrap();
        drop(store);

        let result = Store::open_read_only(&copy);
        assert!(
            matches!(result, Err(ZoeError::NotClosedCleanly)),
            "{:?}",
            result.err()
        );
        drop(Store::open(&copy).unwrap());
        let store = Store::open_read_only(&copy).unwrap();
        assert_eq!(store.load(oid).unwrap().0, b"a");
    }

    #[test]
    fn only_the_open_that_repairs_a_store_says_that_it_repaired_it() {
        let open = fresh_dir("repaired-open");
        let copy = fresh_dir("repaired-copy");
        let (oid, _) = write_store(&open);
        let store = Store::open(&open).unwrap();
        assert!(!store.repaired());
        std::fs::copy(open.join(DATABASE), copy.join(DATABASE)).unwrap();
        drop(store);
        assert!(!Store::open_read_only(&open).unwrap().repaired());
        let clean = Store::open_read_only_repairing(&open, Options::default()).unwrap();
        assert!(!clean.repaired());
        drop(clean);

        let store = Store::open_read_only_repairing(&copy, Options::default()).unwrap();
        assert!(store.repaired());
        assert_eq!(store.load(oid).unwrap().0, b"a");
        drop(store);
        let store = Store::open_read_only_repairing(&copy, Options::default()).unwrap();
        assert!(!store.repaired());
    }

    #[test]
    fn a_failed_repair_gives_the_error_of_the_system_and_creates_no_file() {
        let system = io::Error::from_raw_os_error(libc::EROFS);
        let error = repair_failed(redb::DatabaseError::Storage(redb::StorageError::Io(system)));
        assert!(matches!(error, ZoeError::RepairFailed(_)), "{error:?}");
        assert_eq!(
            error.to_string(),
            "the store was not closed cleanly, and its repair failed: \
             Read-only file system (os error 30)"
        );

        // The open for writes of the repair creates no database file.
        let dir = fresh_dir("repair-no-file");
        let result = repair_database(&dir.join(DATABASE), None);
        let refused = |e: &ZoeError| matches!(e, ZoeError::RepairFailed(s) if s.to_string().contains("os error 2"));
        assert!(result.as_ref().is_err_and(refused), "{result:?}");
        assert!(files(&dir).is_empty());
    }

    #[test]
    fn a_read_only_open_creates_a_missing_lock_file() {
        let dir = fresh_dir("read-only-no-lock");
        write_store(&dir);
        std::fs::remove_file(dir.join(LOCK)).unwrap();

        let _reader = Store::open_read_only(&dir).unwrap();
        assert!(dir.join(LOCK).is_file());
        assert!(matches!(Store::open(&dir), Err(ZoeError::Locked)));
    }

    /// Return every entry under `dir`, by path: the bytes of a file, `None`
    /// for a directory.
    fn tree(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        let mut entries = BTreeMap::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path.clone());
                    entries.insert(path, None);
                } else {
                    let bytes = std::fs::read(&path).unwrap();
                    entries.insert(path, Some(bytes));
                }
            }
        }
        entries
    }

    #[test]
    fn a_read_only_open_reads_a_blob_directory_elsewhere_and_creates_nothing() {
        let root = fresh_dir("read-only-blob-dir");
        let (dir, blobs) = (root.join("store"), root.join("blobs-elsewhere"));
        let with = |blob_dir: &Path| Options {
            blob_dir: Some(blob_dir.to_path_buf()),
            ..Options::default()
        };
        let (oid, tid) = {
            let store = Store::open_with(&dir, with(&blobs)).unwrap();
            let mut file = store.new_blob_file().unwrap();
            io::Write::write_all(&mut file, b"bytes").unwrap();
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.store_blob(Oid(1), Tid::ZERO, b"a", file).unwrap();
            txn.vote().unwrap();
            (Oid(1), txn.finish().unwrap())
        };
        let before = tree(&root);

        let store = Store::open_read_only_with(&dir, with(&blobs)).unwrap();
        store.check_blob_dir().unwrap();
        store.verify_blob(oid, tid).unwrap();
        assert!(store.has_blob_file(oid, tid).unwrap());
        assert!(store.blob_path(oid, tid).unwrap().starts_with(&blobs));
        assert!(matches!(store.new_blob_file(), Err(ZoeError::ReadOnly)));
        drop(store);

        // The default blob directory, an empty one and one whose parent
        // does not exist are not the blob directory of the store.
        let empty = root.join("empty");
        std::fs::create_dir(&empty).unwrap();
        let before = {
            let mut before = before;
            before.insert(empty.clone(), None);
            before
        };
        let wrong = [
            None,
            Some(empty.clone()),
            Some(root.join("no").join("blobs")),
        ];
        for blob_dir in wrong {
            let expected = blob_dir.clone().unwrap_or_else(|| dir.join("blobs"));
            let options = Options {
                blob_dir,
                ..Options::default()
            };
            let store = Store::open_read_only_with(&dir, options).unwrap();
            match store.check_blob_dir() {
                Err(ZoeError::MissingBlobDir { path }) => assert_eq!(path, expected),
                other => panic!("{other:?}"),
            }
            assert!(!store.has_blob_file(oid, tid).unwrap());
        }
        assert_eq!(tree(&root), before);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn the_directories_of_a_fork_are_its_own_and_those_of_each_base() {
        let root = fresh_dir("directories");
        let (first, second) = (root.join("first"), root.join("second"));
        let (third, moved) = (root.join("third"), root.join("moved"));
        let (first_blobs, own_blobs) = (root.join("first-blobs"), root.join("own-blobs"));
        let of_first = [first.clone(), first_blobs.clone()];
        let with = |blob_dir: &Path| Options {
            blob_dir: Some(blob_dir.to_path_buf()),
            ..Options::default()
        };

        // A store with its blob directory elsewhere, and a fork of it in
        // memory, which has no folder.
        {
            let store = Store::open_with(&first, with(&first_blobs)).unwrap();
            assert_eq!(store.directories(), of_first);
            let fork = store
                .fork_in(MemVfs::new(), SystemClock, Options::default())
                .unwrap();
            assert_eq!(fork.directories(), of_first);
        }

        // A fork of a fork, with a blob directory of its own.
        Store::create_fork(&first, &second, None, Some(&first_blobs)).unwrap();
        Store::create_fork(&second, &third, None, None).unwrap();
        for (options, blobs) in [
            (Options::default(), third.join("blobs")),
            (with(&own_blobs), own_blobs.clone()),
        ] {
            let store = Store::open_read_only_with(&third, options).unwrap();
            let expected = [
                third.clone(),
                blobs,
                second.clone(),
                second.join("blobs"),
                first.clone(),
                first_blobs.clone(),
            ];
            assert_eq!(store.directories(), expected);
        }

        // A relative path of a base counts from the folder of its fork.
        let (base, next_oid) = Store::open_base(&second, None, Given::Nothing).unwrap();
        let (tid, base_txn) = crate::fork::fork_point(&**base, base.last_tid()).unwrap();
        let new = NewOverlay {
            info: ForkInfo {
                base: PathBuf::from("../second"),
                tid,
                base_txn,
                branch: crate::fork::new_branch(&base.branches()),
                base_blob_dir: None,
            },
            next_oid,
            count: 0,
        };
        let given = Shared { base, cap: None };
        let vfs = OsVfs::new(&moved).unwrap();
        let options = Options::default();
        drop(Store::open_overlay(vfs, SystemClock, options, None, Some(new), Some(given)).unwrap());
        let store = Store::open_read_only(&moved).unwrap();
        let up = moved.join("../second");
        let expected = [
            moved.clone(),
            moved.join("blobs"),
            up.clone(),
            up.join("blobs"),
            first,
            first_blobs,
        ];
        assert_eq!(store.directories(), expected);
        drop(store);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_fork_in_a_directory_of_a_base_is_refused_and_creates_nothing() {
        let root = fresh_dir("fork-in-base");
        let (first, second) = (root.join("first"), root.join("second"));
        let (first_blobs, link) = (root.join("first-blobs"), root.join("link"));
        // A base without a blob, with its blob directory elsewhere, and a
        // fork of it, which is a base too.
        drop(
            Store::open_with(
                &first,
                Options {
                    blob_dir: Some(first_blobs.clone()),
                    ..Options::default()
                },
            )
            .unwrap(),
        );
        Store::create_fork(&first, &second, None, Some(&first_blobs)).unwrap();
        for dir in [first.join("staging"), first_blobs.clone()] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::os::unix::fs::symlink(&first, &link).unwrap();

        let refused = |fork: &Path, directory: &Path, made: Result<()>| match made {
            Err(ZoeError::Fork(text)) => {
                for path in [fork, directory] {
                    let path = path.display().to_string();
                    assert!(text.contains(&path), "{path} is not in: {text}");
                }
            }
            made => panic!("{}: {made:?}", fork.display()),
        };
        // Each folder, and the directory of the base that holds it.
        let of_first = [
            (first.join("fork"), &first),
            (first.join("staging"), &first),
            (first.join("staging/deep/fork"), &first),
            (first.join("blobs"), &first),
            (first_blobs.clone(), &first_blobs),
            (first_blobs.join("fork"), &first_blobs),
            (link.join("fork"), &first),
            (link.join("staging"), &first),
            (root.join("second/../first/fork"), &first),
            (root.join("missing/../first/fork"), &first),
        ];
        let of_second = [
            (second.join("fork"), &second),
            (second.join("staging"), &second),
            (second.join("blobs"), &second),
        ];
        let before = tree(&root);
        for (fork, directory) in &of_first {
            let made = Store::create_fork(&first, fork, None, Some(&first_blobs));
            refused(fork, directory, made.map(drop));
        }
        // The directories of the base of the base count too.
        for (fork, directory) in of_first.iter().chain(&of_second) {
            let made = Store::create_fork(&second, fork, None, None);
            refused(fork, directory, made.map(drop));
        }
        // The base that the caller names by a link is the same base.
        let fork = first.join("fork");
        let made = Store::create_fork(&link, &fork, None, Some(&first_blobs));
        refused(&fork, &link, made.map(drop));
        assert_eq!(tree(&root), before);

        // The fork of an open store has the same check.
        let store = Store::open(&second).unwrap();
        let before = tree(&root);
        for (fork, directory) in of_first.iter().chain(&of_second) {
            for durable in [true, false] {
                let made = store.fork_to(fork, Options::default(), durable);
                refused(fork, directory, made.map(drop));
            }
        }
        assert_eq!(tree(&root), before);

        // A fork beside its base works, also when its name starts with the
        // name of the base. The fork of an open store opens again.
        for _ in 0..2 {
            let fork = store.fork_to(root.join("second-open"), Options::default(), true);
            assert!(fork.unwrap().fork_info().is_some());
        }
        drop(store);
        Store::create_fork(&second, root.join("second-fork"), None, None).unwrap();
        Store::create_fork(&second, root.join("new/folder/fork"), None, None).unwrap();
        for fork in ["second-fork", "new/folder/fork"] {
            drop(Store::open(root.join(fork)).unwrap());
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn the_cache_size_bounds_the_page_cache_of_the_database() {
        let vfs = MemVfs::new();
        {
            let store = Store::open_vfs(vfs.clone()).unwrap();
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.store(Oid(1), Tid::ZERO, &[7; 4096]).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
        // Return the bytes that a second load of the same record reads
        // from the file, after an open with `cache_size`.
        let second_load = |cache_size| {
            let options = Options {
                cache_size,
                ..Options::default()
            };
            let store = Store::open_full(vfs.clone(), SystemClock, options).unwrap();
            store.load(Oid(1)).unwrap();
            let before = vfs.bytes_read();
            store.load(Oid(1)).unwrap();
            vfs.bytes_read() - before
        };
        assert_eq!(Options::default().cache_size, None);
        assert_eq!(second_load(None), 0);
        assert_eq!(second_load(Some(1 << 20)), 0);
        assert!(second_load(Some(0)) > 0);
    }

    #[test]
    fn a_fork_counts_the_blob_records_of_each_base_below_it() {
        let fork = |base: &Store| base.fork_in(MemVfs::new(), SystemClock, Options::default());
        let base = Store::open_vfs(MemVfs::new()).unwrap();
        assert!(!base.has_blobs().unwrap());
        assert!(!fork(&base).unwrap().has_blobs().unwrap());

        let mut file = base.new_blob_file().unwrap();
        io::Write::write_all(&mut file, b"bytes").unwrap();
        let mut txn = base.tpc_begin(b"", b"", b"").unwrap();
        txn.store_blob(Oid(1), Tid::ZERO, b"a", file).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        assert!(base.has_blobs().unwrap());

        // The overlays hold no blob record. The blob record is in the base,
        // one level down and two levels down.
        let first = fork(&base).unwrap();
        assert!(!first.backend.has_blobs().unwrap());
        assert!(first.has_blobs().unwrap());
        let second = fork(&first).unwrap();
        assert!(!second.backend.has_blobs().unwrap());
        assert!(second.has_blobs().unwrap());
    }
}
