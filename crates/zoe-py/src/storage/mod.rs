//! `zoe._zoe.Storage`: the ZODB storage API over a core store.
//!
//! `zoe.storage.Storage` subclasses it in Python. The class releases the
//! GIL around every call into the core, but `store` and `stage_kv` keep it
//! when no other call uses the transaction. The class holds no mutex while
//! Python code runs. The per-OID locks of a vote are not mutexes: they stay
//! held while `_p_resolveConflict` runs.
//!
//! The storage keeps a table of the open transactions, keyed by the
//! address of the ZODB transaction object. Each entry keeps the object
//! alive, so no other object gets its address while the entry exists.
//!
//! A lock guard never lives into Python code: a lookup binds its result
//! to a local before an exception is built. The last reference to the
//! store drops without the GIL, so the database closes without it.
//!
//! `storeBlob` and `restoreBlob` take a file of `temporaryDirectory()` by
//! rename, through the core, and copy a file from elsewhere. `loadBlob`
//! gives the path of a committed blob file. The core keeps the blob files
//! in `blob_dir`, `<path>/blobs` by default.
//!
//! `_iterator` reads one transaction at a time through the transaction
//! index of the core. `restore` and `restoreBlob` copy a record into a
//! restore transaction under the tid of the transaction.
//!
//! `_vote_resolving` votes and keeps the locks when it finds conflicts.
//! `zoe.storage.Storage.tpc_vote` resolves them in Python, stores the
//! resolved pickles and calls `tpc_vote` of this class. `tpc_abort` and
//! `close` can release the locks while the resolution runs, because the
//! resolution holds no mutex of the transaction.
//!
//! `_undo` stages the undo of a transaction through the core, which merges
//! with tiers 1 and 2, and writes the lines of its merges to the resolution
//! log when it ends. `zoe.storage.Storage.undo` resolves in Python the oids
//! that no tier resolves. `_undo_log` reads the transactions that an undo can
//! undo.
//!
//! The store and the table live in a `Shared` part, which the watcher of
//! the signals also holds (see `signals`). The store closes once: in
//! `close`, in the drop or in the watcher, whichever takes it first.
//!
//! The KV namespaces (ADR 0043): `kv_get`, `kv_scan` and `kv_generation`
//! read them, and `kv_set` and `kv_delete` stage a write in a transaction,
//! as `store` stages a pickle. A writable store that has the table of the
//! ephemeral namespaces runs a sweep step once a minute, on a thread of
//! the extension that runs no Python. The thread starts at the open of
//! such a store, or at its first ephemeral write, and stops at the close.
//!
//! The derivations (ADR 0064): `derivation_put`, `derivation_get`,
//! `derivation_list`, `derivation_delete` and `derivation_drop` run
//! outside any transaction, each one call of the core. The first put also
//! starts the thread of the sweep steps, whose step after a put makes the
//! put durable.
//!
//! The outbox (ADR 0064): `outbox_put` stages a message in a transaction,
//! as `kv_set` stages a write. `outbox_subscribe`, `outbox_read`,
//! `outbox_acknowledge` and `outbox_unsubscribe` run outside any
//! transaction, each one call of the core. A read gives the messages of the
//! published commits only. The thread of the sweep steps starts at the
//! open of a store with an outbox, or at the first message, and removes
//! the messages that every live consumer passed. It runs no Python, so it
//! keeps each consumer that it drops, and the next outbox call or `close`
//! logs it.
//!
//! The retention window (ADR 0066): with `pack_retention` above 0, a pack
//! moves the rows that it removes into a window. The thread of the sweep
//! steps closes each window whose close time passed. It starts at the open
//! of a store with a window, or at a pack that opens one.
//!
//! The thread of the sweep steps gives its errors as events of `tracing`.
//! They reach the logger `zoe.storage` as the events of the core reach
//! theirs (see `logs`).
//!
//! `table` holds the table of the open transactions and the part of the
//! storage that the watcher shares. `resolution_log` holds the resolution
//! log, and `blob` the take of a blob file.

mod blob;
mod conflicts;
mod embedding;
mod plain;
mod resolution_log;
mod table;
mod vectors;

use std::collections::HashMap;
use std::collections::hash_map::Entry::{Occupied, Vacant};
use std::ffi::OsString;
use std::fs;
use std::io;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::thread;
use std::time::Duration;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyInt, PyString};
use zoe_catalog::{Config as CatalogConfig, Mirrors, Opener, Reads};
use zoe_core::{
    Compression, Flavour, IntentLocks, MAX_PACK_PAUSE, Mode, Oid, Options, PackWaker,
    SWEEP_INTERVAL, SWEEP_LIMIT, Store, Tid, Txn, ZoeError, lock,
};
use zoe_server::conflicts::{
    ConflictLog, DEFAULT_SIZE as CONFLICT_LOG_SIZE, Listed, READ_SET, Raised,
};
use zoe_vectors::index::{Face, IndexKeys};

use crate::catalog;
use crate::derivation;
use crate::errors::{self, Failure, p64, u64_of};
use crate::kv;
use crate::logs::{self, Watch};
use crate::outbox;
use crate::publish::{Publication, Published};
use crate::sequence::Sequence;
use crate::signals;
use blob::take_blob;
use conflicts::Notes;
use plain::PlainBlobs;
use resolution_log::{ResolutionLog, warn_log_failure};
pub(crate) use table::Shared;
use table::{Entry, Table, abort_all};

/// A transaction of the core that shares its store.
type SharedTxn = Txn<StoreRef>;

/// A share of a store. The database closes when the last share drops.
#[derive(Clone)]
pub(crate) struct StoreRef(Arc<Owned>);

/// A store and the flag that tells when its database is closed.
struct Owned {
    store: Store,
    /// The fields drop in the order of their declaration. So this flag is
    /// set after the store drops. A read through a weak handle of the core,
    /// such as an iterator, can still hold the database then.
    _closed: SetOnDrop,
    /// The thread of the log lines runs until the store dropped, so it logs
    /// the lines of the close too.
    _log: Watch,
}

/// A flag that its drop sets.
struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Deref for StoreRef {
    type Target = Store;

    fn deref(&self) -> &Store {
        &self.0.store
    }
}

impl Reads for Owned {
    fn last_tid(&self) -> u64 {
        self.store.last_tid()
    }

    fn load_before(&self, oid: u64, tid: u64) -> Result<Option<Vec<u8>>, String> {
        Reads::load_before(&self.store, oid, tid)
    }

    fn commits(
        &self,
        from: u64,
        to: u64,
        each: &mut dyn FnMut(zoe_catalog::read::Commit) -> bool,
    ) -> Result<(), String> {
        self.store.commits(from, to, each)
    }

    fn registrations(&self) -> Result<Vec<Vec<u8>>, String> {
        self.store.registrations()
    }

    fn registration_generation(&self) -> Result<u64, String> {
        self.store.registration_generation()
    }

    fn store(&self) -> Option<&Store> {
        Some(&self.store)
    }
}

impl StoreRef {
    /// Drop the store if this is its last share: the database closes.
    /// Give the share back when another share exists.
    pub(crate) fn try_close(self) -> Result<(), Self> {
        Arc::try_unwrap(self.0).map(drop).map_err(Self)
    }
}

/// An owner of early write-intent locks of a `Storage` (ADR 0045). The
/// drop releases its locks.
#[pyclass(frozen, module = "zoe._zoe", name = "IntentLocks")]
pub(crate) struct Intents {
    /// The locks, from the first `lock_intent`, with their share of the
    /// store.
    intents: Mutex<Option<IntentLocks<StoreRef>>>,
}

impl Intents {
    fn lock(&self) -> MutexGuard<'_, Option<IntentLocks<StoreRef>>> {
        lock(&self.intents)
    }
}

/// The consumers of the outbox that the sweep steps dropped and that no
/// call logged yet: the topic and the name of each.
type Dropped = Arc<Mutex<Vec<(String, String)>>>;

/// The plain blob directory of a storage.
enum Plain {
    /// A plain store: ZODB reads and writes the blob directory of the
    /// store. A dropped storage has none too.
    None,
    /// An encrypted store without a directory for it: `loadBlob` and
    /// `temporaryDirectory()` raise `StorageError`.
    Missing,
    /// An encrypted store and its directory.
    Dir(Arc<PlainBlobs>),
}

/// The thread that runs the sweep steps of the ephemeral namespaces and of
/// the outbox of a store, once a minute. It holds a weak reference to the
/// store, so it never keeps the store open between two steps, and it runs
/// no Python: it keeps the consumers that a step drops in `Dropped`.
/// `stop` stops it and waits for its end, so a step that runs ends before
/// the store closes. The drop only tells it to stop.
struct Sweeper {
    /// True when the thread stops, and the signal that wakes it.
    stop: Arc<(Mutex<bool>, Condvar)>,
    /// The waker of the pauses of the close of the windows, so a stop
    /// ends a pause at once. It holds no share of the store.
    pack: PackWaker,
    /// The thread, until `stop` waits for it.
    thread: Option<thread::JoinHandle<()>>,
}

impl Sweeper {
    /// Start the thread of `store`, which keeps the consumers that it
    /// drops in `dropped`. Its log lines name `path`, the path of the
    /// store. Return `None` when the system gives no thread: the expired
    /// keys and the passed messages then stay until a later open.
    fn start(store: &StoreRef, path: &str, dropped: &Dropped) -> Option<Self> {
        let weak = Arc::downgrade(&store.0);
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let signal = Arc::clone(&stop);
        let dropped = Arc::clone(dropped);
        let path = path.to_owned();
        let thread = thread::Builder::new()
            .name("zoe-sweep".to_owned())
            .spawn(move || sweep(&weak, &path, &signal, &dropped))
            .ok()?;
        Some(Self {
            stop,
            pack: store.0.store.pack_waker(),
            thread: Some(thread),
        })
    }

    /// Tell the thread to stop. A close of the windows in a pause ends at
    /// once.
    fn signal(&self) {
        let (stopped, changed) = &*self.stop;
        *lock(stopped) = true;
        changed.notify_all();
        self.pack.wake();
    }

    /// Stop the thread and wait for its end. Call it without the GIL: the
    /// thread runs no Python, and a step that runs ends first.
    fn stop(mut self) {
        self.signal();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Sweeper {
    fn drop(&mut self) {
        self.signal();
    }
}

/// Run a sweep step of `store` once a minute, until `stop` or until the
/// store closes. When a step takes `SWEEP_LIMIT` keys or removes
/// `SWEEP_LIMIT` messages, the next step runs at once. A step that fails
/// waits for the next minute: a read-only or a halted store runs no step.
/// Keep each consumer of the outbox that a step drops in `dropped`. After
/// the steps of each minute, close the retention windows that are due, in
/// steps, until `stop`.
fn sweep(
    store: &Weak<Owned>,
    path: &str,
    stop: &(Mutex<bool>, Condvar),
    dropped: &Mutex<Vec<(String, String)>>,
) {
    let (stopped, changed) = stop;
    let is_stopped = || *lock(stopped);
    loop {
        {
            let guard = lock(stopped);
            let (guard, _) = changed
                .wait_timeout_while(guard, SWEEP_INTERVAL, |stopped| !*stopped)
                .unwrap_or_else(PoisonError::into_inner);
            if *guard {
                return;
            }
        }
        loop {
            let Some(owned) = store.upgrade() else {
                return;
            };
            let full = sweep_once(&owned.store, path, dropped);
            // A close during the step leaves the last share here, so the
            // database closes on this thread.
            drop(owned);
            if !full || is_stopped() {
                break;
            }
        }
        let Some(owned) = store.upgrade() else {
            return;
        };
        close_windows(&owned.store, path, is_stopped);
        drop(owned);
    }
}

/// Run one sweep step of `store`, and keep each consumer that it drops in
/// `dropped`. Tell if the next step runs at once. Log an error with `path`,
/// the path of the store, but no line for a halted store: the event of the
/// halt is in the log.
fn sweep_once(store: &Store, path: &str, dropped: &Mutex<Vec<(String, String)>>) -> bool {
    match store.sweep(SWEEP_LIMIT) {
        Ok(swept) => {
            lock(dropped).extend(swept.dropped.iter().cloned());
            swept.full(SWEEP_LIMIT)
        }
        Err(ZoeError::Halted) => false,
        Err(error) => {
            tracing::warn!(target: logs::STORAGE, storage = path, %error, "a sweep step failed");
            false
        }
    }
}

/// Close the retention windows of `store` that are due. The close runs in
/// steps, and `stop` ends it between two steps. A failed or a stopped close
/// goes on at the next minute. Log an error as `sweep_once` does.
fn close_windows(store: &Store, path: &str, stop: impl FnMut() -> bool) {
    match store.close_windows_until(stop) {
        Ok(_) | Err(ZoeError::Halted | ZoeError::Closed) => {}
        Err(error) => tracing::warn!(
            target: logs::STORAGE,
            storage = path,
            %error,
            "the close of the retention windows failed"
        ),
    }
}

/// The in-process storage. It implements ZODB's `IStorage`.
#[pyclass(subclass, frozen, module = "zoe._zoe", name = "Storage")]
pub(crate) struct Storage {
    /// The store and the table of the open transactions.
    shared: Arc<Shared>,
    /// The absolute path of the store directory.
    path: String,
    /// The absolute path of the blob directory.
    blob_dir: PathBuf,
    /// The plain blob directory of an encrypted store (ADR 0065, section
    /// 8). It stays after `close`, so that `loadBlob` of a closed storage
    /// gives the copies that it holds. The drop of the storage takes it,
    /// and its drop removes the directory.
    plain: Mutex<Plain>,
    read_only: bool,
    /// The last published tid. The store reads it for the outbox too.
    published: Arc<Published>,
    /// The thread of the sweep steps, from the open of a store with
    /// ephemeral namespaces or an outbox, from the first ephemeral write,
    /// from the first message or from the first put of a derivation.
    sweeper: Mutex<Option<Sweeper>>,
    /// The consumers of the outbox that the sweep steps dropped and that
    /// no call logged yet.
    dropped: Dropped,
    /// The resolution log (ADR 0042), if `resolution_log` names one.
    resolution_log: Option<Arc<ResolutionLog>>,
    /// The file of the records of conflicts (ADR 0068), if `conflict_log`
    /// names one and the storage is writable.
    conflict_log: Option<Arc<ConflictLog>>,
    /// True when the database of the storage gives each Connection the
    /// oids of a commit that the vote wrote without a store (ADR 0049).
    server_writes: AtomicBool,
    /// The catalog mirrors of the store (ADR 0059), from the open of a
    /// store with a registration key or from the first write of the
    /// namespace `zoe.catalog`.
    catalog: Mutex<Option<Arc<Mirrors>>>,
    /// The settings of the catalog mirrors.
    catalog_config: CatalogConfig,
    /// The embedding provider of the store (ADR 0072), when its keys give
    /// one.
    embedder: Option<Arc<zoe_vectors::Embedder>>,
    /// The log lines of the follower of the vectors (ADR 0071), until the
    /// storage logs them.
    vector_lines: Arc<vectors::Lines>,
}

impl Storage {
    /// Fail with `ReadOnlyError` when the storage is read-only.
    fn writable(&self, py: Python<'_>) -> PyResult<()> {
        if self.read_only {
            return Err(errors::read_only(py));
        }
        Ok(())
    }

    /// Return the store, or fail when the storage is closed.
    fn opened(&self, py: Python<'_>) -> PyResult<StoreRef> {
        // The guard drops in `open_store`. Building the exception runs
        // Python code, so it must come after.
        self.open_store().ok_or_else(|| errors::closed(py))
    }

    /// Return the store, or `None` when the storage is closed.
    fn open_store(&self) -> Option<StoreRef> {
        self.shared
            .store
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Fail when the storage is closed. Take no reference to the store, so
    /// that the store never drops while the thread is attached.
    fn check_open(&self, py: Python<'_>) -> PyResult<()> {
        // The guard drops at the end of this statement. Building the
        // exception runs Python code, so it must come after.
        let open = self
            .shared
            .store
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some();
        if open {
            Ok(())
        } else {
            Err(errors::closed(py))
        }
    }

    fn table(&self) -> MutexGuard<'_, Table> {
        self.shared.table()
    }

    /// Return the plain blob directory of an encrypted store, or `None`
    /// for a plain store. Raise `StorageError` for an encrypted store
    /// without one.
    fn plain_blobs(&self, py: Python<'_>) -> PyResult<Option<Arc<PlainBlobs>>> {
        // The guard drops in `plain_state`. Building the exception runs
        // Python code, so it must come after.
        self.plain_state()
            .map_err(|()| errors::storage_failure(py, plain::MISSING.to_owned()))
    }

    /// Return the plain blob directory of an encrypted store, `None` for a
    /// plain store, and `Err` for an encrypted store without one.
    fn plain_state(&self) -> Result<Option<Arc<PlainBlobs>>, ()> {
        match &*lock(&self.plain) {
            Plain::None => Ok(None),
            Plain::Missing => Err(()),
            Plain::Dir(plain) => Ok(Some(Arc::clone(plain))),
        }
    }

    /// Return the plain blob directory of an encrypted store, or `None`
    /// when the storage has none.
    fn plain_dir(&self) -> Option<Arc<PlainBlobs>> {
        self.plain_state().ok().flatten()
    }

    /// Return the path of the blob that `serial` wrote for `oid`, after
    /// `close`. ZODB's blob storages read only the blob directory there,
    /// and so does a closed storage. A plain store gives the path of the
    /// blob file in its blob directory, and raises `POSKeyError` when the
    /// file is missing. An encrypted store gives a plain copy that its
    /// plain blob directory holds, and raises `StorageError` without one: a
    /// closed storage holds no key and no table.
    fn closed_blob(&self, py: Python<'_>, oid: Oid, serial: Tid) -> PyResult<OsString> {
        let Ok(plain) = self.plain_state() else {
            return Err(errors::closed(py));
        };
        match plain {
            None => {
                let path = blob::committed_path(&self.blob_dir, oid, serial);
                match py.detach(|| fs::exists(&path)) {
                    Ok(true) => Ok(path.into_os_string()),
                    Ok(false) => Err(core(py, ZoeError::NotFound { oid })),
                    Err(error) => Err(core(py, error.into())),
                }
            }
            Some(plain) => match py.detach(|| plain.given(oid, serial)) {
                Some(path) => Ok(path.into_os_string()),
                None => Err(errors::closed(py)),
            },
        }
    }

    /// Return `temporaryDirectory()` after `close`: `tmp` in the blob
    /// directory of a plain store, or in the plain blob directory of an
    /// encrypted store. Raise `StorageError` for an encrypted store
    /// without a plain blob directory.
    fn closed_temporary_directory(&self, py: Python<'_>) -> PyResult<OsString> {
        let Ok(plain) = self.plain_state() else {
            return Err(errors::closed(py));
        };
        match plain {
            None => Ok(self.blob_dir.join("tmp").into_os_string()),
            Some(plain) => py
                .detach(|| plain.temporary_directory())
                .map(PathBuf::into_os_string)
                .map_err(|error| core(py, error.into())),
        }
    }

    /// Return the entry of `transaction`. Fail when the storage did not
    /// begin it.
    fn entry(&self, py: Python<'_>, transaction: &Bound<'_, PyAny>) -> PyResult<Arc<Entry>> {
        let key = transaction.as_ptr() as usize;
        // The guard drops at the end of this statement, before the
        // exception runs Python code.
        let found = self.table().entries.get(&key).cloned();
        found.ok_or_else(|| errors::unknown_transaction(py))
    }

    /// Remove the entry of `transaction` from the table and return it.
    fn remove(&self, transaction: &Bound<'_, PyAny>) -> Option<Arc<Entry>> {
        let key = transaction.as_ptr() as usize;
        self.table().entries.remove(&key)
    }

    /// Start the thread of the sweep steps, once. A read-only storage runs
    /// none.
    fn start_sweeper(&self, py: Python<'_>) {
        if self.read_only {
            return;
        }
        let mut sweeper = lock(&self.sweeper);
        if sweeper.is_some() {
            return;
        }
        let store = self
            .shared
            .store
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(store) = &store {
            *sweeper = Sweeper::start(store, &self.path, &self.dropped);
        }
        drop(sweeper);
        // The share drops without the GIL, as each share of a call does.
        py.detach(move || drop(store));
    }

    /// Take the thread of the sweep steps out of the storage. The caller
    /// stops it without the GIL.
    fn take_sweeper(&self) -> Option<Sweeper> {
        lock(&self.sweeper).take()
    }

    /// Log the consumers of the outbox that the sweep steps dropped since
    /// the last call, under the logger `zoe.storage`.
    fn log_dropped(&self, py: Python<'_>) {
        // The guard drops at the end of this statement, before the log runs
        // Python code.
        let dropped = std::mem::take(&mut *lock(&self.dropped));
        for (topic, consumer) in dropped {
            outbox::log_dropped(py, &self.path, &topic, &consumer);
        }
    }

    /// Stage a namespace write in `transaction` with `stage`, as `store`
    /// stages a pickle. A read-only storage refuses the call.
    fn stage_kv(
        &self,
        py: Python<'_>,
        transaction: &Bound<'_, PyAny>,
        stage: impl Fn(&mut SharedTxn) -> Result<(), Failure> + Send + Sync,
    ) -> PyResult<()> {
        self.writable(py)?;
        let entry = self.entry(py, transaction)?;
        let staged = match entry.try_with(&stage) {
            Some(staged) => staged,
            None => py.detach(|| entry.with(&stage)),
        };
        staged.map_err(|failure| failure.into_py(py))
    }

    /// Start the catalog mirrors of the store, once. Their thread reads the
    /// registration keys of the namespace `zoe.catalog`.
    fn start_catalog(&self, py: Python<'_>) {
        let mut catalog = lock(&self.catalog);
        if catalog.is_some() {
            return;
        }
        let store = self
            .shared
            .store
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(store) = &store {
            let weak = Arc::downgrade(&store.0);
            let open: Opener = Arc::new(move || weak.upgrade().map(|o| o as Arc<dyn Reads>));
            let published = self.published.wait_for(Tid::ZERO).0;
            *catalog = Some(Arc::new(Mirrors::start(
                open,
                published,
                self.catalog_config.clone(),
            )));
        }
        drop(catalog);
        py.detach(move || drop(store));
    }

    /// The catalog mirrors of the store, if they started.
    fn mirrors(&self) -> Option<Arc<Mirrors>> {
        lock(&self.catalog).clone()
    }

    /// Return the next value of the sequence `name`. A read-only storage
    /// refuses the call.
    pub(crate) fn next_value(&self, py: Python<'_>, name: &str) -> PyResult<u64> {
        self.writable(py)?;
        let store = self.opened(py)?;
        py.detach(move || store.sequence(name).next())
            .map_err(|e| core(py, e))
    }

    /// Return the exception of a vote that failed with `failure`. The
    /// refusal of the quota is a `StorageError` whose text names the path
    /// of the store.
    fn vote_error(&self, py: Python<'_>, failure: Failure) -> PyErr {
        match &failure.error {
            ZoeError::QuotaExceeded { .. } => {
                errors::storage_failure(py, format!("{}: {}", self.path, failure.error))
            }
            _ => failure.into_py(py),
        }
    }
}

#[pymethods]
impl Storage {
    /// Open the store in the directory `path`, and create it if necessary.
    /// `lock_timeout` is the longest wait of a vote for its locks, in seconds.
    /// `blob_dir` is the directory of the blob files, `None` for
    /// `<path>/blobs`. The core takes it as `Options::blob_dir`. With `pack_gc`
    /// false, a pack keeps the objects that no reader can reach: the core takes
    /// it as `Options::pack_gc`. `pack_retention` is the days of the retention
    /// window of a pack, 0 or more: 0 opens no window. The core takes it as
    /// `Options::pack_retention`. A pack runs in steps (ADR 0066, section 8):
    /// `pack_step` is the most rows of one step, an int of 1 or more, and
    /// `pack_pause` the pause after each step in milliseconds, an int of 0 to
    /// 1,000; another int raises `ValueError`. `None` keeps the default of the
    /// store, 100 rows and 2 ms. The core takes them as `Options::pack_step`
    /// and `Options::pack_pause`. `compression` is the
    /// compression of the records that the store writes, as text: `none`,
    /// `zstd` or `zstd:LEVEL`;
    /// `None` keeps the default of the store. The core takes it as
    /// `Options::compression`. `cache_size` is the most bytes that the page
    /// cache of the store holds; `None` keeps the default of the store, 1 GiB.
    /// The core takes it as `Options::cache_size`. `max_record_size`,
    /// `max_transaction_size` and `max_blob_size` are the size limits of the
    /// core, in bytes, 1 or more; `None` sets no limit. `staging_memory` is the
    /// most bytes of staged pickles that one transaction keeps in memory, 0 or
    /// more; `None` keeps the default of the store, 16 MiB. `quota` is the
    /// quota of the store, in bytes, 1 or more; `None` sets no quota. The core
    /// takes it as `Options::quota`. `outbox_max_age` is the bound of the
    /// outbox in seconds, 0 or more: the sweep drops a consumer that falls
    /// behind by more. `None` keeps the default of the store, 7 days. The core
    /// takes it as `Options::outbox_max_age`.
    ///
    /// `conflict_log` is a file that gets one record of each conflict of a
    /// vote (ADR 0068, section 3): one JSON line with the staged pickles,
    /// for `zoe replay`. The storage creates it with the mode 0600 and
    /// never syncs it. `conflict_log_size` bounds its length in bytes, 1
    /// or more; `None` gives 1 GiB. An encrypted store refuses it with
    /// `ValueError`, before the open when a key source is named. A
    /// read-only storage opens no file.
    ///
    /// `encryption_key_file` and `encryption_key_command` name the source
    /// of the wrapping key of an encrypted store (ADR 0065, section 6):
    /// a file that holds the key, or a command that prints it, run with no
    /// shell. Without either, `zoe_core::crypt::resolve` reads the
    /// environment: `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND`
    /// or `ZOE_ENCRYPTION_KEY`. The core takes the key as
    /// `Options::encryption_key`: a new store with a key is encrypted, and
    /// a key error raises `zoe.EncryptionKeyError`. A fork takes the key of
    /// its base and reads no source.
    ///
    /// An encrypted store has a plain blob directory for the blobs of ZODB
    /// (ADR 0065, section 8): the storage makes a new directory with the
    /// mode `0700` in `plain_blob_dir`, else in `ZOE_PLAIN_BLOB_DIR`, else
    /// in `XDG_RUNTIME_DIR`, and removes it at the drop of the storage, not
    /// at the close. First it removes each directory there that a storage
    /// which crashed left. Without a place for it, the open of a store with
    /// blob records raises `StorageError`, which names `plain-blob-dir`.
    /// `loadBlob` gives a plain copy there, and so does `storeBlob` for the
    /// tid of its commit. `plain_blob_cache_size` bounds the copies, in
    /// bytes; `None` is 256 MiB.
    ///
    /// The `catalog_*` arguments give the settings of the catalog mirrors of
    /// the store (ADR 0059), as the `catalog-*` keys of `<zoe>` do. `None`
    /// keeps a default. `catalog_window_tids` and `catalog_rebase_rows` are 1
    /// or more: 0 raises `ValueError`.
    ///
    /// The `embed_*` arguments give the embedding provider of the store
    /// (ADR 0072, section 8), as the `embed-*` keys of `<zoe>` do. Without
    /// any of them, the store has no provider. The open checks them, reads
    /// their files and logs the start line of the provider under the
    /// logger `zoe.storage` before it opens the store; it sends no request.
    /// Keys that do not agree raise `ValueError`, which names the key. A
    /// host that is not a loopback address without `embed_remote`, a key
    /// file that does not read, a model directory that does not read and an
    /// `https` endpoint without certificates raise `StorageError`.
    /// `embed_timeout` is in seconds. `embed_provider="onnx"` needs a build
    /// of the extension with the feature `onnx`.
    ///
    /// The `vector_*` arguments give the vector indexes of the store (ADR
    /// 0073, section 5), as the `vector-*` keys of `<zoe>` do:
    /// `vector_backend` (`"builtin"`, the default), `vector_memory` in
    /// bytes (2 GiB by default) and `vector_graph_rows` (20,000 by
    /// default). A value out of its range raises `ValueError`, and so does
    /// `vector_backend="qdrant"`, a backend of `zoe serve` only.
    ///
    /// A folder that holds a fork (ADR 0063) opens as a fork: the store
    /// reads its base as of the fork tid and writes into the folder only.
    /// `_fork_of` is the private argument of `zoe.Storage.fork`: an open
    /// storage whose store the call forks at its last tid into the new
    /// folder `path` (`Store::fork_to`). With `_durable` false, that fork
    /// syncs no file.
    ///
    /// The open installs the handlers of SIGTERM and SIGHUP that close the
    /// stores of the process, each only when its action is the default
    /// (see `signals`). It starts the thread that logs the events of the
    /// core (see `logs`). When it cut a damaged last entry of the
    /// write-ahead log, it logs the tids of the lost commits at ERROR under
    /// the logger `zoe.storage` before it returns.
    #[new]
    #[pyo3(signature = (
        path, *, read_only = false, lock_timeout = None, blob_dir = None, pack_gc = true,
        pack_retention = 0, pack_step = None, pack_pause = None, compression = None,
        cache_size = None, max_record_size = None,
        max_transaction_size = None, max_blob_size = None, staging_memory = None,
        quota = None, outbox_max_age = None, structural_merges = None,
        structural_merge_classes = None, posting_dicts = None, resolution_log = None,
        conflict_log = None, conflict_log_size = None, catalog_memory = None,
        catalog_window_tids = None, catalog_window_seconds = None, catalog_rebase_rows = None,
        catalog_wait = None, encryption_key_file = None, encryption_key_command = None,
        plain_blob_dir = None, plain_blob_cache_size = None, embed_provider = None,
        embed_model = None, embed_endpoint = None, embed_request_model = None,
        embed_token_file = None, embed_remote = None, embed_tls_ca = None, embed_batch = None,
        embed_request_bytes = None, embed_concurrency = None, embed_timeout = None,
        embed_retries = None, embed_model_dir = None, embed_threads = None,
        embed_pooling = None, embed_query_prefix = None, embed_passage_prefix = None,
        embed_max_tokens = None, embed_dimension = None, vector_backend = None, vector_memory = None,
        vector_graph_rows = None, _fork_of = None, _durable = true
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        read_only: bool,
        lock_timeout: Option<f64>,
        blob_dir: Option<PathBuf>,
        pack_gc: bool,
        pack_retention: i64,
        pack_step: Option<Bound<'_, PyInt>>,
        pack_pause: Option<Bound<'_, PyInt>>,
        compression: Option<&str>,
        cache_size: Option<u64>,
        max_record_size: Option<u64>,
        max_transaction_size: Option<u64>,
        max_blob_size: Option<u64>,
        staging_memory: Option<u64>,
        quota: Option<u64>,
        outbox_max_age: Option<f64>,
        structural_merges: Option<&str>,
        structural_merge_classes: Option<HashMap<String, String>>,
        posting_dicts: Option<&str>,
        resolution_log: Option<PathBuf>,
        conflict_log: Option<PathBuf>,
        conflict_log_size: Option<u64>,
        catalog_memory: Option<u64>,
        catalog_window_tids: Option<u64>,
        catalog_window_seconds: Option<f64>,
        catalog_rebase_rows: Option<u64>,
        catalog_wait: Option<f64>,
        encryption_key_file: Option<PathBuf>,
        encryption_key_command: Option<String>,
        plain_blob_dir: Option<PathBuf>,
        plain_blob_cache_size: Option<u64>,
        embed_provider: Option<String>,
        embed_model: Option<String>,
        embed_endpoint: Option<String>,
        embed_request_model: Option<String>,
        embed_token_file: Option<PathBuf>,
        embed_remote: Option<bool>,
        embed_tls_ca: Option<PathBuf>,
        embed_batch: Option<Bound<'_, PyInt>>,
        embed_request_bytes: Option<Bound<'_, PyInt>>,
        embed_concurrency: Option<Bound<'_, PyInt>>,
        embed_timeout: Option<f64>,
        embed_retries: Option<Bound<'_, PyInt>>,
        embed_model_dir: Option<PathBuf>,
        embed_threads: Option<Bound<'_, PyInt>>,
        embed_pooling: Option<String>,
        embed_query_prefix: Option<String>,
        embed_passage_prefix: Option<String>,
        embed_max_tokens: Option<Bound<'_, PyInt>>,
        embed_dimension: Option<Bound<'_, PyInt>>,
        vector_backend: Option<String>,
        vector_memory: Option<Bound<'_, PyInt>>,
        vector_graph_rows: Option<Bound<'_, PyInt>>,
        _fork_of: Option<Py<Storage>>,
        _durable: bool,
    ) -> PyResult<Self> {
        let mut catalog_config = catalog_config(
            catalog_memory,
            catalog_window_tids,
            catalog_window_seconds,
            catalog_rebase_rows,
            catalog_wait,
        )?;
        let mut options = Options::default();
        if let Some(text) = structural_merges {
            options.structural_merges.mode = text
                .parse::<Mode>()
                .map_err(|e| PyValueError::new_err(format!("structural_merges: {e}")))?;
        }
        for (class, mode) in structural_merge_classes.unwrap_or_default() {
            let (class, mode) = zoe_core::merge::class_mode(&format!("{class}={mode}"))
                .map_err(|e| PyValueError::new_err(format!("structural_merge_classes: {e}")))?;
            options.structural_merges.classes.insert(class, mode);
        }
        if let Some(text) = posting_dicts {
            options.structural_merges.posting_dicts = text
                .parse::<Mode>()
                .map_err(|e| PyValueError::new_err(format!("posting_dicts: {e}")))?;
        }
        // In-process, the resolution log is the only place where shadow
        // mode says what it found.
        let merges = &options.structural_merges;
        let shadow = merges.mode == Mode::Shadow
            || merges.posting_dicts == Mode::Shadow
            || merges.classes.values().any(|&mode| mode == Mode::Shadow);
        if shadow && resolution_log.is_none() {
            return Err(PyValueError::new_err(
                "shadow mode needs resolution_log: without it, nothing tells what it found",
            ));
        }
        options.structural_merges.resolution_log = resolution_log.is_some();
        let resolution_log = match resolution_log {
            Some(path) => Some(Arc::new(
                ResolutionLog::open(&path).map_err(|error| core(py, error.into()))?,
            )),
            None => None,
        };
        if let Some(text) = compression {
            options.compression = text
                .parse::<Compression>()
                .map_err(|e| PyValueError::new_err(format!("compression {e}")))?;
        }
        if let Some(seconds) = lock_timeout {
            options.lock_timeout = Duration::try_from_secs_f64(seconds).map_err(|_| {
                PyValueError::new_err("lock_timeout is a number of seconds, 0 or more")
            })?;
        }
        if let Some(bytes) = cache_size {
            options.cache_size = Some(
                usize::try_from(bytes)
                    .map_err(|_| PyValueError::new_err("cache_size is too large"))?,
            );
        }
        options.max_record_size = size_limit("max_record_size", max_record_size)?;
        options.max_transaction_size = size_limit("max_transaction_size", max_transaction_size)?;
        options.max_blob_size = size_limit("max_blob_size", max_blob_size)?;
        options.quota = size_limit("quota", quota)?;
        if let Some(seconds) = outbox_max_age {
            options.outbox_max_age = Duration::try_from_secs_f64(seconds).map_err(|_| {
                PyValueError::new_err("outbox_max_age is a number of seconds, 0 or more")
            })?;
        }
        if let Some(bytes) = staging_memory {
            options.staging_memory = usize::try_from(bytes)
                .map_err(|_| PyValueError::new_err("staging_memory is too large"))?;
        }
        options.blob_dir = blob_dir;
        options.pack_gc = pack_gc;
        options.pack_retention = u64::try_from(pack_retention)
            .map_err(|_| PyValueError::new_err("pack_retention is a number of days, 0 or more"))?;
        // A value out of the range raises `ValueError`, also an int that
        // no `u64` holds.
        if let Some(rows) = pack_step {
            let rows = rows
                .extract::<u64>()
                .ok()
                .filter(|&rows| rows > 0)
                .ok_or_else(|| PyValueError::new_err("pack_step is a number of rows, 1 or more"))?;
            options.pack_step = usize::try_from(rows).unwrap_or(usize::MAX);
        }
        if let Some(milliseconds) = pack_pause {
            let longest = MAX_PACK_PAUSE.as_millis();
            let milliseconds = milliseconds
                .extract::<u64>()
                .ok()
                .filter(|&milliseconds| u128::from(milliseconds) <= longest)
                .ok_or_else(|| {
                    PyValueError::new_err(format!(
                        "pack_pause is a number of milliseconds, 0 to {longest}"
                    ))
                })?;
            options.pack_pause = Duration::from_millis(milliseconds);
        }
        // A record holds pickles in plain bytes, so an encrypted store
        // refuses the conflict log (ADR 0068, section 4). A key source
        // refuses it before anything is on disk. A fork reads no key
        // source: the check after the open covers it.
        let conflict_log_size =
            size_limit("conflict_log_size", conflict_log_size)?.unwrap_or(CONFLICT_LOG_SIZE);
        if conflict_log.is_some()
            && _fork_of.is_none()
            && names_a_key(
                encryption_key_file.as_deref(),
                encryption_key_command.as_deref(),
            )
        {
            return Err(PyValueError::new_err(SEALED_CONFLICT_LOG));
        }
        // The provider opens before anything is on disk. Its open sends no
        // request.
        let embedder = embedding::Args {
            provider: embed_provider,
            model: embed_model,
            endpoint: embed_endpoint,
            request_model: embed_request_model,
            token_file: embed_token_file,
            remote: embed_remote,
            tls_ca: embed_tls_ca,
            batch: embed_batch,
            request_bytes: embed_request_bytes,
            concurrency: embed_concurrency,
            timeout: embed_timeout,
            retries: embed_retries,
            model_dir: embed_model_dir,
            threads: embed_threads,
            pooling: embed_pooling,
            query_prefix: embed_query_prefix,
            passage_prefix: embed_passage_prefix,
            max_tokens: embed_max_tokens,
            dimension: embed_dimension,
        }
        .open(py)?
        .map(Arc::new);
        let vector_keys = vector_keys(vector_backend, vector_memory, vector_graph_rows)?;
        let conflict_modes = options.structural_merges.clone();
        let conflict_staging = options.staging_memory;
        let base = match &_fork_of {
            Some(base) => Some(base.get().opened(py)?),
            None => None,
        };
        let bound = plain_blob_cache_size.unwrap_or(plain::DEFAULT_BOUND);
        let log = Watch::new(py)?;
        let mut cut = None;
        let opened = py
            .detach(|| {
                // The key comes before anything on disk: from the file or
                // the command of the arguments, else from the environment
                // (ADR 0065, section 6). A fork takes the key of its base.
                if base.is_none() {
                    options.encryption_key = zoe_core::crypt::resolve(
                        encryption_key_file.as_deref(),
                        encryption_key_command.as_deref(),
                    )?;
                }
                // A read-only storage creates no directory. It does not use
                // the read-only open of the core: it opens the store for
                // writes and takes the exclusive lock.
                if read_only {
                    let blob_parent = match &options.blob_dir {
                        Some(blob_dir) => {
                            std::path::absolute(blob_dir)?.parent().map(Path::to_owned)
                        }
                        None => None,
                    };
                    for dir in std::iter::once(path.clone()).chain(blob_parent) {
                        if !dir.is_dir() {
                            let missing = format!("no directory: {}", dir.display());
                            return Err(io::Error::new(io::ErrorKind::NotFound, missing).into());
                        }
                    }
                }
                // The blob paths that the storage gives do not depend on the
                // current directory.
                let path = std::path::absolute(&path)?;
                let blob_dir = match &options.blob_dir {
                    Some(blob_dir) => Some(std::path::absolute(blob_dir)?),
                    None => None,
                };
                let store = match base {
                    Some(base) => base.fork_to(&path, options, _durable)?,
                    None => Store::open_with(&path, options)?,
                };
                let last = store.last_transaction();
                let path = fs::canonicalize(&path)?;
                cut = store.cut_at_open().map(|tids| (path.clone(), tids));
                let blob_dir = blob_dir.unwrap_or_else(|| path.join("blobs"));
                // A refusal closes the store here, without the GIL.
                let plain = match (store.is_encrypted(), plain::parent(plain_blob_dir)) {
                    (false, _) => Plain::None,
                    (true, Some(parent)) => {
                        if let Some(refusal) = plain::refusal(&parent, &[&path, &blob_dir])? {
                            return Ok(Err(refusal));
                        }
                        Plain::Dir(Arc::new(PlainBlobs::make(&parent, bound)?))
                    }
                    // A fork counts the blob records of its base too.
                    (true, None) if store.has_blobs()? => {
                        return Ok(Err(plain::MISSING.to_owned()));
                    }
                    (true, None) => Plain::Missing,
                };
                Ok::<_, ZoeError>(Ok((store, last, path, blob_dir, plain)))
            })
            .map_err(|error| core(py, error));
        // The open cut the entry also when the storage refuses the store.
        if let Some((path, tids)) = &cut {
            logs::cut_at_open(py, path, *tids);
        }
        let (store, last, path, blob_dir, plain) =
            opened?.map_err(|refusal| errors::storage_failure(py, refusal))?;
        // A read-only storage votes nothing, so it records nothing and
        // opens no file.
        let conflict_log = match conflict_log {
            Some(_) if store.is_encrypted() => {
                py.detach(move || drop((store, plain)));
                return Err(PyValueError::new_err(SEALED_CONFLICT_LOG));
            }
            Some(file) if !read_only => {
                let opened = py.detach(|| {
                    ConflictLog::open(&file, conflict_log_size, conflict_modes, conflict_staging)
                });
                match opened {
                    Ok(log) => Some(Arc::new(log)),
                    Err(error) => {
                        py.detach(move || drop((store, plain)));
                        return Err(core(py, error.into()));
                    }
                }
            }
            _ => None,
        };
        // A read of the outbox gives the messages of the commits whose
        // callback ran.
        let published = Arc::new(Published::new(last));
        let last_published = Arc::clone(&published);
        store.set_published(Arc::new(move || last_published.last()));
        let shared = Arc::new(Shared::new(store, log));
        signals::register(&shared);
        if let Err(error) = signals::install(py) {
            // The table is empty, so `shared` holds no Python reference.
            // The store closes without the GIL.
            py.detach(move || drop(shared));
            return Err(error);
        }
        // The text indexes of the catalogs live in `text/` of the store
        // directory. A read-only storage writes nothing there.
        catalog_config.text = zoe_catalog::text::TextConfig {
            dir: Some(path.clone()),
            read_only,
        };
        // The vector indexes of the catalogs live in `vectors/` of the
        // store directory (ADR 0073, section 4). A read-only storage writes
        // nothing there.
        let mut holder = vector_keys.holder();
        holder.dir = Some(path.clone());
        holder.read_only = read_only;
        catalog_config.vectors = Some(holder);
        // The follower of the vectors starts with the mirrors, in their
        // thread, when the store has a provider (ADR 0071, section 6).
        let vector_lines = Arc::default();
        catalog_config.follower = vectors::config(embedder.as_ref(), read_only, &vector_lines);
        let storage = Self {
            shared,
            path: path.to_string_lossy().into_owned(),
            blob_dir,
            plain: Mutex::new(plain),
            read_only,
            published,
            sweeper: Mutex::new(None),
            dropped: Arc::default(),
            resolution_log,
            conflict_log,
            server_writes: AtomicBool::new(false),
            catalog: Mutex::new(None),
            catalog_config,
            embedder,
            vector_lines,
        };
        let store = storage.opened(py)?;
        let (ephemeral, registered) = py.detach(move || {
            let ephemeral = store.has_ephemeral_namespaces().unwrap_or(false)
                || store.has_outbox().unwrap_or(false)
                || store.has_pack_windows().unwrap_or(false);
            let registered = store
                .kv_scan(Flavour::Durable, zoe_catalog::NAMESPACE, None, None, 1)
                .is_ok_and(|keys| !keys.is_empty());
            (ephemeral, registered)
        });
        if ephemeral {
            storage.start_sweeper(py);
        }
        if registered {
            storage.start_catalog(py);
        }
        Ok(storage)
    }

    /// Return the name of the storage: the path of its directory.
    #[pyo3(name = "getName")]
    fn get_name(&self) -> &str {
        &self.path
    }

    /// Return a key that orders storages in a two-phase commit. It is
    /// unique per directory.
    #[pyo3(name = "sortKey")]
    fn sort_key(&self) -> &str {
        &self.path
    }

    /// Return the size of the files of the store directory, in bytes.
    #[pyo3(name = "getSize")]
    fn get_size(&self, py: Python<'_>) -> PyResult<u64> {
        Ok(py.detach(|| directory_size(Path::new(&self.path)))?)
    }

    /// Return the object count of the store: the oids that have a record,
    /// a deletion included, as the `len()` of FileStorage. A closed
    /// storage gives 0, so that the truth value of a storage never raises.
    fn __len__(&self, py: Python<'_>) -> usize {
        let Ok(store) = self.opened(py) else {
            return 0;
        };
        // The reference drops without the GIL, as in every other call.
        let count = py.detach(move || store.object_count());
        usize::try_from(count.unwrap_or(0)).unwrap_or(usize::MAX)
    }

    #[pyo3(name = "isReadOnly")]
    fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Return the last tid that ZODB can see: the tid of the last commit
    /// whose `tpc_finish` callback ran.
    #[pyo3(name = "lastTransaction")]
    fn last_transaction<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let store = self.opened(py)?;
        let tid = py.detach(move || self.published.wait_for(store.last_transaction()));
        Ok(p64(py, tid.0))
    }

    /// Return a new oid.
    fn new_oid<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        self.writable(py)?;
        let store = self.opened(py)?;
        let oid = py
            .detach(move || store.new_oid())
            .map_err(|e| core(py, e))?;
        Ok(p64(py, oid.0))
    }

    /// Return the current pickle of `oid` and its serial.
    #[pyo3(signature = (oid, version = None))]
    fn load<'py>(
        &self,
        py: Python<'py>,
        oid: &Bound<'py, PyAny>,
        version: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)> {
        let _ = version;
        let oid = Oid(u64_of(oid)?);
        let store = self.opened(py)?;
        let (data, serial) = py
            .detach(move || store.load(oid))
            .map_err(|e| core(py, e))?;
        Ok((PyBytes::new(py, &data), p64(py, serial.0)))
    }

    /// Return the record of `oid` that was current before `tid`: its
    /// pickle, its serial and the serial of the next record. Return `None`
    /// when `oid` has no record before `tid`.
    #[pyo3(name = "loadBefore")]
    fn load_before<'py>(
        &self,
        py: Python<'py>,
        oid: &Bound<'py, PyAny>,
        tid: &Bound<'py, PyAny>,
    ) -> PyResult<Option<LoadedRow<'py>>> {
        let (oid, tid) = (Oid(u64_of(oid)?), Tid(u64_of(tid)?));
        let store = self.opened(py)?;
        let (record, store) = py
            .detach(move || {
                let record = store.load_before_held(oid, tid)?;
                // A held pickle keeps the database open, and the close of the
                // database writes to its file. So the share of the store,
                // which holds the lock of the directory, drops after it.
                let held = record.as_ref().is_some_and(|record| record.data.is_held());
                Ok((record, held.then_some(store)))
            })
            .map_err(|e| core(py, e))?;
        let row = record.as_ref().map(|record| {
            (
                PyBytes::new(py, &record.data),
                p64(py, record.serial.0),
                record.next.map(|next| p64(py, next.0)),
            )
        });
        if let Some(store) = store {
            py.detach(move || {
                drop(record);
                drop(store);
            });
        }
        Ok(row)
    }

    /// Return the pickle that the transaction `serial` wrote for `oid`.
    #[pyo3(name = "loadSerial")]
    fn load_serial<'py>(
        &self,
        py: Python<'py>,
        oid: &Bound<'py, PyAny>,
        serial: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let (oid, serial) = (Oid(u64_of(oid)?), Tid(u64_of(serial)?));
        let store = self.opened(py)?;
        let data = py
            .detach(move || store.load_serial(oid, serial))
            .map_err(|e| core(py, e))?;
        Ok(PyBytes::new(py, &data))
    }

    /// Return at most `size` entries of the history of `oid`, newest
    /// first, as tuples of the tid, the user name, the description and the
    /// size of the pickle. The entries are the records of `oid` and its
    /// kept revisions (`Store::history`). `zoe.storage.Storage.history`
    /// makes the dictionaries of ZODB.
    #[pyo3(name = "_history")]
    fn history<'py>(
        &self,
        py: Python<'py>,
        oid: &Bound<'py, PyAny>,
        size: usize,
    ) -> PyResult<Vec<HistoryRow<'py>>> {
        let oid = Oid(u64_of(oid)?);
        let store = self.opened(py)?;
        let entries = py
            .detach(move || store.history(oid, size))
            .map_err(|e| core(py, e))?;
        Ok(entries
            .into_iter()
            .map(|entry| {
                (
                    p64(py, entry.tid.0),
                    PyBytes::new(py, &entry.user),
                    PyBytes::new(py, &entry.description),
                    entry.size,
                )
            })
            .collect())
    }

    /// Return an iterator over the transactions from `start` to `stop`,
    /// both included, in tid order. `None` leaves a bound open. Each item
    /// is a tuple of the tid, the user name, the description, the pickled
    /// extension and the records. Each record is a tuple of the oid, the
    /// tid and the pickle, which is `None` for a deletion.
    /// `zoe.storage.Storage.iterator` makes the records of ZODB.
    ///
    /// The iterator stops at the last tid at the time of this call. It
    /// holds one transaction and a slice of tids at a time, whatever the
    /// length of the range.
    #[pyo3(name = "_iterator", signature = (start = None, stop = None))]
    fn iterator(
        &self,
        py: Python<'_>,
        start: Option<&Bound<'_, PyAny>>,
        stop: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Transactions> {
        let start = start.map(u64_of).transpose()?.map(Tid);
        let stop = stop.map(u64_of).transpose()?.map(Tid);
        let store = self.opened(py)?;
        let owned = Arc::downgrade(&store.0);
        let transactions = py
            .detach(move || store.iterator(start, stop))
            .map_err(|e| core(py, e))?;
        Ok(Transactions {
            transactions: Mutex::new(transactions),
            store: owned,
        })
    }

    /// Return the current record of the first object at or after the oid
    /// `next`, and the next oid that has a current record: a tuple of the
    /// oid, the serial, the pickle and the next oid. The next oid is `None`
    /// at the end. `None` starts at the first oid. A deleted object has no
    /// current record. Raise `ValueError` when no object at or after `next`
    /// has one, as FileStorage does.
    #[pyo3(signature = (next = None))]
    fn record_iternext<'py>(
        &self,
        py: Python<'py>,
        next: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<CurrentRow<'py>> {
        let next = next.map(u64_of).transpose()?.map(Oid);
        let store = self.opened(py)?;
        let record = py
            .detach(move || store.record_iternext(next))
            .map_err(|e| core(py, e))?
            .ok_or_else(|| PyValueError::new_err("no object at or after the oid"))?;
        Ok((
            p64(py, record.oid.0),
            p64(py, record.tid.0),
            PyBytes::new(py, &record.data),
            record.next.map(|oid| p64(py, oid.0)),
        ))
    }

    /// Pack the store at `tid`: remove the records that no reader at or
    /// after `tid` needs, with their blob files. `zoe.storage.Storage.pack`
    /// gives the tid of the pack time.
    ///
    /// A storage opened with `pack_gc` false keeps the objects that no
    /// reader can reach, except an object whose newest record at or before
    /// `tid` is a deletion.
    ///
    /// The pack runs in steps of `pack_step` rows, with a pause of
    /// `pack_pause` after each. The whole pack runs without the GIL. Other
    /// threads read and commit while it runs. The pack takes no per-OID
    /// lock. A second pack waits for the first. A read-only storage refuses
    /// the pack.
    #[pyo3(name = "_pack")]
    fn pack(&self, py: Python<'_>, tid: &Bound<'_, PyAny>) -> PyResult<()> {
        self.writable(py)?;
        let tid = Tid(u64_of(tid)?);
        let store = self.opened(py)?;
        let report = py
            .detach(move || store.pack(tid))
            .map_err(|error| errors::pack_failure(py, error))?;
        // The sweep steps close the window that the pack opened.
        if report.window.is_some() {
            self.start_sweeper(py);
        }
        Ok(())
    }

    /// Raise the pack watermark of the store to `tid`, the tid of the last
    /// transaction with the status `"p"` that a copy committed. The call
    /// never lowers the watermark. `tid` must not be after the last tid.
    ///
    /// `zoe.storage.Storage.copyTransactionsFrom` calls it once for the
    /// whole copy. No pack of the store runs at the same time.
    #[pyo3(name = "_restore_pack_watermark")]
    fn restore_pack_watermark(&self, py: Python<'_>, tid: &Bound<'_, PyAny>) -> PyResult<()> {
        self.writable(py)?;
        let tid = Tid(u64_of(tid)?);
        let store = self.opened(py)?;
        py.detach(move || store.restore_pack_watermark(tid))
            .map_err(|e| core(py, e))
    }

    /// Return the sequence `name` of the store. Its `next()` gives values
    /// that are unique and strictly increasing per store and per name.
    fn sequence(slf: &Bound<'_, Self>, name: String) -> PyResult<Sequence> {
        slf.get().check_open(slf.py())?;
        Ok(Sequence::new(slf.clone().unbind(), name))
    }

    /// Return the value of `key` in the namespace `name` of `flavour`,
    /// `"ephemeral"` or `"durable"`, as bytes, or `None` when the key has
    /// no value or is expired.
    ///
    /// The read gives the last committed value, not the value at the
    /// snapshot of a connection: the namespaces keep no history. A bad
    /// name or key raises `ValueError`. A row that fails its checksum
    /// raises `StorageSystemError`.
    fn kv_get<'py>(
        &self,
        py: Python<'py>,
        flavour: &str,
        name: &str,
        key: &[u8],
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let flavour = kv::flavour(flavour)?;
        let store = self.opened(py)?;
        let value = py
            .detach(move || store.kv_get(flavour, name, key))
            .map_err(|e| core(py, e))?;
        Ok(value.map(|value| PyBytes::new(py, &value)))
    }

    /// Return the pairs `(key, value)` of the namespace `name` of
    /// `flavour`, in the byte order of the keys, from `start` (included) to
    /// `stop` (excluded). `None` is an open end. The list holds at most
    /// `limit` pairs, and at most 1,000, without the expired keys. A
    /// `limit` below 1 raises `ValueError`.
    #[pyo3(signature = (flavour, name, start = None, stop = None, limit = 1000))]
    fn kv_scan<'py>(
        &self,
        py: Python<'py>,
        flavour: &str,
        name: &str,
        start: Option<&[u8]>,
        stop: Option<&[u8]>,
        limit: i64,
    ) -> PyResult<Vec<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)>> {
        let flavour = kv::flavour(flavour)?;
        let limit = usize::try_from(limit)
            .map_err(|_| PyValueError::new_err("the limit of a scan is less than 1"))?;
        let store = self.opened(py)?;
        let pairs = py
            .detach(move || store.kv_scan(flavour, name, start, stop, limit))
            .map_err(|e| core(py, e))?;
        Ok(pairs
            .iter()
            .map(|(key, value)| (PyBytes::new(py, key), PyBytes::new(py, value)))
            .collect())
    }

    /// Tell if the storage has KV namespaces: a `zoe.Storage` always has.
    fn kv_supported(&self) -> bool {
        true
    }

    /// Return the generation of the durable namespace `name`, as the 8
    /// bytes of a tid: the tid of the last commit that wrote it, or 8 zero
    /// bytes before the first one. A cache of the namespace stays valid
    /// while its generation stays the same.
    fn kv_generation<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyBytes>> {
        let store = self.opened(py)?;
        let tid = py
            .detach(move || store.kv_generation(name))
            .map_err(|e| core(py, e))?;
        Ok(p64(py, tid.0))
    }

    /// Stage a write of `value` for `key` in the namespace `name` of
    /// `flavour` in `transaction`, with the rules of `store`. An ephemeral
    /// key needs `ttl`, an int or a float of seconds, more than 0 and at
    /// most 2^32 - 1; a durable key takes `None`. The write commits with
    /// the transaction, takes no lock, and the commit with the later tid
    /// wins. A bad name, key or TTL raises `ValueError`. A read-only
    /// storage refuses the call.
    #[allow(clippy::too_many_arguments)]
    fn kv_set(
        &self,
        py: Python<'_>,
        flavour: &str,
        name: &str,
        key: &[u8],
        value: &[u8],
        ttl: &Bound<'_, PyAny>,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let flavour = kv::flavour(flavour)?;
        let ttl = kv::ttl(ttl)?;
        self.stage_kv(py, transaction, |txn| {
            Ok(txn.kv_set(flavour, name, key, value, ttl)?)
        })?;
        if flavour == Flavour::Ephemeral {
            self.start_sweeper(py);
        }
        if flavour == Flavour::Durable && name == zoe_catalog::NAMESPACE {
            self.start_catalog(py);
        }
        Ok(())
    }

    /// Stage a delete of `key` in the namespace `name` of `flavour` in
    /// `transaction`, with the rules of `kv_set`. A delete of a key that
    /// has no value does nothing.
    fn kv_delete(
        &self,
        py: Python<'_>,
        flavour: &str,
        name: &str,
        key: &[u8],
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let flavour = kv::flavour(flavour)?;
        self.stage_kv(
            py,
            transaction,
            |txn| Ok(txn.kv_delete(flavour, name, key)?),
        )
    }

    /// Put `value` under `(oid, tid, kind, name)`, outside any transaction
    /// (ADR 0064). `oid` and `tid` are 8 bytes, `kind` is a str, `name`
    /// and `value` are bytes. `keep` is the retention of the kind in
    /// seconds, an int of 0 or more, or `None`. The put takes no lock,
    /// sends no invalidation and makes no vote fail. A record that the
    /// store does not hold, or holds as a deletion, raises `ValueError`,
    /// and so does a name that is not UTF-8. A read-only storage raises
    /// `ReadOnlyError`. The call releases the GIL.
    #[pyo3(signature = (oid, tid, kind, name, value, keep = None))]
    #[allow(clippy::too_many_arguments)]
    fn derivation_put(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        tid: &Bound<'_, PyAny>,
        kind: &str,
        name: &[u8],
        value: &[u8],
        keep: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        self.writable(py)?;
        let (oid, tid) = (Oid(u64_of(oid)?), Tid(u64_of(tid)?));
        let (name, keep) = (derivation::name(name)?, derivation::keep(keep)?);
        let store = self.opened(py)?;
        py.detach(move || {
            store.derivation_put(oid, tid, kind, name, value, keep.map(Duration::from_secs))
        })
        .map_err(|e| core(py, e))?;
        // The sweep steps make the put durable.
        self.start_sweeper(py);
        Ok(())
    }

    /// Return the value under `(oid, tid, kind, name)` as bytes, or `None`.
    /// A damaged value raises `zoe.storage.CorruptDerivation`, never
    /// `None`. The call releases the GIL.
    fn derivation_get<'py>(
        &self,
        py: Python<'py>,
        oid: &Bound<'_, PyAny>,
        tid: &Bound<'_, PyAny>,
        kind: &str,
        name: &[u8],
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let (oid, tid) = (Oid(u64_of(oid)?), Tid(u64_of(tid)?));
        let name = derivation::name(name)?;
        let store = self.opened(py)?;
        let value = py
            .detach(move || store.derivation_get(oid, tid, kind, name))
            .map_err(|e| core(py, e))?;
        Ok(value.map(|value| PyBytes::new(py, &value)))
    }

    /// Return the values of `oid` and `kind`, of all the records of `oid`:
    /// a list of `(tid, name, length)`, with `tid` and `name` as bytes,
    /// newest tid first, at most 1,000. The call releases the GIL.
    fn derivation_list<'py>(
        &self,
        py: Python<'py>,
        oid: &Bound<'_, PyAny>,
        kind: &str,
    ) -> PyResult<derivation::Listed<'py>> {
        let oid = Oid(u64_of(oid)?);
        let store = self.opened(py)?;
        let values = py
            .detach(move || store.derivation_list(oid, kind))
            .map_err(|e| core(py, e))?;
        Ok(values
            .iter()
            .map(|value| {
                let name = PyBytes::new(py, value.name.as_bytes());
                (p64(py, value.tid.0), name, value.length)
            })
            .collect())
    }

    /// Remove the value under `(oid, tid, kind, name)`. A key without a
    /// value changes nothing. A read-only storage raises `ReadOnlyError`.
    /// The call releases the GIL.
    fn derivation_delete(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        tid: &Bound<'_, PyAny>,
        kind: &str,
        name: &[u8],
    ) -> PyResult<()> {
        self.writable(py)?;
        let (oid, tid) = (Oid(u64_of(oid)?), Tid(u64_of(tid)?));
        let name = derivation::name(name)?;
        let store = self.opened(py)?;
        py.detach(move || store.derivation_delete(oid, tid, kind, name))
            .map_err(|e| core(py, e))
    }

    /// Remove at most `limit` values of `kind` in the whole store, and
    /// return the number that it removed. Call it again until it returns
    /// 0. A negative `limit` raises `ValueError`. A read-only storage
    /// raises `ReadOnlyError`. The call releases the GIL.
    #[pyo3(signature = (kind, limit = 1000))]
    fn derivation_drop(&self, py: Python<'_>, kind: &str, limit: i64) -> PyResult<u64> {
        self.writable(py)?;
        let limit = usize::try_from(derivation::limit(limit)?).unwrap_or(usize::MAX);
        let store = self.opened(py)?;
        py.detach(move || store.derivation_drop(kind, limit))
            .map_err(|e| core(py, e))
    }

    /// Tell if the storage has derivations: a `zoe.Storage` always has.
    fn derivations_supported(&self) -> bool {
        true
    }

    /// Stage the message `payload` on `topic` in `transaction`, with the
    /// rules of `kv_set` (ADR 0064, section 1). `topic` is the UTF-8 bytes
    /// of a text of 1 to 255 bytes, and `payload` bytes of at most 1 MiB.
    /// The message commits or aborts with the transaction, takes no lock,
    /// and keeps the order of the calls. A transaction stages at most 1,000
    /// messages and 1 MiB of payloads in all: the message past either bound
    /// raises `StorageError` and stages nothing. A bad topic or payload
    /// raises `ValueError`. A read-only storage refuses the call. The first
    /// message starts the thread of the sweep steps, which removes the
    /// messages that every live consumer passed.
    fn outbox_put(
        &self,
        py: Python<'_>,
        topic: &[u8],
        payload: &[u8],
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.log_dropped(py);
        let topic = outbox::topic(topic)?;
        self.stage_kv(py, transaction, |txn| Ok(txn.outbox_put(topic, payload)?))?;
        self.start_sweeper(py);
        Ok(())
    }

    /// Mark the revision of `oid` at `tid` for `owner` in `transaction`,
    /// so that a pack keeps it (ADR 0066, section 7). `tid` is 8 bytes, or
    /// `None` for the record that the transaction writes for `oid`. The
    /// vote raises `POSKeyError` when the revision is not there. An owner
    /// of 0 or of more than 255 bytes raises `ValueError`, and a read-only
    /// storage `ReadOnlyError`.
    fn keep_revision(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        tid: &Bound<'_, PyAny>,
        owner: &str,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let oid = Oid(u64_of(oid)?);
        let tid = if tid.is_none() {
            None
        } else {
            Some(Tid(u64_of(tid)?))
        };
        self.stage_kv(py, transaction, |txn| Ok(txn.keep(oid, tid, owner)?))
    }

    /// Remove the mark of `owner` on the revision of `oid` at `tid` in
    /// `transaction`, with the rules of `keep_revision`. `tid` is 8 bytes.
    /// A mark that is not there is no error.
    fn release_revision(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        tid: &Bound<'_, PyAny>,
        owner: &str,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let (oid, tid) = (Oid(u64_of(oid)?), Tid(u64_of(tid)?));
        self.stage_kv(py, transaction, |txn| Ok(txn.release(oid, tid, owner)?))
    }

    /// Subscribe the consumer `consumer` to `topic`, both the UTF-8 bytes
    /// of their text, and return its position as 8 bytes (ADR 0064,
    /// section 2). A new consumer starts at the last published tid. A live
    /// consumer keeps its position. A dropped consumer becomes live again at
    /// the last published tid, and the call logs one warning under the
    /// logger `zoe.storage`. A read-only storage raises `ReadOnlyError`.
    /// The call releases the GIL.
    fn outbox_subscribe<'py>(
        &self,
        py: Python<'py>,
        topic: &[u8],
        consumer: &[u8],
    ) -> PyResult<Bound<'py, PyBytes>> {
        self.log_dropped(py);
        self.writable(py)?;
        let (topic, consumer) = (outbox::topic(topic)?, outbox::consumer(consumer)?);
        let store = self.opened(py)?;
        let subscribed = py
            .detach(move || store.outbox_subscribe(topic, consumer))
            .map_err(|e| core(py, e))?;
        if subscribed.revived {
            outbox::log_revived(py, &self.path, topic, consumer);
        }
        Ok(p64(py, subscribed.position.0))
    }

    /// Return the messages of `topic` after `after`, 8 bytes, or after the
    /// position of `consumer` when `after` is `None`: a list of `(tid,
    /// index, payload)`, with `tid` and `payload` as bytes, in commit order,
    /// in whole transactions only. It gives the messages of the first
    /// transaction whole, also when they pass `limit`, then the messages of
    /// each next transaction while the count stays at or below `limit` and
    /// 1,000, and the payloads at or below 1 MiB. A read gives the messages
    /// of the published commits only, does not wait and does not move the
    /// position. An unknown
    /// consumer raises `ValueError`, and a dropped one
    /// `zoe.storage.ConsumerDropped`. The call releases the GIL.
    #[pyo3(signature = (topic, consumer, after = None, limit = 1000))]
    fn outbox_read<'py>(
        &self,
        py: Python<'py>,
        topic: &[u8],
        consumer: &[u8],
        after: Option<&Bound<'_, PyAny>>,
        limit: i64,
    ) -> PyResult<outbox::Read<'py>> {
        self.log_dropped(py);
        let (topic, consumer) = (outbox::topic(topic)?, outbox::consumer(consumer)?);
        let after = outbox::after(after)?;
        let limit = usize::try_from(outbox::limit(limit)?).unwrap_or(usize::MAX);
        let store = self.opened(py)?;
        let messages = py
            .detach(move || store.outbox_read(topic, consumer, after, limit))
            .map_err(|e| core(py, e))?;
        let messages = messages
            .into_iter()
            .map(|message| (message.tid, message.index, message.payload))
            .collect();
        Ok(outbox::read(py, messages))
    }

    /// Move the position of `consumer` of `topic` to `tid`, 8 bytes, when
    /// `tid` is after it, and return the position. The position never goes
    /// back. A `tid` after the last published tid raises `ValueError`. The
    /// write is durable when the call returns. A read-only storage raises
    /// `ReadOnlyError`. The call releases the GIL.
    fn outbox_acknowledge<'py>(
        &self,
        py: Python<'py>,
        topic: &[u8],
        consumer: &[u8],
        tid: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        self.log_dropped(py);
        self.writable(py)?;
        let (topic, consumer) = (outbox::topic(topic)?, outbox::consumer(consumer)?);
        let tid = Tid(u64_of(tid)?);
        let store = self.opened(py)?;
        let position = py
            .detach(move || store.outbox_acknowledge(topic, consumer, tid))
            .map_err(|e| core(py, e))?;
        Ok(p64(py, position.0))
    }

    /// Remove the consumer `consumer` of `topic`. A consumer that does not
    /// exist changes nothing. A read-only storage raises `ReadOnlyError`.
    /// The call releases the GIL.
    fn outbox_unsubscribe(&self, py: Python<'_>, topic: &[u8], consumer: &[u8]) -> PyResult<()> {
        self.log_dropped(py);
        self.writable(py)?;
        let (topic, consumer) = (outbox::topic(topic)?, outbox::consumer(consumer)?);
        let store = self.opened(py)?;
        py.detach(move || store.outbox_unsubscribe(topic, consumer))
            .map(drop)
            .map_err(|e| core(py, e))
    }

    /// Tell if the storage has the outbox: a `zoe.Storage` always has.
    fn outbox_supported(&self) -> bool {
        true
    }

    /// Answer the catalog query `plan` on the catalog whose `Catalog`
    /// object has the oid `catalog`, as of the snapshot that ends before
    /// `tid`, as the tid of `loadBefore` (ADR 0059, section 9). `catalog`
    /// and `tid` are 8 bytes, and `plan` is a dict in the form of section
    /// 8. The reply is a dict: `r`, the rids as a list of ints, `n`, `a`,
    /// `rows` and `paths`; or `f`, the reason of a fallback, and `why`.
    /// `rows` holds the cells of the columns `cols` of the plan for each of
    /// the first `rn` rids, as Python values, or `None`. `overlay` is
    /// `None`, or the transaction overlay: a list of `(oid, pickle)` pairs
    /// of bytes, the records that the transaction changed, which the mirror
    /// reads over the version at `tid` for this query only. A plan or an
    /// overlay of another form raises `ValueError`. A key or a kind of
    /// clause that the mirror does not know gives the reason `plan`, and a
    /// record of the overlay that the mirror cannot read the reason
    /// `overlay`. The call releases the GIL.
    #[pyo3(signature = (catalog, tid, plan, overlay = None))]
    fn catalog_query<'py>(
        &self,
        py: Python<'py>,
        catalog: &[u8],
        tid: &[u8],
        plan: &Bound<'py, PyAny>,
        overlay: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let oid = catalog::p64("catalog", catalog)?;
        let before = catalog::p64("tid", tid)?;
        let plan = catalog::wire(plan)?;
        let records = catalog::overlay(overlay)?;
        self.check_open(py)?;
        let Some(mirrors) = self.mirrors() else {
            // The plan comes first, as on the path of the mirrors: a
            // malformed plan raises, an unknown key gives `plan`.
            let fallback = match zoe_catalog::decode_ordered(&plan) {
                Err(zoe_catalog::PlanError::Malformed(why)) => {
                    return Err(PyValueError::new_err(why));
                }
                Err(zoe_catalog::PlanError::Unknown(why)) => {
                    zoe_catalog::Fallback::new(zoe_catalog::Reason::Plan, why)
                }
                Ok(_) => zoe_catalog::Fallback::new(
                    zoe_catalog::Reason::NotRegistered,
                    "the store has no registration key",
                ),
            };
            return catalog::reply(py, tid, Err(fallback));
        };
        let (answer, events) = py.detach(|| {
            let query = zoe_catalog::split(plan).and_then(|p| p.query(oid, before, records));
            let answer = query.map(|query| mirrors.answer_read(query));
            (answer, mirrors.take_events())
        });
        catalog::log(py, events);
        match answer {
            Ok(answer) => catalog::reply(py, tid, answer),
            Err(why) => Err(PyValueError::new_err(why)),
        }
    }

    /// Tell if the storage serves `catalog_query`: a `zoe.Storage` always
    /// does.
    fn catalog_supported(&self) -> bool {
        true
    }

    /// Stage the text `text` in `language` of the document `rid` in the
    /// text index `index` of the catalog `catalog`, in `transaction` (ADR
    /// 0060, section 8). `catalog` and `before` are 8 bytes; `before` is the
    /// snapshot of the transaction, exclusive. The vote checks the delta. A
    /// bad index id, language or rid raises `ValueError`; a delta over a
    /// limit `StorageError`. The call keeps the GIL when no other call uses
    /// the transaction.
    #[allow(clippy::too_many_arguments)]
    fn text_set(
        &self,
        py: Python<'_>,
        catalog: &[u8],
        index: &str,
        rid: &Bound<'_, PyAny>,
        language: &str,
        text: &str,
        before: &[u8],
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let oid = Oid(catalog::p64("catalog", catalog)?);
        let rid = crate::text::rid(rid)?;
        let before = Tid(catalog::p64("before", before)?);
        self.stage_kv(py, transaction, |txn| {
            Ok(txn.text_set(oid, index, rid, language, text, before)?)
        })
    }

    /// Stage an unindex of `rid` in the text index `index` of `catalog`, in
    /// `transaction`, with the rules of `text_set`.
    fn text_unindex(
        &self,
        py: Python<'_>,
        catalog: &[u8],
        index: &str,
        rid: &Bound<'_, PyAny>,
        before: &[u8],
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let oid = Oid(catalog::p64("catalog", catalog)?);
        let rid = crate::text::rid(rid)?;
        let before = Tid(catalog::p64("before", before)?);
        self.stage_kv(py, transaction, |txn| {
            Ok(txn.text_unindex(oid, index, rid, before)?)
        })
    }

    /// Stage a clear delta of the text index `index` of `catalog`, in
    /// `transaction`, with the rules of `text_set`.
    fn text_clear(
        &self,
        py: Python<'_>,
        catalog: &[u8],
        index: &str,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let oid = Oid(catalog::p64("catalog", catalog)?);
        self.stage_kv(py, transaction, |txn| Ok(txn.text_clear(oid, index)?))
    }

    /// Answer the text clause `clause`, a dict in the form of ADR 0060,
    /// section 12, without `k`, on the text index of `catalog`, as of the
    /// snapshot that ends before `tid`. `filter` is `None` or the rids of
    /// the result set. The reply is a dict: `tid`, `r`, every hit in the
    /// filter in rid order, and `sc`, its integer score. The errors of the
    /// clause raise: `Unavailable`, `ReadConflictError` or
    /// `StorageSystemError`. A clause of another form raises `ValueError`.
    /// The call releases the GIL.
    #[pyo3(signature = (catalog, tid, clause, filter=None))]
    fn text_query<'py>(
        &self,
        py: Python<'py>,
        catalog: &[u8],
        tid: &[u8],
        clause: &Bound<'py, PyAny>,
        filter: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let oid = catalog::p64("catalog", catalog)?;
        let before = catalog::p64("tid", tid)?;
        let clause = catalog::wire(clause)?;
        let filter = crate::text::filter(filter)?;
        let store = self.opened(py)?;
        let mirrors = self.mirrors();
        let answer = py.detach(|| {
            let texts = mirrors.as_ref().and_then(|m| m.texts());
            zoe_catalog::text::engine::text_query(texts, &store, oid, before, &clause, &filter)
        });
        py.detach(move || drop(store));
        match answer {
            Ok(Ok(hits)) => crate::text::hits(py, tid, &hits),
            Ok(Err(error)) => Err(crate::text::error(py, &error)),
            Err(error) => Err(crate::text::call_error(py, error)),
        }
    }

    /// Give the documents of the text index `index` of `catalog` at the
    /// snapshot before `tid`, the distinct words of the index at its tid,
    /// and the language and the live text of `rid` at the snapshot, as a
    /// dict: `tid`, `docs`, `words`, `lang` and `text`. The errors raise as
    /// for `text_query`. The call releases the GIL.
    #[pyo3(signature = (catalog, index, tid, rid=None))]
    fn text_info<'py>(
        &self,
        py: Python<'py>,
        catalog: &[u8],
        index: &str,
        tid: &[u8],
        rid: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let oid = catalog::p64("catalog", catalog)?;
        let before = catalog::p64("tid", tid)?;
        let rid = rid
            .filter(|r| !r.is_none())
            .map(crate::text::rid)
            .transpose()?
            .map(i64::from);
        let store = self.opened(py)?;
        let mirrors = self.mirrors();
        let answer = py.detach(|| {
            let texts = mirrors.as_ref().and_then(|m| m.texts());
            zoe_catalog::text::engine::text_info(texts, &store, oid, index, before, rid)
        });
        py.detach(move || drop(store));
        match answer {
            Ok(Ok(info)) => crate::text::info(py, tid, &info),
            Ok(Err(error)) => Err(crate::text::error(py, &error)),
            Err(error) => Err(crate::text::call_error(py, error)),
        }
    }

    /// Tell if the storage serves the text calls: a `zoe.Storage` always
    /// does.
    fn text_supported(&self) -> bool {
        true
    }

    /// Return the state of the mirror of the catalog `catalog`, 8 bytes, as
    /// a dict, or `None` when the store does not list it. This is a private
    /// hook for the tests.
    #[pyo3(name = "_catalog_status")]
    fn catalog_status<'py>(&self, py: Python<'py>, catalog: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        let oid = catalog::p64("catalog", catalog)?;
        let status = self.mirrors().and_then(|m| py.detach(|| m.status(oid)));
        catalog::status(py, status)
    }

    /// Return the counts of the catalog mirrors of the store (ADR 0059,
    /// section 11) as a dict, and log the events of the mirrors and the
    /// lines of the follower of the vectors. The key `embedding` gives the
    /// counts of the embedding provider (ADR 0072, section 9), or `None`
    /// without a provider. The key `vectors` gives the counts of the
    /// follower of the vectors (ADR 0071, section 11).
    #[pyo3(name = "_catalog_counts")]
    fn catalog_counts<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let mirrors = self.mirrors();
        let found = mirrors
            .as_ref()
            .map(|m| py.detach(|| (m.counts(), m.take_events())));
        let counts = found.map(|(counts, events)| {
            catalog::log(py, events);
            counts
        });
        let dict = catalog::counts(py, counts)?;
        dict.set_item(
            "embedding",
            embedding::counts(py, self.embedder.as_deref())?,
        )?;
        let follower = mirrors
            .as_ref()
            .and_then(|m| m.follower().map(|f| py.detach(|| f.counts())));
        let follower = follower.unwrap_or_else(|| zoe_vectors::follower::Counts {
            off: Some(
                if self.embedder.is_none() {
                    "no embedding provider"
                } else if self.read_only {
                    "a read-only store puts no vector"
                } else {
                    "no catalog is registered in zoe.catalog"
                }
                .to_owned(),
            ),
            ..zoe_vectors::follower::Counts::default()
        });
        dict.set_item("vectors", vectors::counts(py, &follower)?)?;
        vectors::log(py, &self.vector_lines);
        Ok(dict)
    }

    /// Return a new owner of early write-intent locks (ADR 0045). It holds
    /// no lock and no share of the store.
    #[pyo3(name = "_intents")]
    fn intents(&self) -> Intents {
        Intents {
            intents: Mutex::new(None),
        }
    }

    /// Take the early write-intent lock of each oid of `oids`, in ascending
    /// order, for `owner`, and return the current serial of each oid, when
    /// the store holds them all. An owner with locks keeps a share of the
    /// store until `unlock_intent` or the `tpc_begin` that adopts them.
    ///
    /// An oid at or below an oid that `owner` holds raises
    /// `StorageTransactionError` and takes nothing. A wait past the lock
    /// timeout raises `ConflictError`. A read-only storage raises
    /// `ReadOnlyError`.
    #[pyo3(name = "_lock_intent")]
    fn lock_intent<'py>(
        &self,
        py: Python<'py>,
        owner: &Intents,
        oids: Vec<Bound<'py, PyAny>>,
    ) -> PyResult<Vec<Bound<'py, PyBytes>>> {
        self.writable(py)?;
        let oids = oids
            .iter()
            .map(|oid| u64_of(oid).map(Oid))
            .collect::<PyResult<Vec<Oid>>>()?;
        let store = self.opened(py)?;
        let serials = py
            .detach(|| {
                let mut intents = owner.lock();
                let intents = intents.get_or_insert_with(|| IntentLocks::new(store));
                intents.lock(&oids)
            })
            .map_err(|e| core(py, e))?;
        Ok(serials.into_iter().map(|tid| p64(py, tid.0)).collect())
    }

    /// Release every intent lock of `owner`, and its share of the store.
    /// Without locks, do nothing.
    #[pyo3(name = "_unlock_intent")]
    fn unlock_intent(&self, py: Python<'_>, owner: &Intents) {
        py.detach(|| drop(owner.lock().take()));
    }

    /// Begin a two-phase commit of `transaction`. The calling thread
    /// drives it.
    ///
    /// With `tid`, the transaction is a restore transaction: a copy of a
    /// transaction of another storage, which commits under `tid`. It takes
    /// `restoreBlob`. `tid` must be after the last tid of the store.
    ///
    /// `status` is the status of the copied transaction, as ZODB's copy
    /// functions give it: `" "` or `"p"`, as text or bytes. The store keeps
    /// no transaction status. The `"p"` of a restore transaction says that
    /// the last pack of the source is at or after `tid`, so `tpc_finish`
    /// raises the pack watermark to `tid`. Any other status raises
    /// `StorageTransactionError`.
    ///
    /// With `intents`, an owner of early write-intent locks of this
    /// storage, the transaction adopts its locks: the vote counts them as
    /// its own, and the end of the transaction releases them.
    #[pyo3(signature = (transaction, tid = None, status = None, intents = None))]
    fn tpc_begin(
        &self,
        py: Python<'_>,
        transaction: &Bound<'_, PyAny>,
        tid: Option<&Bound<'_, PyAny>>,
        status: Option<&Bound<'_, PyAny>>,
        intents: Option<&Intents>,
    ) -> PyResult<()> {
        self.writable(py)?;
        let key = transaction.as_ptr() as usize;
        let begun = self.table().entries.contains_key(&key);
        if begun {
            return Err(errors::duplicate_transaction(py));
        }
        let packed = status.map(is_packed).transpose()?.unwrap_or(false);
        let tid = tid.map(u64_of).transpose()?.map(Tid);
        let user = text(&transaction.getattr("user")?)?;
        let description = text(&transaction.getattr("description")?)?;
        let extension = text(&transaction.getattr("extension_bytes")?)?;
        // A restore transaction copies a commit: it raises no conflict to
        // record.
        let notes = match &self.conflict_log {
            Some(log) if tid.is_none() => Some(Mutex::new(Notes::new(
                log,
                &self.path,
                read_set_of(transaction),
            ))),
            _ => None,
        };
        let store = self.opened(py)?;
        let server_writes = self.server_writes.load(Ordering::Acquire);
        let txn = py
            .detach(move || {
                let mut txn = match tid {
                    None => Txn::begin(store, &user, &description, &extension),
                    Some(tid) => Txn::begin_restore(store, tid, &user, &description, &extension)?,
                };
                txn.set_server_writes(server_writes);
                // An owner whose lock waits on another thread has no locks
                // to give yet: the transaction begins without them.
                if let Some(owner) = intents
                    && let Ok(mut held) = owner.intents.try_lock()
                    && let Some(held) = held.as_mut()
                {
                    txn.adopt_intents(held)?;
                }
                Ok(txn)
            })
            .map_err(|e| core(py, e))?;
        let entry = Arc::new(Entry::new(
            transaction.clone().unbind(),
            txn,
            notes,
            packed && tid.is_some(),
        ));
        // `close` can run since the store was read. The table refuses the
        // transaction then, so that no transaction keeps the store open
        // after `close`.
        let refused: Option<fn(Python<'_>) -> PyErr> = {
            let mut table = self.table();
            if table.closed {
                Some(errors::closed)
            } else {
                match table.entries.entry(key) {
                    Occupied(_) => Some(errors::duplicate_transaction),
                    Vacant(vacant) => {
                        vacant.insert(Arc::clone(&entry));
                        None
                    }
                }
            }
        };
        match refused {
            None => Ok(()),
            Some(error) => {
                py.detach(|| drop(entry.take()));
                Err(error(py))
            }
        }
    }

    /// Stage a new pickle of `oid` in `transaction`. `serial` is the serial
    /// that the transaction read, or `None` for a new object. A read-only
    /// storage refuses the call.
    fn store(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        serial: &Bound<'_, PyAny>,
        data: &[u8],
        version: &Bound<'_, PyAny>,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.writable(py)?;
        let entry = self.entry(py, transaction)?;
        if version.is_truthy()? {
            return Err(errors::version(py));
        }
        let oid = Oid(u64_of(oid)?);
        let serial = serial_of(serial)?;
        let stage = |txn: &mut SharedTxn| Ok(txn.store(oid, serial, data)?);
        // Staging never waits for a lock that a thread with the GIL needs,
        // and it does not sync. A pickle that spills goes to the spill file
        // with the GIL held. So store keeps the GIL when no other call uses
        // the transaction. A detach at each store would give the GIL to
        // another thread at each object of a commit.
        let staged = match entry.try_with(stage) {
            Some(staged) => staged,
            None => py.detach(|| entry.with(stage)),
        };
        staged.map_err(|failure| failure.into_py(py))
    }

    /// Declare that `transaction` read `oid` at `serial` and depends on it.
    /// The vote fails with `ReadConflictError` if `serial` is stale.
    #[pyo3(name = "checkCurrentSerialInTransaction")]
    fn check_current_serial_in_transaction(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        serial: &Bound<'_, PyAny>,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let entry = self.entry(py, transaction)?;
        let (oid, serial) = (Oid(u64_of(oid)?), Tid(u64_of(serial)?));
        py.detach(|| {
            entry.with(|txn| {
                txn.check_current_serial(oid, serial)?;
                if let Some(notes) = &entry.notes {
                    lock(notes).read_current(oid, serial);
                }
                Ok(())
            })
        })
        .map_err(|failure| failure.into_py(py))
    }

    /// Stage a deletion of `oid` in `transaction`: a record with an empty
    /// pickle. This is `deleteObject` of ZODB's `IExternalGC`. `oldserial`
    /// is the serial that the transaction read. The vote checks it as it
    /// does for `store`: a stale serial raises `ConflictError`, and the
    /// vote never resolves it. After the commit, `load` of `oid` raises
    /// `POSKeyError`, and `loadBefore` still gives the older records until
    /// a pack removes them. A read-only storage refuses the call.
    #[pyo3(name = "deleteObject")]
    fn delete_object(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        oldserial: &Bound<'_, PyAny>,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.writable(py)?;
        let entry = self.entry(py, transaction)?;
        let oid = Oid(u64_of(oid)?);
        let serial = serial_of(oldserial)?;
        py.detach(|| entry.with(|txn| Ok(txn.delete(oid, serial)?)))
            .map_err(|failure| failure.into_py(py))
    }

    /// Stage the undo of the transaction `tid` in `transaction`: for each
    /// oid of `tid`, the state before `tid`. Return the oids of `tid`, and
    /// the conflicts that no tier of the core resolves. Each conflict is a
    /// tuple: the oid, the serial of the current state, the current pickle
    /// and the pickle of the state before `tid`. `zoe.storage.Storage.undo`
    /// resolves them in Python and stores each result over its serial. The
    /// lines of the merges of the undo go to the resolution log when the
    /// call ends, also when it fails; the vote writes only its own.
    ///
    /// An undo that the core refuses raises `UndoError`: a transaction at
    /// or before the last pack, or one that the store does not have, or a
    /// later change that a tier refuses. A read-only storage refuses the
    /// call.
    #[pyo3(name = "_undo")]
    fn undo<'py>(
        &self,
        py: Python<'py>,
        tid: &Bound<'py, PyAny>,
        transaction: &Bound<'py, PyAny>,
    ) -> PyResult<(Vec<Bound<'py, PyBytes>>, Vec<UndoRow<'py>>)> {
        self.writable(py)?;
        let entry = self.entry(py, transaction)?;
        let tid = Tid(u64_of(tid)?);
        let log = self.resolution_log.clone();
        let mut log_failure = None;
        let undone = py.detach(|| {
            entry.with(|txn| {
                let before = txn.undo_resolution_count();
                let undone = txn.undo(tid);
                // The merges of the undo go to the log when it ends, also
                // when it fails: the vote writes only its own.
                if let Some(log) = &log {
                    log_failure = log.write_undo(txn, before..txn.undo_resolution_count());
                }
                Ok(undone?)
            })
        });
        if let Some(error) = log_failure {
            warn_log_failure(py, &error);
        }
        let undone = undone.map_err(|failure: Failure| failure.into_py(py))?;
        let oids = undone.oids.iter().map(|oid| p64(py, oid.0)).collect();
        let conflicts = undone
            .conflicts
            .iter()
            .map(|conflict| {
                (
                    p64(py, conflict.oid.0),
                    p64(py, conflict.serial.0),
                    PyBytes::new(py, &conflict.current),
                    PyBytes::new(py, &conflict.before),
                )
            })
            .collect();
        Ok((oids, conflicts))
    }

    /// Return at most `limit` transactions before the tid `before` that an
    /// undo can undo, newest first: the transactions after the last pack.
    /// `None` starts at the last transaction. Each item is a tuple of the
    /// tid, the user name, the description and the pickled extension.
    /// `zoe.storage.Storage.undoLog` makes the dictionaries of ZODB.
    #[pyo3(name = "_undo_log", signature = (before, limit))]
    fn undo_log<'py>(
        &self,
        py: Python<'py>,
        before: Option<&Bound<'py, PyAny>>,
        limit: usize,
    ) -> PyResult<Vec<UndoLogRow<'py>>> {
        let before = before.map(u64_of).transpose()?.map_or(Tid::MAX, Tid);
        let store = self.opened(py)?;
        let rows = py
            .detach(move || store.undo_log(before, limit))
            .map_err(|e| core(py, e))?;
        Ok(rows
            .into_iter()
            .map(|row| {
                (
                    p64(py, row.tid.0),
                    PyBytes::new(py, &row.user),
                    PyBytes::new(py, &row.description),
                    PyBytes::new(py, &row.extension),
                )
            })
            .collect())
    }

    /// Return the `size` of the entry of the undo log of the transaction
    /// `tid`, whose row of `_undo_log` holds `user`, `description` and
    /// `extension`: the length of the record that FileStorage writes for
    /// the same transaction (`zoe_core::Store::undo_size`). The call reads
    /// each record of the transaction, with the GIL released.
    #[pyo3(name = "_undo_size")]
    fn undo_size(
        &self,
        py: Python<'_>,
        tid: &Bound<'_, PyAny>,
        user: &[u8],
        description: &[u8],
        extension: &[u8],
    ) -> PyResult<u64> {
        let tid = Tid(u64_of(tid)?);
        let store = self.opened(py)?;
        py.detach(move || store.undo_size(tid, user, description, extension))
            .map_err(|e| core(py, e))
    }

    /// Stage a new pickle of `oid` with the blob in the file `blobfilename`.
    /// `serial` is the serial that the transaction read, or `None` for a
    /// new object.
    ///
    /// The storage takes the file. A file of `temporaryDirectory()`, or of
    /// one of its subdirectories, moves into the store by rename, never by
    /// copy. Another file of the store directory or of the blob directory
    /// is refused with `StorageTransactionError`. A file from elsewhere is
    /// copied, then removed. A refused call leaves the file in its place.
    /// An abort removes a file that the transaction took.
    ///
    /// On an encrypted store, the call copies each file into the seal, and
    /// keeps the plain file in the plain blob directory: the commit makes
    /// it the plain copy of the blob at its tid, and an abort removes it.
    ///
    /// `zoe.Storage.storeBlob` moves the file into `temporaryDirectory()`
    /// first, with ZODB's `rename_or_copy_blob`, then calls this method.
    #[pyo3(name = "storeBlob")]
    #[allow(clippy::too_many_arguments)]
    fn store_blob(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        serial: &Bound<'_, PyAny>,
        data: &[u8],
        blobfilename: PathBuf,
        version: &Bound<'_, PyAny>,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.writable(py)?;
        let store = self.opened(py)?;
        let entry = self.entry(py, transaction)?;
        if version.is_truthy()? {
            return Err(errors::version(py));
        }
        let oid = Oid(u64_of(oid)?);
        let serial = serial_of(serial)?;
        let plain = self.plain_dir();
        // The entry holds a Python reference, so it drops while the thread
        // is attached. The store drops while it is detached.
        py.detach(|| {
            let store = store;
            take_blob(
                &store,
                Path::new(&self.path),
                &self.blob_dir,
                &entry,
                &blobfilename,
                plain.as_deref().map(|plain| (plain, oid)),
                |txn, path| txn.store_blob_at(oid, serial, data, path),
                |txn, file| txn.store_blob(oid, serial, data, file),
            )
        })
        .map_err(|failure| failure.into_py(py))
    }

    /// Return the directory into which `zoe.Storage.storeBlob` moves the
    /// file `blobfilename` before the take: `temporaryDirectory()`. Raise
    /// `StorageTransactionError` when the file is a file of the store
    /// directory, or of the blob directory outside that directory: the
    /// store owns it, so it never moves. Raise as `temporaryDirectory()`
    /// raises on a read-only or a closed storage.
    #[pyo3(name = "_blob_directory")]
    fn blob_directory(&self, py: Python<'_>, blobfilename: PathBuf) -> PyResult<OsString> {
        self.writable(py)?;
        let store = self.opened(py)?;
        let plain = self.plain_blobs(py)?;
        py.detach(move || {
            blob::refuse_store_file(&store, Path::new(&self.path), &self.blob_dir, &blobfilename)?;
            let directory = match plain {
                Some(plain) => plain.temporary_directory()?,
                None => store.blob_temp_dir()?,
            };
            Ok(directory.into_os_string())
        })
        .map_err(|failure: Failure| failure.into_py(py))
    }

    /// Stage a copy of a version of `oid` in a restore transaction: a
    /// transaction that `tpc_begin` began with a tid. The version gets that
    /// tid. `data` is the pickle, or `None` for a deletion.
    ///
    /// The previous serial of the version is the current serial of `oid` in
    /// the store, not `serial`. If another transaction changes `oid` before
    /// the vote, the vote raises `ConflictError`. The store keeps every
    /// pickle whole, so `prev_txn` is not used. In another transaction, the
    /// call raises `StorageTransactionError`. A read-only storage refuses
    /// the call.
    #[allow(clippy::too_many_arguments)]
    fn restore(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        serial: &Bound<'_, PyAny>,
        data: Option<&[u8]>,
        version: &Bound<'_, PyAny>,
        prev_txn: &Bound<'_, PyAny>,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let _ = (serial, prev_txn);
        self.writable(py)?;
        let entry = self.entry(py, transaction)?;
        if version.is_truthy()? {
            return Err(errors::version(py));
        }
        let oid = Oid(u64_of(oid)?);
        py.detach(|| entry.with(|txn| Ok(txn.restore(oid, data)?)))
            .map_err(|failure| failure.into_py(py))
    }

    /// Stage a copy of a version of `oid` with the blob in the file
    /// `blobfilename`, in a restore transaction: a transaction that
    /// `tpc_begin` began with a tid. The version gets that tid. The storage
    /// takes the file as `storeBlob` does.
    ///
    /// The previous serial of the version is the current serial of `oid` in
    /// the store, not `serial`. If another transaction changes `oid` before
    /// the vote, the vote raises `ConflictError`. The store keeps every
    /// pickle whole, so `prev_txn` is not used.
    #[pyo3(name = "restoreBlob")]
    #[allow(clippy::too_many_arguments)]
    fn restore_blob(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        serial: &Bound<'_, PyAny>,
        data: Option<&[u8]>,
        blobfilename: PathBuf,
        prev_txn: &Bound<'_, PyAny>,
        transaction: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let _ = (serial, prev_txn);
        self.writable(py)?;
        let store = self.opened(py)?;
        let entry = self.entry(py, transaction)?;
        let oid = Oid(u64_of(oid)?);
        let data = data.unwrap_or_default();
        // The entry holds a Python reference, so it drops while the thread
        // is attached. The store drops while it is detached.
        py.detach(|| {
            let store = store;
            take_blob(
                &store,
                Path::new(&self.path),
                &self.blob_dir,
                &entry,
                &blobfilename,
                None,
                |txn, path| txn.restore_blob_at(oid, data, path),
                |txn, file| txn.restore_blob(oid, data, file),
            )
        })
        .map_err(|failure| failure.into_py(py))
    }

    /// Return the path of the blob file that the transaction `serial` wrote
    /// for `oid`. The file is read-only. Raise `POSKeyError` when that
    /// transaction wrote no blob for `oid`, or when its file is missing, as
    /// ZODB's blob storages do.
    ///
    /// On an encrypted store, the path is a plain copy of the blob in the
    /// plain blob directory, which the call makes once (ADR 0065, section
    /// 8). The copy checks the size and the hash of the blob. The call
    /// finds the blob record before it gives a copy, so a revision that a
    /// pack removed raises `POSKeyError`, as on a plain store.
    ///
    /// The call works after `close`, as on ZODB's blob storages: a plain
    /// store gives the path in its blob directory, and an encrypted store
    /// a plain copy that its plain blob directory holds.
    #[pyo3(name = "loadBlob")]
    fn load_blob(
        &self,
        py: Python<'_>,
        oid: &Bound<'_, PyAny>,
        serial: &Bound<'_, PyAny>,
    ) -> PyResult<OsString> {
        let (oid, serial) = (Oid(u64_of(oid)?), Tid(u64_of(serial)?));
        let Some(store) = self.open_store() else {
            return self.closed_blob(py, oid, serial);
        };
        let plain = self.plain_blobs(py)?;
        py.detach(move || match plain {
            Some(plain) => plain.load(&store, oid, serial),
            None => {
                let path = store.blob_path(oid, serial)?;
                match fs::exists(&path)? {
                    true => Ok(path.into_os_string()),
                    false => Err(ZoeError::NotFound { oid }),
                }
            }
        })
        .map_err(|e| core(py, e))
    }

    /// Return the directory for the files of uncommitted blobs: `tmp` in
    /// the blob directory. `storeBlob` takes a file of this directory by
    /// rename. A read-only storage raises `ReadOnlyError`. On an encrypted
    /// store, it is `tmp` in the plain blob directory, and `storeBlob`
    /// copies a file of it into the store. The call works after `close`,
    /// as on ZODB's blob storages: it gives the same directory, and
    /// creates none in the blob directory.
    #[pyo3(name = "temporaryDirectory")]
    fn temporary_directory(&self, py: Python<'_>) -> PyResult<OsString> {
        self.writable(py)?;
        let Some(store) = self.open_store() else {
            return self.closed_temporary_directory(py);
        };
        let plain = self.plain_blobs(py)?;
        let path = py
            .detach(move || match plain {
                Some(plain) => Ok(plain.temporary_directory()?),
                None => store.blob_temp_dir(),
            })
            .map_err(|e| core(py, e))?;
        Ok(path.into_os_string())
    }

    /// Lock the objects of `transaction` and check their serials. The vote
    /// waits for a lock at most the lock timeout.
    ///
    /// After `_vote_resolving` gave conflicts, the vote takes no lock. It
    /// checks the serials again with the locks of `_vote_resolving`.
    fn tpc_vote(&self, py: Python<'_>, transaction: &Bound<'_, PyAny>) -> PyResult<()> {
        let entry = self.entry(py, transaction)?;
        let log = self.resolution_log.clone();
        let mut log_failure = None;
        let mut warning = None;
        let voted = py
            .detach(|| {
                entry.with(|txn| {
                    let voted = txn.vote();
                    // The vote after `_vote_resolving` compares the merges
                    // of shadow mode with the resolved records: log what it
                    // found, also when the vote failed.
                    if let Some(log) = &log {
                        log_failure = log.write_verifications(txn);
                    }
                    if let Some(notes) = &entry.notes {
                        let raised = voted.as_ref().err().and_then(|e| Raised::of(e, txn));
                        warning = lock(notes).second_vote(raised.as_ref());
                    }
                    voted.map_err(|error| vote_failure(txn, error))
                })
            })
            .map_err(|failure| self.vote_error(py, failure));
        if let Some(error) = log_failure {
            warn_log_failure(py, &error);
        }
        conflicts::warn(py, warning);
        voted
    }

    /// Tell the votes of the later transactions whether the database takes
    /// records that a transaction did not store (ADR 0049). The Python
    /// class sets it from `registerDB`.
    #[pyo3(name = "_set_server_writes")]
    fn set_server_writes(&self, on: bool) {
        self.server_writes.store(on, Ordering::Release);
    }

    /// Return every oid that the commit of `transaction` writes, when its
    /// last vote wrote a record that the transaction did not store. Else
    /// `None`, also for a transaction that this storage does not know.
    #[pyo3(name = "_unstored_commit")]
    fn unstored_commit<'py>(
        &self,
        py: Python<'py>,
        transaction: &Bound<'py, PyAny>,
    ) -> Option<Vec<Bound<'py, PyBytes>>> {
        let key = transaction.as_ptr() as usize;
        let entry = self.table().entries.get(&key).cloned()?;
        let oids = py
            .detach(|| {
                entry.with(|txn| {
                    Ok(txn
                        .wrote_unstored()
                        .then(|| txn.staged_oids().collect::<Vec<_>>()))
                })
            })
            .ok()??;
        Some(oids.into_iter().map(|oid| p64(py, oid.0)).collect())
    }

    /// Return the oids that the tiers of the core merged in the last vote of
    /// `transaction` that took the locks and passed: the vote stored each
    /// merged record over the committed serial. An empty list for a
    /// transaction that this storage does not know, or that ended.
    #[pyo3(name = "_natively_resolved")]
    fn natively_resolved<'py>(
        &self,
        py: Python<'py>,
        transaction: &Bound<'py, PyAny>,
    ) -> Vec<Bound<'py, PyBytes>> {
        let key = transaction.as_ptr() as usize;
        // The guard drops at the end of this statement.
        let entry = self.table().entries.get(&key).cloned();
        let oids = match entry {
            Some(entry) => py
                .detach(|| entry.with(|txn| Ok(txn.natively_resolved())))
                .unwrap_or_default(),
            None => Vec::new(),
        };
        oids.into_iter().map(|oid| p64(py, oid.0)).collect()
    }

    /// Write the record of the conflict that the resolver of Python refused
    /// in `transaction`, the side `client` (ADR 0068, section 3). `error` is
    /// the class of the exception as `module.name`; `oid`, `class_name` and
    /// `serials` are its fields; `unresolved` are the listed oids that did
    /// not resolve. Without `oid`, the first unresolved oid is the oid of
    /// the record. Do nothing without a conflict log, or when no first vote
    /// of `transaction` listed conflicts.
    #[pyo3(name = "_conflict_unresolved")]
    #[allow(clippy::too_many_arguments)]
    fn conflict_unresolved(
        &self,
        py: Python<'_>,
        transaction: &Bound<'_, PyAny>,
        error: String,
        oid: Option<&Bound<'_, PyAny>>,
        class_name: Option<String>,
        serials: Option<(Bound<'_, PyAny>, Bound<'_, PyAny>)>,
        unresolved: Vec<Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let key = transaction.as_ptr() as usize;
        // The guard drops at the end of this statement.
        let entry = self.table().entries.get(&key).cloned();
        let Some(entry) = entry.filter(|entry| entry.notes.is_some()) else {
            return Ok(());
        };
        let unresolved = unresolved
            .iter()
            .map(|oid| Ok(Oid(u64_of(oid)?)))
            .collect::<PyResult<Vec<_>>>()?;
        let oid = match oid {
            Some(oid) => Oid(u64_of(oid)?),
            None => unresolved.first().copied().unwrap_or(Oid(0)),
        };
        let serials = match serials {
            Some((current, read)) => Some((Tid(u64_of(&current)?), Tid(u64_of(&read)?))),
            None => None,
        };
        let raised = Raised {
            error,
            oid,
            class: class_name,
            serials,
        };
        let warning = py.detach(|| {
            entry
                .notes
                .as_ref()
                .and_then(|notes| lock(notes).unresolved(&raised, &unresolved))
        });
        conflicts::warn(py, warning);
        Ok(())
    }

    /// Vote on `transaction` as `tpc_vote` does, but keep the locks when
    /// the vote finds conflicts that Python can resolve. An empty list
    /// means that the vote succeeded.
    ///
    /// Each conflict is a tuple: the oid, the serial of the committed
    /// record, the serial that the transaction read, the committed pickle
    /// and the pickle of the transaction. Store a resolved pickle of each
    /// oid with the committed serial, then call `tpc_vote`.
    ///
    /// `untransform` gives the pickle of a stored record, as the
    /// `_crs_untransform_record_data` of ZODB does. A `ConflictError` reads
    /// the class name of the object from that pickle.
    #[pyo3(name = "_vote_resolving")]
    fn vote_resolving<'py>(
        &self,
        py: Python<'py>,
        transaction: &Bound<'py, PyAny>,
        untransform: &Bound<'py, PyAny>,
    ) -> PyResult<Vec<ConflictRow<'py>>> {
        let entry = self.entry(py, transaction)?;
        let log = self.resolution_log.clone();
        let mut log_failure = None;
        let mut warning = None;
        // The snapshot of a conflict reads the store.
        let store = match &entry.notes {
            Some(_) => Some(self.opened(py)?),
            None => None,
        };
        let conflicts = py
            .detach(|| {
                let store = store;
                let read = entry.with(|txn| {
                    let voted = txn.vote_resolving();
                    // The vote that takes the locks runs the tiers: log their
                    // results, also when the vote failed.
                    if let Some(log) = &log {
                        log_failure = log.write(txn);
                    }
                    let notes = entry.notes.as_ref().zip(store.as_deref());
                    let conflicts = voted.map_err(|error| {
                        if let Some((notes, store)) = notes {
                            let raised = Raised::of(&error, txn);
                            warning =
                                lock(notes).first_vote(store, txn, raised.as_ref(), Vec::new());
                        }
                        vote_failure(txn, error)
                    })?;
                    // A staged pickle in the spill file of the transaction
                    // is read from the file, and that read can fail.
                    let read = conflicts
                        .into_iter()
                        .map(|(oid, committed)| {
                            let (read, data) = txn
                                .staged(oid)?
                                .map_or((Tid::ZERO, Vec::new()), |(read, data)| {
                                    (read, data.to_vec())
                                });
                            Ok((oid, committed, read, data))
                        })
                        .collect::<Result<Vec<_>, ZoeError>>();
                    if let (Some((notes, store)), Ok(conflicts)) = (notes, &read) {
                        let listed = conflicts
                            .iter()
                            .map(|(oid, committed, read, _)| Listed {
                                oid: *oid,
                                committed: committed.tid,
                                read: *read,
                            })
                            .collect();
                        warning = lock(notes).first_vote(store, txn, None, listed);
                    }
                    Ok(read)
                })?;
                if read.is_err() {
                    // The vote keeps its locks for the resolution. The abort
                    // releases them before the error leaves `tpc_vote`.
                    if let Some(txn) = entry.take() {
                        txn.abort();
                    }
                }
                Ok(read)
            })
            .map_err(|mut failure: Failure| {
                failure.data = failure
                    .data
                    .and_then(|data| untransformed(untransform, &data));
                self.vote_error(py, failure)
            });
        if let Some(error) = log_failure {
            warn_log_failure(py, &error);
        }
        conflicts::warn(py, warning);
        let conflicts = conflicts?.map_err(|error| unreadable_pickle(py, error))?;
        Ok(conflicts
            .into_iter()
            .map(|(oid, committed, read, data)| {
                (
                    p64(py, oid.0),
                    p64(py, committed.tid.0),
                    p64(py, read.0),
                    PyBytes::new(py, &committed.data),
                    PyBytes::new(py, &data),
                )
            })
            .collect())
    }

    /// Commit `transaction` and return its tid. Call `func` with the tid
    /// before ZODB can see the commit.
    ///
    /// The commit of a restore transaction with the status `"p"` raises the
    /// pack watermark to its tid. The commit is durable then, so a raise
    /// that fails gives its error only after the publication.
    #[pyo3(signature = (transaction, func = None))]
    fn tpc_finish<'py>(
        &self,
        py: Python<'py>,
        transaction: &Bound<'py, PyAny>,
        func: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        // The commit could not be published in commit order: it would wait
        // for the commit of the callback that runs it.
        if self.published.in_callback() {
            return Err(errors::commit_in_callback(py));
        }
        let entry = self
            .remove(transaction)
            .ok_or_else(|| errors::unknown_transaction(py))?;
        let plain = self.plain_dir();
        let mut warning = None;
        let finished = py
            .detach(|| {
                let txn = entry
                    .take()
                    .ok_or(ZoeError::Protocol("the transaction is finished or aborted"))?;
                // This share keeps the store open from the commit to the
                // raise of the watermark.
                let packed = entry
                    .packed
                    .then(|| self.open_store().ok_or(ZoeError::Closed))
                    .transpose()?;
                // A finish before a second vote passed ends the conflicts
                // that the first vote listed.
                if let Some(notes) = &entry.notes {
                    warning = lock(notes).end(Some(&txn));
                }
                let finished = txn.finish_after()?;
                // The drop of the publication publishes the commit, so a
                // panic of a later step does not block the later commits.
                let publication =
                    Publication::after(&self.published, finished.previous, finished.tid);
                // The plain file that `storeBlob` sealed becomes the plain
                // copy of the blob at the tid of the commit.
                if let Some(plain) = &plain {
                    for (oid, held) in entry.take_held() {
                        plain.keep_committed(oid, finished.tid, &held);
                    }
                }
                let raised =
                    packed.map_or(Ok(()), |store| store.restore_pack_watermark(finished.tid));
                Ok::<_, ZoeError>((publication, raised))
            })
            .map_err(|e| core(py, e));
        conflicts::warn(py, warning);
        let (publication, raised) = finished?;
        let committed = publication.tid();
        let tid = p64(py, committed.0);
        let called = match func {
            Some(func) => publication.run(|| func.call1((&tid,))).map(drop),
            None => Ok(()),
        };
        drop(publication);
        // The mirrors apply the commit after its publication, in their own
        // thread.
        if let Some(mirrors) = self.mirrors() {
            mirrors.committed(committed.0);
        }
        vectors::log(py, &self.vector_lines);
        called?;
        raised.map_err(|e| core(py, e))?;
        Ok(tid)
    }

    /// Abort `transaction`. A transaction that the storage does not know is
    /// ignored.
    fn tpc_abort(&self, py: Python<'_>, transaction: &Bound<'_, PyAny>) {
        if let Some(entry) = self.remove(transaction) {
            // Dropping the transaction of the core aborts it.
            let warning = py.detach(|| {
                let txn = entry.take();
                let warning = entry
                    .notes
                    .as_ref()
                    .and_then(|notes| lock(notes).end(txn.as_ref()));
                drop(txn);
                entry.remove_held();
                warning
            });
            conflicts::warn(py, warning);
        }
    }

    /// Tell if no transaction holds or waits for a lock. This is a private
    /// hook for the tests.
    #[pyo3(name = "_lock_table_is_empty")]
    fn lock_table_is_empty(&self, py: Python<'_>) -> PyResult<bool> {
        let store = self.opened(py)?;
        Ok(py.detach(|| store.lock_table_is_empty()))
    }

    /// Run one sweep step of the store, and return the messages of the
    /// outbox that it removed. Log each consumer that it dropped. This is
    /// a private hook for the tests: the thread of the sweep steps runs a
    /// step once a minute.
    #[pyo3(name = "_sweep_step")]
    fn sweep_step(&self, py: Python<'_>) -> PyResult<usize> {
        self.writable(py)?;
        let store = self.opened(py)?;
        let swept = py
            .detach(move || store.sweep(SWEEP_LIMIT))
            .map_err(|e| core(py, e))?;
        lock(&self.dropped).extend(swept.dropped);
        self.log_dropped(py);
        Ok(swept.messages)
    }

    /// Close the storage: abort its open transactions and close the store.
    /// The storage refuses every later call but `loadBlob` and
    /// `temporaryDirectory`, which read only the blob directory or the
    /// plain blob directory. A call that runs when `close` starts keeps the
    /// store open until it returns.
    fn close(&self, py: Python<'_>) {
        let mirrors = lock(&self.catalog).take();
        let sweeper = self.take_sweeper();
        let entries: Vec<Arc<Entry>> = {
            let mut table = self.table();
            table.closed = true;
            table.drain()
        };
        let store = self.shared.take_store();
        // The plain blob directory stays until the drop of the storage, so
        // `loadBlob` of the closed storage gives its copies.
        let entries = py.detach(move || {
            // The thread of the mirrors and a sweep step that runs hold the
            // store: they end first, so the store closes before `close`
            // returns.
            if let Some(mirrors) = mirrors {
                mirrors.stop();
            }
            if let Some(sweeper) = sweeper {
                sweeper.stop();
            }
            abort_all(&entries);
            for entry in &entries {
                entry.remove_held();
            }
            drop(store);
            entries
        });
        // The entries hold Python references, so they drop while the thread
        // is attached.
        drop(entries);
        self.log_dropped(py);
    }
}

impl Drop for Storage {
    /// Close the store without the GIL when Python frees a storage that
    /// was not closed. This also holds during the shutdown of the
    /// interpreter, on the thread that finalizes it. Remove the plain blob
    /// directory of an encrypted store there too, also after `close`.
    fn drop(&mut self) {
        let mirrors = lock(&self.catalog).take();
        let sweeper = self.take_sweeper();
        let store = self.shared.take_store();
        let entries: Vec<Arc<Entry>> = self.shared.table().drain();
        let txns: Vec<SharedTxn> = entries.iter().filter_map(|entry| entry.take()).collect();
        let plain = std::mem::replace(&mut *lock(&self.plain), Plain::None);
        let close = move || {
            if let Some(mirrors) = mirrors {
                mirrors.stop();
            }
            if let Some(sweeper) = sweeper {
                sweeper.stop();
            }
            drop((txns, store, plain));
        };
        Python::try_attach(|py| py.detach(close));
        // The entries hold Python references. They drop here, so that the
        // watcher of the signals, which can hold the last share of
        // `shared`, never drops one.
        drop(entries);
    }
}

/// The transactions that `_iterator` gives, in tid order.
///
/// The iterator holds only a weak reference to the store. After `close`,
/// the next call raises `StorageError`, then the iterator ends.
#[pyclass(frozen, module = "zoe._zoe", name = "Transactions")]
pub(crate) struct Transactions {
    transactions: Mutex<zoe_core::Transactions>,
    /// The store, for `packed`.
    store: Weak<Owned>,
}

#[pymethods]
impl Transactions {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Return the next transaction as a tuple of the tid, the user name,
    /// the description, the pickled extension and the records.
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<TxnRow<'py>>> {
        // The mutex is taken without the GIL, and no Python code runs while
        // it is held.
        let next = py.detach(|| lock(&self.transactions).next());
        let txn = match next {
            None => return Ok(None),
            Some(txn) => txn.map_err(|e| core(py, e))?,
        };
        let records = txn
            .records
            .into_iter()
            .map(|record| {
                (
                    p64(py, record.oid.0),
                    p64(py, record.tid.0),
                    record.data.map(|data| PyBytes::new(py, &data)),
                )
            })
            .collect();
        Ok(Some((
            p64(py, txn.tid.0),
            PyBytes::new(py, &txn.user),
            PyBytes::new(py, &txn.description),
            PyBytes::new(py, &txn.extension),
            records,
        )))
    }

    /// Tell if the transaction `tid` is at or before the pack watermark, so
    /// that its status is `"p"`.
    ///
    /// A pack writes its watermark with or before its first removal. So a
    /// call after the read of a transaction covers each record that the
    /// read did not find.
    fn packed(&self, py: Python<'_>, tid: &Bound<'_, PyAny>) -> PyResult<bool> {
        let tid = Tid(u64_of(tid)?);
        py.detach(|| {
            let store = self.store.upgrade().ok_or(ZoeError::Closed)?;
            Ok::<_, ZoeError>(tid <= store.store.pack_watermark()?)
        })
        .map_err(|e| core(py, e))
    }
}

/// A record that `loadBefore` gives: the pickle, its serial and the
/// serial of the next record.
type LoadedRow<'py> = (
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Option<Bound<'py, PyBytes>>,
);

/// A conflict that `_vote_resolving` gives: the oid, the committed serial,
/// the serial that the transaction read, the committed pickle and the
/// pickle of the transaction.
type ConflictRow<'py> = (
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
);

/// A conflict that `_undo` gives: the oid, the serial of the current
/// state, the current pickle and the pickle of the state before the undone
/// transaction.
type UndoRow<'py> = (
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
);

/// A transaction of `_undo_log`: the tid, the user name, the description
/// and the pickled extension.
type UndoLogRow<'py> = (
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
);

/// A row of `_history`: the tid, the user name, the description and the
/// size of the pickle.
type HistoryRow<'py> = (
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    u64,
);

/// A record that `record_iternext` gives: the oid, the serial, the pickle
/// and the next oid.
type CurrentRow<'py> = (
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Option<Bound<'py, PyBytes>>,
);

/// A record of a transaction of `_iterator`: the oid, the tid and the
/// pickle, `None` for a deletion.
type RecordRow<'py> = (
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Option<Bound<'py, PyBytes>>,
);

/// A transaction of `_iterator`: the tid, the user name, the description,
/// the pickled extension and the records.
type TxnRow<'py> = (
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Bound<'py, PyBytes>,
    Vec<RecordRow<'py>>,
);

/// Return the `StorageError` for a staged pickle that the core cannot read
/// back from the spill file. The error of the core is its cause, so its
/// kind and its message stay.
fn unreadable_pickle(py: Python<'_>, error: ZoeError) -> PyErr {
    let message = format!("a staged pickle cannot be read back: {error}");
    let cause = Failure::from(error).into_py(py);
    let raised = py
        .import("ZODB.POSException")
        .and_then(|module| module.getattr("StorageError"))
        .and_then(|class| class.call1((message,)))
        .map_or_else(|e| e, PyErr::from_value);
    raised.set_cause(py, Some(cause));
    raised
}

/// Return the failure of a vote of `txn` that ended with `error`. ZODB
/// reads the class name of the object in conflict from the pickle that the
/// transaction stored.
fn vote_failure(txn: &SharedTxn, error: ZoeError) -> Failure {
    let data = match error {
        // The pickle only gives the class name, so a failed read gives no
        // data.
        ZoeError::Conflict { oid } => txn
            .staged(oid)
            .ok()
            .flatten()
            .map(|(_, data)| data.to_vec()),
        _ => None,
    };
    Failure {
        error,
        serials: txn.conflict_serials(),
        data,
    }
}

/// Return `untransform` applied to the stored record `data`: the pickle of
/// the record. Return `None` when `untransform` fails.
fn untransformed(untransform: &Bound<'_, PyAny>, data: &[u8]) -> Option<Vec<u8>> {
    let pickle = untransform
        .call1((PyBytes::new(untransform.py(), data),))
        .ok()?;
    let pickle = pickle.cast::<PyBytes>().ok()?;
    Some(pickle.as_bytes().to_vec())
}

/// Return the exception of ZODB for a core error.
fn core(py: Python<'_>, error: ZoeError) -> PyErr {
    Failure::from(error).into_py(py)
}

/// Read the status that ZODB gives to a copied transaction. Return true for
/// `"p"`, the status of a transaction at or before the last pack of the
/// source, and false for `" "`, a normal one. Raise
/// `StorageTransactionError` for any other status.
fn is_packed(status: &Bound<'_, PyAny>) -> PyResult<bool> {
    match text(status)?.as_slice() {
        b" " => Ok(false),
        b"p" => Ok(true),
        _ => Err(errors::status(status.py(), status)),
    }
}

/// Return the serial that a transaction read for an object: `None` is
/// `Tid::ZERO` and 8 bytes are a tid. A `str` of 8 characters below 256
/// gives its Latin-1 bytes, as FileStorage takes the serial `'\0' * 8` that
/// ZODB's blob tests pass.
fn serial_of(serial: &Bound<'_, PyAny>) -> PyResult<Tid> {
    if serial.is_none() {
        return Ok(Tid::ZERO);
    }
    let Ok(text) = serial.cast::<PyString>() else {
        return Ok(Tid(u64_of(serial)?));
    };
    let bytes: Option<Vec<u8>> = text
        .to_str()?
        .chars()
        .map(|c| u8::try_from(u32::from(c)).ok())
        .collect();
    let array: [u8; 8] = bytes
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| PyValueError::new_err("a serial has 8 bytes"))?;
    Ok(Tid(u64::from_be_bytes(array)))
}

/// Return the bytes of a metadata field of a transaction. A `str` gives
/// its UTF-8 bytes.
fn text(value: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    match value.cast::<PyString>() {
        Ok(string) => Ok(string.to_str()?.as_bytes().to_vec()),
        Err(_) => Ok(value.cast::<PyBytes>()?.as_bytes().to_vec()),
    }
}

/// Return the keys of the vector indexes of the arguments `vector_*` (ADR
/// 0073, section 5). A value that has not the type of its key, a value out
/// of its range and the backend `qdrant` raise `ValueError`, which names the
/// key.
fn vector_keys(
    backend: Option<String>,
    memory: Option<Bound<'_, PyInt>>,
    graph_rows: Option<Bound<'_, PyInt>>,
) -> PyResult<IndexKeys> {
    let whole = |key: &str, value: Option<Bound<'_, PyInt>>| {
        value
            .map(|value| {
                value.extract::<usize>().map_err(|_| {
                    PyValueError::new_err(format!("{key}: {value} is not a whole number"))
                })
            })
            .transpose()
    };
    let mut keys = IndexKeys::default();
    if let Some(text) = backend {
        keys.set("vector-backend", &text)
            .map_err(PyValueError::new_err)?;
    }
    keys.memory = whole("vector-memory", memory)?;
    keys.graph_rows = whole("vector-graph-rows", graph_rows)?;
    keys.check(Face::InProcess).map_err(PyValueError::new_err)?;
    Ok(keys)
}

/// The settings of the catalog mirrors from the arguments of the storage:
/// a bound in bytes, a count of change sets, seconds, a count of rows and
/// seconds. Each count is 1 or more. `None` keeps a default.
fn catalog_config(
    memory: Option<u64>,
    window_tids: Option<u64>,
    window_seconds: Option<f64>,
    rebase_rows: Option<u64>,
    wait: Option<f64>,
) -> PyResult<CatalogConfig> {
    let seconds = |name: &str, value: f64| {
        Duration::try_from_secs_f64(value)
            .map_err(|_| PyValueError::new_err(format!("{name} is a number of seconds, 0 or more")))
    };
    let mut config = CatalogConfig::default();
    if let Some(memory) = memory {
        config.memory = usize::try_from(memory)
            .map_err(|_| PyValueError::new_err("catalog_memory is too large"))?;
    }
    if let Some(tids) = window_tids {
        if tids == 0 {
            return Err(PyValueError::new_err(
                "the catalog window tids are 1 or more",
            ));
        }
        config.window_tids = usize::try_from(tids)
            .map_err(|_| PyValueError::new_err("catalog_window_tids is too large"))?;
    }
    if let Some(value) = window_seconds {
        config.window = seconds("catalog_window_seconds", value)?;
    }
    if let Some(rows) = rebase_rows {
        if rows == 0 {
            return Err(PyValueError::new_err(
                "the catalog rebase rows are 1 or more: 0 would rebase after each commit",
            ));
        }
        config.rebase_rows = usize::try_from(rows)
            .map_err(|_| PyValueError::new_err("catalog_rebase_rows is too large"))?;
    }
    if let Some(value) = wait {
        config.wait = seconds("catalog_wait", value)?;
    }
    Ok(config)
}

/// Check the size limit `name` of the core: 1 byte or more, or `None` for
/// no limit.
fn size_limit(name: &str, bytes: Option<u64>) -> PyResult<Option<u64>> {
    match bytes {
        Some(0) => Err(PyValueError::new_err(format!(
            "{name} is a number of bytes, 1 or more"
        ))),
        bytes => Ok(bytes),
    }
}

/// Return the read set in the extension of `transaction`, the bytes under
/// the key `zoe.read_set`, or `None`.
fn read_set_of(transaction: &Bound<'_, PyAny>) -> Option<Vec<u8>> {
    let extension = transaction.getattr("extension").ok()?;
    let value = extension.get_item(READ_SET).ok()?;
    let bytes = value.cast::<PyBytes>().ok()?;
    Some(bytes.as_bytes().to_vec())
}

/// The refusal of a conflict log with an encrypted store.
const SEALED_CONFLICT_LOG: &str = "conflict_log refuses an encrypted store: a record holds \
    pickles in plain bytes, and an encryption key (encryption_key_file, encryption_key_command \
    or a ZOE_ENCRYPTION_KEY variable) names the key of the store";

/// Tell if the arguments or the environment name the key source of an
/// encrypted store.
fn names_a_key(file: Option<&Path>, command: Option<&str>) -> bool {
    file.is_some()
        || command.is_some()
        || [
            "ZOE_ENCRYPTION_KEY",
            "ZOE_ENCRYPTION_KEY_FILE",
            "ZOE_ENCRYPTION_KEY_COMMAND",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
}

/// Return the total size of the files in the directory `dir`, in bytes.
fn directory_size(dir: &Path) -> io::Result<u64> {
    let mut size = 0;
    for entry in fs::read_dir(dir)? {
        let metadata = entry?.metadata()?;
        if metadata.is_file() {
            size += metadata.len();
        }
    }
    Ok(size)
}

/// Make a fork of the store in the folder `base` in the new folder `path`
/// (ADR 0063), and return its fork tid as 8 bytes. This is `zoe.fork`.
///
/// The call opens `base` read-only with a shared lock, so it writes nothing
/// there, and a writer that holds `base` fails it. The fork tid is the
/// newest tid of `base` at or before `at`, 8 bytes, or the last tid of
/// `base`. `path` must be missing or empty, and outside the directories of
/// `base` and of each base below it. `base_blob_dir` is the blob
/// directory of `base` when it is not in `base`: the fork records it. The
/// call copies no record. `zoe.Storage(path)` then opens the fork. The
/// wrapping key of an encrypted base comes from the environment, as for
/// `zoe.Storage` without a key source (ADR 0065): the fork is then
/// encrypted too.
#[pyfunction]
#[pyo3(name = "fork", signature = (base, path, *, at = None, base_blob_dir = None))]
pub(crate) fn create_fork<'py>(
    py: Python<'py>,
    base: PathBuf,
    path: PathBuf,
    at: Option<Bound<'py, PyAny>>,
    base_blob_dir: Option<PathBuf>,
) -> PyResult<Bound<'py, PyBytes>> {
    let at = match at {
        Some(value) => Some(Tid(u64_of(&value)?)),
        None => None,
    };
    let tid = py
        .detach(|| {
            let key = zoe_core::crypt::resolve(None, None)?;
            Store::create_fork_with(&base, &path, at, base_blob_dir.as_deref(), key.as_ref())
        })
        .map_err(|error| core(py, error))?;
    Ok(p64(py, tid.0))
}

#[cfg(test)]
mod tests {
    use tracing::subscriber::with_default;

    use super::*;

    #[test]
    fn the_sweeper_logs_its_errors_with_the_path_of_the_store() {
        let dir = std::env::temp_dir().join(format!("zoe-py-sweeper-{}", std::process::id()));
        drop(Store::open(&dir).unwrap());
        // A read-only open refuses each write.
        let store = Store::open_read_only(&dir).unwrap();
        let (lines, queue) = logs::tests::lines!();
        with_default(lines, || {
            assert!(!sweep_once(&store, "/a/store", &Mutex::default()));
            close_windows(&store, "/a/store", || false);
        });
        drop(store);
        fs::remove_dir_all(&dir).unwrap();
        let texts: Vec<_> = queue.take().unwrap();
        assert_eq!(texts.len(), 2, "{texts:?}");
        for ((logger, level, text), message) in texts.iter().zip([
            "a sweep step failed",
            "the close of the retention windows failed",
        ]) {
            assert_eq!((logger.as_str(), *level), ("zoe.storage", logs::WARNING));
            assert!(
                text.starts_with(&format!("{message} storage=\"/a/store\" error=")),
                "{text}"
            );
        }
    }
}
