//! The stores that a server serves: each one under its name, with its
//! counters, its metrics, its invalidations and its maintenance mode
//! (`NamedStorage`), and the list of them that all the connections share
//! (`Storages`).

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, SystemTime};

use tokio::sync::{Notify, watch};
use zoe_core::{Store, Tid};
use zoe_vectors::follower::Put;

use super::catalog::Catalog;
use super::compress::Compressor;
use super::invalidation::Invalidations;
use super::metrics::{Exported, Metrics};
use super::pipeline::{DOWNLOADS, Places, Pool, TRANSACTIONS};
use super::resolution::ResolutionLog;
use super::session;
use super::session::maintenance::Maintenance;
use super::status::{self, Stats};
use crate::conflicts::ConflictLog;
use crate::defaults;
use crate::replication::{self, Gate, Lag, Reads};
use crate::runtime::Runtime;

/// The bounds of the queues of a storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Queues {
    /// The most transactions that `getInvalidations` covers. Past it, the
    /// reply is nil, except for a tid younger than `invalidation_age`.
    pub(crate) invalidations: usize,
    /// The age under which `getInvalidations` covers every transaction
    /// after a tid, past `invalidations`, as the key `invalidation-age` of
    /// ZEO. Zero turns it off.
    pub(crate) invalidation_age: Duration,
    /// The most invalidations that wait for one client. Past it, the server
    /// closes the connection. The replies of the calls wait in a queue of
    /// `QUEUE` frames, and each call takes its room before it starts.
    pub(crate) client: usize,
}

impl Queues {
    /// The bounds of a server that gets no option: 100,000 transactions,
    /// no invalidation age and 1,000 messages.
    pub(crate) const DEFAULT: Self = Self {
        invalidations: defaults::INVALIDATION_QUEUE_SIZE,
        invalidation_age: Duration::ZERO,
        client: defaults::CLIENT_QUEUE_SIZE,
    };
}

/// What `NamedStorage::replicated` gives.
pub(crate) type Replicated = (
    String,
    Weak<Store>,
    Arc<Metrics>,
    watch::Receiver<Tid>,
    Places,
);

/// A store that the server serves under a name, with its counters and its
/// invalidations. All the connections of the store share it.
pub(crate) struct NamedStorage {
    /// The name that a client gives to `register`.
    pub(super) name: String,
    /// The directory of the store.
    pub(super) path: PathBuf,
    pub(super) store: Arc<Store>,
    pub(super) stats: Arc<Stats>,
    /// The metrics that the status of ZEO does not keep.
    pub(super) metrics: Arc<Metrics>,
    /// The publication of the commits to the connections.
    pub(super) invalidations: Arc<Invalidations>,
    pub(super) queues: Queues,
    /// True when the server opened the store for reads only.
    pub(super) read_only: bool,
    /// True when the clients share the blob directory of the store, so
    /// that `storeBlobShared` is accepted.
    pub(super) shared_blob_dir: bool,
    /// True when the server closes a connection that stays silent, or a
    /// voted transaction that stays open, so that an open transaction
    /// cannot hold its locks forever.
    pub(super) timeout: bool,
    /// The resolution log of the server, if `--resolution-log` names one.
    pub(super) resolution_log: Option<Arc<ResolutionLog>>,
    /// The file of the records of conflicts, if `--conflict-log` names one
    /// (ADR 0068).
    pub(super) conflict_log: Option<Arc<ConflictLog>>,
    /// The longest time that a session holds intent locks without a
    /// `tpc_begin` (ADR 0045).
    pub(crate) intent_hold: std::time::Duration,
    /// The longest time that a transaction stays open after a vote that
    /// passed or that listed conflicts, as the `transaction-timeout` of
    /// ZEO. Past it, the server closes the connection, and the transaction
    /// aborts. `None` closes no connection for this reason.
    pub(crate) transaction_timeout: Option<Duration>,
    /// The host of the catalog mirrors of the store (ADR 0059).
    pub(super) catalog: Catalog,
    /// The maintenance mode of the storage: a drain and a resume (F27).
    pub(super) maintenance: Arc<Maintenance>,
    /// The place of the packs of the clients. The store runs one pack at a
    /// time, so one pack holds a thread and the next ones wait for it. A
    /// pack in its place can still wait for the sweep, which holds the lock
    /// of a pack while it closes the retention windows. That wait has no
    /// bound in time. A stream of the replication port holds a share of the
    /// place while it gives a copy, so a pack waits for the end of the copy
    /// (ADR 0075, section 2).
    pub(super) packs: Places,
    /// The place of the writes of the clients outside a transaction
    /// (`method::Lane::Write`). The store takes one write at a time, so one
    /// write holds a thread and the next ones wait for it. A write in its
    /// place can still wait for another writer of the store, such as the
    /// fold, a pack step or a sweep step. It also holds its place for its
    /// work beside the write, such as the compression of a value.
    pub(super) writes: Places,
    /// The embedding provider of the store, when its keys give one (ADR
    /// 0072).
    pub(super) embedder: Option<Arc<zoe_vectors::Embedder>>,
    /// The confirmations of the standby, when the server leads a pair (ADR
    /// 0075).
    confirmations: OnceLock<Arc<replication::Confirmations>>,
    /// The clients of the read port, when the server has one (ADR 0075,
    /// section 7).
    reads: Option<Arc<Reads>>,
    /// True when the store is on a `MemVfs` of the simulator, so it has no
    /// directory to measure.
    #[cfg(feature = "sim")]
    pub(super) in_memory: bool,
}

impl NamedStorage {
    /// The places of one storage: the one of the packs and the one of the
    /// writes. The call in each place holds a thread.
    pub(crate) const PLACES: usize = 2;

    /// Serve `store`, in the directory `path`, under the name `name`, with
    /// the bounds `queues`. The status starts now. The store reports its
    /// sync batches and its lock waits to the metrics of the storage.
    pub(crate) fn new(name: &str, path: &Path, store: Arc<Store>, queues: Queues) -> Self {
        let metrics = Arc::new(Metrics::default());
        store.set_observer(metrics.clone());
        let invalidations = Arc::new(Invalidations::new(store.last_transaction()));
        // A read of the outbox gives only the messages of the commits that
        // the hub published (ADR 0064, section 2).
        let hub = Arc::clone(&invalidations);
        store.set_published(Arc::new(move || hub.published()));
        let maintenance = Maintenance::new().waking(store.pack_waker());
        Self {
            name: name.to_owned(),
            path: path.to_path_buf(),
            invalidations,
            catalog: Catalog::new(&store, zoe_catalog::Config::default()),
            store,
            stats: Arc::new(Stats::new(SystemTime::now())),
            metrics,
            queues,
            read_only: false,
            shared_blob_dir: false,
            timeout: false,
            resolution_log: None,
            conflict_log: None,
            intent_hold: session::INTENT_HOLD,
            transaction_timeout: None,
            maintenance: Arc::new(maintenance),
            packs: Places::shared(replication::STREAMS),
            writes: Places::new(1),
            embedder: None,
            confirmations: OnceLock::new(),
            reads: None,
            #[cfg(feature = "sim")]
            in_memory: false,
        }
    }

    /// Release the intent locks that a session holds `hold` without a
    /// `tpc_begin`, in place of `INTENT_HOLD`.
    #[cfg(test)]
    pub(crate) fn with_intent_hold(mut self, hold: std::time::Duration) -> Self {
        self.intent_hold = hold;
        self
    }

    /// Start the status at `start`, in place of the time of `new`.
    #[cfg(feature = "sim")]
    pub(crate) fn started_at(mut self, start: SystemTime) -> Self {
        self.stats = Arc::new(Stats::new(start));
        self
    }

    /// Mark the store as one on a `MemVfs` of the simulator. Its size is
    /// then 0, so `get_info` answers without a store directory.
    #[cfg(feature = "sim")]
    pub(crate) fn in_memory(mut self) -> Self {
        self.in_memory = true;
        self
    }

    /// Mark the storage read-only when `read_only` is true. Its store must
    /// then be open for reads only. A `register` that asks to write fails.
    pub(crate) fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Accept `storeBlobShared` when `shared` is true. The blob directory
    /// of the store must then have its layout file, so that a client can
    /// create the directory of an oid there.
    pub(crate) fn shared_blob_dir(mut self, shared: bool) -> Self {
        self.shared_blob_dir = shared;
        self
    }

    /// Give the store the embedding provider `embedder`. The admin port
    /// gives its metrics.
    pub(crate) fn embedder(mut self, embedder: Option<Arc<zoe_vectors::Embedder>>) -> Self {
        self.embedder = embedder;
        self
    }

    /// Give the storage the read port behind `gate`. A standby then shows a
    /// commit only after its leader published it.
    pub(crate) fn reads_at(mut self, gate: Option<Box<dyn Gate>>) -> Self {
        let last = self.invalidations.published();
        self.reads = gate.map(|gate| Reads::new(gate, last));
        self
    }

    /// Publish each commit only after a standby confirmed it, from now on. A
    /// store waits for its standby after an open with
    /// `Options::await_standby`, and a store that a person promoted does not
    /// wait yet. The code of the confirmations runs on `runtime`, and
    /// `changed` gets a permit when the standby is in sync. A storage that
    /// followed a leader stops to be a standby in the metrics, and its read
    /// port shows each commit that it holds.
    pub(crate) fn leads(&self, runtime: Arc<dyn Runtime>, changed: Arc<Notify>) {
        if self.metrics.standby.get().is_some()
            && let Some(reads) = &self.reads
        {
            reads.leads(self);
        }
        self.confirmations.get_or_init(|| {
            Arc::new(replication::Confirmations::new(
                &self.name,
                &self.store,
                Arc::clone(&self.invalidations),
                Arc::clone(&self.metrics),
                runtime,
                changed,
            ))
        });
        if let Some(lag) = self.metrics.standby.get() {
            lag.leads();
        }
    }

    /// Return the confirmations of the standby, when the server leads a
    /// pair.
    pub(crate) fn confirmations(&self) -> Option<&Arc<replication::Confirmations>> {
        self.confirmations.get()
    }

    /// Mark that the server closes a connection that stays silent, or the
    /// connection of a voted transaction that stays open, when `timeout`
    /// is true. The status then gives `timeout-thread-is-alive`
    /// true, as a ZEO server with a transaction timeout does.
    pub(crate) fn timeout(mut self, timeout: bool) -> Self {
        self.timeout = timeout;
        self
    }

    /// Close the connection of a transaction that stays open for longer
    /// than `timeout` after a vote that passed. `None` turns it off.
    pub(crate) fn transaction_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.transaction_timeout = timeout;
        self
    }

    /// Keep the catalog mirrors of the store with `config`. The text
    /// indexes of its catalogs live in `text/` of the store directory, and
    /// their vector indexes in `vectors/`; a read-only storage writes
    /// nothing there (ADR 0060, section 10; ADR 0073, section 4). The
    /// metrics of the storage count the vector searches.
    pub(crate) fn catalog(mut self, mut config: zoe_catalog::Config) -> Self {
        config.text = zoe_catalog::text::TextConfig {
            dir: Some(self.path.clone()),
            read_only: self.read_only,
        };
        let mut vectors = config.vectors.take().unwrap_or_default();
        vectors.dir = Some(self.path.clone());
        vectors.read_only = self.read_only;
        if vectors.external.is_some() {
            self.metrics.vectors_in_qdrant();
        }
        let metrics = Arc::clone(&self.metrics);
        vectors.observe = Some(Arc::new(move |seen| metrics.observe_vector(seen)));
        #[cfg(feature = "sim")]
        if self.in_memory {
            config.text.dir = None;
            vectors.dir = None;
        }
        config.vectors = Some(vectors);
        self.catalog = Catalog::new(&self.store, config);
        self
    }

    /// Start the catalog mirrors of the store when its namespace
    /// `zoe.catalog` holds a registration key.
    pub(crate) fn start_catalog(&self) {
        self.catalog.start_if_registered(&self.invalidations);
    }

    /// Embed the texts of the store from now on: a server with a peer calls
    /// it when it leads, before its first client.
    pub(crate) fn start_follower(&self) {
        self.catalog.start_follower(&self.invalidations);
    }

    /// Write the lines of the resolution log to `log`.
    pub(crate) fn resolution_log(mut self, log: Option<Arc<ResolutionLog>>) -> Self {
        self.resolution_log = log;
        self
    }

    /// Write the records of the conflicts of the votes to `log`.
    pub(crate) fn conflict_log(mut self, log: Option<Arc<ConflictLog>>) -> Self {
        self.conflict_log = log;
        self
    }

    /// Return what the admin port reads for the metrics of the storage.
    pub(crate) fn exported(&self) -> Exported {
        Exported {
            name: self.name.clone(),
            stats: Arc::clone(&self.stats),
            metrics: Arc::clone(&self.metrics),
            hub: Arc::clone(&self.invalidations),
            store: Arc::downgrade(&self.store),
            catalog: self.catalog.counters(),
            maintenance: Arc::clone(&self.maintenance),
            embedder: self.embedder.clone(),
        }
    }

    /// Return what the replication port needs of the storage: its name, a
    /// weak reference to its store, its metrics, a watch of its last
    /// published tid and the place of its packs.
    pub(crate) fn replicated(&self) -> Replicated {
        (
            self.name.clone(),
            Arc::downgrade(&self.store),
            Arc::clone(&self.metrics),
            self.invalidations.watch(),
            self.packs.clone(),
        )
    }

    /// The maintenance mode of the storage.
    pub(crate) fn maintenance(&self) -> &Maintenance {
        &self.maintenance
    }

    /// The name of the storage.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// The store of the storage, for the work of a standby.
    pub(crate) fn store(&self) -> &Arc<Store> {
        &self.store
    }

    /// The publication of the commits to the connections.
    pub(crate) fn hub(&self) -> &Arc<Invalidations> {
        &self.invalidations
    }

    /// The clients of the read port, when the server has one.
    pub(crate) fn reads(&self) -> Option<&Arc<Reads>> {
        self.reads.as_ref()
    }

    /// Return the store and drop the rest of the storage.
    pub(crate) fn into_store(self) -> Arc<Store> {
        self.store
    }

    /// What the standby of the storage knows of its leader. The first call
    /// makes the storage a standby in the metrics.
    pub(crate) fn lag(&self) -> &Lag {
        self.metrics.standby.get_or_init(Lag::default)
    }

    /// Publish the last tid of the store after an apply of a standby without
    /// a read port, which has no client. Hand `vectors`, which the apply
    /// wrote, to the vector indexes.
    pub(crate) fn applied(&self, vectors: Vec<Put>) {
        self.invalidations.start_at(self.store.last_transaction());
        self.hands(vectors);
    }

    /// Start the catalog mirrors of the store when they do not run and the
    /// first registration key came. Hand `vectors` to the vector indexes.
    pub(crate) fn hands(&self, vectors: Vec<Put>) {
        if self.invalidations.follower().is_none() {
            self.start_catalog();
        }
        if let Some(indexes) = self.invalidations.follower().and_then(|m| m.vectors()) {
            for put in vectors {
                indexes.handed(put);
            }
        }
    }

    /// Return the status of the storage. It reads the store.
    pub(super) fn status(&self) -> status::Status {
        self.stats
            .status(self.store.last_transaction(), self.timeout)
    }

    /// Return the size of the files in the store directory, in bytes, as
    /// `zoe.Storage.getSize` gives it. The blob directory is not counted.
    pub(super) fn size(&self) -> io::Result<u64> {
        #[cfg(feature = "sim")]
        if self.in_memory {
            return Ok(0);
        }
        let mut size = 0;
        for entry in fs::read_dir(&self.path)? {
            let metadata = entry?.metadata()?;
            if metadata.is_file() {
                size += metadata.len();
            }
        }
        Ok(size)
    }
}

/// The stores that a server serves, each under its own name. All the
/// connections share it. A connection selects one store with `register`.
pub(crate) struct Storages {
    /// The storages, in the order of the configuration. No two have the
    /// same name.
    pub(super) storages: Vec<Arc<NamedStorage>>,
    /// The most invalidations that wait for one client. A connection gets
    /// its queues before `register` selects its storage.
    pub(super) client_queue: usize,
    /// The read pool of all the connections.
    pub(super) pool: Pool,
    /// The compression pool of all the connections.
    pub(super) compressor: Compressor,
    /// The places of the transactions of all the connections that hold a
    /// thread.
    pub(super) places: Places,
    /// The places of the downloads of all the connections.
    pub(super) downloads: Places,
    /// True for the read port: a client registers read-only only.
    pub(super) only_reads: bool,
}

impl Storages {
    /// Serve `storages`, whose names must differ. At most `client_queue`
    /// invalidations wait for one client. The read pool and the
    /// compression pool each have as many threads as the machine has
    /// cores. At most `TRANSACTIONS` transactions and `DOWNLOADS` downloads
    /// hold a thread.
    pub(crate) fn new(storages: Vec<Arc<NamedStorage>>, client_queue: usize) -> Self {
        Self {
            storages,
            client_queue,
            pool: Pool::new(Pool::cores()),
            compressor: Compressor::new(Pool::cores()),
            places: Places::new(TRANSACTIONS),
            downloads: Places::new(DOWNLOADS),
            only_reads: false,
        }
    }

    /// Let each client register read-only only.
    pub(crate) fn only_reads(mut self) -> Self {
        self.only_reads = true;
        self
    }

    /// Give the transactions `places`.
    #[cfg(test)]
    pub(crate) fn with_places(mut self, places: Places) -> Self {
        self.places = places;
        self
    }

    /// Give the downloads `places`.
    #[cfg(test)]
    pub(crate) fn with_downloads(mut self, places: Places) -> Self {
        self.downloads = places;
        self
    }

    /// Encode the staged pickles on `compressor`.
    #[cfg(test)]
    pub(crate) fn with_compressor(mut self, compressor: Compressor) -> Self {
        self.compressor = compressor;
        self
    }

    /// Run the calls that read on `pool`.
    pub(crate) fn with_pool(mut self, pool: Pool) -> Self {
        self.pool = pool;
        self
    }

    /// Return the storage named `name`.
    pub(crate) fn get(&self, name: &str) -> Option<&Arc<NamedStorage>> {
        self.storages.iter().find(|storage| storage.name == name)
    }

    /// Return the name of each storage whose store stays open when the
    /// server drops `storages`. A session that runs holds the store of its
    /// storage. A session that did not register yet holds every store.
    pub(crate) fn held(storages: &Arc<Self>) -> Vec<&str> {
        let all = Arc::strong_count(storages) > 1;
        storages
            .storages
            .iter()
            .filter(|storage| all || Arc::strong_count(&storage.store) > 1)
            .map(|storage| storage.name.as_str())
            .collect()
    }

    /// Stop the catalog mirrors of each storage, and wait for them.
    pub(crate) fn stop_catalogs(&self) {
        stop_catalogs(&self.storages);
    }

    /// End the pause of the pack, or of the close of the windows, of each
    /// store. Call it after the stop signal: the pack then calls its stop
    /// at once, not at the end of its pause.
    pub(crate) fn wake_packs(&self) {
        for storage in &self.storages {
            storage.store.pack_waker().wake();
        }
    }

    /// Tell the follower of the vectors of each store to stop. Do not wait
    /// for it: the stop of the catalog mirrors waits.
    pub(crate) fn signal_followers(&self) {
        for storage in &self.storages {
            if let Some(mirrors) = storage.invalidations.follower()
                && let Some(follower) = mirrors.follower()
            {
                follower.signal_stop();
            }
        }
    }

    /// Return the reply to `ruok`: the status of each storage. It reads the
    /// stores.
    pub(super) fn ruok(&self) -> String {
        let statuses: Vec<_> = self
            .storages
            .iter()
            .map(|storage| (storage.name.as_str(), storage.status()))
            .collect();
        status::ruok(&statuses)
    }
}

/// Stop the catalog mirrors of each of `storages`, and wait for them. All
/// get the signal first: a build of one store waits for the build of
/// another, which a single process runs one at a time, so a join before
/// the next signal could wait for a whole build.
pub(crate) fn stop_catalogs(storages: &[Arc<NamedStorage>]) {
    for storage in storages {
        Catalog::signal_stop(&storage.invalidations);
    }
    for storage in storages {
        Catalog::stop(&storage.invalidations);
    }
}
