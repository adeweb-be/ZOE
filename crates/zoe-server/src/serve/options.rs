//! The settings of a server: [`ServeOptions`] and the [`StorageOptions`]
//! of each store, the [`Address`] of the ZEO port, and their defaults.

use std::fmt;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::time::Duration;

use zoe_core::crypt::WrappingKey;
use zoe_core::{Options, StructuralMerges};

use super::Error;
use crate::defaults;
use crate::election::Elects;
use crate::protocol::catalog::CatalogConfig;
use crate::protocol::{self, Pool, Queues};
use crate::replication::Peer;
use crate::settings::StoreSettings;
use crate::tls::TlsOptions;

/// The default of `--max-frame-size`: 256 MiB. A `storea` or `restorea`
/// frame holds a whole record, and the store sets no limit on a record by
/// default. ZODB warns about a record of more than 16 MiB, and a blob chunk
/// is less than 64 KiB. So a stock client stays far below this limit.
pub const DEFAULT_MAX_FRAME_SIZE: NonZeroU32 = NonZeroU32::new(256 << 20).unwrap();

/// The default of `--replication-timeout`: 5 seconds.
pub const DEFAULT_REPLICATION_TIMEOUT: Duration = whole_seconds(defaults::REPLICATION_TIMEOUT);

/// The default of `--shutdown-timeout`: 30 seconds.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = whole_seconds(defaults::SHUTDOWN_TIMEOUT);

/// The default of `--idle-timeout`: 300 seconds. A stock client sends a
/// heartbeat every 60 seconds, so it keeps its connection.
pub const DEFAULT_IDLE_TIMEOUT: Duration = whole_seconds(defaults::IDLE_TIMEOUT);

/// Return the time of `text`, a whole number of seconds without a unit.
/// It reads the defaults that the command line shares.
const fn whole_seconds(text: &str) -> Duration {
    match u64::from_str_radix(text, 10) {
        Ok(seconds) => Duration::from_secs(seconds),
        Err(_) => panic!("a default time is whole seconds"),
    }
}

/// The address of the ZEO port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Address {
    /// A TCP address. A port of 0 takes a free port.
    Tcp(SocketAddr),
    /// The path of a unix domain socket. The server binds the path as it
    /// is, so a relative path is relative to the current directory, and
    /// the limit of 108 bytes of a socket address applies to the path as
    /// given.
    Unix(PathBuf),
}

impl From<SocketAddr> for Address {
    fn from(addr: SocketAddr) -> Self {
        Self::Tcp(addr)
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(addr) => addr.fmt(f),
            Self::Unix(path) => path.display().fmt(f),
        }
    }
}

/// A store that a server serves under a name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageOptions {
    pub(super) name: String,
    pub(super) path: PathBuf,
    pub(super) blob_dir: Option<PathBuf>,
    pub(super) read_only: bool,
    pub(crate) settings: StoreSettings,
    pub(super) encryption_key: Option<WrappingKey>,
    pub(super) embedding: zoe_vectors::Settings,
    pub(super) vectors: zoe_vectors::index::IndexKeys,
    pub(super) qdrant: crate::qdrant::QdrantKeys,
}

impl StorageOptions {
    /// Serve the store in `path` under the storage name `name`. The blob
    /// files go to `blobs` in the store directory.
    pub fn new(name: impl Into<String>, path: impl AsRef<Path>) -> Self {
        Self {
            name: name.into(),
            path: path.as_ref().to_path_buf(),
            blob_dir: None,
            read_only: defaults::READ_ONLY,
            settings: StoreSettings::default(),
            encryption_key: None,
            embedding: zoe_vectors::Settings::default(),
            vectors: zoe_vectors::index::IndexKeys::default(),
            qdrant: crate::qdrant::QdrantKeys::default(),
        }
    }

    /// Give the store the embedding provider of the keys `settings` (ADR
    /// 0072). The start checks the keys, reads their files and logs the
    /// provider before it opens the store. Without this call, or without a
    /// key, the store has no provider.
    #[must_use]
    pub fn embedding(mut self, settings: zoe_vectors::Settings) -> Self {
        self.embedding = settings;
        self
    }

    /// Give the vector indexes of the store the keys `keys` (ADR 0073,
    /// section 5): their memory and the rows below which an index has no
    /// graph. The command line checks the keys. Without this call, the
    /// keys take their defaults.
    #[must_use]
    pub fn vectors(mut self, keys: zoe_vectors::index::IndexKeys) -> Self {
        self.vectors = keys;
        self
    }

    /// Give the backend `qdrant` of the vector indexes of the store the
    /// keys `keys` (ADR 0073, section 5): the address of Qdrant, the file
    /// of its API key and the prefix of the collections. They serve with
    /// `vector-backend qdrant` only. The start reads the file of the key
    /// before it opens the store; the command line checks the keys.
    #[must_use]
    pub fn qdrant(mut self, keys: crate::qdrant::QdrantKeys) -> Self {
        self.qdrant = keys;
        self
    }

    /// Open the store with the wrapping key `key` (ADR 0065): the store
    /// gets `Options::encryption_key`. A new store is then encrypted, and
    /// an existing store must be encrypted under this key. Without this
    /// call, the store must be plain.
    #[must_use]
    pub fn encryption_key(mut self, key: WrappingKey) -> Self {
        self.encryption_key = Some(key);
        self
    }

    /// Keep the blob files of the store in `dir`. Each open of the store
    /// must give the same directory.
    #[must_use]
    pub fn blob_dir(mut self, dir: impl AsRef<Path>) -> Self {
        self.blob_dir = Some(dir.as_ref().to_path_buf());
        self
    }

    /// Serve the store for reads only, when `read_only` is true. The server
    /// opens the existing store with `Store::open_read_only_repairing`: it
    /// changes no byte of a store that was closed cleanly, and holds its
    /// lock. It repairs a store that a writer left open, and logs a
    /// warning. A store with blobs must get its blob directory, or the
    /// start fails.
    #[must_use]
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Pack the store without garbage collection, when `pack_gc` is false:
    /// a pack keeps the objects that no reader can reach, and removes old
    /// revisions only. The store gets `Options::pack_gc` false. Without
    /// this call, a pack collects garbage.
    #[must_use]
    pub fn pack_gc(mut self, pack_gc: bool) -> Self {
        self.settings.pack_gc = Some(pack_gc);
        self
    }

    /// Drop a consumer of the outbox of the store that falls behind by
    /// more than `age`. The store gets `Options::outbox_max_age`. Without
    /// this call, the store takes [`ServeOptions::outbox_max_age`].
    #[must_use]
    pub fn outbox_max_age(mut self, age: Duration) -> Self {
        self.settings.outbox_max_age = Some(age);
        self
    }
}

/// What decides which server of a pair leads.
#[derive(Debug, Clone)]
pub(super) enum Election {
    /// The Lease of the pod of the server.
    Kubernetes,
    /// The Lease of a test.
    #[cfg(test)]
    Given(Elects),
}

/// The settings of a server.
#[derive(Debug, Clone)]
pub struct ServeOptions {
    pub(super) storages: Vec<StorageOptions>,
    pub(super) listen: Address,
    pub(super) admin_listen: Option<SocketAddr>,
    pub(super) mcp_listen: Option<SocketAddr>,
    pub(super) replication_listen: Option<SocketAddr>,
    pub(super) read_listen: Option<SocketAddr>,
    pub(super) peer: Option<Peer>,
    pub(super) election: Option<Election>,
    pub(super) replication_timeout: Duration,
    pub(super) mcp_principal: Option<zoe_mcp::Principal>,
    pub(super) mcp_answers_memory: usize,
    pub(super) feed_connections: NonZeroUsize,
    pub(super) scrub_interval: Duration,
    pub(super) scrub_rate: NonZeroU64,
    pub(super) queues: Queues,
    pub(crate) settings: StoreSettings,
    pub(super) max_frame_size: NonZeroU32,
    pub(super) shutdown_timeout: Duration,
    pub(super) idle_timeout: Duration,
    pub(super) transaction_timeout: Duration,
    pub(super) blocking_threads: Option<NonZeroUsize>,
    pub(super) read_only: bool,
    pub(super) shared_blob_dir: bool,
    pub(super) tls: Option<TlsOptions>,
    pub(super) structural_merges: StructuralMerges,
    pub(super) resolution_log: Option<PathBuf>,
    pub(super) conflict_log: Option<PathBuf>,
    pub(super) conflict_log_size: u64,
    pub(super) catalog: CatalogConfig,
}

impl ServeOptions {
    /// Serve the store in `path` under the storage name `1`, the default of
    /// ZEO. Listen on a free port of 127.0.0.1, with frames of at most
    /// [`DEFAULT_MAX_FRAME_SIZE`] bytes. The invalidation queue covers
    /// 100,000 transactions, and 1,000 invalidations can wait for one
    /// client. A stop waits at most [`DEFAULT_SHUTDOWN_TIMEOUT`] for the
    /// calls and the connections, then closes the stores. A
    /// connection that sends no frame for [`DEFAULT_IDLE_TIMEOUT`], while
    /// no call of the connection runs, closes.
    /// The calls that read run on as many threads as the machine has
    /// cores.
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self::with_storages([StorageOptions::new(protocol::STORAGE_NAME, path)])
    }

    /// Serve `storages`, with the defaults of [`ServeOptions::new`]. The
    /// names must differ, and one storage at least is necessary.
    pub fn with_storages(storages: impl IntoIterator<Item = StorageOptions>) -> Self {
        Self {
            storages: storages.into_iter().collect(),
            listen: Address::Tcp(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
            admin_listen: None,
            mcp_listen: None,
            replication_listen: None,
            read_listen: None,
            peer: None,
            election: None,
            replication_timeout: DEFAULT_REPLICATION_TIMEOUT,
            mcp_principal: None,
            mcp_answers_memory: defaults::MCP_ANSWERS_MEMORY,
            feed_connections: defaults::FEED_CONNECTIONS,
            scrub_interval: Duration::ZERO,
            scrub_rate: defaults::SCRUB_RATE,
            queues: Queues::DEFAULT,
            settings: StoreSettings::default(),
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
            transaction_timeout: Duration::ZERO,
            blocking_threads: None,
            read_only: defaults::READ_ONLY,
            shared_blob_dir: false,
            tls: None,
            structural_merges: StructuralMerges::default(),
            resolution_log: None,
            conflict_log: None,
            conflict_log_size: crate::conflicts::DEFAULT_SIZE,
            catalog: CatalogConfig::default(),
        }
    }

    /// Listen on `addr`: a `SocketAddr`, or an [`Address`]. A port of 0
    /// takes a free port. On a unix domain socket, the start removes a
    /// socket file at the path on which no process accepts connections,
    /// and the stop removes the socket file of the server.
    #[must_use]
    pub fn listen(mut self, addr: impl Into<Address>) -> Self {
        self.listen = addr.into();
        self
    }

    /// Open the admin port on `addr`: an HTTP port with `/healthz`,
    /// `/readyz`, `/metrics`, `/feed` and the admin calls of `/admin/`. A
    /// port of 0 takes a free port. Without this call, the server opens no
    /// admin port.
    #[must_use]
    pub fn admin_listen(mut self, addr: SocketAddr) -> Self {
        self.admin_listen = Some(addr);
        self
    }

    /// Open the MCP listener on `addr`: the read-only ops tools, the
    /// prompts and the tail of each storage over MCP with streamable HTTP,
    /// on the path `/mcp`. A port of 0 takes a free port. Without this call,
    /// the server opens no MCP listener.
    ///
    /// The listener speaks TLS with the files of [`ServeOptions::tls`].
    /// An address that is not loopback needs TLS with a client CA:
    /// `Server::start` fails with `Error::McpNeedsClientCa` without it,
    /// because the tools give decoded object state.
    #[must_use]
    pub fn mcp_listen(mut self, addr: SocketAddr) -> Self {
        self.mcp_listen = Some(addr);
        self
    }

    /// Open the replication port on `addr` (ADR 0075): it gives a whole
    /// copy of each store, then each later commit, to `zoe backup --server`.
    /// A port of 0 takes a free port. Without this call, the server opens no
    /// replication port.
    ///
    /// The port speaks TLS with the files of [`ServeOptions::tls`]. It
    /// refuses the stream of an encrypted store without TLS.
    #[must_use]
    pub fn replication_listen(mut self, addr: SocketAddr) -> Self {
        self.replication_listen = Some(addr);
        self
    }

    /// Open the read port on `addr` (ADR 0075, section 7): a port of the ZEO
    /// protocol for clients that only read. Each write there fails with
    /// `ReadOnlyError`. A port of 0 takes a free port. Without this call,
    /// the server opens no read port.
    ///
    /// The port is open while the server leads, and while it follows its
    /// peer ([`ServeOptions::peer`]). A standby shows only the commits that
    /// its leader published. The connections go on when it takes the lead.
    ///
    /// The port speaks TLS with the files of [`ServeOptions::tls`].
    #[must_use]
    pub fn read_listen(mut self, addr: SocketAddr) -> Self {
        self.read_listen = Some(addr);
        self
    }

    /// Make the server one of a pair (ADR 0075), whose other server has its
    /// replication port on `address`, as `HOST:PORT`. The server resolves
    /// the host at each connection. Without this call, the server has no
    /// peer.
    ///
    /// The server asks its peer at its start, then leads, follows as a
    /// standby or waits. It keeps its ZEO port closed until it leads. A
    /// server whose stores are empty, or are the stores of a standby,
    /// follows. `Server::start` fails with `Error::Peer` for a shared blob directory,
    /// a read-only storage and a fork.
    #[must_use]
    pub fn peer(mut self, address: impl Into<String>) -> Self {
        self.peer = Some(Peer {
            address: address.into(),
            tls: None,
        });
        self
    }

    /// Speak TLS on the connection to the peer. The certificate of the peer
    /// must be valid for the host of its address. It has no use without
    /// [`ServeOptions::peer`], which comes first.
    #[must_use]
    pub fn peer_tls(mut self, tls: zoe_client::TlsOptions) -> Self {
        if let Some(peer) = &mut self.peer {
            peer.tls = Some(tls);
        }
        self
    }

    /// Let a Lease of Kubernetes decide which server of the pair leads (ADR
    /// 0075, section 6). The standby in sync then takes the place of a
    /// leader that is gone, and no person promotes a server. The server runs
    /// in a pod of a StatefulSet, with its name in the environment variable
    /// `POD_NAME`, and its service account can get, create and update the
    /// Lease. The first label of the address of the peer is the name of the
    /// other pod. `Server::start` fails with `Error::Election` without them.
    /// It has no use without [`ServeOptions::peer`].
    #[must_use]
    pub fn kubernetes_election(mut self) -> Self {
        self.election = Some(Election::Kubernetes);
        self
    }

    /// Let the Lease of `elects` decide which server of the pair leads.
    #[cfg(test)]
    pub(crate) fn elects(mut self, elects: Elects) -> Self {
        self.election = Some(Election::Given(elects));
        self
    }

    /// Return the election of the server, or `None` when a person promotes
    /// it. It sends no request.
    pub(super) fn election(&self) -> Result<Option<Elects>, Error> {
        let (Some(peer), Some(election)) = (&self.peer, &self.election) else {
            return Ok(None);
        };
        match election {
            Election::Kubernetes => Elects::on_kubernetes(&peer.address)
                .map(Some)
                .map_err(Error::Election),
            #[cfg(test)]
            Election::Given(elects) => Ok(Some(elects.clone())),
        }
    }

    /// Wait at most `timeout` for the standby of the pair (ADR 0075, section
    /// 4). When the standby confirms nothing for longer, or no standby is
    /// connected for longer, the server writes the row `solo` into its
    /// stores and acknowledges the commits alone, until the standby caught
    /// up. The default is [`DEFAULT_REPLICATION_TIMEOUT`]. It has no use
    /// without [`ServeOptions::peer`].
    #[must_use]
    pub fn replication_timeout(mut self, timeout: Duration) -> Self {
        self.replication_timeout = timeout;
        self
    }

    /// Run each session of the MCP listener as `principal` (ADR 0074): a
    /// session gets only the content tools, and each result holds only
    /// what the principal may see. Without this call, each session is the
    /// ops role. It has no use without [`ServeOptions::mcp_listen`].
    #[must_use]
    pub fn mcp_principal(mut self, principal: zoe_mcp::Principal) -> Self {
        self.mcp_principal = Some(principal);
        self
    }

    /// Bound each answer cache of the MCP listener to `bytes` (ADR 0074,
    /// section 11). A listener with a principal has one cache for each
    /// storage. 0 turns the caches and their tools off. Without this call,
    /// the bound is 64 MiB.
    #[must_use]
    pub fn mcp_answers_memory(mut self, bytes: usize) -> Self {
        self.mcp_answers_memory = bytes;
        self
    }

    /// Serve at most `streams` streams of the feed at once on the admin
    /// port, for all the storages together. A request past it gets 503.
    /// Without this call, the bound is 32.
    #[must_use]
    pub fn feed_connections(mut self, streams: NonZeroUsize) -> Self {
        self.feed_connections = streams;
        self
    }

    /// Run a walk of the scrub of each store every `interval`: the first
    /// one `interval` after the start, and each next one `interval` after
    /// the end of the one before. A walk reads every frame and every blob
    /// file of the store on a thread of its own, and logs each fault at
    /// ERROR. Zero, the default, runs no walk.
    #[must_use]
    pub fn scrub_interval(mut self, interval: Duration) -> Self {
        self.scrub_interval = interval;
        self
    }

    /// Let a walk of the scrub read at most `rate` bytes in a second.
    /// Without this call, the rate is 16 MiB in a second.
    #[must_use]
    pub fn scrub_rate(mut self, rate: NonZeroU64) -> Self {
        self.scrub_rate = rate;
        self
    }

    /// Let `getInvalidations` cover at most `transactions` commits. A
    /// client that is further behind gets nil and verifies its cache.
    #[must_use]
    pub fn invalidation_queue_size(mut self, transactions: usize) -> Self {
        self.queues.invalidations = transactions;
        self
    }

    /// Let `getInvalidations` cover every commit after a tid whose time is
    /// less than `age` before the clock of the server, past the
    /// invalidation queue size, as the key `invalidation-age` of ZEO.
    /// Zero, the default, turns it off.
    #[must_use]
    pub fn invalidation_age(mut self, age: Duration) -> Self {
        self.queues.invalidation_age = age;
        self
    }

    /// Let at most `messages` invalidations wait for one client. Past it,
    /// the server closes the connection of the client. A size of 0 lets 1
    /// message wait.
    #[must_use]
    pub fn client_queue_size(mut self, messages: usize) -> Self {
        self.queues.client = messages;
        self
    }

    /// Fail a vote that waits longer than `timeout` for the lock of an
    /// object with `ConflictError`. Without this call, the store keeps its
    /// default.
    #[must_use]
    pub fn lock_timeout(mut self, timeout: Duration) -> Self {
        self.settings.lock_timeout = Some(timeout);
        self
    }

    /// Close a connection that sends a frame longer than `bytes`, before
    /// the server reserves memory for the frame.
    #[must_use]
    pub fn max_frame_size(mut self, bytes: NonZeroU32) -> Self {
        self.max_frame_size = bytes;
        self
    }

    /// Let a stop of the server wait at most `timeout` for the calls and
    /// the connections. The stores close after it. A stop first waits
    /// for each connection to end by itself. At the end of the timeout less
    /// 1 second, or less half the timeout when that is shorter, it drops
    /// the connections that remain. Then it waits for their sessions until
    /// the end of the timeout. A session that still runs then keeps the
    /// store of that session open: that store does not close cleanly. The
    /// other stores close.
    #[must_use]
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Close a connection that sends no frame for `timeout` while no call
    /// of the connection runs. The time counts from the accept for the
    /// protocol of the client. Then it counts from the later of two times:
    /// the last frame that the server read, a heartbeat included, and the
    /// end of the last call of the connection. A call runs until it puts
    /// its reply, and a download until it ends. Also close a connection
    /// when a frame waits for the client and its socket takes no byte for
    /// `timeout`, whether a call runs or not. The close stops the writer at
    /// once, as a close of the hub does. The calls that arrived run, up to
    /// the first reply that cannot be queued, then the open transaction
    /// aborts. A timeout of 0 closes no connection.
    #[must_use]
    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Close the connection of a transaction that stays open for longer
    /// than `timeout` after a vote that passed or that listed conflicts, as
    /// the key `transaction-timeout` of ZEO does. The transaction holds its
    /// locks from that vote until it ends. The close aborts it and releases
    /// its locks, and the server logs one ERROR line. The calls of the
    /// transaction that wait do not run. A connection without a voted
    /// transaction stays open, whatever its idle time. A timeout of 0, the
    /// default, closes no connection for this reason.
    #[must_use]
    pub fn transaction_timeout(mut self, timeout: Duration) -> Self {
        self.transaction_timeout = timeout;
        self
    }

    /// Run the calls that read, such as `loadBefore`, on at most `threads`
    /// threads at once, for all the connections together. Without this
    /// call, the server uses as many threads as the machine has cores. A
    /// transaction, a download and a pack each run on a thread of their
    /// own, so a vote that waits for a lock holds no thread of the pool.
    #[must_use]
    pub fn blocking_threads(mut self, threads: NonZeroUsize) -> Self {
        self.blocking_threads = Some(threads);
        self
    }

    /// The number of threads of the read pool: the option, or the number of
    /// cores, or 1 when that number is not known.
    pub(super) fn pool_threads(&self) -> NonZeroUsize {
        self.blocking_threads.unwrap_or_else(Pool::cores)
    }

    /// Serve every store for reads only, when `read_only` is true, as
    /// [`StorageOptions::read_only`] does for one store.
    #[must_use]
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Pack every store without garbage collection, when `pack_gc` is
    /// false, as [`StorageOptions::pack_gc`] does for one store. A store
    /// packs with garbage collection only when both are true.
    #[must_use]
    pub fn pack_gc(mut self, pack_gc: bool) -> Self {
        self.settings.pack_gc = Some(pack_gc);
        self
    }

    /// Drop a consumer of the outbox that falls behind by more than `age`,
    /// in each store whose [`StorageOptions::outbox_max_age`] gives no
    /// other time. Without this call, the time is 7 days.
    #[must_use]
    pub fn outbox_max_age(mut self, age: Duration) -> Self {
        self.settings.outbox_max_age = Some(age);
        self
    }

    /// Accept `storeBlobShared` when `shared` is true: the clients share
    /// the blob directory of each store, and give the name of a blob file
    /// in the directory of its oid. `Server::start` then makes the blob
    /// directory of each store that is not read-only ready: the layout file
    /// and `tmp/`. So a client can create the directory of an oid before
    /// the first blob of the store. Without this call, `storeBlobShared`
    /// fails the vote with an error that names `shared-blob-dir`.
    #[must_use]
    pub fn shared_blob_dir(mut self, shared: bool) -> Self {
        self.shared_blob_dir = shared;
        self
    }

    /// Run the structural merges (tier 1) of each store with `merges`: the
    /// mode of their classes and the rules of ADR 0042. Without this call,
    /// tier 1 is on for every class and the rules are off.
    #[must_use]
    pub fn structural_merges(mut self, merges: StructuralMerges) -> Self {
        self.structural_merges = merges;
        self
    }

    /// Write one JSON line for each result of tier 1 or tier 2, in a vote or
    /// in an undo, to the file `path`, in append mode (ADR 0042). The start
    /// creates the file, and fails when it cannot open it. Without this
    /// call, the server writes no such line.
    #[must_use]
    pub fn resolution_log(mut self, path: impl AsRef<Path>) -> Self {
        self.resolution_log = Some(path.as_ref().to_path_buf());
        self
    }

    /// Write one record for each conflict of a vote to the file `path`, in
    /// append mode, with the mode 0600 when the start creates it (ADR 0068,
    /// section 3). The start fails when it cannot open the file, and when
    /// a store is encrypted. Without this call, the server writes no
    /// record.
    #[must_use]
    pub fn conflict_log(mut self, path: impl AsRef<Path>) -> Self {
        self.conflict_log = Some(path.as_ref().to_path_buf());
        self
    }

    /// Bound the length of the file of `conflict_log` to `bytes`: a record
    /// that would pass it is not written. Without this call, the bound is
    /// 1 GiB.
    #[must_use]
    pub fn conflict_log_size(mut self, bytes: u64) -> Self {
        self.conflict_log_size = bytes;
        self
    }

    /// Bound the memory of the catalog mirrors of each store with a
    /// registered catalog to `bytes` (ADR 0059, section 6). A build, a
    /// rebase or a growth that would pass it drops the mirror that answered
    /// a query least recently. Without this call, the bound is 2 GiB.
    #[must_use]
    pub fn catalog_memory(mut self, bytes: usize) -> Self {
        self.catalog.0.memory = bytes;
        self
    }

    /// Keep the change set of a commit in the mirror window until `tids`
    /// newer change sets exist. Without this call, 10,000.
    #[must_use]
    pub fn catalog_window_tids(mut self, tids: usize) -> Self {
        self.catalog.0.window_tids = tids;
        self
    }

    /// Keep the change set of a commit in the mirror window at most `age`.
    /// Without this call, 10 minutes.
    #[must_use]
    pub fn catalog_window_seconds(mut self, age: Duration) -> Self {
        self.catalog.0.window = age;
        self
    }

    /// Rebase a mirror when the overrides of its last tid hold more than
    /// `rows` rows. Without this call, 20,000.
    #[must_use]
    pub fn catalog_rebase_rows(mut self, rows: usize) -> Self {
        self.catalog.0.rebase_rows = rows;
        self
    }

    /// Let a catalog query wait at most `wait` for the mirror to apply the
    /// commits of its snapshot. Past it, the reply is the reason `lag`.
    /// Without this call, 1 second.
    #[must_use]
    pub fn catalog_wait(mut self, wait: Duration) -> Self {
        self.catalog.0.wait = wait;
        self
    }

    /// Give the catalog mirrors of each store the hooks `hooks`. Only the
    /// tests use them.
    #[doc(hidden)]
    #[must_use]
    pub fn catalog_hooks(mut self, hooks: zoe_catalog::Hooks) -> Self {
        self.catalog.0.hooks = hooks;
        self
    }

    /// The settings of the catalog mirrors of each store.
    pub(super) fn catalog_config(&self) -> zoe_catalog::Config {
        self.catalog.0.clone()
    }

    /// Speak TLS on the ZEO port with the files of `tls`. `Server::start`
    /// reads them before it listens, so a file that does not read creates
    /// no store. TLS needs a TCP address: on a unix domain socket, the
    /// start fails. Without this call, the ZEO port speaks plain TCP.
    #[must_use]
    pub fn tls(mut self, tls: TlsOptions) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Tell if the server serves the store of `storage` for reads only.
    pub(super) fn is_read_only(&self, storage: &StorageOptions) -> bool {
        self.read_only || storage.read_only
    }

    /// The options of the store of `storage`.
    pub(super) fn store_options(&self, storage: &StorageOptions) -> Options {
        let mut options = self.settings.options(&storage.settings);
        options.blob_dir.clone_from(&storage.blob_dir);
        options.encryption_key.clone_from(&storage.encryption_key);
        options.structural_merges = self.structural_merges.clone();
        options.structural_merges.resolution_log = self.resolution_log.is_some();
        options.await_standby = self.peer.is_some();
        options.open_standby = self.peer.is_some();
        options
    }

    /// Check that one storage at least is given, that no name comes twice,
    /// and that no storage with an encryption key has a shared blob
    /// directory: its clients would read the sealed blob files in place
    /// (ADR 0065, section 8).
    pub(super) fn check_storages(&self) -> Result<(), Error> {
        if self.storages.is_empty() {
            return Err(Error::Storages("no storage to serve".to_owned()));
        }
        if self.shared_blob_dir
            && let Some(storage) = self.storages.iter().find(|s| s.encryption_key.is_some())
        {
            return Err(Error::Storages(format!(
                "the storage {} is encrypted: an encrypted store has no shared blob directory \
                (--shared-blob-dir)",
                storage.name
            )));
        }
        for (n, storage) in self.storages.iter().enumerate() {
            if self.storages[..n].iter().any(|s| s.name == storage.name) {
                return Err(Error::Storages(format!(
                    "the storage name {} comes twice",
                    storage.name
                )));
            }
        }
        if self.peer.is_none() {
            return Ok(());
        }
        // ADR 0075, section 10. A fork shows only when its store is open.
        if self.shared_blob_dir {
            return Err(Error::Peer(
                "a server with a peer has no shared blob directory (--shared-blob-dir): the \
                 clients would mount the directory of one server"
                    .to_owned(),
            ));
        }
        if let Some(storage) = self.storages.iter().find(|s| self.is_read_only(s)) {
            return Err(Error::Peer(format!(
                "the storage {} is read-only: a standby writes what its leader sends",
                storage.name
            )));
        }
        Ok(())
    }
}
