//! `zoe serve` as a library: [`Server`] serves stores with the ZEO 6
//! msgpack protocol, each under its own storage name.
//!
//! A client selects a store with the storage name that it gives to
//! `register`. Each store has its own lock manager and its own
//! invalidations, so commits on different stores never wait for each
//! other.
//!
//! The binary runs it until SIGTERM or SIGINT. A test runs it in its own
//! process with [`Server::start`] and [`Server::stop`].
//!
//! The ZEO port is a TCP address or a unix domain socket ([`Address`]). The
//! server removes a stale socket file at its start, and its own socket file
//! at its stop.
//!
//! With [`TlsOptions`], the ZEO port speaks TLS. A client CA makes a client
//! certificate necessary, and the holder of a certificate of the read-only
//! client CA registers read-only only. A failed handshake closes only its
//! connection. TLS needs a TCP address.
//!
//! A stop waits at most the shutdown timeout for the calls and the
//! connections. The stores close after it. The server stops accepting
//! connections, and each connection reads no more calls. The calls that
//! the server already received run, so a `tpc_finish` that the
//! server received commits and gets its reply. A running pack stops between
//! two of its steps. Then the open transaction of
//! each connection aborts, and each connection sends the frames that wait
//! and shuts down its side. Each connection reads and drops the bytes that
//! its client sends after the stop, so its close is not a reset. It closes
//! when the client closes, or when the client has every byte that the
//! server sent. Then the stores close.
//!
//! With [`ServeOptions::peer`], the server is one of a pair (ADR 0075). A
//! leader publishes each commit after its standby confirmed it. Its ZEO port
//! and its MCP listener accept clients, and `/readyz` gives 200, once the
//! standby is in sync or the server acknowledges alone. A stop keeps the
//! connection of the standby until the clients have their replies.
//!
//! With [`ServeOptions::mcp_listen`], the server also serves the read-only
//! ops tools of `zoe mcp` and the content tools over MCP with streamable
//! HTTP, on the stores that it holds open. With
//! [`ServeOptions::mcp_principal`], each session gets only the content
//! tools, as that principal.
//!
//! `options` holds the settings of a server, `listener` the ZEO port: its
//! socket, the accept loop and the count of the connections, and `mcp` the
//! MCP listener.

pub(crate) mod failures;
mod listener;
mod mask;
mod mcp;
mod options;
mod replication;

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::{Notify, watch};
use zoe_core::{Options, Store, ZoeError};

use crate::admin::{self, Health, StoreHealth};
use crate::conflicts::ConflictLog;
use crate::feed::Feeds;
use crate::protocol::scrub::Scrubber;
use crate::protocol::{self, NamedStorage, Pool, ResolutionLog, Stopping, Storages};
use crate::replication::{Leader, Leading, Opened, Peer, Standby};
use crate::runtime::Tokio;
use crate::tls::Tls;
pub use crate::tls::TlsOptions;
use listener::{Listener, SocketFile, Tasks, accept, bind_tcp};
pub(crate) use mask::block_stop_signals;
pub use options::{
    Address, DEFAULT_IDLE_TIMEOUT, DEFAULT_MAX_FRAME_SIZE, DEFAULT_REPLICATION_TIMEOUT,
    DEFAULT_SHUTDOWN_TIMEOUT, ServeOptions, StorageOptions,
};
/// The principal of the sessions of the MCP listener.
pub use zoe_mcp::Principal;

/// The last part of the shutdown timeout, in which a stop closes the
/// connections that did not end and waits for their sessions. When the
/// timeout is shorter than twice this part, the stop uses the last half of
/// the timeout.
const FORCED_CLOSE: Duration = Duration::from_secs(1);

/// The longest shutdown timeout: 2^32 - 1 seconds, about 136 years. A
/// longer timeout counts as this one, so the deadline of a stop never
/// overflows the clock.
const LONGEST_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(4_294_967_295);

/// Why a server did not start.
#[derive(Debug)]
pub enum Error {
    /// The options give no storage, or give a storage name twice.
    Storages(String),
    /// The server cannot listen on the address. On a unix domain socket,
    /// the error is `AddrInUse` when another process accepts connections on
    /// the path, and `AlreadyExists` when the path is not a socket.
    Listen(Address, io::Error),
    /// The server cannot listen on the address of the admin port.
    AdminListen(SocketAddr, io::Error),
    /// The server cannot listen on the address of the MCP listener.
    McpListen(SocketAddr, io::Error),
    /// The server cannot listen on the address of the replication port.
    ReplicationListen(SocketAddr, io::Error),
    /// The address of the MCP listener is not a loopback address, and the
    /// server has no TLS with a client CA.
    McpNeedsClientCa(SocketAddr),
    /// The store does not open.
    Store(PathBuf, ZoeError),
    /// The async runtime does not start.
    Runtime(io::Error),
    /// A file of TLS does not read or does not fit, or the address is a
    /// unix domain socket.
    Tls(String),
    /// The resolution log does not open.
    ResolutionLog(PathBuf, io::Error),
    /// The conflict log does not open.
    ConflictLog(PathBuf, io::Error),
    /// The conflict log is set, and the store of this storage is
    /// encrypted.
    SealedConflictLog(String),
    /// The client of the backend `qdrant` of this storage does not open:
    /// its keys, or the file of its API key.
    Qdrant(String, String),
    /// The server has a peer, and an option or a store that a pair of
    /// servers refuses.
    Peer(String),
    /// The embedding provider of this storage does not open: a key file
    /// does not read, or an `https` endpoint finds no certificate.
    Embedding(String, zoe_vectors::Refused),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storages(message) => f.write_str(message),
            Self::Listen(addr, error) => write!(f, "cannot listen on {addr}: {error}"),
            Self::AdminListen(addr, error) => {
                write!(f, "cannot listen on the admin address {addr}: {error}")
            }
            Self::McpListen(addr, error) => {
                write!(f, "cannot listen on the MCP address {addr}: {error}")
            }
            Self::ReplicationListen(addr, error) => {
                write!(
                    f,
                    "cannot listen on the replication address {addr}: {error}"
                )
            }
            Self::McpNeedsClientCa(addr) => write!(
                f,
                "--mcp-listen {addr} is not a loopback address: it needs --tls-cert and \
                 --tls-client-ca, because the tools give decoded object state"
            ),
            Self::Store(path, error) => write!(f, "{}: {error}", path.display()),
            Self::Runtime(error) => write!(f, "cannot start the runtime: {error}"),
            Self::Tls(message) => write!(f, "TLS: {message}"),
            Self::ResolutionLog(path, error) => {
                write!(f, "the resolution log {}: {error}", path.display())
            }
            Self::ConflictLog(path, error) => {
                write!(f, "the conflict log {}: {error}", path.display())
            }
            Self::SealedConflictLog(name) => write!(
                f,
                "storage {name}: an encrypted store refuses --conflict-log: \
                 a record holds pickles in plain bytes"
            ),
            Self::Peer(message) => write!(f, "--peer: {message}"),
            Self::Embedding(name, error) => write!(f, "storage {name}: {error}"),
            Self::Qdrant(name, error) => write!(f, "storage {name}: {error}"),
        }
    }
}

impl std::error::Error for Error {}

/// A running server. Dropping it stops it.
pub struct Server {
    runtime: Option<Runtime>,
    storages: Option<Arc<Storages>>,
    /// The address that the server listens on, with the port that it took.
    /// On a standby, the address that the options give.
    address: Address,
    /// The address of the peer that a standby follows.
    peer: Option<String>,
    /// The socket file of a unix domain socket. The stop removes it.
    socket_file: Option<SocketFile>,
    /// The address of the admin port, when the server has one.
    admin: Option<SocketAddr>,
    /// The address of the MCP listener, when the server has one.
    mcp: Option<SocketAddr>,
    /// The address of the replication port, when the server has one.
    replication: Option<SocketAddr>,
    /// The MCP server of the listener. The stop waits for its calls.
    mcp_server: Option<Arc<zoe_mcp::Http>>,
    /// The sender of the stop to the accept loop and to each connection.
    stop_signal: watch::Sender<bool>,
    /// The sender of the stop to the replication port of a leader and to its
    /// connections: they stop after the clients. `None` without a pair.
    pair_signal: Option<watch::Sender<bool>>,
    /// The thread of the scrub, when the server has a scrub interval.
    scrubber: Option<Scrubber>,
    /// The accept loop and the connections that run.
    tasks: Arc<Tasks>,
    /// The connections of the replication port of a leader. Without a pair,
    /// they count in `tasks`.
    pair_tasks: Arc<Tasks>,
    shutdown_timeout: Duration,
    /// SIGTERM and SIGINT, when the start handled them.
    signals: Option<Signals>,
    /// The times of the stop. The stop sets them once.
    #[cfg(test)]
    stop_times: Arc<std::sync::OnceLock<StopTimes>>,
}

/// The ports that a standby does not open.
struct Ports {
    /// The ZEO port, with the address that it took.
    listener: Listener,
    address: Address,
    socket_file: Option<SocketFile>,
    /// The MCP listener and the replication port. Each accepts after the
    /// open of the stores.
    mcp: Option<(TcpListener, SocketAddr)>,
    replication: Option<(TcpListener, SocketAddr)>,
}

impl Ports {
    /// Listen on each address that `options` give, in `runtime`.
    fn bind(runtime: &Runtime, options: &ServeOptions) -> Result<Self, Error> {
        let _enter = runtime.enter();
        let failed = |error| Error::Listen(options.listen.clone(), error);
        let (listener, socket_file) = Listener::bind(&options.listen).map_err(failed)?;
        let address = listener.address().map_err(failed)?;
        Ok(Self {
            listener,
            address,
            socket_file,
            mcp: Self::bind_tcp(options.mcp_listen, Error::McpListen)?,
            replication: Self::bind_tcp(options.replication_listen, Error::ReplicationListen)?,
        })
    }

    /// Listen on `listen`, when the options give it. Return the listener
    /// with the address that it took.
    fn bind_tcp(
        listen: Option<SocketAddr>,
        failed: fn(SocketAddr, io::Error) -> Error,
    ) -> Result<Option<(TcpListener, SocketAddr)>, Error> {
        let Some(listen) = listen else {
            return Ok(None);
        };
        bind_tcp(listen)
            .and_then(|listener| {
                let addr = listener.local_addr()?;
                Ok(Some((listener, addr)))
            })
            .map_err(|error| failed(listen, error))
    }
}

/// What makes the storage of each store: the options, and what the start
/// opened before the stores.
struct Builder {
    options: Arc<ServeOptions>,
    resolution_log: Option<Arc<ResolutionLog>>,
    conflict_log: Option<Arc<ConflictLog>>,
    /// The embedding provider and the maker of the external vector indexes
    /// of each storage.
    embedders: Vec<Option<Arc<zoe_vectors::Embedder>>>,
    externals: Vec<Option<zoe_vectors::index::Externals>>,
}

impl Builder {
    /// Return the storage number `n` of the options, with the open store
    /// `store`. A standby embeds no text: it gets the vectors of its leader.
    fn storage(&self, n: usize, store: Arc<Store>, standby: bool) -> NamedStorage {
        let options = &*self.options;
        let storage = &options.storages[n];
        let read_only = options.is_read_only(storage);
        let embedder = self.embedders[n].clone();
        let mut catalog = options.catalog_config();
        catalog.vectors = Some(zoe_vectors::index::HolderConfig {
            external: self.externals[n].clone(),
            ..storage.vectors.holder()
        });
        // The follower of the vectors calls the provider of the store (ADR
        // 0071, section 6).
        let embeds = embedder.as_ref().filter(|_| !standby);
        catalog.follower = embeds.map(|embedder| zoe_vectors::follower::Config {
            models: vec![zoe_vectors::follower::Model::of(embedder)],
            read_only,
            ..zoe_vectors::follower::Config::default()
        });
        NamedStorage::new(&storage.name, &storage.path, store, options.queues)
            .read_only(read_only)
            .resolution_log(self.resolution_log.clone())
            .conflict_log(self.conflict_log.clone())
            .shared_blob_dir(options.shared_blob_dir)
            .timeout(!options.idle_timeout.is_zero() || !options.transaction_timeout.is_zero())
            .transaction_timeout(
                (!options.transaction_timeout.is_zero()).then_some(options.transaction_timeout),
            )
            .catalog(catalog)
            .embedder(embedder)
    }

    /// Return the storage number `n` as one of a standby, with the walks of
    /// the scrub of its store. The mirrors of a store that is not whole
    /// start after the end of its copy.
    fn standby(&self, n: usize, store: Arc<Store>) -> io::Result<Opened> {
        let whole = store.standby() == Some(zoe_core::Standby::Complete);
        let named = self.storage(n, store, true);
        // The metrics give the role from now on.
        named.lag();
        let scrubber = Scrubber::start(
            vec![protocol::scrub::target(&named)],
            self.options.scrub_interval,
            zoe_core::Pace::new(self.options.scrub_rate),
        )?;
        if whole {
            named.start_catalog();
        }
        Ok(Opened::new(named, scrubber))
    }
}

/// Tell if a server with a peer leads (ADR 0075, section 6). `stores` are
/// its open stores, in the order of `options`.
///
/// A store with the row `standby` follows the peer, and so does a server
/// whose stores are all empty: it copies them. A server with another store
/// leads. A server has one role, so a standby beside a store that leads is
/// an error.
fn leads(options: &ServeOptions, stores: &[Arc<Store>]) -> Result<bool, Error> {
    let find = |of: fn(&Store) -> bool| {
        let n = stores.iter().position(|store| of(store))?;
        Some(options.storages[n].name.as_str())
    };
    let standby = find(|store| store.standby().is_some());
    let leader =
        find(|store| store.standby().is_none() && store.last_transaction() != zoe_core::Tid::ZERO);
    match (leader, standby) {
        (Some(leader), Some(standby)) => Err(Error::Peer(format!(
            "the store of the storage {standby} is a standby, and the store of the storage \
             {leader} holds transactions of its own: a server follows its peer with every store, \
             or with none"
        ))),
        (leader, _) => Ok(leader.is_some()),
    }
}

/// Follow `peer` with each store of `stores`, one task for each. `tasks`
/// counts the tasks. The call runs in the context of the runtime.
fn follow(
    builder: Builder,
    peer: &Peer,
    stores: Vec<Arc<Store>>,
    health: &Arc<Health>,
    stopping: &Stopping,
    tasks: &Arc<Tasks>,
) -> Result<(), Error> {
    let runtime: Arc<dyn crate::runtime::Runtime> = Arc::new(Tokio);
    let threads = NonZeroUsize::new(stores.len() * Standby::THREADS);
    let pool = Pool::new(threads.unwrap_or(NonZeroUsize::MIN));
    let builder = Arc::new(builder);
    let mut opened = Vec::with_capacity(stores.len());
    for (n, store) in stores.into_iter().enumerate() {
        match builder.standby(n, store) {
            Ok(next) => opened.push(next),
            Err(error) => {
                // The mirrors that started hold their stores.
                for opened in opened {
                    opened.close(&*runtime);
                }
                return Err(Error::Runtime(error));
            }
        }
    }
    health.follows();
    health.measured(opened.iter().map(Opened::exported).collect());
    for (n, opened) in opened.into_iter().enumerate() {
        let storage = builder.options.storages[n].name.clone();
        let standby = Standby {
            name: storage.clone(),
            peer: peer.address.clone(),
            dial: crate::replication::dial(peer.address.clone(), peer.tls.clone()),
            open: {
                let (builder, health) = (Arc::clone(&builder), Arc::clone(health));
                Arc::new(move |renews| {
                    let storage = &builder.options.storages[n];
                    let options = builder.options.store_options(storage);
                    let store = if renews {
                        Store::renew_standby(&storage.path, options)
                    } else {
                        Store::open_with(&storage.path, options)
                    };
                    let store = store.map_err(|error| error.to_string())?;
                    log_cut(&storage.name, &store);
                    let opened = builder.standby(n, Arc::new(store));
                    let opened = opened.map_err(|error| error.to_string())?;
                    health.measured_again(opened.exported());
                    Ok(opened)
                })
            },
            runtime: Arc::clone(&runtime),
            pool: pool.clone(),
            stopping: stopping.clone(),
        };
        let running = tasks.start();
        tokio::spawn(async move {
            standby.run(opened).await;
            drop(running);
        });
    }
    Ok(())
}

/// The times of a stop that the shutdown timeout bounds. The tests of the
/// crate read them.
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct StopTimes {
    /// The start of the stop, before the stop signal.
    pub(crate) start: Instant,
    /// The end of the wait for the sessions, before the close of the
    /// stores.
    pub(crate) waited: Instant,
}

impl Server {
    /// Listen, open the stores and accept clients. Return once the server
    /// accepts connections. When a store does not open, close the stores
    /// that opened and fail.
    pub fn start(options: ServeOptions) -> Result<Self, Error> {
        Self::start_with(options, |_, path, options| open_writer(path, options))
    }

    /// Start as [`Server::start`] does, but handle SIGTERM and SIGINT
    /// before the start creates anything on disk. A signal during the
    /// start does not stop the start: each store open ends, and the start
    /// ends or fails. Then [`Server::serve_until_signal`] stops at once.
    ///
    /// The caller blocks both signals with [`block_stop_signals`] before
    /// it starts a thread, so no signal comes while the handlers are
    /// installed. This call unblocks them in the calling thread after the
    /// handlers exist.
    pub(crate) fn start_with_signals(options: ServeOptions) -> Result<Self, Error> {
        options.check_storages()?;
        let runtime = new_runtime(&options)?;
        let signals = Signals::handle(&runtime).map_err(Error::Runtime)?;
        mask::unblock_stop_signals().map_err(Error::Runtime)?;
        Self::start_on(runtime, Some(signals), options, |_, path, options| {
            open_writer(path, options)
        })
    }

    /// Start as [`Server::start`] does, but open the store of each storage
    /// that is not read-only with `open`. It gets the storage name, the
    /// store directory and the options of the store.
    pub(crate) fn start_with(
        options: ServeOptions,
        open: impl FnMut(&str, &Path, Options) -> Result<Arc<Store>, Error>,
    ) -> Result<Self, Error> {
        options.check_storages()?;
        Self::start_on(new_runtime(&options)?, None, options, open)
    }

    /// Start in `runtime`, with the signals that the server keeps for
    /// [`Server::serve_until_signal`], as [`Server::start_with`] does.
    fn start_on(
        runtime: Runtime,
        signals: Option<Signals>,
        options: ServeOptions,
        mut open: impl FnMut(&str, &Path, Options) -> Result<Arc<Store>, Error>,
    ) -> Result<Self, Error> {
        if let (Some(_), Address::Unix(path)) = (&options.tls, &options.listen) {
            return Err(Error::Tls(format!(
                "TLS needs a TCP address, not the unix domain socket {}",
                path.display()
            )));
        }
        if let Some(addr) = options.mcp_listen {
            mcp::check(addr, options.tls.as_ref())?;
        }
        // A file of TLS that does not read changes nothing on disk.
        let tls = options
            .tls
            .as_ref()
            .map(Tls::load)
            .transpose()
            .map_err(Error::Tls)?
            .map(Arc::new);
        if let Some(tls) = options.peer.as_ref().and_then(|peer| peer.tls.as_ref()) {
            zoe_client::Tls::load(tls).map_err(|error| Error::Peer(format!("TLS: {error}")))?;
        }
        // Listen first: a server that cannot listen changes nothing on
        // disk, except a stale socket file that goes. A start that fails
        // later drops the socket file, which removes it. A server with a
        // peer opens its stores first: they tell if it is a standby, which
        // listens on the admin port only.
        let ports = match options.peer {
            None => Some(Ports::bind(&runtime, &options)?),
            Some(_) => None,
        };
        let (stop_signal, stopping) = Stopping::new();
        // The admin port answers from now on, 503 until the stores are
        // open. It is not a task of the stop: it stays open until the
        // runtime stops.
        let health = Health::new(stop_signal.subscribe());
        let admin = match options.admin_listen {
            Some(admin_listen) => {
                let _enter = runtime.enter();
                let listener = bind_tcp(admin_listen)
                    .map_err(|error| Error::AdminListen(admin_listen, error))?;
                let admin = listener
                    .local_addr()
                    .map_err(|error| Error::AdminListen(admin_listen, error))?;
                runtime.spawn(admin::serve(listener, Arc::clone(&health)));
                Some(admin)
            }
            None => None,
        };
        // The resolution log opens before the stores, so a log that does
        // not open creates no store.
        let resolution_log = match &options.resolution_log {
            Some(path) => {
                Some(Arc::new(ResolutionLog::open(path).map_err(|error| {
                    Error::ResolutionLog(path.clone(), error)
                })?))
            }
            None => None,
        };
        // The conflict log opens before the stores too.
        let conflict_log = match &options.conflict_log {
            Some(path) => Some(Arc::new(
                ConflictLog::open(
                    path,
                    options.conflict_log_size,
                    options.structural_merges.clone(),
                    options
                        .settings
                        .staging_memory
                        .unwrap_or_else(|| zoe_core::Options::default().staging_memory),
                )
                .map_err(|error| Error::ConflictLog(path.clone(), error))?,
            )),
            None => None,
        };
        // The embedding providers open before the stores, so a key file
        // that does not read creates no store. An open sends no request.
        let mut embedders = Vec::with_capacity(options.storages.len());
        for storage in &options.storages {
            let embedder = storage
                .embedding
                .open()
                .map_err(|error| Error::Embedding(storage.name.clone(), error))?;
            if let Some(embedder) = &embedder {
                let (name, line) = (storage.name.as_str(), embedder.start_line());
                if embedder.warns() {
                    tracing::warn!(storage = name, "{line}");
                } else {
                    tracing::info!(storage = name, "{line}");
                }
            }
            embedders.push(embedder.map(Arc::new));
        }
        // The clients of the backend `qdrant` open before the stores too.
        // An open sends no request.
        let externals = options
            .storages
            .iter()
            .map(|storage| {
                qdrant(storage, runtime.handle())
                    .map_err(|error| Error::Qdrant(storage.name.clone(), error))
            })
            .collect::<Result<Vec<_>, _>>()?;
        // This thread is not a thread of the runtime. Each store has its
        // own lock manager, and each storage its own invalidations.
        let mut stores = Vec::with_capacity(options.storages.len());
        for storage in &options.storages {
            stores.push(open_store(
                &options,
                storage,
                conflict_log.is_some(),
                &mut open,
            )?);
        }
        let options = Arc::new(options);
        let builder = Builder {
            options: Arc::clone(&options),
            resolution_log,
            conflict_log,
            embedders,
            externals,
        };
        let found: Vec<_> = options
            .storages
            .iter()
            .zip(&stores)
            .map(|(storage, store)| StoreHealth {
                name: storage.name.clone(),
                no_stale_locks: store.lock_table_is_empty(),
            })
            .collect();
        let ports = match (&options.peer, ports) {
            (Some(peer), None) if leads(&options, &stores)? => {
                tracing::warn!(
                    peer = peer.address.as_str(),
                    "the server leads: it does not compare its terms with those of its peer, so \
                     check that the peer does not lead too"
                );
                Ports::bind(&runtime, &options)?
            }
            (Some(peer), None) => {
                tracing::info!(
                    peer = peer.address.as_str(),
                    "the server is a standby: it follows its peer, and listens on the admin port \
                     only"
                );
                let tasks = Arc::new(Tasks::default());
                {
                    let _enter = runtime.enter();
                    follow(builder, peer, stores, &health, &stopping, &tasks)?;
                }
                health.opened(found);
                return Ok(Self {
                    runtime: Some(runtime),
                    storages: None,
                    address: options.listen.clone(),
                    peer: Some(peer.address.clone()),
                    socket_file: None,
                    admin,
                    mcp: None,
                    replication: None,
                    mcp_server: None,
                    stop_signal,
                    pair_signal: None,
                    scrubber: None,
                    pair_tasks: Arc::clone(&tasks),
                    tasks,
                    shutdown_timeout: options.shutdown_timeout,
                    signals,
                    #[cfg(test)]
                    stop_times: Arc::default(),
                });
            }
            (_, Some(ports)) => ports,
            (None, None) => unreachable!("a server without a peer bound its ports"),
        };
        let in_sync = Arc::new(Notify::new());
        let stores = stores.into_iter().enumerate();
        let storages: Vec<_> = stores
            .map(|(n, store)| {
                let mut named = builder.storage(n, store, false);
                if options.peer.is_some() {
                    named = named.leads(Arc::new(Tokio), Arc::clone(&in_sync));
                }
                // The catalog mirrors of a registered catalog build in the
                // background, so the start does not wait for them.
                named.start_catalog();
                Arc::new(named)
            })
            .collect();
        let leading = Leading::new(
            &storages,
            options.replication_timeout,
            Arc::new(Tokio),
            in_sync,
        );
        // The connections of the standby stop after the clients.
        let (pair_signal, pair_stopping) = match &leading {
            Some(leading) => {
                let (signal, stopping) = Stopping::new();
                runtime.spawn(Arc::clone(leading).drive(stopping.clone()));
                (Some(signal), stopping)
            }
            None => (None, stopping.clone()),
        };
        let gate = Gate {
            opened: leading.as_ref().map(|leading| leading.opened()),
            stopping: stopping.clone(),
        };
        let exported: Vec<_> = storages.iter().map(|storage| storage.exported()).collect();
        health.measured(exported.clone());
        let (mcp, mcp_server) = match ports.mcp {
            Some((listener, addr)) => {
                let http = Arc::new(mcp::http(
                    exported.clone(),
                    addr.ip().is_loopback(),
                    options.mcp_principal.clone(),
                    options.mcp_answers_memory,
                ));
                runtime.spawn(gate.clone().run(mcp::serve(
                    listener,
                    Arc::clone(&http),
                    tls.clone(),
                    stopping.clone(),
                )));
                (Some(addr), Some(http))
            }
            None => (None, None),
        };
        let pool = Pool::new(options.pool_threads());
        health.calls(admin::Calls {
            storages: exported.clone(),
            pool: pool.clone(),
            timeout: options.shutdown_timeout,
        });
        let feeds = Feeds::new(
            exported,
            pool.clone(),
            stopping.clone(),
            options.feed_connections,
        );
        let leader = Arc::new(Leader::new(&storages));
        let storages = Storages::new(storages, options.queues.client).with_pool(pool);
        let storages = Arc::new(storages);
        // The expired keys of the ephemeral namespaces go once a minute.
        runtime.spawn(protocol::sweep::run(
            protocol::sweep::stores(&storages),
            stopping.clone(),
        ));
        // The walks of the scrub run on a thread of their own. A thread
        // that does not start fails the start, as a store that does not
        // open does.
        let scrubber = match Scrubber::start(
            protocol::scrub::stores(&storages),
            options.scrub_interval,
            zoe_core::Pace::new(options.scrub_rate),
        ) {
            Ok(scrubber) => scrubber,
            Err(error) => {
                storages.stop_catalogs();
                return Err(Error::Runtime(error));
            }
        };
        let tasks = Arc::new(Tasks::default());
        // The accept loop counts as a task from now on, so a stop waits for
        // it.
        let accepting = tasks.start();
        let accept = gate.clone().run(accept(
            ports.listener,
            Arc::clone(&storages),
            options.max_frame_size.get(),
            (!options.idle_timeout.is_zero()).then_some(options.idle_timeout),
            stopping.clone(),
            Arc::clone(&tasks),
            tls.clone(),
        ));
        runtime.spawn(async move {
            accept.await;
            drop(accepting);
        });
        let pair_tasks = match &leading {
            Some(_) => Arc::new(Tasks::default()),
            None => Arc::clone(&tasks),
        };
        let replication = ports.replication.map(|(listener, addr)| {
            let accepting = pair_tasks.start();
            let tasks = Arc::clone(&pair_tasks);
            let accept = replication::accept(listener, leader, tls, pair_stopping, tasks);
            runtime.spawn(async move {
                accept.await;
                drop(accepting);
            });
            addr
        });
        // Each open loaded the last tid of its store.
        let ready = move || {
            health.feeds(feeds);
            health.opened(found);
        };
        if leading.is_some() {
            runtime.spawn(gate.run(async move { ready() }));
        } else {
            ready();
        }
        Ok(Self {
            runtime: Some(runtime),
            storages: Some(storages),
            address: ports.address,
            peer: None,
            socket_file: ports.socket_file,
            admin,
            mcp,
            replication,
            mcp_server,
            stop_signal,
            pair_signal,
            scrubber,
            tasks,
            pair_tasks,
            shutdown_timeout: options.shutdown_timeout,
            signals,
            #[cfg(test)]
            stop_times: Arc::default(),
        })
    }

    /// The TCP address that the server listens on.
    ///
    /// # Panics
    ///
    /// Panics when the server listens on a unix domain socket. Then
    /// [`Server::address`] gives its path.
    pub fn addr(&self) -> SocketAddr {
        match &self.address {
            Address::Tcp(addr) => *addr,
            Address::Unix(path) => panic!(
                "the server listens on the unix domain socket {}",
                path.display()
            ),
        }
    }

    /// The address of the peer that the server follows as a standby (ADR
    /// 0075), as its options give it. `None` for a server that serves its
    /// stores. A standby listens on its admin port only.
    pub fn follows(&self) -> Option<&str> {
        self.peer.as_deref()
    }

    /// The address that the server listens on: the TCP address with the
    /// port that it took, or the path of its unix domain socket. A standby
    /// does not listen, and gives the address of its options.
    pub fn address(&self) -> &Address {
        &self.address
    }

    /// The address of the admin port, when the server has one.
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        self.admin
    }

    /// The address of the MCP listener, when the server has one.
    pub fn mcp_addr(&self) -> Option<SocketAddr> {
        self.mcp
    }

    /// The address of the replication port, when the server has one.
    pub fn replication_addr(&self) -> Option<SocketAddr> {
        self.replication
    }

    /// Stop the server. Accept no more connections. Commit each
    /// `tpc_finish` that the server received and send its reply. Abort the
    /// other open transactions and close every connection, within the
    /// shutdown timeout. Then close the stores.
    pub fn stop(mut self) {
        self.shutdown();
    }

    /// Return the cell that the stop fills with its times.
    #[cfg(test)]
    pub(crate) fn stop_times(&self) -> Arc<std::sync::OnceLock<StopTimes>> {
        Arc::clone(&self.stop_times)
    }

    /// Call `ready` with the address, then serve until SIGTERM or SIGINT.
    /// Then stop. A signal that came after the start handled the signals
    /// stops the server at once.
    pub(crate) fn serve_until_signal(
        mut self,
        ready: impl FnOnce(&Address) -> io::Result<()>,
    ) -> io::Result<()> {
        let runtime = self.runtime.as_ref().expect("the server runs");
        let mut signals = match self.signals.take() {
            Some(signals) => signals,
            // A server from `Server::start` handles the signals from here.
            None => Signals::handle(runtime)?,
        };
        ready(&self.address)?;
        signals.wait(runtime);
        self.shutdown();
        Ok(())
    }

    fn shutdown(&mut self) {
        let Some(runtime) = self.runtime.take() else {
            return;
        };
        let timeout = self.shutdown_timeout.min(LONGEST_SHUTDOWN_TIMEOUT);
        let start = Instant::now();
        let deadline = start + timeout;
        // The accept loop drops the listener, and each connection reads no
        // more calls. The sessions run the calls that wait, then end. Each
        // connection drops the bytes that arrive until it closes.
        self.stop_signal.send_replace(true);
        // The MCP sessions end, and an MCP call that did not start fails.
        if let Some(http) = &self.mcp_server {
            http.stop();
        }
        // A pack, or a close of the windows in the sweep, ends after its
        // step: the wake ends its pause.
        if let Some(storages) = &self.storages {
            storages.wake_packs();
            // The follower of the vectors ends its step, and a call of its
            // provider ends at its next check.
            storages.signal_followers();
        }
        // A walk of the scrub ends after its current chunk.
        if let Some(scrubber) = &self.scrubber {
            scrubber.signal();
        }
        let forced = timeout - FORCED_CLOSE.min(timeout / 2);
        if self.tasks.wait(forced) > 0 {
            tracing::warn!("the shutdown timeout ends: closing the connections that remain");
        }
        // The clients have the replies of their commits, so the connection
        // of the standby can end.
        if let Some(signal) = &self.pair_signal {
            signal.send_replace(true);
            let rest = (start + forced).saturating_duration_since(Instant::now());
            self.pair_tasks.wait(rest);
        }
        // The stop of the runtime drops the tasks that remain, so their
        // connections close and their sessions end after the current call.
        // It waits for the sessions until the deadline, and not longer.
        // Tokio refuses that wait on a thread of an async runtime, as in an
        // async test, so another thread waits.
        let rest = deadline.saturating_duration_since(Instant::now());
        std::thread::scope(|scope| {
            scope.spawn(move || runtime.shutdown_timeout(rest));
        });
        // The listener is gone. The drop removes the socket file.
        drop(self.socket_file.take());
        #[cfg(test)]
        let _ = self.stop_times.set(StopTimes {
            start,
            waited: Instant::now(),
        });
        // An MCP call holds the store that it reads while it runs, and does
        // not stop. The stop of the runtime waited for it until the
        // deadline.
        if let Some(http) = self.mcp_server.take()
            && !http.wait(deadline)
        {
            tracing::warn!(
                "an MCP call still runs at the end of the shutdown timeout: \
                 the store that it reads does not close cleanly"
            );
        }
        // A walk of the scrub holds its store. The stop signal ends the walk
        // after its current chunk. Wait for the thread until the deadline.
        if let Some(scrubber) = self.scrubber.take()
            && !scrubber.wait(deadline)
        {
            tracing::warn!(
                "a walk of the scrub still runs at the end of the shutdown timeout: \
                 its store does not close cleanly"
            );
        }
        // A session or an MCP call that runs holds the store of its
        // storage. This drop closes every other store. The catalog mirrors
        // stop first: a build holds a share of its store while it reads.
        if let Some(storages) = self.storages.take() {
            storages.stop_catalogs();
            for name in Storages::held(&storages) {
                tracing::warn!(
                    storage = name,
                    "a session or an MCP call still runs at the end of the shutdown \
                     timeout: the store of the storage does not close cleanly"
                );
            }
            drop(storages);
        }
    }
}

/// The gate of the ports of a server for its clients. It opens when the
/// standby of a leader is in sync, or the leader acknowledges alone. A
/// server without a peer has it open.
#[derive(Clone)]
struct Gate {
    opened: Option<watch::Receiver<bool>>,
    stopping: Stopping,
}

impl Gate {
    /// Run `work` once the gate is open. A stop before that drops it.
    async fn run(mut self, work: impl Future<Output = ()> + Send) {
        if let Some(mut opened) = self.opened {
            tokio::select! {
                biased;
                () = self.stopping.wait() => return,
                opened = opened.wait_for(|opened| *opened) => if opened.is_err() {
                    return;
                },
            }
        }
        work.await;
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// The way to make the vector indexes of the store of `storage` in its
/// Qdrant, with the calls on the runtime of `handle`. `None` with the
/// backend `builtin`. The error names the key, never the API key.
fn qdrant(
    storage: &StorageOptions,
    handle: &tokio::runtime::Handle,
) -> Result<Option<zoe_vectors::index::Externals>, String> {
    let backend = storage.vectors.backend.unwrap_or_default();
    storage.qdrant.check(backend)?;
    let (Some(url), Some(prefix)) = (&storage.qdrant.url, &storage.qdrant.prefix) else {
        return Ok(None);
    };
    let api_key = storage.qdrant.api_key()?;
    let client = crate::qdrant::Client::new(url, api_key, prefix, handle.clone())?;
    tracing::info!(
        storage = storage.name.as_str(),
        url = url.as_str(),
        prefix = prefix.as_str(),
        "the vector indexes of the store are in Qdrant"
    );
    Ok(Some(client.externals()))
}

/// Build the multi-thread runtime of a server with `options`. Its blocking
/// pool has the threads that `protocol::server_threads` counts.
fn new_runtime(options: &ServeOptions) -> Result<Runtime, Error> {
    let mut places = options.storages.len() * NamedStorage::PLACES;
    if options.replication_listen.is_some() {
        places += Leader::threads(options.storages.len());
    }
    if options.peer.is_some() {
        places += Leading::THREADS;
        places += options.storages.len() * Standby::THREADS;
    }
    let threads = protocol::server_threads(options.pool_threads(), places);
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("zoe-serve")
        .max_blocking_threads(threads)
        .build()
        .map_err(Error::Runtime)
}

/// Open the store of `storage`, with `open` when it is not read-only, and
/// check it. `logs_conflicts` tells if the server has a conflict log.
fn open_store(
    options: &ServeOptions,
    storage: &StorageOptions,
    logs_conflicts: bool,
    open: &mut impl FnMut(&str, &Path, Options) -> Result<Arc<Store>, Error>,
) -> Result<Arc<Store>, Error> {
    let read_only = options.is_read_only(storage);
    let store = if read_only {
        open_read_only(&storage.name, &storage.path, options.store_options(storage))?
    } else {
        open(&storage.name, &storage.path, options.store_options(storage))?
    };
    log_cut(&storage.name, &store);
    // The blob directory gets its layout file before a client of the shared
    // directory creates the directory of an oid there.
    if options.shared_blob_dir && !read_only {
        store
            .blob_temp_dir()
            .map_err(|error| Error::Store(storage.path.clone(), error))?;
    }
    // A record holds pickles in plain bytes, outside the sealed frames of an
    // encrypted store (ADR 0068, section 4).
    if logs_conflicts && store.is_encrypted() {
        return Err(Error::SealedConflictLog(storage.name.clone()));
    }
    if options.peer.is_some() && store.fork_info().is_some() {
        return Err(Error::Peer(format!(
            "the store of the storage {} is a fork, which gives no stream",
            storage.name
        )));
    }
    Ok(store)
}

/// Log what the open of `store` cut. The open cut the damaged last entry of
/// the write-ahead log: a crash stopped its finish, or a damage of the disk
/// destroyed it after its sync. Its commits are lost (ADR 0056).
fn log_cut(storage: &str, store: &Store) {
    if let Some((previous, last)) = store.cut_at_open() {
        tracing::error!(
            storage,
            previous_tid = format_args!("{:016x}", previous.0),
            last_tid = format_args!("{:016x}", last.0),
            "the open cut the damaged last entry of the write-ahead log: \
             the commits after previous_tid up to last_tid are lost"
        );
    }
}

/// Open the store in `path` for writes with `options`. Create a store that
/// does not exist.
fn open_writer(path: &Path, options: Options) -> Result<Arc<Store>, Error> {
    Store::open_with(path, options)
        .map(Arc::new)
        .map_err(|error| Error::Store(path.to_path_buf(), error))
}

/// SIGTERM and SIGINT, handled through the runtime of the server. The
/// process keeps the handlers until it exits, so a later signal never
/// kills it.
struct Signals {
    term: tokio::signal::unix::Signal,
    interrupt: tokio::signal::unix::Signal,
}

impl Signals {
    /// Handle SIGTERM and SIGINT from now on. A signal that comes after
    /// this call waits until [`Signals::wait`] reads it.
    fn handle(runtime: &Runtime) -> io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};

        let _enter = runtime.enter();
        Ok(Self {
            term: signal(SignalKind::terminate())?,
            interrupt: signal(SignalKind::interrupt())?,
        })
    }

    /// Wait in `runtime` for the first SIGTERM or SIGINT.
    fn wait(&mut self, runtime: &Runtime) {
        runtime.block_on(async {
            tokio::select! {
                biased;
                _ = self.term.recv() => {}
                _ = self.interrupt.recv() => {}
            }
        });
    }
}

/// Open the store of the storage `name` in `path` read-only with
/// `options`.
///
/// The open repairs a store that a writer left open (ADR 0032), and logs
/// one WARN line that names the storage and holds `repaired the store`. A
/// failed repair fails the start with `RepairFailed`. A read-only open does
/// not check the blob directory, so this call checks it, as `zoe verify`
/// does: a store with blobs whose blob directory has no layout file, or is
/// the one of another store, fails, and the error names that directory.
fn open_read_only(name: &str, path: &Path, options: Options) -> Result<Arc<Store>, Error> {
    let failed = |error| Error::Store(path.to_path_buf(), error);
    let store = Store::open_read_only_repairing(path, options).map_err(failed)?;
    if store.repaired() {
        tracing::warn!(storage = name, "{}", Store::repair_message(path));
    }
    store.check_blob_dir().map_err(failed)?;
    Ok(Arc::new(store))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::net::Ipv4Addr;

    use super::*;
    use crate::protocol::testing::{fresh_dir, read_frame};

    #[test]
    fn stop_closes_the_store_also_in_an_async_context() {
        let dir = fresh_dir("async-stop");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let server = Server::start(ServeOptions::new(&dir)).unwrap();
            assert!(server.addr().ip().is_loopback());
            assert_ne!(server.addr().port(), 0);
            server.stop();
        });
        // The lock of the store is free again.
        Store::open(&dir).unwrap();
    }

    /// Send `GET path` to the admin port `addr`. Return the status.
    fn admin_get(addr: SocketAddr, path: &str) -> io::Result<u16> {
        use std::io::{Read, Write};
        use std::net::TcpStream;

        let mut stream = TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
        write!(stream, "GET {path} HTTP/1.1\r\nHost: zoe\r\n\r\n")?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        Ok(response[9..12].parse().unwrap())
    }

    #[test]
    fn the_admin_port_is_not_ready_from_the_stop_on_and_closes_at_its_end() {
        let dir = fresh_dir("admin-stop");
        let options = ServeOptions::new(&dir)
            .admin_listen(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .shutdown_timeout(Duration::from_secs(30));
        let server = Server::start(options).unwrap();
        let admin = server.admin_addr().unwrap();
        assert_eq!(admin_get(admin, "/readyz").unwrap(), 200);

        // A task that runs holds the stop. The admin port is not one.
        let holding = server.tasks.start();
        let stop = std::thread::spawn(move || server.stop());
        let deadline = Instant::now() + Duration::from_secs(10);
        while admin_get(admin, "/readyz").unwrap() != 503 {
            assert!(Instant::now() < deadline, "/readyz stays 200 in the stop");
            std::thread::sleep(Duration::from_millis(10));
        }
        // The stores are open until the end of the stop.
        assert_eq!(admin_get(admin, "/healthz").unwrap(), 200);
        assert!(!stop.is_finished());

        drop(holding);
        stop.join().unwrap();
        assert!(admin_get(admin, "/healthz").is_err());
        Store::open_read_only(&dir).unwrap();
    }

    #[test]
    fn a_server_that_cannot_open_its_admin_port_creates_no_store() {
        let taken = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let dir = fresh_dir("admin-taken");
        let options = ServeOptions::new(&dir).admin_listen(taken.local_addr().unwrap());
        let error = Server::start(options).err().unwrap();
        assert!(matches!(error, Error::AdminListen(..)), "{error}");
        assert!(error.to_string().contains("admin address"), "{error}");
        assert!(!dir.exists());
    }

    #[test]
    fn a_client_that_does_not_answer_the_protocol_does_not_hold_a_stop() {
        use std::io::Read;
        use std::net::TcpStream;

        let dir = fresh_dir("silent");
        let server = Server::start(ServeOptions::new(&dir)).unwrap();
        let mut silent = TcpStream::connect(server.addr()).unwrap();
        silent
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let mut protocol = [0u8; 6];
        silent.read_exact(&mut protocol).unwrap();
        assert_eq!(&protocol, b"\0\0\0\x02M5");

        let started = Instant::now();
        server.stop();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        // The server closed the connection and the store.
        assert_eq!(silent.read(&mut protocol).unwrap(), 0);
        Store::open_read_only(&dir).unwrap();
    }

    #[test]
    fn a_stop_with_a_timeout_of_0_closes_the_connections_at_once() {
        use std::io::Read;
        use std::net::TcpStream;

        let dir = fresh_dir("timeout-0");
        let options = ServeOptions::new(&dir).shutdown_timeout(Duration::ZERO);
        let server = Server::start(options).unwrap();
        let mut client = TcpStream::connect(server.addr()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let mut protocol = [0u8; 6];
        client.read_exact(&mut protocol).unwrap();
        server.stop();
        // The connection ends, and the store closes when its last session
        // ends.
        let read = client.read(&mut protocol);
        assert!(
            matches!(&read, Ok(0))
                || read
                    .as_ref()
                    .is_err_and(|e| e.kind() == io::ErrorKind::ConnectionReset),
            "{read:?}"
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        while Store::open_read_only(&dir).is_err() {
            assert!(Instant::now() < deadline, "the store stays open");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn a_shutdown_timeout_past_the_clock_counts_as_the_longest() {
        let dir = fresh_dir("long-timeout");
        let options = ServeOptions::new(&dir).shutdown_timeout(Duration::MAX);
        let server = Server::start(options).unwrap();
        server.stop();
        Store::open_read_only(&dir).unwrap();
    }

    #[test]
    fn ruok_gives_the_status_as_json_and_closes() {
        use std::io::{Read, Write};
        use std::net::TcpStream;

        let server = Server::start(ServeOptions::new(fresh_dir("ruok"))).unwrap();
        let mut stream = TcpStream::connect(server.addr()).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(30)))
            .unwrap();
        assert_eq!(read_frame(&mut stream), b"M5");
        stream.write_all(b"\0\0\0\x04ruok").unwrap();
        let reply = String::from_utf8(read_frame(&mut stream)).unwrap();
        assert!(
            reply.starts_with(r#"{"1": {"connections": 0, "loads": 0, "#),
            "{reply}"
        );
        assert!(
            reply.ends_with(r#", "last-transaction": "0000000000000000"}}"#),
            "{reply}"
        );
        // The server closes the connection after the status.
        let mut rest = Vec::new();
        assert_eq!(stream.read_to_end(&mut rest).unwrap(), 0);
        server.stop();
    }

    #[test]
    fn the_storages_need_a_store_and_names_that_differ() {
        let dir = fresh_dir("names");
        let none = Server::start(ServeOptions::with_storages([])).err();
        assert!(matches!(none, Some(Error::Storages(_))), "{none:?}");
        let twice = Server::start(ServeOptions::with_storages([
            StorageOptions::new("a", dir.join("a")),
            StorageOptions::new("a", dir.join("b")),
        ]))
        .err();
        assert!(matches!(twice, Some(Error::Storages(_))), "{twice:?}");
        assert!(!dir.exists());
    }

    #[test]
    fn a_store_packs_with_gc_unless_the_server_or_its_table_says_false() {
        let pack_gc = |server: bool, store: bool| {
            let storage = StorageOptions::new("1", "store").pack_gc(store);
            let options = ServeOptions::with_storages([storage.clone()]).pack_gc(server);
            options.store_options(&storage).pack_gc
        };
        let default = StorageOptions::new("1", "store");
        assert!(ServeOptions::new("store").store_options(&default).pack_gc);
        assert!(pack_gc(true, true));
        assert!(!pack_gc(false, true));
        assert!(!pack_gc(true, false));
        assert!(!pack_gc(false, false));
    }

    #[test]
    fn the_table_of_a_store_wins_over_the_outbox_max_age_of_the_server() {
        let (hour, day) = (Duration::from_secs(3_600), Duration::from_secs(86_400));
        let default = StorageOptions::new("1", "store");
        let options = ServeOptions::new("store");
        assert_eq!(
            options.store_options(&default).outbox_max_age,
            zoe_core::DEFAULT_MAX_AGE
        );
        let options = options.outbox_max_age(hour);
        assert_eq!(options.store_options(&default).outbox_max_age, hour);
        let table = default.outbox_max_age(day);
        assert_eq!(options.store_options(&table).outbox_max_age, day);
    }

    #[test]
    fn ruok_gives_the_status_of_each_storage_in_their_order() {
        use std::io::{Read, Write};
        use std::net::TcpStream;

        let dir = fresh_dir("ruok-storages");
        let server = Server::start(ServeOptions::with_storages([
            StorageOptions::new("main", dir.join("main")),
            StorageOptions::new("catalog", dir.join("catalog")),
        ]))
        .unwrap();
        let mut stream = TcpStream::connect(server.addr()).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(30)))
            .unwrap();
        stream.write_all(b"\0\0\0\x04ruok").unwrap();
        let mut reply = Vec::new();
        stream.read_to_end(&mut reply).unwrap();
        // The frame of the protocol, then the frame of the status.
        let reply = String::from_utf8_lossy(&reply[10..]).into_owned();
        let main = reply.find(r#"{"main": {"connections": 0, "#);
        let catalog = reply.find(r#"}, "catalog": {"connections": 0, "#);
        assert!(matches!((main, catalog), (Some(0), Some(_))), "{reply}");
        server.stop();
    }

    #[test]
    fn a_shared_blob_dir_gets_its_layout_file_at_the_start() {
        let dir = fresh_dir("shared-start");
        let blobs = dir.join("shared-blobs");
        let options = ServeOptions::with_storages([
            StorageOptions::new("1", dir.join("store")).blob_dir(&blobs)
        ])
        .shared_blob_dir(true);
        let server = Server::start(options).unwrap();
        assert_eq!(std::fs::read(blobs.join(".layout")).unwrap(), b"bushy");
        assert!(blobs.join("tmp").is_dir());
        server.stop();

        // A read-only store gets no layout file: the server writes nothing
        // there.
        let other = dir.join("other");
        Store::open(&other).unwrap();
        let options = ServeOptions::new(&other)
            .read_only(true)
            .shared_blob_dir(true);
        Server::start(options).unwrap().stop();
        assert!(!other.join("blobs").exists());

        // Without the option, the server makes no blob directory.
        let plain = dir.join("plain");
        Server::start(ServeOptions::new(&plain)).unwrap().stop();
        assert!(!plain.join("blobs").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_read_only_store_must_exist_and_its_open_creates_nothing() {
        let dir = fresh_dir("read-only-start");
        for options in [
            ServeOptions::new(&dir).read_only(true),
            ServeOptions::with_storages([StorageOptions::new("a", &dir)
                .blob_dir(dir.join("blobs"))
                .read_only(true)]),
        ] {
            let missing = Server::start(options).err();
            assert!(matches!(missing, Some(Error::Store(..))), "{missing:?}");
            assert!(!dir.exists());
        }
    }

    #[test]
    fn a_read_only_server_holds_the_lock_of_the_store() {
        let dir = fresh_dir("read-only-lock");
        drop(Store::open(&dir).unwrap());
        let server = Server::start(ServeOptions::with_storages([StorageOptions::new(
            "a", &dir,
        )
        .read_only(true)]))
        .unwrap();
        let writer = Store::open(&dir).err();
        assert!(matches!(writer, Some(ZoeError::Locked)), "{writer:?}");
        server.stop();
        drop(Store::open(&dir).unwrap());
    }

    #[test]
    fn a_server_whose_tls_files_do_not_read_creates_no_store() {
        let dir = fresh_dir("no-tls");
        let tls = TlsOptions::new(dir.join("missing.pem"), dir.join("missing.key"));
        let error = Server::start(ServeOptions::new(&dir).tls(tls))
            .err()
            .unwrap();
        assert!(matches!(error, Error::Tls(_)), "{error}");
        assert!(error.to_string().contains("missing.pem"), "{error}");
        assert!(!dir.exists());
    }

    #[test]
    fn a_server_on_a_unix_domain_socket_serves_and_removes_its_socket_file_at_the_stop() {
        use std::io::Read;
        use std::os::unix::net::UnixStream;

        let dir = fresh_dir("unix");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("zeo.sock");
        let options = ServeOptions::new(dir.join("store")).listen(Address::Unix(path.clone()));
        let server = Server::start(options).unwrap();
        assert_eq!(server.address(), &Address::Unix(path.clone()));
        assert_eq!(server.address().to_string(), path.display().to_string());
        let mut client = UnixStream::connect(&path).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let mut protocol = [0u8; 6];
        client.read_exact(&mut protocol).unwrap();
        assert_eq!(&protocol, b"\0\0\0\x02M5");

        let started = Instant::now();
        server.stop();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(client.read(&mut protocol).unwrap(), 0);
        assert!(!path.exists());
        Store::open_read_only(dir.join("store")).unwrap();
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_stale_socket_file_goes_and_a_live_socket_or_another_file_stays() {
        use std::os::unix::net::{UnixListener, UnixStream};

        let dir = fresh_dir("unix-stale");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("zeo.sock");
        let on_path =
            |store: &str| ServeOptions::new(dir.join(store)).listen(Address::Unix(path.clone()));
        // No process accepts connections on a socket file whose listener
        // is gone.
        drop(UnixListener::bind(&path).unwrap());
        assert!(UnixStream::connect(&path).is_err());
        let server = Server::start(on_path("store")).unwrap();
        UnixStream::connect(&path).unwrap();

        // A second server on the path fails, creates no store and leaves
        // the socket of the first.
        let error = Server::start(on_path("other")).err().unwrap();
        assert!(
            matches!(&error, Error::Listen(_, e) if e.kind() == io::ErrorKind::AddrInUse),
            "{error}"
        );
        assert!(
            error.to_string().contains(&*path.to_string_lossy()),
            "{error}"
        );
        assert!(!dir.join("other").exists());
        UnixStream::connect(&path).unwrap();
        server.stop();
        assert!(!path.exists());

        // A path that is not a socket stays.
        fs::write(&path, b"data").unwrap();
        let error = Server::start(on_path("other")).err().unwrap();
        assert!(
            matches!(&error, Error::Listen(_, e) if e.kind() == io::ErrorKind::AlreadyExists),
            "{error}"
        );
        assert_eq!(fs::read(&path).unwrap(), b"data");
        assert!(!dir.join("other").exists());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_start_that_fails_on_a_unix_domain_socket_leaves_no_socket_file() {
        let dir = fresh_dir("unix-fail");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("zeo.sock");
        // A read-only store that does not exist fails after the bind.
        let options = ServeOptions::new(dir.join("missing"))
            .read_only(true)
            .listen(Address::Unix(path.clone()));
        let error = Server::start(options).err();
        assert!(matches!(error, Some(Error::Store(..))), "{error:?}");
        assert!(!path.exists());

        // TLS needs a TCP address.
        let tls = TlsOptions::new(dir.join("c.pem"), dir.join("k.pem"));
        let options = ServeOptions::new(dir.join("store"))
            .listen(Address::Unix(path.clone()))
            .tls(tls);
        let error = Server::start(options).err().unwrap();
        assert!(matches!(error, Error::Tls(_)), "{error}");
        assert!(error.to_string().contains("unix domain socket"), "{error}");
        assert!(!path.exists());
        assert!(!dir.join("store").exists());
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_server_that_cannot_listen_creates_no_store() {
        let dir = fresh_dir("no-listen");
        let first = Server::start(ServeOptions::new(fresh_dir("listening"))).unwrap();
        let taken = first.addr();
        // The port is taken by a listening socket, so the bind fails.
        let error = Server::start(ServeOptions::new(&dir).listen(taken))
            .err()
            .expect("the port is taken");
        assert!(matches!(error, Error::Listen(..)), "{error}");
        assert!(!dir.exists());
    }
}
