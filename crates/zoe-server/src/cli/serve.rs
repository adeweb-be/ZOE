//! `zoe serve`: serve stores with the ZEO 6 msgpack protocol, so that an
//! unmodified `ZEO.ClientStorage` connects.
//!
//! Each store has a storage name, and a client selects a store with the
//! storage name that it gives to `register`. `--path` gives the store of
//! the storage name `1`, the default of ZEO. `--storage NAME=PATH` adds a
//! store, and so does each `[storages.NAME]` table of the configuration
//! file of `--config`.
//!
//! `--listen` takes `HOST:PORT` or, with a `/`, the path of a unix domain
//! socket, as the `address` of the `<zeo>` section of ZEO does.
//!
//! The command writes the line `listening <address>` to stdout once it
//! accepts connections, so a port of 0 gives a free port. With
//! `--admin-listen`, it writes the line `admin <address>` before it, and
//! with `--mcp-listen` the line `mcp <address>`, after the line `admin`.
//! `--replication-listen` and `--read-listen` give the lines `replication`
//! and `read` in the same way. A standby writes the line `standby <peer>` in
//! the place of `listening`, and its log gives its other ports.
//! The logs go to stderr. SIGTERM or SIGINT stops the server: the command
//! closes the connections and the stores, and exits with 0.
//! `--shutdown-timeout` bounds its wait for the calls and the connections.
//! The stores close after it.
//! The command handles both signals before it creates anything on disk. A
//! signal during the start stops the server when the start ends, so a
//! store that the start creates is complete and closes cleanly.
//!
//! The console script of the wheel has no server: its extension is built
//! without the feature `serve`. There, the command fails with 1 and names
//! the `zoe` binary.

use std::io::Write;
use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::time::Duration;

use clap::Args;
use zoe_core::{Compression, Mode};
use zoe_vectors::index::IndexKeys;

use crate::qdrant::QdrantKeys;

use super::{Boolish, Failure};
use crate::defaults;
use crate::settings::StoreSettings;
pub(super) use crate::settings::{byte_size, size_limit, whole_seconds};

/// The options of `zoe serve`.
#[derive(Debug, Args)]
pub(super) struct ServeArgs {
    /// The directory of the store of the storage name 1, the default of
    /// ZEO. The server creates a store that does not exist.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: Option<PathBuf>,

    /// The blob directory of the store of --path, the key blob-dir of the
    /// <zoe> section. The default is blobs in the store directory. The
    /// store does not record its blob directory, so give the same one at
    /// each start. The key blob-dir of a [storages.NAME] table sets the
    /// blob directory of that store.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    /// The quota of the store of --path, in bytes, 1 or more, with the
    /// units of --cache-size, such as 10GB. A vote that stores a record or
    /// a blob while the store holds its quota or more fails with
    /// StorageError, which names the storage and quota. A read, a pack and
    /// an undo never fail because of it. The key quota of a
    /// [storages.NAME] table sets the quota of that store. No quota by
    /// default.
    #[arg(
        long,
        env = "ZOE_QUOTA",
        value_name = "BYTES",
        value_parser = store_key("quota", |s| s.quota)
    )]
    quota: Option<u64>,

    /// A file that holds the wrapping key of the store of --path, an
    /// encrypted store: 64 hexadecimal digits or the base64 of 32 bytes.
    /// Twin: ZOE_ENCRYPTION_KEY_FILE.
    ///
    /// The key encryption-key-file of a [storages.NAME] table names the key
    /// of that store. A store that names no source of its key takes it from
    /// ZOE_ENCRYPTION_KEY_FILE, ZOE_ENCRYPTION_KEY_COMMAND or
    /// ZOE_ENCRYPTION_KEY, the key text. Two of them fail the start. The
    /// server reads each key once, at its start. A new store with a key is
    /// encrypted.
    #[arg(long, value_name = "PATH", conflicts_with = "encryption_key_command")]
    encryption_key_file: Option<PathBuf>,

    /// A command that prints the wrapping key of the store of --path. Twin:
    /// ZOE_ENCRYPTION_KEY_COMMAND.
    ///
    /// The command splits on white space into a program and its arguments,
    /// and runs once at the start, with no shell and with the standard
    /// input closed. A failure, a run of more than 30 seconds or an output
    /// that is not a key fails the start. The key encryption-key-command of
    /// a [storages.NAME] table names the command of that store.
    #[arg(long, value_name = "COMMAND")]
    encryption_key_command: Option<String>,

    /// The embedding provider of the store of --path (ADR 0072).
    #[command(flatten)]
    embed: EmbedArgs,

    /// The vector index of the store of --path (ADR 0073).
    #[command(flatten)]
    vector: VectorArgs,

    /// A store that the server serves under the storage name NAME, which a
    /// client gives to register. Repeat the option to serve more stores.
    /// The twin gives one store. The server creates a store that does not
    /// exist. A name that comes twice is an error.
    #[arg(
        long,
        env = "ZOE_STORAGE",
        value_name = "NAME=PATH",
        value_parser = named_storage
    )]
    storage: Vec<Storage>,

    /// A TOML file of options. Its top-level keys are the options of zoe
    /// serve without --, except config, storage and
    /// structural-merge-class, such as listen = "127.0.0.1:8100". The table
    /// [structural-merge-classes] takes the place of the last one. Each
    /// [storages.NAME] table adds a store, with the keys path, blob-dir,
    /// read-only, pack-gc, quota, outbox-max-age, pack-retention,
    /// pack-step, pack-pause, encryption-key-file, encryption-key-command,
    /// the embed-* keys of its provider and the vector-* and qdrant-* keys
    /// of its vector index. An option on the command line or in its twin
    /// wins over the file, but encryption-key-file or
    /// encryption-key-command of the file wins over the variables of the
    /// key. An unknown key is an error.
    #[arg(long, env = "ZOE_CONFIG", value_name = "FILE")]
    config: Option<PathBuf>,

    /// The address of the ZEO port: HOST:PORT, or the path of a unix domain
    /// socket. A value with a / is a path, such as ./zeo.sock, as the
    /// address of the <zeo> section of ZEO. A port of 0 takes a free port.
    /// The server binds a relative path as it is, relative to its current
    /// directory, so the path must be shorter than 108 bytes. At its start,
    /// the server removes a socket file on which no process accepts
    /// connections, and fails when a process accepts connections there. At
    /// its stop, it removes its socket file. TLS needs HOST:PORT.
    #[arg(
        long,
        env = "ZOE_LISTEN",
        value_name = "ADDRESS",
        default_value = "127.0.0.1:8100",
        value_parser = listen_address
    )]
    listen: Listen,

    /// The address of the admin port, as HOST:PORT: an HTTP port for the
    /// probes. GET /healthz gives 200 while every store is open. GET
    /// /readyz gives 200 when every store is open and ready, and 503
    /// before and from a stop on. GET /metrics gives the metrics in the
    /// Prometheus text format, and GET /feed the change feed. The paths
    /// below /admin/ are the admin calls. The port does not speak ZEO. A
    /// port of 0 takes a free port. Without it, the server opens no admin
    /// port.
    #[arg(long, env = "ZOE_ADMIN_LISTEN", value_name = "HOST:PORT")]
    admin_listen: Option<SocketAddr>,

    /// The address of the MCP listener, as HOST:PORT: the read-only ops
    /// tools, the prompts and the tail of each storage of zoe mcp, over
    /// MCP with streamable HTTP on the path /mcp. A port of 0 takes a free
    /// port. Without it, the server opens no MCP listener.
    ///
    /// The listener speaks TLS with --tls-cert, and checks the client
    /// certificates as the ZEO port does. An address that is not loopback
    /// needs --tls-cert and --tls-client-ca, because the tools give decoded
    /// object state. A certificate of --tls-read-only-client-ca gets the
    /// same tools: no tool writes the store.
    #[arg(long, env = "ZOE_MCP_LISTEN", value_name = "HOST:PORT")]
    mcp_listen: Option<SocketAddr>,

    /// The address of the replication port, as HOST:PORT: it gives a whole
    /// copy of each store, then each later commit, to zoe backup --server.
    /// A port of 0 takes a free port. Without it, the server opens no
    /// replication port.
    ///
    /// The port speaks TLS with --tls-cert, and checks the client
    /// certificates as the ZEO port does. Without --tls-client-ca, each
    /// host that reaches the port can read the stores. The port refuses the
    /// stream of an encrypted store without --tls-cert.
    #[arg(long, env = "ZOE_REPLICATION_LISTEN", value_name = "HOST:PORT")]
    replication_listen: Option<SocketAddr>,

    /// The address of the read port, as HOST:PORT: a port of the ZEO
    /// protocol for clients that only read. A write there fails with
    /// ReadOnlyError. A port of 0 takes a free port. Without it, the server
    /// opens no read port.
    ///
    /// With --peer, the port is open on the standby too. It shows the
    /// commits that the leader published, and its connections go on when
    /// the standby takes the lead. The port speaks TLS with --tls-cert, and
    /// checks the client certificates as the ZEO port does.
    #[arg(long, env = "ZOE_READ_LISTEN", value_name = "HOST:PORT")]
    read_listen: Option<SocketAddr>,

    /// The replication port of the other server of a pair, as HOST:PORT:
    /// the address of its --replication-listen. HOST is an IP address or a
    /// name, and the server resolves the name at each try. Both servers of
    /// a pair have this option. Without it, the server has no peer.
    ///
    /// The server asks its peer at its start, then leads, follows as a
    /// standby or waits. It keeps its ZEO port closed until it leads. A
    /// server whose stores are empty copies the stores of its peer. `zoe
    /// admin promote` makes the server lead. Needs --replication-listen. A
    /// server with a peer refuses --shared-blob-dir, --read-only and a fork.
    #[arg(
        long,
        env = "ZOE_PEER",
        value_name = "HOST:PORT",
        value_parser = peer,
        requires = "replication_listen"
    )]
    peer: Option<String>,

    /// The CA certificates that the certificate of the peer must chain to,
    /// as PEM: a file or a directory. With it or with --tls-cert, the
    /// connection to the peer speaks TLS, checks the name of the peer and
    /// sends the certificate of --tls-cert. With --tls-cert alone, it takes
    /// the CA certificates of the system. Needs --peer.
    #[arg(long, env = "ZOE_PEER_TLS_CA", value_name = "FILE", requires = "peer")]
    peer_tls_ca: Option<PathBuf>,

    /// The longest time that the leader of a pair waits for its standby, in
    /// whole seconds, such as 5, 5s or 1m, 1 or more. The leader publishes a
    /// commit only after the standby confirmed it. When the standby confirms
    /// nothing for this time, or no standby is connected for this time, the
    /// leader writes so into its stores, logs an ERROR line and acknowledges
    /// the commits alone, until the standby caught up. The ZEO port accepts
    /// its first client after this time at the latest. Used with --peer.
    #[arg(
        long,
        env = "ZOE_REPLICATION_TIMEOUT",
        value_name = "SECONDS",
        default_value = defaults::REPLICATION_TIMEOUT,
        value_parser = some_seconds
    )]
    replication_timeout: Duration,

    /// The principal of each session of the MCP listener: the tokens of
    /// allowedRolesAndUsers of one user of the sites, separated by commas,
    /// such as Anonymous or user:ID,Member,Authenticated. Each token is 1
    /// to 256 bytes of UTF-8 with no control character. The server reads no
    /// user and no group of a site. Needs --mcp-listen.
    ///
    /// With it, each session gets only the content tools search,
    /// get_document, list_children and similar, and the tools of the answer
    /// cache (--mcp-answers-memory), and each result holds only the rows
    /// that the principal may see. A call of an ops tool gets the error of
    /// an unknown tool. Without it, each session gets the ops tools, the
    /// prompts and the tail, and the content tools as Anonymous.
    #[arg(
        long,
        env = "ZOE_MCP_PRINCIPAL",
        value_name = "TOKENS",
        value_parser = super::mcp::principal,
        requires = "mcp_listen"
    )]
    mcp_principal: Option<String>,

    /// Let the principal of --mcp-principal see inactive content: the
    /// rows whose effective range does not hold the time of the call.
    /// False by default. Needs --mcp-principal.
    #[arg(
        long,
        env = "ZOE_MCP_PRINCIPAL_INACTIVE",
        boolish = false,
        requires = "mcp_principal"
    )]
    mcp_principal_inactive: bool,

    /// Let the principal of --mcp-principal read a tid before the last
    /// published tid, with the argument as_of of the content tools. The
    /// rights stay those of the last published tid. False by default.
    /// Needs --mcp-principal.
    #[arg(
        long,
        env = "ZOE_MCP_PRINCIPAL_HISTORY",
        boolish = false,
        requires = "mcp_principal"
    )]
    mcp_principal_history: bool,

    /// The most bytes of each answer cache of the MCP listener, with a
    /// suffix KB, MB or GB as --cache-size. With --mcp-principal, each
    /// storage has one cache in memory, and the sessions get the tools
    /// answer_lookup and answer_store. A lookup gives an answer only while
    /// its cited rows, objects and passages hold. Past the bound, the
    /// entries used least recently go. A restart empties the caches. 0 turns
    /// the caches and their tools off. The default is 64MB (67108864 bytes).
    #[arg(
        long,
        env = "ZOE_MCP_ANSWERS_MEMORY",
        value_name = "BYTES",
        value_parser = byte_size,
        default_value_t = defaults::MCP_ANSWERS_MEMORY
    )]
    mcp_answers_memory: usize,

    /// The most streams of GET /feed that the admin port serves at once,
    /// for all the storages together, 1 or more. A request past it gets
    /// 503. A stream does not take a place of the probes.
    #[arg(
        long,
        env = "ZOE_FEED_CONNECTIONS",
        value_name = "STREAMS",
        default_value_t = defaults::FEED_CONNECTIONS,
        value_parser = clap::value_parser!(NonZeroUsize)
    )]
    feed_connections: NonZeroUsize,

    /// What decides which server of a pair leads. kubernetes: one Lease in
    /// the namespace of the pod, with the name of its StatefulSet. The
    /// standby takes the place of a leader that is gone, when the Lease
    /// says that it is in sync. The pod gives its name in POD_NAME, and its
    /// service account can get, create and update the Lease. The first
    /// label of the host of --peer is the name of the other pod. Without
    /// it, a person decides, with zoe admin promote. Needs --peer.
    #[arg(
        long,
        env = "ZOE_ELECTION",
        value_name = "REFEREE",
        value_enum,
        requires = "peer"
    )]
    election: Option<Election>,

    /// The most transactions that getInvalidations covers. A client that
    /// reconnects further behind gets nil and verifies its cache.
    #[arg(
        long,
        env = "ZOE_INVALIDATION_QUEUE_SIZE",
        value_name = "TRANSACTIONS",
        default_value_t = defaults::INVALIDATION_QUEUE_SIZE
    )]
    invalidation_queue_size: usize,

    /// Past --invalidation-queue-size, getInvalidations also covers every
    /// transaction after the tid of a client when the time of that tid is
    /// less than this before the clock of the server, as the key
    /// invalidation-age of the <zeo> section of ZEO. In whole seconds,
    /// such as 3600, 60m or 1h. A client that comes back within this time
    /// keeps its cache. The server reads the transaction index of the
    /// store for it. 0, the default, turns it off.
    #[arg(
        long,
        env = "ZOE_INVALIDATION_AGE",
        value_name = "SECONDS",
        default_value = "0",
        value_parser = whole_seconds
    )]
    invalidation_age: Duration,

    /// The most invalidations that wait for one client. Past it, the server
    /// closes the connection, and the client reconnects and verifies its
    /// cache.
    #[arg(
        long,
        env = "ZOE_CLIENT_QUEUE_SIZE",
        value_name = "MESSAGES",
        default_value_t = defaults::CLIENT_QUEUE_SIZE as u64,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    client_queue_size: u64,

    /// The most bytes that the page cache of each store holds, such as
    /// 1073741824, 512MB or 1GB: KB, MB and GB in any case are powers of
    /// 1024, as in ZConfig's byte-size. The cache does not grow with the
    /// size of the store. With the blocking threads, the client queues and
    /// the staging memory of the open transactions, it bounds the resident
    /// memory of the server. The default is the default of the store, 1GB.
    #[arg(
        long,
        env = "ZOE_CACHE_SIZE",
        value_name = "BYTES",
        value_parser = store_key("cache-size", |s| s.cache_size)
    )]
    cache_size: Option<usize>,

    /// The bound of the memory of the catalog mirrors of each store with a
    /// registered catalog, such as 2GB, with the units of --cache-size
    /// (ADR 0059). A build, a rebase or a growth that would pass it drops
    /// the mirror that answered a query least recently, and its queries
    /// take the Python path. It adds to the resident memory of the server
    /// for each such store. The default is 2GB.
    #[arg(
        long,
        env = "ZOE_CATALOG_MEMORY",
        value_name = "BYTES",
        value_parser = catalog_memory
    )]
    catalog_memory: Option<usize>,

    /// The change sets of the mirror window: the change set of a commit
    /// leaves the window when this many newer change sets exist. A query
    /// at a tid whose later commits have no change set in the mirror takes
    /// the Python path. The default is 10000.
    #[arg(
        long,
        env = "ZOE_CATALOG_WINDOW_TIDS",
        value_name = "TIDS",
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    catalog_window_tids: Option<u64>,

    /// The age past which a change set leaves the mirror window, in whole
    /// seconds, such as 600, 600s or 10m. The default is 10 minutes.
    #[arg(
        long,
        env = "ZOE_CATALOG_WINDOW_SECONDS",
        value_name = "SECONDS",
        value_parser = whole_seconds
    )]
    catalog_window_seconds: Option<Duration>,

    /// The rows of the overrides of the last tid past which a catalog
    /// mirror rebases in the background, 1 or more. The default is 20000.
    #[arg(
        long,
        env = "ZOE_CATALOG_REBASE_ROWS",
        value_name = "ROWS",
        value_parser = rebase_rows
    )]
    catalog_rebase_rows: Option<u64>,

    /// The longest wait of a catalog query for the mirror to apply the
    /// commits of its snapshot, in whole seconds, such as 1 or 1s. The wait
    /// holds a thread of the read pool. Past it, the query takes the Python
    /// path. The default is 1 second.
    #[arg(
        long,
        env = "ZOE_CATALOG_WAIT",
        value_name = "SECONDS",
        value_parser = whole_seconds
    )]
    catalog_wait: Option<Duration>,

    /// The longest time that a vote waits for the lock of an object, in
    /// whole seconds, such as 10, 10s or 2m, as the key lock-timeout of the
    /// <zoe> section takes it. A longer wait fails the vote with
    /// ConflictError. The default is the default of the store, 10 seconds.
    #[arg(
        long,
        env = "ZOE_LOCK_TIMEOUT",
        value_name = "SECONDS",
        value_parser = store_key("lock-timeout", |s| s.lock_timeout)
    )]
    lock_timeout: Option<Duration>,

    /// The longest pickle that a store of each storage takes, in bytes,
    /// 1 or more, such as 16MB, with the units of --cache-size. A longer
    /// pickle fails the vote with StorageError, which names
    /// max-record-size. A restore transaction checks no size limit. No
    /// limit by default.
    #[arg(
        long,
        env = "ZOE_MAX_RECORD_SIZE",
        value_name = "BYTES",
        value_parser = store_key("max-record-size", |s| s.max_record_size)
    )]
    max_record_size: Option<u64>,

    /// The largest sum of the pickles of one transaction, in bytes, 1 or
    /// more, with the units of --cache-size. Blob bytes do not count. A
    /// larger sum fails the vote with StorageError, which names
    /// max-transaction-size. No limit by default.
    #[arg(
        long,
        env = "ZOE_MAX_TRANSACTION_SIZE",
        value_name = "BYTES",
        value_parser = store_key("max-transaction-size", |s| s.max_transaction_size)
    )]
    max_transaction_size: Option<u64>,

    /// The longest blob that a store takes, in bytes, 1 or more, with the
    /// units of --cache-size. A longer blob fails the vote with
    /// StorageError, which names max-blob-size. No limit by default.
    #[arg(
        long,
        env = "ZOE_MAX_BLOB_SIZE",
        value_name = "BYTES",
        value_parser = store_key("max-blob-size", |s| s.max_blob_size)
    )]
    max_blob_size: Option<u64>,

    /// The most bytes of staged pickles that one transaction keeps in
    /// memory, 0 or more, with the units of --cache-size. The other
    /// pickles go to a spill file in staging/ of the store. The memory of
    /// an open transaction can reach about three times this value. The
    /// default is the default of the store, 16MB.
    #[arg(
        long,
        env = "ZOE_STAGING_MEMORY",
        value_name = "BYTES",
        value_parser = store_key("staging-memory", |s| s.staging_memory)
    )]
    staging_memory: Option<usize>,

    /// Log each lock held longer than this, in whole seconds, such as 5,
    /// 5s or 1m, when the lock is released: at the finish, the abort or the
    /// end of the connection. The log line gives the oid, the client and
    /// the storage. 0 or no value logs no lock.
    #[arg(
        long,
        env = "ZOE_LOCK_WARN",
        value_name = "SECONDS",
        value_parser = store_key("lock-warn", |s| s.lock_warn)
    )]
    lock_warn: Option<Duration>,

    /// Log each transaction open longer than this, in whole seconds, such
    /// as 30, 30s or 1m, when it ends. The log line gives the client and
    /// the storage. 0 or no value logs no transaction.
    #[arg(
        long,
        env = "ZOE_TRANSACTION_WARN",
        value_name = "SECONDS",
        value_parser = store_key("transaction-warn", |s| s.transaction_warn)
    )]
    transaction_warn: Option<Duration>,

    /// The format of the log lines on stderr: text, or json for one JSON
    /// object on each line. Each log line of a connection gives its client
    /// (the label of set_client_label, or the address) and its storage.
    #[arg(
        long,
        env = "ZOE_LOG_FORMAT",
        value_name = "FORMAT",
        value_enum,
        default_value_t = LogFormat::Text
    )]
    log_format: LogFormat,

    /// The longest frame that a client can send, in bytes. A longer frame
    /// closes its connection before the server reserves memory for it. A
    /// storea or restorea frame holds a whole record, so keep this limit
    /// above the largest record: a copy through the server, as zodbconvert
    /// does, fails on a record of the source that is longer. The default is
    /// 268435456 bytes, 256 MiB.
    #[arg(
        long,
        env = "ZOE_MAX_FRAME_SIZE",
        value_name = "BYTES",
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    max_frame_size: Option<u32>,

    /// The longest wait of a stop on SIGTERM or SIGINT for the calls and
    /// the connections, in whole seconds, such as 30, 30s or 1m. The
    /// stores close after it. The server stops accepting connections,
    /// commits each tpc_finish that it received and sends its reply,
    /// aborts the other transactions and closes each connection. Near the
    /// end of the time, it closes the connections that remain at once.
    /// When a call still runs at the end, such as a running pack, the
    /// store of that session does not close cleanly, and the other stores
    /// close. The command exits with 0.
    #[arg(
        long,
        env = "ZOE_SHUTDOWN_TIMEOUT",
        value_name = "SECONDS",
        default_value = defaults::SHUTDOWN_TIMEOUT,
        value_parser = whole_seconds
    )]
    shutdown_timeout: Duration,

    /// The longest time that a connection sends no frame, in whole seconds,
    /// such as 300, 300s or 5m. A heartbeat is a frame, and a stock client
    /// sends one every 60 seconds. The server closes a connection that is
    /// idle for longer: its open transaction aborts and its locks go, as
    /// when the client closes. The time while a call of the connection
    /// runs does not count: a client that waits for its reply is not idle.
    /// So a client that stalls between two calls, or a host that dies while
    /// no call runs, holds its locks at most this long. While a call runs,
    /// the time starts at the end of the call. The server also closes a
    /// connection that takes no byte of a reply or of a blob for that time.
    /// 0 closes no idle connection.
    #[arg(
        long,
        env = "ZOE_IDLE_TIMEOUT",
        value_name = "SECONDS",
        default_value = defaults::IDLE_TIMEOUT,
        value_parser = whole_seconds
    )]
    idle_timeout: Duration,

    /// The longest time that a transaction stays open after its vote, in
    /// whole seconds, such as 30, 30s or 1m, as the key
    /// transaction-timeout of ZEO. The transaction holds its locks from
    /// its vote until tpc_finish or tpc_abort. Past this time, the server
    /// closes its connection: the transaction aborts and its locks go. A
    /// connection without a voted transaction stays open. 0 closes no
    /// connection for this reason.
    #[arg(
        long,
        env = "ZOE_TRANSACTION_TIMEOUT",
        value_name = "SECONDS",
        default_value = "0",
        value_parser = whole_seconds
    )]
    transaction_timeout: Duration,

    /// The time between two walks of the scrub of each store, in whole
    /// seconds, such as 86400, 24h or 7d. A walk reads every frame and
    /// every blob file of the store on a thread of its own, checks each
    /// checksum and each blob hash, logs each fault at ERROR and counts it
    /// in the metrics zoe_scrub_*. The first walk starts one interval
    /// after the start, and each next one one interval after the end of
    /// the one before. 0, the default, runs no walk.
    #[arg(
        long,
        env = "ZOE_SCRUB_INTERVAL",
        value_name = "SECONDS",
        default_value = "0",
        value_parser = whole_seconds
    )]
    scrub_interval: Duration,

    /// The most bytes that a walk of the scrub reads in a second, 1 or
    /// more, such as 16MB, with the units of --cache-size. The default is
    /// 16MB.
    #[arg(
        long,
        env = "ZOE_SCRUB_RATE",
        value_name = "BYTES",
        default_value_t = defaults::SCRUB_RATE,
        value_parser = scrub_rate
    )]
    scrub_rate: NonZeroU64,

    /// The number of threads that run the calls that read, such as
    /// loadBefore, for all the connections together. The default is the
    /// number of cores. A transaction, a download and a pack each run on a
    /// thread outside this pool, so a vote that waits for a lock never
    /// stops the loads.
    #[arg(
        long,
        env = "ZOE_BLOCKING_THREADS",
        value_name = "THREADS",
        value_parser = clap::value_parser!(NonZeroUsize)
    )]
    blocking_threads: Option<NonZeroUsize>,

    /// The compression of the records that the stores write: `none`, `zstd`,
    /// or `zstd:LEVEL`, such as `zstd:3`. A store reads every compression,
    /// whatever this option. The default is zstd:1. A record that zstd does
    /// not make smaller stays raw.
    #[arg(
        long,
        env = "ZOE_COMPRESSION",
        value_name = "CODEC",
        value_parser = store_key("compression", |s| s.compression)
    )]
    compression: Option<Compression>,

    /// Serve every store for reads only. The server opens each store
    /// read-only, and holds its lock, so no writer opens the store
    /// meanwhile. It changes no byte of a store that was closed cleanly. It
    /// writes zoe.redb only when it repairs a store that a writer left
    /// open, and then logs a warning. The store must exist, and a
    /// store with blobs must get its blob directory. A client that
    /// registers to write gets ReadOnlyError; a client with
    /// read_only_fallback then registers read-only. A transaction fails at
    /// its vote, and new_oids and pack fail, with ReadOnlyError. The key
    /// read-only of a [storages.NAME] table makes one store read-only.
    #[arg(long, env = "ZOE_READ_ONLY", boolish = defaults::READ_ONLY)]
    read_only: bool,

    /// Pack each store with garbage collection, the default. With false, a
    /// pack removes old revisions only, as the pack-gc of FileStorage does:
    /// it keeps the newest revision of each object at or before the pack
    /// time, also when no reader can reach the object. An object whose
    /// newest revision there is a deletion goes. The key pack-gc = false of
    /// a [storages.NAME] table sets it for one store. The store records
    /// nothing, so give it at each start.
    #[arg(long, env = "ZOE_PACK_GC", boolish = defaults::PACK_GC)]
    pack_gc: bool,

    /// The longest time that a consumer of the outbox can fall behind, in
    /// whole seconds, such as 604800, 168h or 7d (the default). A sweep
    /// step drops a consumer when the oldest message after its position
    /// is older, and logs a WARN line. Its reads then fail until it
    /// subscribes again. 0 does not turn the bound off: the next sweep step
    /// drops each live consumer with an unread message. To keep a slow
    /// consumer, set a long time. The key outbox-max-age of a
    /// [storages.NAME] table sets it for one store.
    #[arg(
        long,
        env = "ZOE_OUTBOX_MAX_AGE",
        value_name = "SECONDS",
        default_value = defaults::OUTBOX_MAX_AGE,
        value_parser = store_key("outbox-max-age", |s| s.outbox_max_age)
    )]
    outbox_max_age: Duration,

    /// The days that a pack keeps the rows that it removes in a retention
    /// window, 0 (the default) for none (ADR 0066). During the window, zoe
    /// pack --revert on the stopped store gives them back. When the window
    /// closes, the sweep removes them and their blob files for good. The
    /// key pack-retention of a [storages.NAME] table sets it for one
    /// store. The store records nothing, so give it at each start.
    #[arg(
        long,
        env = "ZOE_PACK_RETENTION",
        value_name = "DAYS",
        default_value_t = 0,
        value_parser = store_key("pack-retention", |s| s.pack_retention)
    )]
    pack_retention: u64,

    /// The most rows of one step of a pack, 1 or more, 100 by default (ADR
    /// 0066, section 8). A pack of a client runs in steps: each removes at
    /// most this many records, text deltas, kept revisions or empty
    /// transaction rows in one write, and a commit waits for at most one
    /// step. The close of a retention window takes steps of this many rows
    /// too. The key pack-step of a [storages.NAME] table sets it for one
    /// store. zoe pack runs batches of 1,000, whatever this option.
    #[arg(
        long,
        env = "ZOE_PACK_STEP",
        value_name = "ROWS",
        default_value_t = defaults::PACK_STEP,
        value_parser = store_key("pack-step", |s| s.pack_step)
    )]
    pack_step: u64,

    /// The pause after each step of a pack and of the close of a retention
    /// window, in milliseconds, 0 to 1,000, 2 by default (ADR 0066, section
    /// 8). The pack holds no lock during the pause, so the commits that
    /// waited run. 0 runs the steps with no pause. A stop of the server
    /// ends a pause at once. The key pack-pause of a [storages.NAME] table
    /// sets it for one store.
    #[arg(
        long,
        env = "ZOE_PACK_PAUSE",
        value_name = "MILLISECONDS",
        default_value = defaults::PACK_PAUSE,
        value_parser = store_key("pack-pause", |s| s.pack_pause)
    )]
    pack_pause: Duration,

    /// The mode of the structural merges (tier 1) of each class that
    /// --structural-merge-class does not name (ADR 0042). on, the default,
    /// merges BTree buckets, sets, BTrees of one bucket and Length at the
    /// vote, or refuses them as BTrees does. shadow runs the merges and
    /// writes their results to the resolution log, then lets the client
    /// resolve the conflict. off does not run them. A shadow mode needs
    /// --resolution-log.
    #[arg(
        long,
        env = "ZOE_STRUCTURAL_MERGES",
        value_name = "MODE",
        default_value = "on",
        value_parser = clap::builder::ValueParser::new(str::parse::<Mode>)
    )]
    structural_merges: Mode,

    /// The mode of one class of tier 1, as CLASS=MODE, such as
    /// BTrees.IOBTree.IOBucket=shadow. Repeat the option for more classes.
    /// The twin takes pairs separated by commas, and the configuration file
    /// a table [structural-merge-classes] of CLASS = MODE.
    #[arg(
        long,
        env = "ZOE_STRUCTURAL_MERGE_CLASSES",
        value_name = "CLASS=MODE",
        value_delimiter = ',',
        value_parser = class_mode
    )]
    structural_merge_class: Vec<(String, Mode)>,

    /// The mode of the posting-dict rule and the first-key rule of ADR
    /// 0042, two merges where ZODB's resolver refuses: on merges the
    /// posting dicts of ZCTextIndex entry by entry in the buckets with
    /// integer keys, and lets a delete of the first key by the committed
    /// transaction through in a tree of one bucket; shadow writes the
    /// merge of the rules to the resolution log, then ends the conflict as
    /// off does; off, the default, does not run the rules. A shadow mode
    /// needs --resolution-log.
    #[arg(
        long,
        env = "ZOE_POSTING_DICTS",
        value_name = "MODE",
        default_value = "off",
        value_parser = clap::builder::ValueParser::new(str::parse::<Mode>)
    )]
    posting_dicts: Mode,

    /// The resolution log: a file of JSON lines, one for each result of
    /// tier 1 or tier 2, with the user and the description of both
    /// transactions and the keys that it merged (ADR 0042). The server
    /// opens it in append mode at its start, and never syncs it. Without
    /// it, the server writes no such line.
    #[arg(long, env = "ZOE_RESOLUTION_LOG", value_name = "FILE")]
    resolution_log: Option<PathBuf>,

    /// The conflict log: a file of JSON lines, one record for each conflict
    /// of a vote, with the staged pickles, the serials, the results of the
    /// tiers and the read set of the transaction (ADR 0068). zoe replay
    /// raises a recorded conflict again on a fork. A record holds pickles,
    /// so the file has the rights of the store: the server creates it with
    /// the mode 0600, opens it in append mode at its start, and never syncs
    /// it. An encrypted store refuses it. Without it, the server writes no
    /// record.
    #[arg(long, env = "ZOE_CONFLICT_LOG", value_name = "FILE")]
    conflict_log: Option<PathBuf>,

    /// The bound of the length of the conflict log, with the units of
    /// --cache-size. The server writes no record that would pass it, and
    /// logs one WARN line each time the file reaches it. The default is
    /// 1GB.
    #[arg(
        long,
        env = "ZOE_CONFLICT_LOG_SIZE",
        value_name = "BYTES",
        value_parser = size_limit
    )]
    conflict_log_size: Option<u64>,

    /// Accept storeBlobShared: the server and its clients share the blob
    /// directory of each store, as with the option shared-blob-dir of a ZEO
    /// client. A client writes the blob file in the directory of its oid
    /// and sends only its name, which ends in .tmp or .tmp-. The server
    /// takes the file into the transaction by rename, and the client reads
    /// each committed blob file in place. At the start, the server writes
    /// the layout file of each blob directory. A blob directory without a
    /// layout file that holds other entries, such as the directories of an
    /// oid that a client made, fails the start. The clients have the trust
    /// of the user of the server, as with ZEO: run them as the same user. A
    /// client can put a symbolic link in place of a blob file after the
    /// check of the server. Without the option, storeBlobShared fails the
    /// vote with an error that names shared-blob-dir.
    #[arg(long, env = "ZOE_SHARED_BLOB_DIR", boolish = false)]
    shared_blob_dir: bool,

    /// The certificate chain of the server, as PEM, leaf first. With
    /// --tls-key, the ZEO port speaks TLS, so a ZEO client connects with
    /// its ssl option. A client that does not speak TLS gets no reply. A
    /// failed handshake closes only its connection. The admin port stays
    /// plain HTTP. The server reads the files at its start only.
    #[arg(long, env = "ZOE_TLS_CERT", value_name = "FILE", requires = "tls_key")]
    tls_cert: Option<PathBuf>,

    /// The private key of --tls-cert, as PEM.
    #[arg(long, env = "ZOE_TLS_KEY", value_name = "FILE", requires = "tls_cert")]
    tls_key: Option<PathBuf>,

    /// The CA certificates of the clients, as PEM. The server then requires
    /// a client certificate that chains to one of them, as the key
    /// authenticate of the <ssl> section of ZEO does, and refuses the
    /// handshake of another client. Needs --tls-cert.
    #[arg(
        long,
        env = "ZOE_TLS_CLIENT_CA",
        value_name = "FILE",
        requires = "tls_cert"
    )]
    tls_client_ca: Option<PathBuf>,

    /// The CA certificates of the read-only clients, as PEM. The server
    /// also accepts a client certificate that chains to one of them, and
    /// its holder registers read-only only: a register to write gets
    /// ReadOnlyError, and a client with read_only_fallback then registers
    /// read-only. A certificate that chains to --tls-client-ca registers
    /// as the client asks. With this option, a client certificate is
    /// necessary. Needs --tls-cert.
    #[arg(
        long,
        env = "ZOE_TLS_READ_ONLY_CLIENT_CA",
        value_name = "FILE",
        requires = "tls_cert"
    )]
    tls_read_only_client_ca: Option<PathBuf>,

    /// The stores to serve: the store of `--path`, then the stores of
    /// `--storage`, then the stores of the configuration file.
    /// [`configure`] sets them. Only the server reads them: a build without
    /// the feature `serve` fails before it runs the command.
    #[arg(skip)]
    #[cfg_attr(not(feature = "serve"), allow(dead_code))]
    storages: Vec<Storage>,
}

impl ServeArgs {
    /// The settings of the server for its stores. 0 turns a warning off.
    /// `--quota` is for the store of `--path` only.
    #[cfg(feature = "serve")]
    fn settings(&self) -> StoreSettings {
        StoreSettings {
            lock_timeout: self.lock_timeout,
            cache_size: self.cache_size,
            compression: self.compression,
            max_record_size: self.max_record_size,
            max_transaction_size: self.max_transaction_size,
            max_blob_size: self.max_blob_size,
            staging_memory: self.staging_memory,
            lock_warn: self.lock_warn.filter(|time| !time.is_zero()),
            transaction_warn: self.transaction_warn.filter(|time| !time.is_zero()),
            pack_gc: Some(self.pack_gc),
            quota: None,
            outbox_max_age: Some(self.outbox_max_age),
            pack_retention: Some(self.pack_retention),
            pack_step: Some(self.pack_step),
            pack_pause: Some(self.pack_pause),
        }
    }

    /// The TLS of the connection to the peer, or `None` for plain bytes.
    #[cfg(feature = "serve")]
    fn peer_tls(&self) -> Option<zoe_client::TlsOptions> {
        use zoe_client::TlsOptions;

        let tls = match (&self.tls_cert, &self.peer_tls_ca) {
            (None, None) => return None,
            (None, Some(ca)) => TlsOptions::without_certificate(Some(ca)),
            (Some(cert), Some(ca)) => TlsOptions::new(cert, ca),
            (Some(cert), None) => TlsOptions::system(cert),
        };
        Some(match &self.tls_key {
            Some(key) => tls.key(key),
            None => tls,
        })
    }
}

/// The keys of the embedding provider of the store of `--path` (ADR 0072,
/// section 8). The top-level keys of the configuration file give them too,
/// for that store only. A `[storages.NAME]` table gives the keys of its
/// store, and inherits none. A store without any key has no provider, so
/// nothing is embedded. `zoe catalog rebuild-vectors` takes them for its
/// store.
#[derive(Debug, Args)]
pub(super) struct EmbedArgs {
    /// The embedding provider of the store: endpoint (the default), onnx
    /// in a build with the feature onnx only, or stub, whose vectors come
    /// from the words of a text and carry no meaning.
    #[arg(long, env = "ZOE_EMBED_PROVIDER", value_name = "PROVIDER", value_parser = embed_key("embed-provider"))]
    embed_provider: Option<String>,

    /// The model id that the provider answers for, as the policy of
    /// zoe.vectors lists it, 1 to 200 bytes. Necessary with endpoint and
    /// onnx. The stub refuses it: its model id is stub-<dimension>.
    #[arg(long, env = "ZOE_EMBED_MODEL", value_name = "MODEL", value_parser = embed_key("embed-model"))]
    embed_model: Option<String>,

    /// The URL of the embeddings route of the endpoint, http or https, such
    /// as http://127.0.0.1:8080/v1/embeddings. There is no built-in
    /// address. A host that is not a loopback address is remote: it needs
    /// https and --embed-remote, else the start fails with a usage error.
    #[arg(long, env = "ZOE_EMBED_ENDPOINT", value_name = "URL", value_parser = embed_key("embed-endpoint"))]
    embed_endpoint: Option<String>,

    /// The value of model in each request to the endpoint. The default is
    /// the model id.
    #[arg(long, env = "ZOE_EMBED_REQUEST_MODEL", value_name = "MODEL", value_parser = embed_key("embed-request-model"))]
    embed_request_model: Option<String>,

    /// A file of one line: the bearer token of the endpoint. The server
    /// reads it at its start. The token goes to no log line, error or
    /// metric. Without it, a request has no authorization header.
    #[arg(long, env = "ZOE_EMBED_TOKEN_FILE", value_name = "FILE", value_parser = embed_key("embed-token-file"))]
    embed_token_file: Option<String>,

    /// Let the provider send texts to an https endpoint whose host is not a
    /// loopback address. The start logs the host. False by default.
    #[arg(
        long,
        env = "ZOE_EMBED_REMOTE",
        value_name = "BOOL",
        num_args = 0..=1,
        require_equals = true,
        default_missing_value = "true",
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    embed_remote: Option<bool>,

    /// A PEM file of the certificates that sign the certificate of an https
    /// endpoint. The default is the certificates of the system. An https
    /// endpoint with neither fails the start.
    #[arg(long, env = "ZOE_EMBED_TLS_CA", value_name = "FILE", value_parser = embed_key("embed-tls-ca"))]
    embed_tls_ca: Option<String>,

    /// The most texts of one request to the endpoint, or of one run of the
    /// graph of the onnx provider, 1 or more. The default is 32 for the
    /// endpoint and 1 for onnx.
    #[arg(long, env = "ZOE_EMBED_BATCH", value_name = "TEXTS", value_parser = embed_key("embed-batch"))]
    embed_batch: Option<String>,

    /// The most bytes of the body of one request, 1 or more, with the units
    /// of --cache-size. The default is 1MB.
    #[arg(long, env = "ZOE_EMBED_REQUEST_BYTES", value_name = "BYTES", value_parser = embed_key("embed-request-bytes"))]
    embed_request_bytes: Option<String>,

    /// The most requests to the endpoint at once, 1 or more. The default is
    /// 4.
    #[arg(long, env = "ZOE_EMBED_CONCURRENCY", value_name = "REQUESTS", value_parser = embed_key("embed-concurrency"))]
    embed_concurrency: Option<String>,

    /// The longest time of one request, in whole seconds with the syntax of
    /// --lock-timeout, more than 0. The default is 30 seconds.
    #[arg(long, env = "ZOE_EMBED_TIMEOUT", value_name = "SECONDS", value_parser = embed_key("embed-timeout"))]
    embed_timeout: Option<String>,

    /// The retries of a request of a passage, 0 or more. The default is 3.
    #[arg(long, env = "ZOE_EMBED_RETRIES", value_name = "RETRIES", value_parser = embed_key("embed-retries"))]
    embed_retries: Option<String>,

    /// The model directory of the onnx provider: model.onnx and
    /// tokenizer.json, as sentence-transformers writes them. Necessary with
    /// onnx. The provider reads only this directory and fetches nothing.
    #[arg(long, env = "ZOE_EMBED_MODEL_DIR", value_name = "DIR", value_parser = embed_key("embed-model-dir"))]
    embed_model_dir: Option<String>,

    /// The most threads of one call of the onnx provider, 1 or more. The
    /// default is 4, at most the cores of the machine.
    #[arg(long, env = "ZOE_EMBED_THREADS", value_name = "THREADS", value_parser = embed_key("embed-threads"))]
    embed_threads: Option<String>,

    /// The pooling of the onnx provider: cls or mean. The default comes
    /// from 1_Pooling/config.json of the model directory, else mean.
    #[arg(long, env = "ZOE_EMBED_POOLING", value_name = "POOLING", value_parser = embed_key("embed-pooling"))]
    embed_pooling: Option<String>,

    /// The text before each query. Empty by default.
    #[arg(long, env = "ZOE_EMBED_QUERY_PREFIX", value_name = "TEXT", value_parser = embed_key("embed-query-prefix"))]
    embed_query_prefix: Option<String>,

    /// The text before each passage. Empty by default.
    #[arg(long, env = "ZOE_EMBED_PASSAGE_PREFIX", value_name = "TEXT", value_parser = embed_key("embed-passage-prefix"))]
    embed_passage_prefix: Option<String>,

    /// The most tokens of one text for the onnx provider, at most the
    /// positions of the model. The tokenizer cuts the rest. The default is
    /// 512.
    #[arg(long, env = "ZOE_EMBED_MAX_TOKENS", value_name = "TOKENS", value_parser = embed_key("embed-max-tokens"))]
    embed_max_tokens: Option<String>,

    /// The dimension of the vectors, 1 to 65535. Necessary with stub. With
    /// another provider, an answer of another dimension is not valid.
    #[arg(long, env = "ZOE_EMBED_DIMENSION", value_name = "COMPONENTS", value_parser = embed_key("embed-dimension"))]
    embed_dimension: Option<String>,
}

impl EmbedArgs {
    /// The keys that the options and their twins give.
    pub(super) fn settings(&self) -> zoe_vectors::Settings {
        let mut settings = zoe_vectors::Settings {
            remote: self.embed_remote,
            ..zoe_vectors::Settings::default()
        };
        let texts = [
            ("embed-provider", &self.embed_provider),
            ("embed-model", &self.embed_model),
            ("embed-endpoint", &self.embed_endpoint),
            ("embed-request-model", &self.embed_request_model),
            ("embed-token-file", &self.embed_token_file),
            ("embed-tls-ca", &self.embed_tls_ca),
            ("embed-batch", &self.embed_batch),
            ("embed-request-bytes", &self.embed_request_bytes),
            ("embed-concurrency", &self.embed_concurrency),
            ("embed-timeout", &self.embed_timeout),
            ("embed-retries", &self.embed_retries),
            ("embed-model-dir", &self.embed_model_dir),
            ("embed-threads", &self.embed_threads),
            ("embed-pooling", &self.embed_pooling),
            ("embed-query-prefix", &self.embed_query_prefix),
            ("embed-passage-prefix", &self.embed_passage_prefix),
            ("embed-max-tokens", &self.embed_max_tokens),
            ("embed-dimension", &self.embed_dimension),
        ];
        for (key, text) in texts {
            if let Some(text) = text {
                // The parser of the option read the text already.
                let _ = settings.set(key, text);
            }
        }
        settings
    }
}

/// The parser of the option of the key `key` of `StoreSettings`, whose
/// value `field` gives.
fn store_key<T: 'static>(
    key: &'static str,
    field: fn(StoreSettings) -> Option<T>,
) -> impl Fn(&str) -> Result<T, String> + Clone + Send + Sync + 'static {
    move |text: &str| {
        let mut settings = StoreSettings::default();
        settings.read(key, text)?;
        field(settings).ok_or_else(|| format!("{key} has no value"))
    }
}

/// The parser of the option of the key `key` of a provider: it reads the
/// value with the syntax of the key, and keeps its text.
fn embed_key(
    key: &'static str,
) -> impl Fn(&str) -> Result<String, String> + Clone + Send + Sync + 'static {
    move |text: &str| {
        zoe_vectors::Settings::default()
            .set(key, text)
            .map(|()| text.to_owned())
    }
}

/// The keys of the vector index of the store of `--path` (ADR 0073,
/// section 5). The top-level keys of the configuration file give them too,
/// for that store only. A `[storages.NAME]` table gives the keys of its
/// store, and inherits none. `zoe catalog rebuild-vectors` takes them for
/// its store.
#[derive(Debug, Args)]
pub(super) struct VectorArgs {
    /// The backend of the vector indexes of the store: builtin, the
    /// default, or qdrant, a collection of a Qdrant server for each
    /// catalog, which needs --qdrant-url and --qdrant-prefix.
    #[arg(long, env = "ZOE_VECTOR_BACKEND", value_name = "BACKEND", value_parser = vector_key("vector-backend"))]
    vector_backend: Option<String>,

    /// The most memory of the vector indexes of the store, 1 or more, with
    /// the units of --cache-size. An index that does not fit does not
    /// load, and its searches fail. The default is 2GB.
    #[arg(long, env = "ZOE_VECTOR_MEMORY", value_name = "BYTES", value_parser = vector_key("vector-memory"))]
    vector_memory: Option<String>,

    /// The rows below which a vector index of the store has no graph, so
    /// that each search is exact. 0 gives each index a graph. The default
    /// is 20000.
    #[arg(long, env = "ZOE_VECTOR_GRAPH_ROWS", value_name = "ROWS", value_parser = vector_key("vector-graph-rows"))]
    vector_graph_rows: Option<String>,

    /// The gRPC address of the Qdrant of the store, http:// or https://,
    /// with vector-backend qdrant. No default.
    #[arg(long, env = "ZOE_QDRANT_URL", value_name = "URL", value_parser = qdrant_key("qdrant-url"))]
    qdrant_url: Option<String>,

    /// The file that holds the API key of the Qdrant of the store, on one
    /// line. The key goes to Qdrant only, never into a log. Without it, no
    /// key.
    #[arg(long, env = "ZOE_QDRANT_API_KEY_FILE", value_name = "FILE", value_parser = qdrant_key("qdrant-api-key-file"))]
    qdrant_api_key_file: Option<String>,

    /// The prefix of the names of the collections of the store in Qdrant:
    /// 1 to 64 ASCII letters, digits, _ or -. No default: each store that
    /// shares one Qdrant needs a prefix of its own.
    #[arg(long, env = "ZOE_QDRANT_PREFIX", value_name = "PREFIX", value_parser = qdrant_key("qdrant-prefix"))]
    qdrant_prefix: Option<String>,
}

impl VectorArgs {
    /// The keys that the options and their twins give.
    pub(super) fn keys(&self) -> IndexKeys {
        let mut keys = IndexKeys::default();
        let texts = [
            ("vector-backend", &self.vector_backend),
            ("vector-memory", &self.vector_memory),
            ("vector-graph-rows", &self.vector_graph_rows),
        ];
        for (key, text) in texts {
            if let Some(text) = text {
                // The parser of the option read the text already.
                let _ = keys.set(key, text);
            }
        }
        keys
    }
}

impl VectorArgs {
    /// The keys of the backend `qdrant` that the options and their twins
    /// give.
    pub(super) fn qdrant(&self) -> QdrantKeys {
        let mut keys = QdrantKeys::default();
        let texts = [
            ("qdrant-url", &self.qdrant_url),
            ("qdrant-api-key-file", &self.qdrant_api_key_file),
            ("qdrant-prefix", &self.qdrant_prefix),
        ];
        for (key, text) in texts {
            if let Some(text) = text {
                // The parser of the option read the text already.
                let _ = keys.set(key, text);
            }
        }
        keys
    }
}

/// The parser of the option of the key `key` of the backend `qdrant`: it
/// reads the value with the syntax of the key, and keeps its text.
fn qdrant_key(
    key: &'static str,
) -> impl Fn(&str) -> Result<String, String> + Clone + Send + Sync + 'static {
    move |text: &str| {
        QdrantKeys::default()
            .set(key, text)
            .map(|()| text.to_owned())
    }
}

/// The parser of the option of the key `key` of a vector index: it reads
/// the value with the syntax of the key, and keeps its text.
fn vector_key(
    key: &'static str,
) -> impl Fn(&str) -> Result<String, String> + Clone + Send + Sync + 'static {
    move |text: &str| {
        IndexKeys::default()
            .set(key, text)
            .map(|()| text.to_owned())
    }
}

/// The value of `--listen`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Listen {
    /// `HOST:PORT`, with an IP address as host.
    Tcp(SocketAddr),
    /// The path of a unix domain socket, as the value gives it.
    Unix(PathBuf),
}

/// Parse the value of `--listen`. A value that holds a `/` is the path of
/// a unix domain socket, as ZConfig reads the `address` of the `<zeo>`
/// section. Any other value is `HOST:PORT`.
fn listen_address(value: &str) -> Result<Listen, String> {
    if value.contains('/') {
        return Ok(Listen::Unix(PathBuf::from(value)));
    }
    value.parse().map(Listen::Tcp).map_err(|_| {
        format!("{value} is neither HOST:PORT nor the path of a unix domain socket with a /")
    })
}

/// What decides which server of a pair leads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(super) enum Election {
    /// A Lease of the API of Kubernetes.
    Kubernetes,
}

/// The format of the log lines of `zoe serve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub(super) enum LogFormat {
    /// One line of text for each event.
    Text,
    /// One JSON object on each line.
    Json,
}

/// A store that the server serves under a storage name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Storage {
    pub(super) name: String,
    pub(super) path: PathBuf,
    /// The directory of the blob files. `None` is `blobs` in the store
    /// directory.
    pub(super) blob_dir: Option<PathBuf>,
    /// True when the server serves the store for reads only.
    pub(super) read_only: bool,
    /// This field, and each other one that holds a key of `TABLE_KEYS`, is
    /// that of `StoreSettings`. `pack_pause` is in milliseconds.
    pub(super) pack_gc: bool,
    pub(super) quota: Option<u64>,
    /// The file of the wrapping key of the store, or `None`.
    pub(super) encryption_key_file: Option<PathBuf>,
    /// The command that prints the wrapping key of the store, or `None`.
    pub(super) encryption_key_command: Option<String>,
    pub(super) outbox_max_age: Option<Duration>,
    pub(super) pack_retention: Option<u64>,
    pub(super) pack_step: Option<u64>,
    pub(super) pack_pause: Option<u64>,
    /// The keys of the embedding provider of the store. Without a key, the
    /// store has no provider.
    pub(super) embedding: zoe_vectors::Settings,
    /// The keys of the vector index of the store.
    pub(super) vectors: IndexKeys,
    /// The keys of the backend `qdrant` of the store.
    pub(super) qdrant: QdrantKeys,
}

impl Storage {
    /// The store in `path` under the storage name `name`, with the
    /// defaults of `serve::StorageOptions`.
    pub(super) fn new(name: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            name: name.into(),
            path: path.into(),
            blob_dir: None,
            read_only: defaults::READ_ONLY,
            pack_gc: defaults::PACK_GC,
            quota: None,
            encryption_key_file: None,
            encryption_key_command: None,
            outbox_max_age: None,
            pack_retention: None,
            pack_step: None,
            pack_pause: None,
            embedding: zoe_vectors::Settings::default(),
            vectors: IndexKeys::default(),
            qdrant: QdrantKeys::default(),
        }
    }
}

/// Parse the value of `--storage`: `NAME=PATH`. The name ends at the first
/// `=`. Neither the name nor the path is empty.
fn named_storage(value: &str) -> Result<Storage, String> {
    match value.split_once('=') {
        Some((name, path)) if !name.is_empty() && !path.is_empty() => Ok(Storage::new(name, path)),
        _ => Err(format!("{value} is not NAME=PATH")),
    }
}

/// Parse the value of `--structural-merge-class`: `CLASS=MODE`.
fn class_mode(value: &str) -> Result<(String, Mode), String> {
    zoe_core::merge::class_mode(value)
}

/// Read the bound of the catalog mirrors: a byte size of `byte_size`,
/// more than 0.
fn catalog_memory(value: &str) -> Result<usize, String> {
    match byte_size(value)? {
        0 => Err("the catalog memory is more than 0 bytes".to_owned()),
        bytes => Ok(bytes),
    }
}

/// Read the rate of the scrub: a byte size of `byte_size`, 1 or more.
fn scrub_rate(value: &str) -> Result<NonZeroU64, String> {
    u64::try_from(byte_size(value)?)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| "the scrub rate is 1 byte or more in a second".to_owned())
}

/// Read the rows past which a mirror rebases: a whole number, 1 or more. 0
/// would rebase after each commit.
fn rebase_rows(value: &str) -> Result<u64, String> {
    match value.trim().parse::<u64>() {
        Ok(0) => Err(
            "the catalog rebase rows are 1 or more: 0 would rebase after each commit".to_owned(),
        ),
        Ok(rows) => Ok(rows),
        Err(_) => Err(format!("{value} is not a whole number of rows")),
    }
}

/// Complete the arguments `cli` of the command line `args`, whose parse
/// gave `matches`. For `zoe serve`, add the options and the stores of the
/// configuration file, and set the stores to serve. A configuration file
/// that does not read or does not parse, an unknown key, a store without
/// a path, no store and a storage name that comes twice are usage errors.
#[cfg(feature = "serve")]
pub(super) fn configure(
    cli: super::Cli,
    matches: &clap::ArgMatches,
    mut args: Vec<std::ffi::OsString>,
) -> Result<super::Cli, clap::Error> {
    use clap::{CommandFactory, Parser};

    use super::{Cli, Command};

    let Command::Serve(serve) = &cli.command else {
        return Ok(cli);
    };
    let config = match (&serve.config, matches.subcommand_matches("serve")) {
        (Some(path), Some(matches)) => {
            let command = Cli::command();
            let subcommand = command.find_subcommand("serve").unwrap_or(&command);
            super::config::read(path, subcommand, matches).map_err(usage_error)?
        }
        _ => super::config::Config::default(),
    };
    // The options of the file come last, and only the options that the
    // command line and the twins do not give.
    let mut cli = if config.args.is_empty() {
        cli
    } else {
        args.extend(config.args);
        Cli::try_parse_from(args)?
    };
    if let Command::Serve(serve) = &mut cli.command {
        if let (Listen::Unix(path), Some(_)) = (&serve.listen, &serve.tls_cert) {
            return Err(usage_error(format!(
                "--tls-cert needs --listen HOST:PORT: TLS does not apply to the unix \
                 domain socket {}",
                path.display()
            )));
        }
        if let Some(addr) = serve.mcp_listen
            && !addr.ip().is_loopback()
            && (serve.tls_cert.is_none() || serve.tls_client_ca.is_none())
        {
            return Err(usage_error(format!(
                "--mcp-listen {addr} is not a loopback address: it needs --tls-cert and \
                 --tls-client-ca, because the tools give decoded object state"
            )));
        }
        if shadow(serve) && serve.resolution_log.is_none() {
            return Err(usage_error(
                "a shadow mode needs --resolution-log: the log is where shadow mode writes what \
                 it finds"
                    .to_owned(),
            ));
        }
        serve.storages = storages(serve, config.storages).map_err(usage_error)?;
        // The keys of a provider and the rule of a remote host fail the
        // start before anything is on disk. So do the keys of a vector
        // index.
        for storage in &serve.storages {
            let named =
                |error: String| usage_error(format!("the storage {}: {error}", storage.name));
            storage
                .embedding
                .check()
                .map_err(|error| named(error.to_string()))?;
            storage
                .vectors
                .check(zoe_vectors::index::Face::Server)
                .map_err(named)?;
            storage
                .qdrant
                .check(storage.vectors.backend.unwrap_or_default())
                .map_err(named)?;
        }
        if serve.shared_blob_dir {
            check_unshared(&serve.storages).map_err(usage_error)?;
        }
        if serve.peer.is_some() && serve.shared_blob_dir {
            return Err(usage_error(
                "--peer refuses --shared-blob-dir: the clients would mount the blob directory of \
                 one server"
                    .to_owned(),
            ));
        }
        if serve.peer.is_some()
            && (serve.read_only || serve.storages.iter().any(|storage| storage.read_only))
        {
            return Err(usage_error(
                "--peer refuses --read-only: a standby writes what its leader sends".to_owned(),
            ));
        }
        if serve.conflict_log.is_some() && names_a_key(&serve.storages) {
            return Err(usage_error(
                "--conflict-log refuses an encrypted store: a record holds pickles in plain \
                 bytes, and a key source names the encryption key of a store"
                    .to_owned(),
            ));
        }
    }
    Ok(cli)
}

/// Fail when a storage of `storages` names a source of an encryption key,
/// or when the environment gives one: an encrypted store has no shared
/// blob directory (ADR 0065, section 8). The check reads no key. An error
/// of the sources is left to the start, which reports it.
#[cfg(feature = "serve")]
fn check_unshared(storages: &[Storage]) -> Result<(), String> {
    use zoe_core::crypt::{CURRENT, KeySource};

    for storage in storages {
        let source = KeySource::choose(
            storage.encryption_key_file.as_deref(),
            storage.encryption_key_command.as_deref(),
            CURRENT,
        );
        if let Ok(Some(_)) = source {
            return Err(format!(
                "--shared-blob-dir with the storage {}, which has an encryption key: an \
                encrypted store has no shared blob directory, because its clients would read \
                the sealed blob files",
                storage.name
            ));
        }
    }
    Ok(())
}

/// Tells if a store of `storages` or the environment names a source of an
/// encryption key (ADR 0068, section 4).
#[cfg(feature = "serve")]
fn names_a_key(storages: &[Storage]) -> bool {
    let named = storages.iter().any(|storage| {
        storage.encryption_key_file.is_some() || storage.encryption_key_command.is_some()
    });
    named
        || [
            "ZOE_ENCRYPTION_KEY",
            "ZOE_ENCRYPTION_KEY_FILE",
            "ZOE_ENCRYPTION_KEY_COMMAND",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
}

/// Tells if tier 1, a class of tier 1 or the rules of ADR 0042 are in shadow
/// mode.
#[cfg(feature = "serve")]
fn shadow(args: &ServeArgs) -> bool {
    args.structural_merges == Mode::Shadow
        || args.posting_dicts == Mode::Shadow
        || args
            .structural_merge_class
            .iter()
            .any(|(_, mode)| *mode == Mode::Shadow)
}

/// The command line has no configuration file in a build without server:
/// the command fails before it reads one.
#[cfg(not(feature = "serve"))]
pub(super) fn configure(
    cli: super::Cli,
    _matches: &clap::ArgMatches,
    _args: Vec<std::ffi::OsString>,
) -> Result<super::Cli, clap::Error> {
    Ok(cli)
}

/// Parse a time in whole seconds, 1 or more.
fn some_seconds(value: &str) -> Result<Duration, String> {
    let time = whole_seconds(value)?;
    if time.is_zero() {
        return Err("the time is 1 second or more".to_owned());
    }
    Ok(time)
}

/// Parse the address of a peer: a host and a port.
fn peer(value: &str) -> Result<String, String> {
    let port = value
        .rsplit_once(':')
        .filter(|(host, _)| !host.is_empty())
        .and_then(|(_, port)| port.parse::<u16>().ok());
    match port {
        Some(port) if port > 0 => Ok(value.to_owned()),
        _ => Err("a peer is HOST:PORT, with a port from 1 to 65535".to_owned()),
    }
}

/// Return the usage error of `zoe serve` with `message`.
#[cfg(feature = "serve")]
fn usage_error(message: String) -> clap::Error {
    use clap::CommandFactory;
    use clap::error::ErrorKind;

    let mut command = super::Cli::command();
    command.build();
    match command.find_subcommand_mut("serve") {
        Some(serve) => serve.error(ErrorKind::ValueValidation, message),
        None => command.error(ErrorKind::ValueValidation, message),
    }
}

/// Return the stores to serve: the store of `--path` under the storage
/// name 1, then the stores of `--storage`, then the stores of the file,
/// `file`. Fail when there is no store, or when a name comes twice.
#[cfg(feature = "serve")]
fn storages(args: &ServeArgs, file: Vec<Storage>) -> Result<Vec<Storage>, String> {
    if args.path.is_none() && args.blob_dir.is_some() {
        return Err(
            "--blob-dir is the blob directory of the store of --path: give --path too, \
             or the key blob-dir of a [storages.NAME] table"
                .to_owned(),
        );
    }
    if args.path.is_none()
        && (args.encryption_key_file.is_some() || args.encryption_key_command.is_some())
    {
        return Err(
            "--encryption-key-file and --encryption-key-command name the key of the store of \
             --path: give --path too, or the key of a [storages.NAME] table"
                .to_owned(),
        );
    }
    if args.path.is_none() && args.quota.is_some() {
        return Err(
            "--quota is the quota of the store of --path: give --path too, \
             or the key quota of a [storages.NAME] table"
                .to_owned(),
        );
    }
    let embedding = args.embed.settings();
    if let (None, Some(key)) = (&args.path, embedding.given().first()) {
        return Err(format!(
            "--{key} is a key of the provider of the store of --path: give --path too, \
             or the keys of a [storages.NAME] table"
        ));
    }
    let vectors = args.vector.keys();
    let qdrant = args.vector.qdrant();
    let given = vectors.given().into_iter().chain(qdrant.given()).next();
    if let (None, Some(key)) = (&args.path, given) {
        return Err(format!(
            "--{key} is a key of the vector index of the store of --path: give --path too, \
             or the keys of a [storages.NAME] table"
        ));
    }
    let path = args.path.iter().map(|path| Storage {
        embedding: embedding.clone(),
        vectors: vectors.clone(),
        qdrant: qdrant.clone(),
        blob_dir: args.blob_dir.clone(),
        quota: args.quota,
        encryption_key_file: args.encryption_key_file.clone(),
        encryption_key_command: args.encryption_key_command.clone(),
        ..Storage::new(crate::protocol::STORAGE_NAME, path.clone())
    });
    let storages: Vec<Storage> = path
        .chain(args.storage.iter().cloned())
        .chain(file)
        .collect();
    if storages.is_empty() {
        return Err(
            "no store to serve: give --path, --storage or a [storages.NAME] table of --config"
                .to_owned(),
        );
    }
    for (n, storage) in storages.iter().enumerate() {
        if storages[..n].iter().any(|other| other.name == storage.name) {
            return Err(format!("the storage name {} comes twice", storage.name));
        }
    }
    Ok(storages)
}

/// Serve until SIGTERM or SIGINT, then stop. Write the line
/// `admin <address>` when the server has an admin port, the line
/// `mcp <address>` when it has an MCP listener, the line
/// `replication <address>` when it has a replication port, then the line
/// `listening <address>`, to `out`. A standby writes the line `admin` and
/// the line `standby <peer>` only. Handle both signals from before the
/// start: a signal during the start stops the server when the start ends.
#[cfg(feature = "serve")]
pub(super) fn run(args: &ServeArgs, out: &mut dyn Write) -> Result<(), Failure> {
    use std::num::NonZeroU32;

    use crate::serve::{Address, ServeOptions, Server, StorageOptions, TlsOptions};

    // The key of each store comes before anything on disk. An error names
    // the storage and the source, never the key.
    let keys = args
        .storages
        .iter()
        .map(|storage| {
            zoe_core::crypt::resolve(
                storage.encryption_key_file.as_deref(),
                storage.encryption_key_command.as_deref(),
            )
            .map_err(|error| Failure::Message(format!("the storage {}: {error}", storage.name)))
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Each thread that the command starts from here on blocks SIGTERM and
    // SIGINT, the thread of the OTLP exporter too, until the start
    // installed the handlers.
    crate::serve::block_stop_signals()?;
    let storages = args.storages.iter().zip(keys).map(|(storage, key)| {
        let mut options =
            StorageOptions::new(&storage.name, &storage.path).read_only(storage.read_only);
        options.settings = StoreSettings {
            pack_gc: Some(storage.pack_gc),
            quota: storage.quota,
            outbox_max_age: storage.outbox_max_age,
            pack_retention: storage.pack_retention,
            pack_step: storage.pack_step,
            pack_pause: storage.pack_pause.map(Duration::from_millis),
            ..StoreSettings::default()
        };
        if let Some(key) = key {
            options = options.encryption_key(key);
        }
        options = options.embedding(storage.embedding.clone());
        options = options.vectors(storage.vectors.clone());
        options = options.qdrant(storage.qdrant.clone());
        match &storage.blob_dir {
            Some(dir) => options.blob_dir(dir),
            None => options,
        }
    });
    let listen = match &args.listen {
        Listen::Tcp(addr) => Address::Tcp(*addr),
        Listen::Unix(path) => Address::Unix(path.clone()),
    };
    let mut options = ServeOptions::with_storages(storages)
        .listen(listen)
        .invalidation_queue_size(args.invalidation_queue_size)
        .invalidation_age(args.invalidation_age)
        .client_queue_size(usize::try_from(args.client_queue_size).unwrap_or(usize::MAX))
        .shutdown_timeout(args.shutdown_timeout)
        .idle_timeout(args.idle_timeout)
        .transaction_timeout(args.transaction_timeout)
        .read_only(args.read_only)
        .shared_blob_dir(args.shared_blob_dir)
        .structural_merges(zoe_core::StructuralMerges {
            mode: args.structural_merges,
            classes: args.structural_merge_class.iter().cloned().collect(),
            posting_dicts: args.posting_dicts,
            resolution_log: args.resolution_log.is_some(),
        });
    options.settings = args.settings();
    if let Some(path) = &args.resolution_log {
        options = options.resolution_log(path);
    }
    if let Some(path) = &args.conflict_log {
        options = options.conflict_log(path);
    }
    if let Some(bytes) = args.conflict_log_size {
        options = options.conflict_log_size(bytes);
    }
    if let Some(bytes) = args.catalog_memory {
        options = options.catalog_memory(bytes);
    }
    if let Some(tids) = args.catalog_window_tids {
        options = options.catalog_window_tids(usize::try_from(tids).unwrap_or(usize::MAX));
    }
    if let Some(age) = args.catalog_window_seconds {
        options = options.catalog_window_seconds(age);
    }
    if let Some(rows) = args.catalog_rebase_rows {
        options = options.catalog_rebase_rows(usize::try_from(rows).unwrap_or(usize::MAX));
    }
    if let Some(wait) = args.catalog_wait {
        options = options.catalog_wait(wait);
    }
    // The traces flush when `_traces` drops, after the stop of the server.
    let _traces = init_logs(args.log_format)?;
    if let Some(addr) = args.admin_listen {
        options = options.admin_listen(addr);
    }
    if let Some(addr) = args.mcp_listen {
        options = options.mcp_listen(addr);
    }
    if let Some(addr) = args.replication_listen {
        options = options.replication_listen(addr);
    }
    if let Some(addr) = args.read_listen {
        options = options.read_listen(addr);
    }
    if let Some(address) = &args.peer {
        options = options
            .peer(address)
            .replication_timeout(args.replication_timeout);
        if let Some(tls) = args.peer_tls() {
            options = options.peer_tls(tls);
        }
        if let Some(Election::Kubernetes) = args.election {
            options = options.kubernetes_election();
        }
    }
    if let Some(tokens) = &args.mcp_principal {
        let principal = zoe_mcp::Principal::parse(
            tokens,
            args.mcp_principal_inactive,
            args.mcp_principal_history,
        )
        .map_err(|error| Failure::Message(format!("--mcp-principal: {error}")))?;
        options = options.mcp_principal(principal);
    }
    options = options.mcp_answers_memory(args.mcp_answers_memory);
    options = options
        .feed_connections(args.feed_connections)
        .scrub_interval(args.scrub_interval)
        .scrub_rate(args.scrub_rate);
    if let Some(bytes) = args.max_frame_size.and_then(NonZeroU32::new) {
        options = options.max_frame_size(bytes);
    }
    if let Some(threads) = args.blocking_threads {
        options = options.blocking_threads(threads);
    }
    if let (Some(cert), Some(key)) = (&args.tls_cert, &args.tls_key) {
        let mut tls = TlsOptions::new(cert, key);
        if let Some(ca) = &args.tls_client_ca {
            tls = tls.client_ca(ca);
        }
        if let Some(ca) = &args.tls_read_only_client_ca {
            tls = tls.read_only_client_ca(ca);
        }
        options = options.tls(tls);
    }
    super::descriptors::raise_limit();
    let server =
        Server::start_with_signals(options).map_err(|error| Failure::Message(error.to_string()))?;
    if let Some(admin) = server.admin_addr() {
        writeln!(out, "admin {admin}")?;
    }
    let peer = server.follows().map(str::to_owned);
    // The log of a standby gives its other ports.
    if peer.is_none() {
        if let Some(mcp) = server.mcp_addr() {
            writeln!(out, "mcp {mcp}")?;
        }
        if let Some(replication) = server.replication_addr() {
            writeln!(out, "replication {replication}")?;
        }
        if let Some(read) = server.read_addr() {
            writeln!(out, "read {read}")?;
        }
    }
    server.serve_until_signal(|addr| {
        match peer {
            // A standby does not listen for clients.
            Some(peer) => writeln!(out, "standby {peer}")?,
            None => writeln!(out, "listening {addr}")?,
        }
        out.flush()
    })?;
    Ok(())
}

/// Send the log lines of the process to stderr, in `format`, from the
/// level INFO on. A JSON line holds the fields of the event and of its
/// spans. With `ZOE_OTLP_ENDPOINT`, also export the spans over OTLP, and
/// return the exporter. A process that has a subscriber already keeps it,
/// and exports nothing.
#[cfg(feature = "serve")]
fn init_logs(format: LogFormat) -> Result<Option<crate::telemetry::Telemetry>, Failure> {
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    use crate::telemetry::{Select, Telemetry, is_logged};

    let traces = Telemetry::start().map_err(Failure::Message)?;
    let logs = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let logs = match format {
        LogFormat::Text => logs.boxed(),
        LogFormat::Json => logs
            .json()
            .with_current_span(true)
            .with_span_list(true)
            .boxed(),
    };
    let installed = tracing_subscriber::registry()
        .with(logs.with_filter(Select(is_logged)))
        .with(traces.as_ref().map(Telemetry::layer))
        .try_init()
        .is_ok();
    Ok(traces.filter(|_| installed))
}

/// Fail: this build has no server.
#[cfg(not(feature = "serve"))]
pub(super) fn run(_args: &ServeArgs, _out: &mut dyn Write) -> Result<(), Failure> {
    Err(Failure::Message(
        "this build has no server; run the `zoe` binary".to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::super::{Cli, Command};
    use super::*;

    /// Parse `zoe serve --path store` with `args` after it.
    fn serve(args: &[&str]) -> Result<ServeArgs, clap::Error> {
        let line = ["zoe", "serve", "--path", "store"].iter().chain(args);
        match Cli::try_parse_from(line)?.command {
            Command::Serve(args) => Ok(*args),
            other => panic!("not serve: {other:?}"),
        }
    }

    #[test]
    fn listen_takes_host_and_port_or_a_path_with_a_slash() {
        assert_eq!(
            serve(&[]).unwrap().listen,
            Listen::Tcp("127.0.0.1:8100".parse().unwrap())
        );
        let args = serve(&["--listen", "[::1]:0"]).unwrap();
        assert_eq!(args.listen, Listen::Tcp("[::1]:0".parse().unwrap()));
        for path in ["./zeo.sock", "/run/zoe/zeo.sock", "dir/zeo.sock"] {
            let args = serve(&["--listen", path]).unwrap();
            assert_eq!(args.listen, Listen::Unix(PathBuf::from(path)), "{path}");
        }
        for value in ["zeo.sock", "localhost:8100", "8100"] {
            let error = serve(&["--listen", value]).unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::ValueValidation,
                "{value}"
            );
        }
    }

    #[test]
    fn the_options_of_the_principal_need_their_context() {
        let mcp = ["--mcp-listen", "127.0.0.1:0"];
        let with = |more: &[&str]| serve(&[&mcp[..], more].concat());
        let args = with(&["--mcp-principal", "Anonymous", "--mcp-principal-history"]).unwrap();
        assert_eq!(args.mcp_principal.as_deref(), Some("Anonymous"));
        assert!(args.mcp_principal_history);
        assert!(!args.mcp_principal_inactive);
        assert!(serve(&["--mcp-principal", "Anonymous"]).is_err());
        assert!(with(&["--mcp-principal-inactive"]).is_err());
        assert!(with(&["--mcp-principal-history"]).is_err());
        #[cfg(feature = "serve")]
        for bad in ["", "a,,b"] {
            assert!(with(&["--mcp-principal", bad]).is_err(), "{bad:?}");
        }
    }

    #[cfg(feature = "serve")]
    #[test]
    fn an_election_without_a_peer_does_not_start() {
        let pair = [
            "--replication-listen",
            "127.0.0.1:8103",
            "--peer",
            "zoe-1.zoe:8103",
        ];
        let parse = |referee: &str, pair: &[&str]| {
            let line = ["zoe", "serve", "--path", "store", "--election", referee];
            let args = line.iter().chain(pair).map(std::ffi::OsString::from);
            super::super::parse(args.collect::<Vec<_>>())
        };
        let error = parse("kubernetes", &[]).unwrap_err();
        assert_eq!(error.exit_code(), 2);
        assert!(error.to_string().contains("--peer <HOST:PORT>"), "{error}");
        assert!(parse("kubernetes", &pair).is_ok());
        let error = parse("nobody", &pair).unwrap_err().to_string();
        assert!(error.contains("[possible values: kubernetes]"), "{error}");
    }

    #[cfg(feature = "serve")]
    #[test]
    fn a_peer_is_a_host_and_a_port_and_needs_a_replication_port() {
        let listen = ["--replication-listen", "127.0.0.1:0"];
        let with = |more: &[&str]| serve(&[&listen[..], more].concat());
        assert_eq!(with(&[]).unwrap().peer, None);
        for address in ["192.0.2.1:8200", "[::1]:8200", "other.example:8200"] {
            let args = with(&["--peer", address]).unwrap();
            assert_eq!(args.peer.as_deref(), Some(address));
            assert!(args.peer_tls().is_none(), "plain bytes");
        }
        for bad in ["other.example", ":8200", "other.example:0", "other:port"] {
            assert!(with(&["--peer", bad]).is_err(), "{bad:?}");
        }
        assert!(serve(&["--peer", "192.0.2.1:8200"]).is_err());
        assert!(with(&["--peer-tls-ca", "ca.pem"]).is_err());
        let args = with(&["--peer", "other:1", "--peer-tls-ca", "ca.pem"]).unwrap();
        assert!(args.peer_tls().is_some());
    }

    #[test]
    fn the_read_port_needs_no_peer() {
        assert_eq!(serve(&[]).unwrap().read_listen, None);
        let args = serve(&["--read-listen", "127.0.0.1:0"]).unwrap();
        assert_eq!(args.read_listen, Some("127.0.0.1:0".parse().unwrap()));
        assert!(serve(&["--read-listen", "a.socket"]).is_err());
    }

    #[test]
    fn the_replication_timeout_is_5_seconds_by_default_and_at_least_1() {
        let default = serve(&[]).unwrap().replication_timeout;
        assert_eq!(default, Duration::from_secs(5));
        let args = serve(&["--replication-timeout", "1m"]).unwrap();
        assert_eq!(args.replication_timeout, Duration::from_secs(60));
        for bad in ["0", "1.5"] {
            assert!(serve(&["--replication-timeout", bad]).is_err(), "{bad}");
        }
    }

    #[cfg(feature = "serve")]
    #[test]
    fn a_peer_refuses_a_shared_blob_directory_and_a_read_only_store() {
        let line = [
            "zoe",
            "serve",
            "--path",
            "store",
            "--replication-listen",
            "127.0.0.1:0",
            "--peer",
            "192.0.2.1:8200",
        ];
        let parse = |more: &[&str]| {
            let args = line.iter().chain(more).map(std::ffi::OsString::from);
            super::super::parse(args.collect::<Vec<_>>())
        };
        assert!(parse(&[]).is_ok());
        for option in ["--shared-blob-dir", "--read-only"] {
            let error = parse(&[option]).unwrap_err().to_string();
            assert!(
                error.contains("--peer") && error.contains(option),
                "{error}"
            );
        }
    }

    #[test]
    fn the_bound_of_the_answer_caches_takes_a_byte_size() {
        assert_eq!(serve(&[]).unwrap().mcp_answers_memory, 64 << 20);
        let bound = |value: &str| serve(&["--mcp-answers-memory", value]);
        assert_eq!(bound("0").unwrap().mcp_answers_memory, 0);
        assert_eq!(bound("16MB").unwrap().mcp_answers_memory, 16 << 20);
        assert!(bound("many").is_err());
    }

    #[cfg(feature = "serve")]
    #[test]
    fn the_key_listen_of_the_configuration_file_takes_a_path() {
        use std::ffi::OsString;

        let file = std::env::temp_dir().join(format!("zoe-listen-{}.toml", std::process::id()));
        std::fs::write(&file, "path = \"store\"\nlisten = \"./zeo.sock\"\n").unwrap();
        let line = ["zoe", "serve", "--config"].map(OsString::from);
        let parsed = super::super::parse([&line[..], &[file.clone().into()]].concat());
        std::fs::remove_file(&file).unwrap();
        let Command::Serve(args) = parsed.unwrap().command else {
            panic!("not serve");
        };
        assert_eq!(args.listen, Listen::Unix(PathBuf::from("./zeo.sock")));
    }

    #[cfg(feature = "serve")]
    #[test]
    fn tls_on_a_unix_domain_socket_is_a_usage_error_that_names_both_options() {
        let line = [
            "zoe",
            "serve",
            "--path",
            "store",
            "--listen",
            "./zeo.sock",
            "--tls-cert",
            "c.pem",
            "--tls-key",
            "k.pem",
        ];
        let error = super::super::parse(line.map(Into::into).to_vec()).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        let text = error.to_string();
        assert!(
            text.contains("--tls-cert") && text.contains("--listen"),
            "{text}"
        );
    }

    #[test]
    fn a_shadow_mode_without_a_resolution_log_is_a_usage_error() {
        let parse = |extra: &[&str]| {
            let line = ["zoe", "serve", "--path", "store"].iter().chain(extra);
            super::super::parse(line.map(Into::into).collect())
        };
        for shadow in [
            &["--structural-merges", "shadow"][..],
            &["--structural-merge-class", "BTrees.Length.Length=shadow"],
            &["--posting-dicts", "shadow"],
        ] {
            let error = parse(shadow).unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
            assert!(error.to_string().contains("--resolution-log"), "{error}");
            let logged = [shadow, &["--resolution-log", "merges.log"]].concat();
            assert!(parse(&logged).is_ok(), "{logged:?}");
        }
    }

    #[test]
    fn the_queue_sizes_have_their_defaults_and_a_client_queue_holds_one_message() {
        let args = serve(&[]).unwrap();
        assert_eq!(args.invalidation_queue_size, 100_000);
        assert_eq!(args.client_queue_size, 1_000);
        let args = serve(&["--invalidation-queue-size", "0", "--client-queue-size", "1"]).unwrap();
        assert_eq!(args.invalidation_queue_size, 0);
        assert_eq!(args.client_queue_size, 1);
        let error = serve(&["--client-queue-size", "0"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_invalidation_age_is_off_by_default_and_takes_whole_seconds() {
        assert_eq!(serve(&[]).unwrap().invalidation_age, Duration::ZERO);
        let args = serve(&["--invalidation-age", "1h"]).unwrap();
        assert_eq!(args.invalidation_age, Duration::from_secs(3_600));
        let args = serve(&["--invalidation-age", "100"]).unwrap();
        assert_eq!(args.invalidation_age, Duration::from_secs(100));
        let error = serve(&["--invalidation-age", "1.5"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_shutdown_timeout_is_30_seconds_by_default_and_takes_whole_seconds() {
        assert_eq!(
            serve(&[]).unwrap().shutdown_timeout,
            Duration::from_secs(30)
        );
        let args = serve(&["--shutdown-timeout", "2m"]).unwrap();
        assert_eq!(args.shutdown_timeout, Duration::from_secs(120));
        let args = serve(&["--shutdown-timeout", "0"]).unwrap();
        assert_eq!(args.shutdown_timeout, Duration::ZERO);
        let error = serve(&["--shutdown-timeout", "1.5"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_idle_timeout_is_300_seconds_by_default_and_takes_whole_seconds() {
        assert_eq!(serve(&[]).unwrap().idle_timeout, Duration::from_secs(300));
        let args = serve(&["--idle-timeout", "2m"]).unwrap();
        assert_eq!(args.idle_timeout, Duration::from_secs(120));
        let args = serve(&["--idle-timeout", "0"]).unwrap();
        assert_eq!(args.idle_timeout, Duration::ZERO);
        let error = serve(&["--idle-timeout", "1.5"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_transaction_timeout_is_off_by_default_and_takes_whole_seconds() {
        assert_eq!(serve(&[]).unwrap().transaction_timeout, Duration::ZERO);
        let args = serve(&["--transaction-timeout", "1m"]).unwrap();
        assert_eq!(args.transaction_timeout, Duration::from_secs(60));
        let error = serve(&["--transaction-timeout", "1.5"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_blocking_threads_are_the_cores_by_default_and_never_0() {
        assert_eq!(serve(&[]).unwrap().blocking_threads, None);
        let args = serve(&["--blocking-threads", "1"]).unwrap();
        assert_eq!(args.blocking_threads, NonZeroUsize::new(1));
        let error = serve(&["--blocking-threads", "0"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_feed_connections_are_32_by_default_and_never_0() {
        let args = serve(&[]).unwrap();
        assert_eq!(args.feed_connections, NonZeroUsize::new(32).unwrap());
        let args = serve(&["--feed-connections", "1"]).unwrap();
        assert_eq!(args.feed_connections, NonZeroUsize::MIN);
        let error = serve(&["--feed-connections", "0"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_scrub_is_off_by_default_and_reads_16_mb_in_a_second() {
        let args = serve(&[]).unwrap();
        assert_eq!(args.scrub_interval, Duration::ZERO);
        assert_eq!(args.scrub_rate, NonZeroU64::new(16 << 20).unwrap());
        let args = serve(&["--scrub-interval", "24h", "--scrub-rate", "1MB"]).unwrap();
        assert_eq!(args.scrub_interval, Duration::from_secs(86_400));
        assert_eq!(args.scrub_rate, NonZeroU64::new(1 << 20).unwrap());
        for value in ["0", "0MB", "1.5MB", "fast"] {
            let error = serve(&["--scrub-rate", value]).unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::ValueValidation,
                "{value}"
            );
        }
    }

    #[test]
    fn no_size_limit_is_set_by_default_and_a_limit_is_1_byte_or_more() {
        let args = serve(&[]).unwrap();
        assert_eq!(
            (
                args.max_record_size,
                args.max_transaction_size,
                args.max_blob_size,
                args.staging_memory
            ),
            (None, None, None, None)
        );
        let args = serve(&[
            "--max-record-size",
            "1KB",
            "--max-transaction-size",
            "16mb",
            "--max-blob-size",
            "4096",
            "--staging-memory",
            "0",
        ])
        .unwrap();
        assert_eq!(args.max_record_size, Some(1 << 10));
        assert_eq!(args.max_transaction_size, Some(16 << 20));
        assert_eq!(args.max_blob_size, Some(4096));
        assert_eq!(args.staging_memory, Some(0));
        for option in [
            "--max-record-size",
            "--max-transaction-size",
            "--max-blob-size",
        ] {
            for value in ["0", "0KB", "1.5MB", "large"] {
                let error = serve(&[option, value]).unwrap_err();
                assert_eq!(
                    error.kind(),
                    clap::error::ErrorKind::ValueValidation,
                    "{option} {value}"
                );
            }
        }
        let error = serve(&["--staging-memory", "a lot"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_logs_are_text_by_default_and_the_warnings_are_off() {
        let args = serve(&[]).unwrap();
        assert_eq!(args.log_format, LogFormat::Text);
        assert_eq!((args.lock_warn, args.transaction_warn), (None, None));
        let args = serve(&[
            "--log-format",
            "json",
            "--lock-warn",
            "5",
            "--transaction-warn",
            "1m",
        ])
        .unwrap();
        assert_eq!(args.log_format, LogFormat::Json);
        assert_eq!(args.lock_warn, Some(Duration::from_secs(5)));
        assert_eq!(args.transaction_warn, Some(Duration::from_secs(60)));
        let error = serve(&["--log-format", "xml"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::InvalidValue);
    }

    #[test]
    fn read_only_is_false_by_default_and_takes_a_boolean() {
        assert!(!serve(&[]).unwrap().read_only);
        assert!(serve(&["--read-only"]).unwrap().read_only);
        assert!(serve(&["--read-only=true"]).unwrap().read_only);
        assert!(!serve(&["--read-only=false"]).unwrap().read_only);
        let error = serve(&["--read-only=maybe"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_structural_merges_are_on_and_the_posting_rule_off_by_default() {
        let args = serve(&[]).unwrap();
        assert_eq!(args.structural_merges, Mode::On);
        assert!(args.structural_merge_class.is_empty());
        assert_eq!(args.posting_dicts, Mode::Off);
        assert_eq!(args.resolution_log, None);
        let args = serve(&[
            "--structural-merges",
            "shadow",
            "--structural-merge-class",
            "BTrees.IOBTree.IOBucket=on",
            "--structural-merge-class",
            "BTrees.Length.Length=off,BTrees.OOBTree.OOBucket=shadow",
            "--posting-dicts",
            "shadow",
            "--resolution-log",
            "merges.log",
        ])
        .unwrap();
        assert_eq!(args.structural_merges, Mode::Shadow);
        assert_eq!(
            args.structural_merge_class,
            [
                ("BTrees.IOBTree.IOBucket".to_owned(), Mode::On),
                ("BTrees.Length.Length".to_owned(), Mode::Off),
                ("BTrees.OOBTree.OOBucket".to_owned(), Mode::Shadow),
            ]
        );
        assert_eq!(args.posting_dicts, Mode::Shadow);
        assert_eq!(args.resolution_log, Some(PathBuf::from("merges.log")));
        for bad in [
            &["--structural-merges", "maybe"][..],
            &["--structural-merge-class", "IOBucket=on"],
            &["--posting-dicts", "perhaps"],
        ] {
            assert!(serve(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_outbox_max_age_is_7_days_by_default_and_takes_whole_seconds() {
        let age = serve(&[]).unwrap().outbox_max_age;
        assert_eq!(age, zoe_core::DEFAULT_MAX_AGE);
        let args = serve(&["--outbox-max-age", "1h"]).unwrap();
        assert_eq!(args.outbox_max_age, Duration::from_secs(3_600));
        assert!(serve(&["--outbox-max-age", "-1"]).is_err());
    }

    #[test]
    fn pack_gc_is_true_by_default_and_takes_a_boolean() {
        assert!(serve(&[]).unwrap().pack_gc);
        assert!(serve(&["--pack-gc"]).unwrap().pack_gc);
        assert!(serve(&["--pack-gc=true"]).unwrap().pack_gc);
        assert!(!serve(&["--pack-gc=false"]).unwrap().pack_gc);
        let error = serve(&["--pack-gc=maybe"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn the_compression_keeps_the_default_of_the_store_and_takes_none_or_zstd() {
        assert_eq!(serve(&[]).unwrap().compression, None);
        for (value, compression) in [
            ("none", Compression::None),
            ("NONE", Compression::None),
            ("zstd", Compression::default()),
            ("zstd:1", Compression::Zstd { level: 1 }),
            ("zstd:19", Compression::Zstd { level: 19 }),
        ] {
            let args = serve(&["--compression", value]).unwrap();
            assert_eq!(args.compression, Some(compression), "{value}");
        }
        for value in ["lz4", "zstd:", "zstd:high", ""] {
            let error = serve(&["--compression", value]).unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::ValueValidation,
                "{value}"
            );
        }
    }

    #[test]
    fn the_catalog_keys_keep_the_defaults_and_take_their_values() {
        let args = serve(&[]).unwrap();
        assert_eq!(args.catalog_memory, None);
        assert_eq!(args.catalog_window_tids, None);
        assert_eq!(args.catalog_window_seconds, None);
        assert_eq!(args.catalog_rebase_rows, None);
        assert_eq!(args.catalog_wait, None);
        let args = serve(&[
            "--catalog-memory",
            "512MB",
            "--catalog-window-tids",
            "500",
            "--catalog-window-seconds",
            "2m",
            "--catalog-rebase-rows",
            "1000",
            "--catalog-wait",
            "3s",
        ])
        .unwrap();
        assert_eq!(args.catalog_memory, Some(512 << 20));
        assert_eq!(args.catalog_window_tids, Some(500));
        assert_eq!(args.catalog_window_seconds, Some(Duration::from_secs(120)));
        assert_eq!(args.catalog_rebase_rows, Some(1000));
        assert_eq!(args.catalog_wait, Some(Duration::from_secs(3)));
        for refused in [
            &["--catalog-memory", "0"][..],
            &["--catalog-window-tids", "0"],
            &["--catalog-rebase-rows", "0"],
            &["--catalog-wait", "1x"],
        ] {
            let error = serve(refused).unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::ValueValidation,
                "{refused:?}"
            );
        }
    }

    #[test]
    fn the_cache_size_keeps_the_default_of_the_store_and_takes_a_byte_size() {
        assert_eq!(serve(&[]).unwrap().cache_size, None);
        let args = serve(&["--cache-size", "16MB"]).unwrap();
        assert_eq!(args.cache_size, Some(16 << 20));
        let error = serve(&["--cache-size", "16 MiB"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        for (value, bytes) in [
            ("0", 0),
            ("4096", 4096),
            ("1kb", 1 << 10),
            ("512MB", 512 << 20),
            ("1Gb", 1 << 30),
            (" 2 GB ", 2 << 30),
        ] {
            assert_eq!(byte_size(value), Ok(bytes), "{value}");
        }
        for value in [
            "",
            "mb",
            "-1",
            "1.5MB",
            "ten",
            "1TB",
            "1 KiB",
            "18446744073709551615kb",
        ] {
            assert!(byte_size(value).is_err(), "{value}");
        }
    }

    #[test]
    fn shared_blob_dir_is_false_by_default_and_takes_a_boolean() {
        assert!(!serve(&[]).unwrap().shared_blob_dir);
        assert!(serve(&["--shared-blob-dir"]).unwrap().shared_blob_dir);
        assert!(serve(&["--shared-blob-dir=true"]).unwrap().shared_blob_dir);
        assert!(!serve(&["--shared-blob-dir=false"]).unwrap().shared_blob_dir);
        let error = serve(&["--shared-blob-dir=maybe"]).unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn tls_needs_a_certificate_and_its_key() {
        let args = serve(&[]).unwrap();
        assert_eq!((args.tls_cert, args.tls_key), (None, None));
        let args = serve(&[
            "--tls-cert",
            "c.pem",
            "--tls-key",
            "k.pem",
            "--tls-client-ca",
            "rw.pem",
            "--tls-read-only-client-ca",
            "ro.pem",
        ])
        .unwrap();
        assert_eq!(args.tls_cert, Some(PathBuf::from("c.pem")));
        assert_eq!(args.tls_key, Some(PathBuf::from("k.pem")));
        assert_eq!(args.tls_client_ca, Some(PathBuf::from("rw.pem")));
        assert_eq!(args.tls_read_only_client_ca, Some(PathBuf::from("ro.pem")));
        for line in [
            &["--tls-cert", "c.pem"][..],
            &["--tls-key", "k.pem"],
            &["--tls-client-ca", "rw.pem"],
            &["--tls-read-only-client-ca", "ro.pem"],
        ] {
            let error = serve(line).unwrap_err();
            assert_eq!(
                error.kind(),
                clap::error::ErrorKind::MissingRequiredArgument,
                "{line:?}"
            );
        }
    }

    #[cfg(feature = "serve")]
    #[test]
    fn blob_dir_is_the_blob_directory_of_the_store_of_path() {
        let args = serve(&["--blob-dir", "elsewhere"]).unwrap();
        let stores = storages(&args, Vec::new()).unwrap();
        assert_eq!(stores[0].blob_dir, Some(PathBuf::from("elsewhere")));
        assert_eq!(
            storages(&serve(&[]).unwrap(), Vec::new()).unwrap()[0].blob_dir,
            None
        );

        let line = ["zoe", "serve", "--storage", "a=a", "--blob-dir", "b"];
        let Command::Serve(args) = Cli::try_parse_from(line).unwrap().command else {
            panic!("not serve");
        };
        let error = storages(&args, Vec::new()).unwrap_err();
        assert!(error.contains("--path"), "{error}");
    }

    #[cfg(feature = "serve")]
    #[test]
    fn quota_is_the_quota_of_the_store_of_path() {
        let args = serve(&["--quota", "10GB"]).unwrap();
        let stores = storages(&args, Vec::new()).unwrap();
        assert_eq!(stores[0].quota, Some(10 << 30));
        assert_eq!(
            storages(&serve(&[]).unwrap(), Vec::new()).unwrap()[0].quota,
            None
        );
        for value in ["0", "1.5MB", "much"] {
            let error = serve(&["--quota", value]).unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::ValueValidation);
        }

        let line = ["zoe", "serve", "--storage", "a=a", "--quota", "1MB"];
        let Command::Serve(args) = Cli::try_parse_from(line).unwrap().command else {
            panic!("not serve");
        };
        assert_eq!(args.storage[0].quota, None);
        let error = storages(&args, Vec::new()).unwrap_err();
        assert!(error.contains("--path"), "{error}");
    }

    #[test]
    fn a_lock_timeout_is_in_whole_seconds_as_the_stanza_key_takes_it() {
        for (value, seconds) in [
            ("0", 0),
            ("1", 1),
            ("10s", 10),
            ("2m", 120),
            ("1H", 3_600),
            ("1d", 86_400),
            (" 7 ", 7),
        ] {
            assert_eq!(
                whole_seconds(value),
                Ok(Duration::from_secs(seconds)),
                "{value}"
            );
        }
        for value in ["", "s", "-1", "1.5", "ten", "1w", "18446744073709551615d"] {
            assert!(whole_seconds(value).is_err(), "{value}");
        }
    }
}
