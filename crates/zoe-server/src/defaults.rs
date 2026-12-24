//! The defaults of `zoe serve` that the server (`serve`) and the command
//! line (`cli`) share. The module compiles without the feature `serve`, so
//! the command line of each build has the same defaults.

/// The most transactions that `getInvalidations` covers.
pub(crate) const INVALIDATION_QUEUE_SIZE: usize = 100_000;

/// The most invalidations that wait for one client.
pub(crate) const CLIENT_QUEUE_SIZE: usize = 1_000;

/// The longest wait of a stop for the calls and the connections, in whole
/// seconds. The stores close after it.
pub(crate) const SHUTDOWN_TIMEOUT: &str = "30";

/// The longest time that a leader waits for its standby, in whole seconds.
/// Then it acknowledges alone.
pub(crate) const REPLICATION_TIMEOUT: &str = "5";

/// The longest time that a connection sends no frame while no call of the
/// connection runs, in whole seconds. A stock client sends a heartbeat
/// every 60 seconds, so it keeps its connection.
pub(crate) const IDLE_TIMEOUT: &str = "300";

/// A store is served for writes.
pub(crate) const READ_ONLY: bool = false;

/// The records that a server writes: zstd at level 1. On a disk that many
/// clients share, the bytes of a large record cost more than its zstd.
pub(crate) const COMPRESSION: zoe_core::Compression = zoe_core::Compression::Zstd { level: 1 };

/// A pack collects garbage.
pub(crate) const PACK_GC: bool = true;

/// The most rows of one step of a pack (ADR 0066, section 8).
pub(crate) const PACK_STEP: u64 = 100;

/// The pause after each step of a pack, in milliseconds.
pub(crate) const PACK_PAUSE: &str = "2";

/// The longest time that a consumer of the outbox can fall behind before
/// the sweep drops it, in whole seconds: 7 days.
pub(crate) const OUTBOX_MAX_AGE: &str = "604800";

/// The most streams of the feed that the admin port serves at once, for
/// all the storages together.
pub(crate) const FEED_CONNECTIONS: std::num::NonZeroUsize =
    std::num::NonZeroUsize::new(32).unwrap();

/// The most bytes of each answer cache of the MCP listener: 64 MiB.
pub(crate) const MCP_ANSWERS_MEMORY: usize = 64 << 20;

/// The most bytes that a walk of the scrub reads in a second: 16 MiB.
pub(crate) const SCRUB_RATE: std::num::NonZeroU64 = std::num::NonZeroU64::new(16 << 20).unwrap();
