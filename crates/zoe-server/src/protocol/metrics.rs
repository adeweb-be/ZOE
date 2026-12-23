//! The metrics of `zoe serve` in the Prometheus text format, for
//! `GET /metrics` on the admin port.
//!
//! Each metric has the label `storage`, the storage name, but
//! `zoe_mcp_sessions`: its sessions belong to no storage. A duration is a
//! histogram in seconds, and a counter ends in `_total`. The counters and
//! the histograms of a storage are atomics that all its connections
//! share. The core reports the size of each sync batch, each lock wait,
//! the lock hand-offs, each slice of the fold and each wait for the fold
//! through its `Observer` trait. The gauges are read at each scrape.
//!
//! - `zoe_loads_total`, `zoe_load_latency_seconds`: the `loadBefore` calls.
//! - `zoe_commits_total`: the commits that `tpc_finish` made.
//! - `zoe_vote_latency_seconds`, `zoe_finish_latency_seconds`: the `vote`
//!   calls, and the `tpc_finish` calls that ended a transaction.
//! - `zoe_fsync_batch_size`: the commits that one sync made durable.
//! - `zoe_fold_seconds`, `zoe_fold_commits_total`: the slices of the fold,
//!   which write the commits of the write-ahead log into the tables (ADR
//!   0056), and the commits that they wrote.
//! - `zoe_backlog_wait_seconds`: the time of each wait of a commit batch
//!   for the fold.
//! - `zoe_backlog_bytes`: the bytes of the backlog, the commits that the
//!   log holds and the tables do not, from `Store::backlog_bytes`.
//! - `zoe_store_bytes`, `zoe_quota_bytes`: the bytes that the store holds,
//!   as its quota counts them (`Store::stored_bytes`), and its quota, 0
//!   without a quota (N16).
//! - `zoe_lock_wait_seconds`: the time of each vote to take its locks.
//! - `zoe_lock_handoffs_total`: the locks that a finish handed to the vote
//!   at the head of their queues (ADR 0044).
//! - `zoe_intent_locks_total`, `zoe_intent_lock_wait_seconds`: the early
//!   write-intent locks that the sessions took, and the time of each
//!   `lock_intent` to take them (ADR 0045).
//! - `zoe_conflicts_resolved_total{path}`: the oids in conflict that tier 1
//!   or tier 2 merged in a vote that passed (`native`), and the oids that a
//!   second vote passed after the client resolved them (`python`).
//! - `zoe_structural_merges_total{tier, mode, outcome}`: the results of
//!   tier 1 and of tier 2 in the votes, merged, refused or undecided, in
//!   mode `on` or `shadow`.
//! - `zoe_shadow_verifications_total{tier, same}`: the merges of shadow
//!   mode that the second vote compared with the record of the client,
//!   by tier and by whether the two records are the same.
//! - `zoe_conflicts_raised_total`: the transactions that raised a
//!   conflict: a vote that failed with a conflict, or a transaction that
//!   ended between the two votes, so that the client raised
//!   `ConflictError`.
//! - `zoe_derivations_total{kind, op}`: the puts of the derivations of
//!   each kind, and the gets that found a value (`hit`) or none (`miss`)
//!   (ADR 0064).
//! - `zoe_outbox_messages_total`: the messages of the outbox that the
//!   commits of the store wrote, from `Store::messages_committed` (ADR
//!   0064).
//! - `zoe_outbox_behind{topic, consumer}`: the messages after the position
//!   of each live consumer of the outbox, and the transactions for a
//!   consumer of the feed (`topic=""`), up to 10,000, that the last sweep
//!   step read (ADR 0064).
//! - `zoe_writes_on_get_total{class}`: the records that the transactions
//!   of GET and HEAD requests committed, by class (F32). `zoe.plone`
//!   marks such a transaction with the key `zoe.request_method` of its
//!   extension.
//! - `zoe_clients_connected`: the connections that registered.
//! - `zoe_invalidation_queue_depth`: the messages that wait in the deepest
//!   hub queue among the connections of the storage.
//! - `zoe_replication_role{role}`: 1 for the role of the server in its
//!   pair, `leader` or `solo`, a leader that acknowledges alone, and 0 for
//!   the other one (ADR 0075). A server without a peer gives no sample.
//! - `zoe_replication_in_sync`: 1 while the standby holds each commit that
//!   the leader published and the store has no row `solo`.
//! - `zoe_replication_confirm_seconds`: the time from the write of a commit
//!   to the standby to its confirmation.
//! - `zoe_maintenance`: 1 while the storage drains or is drained, 0 while
//!   it serves (F27).
//! - `zoe_long_locks_total`, `zoe_slow_transactions_total`: the locks held
//!   longer than `lock-warn`, and the transactions open longer than
//!   `transaction-warn`, which the core logged (N16).
//! - `zoe_scrub_frames_total`, `zoe_scrub_faults`,
//!   `zoe_scrub_last_end_seconds`: the frames that the walks of the scrub
//!   read, the faults of the last whole walk, and the time of its end
//!   (N13).
//! - `zoe_pack_window_bytes`: the bytes of the rows of the retention
//!   windows of the store, as the last walk of the sweep read them (ADR
//!   0066).
//! - `zoe_pack_steps_total`: the steps of the packs of the clients (ADR
//!   0066, section 8). Each step is one backend write under the commit
//!   sequencer, the steps of the close of the due windows at the start of
//!   a pack included.
//! - `zoe_mcp_sessions`: the sessions of the MCP listener (`--mcp-listen`)
//!   that run. It has no label: the sessions belong to the listener, not
//!   to a storage. The listener counts them in the metrics of its first
//!   storage, and the gauge gives the sum of all the storages.
//! - `zoe_mcp_calls_total{tool}`: the calls of each tool of the MCP
//!   listener on the storage, the content tools included.
//! - `zoe_mcp_denied_total{reason}`: the refusals of the MCP listener on
//!   the storage (ADR 0074, section 13): `ops_tool`, an ops tool, a prompt
//!   or the tail in a session with a principal; `filter`, a filter outside
//!   the list; `not_visible`, a path whose row the principal does not see;
//!   `citation`, a citation of `answer_store` that does not hold.
//! - `zoe_mcp_answers_total{outcome}`: the calls of the tools of the answer
//!   cache of the storage, by outcome: `hit`, `miss`, `stale`,
//!   `unavailable`, `stored`, `kept` and `refused`.
//! - `zoe_mcp_answers_dropped_total`: the entries of the answer cache that
//!   the follower or the bound dropped.
//! - `zoe_mcp_answers_entries` and `zoe_mcp_answers_bytes`: the entries of
//!   the answer cache and their bytes.
//! - `zoe_vector_search_latency_seconds{backend, way}`: the time of the
//!   vector side of each query, by backend and by the way that it took
//!   (ADR 0073, section 10).
//! - `zoe_vector_search_failures_total{reason}`: the vector searches that
//!   failed, by reason.
//! - `zoe_vector_index_bytes{catalog}`, `zoe_vector_index_tid_lag{catalog}`:
//!   the memory of the vector indexes of each catalog, their builds
//!   included, and the published commits after the tid of its index that
//!   lags most.
//! - `zoe_vectors_lag_tids{catalog, model}`, `zoe_vectors_lag_seconds{catalog,
//!   model}`: the published transactions after the position of the
//!   consumer of the follower of the vectors, up to 10,000, and the age of
//!   the oldest of them (ADR 0071, section 11).
//! - `zoe_vectors_puts_total{model, outcome}`: the texts that the follower
//!   handled: `put`, `miss` or `refused`.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use zoe_core::{Store, Tid};
use zoe_vectors::builtin::Way;
use zoe_vectors::index::Observation;

use super::invalidation::Invalidations;
use super::session::maintenance::Maintenance;
use super::status::Stats;

/// The content type of the Prometheus text format.
pub(crate) const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The upper bounds of the buckets of a duration, in seconds.
const SECONDS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
    5.0, 10.0,
];

/// The ways of the backends, the label `way` of the latency of a vector
/// search.
const WAYS: [Way; 6] = [
    Way::Exact,
    Way::Filter,
    Way::Graph,
    Way::Rids,
    Way::Tokens,
    Way::Parts,
];

/// The reasons of a vector search that failed (ADR 0073, section 10).
const VECTOR_FAILURES: [&str; 6] = [
    "unavailable",
    "lag",
    "packed",
    "cleared",
    "no_vector",
    "unsupported",
];

/// The upper bounds of the buckets of a sync batch, in commits.
const COMMITS: &[f64] = &[1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0];

/// A histogram with fixed buckets. Each observation adds 1 to one bucket
/// and its value to the sum.
pub(crate) struct Histogram {
    /// The upper bound of each bucket but the last, whose bound is
    /// infinite.
    bounds: &'static [f64],
    /// The observations of each bucket, not cumulative. One more than
    /// `bounds`.
    counts: Box<[AtomicU64]>,
    /// The bits of the `f64` sum of the observations.
    sum: AtomicU64,
}

impl Histogram {
    fn new(bounds: &'static [f64]) -> Self {
        Self {
            bounds,
            counts: (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            sum: AtomicU64::new(0),
        }
    }

    /// Add one observation of `value`.
    pub(crate) fn observe(&self, value: f64) {
        let bucket = self
            .bounds
            .iter()
            .position(|&bound| value <= bound)
            .unwrap_or(self.bounds.len());
        self.counts[bucket].fetch_add(1, Ordering::Relaxed);
        let _ = self
            .sum
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |bits| {
                Some((f64::from_bits(bits) + value).to_bits())
            });
    }

    /// Return the number of observations and their sum.
    #[cfg(any(test, feature = "sim"))]
    pub(crate) fn totals(&self) -> (u64, f64) {
        let count = self
            .counts
            .iter()
            .map(|bucket| bucket.load(Ordering::Relaxed))
            .sum();
        (count, f64::from_bits(self.sum.load(Ordering::Relaxed)))
    }

    /// Add one observation of `duration`, in seconds.
    pub(crate) fn observe_duration(&self, duration: Duration) {
        self.observe(duration.as_secs_f64());
    }

    /// Write the samples of the histogram `name` for `labels`: one
    /// cumulative bucket for each bound and for `+Inf`, the sum and the
    /// count.
    fn write(&self, out: &mut String, name: &str, labels: &str) {
        let mut count = 0;
        for (n, bucket) in self.counts.iter().enumerate() {
            count += bucket.load(Ordering::Relaxed);
            let le = self
                .bounds
                .get(n)
                .map_or_else(|| "+Inf".to_owned(), f64::to_string);
            let _ = writeln!(out, "{name}_bucket{{{labels},le=\"{le}\"}} {count}");
        }
        let sum = f64::from_bits(self.sum.load(Ordering::Relaxed));
        let _ = writeln!(out, "{name}_sum{{{labels}}} {sum}");
        let _ = writeln!(out, "{name}_count{{{labels}}} {count}");
    }
}

/// The metrics of one storage that the status of ZEO does not keep. All
/// the connections of the storage share them, and its store reports to
/// them.
pub(crate) struct Metrics {
    pub(crate) load_latency: Histogram,
    pub(crate) vote_latency: Histogram,
    pub(crate) finish_latency: Histogram,
    pub(crate) fsync_batch_size: Histogram,
    pub(crate) lock_wait: Histogram,
    /// The commits that `tpc_finish` made.
    pub(crate) commits: AtomicU64,
    /// The locks that a finish handed off.
    pub(crate) lock_handoffs: AtomicU64,
    /// The early write-intent locks that the sessions took.
    pub(crate) intent_locks: AtomicU64,
    /// The time of each `lock_intent` to take its locks.
    pub(crate) intent_lock_wait: Histogram,
    /// The time of each slice of the fold.
    pub(crate) fold_seconds: Histogram,
    /// The commits that the slices of the fold wrote into the tables.
    pub(crate) fold_commits: AtomicU64,
    /// The time of each wait of a commit batch for the fold.
    pub(crate) backlog_wait: Histogram,
    /// The conflicts that reached the client as `ConflictError`.
    pub(crate) conflicts_raised: AtomicU64,
    /// The records that the transactions of GET and HEAD requests
    /// committed, by class.
    writes_on_get: Mutex<BTreeMap<String, u64>>,
    /// The puts, the hits and the misses of the derivations, by kind and
    /// by op.
    derivations: Mutex<BTreeMap<(String, &'static str), u64>>,
    /// The messages after the position of each live consumer of the
    /// outbox, by topic and by consumer, as the last sweep step read them.
    outbox_behind: Mutex<Vec<(String, String, u64)>>,
    /// The pack watermark at the last walk of the retention windows, and
    /// the bytes of their rows that it read.
    pack_window: Mutex<(Option<Tid>, u64)>,
    /// The oids in conflict that tier 1 or tier 2 merged in a vote that
    /// passed.
    pub(crate) conflicts_native: AtomicU64,
    /// The results of tiers 1 and 2, by tier, mode (`on`, `shadow`) and
    /// outcome (`merged`, `refused`, `undecided`).
    pub(crate) structural_merges: [[[AtomicU64; 3]; 2]; 2],
    /// The checks of the merges of shadow mode, by tier (1, 2) and by
    /// whether the records are the same (`true`, `false`).
    pub(crate) shadow_verifications: [[AtomicU64; 2]; 2],
    /// The open streams of the feed of the storage.
    pub(crate) feed_clients: AtomicU64,
    /// The messages that the streams of the feed of the storage wrote.
    pub(crate) feed_messages: AtomicU64,
    /// The open streams of the replication port of the storage.
    pub(crate) replication_streams: AtomicU64,
    /// The place of the server in its pair: 0 without a peer, 1 for a
    /// leader, 2 for a leader that acknowledges alone.
    replication_role: AtomicU64,
    /// 1 while the standby is in sync.
    replication_in_sync: AtomicU64,
    /// The time from the write of a commit to the standby to its
    /// confirmation.
    pub(crate) replication_confirm: Histogram,
    /// The locks held longer than `lock-warn`.
    pub(crate) long_locks: AtomicU64,
    /// The transactions open longer than `transaction-warn`.
    pub(crate) slow_transactions: AtomicU64,
    /// The frames that the walks of the scrub read.
    pub(crate) scrub_frames: AtomicU64,
    /// The faults of the last whole walk of the scrub.
    pub(crate) scrub_faults: AtomicU64,
    /// The end of the last whole walk of the scrub, in seconds since the
    /// Unix epoch. 0 before the end of the first walk.
    pub(crate) scrub_last_end: AtomicU64,
    /// The steps of the packs of the clients.
    pub(crate) pack_steps: AtomicU64,
    /// The sessions of the MCP listener that run, when the listener counts
    /// them here.
    pub(crate) mcp_sessions: AtomicU64,
    /// The calls of the tools of the MCP listener on the storage, by tool.
    mcp_calls: Mutex<BTreeMap<String, u64>>,
    /// The refusals of the MCP listener on the storage, by reason.
    mcp_denied: Mutex<BTreeMap<String, u64>>,
    /// The calls of the tools of the answer cache, by outcome.
    mcp_answers: Mutex<BTreeMap<String, u64>>,
    /// The entries of the answer cache that the follower or the bound
    /// dropped.
    pub(crate) mcp_answers_dropped: AtomicU64,
    /// The entries of the answer cache.
    pub(crate) mcp_answers_entries: AtomicU64,
    /// The bytes of the entries of the answer cache.
    pub(crate) mcp_answers_bytes: AtomicU64,
    /// The time of the vector side of each query, by way.
    vector_latency: [Histogram; 6],
    /// The vector indexes of the store are in Qdrant.
    vector_qdrant: AtomicBool,
    /// The vector searches that failed, by reason.
    vector_failures: [AtomicU64; 6],
}

/// The most samples of a metric with a label that a client names.
const MAX_LABELS: usize = 1000;

/// The longest label that a client names, in bytes.
const MAX_LABEL_LEN: usize = 255;

/// The label that counts the names over these bounds.
const OTHER: &str = "other";

/// Return the label of `name`, a text of a client, for a metric with
/// `labels` samples: the name, or `OTHER` for a new name over a bound. So a
/// client that sends new names does not grow the memory or the reply of
/// `/metrics` without a bound.
fn label_of(name: &str, known: bool, labels: usize) -> &str {
    if known || (labels < MAX_LABELS && name.len() <= MAX_LABEL_LEN) {
        name
    } else {
        OTHER
    }
}

impl Metrics {
    /// Give the ways of the backend `qdrant` to the latency of the vector
    /// searches of the store, in the place of the ways of `builtin`.
    pub(crate) fn vectors_in_qdrant(&self) {
        self.vector_qdrant.store(true, Ordering::Relaxed);
    }

    /// Count one vector search of the store: its way and its time, or the
    /// reason of its failure.
    pub(crate) fn observe_vector(&self, observation: Observation) {
        match observation {
            Observation::Answered(way, seconds) => {
                if let Some(at) = WAYS.iter().position(|w| *w == way) {
                    self.vector_latency[at].observe(seconds);
                }
            }
            Observation::Failed(reason) => {
                if let Some(at) = VECTOR_FAILURES.iter().position(|r| *r == reason) {
                    self.vector_failures[at].fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Add `classes`, the records of a commit of a GET or a HEAD request by
    /// class, to the counts of the report. The names come from a client
    /// (`label_of`).
    pub(crate) fn add_writes_on_get(&self, classes: BTreeMap<String, u64>) {
        let mut counts = self
            .writes_on_get
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (class, n) in classes {
            let label = label_of(&class, counts.contains_key(&class), counts.len());
            *counts.entry(label.to_owned()).or_default() += n;
        }
    }

    /// Count a call of the tool `tool` of the MCP listener.
    pub(crate) fn add_mcp_call(&self, tool: &str) {
        let mut counts = self
            .mcp_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match counts.get_mut(tool) {
            Some(count) => *count += 1,
            None => {
                counts.insert(tool.to_owned(), 1);
            }
        }
    }

    /// Return the calls of each tool of the MCP listener.
    fn mcp_calls(&self) -> BTreeMap<String, u64> {
        self.mcp_calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Count a refusal of the reason `reason` of the MCP listener.
    pub(crate) fn add_mcp_denied(&self, reason: &str) {
        let mut counts = self
            .mcp_denied
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match counts.get_mut(reason) {
            Some(count) => *count += 1,
            None => {
                counts.insert(reason.to_owned(), 1);
            }
        }
    }

    /// Return the refusals of each reason of the MCP listener.
    fn mcp_denied(&self) -> BTreeMap<String, u64> {
        self.mcp_denied
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Count a call of a tool of the answer cache with the outcome
    /// `outcome`.
    pub(crate) fn add_mcp_answer(&self, outcome: &str) {
        let mut counts = self
            .mcp_answers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match counts.get_mut(outcome) {
            Some(count) => *count += 1,
            None => {
                counts.insert(outcome.to_owned(), 1);
            }
        }
    }

    /// Return the calls of the tools of the answer cache by outcome.
    fn mcp_answers(&self) -> BTreeMap<String, u64> {
        self.mcp_answers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Return the counts of the report.
    fn writes_on_get(&self) -> BTreeMap<String, u64> {
        self.writes_on_get
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Count one call of the derivations of `kind`: `op` is `put`, `hit`
    /// or `miss`. The kind comes from a client (`label_of`).
    pub(crate) fn count_derivation(&self, kind: &str, op: &'static str) {
        let mut counts = self
            .derivations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let known = counts.contains_key(&(kind.to_owned(), op));
        let label = label_of(kind, known, counts.len());
        *counts.entry((label.to_owned(), op)).or_default() += 1;
    }

    /// Return the counts of the derivations.
    fn derivations(&self) -> BTreeMap<(String, &'static str), u64> {
        self.derivations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Keep `behind`, the messages after the position of each live
    /// consumer of the outbox, by topic and by consumer, in place of the
    /// counts that a sweep step kept before.
    pub(crate) fn set_outbox_behind(&self, behind: Vec<(String, String, u64)>) {
        *self
            .outbox_behind
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = behind;
    }

    /// Return the messages after the position of each live consumer.
    fn outbox_behind(&self) -> Vec<(String, String, u64)> {
        self.outbox_behind
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Return the pack watermark at the last walk of the retention
    /// windows, or `None` before the first walk.
    pub(crate) fn pack_window_seen(&self) -> Option<Tid> {
        self.pack_window
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }

    /// Keep `bytes`, the bytes of the rows of the retention windows that a
    /// walk read at the pack watermark `watermark`.
    pub(crate) fn set_pack_window_bytes(&self, watermark: Tid, bytes: u64) {
        *self
            .pack_window
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = (Some(watermark), bytes);
    }

    /// Return the bytes of the rows of the retention windows that the last
    /// walk read, or 0 before the first walk.
    pub(crate) fn pack_window_bytes(&self) -> u64 {
        self.pack_window
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .1
    }

    /// Count the results of tiers 1 and 2 of one vote.
    pub(crate) fn count_resolutions(&self, resolutions: &[zoe_core::Resolution]) {
        use zoe_core::{Mode, Resolved};
        for resolution in resolutions {
            let tier = usize::from(resolution.tier == 2);
            let mode = match resolution.mode {
                Mode::On => 0,
                Mode::Shadow => 1,
                Mode::Off => continue,
            };
            let outcome = match resolution.outcome {
                Resolved::Merged => 0,
                Resolved::Refused(_) => 1,
                Resolved::Undecided(_) => 2,
            };
            self.structural_merges[tier][mode][outcome].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Count the checks of the merges of shadow mode of one vote.
    pub(crate) fn count_verifications(&self, verifications: &[zoe_core::merge::Verification]) {
        for verification in verifications {
            let tier = usize::from(verification.tier == 2);
            let same = usize::from(!verification.same);
            self.shadow_verifications[tier][same].fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            load_latency: Histogram::new(SECONDS),
            vote_latency: Histogram::new(SECONDS),
            finish_latency: Histogram::new(SECONDS),
            fsync_batch_size: Histogram::new(COMMITS),
            lock_wait: Histogram::new(SECONDS),
            commits: AtomicU64::new(0),
            lock_handoffs: AtomicU64::new(0),
            intent_locks: AtomicU64::new(0),
            intent_lock_wait: Histogram::new(SECONDS),
            fold_seconds: Histogram::new(SECONDS),
            fold_commits: AtomicU64::new(0),
            backlog_wait: Histogram::new(SECONDS),
            conflicts_raised: AtomicU64::new(0),
            writes_on_get: Mutex::new(BTreeMap::new()),
            derivations: Mutex::new(BTreeMap::new()),
            outbox_behind: Mutex::new(Vec::new()),
            pack_window: Mutex::new((None, 0)),
            conflicts_native: AtomicU64::new(0),
            structural_merges: Default::default(),
            shadow_verifications: Default::default(),
            feed_clients: AtomicU64::new(0),
            feed_messages: AtomicU64::new(0),
            replication_streams: AtomicU64::new(0),
            replication_role: AtomicU64::new(0),
            replication_in_sync: AtomicU64::new(0),
            replication_confirm: Histogram::new(SECONDS),
            long_locks: AtomicU64::new(0),
            slow_transactions: AtomicU64::new(0),
            scrub_frames: AtomicU64::new(0),
            scrub_faults: AtomicU64::new(0),
            scrub_last_end: AtomicU64::new(0),
            pack_steps: AtomicU64::new(0),
            mcp_sessions: AtomicU64::new(0),
            mcp_calls: Mutex::new(BTreeMap::new()),
            mcp_denied: Mutex::new(BTreeMap::new()),
            mcp_answers: Mutex::new(BTreeMap::new()),
            mcp_answers_dropped: AtomicU64::new(0),
            mcp_answers_entries: AtomicU64::new(0),
            mcp_answers_bytes: AtomicU64::new(0),
            vector_latency: WAYS.map(|_| Histogram::new(SECONDS)),
            vector_qdrant: AtomicBool::new(false),
            vector_failures: Default::default(),
        }
    }
}

impl Metrics {
    /// Set the place of a leader in its pair: `solo` when it acknowledges
    /// alone, and `in_sync` when its standby is in sync.
    pub(crate) fn leads(&self, solo: bool, in_sync: bool) {
        let role = if solo { 2 } else { 1 };
        self.replication_role.store(role, Ordering::Relaxed);
        self.replication_in_sync
            .store(u64::from(in_sync), Ordering::Relaxed);
    }
}

impl zoe_core::Observer for Metrics {
    fn batch_synced(&self, commits: usize) {
        self.fsync_batch_size.observe(commits as f64);
    }

    fn locks_acquired(&self, wait: Duration) {
        self.lock_wait.observe_duration(wait);
    }

    fn locks_handed_off(&self, locks: usize) {
        self.lock_handoffs
            .fetch_add(locks as u64, Ordering::Relaxed);
        #[cfg(feature = "sim")]
        crate::sim::handed_off(locks);
    }

    fn intent_locks_acquired(&self, locks: usize, wait: Duration) {
        self.intent_locks.fetch_add(locks as u64, Ordering::Relaxed);
        self.intent_lock_wait.observe_duration(wait);
    }

    fn slice_folded(&self, commits: usize, _bytes: u64, duration: Duration) {
        self.fold_commits
            .fetch_add(commits as u64, Ordering::Relaxed);
        self.fold_seconds.observe_duration(duration);
    }

    fn backlog_waited(&self, wait: Duration) {
        self.backlog_wait.observe_duration(wait);
    }

    fn long_locks(&self, locks: u64) {
        self.long_locks.fetch_add(locks, Ordering::Relaxed);
    }

    fn slow_transaction(&self) {
        self.slow_transactions.fetch_add(1, Ordering::Relaxed);
    }
}

/// What the admin port reads for the metrics of one storage. It holds no
/// store, so it never keeps a store open.
#[derive(Clone)]
pub(crate) struct Exported {
    pub(crate) name: String,
    pub(crate) stats: Arc<Stats>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) hub: Arc<Invalidations>,
    /// The store, for the gauges of its backlog, its bytes and its quota. A
    /// weak reference does not keep the store open.
    pub(crate) store: Weak<Store>,
    /// The counters of the catalog mirrors of the store, also before the
    /// mirrors start.
    pub(crate) catalog: Arc<zoe_catalog::counts::Counters>,
    /// The maintenance mode of the storage. It holds no store.
    pub(crate) maintenance: Arc<Maintenance>,
    /// The embedding provider of the store, when its keys give one (ADR
    /// 0072).
    pub(crate) embedder: Option<Arc<zoe_vectors::Embedder>>,
}

impl Exported {
    /// Return the bytes of the backlog of the store, or 0 when the store
    /// is closed.
    fn backlog_bytes(&self) -> u64 {
        self.store
            .upgrade()
            .map_or(0, |store| store.backlog_bytes())
    }

    /// Return the bytes that the store holds, as its quota counts them, or
    /// 0 when the store is closed. The first call on a store without a
    /// quota starts the walk of its tables.
    fn store_bytes(&self) -> u64 {
        self.store.upgrade().map_or(0, |store| store.stored_bytes())
    }

    /// Return the messages of the outbox that the commits of the store
    /// wrote, or 0 when the store is closed.
    fn outbox_messages(&self) -> u64 {
        self.store
            .upgrade()
            .map_or(0, |store| store.messages_committed())
    }

    /// Return the quota of the store, or 0 when it has none or is closed.
    fn quota_bytes(&self) -> u64 {
        self.store
            .upgrade()
            .and_then(|store| store.quota())
            .unwrap_or(0)
    }
}

/// Write the help line and the type line of the metric `name`.
fn head(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

/// Return the value of `counter`.
fn get(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

/// Write the metrics of the pair of the server (ADR 0075). A server without
/// a peer gives no sample.
fn replication(out: &mut String, storages: &[(&Exported, String)]) {
    let pairs: Vec<_> = (storages.iter())
        .map(|(storage, labels)| (&storage.metrics, labels))
        .filter(|(metrics, _)| get(&metrics.replication_role) != 0)
        .collect();
    let name = "zoe_replication_role";
    let help = "1 for the role of the server in its pair: leader, or solo for a leader that acknowledges alone.";
    head(out, name, "gauge", help);
    for (metrics, labels) in &pairs {
        for (number, role) in [(1, "leader"), (2, "solo")] {
            let set = u64::from(get(&metrics.replication_role) == number);
            let _ = writeln!(out, "{name}{{{labels},role=\"{role}\"}} {set}");
        }
    }
    let name = "zoe_replication_in_sync";
    let help = "1 while the standby holds each commit that the leader published, 0 while it does not or the leader acknowledges alone.";
    head(out, name, "gauge", help);
    for (metrics, labels) in &pairs {
        let set = get(&metrics.replication_in_sync);
        let _ = writeln!(out, "{name}{{{labels}}} {set}");
    }
}

/// Write the metrics of the embedding providers of `storages` (ADR 0072,
/// section 9). A storage without a provider gives no sample.
fn embedding(out: &mut String, storages: &[(&Exported, String)]) {
    use zoe_vectors::{Provider, Role};

    let providers: Vec<_> = storages
        .iter()
        .filter_map(|(storage, labels)| {
            let embedder = storage.embedder.as_deref()?;
            let labels = format!(
                "{labels},provider=\"{}\",model=\"{}\"",
                embedder.kind().name(),
                escape(embedder.model())
            );
            Some((embedder, labels))
        })
        .collect();
    let name = "zoe_embed_latency_seconds";
    head(
        out,
        name,
        "histogram",
        "The time of each call of the embedding provider of the storage, by role, in seconds.",
    );
    for (embedder, labels) in &providers {
        for role in Role::ALL {
            let latency = embedder.counters().latency(role);
            let labels = format!("{labels},role=\"{}\"", role.name());
            for (bound, count) in &latency.buckets {
                let _ = writeln!(out, "{name}_bucket{{{labels},le=\"{bound}\"}} {count}");
            }
            let count = latency.count;
            let _ = writeln!(out, "{name}_bucket{{{labels},le=\"+Inf\"}} {count}");
            let _ = writeln!(out, "{name}_sum{{{labels}}} {}", latency.sum);
            let _ = writeln!(out, "{name}_count{{{labels}}} {count}");
        }
    }
    let name = "zoe_vectors_remote_bytes_total";
    head(
        out,
        name,
        "counter",
        "The bytes of the bodies of the requests that the embedding provider of the storage sent to its endpoint, retries and probes included; remote is true for a host off the loopback.",
    );
    for (embedder, labels) in &providers {
        let _ = writeln!(
            out,
            "{name}{{{labels},remote=\"{}\"}} {}",
            embedder.is_remote(),
            embedder.counters().sent_bytes()
        );
    }
}

/// Write the metrics of the followers of the vectors of `storages` (ADR
/// 0071, section 11). A storage with no follower gives no sample.
fn followers(out: &mut String, storages: &[(&Exported, String)]) {
    let followers: Vec<_> = storages
        .iter()
        .filter_map(|(storage, labels)| {
            let mirrors = storage.hub.follower()?;
            let counts = mirrors.follower()?.counts();
            Some((counts, labels))
        })
        .collect();
    let lanes = || {
        followers.iter().flat_map(|(counts, labels)| {
            counts.catalogs.iter().flat_map(move |c| {
                c.models.iter().map(move |m| {
                    let labels = format!(
                        "{labels},catalog=\"{:016x}\",model=\"{}\"",
                        c.catalog,
                        escape(&m.model)
                    );
                    (labels, m)
                })
            })
        })
    };
    let name = "zoe_vectors_lag_tids";
    head(
        out,
        name,
        "gauge",
        "The published transactions after the position of the follower of the vectors of the catalog and the model, up to 10000; 10000 during a pass.",
    );
    for (labels, m) in lanes() {
        let _ = writeln!(out, "{name}{{{labels}}} {}", m.lag_tids);
    }
    let name = "zoe_vectors_lag_seconds";
    head(
        out,
        name,
        "gauge",
        "The age of the oldest published transaction after the position of the follower of the vectors of the catalog and the model, in seconds; 0 when it follows each one.",
    );
    for (labels, m) in lanes() {
        let _ = writeln!(out, "{name}{{{labels}}} {}", m.lag_seconds);
    }
    let name = "zoe_vectors_puts_total";
    head(
        out,
        name,
        "counter",
        "The texts that the follower of the vectors put, by model and outcome: put, miss (a pack removed the delta) or refused.",
    );
    for (counts, labels) in &followers {
        for (model, puts) in &counts.puts {
            let model = escape(model);
            for (outcome, n) in [
                ("put", puts.put),
                ("miss", puts.miss),
                ("refused", puts.refused),
            ] {
                let _ = writeln!(
                    out,
                    "{name}{{{labels},model=\"{model}\",outcome=\"{outcome}\"}} {n}"
                );
            }
        }
    }
}

/// Return the metrics of `storages` in the Prometheus text format.
pub(crate) fn render(storages: &[Exported]) -> String {
    let mut out = String::new();
    let storages: Vec<(&Exported, String)> = storages
        .iter()
        .map(|storage| (storage, format!("storage=\"{}\"", escape(&storage.name))))
        .collect();
    let scalar = |out: &mut String, name, kind, help, value: &dyn Fn(&Exported) -> u64| {
        head(out, name, kind, help);
        for (storage, labels) in &storages {
            let _ = writeln!(out, "{name}{{{labels}}} {}", value(storage));
        }
    };
    let histogram = |out: &mut String, name, help, of: &dyn Fn(&Metrics) -> &Histogram| {
        head(out, name, "histogram", help);
        for (storage, labels) in &storages {
            of(&storage.metrics).write(out, name, labels);
        }
    };
    scalar(
        &mut out,
        "zoe_loads_total",
        "counter",
        "The number of loadBefore calls.",
        &|s| get(&s.stats.loads),
    );
    histogram(
        &mut out,
        "zoe_load_latency_seconds",
        "The time of each loadBefore call, in seconds.",
        &|m| &m.load_latency,
    );
    scalar(
        &mut out,
        "zoe_commits_total",
        "counter",
        "The number of commits that tpc_finish made.",
        &|s| get(&s.metrics.commits),
    );
    histogram(
        &mut out,
        "zoe_vote_latency_seconds",
        "The time of each vote call, its lock wait included, in seconds.",
        &|m| &m.vote_latency,
    );
    histogram(
        &mut out,
        "zoe_finish_latency_seconds",
        "The time of each tpc_finish call that ended a transaction, until the commit is durable and published, in seconds.",
        &|m| &m.finish_latency,
    );
    histogram(
        &mut out,
        "zoe_fsync_batch_size",
        "The number of commits that one sync made durable, in commits.",
        &|m| &m.fsync_batch_size,
    );
    histogram(
        &mut out,
        "zoe_fold_seconds",
        "The time of each slice of the fold, one durable write of commits of the write-ahead log into the tables, in seconds.",
        &|m| &m.fold_seconds,
    );
    scalar(
        &mut out,
        "zoe_fold_commits_total",
        "counter",
        "The number of commits that the fold wrote from the write-ahead log into the tables.",
        &|s| get(&s.metrics.fold_commits),
    );
    histogram(
        &mut out,
        "zoe_backlog_wait_seconds",
        "The time of each wait of a commit batch for the fold: for room in the backlog, or for an empty backlog, in seconds.",
        &|m| &m.backlog_wait,
    );
    histogram(
        &mut out,
        "zoe_lock_wait_seconds",
        "The time of each vote to take its locks, a wait past the lock timeout included, in seconds.",
        &|m| &m.lock_wait,
    );
    scalar(
        &mut out,
        "zoe_lock_handoffs_total",
        "counter",
        "The number of locks that a finish handed to the vote at the head of their queues.",
        &|s| get(&s.metrics.lock_handoffs),
    );
    scalar(
        &mut out,
        "zoe_intent_locks_total",
        "counter",
        "The number of early write-intent locks that the sessions took.",
        &|s| get(&s.metrics.intent_locks),
    );
    histogram(
        &mut out,
        "zoe_intent_lock_wait_seconds",
        "The time of each lock_intent call to take its locks, a wait past the lock timeout included, in seconds.",
        &|m| &m.intent_lock_wait,
    );
    histogram(
        &mut out,
        "zoe_replication_confirm_seconds",
        "The time from the write of a commit to the standby to its confirmation, in seconds.",
        &|m| &m.replication_confirm,
    );
    let name = "zoe_conflicts_resolved_total";
    head(
        &mut out,
        name,
        "counter",
        "The number of conflicting oids that a second vote passed after their resolution: native on the server, python in the client.",
    );
    for (storage, labels) in &storages {
        let python = get(&storage.stats.conflicts_resolved);
        let native = get(&storage.metrics.conflicts_native);
        let _ = writeln!(out, "{name}{{{labels},path=\"native\"}} {native}");
        let _ = writeln!(out, "{name}{{{labels},path=\"python\"}} {python}");
    }
    let name = "zoe_structural_merges_total";
    head(
        &mut out,
        name,
        "counter",
        "The number of results of the merges of tier 1 and tier 2 in the votes, by tier, mode and outcome.",
    );
    for (storage, labels) in &storages {
        for (t, tier) in ["1", "2"].into_iter().enumerate() {
            for (m, mode) in ["on", "shadow"].into_iter().enumerate() {
                for (o, outcome) in ["merged", "refused", "undecided"].into_iter().enumerate() {
                    let count = get(&storage.metrics.structural_merges[t][m][o]);
                    let _ = writeln!(
                        out,
                        "{name}{{{labels},tier=\"{tier}\",mode=\"{mode}\",outcome=\"{outcome}\"}} {count}"
                    );
                }
            }
        }
    }
    let name = "zoe_shadow_verifications_total";
    head(
        &mut out,
        name,
        "counter",
        "The number of merges of shadow mode that a second vote compared with the record of the client, by tier and by whether the records are the same.",
    );
    for (storage, labels) in &storages {
        for (t, tier) in ["1", "2"].into_iter().enumerate() {
            for (s, same) in ["true", "false"].into_iter().enumerate() {
                let count = get(&storage.metrics.shadow_verifications[t][s]);
                let _ = writeln!(
                    out,
                    "{name}{{{labels},tier=\"{tier}\",same=\"{same}\"}} {count}"
                );
            }
        }
    }
    scalar(
        &mut out,
        "zoe_conflicts_raised_total",
        "counter",
        "The number of transactions that raised a conflict: a vote that failed with a conflict, or an end between the two votes.",
        &|s| get(&s.metrics.conflicts_raised),
    );
    let name = "zoe_writes_on_get_total";
    head(
        &mut out,
        name,
        "counter",
        "The number of records that the transactions of GET and HEAD requests committed, by class.",
    );
    for (storage, labels) in &storages {
        for (class, n) in storage.metrics.writes_on_get() {
            let class = escape(&class);
            let _ = writeln!(out, "{name}{{{labels},class=\"{class}\"}} {n}");
        }
    }
    let name = "zoe_derivations_total";
    head(
        &mut out,
        name,
        "counter",
        "The number of puts of the derivations, and of gets that found a value (hit) or none (miss), by kind.",
    );
    for (storage, labels) in &storages {
        for ((kind, op), n) in storage.metrics.derivations() {
            let kind = escape(&kind);
            let _ = writeln!(out, "{name}{{{labels},kind=\"{kind}\",op=\"{op}\"}} {n}");
        }
    }
    scalar(
        &mut out,
        "zoe_outbox_messages_total",
        "counter",
        "The number of messages of the outbox that the commits of the store wrote.",
        &Exported::outbox_messages,
    );
    let name = "zoe_outbox_behind";
    head(
        &mut out,
        name,
        "gauge",
        "The messages after the position of each live consumer of the outbox, and the transactions for a consumer of the feed (topic \"\"), up to 10000, by topic and consumer, as the last sweep step read them.",
    );
    for (storage, labels) in &storages {
        for (topic, consumer, n) in storage.metrics.outbox_behind() {
            let (topic, consumer) = (escape(&topic), escape(&consumer));
            let _ = writeln!(
                out,
                "{name}{{{labels},topic=\"{topic}\",consumer=\"{consumer}\"}} {n}"
            );
        }
    }
    embedding(&mut out, &storages);
    followers(&mut out, &storages);
    scalar(
        &mut out,
        "zoe_clients_connected",
        "gauge",
        "The number of connections that registered.",
        &|s| get(&s.stats.connections),
    );
    scalar(
        &mut out,
        "zoe_invalidation_queue_depth",
        "gauge",
        "The messages that wait in the deepest hub queue among the connections of the storage.",
        &|s| s.hub.deepest_queue() as u64,
    );
    scalar(
        &mut out,
        "zoe_backlog_bytes",
        "gauge",
        "The commits that the write-ahead log holds and the tables do not hold yet, in bytes.",
        &Exported::backlog_bytes,
    );
    scalar(
        &mut out,
        "zoe_store_bytes",
        "gauge",
        "The bytes that the store holds, as its quota counts them: the keys and the values of its rows and its blob files, below the disk use by the overhead of redb.",
        &Exported::store_bytes,
    );
    scalar(
        &mut out,
        "zoe_pack_window_bytes",
        "gauge",
        "The bytes of the rows of the retention windows of the store, as the last walk of the sweep read them.",
        &|s| s.metrics.pack_window_bytes(),
    );
    scalar(
        &mut out,
        "zoe_quota_bytes",
        "gauge",
        "The quota of the store, in bytes; 0 when the store has no quota.",
        &Exported::quota_bytes,
    );
    scalar(
        &mut out,
        "zoe_feed_clients",
        "gauge",
        "The number of open streams of the feed of the storage on the admin port.",
        &|s| get(&s.metrics.feed_clients),
    );
    scalar(
        &mut out,
        "zoe_feed_messages_total",
        "counter",
        "The number of messages that the streams of the feed of the storage wrote, without the heartbeats.",
        &|s| get(&s.metrics.feed_messages),
    );
    scalar(
        &mut out,
        "zoe_replication_streams",
        "gauge",
        "The number of open streams of the storage on the replication port: a standby or a backup.",
        &|s| get(&s.metrics.replication_streams),
    );
    replication(&mut out, &storages);
    scalar(
        &mut out,
        "zoe_maintenance",
        "gauge",
        "1 while the storage drains or is drained (zoe admin drain), 0 while it serves.",
        &|s| u64::from(!s.maintenance.serves()),
    );
    scalar(
        &mut out,
        "zoe_long_locks_total",
        "counter",
        "The number of locks that the store held longer than lock-warn, counted when it released them.",
        &|s| get(&s.metrics.long_locks),
    );
    scalar(
        &mut out,
        "zoe_slow_transactions_total",
        "counter",
        "The number of transactions that were open longer than transaction-warn, counted when they ended.",
        &|s| get(&s.metrics.slow_transactions),
    );
    scalar(
        &mut out,
        "zoe_scrub_frames_total",
        "counter",
        "The number of frames that the walks of the scrub of the store read.",
        &|s| get(&s.metrics.scrub_frames),
    );
    scalar(
        &mut out,
        "zoe_scrub_faults",
        "gauge",
        "The number of faults that the last whole walk of the scrub of the store found.",
        &|s| get(&s.metrics.scrub_faults),
    );
    scalar(
        &mut out,
        "zoe_scrub_last_end_seconds",
        "gauge",
        "The end of the last whole walk of the scrub of the store, in seconds since the Unix epoch; 0 before the first one.",
        &|s| get(&s.metrics.scrub_last_end),
    );
    scalar(
        &mut out,
        "zoe_pack_steps_total",
        "counter",
        "The number of steps of the packs of the store that the clients asked for: each is one backend write under the commit sequencer.",
        &|s| get(&s.metrics.pack_steps),
    );
    head(
        &mut out,
        "zoe_mcp_sessions",
        "gauge",
        "The number of sessions of the MCP listener that run.",
    );
    let sessions: u64 = storages
        .iter()
        .map(|(storage, _)| get(&storage.metrics.mcp_sessions))
        .sum();
    let _ = writeln!(out, "zoe_mcp_sessions {sessions}");
    let name = "zoe_mcp_calls_total";
    head(
        &mut out,
        name,
        "counter",
        "The number of calls of each tool of the MCP listener on the storage.",
    );
    for (storage, labels) in &storages {
        for (tool, n) in storage.metrics.mcp_calls() {
            let tool = escape(&tool);
            let _ = writeln!(out, "{name}{{{labels},tool=\"{tool}\"}} {n}");
        }
    }
    let name = "zoe_mcp_denied_total";
    head(
        &mut out,
        name,
        "counter",
        "The number of refusals of the MCP listener on the storage, by reason.",
    );
    for (storage, labels) in &storages {
        for (reason, n) in storage.metrics.mcp_denied() {
            let reason = escape(&reason);
            let _ = writeln!(out, "{name}{{{labels},reason=\"{reason}\"}} {n}");
        }
    }
    let name = "zoe_mcp_answers_total";
    head(
        &mut out,
        name,
        "counter",
        "The number of calls of the tools of the answer cache of the MCP listener on the storage, by outcome.",
    );
    for (storage, labels) in &storages {
        for (outcome, n) in storage.metrics.mcp_answers() {
            let outcome = escape(&outcome);
            let _ = writeln!(out, "{name}{{{labels},outcome=\"{outcome}\"}} {n}");
        }
    }
    scalar(
        &mut out,
        "zoe_mcp_answers_dropped_total",
        "counter",
        "The number of entries of the answer cache of the MCP listener on the storage that the follower or the bound dropped.",
        &|s| get(&s.metrics.mcp_answers_dropped),
    );
    scalar(
        &mut out,
        "zoe_mcp_answers_entries",
        "gauge",
        "The number of entries of the answer cache of the MCP listener on the storage.",
        &|s| get(&s.metrics.mcp_answers_entries),
    );
    scalar(
        &mut out,
        "zoe_mcp_answers_bytes",
        "gauge",
        "The bytes of the entries of the answer cache of the MCP listener on the storage.",
        &|s| get(&s.metrics.mcp_answers_bytes),
    );
    vectors(&mut out, &storages);
    out
}

/// Write the metrics of the vector indexes of `storages` (ADR 0073,
/// section 10). A storage whose mirrors did not start gives no gauge of an
/// index.
fn vectors(out: &mut String, storages: &[(&Exported, String)]) {
    let name = "zoe_vector_search_latency_seconds";
    head(
        out,
        name,
        "histogram",
        "The time of the vector side of each query, by backend and by way, in seconds.",
    );
    for (storage, labels) in storages {
        let backend = match storage.metrics.vector_qdrant.load(Ordering::Relaxed) {
            true => "qdrant",
            false => "builtin",
        };
        let ways = WAYS.iter().zip(&storage.metrics.vector_latency);
        for (way, histogram) in ways.filter(|(way, _)| way.backend() == backend) {
            let labels = format!("{labels},backend=\"{backend}\",way=\"{}\"", way.name());
            histogram.write(out, name, &labels);
        }
    }
    let name = "zoe_vector_search_failures_total";
    head(
        out,
        name,
        "counter",
        "The number of vector searches that failed, by reason.",
    );
    for (storage, labels) in storages {
        for (reason, count) in VECTOR_FAILURES.iter().zip(&storage.metrics.vector_failures) {
            let _ = writeln!(out, "{name}{{{labels},reason=\"{reason}\"}} {}", get(count));
        }
    }
    // The bytes and the lag of each catalog: the sum of the bytes of its
    // indexes, and the lag of the index that lags most.
    type Catalogs = BTreeMap<u64, (usize, u64)>;
    let catalogs: Vec<(&String, Catalogs)> = storages
        .iter()
        .map(|(storage, labels)| {
            let mut catalogs = BTreeMap::new();
            let counts = storage
                .hub
                .follower()
                .and_then(|mirrors| mirrors.vectors().map(|holder| holder.counts()));
            for index in counts.unwrap_or_default() {
                let entry: &mut (usize, u64) = catalogs.entry(index.id.catalog).or_default();
                entry.0 += index.bytes;
                entry.1 = entry.1.max(index.lag_tids);
            }
            (labels, catalogs)
        })
        .collect();
    type Gauge = fn(&(usize, u64)) -> u64;
    let gauges: [(&str, &str, Gauge); 2] = [
        (
            "zoe_vector_index_bytes",
            "The memory of the vector indexes of the catalog, their builds in the background included, in bytes.",
            |c| c.0 as u64,
        ),
        (
            "zoe_vector_index_tid_lag",
            "The published commits after the tid of the vector index of the catalog that lags most.",
            |c| c.1,
        ),
    ];
    for (name, help, value) in gauges {
        head(out, name, "gauge", help);
        for (labels, catalogs) in &catalogs {
            for (catalog, counts) in catalogs {
                let _ = writeln!(
                    out,
                    "{name}{{{labels},catalog=\"{catalog:016x}\"}} {}",
                    value(counts)
                );
            }
        }
    }
}

/// Escape `value` for a label value: a backslash, a double quote and a
/// line feed.
pub(crate) fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use zoe_core::{Observer, Tid};

    use super::*;

    fn exported(name: &str) -> Exported {
        Exported {
            name: name.to_owned(),
            stats: Arc::new(Stats::new(SystemTime::UNIX_EPOCH)),
            metrics: Arc::new(Metrics::default()),
            hub: Arc::new(Invalidations::new(Tid::ZERO)),
            store: Weak::new(),
            catalog: Arc::default(),
            maintenance: Arc::default(),
            embedder: None,
        }
    }

    #[test]
    fn the_names_of_a_client_make_a_bounded_number_of_samples() {
        let metrics = Metrics::default();
        metrics.count_derivation("first", "miss");
        for n in 0..2 * MAX_LABELS {
            metrics.count_derivation(&format!("kind-{n}"), "miss");
            let class = BTreeMap::from([(format!("m.C{n}"), 1)]);
            metrics.add_writes_on_get(class);
        }
        // A known name keeps its own count.
        metrics.count_derivation("first", "miss");
        let kinds = metrics.derivations();
        assert_eq!(kinds.len(), MAX_LABELS + 1);
        assert_eq!(kinds[&("first".to_owned(), "miss")], 2);
        assert_eq!(kinds[&(OTHER.to_owned(), "miss")], MAX_LABELS as u64 + 1);
        let classes = metrics.writes_on_get();
        assert_eq!(classes.len(), MAX_LABELS + 1);
        assert_eq!(classes[OTHER], MAX_LABELS as u64);
        // A name that is too long counts as another one.
        let metrics = Metrics::default();
        let long = "m".repeat(MAX_LABEL_LEN + 1);
        metrics.add_writes_on_get(BTreeMap::from([(long, 3)]));
        assert_eq!(
            metrics.writes_on_get(),
            BTreeMap::from([(OTHER.to_owned(), 3)])
        );
    }

    #[test]
    fn a_histogram_gives_cumulative_buckets_a_sum_and_a_count() {
        let histogram = Histogram::new(&[1.0, 2.0]);
        for value in [0.5, 1.0, 1.5, 3.0] {
            histogram.observe(value);
        }
        let mut out = String::new();
        histogram.write(&mut out, "h", "storage=\"1\"");
        assert_eq!(
            out,
            "h_bucket{storage=\"1\",le=\"1\"} 2\n\
             h_bucket{storage=\"1\",le=\"2\"} 3\n\
             h_bucket{storage=\"1\",le=\"+Inf\"} 4\n\
             h_sum{storage=\"1\"} 6\n\
             h_count{storage=\"1\"} 4\n"
        );
    }

    #[test]
    fn each_family_has_one_help_one_type_and_a_sample_for_each_storage() {
        let one = exported("1");
        Stats::add(&one.stats.loads);
        one.metrics.batch_synced(3);
        one.metrics.locks_acquired(Duration::from_millis(2));
        let classes = |items: &[(&str, u64)]| {
            items
                .iter()
                .map(|&(class, n)| (class.to_owned(), n))
                .collect::<BTreeMap<_, _>>()
        };
        one.metrics
            .add_writes_on_get(classes(&[("persistent.mapping.PersistentMapping", 2)]));
        one.metrics.add_writes_on_get(classes(&[
            ("persistent.mapping.PersistentMapping", 1),
            ("BTrees.Length.Length", 1),
        ]));
        one.metrics.locks_handed_off(2);
        one.metrics.long_locks(3);
        one.metrics.long_locks(2);
        one.metrics.slow_transaction();
        one.metrics.count_derivation("plone.scale", "put");
        one.metrics.count_derivation("plone.scale", "hit");
        one.metrics.count_derivation("plone.scale", "hit");
        one.metrics.set_pack_window_bytes(zoe_core::Tid(7), 1_234);
        one.metrics.pack_steps.fetch_add(3, Ordering::Relaxed);
        one.metrics.mcp_sessions.fetch_add(2, Ordering::Relaxed);
        one.metrics.add_mcp_call("history");
        one.metrics.add_mcp_call("history");
        one.metrics.add_mcp_denied("filter");
        one.metrics.add_mcp_answer("hit");
        one.metrics.add_mcp_answer("hit");
        one.metrics.add_mcp_answer("stale");
        one.metrics
            .mcp_answers_dropped
            .fetch_add(4, Ordering::Relaxed);
        one.metrics.mcp_answers_entries.store(3, Ordering::Relaxed);
        one.metrics
            .mcp_answers_bytes
            .store(9_000, Ordering::Relaxed);
        one.metrics
            .observe_vector(Observation::Answered(Way::Graph, 0.002));
        one.metrics.observe_vector(Observation::Failed("lag"));
        let text = render(&[one, exported("a\"b")]);
        assert_eq!(text.matches("# TYPE ").count(), 53);
        assert!(
            text.contains("zoe_replication_streams{storage=\"1\"} 0\n"),
            "{text}"
        );
        assert!(text.contains("zoe_mcp_sessions 2\n"), "{text}");
        assert!(
            text.contains("zoe_mcp_calls_total{storage=\"1\",tool=\"history\"} 2\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_mcp_denied_total{storage=\"1\",reason=\"filter\"} 1\n"),
            "{text}"
        );
        for line in [
            "zoe_mcp_answers_total{storage=\"1\",outcome=\"hit\"} 2\n",
            "zoe_mcp_answers_total{storage=\"1\",outcome=\"stale\"} 1\n",
            "zoe_mcp_answers_dropped_total{storage=\"1\"} 4\n",
            "zoe_mcp_answers_entries{storage=\"1\"} 3\n",
            "zoe_mcp_answers_bytes{storage=\"1\"} 9000\n",
            "zoe_mcp_answers_entries{storage=\"a\\\"b\"} 0\n",
        ] {
            assert!(text.contains(line), "{line}: {text}");
        }
        assert!(
            text.contains(
                "zoe_vector_search_latency_seconds_count{storage=\"1\",backend=\"builtin\",way=\"graph\"} 1\n"
            ),
            "{text}"
        );
        assert!(
            text.contains("zoe_vector_search_failures_total{storage=\"1\",reason=\"lag\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_pack_window_bytes{storage=\"1\"} 1234\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_pack_steps_total{storage=\"1\"} 3\n"),
            "{text}"
        );
        assert!(
            text.contains(
                "zoe_derivations_total{storage=\"1\",kind=\"plone.scale\",op=\"hit\"} 2\n"
            ),
            "{text}"
        );
        assert!(
            text.contains("zoe_long_locks_total{storage=\"1\"} 5\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_slow_transactions_total{storage=\"1\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_long_locks_total{storage=\"a\\\"b\"} 0\n"),
            "{text}"
        );
        assert!(
            text.contains(
                "zoe_writes_on_get_total{storage=\"1\",class=\"persistent.mapping.PersistentMapping\"} 3\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "zoe_writes_on_get_total{storage=\"1\",class=\"BTrees.Length.Length\"} 1\n"
            ),
            "{text}"
        );
        assert!(
            text.contains("zoe_lock_handoffs_total{storage=\"1\"} 2\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_loads_total{storage=\"1\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_loads_total{storage=\"a\\\"b\"} 0\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_fsync_batch_size_bucket{storage=\"1\",le=\"4\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_lock_wait_seconds_count{storage=\"1\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("zoe_conflicts_resolved_total{storage=\"1\",path=\"native\"} 0\n"),
            "{text}"
        );
        for tier in ["1", "2"] {
            for mode in ["on", "shadow"] {
                for outcome in ["merged", "refused", "undecided"] {
                    let line = format!(
                        "zoe_structural_merges_total{{storage=\"1\",tier=\"{tier}\",mode=\"{mode}\",outcome=\"{outcome}\"}} 0\n"
                    );
                    assert!(text.contains(&line), "{text}");
                }
            }
        }
        for tier in ["1", "2"] {
            for same in ["true", "false"] {
                let line = format!(
                    "zoe_shadow_verifications_total{{storage=\"1\",tier=\"{tier}\",same=\"{same}\"}} 0\n"
                );
                assert!(text.contains(&line), "{text}");
            }
        }
        assert!(
            text.contains("zoe_invalidation_queue_depth{storage=\"1\"} 0\n"),
            "{text}"
        );
        // Each help text gives the unit of its metric.
        let help = |name: &str| {
            let head = format!("# HELP {name} ");
            text.lines()
                .find_map(|line| line.strip_prefix(head.as_str()))
                .unwrap_or_else(|| panic!("no help for {name}"))
                .to_owned()
        };
        for name in [
            "zoe_load_latency_seconds",
            "zoe_vote_latency_seconds",
            "zoe_finish_latency_seconds",
            "zoe_lock_wait_seconds",
        ] {
            assert!(help(name).ends_with("in seconds."), "{name}");
        }
        assert!(help("zoe_fsync_batch_size").contains("in commits"));
        assert!(help("zoe_conflicts_resolved_total").contains("oids"));
        assert!(help("zoe_conflicts_raised_total").contains("transactions"));
        assert!(help("zoe_writes_on_get_total").contains("by class"));
        assert!(help("zoe_derivations_total").contains("by kind"));
        assert!(help("zoe_lock_handoffs_total").contains("locks"));
        assert!(help("zoe_intent_locks_total").contains("intent locks"));
        assert!(help("zoe_intent_lock_wait_seconds").ends_with("in seconds."));
        assert!(help("zoe_structural_merges_total").contains("tier, mode and outcome"));
        assert!(
            help("zoe_invalidation_queue_depth")
                .contains("the deepest hub queue among the connections of the storage")
        );
        // Each sample line is a name, its labels and a number.
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            let (_, value) = line.rsplit_once(' ').unwrap();
            value.parse::<f64>().unwrap();
        }
    }
}
