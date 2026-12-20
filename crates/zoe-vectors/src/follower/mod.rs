//! The follower of the vectors (ADR 0071, sections 6, 7 and 11; ADR 0072,
//! section 11).
//!
//! The follower embeds the live texts of the text indexes that the policy
//! of each catalog names, and puts their vectors under the key of their
//! delta. One thread serves every catalog of a store. It runs in the
//! process that holds the lock of the store. The host starts it with the
//! catalog mirrors, never at import, and hands it each published tid. The
//! publication never waits for it, and it never makes a commit fail.
//!
//! The position of the follower is a named consumer of the feed, one for
//! each catalog, model, fingerprint of the policy and fingerprint of the
//! provider: `zoe.vectors/<catalog>/<model>/<policy>/<provider>`. A step
//! goes from the position P to L, the last published tid: it reads the
//! keys of the deltas after P, the live text at L of each key, cuts it,
//! embeds the passages and puts them, then acknowledges L. The
//! acknowledgement is a write with a sync, so the puts before it are
//! durable before the position moves. A catalog, a model and a pair of
//! fingerprints with no consumer get a pass: every live text of the policy
//! at one tid, then the subscribe of the consumer at that tid.
//!
//! An encrypted store, a read-only open and a store with no provider
//! start no thread. `Follower::counts` then says why.

mod engine;

use std::collections::BTreeMap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use zoe_core::{ConsumerState, Store, Tid};

pub use engine::Engine;

use crate::provider::Provider;
use crate::settings::Embedder;

/// The longest sleep of the thread between two rounds.
const TICK: Duration = Duration::from_secs(1);

/// The prefix of the name of each consumer of the follower.
pub const PREFIX: &str = "zoe.vectors/";

/// The value of `zoe_vectors_lag_tids` for a lane whose consumer has no
/// row, as during a pass: the cap of `zoe_outbox_behind`.
pub const LAG_CAP: u64 = zoe_core::BEHIND_LIMIT;

/// The store of the follower.
pub trait StoreRef: Send + Sync {
    /// The store.
    fn store(&self) -> &Store;
}

impl StoreRef for Store {
    fn store(&self) -> &Store {
        self
    }
}

/// Gives a share of the store while it is open, or `None` after it
/// closed.
pub type Opener = Arc<dyn Fn() -> Option<Arc<dyn StoreRef>> + Send + Sync>;

/// Gives the `portal_type` of each rid of a catalog from its mirror, as of
/// the snapshot before a tid: `(catalog, rids, before)`.
pub type Types =
    Arc<dyn Fn(u64, &[i32], u64) -> Result<Vec<Option<String>>, Unready> + Send + Sync>;

/// Gets each put of the follower, after its write: the hand-over to the
/// vector index.
pub type Handed = Arc<dyn Fn(&Put) + Send + Sync>;

/// Gets each log line of the follower.
pub type Log = Arc<dyn Fn(Level, &str) + Send + Sync>;

/// Why the mirror gives no `portal_type`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unready {
    /// The catalog has no mirror: the policy is invalid. The text tells
    /// why.
    NoMirror(String),
    /// The mirror does not hold the tid yet: the step waits.
    Later,
}

/// The level of a log line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    /// INFO.
    Info,
    /// WARN.
    Warn,
    /// ERROR.
    Error,
}

/// One put of the follower: the vectors of the delta of `rid` at `tid` in
/// `index` of `catalog`, for `model`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Put {
    /// The oid of the catalog.
    pub catalog: u64,
    /// The text index.
    pub index: String,
    /// The rid.
    pub rid: i32,
    /// The tid of the delta.
    pub tid: u64,
    /// The model.
    pub model: String,
}

/// A provider of the store, with the identity of the model behind its
/// model id (ADR 0072, section 5).
#[derive(Clone)]
pub struct Model {
    /// The provider.
    pub provider: Arc<dyn Provider>,
    /// The keys that change a stored vector, as text. Its fingerprint is
    /// in the name of the consumers of the model.
    pub identity: String,
}

impl Model {
    /// The model of the provider of a store.
    pub fn of(embedder: &Arc<Embedder>) -> Model {
        Model {
            provider: Arc::clone(embedder) as Arc<dyn Provider>,
            identity: embedder.identity().to_owned(),
        }
    }

    /// The fingerprint of the identity: the low 32 bits of its xxh3-64
    /// hash, seed 0.
    pub fn fingerprint(&self) -> u32 {
        xxhash_rust::xxh3::xxh3_64(self.identity.as_bytes()) as u32
    }
}

impl fmt::Debug for Model {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Model")
            .field("model", &self.provider.model())
            .field("identity", &self.identity)
            .finish()
    }
}

/// The settings of the follower of a store.
#[derive(Clone)]
pub struct Config {
    /// The providers of the store, one for each model id.
    pub models: Vec<Model>,
    /// True for a read-only open: no follower runs.
    pub read_only: bool,
    /// The `portal_type` of the rids, for a policy with `types`. Without
    /// it, such a policy is invalid.
    pub types: Option<Types>,
    /// Gets each put.
    pub handed: Option<Handed>,
    /// Gets each log line. Without it, the lines go to `tracing`.
    pub log: Option<Log>,
    /// The wait after the first failed step of a provider or of a lane. It
    /// doubles after each failed step.
    pub retry: Duration,
    /// The longest wait after a failed step.
    pub retry_most: Duration,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            models: Vec::new(),
            read_only: false,
            types: None,
            handed: None,
            log: None,
            retry: Duration::from_secs(1),
            retry_most: Duration::from_secs(60),
        }
    }
}

impl Config {
    /// Write the line `text` at `level`.
    pub(crate) fn line(&self, level: Level, text: &str) {
        match &self.log {
            Some(log) => log(level, text),
            None => match level {
                Level::Info => tracing::info!("{text}"),
                Level::Warn => tracing::warn!("{text}"),
                Level::Error => tracing::error!("{text}"),
            },
        }
    }
}

/// The counts of the follower of a store.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Counts {
    /// Why no follower runs: `None` when it runs.
    pub off: Option<String>,
    /// Each catalog with a key in `zoe.vectors`, in the order of the oids.
    pub catalogs: Vec<CatalogCounts>,
    /// The puts of each model since the start, by outcome:
    /// `zoe_vectors_puts_total`.
    pub puts: BTreeMap<String, PutCounts>,
}

/// The puts of one model since the start, by outcome.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PutCounts {
    /// The texts that the follower put.
    pub put: u64,
    /// The puts whose delta a pack removed.
    pub miss: u64,
    /// The texts that the provider or the store refused.
    pub refused: u64,
}

/// The counts of one catalog.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CatalogCounts {
    /// The oid of the catalog.
    pub catalog: u64,
    /// Why its policy is invalid, or why the follower does not follow it.
    pub invalid: Option<String>,
    /// Each model of its policy.
    pub models: Vec<ModelCounts>,
}

/// The counts of one catalog and one model.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ModelCounts {
    /// The model id.
    pub model: String,
    /// `following`, `passing`, `failing` or `no_provider`.
    pub state: &'static str,
    /// Why the lane fails, or has no provider.
    pub reason: Option<String>,
    /// The name of the consumer of the current fingerprints, when the
    /// model has a provider.
    pub consumer: Option<String>,
    /// The position of that consumer, when it has a row.
    pub position: Option<u64>,
    /// The published transactions after the position, up to `LAG_CAP`;
    /// `LAG_CAP` when the consumer has no row.
    pub lag_tids: u64,
    /// The age of the oldest published transaction after the position, in
    /// seconds; 0 when there is none. Without a row of the consumer, the
    /// time since the lane started to wait for it.
    pub lag_seconds: f64,
    /// The texts that the follower put.
    pub put: u64,
    /// The puts whose delta a pack removed.
    pub miss: u64,
    /// The texts that the provider or the store refused.
    pub refused: u64,
    /// The passages that the provider embedded.
    pub embedded: u64,
    /// The passages whose vector the follower copied from the previous
    /// delta of their key.
    pub copied: u64,
}

/// What the thread shows of each lane, for the counts.
#[derive(Clone, Debug, Default)]
pub(crate) struct LaneStatus {
    pub(crate) counts: ModelCounts,
    /// Since when the consumer has no row.
    pub(crate) waiting: Option<SystemTime>,
}

/// What the thread shows, for the counts.
#[derive(Debug, Default)]
pub(crate) struct Status {
    /// The catalogs with a key in `zoe.vectors`, and why each one is not
    /// followed.
    pub(crate) catalogs: BTreeMap<u64, Option<String>>,
    /// The lanes, by catalog and model.
    pub(crate) lanes: BTreeMap<(u64, String), LaneStatus>,
    /// The puts of each model since the start.
    pub(crate) puts: BTreeMap<String, PutCounts>,
}

struct Inner {
    target: u64,
    dirty: bool,
    stop: bool,
}

struct Shared {
    inner: Mutex<Inner>,
    changed: Condvar,
    open: Opener,
    stop: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    config: Config,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The follower of the vectors of one store, and its thread.
pub struct Follower {
    shared: Option<Arc<Shared>>,
    off: Option<String>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Follower {
    /// Start the thread of the follower of the store that `open` gives. The
    /// store has published each commit up to `published`. A read-only
    /// open, an encrypted store and a store with no provider start no
    /// thread.
    pub fn start(open: Opener, published: u64, config: Config) -> Follower {
        let off = if config.models.is_empty() {
            Some("no embedding provider".to_owned())
        } else if config.read_only {
            Some("a read-only store puts no vector".to_owned())
        } else if open().is_some_and(|s| s.store().is_encrypted()) {
            Some("an encrypted store has no vector".to_owned())
        } else {
            None
        };
        if let Some(off) = off {
            return Follower {
                shared: None,
                off: Some(off),
                thread: Mutex::new(None),
            };
        }
        let shared = Arc::new(Shared {
            inner: Mutex::new(Inner {
                target: published,
                dirty: true,
                stop: false,
            }),
            changed: Condvar::new(),
            open,
            stop: Arc::new(AtomicBool::new(false)),
            status: Arc::default(),
            config,
        });
        let worker = Arc::clone(&shared);
        let thread = thread::Builder::new()
            .name("zoe-vectors".to_owned())
            .spawn(move || run(&worker))
            .ok();
        let off = thread
            .is_none()
            .then(|| "the thread of the follower did not start".to_owned());
        Follower {
            shared: Some(shared),
            off,
            thread: Mutex::new(thread),
        }
    }

    /// Hand the commit `tid` to the thread, after its publication. It
    /// never waits for the follower.
    pub fn committed(&self, tid: u64) {
        let Some(shared) = &self.shared else {
            return;
        };
        let mut inner = shared.lock();
        inner.target = inner.target.max(tid);
        inner.dirty = true;
        drop(inner);
        shared.changed.notify_all();
    }

    /// Tell if the thread runs.
    pub fn runs(&self) -> bool {
        self.off.is_none()
    }

    /// The counts of the follower. The lag reads the consumers of the
    /// store.
    pub fn counts(&self) -> Counts {
        let Some(shared) = &self.shared else {
            return Counts {
                off: self.off.clone(),
                ..Counts::default()
            };
        };
        let store = (shared.open)();
        let consumers = store
            .as_ref()
            .and_then(|s| s.store().outbox_consumers().ok())
            .unwrap_or_default();
        let status = shared.status.lock().unwrap_or_else(PoisonError::into_inner);
        counts(&status, &consumers, self.off.clone(), SystemTime::now())
    }

    /// Tell the thread to stop, and end a call of a provider at its next
    /// check. Do not wait for the thread.
    pub fn signal_stop(&self) {
        let Some(shared) = &self.shared else {
            return;
        };
        shared.stop.store(true, Ordering::Relaxed);
        shared.lock().stop = true;
        shared.changed.notify_all();
    }

    /// Stop the thread and wait for it. The step in flight ends with no
    /// acknowledgement.
    pub fn stop(&self) {
        self.signal_stop();
        let thread = self
            .thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        self.signal_stop();
    }
}

/// The thread of the follower.
fn run(shared: &Arc<Shared>) {
    let mut engine = Engine::with_status(
        shared.config.clone(),
        Arc::clone(&shared.stop),
        Arc::clone(&shared.status),
    );
    loop {
        let timeout = engine
            .next_wake()
            .map_or(TICK, |at| at.saturating_duration_since(Instant::now()))
            .min(TICK);
        let target = {
            let inner = shared.lock();
            let (mut inner, _) = shared
                .changed
                .wait_timeout_while(inner, timeout, |i| !i.stop && !i.dirty)
                .unwrap_or_else(PoisonError::into_inner);
            if inner.stop {
                break;
            }
            inner.dirty = false;
            inner.target
        };
        let Some(reads) = (shared.open)() else {
            break;
        };
        let store = reads.store();
        let last = Tid(target.min(store.last_transaction().0));
        let round = catch_unwind(AssertUnwindSafe(|| engine.round(store, last)));
        if round.is_err() {
            shared.config.line(
                Level::Error,
                "the thread of the follower of the vectors panicked",
            );
            engine = Engine::with_status(
                shared.config.clone(),
                Arc::clone(&shared.stop),
                Arc::clone(&shared.status),
            );
        }
        drop(reads);
    }
}

/// The parts of the name of a consumer of the follower.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Name {
    /// The oid of the catalog.
    pub catalog: u64,
    /// The model id.
    pub model: String,
    /// The fingerprint of the policy.
    pub policy: u64,
    /// The fingerprint of the provider.
    pub provider: u32,
}

impl Name {
    /// The name of the consumer: `zoe.vectors/`, the oid of the catalog in
    /// 16 hexadecimal digits, `/`, the model id, `/`, the fingerprint of
    /// the policy in 16 hexadecimal digits, `/`, and the fingerprint of the
    /// provider in 8 hexadecimal digits: at most 255 bytes.
    pub fn text(&self) -> String {
        format!(
            "{PREFIX}{:016x}/{}/{:016x}/{:08x}",
            self.catalog, self.model, self.policy, self.provider
        )
    }

    /// The parts of the name `name`, or `None` for a name that the follower
    /// does not write.
    pub fn parse(name: &str) -> Option<Name> {
        let rest = name.strip_prefix(PREFIX)?;
        let (catalog, rest) = rest.split_once('/')?;
        let (rest, provider) = rest.rsplit_once('/')?;
        let (model, policy) = rest.rsplit_once('/')?;
        let hex16 = |t: &str| (t.len() == 16).then(|| u64::from_str_radix(t, 16).ok())?;
        if model.is_empty() || provider.len() != 8 {
            return None;
        }
        Some(Name {
            catalog: hex16(catalog)?,
            model: model.to_owned(),
            policy: hex16(policy)?,
            provider: u32::from_str_radix(provider, 16).ok()?,
        })
    }
}

/// The seconds since the Unix epoch of the time of `tid`.
pub(crate) fn tid_seconds(tid: Tid) -> f64 {
    let (year, month, day, hour, minute) = zoe_core::civil_from_tid(tid);
    let days = days_from_civil(year as i64, month, day);
    let ticks = (tid.0 & 0xffff_ffff) as f64;
    days as f64 * 86_400.0 + (hour * 3_600 + minute * 60) as f64 + ticks * 60.0 / 4_294_967_296.0
}

/// The days since 1970-01-01 of a civil date.
fn days_from_civil(y: i64, m: u64, d: u64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = m as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The seconds since the Unix epoch of `time`.
fn unix(time: SystemTime) -> f64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// The counts of `status`, with the lag of each lane from `consumers`, at
/// `now`.
pub(crate) fn counts(
    status: &Status,
    consumers: &[zoe_core::Consumer],
    off: Option<String>,
    now: SystemTime,
) -> Counts {
    let mut catalogs: Vec<CatalogCounts> = status
        .catalogs
        .iter()
        .map(|(catalog, invalid)| CatalogCounts {
            catalog: *catalog,
            invalid: invalid.clone(),
            models: Vec::new(),
        })
        .collect();
    for ((catalog, _), lane) in &status.lanes {
        let mut counts = lane.counts.clone();
        let row = counts.consumer.as_ref().and_then(|name| {
            consumers
                .iter()
                .find(|c| c.topic.is_empty() && c.name == *name && c.state == ConsumerState::Live)
        });
        match row {
            Some(row) => {
                counts.position = Some(row.position.0);
                counts.lag_tids = row.behind;
                counts.lag_seconds = row
                    .oldest
                    .map_or(0.0, |oldest| (unix(now) - tid_seconds(oldest)).max(0.0));
            }
            None => {
                counts.position = None;
                counts.lag_tids = LAG_CAP;
                counts.lag_seconds = lane.waiting.map_or(0.0, |since| {
                    now.duration_since(since).map_or(0.0, |d| d.as_secs_f64())
                });
            }
        }
        match catalogs.iter_mut().find(|c| c.catalog == *catalog) {
            Some(c) => c.models.push(counts),
            None => catalogs.push(CatalogCounts {
                catalog: *catalog,
                invalid: None,
                models: vec![counts],
            }),
        }
    }
    catalogs.sort_by_key(|c| c.catalog);
    Counts {
        off,
        catalogs,
        puts: status.puts.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_holds_its_parts_and_fits_255_bytes() {
        let name = Name {
            catalog: 0x1234,
            model: "m/x".repeat(66) + "ab",
            policy: u64::MAX,
            provider: 7,
        };
        let text = name.text();
        assert_eq!(name.model.len(), 200);
        assert_eq!(text.len(), 255);
        assert_eq!(Name::parse(&text), Some(name));
        assert_eq!(Name::parse("zoe.vectors/12/m/34/56"), None);
        assert_eq!(Name::parse("other"), None);
    }

    #[test]
    fn the_time_of_a_tid_is_its_unix_time() {
        let now = SystemTime::now();
        let tid = zoe_core::timestamp(now);
        assert!((tid_seconds(tid) - unix(now)).abs() < 0.01);
    }
}
