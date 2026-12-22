//! The rounds of the follower: the policies, the drops, the steps and the
//! passes. A round runs in the thread of the follower, or in the driver of
//! a test, on one store.
//!
//! A round reads the namespace `zoe.vectors`. When a commit wrote it, and
//! at the first round, it compares the consumers of the follower with the
//! policies, and runs the drops of ADR 0071, section 7. Then, for each
//! registered catalog with a valid policy and each model of the policy
//! that has a provider, it steps from the position of the consumer of the
//! current fingerprints to L, when that consumer is live and is the only
//! row of the follower for the catalog and the model. Else it runs a pass.
//!
//! Before its first write of vectors, a pass writes a mark for each provider
//! whose vectors the store can hold: those that the rows of the follower
//! name, and its own (`marks`). Then it unsubscribes its own consumer, so a
//! live consumer tells that its pass ended. The marks go after the subscribe
//! at the end of the pass, that of the pass last. So a pass that stops
//! leaves the marks. The next pass skips the texts whose vectors match their
//! cut only when the rows of the follower name its own provider alone. In a
//! fork, the rows of the follower in each base count too for the marks and
//! for the skip: the fork reads the vectors of its bases. They do not count
//! for the choice between a step and a pass.
//!
//! The texts of a step or of a pass go in chunks: the follower reads the
//! live texts of a chunk, cuts them, embeds the passages in calls of
//! `max_batch` passages, and puts the vectors of a text after the call that
//! gives its last passage. A step copies the vector of each passage that the
//! previous delta of its key holds with the same bytes, and embeds only the
//! others. A pass copies none: it embeds the live texts only, so an earlier
//! delta can hold the vectors of another provider. The previous delta of a
//! step was live at the position of its consumer, where a pass or a step of
//! the same provider followed it, or came after that position. A failed
//! call of the provider ends the step with no acknowledgement and waits:
//! 1 s, doubled after each failed step, at most 60 s. The wait of a model
//! goes with the last policy that lists it, and the wait of a lane goes
//! with its lane. A policy that comes back starts with no wait.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Instant, SystemTime};

use zoe_core::{
    ConsumerState, Flavour, Oid, Passage, Store, TextChange, Tid, VectorEncoding, ZoeError,
};

use super::marks::{self, MARKS};
use super::{Config, LaneStatus, Level, Model, Name, Put, Status, Unready};
use crate::chunk;
use crate::policy::{NAMESPACE, Policy};
use crate::provider::{EmbedError, Role, Stop};

/// The namespace of the registration keys of the catalogs.
pub(crate) const CATALOGS: &str = "zoe.catalog";

/// The keys of the texts that one chunk reads.
const CHUNK: usize = 256;

/// The keys of the deltas that one scan of a pass reads.
const SCAN: usize = 1_024;

/// The rows that one call of `vector_drop` removes.
const DROP: usize = 1_000;

/// The keys of a namespace that one scan reads.
const KEYS: usize = 1_000;

/// Why a step or a pass ends with no acknowledgement.
#[derive(Debug)]
enum Halt {
    /// The stop flag is set.
    Stopped,
    /// The mirror does not hold the tid yet: the next round tries again.
    Later,
    /// The policy is invalid: the text tells why.
    Invalid(String),
    /// The provider fails.
    Provider(EmbedError),
    /// A read or a write of the store fails.
    Store(ZoeError),
    /// The policy changed during a pass: the next round reads it.
    Changed,
}

impl From<ZoeError> for Halt {
    fn from(error: ZoeError) -> Halt {
        Halt::Store(error)
    }
}

impl Halt {
    /// Why the work of the model `model` stopped, as text.
    fn why(&self, model: &str) -> String {
        match self {
            Halt::Stopped => "the work stopped".to_owned(),
            Halt::Later => "the mirror or the pack watermark is not at the last tid".to_owned(),
            Halt::Invalid(why) => format!("the policy is invalid: {why}"),
            Halt::Provider(error) => {
                format!("the embedding provider of the model {model} fails: {error}")
            }
            Halt::Store(error) => error.to_string(),
            Halt::Changed => "the policy changed during the work".to_owned(),
        }
    }
}

/// The outcome of a put, for `zoe_vectors_puts_total`.
#[derive(Clone, Copy)]
enum Tally {
    Put,
    Miss,
    Refused,
}

/// The waits after the failed steps of a provider or of a lane.
#[derive(Debug, Default)]
struct Backoff {
    /// The failed steps since the last step that worked.
    failures: u32,
    /// The end of the wait, or `None` when nothing waits.
    until: Option<Instant>,
}

/// One text of a chunk, and the vectors of its passages.
struct Job {
    index: String,
    rid: i32,
    tid: Tid,
    text: String,
    passages: Vec<Range<usize>>,
    vectors: Vec<Option<Vec<f32>>>,
    missing: usize,
    refused: Option<String>,
}

/// How a step or a pass writes the vectors of its texts.
struct Walk {
    /// Skip a text whose rows match its cut.
    skip: bool,
    /// Copy the vectors of the passages that the previous delta of a key
    /// holds. Only a step does: an earlier delta can hold the vectors of
    /// another provider after a pass.
    copy: bool,
    /// The marks that a pass writes before its first write of vectors.
    /// Empty after it, and for a step.
    marks: Vec<String>,
    /// The name of the consumer of the lane.
    consumer: String,
}

impl Walk {
    /// Write the marks of a pass before its first write of vectors, then
    /// unsubscribe its consumer. Each one is a write with a sync, so the
    /// marks are durable before the vectors.
    fn begin(&mut self, store: &Store) -> Result<(), ZoeError> {
        if self.marks.is_empty() {
            return Ok(());
        }
        for mark in &self.marks {
            store.outbox_subscribe(MARKS, mark)?;
        }
        store.feed_unsubscribe(&self.consumer)?;
        self.marks.clear();
        Ok(())
    }
}

/// The policy of a catalog, as a round reads it.
struct Read {
    registered: bool,
    policy: Result<Policy, String>,
}

impl Read {
    /// Tell if the follower runs a lane of the catalog for `model`.
    fn follows(&self, model: &str) -> bool {
        self.registered
            && self
                .policy
                .as_ref()
                .is_ok_and(|p| p.models.iter().any(|m| m == model))
    }
}

/// The rounds of the follower of one store.
pub struct Engine {
    config: Config,
    stop: Arc<AtomicBool>,
    status: Arc<Mutex<Status>>,
    /// The generation of `zoe.vectors` at the last check of the drops, or
    /// `None` before the first one.
    checked: Option<Tid>,
    /// The invalid policies whose line the follower wrote, by catalog.
    warned: HashMap<u64, String>,
    /// The waits of the providers, by model.
    providers: HashMap<String, Backoff>,
    /// The waits of the lanes, by catalog and model.
    lanes: HashMap<(u64, String), Backoff>,
    /// The passes whose start line the follower wrote, by the name of
    /// their consumer.
    passing: BTreeSet<String>,
}

impl Engine {
    /// The rounds of a follower with `config`. A provider call ends when
    /// `stop` becomes true.
    pub fn new(config: Config, stop: Arc<AtomicBool>) -> Engine {
        Engine::with_status(config, stop, Arc::default())
    }

    pub(super) fn with_status(
        config: Config,
        stop: Arc<AtomicBool>,
        status: Arc<Mutex<Status>>,
    ) -> Engine {
        Engine {
            config,
            stop,
            status,
            checked: None,
            warned: HashMap::new(),
            providers: HashMap::new(),
            lanes: HashMap::new(),
            passing: BTreeSet::new(),
        }
    }

    /// The counts of the rounds so far, with the lag of each lane read
    /// from `store`.
    pub fn counts(&self, store: &Store) -> super::Counts {
        let consumers = store.outbox_consumers().unwrap_or_default();
        let status = self.status.lock().unwrap_or_else(PoisonError::into_inner);
        super::counts(&status, &consumers, None, SystemTime::now())
    }

    /// The end of the nearest wait after a failed step, if any. A time in
    /// the past is the end of a wait that ended after the start of the last
    /// round: the next round takes it away.
    pub fn next_wake(&self) -> Option<Instant> {
        self.providers
            .values()
            .chain(self.lanes.values())
            .filter_map(|b| b.until)
            .min()
    }

    /// Run one round on `store`, up to `last`, a published tid.
    pub fn round(&mut self, store: &Store, last: Tid) {
        self.end_waits();
        if !self.read_identities() {
            return;
        }
        let policies = match self.policies(store) {
            Ok(policies) => policies,
            Err(error) => {
                self.config.line(
                    Level::Warn,
                    &format!("the follower of the vectors cannot read zoe.vectors: {error}"),
                );
                return;
            }
        };
        let generation = store.kv_generation(NAMESPACE).unwrap_or(Tid::ZERO);
        if self.checked != Some(generation) {
            match self.check(store, &policies) {
                Ok(()) => self.checked = Some(generation),
                Err(error) => self.config.line(
                    Level::Warn,
                    &format!("the drops of the follower of the vectors fail: {error}"),
                ),
            }
        }
        self.show_catalogs(&policies);
        self.forget_waits(&policies);
        for (catalog, read) in &policies {
            if self.stop.load(Ordering::Relaxed) {
                return;
            }
            let Ok(policy) = &read.policy else {
                continue;
            };
            if !read.registered {
                continue;
            }
            for model in policy.distinct_models() {
                if self.stop.load(Ordering::Relaxed) {
                    return;
                }
                self.lane(store, *catalog, policy, model, last);
            }
        }
    }

    /// Take away the end of each wait that is over, and keep its count of
    /// failed steps. So the end of a wait wakes the thread for one round,
    /// also when no lane runs in that round.
    fn end_waits(&mut self) {
        let now = Instant::now();
        for backoff in self.providers.values_mut().chain(self.lanes.values_mut()) {
            if backoff.until.is_some_and(|until| until <= now) {
                backoff.until = None;
            }
        }
    }

    /// Forget the waits of the lanes that `policies` does not list, and of
    /// the models that no lane uses. A model keeps its wait while one
    /// catalog uses it.
    fn forget_waits(&mut self, policies: &BTreeMap<u64, Read>) {
        self.lanes.retain(|(catalog, model), _| {
            policies
                .get(catalog)
                .is_some_and(|read| read.follows(model))
        });
        self.providers
            .retain(|model, _| policies.values().any(|read| read.follows(model)));
    }

    /// Read the policy of each key of `zoe.vectors`, and tell if its
    /// catalog is registered.
    fn policies(&mut self, store: &Store) -> Result<BTreeMap<u64, Read>, ZoeError> {
        let mut out = BTreeMap::new();
        for (key, value) in scan(store, NAMESPACE)? {
            let Ok(bytes) = <[u8; 8]>::try_from(key.as_slice()) else {
                continue;
            };
            let catalog = u64::from_be_bytes(bytes);
            let registered = store.kv_get(Flavour::Durable, CATALOGS, &key)?.is_some();
            let policy = Policy::parse(&value);
            match &policy {
                Err(why) => {
                    if self.warned.get(&catalog) != Some(why) {
                        self.config.line(
                            Level::Warn,
                            &format!(
                                "the policy of the vectors of the catalog {catalog:#018x} is \
                                 invalid: {why}; the follower does nothing for it"
                            ),
                        );
                        self.warned.insert(catalog, why.clone());
                    }
                }
                Ok(_) => {
                    self.warned.remove(&catalog);
                }
            }
            out.insert(catalog, Read { registered, policy });
        }
        self.warned.retain(|c, _| out.contains_key(c));
        Ok(out)
    }

    /// Show the catalogs of `policies` in the counts, and forget the lanes
    /// of the catalogs and models that no valid policy lists.
    fn show_catalogs(&self, policies: &BTreeMap<u64, Read>) {
        let mut status = self.status.lock().unwrap_or_else(PoisonError::into_inner);
        status.catalogs = policies
            .iter()
            .map(|(catalog, read)| {
                let why = match (&read.policy, read.registered) {
                    (Err(why), _) => Some(format!("invalid policy: {why}")),
                    (Ok(_), false) => Some("the catalog is not registered in zoe.catalog".into()),
                    (Ok(_), true) => None,
                };
                (*catalog, why)
            })
            .collect();
        status.lanes.retain(|(catalog, model), _| {
            policies
                .get(catalog)
                .is_some_and(|read| read.follows(model))
        });
    }

    /// Read the identity of each model that needs its files. The names of
    /// the consumers need them, so the round waits for them. Tell if each
    /// identity is known. A failed read waits as a failed step of the
    /// provider.
    fn read_identities(&mut self) -> bool {
        let now = Instant::now();
        for at in 0..self.config.models.len() {
            let Some(read) = self.config.models[at].read_identity.clone() else {
                continue;
            };
            let model = self.config.models[at].provider.model().to_owned();
            let backoff = self.providers.entry(model.clone()).or_default();
            if backoff.until.is_some_and(|until| until > now) {
                return false;
            }
            match read() {
                Ok(identity) => {
                    let known = &mut self.config.models[at];
                    known.identity = identity;
                    known.read_identity = None;
                }
                Err(why) => {
                    let what = format!(
                        "the files of the model {model} do not read: {why}; the follower of \
                         the vectors waits"
                    );
                    fail(&self.config, backoff, Level::Warn, &what);
                    return false;
                }
            }
        }
        true
    }

    /// The provider of `model`, if the store has one.
    fn model(&self, model: &str) -> Option<&Model> {
        self.config
            .models
            .iter()
            .find(|m| m.provider.model() == model)
    }

    /// The name of the consumer of `model` for `catalog` with `policy`,
    /// when the model has a provider.
    fn name(&self, catalog: u64, policy: &Policy, model: &str) -> Option<Name> {
        let provider = self.model(model)?.fingerprint();
        Some(Name {
            catalog,
            model: model.to_owned(),
            policy: policy.fingerprint,
            provider,
        })
    }

    /// Compare the consumers of the follower with `policies`, and run the
    /// drops of ADR 0071, section 7. At the first check, also drop the
    /// vectors of each catalog that holds text deltas and has no key in
    /// `zoe.vectors`.
    fn check(&mut self, store: &Store, policies: &BTreeMap<u64, Read>) -> Result<(), ZoeError> {
        let consumers = store.outbox_consumers()?;
        let rows = marks::rows(&consumers);
        let mut keyless: BTreeSet<u64> = rows
            .iter()
            .map(|r| r.catalog)
            .filter(|c| !policies.contains_key(c))
            .collect();
        if self.checked.is_none() && store.has_vectors()? {
            keyless.extend(
                text_catalogs(store)?
                    .into_iter()
                    .filter(|c| !policies.contains_key(c)),
            );
        }
        for catalog in keyless {
            let vectors = drop_catalog(store, catalog, &[], &[])?;
            for row in rows.iter().filter(|r| r.catalog == catalog) {
                row.remove(store)?;
            }
            if vectors > 0 {
                self.config.line(
                    Level::Info,
                    &format!(
                        "the catalog {catalog:#018x} has no policy of the vectors: the \
                         follower removed {vectors} vectors"
                    ),
                );
            }
        }
        for (catalog, read) in policies {
            let Ok(policy) = &read.policy else {
                continue;
            };
            let gone: Vec<&marks::Row> = rows
                .iter()
                .filter(|r| r.catalog == *catalog && !policy.models.contains(&r.model))
                .collect();
            if gone.is_empty() {
                continue;
            }
            let models: Vec<&str> = policy.distinct_models();
            let indexes: Vec<&str> = policy.distinct_indexes();
            drop_catalog(store, *catalog, &models, &indexes)?;
            for row in gone {
                row.remove(store)?;
            }
        }
        Ok(())
    }

    /// Run the lane of `catalog` and `model`: a step when its consumer is
    /// live and is the only row of the follower for them, else a pass.
    fn lane(&mut self, store: &Store, catalog: u64, policy: &Policy, model: &str, last: Tid) {
        let key = (catalog, model.to_owned());
        let Some(name) = self.name(catalog, policy, model) else {
            self.show(&key, |lane| {
                lane.counts.state = "no_provider";
                lane.counts.reason =
                    Some(format!("the store has no provider of the model {model}"));
                lane.counts.consumer = None;
                lane.waiting.get_or_insert_with(SystemTime::now);
            });
            return;
        };
        let now = Instant::now();
        let waits = |b: Option<&Backoff>| b.and_then(|b| b.until).is_some_and(|u| u > now);
        if waits(self.providers.get(model)) || waits(self.lanes.get(&key)) {
            return;
        }
        let text = name.text();
        self.show(&key, |lane| lane.counts.consumer = Some(text.clone()));
        let consumers = match store.outbox_consumers() {
            Ok(consumers) => consumers,
            Err(error) => return self.settle(&key, Err(Halt::Store(error))),
        };
        let rows = marks::rows_of(&consumers, catalog, model);
        let own = rows.iter().find(|r| !r.is_mark() && r.row.name == text);
        let result = match own.map(|r| (r.row.state, r.row.position)) {
            Some((ConsumerState::Live, position)) if rows.len() == 1 => {
                self.show(&key, |lane| {
                    lane.counts.state = "following";
                    lane.waiting = None;
                });
                self.step(store, catalog, policy, model, &text, position, last)
            }
            own => {
                let dropped = own.is_some_and(|(state, _)| state == ConsumerState::Dropped);
                if dropped && !self.passing.contains(&text) {
                    self.config.line(
                        Level::Warn,
                        &format!(
                            "the sweep dropped the consumer {text}: the follower runs a pass of \
                             the catalog {catalog:#018x} for the model {model}"
                        ),
                    );
                }
                self.pass(store, catalog, policy, model, &name, last, false)
            }
        };
        self.settle(&key, result);
    }

    /// Change the counts of the lane `key`.
    fn show(&self, key: &(u64, String), change: impl FnOnce(&mut LaneStatus)) {
        let mut status = self.status.lock().unwrap_or_else(PoisonError::into_inner);
        let lane = status
            .lanes
            .entry(key.clone())
            .or_insert_with(|| LaneStatus {
                counts: super::ModelCounts {
                    model: key.1.clone(),
                    state: "following",
                    ..super::ModelCounts::default()
                },
                waiting: None,
            });
        change(lane);
    }

    /// Count one outcome of a put of the lane `key`, in the lane and in the
    /// totals of its model.
    fn tally(&self, key: &(u64, String), outcome: Tally) {
        self.show(key, |lane| match outcome {
            Tally::Put => lane.counts.put += 1,
            Tally::Miss => lane.counts.miss += 1,
            Tally::Refused => lane.counts.refused += 1,
        });
        let mut status = self.status.lock().unwrap_or_else(PoisonError::into_inner);
        let totals = status.puts.entry(key.1.clone()).or_default();
        match outcome {
            Tally::Put => totals.put += 1,
            Tally::Miss => totals.miss += 1,
            Tally::Refused => totals.refused += 1,
        }
    }

    /// Write the lines and the waits of the end of a step of the lane
    /// `key`.
    fn settle(&mut self, key: &(u64, String), result: Result<(), Halt>) {
        let (catalog, model) = (key.0, key.1.as_str());
        match result {
            Ok(()) => {
                for (backoff, what) in [
                    (
                        self.providers.get_mut(model),
                        format!("the embedding provider of the model {model}"),
                    ),
                    (
                        self.lanes.get_mut(key),
                        format!(
                            "the follower of the vectors of the catalog {catalog:#018x} for the model {model}"
                        ),
                    ),
                ] {
                    if let Some(b) = backoff
                        && b.failures > 0
                    {
                        self.config.line(
                            Level::Info,
                            &format!("{what} works again after {} failed steps", b.failures),
                        );
                        *b = Backoff::default();
                    }
                }
                self.show(key, |lane| {
                    if lane.counts.state == "failing" {
                        lane.counts.state = "following";
                    }
                    lane.counts.reason = None;
                });
            }
            Err(Halt::Stopped | Halt::Later | Halt::Changed) => {}
            Err(Halt::Invalid(why)) => {
                if self.warned.get(&catalog) != Some(&why) {
                    self.config.line(
                        Level::Warn,
                        &format!(
                            "the policy of the vectors of the catalog {catalog:#018x} is \
                             invalid: {why}; the follower does nothing for it"
                        ),
                    );
                    self.warned.insert(catalog, why.clone());
                }
                self.show(key, |lane| {
                    lane.counts.state = "failing";
                    lane.counts.reason = Some(why);
                });
            }
            Err(Halt::Provider(error)) => {
                let level = match error {
                    EmbedError::Invalid(_) => Level::Error,
                    _ => Level::Warn,
                };
                let what = format!(
                    "the embedding provider of the model {model} fails: {error}; the follower \
                     of the vectors acknowledges nothing and waits"
                );
                let backoff = self.providers.entry(model.to_owned()).or_default();
                fail(&self.config, backoff, level, &what);
                self.show(key, |lane| {
                    lane.counts.state = "failing";
                    lane.counts.reason = Some(error.to_string());
                });
            }
            Err(Halt::Store(error)) => {
                let level = match error {
                    ZoeError::CorruptText { .. } | ZoeError::CorruptVector { .. } => Level::Error,
                    _ => Level::Warn,
                };
                let what = format!(
                    "the follower of the vectors of the catalog {catalog:#018x} for the model \
                     {model} stops a step: {error}; it acknowledges nothing and waits"
                );
                let backoff = self.lanes.entry(key.clone()).or_default();
                fail(&self.config, backoff, level, &what);
                self.show(key, |lane| {
                    lane.counts.state = "failing";
                    lane.counts.reason = Some(error.to_string());
                });
            }
        }
    }

    /// Step the lane from `position` to `last`, and acknowledge `last`.
    #[allow(clippy::too_many_arguments)]
    fn step(
        &mut self,
        store: &Store,
        catalog: u64,
        policy: &Policy,
        model: &str,
        name: &str,
        position: Tid,
        last: Tid,
    ) -> Result<(), Halt> {
        if position >= last {
            return Ok(());
        }
        let indexes = policy.distinct_indexes();
        let mut seen = BTreeSet::new();
        let mut keys: Vec<(String, i32)> = Vec::new();
        store.text_changed_each(position, last, |change| {
            if let Some(rid) = change.rid
                && change.catalog.0 == catalog
                && indexes.contains(&change.index.as_str())
                && seen.insert((change.index.clone(), rid))
            {
                keys.push((change.index, rid));
            }
            true
        })?;
        let at = Tid(last.0.saturating_add(1));
        let mut walk = Walk {
            skip: true,
            copy: true,
            marks: Vec::new(),
            consumer: name.to_owned(),
        };
        for chunk in keys.chunks(CHUNK) {
            self.follow(store, catalog, policy, model, chunk, at, &mut walk)?;
        }
        match store.feed_acknowledge(name, last) {
            Ok(_) | Err(ZoeError::UnknownConsumer { .. } | ZoeError::ConsumerDropped { .. }) => {
                Ok(())
            }
            Err(error) => Err(Halt::Store(error)),
        }
    }

    /// Run a pass of the lane: embed every live text of the policy at
    /// `last`, drop the vectors that the policy does not list, subscribe
    /// the consumer `name` at `last`, and remove the other rows of the
    /// follower for the catalog and the model. With `fresh`, embed each text
    /// again, with no skip, and make the new vectors durable before the
    /// drop.
    #[allow(clippy::too_many_arguments)]
    fn pass(
        &mut self,
        store: &Store,
        catalog: u64,
        policy: &Policy,
        model: &str,
        name: &Name,
        last: Tid,
        fresh: bool,
    ) -> Result<(), Halt> {
        let key = (catalog, model.to_owned());
        let text = name.text();
        self.show(&key, |lane| {
            lane.counts.state = "passing";
            lane.waiting.get_or_insert_with(SystemTime::now);
        });
        if self.passing.insert(text.clone()) {
            self.config.line(
                Level::Warn,
                &format!(
                    "the follower of the vectors starts a pass of the catalog {catalog:#018x} \
                     for the model {model} at the tid {:#018x}",
                    last.0
                ),
            );
        }
        // The vectors of another provider come from another model, and a
        // vector does not tell its provider: the pass embeds every text
        // again, with no skip. The mark of the pass comes last, so it never
        // stands without those of the other providers.
        // A fork reads the vectors of its bases too, and only the rows of the
        // bases name their providers.
        let mut consumers = store.outbox_consumers()?;
        consumers.extend(store.fork_base_consumers()?.into_iter().flatten());
        let mut providers = marks::providers(&consumers, catalog, model);
        providers.remove(&name.provider);
        let mut walk = Walk {
            skip: !fresh && providers.is_empty(),
            copy: false,
            marks: providers
                .into_iter()
                .chain([name.provider])
                .map(|provider| marks::mark(catalog, model, provider))
                .collect(),
            consumer: text.clone(),
        };
        let indexes = policy.distinct_indexes();
        let at = Tid(last.0.saturating_add(1));
        let before = self.texts(&key);
        let mut after = Some(first_key(catalog));
        let mut chunk: Vec<(String, i32)> = Vec::new();
        loop {
            if self.stop.load(Ordering::Relaxed) {
                return Err(Halt::Stopped);
            }
            let page = store.text_keys(after.as_ref(), SCAN)?;
            let full = page.len() == SCAN;
            let mut done = !full;
            for change in &page {
                if change.catalog.0 != catalog {
                    done = true;
                    break;
                }
                let Some(rid) = change.rid else {
                    continue;
                };
                if change.tid > last || !indexes.contains(&change.index.as_str()) {
                    continue;
                }
                if chunk
                    .last()
                    .is_none_or(|(i, r)| *r != rid || *i != change.index)
                {
                    chunk.push((change.index.clone(), rid));
                }
            }
            after = page.last().cloned();
            while chunk.len() > CHUNK || (done && !chunk.is_empty()) {
                // The policy can change during a pass: the pass reads it
                // at each chunk.
                if !self.holds(store, catalog, policy, model)? {
                    return Err(Halt::Changed);
                }
                let n = chunk.len().min(CHUNK);
                let part: Vec<(String, i32)> = chunk.drain(..n).collect();
                self.follow(store, catalog, policy, model, &part, at, &mut walk)?;
            }
            if done {
                break;
            }
        }
        let models = policy.distinct_models();
        if fresh {
            // The vectors of the other models stay until the new ones are
            // durable.
            store.sync()?;
        }
        drop_catalog(store, catalog, &models, &indexes)?;
        match store.feed_subscribe(&text, Some(last)) {
            Ok(_) => {}
            Err(ZoeError::FeedPacked { .. }) => return Err(Halt::Later),
            Err(error) => return Err(Halt::Store(error)),
        }
        // The mark of the pass goes last. While another row stands, the next
        // start runs a pass.
        let consumers = store.outbox_consumers()?;
        let mut rows = marks::rows_of(&consumers, catalog, model);
        rows.retain(|r| r.is_mark() || r.row.name != text);
        rows.sort_by_key(|r| r.is_mark() && r.provider == name.provider);
        for row in rows {
            row.remove(store)?;
        }
        self.passing.remove(&text);
        let texts = self.texts(&key) - before;
        self.config.line(
            Level::Warn,
            &format!(
                "the follower of the vectors ends the pass of the catalog {catalog:#018x} for \
                 the model {model}: {texts} texts put"
            ),
        );
        self.show(&key, |lane| {
            lane.counts.state = "following";
            lane.waiting = None;
        });
        Ok(())
    }

    /// Embed every live text of the policy of `catalog` at `last` again
    /// for `model`, with no skip: `zoe catalog
    /// rebuild-vectors` (ADR 0071; ADR 0073, section 3). The caller holds
    /// the lock of the store, and the policy lists the model.
    ///
    /// The work ends as a pass ends. The new vectors are durable before
    /// the drop of the vectors of the models and of the indexes that the
    /// policy does not list. Then the consumer of the current fingerprints
    /// stands at `last`, and the other rows of the follower for the catalog
    /// and the model, and those of the models that the policy does not list,
    /// go.
    /// So the follower of the store steps from `last`. Return the counts of
    /// the lane, or why the work stopped.
    pub fn rebuild(
        &mut self,
        store: &Store,
        catalog: u64,
        policy: &Policy,
        model: &str,
        last: Tid,
    ) -> Result<super::ModelCounts, String> {
        for known in &mut self.config.models {
            if let Some(read) = known.read_identity.take() {
                let id = known.provider.model().to_owned();
                known.identity = read()
                    .map_err(|why| format!("the files of the model {id} do not read: {why}"))?;
            }
        }
        let Some(name) = self.name(catalog, policy, model) else {
            return Err(format!("the store has no provider of the model {model}"));
        };
        let text = name.text();
        self.pass(store, catalog, policy, model, &name, last, true)
            .map_err(|halt| halt.why(model))?;
        // A live consumer kept its position at the subscribe of the pass.
        store
            .feed_acknowledge(&text, last)
            .map_err(|e| e.to_string())?;
        let consumers = store.outbox_consumers().map_err(|e| e.to_string())?;
        for row in marks::rows(&consumers)
            .iter()
            .filter(|r| r.catalog == catalog && !policy.models.contains(&r.model))
        {
            row.remove(store).map_err(|e| e.to_string())?;
        }
        let key = (catalog, model.to_owned());
        let status = self.status.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(status
            .lanes
            .get(&key)
            .map(|lane| lane.counts.clone())
            .unwrap_or_default())
    }

    /// The texts that the lane `key` put so far.
    fn texts(&self, key: &(u64, String)) -> u64 {
        let status = self.status.lock().unwrap_or_else(PoisonError::into_inner);
        status.lanes.get(key).map_or(0, |l| l.counts.put)
    }

    /// Tell if the policy of `catalog` in the store still lists `model`
    /// with the fingerprint of `policy`.
    fn holds(
        &self,
        store: &Store,
        catalog: u64,
        policy: &Policy,
        model: &str,
    ) -> Result<bool, Halt> {
        let value = store.kv_get(Flavour::Durable, NAMESPACE, &catalog.to_be_bytes())?;
        Ok(value
            .and_then(|v| Policy::parse(&v).ok())
            .is_some_and(|now| {
                now.fingerprint == policy.fingerprint && now.models.iter().any(|m| m == model)
            }))
    }

    /// Embed and put the live texts at `at` of the keys of `chunk`. With
    /// `walk.skip`, skip a text whose rows have the offsets of its cut and
    /// the encoding of the policy. Without it, a refused text loses its
    /// rows, which can come from another provider. With `walk.copy`, copy
    /// the vector of each passage that the previous delta of its key holds
    /// with the same bytes.
    #[allow(clippy::too_many_arguments)]
    fn follow(
        &mut self,
        store: &Store,
        catalog: u64,
        policy: &Policy,
        model: &str,
        chunk: &[(String, i32)],
        at: Tid,
        walk: &mut Walk,
    ) -> Result<(), Halt> {
        let key = (catalog, model.to_owned());
        let encoding = encoding_of(&policy.encoding);
        let rids: Vec<i32> = chunk.iter().map(|(_, rid)| *rid).collect();
        let types = self.types(catalog, policy, &rids, at)?;
        let mut jobs: Vec<Job> = Vec::new();
        for ((index, rid), portal_type) in chunk.iter().zip(types) {
            if self.stop.load(Ordering::Relaxed) {
                return Err(Halt::Stopped);
            }
            let Some((tid, live)) = store.text_delta_before(Oid(catalog), index, *rid, at)? else {
                // No live text: the vectors of the earlier deltas stay for
                // the reads before the unindex.
                continue;
            };
            let passages = chunk::of_policy(policy, portal_type.as_deref(), &live.text);
            let rows = match store.vectors(Oid(catalog), index, *rid, tid, model) {
                Ok(rows) => rows,
                // A damaged row: the put replaces the rows whole.
                Err(ZoeError::CorruptVector { .. }) => vec![],
                Err(error) => return Err(Halt::Store(error)),
            };
            let same = rows.len() == passages.len()
                && rows.iter().zip(&passages).all(|(row, p)| {
                    row.start as usize == p.start
                        && row.end as usize == p.end
                        && row.components.encoding() == encoding
                });
            if same && (walk.skip || passages.is_empty()) {
                continue;
            }
            let mut vectors = vec![None; passages.len()];
            if walk.copy && !passages.is_empty() {
                let earlier = store.text_delta_before(Oid(catalog), index, *rid, tid)?;
                if let Some((before, old)) = earlier {
                    let rows = store
                        .vectors(Oid(catalog), index, *rid, before, model)
                        .unwrap_or_default();
                    let known: HashMap<&str, Vec<f32>> = rows
                        .iter()
                        .filter(|row| row.components.encoding() == encoding)
                        .filter_map(|row| {
                            let bytes = old.text.get(row.start as usize..row.end as usize)?;
                            Some((bytes, row.components.to_f32()))
                        })
                        .collect();
                    for (slot, p) in vectors.iter_mut().zip(&passages) {
                        if let Some(v) = known.get(&live.text[p.clone()]) {
                            *slot = Some(v.clone());
                        }
                    }
                }
            }
            let copied = vectors.iter().filter(|v| v.is_some()).count() as u64;
            self.show(&key, |lane| lane.counts.copied += copied);
            let missing = vectors.iter().filter(|v| v.is_none()).count();
            jobs.push(Job {
                index: index.clone(),
                rid: *rid,
                tid,
                text: live.text,
                passages,
                vectors,
                missing,
                refused: None,
            });
        }
        // The texts with every vector go first: a copy or a put with no
        // passage needs no call.
        for job in jobs.iter().filter(|job| job.missing == 0) {
            self.put(store, catalog, model, encoding, job, walk)?;
        }
        let wanted: Vec<(usize, usize)> = jobs
            .iter()
            .enumerate()
            .flat_map(|(j, job)| {
                job.vectors
                    .iter()
                    .enumerate()
                    .filter(|(_, v)| v.is_none())
                    .map(move |(p, _)| (j, p))
            })
            .collect();
        if wanted.is_empty() {
            return Ok(());
        }
        let Some(provider) = self.model(model).map(|m| Arc::clone(&m.provider)) else {
            return Err(Halt::Provider(EmbedError::Unavailable(format!(
                "the store has no provider of the model {model}"
            ))));
        };
        let stop = Stop::on(Arc::clone(&self.stop));
        for call in wanted.chunks(provider.max_batch().max(1)) {
            let texts: Vec<&str> = call
                .iter()
                .map(|&(j, p)| &jobs[j].text[jobs[j].passages[p].clone()])
                .collect();
            let outcomes = match provider.embed(Role::Passage, &texts, &stop) {
                Ok(outcomes) => outcomes,
                Err(EmbedError::Stopped) => return Err(Halt::Stopped),
                Err(error) => return Err(Halt::Provider(error)),
            };
            if outcomes.len() != call.len() {
                return Err(Halt::Provider(EmbedError::Invalid(format!(
                    "{} outcomes for {} texts",
                    outcomes.len(),
                    call.len()
                ))));
            }
            let embedded = call.len() as u64;
            self.show(&key, |lane| lane.counts.embedded += embedded);
            let mut ready = BTreeSet::new();
            for (&(j, p), outcome) in call.iter().zip(outcomes) {
                let job = &mut jobs[j];
                match outcome {
                    Ok(vector) => job.vectors[p] = Some(vector),
                    Err(refusal) => {
                        job.refused.get_or_insert(refusal.reason);
                    }
                }
                job.missing -= 1;
                if job.missing == 0 {
                    ready.insert(j);
                }
            }
            // A text goes after the call that gives its last passage.
            for j in ready {
                if let Some(reason) = &jobs[j].refused {
                    let job = &jobs[j];
                    self.config.line(
                        Level::Warn,
                        &format!(
                            "the provider refuses a text: catalog {catalog:#018x}, index {}, \
                             rid {}, tid {:#018x}: {reason}; the text stays pending",
                            job.index, job.rid, job.tid.0
                        ),
                    );
                    self.tally(&key, Tally::Refused);
                    clear(store, catalog, model, encoding, job, walk)?;
                    continue;
                }
                self.put(store, catalog, model, encoding, &jobs[j], walk)?;
            }
        }
        Ok(())
    }

    /// The `portal_type` of each rid of `rids` at `at`, when `policy`
    /// names types.
    fn types(
        &self,
        catalog: u64,
        policy: &Policy,
        rids: &[i32],
        at: Tid,
    ) -> Result<Vec<Option<String>>, Halt> {
        if !policy.has_types() {
            return Ok(vec![None; rids.len()]);
        }
        let Some(types) = &self.config.types else {
            return Err(Halt::Invalid(
                "the policy names types, and the catalog has no mirror".into(),
            ));
        };
        match types(catalog, rids, at.0) {
            Ok(found) if found.len() == rids.len() => Ok(found),
            Ok(_) => Err(Halt::Later),
            Err(Unready::Later) => Err(Halt::Later),
            Err(Unready::NoMirror(why)) => Err(Halt::Invalid(format!(
                "the policy names types, and the catalog has no mirror: {why}"
            ))),
        }
    }

    /// Put the vectors of `job`, count the outcome and hand the put over.
    fn put(
        &mut self,
        store: &Store,
        catalog: u64,
        model: &str,
        encoding: VectorEncoding,
        job: &Job,
        walk: &mut Walk,
    ) -> Result<(), Halt> {
        let key = (catalog, model.to_owned());
        let provider = self.model(model).map_or(0, Model::fingerprint);
        let passages: Vec<Passage<'_>> = job
            .passages
            .iter()
            .zip(&job.vectors)
            .map(|(p, v)| Passage {
                start: p.start as u32,
                end: p.end as u32,
                vector: v.as_deref().unwrap_or_default(),
            })
            .collect();
        walk.begin(store)?;
        let put = store.vector_put(
            Oid(catalog),
            &job.index,
            job.rid,
            job.tid,
            model,
            &passages,
            encoding,
        );
        match put {
            Ok(()) => {
                self.tally(&key, Tally::Put);
                let done = Put {
                    catalog,
                    index: job.index.clone(),
                    rid: job.rid,
                    tid: job.tid.0,
                    model: model.to_owned(),
                    provider,
                };
                if let Some(handed) = &self.config.handed {
                    handed(&done);
                }
            }
            // A pack removed the delta meanwhile: a later delta of the rid
            // holds its live text, and a later step reads it.
            Err(ZoeError::NoDelta { .. }) => self.tally(&key, Tally::Miss),
            Err(ZoeError::InvalidVector(why)) => {
                self.config.line(
                    Level::Warn,
                    &format!(
                        "the store refuses the vectors of a text: catalog {catalog:#018x}, \
                         index {}, rid {}, tid {:#018x}: {why}; the text stays pending",
                        job.index, job.rid, job.tid.0
                    ),
                );
                self.tally(&key, Tally::Refused);
                clear(store, catalog, model, encoding, job, walk)?;
            }
            Err(error) => return Err(Halt::Store(error)),
        }
        if self.stop.load(Ordering::Relaxed) {
            return Err(Halt::Stopped);
        }
        Ok(())
    }
}

/// Count a failed step on `backoff`, write its line at the first one, and
/// set the end of the wait: `config.retry`, doubled after each failed
/// step, at most `config.retry_most`.
fn fail(config: &Config, backoff: &mut Backoff, level: Level, what: &str) {
    if backoff.failures == 0 {
        config.line(level, what);
    }
    backoff.failures = backoff.failures.saturating_add(1);
    let doubled = config
        .retry
        .saturating_mul(1u32 << (backoff.failures - 1).min(16));
    backoff.until = Some(Instant::now() + doubled.min(config.retry_most));
}

/// Remove the vectors of the delta of `job` in a pass with no skip, whose
/// text has no new vectors: the old ones can come from another provider.
fn clear(
    store: &Store,
    catalog: u64,
    model: &str,
    encoding: VectorEncoding,
    job: &Job,
    walk: &mut Walk,
) -> Result<(), Halt> {
    if walk.skip {
        return Ok(());
    }
    walk.begin(store)?;
    match store.vector_put(
        Oid(catalog),
        &job.index,
        job.rid,
        job.tid,
        model,
        &[],
        encoding,
    ) {
        Ok(()) | Err(ZoeError::NoDelta { .. }) => Ok(()),
        Err(error) => Err(Halt::Store(error)),
    }
}

/// The encoding of the components of `name`: `f32`, `f16` or `i8`.
fn encoding_of(name: &str) -> VectorEncoding {
    match name {
        "f32" => VectorEncoding::Float32,
        "i8" => VectorEncoding::Int8,
        _ => VectorEncoding::Float16,
    }
}

/// A key of a namespace and its value.
type Pair = (Vec<u8>, Vec<u8>);

/// Every pair of the durable namespace `name`.
pub(crate) fn scan(store: &Store, name: &str) -> Result<Vec<Pair>, ZoeError> {
    let mut out = Vec::new();
    let mut start: Option<Vec<u8>> = None;
    loop {
        let page = store.kv_scan(Flavour::Durable, name, start.as_deref(), None, KEYS)?;
        let Some((last, _)) = page.last() else {
            return Ok(out);
        };
        let mut next = last.clone();
        next.push(0);
        out.extend(page);
        start = Some(next);
    }
}

/// A key of `text_deltas` just before each key of `catalog`: a clear delta
/// of the index id of one byte 0 at the tid 0, which no commit writes.
fn first_key(catalog: u64) -> TextChange {
    TextChange {
        tid: Tid::ZERO,
        catalog: Oid(catalog),
        index: "\0".into(),
        rid: None,
    }
}

/// The oids of the catalogs that hold text deltas: one seek for each.
fn text_catalogs(store: &Store) -> Result<Vec<u64>, ZoeError> {
    let mut out = Vec::new();
    let mut after: Option<TextChange> = None;
    loop {
        let Some(key) = store.text_keys(after.as_ref(), 1)?.pop() else {
            return Ok(out);
        };
        out.push(key.catalog.0);
        match key.catalog.0.checked_add(1) {
            Some(next) => after = Some(first_key(next)),
            None => return Ok(out),
        }
    }
}

/// Remove the vectors of `catalog` whose model is not in `models` or
/// whose index is not in `indexes`; every vector of the catalog for empty
/// lists. Return the rows that the calls removed.
fn drop_catalog(
    store: &Store,
    catalog: u64,
    models: &[&str],
    indexes: &[&str],
) -> Result<u64, ZoeError> {
    if !store.has_vectors()? {
        return Ok(0);
    }
    let mut rows = 0;
    let mut after: Option<Vec<u8>> = None;
    loop {
        let dropped = store.vector_drop(Oid(catalog), models, indexes, after.as_deref(), DROP)?;
        rows += dropped.rows;
        match dropped.last {
            Some(last) => after = Some(last),
            None => return Ok(rows),
        }
    }
}
