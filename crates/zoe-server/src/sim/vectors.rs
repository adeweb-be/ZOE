//! The follower of the vectors under crashes (ADR 0071, section 6).
//!
//! A run drives one store on a `MemVfs` and the rounds of the follower of
//! its vectors (`zoe_vectors::follower::Engine`) in one thread, with the
//! stub provider. The seed picks the commits of the texts, the rounds of
//! the follower and the crashes: during a commit, during the puts of a step
//! or of a pass, and between two actions. A crash is a power loss: the run
//! opens the store again from an image that keeps the synced writes and a
//! prefix of the writes that no sync covered, in their order, and starts a
//! new follower on it, as a new process does.
//!
//! After each restart, the follower runs until its consumer reaches the
//! last tid. Then the run checks the store:
//!
//! - each live text of the index at the last tid has the vectors of its
//!   cut, each the vector of its passage, unless the provider refuses one
//!   of its passages;
//! - a read of the vectors as of each of the last tids of the store gives
//!   only vectors of texts that are live at that tid, each the vector of
//!   its passage of that text.
//!
//! The store runs on a clock of its own and folds its write-ahead log only
//! when the run closes it, so the same seed gives the same run.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use zoe_core::vfs::MemVfs;
use zoe_core::{Clock, Flavour, Oid, Options, Store, Tid, WriteLog};
use zoe_vectors::chunk::passages;
use zoe_vectors::follower::{Config, Engine, Model};
use zoe_vectors::stub::Stub;
use zoe_vectors::{Outcome, Provider};

use super::rng::Rng;

/// The oid of the catalog of a run.
const CATALOG: u64 = 0x10;

/// The text index of the policy.
const INDEX: &str = "SearchableText";

/// Another text index, which the policy does not name.
const OTHER: &str = "Title";

/// The components of the stub.
const DIMENSION: usize = 16;

/// The rids of the texts.
const RIDS: i32 = 12;

/// The most rounds of a catch-up. A follower that needs more is stuck.
const MOST_ROUNDS: usize = 1_000;

/// The last tids whose reads a check covers.
const CHECKED_TIDS: usize = 24;

/// The words of the texts.
const WORDS: [&str; 16] = [
    "alpha", "bravo", "delta", "gamma", "kappa", "lambda", "sigma", "omega", "theta", "zeta",
    "rho", "tau", "iota", "beta", "epsilon", "upsilon",
];

/// A clock that moves one millisecond at each read, from a fixed time.
#[derive(Default)]
struct StepClock(AtomicU64);

impl Clock for StepClock {
    fn now(&self) -> SystemTime {
        let ms = self.0.fetch_add(1, Ordering::Relaxed);
        UNIX_EPOCH + Duration::from_secs(1_800_000_000) + Duration::from_millis(ms)
    }
}

/// A run of the follower of the vectors under crashes.
#[derive(Clone, Debug)]
pub struct VectorRun {
    seed: u64,
    actions: usize,
    crash: f64,
}

/// What a run did, and what its checks found.
#[derive(Clone, Debug, Default)]
pub struct VectorReport {
    /// The commits that returned.
    pub commits: u64,
    /// The crashes, by where they came.
    pub crashes: u64,
    /// The crashes during the puts of the follower.
    pub crashes_in_puts: u64,
    /// The crashes during a commit.
    pub crashes_in_commits: u64,
    /// The texts that the followers put.
    pub puts: u64,
    /// The tids whose reads the checks covered.
    pub checked_tids: u64,
    /// What the checks found: empty when the store holds.
    pub violations: Vec<String>,
}

/// The state that the hand-over of each put shares with the run: the
/// crash that it can make.
struct Hand {
    rng: Rng,
    vfs: MemVfs,
    chance: f64,
    image: Option<MemVfs>,
    stop: Arc<AtomicBool>,
    puts: u64,
}

impl VectorRun {
    /// A run of `seed`: 120 actions, with a chance of 0.03 of a crash at
    /// each point that can crash.
    pub fn new(seed: u64) -> VectorRun {
        VectorRun {
            seed,
            actions: 120,
            crash: 0.03,
        }
    }

    /// Run `actions` actions.
    #[must_use]
    pub fn actions(mut self, actions: usize) -> VectorRun {
        self.actions = actions;
        self
    }

    /// Crash with the probability `chance` at each point that can crash.
    #[must_use]
    pub fn crash(mut self, chance: f64) -> VectorRun {
        self.crash = chance;
        self
    }

    /// Run the actions, and check the store after each restart and at the
    /// end.
    pub fn run(self) -> VectorReport {
        let mut rng = Rng::new(self.seed);
        let mut report = VectorReport::default();
        let size = 30 + rng.below(90);
        let overlap = rng.below(size / 2 + 1);
        let policy =
            format!(r#"{{"models": ["stub-{DIMENSION}"], "size": {size}, "overlap": {overlap}}}"#);
        let mut vfs = MemVfs::new();
        let mut store = open(&vfs);
        let mut txn = store
            .tpc_begin(b"", b"", b"")
            .expect("a transaction begins");
        let key = CATALOG.to_be_bytes();
        txn.kv_set(Flavour::Durable, "zoe.catalog", &key, b"", None)
            .expect("the registration key stages");
        txn.kv_set(
            Flavour::Durable,
            "zoe.vectors",
            &key,
            policy.as_bytes(),
            None,
        )
        .expect("the policy stages");
        txn.vote().expect("the vote passes");
        txn.finish().expect("the finish passes");
        let hand = Arc::new(Mutex::new(Hand {
            rng: rng.fork(),
            vfs: vfs.clone(),
            chance: self.crash,
            image: None,
            stop: Arc::default(),
            puts: 0,
        }));
        let mut engine = follower(&hand);
        for _ in 0..self.actions {
            let crashed = match rng.below(10) {
                0..=5 => {
                    let image = commit(&store, &vfs, &mut rng, self.crash, &mut report);
                    if image.is_some() {
                        report.crashes_in_commits += 1;
                    }
                    image
                }
                6..=8 => {
                    engine.round(&store, store.last_transaction());
                    let image = lock(&hand).image.take();
                    if image.is_some() {
                        report.crashes_in_puts += 1;
                    }
                    image
                }
                _ => rng.chance(self.crash * 4.0).then(|| crash(&vfs, &mut rng)),
            };
            if let Some(image) = crashed {
                report.crashes += 1;
                drop(engine);
                drop(store);
                vfs = image;
                store = open(&vfs);
                {
                    let mut hand = lock(&hand);
                    hand.vfs = vfs.clone();
                    hand.stop = Arc::default();
                }
                engine = follower(&hand);
                catch_up(&mut engine, &store, &hand, &mut report);
                check(&store, size, overlap, &mut report);
            }
        }
        catch_up(&mut engine, &store, &hand, &mut report);
        check(&store, size, overlap, &mut report);
        report.puts = lock(&hand).puts;
        report
    }
}

/// Lock the state of the hand-over.
fn lock(hand: &Mutex<Hand>) -> std::sync::MutexGuard<'_, Hand> {
    hand.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Open the store of `vfs`, with a write-ahead log that folds only at the
/// close.
fn open(vfs: &MemVfs) -> Store {
    let options = Options {
        write_log: WriteLog {
            fold_bytes: 1 << 40,
            fold_age: Duration::from_secs(1 << 20),
            backlog_bytes: 1 << 41,
            ..WriteLog::default()
        },
        ..Options::default()
    };
    Store::open_full(vfs.clone(), StepClock::default(), options).expect("the store opens")
}

/// The image of a crash now: the synced writes, and a prefix of the others
/// that `rng` picks.
fn crash(vfs: &MemVfs, rng: &mut Rng) -> MemVfs {
    let draw = rng.next_u64();
    vfs.crash_now(|pending| (draw % (pending as u64 + 1)) as usize)
}

/// A new follower of the stub provider. Its hand-over can crash the store
/// after a put, and then stops the round.
fn follower(hand: &Arc<Mutex<Hand>>) -> Engine {
    let stop = Arc::clone(&lock(hand).stop);
    let shared = Arc::clone(hand);
    let config = Config {
        models: vec![Model {
            provider: Arc::new(Stub::new(DIMENSION)),
            identity: String::new(),
            read_identity: None,
        }],
        handed: Some(Arc::new(move |_| {
            let mut hand = lock(&shared);
            hand.puts += 1;
            if hand.image.is_none() {
                let chance = hand.chance;
                if hand.rng.chance(chance) {
                    let image = {
                        let Hand { rng, vfs, .. } = &mut *hand;
                        crash(vfs, rng)
                    };
                    hand.image = Some(image);
                    hand.stop.store(true, Ordering::Relaxed);
                }
            }
        })),
        log: Some(Arc::new(|_, _| {})),
        ..Config::default()
    };
    Engine::new(config, stop)
}

/// Commit 1 to 3 changes of texts: a new text of a rid, an unindex, a text
/// of the other index, or a clear of the policy index. The commit can
/// crash after its vote or after its finish: return the image.
fn commit(
    store: &Store,
    vfs: &MemVfs,
    rng: &mut Rng,
    chance: f64,
    report: &mut VectorReport,
) -> Option<MemVfs> {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store
        .tpc_begin(b"", b"", b"")
        .expect("a transaction begins");
    let mut rids = Vec::new();
    for _ in 0..=rng.below(3) {
        let rid = 1 + rng.below(RIDS as u64) as i32;
        if rids.contains(&rid) {
            continue;
        }
        rids.push(rid);
        let staged = match rng.below(20) {
            0..=2 => txn.text_unindex(Oid(CATALOG), INDEX, rid, before),
            3 => txn.text_set(Oid(CATALOG), OTHER, rid, "en", &words(rng), before),
            4 if rids.len() == 1 && rng.chance(0.2) => txn.text_clear(Oid(CATALOG), INDEX),
            _ => txn.text_set(Oid(CATALOG), INDEX, rid, "en", &words(rng), before),
        };
        staged.expect("the change stages");
    }
    if txn.vote().is_err() {
        return None;
    }
    if rng.chance(chance) {
        let image = crash(vfs, rng);
        drop(txn);
        return Some(image);
    }
    txn.finish().expect("the finish passes");
    report.commits += 1;
    rng.chance(chance).then(|| crash(vfs, rng))
}

/// A text of 3 to 40 words with sentence ends.
fn words(rng: &mut Rng) -> String {
    let n = 3 + rng.below(38);
    let mut text = String::new();
    for i in 0..n {
        if i > 0 {
            text.push(' ');
        }
        text.push_str(WORDS[rng.below(WORDS.len() as u64) as usize]);
        if rng.chance(0.15) {
            text.push('.');
        }
    }
    text
}

/// Run rounds of `engine` until its consumer reaches the last tid. No
/// crash comes meanwhile.
fn catch_up(engine: &mut Engine, store: &Store, hand: &Mutex<Hand>, report: &mut VectorReport) {
    let chance = std::mem::replace(&mut lock(hand).chance, 0.0);
    let last = store.last_transaction();
    let mut reached = false;
    for _ in 0..MOST_ROUNDS {
        engine.round(store, last);
        let counts = engine.counts(store);
        let position = counts
            .catalogs
            .first()
            .and_then(|c| c.models.first())
            .and_then(|m| m.position);
        if position == Some(last.0) {
            reached = true;
            break;
        }
    }
    if !reached {
        report
            .violations
            .push(format!("the follower does not reach the tid {:#x}", last.0));
    }
    lock(hand).chance = chance;
}

/// The vectors that the stub gives the passages of `text`, or `None` when
/// it refuses one.
fn embedded(text: &str, size: u64, overlap: u64) -> Option<Vec<(usize, usize, Vec<f32>)>> {
    let stub = Stub::new(DIMENSION);
    passages(text, size, overlap)
        .into_iter()
        .map(|p| {
            let outcome: Outcome = stub.vector(&text[p.clone()]);
            outcome.ok().map(|v| (p.start, p.end, v))
        })
        .collect()
}

/// Tell if the stored `rows` are the vectors `want`, by their offsets and
/// their directions.
fn same(rows: &[zoe_core::Vector], want: &[(usize, usize, Vec<f32>)]) -> bool {
    rows.len() == want.len()
        && rows.iter().zip(want).all(|(row, (start, end, vector))| {
            let got = row.components.to_f32();
            let dot: f32 = got.iter().zip(vector).map(|(a, b)| a * b).sum();
            row.start as usize == *start && row.end as usize == *end && dot > 0.99
        })
}

/// Check the vectors of the store.
fn check(store: &Store, size: u64, overlap: u64, report: &mut VectorReport) {
    let model = Stub::new(DIMENSION).model().to_owned();
    let last = store.last_transaction();
    let after = Tid(last.0 + 1);
    // Each live text at the last tid has the vectors of its cut.
    for rid in 1..=RIDS {
        let live = store.text_delta_before(Oid(CATALOG), INDEX, rid, after);
        let Ok(Some((tid, text))) = live else {
            continue;
        };
        let rows = store
            .vectors(Oid(CATALOG), INDEX, rid, tid, &model)
            .unwrap_or_default();
        match embedded(&text.text, size, overlap) {
            Some(want) if !same(&rows, &want) => report.violations.push(format!(
                "the live text of rid {rid} at {:#x} has {} rows, not the {} of its cut",
                tid.0,
                rows.len(),
                want.len()
            )),
            None if !rows.is_empty() => report
                .violations
                .push(format!("rid {rid}: a refused text has rows")),
            _ => {}
        }
    }
    // A read as of each tid gives only vectors of the texts live then.
    let mut tids = Vec::new();
    let _ = store.text_changed_each(Tid::ZERO, last, |change| {
        if tids.last() != Some(&change.tid) {
            tids.push(change.tid);
        }
        true
    });
    tids.dedup();
    let skip = tids.len().saturating_sub(CHECKED_TIDS);
    for tid in tids.into_iter().skip(skip) {
        let before = Tid(tid.0 + 1);
        report.checked_tids += 1;
        let read = store.vectors_as_of(Oid(CATALOG), INDEX, &model, before, |live| {
            let text = store
                .text_before(Oid(CATALOG), INDEX, live.rid, before)
                .ok()
                .flatten()
                .map(|t| t.text);
            if text.as_deref() != Some(live.text.as_str()) {
                report.violations.push(format!(
                    "as of {:#x}, rid {} has vectors of a text that is not live",
                    before.0, live.rid
                ));
                return;
            }
            let ok =
                embedded(&live.text, size, overlap).is_some_and(|want| same(&live.vectors, &want));
            if !ok {
                report.violations.push(format!(
                    "as of {:#x}, the vectors of rid {} are not those of its text",
                    before.0, live.rid
                ));
            }
        });
        if let Err(error) = read {
            report
                .violations
                .push(format!("the read as of {:#x} fails: {error}", before.0));
        }
    }
}
