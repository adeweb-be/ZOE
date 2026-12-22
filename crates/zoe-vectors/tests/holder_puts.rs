//! Acceptance test of the hand-over of the puts to the index holder (ADR
//! 0073, section 3): a vector index holds each text that has vectors in the
//! store.
//!
//! - A put during a load of an index comes after the load read the vectors.
//! - A crash falls between a put and its hand-over, with a backend outside
//!   the process.
//! - A put comes while the index is stopped at its tid: a put of a pending
//!   text, and a put of a new cut.
//! - The last puts of a pass with a new cut wait in the queue while its
//!   consumer is live already. The holder read the new policy before the
//!   puts, or not yet.
//! - A put of another provider drops the index, and the backend outside the
//!   process does not drop its vectors. The process ends before the load
//!   after the pass.
//!
//! Each text is one passage. The vectors are directions in the plane, so a
//! search with the vector of a put gives its text the score 1.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use zoe_core::testing::fresh_dir;
use zoe_core::{Flavour, Oid, Passage, Store, Tid, VectorEncoding};
use zoe_vectors::builtin::{Builtin, Settings, Way};
use zoe_vectors::index::external::{External, Head, LabelsOf};
use zoe_vectors::index::{
    Hints, Hit, Holder, HolderConfig, HolderHooks, IndexCounts, IndexError, IndexId, Opener,
    Prefilter, Put, Query, StoreRef, Text, VectorIndex, Want,
};
use zoe_vectors::policy::{self, NAMESPACE, Policy};

mod watch;

use watch::watchdog;

const CATALOG: u64 = 0x100;
const INDEX: &str = "SearchableText";
const MODEL: &str = "model-a";
const POLICY: &str = r#"{"models": ["model-a"]}"#;
/// A policy with another cut, so with another fingerprint.
const RECUT: &str = r#"{"models": ["model-a"], "size": 500}"#;

/// The fingerprints of two providers of the model.
const OLD: u32 = 1;
const NEW: u32 = 2;

/// The longest wait for the holder.
const WAIT: Duration = Duration::from_secs(120);

/// Commit one key of the namespace `namespace`. Return the tid.
fn commit(store: &Store, namespace: &str, value: &str) -> u64 {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        namespace,
        &CATALOG.to_be_bytes(),
        value.as_bytes(),
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap().0
}

/// Commit the texts of `rids`. Return their tid.
fn texts(store: &Store, rids: std::ops::RangeInclusive<i32>) -> u64 {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for rid in rids {
        let text = format!("the text of rid {rid}");
        txn.text_set(Oid(CATALOG), INDEX, rid, "en", &text, before)
            .unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap().0
}

/// Give the follower its consumer for `json`, as at the end of its pass.
fn pass_ended(store: &Store, json: &str) {
    let fingerprint = Policy::parse(json.as_bytes()).unwrap().fingerprint;
    let consumer = policy::consumer(CATALOG, MODEL, fingerprint);
    store.feed_subscribe(&consumer, None).unwrap();
}

/// The consumer of the follower for `POLICY` and the provider `provider`.
fn consumer_of(provider: u32) -> String {
    let fingerprint = Policy::parse(POLICY.as_bytes()).unwrap().fingerprint;
    policy::consumer_of(CATALOG, MODEL, fingerprint, provider)
}

/// The vector of `rid` in the cut of `POLICY`.
fn vector(rid: i32) -> [f32; 2] {
    let angle = rid as f32 * 0.1;
    [angle.cos(), angle.sin()]
}

/// The vector of `rid` in the cut of `RECUT`: far from each `vector`.
fn recut(rid: i32) -> [f32; 2] {
    let [x, y] = vector(rid);
    [-x, -y]
}

/// Put `vector` as the vectors of the text of `rid` at `tid`. Return the
/// put, as the follower hands it over.
fn put(store: &Store, rid: i32, tid: u64, vector: [f32; 2]) -> Put {
    let passages = [Passage {
        start: 0,
        end: 2,
        vector: &vector,
    }];
    store
        .vector_put(
            Oid(CATALOG),
            INDEX,
            rid,
            Tid(tid),
            MODEL,
            &passages,
            VectorEncoding::Float32,
        )
        .unwrap();
    Put {
        catalog: CATALOG,
        index: INDEX.to_owned(),
        rid,
        tid,
        model: MODEL.to_owned(),
        provider: 0,
    }
}

/// A new store with the policy `POLICY`, whose pass ended.
fn open_store(dir: &Path) -> Arc<Store> {
    let store = Arc::new(Store::open(dir).unwrap());
    commit(&store, NAMESPACE, POLICY);
    pass_ended(&store, POLICY);
    store
}

/// Start a holder on `store`. `outside` is its backend outside the process.
fn start(
    store: &Arc<Store>,
    dir: &Path,
    hooks: HolderHooks,
    outside: Option<&Arc<Outside>>,
) -> Holder {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn StoreRef>));
    let external = outside.map(|outside| {
        let outside = Arc::clone(outside);
        Arc::new(move |_: &IndexId, _: LabelsOf| Arc::clone(&outside) as Arc<dyn External>) as _
    });
    let config = HolderConfig {
        dir: Some(dir.to_owned()),
        wait: WAIT,
        external,
        hooks,
        ..HolderConfig::default()
    };
    Holder::start(open, store.last_transaction().0, config)
}

/// Wait until `test` holds for the counts of the index.
fn wait_for(holder: &Holder, what: &str, test: impl Fn(&IndexCounts) -> bool) {
    assert!(
        holder.wait_for(WAIT, |counts| counts.iter().any(&test)),
        "{what}: {:?}",
        holder.counts()
    );
}

/// Wait until a search with `vector` gives `rid` the score 1, with no
/// pending text.
fn wait_hit(store: &Store, holder: &Holder, rid: i32, vector: [f32; 2], what: &str) {
    let deadline = Instant::now() + WAIT;
    loop {
        let answer = holder
            .search(&Query {
                catalog: CATALOG,
                index: None,
                model: None,
                vector: &vector,
                want: Want { k: 1, passages: 1 },
                prefilter: Prefilter::All,
                hints: Hints::default(),
                before: store.last_transaction().0 + 1,
            })
            .unwrap();
        let found = answer.hits.iter().any(|h| h.rid == rid && h.score > 0.9999);
        if found && answer.pending == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "{what}, rid {rid}: {answer:?}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// What a test does in the load of an `Outside`.
type InLoad = Box<dyn FnOnce() + Send>;

/// A backend outside the process that keeps its vectors in memory.
struct Outside {
    index: Builtin,
    target: AtomicU64,
    /// Runs once, at the end of the first load: after the holder read the
    /// vectors of the store, and before it reads the pending keys.
    in_load: Mutex<Option<InLoad>>,
    /// While true, the backend does not drop its vectors.
    keeps: AtomicBool,
    /// The drops that the backend made: one at the start of each load.
    drops: AtomicUsize,
}

impl Outside {
    fn new(in_load: Option<InLoad>) -> Arc<Outside> {
        Arc::new(Outside {
            index: Builtin::new(Settings::default()),
            target: AtomicU64::new(0),
            in_load: Mutex::new(in_load),
            keeps: AtomicBool::new(false),
            drops: AtomicUsize::new(0),
        })
    }
}

impl VectorIndex for Outside {
    fn backend(&self) -> &'static str {
        "outside"
    }

    fn state(&self) -> Option<(u64, u64)> {
        self.index.state()
    }

    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError> {
        self.index.upsert(texts)
    }

    fn delete(&self, rids: &[i32]) -> Result<(), IndexError> {
        self.index.delete(rids)
    }

    fn advance(&self, tid: u64, fingerprint: u64) -> Result<(), IndexError> {
        let in_load = self.in_load.lock().unwrap().take();
        if let Some(run) = in_load {
            run();
        }
        self.index.advance(tid, fingerprint)
    }

    fn search(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        hints: &Hints<'_>,
    ) -> Result<Vec<Hit>, IndexError> {
        self.index.search(vector, want, prefilter, hints)
    }

    fn rebuild(
        &self,
        texts: &mut dyn Iterator<Item = Text>,
        tid: u64,
        fingerprint: u64,
    ) -> Result<(), IndexError> {
        if self.keeps.load(Ordering::SeqCst) {
            return Err(IndexError::Unavailable("a failure of the test".to_owned()));
        }
        self.drops.fetch_add(1, Ordering::SeqCst);
        self.index.rebuild(texts, tid, fingerprint)
    }

    fn len(&self) -> usize {
        self.index.len()
    }
}

impl External for Outside {
    fn open(&self) -> Result<Option<Head>, IndexError> {
        let whole = self.index.state().filter(|(tid, _)| *tid > 0);
        Ok(whole.map(|(tid, fingerprint)| Head {
            tid,
            target: self.target.load(Ordering::SeqCst).max(tid),
            fingerprint,
            model: MODEL.to_owned(),
            dimension: 2,
        }))
    }

    fn stepping(&self, target: u64) -> Result<(), IndexError> {
        self.target.store(target, Ordering::SeqCst);
        Ok(())
    }

    fn relabel(&self, _: &[i32]) -> Result<(), IndexError> {
        Ok(())
    }

    fn search_way(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        _: &Hints<'_>,
    ) -> Result<(Vec<Hit>, Way), IndexError> {
        self.index.search_way(vector, want, prefilter)
    }

    fn rids(&self) -> Vec<i32> {
        self.index.rids()
    }

    fn tid_of(&self, rid: i32) -> Option<u64> {
        self.index.tid_of(rid)
    }
}

#[test]
fn a_put_during_a_load_is_in_the_index() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-put-in-load");
    let store = open_store(dir.path());
    let t1 = texts(&store, 1..=3);
    put(&store, 1, t1, vector(1));
    put(&store, 2, t1, vector(2));
    let (told, puts) = mpsc::channel();
    let late = Arc::clone(&store);
    let outside = Outside::new(Some(Box::new(move || {
        told.send(put(&late, 3, t1, vector(3))).unwrap();
    })));
    let holder = start(&store, dir.path(), HolderHooks::default(), Some(&outside));
    // The follower hands the put over after its write.
    holder.handed(puts.recv_timeout(WAIT).unwrap());
    wait_hit(&store, &holder, 3, vector(3), "the put during the load");
    holder.stop();
}

#[test]
fn a_put_whose_hand_over_a_crash_lost_is_in_the_index_after_the_next_open() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-put-crash");
    let store = open_store(dir.path());
    let t1 = texts(&store, 1..=3);
    put(&store, 1, t1, vector(1));
    put(&store, 2, t1, vector(2));
    let outside = Outside::new(None);
    let holder = start(&store, dir.path(), HolderHooks::default(), Some(&outside));
    wait_for(&holder, "one text is pending", |c| {
        c.state == "ready" && c.tid >= t1 && c.pending == 1
    });
    holder.stop();
    // The process ends between the put and its hand-over.
    put(&store, 3, t1, vector(3));
    let holder = start(&store, dir.path(), HolderHooks::default(), Some(&outside));
    wait_hit(&store, &holder, 3, vector(3), "the put of the crash");
    assert_eq!(outside.len(), 3, "the backend holds each text");
    holder.stop();
}

/// An index of the holder whose steps fail while `broken` holds.
struct Failing {
    broken: Arc<AtomicBool>,
    failures: Arc<AtomicUsize>,
}

impl Failing {
    fn new() -> (Failing, HolderHooks) {
        let failing = Failing {
            broken: Arc::new(AtomicBool::new(false)),
            failures: Arc::new(AtomicUsize::new(0)),
        };
        let broken = Arc::clone(&failing.broken);
        let failures = Arc::clone(&failing.failures);
        let hooks = HolderHooks {
            before_advance: Some(Arc::new(move |_: &IndexId| {
                if broken.load(Ordering::SeqCst) {
                    failures.fetch_add(1, Ordering::SeqCst);
                    return Err("a failure of the test".to_owned());
                }
                Ok(())
            })),
            ..HolderHooks::default()
        };
        (failing, hooks)
    }

    /// Wait until the thread tried the index again: a step fails again, or
    /// the index is at `tid`. The thread drains the queue at the end of each
    /// pass, so it takes the puts of the test before it tries once more.
    fn tried_again(&self, holder: &Holder, tid: u64) {
        let before = self.failures.load(Ordering::SeqCst);
        wait_for(holder, "the next try", |c| {
            c.tid >= tid || self.failures.load(Ordering::SeqCst) > before
        });
    }
}

#[test]
fn a_put_of_a_pending_text_while_the_index_is_stopped_is_in_the_index() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-put-stopped");
    let store = open_store(dir.path());
    let t1 = texts(&store, 1..=3);
    put(&store, 1, t1, vector(1));
    put(&store, 2, t1, vector(2));
    let (failing, hooks) = Failing::new();
    let holder = start(&store, dir.path(), hooks, None);
    wait_for(&holder, "one text is pending", |c| {
        c.state == "ready" && c.tid >= t1 && c.pending == 1
    });

    failing.broken.store(true, Ordering::SeqCst);
    let t2 = commit(&store, "test.other", "");
    holder.committed(t2);
    wait_for(&holder, "the index stops", |c| c.state == "stopped");
    holder.handed(put(&store, 3, t1, vector(3)));
    failing.tried_again(&holder, t2);
    failing.broken.store(false, Ordering::SeqCst);
    wait_for(&holder, "the index steps again", |c| {
        c.state == "ready" && c.tid >= t2
    });
    wait_hit(&store, &holder, 3, vector(3), "the put during the stop");
    holder.stop();
}

#[test]
fn a_put_of_a_new_cut_while_the_index_is_stopped_is_in_the_index() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-recut-stopped");
    let store = open_store(dir.path());
    let t1 = texts(&store, 1..=3);
    for rid in 1..=3 {
        put(&store, rid, t1, vector(rid));
    }
    let (failing, hooks) = Failing::new();
    let holder = start(&store, dir.path(), hooks, None);
    wait_hit(&store, &holder, 3, vector(3), "the first cut");

    failing.broken.store(true, Ordering::SeqCst);
    let t2 = commit(&store, NAMESPACE, RECUT);
    holder.committed(t2);
    wait_for(&holder, "the index stops", |c| c.state == "stopped");
    for rid in 1..=3 {
        holder.handed(put(&store, rid, t1, recut(rid)));
    }
    pass_ended(&store, RECUT);
    failing.tried_again(&holder, t2);
    failing.broken.store(false, Ordering::SeqCst);
    wait_for(&holder, "the index steps again", |c| {
        c.state == "ready" && c.tid >= t2
    });
    for rid in 1..=3 {
        wait_hit(&store, &holder, rid, recut(rid), "the new cut");
    }
    holder.stop();
}

#[test]
fn the_last_puts_of_a_pass_with_a_new_cut_are_in_the_index() {
    let _watch = watchdog();
    for read_before in [true, false] {
        let what = format!("the policy read before the puts: {read_before}");
        let dir = fresh_dir("vectors-recut-last");
        let store = open_store(dir.path());
        let t1 = texts(&store, 1..=3);
        for rid in 1..=3 {
            put(&store, rid, t1, vector(rid));
        }
        // The first step from here on waits before the index takes its tid.
        // The drop of `open` lets it go too, so a test that fails holds no
        // thread.
        let (reached, step) = mpsc::channel();
        let (open, opened) = mpsc::channel::<()>();
        let gate = Mutex::new(Some((reached, opened)));
        let armed = Arc::new(AtomicBool::new(false));
        let on = Arc::clone(&armed);
        let hooks = HolderHooks {
            before_advance: Some(Arc::new(move |_: &IndexId| {
                if on.load(Ordering::SeqCst)
                    && let Some((reached, opened)) = gate.lock().unwrap().take()
                {
                    let _ = reached.send(());
                    let _ = opened.recv_timeout(WAIT);
                }
                Ok(())
            })),
            ..HolderHooks::default()
        };
        let holder = start(&store, dir.path(), hooks, None);
        wait_hit(&store, &holder, 3, vector(3), &what);

        armed.store(true, Ordering::SeqCst);
        let tid = if read_before {
            commit(&store, NAMESPACE, RECUT)
        } else {
            commit(&store, "test.other", "")
        };
        holder.committed(tid);
        step.recv_timeout(WAIT).unwrap();
        if !read_before {
            holder.committed(commit(&store, NAMESPACE, RECUT));
        }
        for rid in 1..=3 {
            holder.handed(put(&store, rid, t1, recut(rid)));
        }
        pass_ended(&store, RECUT);
        drop(open);
        for rid in 1..=3 {
            wait_hit(&store, &holder, rid, recut(rid), &what);
        }
        holder.stop();
    }
}

#[test]
fn a_backend_whose_drop_failed_gives_the_vectors_of_the_new_provider_alone() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-drop-fails");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    commit(&store, NAMESPACE, POLICY);
    let t1 = texts(&store, 1..=3);
    for rid in 1..=3 {
        put(&store, rid, t1, vector(rid));
    }
    store.feed_subscribe(&consumer_of(OLD), None).unwrap();
    let outside = Outside::new(None);
    let holder = start(&store, dir.path(), HolderHooks::default(), Some(&outside));
    wait_hit(&store, &holder, 3, vector(3), "the old provider");

    // `recut` gives the vectors of the new provider.
    outside.keeps.store(true, Ordering::SeqCst);
    holder.handed(Put {
        provider: NEW,
        ..put(&store, 1, t1, recut(1))
    });
    wait_for(&holder, "the drop", |c| c.state == "dropped");
    holder.stop();
    assert_eq!(outside.len(), 3, "the backend keeps the old vectors");
    for rid in 2..=3 {
        put(&store, rid, t1, recut(rid));
    }
    store.feed_subscribe(&consumer_of(NEW), None).unwrap();
    store.feed_unsubscribe(&consumer_of(OLD)).unwrap();

    outside.keeps.store(false, Ordering::SeqCst);
    let holder = start(&store, dir.path(), HolderHooks::default(), Some(&outside));
    for rid in 1..=3 {
        wait_hit(&store, &holder, rid, recut(rid), "the new provider");
    }
    assert_eq!(outside.len(), 3);
    holder.stop();

    // The next open takes the vectors of the backend, with no load.
    let drops = outside.drops.load(Ordering::SeqCst);
    let holder = start(&store, dir.path(), HolderHooks::default(), Some(&outside));
    wait_hit(&store, &holder, 3, recut(3), "the next open");
    holder.stop();
    assert_eq!(outside.drops.load(Ordering::SeqCst), drops);
}
