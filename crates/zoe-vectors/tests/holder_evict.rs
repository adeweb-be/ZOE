//! Acceptance test of the eviction of an index of the holder: the index of
//! the first model of a policy takes the memory of the index of another
//! model (ADR 0073, section 4).
//!
//! - A search that found an index before its eviction gives the hits of the
//!   store, or `lag` past the bound of the replaced rids.
//! - An evicted index is unavailable and does not load again after a step.
//!   It loads again after a change of the order of the models.
//! - The file of an evicted index goes after a change of the provider.
//!
//! `vector-memory` holds the index of one model. The vector of a rid has one
//! component of 1, at the axis of the rid.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use roaring::RoaringBitmap;
use zoe_core::testing::fresh_dir;
use zoe_core::{Flavour, Oid, Passage, Store, Tid, VectorEncoding};
use zoe_vectors::builtin::file;
use zoe_vectors::index::holder::MAX_REPLACED;
use zoe_vectors::index::{
    Hints, Holder, HolderConfig, HolderHooks, IndexCounts, IndexId, Opener, Prefilter, Query,
    SearchError, StoreRef, Want, key,
};
use zoe_vectors::policy::{self, NAMESPACE, Policy};

mod watch;

use watch::watchdog;

const CATALOG: u64 = 0x100;
const INDEX: &str = "SearchableText";
const OLD: &str = "model-old";
const NEW: &str = "model-new";

/// The rids of the first commit, and the components of a vector.
const RIDS: i32 = 8;
const DIMENSION: usize = 128;

/// `vector-memory`: the matrix of one index, which takes 1,024 rows at
/// least, and the vectors that the load of the other one reads.
const MEMORY: usize = (1_024 + RIDS as usize) * DIMENSION * 4;

/// The longest wait for the index of a holder.
const WAIT: Duration = Duration::from_secs(120);

/// A policy of the models `models`, the first one answers the queries.
fn policy_of(models: &[&str]) -> String {
    format!(r#"{{"models": {models:?}}}"#)
}

/// Commit a policy of the models `models`. Return its tid.
fn set_policy(store: &Store, models: &[&str]) -> u64 {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        NAMESPACE,
        &CATALOG.to_be_bytes(),
        policy_of(models).as_bytes(),
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap().0
}

/// The vector of `rid`.
fn vector(rid: i32) -> Vec<f32> {
    let mut vector = vec![0.0; DIMENSION];
    vector[rid as usize] = 1.0;
    vector
}

/// Commit the texts of `rids`, and put a vector of each model for each one.
/// Return their tid.
fn fill(store: &Store, rids: std::ops::Range<i32>) -> u64 {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for rid in rids.clone() {
        let text = format!("the text of rid {rid}");
        txn.text_set(Oid(CATALOG), INDEX, rid, "en", &text, before)
            .unwrap();
    }
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    for rid in rids {
        let vector = vector(rid);
        let passages = [Passage {
            start: 0,
            end: 2,
            vector: &vector,
        }];
        for model in [OLD, NEW] {
            store
                .vector_put(
                    Oid(CATALOG),
                    INDEX,
                    rid,
                    tid,
                    model,
                    &passages,
                    VectorEncoding::Float32,
                )
                .unwrap();
        }
    }
    tid.0
}

/// Start a holder on `store` whose memory holds one index.
fn start(store: &Arc<Store>, dir: &Path, hooks: HolderHooks) -> Holder {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn StoreRef>));
    let config = HolderConfig {
        dir: Some(dir.to_owned()),
        memory: MEMORY,
        wait: WAIT,
        hooks,
        ..HolderConfig::default()
    };
    Holder::start(open, store.last_transaction().0, config)
}

/// Wait until `test` holds for the counts of the index of `model`.
fn wait_for(holder: &Holder, model: &str, test: impl Fn(&IndexCounts) -> bool) -> bool {
    holder.wait_for(WAIT, |counts| {
        counts.iter().any(|c| c.id.model == model && test(c))
    })
}

/// Wait until the index of `model` is ready at `tid` or later.
fn ready(holder: &Holder, model: &str, tid: u64) -> bool {
    wait_for(holder, model, |c| c.state == "ready" && c.tid >= tid)
}

/// The state and the rids of the index of `model` now.
fn state(holder: &Holder, model: &str) -> (&'static str, usize) {
    let all = holder.counts();
    let counts = all.iter().find(|c| c.id.model == model).unwrap();
    (counts.state, counts.rids)
}

/// The rids that the index of `model` gives in `prefilter` at the snapshot
/// of `tid`, the nearest to the vector of the rid 3 first.
fn search(
    holder: &Holder,
    model: &str,
    prefilter: Prefilter<'_>,
    tid: u64,
) -> Result<Vec<i32>, SearchError> {
    let answer = holder.search(&Query {
        catalog: CATALOG,
        index: None,
        model: Some(model),
        vector: &vector(3),
        want: Want { k: 20, passages: 1 },
        prefilter,
        hints: Hints::default(),
        before: tid + 1,
    })?;
    Ok(answer.hits.iter().map(|h| h.rid).collect())
}

/// A gate that holds a thread until the test opens it, at most `WAIT`. The
/// drop opens it, so a test that fails holds no thread.
#[derive(Clone, Default)]
struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
    fn pass(&self) {
        let open = self.0.0.lock().unwrap();
        let _ = self.0.1.wait_timeout_while(open, WAIT, |open| !*open);
    }

    fn open(&self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }
}

struct OpenOnDrop(Gate);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

#[test]
fn a_search_that_found_an_index_before_its_eviction_gives_the_hits_of_the_store() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-evict-search");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    set_policy(&store, &[OLD]);
    let t1 = fill(&store, 0..RIDS);
    // Each search after `armed` waits for the gate, with its index found.
    let gate = Gate::default();
    let armed = Arc::new(AtomicBool::new(false));
    let (found, finds) = mpsc::channel();
    let found = Mutex::new(found);
    let (holds, hold) = (Arc::clone(&armed), gate.clone());
    let holder = start(
        &store,
        dir.path(),
        HolderHooks {
            before_search: Some(Arc::new(move |_: &IndexId| {
                if holds.load(Ordering::SeqCst) {
                    let _ = found.lock().unwrap().send(());
                    hold.pass();
                }
            })),
            ..HolderHooks::default()
        },
    );
    assert!(ready(&holder, OLD, t1), "the index loads");
    let all = search(&holder, OLD, Prefilter::All, t1).unwrap();
    assert_eq!((all.len(), all[0]), (RIDS as usize, 3));
    let some: RoaringBitmap = [2, 3, 5].map(key).into_iter().collect();
    let many: RoaringBitmap = (0..=MAX_REPLACED as i32).map(key).collect();
    assert_eq!(
        search(&holder, OLD, Prefilter::Rids(&many), t1).unwrap(),
        all
    );

    armed.store(true, Ordering::SeqCst);
    thread::scope(|scope| {
        let _open = OpenOnDrop(gate.clone());
        let holder = &holder;
        let held = [
            Prefilter::All,
            Prefilter::Rids(&some),
            Prefilter::Rids(&many),
        ]
        .map(|prefilter| scope.spawn(move || search(holder, OLD, prefilter, t1)));
        for _ in &held {
            finds.recv_timeout(WAIT).expect("a search finds the index");
        }
        // The index of the new model takes the memory of the other one.
        let t2 = set_policy(&store, &[NEW, OLD]);
        holder.committed(t2);
        assert!(ready(holder, NEW, t2), "{:?}", holder.counts());
        assert_eq!(state(holder, OLD), ("unavailable", 0));
        gate.open();
        let [every, filtered, lag] = held.map(|search| search.join().unwrap());
        assert_eq!(every.unwrap(), all, "each hit of the store");
        let mut filtered = filtered.unwrap();
        assert_eq!(filtered[0], 3);
        filtered.sort_unstable();
        assert_eq!(filtered, [2, 3, 5]);
        assert!(matches!(lag, Err(SearchError::Lag(_))), "{lag:?}");
    });
    holder.stop();
}

#[test]
fn an_evicted_index_loads_again_after_a_change_of_the_order_alone() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-evict-steps");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    set_policy(&store, &[OLD]);
    let t1 = fill(&store, 0..RIDS);
    let opens: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = Arc::clone(&opens);
    let holder = start(
        &store,
        dir.path(),
        HolderHooks {
            before_open: Some(Arc::new(move |id: &IndexId| {
                seen.lock().unwrap().push(id.model.clone());
                Ok(())
            })),
            ..HolderHooks::default()
        },
    );
    assert!(ready(&holder, OLD, t1), "the index loads");
    let t2 = set_policy(&store, &[NEW, OLD]);
    holder.committed(t2);
    assert!(ready(&holder, NEW, t2), "{:?}", holder.counts());
    // The steps of the index that has the memory load no other index.
    for rid in RIDS..RIDS + 3 {
        let tid = fill(&store, rid..rid + 1);
        holder.committed(tid);
        assert!(ready(&holder, NEW, tid), "{:?}", holder.counts());
    }
    assert_eq!(state(&holder, OLD), ("unavailable", 0));
    let last = store.last_transaction().0;
    let answer = search(&holder, OLD, Prefilter::All, last);
    assert!(
        matches!(answer, Err(SearchError::Unavailable(_))),
        "{answer:?}"
    );
    assert_eq!(*opens.lock().unwrap(), [OLD, NEW, NEW]);

    // The operator puts the old model first again.
    let t3 = set_policy(&store, &[OLD, NEW]);
    holder.committed(t3);
    assert!(ready(&holder, OLD, t3), "{:?}", holder.counts());
    let all = search(&holder, OLD, Prefilter::All, t3).unwrap();
    assert_eq!((all.len(), all[0]), (RIDS as usize + 3, 3));
    assert_eq!(state(&holder, NEW), ("unavailable", 0));
    assert_eq!(*opens.lock().unwrap(), [OLD, NEW, NEW, OLD, OLD]);
    holder.stop();
}

#[test]
fn the_file_of_an_evicted_index_goes_after_a_change_of_the_provider() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-evict-provider");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    set_policy(&store, &[OLD]);
    let fingerprint = Policy::parse(policy_of(&[OLD]).as_bytes())
        .unwrap()
        .fingerprint;
    let consumer = |provider| policy::consumer_of(CATALOG, OLD, fingerprint, provider);
    store.feed_subscribe(&consumer(1), None).unwrap();
    let t1 = fill(&store, 0..RIDS);
    let holder = start(&store, dir.path(), HolderHooks::default());
    assert!(ready(&holder, OLD, t1), "the index loads");
    holder.stop();
    let path = file::path(dir.path(), CATALOG, INDEX, OLD);
    assert!(path.exists(), "the clean close writes the file");

    let holder = start(&store, dir.path(), HolderHooks::default());
    assert!(ready(&holder, OLD, t1), "the index loads its file");
    let t2 = set_policy(&store, &[NEW, OLD]);
    holder.committed(t2);
    assert!(ready(&holder, NEW, t2), "{:?}", holder.counts());
    assert_eq!(state(&holder, OLD), ("unavailable", 0));
    assert!(path.exists(), "the eviction keeps the file");
    // The pass of another provider ends: the store holds its vectors.
    store.feed_unsubscribe(&consumer(1)).unwrap();
    store.feed_subscribe(&consumer(2), None).unwrap();
    assert!(
        holder.wait_for(WAIT, |_| !path.exists()),
        "the file holds vectors of the first provider"
    );
    holder.stop();
}
