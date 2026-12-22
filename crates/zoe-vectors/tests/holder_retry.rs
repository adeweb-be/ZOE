//! Acceptance test of an index of the holder that fails or panics (ADR
//! 0073, section 3).
//!
//! - A load of an index of `builtin` that fails starts again after a wait
//!   that doubles, and the index answers with no restart. A load at a
//!   damaged text does not start again.
//! - An index whose step fails keeps its answers and steps again.
//! - A panic of a step shows in the log. It holds no pack, stops no other
//!   index, and the index comes back.
//! - A panic of a pass outside the work on one index stops no index for
//!   good. Meanwhile the indexes answer and hold no pack.
//! - A panic of the build of a graph gives its memory back and lets the
//!   next build start.
//! - A pack that started before the cap of an index, and that ends before a
//!   step reads the deltas, loads the index again.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use tracing::Level;
use zoe_core::testing::{Captured, capture_events, events, fresh_dir};
use zoe_core::{Flavour, Oid, Options, Passage, Store, Tid, VectorEncoding};
use zoe_vectors::builtin::Settings;
use zoe_vectors::index::{
    Hints, Holder, HolderConfig, HolderHooks, IndexCounts, IndexId, IndexState, Opener, Prefilter,
    Query, StoreRef, Want,
};
use zoe_vectors::policy::NAMESPACE;

mod watch;

use watch::watchdog;

const INDEX: &str = "SearchableText";
const MODEL: &str = "model-a";
const POLICY: &str = r#"{"models": ["model-a"]}"#;

/// The name of the thread of the holder.
const THREAD: &str = "zoe-vectors";

/// The longest wait for the index of a holder.
const WAIT: Duration = Duration::from_secs(120);

fn id(catalog: u64) -> IndexId {
    IndexId {
        catalog,
        index: INDEX.to_owned(),
        model: MODEL.to_owned(),
    }
}

/// A new store whose pack keeps the texts of the catalogs of these tests,
/// which no record reaches.
fn open_store(dir: &Path) -> Arc<Store> {
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    Arc::new(Store::open_with(dir, options).unwrap())
}

/// Commit the policy of `catalog`.
fn policy(store: &Store, catalog: u64) {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        NAMESPACE,
        &catalog.to_be_bytes(),
        POLICY.as_bytes(),
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// Commit the texts of `rids` of `catalog`. Return their tid.
fn texts(store: &Store, catalog: u64, rids: std::ops::Range<i32>) -> u64 {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for rid in rids {
        let text = format!("the text of rid {rid}");
        txn.text_set(Oid(catalog), INDEX, rid, "en", &text, before)
            .unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap().0
}

/// The vector of `rid`: a direction of its own.
fn vector(rid: i32) -> [f32; 2] {
    let angle = rid as f32 * 0.1;
    [angle.cos(), angle.sin()]
}

/// Commit the texts of `rids` of `catalog` and put the vector of each one.
/// Return their tid.
fn fill(store: &Store, catalog: u64, rids: std::ops::Range<i32>) -> u64 {
    let tid = texts(store, catalog, rids.clone());
    for rid in rids {
        let vector = vector(rid);
        let passages = [Passage {
            start: 0,
            end: 2,
            vector: &vector,
        }];
        store
            .vector_put(
                Oid(catalog),
                INDEX,
                rid,
                Tid(tid),
                MODEL,
                &passages,
                VectorEncoding::Float32,
            )
            .unwrap();
    }
    tid
}

/// Commit the unindex of `rid` of `catalog`. Return its tid.
fn unindex(store: &Store, catalog: u64, rid: i32) -> u64 {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_unindex(Oid(catalog), INDEX, rid, before).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap().0
}

/// Start a holder on `store` with `hooks`.
fn start(store: &Arc<Store>, dir: &Path, hooks: HolderHooks) -> Holder {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn StoreRef>));
    Holder::start(open, store.last_transaction().0, config(dir, hooks))
}

/// The settings of a holder on the store directory `dir`.
fn config(dir: &Path, hooks: HolderHooks) -> HolderConfig {
    HolderConfig {
        dir: Some(dir.to_owned()),
        settings: Settings {
            graph_rows: 4,
            threads: 2,
        },
        wait: WAIT,
        hooks,
        ..HolderConfig::default()
    }
}

/// Wait until `test` holds for the counts of the index of `catalog`.
fn wait_for(holder: &Holder, catalog: u64, test: impl Fn(&IndexCounts) -> bool) -> bool {
    holder.wait_for(WAIT, |counts| {
        counts.iter().any(|c| c.id == id(catalog) && test(c))
    })
}

/// Wait until the index of `catalog` is ready at `tid` or later.
fn ready(holder: &Holder, catalog: u64, tid: u64) -> bool {
    wait_for(holder, catalog, |c| c.state == "ready" && c.tid >= tid)
}

/// The counts of the index of `catalog` now.
fn counts(holder: &Holder, catalog: u64) -> IndexCounts {
    let all = holder.counts();
    all.into_iter().find(|c| c.id == id(catalog)).unwrap()
}

/// The two rids that are nearest to the vector of `rid` at the snapshot of
/// `tid`, best first.
fn nearest(holder: &Holder, catalog: u64, rid: i32, tid: u64) -> Vec<i32> {
    let answer = holder.search(&Query {
        catalog,
        index: None,
        model: None,
        vector: &vector(rid),
        want: Want { k: 2, passages: 1 },
        prefilter: Prefilter::All,
        hints: Hints::default(),
        before: tid + 1,
    });
    answer.unwrap().hits.iter().map(|h| h.rid).collect()
}

/// The lines of the log on the index of `catalog` that hold `words`.
fn lines(catalog: u64, words: &str) -> Vec<Captured> {
    let catalog = format!("{catalog:#x}");
    events()
        .into_iter()
        .filter(|e| e.fields.get("catalog") == Some(&catalog) && e.message().contains(words))
        .collect()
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
fn a_load_that_fails_starts_again_and_a_load_at_a_damaged_text_does_not() {
    const FAILS: u64 = 0x110;
    const DAMAGED: u64 = 0x111;
    let _watch = watchdog();
    capture_events();
    let dir = fresh_dir("vectors-load-fails");
    let store = open_store(dir.path());
    policy(&store, FAILS);
    policy(&store, DAMAGED);
    // A load reads the text of a rid with no vector: is it pending?
    let damaged = texts(&store, DAMAGED, 0..1);
    let key = zoe_core::testing::text_delta_key(Oid(DAMAGED), INDEX, Some(0), Tid(damaged));
    let mut frame = zoe_core::testing::read_text_frame(&store, &key).unwrap();
    let last = frame.len() - 1;
    frame[last] ^= 0x55;
    zoe_core::testing::write_text_frame(&store, &key, Some(&frame)).unwrap();
    let tid = fill(&store, FAILS, 0..8);

    // The first two loads of `FAILS` fail.
    let opens: Arc<Mutex<Vec<(u64, Instant)>>> = Arc::default();
    let seen = Arc::clone(&opens);
    let holder = start(
        &store,
        dir.path(),
        HolderHooks {
            before_open: Some(Arc::new(move |id: &IndexId| {
                let mut seen = seen.lock().unwrap();
                seen.push((id.catalog, Instant::now()));
                let tries = seen.iter().filter(|(c, _)| *c == FAILS).count();
                if id.catalog == FAILS && tries <= 2 {
                    return Err("a failure of the test".to_owned());
                }
                Ok(())
            })),
            ..HolderHooks::default()
        },
    );
    // The wait after the first two failures takes 3 s.
    assert!(
        wait_for(&holder, FAILS, |c| c.state == "unavailable"),
        "the load fails"
    );
    assert!(
        ready(&holder, FAILS, tid),
        "the index loads again: {:?}",
        holder.state(&id(FAILS))
    );
    assert_eq!(nearest(&holder, FAILS, 3, tid)[0], 3);

    let opens = opens.lock().unwrap().clone();
    let at = |catalog: u64| -> Vec<Instant> {
        opens
            .iter()
            .filter(|(c, _)| *c == catalog)
            .map(|(_, at)| *at)
            .collect()
    };
    let tries = at(FAILS);
    assert_eq!(tries.len(), 3);
    assert!(tries[1] - tries[0] >= Duration::from_secs(1));
    assert!(tries[2] - tries[1] >= Duration::from_secs(2));
    // One line for each failure, with the next try, then one line when the
    // index answers.
    let failures = lines(FAILS, "does not load");
    assert_eq!(failures.len(), 2, "{failures:?}");
    for line in &failures {
        assert_eq!(line.level, Level::WARN);
        assert!(line.message().contains("the next try is in"), "{line:?}");
    }
    assert_eq!(lines(FAILS, "answers again").len(), 1);

    // The index of the damaged text did not load again meanwhile.
    assert_eq!(at(DAMAGED).len(), 1);
    assert!(
        matches!(holder.state(&id(DAMAGED)), Some(IndexState::Unavailable(_))),
        "{:?}",
        holder.state(&id(DAMAGED))
    );
    let failures = lines(DAMAGED, "does not load");
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(!failures[0].message().contains("the next try"));
    holder.stop();
}

#[test]
fn an_index_whose_step_fails_answers_and_steps_again() {
    const CATALOG: u64 = 0x118;
    let _watch = watchdog();
    capture_events();
    let dir = fresh_dir("vectors-step-fails");
    let store = open_store(dir.path());
    policy(&store, CATALOG);
    let t1 = fill(&store, CATALOG, 0..8);
    // Each step fails while `broken` holds.
    let broken = Arc::new(AtomicBool::new(true));
    let fails = Arc::clone(&broken);
    let holder = start(
        &store,
        dir.path(),
        HolderHooks {
            before_advance: Some(Arc::new(move |_: &IndexId| {
                if fails.load(Ordering::SeqCst) {
                    return Err("a failure of the test".to_owned());
                }
                Ok(())
            })),
            ..HolderHooks::default()
        },
    );
    assert!(ready(&holder, CATALOG, t1), "the index loads");
    let t2 = fill(&store, CATALOG, 8..16);
    holder.committed(t2);
    assert!(
        wait_for(&holder, CATALOG, |c| c.state == "stopped" && c.tid == t1),
        "the step fails: {:?}",
        holder.counts()
    );
    assert_eq!(nearest(&holder, CATALOG, 12, t2)[0], 12);
    assert_eq!(nearest(&holder, CATALOG, 3, t2)[0], 3);
    broken.store(false, Ordering::SeqCst);
    assert!(
        ready(&holder, CATALOG, t2),
        "the index steps again: {:?}",
        holder.counts()
    );
    assert_eq!(nearest(&holder, CATALOG, 12, t2)[0], 12);
    let stops = lines(CATALOG, "stops at its tid");
    assert!(!stops.is_empty());
    for line in &stops {
        assert_eq!(line.level, Level::WARN);
        assert!(line.message().contains("the next try is in"), "{line:?}");
    }
    assert_eq!(lines(CATALOG, "steps again").len(), stops.len());
    holder.stop();
}

#[test]
fn a_panic_of_a_step_shows_and_the_index_comes_back() {
    const PANICS: u64 = 0x120;
    const WORKS: u64 = 0x121;
    let _watch = watchdog();
    capture_events();
    let dir = fresh_dir("vectors-step-panics");
    let store = open_store(dir.path());
    policy(&store, PANICS);
    policy(&store, WORKS);
    fill(&store, WORKS, 0..8);
    let t1 = fill(&store, PANICS, 0..8);

    // The first step after `armed` panics, with its upserts in the index.
    // The load after it waits for the gate.
    let gate = Gate::default();
    let _open = OpenOnDrop(gate.clone());
    let armed = Arc::new(AtomicBool::new(false));
    let panicked = Arc::new(AtomicBool::new(false));
    let (reached, loads) = mpsc::channel();
    let reached = Mutex::new(reached);
    let (panics, tells) = (Arc::clone(&armed), Arc::clone(&panicked));
    let (after, hold) = (Arc::clone(&panicked), gate.clone());
    let holder = start(
        &store,
        dir.path(),
        HolderHooks {
            before_advance: Some(Arc::new(move |id: &IndexId| {
                if id.catalog == PANICS && panics.swap(false, Ordering::SeqCst) {
                    tells.store(true, Ordering::SeqCst);
                    panic!("a panic of the test");
                }
                Ok(())
            })),
            before_open: Some(Arc::new(move |id: &IndexId| {
                if id.catalog == PANICS && after.load(Ordering::SeqCst) {
                    let _ = reached.lock().unwrap().send(());
                    hold.pass();
                }
                Ok(())
            })),
            ..HolderHooks::default()
        },
    );
    assert!(ready(&holder, PANICS, t1), "the index loads");
    assert!(ready(&holder, WORKS, t1), "the other index loads");
    armed.store(true, Ordering::SeqCst);
    let t2 = fill(&store, PANICS, 8..16);
    holder.committed(t2);
    loads
        .recv_timeout(WAIT)
        .expect("the index that panicked loads again");
    let shown = lines(PANICS, "panicked");
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert_eq!(shown[0].level, Level::ERROR);
    assert!(shown[0].message().contains("the next try is in"));
    // The other index stepped and answers. The index that panicked holds
    // no pack and no memory.
    assert_eq!(counts(&holder, WORKS).state, "ready");
    assert_eq!(nearest(&holder, WORKS, 3, t2)[0], 3);
    assert_eq!(counts(&holder, PANICS).rids, 0);
    store.pack(Tid(t2)).unwrap();
    assert!(store.pack_watermark().unwrap().0 >= t2);
    gate.open();
    assert!(
        ready(&holder, PANICS, t2),
        "the index comes back: {:?}",
        holder.state(&id(PANICS))
    );
    assert_eq!(nearest(&holder, PANICS, 12, t2)[0], 12);
    assert_eq!(nearest(&holder, PANICS, 3, t2)[0], 3);
    // It steps after the next commit.
    let t3 = fill(&store, PANICS, 16..20);
    holder.committed(t3);
    assert!(ready(&holder, PANICS, t3), "the index steps");
    assert_eq!(nearest(&holder, PANICS, 18, t3)[0], 18);
    holder.stop();
}

#[test]
fn a_panic_of_a_pass_stops_no_index_for_good() {
    const CATALOG: u64 = 0x130;
    let _watch = watchdog();
    capture_events();
    let dir = fresh_dir("vectors-pass-panics");
    let store = open_store(dir.path());
    policy(&store, CATALOG);
    let t1 = fill(&store, CATALOG, 0..8);
    // The thread asks for the store at the start of each pass. The first
    // pass after `armed` panics. The next one waits for the gate.
    let gate = Gate::default();
    let _open = OpenOnDrop(gate.clone());
    let armed = Arc::new(AtomicBool::new(false));
    let panicked = AtomicBool::new(false);
    let (reached, passes) = mpsc::channel();
    let reached = Mutex::new(reached);
    let (panics, hold, weak) = (Arc::clone(&armed), gate.clone(), Arc::downgrade(&store));
    let open: Opener = Arc::new(move || {
        if thread::current().name() == Some(THREAD) {
            if panics.swap(false, Ordering::SeqCst) {
                panicked.store(true, Ordering::SeqCst);
                panic!("a panic of the test");
            }
            if panicked.load(Ordering::SeqCst) {
                let _ = reached.lock().unwrap().send(());
                hold.pass();
            }
        }
        weak.upgrade().map(|s| s as Arc<dyn StoreRef>)
    });
    let holder = Holder::start(open, t1, config(dir.path(), HolderHooks::default()));
    assert!(ready(&holder, CATALOG, t1), "the index loads");
    fill(&store, CATALOG, 8..16);
    let t2 = unindex(&store, CATALOG, 3);
    armed.store(true, Ordering::SeqCst);
    holder.committed(t2);
    passes
        .recv_timeout(WAIT)
        .expect("the thread goes on after the panic");
    // The index stays at its tid and holds no pack. A pack removes the
    // unindex, which the index did not read: a query does not give the rid.
    let stopped = counts(&holder, CATALOG);
    assert_eq!((stopped.state, stopped.tid), ("stopped", t1));
    store.pack(Tid(t2)).unwrap();
    assert!(store.pack_watermark().unwrap().0 >= t2);
    let near = nearest(&holder, CATALOG, 3, t2);
    assert!(!near.contains(&3), "the rid 3 is unindexed: {near:?}");
    gate.open();
    assert!(
        ready(&holder, CATALOG, t2),
        "the index comes back: {:?}",
        holder.counts()
    );
    let near = nearest(&holder, CATALOG, 3, t2);
    assert!(!near.contains(&3), "the rid 3 is unindexed: {near:?}");
    assert_eq!(nearest(&holder, CATALOG, 12, t2)[0], 12);
    let shown: Vec<Captured> = events()
        .into_iter()
        .filter(|e| !e.fields.contains_key("catalog") && e.message().contains("panicked"))
        .collect();
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert_eq!(shown[0].level, Level::ERROR);
    holder.stop();
}

#[test]
fn a_panic_of_a_graph_build_gives_its_memory_back_and_the_next_build_starts() {
    const CATALOG: u64 = 0x140;
    let _watch = watchdog();
    capture_events();
    let dir = fresh_dir("vectors-graph-panics");
    let store = open_store(dir.path());
    policy(&store, CATALOG);
    let tid = fill(&store, CATALOG, 0..16);
    // Each build panics while `broken` holds. The first one waits for the
    // gate.
    let gate = Gate::default();
    let _open = OpenOnDrop(gate.clone());
    let broken = Arc::new(AtomicBool::new(true));
    let (reached, builds) = mpsc::channel();
    let reached = Mutex::new(reached);
    let (panics, hold) = (Arc::clone(&broken), gate.clone());
    let holder = start(
        &store,
        dir.path(),
        HolderHooks {
            before_graph: Some(Arc::new(move |_: &IndexId| {
                let _ = reached.lock().unwrap().send(());
                hold.pass();
                if panics.load(Ordering::SeqCst) {
                    panic!("a panic of the test");
                }
            })),
            ..HolderHooks::default()
        },
    );
    builds.recv_timeout(WAIT).expect("a build starts");
    let during = counts(&holder, CATALOG).bytes;
    gate.open();
    assert!(
        wait_for(&holder, CATALOG, |c| c.bytes < during),
        "the build gives its memory back: {:?}",
        holder.counts()
    );
    assert_eq!(counts(&holder, CATALOG).state, "ready");
    assert_eq!(nearest(&holder, CATALOG, 12, tid)[0], 12);
    broken.store(false, Ordering::SeqCst);
    assert!(
        wait_for(&holder, CATALOG, |c| c.graph_rows == 16),
        "the next build starts and ends: {:?}",
        holder.counts()
    );
    assert_eq!(nearest(&holder, CATALOG, 12, tid)[0], 12);
    let shown = lines(CATALOG, "the build of the graph");
    assert!(!shown.is_empty());
    for line in &shown {
        assert_eq!(line.level, Level::ERROR);
        assert!(line.message().contains("the next try is in"), "{line:?}");
    }
    holder.stop();
}

#[test]
fn a_pack_that_passes_the_cap_before_a_step_loads_the_index_again() {
    const CATALOG: u64 = 0x150;
    let _watch = watchdog();
    let dir = fresh_dir("vectors-step-packed");
    let store = open_store(dir.path());
    policy(&store, CATALOG);
    let t1 = fill(&store, CATALOG, 0..8);
    let t2 = unindex(&store, CATALOG, 3);

    // The pack reads the caps before the index loads at `t1`, then waits
    // for the gate.
    let gate = Gate::default();
    let _open = OpenOnDrop(gate.clone());
    let (reads, caps) = mpsc::channel();
    let pack = {
        let (store, gate) = (Arc::clone(&store), gate.clone());
        thread::spawn(move || {
            store
                .pack_after_caps(Tid(t2), || {
                    reads.send(()).unwrap();
                    gate.pass();
                })
                .unwrap();
        })
    };
    caps.recv_timeout(WAIT).expect("the pack reads the caps");

    // The thread asks for the store at the start of each pass. The first
    // pass after `armed` waits until the test hands the commit `t2` over.
    // The pack ends at the start of the next pass, which steps to `t2`.
    let armed = Arc::new(AtomicBool::new(false));
    let passes = Mutex::new(0);
    let (entered, enters) = mpsc::channel();
    let entered = Mutex::new(entered);
    let handed = Gate::default();
    let _handed = OpenOnDrop(handed.clone());
    let pack = Mutex::new(Some(pack));
    let weak = Arc::downgrade(&store);
    let (when, wait, end) = (Arc::clone(&armed), handed.clone(), gate.clone());
    let open: Opener = Arc::new(move || {
        if thread::current().name() == Some(THREAD) && when.load(Ordering::SeqCst) {
            let mut passes = passes.lock().unwrap();
            *passes += 1;
            if *passes == 1 {
                let _ = entered.lock().unwrap().send(());
                wait.pass();
            } else if let Some(pack) = pack.lock().unwrap().take() {
                end.open();
                pack.join().unwrap();
            }
        }
        weak.upgrade().map(|s| s as Arc<dyn StoreRef>)
    });
    let holder = Holder::start(open, t1, config(dir.path(), HolderHooks::default()));
    assert!(ready(&holder, CATALOG, t1), "the index loads");
    assert_eq!(nearest(&holder, CATALOG, 3, t1)[0], 3);
    armed.store(true, Ordering::SeqCst);
    enters.recv_timeout(WAIT).expect("a pass starts");
    holder.committed(t2);
    handed.open();
    assert!(ready(&holder, CATALOG, t2), "the index loads again");
    assert!(store.pack_watermark().unwrap().0 >= t2);
    let near = nearest(&holder, CATALOG, 3, t2);
    assert!(!near.contains(&3), "the rid 3 is unindexed: {near:?}");
    assert_eq!(counts(&holder, CATALOG).rids, 7);
    holder.stop();
}
