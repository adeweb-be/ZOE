//! Acceptance test of the stop of the index holder (ADR 0073, section 3).
//!
//! - A stop that comes while the thread plans its wait between two steps
//!   ends the thread.
//! - A stop at each moment of the passes that follow a commit ends the
//!   thread.
//!
//! The thread of the holder calls the opener of its store once in each
//! pass, after it reads its stop flag. The opener of the first test puts
//! the stop there: the thread then finds the stop when it plans its wait.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread;
use std::time::{Duration, Instant};

use zoe_core::testing::fresh_dir;
use zoe_core::{Flavour, Oid, Passage, Store, Tid, VectorEncoding};
use zoe_vectors::builtin::Settings;
use zoe_vectors::index::{Holder, HolderConfig, Opener, StoreRef};
use zoe_vectors::policy::NAMESPACE;

mod watch;

use watch::{threads, watchdog};

const CATALOG: u64 = 0x100;
const INDEX: &str = "SearchableText";
const MODEL: &str = "model-a";
const POLICY: &str = r#"{"models": ["model-a"]}"#;

/// The name of the thread of the holder.
const THREAD: &str = "zoe-vectors";

/// The longest wait for the index of a holder.
const WAIT: Duration = Duration::from_secs(120);

/// The longest time of a stop.
const STOP: Duration = Duration::from_secs(30);

/// Commit the policy of the catalog and the texts of `rids`, and put one
/// vector for each text. Return the tid of the texts.
fn fill(store: &Store, rids: std::ops::Range<i32>) -> u64 {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        NAMESPACE,
        &CATALOG.to_be_bytes(),
        POLICY.as_bytes(),
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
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
        let vector = [1.0, rid as f32, 0.5, 0.25];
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
                tid,
                MODEL,
                &passages,
                VectorEncoding::Float32,
            )
            .unwrap();
    }
    tid.0
}

/// The settings of a holder on the store directory `dir`.
fn config(dir: &Path) -> HolderConfig {
    HolderConfig {
        dir: Some(dir.to_owned()),
        settings: Settings {
            graph_rows: 4,
            threads: 2,
        },
        wait: WAIT,
        ..HolderConfig::default()
    }
}

/// Wait until the index of the holder is ready at `tid` or later.
fn ready(holder: &Holder, tid: u64) -> bool {
    holder.wait_for(WAIT, |counts| {
        counts.iter().any(|c| c.state == "ready" && c.tid >= tid)
    })
}

/// Stop the holder in a thread of its own. Fail when the stop does not
/// end within `STOP`.
fn stop_within(holder: &Arc<Holder>, what: &str) {
    let (done, ended) = mpsc::channel::<()>();
    let stopped = Arc::clone(holder);
    thread::Builder::new()
        .name("stop".to_owned())
        .spawn(move || {
            stopped.stop();
            let _ = done.send(());
        })
        .unwrap();
    match ended.recv_timeout(STOP) {
        Ok(()) => {}
        Err(RecvTimeoutError::Timeout) => panic!(
            "{what}: the stop of the holder does not end within {STOP:?}. The process has these \
             threads: {}",
            threads().join(", ")
        ),
        Err(RecvTimeoutError::Disconnected) => panic!("{what}: the stop of the holder panicked"),
    }
}

#[test]
fn a_stop_while_the_thread_plans_its_wait_between_two_steps_ends_the_thread() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-stop-planned");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let tid = fill(&store, 0..8);

    // The opener counts the passes of the thread of the holder. The first
    // pass steps: a commit in it starts the second pass at once. The
    // second pass comes less than the time between two steps after the
    // step, so the thread plans a wait: the stop comes before that.
    let (give, taken) = mpsc::channel::<Weak<Holder>>();
    let taken = Mutex::new(taken);
    let given: OnceLock<Weak<Holder>> = OnceLock::new();
    let passes = AtomicUsize::new(0);
    let (stopped, told) = mpsc::channel::<()>();
    let stopped = Mutex::new(stopped);
    let weak = Arc::downgrade(&store);
    let open: Opener = Arc::new(move || {
        if thread::current().name() == Some(THREAD) {
            let holder = given
                .get_or_init(|| taken.lock().unwrap().recv_timeout(WAIT).unwrap())
                .upgrade();
            match (passes.fetch_add(1, Ordering::SeqCst), holder) {
                (0, Some(holder)) => holder.committed(tid),
                (1, Some(holder)) => {
                    holder.signal_stop();
                    let _ = stopped.lock().unwrap().send(());
                }
                _ => {}
            }
        }
        weak.upgrade().map(|s| s as Arc<dyn StoreRef>)
    });
    let holder = Arc::new(Holder::start(open, tid, config(dir.path())));
    give.send(Arc::downgrade(&holder)).unwrap();
    // The test calls nothing of the holder before the stop: a thread that
    // keeps the lock of the holder would hold the call.
    told.recv_timeout(WAIT)
        .expect("the stop comes in the second pass");
    stop_within(&holder, "a stop before the wait between two steps");
}

#[test]
fn a_stop_at_each_moment_of_the_passes_after_a_commit_ends_the_thread() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-stop-moments");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    let tid = fill(&store, 0..8);
    for round in 0..200u64 {
        let weak = Arc::downgrade(&store);
        let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn StoreRef>));
        let holder = Arc::new(Holder::start(open, tid, config(dir.path())));
        assert!(ready(&holder, tid), "round {round}: the index loads");
        // The commit wakes the thread. The stop comes a little later in
        // each round, from the moment of the commit to 250 microseconds
        // after it.
        holder.committed(tid);
        let until = Instant::now() + Duration::from_micros(round % 50 * 5);
        while Instant::now() < until {
            std::hint::spin_loop();
        }
        stop_within(&holder, &format!("round {round}"));
    }
}
