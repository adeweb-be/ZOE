//! Acceptance test of a text index that fails or panics (ADR 0060, section
//! 10).
//!
//! - A commit of the index that fails opens the index again with no
//!   restart.
//! - A rebuild that fails starts again after a wait that doubles. An index
//!   that a damaged delta stopped does not.
//! - A panic of the work on one index stops this index alone. The index
//!   holds no pack while it waits, then comes back.
//! - A panic of a pass outside the work on one index stops no index for
//!   good.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use zoe_catalog::testing::{self, TextOp};
use zoe_catalog::text::clause;
use zoe_catalog::text::{
    CatalogSettings, IndexSettings, TextConfig, TextError, TextErrorKind, TextState, engine, index,
};
use zoe_catalog::{Config, Hooks, Mirrors, Opener, Reads, Wire};
use zoe_core::testing::{Captured, capture_events, events, fresh_dir};
use zoe_core::{Oid, Options, Store, Tid};

const WAIT: Duration = Duration::from_secs(60);

/// Commit `ops` of `catalog`. Return the tid.
fn commit(store: &Store, catalog: u64, ops: &[TextOp<'_>]) -> u64 {
    testing::commit_text(store, catalog, ops, None, false).unwrap()
}

/// Commit the registration and the settings of `catalog`.
fn register(store: &Store, catalog: u64) {
    let mut settings = CatalogSettings::default();
    settings
        .indexes
        .insert("Title".into(), IndexSettings::enhanced(&["en"]));
    testing::commit_text(store, catalog, &[], Some(&settings), true).unwrap();
}

/// The delta that gives `rid` the text `kalo`.
fn set(rid: i32) -> TextOp<'static> {
    TextOp::Set {
        index: "Title",
        rid,
        language: "en",
        text: "kalo",
    }
}

/// Start the mirrors of `store`, with its text indexes in `dir`.
fn start(store: &Arc<Store>, dir: &Path, hooks: Hooks) -> Mirrors {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
    let config = Config {
        wait: Duration::from_millis(300),
        hooks,
        text: TextConfig {
            dir: Some(dir.to_owned()),
            read_only: false,
        },
        ..Config::default()
    };
    Mirrors::start(open, store.last_transaction().0, config)
}

/// Wait until the index of `catalog` holds the deltas up to `tid`.
fn ready_at(mirrors: &Mirrors, catalog: u64, tid: u64) {
    let texts = mirrors.texts().expect("the text indexes");
    assert!(
        texts.wait_for(catalog, WAIT, |c| c
            .is_some_and(|c| c.ready && c.tid >= tid)),
        "the index of {catalog:#x} reaches {tid:#x}: {:?}, {:?}",
        texts.state(catalog),
        texts.counts()
    );
}

/// The rids of `kalo` in `catalog` at the last tid, or the failure.
fn rids(mirrors: &Mirrors, store: &Store, catalog: u64) -> Result<Vec<i32>, TextError> {
    let s = |v: &str| Wire::Str(v.into());
    let map =
        |items: Vec<(&str, Wire)>| Wire::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect());
    let atom = map(vec![("n", s("atom")), ("w", Wire::Array(vec![s("kalo")]))]);
    let clause = map(vec![
        ("i", s("Title")),
        ("q", atom),
        ("lg", Wire::Nil),
        ("cl", Wire::Array(vec![])),
        ("st", Wire::Array(vec![])),
        ("set", Wire::Nil),
    ]);
    let now = store.last_transaction().0 + 1;
    let hits: Result<clause::TextHits, TextError> =
        engine::text_query(mirrors.texts(), store, catalog, now, &clause, &Wire::Nil)
            .expect("a clause of the form");
    hits.map(|hits| {
        let mut rids = hits.rids;
        rids.sort_unstable();
        rids
    })
}

/// The lines of the log that name `catalog` and hold `words`.
fn lines(catalog: u64, words: &str) -> Vec<Captured> {
    let catalog = format!("{catalog:#x}");
    events()
        .into_iter()
        .filter(|e| e.message().contains(&catalog) && e.message().contains(words))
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
fn a_commit_that_fails_opens_the_index_again_with_no_restart() {
    const CATALOG: u64 = 0x110;
    capture_events();
    let dir = fresh_dir("text-retry-commit");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    register(&store, CATALOG);
    let t1 = commit(&store, CATALOG, &[set(1)]);
    // The writer loses its directory just before a commit, once: the
    // commit fails, as on a disk that fails. The rebuild after it waits
    // for the gate.
    let gate = Gate::default();
    let _open = OpenOnDrop(gate.clone());
    let broken = Arc::new(AtomicBool::new(false));
    let failed = Arc::new(AtomicBool::new(false));
    let (reached, builds) = mpsc::channel();
    let reached = Mutex::new(reached);
    let (breaks, tells) = (Arc::clone(&broken), Arc::clone(&failed));
    let (after, hold) = (Arc::clone(&failed), gate.clone());
    let folder = index::directory(dir.path(), CATALOG);
    let mirrors = start(
        &store,
        dir.path(),
        Hooks {
            before_text_check: Some(Arc::new(move |_| {
                if breaks.swap(false, Ordering::SeqCst) {
                    tells.store(true, Ordering::SeqCst);
                    std::fs::remove_dir_all(&folder).unwrap();
                }
            })),
            before_text_build: Some(Arc::new(move |_| {
                if after.load(Ordering::SeqCst) {
                    let _ = reached.lock().unwrap().send(());
                    hold.pass();
                }
            })),
            ..Hooks::default()
        },
    );
    ready_at(&mirrors, CATALOG, t1);
    broken.store(true, Ordering::SeqCst);
    let t2 = commit(&store, CATALOG, &[set(2)]);
    mirrors.committed(t2);
    builds
        .recv_timeout(WAIT)
        .expect("the index opens again and finds no directory");
    let e = rids(&mirrors, &store, CATALOG).unwrap_err();
    assert_eq!(e.kind, TextErrorKind::Unavailable, "{}", e.why);
    gate.open();
    ready_at(&mirrors, CATALOG, t2);
    assert_eq!(rids(&mirrors, &store, CATALOG).unwrap(), vec![1, 2]);
    // One line for the failure, with the next try, and one for the index
    // that answers.
    let stops = lines(CATALOG, "stops");
    assert_eq!(stops.len(), 1, "{stops:?}");
    assert!(stops[0].message().contains("the next try is in"));
    let answers = Instant::now() + WAIT;
    while lines(CATALOG, "answers again").is_empty() {
        assert!(Instant::now() < answers, "the log tells that it answers");
        std::thread::sleep(Duration::from_millis(5));
    }
    // The index follows the commits again.
    let t3 = commit(&store, CATALOG, &[set(3)]);
    mirrors.committed(t3);
    ready_at(&mirrors, CATALOG, t3);
    assert_eq!(rids(&mirrors, &store, CATALOG).unwrap(), vec![1, 2, 3]);
    mirrors.stop();
}

#[test]
fn a_rebuild_that_fails_starts_again_and_an_index_of_a_damaged_delta_does_not() {
    const FAILS: u64 = 0x120;
    const DAMAGED: u64 = 0x121;
    capture_events();
    let dir = fresh_dir("text-retry-build");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    register(&store, FAILS);
    register(&store, DAMAGED);
    let t1 = commit(&store, DAMAGED, &[set(1)]);
    let key = zoe_core::testing::text_delta_key(Oid(DAMAGED), "Title", Some(1), Tid(t1));
    let mut frame = zoe_core::testing::read_text_frame(&store, &key).unwrap();
    let last = frame.len() - 1;
    frame[last] ^= 0x55;
    zoe_core::testing::write_text_frame(&store, &key, Some(&frame)).unwrap();
    let t2 = commit(&store, FAILS, &[set(7)]);
    // A file is in the place of the directory of `FAILS` at its first two
    // builds: they fail.
    let builds: Arc<Mutex<Vec<(u64, Instant)>>> = Arc::default();
    let seen = Arc::clone(&builds);
    let folder = index::directory(dir.path(), FAILS);
    std::fs::create_dir_all(folder.parent().unwrap()).unwrap();
    let mirrors = start(
        &store,
        dir.path(),
        Hooks {
            before_text_build: Some(Arc::new(move |catalog| {
                let mut seen = seen.lock().unwrap();
                seen.push((catalog, Instant::now()));
                if catalog == FAILS {
                    match seen.iter().filter(|(c, _)| *c == FAILS).count() {
                        1 | 2 => std::fs::write(&folder, b"").unwrap(),
                        _ => std::fs::remove_file(&folder).unwrap(),
                    }
                }
            })),
            ..Hooks::default()
        },
    );
    ready_at(&mirrors, FAILS, t2);
    assert_eq!(rids(&mirrors, &store, FAILS).unwrap(), vec![7]);
    let builds = builds.lock().unwrap().clone();
    let at = |catalog: u64| -> Vec<Instant> {
        builds
            .iter()
            .filter(|(c, _)| *c == catalog)
            .map(|(_, at)| *at)
            .collect()
    };
    // The wait doubles from 1 s.
    let tries = at(FAILS);
    assert_eq!(tries.len(), 3);
    assert!(tries[1] - tries[0] >= Duration::from_secs(1));
    assert!(tries[2] - tries[1] >= Duration::from_secs(2));
    assert_eq!(lines(FAILS, "the next try is in").len(), 2);
    // The index of the damaged delta did not open again meanwhile.
    assert_eq!(at(DAMAGED).len(), 1);
    let e = rids(&mirrors, &store, DAMAGED).unwrap_err();
    assert_eq!(e.kind, TextErrorKind::Corrupt, "{}", e.why);
    mirrors.stop();
}

#[test]
fn a_panic_at_one_index_leaves_the_others_and_the_index_comes_back() {
    const PANICS: u64 = 0x130;
    const WORKS: u64 = 0x131;
    capture_events();
    let dir = fresh_dir("text-retry-panic");
    // No record reaches the catalogs: a pack with its garbage collection
    // removes their texts.
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    let store = Arc::new(Store::open_with(dir.path(), options).unwrap());
    register(&store, PANICS);
    register(&store, WORKS);
    commit(&store, WORKS, &[set(4)]);
    let t1 = commit(&store, PANICS, &[set(1)]);
    // A commit of the writer of `PANICS` panics once. The open after it
    // waits for the gate, after its checks of the directory.
    let gate = Gate::default();
    let _open = OpenOnDrop(gate.clone());
    let armed = Arc::new(AtomicBool::new(false));
    let panicked = Arc::new(AtomicBool::new(false));
    let (reached, opens) = mpsc::channel();
    let reached = Mutex::new(reached);
    let (panics, tells) = (Arc::clone(&armed), Arc::clone(&panicked));
    let (after, hold) = (Arc::clone(&panicked), gate.clone());
    let mirrors = start(
        &store,
        dir.path(),
        Hooks {
            before_text_check: Some(Arc::new(move |catalog| {
                if catalog == PANICS && panics.swap(false, Ordering::SeqCst) {
                    tells.store(true, Ordering::SeqCst);
                    panic!("a panic of the test");
                }
            })),
            before_text_cap: Some(Arc::new(move |catalog| {
                if catalog == PANICS && after.load(Ordering::SeqCst) {
                    let _ = reached.lock().unwrap().send(());
                    hold.pass();
                }
            })),
            ..Hooks::default()
        },
    );
    ready_at(&mirrors, PANICS, t1);
    ready_at(&mirrors, WORKS, t1);
    armed.store(true, Ordering::SeqCst);
    let unindex = TextOp::Unindex {
        index: "Title",
        rid: 1,
    };
    let t2 = commit(&store, PANICS, &[unindex, set(7)]);
    mirrors.committed(t2);
    opens
        .recv_timeout(WAIT)
        .expect("the index that panicked opens again");
    let shown = lines(PANICS, "panicked");
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert!(shown[0].message().contains("the next try is in"));
    // The other index stayed ready through the panic.
    let texts = mirrors.texts().unwrap();
    assert_eq!(texts.state(WORKS), Some(TextState::Ready));
    assert_eq!(rids(&mirrors, &store, WORKS).unwrap(), vec![4]);
    let e = rids(&mirrors, &store, PANICS).unwrap_err();
    assert_eq!(e.kind, TextErrorKind::Unavailable, "{}", e.why);
    // The index that waits holds no pack. The pack removes the unindex
    // that the directory of the index does not hold, so the index builds
    // again.
    store.pack(Tid(t2)).unwrap();
    assert!(store.pack_watermark().unwrap().0 >= t2);
    gate.open();
    ready_at(&mirrors, PANICS, t2);
    assert_eq!(rids(&mirrors, &store, PANICS).unwrap(), vec![7]);
    mirrors.stop();
}

#[test]
fn a_panic_of_a_pass_stops_no_index_for_good() {
    const FIRST: u64 = 0x140;
    const SECOND: u64 = 0x141;
    capture_events();
    let dir = fresh_dir("text-retry-pass");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    register(&store, FIRST);
    register(&store, SECOND);
    commit(&store, FIRST, &[set(1)]);
    let t1 = commit(&store, SECOND, &[set(4)]);
    let armed = Arc::new(AtomicBool::new(false));
    let panics = Arc::clone(&armed);
    let mirrors = start(
        &store,
        dir.path(),
        Hooks {
            before_text_follow: Some(Arc::new(move |_| {
                if panics.swap(false, Ordering::SeqCst) {
                    panic!("a panic of the test");
                }
            })),
            ..Hooks::default()
        },
    );
    ready_at(&mirrors, FIRST, t1);
    ready_at(&mirrors, SECOND, t1);
    armed.store(true, Ordering::SeqCst);
    commit(&store, FIRST, &[set(2)]);
    let t2 = commit(&store, SECOND, &[set(5)]);
    mirrors.committed(t2);
    // The hook runs before the indexes take a delta.
    ready_at(&mirrors, FIRST, t2);
    ready_at(&mirrors, SECOND, t2);
    assert!(!armed.load(Ordering::SeqCst), "the pass panicked");
    assert_eq!(rids(&mirrors, &store, FIRST).unwrap(), vec![1, 2]);
    assert_eq!(rids(&mirrors, &store, SECOND).unwrap(), vec![4, 5]);
    let shown: Vec<Captured> = events()
        .into_iter()
        .filter(|e| {
            e.message()
                .starts_with("the thread of the text indexes panicked;")
        })
        .collect();
    assert_eq!(shown.len(), 1, "{shown:?}");
    mirrors.stop();
}
