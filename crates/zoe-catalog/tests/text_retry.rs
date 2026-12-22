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
//! - A read of the settings of a catalog that fails once costs a wait, with
//!   no commit and no restart, also in a read-only open, which writes
//!   nothing. The indexes of the other catalogs go on. Settings that do not
//!   parse give no next try.
//! - A writer that does not open once costs a wait, and no rebuild.
//! - While the scan of the deltas fails, a writer commits the deltas that it
//!   holds, and the thread keeps its waits. The index follows the commits
//!   with no rebuild when the scan works again.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime};

use zoe_catalog::testing::{self, TextOp};
use zoe_catalog::text::clause;
use zoe_catalog::text::{
    CatalogSettings, IndexSettings, TextConfig, TextError, TextErrorKind, TextState, engine, index,
};
use zoe_catalog::{Config, Hooks, Mirrors, Opener, Reads, Wire};
use zoe_core::testing::{
    Captured, capture_events, events, fresh_dir, kv_row_key, read_kv_frame, write_kv_frame,
    write_text_txn_key,
};
use zoe_core::{Flavour, Oid, Options, Store, Tid};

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
    start_as(store, dir, hooks, false)
}

/// Start the mirrors as `start` does, with a read-only open of the text
/// indexes for `read_only`.
fn start_as(store: &Arc<Store>, dir: &Path, hooks: Hooks, read_only: bool) -> Mirrors {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
    let config = Config {
        wait: Duration::from_millis(300),
        hooks,
        text: TextConfig {
            dir: Some(dir.to_owned()),
            read_only,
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

/// Wait until `done` is true.
fn until(what: &str, done: impl Fn() -> bool) {
    let end = Instant::now() + WAIT;
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The failures of the index of `catalog` that name a next try.
fn tries(catalog: u64) -> usize {
    lines(catalog, "the next try is in").len()
}

/// The row of the settings of `catalog`, damaged until `repair`.
struct Damaged {
    row: Vec<u8>,
    frame: Vec<u8>,
}

impl Damaged {
    fn settings(store: &Store, catalog: u64) -> Damaged {
        let row = kv_row_key(b"zoe.text", &catalog.to_be_bytes());
        let frame = read_kv_frame(store, Flavour::Durable, &row).unwrap();
        let mut bad = frame.clone();
        *bad.last_mut().unwrap() ^= 0x55;
        write_kv_frame(store, Flavour::Durable, &row, Some(&bad)).unwrap();
        Damaged { row, frame }
    }

    fn repair(&self, store: &Store) {
        write_kv_frame(store, Flavour::Durable, &self.row, Some(&self.frame)).unwrap();
    }
}

/// The hook that counts the builds of the text indexes, and its count.
fn counted() -> (Hooks, Arc<AtomicUsize>) {
    let builds = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&builds);
    let hooks = Hooks {
        before_text_build: Some(Arc::new(move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
        })),
        ..Hooks::default()
    };
    (hooks, builds)
}

/// The files under `dir`, each with its size and the time of its last
/// write.
fn files(dir: &Path) -> Vec<(PathBuf, u64, SystemTime)> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let meta = path.metadata().unwrap();
        if meta.is_dir() {
            out.extend(files(&path));
        } else {
            out.push((path, meta.len(), meta.modified().unwrap()));
        }
    }
    out.sort();
    out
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

#[test]
fn a_read_of_the_settings_that_fails_once_needs_no_commit_and_no_restart() {
    const FAILS: u64 = 0x150;
    const OTHER: u64 = 0x151;
    const UNPARSED: u64 = 0x152;
    capture_events();
    let dir = fresh_dir("text-retry-settings");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    register(&store, FAILS);
    register(&store, OTHER);
    register(&store, UNPARSED);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let key = UNPARSED.to_be_bytes();
    txn.kv_set(Flavour::Durable, "zoe.text", &key, b"not json", None)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    commit(&store, FAILS, &[set(1)]);
    let last = commit(&store, OTHER, &[set(4)]);
    let row = Damaged::settings(&store, FAILS);
    let mirrors = start(&store, dir.path(), Hooks::default());
    ready_at(&mirrors, OTHER, last);
    until("the read of the settings fails", || tries(FAILS) > 0);
    let e = rids(&mirrors, &store, FAILS).unwrap_err();
    assert_eq!(e.kind, TextErrorKind::Unavailable, "{}", e.why);
    assert!(e.why.contains("the settings of zoe.text"), "{}", e.why);

    // The next try of the one reads the settings of each catalog. The index
    // of the other goes on when its row does not read then.
    let other = Damaged::settings(&store, OTHER);
    let seen = tries(FAILS);
    until("the next tries fail", || tries(FAILS) > seen + 1);
    let texts = mirrors.texts().unwrap();
    assert_eq!(texts.state(OTHER), Some(TextState::Ready));
    assert_eq!(rids(&mirrors, &store, OTHER).unwrap(), vec![4]);
    other.repair(&store);

    row.repair(&store);
    ready_at(&mirrors, FAILS, last);
    assert_eq!(rids(&mirrors, &store, FAILS).unwrap(), vec![1]);
    until("the log tells that it answers", || {
        !lines(FAILS, "answers again").is_empty()
    });
    assert_eq!(store.last_transaction(), Tid(last), "no commit came");
    // Settings that do not parse had no next try.
    let e = rids(&mirrors, &store, UNPARSED).unwrap_err();
    assert_eq!(e.kind, TextErrorKind::Unavailable, "{}", e.why);
    assert_eq!((tries(UNPARSED), tries(OTHER)), (0, 0));
    mirrors.stop();
}

#[test]
fn a_read_only_open_reads_the_settings_again_and_writes_nothing() {
    const CATALOG: u64 = 0x160;
    capture_events();
    let dir = fresh_dir("text-retry-read-only");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    register(&store, CATALOG);
    let last = commit(&store, CATALOG, &[set(1)]);
    let mirrors = start(&store, dir.path(), Hooks::default());
    ready_at(&mirrors, CATALOG, last);
    mirrors.stop();

    let text = dir.path().join("text");
    let before = files(&text);
    let row = Damaged::settings(&store, CATALOG);
    let (hooks, builds) = counted();
    let mirrors = start_as(&store, dir.path(), hooks, true);
    until("the read of the settings fails", || tries(CATALOG) > 0);
    row.repair(&store);
    ready_at(&mirrors, CATALOG, last);
    assert_eq!(rids(&mirrors, &store, CATALOG).unwrap(), vec![1]);
    mirrors.stop();
    assert_eq!(builds.load(Ordering::SeqCst), 0);
    assert_eq!(files(&text), before);
}

#[test]
fn a_writer_that_does_not_open_once_costs_no_rebuild() {
    const CATALOG: u64 = 0x170;
    capture_events();
    let dir = fresh_dir("text-retry-writer");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    register(&store, CATALOG);
    let last = commit(&store, CATALOG, &[set(1)]);
    let mirrors = start(&store, dir.path(), Hooks::default());
    ready_at(&mirrors, CATALOG, last);
    mirrors.stop();

    // A directory in the place of the lock of the writer: the writer does
    // not open, and the index is sound.
    let lock = index::directory(dir.path(), CATALOG).join(".tantivy-writer.lock");
    let _ = std::fs::remove_file(&lock);
    std::fs::create_dir(&lock).unwrap();
    let (hooks, builds) = counted();
    let mirrors = start(&store, dir.path(), hooks);
    until("the open of the writer fails", || {
        assert_eq!(builds.load(Ordering::SeqCst), 0, "the index builds again");
        tries(CATALOG) > 0
    });
    let e = rids(&mirrors, &store, CATALOG).unwrap_err();
    assert_eq!(e.kind, TextErrorKind::Unavailable, "{}", e.why);
    std::fs::remove_dir(&lock).unwrap();
    ready_at(&mirrors, CATALOG, last);
    assert_eq!(rids(&mirrors, &store, CATALOG).unwrap(), vec![1]);

    // The writer follows the commits, in the directory of the first build.
    let next = commit(&store, CATALOG, &[set(2)]);
    mirrors.committed(next);
    ready_at(&mirrors, CATALOG, next);
    assert_eq!(rids(&mirrors, &store, CATALOG).unwrap(), vec![1, 2]);
    assert_eq!(builds.load(Ordering::SeqCst), 0);
    mirrors.stop();
}

#[test]
fn a_scan_that_keeps_failing_leaves_the_thread_its_waits() {
    const CATALOG: u64 = 0x190;
    // The passes past which the thread runs with no wait: a wide margin over
    // the few passes before the commit of the writer.
    const LIMIT: usize = 200;
    capture_events();
    let dir = fresh_dir("text-retry-scan");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    register(&store, CATALOG);
    let t1 = commit(&store, CATALOG, &[set(1)]);
    // The hook counts the passes. While `holds` is true, each pass waits
    // there for the test, before it reads the last hand-off.
    let passes = Arc::new(AtomicUsize::new(0));
    let holds = Arc::new(AtomicBool::new(false));
    let (reached, follows) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let gate = Mutex::new((reached, released));
    let (count, held) = (Arc::clone(&passes), Arc::clone(&holds));
    let (hooks, builds) = counted();
    let mirrors = start(
        &store,
        dir.path(),
        Hooks {
            before_text_follow: Some(Arc::new(move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                if held.load(Ordering::SeqCst) {
                    let gate = gate.lock().unwrap();
                    let _ = gate.0.send(());
                    let _ = gate.1.recv_timeout(WAIT);
                }
            })),
            ..hooks
        },
    );
    ready_at(&mirrors, CATALOG, t1);
    assert_eq!(builds.load(Ordering::SeqCst), 1);

    // A key of `text_txn` that does not read, at the tid of the last commit:
    // a scan up to `t2` works, and a scan up to `t3` fails.
    let t2 = commit(&store, CATALOG, &[set(2)]);
    let t3 = commit(&store, CATALOG, &[set(3)]);
    let mut damaged = t3.to_be_bytes().to_vec();
    damaged.push(0xff);
    write_text_txn_key(&store, &damaged, true).unwrap();
    // One pass gives the writer the delta of `t2`, and the next one scans up
    // to `t3`.
    holds.store(true, Ordering::SeqCst);
    mirrors.committed(t1);
    follows.recv_timeout(WAIT).expect("a pass");
    mirrors.committed(t2);
    release.send(()).unwrap();
    follows.recv_timeout(WAIT).expect("the next pass");
    mirrors.committed(t3);
    holds.store(false, Ordering::SeqCst);
    let start = passes.load(Ordering::SeqCst);
    release.send(()).unwrap();

    // The writer commits its delta, and the thread does not run with no
    // wait before it.
    let texts = mirrors.texts().unwrap();
    let ran = |since: usize| passes.load(Ordering::SeqCst) - since;
    texts.wait_for(CATALOG, WAIT, |c| {
        c.is_some_and(|c| c.tid >= t2) || ran(start) > LIMIT
    });
    assert!(ran(start) <= LIMIT, "{} passes", ran(start));
    let tid = || texts.counts().iter().map(|c| c.tid).collect::<Vec<_>>();
    assert_eq!(tid(), [t2]);
    // With no commit, each pass waits for a tick of one second.
    let (seen, started) = (passes.load(Ordering::SeqCst), Instant::now());
    assert!(texts.wait_for(CATALOG, WAIT, |_| ran(seen) >= 3));
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(tid(), [t2]);
    let fails = |e: &Captured| e.message().starts_with("the scan of text_txn fails");
    assert!(events().iter().any(fails));

    // The scan works again: the index follows, with no commit and no
    // rebuild.
    write_text_txn_key(&store, &damaged, false).unwrap();
    ready_at(&mirrors, CATALOG, t3);
    assert_eq!(rids(&mirrors, &store, CATALOG).unwrap(), vec![1, 2, 3]);
    assert_eq!(store.last_transaction(), Tid(t3), "no commit came");
    assert_eq!(builds.load(Ordering::SeqCst), 1);
    mirrors.stop();
}

#[test]
fn a_damaged_directory_still_builds_again() {
    const CATALOG: u64 = 0x180;
    capture_events();
    let dir = fresh_dir("text-retry-damaged");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    register(&store, CATALOG);
    let last = commit(&store, CATALOG, &[set(1)]);
    let folder = index::directory(dir.path(), CATALOG);
    let mirrors = start(&store, dir.path(), Hooks::default());
    ready_at(&mirrors, CATALOG, last);
    mirrors.stop();
    let damages: [fn(&Path); 2] = [
        |meta| std::fs::write(meta, b"{").unwrap(),
        |meta| std::fs::remove_file(meta).unwrap(),
    ];
    for damage in damages {
        damage(&folder.join("meta.json"));
        let (hooks, builds) = counted();
        let mirrors = start(&store, dir.path(), hooks);
        ready_at(&mirrors, CATALOG, last);
        assert_eq!(rids(&mirrors, &store, CATALOG).unwrap(), vec![1]);
        mirrors.stop();
        assert_eq!(builds.load(Ordering::SeqCst), 1);
    }
    assert_eq!(tries(CATALOG), 0, "the build comes at once");
}
