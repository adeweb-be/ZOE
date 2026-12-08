//! Acceptance test of the derivations (ADR 0064, sections 6 to 8).
//!
//! - A value put under `(oid, tid, kind, name)` reads back under that key
//!   and under no other.
//! - A put for a record that does not exist is refused.
//! - A put beside 50 writers of the same oid makes no vote fail and no
//!   commit wait.
//! - After a new commit of the oid, the derivation of the old tid goes by
//!   the rule of the ADR: the retention of its kind, or the pack.
//! - A pack that removes a record removes its derivations, and keeps those
//!   of the records that it keeps, with and without garbage collection.
//! - The crash simulation at each point of a put: the value is whole or
//!   absent.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use zoe_core::testing::{self, ManualClock, commit, new_oid};
use zoe_core::vfs::MemVfs;
use zoe_core::{Derived, Oid, Options, Store, SystemClock, Tid, WriteLog, ZoeError};

const PICKLE: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00dataq\x02}q\x03s.";

/// A day, the retention of the scales of plone.scale.
const DAY: Duration = Duration::from_secs(86_400);

/// The bytes of a value of `len` bytes that no codec shrinks.
fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

/// A write-ahead log that keeps its commits until the close.
fn held() -> Options {
    Options {
        write_log: WriteLog {
            fold_bytes: 1 << 40,
            fold_age: Duration::from_secs(3600),
            backlog_bytes: 1 << 41,
            ..WriteLog::default()
        },
        ..Options::default()
    }
}

fn store() -> Store {
    Store::open_vfs(MemVfs::new()).unwrap()
}

#[test]
fn a_value_reads_back_under_its_key_and_under_no_other() {
    let store = store();
    let (a, b) = (new_oid(&store), new_oid(&store));
    let a1 = commit(&store, a, Tid::ZERO, PICKLE);
    let a2 = commit(&store, a, a1, PICKLE);
    let b1 = commit(&store, b, Tid::ZERO, PICKLE);
    assert!(!store.has_derivations().unwrap());
    let value = noise(1_000, 1);
    store
        .derivation_put(a, a1, "plone.scale", "uid", &value, None)
        .unwrap();
    assert!(store.has_derivations().unwrap());
    let get = |oid: Oid, tid: Tid, kind: &str, name: &str| {
        store.derivation_get(oid, tid, kind, name).unwrap()
    };
    assert_eq!(get(a, a1, "plone.scale", "uid"), Some(value.clone()));
    // Under no other key: another tid, oid, kind or name, or a prefix of
    // one of them.
    assert_eq!(get(a, a2, "plone.scale", "uid"), None);
    assert_eq!(get(b, b1, "plone.scale", "uid"), None);
    assert_eq!(get(b, a1, "plone.scale", "uid"), None);
    assert_eq!(get(a, a1, "plone.scal", "uid"), None);
    assert_eq!(get(a, a1, "plone.scalex", "uid"), None);
    assert_eq!(get(a, a1, "plone.scale", "ui"), None);
    assert_eq!(get(a, a1, "plone.scale", "uidx"), None);
    assert_eq!(get(a, a1, "plone.scale", ""), None);

    // Every size, on both sides of the parts of 32,000 bytes, with and
    // without a codec that shrinks it.
    for (n, len) in [0, 1, 31_999, 32_000, 32_001, 64_000, 100_000, 16 << 20]
        .into_iter()
        .enumerate()
    {
        let name = format!("size-{n}");
        let random = noise(len, n as u64);
        store
            .derivation_put(a, a2, "zoe.test", &name, &random, None)
            .unwrap();
        assert_eq!(get(a, a2, "zoe.test", &name), Some(random), "{len}");
        let zeros = vec![0; len];
        store
            .derivation_put(b, b1, "zoe.test", &name, &zeros, None)
            .unwrap();
        assert_eq!(get(b, b1, "zoe.test", &name), Some(zeros), "{len}");
    }
    // A put replaces the value of its key whole, also with fewer parts.
    store
        .derivation_put(a, a2, "zoe.test", "size-6", b"short", None)
        .unwrap();
    assert_eq!(get(a, a2, "zoe.test", "size-6"), Some(b"short".to_vec()));

    // The list of an oid and a kind: newest tid first, with the lengths.
    store
        .derivation_put(a, a2, "plone.scale", "uid", b"new", None)
        .unwrap();
    store
        .derivation_put(a, a2, "plone.scale", "another", b"other", None)
        .unwrap();
    assert_eq!(
        store.derivation_list(a, "plone.scale").unwrap(),
        [
            Derived {
                tid: a2,
                name: "another".to_owned(),
                length: 5
            },
            Derived {
                tid: a2,
                name: "uid".to_owned(),
                length: 3
            },
            Derived {
                tid: a1,
                name: "uid".to_owned(),
                length: 1_000
            },
        ]
    );
    assert!(store.derivation_list(b, "plone.scale").unwrap().is_empty());

    // A delete removes one value, and a drop the values of one kind.
    store
        .derivation_delete(a, a2, "plone.scale", "another")
        .unwrap();
    assert_eq!(get(a, a2, "plone.scale", "another"), None);
    assert_eq!(get(a, a2, "plone.scale", "uid"), Some(b"new".to_vec()));
    assert_eq!(store.derivation_drop("zoe.test", 10).unwrap(), 10);
    assert_eq!(store.derivation_drop("zoe.test", 1_000).unwrap(), 6);
    assert_eq!(store.derivation_drop("zoe.test", 1_000).unwrap(), 0);
    assert_eq!(get(a, a2, "zoe.test", "size-0"), None);
    assert_eq!(get(a, a1, "plone.scale", "uid"), Some(value));

    // Bad arguments write nothing.
    for (kind, name, len) in [
        ("", "uid", 1),
        (&"k".repeat(256)[..], "uid", 1),
        ("plone.scale", &"n".repeat(256)[..], 1),
        ("plone.scale", "uid", (16 << 20) + 1),
    ] {
        assert!(
            matches!(
                store.derivation_put(a, a1, kind, name, &vec![0; len], None),
                Err(ZoeError::InvalidDerivation(_))
            ),
            "{kind:?} {name:?} {len}"
        );
    }
}

#[test]
fn the_reads_of_the_records_do_not_see_the_derivations() {
    let store = store();
    let a = new_oid(&store);
    let a1 = commit(&store, a, Tid::ZERO, PICKLE);
    let (count, last) = (store.object_count(), store.last_transaction());
    let history = store.history(a, 10).unwrap();
    let txns = store.iterator(None, None).unwrap().count();
    store
        .derivation_put(a, a1, "plone.scale", "uid", &noise(70_000, 2), None)
        .unwrap();
    store.derivation_delete(a, a1, "plone.scale", "x").unwrap();
    assert_eq!(store.object_count(), count);
    assert_eq!(store.last_transaction(), last);
    assert_eq!(store.history(a, 10).unwrap(), history);
    assert_eq!(store.iterator(None, None).unwrap().count(), txns);
    assert_eq!(store.load(a).unwrap(), (PICKLE.to_vec(), a1));
}

#[test]
fn a_put_for_a_record_that_does_not_exist_is_refused() {
    let store = store();
    let a = new_oid(&store);
    let a1 = commit(&store, a, Tid::ZERO, PICKLE);
    let gone = new_oid(&store);
    let refused = |oid: Oid, tid: Tid| {
        matches!(
            store.derivation_put(oid, tid, "plone.scale", "uid", b"v", None),
            Err(ZoeError::NoRecord { oid: o, tid: t }) if o == oid && t == tid
        )
    };
    // Another tid of the oid, an oid without a record, and the zero tid.
    assert!(refused(a, Tid(a1.0 + 1)));
    assert!(refused(a, Tid(a1.0 - 1)));
    assert!(refused(gone, a1));
    assert!(refused(a, Tid::ZERO));
    // A deletion has no derivation.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.delete(a, a1).unwrap();
    txn.vote().unwrap();
    let deleted = txn.finish().unwrap();
    assert!(refused(a, deleted));
    // A refused put writes nothing: the store has no table yet.
    assert!(!store.has_derivations().unwrap());
    store
        .derivation_put(a, a1, "plone.scale", "uid", b"v", None)
        .unwrap();

    // A record of the backlog of the log is a record.
    let store = Store::open_full(MemVfs::new(), SystemClock, held()).unwrap();
    let b = new_oid(&store);
    let b1 = commit(&store, b, Tid::ZERO, PICKLE);
    assert!(store.backlog_bytes() > 0);
    store
        .derivation_put(b, b1, "plone.scale", "uid", b"v", None)
        .unwrap();
    assert_eq!(
        store.derivation_get(b, b1, "plone.scale", "uid").unwrap(),
        Some(b"v".to_vec())
    );
    assert!(matches!(
        store.derivation_put(b, Tid(b1.0 + 1), "plone.scale", "uid", b"v", None),
        Err(ZoeError::NoRecord { .. })
    ));
}

#[test]
fn a_read_only_store_refuses_the_writes_and_reads() {
    let dir = testing::fresh_dir("derivations-read-only");
    let (a, a1) = {
        let store = Store::open(&dir).unwrap();
        let a = new_oid(&store);
        let a1 = commit(&store, a, Tid::ZERO, PICKLE);
        store
            .derivation_put(a, a1, "plone.scale", "uid", b"v", None)
            .unwrap();
        (a, a1)
    };
    let store = Store::open_read_only(&dir).unwrap();
    assert_eq!(
        store.derivation_get(a, a1, "plone.scale", "uid").unwrap(),
        Some(b"v".to_vec())
    );
    assert_eq!(store.derivation_list(a, "plone.scale").unwrap().len(), 1);
    assert!(matches!(
        store.derivation_put(a, a1, "plone.scale", "uid", b"w", None),
        Err(ZoeError::ReadOnly)
    ));
    assert!(matches!(
        store.derivation_delete(a, a1, "plone.scale", "uid"),
        Err(ZoeError::ReadOnly)
    ));
    assert!(matches!(
        store.derivation_drop("plone.scale", 10),
        Err(ZoeError::ReadOnly)
    ));
}

#[test]
fn a_put_beside_50_writers_of_the_same_oid_makes_no_vote_fail_and_no_commit_wait() {
    const WRITERS: usize = 50;
    const COMMITS: usize = 4;
    let store = Arc::new(store());
    let oid = new_oid(&store);
    let first = commit(&store, oid, Tid::ZERO, PICKLE);

    // The hook holds the put in its backend write, before its commit,
    // until the test releases it.
    let (entered, in_write) = mpsc::channel::<()>();
    let (release, released) = mpsc::channel::<()>();
    let released = Mutex::new(released);
    let entered = Mutex::new(entered);
    testing::hold_puts(
        &store,
        Some(Arc::new(move || {
            entered.lock().unwrap().send(()).unwrap();
            let _ = released
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(60));
        })),
    );
    let value = noise(100_000, 3);
    let putter = {
        let (store, value) = (Arc::clone(&store), value.clone());
        thread::spawn(move || store.derivation_put(oid, first, "plone.scale", "uid", &value, None))
    };
    in_write
        .recv_timeout(Duration::from_secs(30))
        .expect("the put reaches its write");

    // 50 writers of the oid commit while the put holds the writer of the
    // backend. They take turns, so no writer conflicts with another: a
    // vote that fails can only fail for the put.
    let turn = Arc::new(Mutex::new(()));
    let committed = Arc::new(AtomicUsize::new(0));
    let writers: Vec<_> = (0..WRITERS)
        .map(|_| {
            let (store, turn, committed) = (
                Arc::clone(&store),
                Arc::clone(&turn),
                Arc::clone(&committed),
            );
            thread::spawn(move || -> Result<(), ZoeError> {
                for _ in 0..COMMITS {
                    let _turn = turn.lock().unwrap();
                    let (_, serial) = store.load(oid)?;
                    let mut txn = store.tpc_begin(b"", b"", b"")?;
                    txn.store(oid, serial, PICKLE)?;
                    txn.vote()?;
                    txn.finish()?;
                    committed.fetch_add(1, Ordering::SeqCst);
                }
                Ok(())
            })
        })
        .collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while committed.load(Ordering::SeqCst) < WRITERS * COMMITS
        && writers.iter().any(|writer| !writer.is_finished())
        && std::time::Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(5));
    }
    let done = committed.load(Ordering::SeqCst);
    // Release the put before any assert, so a failure does not hang.
    release.send(()).unwrap();
    for writer in writers {
        writer.join().unwrap().expect("no vote and no finish fails");
    }
    assert_eq!(
        done,
        WRITERS * COMMITS,
        "every commit ended while the put held its write"
    );
    putter.join().unwrap().unwrap();
    testing::hold_puts(&store, None);
    assert!(putter_ok(&store, oid, first, &value));
    assert_eq!(
        store.history(oid, 1_000).unwrap().len(),
        1 + WRITERS * COMMITS
    );
}

/// Tell if the value of the put of the test of the writers reads back.
fn putter_ok(store: &Store, oid: Oid, tid: Tid, value: &[u8]) -> bool {
    store
        .derivation_get(oid, tid, "plone.scale", "uid")
        .unwrap()
        == Some(value.to_vec())
}

#[test]
fn after_a_new_commit_the_derivation_of_the_old_tid_goes_by_its_retention() {
    for options in [Options::default(), held()] {
        let clock = ManualClock::new();
        let store = Store::open_full(MemVfs::new(), clock.clone(), options).unwrap();
        let oid = new_oid(&store);
        let t1 = commit(&store, oid, Tid::ZERO, PICKLE);
        let put = |tid: Tid, kind: &str, name: &str, keep: Option<Duration>| {
            store
                .derivation_put(oid, tid, kind, name, name.as_bytes(), keep)
                .unwrap()
        };
        let get =
            |tid: Tid, kind: &str, name: &str| store.derivation_get(oid, tid, kind, name).unwrap();
        put(t1, "plone.scale", "a", Some(DAY));
        put(t1, "plone.scale", "b", Some(DAY));
        put(t1, "zoe.vectors.m", "0", None);
        clock.advance(Duration::from_secs(60));
        let t2 = commit(&store, oid, t1, PICKLE);
        // The values of t1 are dead from t2. The commit removes nothing.
        assert_eq!(get(t1, "plone.scale", "a"), Some(b"a".to_vec()));
        // Within the retention, a put keeps them.
        clock.advance(DAY - Duration::from_secs(1));
        put(t2, "plone.scale", "a", Some(DAY));
        assert_eq!(get(t1, "plone.scale", "a"), Some(b"a".to_vec()));
        assert_eq!(get(t1, "plone.scale", "b"), Some(b"b".to_vec()));
        // A put without a retention keeps them until the pack.
        clock.advance(Duration::from_secs(10));
        put(t2, "plone.scale", "b", None);
        assert_eq!(get(t1, "plone.scale", "a"), Some(b"a".to_vec()));
        // Past the retention, a put of the oid and the kind removes them,
        // and only them.
        put(t2, "plone.scale", "c", Some(DAY));
        assert_eq!(get(t1, "plone.scale", "a"), None);
        assert_eq!(get(t1, "plone.scale", "b"), None);
        assert_eq!(get(t1, "zoe.vectors.m", "0"), Some(b"0".to_vec()));
        for name in ["a", "b", "c"] {
            assert_eq!(get(t2, "plone.scale", name), Some(name.as_bytes().to_vec()));
        }
        // A retention of 0 removes each dead value of the kind.
        let t3 = commit(&store, oid, t2, PICKLE);
        clock.advance(Duration::from_secs(1));
        put(t3, "zoe.vectors.m", "0", Some(Duration::ZERO));
        assert_eq!(get(t1, "zoe.vectors.m", "0"), None);
        assert_eq!(get(t2, "plone.scale", "a"), Some(b"a".to_vec()));
        // The value of the current record is never dead.
        put(t3, "plone.scale", "d", Some(Duration::ZERO));
        assert_eq!(get(t2, "plone.scale", "a"), None);
        assert_eq!(get(t3, "plone.scale", "d"), Some(b"d".to_vec()));
    }
}

/// Fill a store for the pack cases: the root refers to `a`; `a` has two
/// records and `c` one record that nothing refers to. Each record has a
/// value, and the records of `a` one of several parts. Return the oids and
/// the tids.
fn packable(store: &Store) -> (Oid, Oid, [Tid; 4]) {
    let a = new_oid(store);
    let c = new_oid(store);
    let root = commit(store, Oid(0), Tid::ZERO, &testing::root(a));
    let a1 = commit(store, a, Tid::ZERO, PICKLE);
    let a2 = commit(store, a, a1, PICKLE);
    let c1 = commit(store, c, Tid::ZERO, PICKLE);
    for (oid, tid) in [(Oid(0), root), (a, a1), (a, a2), (c, c1)] {
        store
            .derivation_put(oid, tid, "plone.scale", "uid", &noise(70_000, tid.0), None)
            .unwrap();
        store
            .derivation_put(oid, tid, "zoe.test", "", b"one", None)
            .unwrap();
    }
    (a, c, [root, a1, a2, c1])
}

#[test]
fn a_pack_removes_the_derivations_of_the_records_that_it_removes_and_keeps_the_others() {
    for gc in [true, false] {
        let options = Options {
            pack_gc: gc,
            ..Options::default()
        };
        let store = Store::open_full(MemVfs::new(), SystemClock, options).unwrap();
        let (a, c, [root, a1, a2, c1]) = packable(&store);
        let last = store.last_transaction();
        let dry = store.pack_dry_run(last).unwrap();
        let report = store.pack(last).unwrap();
        assert_eq!(dry, report, "gc {gc}");
        // With garbage collection, c goes; without, its newest record
        // stays. The older record of a goes both ways.
        let removed: &[(Oid, Tid)] = if gc { &[(a, a1), (c, c1)] } else { &[(a, a1)] };
        let kept: &[(Oid, Tid)] = if gc {
            &[(Oid(0), root), (a, a2)]
        } else {
            &[(Oid(0), root), (a, a2), (c, c1)]
        };
        assert_eq!(report.derivations, 2 * removed.len() as u64, "gc {gc}");
        for &(oid, tid) in removed {
            for (kind, name) in [("plone.scale", "uid"), ("zoe.test", "")] {
                assert_eq!(store.derivation_get(oid, tid, kind, name).unwrap(), None);
            }
            assert!(matches!(
                store.derivation_put(oid, tid, "plone.scale", "uid", b"v", None),
                Err(ZoeError::NoRecord { .. })
            ));
        }
        for &(oid, tid) in kept {
            assert_eq!(
                store
                    .derivation_get(oid, tid, "plone.scale", "uid")
                    .unwrap()
                    .map(|value| value.len()),
                Some(70_000),
                "gc {gc}"
            );
            assert_eq!(
                store.derivation_get(oid, tid, "zoe.test", "").unwrap(),
                Some(b"one".to_vec())
            );
        }
        let check = store.verify_derivations().unwrap();
        assert!(check.findings.is_empty(), "{:?}", check.findings);
        assert_eq!(check.kinds["plone.scale"].values, kept.len() as u64);
    }
}

#[test]
fn the_crash_simulation_at_each_point_of_a_put_leaves_the_value_whole_or_absent() {
    let vfs = MemVfs::new();
    let (oid, tid) = {
        let store = Store::open_vfs(vfs.clone()).unwrap();
        let oid = new_oid(&store);
        let tid = commit(&store, oid, Tid::ZERO, PICKLE);
        (oid, tid)
    };
    let old = noise(70_000, 4);
    let new = noise(40_000, 5);
    {
        let store = Store::open_vfs(vfs.clone()).unwrap();
        vfs.mark("opened");
        store
            .derivation_put(oid, tid, "plone.scale", "uid", &old, None)
            .unwrap();
        vfs.mark("first");
        store
            .derivation_put(oid, tid, "plone.scale", "uid", &new, None)
            .unwrap();
        vfs.mark("second");
        // The sweep step that follows a put commits with a sync.
        store.sweep(zoe_core::SWEEP_LIMIT).unwrap();
        vfs.mark("synced");
    }
    let images = vfs.crash_images();
    assert!(images.len() > 1);
    let mut seen = [false; 3];
    for image in &images {
        if !image.is_after("opened") {
            continue;
        }
        let store =
            Store::open_vfs(image.vfs()).unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        let value = store
            .derivation_get(oid, tid, "plone.scale", "uid")
            .unwrap_or_else(|e| panic!("{image:?}: {e}"));
        match value {
            None => seen[0] = true,
            Some(value) if value == old => seen[1] = true,
            Some(value) if value == new => seen[2] = true,
            Some(value) => panic!("{image:?}: a value of {} bytes", value.len()),
        }
        if image.is_after("synced") {
            assert_eq!(
                store
                    .derivation_get(oid, tid, "plone.scale", "uid")
                    .unwrap(),
                Some(new.clone()),
                "{image:?}"
            );
        }
        let check = store.verify_derivations().unwrap();
        assert!(check.findings.is_empty(), "{image:?}: {:?}", check.findings);
    }
    assert!(seen[0] && seen[2], "{seen:?}");
}
