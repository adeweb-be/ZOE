//! Acceptance test of the count of the stored bytes that a store keeps in
//! the row `stored_bytes` of `meta` (ADR 0075, section "The count of the
//! stored bytes").
//!
//! - A store that keeps a count opens with the exact number and no walk of
//!   its tables: after each kind of write, after a close and after a crash
//!   at each write.
//! - A store without the row walks once, and not again after a reopen.
//! - A store that a build without the row wrote to walks again.

mod common;
mod support;

use std::cell::Cell;
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use common::commits::{commit_kv, commit_one, undo};
use common::pickles::BLOB_PICKLE;
use common::stores::{DAY, held};
use support::{WalkCounter, fresh_dir, recounted};
use zoe_core::testing::write_meta;
use zoe_core::testing::{Key, ManualClock, commit, commit_txn, new_oid, remove_meta, write_frame};
use zoe_core::vfs::MemVfs;
use zoe_core::{Flavour, Oid, Options, Passage, Store, SystemClock, Tid, VectorEncoding, WriteLog};

const CATALOG: Oid = Oid(3);
const ROW: &str = "stored_bytes";

/// A write into the tables of an open store.
type Write<'a> = &'a dyn Fn(&Store);

/// Open the store in `vfs` on a clock that counts the walks.
fn open(vfs: &MemVfs, options: &Options) -> (Store, WalkCounter<SystemClock>) {
    let clock = WalkCounter::new(SystemClock);
    let store = Store::open_full(vfs.clone(), clock.clone(), options.clone()).unwrap();
    (store, clock)
}

/// Check that the closed store in `vfs` opens with its exact number and no
/// walk. Return the number.
fn check(vfs: &MemVfs, options: &Options, what: &str) -> u64 {
    let walked = recounted(&vfs.durable_copy(), options);
    let (store, clock) = open(&vfs.durable_copy(), options);
    store.fold().unwrap();
    assert_eq!(store.stored_bytes(), walked, "{what}");
    assert_eq!(clock.walks(), 0, "{what}: the open walked");
    walked
}

/// Commit a new blob of `size` bytes.
fn put_blob(store: &Store, size: usize) -> (Oid, Tid) {
    let oid = new_oid(store);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&vec![5; size]).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store_blob(oid, Tid::ZERO, BLOB_PICKLE, file).unwrap();
    (oid, commit_txn(txn))
}

#[test]
fn a_store_knows_its_number_at_the_open_after_each_kind_of_write() {
    for enabled in [true, false] {
        let options = Options {
            pack_gc: false,
            pack_retention: 1,
            write_log: WriteLog {
                enabled,
                ..WriteLog::default()
            },
            ..Options::default()
        };
        let vfs = MemVfs::new();
        let clock = WalkCounter::new(ManualClock::new());
        let open = || Store::open_full(vfs.clone(), clock.clone(), options.clone()).unwrap();
        // Each step closes the store, so each count comes from the row of
        // the step before.
        let step = |what: &str, write: Write| {
            let store = open();
            write(&store);
            store.fold().unwrap();
            let bytes = store.stored_bytes();
            // A write of the derivations or of the vectors has no sync.
            store.sync().unwrap();
            drop(store);
            let what = format!("{what}, log {enabled}");
            assert_eq!(check(&vfs, &options, &what), bytes, "{what}");
        };

        step("a new store", &|_| {});
        step("records", &|store| {
            let oid = new_oid(store);
            let first = commit(store, oid, Tid::ZERO, &[1; 3000]);
            commit(store, oid, first, &[2; 500]);
        });
        let blob = Cell::new((Oid(0), Tid::ZERO));
        step("a blob", &|store| blob.set(put_blob(store, 50_000)));
        step("an undo", &|store| {
            let (_, tid) = commit_one(store, b"");
            undo(store, tid).unwrap();
        });
        step("the namespaces", &|store| {
            let minute = Some(Duration::from_secs(60));
            for key in [&b"a"[..], b"b"] {
                commit_kv(
                    store,
                    Flavour::Ephemeral,
                    "sessions",
                    key,
                    &[1; 200],
                    minute,
                );
                commit_kv(store, Flavour::Durable, "registry", key, &[2; 300], None);
            }
            // A longer value over a shorter one.
            commit_kv(store, Flavour::Durable, "registry", b"a", &[3; 900], None);
        });
        clock.clock.advance(Duration::from_secs(120));
        step("a sweep", &|store| {
            assert_eq!(store.sweep(1000).unwrap().removed, 2);
        });
        step("a sequence", &|store| {
            store.sequence("intids").next().unwrap();
        });
        let text = Cell::new(Tid::ZERO);
        step("the texts", &|store| {
            for title in ["one title", "a much longer title"] {
                let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
                let before = Tid(store.last_transaction().0 + 1);
                txn.text_set(CATALOG, "Title", 1, "en", title, before)
                    .unwrap();
                text.set(commit_txn(txn));
            }
        });
        step("the vectors", &|store| {
            let vector = [0.5; 64];
            let passage = Passage {
                start: 0,
                end: 3,
                vector: &vector,
            };
            let encoding = VectorEncoding::Float32;
            store
                .vector_put(CATALOG, "Title", 1, text.get(), "m", &[passage], encoding)
                .unwrap();
        });
        step("the derivations", &|store| {
            let (oid, tid) = blob.get();
            for len in [40_000, 900] {
                store
                    .derivation_put(oid, tid, "plone.scale", "uid", &vec![7; len], None)
                    .unwrap();
            }
        });
        step("the outbox", &|store| {
            store.outbox_subscribe("mail", "sender").unwrap();
            let mut last = Tid::ZERO;
            for _ in 0..3 {
                let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
                txn.outbox_put("mail", &[9; 400]).unwrap();
                last = commit_txn(txn);
            }
            store.outbox_acknowledge("mail", "sender", last).unwrap();
            store.sweep(1000).unwrap();
        });
        step("a mark", &|store| {
            let (oid, tid) = blob.get();
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.keep(oid, Some(tid), "history").unwrap();
            commit_txn(txn);
        });
        step("a deletion and a pack", &|store| {
            let (oid, tid) = blob.get();
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.delete(oid, tid).unwrap();
            let last = commit_txn(txn);
            store.pack(last).unwrap();
        });
        step("a revert", &|store| {
            store.pack_revert().unwrap();
        });
        step("a second pack", &|store| {
            store.pack(store.last_transaction()).unwrap();
        });
        clock.clock.advance(DAY);
        step("a close of the windows", &|store| {
            assert_eq!(store.close_windows().unwrap().windows.len(), 1);
        });
        assert_eq!(clock.walks(), 0, "log {enabled}");
    }
}

#[test]
fn a_store_without_a_count_walks_once_and_not_after_a_reopen() {
    let options = Options::default();
    let vfs = MemVfs::new();
    let (store, clock) = open(&vfs, &options);
    let (oid, tid) = commit_one(&store, b"");
    store.fold().unwrap();
    let bytes = store.stored_bytes();
    assert_eq!(clock.walks(), 0);
    remove_meta(&store, ROW).unwrap();
    drop(store);

    // The store writes nothing but its count.
    let (store, clock) = open(&vfs, &options);
    assert_eq!(store.count_stored_bytes().unwrap(), bytes);
    assert_eq!(store.count_stored_bytes().unwrap(), bytes);
    assert_eq!(clock.walks(), 1);
    drop(store);
    assert_eq!(check(&vfs, &options, "after the walk"), bytes);

    // A store that nobody asks for its number keeps none, and its commits
    // pass.
    let (store, _) = open(&vfs, &options);
    remove_meta(&store, ROW).unwrap();
    drop(store);
    let (store, clock) = open(&vfs, &options);
    commit(&store, oid, tid, &[4; 700]);
    drop(store);
    assert_eq!(clock.walks(), 0);
    let (store, clock) = open(&vfs, &options);
    let bytes = store.count_stored_bytes().unwrap();
    assert_eq!(clock.walks(), 1);
    drop(store);
    assert_eq!(check(&vfs, &options, "after a commit"), bytes);
}

#[test]
fn a_store_that_a_build_without_the_row_wrote_to_walks_again() {
    let options = Options::default();
    // Each write goes to the tables and leaves the row as it is, as a build
    // that does not know the row does.
    let writes: [(&str, Write); 4] = [
        ("a row more", &|store| {
            write_frame(store, Key::Sequence("other"), &[1; 40]).unwrap();
        }),
        ("another last tid", &|store| {
            let last = store.last_transaction().0 + 1;
            write_meta(store, "last_tid", &last.to_be_bytes()).unwrap();
        }),
        ("a row that does not decode", &|store| {
            write_meta(store, ROW, &[0; 23]).unwrap();
        }),
        ("an empty row", &|store| {
            write_meta(store, ROW, &[]).unwrap();
        }),
    ];
    for (what, write) in writes {
        let vfs = MemVfs::new();
        let (store, _) = open(&vfs, &options);
        let (oid, tid) = commit_one(&store, b"");
        write(&store);
        drop(store);

        // The first write before a walk removes the row, so it never counts
        // for a later state by chance.
        let copy = vfs.durable_copy();
        let (store, clock) = open(&copy, &options);
        commit(&store, oid, tid, &[4; 700]);
        store.fold().unwrap();
        assert!(remove_meta(&store, ROW).is_err(), "{what}: the row stays");
        assert_eq!(clock.walks(), 0, "{what}");
        drop(store);

        let (store, clock) = open(&vfs, &options);
        let bytes = store.count_stored_bytes().unwrap();
        assert_eq!(clock.walks(), 1, "{what}");
        drop(store);
        assert_eq!(check(&vfs, &options, what), bytes, "{what}");
    }
}

#[test]
fn a_read_only_open_reads_the_count() {
    let dir = fresh_dir("read-only");
    let store = Store::open(&dir).unwrap();
    commit_one(&store, b"");
    store.fold().unwrap();
    let bytes = store.stored_bytes();
    drop(store);
    // Until a walk ends, the length of the database file stands in.
    assert!(
        std::fs::metadata(dir.path().join("zoe.redb"))
            .unwrap()
            .len()
            > bytes
    );
    let store = Store::open_read_only(&dir).unwrap();
    assert_eq!(store.stored_bytes(), bytes);
}

#[test]
fn a_migrated_store_counts_its_rows() {
    let options = Options::default();
    let vfs = MemVfs::new();
    let (store, _) = open(&vfs, &options);
    commit_one(&store, b"");
    remove_meta(&store, ROW).unwrap();
    write_meta(&store, "format", b"ZOE format 6").unwrap();
    drop(store);
    Store::migrate_in(vfs.clone(), SystemClock).unwrap();
    let (store, clock) = open(&vfs, &options);
    let bytes = store.count_stored_bytes().unwrap();
    assert_eq!(clock.walks(), 1);
    drop(store);
    assert_eq!(check(&vfs, &options, "after a migration"), bytes);
}

/// The settings of a log with small segments, so that a crash image is
/// small. No fold starts by itself.
fn small() -> WriteLog {
    WriteLog {
        segment_bytes: 16 * 1024,
        ..held()
    }
}

/// Check each crash image of `vfs`: it opens with its exact number, and
/// walks only when `walks` says so.
fn check_images(vfs: &MemVfs, options: &Options, walks: impl Fn(usize) -> bool + Sync) {
    let images = vfs.crash_images();
    assert!(images.len() > 20, "{} images", images.len());
    let next = AtomicUsize::new(0);
    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while let Some(image) = images.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let vfs = image.vfs();
                    let (store, clock) = open(&vfs, options);
                    store.fold().unwrap();
                    let bytes = store.count_stored_bytes().unwrap();
                    assert!(walks(clock.walks()), "{image:?}: {} walks", clock.walks());
                    drop(store);
                    assert_eq!(bytes, recounted(&vfs, options), "{image:?}");
                }
            });
        }
    });
}

#[test]
fn every_crash_image_has_its_exact_number_and_no_walk() {
    for enabled in [true, false] {
        let options = Options {
            pack_gc: false,
            write_log: WriteLog { enabled, ..small() },
            ..Options::default()
        };
        let created = MemVfs::new();
        drop(open(&created, &options));
        let vfs = created.durable_copy();
        let (store, clock) = open(&vfs, &options);
        let oid = new_oid(&store);
        let first = commit(&store, oid, Tid::ZERO, &[1; 3000]);
        store
            .derivation_put(oid, first, "zoe.test", "name", &[7; 500], None)
            .unwrap();
        store.fold().unwrap();
        commit_kv(&store, Flavour::Durable, "registry", b"a", &[2; 300], None);
        store.sequence("intids").next().unwrap();
        let last = commit(&store, oid, first, &[2; 100]);
        store.pack(last).unwrap();
        store.stored_bytes();
        assert_eq!(clock.walks(), 0);
        check_images(&vfs, &options, |walks| walks == 0);
    }
}

#[test]
fn a_crash_during_the_write_of_the_first_count_leaves_none_or_the_right_one() {
    let options = Options {
        write_log: small(),
        ..Options::default()
    };
    let vfs = MemVfs::new();
    let (store, _) = open(&vfs, &options);
    let (oid, tid) = commit_one(&store, b"");
    remove_meta(&store, ROW).unwrap();
    drop(store);
    let vfs = vfs.durable_copy();
    let (store, clock) = open(&vfs, &options);
    store.count_stored_bytes().unwrap();
    assert_eq!(clock.walks(), 1);
    commit(&store, oid, tid, &[4; 700]);
    store.fold().unwrap();
    drop(store);
    check_images(&vfs, &options, |walks| walks <= 1);
}

#[test]
fn a_walk_beside_commits_gives_the_exact_number() {
    // Each commit goes to the tables, so it changes them during the walk.
    let options = Options {
        write_log: WriteLog {
            enabled: false,
            ..WriteLog::default()
        },
        ..Options::default()
    };
    let vfs = MemVfs::new();
    let (store, _) = open(&vfs, &options);
    for _ in 0..200 {
        commit_one(&store, b"");
    }
    remove_meta(&store, ROW).unwrap();
    drop(store);
    for _ in 0..20 {
        let copy = vfs.durable_copy();
        let (store, clock) = open(&copy, &options);
        let stop = AtomicBool::new(false);
        thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    while !stop.load(Ordering::Relaxed) {
                        commit_one(&store, b"");
                    }
                });
            }
            store.count_stored_bytes().unwrap();
            stop.store(true, Ordering::Relaxed);
        });
        assert_eq!(clock.walks(), 1);
        let bytes = store.stored_bytes();
        drop(store);
        assert_eq!(check(&copy, &options, "beside commits"), bytes);
    }
}
