//! Acceptance test of the forks in the core (ADR 0063).
//!
//! A fork is an overlay store over a base store at the fork tid F. A read
//! through the fork gives the base as of F, then the commits of the fork.
//! A write lands in the overlay with a tid after F. No byte of the base
//! changes.
//!
//! - Each read call through a new fork equals the same call on the base as
//!   of F, for a fork at the last tid and for a fork at an old tid.
//! - A commit on the fork reads back, and the base does not show it. A
//!   commit on the base after F does not show through the fork. A
//!   deletion on the fork hides an object of the base.
//! - The hash of every file of the base is the same before and after a run
//!   of commits, a pack and a close of the fork. A pack of a fork packs the
//!   overlay only.
//! - A base packed after F fails the open of the fork with `Fork`.
//! - A fork of a fork reads through both levels.
//! - The crash simulation at each point of a commit of the fork loses no
//!   acknowledged commit.
//! - A flipped bit of a frame of the base, read through the fork, gives
//!   `CorruptRecord`. A flipped bit of a fork row of `meta` fails the open
//!   of the fork.

mod common;

use std::io::{Read, Write};
use std::path::Path;

use common::files::files;
use common::stores::held_options as held;
use zoe_core::testing::format::fork;
use zoe_core::testing::{self, Key, commit, commit_as, commit_root, new_oid};
use zoe_core::vfs::{CrashImage, MemVfs};
use zoe_core::{Oid, Options, Store, SystemClock, Tid, ZoeError};

/// A pickle of a persistent class with no reference.
fn pickle(n: u8) -> Vec<u8> {
    let mut data = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00dataq\x02}q\x03X\x01\x00\x00\x00nq\x04K"
        .to_vec();
    data.push(n);
    data.extend_from_slice(b"ss.");
    data
}

/// What a base holds: each oid with the tids of its records, and the tid
/// of each commit.
struct Base {
    oids: Vec<Oid>,
    tids: Vec<Tid>,
    /// The oid and the tid of the blob record.
    blob: (Oid, Tid),
}

/// Write a base into the store in `dir`: five commits of objects, an
/// object with a blob, an object written after the third commit only, and
/// a deletion. Close the store.
fn write_base(dir: &Path) -> Base {
    let store = Store::open(dir).unwrap();
    let base = fill(&store);
    drop(store);
    base
}

/// Fill `store` as `write_base` does.
fn fill(store: &Store) -> Base {
    let mut oids = Vec::new();
    let mut tids = Vec::new();
    let a = new_oid(store);
    let b = new_oid(store);
    oids.extend([a, b]);
    tids.push(commit_as(
        store,
        (b"alice", b"first", b"\x80\x03}q\x00."),
        &[(a, Tid::ZERO, pickle(1)), (b, Tid::ZERO, pickle(2))],
    ));
    tids.push(commit(store, a, tids[0], &pickle(3)));
    // A blob.
    let c = new_oid(store);
    oids.push(c);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of the blob of the base")
        .unwrap();
    let mut txn = store.tpc_begin(b"bob", b"a blob", b"").unwrap();
    txn.store_blob(c, Tid::ZERO, &pickle(4), file).unwrap();
    txn.vote().unwrap();
    tids.push(txn.finish().unwrap());
    // An object of the later commits only.
    let d = new_oid(store);
    oids.push(d);
    tids.push(commit(store, d, Tid::ZERO, &pickle(5)));
    // A deletion of b.
    let mut txn = store.tpc_begin(b"", b"delete", b"").unwrap();
    txn.delete(b, tids[0]).unwrap();
    txn.vote().unwrap();
    tids.push(txn.finish().unwrap());
    let blob = (c, tids[2]);
    Base { oids, tids, blob }
}

/// The answer of a `load_before`: the pickle and its serial, or none.
type Load = Result<Option<(Vec<u8>, Tid)>, String>;

/// One entry of a history: the tid, the user, the description, the size.
type HistoryEntry = (Tid, Vec<u8>, Vec<u8>, u64);

/// One transaction of the iterator: the tid, the user, the description,
/// the extension and the records.
type Transaction = (Tid, Vec<u8>, Vec<u8>, Vec<u8>, Vec<(Oid, Option<Vec<u8>>)>);

/// The reads of a store as of `at`, for the oids of `base`: each call of
/// the read API whose answer depends only on the commits at or before
/// `at`.
#[derive(Debug, PartialEq)]
struct View {
    loads: Vec<Load>,
    serials: Vec<Result<Vec<u8>, String>>,
    histories: Vec<Vec<HistoryEntry>>,
    transactions: Vec<Transaction>,
    undo_log: Vec<(Tid, Vec<u8>, Vec<u8>)>,
    blob: Vec<u8>,
}

fn error(e: ZoeError) -> String {
    match e {
        ZoeError::NotFound { oid } => format!("not found {oid:?}"),
        other => panic!("{other}"),
    }
}

/// Return the view of `store` as of `at`, for `base`.
fn view(store: &Store, base: &Base, at: Tid) -> View {
    let after = Tid(at.0 + 1);
    let loads = base
        .oids
        .iter()
        .map(|&oid| {
            // An oid with no record at or before `at` does not exist as of
            // `at`.
            match store.load_before(oid, after) {
                Ok(Some(r)) => Ok(Some((r.data, r.serial))),
                Ok(None) => Err(format!("not found {oid:?}")),
                Err(e) => Err(error(e)),
            }
        })
        .collect();
    let mut serials = Vec::new();
    let mut histories = Vec::new();
    for &oid in &base.oids {
        let history: Vec<_> = match store.history(oid, 100) {
            Ok(entries) => entries
                .into_iter()
                .filter(|e| e.tid <= at)
                .map(|e| (e.tid, e.user, e.description, e.size))
                .collect(),
            Err(ZoeError::NotFound { .. }) => Vec::new(),
            Err(e) => panic!("{e}"),
        };
        for &(tid, ..) in &history {
            serials.push(store.load_serial(oid, tid).map_err(error));
        }
        histories.push(history);
    }
    let transactions = store
        .iterator(None, Some(at))
        .unwrap()
        .map(|txn| {
            let txn = txn.unwrap();
            let records = txn.records.into_iter().map(|r| (r.oid, r.data)).collect();
            (txn.tid, txn.user, txn.description, txn.extension, records)
        })
        .collect();
    let undo_log = store
        .undo_log(after, 100)
        .unwrap()
        .into_iter()
        .map(|row| (row.tid, row.user, row.description))
        .collect();
    let (oid, tid) = base.blob;
    let mut blob = Vec::new();
    if tid <= at {
        store
            .open_blob(oid, tid)
            .unwrap()
            .read_to_end(&mut blob)
            .unwrap();
    }
    View {
        loads,
        serials,
        histories,
        transactions,
        undo_log,
        blob,
    }
}

/// Return the oid and the tid of each current record of `store`, through
/// `record_iternext`.
fn current(store: &Store) -> Vec<(Oid, Tid)> {
    let mut out = Vec::new();
    let mut next = None;
    while let Some(record) = store.record_iternext(next).unwrap() {
        out.push((record.oid, record.tid));
        next = record.next;
        if next.is_none() {
            break;
        }
    }
    out
}

/// Return the number of oids of `base` whose first record is at or
/// before `at`.
fn count_at(store: &Store, base: &Base, at: Tid) -> u64 {
    base.oids
        .iter()
        .filter(|&&oid| match store.history(oid, 100) {
            Ok(entries) => entries.iter().any(|e| e.tid <= at),
            Err(_) => false,
        })
        .count() as u64
}

#[test]
fn each_read_through_a_new_fork_equals_the_base_as_of_the_fork_tid() {
    let root = testing::fresh_dir("fork-reads");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    let last = *base.tids.last().unwrap();
    // A fork at the last tid, and a fork at the tid of the blob, before
    // the object d and the deletion of b.
    for (name, at) in [("last", None), ("old", Some(base.tids[2]))] {
        let fork_dir = root.join(name);
        let before = files(&base_dir);
        let tid = Store::create_fork(&base_dir, &fork_dir, at, None).unwrap();
        assert_eq!(tid, at.unwrap_or(last), "{name}");
        let expected = {
            let store = Store::open_read_only(&base_dir).unwrap();
            (view(&store, &base, tid), count_at(&store, &base, tid))
        };
        let store = Store::open(&fork_dir).unwrap();
        let info = store.fork_info().unwrap();
        assert_eq!(info.tid, tid);
        assert_ne!(info.branch, 0);
        assert_eq!(store.last_transaction(), tid, "{name}");
        let seen = view(&store, &base, Tid(u64::MAX - 1));
        assert_eq!(seen, expected.0, "{name}");
        assert_eq!(view(&store, &base, tid), expected.0, "{name}");
        // The current records are the loads that are not deletions.
        let live: Vec<(Oid, Tid)> = base
            .oids
            .iter()
            .zip(&seen.loads)
            .filter_map(|(&oid, load)| match load {
                Ok(Some((_, serial))) => Some((oid, *serial)),
                _ => None,
            })
            .collect();
        assert_eq!(current(&store), live, "{name}");
        assert_eq!(store.object_count(), Some(expected.1), "{name}");
        // The blob file of a record of the base is the file of the base.
        if base.blob.1 <= tid {
            let path = store.blob_path(base.blob.0, base.blob.1).unwrap();
            assert!(path.starts_with(&base_dir), "{}", path.display());
        }
        // The new oids continue the oids of the base.
        assert!(store.new_oid().unwrap() > *base.oids.iter().max().unwrap());
        drop(store);
        assert!(
            files(&base_dir) == before,
            "{name}: a byte of the base changed"
        );
    }
}

#[test]
fn a_commit_on_the_fork_reads_back_and_the_base_does_not_show_it() {
    let root = testing::fresh_dir("fork-commit");
    let base_dir = root.join("base");
    let fork_dir = root.join("fork");
    let base = write_base(&base_dir);
    let before = files(&base_dir);
    let fork_tid = Store::create_fork(&base_dir, &fork_dir, None, None).unwrap();
    let a = base.oids[0];
    let (_, serial_a) = {
        let store = Store::open_read_only(&base_dir).unwrap();
        store.load(a).unwrap()
    };
    let store = Store::open(&fork_dir).unwrap();
    let count = store.object_count().unwrap();
    let new = store.new_oid().unwrap();
    let tid = testing::commit_all(
        &store,
        &[(a, serial_a, pickle(10)), (new, Tid::ZERO, pickle(11))],
    );
    assert!(tid > fork_tid);
    assert_eq!(store.load(a).unwrap(), (pickle(10), tid));
    assert_eq!(store.load(new).unwrap(), (pickle(11), tid));
    assert_eq!(store.object_count(), Some(count + 1));
    assert_eq!(store.last_transaction(), tid);
    // The history of a gives the commit of the fork, then the base.
    let history: Vec<Tid> = store
        .history(a, 10)
        .unwrap()
        .into_iter()
        .map(|e| e.tid)
        .collect();
    assert_eq!(history, [tid, base.tids[1], base.tids[0]]);
    // The iterator and the undo log give the base, then the fork.
    let tids: Vec<Tid> = store
        .iterator(None, None)
        .unwrap()
        .map(|t| t.unwrap().tid)
        .collect();
    assert_eq!(tids, [&base.tids[..], &[tid]].concat());
    assert_eq!(store.undo_log(Tid::MAX, 1).unwrap()[0].tid, tid);
    // A new blob of the fork lives in the folder of the fork.
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"a blob of the fork").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store_blob(new, tid, &pickle(12), file).unwrap();
    txn.vote().unwrap();
    let blob_tid = txn.finish().unwrap();
    let mut bytes = Vec::new();
    store
        .open_blob(new, blob_tid)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes, b"a blob of the fork");
    assert!(
        store
            .blob_path(new, blob_tid)
            .unwrap()
            .starts_with(&fork_dir)
    );
    // Each frame of the overlay carries the branch id of the fork.
    let branch = store.fork_info().unwrap().branch;
    for key in [Key::Record(a, tid), Key::Txn(tid), Key::Blob(new, blob_tid)] {
        let frame = testing::read_frame(&store, key).unwrap();
        assert_eq!(frame[4..8], branch.to_le_bytes(), "{key:?}");
    }
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    let base_store = Store::open_read_only(&base_dir).unwrap();
    assert_eq!(base_store.load(a).unwrap(), (pickle(3), serial_a));
    assert!(matches!(
        base_store.load(new),
        Err(ZoeError::NotFound { .. })
    ));
    assert_eq!(base_store.last_transaction(), fork_tid);
    drop(base_store);
    // The fork opens again with its commits.
    let store = Store::open(&fork_dir).unwrap();
    assert_eq!(store.load(a).unwrap(), (pickle(10), tid));
    assert_eq!(store.last_transaction(), blob_tid);
}

/// The log of a fork starts short, so a new fork takes about 2 MB of disk.
/// It grows with the commits of the fork.
#[test]
fn a_new_fork_with_a_commit_takes_about_2_mb_of_disk() {
    let root = testing::fresh_dir("fork-size");
    let (base_dir, fork_dir) = (root.join("base"), root.join("fork"));
    write_base(&base_dir);
    Store::create_fork(&base_dir, &fork_dir, None, None).unwrap();
    let fork = Store::open_with(&fork_dir, held()).unwrap();
    let size = || files(&fork_dir).values().map(Vec::len).sum::<usize>();
    let oid = new_oid(&fork);
    let mut serial = commit(&fork, oid, Tid::ZERO, &pickle(1));
    assert!(size() < 2_200_000, "{} bytes", size());

    // Three megabytes go into the log.
    let large = |n: u8| [pickle(n), vec![n; 30_000]].concat();
    for n in 0..100 {
        serial = commit(&fork, oid, serial, &large(n));
    }
    assert!(size() > 3_000_000, "{} bytes", size());
    assert_eq!(fork.load(oid).unwrap(), (large(99), serial));
    drop(fork);
    let fork = Store::open(&fork_dir).unwrap();
    assert_eq!(fork.load(oid).unwrap(), (large(99), serial));
}

#[test]
fn a_commit_on_the_base_after_the_fork_tid_does_not_show_through_the_fork() {
    // A fork of an open store reads the store as of the fork tid, while
    // the store commits.
    let root = testing::fresh_dir("fork-base-moves");
    // No object of `fill` is reachable from the root. A pack without
    // garbage collection keeps the newest record of each at the pack tid.
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    let base_store = Store::open_with(root.join("base"), options).unwrap();
    let base = fill(&base_store);
    let a = base.oids[0];
    let (_, serial) = base_store.load(a).unwrap();
    let store = base_store
        .fork_to(root.join("fork"), Options::default(), true)
        .unwrap();
    let fork_tid = store.fork_info().unwrap().tid;
    let later = commit(&base_store, a, serial, &pickle(20));
    let e = new_oid(&base_store);
    commit(&base_store, e, Tid::ZERO, &pickle(21));
    assert_eq!(store.load(a).unwrap(), (pickle(3), serial));
    assert_eq!(store.last_transaction(), fork_tid);
    let tids: Vec<Tid> = store
        .iterator(None, None)
        .unwrap()
        .map(|t| t.unwrap().tid)
        .collect();
    assert_eq!(tids, base.tids);
    assert!(store.history(a, 10).unwrap().iter().all(|e| e.tid != later));
    // A pack of the base stops at the fork tid while the fork is open.
    base_store.pack(Tid::MAX).unwrap();
    assert!(base_store.pack_watermark().unwrap() <= fork_tid);
    assert_eq!(store.load(a).unwrap(), (pickle(3), serial));
    drop(store);

    // A fork from a folder reads the base as of its fork tid after the
    // base moved on. The pack above stopped at the first fork tid, so that
    // tid is the oldest tid of a new fork.
    let fork_dir = root.join("folder-fork");
    drop(base_store);
    let at = fork_tid;
    let fork_tid = Store::create_fork(root.join("base"), &fork_dir, Some(at), None).unwrap();
    assert_eq!(fork_tid, at);
    let base_store = Store::open(root.join("base")).unwrap();
    let (_, now) = base_store.load(a).unwrap();
    commit(&base_store, a, now, &pickle(22));
    drop(base_store);
    let store = Store::open(&fork_dir).unwrap();
    assert_eq!(store.load(a).unwrap(), (pickle(3), base.tids[1]));
    assert!(matches!(store.load(e), Err(ZoeError::NotFound { .. })));
}

#[test]
fn a_deletion_on_the_fork_hides_an_object_of_the_base() {
    let root = testing::fresh_dir("fork-delete");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    let d = base.oids[3];
    let (_, serial) = store.load(d).unwrap();
    let count = store.object_count();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.delete(d, serial).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    assert!(matches!(store.load(d), Err(ZoeError::NotFound { .. })));
    assert!(matches!(
        store.load_before(d, Tid::MAX),
        Err(ZoeError::NotFound { .. })
    ));
    assert_eq!(store.object_count(), count);
    drop(store);
    let base_store = Store::open_read_only(&base_dir).unwrap();
    assert_eq!(base_store.load(d).unwrap().1, base.tids[3]);
}

#[test]
fn an_undo_through_the_fork_reaches_a_transaction_of_the_base_and_writes_the_overlay() {
    let root = testing::fresh_dir("fork-undo");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    let before = files(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    let a = base.oids[0];
    // The undo log lists the transactions of the base.
    let logged: Vec<Tid> = store
        .undo_log(Tid::MAX, 100)
        .unwrap()
        .into_iter()
        .map(|row| row.tid)
        .collect();
    let mut expected = base.tids.clone();
    expected.reverse();
    assert_eq!(logged, expected);
    // The undo of the second commit of the base gives a its first state.
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    let undone = txn.undo(base.tids[1]).unwrap();
    assert!(undone.conflicts.is_empty());
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    assert_eq!(store.load(a).unwrap(), (pickle(1), tid));
    // The undo of a blob record of the base copies the blob file.
    let (c, _) = base.blob;
    let (_, serial) = store.load(c).unwrap();
    let blob = commit(&store, c, serial, &pickle(30));
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    txn.undo(blob).unwrap();
    txn.vote().unwrap();
    let restored = txn.finish().unwrap();
    let mut bytes = Vec::new();
    store
        .open_blob(c, restored)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes, b"the bytes of the blob of the base");
    assert!(
        store
            .blob_path(c, restored)
            .unwrap()
            .starts_with(root.join("fork"))
    );
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
}

#[test]
fn the_base_keeps_every_byte_across_commits_a_pack_and_a_close() {
    let root = testing::fresh_dir("fork-bytes");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    // The pack of the fork reads the root object of the base.
    commit_root(&Store::open(&base_dir).unwrap());
    let before = files(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    let mut serial = store.load(base.oids[0]).unwrap().1;
    for n in 0..20 {
        serial = commit(&store, base.oids[0], serial, &pickle(40 + n));
        let oid = store.new_oid().unwrap();
        commit(&store, oid, Tid::ZERO, &pickle(n));
    }
    store.sync().unwrap();
    let dry = store.pack_dry_run(Tid::MAX).unwrap();
    assert_eq!(store.pack(Tid::MAX).unwrap(), dry);
    assert_eq!(store.load(base.oids[0]).unwrap().1, serial);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    // A read-only open of the fork changes no byte of the base either.
    let store = Store::open_read_only(root.join("fork")).unwrap();
    assert_eq!(store.load(base.oids[0]).unwrap().1, serial);
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
}

#[test]
fn a_fork_takes_a_shared_lock_of_its_base() {
    let root = testing::fresh_dir("fork-lock");
    let base_dir = root.join("base");
    write_base(&base_dir);
    Store::create_fork(&base_dir, root.join("one"), None, None).unwrap();
    Store::create_fork(&base_dir, root.join("two"), None, None).unwrap();
    // Two forks read one base at once.
    let one = Store::open(root.join("one")).unwrap();
    let two = Store::open_read_only(root.join("two")).unwrap();
    // No writer opens the base while a fork holds it.
    assert!(matches!(Store::open(&base_dir), Err(ZoeError::Locked)));
    drop((one, two));
    // No fork opens a base that a writer holds.
    let writer = Store::open(&base_dir).unwrap();
    assert!(matches!(
        Store::open(root.join("one")),
        Err(ZoeError::Locked)
    ));
    assert!(matches!(
        Store::create_fork(&base_dir, root.join("three"), None, None),
        Err(ZoeError::Locked)
    ));
    drop(writer);
    Store::open(root.join("one")).unwrap();
}

#[test]
fn the_open_of_a_fork_refuses_a_base_that_is_gone_packed_or_another_store() {
    let root = testing::fresh_dir("fork-refusals");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    let at = base.tids[2];
    Store::create_fork(&base_dir, root.join("fork"), Some(at), None).unwrap();
    // A base packed after the fork tid.
    let store = Store::open(&base_dir).unwrap();
    commit_root(&store);
    store.pack(Tid::MAX).unwrap();
    drop(store);
    match Store::open(root.join("fork")) {
        Err(ZoeError::Fork(text)) => assert!(text.contains("packed"), "{text}"),
        other => panic!("{:?}", other.err()),
    }
    match Store::open_read_only(root.join("fork")) {
        Err(ZoeError::Fork(text)) => assert!(text.contains("packed"), "{text}"),
        other => panic!("{:?}", other.err()),
    }
    // A fork at a tid that a pack passed is refused at its creation.
    assert!(matches!(
        Store::create_fork(&base_dir, root.join("late"), Some(at), None),
        Err(ZoeError::Fork(_))
    ));
    // A pack at the fork tid or before removes nothing that the fork reads.
    let base_dir = root.join("base-two");
    write_base(&base_dir);
    let last = commit_root(&Store::open(&base_dir).unwrap());
    Store::create_fork(&base_dir, root.join("fork-two"), None, None).unwrap();
    Store::open(&base_dir).unwrap().pack(last).unwrap();
    Store::open(root.join("fork-two")).unwrap();
    // Another store at the path of the base.
    std::fs::rename(&base_dir, root.join("moved")).unwrap();
    match Store::open(root.join("fork-two")) {
        Err(ZoeError::Fork(text)) => assert!(text.contains("missing"), "{text}"),
        other => panic!("{:?}", other.err()),
    }
    write_base(&base_dir);
    match Store::open(root.join("fork-two")) {
        Err(ZoeError::Fork(text)) => assert!(text.contains("not the base"), "{text}"),
        other => panic!("{:?}", other.err()),
    }
    // A copy of the base is the base.
    std::fs::remove_dir_all(&base_dir).unwrap();
    std::fs::rename(root.join("moved"), &base_dir).unwrap();
    Store::open(root.join("fork-two")).unwrap();
    // A target that exists and is not empty.
    std::fs::write(root.join("full"), b"").unwrap();
    assert!(Store::create_fork(&base_dir, root.join("fork-two"), None, None).is_err());
}

#[test]
fn a_fork_refuses_a_base_that_was_not_closed_cleanly() {
    let root = testing::fresh_dir("fork-unclean");
    let base_dir = root.join("base");
    write_base(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    // A base whose log holds commits that no fold wrote: a copy of the
    // folder of a writer that did not close.
    let store = Store::open_with(&base_dir, held()).unwrap();
    let oid = new_oid(&store);
    commit(&store, oid, Tid::ZERO, &pickle(1));
    let copy = root.join("copy");
    copy_dir(&base_dir, &copy);
    drop(store);
    match Store::create_fork(&copy, root.join("other"), None, None) {
        Err(ZoeError::Fork(text)) => assert!(text.contains("closed cleanly"), "{text}"),
        other => panic!("{other:?}"),
    }
}

fn copy_dir(from: &Path, to: &Path) {
    for (path, bytes) in files(from) {
        let target = to.join(path.strip_prefix(from).unwrap());
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, bytes).unwrap();
    }
}

#[test]
fn a_fork_of_a_fork_reads_through_both() {
    let root = testing::fresh_dir("fork-of-fork");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    let one_dir = root.join("one");
    Store::create_fork(&base_dir, &one_dir, None, None).unwrap();
    let one = Store::open(&one_dir).unwrap();
    let a = base.oids[0];
    let (_, serial) = one.load(a).unwrap();
    let in_one = commit(&one, a, serial, &pickle(50));
    let new = one.new_oid().unwrap();
    commit(&one, new, Tid::ZERO, &pickle(51));
    let branch_one = one.fork_info().unwrap().branch;
    drop(one);
    let before = (files(&base_dir), files(&one_dir));
    let two_dir = root.join("two");
    let tid = Store::create_fork(&one_dir, &two_dir, None, None).unwrap();
    let two = Store::open(&two_dir).unwrap();
    assert_ne!(two.fork_info().unwrap().branch, branch_one);
    assert_eq!(two.load(a).unwrap(), (pickle(50), in_one));
    assert_eq!(two.load(new).unwrap().0, pickle(51));
    assert_eq!(two.load(base.oids[3]).unwrap().1, base.tids[3]);
    let mut blob = Vec::new();
    two.open_blob(base.blob.0, base.blob.1)
        .unwrap()
        .read_to_end(&mut blob)
        .unwrap();
    assert_eq!(blob, b"the bytes of the blob of the base");
    let history: Vec<Tid> = two.history(a, 10).unwrap().iter().map(|e| e.tid).collect();
    assert_eq!(history, [in_one, base.tids[1], base.tids[0]]);
    let mine = commit(&two, a, in_one, &pickle(52));
    assert!(mine > tid);
    assert_eq!(two.load(a).unwrap(), (pickle(52), mine));
    // Both levels below hold their shared locks.
    assert!(matches!(Store::open(&one_dir), Err(ZoeError::Locked)));
    assert!(matches!(Store::open(&base_dir), Err(ZoeError::Locked)));
    drop(two);
    assert!((files(&base_dir), files(&one_dir)) == before);
    let one = Store::open(&one_dir).unwrap();
    assert_eq!(one.load(a).unwrap(), (pickle(50), in_one));
}

#[test]
fn every_crash_image_of_the_commits_of_a_fork_keeps_each_acknowledged_commit() {
    let base_store = Store::open_vfs(MemVfs::new()).unwrap();
    let base = fill(&base_store);
    // The overlay, made and closed, so the images start after its
    // creation.
    let vfs = MemVfs::new();
    drop(
        base_store
            .fork_in(vfs.clone(), SystemClock, held())
            .unwrap(),
    );
    let vfs = vfs.durable_copy();
    let store = base_store
        .fork_in(vfs.clone(), SystemClock, held())
        .unwrap();
    let a = base.oids[0];
    let mut serial = store.load(a).unwrap().1;
    let mut commits = Vec::new();
    for n in 0..4u8 {
        if n == 2 {
            store.fold().unwrap();
            vfs.mark("folded");
        }
        let oid = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, &pickle(n)).unwrap();
        txn.store(a, serial, &pickle(60 + n)).unwrap();
        txn.vote().unwrap();
        serial = txn.finish().unwrap();
        commits.push((oid, serial));
        vfs.mark(&format!("acknowledged {n}"));
    }
    let images = vfs.crash_images();
    drop(store);
    assert!(images.iter().any(|image| image.is_after("acknowledged 3")));
    for image in &images {
        let store = reopen(&base_store, image);
        let held: Vec<bool> = commits
            .iter()
            .map(|&(oid, tid)| match store.load(oid) {
                Ok((_, serial)) => {
                    assert_eq!(serial, tid, "{image:?}");
                    true
                }
                Err(ZoeError::NotFound { .. }) => false,
                Err(e) => panic!("{image:?}: {e}"),
            })
            .collect();
        let prefix = held.iter().take_while(|&&p| p).count();
        assert!(held[prefix..].iter().all(|&p| !p), "{image:?}: {held:?}");
        for (n, &p) in held.iter().enumerate() {
            if image.is_after(&format!("acknowledged {n}")) {
                assert!(p, "{image:?}: acknowledged commit {n} is lost");
            }
        }
        // The object of the base reads at the last commit that the image
        // holds, or at its state in the base.
        let expected = match prefix {
            0 => (pickle(3), base.tids[1]),
            n => (pickle(60 + n as u8 - 1), commits[n - 1].1),
        };
        assert_eq!(store.load(a).unwrap(), expected, "{image:?}");
    }
}

fn reopen(base: &Store, image: &CrashImage) -> Store {
    base.fork_in(image.vfs(), SystemClock, held())
        .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"))
}

#[test]
fn a_flipped_bit_of_a_frame_of_the_base_read_through_the_fork_is_corrupt_record() {
    let root = testing::fresh_dir("fork-flip-base");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    let a = base.oids[0];
    let tid = base.tids[1];
    {
        let store = Store::open(&base_dir).unwrap();
        let mut frame = testing::read_frame(&store, Key::Record(a, tid)).unwrap();
        let at = frame.len() - 2;
        frame[at] ^= 0x10;
        testing::write_frame(&store, Key::Record(a, tid), &frame).unwrap();
    }
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    match store.load(a) {
        Err(ZoeError::CorruptRecord { oid, tid: t }) => assert_eq!((oid, t), (a, tid)),
        other => panic!("{other:?}"),
    }
    match store.load_serial(a, tid) {
        Err(ZoeError::CorruptRecord { oid, tid: t }) => assert_eq!((oid, t), (a, tid)),
        other => panic!("{other:?}"),
    }
    // The fork of an open store gives the same.
    let vfs = MemVfs::new();
    let base_store = Store::open_vfs(vfs.clone()).unwrap();
    let mem = fill(&base_store);
    let (oid, tid) = (mem.oids[0], mem.tids[1]);
    let mut frame = testing::read_frame(&base_store, Key::Record(oid, tid)).unwrap();
    frame[40] ^= 0x01;
    testing::write_frame(&base_store, Key::Record(oid, tid), &frame).unwrap();
    let store = base_store
        .fork_in(MemVfs::new(), SystemClock, Options::default())
        .unwrap();
    assert!(matches!(
        store.load(oid),
        Err(ZoeError::CorruptRecord { .. })
    ));
    // A frame of the base is not a frame of the overlay: the branch ids
    // differ. Written into the overlay, it is a damaged record there.
    let (_, serial) = store.load(mem.oids[3]).unwrap();
    let mine = commit(&store, mem.oids[3], serial, &pickle(70));
    let frame = testing::read_frame(&store, Key::Record(mem.oids[3], mine)).unwrap();
    let mut other_branch = frame.clone();
    other_branch[4..8].copy_from_slice(&0u32.to_le_bytes());
    // Keep the checksum valid for the branch id 0.
    let resealed = reseal_record(mem.oids[3], mine, &other_branch);
    testing::write_frame(&store, Key::Record(mem.oids[3], mine), &resealed).unwrap();
    assert!(matches!(
        store.load(mem.oids[3]),
        Err(ZoeError::CorruptRecord { .. })
    ));
}

/// Return `frame`, a record frame of `oid` at `tid`, with its checksum
/// computed again over its header and its payload.
fn reseal_record(oid: Oid, tid: Tid, frame: &[u8]) -> Vec<u8> {
    use xxhash_rust::xxh3::Xxh3;
    let key = testing::format::record_key(oid, tid);
    let mut out = frame.to_vec();
    let mut hasher = Xxh3::new();
    hasher.update(&[testing::format::KeySpace::Records.tag()]);
    hasher.update(&key);
    hasher.update(&out[..24]);
    hasher.update(&out[testing::format::HEADER_LEN..]);
    out[24..32].copy_from_slice(&hasher.digest().to_le_bytes());
    out
}

#[test]
fn a_flipped_bit_of_a_fork_row_of_meta_fails_the_open_of_the_fork() {
    let root = testing::fresh_dir("fork-flip-meta");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    let at = base.tids[2];
    let proof = fork::base_txn(at, b"bob", b"a blob", b"");
    for (n, (row, bit)) in [
        (fork::FORK_BASE, 0usize),
        (fork::FORK_BASE, 3),
        (fork::FORK_TID, 0),
        (fork::FORK_TID, 9),
        (fork::FORK_BASE_TXN, 0),
        (fork::FORK_BASE_TXN, 61),
        (fork::FORK_BRANCH, 0),
        (fork::FORK_BRANCH, 7),
    ]
    .into_iter()
    .enumerate()
    {
        let dir = root.join(format!("fork-{n}"));
        Store::create_fork(&base_dir, &dir, Some(at), None).unwrap();
        let store = Store::open(&dir).unwrap();
        let info = store.fork_info().unwrap();
        // A commit of the fork, so the overlay holds frames.
        let oid = store.new_oid().unwrap();
        commit(&store, oid, Tid::ZERO, &pickle(1));
        let value: Vec<u8> = match row {
            fork::FORK_BASE => info.base.to_str().unwrap().as_bytes().to_vec(),
            fork::FORK_TID => info.tid.0.to_be_bytes().to_vec(),
            fork::FORK_BASE_TXN => proof.to_be_bytes().to_vec(),
            fork::FORK_BRANCH => fork::encode_branch(info.branch).unwrap().to_vec(),
            other => panic!("{other}"),
        };
        let mut flipped = value.clone();
        let byte = flipped.len() - 1 - bit / 8;
        flipped[byte] ^= 1 << (bit % 8);
        testing::write_meta(&store, row, &flipped).unwrap();
        drop(store);
        assert!(
            Store::open(&dir).is_err(),
            "{row}, bit {bit}: the fork opened"
        );
        assert!(
            Store::open_read_only(&dir).is_err(),
            "{row}, bit {bit}: the fork opened"
        );
    }
}
