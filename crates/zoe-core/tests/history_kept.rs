//! Acceptance test of `history` with the kept revisions (ADR 0069, section
//! 6; ADR 0066, section 7).
//!
//! - After a pack, `history(oid)` gives the records of the oid and its kept
//!   revisions, newest first, with and without garbage collection, with
//!   and without the write-ahead log. A kept revision has its tid, the
//!   length of its pickle, and the user and the description of its
//!   transaction. When a pack removed the row of its transaction, its user
//!   and its description are empty: no `CorruptTxn`.
//! - `size` bounds the entries of both kinds together.
//! - An object that no reader reaches has no record after a pack with
//!   garbage collection; its history gives its kept revisions.
//! - `load_serial` reads each entry. `load_before` does not give a kept
//!   revision.
//! - The history of a fork gives the records of its overlay, then the
//!   records and the kept revisions of its base up to the fork tid.
//! - An oid with no record and no kept revision is `NotFound`.

use zoe_core::vfs::MemVfs;
use zoe_core::{HistoryEntry, Oid, Options, Store, SystemClock, Tid, WriteLog, ZoeError};

const ROOT: Oid = Oid(0);
const OWNER: &str = "versions/a";

fn global(p: &mut Vec<u8>, module: &str, name: &str) {
    p.push(b'c');
    p.extend_from_slice(module.as_bytes());
    p.push(b'\n');
    p.extend_from_slice(name.as_bytes());
    p.push(b'\n');
}

fn text(p: &mut Vec<u8>, s: &str) {
    p.push(b'X');
    p.extend_from_slice(&(s.len() as u32).to_le_bytes());
    p.extend_from_slice(s.as_bytes());
}

/// Return a protocol-3 record of a mapping whose state holds `title` and a
/// reference to each oid of `refs`.
fn record(title: &str, refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03".to_vec();
    global(&mut p, "persistent.mapping", "PersistentMapping");
    p.extend_from_slice(b".\x80\x03}(");
    text(&mut p, "title");
    text(&mut p, title);
    for (i, oid) in refs.iter().enumerate() {
        text(&mut p, &format!("ref{i}"));
        p.extend_from_slice(b"C\x08");
        p.extend_from_slice(&oid.0.to_be_bytes());
        global(&mut p, "app.content", "Item");
        p.extend_from_slice(b"\x86Q");
    }
    p.extend_from_slice(b"u.");
    p
}

fn open(gc: bool, log: bool) -> Store {
    let options = Options {
        pack_gc: gc,
        write_log: WriteLog {
            enabled: log,
            ..WriteLog::default()
        },
        ..Options::default()
    };
    Store::open_full(MemVfs::new(), SystemClock, options).unwrap()
}

/// One write of a commit.
enum Step<'a> {
    Record(Oid, Tid, &'a [u8]),
    Keep(Oid, Option<Tid>),
}

/// Commit `writes` as the user `user`, with the description `user` too.
/// Return the tid.
fn commit(store: &Store, user: &str, writes: &[Step<'_>]) -> Tid {
    let mut txn = store
        .tpc_begin(user.as_bytes(), user.as_bytes(), b"")
        .unwrap();
    for write in writes {
        match write {
            Step::Record(oid, serial, data) => txn.store(*oid, *serial, data).unwrap(),
            Step::Keep(oid, tid) => txn.keep(*oid, *tid, OWNER).unwrap(),
        }
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// The tid, the user, the description and the size of each entry.
fn entries(history: &[HistoryEntry]) -> Vec<(Tid, String, String, u64)> {
    history
        .iter()
        .map(|entry| {
            (
                entry.tid,
                String::from_utf8(entry.user.clone()).unwrap(),
                String::from_utf8(entry.description.clone()).unwrap(),
                entry.size,
            )
        })
        .collect()
}

fn entry(tid: Tid, user: &str, data: &[u8]) -> (Tid, String, String, u64) {
    (tid, user.to_owned(), user.to_owned(), data.len() as u64)
}

/// The store of the main scenario, and what it wrote.
struct Scenario {
    a: Oid,
    c: Oid,
    tids: [Tid; 5],
}

/// Write the main scenario:
///
/// 1. The root holds a, c and d; a, c and d are new.
/// 2. a changes, with a keep of a at 1 and of c at 1.
/// 3. a changes, with a keep of the record that the commit writes.
/// 4. a changes. The root drops c.
/// 5. a changes.
///
/// After a pack at 5, d keeps the row of 1, and the root the row of 4. The
/// rows of 2 and 3 hold only records that the pack removes.
fn scenario(store: &Store) -> Scenario {
    let (a, c, d) = (Oid(1), Oid(2), Oid(3));
    let t1 = commit(
        store,
        "one",
        &[
            Step::Record(ROOT, Tid::ZERO, &record("root", &[a, c, d])),
            Step::Record(a, Tid::ZERO, &record("a1", &[])),
            Step::Record(c, Tid::ZERO, &record("c1", &[])),
            Step::Record(d, Tid::ZERO, &record("d1", &[])),
        ],
    );
    let t2 = commit(
        store,
        "two",
        &[
            Step::Record(a, t1, &record("a2", &[])),
            Step::Keep(a, Some(t1)),
            Step::Keep(c, Some(t1)),
        ],
    );
    let t3 = commit(
        store,
        "three",
        &[Step::Record(a, t2, &record("a3", &[])), Step::Keep(a, None)],
    );
    let t4 = commit(
        store,
        "four",
        &[
            Step::Record(ROOT, t1, &record("root", &[a, d])),
            Step::Record(a, t3, &record("a4", &[])),
        ],
    );
    let t5 = commit(store, "five", &[Step::Record(a, t4, &record("a5", &[]))]);
    Scenario {
        a,
        c,
        tids: [t1, t2, t3, t4, t5],
    }
}

#[test]
fn after_a_pack_history_gives_the_records_and_the_kept_revisions_newest_first() {
    for gc in [true, false] {
        for log in [true, false] {
            let store = open(gc, log);
            let s = scenario(&store);
            let [t1, t2, t3, t4, t5] = s.tids;
            let before = entries(&store.history(s.a, 100).unwrap());
            assert_eq!(
                before,
                [
                    entry(t5, "five", &record("a5", &[])),
                    entry(t4, "four", &record("a4", &[])),
                    entry(t3, "three", &record("a3", &[])),
                    entry(t2, "two", &record("a2", &[])),
                    entry(t1, "one", &record("a1", &[])),
                ],
                "gc {gc}, log {log}: before the pack"
            );
            store.pack(t5).unwrap();

            // The record at 5 stays, the records at 1 and 3 are kept, and
            // the records at 2 and 4 go. The row of 1 stays for d; the row
            // of 3 goes, so the kept revision at 3 has an empty user
            // and description.
            let after = entries(&store.history(s.a, 100).unwrap());
            assert_eq!(
                after,
                [
                    entry(t5, "five", &record("a5", &[])),
                    (
                        t3,
                        String::new(),
                        String::new(),
                        record("a3", &[]).len() as u64
                    ),
                    entry(t1, "one", &record("a1", &[])),
                ],
                "gc {gc}, log {log}: after the pack"
            );
            let size = |n| entries(&store.history(s.a, n).unwrap());
            assert_eq!(size(2), after[..2], "gc {gc}, log {log}");
            assert_eq!(size(1), after[..1], "gc {gc}, log {log}");
            assert!(store.history(s.a, 0).unwrap().is_empty());

            // `load_serial` reads each entry; `load_before` gives no kept
            // revision.
            for (tid, _, _, length) in &after {
                assert_eq!(store.load_serial(s.a, *tid).unwrap().len() as u64, *length);
            }
            assert_eq!(store.load_before(s.a, Tid(t3.0 + 1)).unwrap(), None);

            // c: with garbage collection, no reader reaches it, so it has
            // no record, and its history gives its kept revision. Without
            // it, its record at 1 stays in `records`.
            let c = entries(&store.history(s.c, 10).unwrap());
            assert_eq!(
                c,
                [entry(t1, "one", &record("c1", &[]))],
                "gc {gc}, log {log}"
            );
            if gc {
                assert!(matches!(store.load(s.c), Err(ZoeError::NotFound { .. })));
            }
        }
    }
}

#[test]
fn a_store_without_a_kept_revision_gives_the_history_of_its_records() {
    let store = open(true, true);
    let a = Oid(1);
    let t1 = commit(
        &store,
        "one",
        &[
            Step::Record(ROOT, Tid::ZERO, &record("root", &[a])),
            Step::Record(a, Tid::ZERO, &record("a1", &[])),
        ],
    );
    let t2 = commit(&store, "two", &[Step::Record(a, t1, &record("a2", &[]))]);
    store.pack(t2).unwrap();
    assert_eq!(
        entries(&store.history(a, 10).unwrap()),
        [entry(t2, "two", &record("a2", &[]))]
    );
    assert!(matches!(
        store.history(Oid(9), 10),
        Err(ZoeError::NotFound { oid: Oid(9) })
    ));
}

#[test]
fn the_history_of_a_fork_gives_the_kept_revisions_of_its_base_up_to_the_fork_tid() {
    let base = open(true, true);
    let s = scenario(&base);
    let [t1, _, t3, _, t5] = s.tids;
    base.pack(t5).unwrap();
    let fork = base
        .fork_in(MemVfs::new(), SystemClock, Options::default())
        .unwrap();
    // A commit of the base after the fork tid does not show through the
    // fork; a commit of the fork does.
    commit(&base, "base", &[Step::Record(s.a, t5, &record("a6", &[]))]);
    let t6 = commit(&fork, "fork", &[Step::Record(s.a, t5, &record("f6", &[]))]);
    assert_eq!(
        entries(&fork.history(s.a, 100).unwrap()),
        [
            entry(t6, "fork", &record("f6", &[])),
            entry(t5, "five", &record("a5", &[])),
            (
                t3,
                String::new(),
                String::new(),
                record("a3", &[]).len() as u64
            ),
            entry(t1, "one", &record("a1", &[])),
        ]
    );
    assert_eq!(
        entries(&fork.history(s.a, 2).unwrap()),
        [
            entry(t6, "fork", &record("f6", &[])),
            entry(t5, "five", &record("a5", &[])),
        ]
    );
    assert_eq!(
        entries(&fork.history(s.c, 10).unwrap()),
        [entry(t1, "one", &record("c1", &[]))]
    );
    assert_eq!(fork.load_serial(s.a, t3).unwrap(), record("a3", &[]));
}
