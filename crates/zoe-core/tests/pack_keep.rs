//! Acceptance test of the marks and the kept revisions (ADR 0066, section
//! 7).
//!
//! - A marked revision that is not current loads with `load_serial` after
//!   a pack past its tid, with and without garbage collection, and so does
//!   its blob. An unmarked revision beside it goes.
//! - A mark keeps its record and its blob, nothing that the record refers
//!   to. A mark changes no `load`, `load_before` or iterator: they give
//!   what they give without it. After a pack, `history` gives the kept
//!   revisions with the records (ADR 0069, section 6).
//! - After the mark is cleared, the next pack removes the revision, with
//!   its blob file. A revision with marks of two owners stays until both
//!   are cleared.
//! - An object that no reader reaches goes from `records`, and its marked
//!   revisions go into `pack_kept`.
//! - The dry run counts the kept revisions and equals the pack.
//! - The vote refuses a keep of a revision that is not there, and the
//!   finish refuses a keep of a revision that a pack removed after the
//!   vote. A release of a mark that is not there does nothing.
//! - A keep committed during a pack keeps its revision.
//! - The crash simulation of a set, of a clear and of a pack.
//! - A store without a mark packs row for row as before.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};

use zoe_core::vfs::MemVfs;
use zoe_core::{Oid, Options, Store, SystemClock, Tid, Txn, WriteLog, ZoeError};

const ROOT: Oid = Oid(0);
const OWNER: &str = "versions";
const OTHER: &str = "legal hold";
const FIRST: &[u8] = b"the first revision of the blob";
const SECOND: &[u8] = b"the second revision of the blob";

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

/// The pickle of a blob record.
fn blob_record() -> Vec<u8> {
    let mut p = b"\x80\x03".to_vec();
    global(&mut p, "ZODB.blob", "Blob");
    p.extend_from_slice(b".\x80\x03}.");
    p
}

fn open(vfs: &MemVfs, gc: bool) -> Store {
    let options = Options {
        pack_gc: gc,
        ..Options::default()
    };
    Store::open_full(vfs.clone(), SystemClock, options).unwrap()
}

/// One write of a commit.
enum Step {
    Record(Oid, Vec<u8>),
    Blob(Oid, &'static [u8]),
    Keep(Oid, Option<Tid>, &'static str),
    Release(Oid, Tid, &'static str),
}

/// The serial of each oid that the tests committed.
#[derive(Default)]
struct Serials(BTreeMap<Oid, Tid>);

impl Serials {
    fn of(&self, oid: Oid) -> Tid {
        self.0.get(&oid).copied().unwrap_or(Tid::ZERO)
    }

    /// Commit one transaction with `writes`, in this order. Return its
    /// tid.
    fn commit(&mut self, store: &Store, writes: &[Step]) -> Tid {
        let mut txn = store.tpc_begin(b"someone", b"keep test", b"").unwrap();
        self.stage(store, &mut txn, writes);
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        self.written(writes, tid);
        tid
    }

    fn stage(&self, store: &Store, txn: &mut Txn<&Store>, writes: &[Step]) {
        for write in writes {
            match write {
                Step::Record(oid, data) => txn.store(*oid, self.of(*oid), data).unwrap(),
                Step::Blob(oid, bytes) => {
                    let mut file = store.new_blob_file().unwrap();
                    file.write_all(bytes).unwrap();
                    txn.store_blob(*oid, self.of(*oid), &blob_record(), file)
                        .unwrap();
                }
                Step::Keep(oid, tid, owner) => txn.keep(*oid, *tid, owner).unwrap(),
                Step::Release(oid, tid, owner) => txn.release(*oid, *tid, owner).unwrap(),
            }
        }
    }

    fn written(&mut self, writes: &[Step], tid: Tid) {
        for write in writes {
            if let Step::Record(oid, _) | Step::Blob(oid, _) = write {
                self.0.insert(*oid, tid);
            }
        }
    }
}

fn read_blob(store: &Store, oid: Oid, tid: Tid) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let mut reader = store.open_blob(oid, tid).map_err(|e| e.to_string())?;
    reader.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    Ok(bytes)
}

/// The blob files of the store in `vfs`.
fn blob_files(vfs: &MemVfs) -> Vec<String> {
    vfs.names()
        .into_iter()
        .filter(|name| name.starts_with("blobs/") && name.ends_with(".blob"))
        .collect()
}

fn is_gone(store: &Store, oid: Oid, tid: Tid) -> bool {
    matches!(store.load_serial(oid, tid), Err(ZoeError::NotFound { .. }))
}

/// What the reads that a mark does not change give for `oids`: `load`,
/// `load_before` at each tid of `tids` and the iterator, and `history`
/// when `history` is true.
fn reads(store: &Store, oids: &[Oid], tids: &[Tid], history: bool) -> String {
    let mut out = String::new();
    for &oid in oids {
        out += &format!("load {oid:?}: {:?}\n", store.load(oid).ok());
        for &tid in tids {
            let before = store
                .load_before(oid, Tid(tid.0 + 1))
                .map(|r| r.map(|r| (r.data, r.serial, r.next)));
            out += &format!("before {oid:?} {tid:?}: {before:?}\n");
        }
        if history {
            out += &format!("history {oid:?}: {:?}\n", sizes(store, oid));
        }
    }
    for txn in store.iterator(None, None).unwrap() {
        let txn = txn.unwrap();
        let records: Vec<_> = txn
            .records
            .iter()
            .map(|r| (r.oid, r.data.clone()))
            .collect();
        out += &format!("txn {:?}: {records:?}\n", txn.tid);
    }
    out += &format!("objects {:?}\n", store.object_count());
    out
}

/// The tid and the size of each entry of `history` of `oid`.
fn sizes(store: &Store, oid: Oid) -> Vec<(Tid, u64)> {
    store
        .history(oid, 100)
        .map(|h| h.into_iter().map(|e| (e.tid, e.size)).collect())
        .unwrap_or_default()
}

/// The store of the main scenario, and its tids.
struct Scenario {
    a: Oid,
    b: Oid,
    c: Oid,
    tids: [Tid; 5],
}

/// Write the history of the main scenario, with the marks when `marks` is
/// true:
///
/// 1. The root holds a, b (a blob) and c.
/// 2. a and b change. The root drops c. A keep of a at 1, of b at 1 and
///    of c at 1.
/// 3. a changes, with a keep of the record that the commit writes.
/// 4. a changes. A keep of a at 3 by a second owner.
/// 5. a changes.
fn scenario(store: &Store, serials: &mut Serials, marks: bool) -> Scenario {
    let [a, b, c] = [1, 2, 3].map(Oid);
    let keep = |writes: &mut Vec<Step>, write: Step| {
        if marks {
            writes.push(write);
        }
    };
    let t1 = serials.commit(
        store,
        &[
            Step::Record(ROOT, record("root", &[a, b, c])),
            Step::Record(a, record("a1", &[])),
            Step::Blob(b, FIRST),
            Step::Record(c, record("c1", &[])),
        ],
    );
    let mut writes = vec![
        Step::Record(ROOT, record("root", &[a, b])),
        Step::Record(a, record("a2", &[])),
        Step::Blob(b, SECOND),
    ];
    keep(&mut writes, Step::Keep(a, Some(t1), OWNER));
    keep(&mut writes, Step::Keep(b, Some(t1), OWNER));
    keep(&mut writes, Step::Keep(c, Some(t1), OWNER));
    let t2 = serials.commit(store, &writes);
    let mut writes = vec![Step::Record(a, record("a3", &[]))];
    keep(&mut writes, Step::Keep(a, None, OWNER));
    let t3 = serials.commit(store, &writes);
    let mut writes = vec![Step::Record(a, record("a4", &[]))];
    keep(&mut writes, Step::Keep(a, Some(t3), OTHER));
    let t4 = serials.commit(store, &writes);
    let t5 = serials.commit(store, &[Step::Record(a, record("a5", &[]))]);
    Scenario {
        a,
        b,
        c,
        tids: [t1, t2, t3, t4, t5],
    }
}

#[test]
fn a_marked_revision_loads_after_a_pack_and_an_unmarked_one_beside_it_goes() {
    for gc in [true, false] {
        let vfs = MemVfs::new();
        let store = open(&vfs, gc);
        let mut serials = Serials::default();
        let s = scenario(&store, &mut serials, true);
        let [t1, t2, t3, t4, t5] = s.tids;
        let dry = store.pack_dry_run(t5).unwrap();
        let report = store.pack(t5).unwrap();
        assert_eq!(dry, report, "gc {gc}");

        // The marked revisions that are not current load.
        assert_eq!(store.load_serial(s.a, t1).unwrap(), record("a1", &[]));
        assert_eq!(store.load_serial(s.a, t3).unwrap(), record("a3", &[]));
        assert_eq!(store.load_serial(s.b, t1).unwrap(), blob_record());
        assert_eq!(read_blob(&store, s.b, t1), Ok(FIRST.to_vec()), "gc {gc}");
        assert!(store.has_blob_file(s.b, t1).unwrap(), "gc {gc}");
        // The unmarked revisions beside them go.
        assert!(is_gone(&store, s.a, t2), "gc {gc}");
        assert!(is_gone(&store, s.a, t4), "gc {gc}");
        // The current revisions stay.
        assert_eq!(store.load(s.a).unwrap(), (record("a5", &[]), t5));
        assert_eq!(read_blob(&store, s.b, t2), Ok(SECOND.to_vec()));

        // The pack moved a at 1 and at 3 and b at 1. Without garbage
        // collection, c at 1 is the newest record of c and stays in
        // `records`; with it, c goes and its marked revision moves.
        let moved = if gc { 4 } else { 3 };
        assert_eq!(report.kept, moved, "gc {gc}: {report:?}");
        let mut bytes = record("a1", &[]).len() + record("a3", &[]).len() + blob_record().len();
        if gc {
            bytes += record("c1", &[]).len();
        }
        assert_eq!(report.kept_bytes, bytes as u64, "gc {gc}: {report:?}");
        assert_eq!(
            report.records, 3,
            "the root at 1, a at 2 and at 4: {report:?}"
        );
        assert_eq!(store.load_serial(s.c, t1).unwrap(), record("c1", &[]));
        if gc {
            // c is gone from `records`: no reader reaches it.
            assert!(matches!(store.load(s.c), Err(ZoeError::NotFound { .. })));
            // `history` gives its kept revision (ADR 0069, section 6).
            assert_eq!(sizes(&store, s.c), [(t1, record("c1", &[]).len() as u64)]);
        } else {
            assert_eq!(store.load(s.c).unwrap(), (record("c1", &[]), t1));
        }
        let kept: BTreeSet<(Oid, Tid)> = store
            .kept_revisions(None, 100)
            .unwrap()
            .into_iter()
            .map(|kept| {
                assert_eq!(kept.pack, t5);
                (kept.oid, kept.tid)
            })
            .collect();
        let mut expected = BTreeSet::from([(s.a, t1), (s.a, t3), (s.b, t1)]);
        if gc {
            expected.insert((s.c, t1));
        }
        assert_eq!(kept, expected, "gc {gc}");
    }
}

#[test]
fn a_mark_changes_no_read_but_load_serial_and_the_blob() {
    for gc in [true, false] {
        let marked = open(&MemVfs::new(), gc);
        let plain = open(&MemVfs::new(), gc);
        let s = scenario(&marked, &mut Serials::default(), true);
        scenario(&plain, &mut Serials::default(), false);
        let oids = [ROOT, s.a, s.b, s.c];
        // The two stores have other tids: compare by place.
        let plain_tids: Vec<Tid> = plain
            .iterator(None, None)
            .unwrap()
            .map(|txn| txn.unwrap().tid)
            .collect();
        let rename = |text: String, from: &[Tid]| {
            let mut text = text;
            for (i, tid) in from.iter().enumerate() {
                text = text.replace(&format!("{tid:?}"), &format!("T{i}"));
            }
            text
        };
        let before = (
            rename(reads(&marked, &oids, &s.tids, true), &s.tids),
            rename(reads(&plain, &oids, &plain_tids, true), &plain_tids),
        );
        assert_eq!(before.0, before.1, "gc {gc}: the marks change no read");
        let last = s.tids[4];
        marked.pack(last).unwrap();
        plain.pack(*plain_tids.last().unwrap()).unwrap();
        assert_eq!(
            rename(reads(&marked, &oids, &s.tids, false), &s.tids),
            rename(reads(&plain, &oids, &plain_tids, false), &plain_tids),
            "gc {gc}: after a pack, the kept revisions change no read but history"
        );
        // `history` gives the entries of the store without marks and the
        // kept revisions of the oid, newest first (ADR 0069, section 6).
        let place = |tids: &[Tid], tid: Tid| tids.iter().position(|&t| t == tid).unwrap();
        let kept = marked.kept_revisions(None, 100).unwrap();
        for oid in oids {
            let mut expected: Vec<(usize, u64)> = sizes(&plain, oid)
                .into_iter()
                .map(|(tid, size)| (place(&plain_tids, tid), size))
                .collect();
            expected.extend(
                kept.iter()
                    .filter(|k| k.oid == oid)
                    .map(|k| (place(&s.tids, k.tid), k.size)),
            );
            expected.sort_by(|x, y| y.cmp(x));
            let found: Vec<(usize, u64)> = sizes(&marked, oid)
                .into_iter()
                .map(|(tid, size)| (place(&s.tids, tid), size))
                .collect();
            assert_eq!(found, expected, "gc {gc}: history of {oid:?}");
        }
    }
}

#[test]
fn a_cleared_revision_goes_at_the_next_pack_with_its_blob_file() {
    let vfs = MemVfs::new();
    let store = open(&vfs, true);
    let mut serials = Serials::default();
    let s = scenario(&store, &mut serials, true);
    let [t1, _, t3, _, t5] = s.tids;
    store.pack(t5).unwrap();
    let files = blob_files(&vfs);

    // Clear the marks of a at 1, of b at 1, and one of the two marks of a
    // at 3. A release of a mark that is not there does nothing.
    let t6 = serials.commit(
        &store,
        &[
            Step::Release(s.a, t1, OWNER),
            Step::Release(s.b, t1, OWNER),
            Step::Release(s.a, t3, OWNER),
            Step::Release(s.a, t3, "nobody"),
        ],
    );
    // A release keeps the revision until the next pack.
    assert_eq!(store.load_serial(s.a, t1).unwrap(), record("a1", &[]));
    let report = store.pack(t6).unwrap();
    assert!(is_gone(&store, s.a, t1));
    assert!(is_gone(&store, s.b, t1));
    assert!(read_blob(&store, s.b, t1).is_err());
    assert_eq!(
        blob_files(&vfs).len(),
        files.len() - 1,
        "the blob file of b at 1 goes"
    );
    // The second owner still holds a at 3.
    assert_eq!(store.load_serial(s.a, t3).unwrap(), record("a3", &[]));
    assert_eq!(report.records, 2, "{report:?}");
    assert_eq!(report.blobs, 1, "{report:?}");
    assert_eq!(report.blob_bytes, FIRST.len() as u64, "{report:?}");
    serials.commit(&store, &[Step::Release(s.a, t3, OTHER)]);
    store.pack(store.last_transaction()).unwrap();
    assert!(is_gone(&store, s.a, t3));
    assert!(
        store.kept_revisions(None, 100).unwrap().len() == 1,
        "c at 1"
    );
}

#[test]
fn the_vote_and_the_finish_refuse_a_keep_of_a_revision_that_is_not_there() {
    let store = open(&MemVfs::new(), true);
    let mut serials = Serials::default();
    let a = Oid(1);
    let t1 = serials.commit(
        &store,
        &[
            Step::Record(ROOT, record("root", &[a])),
            Step::Record(a, record("a1", &[])),
        ],
    );
    let t2 = serials.commit(&store, &[Step::Record(a, record("a2", &[]))]);
    let t3 = {
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.delete(a, t2).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap()
    };
    let refused = |keep: &dyn Fn(&mut Txn<&Store>)| {
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        keep(&mut txn);
        txn.vote()
    };
    // A revision that the store never held, a deletion, and a keep with no
    // tid of an oid that the transaction does not store.
    for (what, outcome) in [
        (
            "a tid with no record",
            refused(&|t| t.keep(a, Some(Tid(t1.0 + 1)), OWNER).unwrap()),
        ),
        (
            "an oid with no record",
            refused(&|t| t.keep(Oid(99), Some(t1), OWNER).unwrap()),
        ),
        (
            "a deletion",
            refused(&|t| t.keep(a, Some(t3), OWNER).unwrap()),
        ),
        (
            "no record of the commit",
            refused(&|t| t.keep(a, None, OWNER).unwrap()),
        ),
    ] {
        assert!(
            matches!(outcome, Err(ZoeError::NotFound { oid }) if oid == a || oid == Oid(99)),
            "{what}: {outcome:?}"
        );
    }
    // A keep with no tid of a deletion that the commit writes.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(a, t3, &record("a4", &[])).unwrap();
    txn.keep(a, None, OWNER).unwrap();
    txn.vote().unwrap();
    let t4 = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.delete(a, t4).unwrap();
    txn.keep(a, None, OWNER).unwrap();
    assert!(matches!(txn.vote(), Err(ZoeError::NotFound { .. })));
    drop(txn);

    // A release of a mark that is not there commits and does nothing.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.release(a, t1, OWNER).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();

    // The vote passes, then a pack removes the revision, then the finish
    // fails its member with `NotFound`. The store does not halt.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.keep(a, Some(t1), OWNER).unwrap();
    txn.vote().unwrap();
    store.pack(store.last_transaction()).unwrap();
    assert!(is_gone(&store, a, t1));
    assert!(matches!(txn.finish(), Err(ZoeError::NotFound { .. })));
    assert!(
        store
            .kept_revisions(None, 10)
            .unwrap()
            .iter()
            .all(|k| k.tid != t1)
    );
    serials.0.insert(a, t4);
    serials.commit(&store, &[Step::Record(a, record("a5", &[]))]);

    // A keep of a kept revision passes.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.keep(a, Some(t4), OWNER).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    store.pack(store.last_transaction()).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.keep(a, Some(t4), OTHER).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    assert_eq!(store.load_serial(a, t4).unwrap(), record("a4", &[]));
}

#[test]
fn the_calls_refuse_bad_arguments_and_transactions_that_take_no_mark() {
    let store = open(&MemVfs::new(), true);
    let a = Oid(1);
    let t1 = zoe_core::testing::commit(&store, a, Tid::ZERO, &record("a1", &[]));
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for owner in ["", &"x".repeat(256)] {
        assert!(matches!(
            txn.keep(a, Some(t1), owner),
            Err(ZoeError::InvalidMark(_))
        ));
        assert!(matches!(
            txn.release(a, t1, owner),
            Err(ZoeError::InvalidMark(_))
        ));
    }
    txn.keep(a, Some(t1), &"x".repeat(255)).unwrap();
    txn.vote().unwrap();
    assert!(matches!(
        txn.keep(a, Some(t1), OWNER),
        Err(ZoeError::Protocol(_))
    ));
    txn.finish().unwrap();
    let mut txn = store
        .tpc_begin_restore(Tid(store.last_transaction().0 + 10), b"", b"", b"")
        .unwrap();
    assert!(matches!(
        txn.keep(a, Some(t1), OWNER),
        Err(ZoeError::Protocol(_))
    ));
    drop(txn);

    // A read-only store refuses both calls.
    let dir = zoe_core::testing::fresh_dir("keep-read-only");
    let t1 = {
        let store = Store::open(dir.path()).unwrap();
        zoe_core::testing::commit(&store, a, Tid::ZERO, &record("a1", &[]))
    };
    let store = Store::open_read_only(dir.path()).unwrap();
    let mut txn = Txn::begin(&store, b"", b"", b"");
    assert!(matches!(
        txn.keep(a, Some(t1), OWNER),
        Err(ZoeError::ReadOnly)
    ));
    assert!(matches!(txn.release(a, t1, OWNER), Err(ZoeError::ReadOnly)));
}

#[test]
fn a_fork_refuses_the_marks() {
    let base = open(&MemVfs::new(), true);
    let a = Oid(1);
    let t1 = zoe_core::testing::commit(&base, a, Tid::ZERO, &record("a1", &[]));
    let fork = base
        .fork_in(MemVfs::new(), SystemClock, Options::default())
        .unwrap();
    let mut txn = fork.tpc_begin(b"", b"", b"").unwrap();
    assert!(matches!(
        txn.keep(a, Some(t1), OWNER),
        Err(ZoeError::Fork(_))
    ));
    assert!(matches!(txn.release(a, t1, OWNER), Err(ZoeError::Fork(_))));
}

#[test]
fn a_keep_committed_during_a_pack_keeps_its_revision() {
    for enabled in [true, false] {
        let options = Options {
            write_log: WriteLog {
                enabled,
                ..WriteLog::default()
            },
            ..Options::default()
        };
        let store = Store::open_full(MemVfs::new(), SystemClock, options).unwrap();
        let mut serials = Serials::default();
        let a = Oid(1);
        let mut tids = vec![serials.commit(
            &store,
            &[
                Step::Record(ROOT, record("root", &[a])),
                Step::Record(a, record("a0", &[])),
            ],
        )];
        for i in 1..6 {
            let title = format!("a{i}");
            tids.push(serials.commit(&store, &[Step::Record(a, record(&title, &[]))]));
        }
        let last = *tids.last().unwrap();
        // Keep a at 3 before the pack. After the first batch, which removes
        // a at 0, release a at 3 and keep a at 4 and a at 1. The batches
        // remove the records of a from the oldest, one at a time, so each
        // of these revisions is still in `records` at the commit.
        serials.commit(&store, &[Step::Keep(a, Some(tids[3]), OWNER)]);
        let mut first = true;
        let mut during = Serials::default();
        let report = store
            .pack_in_batches(last, 1, || {
                if std::mem::take(&mut first) {
                    during.commit(
                        &store,
                        &[
                            Step::Release(a, tids[3], OWNER),
                            Step::Keep(a, Some(tids[4]), OWNER),
                            Step::Keep(a, Some(tids[1]), OWNER),
                        ],
                    );
                }
            })
            .unwrap();
        assert!(is_gone(&store, a, tids[0]), "log {enabled}");
        assert_eq!(store.load_serial(a, tids[1]).unwrap(), record("a1", &[]));
        assert!(is_gone(&store, a, tids[2]), "log {enabled}");
        assert!(is_gone(&store, a, tids[3]), "log {enabled}: {report:?}");
        assert_eq!(store.load_serial(a, tids[4]).unwrap(), record("a4", &[]));
        assert_eq!(report.kept, 2, "log {enabled}: {report:?}");
    }
}

#[test]
fn a_pack_with_keep_false_removes_every_mark_and_every_kept_revision() {
    let vfs = MemVfs::new();
    let store = open(&vfs, true);
    let s = scenario(&store, &mut Serials::default(), true);
    let [t1, _, t3, _, t5] = s.tids;
    store.pack(s.tids[3]).unwrap();
    assert_eq!(store.load_serial(s.a, t1).unwrap(), record("a1", &[]));
    let files = blob_files(&vfs);
    drop(store);
    let options = Options {
        pack_keep: false,
        ..Options::default()
    };
    let store = Store::open_full(vfs.clone(), SystemClock, options).unwrap();
    let dry = store.pack_dry_run(t5).unwrap();
    let report = store.pack(t5).unwrap();
    assert_eq!(dry, report);
    assert_eq!(report.kept, 0, "{report:?}");
    assert_eq!(report.marks, 5, "{report:?}");
    for (oid, tid) in [(s.a, t1), (s.a, t3), (s.b, t1), (s.c, t1)] {
        assert!(is_gone(&store, oid, tid), "{oid:?} at {tid:?}");
    }
    assert_eq!(
        blob_files(&vfs).len(),
        files.len() - 1,
        "the blob file of b at 1 goes"
    );
    assert!(store.kept_revisions(None, 100).unwrap().is_empty());
    assert!(store.marks(None, 100).unwrap().is_empty());
}

/// The rows of the tables that a pack changes, as the reads give them:
/// the record keys of each oid, the transaction rows, the blobs.
fn rows(store: &Store, oids: &[Oid]) -> Vec<String> {
    let mut rows = Vec::new();
    for &oid in oids {
        for entry in store.history(oid, 100).unwrap_or_default() {
            let blob = store.load_blob(oid, entry.tid).unwrap();
            rows.push(format!("{oid:?} {:?} {} {blob:?}", entry.tid, entry.size));
        }
    }
    for txn in store.iterator(None, None).unwrap() {
        let txn = txn.unwrap();
        rows.push(format!("txn {:?} {}", txn.tid, txn.records.len()));
    }
    rows
}

#[test]
fn a_store_without_a_mark_packs_row_for_row_as_before() {
    for gc in [true, false] {
        let store = open(&MemVfs::new(), gc);
        let s = scenario(&store, &mut Serials::default(), false);
        let [t1, t2, t3, t4, t5] = s.tids;
        let dry = store.pack_dry_run(t4).unwrap();
        let report = store.pack(t4).unwrap();
        assert_eq!(dry, report);
        assert_eq!((report.kept, report.kept_bytes, report.marks), (0, 0, 0));
        // Without a mark, a pack at 4 keeps a at 4 and 5, b at 2, the root
        // at 2, and c at 1 only without garbage collection.
        let mut expected = vec![
            format!("{ROOT:?} {t2:?} {} None", record("root", &[s.a, s.b]).len()),
            format!("{:?} {t5:?} {} None", s.a, record("a5", &[]).len()),
            format!("{:?} {t4:?} {} None", s.a, record("a4", &[]).len()),
        ];
        let blob = store.load_blob(s.b, t2).unwrap();
        assert!(blob.is_some());
        expected.push(format!("{:?} {t2:?} {} {blob:?}", s.b, blob_record().len()));
        if !gc {
            expected.push(format!("{:?} {t1:?} {} None", s.c, record("c1", &[]).len()));
        }
        let txns = if gc {
            vec![(t2, 2), (t4, 1), (t5, 1)]
        } else {
            vec![(t1, 1), (t2, 2), (t4, 1), (t5, 1)]
        };
        for (tid, count) in txns {
            expected.push(format!("txn {tid:?} {count}"));
        }
        assert_eq!(rows(&store, &[ROOT, s.a, s.b, s.c]), expected, "gc {gc}");
        let held = store.stored_format().unwrap().unwrap().held;
        assert!(held.is_empty(), "gc {gc}: {held:?}");
        assert!(store.kept_revisions(None, 10).unwrap().is_empty());
        let _ = t3;
    }
}

#[test]
fn every_crash_image_of_a_set_and_a_clear_holds_the_mark_or_not() {
    let built = MemVfs::new();
    let (a, t1) = {
        let store = open(&built, true);
        let a = Oid(1);
        let mut serials = Serials::default();
        let t1 = serials.commit(
            &store,
            &[
                Step::Record(ROOT, record("root", &[a])),
                Step::Record(a, record("a1", &[])),
            ],
        );
        serials.commit(&store, &[Step::Record(a, record("a2", &[]))]);
        (a, t1)
    };
    for clear in [false, true] {
        let vfs = built.durable_copy();
        let set = {
            let store = open(&vfs, true);
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.keep(a, Some(t1), OWNER).unwrap();
            txn.vote().unwrap();
            let set = txn.finish().unwrap();
            vfs.mark("set");
            if clear {
                let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
                txn.release(a, t1, OWNER).unwrap();
                txn.vote().unwrap();
                txn.finish().unwrap();
                vfs.mark("cleared");
            }
            set
        };
        let images = vfs.crash_images();
        assert!(images.len() > 1);
        for image in &images {
            let store = Store::open_vfs(image.vfs())
                .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
            let marks = store.marks(None, 10).unwrap();
            assert!(marks.len() <= 1, "{image:?}: {marks:?}");
            let held = marks.first().is_some_and(|mark| {
                assert_eq!((mark.oid, mark.tid, mark.owner.as_str()), (a, t1, OWNER));
                assert_eq!(mark.set, set, "{image:?}");
                true
            });
            // An acknowledged set or clear is durable. Between the two, the
            // clear is durable or not.
            if clear && image.is_after("cleared") {
                assert!(!held, "{image:?}");
            }
            if !clear && image.is_after("set") {
                assert!(held, "{image:?}");
            }
            // Every image packs, and keeps the revision that its mark names.
            store.pack(store.last_transaction()).unwrap();
            assert_eq!(store.load_serial(a, t1).is_ok(), held, "{image:?}");
        }
    }
}

#[test]
fn every_crash_image_of_a_pack_keeps_each_marked_revision() {
    let built = MemVfs::new();
    let s = {
        let store = open(&built, true);
        scenario(&store, &mut Serials::default(), true)
    };
    let [t1, t2, t3, t4, t5] = s.tids;
    let vfs = built.durable_copy();
    {
        let store = open(&vfs, true);
        store.pack_in_batches(t5, 2, || {}).unwrap();
        vfs.mark("packed");
        // The release of a at 1 and the pack that sweeps it.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.release(s.a, t1, OWNER).unwrap();
        txn.release(s.b, t1, OWNER).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        vfs.mark("released");
        store
            .pack_in_batches(store.last_transaction(), 1, || {})
            .unwrap();
        vfs.mark("swept");
    }
    let images = vfs.crash_images();
    assert!(images.len() > 1);
    for image in &images {
        let store = Store::open_vfs(image.vfs())
            .unwrap_or_else(|e| panic!("{image:?} does not open without repair: {e}"));
        let held = [(s.a, t3, "a3"), (s.c, t1, "c1")];
        for (oid, tid, title) in held {
            let loaded = store.load_serial(oid, tid);
            assert_eq!(
                loaded.ok(),
                Some(record(title, &[])),
                "{image:?} lost {oid:?}"
            );
        }
        if !image.is_after("released") {
            assert_eq!(store.load_serial(s.a, t1).ok(), Some(record("a1", &[])));
            assert_eq!(read_blob(&store, s.b, t1), Ok(FIRST.to_vec()), "{image:?}");
        } else {
            // A blob record that is there still has its file.
            match store.load_serial(s.b, t1) {
                Ok(_) => assert_eq!(read_blob(&store, s.b, t1), Ok(FIRST.to_vec())),
                Err(ZoeError::NotFound { .. }) => {}
                Err(e) => panic!("{image:?}: {e}"),
            }
        }
        if image.is_after("packed") {
            assert!(is_gone(&store, s.a, t2), "{image:?}");
            assert!(is_gone(&store, s.a, t4), "{image:?}");
        }
        if image.is_after("swept") {
            assert!(is_gone(&store, s.a, t1), "{image:?}");
            assert!(is_gone(&store, s.b, t1), "{image:?}");
        }
        assert_eq!(store.load(s.a).unwrap(), (record("a5", &[]), t5));
    }
}
