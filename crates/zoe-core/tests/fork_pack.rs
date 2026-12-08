//! Acceptance test of the pack of a fork (ADR 0063, section 7; ADR 0064,
//! sections 5 and 11).
//!
//! A pack of a fork packs the overlay. Its mark reads the graph through the
//! fork, overlay first, then the base at the fork tid. Its sweep reads the
//! record keys of the overlay only, and removes rows of the overlay only:
//!
//! - each object that the fork reaches reads as before the pack, the
//!   objects of the base included;
//! - the older revisions of the overlay go. An object that only the overlay
//!   has and that no object reaches goes whole, with its blob file and the
//!   values of its derivations, and the object count drops by one;
//! - an object that the base has keeps its newest revision of the overlay
//!   at the pack tid, also when no object reaches it, a deletion too: its
//!   record of the base does not read again;
//! - the text deltas of the overlay follow the rules of the deltas, in the
//!   overlay. An unindex or a clear of the overlay that hides a delta of the
//!   base stays;
//! - each transaction row at or after the position of a named consumer of
//!   the feed of the fork stays;
//! - a pack at the fork tid or before removes nothing;
//! - a dry run reports what the pack removes;
//! - the hash of every file of the base does not change, and the fork opens
//!   again after the pack.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use zoe_core::testing::{self, commit, commit_all};
use zoe_core::{Flavour, Oid, Options, PackReport, Store, Tid, ZoeError};

/// The oid of the root object.
const ROOT: Oid = Oid(0);

/// Return the bytes of every file under `dir`, by path.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, &mut out);
    out
}

/// Return a protocol-3 record of the class `m.C` whose state holds the
/// number `n` and a reference to each oid of `refs`.
fn record(n: u8, refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}(X\x01\x00\x00\x00nK".to_vec();
    p.push(n);
    for (i, oid) in refs.iter().enumerate() {
        p.extend_from_slice(b"X\x01\x00\x00\x00");
        p.push(b'a' + u8::try_from(i).unwrap());
        p.extend_from_slice(b"C\x08");
        p.extend_from_slice(&oid.0.to_be_bytes());
        p.push(b'Q');
    }
    p.extend_from_slice(b"u.");
    p
}

/// Commit a blob record of `oid` over `serial` with the pickle `data` and
/// the bytes `bytes`. Return the tid.
fn commit_blob(store: &Store, oid: Oid, serial: Tid, data: &[u8], bytes: &[u8]) -> Tid {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(bytes).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store_blob(oid, serial, data, file).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Commit one write of the durable namespace `ns` and no record. Return
/// the tid.
fn commit_kv(store: &Store, value: &[u8]) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(Flavour::Durable, "ns", b"key", value, None)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Return the tids of the transactions of `store` after `after`.
fn tids_after(store: &Store, after: Tid) -> Vec<Tid> {
    store
        .iterator(Some(Tid(after.0 + 1)), None)
        .unwrap()
        .map(|txn| txn.unwrap().tid)
        .collect()
}

/// Tell if `store` has no record of `oid` at `tid`.
fn removed(store: &Store, oid: Oid, tid: Tid) -> bool {
    matches!(store.load_serial(oid, tid), Err(ZoeError::NotFound { .. }))
}

/// The objects of the base of `a_pack_of_a_fork_removes_rows_of_the_overlay_only`.
struct Base {
    /// Reached from the root, with two records in the base.
    a: Oid,
    /// Reached from the root in the base. The fork unlinks it.
    b: Oid,
    /// Reached from the root, with a blob.
    c: Oid,
    /// Reached from the root in the base. The fork deletes and unlinks it.
    d: Oid,
    /// Reached from no object of the base. An object of the fork links it.
    e: Oid,
    /// Reached from no object.
    g: Oid,
    /// The tid of each commit of the base.
    tids: Vec<Tid>,
}

/// Write the base of `a_pack_of_a_fork_removes_rows_of_the_overlay_only`
/// into the store in `dir`, with a value of a derivation, and close it.
fn write_base(dir: &Path) -> Base {
    let store = Store::open(dir).unwrap();
    let [a, b, c, d, e, g] = std::array::from_fn(|_| store.new_oid().unwrap());
    let first = commit_all(
        &store,
        &[
            (ROOT, Tid::ZERO, record(0, &[a, b, c, d])),
            (a, Tid::ZERO, record(1, &[])),
            (b, Tid::ZERO, record(2, &[])),
            (d, Tid::ZERO, record(4, &[])),
            (e, Tid::ZERO, record(5, &[])),
            (g, Tid::ZERO, record(7, &[])),
        ],
    );
    let second = commit(&store, a, first, &record(11, &[]));
    let third = commit_blob(&store, c, Tid::ZERO, &record(3, &[]), b"a blob of the base");
    store
        .derivation_put(a, second, "preview", "small", b"a value of the base", None)
        .unwrap();
    store.sync().unwrap();
    Base {
        a,
        b,
        c,
        d,
        e,
        g,
        tids: vec![first, second, third],
    }
}

#[test]
fn a_pack_of_a_fork_removes_rows_of_the_overlay_only() {
    let root = testing::fresh_dir("fork-pack");
    let base_dir = root.join("base");
    let base = write_base(&base_dir);
    let Base {
        a, b, c, d, e, g, ..
    } = base;
    let before = files(&base_dir);
    let fork_tid = Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    assert_eq!(fork_tid, base.tids[2]);
    let store = Store::open(root.join("fork")).unwrap();
    let serial = |oid: Oid| store.load(oid).unwrap().1;

    // t1: a new revision of the root and of a, an object n1 that the root
    // links, and an object n2 with a blob that no object links.
    let n1 = store.new_oid().unwrap();
    let n2 = store.new_oid().unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"a blob of the fork").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(ROOT, serial(ROOT), &record(0, &[a, b, c, d, n1]))
        .unwrap();
    txn.store(a, serial(a), &record(21, &[])).unwrap();
    txn.store(n1, Tid::ZERO, &record(31, &[e])).unwrap();
    txn.store_blob(n2, Tid::ZERO, &record(41, &[]), file)
        .unwrap();
    txn.vote().unwrap();
    let t1 = txn.finish().unwrap();
    let n2_blob = store.blob_path(n2, t1).unwrap();
    assert!(n2_blob.exists());
    // t2: a newer revision of a.
    let t2 = commit(&store, a, t1, &record(22, &[]));
    // t3 and t4: two revisions of b and of g, the root unlinks b and d,
    // and the fork deletes d.
    let t3 = commit_all(
        &store,
        &[
            (b, serial(b), record(23, &[])),
            (g, serial(g), record(27, &[])),
        ],
    );
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(b, t3, &record(24, &[])).unwrap();
    txn.store(g, t3, &record(28, &[])).unwrap();
    txn.store(ROOT, t1, &record(0, &[a, c, n1])).unwrap();
    txn.delete(d, serial(d)).unwrap();
    txn.vote().unwrap();
    let t4 = txn.finish().unwrap();
    // t5: a commit of a namespace write only.
    let t5 = commit_kv(&store, b"first");
    // t6: a new revision of n1, then a named consumer of the feed at t6.
    let t6 = commit(&store, n1, t1, &record(32, &[e]));
    let position = store.feed_subscribe("reader", None).unwrap().position;
    assert_eq!(position, t6);
    // t7: a namespace write only, after the position.
    let t7 = commit_kv(&store, b"second");
    // t8: the last revision of n1.
    let t8 = commit(&store, n1, t6, &record(33, &[e]));
    // Values of derivations of records that the pack removes and keeps.
    for (oid, tid) in [(n2, t1), (a, t1), (a, t2)] {
        store
            .derivation_put(oid, tid, "preview", "small", b"a value of the fork", None)
            .unwrap();
    }
    let count = store.object_count().unwrap();
    assert_eq!(
        tids_after(&store, fork_tid),
        [t1, t2, t3, t4, t5, t6, t7, t8]
    );

    // A pack at the fork tid or before removes nothing.
    for at in [fork_tid, base.tids[0], Tid::ZERO] {
        assert_eq!(store.pack(at).unwrap(), PackReport::default());
        assert_eq!(store.pack_dry_run(at).unwrap(), PackReport::default());
    }
    assert_eq!(
        tids_after(&store, fork_tid),
        [t1, t2, t3, t4, t5, t6, t7, t8]
    );
    assert!(!removed(&store, a, t1));
    assert_eq!(store.pack_watermark().unwrap(), Tid::ZERO);

    // The dry run reports what the pack removes.
    let dry = store.pack_dry_run(Tid::MAX).unwrap();
    let report = store.pack(Tid::MAX).unwrap();
    assert_eq!(dry, report);
    // root and a at t1, n1 at t1 and t6, n2 at t1, b and g at t3.
    assert_eq!(report.records, 7);
    assert_eq!(report.objects, 1);
    assert_eq!(report.blobs, 1);
    assert_eq!(report.blob_bytes, b"a blob of the fork".len() as u64);
    assert_eq!(report.derivations, 2);
    assert_eq!(store.pack_watermark().unwrap(), t8);
    assert_eq!(store.object_count(), Some(count - 1));

    // The older revisions of the overlay are gone, and n2 is gone whole.
    for (oid, tid) in [
        (ROOT, t1),
        (a, t1),
        (n1, t1),
        (n1, t6),
        (n2, t1),
        (b, t3),
        (g, t3),
    ] {
        assert!(removed(&store, oid, tid), "{oid:?} at {tid:?}");
    }
    assert!(matches!(store.load(n2), Err(ZoeError::NotFound { .. })));
    assert!(!n2_blob.exists());
    // Each object that the fork reaches reads as before.
    assert_eq!(store.load(ROOT).unwrap(), (record(0, &[a, c, n1]), t4));
    assert_eq!(store.load(a).unwrap(), (record(22, &[]), t2));
    assert_eq!(store.load(c).unwrap(), (record(3, &[]), base.tids[2]));
    let mut bytes = Vec::new();
    store
        .open_blob(c, base.tids[2])
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes, b"a blob of the base");
    assert_eq!(store.load(n1).unwrap(), (record(33, &[e]), t8));
    assert_eq!(store.load(e).unwrap(), (record(5, &[]), base.tids[0]));
    // An object of the base keeps its newest revision of the overlay, also
    // when no object reaches it, and a deletion stays a deletion.
    assert_eq!(store.load(b).unwrap(), (record(24, &[]), t4));
    assert_eq!(store.load(g).unwrap(), (record(28, &[]), t4));
    assert!(matches!(store.load(d), Err(ZoeError::NotFound { .. })));
    // The records of the base stay.
    assert_eq!(store.load_serial(a, base.tids[1]).unwrap(), record(11, &[]));
    assert_eq!(store.load_serial(d, base.tids[0]).unwrap(), record(4, &[]));
    // The values of the removed records are gone; the others stay, and the
    // value of the base reads through the fork.
    let value = |oid, tid| store.derivation_get(oid, tid, "preview", "small").unwrap();
    assert_eq!(value(n2, t1), None);
    assert_eq!(value(a, t1), None);
    assert_eq!(value(a, t2).as_deref(), Some(&b"a value of the fork"[..]));
    assert_eq!(
        value(a, base.tids[1]).as_deref(),
        Some(&b"a value of the base"[..])
    );
    // The rows before the position that keep no record go; the rows at and
    // after the position stay. The base keeps each of its rows.
    assert_eq!(tids_after(&store, fork_tid), [t2, t4, t6, t7, t8]);
    assert_eq!(tids_after(&store, Tid::ZERO)[..3], base.tids[..]);
    // A second pack removes nothing more.
    let again = store.pack(Tid::MAX).unwrap();
    assert_eq!(again.records, 0);
    assert_eq!(again.objects, 0);

    assert!(files(&base_dir) == before, "a byte of the base changed");
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    // The fork opens again after the pack.
    let store = Store::open(root.join("fork")).unwrap();
    assert_eq!(store.load(a).unwrap(), (record(22, &[]), t2));
    assert_eq!(store.pack_watermark().unwrap(), t8);
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    let base_store = Store::open_read_only(&base_dir).unwrap();
    assert_eq!(base_store.load(a).unwrap(), (record(11, &[]), base.tids[1]));
    assert_eq!(base_store.pack_watermark().unwrap(), Tid::ZERO);
}

#[test]
fn a_pack_of_a_fork_without_garbage_collection_keeps_a_deletion_of_the_base() {
    let root = testing::fresh_dir("fork-pack-no-gc");
    let base_dir = root.join("base");
    let (a, d) = {
        let store = Store::open(&base_dir).unwrap();
        let a = store.new_oid().unwrap();
        let d = store.new_oid().unwrap();
        commit_all(
            &store,
            &[
                (ROOT, Tid::ZERO, record(0, &[a])),
                (a, Tid::ZERO, record(1, &[])),
                (d, Tid::ZERO, record(4, &[])),
            ],
        );
        (a, d)
    };
    let before = files(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    let store = Store::open_with(root.join("fork"), options).unwrap();
    let serial = |oid: Oid| store.load(oid).unwrap().1;
    // An object of the base and an object of the fork, each deleted in the
    // fork, and two revisions of a.
    let n = store.new_oid().unwrap();
    let t1 = commit_all(
        &store,
        &[
            (a, serial(a), record(21, &[])),
            (n, Tid::ZERO, record(31, &[])),
        ],
    );
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(a, t1, &record(22, &[])).unwrap();
    txn.delete(d, serial(d)).unwrap();
    txn.delete(n, t1).unwrap();
    txn.vote().unwrap();
    let t2 = txn.finish().unwrap();
    let count = store.object_count().unwrap();

    let report = store.pack(Tid::MAX).unwrap();
    // a at t1, and n at t1 and at t2.
    assert_eq!(report.records, 3);
    assert_eq!(report.objects, 1);
    assert_eq!(store.object_count(), Some(count - 1));
    assert!(removed(&store, a, t1));
    assert_eq!(store.load(a).unwrap(), (record(22, &[]), t2));
    // The deletion of d stays, so the record of the base does not read
    // again.
    assert!(matches!(store.load(d), Err(ZoeError::NotFound { .. })));
    assert_eq!(store.history(d, 10).unwrap()[0].tid, t2);
    // n is gone whole.
    assert!(matches!(
        store.history(n, 10),
        Err(ZoeError::NotFound { .. })
    ));
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
}

#[test]
fn a_pack_of_a_fork_keeps_each_text_delta_of_the_overlay_that_hides_one_of_the_base() {
    let root = testing::fresh_dir("fork-pack-text");
    let base_dir = root.join("base");
    let catalog = {
        let store = Store::open(&base_dir).unwrap();
        let catalog = store.new_oid().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(ROOT, Tid::ZERO, &record(0, &[catalog])).unwrap();
        txn.store(catalog, Tid::ZERO, &record(1, &[])).unwrap();
        for (rid, text) in [(1, "alpha"), (2, "beta"), (4, "delta")] {
            txn.text_set(catalog, "SearchableText", rid, "en", text, Tid::ZERO)
                .unwrap();
        }
        txn.text_set(catalog, "Title", 1, "en", "a title", Tid::ZERO)
            .unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        catalog
    };
    let before = files(&base_dir);
    let fork_tid = Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    let next = |store: &Store| Tid(store.last_transaction().0 + 1);
    // t1: a new text of rid 1, a text of rid 3 that the base does not have,
    // and a text of an index that the base does not have.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_set(catalog, "SearchableText", 1, "en", "gamma", next(&store))
        .unwrap();
    txn.text_set(
        catalog,
        "SearchableText",
        3,
        "en",
        "fork only",
        next(&store),
    )
    .unwrap();
    txn.text_set(
        catalog,
        "Description",
        5,
        "en",
        "a description",
        next(&store),
    )
    .unwrap();
    txn.vote().unwrap();
    let t1 = txn.finish().unwrap();
    // t2: a newer text of rid 1, and an unindex of rids 2 and 3.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_set(
        catalog,
        "SearchableText",
        1,
        "en",
        "gamma again",
        next(&store),
    )
    .unwrap();
    txn.text_unindex(catalog, "SearchableText", 2, next(&store))
        .unwrap();
    txn.text_unindex(catalog, "SearchableText", 3, next(&store))
        .unwrap();
    txn.vote().unwrap();
    let t2 = txn.finish().unwrap();
    // t3: a clear of the index of the base and of the index of the fork.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_clear(catalog, "Title").unwrap();
    txn.text_clear(catalog, "Description").unwrap();
    txn.vote().unwrap();
    let t3 = txn.finish().unwrap();
    // t4: a record, so the pack tid is after the deltas.
    let t4 = commit(
        &store,
        catalog,
        store.load(catalog).unwrap().1,
        &record(2, &[]),
    );
    let text = |index: &str, rid: i32| {
        store
            .text_before(catalog, index, rid, Tid::MAX)
            .unwrap()
            .map(|live| live.text)
    };
    let texts = || {
        (
            text("SearchableText", 1),
            text("SearchableText", 2),
            text("SearchableText", 3),
            text("SearchableText", 4),
            text("Title", 1),
            text("Description", 5),
        )
    };
    let expected = (
        Some("gamma again".to_owned()),
        None,
        None,
        Some("delta".to_owned()),
        None,
        None,
    );
    assert_eq!(texts(), expected);

    let dry = store.pack_dry_run(Tid::MAX).unwrap();
    let report = store.pack(Tid::MAX).unwrap();
    assert_eq!(dry, report);
    // rid 1 at t1, rid 3 at t1 and at t2, the text of Description at t1,
    // and the clear of Description.
    assert_eq!(report.text_deltas, 4);
    assert_eq!(report.clear_deltas, 1);
    assert_eq!(texts(), expected);
    // The overlay keeps the newest text of rid 1, the unindex of rid 2 and
    // the clear of Title: each hides a delta of the base.
    let kept: Vec<(Tid, String, Option<i32>)> = store
        .text_changed(fork_tid, Tid::MAX)
        .unwrap()
        .into_iter()
        .map(|change| (change.tid, change.index, change.rid))
        .collect();
    assert_eq!(
        kept,
        [
            (t2, "SearchableText".to_owned(), Some(1)),
            (t2, "SearchableText".to_owned(), Some(2)),
            (t3, "Title".to_owned(), None),
        ]
    );
    assert_eq!(tids_after(&store, fork_tid), [t2, t3, t4]);
    let _ = t1;
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
}
