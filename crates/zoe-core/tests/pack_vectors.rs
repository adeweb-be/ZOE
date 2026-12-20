//! Acceptance test of pack with the vectors (ADR 0071, section 8).
//!
//! - Pack removes the vectors of each text delta that it removes, in the
//!   same write, with and without garbage collection, in steps and in a
//!   full pack. No vector of a removed delta stays.
//! - A dry run counts them, and gives the report of the pack.
//! - The vectors of a delta that the pack keeps stay, so no live text
//!   loses its vectors.
//! - The vectors count toward the bound of a step: a delta goes in one
//!   step with its vectors, and a step holds at least one delta.
//! - A pack with a retention window removes the vectors for good: the
//!   window holds none, and a revert gives the deltas back without them.

use std::sync::{Arc, Mutex};

use zoe_core::testing::{self, StepKind};
use zoe_core::vfs::MemVfs;
use zoe_core::{Oid, Options, Passage, Store, SystemClock, Tid, VectorEncoding};

const ROOT: Oid = Oid(0);
/// The catalog that the root reaches.
const CATALOG: Oid = Oid(1);
/// A catalog that no record reaches.
const ORPHAN: Oid = Oid(9);
const TEXT: &str = "SearchableText";
const MODEL: &str = "model-a";

/// Return a record of class `m.C` whose state is a dict that holds a
/// reference to each oid of `refs`.
fn record(refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}".to_vec();
    if !refs.is_empty() {
        p.push(b'(');
        for (i, oid) in refs.iter().enumerate() {
            p.extend_from_slice(b"K");
            p.push(u8::try_from(i).unwrap());
            p.extend_from_slice(b"C\x08");
            p.extend_from_slice(&oid.0.to_be_bytes());
            p.extend_from_slice(b"h\x00\x86Q");
        }
        p.push(b'u');
    }
    p.push(b'.');
    p
}

/// One write of a transaction.
enum Write {
    /// A record of the oid, with references to the oids.
    Record(Oid, &'static [Oid]),
    /// A text delta: the catalog, the rid and the text.
    Text(Oid, i32, &'static str),
    /// An unindex: the catalog and the rid.
    Unindex(Oid, i32),
}

/// Commit `writes` in one transaction. Return the tid.
fn commit(store: &Store, writes: &[Write]) -> Tid {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for write in writes {
        match *write {
            Write::Record(oid, refs) => {
                let serial = store.load(oid).map_or(Tid::ZERO, |(_, serial)| serial);
                txn.store(oid, serial, &record(refs)).unwrap();
            }
            Write::Text(catalog, rid, text) => txn
                .text_set(catalog, TEXT, rid, "en", text, before)
                .unwrap(),
            Write::Unindex(catalog, rid) => txn.text_unindex(catalog, TEXT, rid, before).unwrap(),
        }
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Put `passages` passages of 3 bytes each for the delta of `rid` in
/// `catalog` at `tid`.
fn put(store: &Store, catalog: Oid, rid: i32, tid: Tid, passages: u32) {
    let vector = [0.25f32, -0.5, 1.0, 0.125];
    let passages: Vec<Passage<'_>> = (0..passages)
        .map(|at| Passage {
            start: at * 4,
            end: at * 4 + 3,
            vector: &vector,
        })
        .collect();
    store
        .vector_put(
            catalog,
            TEXT,
            rid,
            tid,
            MODEL,
            &passages,
            VectorEncoding::Float32,
        )
        .unwrap();
}

/// The rows of the vectors of the delta of `rid` in `catalog` at `tid`.
fn rows(store: &Store, catalog: Oid, rid: i32, tid: Tid) -> usize {
    store.vectors(catalog, TEXT, rid, tid, MODEL).unwrap().len()
}

/// Return the rid, the tid and the number of vectors of each live text of
/// `CATALOG` at the last tid.
fn live(store: &Store) -> Vec<(i32, Tid, usize)> {
    let mut out = Vec::new();
    store
        .vectors_as_of(CATALOG, TEXT, MODEL, Tid::MAX, |live| {
            out.push((live.rid, live.tid, live.vectors.len()))
        })
        .unwrap();
    out
}

/// Check that no row of the vectors of `store` lacks its delta.
fn no_orphan(store: &Store) {
    let check = store.verify_vectors().unwrap();
    assert!(check.findings.is_empty(), "{:?}", check.findings);
}

/// The tids of the scenario.
struct Tids {
    /// The root, the catalog, and the first texts of both catalogs.
    t1: Tid,
    /// A new text of rid 1.
    t2: Tid,
    /// An unindex of rid 2.
    t3: Tid,
    /// The pack tid: a text of rid 3.
    t4: Tid,
    /// After the pack tid: a new text of rid 1.
    t5: Tid,
}

/// Commit the scenario into `store`, with 2 passages for each text delta.
fn scenario(store: &Store) -> Tids {
    use Write::*;
    let t1 = commit(
        store,
        &[
            Record(ROOT, &[CATALOG]),
            Record(CATALOG, &[]),
            Text(CATALOG, 1, "one a one"),
            Text(CATALOG, 2, "two a two"),
            Text(ORPHAN, 1, "orphan a"),
        ],
    );
    let t2 = commit(store, &[Text(CATALOG, 1, "one b one")]);
    let t3 = commit(store, &[Unindex(CATALOG, 2)]);
    let t4 = commit(store, &[Text(CATALOG, 3, "three a")]);
    let t5 = commit(store, &[Text(CATALOG, 1, "one c one")]);
    for (catalog, rid, tid) in [
        (CATALOG, 1, t1),
        (CATALOG, 2, t1),
        (ORPHAN, 1, t1),
        (CATALOG, 1, t2),
        (CATALOG, 3, t4),
        (CATALOG, 1, t5),
    ] {
        put(store, catalog, rid, tid, 2);
    }
    Tids { t1, t2, t3, t4, t5 }
}

#[test]
fn a_pack_removes_the_vectors_of_each_delta_that_it_removes() {
    for (gc, full) in [(true, false), (false, false), (true, true), (false, true)] {
        let options = Options {
            pack_gc: gc,
            pack_step: 3,
            ..Options::default()
        };
        let store = Store::open_full(MemVfs::new(), SystemClock, options).unwrap();
        let tids = scenario(&store);
        let _ = tids.t3;
        let before = live(&store);
        assert_eq!(before, vec![(1, tids.t5, 2), (3, tids.t4, 2)]);

        let dry = store.pack_dry_run(tids.t4).unwrap();
        let report = if full {
            store.pack_full(tids.t4).unwrap()
        } else {
            store.pack(tids.t4).unwrap()
        };
        assert_eq!(dry, report, "gc {gc}, full {full}");
        // The older text of rid 1 and both deltas of rid 2 go, and with
        // garbage collection the text of the orphan catalog too: 2 rows
        // each.
        let removed = if gc { 3 } else { 2 };
        assert_eq!(
            report.vectors,
            2 * removed,
            "gc {gc}, full {full}: {report:?}"
        );
        assert!(report.vector_bytes > 0, "{report:?}");
        assert_eq!(rows(&store, CATALOG, 1, tids.t1), 0);
        assert_eq!(rows(&store, CATALOG, 2, tids.t1), 0);
        assert_eq!(rows(&store, ORPHAN, 1, tids.t1), if gc { 0 } else { 2 });
        // The deltas that the pack keeps keep their vectors.
        assert_eq!(rows(&store, CATALOG, 1, tids.t2), 2);
        assert_eq!(rows(&store, CATALOG, 3, tids.t4), 2);
        assert_eq!(rows(&store, CATALOG, 1, tids.t5), 2);
        assert_eq!(live(&store), before, "gc {gc}, full {full}");
        no_orphan(&store);
        // The bytes are those of the stored frames.
        let check = store.verify_vectors().unwrap();
        let left = check.totals.values().map(|t| t.bytes).sum::<u64>();
        assert_eq!(
            left / (check.totals.values().map(|t| t.passages).sum::<u64>()),
            report.vector_bytes / report.vectors
        );
    }
}

#[test]
fn the_vectors_count_toward_the_bound_of_a_step() {
    let options = Options {
        pack_gc: false,
        pack_step: 4,
        ..Options::default()
    };
    let store = Store::open_full(MemVfs::new(), SystemClock, options).unwrap();
    let texts = |text: &'static str| -> Vec<Write> {
        (1..=6).map(|rid| Write::Text(CATALOG, rid, text)).collect()
    };
    let t1 = commit(&store, &texts("aaa bbb ccc ddd eee fff ggg hhh iii jjj"));
    let t2 = commit(&store, &texts("a new text"));
    // The deltas at t1 go. Each has 1 row of vectors, so it counts for 2
    // rows, but the delta of rid 3 has 9 rows: it counts for 10, more than
    // a step.
    for rid in 1..=6 {
        put(&store, CATALOG, rid, t1, if rid == 3 { 9 } else { 1 });
    }
    let steps: Arc<Mutex<Vec<usize>>> = Arc::default();
    let seen = Arc::clone(&steps);
    testing::watch_pack_steps(
        &store,
        Some(Arc::new(move |kind, rows| {
            if kind == StepKind::Deltas {
                seen.lock().unwrap().push(rows);
            }
        })),
    );
    let report = store.pack(t2).unwrap();
    testing::watch_pack_steps(&store, None);
    assert_eq!(report.text_deltas, 6, "{report:?}");
    assert_eq!(report.vectors, 14, "{report:?}");
    // The deltas of rids 1 and 2, then rid 3 alone, then 4 and 5, then 6.
    assert_eq!(*steps.lock().unwrap(), [2, 1, 2, 1]);
    for rid in 1..=6 {
        assert_eq!(rows(&store, CATALOG, rid, t1), 0);
    }
    no_orphan(&store);
}

#[test]
fn a_pack_with_a_retention_window_removes_the_vectors_for_good() {
    let clock = testing::ManualClock::default();
    let options = Options {
        pack_retention: 7,
        ..Options::default()
    };
    let store = Store::open_full(MemVfs::new(), clock, options).unwrap();
    let tids = scenario(&store);
    let report = store.pack(tids.t4).unwrap();
    assert_eq!(report.window, Some(tids.t4));
    assert_eq!(report.vectors, 6, "{report:?}");
    assert_eq!(rows(&store, CATALOG, 1, tids.t1), 0);
    no_orphan(&store);
    // The window holds no row of the vectors: a revert gives the deltas
    // back without them.
    store.pack_revert().unwrap();
    let text = store.text_before(CATALOG, TEXT, 1, tids.t2).unwrap();
    assert_eq!(text.unwrap().text, "one a one");
    assert_eq!(rows(&store, CATALOG, 1, tids.t1), 0);
    assert_eq!(rows(&store, CATALOG, 2, tids.t1), 0);
    assert_eq!(rows(&store, CATALOG, 1, tids.t2), 2);
    assert_eq!(live(&store), vec![(1, tids.t5, 2), (3, tids.t4, 2)]);
    no_orphan(&store);
}
