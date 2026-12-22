//! Acceptance test of the vectors on a fork (ADR 0071, section 9; ADR
//! 0063).
//!
//! - A fork reads the vectors of its base for a delta at or before the fork
//!   tid when the overlay holds no row of that delta and model. No vector
//!   of a delta of the base after the fork tid reads through the fork.
//! - A put on the fork goes to the overlay, also for a delta of the base,
//!   with the branch id of the overlay. A put for a delta of the base after
//!   the fork tid fails with `NoDelta`. A drop acts on the overlay only.
//! - The base keeps its bytes.

mod common;

use std::ops::ControlFlow;

use common::files::files;
use common::texts::{self, MODEL, Write, live_vectors};
use zoe_core::testing::format::vectors as stored;
use zoe_core::testing::{self};
use zoe_core::{Oid, Passage, Scrubbed, Store, Tid, VectorEncoding, ZoeError};

const CATALOG: Oid = Oid(1);
const INDEX: &str = "Title";

/// Commit the texts of `texts` in one transaction: the rid and the text.
/// Return the tid.
fn commit(store: &Store, texts: &[(i32, &str)]) -> Tid {
    let writes: Vec<_> = texts
        .iter()
        .map(|&(rid, text)| Write::Text(CATALOG, INDEX, rid, text))
        .collect();
    texts::commit(store, &writes)
}

/// Put one vector of `seed` for each pair of `offsets`, for the delta of
/// `rid` at `tid`.
fn put(
    store: &Store,
    rid: i32,
    tid: Tid,
    offsets: &[(u32, u32)],
    seed: f32,
) -> zoe_core::Result<()> {
    let vector = [seed, -seed, 0.5];
    let passages: Vec<Passage<'_>> = offsets
        .iter()
        .map(|&(start, end)| Passage {
            start,
            end,
            vector: &vector,
        })
        .collect();
    store.vector_put(
        CATALOG,
        INDEX,
        rid,
        tid,
        MODEL,
        &passages,
        VectorEncoding::Float32,
    )
}

/// Return the offsets and the first component of each vector of the delta
/// of `rid` at `tid`.
fn read(store: &Store, rid: i32, tid: Tid) -> Vec<(u32, u32, f32)> {
    store
        .vectors(CATALOG, INDEX, rid, tid, MODEL)
        .unwrap()
        .iter()
        .map(|v| (v.start, v.end, v.components.to_f32()[0]))
        .collect()
}

/// Return the rid, the tid and the number of vectors of each live text at
/// the last tid.
fn live(store: &Store) -> Vec<(i32, Tid, usize)> {
    live_vectors(store, CATALOG, INDEX, MODEL, Tid::MAX)
}

#[test]
fn a_fork_reads_the_vectors_of_its_base_and_writes_its_own() {
    let root = testing::fresh_dir("fork-vectors");
    let base_dir = root.join("base");
    let (first, second) = {
        let store = Store::open(&base_dir).unwrap();
        let first = commit(&store, &[(1, "the first title"), (2, "another title")]);
        let second = commit(&store, &[(1, "the second title")]);
        put(&store, 1, first, &[(0, 3), (4, 9)], 1.0).unwrap();
        put(&store, 2, first, &[(0, 7)], 2.0).unwrap();
        put(&store, 1, second, &[(0, 3)], 3.0).unwrap();
        store.sync().unwrap();
        (first, second)
    };
    let before = files(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), Some(first), None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();

    // A read falls through to the base as of the fork tid.
    assert_eq!(read(&store, 1, first), [(0, 3, 1.0), (4, 9, 1.0)]);
    assert_eq!(read(&store, 2, first), [(0, 7, 2.0)]);
    assert!(read(&store, 1, second).is_empty());
    assert_eq!(live(&store), [(1, first, 2), (2, first, 1)]);
    assert!(!store.has_vectors().unwrap());

    // A put for a delta of the base goes to the overlay, whole: the overlay
    // hides the rows of the base of that delta and model.
    put(&store, 1, first, &[(4, 9)], 4.0).unwrap();
    assert_eq!(read(&store, 1, first), [(4, 9, 4.0)]);
    assert!(store.has_vectors().unwrap());
    let delta = stored::delta_key(CATALOG, INDEX, 1, first).unwrap();
    let key = stored::vector_key(&delta, MODEL, 0).unwrap();
    let frame = testing::read_vector_frame(&store, &key).unwrap();
    let branch = store.fork_info().unwrap().branch;
    assert_eq!(frame[4..8], branch.to_le_bytes());
    assert_eq!(live(&store), [(1, first, 1), (2, first, 1)]);

    // A put for a delta of the base after the fork tid, or for a missing
    // delta, fails. A put whose passages fall outside the text of the base
    // fails.
    let after = put(&store, 1, second, &[(0, 3)], 5.0);
    assert!(
        matches!(&after, Err(ZoeError::NoDelta { tid, .. }) if *tid == second),
        "{after:?}"
    );
    let missing = put(&store, 3, first, &[(0, 3)], 5.0);
    assert!(
        matches!(&missing, Err(ZoeError::NoDelta { .. })),
        "{missing:?}"
    );
    let outside = put(&store, 2, first, &[(0, 14)], 5.0);
    assert!(
        matches!(&outside, Err(ZoeError::InvalidVector(_))),
        "{outside:?}"
    );
    assert_eq!(read(&store, 2, first), [(0, 7, 2.0)]);

    // A delta of the fork takes its own vectors.
    let mine = commit(&store, &[(2, "a title of the fork")]);
    put(&store, 2, mine, &[(0, 1), (2, 7)], 6.0).unwrap();
    assert_eq!(read(&store, 2, mine), [(0, 1, 6.0), (2, 7, 6.0)]);
    assert_eq!(live(&store), [(1, first, 1), (2, mine, 2)]);
    let check = store.verify_vectors().unwrap();
    assert!(check.findings.is_empty(), "{:?}", check.findings);
    let Scrubbed::Done(report) = store.scrub(&mut |_| ControlFlow::Continue(())) else {
        panic!("the scrub stopped");
    };
    assert!(report.faults.is_empty(), "{:?}", report.faults);

    // A drop acts on the overlay only: the vectors of the base read again.
    let dropped = store.vector_drop(CATALOG, &[], &[], None, 100).unwrap();
    assert_eq!(dropped.rows, 3);
    assert_eq!(read(&store, 1, first), [(0, 3, 1.0), (4, 9, 1.0)]);
    assert!(read(&store, 2, mine).is_empty());
    assert_eq!(live(&store), [(1, first, 2)]);
    drop(store);

    // The base keeps its bytes and its vectors.
    assert!(files(&base_dir) == before, "a byte of the base changed");
    let base = Store::open_read_only(&base_dir).unwrap();
    assert_eq!(read(&base, 1, first), [(0, 3, 1.0), (4, 9, 1.0)]);
    assert_eq!(read(&base, 1, second), [(0, 3, 3.0)]);
    assert_eq!(live(&base), [(1, second, 1), (2, first, 1)]);
}
