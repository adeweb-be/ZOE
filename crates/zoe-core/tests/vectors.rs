//! Acceptance test of the vectors in the core (ADR 0071, sections 3 to 5,
//! 7 and 9).
//!
//! - A put reads back under the key of its delta and its model, and a read
//!   as of a tid after the delta gives it.
//! - A read as of a tid after a later delta of the key, after an unindex
//!   or after a clear delta gives no vector of the old text.
//! - A put for a missing delta, an unindex or a clear delta fails and
//!   writes nothing. So does a put whose passages or vectors break a rule.
//! - A put reads a delta that the backlog of the log holds.
//! - A crash image before the next sync holds the put whole or not at all.
//! - A flipped bit in a row is `CorruptVector`, never an absent vector.
//! - A read-only store refuses a put with `ReadOnly`, an encrypted store
//!   with `Unsupported`, and a store at its quota with `QuotaExceeded`. An
//!   encrypted store that holds the table `vectors` fails every open.
//! - `vector_drop` removes the vectors of one model and leaves the others.

use std::ops::ControlFlow;
use std::time::Duration;

use zoe_core::crypt::WrappingKey;
use zoe_core::testing;
use zoe_core::testing::format::vectors::{self as stored};
use zoe_core::testing::format::{KeySpace, MAIN_BRANCH, encode_frame};
use zoe_core::vfs::MemVfs;
use zoe_core::{
    LiveVectors, Oid, Options, Passage, Store, SystemClock, Tid, Vector, VectorComponents,
    VectorEncoding, WriteLog, ZoeError,
};

const CATALOG: Oid = Oid(7);
const OTHER: Oid = Oid(8);
const TEXT: &str = "SearchableText";
const TITLE: &str = "Title";
const MODEL: &str = "model-a";

/// One write of a transaction.
enum Write {
    /// A text delta: the catalog, the index, the rid and the text.
    Text(Oid, &'static str, i32, &'static str),
    /// An unindex: the catalog, the index and the rid.
    Unindex(Oid, &'static str, i32),
    /// A clear delta: the catalog and the index.
    Clear(Oid, &'static str),
}

/// Commit `writes` in one transaction. Return the tid.
fn commit(store: &Store, writes: &[Write]) -> Tid {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for write in writes {
        match *write {
            Write::Text(catalog, index, rid, text) => txn
                .text_set(catalog, index, rid, "en", text, before)
                .unwrap(),
            Write::Unindex(catalog, index, rid) => {
                txn.text_unindex(catalog, index, rid, before).unwrap()
            }
            Write::Clear(catalog, index) => txn.text_clear(catalog, index).unwrap(),
        }
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Return a vector of `dimension` components that `seed` sets.
fn vector(dimension: usize, seed: u32) -> Vec<f32> {
    (0..dimension)
        .map(|i| ((i as f32 + 1.0) * (seed as f32 + 0.5)).sin())
        .collect()
}

/// Put the vectors of the delta of `rid` in `index` at `tid` for `model`:
/// one vector of `dimension` components for each pair of `offsets`.
#[allow(clippy::too_many_arguments)]
fn put(
    store: &Store,
    catalog: Oid,
    index: &str,
    rid: i32,
    tid: Tid,
    model: &str,
    offsets: &[(u32, u32)],
    encoding: VectorEncoding,
) -> zoe_core::Result<Vec<Vec<f32>>> {
    let vectors: Vec<Vec<f32>> = (0..offsets.len())
        .map(|at| vector(4, rid.unsigned_abs() * 10 + at as u32))
        .collect();
    let passages: Vec<Passage<'_>> = offsets
        .iter()
        .zip(&vectors)
        .map(|(&(start, end), vector)| Passage { start, end, vector })
        .collect();
    store.vector_put(catalog, index, rid, tid, model, &passages, encoding)?;
    Ok(vectors)
}

/// Return the components of `vectors` as binary32 values, with their
/// offsets.
fn read(vectors: &[Vector]) -> Vec<(u32, u32, Vec<f32>)> {
    vectors
        .iter()
        .map(|v| (v.start, v.end, v.components.to_f32()))
        .collect()
}

/// Return what `vectors_as_of` gives for `model` in `index` of `CATALOG`
/// before `before`: the rid, the tid and the vectors of each live text.
fn as_of(store: &Store, index: &str, model: &str, before: Tid) -> Vec<(i32, Tid, usize)> {
    let mut out = Vec::new();
    store
        .vectors_as_of(CATALOG, index, model, before, |live: LiveVectors| {
            out.push((live.rid, live.tid, live.vectors.len()))
        })
        .unwrap();
    out
}

/// Tell if `error` is `CorruptVector` of the passage `number` of the delta
/// of `rid` at `tid`.
fn corrupt(error: &ZoeError, rid: i32, tid: Tid, number: u32) -> bool {
    matches!(error, ZoeError::CorruptVector {
        catalog, index, rid: r, tid: t, model, number: n
    } if *catalog == CATALOG && index == TEXT && *r == rid && *t == tid && model == MODEL
        && *n == number)
}

#[test]
fn a_put_reads_back_under_its_key_and_as_of_the_tid_of_its_delta() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let text = "alpha beta. gamma délta";
    let t1 = commit(
        &store,
        &[
            Write::Text(CATALOG, TEXT, 1, "alpha beta. gamma délta"),
            Write::Text(CATALOG, TEXT, 2, "two"),
        ],
    );
    assert!(!store.has_vectors().unwrap());
    let offsets = [(0, 11), (12, text.len() as u32)];
    let float32 = put(
        &store,
        CATALOG,
        TEXT,
        1,
        t1,
        MODEL,
        &offsets,
        VectorEncoding::Float32,
    )
    .unwrap();
    assert!(store.has_vectors().unwrap());
    let got = store.vectors(CATALOG, TEXT, 1, t1, MODEL).unwrap();
    assert_eq!(
        read(&got),
        vec![
            (0, 11, float32[0].clone()),
            (12, text.len() as u32, float32[1].clone())
        ]
    );
    assert!(matches!(got[0].components, VectorComponents::Float32(_)));
    // No other key gives them: another model, another rid, another tid,
    // another index, another catalog.
    assert!(
        store
            .vectors(CATALOG, TEXT, 1, t1, "model-b")
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .vectors(CATALOG, TEXT, 2, t1, MODEL)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .vectors(CATALOG, TEXT, 1, Tid(t1.0 - 1), MODEL)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .vectors(CATALOG, TITLE, 1, t1, MODEL)
            .unwrap()
            .is_empty()
    );
    assert!(store.vectors(OTHER, TEXT, 1, t1, MODEL).unwrap().is_empty());

    // The read as of a tid after the delta gives them, with the text.
    let mut lives = Vec::new();
    store
        .vectors_as_of(CATALOG, TEXT, MODEL, Tid(t1.0 + 1), |live| lives.push(live))
        .unwrap();
    assert_eq!(lives.len(), 1, "{lives:?}");
    assert_eq!((lives[0].rid, lives[0].tid), (1, t1));
    assert_eq!(lives[0].text, text);
    assert_eq!(lives[0].vectors, got);
    // As of the tid of the delta, the delta is not live yet.
    assert!(as_of(&store, TEXT, MODEL, t1).is_empty());
    assert!(as_of(&store, TEXT, "model-b", Tid::MAX).is_empty());

    // A put replaces the rows of the delta and the model whole, in other
    // encodings.
    let float16 = put(
        &store,
        CATALOG,
        TEXT,
        1,
        t1,
        MODEL,
        &[(6, 10)],
        VectorEncoding::Float16,
    )
    .unwrap();
    let got = store.vectors(CATALOG, TEXT, 1, t1, MODEL).unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].start, got[0].end), (6, 10));
    assert!(matches!(got[0].components, VectorComponents::Float16(_)));
    for (read, put) in got[0].components.to_f32().iter().zip(&float16[0]) {
        assert!(
            (read - put).abs() <= put.abs() / 1024.0 + 1e-7,
            "{read} {put}"
        );
    }
    let int8 = put(
        &store,
        CATALOG,
        TEXT,
        1,
        t1,
        MODEL,
        &[(0, 5), (6, 10), (12, 17)],
        VectorEncoding::Int8,
    )
    .unwrap();
    let got = store.vectors(CATALOG, TEXT, 1, t1, MODEL).unwrap();
    assert_eq!(got.len(), 3);
    for (vector, put) in got.iter().zip(&int8) {
        let VectorComponents::Int8 { scale, .. } = vector.components else {
            panic!("not int8: {vector:?}");
        };
        let largest = put.iter().fold(0f32, |max, value| max.max(value.abs()));
        assert_eq!(scale, largest);
        for (read, put) in vector.components.to_f32().iter().zip(put) {
            assert!((read - put).abs() <= scale / 127.0, "{read} {put}");
        }
    }
    // A put with no passage removes the rows.
    store
        .vector_put(CATALOG, TEXT, 1, t1, MODEL, &[], VectorEncoding::Float32)
        .unwrap();
    assert!(
        store
            .vectors(CATALOG, TEXT, 1, t1, MODEL)
            .unwrap()
            .is_empty()
    );
    assert!(as_of(&store, TEXT, MODEL, Tid::MAX).is_empty());
    let check = store.verify_vectors().unwrap();
    assert!(check.findings.is_empty(), "{:?}", check.findings);
}

#[test]
fn a_read_as_of_a_tid_gives_no_vector_of_a_text_that_is_not_live() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let t1 = commit(
        &store,
        &[
            Write::Text(CATALOG, TEXT, 1, "one a"),
            Write::Text(CATALOG, TEXT, 2, "two a"),
            Write::Text(CATALOG, TEXT, 3, "three a"),
            Write::Text(CATALOG, TITLE, 1, "title one"),
        ],
    );
    for rid in 1..=3 {
        put(
            &store,
            CATALOG,
            TEXT,
            rid,
            t1,
            MODEL,
            &[(0, 3)],
            VectorEncoding::Float32,
        )
        .unwrap();
    }
    put(
        &store,
        CATALOG,
        TITLE,
        1,
        t1,
        MODEL,
        &[(0, 5)],
        VectorEncoding::Float32,
    )
    .unwrap();
    let all = vec![(1, t1, 1), (2, t1, 1), (3, t1, 1)];
    assert_eq!(as_of(&store, TEXT, MODEL, Tid(t1.0 + 1)), all);

    // A later delta of rid 1, with no vector yet.
    let t2 = commit(&store, &[Write::Text(CATALOG, TEXT, 1, "one b")]);
    assert_eq!(as_of(&store, TEXT, MODEL, t2), all);
    let after_t2 = vec![(2, t1, 1), (3, t1, 1)];
    assert_eq!(as_of(&store, TEXT, MODEL, Tid(t2.0 + 1)), after_t2);
    // The rows of the old delta stay under its key until a pack.
    assert_eq!(store.vectors(CATALOG, TEXT, 1, t1, MODEL).unwrap().len(), 1);

    // An unindex of rid 2.
    let t3 = commit(&store, &[Write::Unindex(CATALOG, TEXT, 2)]);
    assert_eq!(as_of(&store, TEXT, MODEL, t3), after_t2);
    assert_eq!(as_of(&store, TEXT, MODEL, Tid(t3.0 + 1)), vec![(3, t1, 1)]);

    // A clear delta of the index hides every text before it.
    let t4 = commit(&store, &[Write::Clear(CATALOG, TEXT)]);
    assert_eq!(as_of(&store, TEXT, MODEL, t4), vec![(3, t1, 1)]);
    assert!(as_of(&store, TEXT, MODEL, Tid(t4.0 + 1)).is_empty());
    // The clear of one index hides nothing of another.
    assert_eq!(as_of(&store, TITLE, MODEL, Tid::MAX), vec![(1, t1, 1)]);

    // A text after the clear, with its vectors.
    let t5 = commit(&store, &[Write::Text(CATALOG, TEXT, 3, "three b")]);
    assert!(as_of(&store, TEXT, MODEL, Tid::MAX).is_empty());
    put(
        &store,
        CATALOG,
        TEXT,
        3,
        t5,
        MODEL,
        &[(0, 5), (6, 7)],
        VectorEncoding::Float16,
    )
    .unwrap();
    assert_eq!(as_of(&store, TEXT, MODEL, Tid::MAX), vec![(3, t5, 2)]);
    // The read never looks past the last tid.
    assert_eq!(as_of(&store, TEXT, MODEL, Tid(u64::MAX)), vec![(3, t5, 2)]);
    assert!(
        store
            .vectors(CATALOG, TEXT, 3, Tid(t5.0 + 1), MODEL)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_read_of_a_whole_index_reads_each_live_text_once_across_its_chunks() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let rids: Vec<i32> = (-300..300).collect();
    let mut tids = Vec::new();
    for chunk in rids.chunks(100) {
        let before = Tid(store.last_transaction().0 + 1);
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for &rid in chunk {
            txn.text_set(CATALOG, TEXT, rid, "en", "some words here", before)
                .unwrap();
        }
        txn.vote().unwrap();
        tids.push(txn.finish().unwrap());
    }
    // A second delta of some rids.
    let later = commit(
        &store,
        &[
            Write::Text(CATALOG, TEXT, -300, "new words"),
            Write::Text(CATALOG, TEXT, 0, "new words"),
            Write::Text(CATALOG, TEXT, 299, "new words"),
        ],
    );
    let tid_of = |rid: i32| {
        if [-300, 0, 299].contains(&rid) {
            later
        } else {
            tids[((rid + 300) / 100) as usize]
        }
    };
    let mut want = Vec::new();
    for &rid in &rids {
        if rid % 3 == 0 {
            continue;
        }
        put(
            &store,
            CATALOG,
            TEXT,
            rid,
            tid_of(rid),
            MODEL,
            &[(0, 3)],
            VectorEncoding::Int8,
        )
        .unwrap();
        want.push((rid, tid_of(rid), 1));
    }
    // Vectors of the first deltas of the rids that changed: no read gives
    // them at the last tid.
    for rid in [-300, 0, 299] {
        put(
            &store,
            CATALOG,
            TEXT,
            rid,
            tids[((rid + 300) / 100) as usize],
            MODEL,
            &[(0, 4)],
            VectorEncoding::Int8,
        )
        .unwrap();
    }
    assert_eq!(as_of(&store, TEXT, MODEL, Tid::MAX), want);
    let check = store.verify_vectors().unwrap();
    assert!(check.findings.is_empty(), "{:?}", check.findings);
    let totals = &check.totals[&(CATALOG, MODEL.to_owned())];
    assert_eq!(totals.texts, want.len() as u64 + 3);
    assert_eq!(totals.passages, want.len() as u64 + 3);
    assert_eq!(totals.dimension, 4);
    assert_eq!(totals.encodings, [VectorEncoding::Int8]);
}

#[test]
fn a_put_for_a_missing_delta_an_unindex_or_a_clear_fails_and_writes_nothing() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let t1 = commit(
        &store,
        &[
            Write::Text(CATALOG, TEXT, 1, "a é text"),
            Write::Text(CATALOG, TEXT, 2, "two"),
        ],
    );
    let t2 = commit(&store, &[Write::Unindex(CATALOG, TEXT, 2)]);
    let t3 = commit(&store, &[Write::Clear(CATALOG, TITLE)]);
    let f32 = VectorEncoding::Float32;
    let no_delta = |result: zoe_core::Result<Vec<Vec<f32>>>, rid: i32, tid: Tid| {
        assert!(
            matches!(&result, Err(ZoeError::NoDelta { catalog, index, rid: r, tid: t })
                if *catalog == CATALOG && (index == TEXT || index == TITLE) && *r == rid && *t == tid),
            "{result:?}"
        );
    };
    no_delta(
        put(
            &store,
            CATALOG,
            TEXT,
            1,
            Tid(t1.0 + 1),
            MODEL,
            &[(0, 1)],
            f32,
        ),
        1,
        Tid(t1.0 + 1),
    );
    no_delta(
        put(&store, CATALOG, TEXT, 3, t1, MODEL, &[(0, 1)], f32),
        3,
        t1,
    );
    let other = put(&store, OTHER, TEXT, 1, t1, MODEL, &[(0, 1)], f32);
    assert!(
        matches!(&other, Err(ZoeError::NoDelta { catalog, .. }) if *catalog == OTHER),
        "{other:?}"
    );
    // A clear delta has another key: a put at its tid names no delta.
    no_delta(
        put(&store, CATALOG, TITLE, 1, t3, MODEL, &[(0, 1)], f32),
        1,
        t3,
    );
    // An unindex.
    let unindex = put(&store, CATALOG, TEXT, 2, t2, MODEL, &[(0, 1)], f32);
    assert!(
        matches!(&unindex, Err(ZoeError::InvalidVector(text)) if text.contains("unindex")),
        "{unindex:?}"
    );

    // The passages and the vectors that break a rule. "a é text" has 9
    // bytes: é is the bytes 2 and 3.
    let v = vector(4, 1);
    let nan = [f32::NAN, 0.0];
    let infinite = [f32::INFINITY, 0.0];
    let large = [65_505.0f32, 0.0];
    let empty: [f32; 0] = [];
    let short = vector(3, 2);
    let wide = vec![0.5f32; 65_536];
    let bad: Vec<(&str, Vec<Passage<'_>>, VectorEncoding, &str)> = vec![
        (
            "a start at the end",
            vec![Passage {
                start: 3,
                end: 3,
                vector: &v,
            }],
            f32,
            MODEL,
        ),
        (
            "an end past the text",
            vec![Passage {
                start: 0,
                end: 10,
                vector: &v,
            }],
            f32,
            MODEL,
        ),
        (
            "a start inside a character",
            vec![Passage {
                start: 3,
                end: 5,
                vector: &v,
            }],
            f32,
            MODEL,
        ),
        (
            "an end inside a character",
            vec![Passage {
                start: 0,
                end: 3,
                vector: &v,
            }],
            f32,
            MODEL,
        ),
        (
            "starts that do not increase",
            vec![
                Passage {
                    start: 4,
                    end: 8,
                    vector: &v,
                },
                Passage {
                    start: 4,
                    end: 9,
                    vector: &v,
                },
            ],
            f32,
            MODEL,
        ),
        (
            "starts that go back",
            vec![
                Passage {
                    start: 4,
                    end: 8,
                    vector: &v,
                },
                Passage {
                    start: 0,
                    end: 9,
                    vector: &v,
                },
            ],
            f32,
            MODEL,
        ),
        (
            "a dimension of 0",
            vec![Passage {
                start: 0,
                end: 1,
                vector: &empty,
            }],
            f32,
            MODEL,
        ),
        (
            "a dimension over 65,535",
            vec![Passage {
                start: 0,
                end: 1,
                vector: &wide,
            }],
            f32,
            MODEL,
        ),
        (
            "two dimensions",
            vec![
                Passage {
                    start: 0,
                    end: 1,
                    vector: &v,
                },
                Passage {
                    start: 4,
                    end: 8,
                    vector: &short,
                },
            ],
            f32,
            MODEL,
        ),
        (
            "a NaN",
            vec![Passage {
                start: 0,
                end: 1,
                vector: &nan,
            }],
            f32,
            MODEL,
        ),
        (
            "an infinity",
            vec![Passage {
                start: 0,
                end: 1,
                vector: &infinite,
            }],
            VectorEncoding::Int8,
            MODEL,
        ),
        (
            "a float16 over 65,504",
            vec![Passage {
                start: 0,
                end: 1,
                vector: &large,
            }],
            VectorEncoding::Float16,
            MODEL,
        ),
        (
            "an empty model id",
            vec![Passage {
                start: 0,
                end: 1,
                vector: &v,
            }],
            f32,
            "",
        ),
    ];
    let long_model = "m".repeat(256);
    for (what, passages, encoding, model) in &bad {
        let result = store.vector_put(CATALOG, TEXT, 1, t1, model, passages, *encoding);
        assert!(
            matches!(result, Err(ZoeError::InvalidVector(_))),
            "{what}: {result:?}"
        );
    }
    let result = store.vector_put(
        CATALOG,
        TEXT,
        1,
        t1,
        &long_model,
        &[Passage {
            start: 0,
            end: 1,
            vector: &v,
        }],
        f32,
    );
    assert!(
        matches!(result, Err(ZoeError::InvalidVector(_))),
        "{result:?}"
    );
    // A float16 of 65,504 and a float32 over it are good.
    put(&store, CATALOG, TEXT, 1, t1, "control", &[(0, 1)], f32).unwrap();
    store
        .vector_put(
            CATALOG,
            TEXT,
            1,
            t1,
            "large",
            &[Passage {
                start: 0,
                end: 1,
                vector: &[65_504.0, 65_505.0 - 1.0],
            }],
            VectorEncoding::Float16,
        )
        .unwrap();
    store
        .vector_put(
            CATALOG,
            TEXT,
            1,
            t1,
            "float32",
            &[Passage {
                start: 0,
                end: 1,
                vector: &large,
            }],
            f32,
        )
        .unwrap();
    // None of the refused puts wrote a row.
    let check = store.verify_vectors().unwrap();
    assert!(check.findings.is_empty(), "{:?}", check.findings);
    let models: Vec<&str> = check
        .totals
        .keys()
        .map(|(_, model)| model.as_str())
        .collect();
    assert_eq!(models, ["control", "float32", "large"]);
    assert!(
        store
            .vectors(CATALOG, TEXT, 1, t1, MODEL)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_put_reads_a_delta_that_the_backlog_of_the_log_holds() {
    let vfs = MemVfs::new();
    let options = Options {
        write_log: WriteLog {
            fold_bytes: 1 << 40,
            fold_age: Duration::from_secs(3600),
            backlog_bytes: 1 << 41,
            ..WriteLog::default()
        },
        ..Options::default()
    };
    let (t1, vectors) = {
        let store = Store::open_full(vfs.clone(), SystemClock, options.clone()).unwrap();
        let t1 = commit(&store, &[Write::Text(CATALOG, TEXT, 1, "held in the log")]);
        let vectors = put(
            &store,
            CATALOG,
            TEXT,
            1,
            t1,
            MODEL,
            &[(0, 4), (5, 7)],
            VectorEncoding::Float32,
        )
        .unwrap();
        assert_eq!(as_of(&store, TEXT, MODEL, Tid::MAX), vec![(1, t1, 2)]);
        let check = store.verify_vectors().unwrap();
        assert!(check.findings.is_empty(), "{:?}", check.findings);
        let scrubbed = store.scrub(&mut |_: &zoe_core::Progress<'_>| ControlFlow::Continue(()));
        let zoe_core::Scrubbed::Done(report) = scrubbed else {
            panic!("the scrub stopped");
        };
        assert!(report.faults.is_empty(), "{:?}", report.faults);
        store.sync().unwrap();
        (t1, vectors)
    };
    let store = Store::open_full(vfs, SystemClock, options).unwrap();
    let got = store.vectors(CATALOG, TEXT, 1, t1, MODEL).unwrap();
    assert_eq!(
        read(&got),
        vec![(0, 4, vectors[0].clone()), (5, 7, vectors[1].clone())]
    );
}

#[test]
fn the_crash_simulation_at_each_point_of_a_put_leaves_the_vectors_whole_or_absent() {
    let vfs = MemVfs::new();
    let tid = {
        let store = Store::open_vfs(vfs.clone()).unwrap();
        commit(
            &store,
            &[Write::Text(CATALOG, TEXT, 1, "one two three four five")],
        )
    };
    let (old, new) = {
        let store = Store::open_vfs(vfs.clone()).unwrap();
        vfs.mark("opened");
        let old = put(
            &store,
            CATALOG,
            TEXT,
            1,
            tid,
            MODEL,
            &[(0, 3), (4, 7), (8, 13)],
            VectorEncoding::Float32,
        )
        .unwrap();
        vfs.mark("first");
        let new = put(
            &store,
            CATALOG,
            TEXT,
            1,
            tid,
            MODEL,
            &[(0, 7), (8, 18)],
            VectorEncoding::Float32,
        )
        .unwrap();
        vfs.mark("second");
        // The sweep step that follows a put commits with a sync.
        store.sweep(zoe_core::SWEEP_LIMIT).unwrap();
        vfs.mark("synced");
        (old, new)
    };
    let images = vfs.crash_images();
    assert!(images.len() > 1);
    let mut seen = [false; 3];
    for image in &images {
        if !image.is_after("opened") {
            continue;
        }
        let store =
            Store::open_vfs(image.vfs()).unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        let got = store
            .vectors(CATALOG, TEXT, 1, tid, MODEL)
            .unwrap_or_else(|e| panic!("{image:?}: {e}"));
        let got: Vec<Vec<f32>> = read(&got).into_iter().map(|(_, _, v)| v).collect();
        if got.is_empty() {
            seen[0] = true;
        } else if got == old {
            seen[1] = true;
        } else if got == new {
            seen[2] = true;
        } else {
            panic!("{image:?}: {} vectors of neither put", got.len());
        }
        if image.is_after("synced") {
            assert_eq!(got, new, "{image:?}");
        }
        let check = store.verify_vectors().unwrap();
        assert!(check.findings.is_empty(), "{image:?}: {:?}", check.findings);
    }
    assert!(seen[0] && seen[2], "{seen:?}");
}

#[test]
fn a_flipped_bit_in_a_row_is_a_corrupt_vector_never_an_absent_one() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let tid = commit(&store, &[Write::Text(CATALOG, TEXT, 1, "one two three")]);
    put(
        &store,
        CATALOG,
        TEXT,
        1,
        tid,
        MODEL,
        &[(0, 3), (4, 7)],
        VectorEncoding::Float32,
    )
    .unwrap();
    let delta = stored::delta_key(CATALOG, TEXT, 1, tid).unwrap();
    for number in 0..2u32 {
        let key = stored::vector_key(&delta, MODEL, number).unwrap();
        let sound = testing::read_vector_frame(&store, &key).unwrap();
        for bit in 0..sound.len() * 8 {
            let mut damaged = sound.clone();
            damaged[bit / 8] ^= 1 << (bit % 8);
            testing::write_vector_frame(&store, &key, Some(&damaged)).unwrap();
            let read = store.vectors(CATALOG, TEXT, 1, tid, MODEL);
            assert!(
                matches!(&read, Err(e) if corrupt(e, 1, tid, number)),
                "passage {number}, bit {bit}: {read:?}"
            );
            let whole = store.vectors_as_of(CATALOG, TEXT, MODEL, Tid::MAX, |_| {});
            assert!(
                matches!(&whole, Err(e) if corrupt(e, 1, tid, number)),
                "passage {number}, bit {bit}: {whole:?}"
            );
        }
        testing::write_vector_frame(&store, &key, Some(&sound)).unwrap();
    }
    assert_eq!(
        store.vectors(CATALOG, TEXT, 1, tid, MODEL).unwrap().len(),
        2
    );

    // A missing row is a corrupt vector too.
    let first = stored::vector_key(&delta, MODEL, 0).unwrap();
    let sound = testing::read_vector_frame(&store, &first).unwrap();
    testing::write_vector_frame(&store, &first, None).unwrap();
    let read = store.vectors(CATALOG, TEXT, 1, tid, MODEL);
    assert!(matches!(&read, Err(e) if corrupt(e, 1, tid, 0)), "{read:?}");
    testing::write_vector_frame(&store, &first, Some(&sound)).unwrap();

    // A frame that passes its checksum with a payload that breaks a rule:
    // a NaN, a negative scale, a length that the dimension does not give.
    let mut nan = vec![1u8];
    nan.extend_from_slice(&1u16.to_le_bytes());
    nan.extend_from_slice(&0u32.to_le_bytes());
    nan.extend_from_slice(&3u32.to_le_bytes());
    nan.extend_from_slice(&f32::NAN.to_le_bytes());
    let mut negative = vec![3u8];
    negative.extend_from_slice(&1u16.to_le_bytes());
    negative.extend_from_slice(&0u32.to_le_bytes());
    negative.extend_from_slice(&3u32.to_le_bytes());
    negative.extend_from_slice(&(-1.0f32).to_le_bytes());
    negative.push(5);
    let mut short = nan.clone();
    short.truncate(short.len() - 1);
    for payload in [nan, negative, short] {
        let frame = encode_frame(KeySpace::Vectors, &first, MAIN_BRANCH, Tid::ZERO, &payload);
        testing::write_vector_frame(&store, &first, Some(&frame)).unwrap();
        let read = store.vectors(CATALOG, TEXT, 1, tid, MODEL);
        assert!(matches!(&read, Err(e) if corrupt(e, 1, tid, 0)), "{read:?}");
    }
    // An encoding that format 6 does not declare is `Format`.
    let mut newer = vec![4u8];
    newer.extend_from_slice(&1u16.to_le_bytes());
    newer.extend_from_slice(&0u32.to_le_bytes());
    newer.extend_from_slice(&3u32.to_le_bytes());
    newer.extend_from_slice(&[0; 4]);
    let frame = encode_frame(KeySpace::Vectors, &first, MAIN_BRANCH, Tid::ZERO, &newer);
    testing::write_vector_frame(&store, &first, Some(&frame)).unwrap();
    let read = store.vectors(CATALOG, TEXT, 1, tid, MODEL);
    assert!(matches!(&read, Err(ZoeError::Format(_))), "{read:?}");
    // `zoe verify` finds each of them.
    let check = store.verify_vectors().unwrap();
    assert_eq!(check.findings.len(), 1, "{:?}", check.findings);
    assert_eq!(check.findings[0].number, Some(0));
    assert_eq!(check.findings[0].rid, Some(1));
}

#[test]
fn a_read_only_store_refuses_a_put_and_a_drop_with_read_only() {
    let dir = testing::fresh_dir("vectors-read-only");
    let tid = {
        let store = Store::open(&dir).unwrap();
        let tid = commit(&store, &[Write::Text(CATALOG, TEXT, 1, "one two")]);
        put(
            &store,
            CATALOG,
            TEXT,
            1,
            tid,
            MODEL,
            &[(0, 3)],
            VectorEncoding::Float32,
        )
        .unwrap();
        store.sync().unwrap();
        tid
    };
    let store = Store::open_read_only(&dir).unwrap();
    let refused = put(
        &store,
        CATALOG,
        TEXT,
        1,
        tid,
        MODEL,
        &[(4, 7)],
        VectorEncoding::Float32,
    );
    assert!(matches!(refused, Err(ZoeError::ReadOnly)), "{refused:?}");
    let dropped = store.vector_drop(CATALOG, &[], &[], None, 10);
    assert!(matches!(dropped, Err(ZoeError::ReadOnly)), "{dropped:?}");
    // The reads work.
    assert_eq!(
        store.vectors(CATALOG, TEXT, 1, tid, MODEL).unwrap().len(),
        1
    );
    assert_eq!(as_of(&store, TEXT, MODEL, Tid::MAX), vec![(1, tid, 1)]);
}

#[test]
fn an_encrypted_store_refuses_a_put_and_an_open_with_the_table() {
    let key = WrappingKey::from_bytes([0x5a; 32]);
    let options = Options {
        encryption_key: Some(key),
        ..Options::default()
    };
    let vfs = MemVfs::new();
    {
        let store = Store::open_full(vfs.clone(), SystemClock, options.clone()).unwrap();
        let tid = commit(&store, &[Write::Text(CATALOG, TEXT, 1, "one two")]);
        let refused = put(
            &store,
            CATALOG,
            TEXT,
            1,
            tid,
            MODEL,
            &[(0, 3)],
            VectorEncoding::Float32,
        );
        assert!(
            matches!(refused, Err(ZoeError::Unsupported(_))),
            "{refused:?}"
        );
        // A refused put reads nothing and creates no table.
        let missing = put(
            &store,
            CATALOG,
            TEXT,
            9,
            tid,
            MODEL,
            &[(0, 3)],
            VectorEncoding::Float32,
        );
        assert!(
            matches!(missing, Err(ZoeError::Unsupported(_))),
            "{missing:?}"
        );
        assert!(!store.has_vectors().unwrap());
        // A drop finds no row.
        assert_eq!(
            store.vector_drop(CATALOG, &[], &[], None, 10).unwrap().rows,
            0
        );
    }
    {
        let store = Store::open_full(vfs.clone(), SystemClock, options.clone()).unwrap();
        assert!(!store.has_vectors().unwrap());
        testing::create_table(&store, stored::VECTORS).unwrap();
    }
    let opened = Store::open_full(vfs.clone(), SystemClock, options);
    assert!(
        matches!(&opened, Err(ZoeError::Format(text))
            if text.contains("vectors") && text.contains("encryption at rest")),
        "{:?}",
        opened.err()
    );
}

#[test]
fn a_put_beyond_the_quota_fails_with_quota_exceeded() {
    let options = Options {
        quota: Some(1),
        ..Options::default()
    };
    let store = Store::open_full(MemVfs::new(), SystemClock, options).unwrap();
    // The empty store holds more than the quota once the walk counted it.
    assert!(store.count_stored_bytes().unwrap() >= 1);
    // The quota comes before any read: no delta is needed.
    let refused = put(
        &store,
        CATALOG,
        TEXT,
        1,
        Tid(1),
        MODEL,
        &[(0, 3)],
        VectorEncoding::Float32,
    );
    assert!(
        matches!(refused, Err(ZoeError::QuotaExceeded { .. })),
        "{refused:?}"
    );
    assert!(!store.has_vectors().unwrap());
}

#[test]
fn vector_drop_removes_the_vectors_of_one_model_and_leaves_the_others() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let t1 = commit(
        &store,
        &[
            Write::Text(CATALOG, TEXT, 1, "one two"),
            Write::Text(CATALOG, TEXT, 2, "three four"),
            Write::Text(CATALOG, TITLE, 1, "a title"),
            Write::Text(OTHER, TEXT, 1, "other one"),
        ],
    );
    let f16 = VectorEncoding::Float16;
    for model in ["a", "b"] {
        put(&store, CATALOG, TEXT, 1, t1, model, &[(0, 3), (4, 7)], f16).unwrap();
        put(&store, CATALOG, TEXT, 2, t1, model, &[(0, 5)], f16).unwrap();
        put(&store, CATALOG, TITLE, 1, t1, model, &[(0, 1), (2, 7)], f16).unwrap();
        put(&store, OTHER, TEXT, 1, t1, model, &[(0, 5)], f16).unwrap();
    }
    let rows = |catalog: Oid, index: &str, rid: i32, model: &str| {
        store.vectors(catalog, index, rid, t1, model).unwrap().len()
    };
    // Calls of 2 rows each, from the start of the range of the catalog to
    // its end.
    let drop_all = |models: &[&str], indexes: &[&str]| {
        let mut after: Option<Vec<u8>> = None;
        let mut removed = 0;
        let mut calls = 0;
        loop {
            let dropped = store
                .vector_drop(CATALOG, models, indexes, after.as_deref(), 2)
                .unwrap();
            assert!(dropped.rows <= 2);
            removed += dropped.rows;
            calls += 1;
            match dropped.last {
                Some(last) => after = Some(last),
                None => return (removed, calls),
            }
        }
    };
    // Keep the model a in both indexes: the rows of b go.
    let (removed, calls) = drop_all(&["a"], &[TEXT, TITLE]);
    assert_eq!(removed, 5);
    assert!(calls >= 3, "{calls}");
    for (index, rid, count) in [(TEXT, 1, 2), (TEXT, 2, 1), (TITLE, 1, 2)] {
        assert_eq!(rows(CATALOG, index, rid, "a"), count);
        assert_eq!(rows(CATALOG, index, rid, "b"), 0);
    }
    // The other catalog keeps its rows.
    assert_eq!(rows(OTHER, TEXT, 1, "a"), 1);
    assert_eq!(rows(OTHER, TEXT, 1, "b"), 1);
    // Keep the index `SearchableText` only.
    assert_eq!(drop_all(&["a"], &[TEXT]).0, 2);
    assert_eq!(rows(CATALOG, TITLE, 1, "a"), 0);
    assert_eq!(rows(CATALOG, TEXT, 1, "a"), 2);
    // Empty lists remove every row of the catalog.
    assert_eq!(drop_all(&[], &[]).0, 3);
    assert_eq!(rows(CATALOG, TEXT, 1, "a"), 0);
    assert_eq!(rows(OTHER, TEXT, 1, "a"), 1);
    // A limit of 0 is refused.
    assert!(matches!(
        store.vector_drop(CATALOG, &[], &[], None, 0),
        Err(ZoeError::InvalidVector(_))
    ));
    let check = store.verify_vectors().unwrap();
    assert!(check.findings.is_empty(), "{:?}", check.findings);
    assert_eq!(check.totals.len(), 2);
}
