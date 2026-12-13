//! The invariants of the prototype of the passages: a vector is read only
//! under its own key, and a read as of a tid never gives a vector of a
//! text that is not live at that tid.

use zoe_core::{Oid, Options, PassageVector, Store, Tid, ZoeError};
use zoe_vectors::follow::Follower;
use zoe_vectors::policy::Policy;
use zoe_vectors::provider::{Provider, Stub};

const INDEX: &str = "SearchableText";

fn store() -> (tempfile_dir::Dir, Store) {
    let dir = tempfile_dir::Dir::new();
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    let store = Store::open_with(dir.path(), options).expect("opens");
    (dir, store)
}

/// A scratch folder under the target directory, removed at the drop.
mod tempfile_dir {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    pub struct Dir(PathBuf);

    static NEXT: AtomicU64 = AtomicU64::new(0);

    impl Dir {
        pub fn new() -> Self {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("zoe-vectors-{}-{n}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            Self(path)
        }

        pub fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

/// Commit the texts `texts` of `catalog`, `None` for an unindex. Return
/// the tid.
fn commit(store: &Store, catalog: Oid, texts: &[(i32, Option<&str>)]) -> Tid {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").expect("begins");
    for (rid, text) in texts {
        match text {
            Some(text) => txn.text_set(catalog, INDEX, *rid, "", text, before),
            None => txn.text_unindex(catalog, INDEX, *rid, before),
        }
        .expect("stages");
    }
    txn.vote().expect("votes");
    txn.finish().expect("finishes")
}

fn passage(end: u32, seed: f32) -> PassageVector {
    PassageVector {
        start: 0,
        end,
        vector: vec![seed, 1.0, 2.0],
    }
}

#[test]
fn a_read_as_of_a_tid_gives_only_the_vectors_of_the_live_text() {
    let (_dir, store) = store();
    let catalog = Oid(7);
    let t1 = commit(
        &store,
        catalog,
        &[(1, Some("first text")), (2, Some("other"))],
    );
    store
        .vector_put(catalog, INDEX, 1, t1, "m", &[passage(5, 1.0)])
        .expect("puts");
    let t2 = commit(&store, catalog, &[(1, Some("second text"))]);
    // The text of t2 has no vector yet: a read at the last tid sees it as
    // pending, never the vectors of t1.
    let mut seen = Vec::new();
    let now = store
        .vectors_as_of(catalog, INDEX, "m", Tid::MAX, |rid, tid, rows| {
            seen.push((rid, tid, rows.len()))
        })
        .expect("reads");
    assert!(seen.is_empty());
    assert_eq!((now.live, now.with_vectors, now.pending), (2, 0, 2));
    // At t2 the text of t1 is live, and its vectors read.
    let mut seen = Vec::new();
    let then = store
        .vectors_as_of(catalog, INDEX, "m", t2, |rid, tid, rows| {
            seen.push((rid, tid, rows.len()))
        })
        .expect("reads");
    assert_eq!(seen, vec![(1, t1, 1)]);
    assert_eq!((then.live, then.with_vectors, then.pending), (2, 1, 1));
    // Another model reads nothing.
    let other = store
        .vectors_as_of(catalog, INDEX, "n", t2, |_, _, _| panic!("no row"))
        .expect("reads");
    assert_eq!(other.with_vectors, 0);
    // An unindex at t3 ends the live text: no vector of rid 1 after it.
    store
        .vector_put(catalog, INDEX, 1, t2, "m", &[passage(6, 2.0)])
        .expect("puts");
    let t3 = commit(&store, catalog, &[(1, None)]);
    let after = store
        .vectors_as_of(catalog, INDEX, "m", Tid(t3.0 + 1), |rid, _, _| {
            assert_ne!(rid, 1)
        })
        .expect("reads");
    assert_eq!(after.live, 1);
}

#[test]
fn a_put_checks_its_delta_and_its_offsets() {
    let (_dir, store) = store();
    let catalog = Oid(7);
    let t1 = commit(&store, catalog, &[(1, Some("abc")), (2, None)]);
    let missing = store.vector_put(catalog, INDEX, 1, Tid(t1.0 - 1), "m", &[passage(1, 0.0)]);
    assert!(matches!(missing, Err(ZoeError::NoDelta)), "{missing:?}");
    let outside = store.vector_put(catalog, INDEX, 1, t1, "m", &[passage(4, 0.0)]);
    assert!(
        matches!(outside, Err(ZoeError::InvalidVector(_))),
        "{outside:?}"
    );
    let dims = store.vector_put(
        catalog,
        INDEX,
        1,
        t1,
        "m",
        &[
            passage(1, 0.0),
            PassageVector {
                start: 0,
                end: 1,
                vector: vec![1.0],
            },
        ],
    );
    assert!(matches!(dims, Err(ZoeError::InvalidVector(_))), "{dims:?}");
    // A put replaces the passages of its model: fewer passages leave none
    // behind.
    store
        .vector_put(
            catalog,
            INDEX,
            1,
            t1,
            "m",
            &[passage(1, 0.0), passage(2, 0.0)],
        )
        .expect("puts");
    store
        .vector_put(catalog, INDEX, 1, t1, "m", &[passage(3, 0.0)])
        .expect("puts");
    let rows = store.vectors_of(catalog, INDEX, 1, t1, "m").expect("reads");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].passage.end, 3);
}

#[test]
fn pack_removes_the_vectors_of_the_deltas_that_it_removes() {
    let (_dir, store) = store();
    let catalog = Oid(7);
    let t1 = commit(&store, catalog, &[(1, Some("old text"))]);
    store
        .vector_put(catalog, INDEX, 1, t1, "m", &[passage(3, 0.0)])
        .expect("puts");
    let t2 = commit(&store, catalog, &[(1, Some("new text"))]);
    store
        .vector_put(catalog, INDEX, 1, t2, "m", &[passage(3, 1.0)])
        .expect("puts");
    let _ = commit(&store, catalog, &[(2, Some("third"))]);
    store.pack(Tid(store.last_transaction().0)).expect("packs");
    assert!(
        store
            .vectors_of(catalog, INDEX, 1, t1, "m")
            .expect("reads")
            .is_empty()
    );
    assert_eq!(
        store
            .vectors_of(catalog, INDEX, 1, t2, "m")
            .expect("reads")
            .len(),
        1
    );
}

#[test]
fn the_follower_embeds_the_live_texts_and_keeps_its_position() {
    let (_dir, store) = store();
    let catalog = Oid(7);
    let stub = Stub::new(8);
    let type_of = |rid: i32| Some(if rid == 3 { "Image" } else { "Document" }.to_owned());
    let mut policy = Policy::new(stub.model());
    policy.types.insert("Image".to_owned(), None);
    let long = "word ".repeat(600);
    commit(
        &store,
        catalog,
        &[
            (1, Some("short")),
            (2, Some(long.as_str())),
            (3, Some("pic")),
        ],
    );
    let t2 = commit(&store, catalog, &[(1, Some("short, edited"))]);
    let mut follower =
        Follower::start(&store, catalog, policy.clone(), &stub, &type_of).expect("starts");
    let step = follower.step(store.last_transaction()).expect("steps");
    assert_eq!(step.texts, 2, "{step:?}");
    assert_eq!(step.skipped, 1, "the type Image gives no passage");
    assert!(step.passages >= 4, "the long text gives several passages");
    // The text of t2 has vectors, the replaced text of rid 1 none.
    assert_eq!(
        store
            .vectors_of(catalog, INDEX, 1, t2, "stub-8")
            .expect("reads")
            .len(),
        1
    );
    let counts = store
        .vectors_as_of(catalog, INDEX, "stub-8", Tid::MAX, |_, _, _| {})
        .expect("reads");
    assert_eq!(
        (counts.live, counts.with_vectors, counts.pending),
        (3, 2, 1)
    );
    // A new follower takes the stored position and does nothing more.
    drop(follower);
    let mut again = Follower::start(&store, catalog, policy, &stub, &type_of).expect("starts");
    assert_eq!(again.position(), store.last_transaction());
    let t3 = commit(&store, catalog, &[(2, Some("now short"))]);
    let step = again.step(t3).expect("steps");
    assert_eq!((step.texts, step.passages), (1, 1));
}
