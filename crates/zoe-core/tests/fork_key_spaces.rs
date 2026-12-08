//! Acceptance test of the key spaces without history and of the text
//! deltas on a fork (ADR 0063, sections 4 and 5).
//!
//! - A sequence of a fork gives the larger end of the overlay and of the
//!   base, so it never gives a value that the base gave.
//! - A durable namespace reads through to the base until the first commit
//!   of the fork that writes it. That commit copies the namespace whole
//!   into the overlay. A durable namespace that the base wrote after the
//!   fork tid fails its reads, and a write of the fork to it, with `Fork`.
//! - An ephemeral namespace reads through to the base, with the expiries
//!   of its rows, until the first write of the fork. That write copies the
//!   namespace and writes the ephemeral marker, which no read and no
//!   sweep gives. An expired key of the base stays absent.
//! - The text deltas read as of the fork tid.
//! - A fork keeps no derivation: a read finds no value, of the overlay or
//!   of the base, and each write of a derivation fails with `Fork`.
//! - A write and a delete on the fork read back and leave the base
//!   unchanged. The hash of every file of the base does not change.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use zoe_core::testing::format::fork;
use zoe_core::testing::{self, ManualClock, commit};
use zoe_core::vfs::MemVfs;
use zoe_core::{Flavour, Oid, Options, Store, Tid, ZoeError};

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

/// Commit the namespace writes of `writes` in one transaction: a value,
/// or `None` for a delete. Return the tid.
fn kv(store: &Store, flavour: Flavour, name: &str, writes: &[(&[u8], Option<&[u8]>)]) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for &(key, value) in writes {
        match value {
            Some(value) => txn.kv_set(flavour, name, key, value, None).unwrap(),
            None => txn.kv_delete(flavour, name, key).unwrap(),
        }
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Return every pair of the namespace `name` of `flavour`.
fn scan(store: &Store, flavour: Flavour, name: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    loop {
        let start = out.last().map(|(key, _)| {
            let mut next = key.clone();
            next.push(0);
            next
        });
        let page = store
            .kv_scan(flavour, name, start.as_deref(), None, 1000)
            .unwrap();
        if page.is_empty() {
            return out;
        }
        out.extend(page);
    }
}

#[test]
fn a_sequence_of_a_fork_gives_no_value_that_the_base_gave() {
    let root = testing::fresh_dir("fork-sequences");
    let base_dir = root.join("base");
    let given: Vec<u64> = {
        let store = Store::open(&base_dir).unwrap();
        let oid = store.new_oid().unwrap();
        commit(&store, oid, Tid::ZERO, b"x");
        (0..5)
            .map(|_| store.sequence("ids").next().unwrap())
            .collect()
    };
    let end = Store::open_read_only(&base_dir)
        .unwrap()
        .sequence_end("ids")
        .unwrap()
        .unwrap();
    let before = files(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    // A read gives the end of the base.
    assert_eq!(store.sequence_end("ids").unwrap(), Some(end));
    assert_eq!(store.sequence_names().unwrap(), ["ids"]);
    let mine: Vec<u64> = (0..300)
        .map(|_| store.sequence("ids").next().unwrap())
        .collect();
    assert!(mine.iter().all(|value| !given.contains(value)));
    assert!(mine.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(mine[0] >= end);
    // A sequence that only the fork has starts at 1.
    assert_eq!(store.sequence("other").next().unwrap(), 1);
    drop(store);
    // The fork keeps its end after a reopen, and the base keeps its own.
    let store = Store::open(root.join("fork")).unwrap();
    assert!(store.sequence("ids").next().unwrap() > *mine.last().unwrap());
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    let base = Store::open_read_only(&base_dir).unwrap();
    assert_eq!(base.sequence_end("ids").unwrap(), Some(end));
    assert_eq!(base.sequence_end("other").unwrap(), None);
}

#[test]
fn a_durable_namespace_reads_through_until_the_fork_writes_it() {
    let root = testing::fresh_dir("fork-durable");
    let base_dir = root.join("base");
    let generation = {
        let store = Store::open(&base_dir).unwrap();
        kv(
            &store,
            Flavour::Durable,
            "registry",
            &[(b"a", Some(b"1")), (b"b", Some(b"2")), (b"c", Some(b"3"))],
        );
        kv(&store, Flavour::Durable, "other", &[(b"x", Some(b"9"))])
    };
    let base_registry = {
        let store = Store::open_read_only(&base_dir).unwrap();
        scan(&store, Flavour::Durable, "registry")
    };
    let before = files(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    // Before a write, the fork reads the base.
    assert_eq!(scan(&store, Flavour::Durable, "registry"), base_registry);
    assert_eq!(
        store.kv_get(Flavour::Durable, "other", b"x").unwrap(),
        Some(b"9".to_vec())
    );
    assert_eq!(store.kv_generation("other").unwrap(), generation);
    // A write and a delete copy the namespace, then change it.
    let tid = kv(
        &store,
        Flavour::Durable,
        "registry",
        &[(b"b", None), (b"d", Some(b"4"))],
    );
    assert_eq!(
        scan(&store, Flavour::Durable, "registry"),
        [
            (b"a".to_vec(), b"1".to_vec()),
            (b"c".to_vec(), b"3".to_vec()),
            (b"d".to_vec(), b"4".to_vec()),
        ]
    );
    // A deleted key of a copied namespace does not fall through.
    assert_eq!(
        store.kv_get(Flavour::Durable, "registry", b"b").unwrap(),
        None
    );
    assert_eq!(store.kv_generation("registry").unwrap(), tid);
    // The other namespace still reads through.
    assert_eq!(
        store.kv_get(Flavour::Durable, "other", b"x").unwrap(),
        Some(b"9".to_vec())
    );
    drop(store);
    let store = Store::open(root.join("fork")).unwrap();
    assert_eq!(
        store.kv_get(Flavour::Durable, "registry", b"b").unwrap(),
        None
    );
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    let base = Store::open_read_only(&base_dir).unwrap();
    assert_eq!(scan(&base, Flavour::Durable, "registry"), base_registry);
}

#[test]
fn a_durable_namespace_that_the_base_wrote_after_the_fork_tid_fails_its_reads() {
    let root = testing::fresh_dir("fork-durable-later");
    let base_dir = root.join("base");
    let at = {
        let store = Store::open(&base_dir).unwrap();
        let at = kv(&store, Flavour::Durable, "registry", &[(b"a", Some(b"1"))]);
        kv(&store, Flavour::Durable, "stable", &[(b"s", Some(b"1"))]);
        let tid = kv(&store, Flavour::Durable, "registry", &[(b"a", Some(b"2"))]);
        assert!(tid > at);
        at
    };
    // A fork before the later write of `registry` and after the write of
    // `stable`: the fork tid is the tid of `stable`.
    let stable = Store::open_read_only(&base_dir)
        .unwrap()
        .kv_generation("stable")
        .unwrap();
    assert!(stable > at);
    Store::create_fork(&base_dir, root.join("fork"), Some(stable), None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    for result in [
        store.kv_get(Flavour::Durable, "registry", b"a").map(drop),
        store
            .kv_scan(Flavour::Durable, "registry", None, None, 10)
            .map(drop),
        store.kv_generation("registry").map(drop),
    ] {
        match result {
            Err(ZoeError::Fork(text)) => assert!(text.contains("registry"), "{text}"),
            other => panic!("{other:?}"),
        }
    }
    // A write of the fork to it fails with `Fork` too, at the call or at
    // the commit.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let written = txn
        .kv_set(Flavour::Durable, "registry", b"a", b"3", None)
        .and_then(|()| txn.vote())
        .and_then(|()| txn.finish().map(drop));
    assert!(matches!(written, Err(ZoeError::Fork(_))), "{written:?}");
    assert!(matches!(
        store.kv_get(Flavour::Durable, "registry", b"a"),
        Err(ZoeError::Fork(_))
    ));
    // A namespace that the base did not write after the fork tid reads.
    assert_eq!(
        store.kv_get(Flavour::Durable, "stable", b"s").unwrap(),
        Some(b"1".to_vec())
    );
}

#[test]
fn an_ephemeral_namespace_reads_through_and_its_copy_keeps_the_expiries() {
    let clock = ManualClock::new();
    let base = Store::open_full(MemVfs::new(), clock.clone(), Options::default()).unwrap();
    let mut txn = base.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Ephemeral,
        "locks",
        b"long",
        b"1",
        Some(Duration::from_secs(3600)),
    )
    .unwrap();
    txn.kv_set(
        Flavour::Ephemeral,
        "locks",
        b"short",
        b"2",
        Some(Duration::from_secs(1)),
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    clock.advance(Duration::from_secs(5));
    let store = base
        .fork_in(MemVfs::new(), clock.clone(), Options::default())
        .unwrap();
    // The expired key of the base stays absent through the fork.
    assert_eq!(
        store.kv_get(Flavour::Ephemeral, "locks", b"short").unwrap(),
        None
    );
    assert_eq!(
        store.kv_get(Flavour::Ephemeral, "locks", b"long").unwrap(),
        Some(b"1".to_vec())
    );
    assert_eq!(
        scan(&store, Flavour::Ephemeral, "locks"),
        [(b"long".to_vec(), b"1".to_vec())]
    );
    // A write copies the namespace with its expiries and the marker.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Ephemeral,
        "locks",
        b"new",
        b"3",
        Some(Duration::from_secs(60)),
    )
    .unwrap();
    txn.kv_delete(Flavour::Ephemeral, "locks", b"long").unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    assert_eq!(
        scan(&store, Flavour::Ephemeral, "locks"),
        [(b"new".to_vec(), b"3".to_vec())]
    );
    assert_eq!(
        store.kv_get(Flavour::Ephemeral, "locks", b"short").unwrap(),
        None
    );
    assert_eq!(
        store.kv_get(Flavour::Ephemeral, "locks", b"long").unwrap(),
        None
    );
    // The marker is a row of the overlay with the empty key.
    let marker = fork::marker_key(b"locks");
    let frame = testing::read_kv_frame(&store, Flavour::Ephemeral, &marker).unwrap();
    assert_eq!(frame[4..8], store.fork_info().unwrap().branch.to_le_bytes());
    // The base keeps its rows and gets no marker.
    assert_eq!(
        scan(&base, Flavour::Ephemeral, "locks"),
        [(b"long".to_vec(), b"1".to_vec())]
    );
    assert!(testing::read_kv_frame(&base, Flavour::Ephemeral, &marker).is_err());
    // A sweep removes the expired copies and never the marker.
    clock.advance(Duration::from_secs(3600));
    store.sweep(1000).unwrap();
    assert!(testing::read_kv_frame(&store, Flavour::Ephemeral, &marker).is_ok());
    assert!(scan(&store, Flavour::Ephemeral, "locks").is_empty());
    assert_eq!(
        store.kv_get(Flavour::Ephemeral, "locks", b"new").unwrap(),
        None
    );
}

#[test]
fn the_text_deltas_read_through_the_fork_as_of_the_fork_tid() {
    let root = testing::fresh_dir("fork-text");
    let base_dir = root.join("base");
    let catalog = Oid(1);
    let (first, second) = {
        let store = Store::open(&base_dir).unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.text_set(catalog, "Title", 1, "en", "the first title", Tid::ZERO)
            .unwrap();
        txn.text_set(catalog, "Title", 2, "en", "another title", Tid::ZERO)
            .unwrap();
        txn.vote().unwrap();
        let first = txn.finish().unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.text_set(
            catalog,
            "Title",
            1,
            "en",
            "the second title",
            Tid(first.0 + 1),
        )
        .unwrap();
        txn.vote().unwrap();
        (first, txn.finish().unwrap())
    };
    let before = files(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), Some(first), None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    let text = |store: &Store, rid| {
        store
            .text_before(catalog, "Title", rid, Tid::MAX)
            .unwrap()
            .map(|live| live.text)
    };
    assert_eq!(text(&store, 1).as_deref(), Some("the first title"));
    assert_eq!(text(&store, 2).as_deref(), Some("another title"));
    let changes: Vec<Tid> = store
        .text_changed(Tid::ZERO, Tid::MAX)
        .unwrap()
        .into_iter()
        .map(|change| change.tid)
        .collect();
    assert_eq!(changes, [first, first]);
    // A delta and an unindex of the fork read back.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_set(
        catalog,
        "Title",
        2,
        "en",
        "a title of the fork",
        Tid(first.0 + 1),
    )
    .unwrap();
    txn.text_unindex(catalog, "Title", 1, Tid(first.0 + 1))
        .unwrap();
    txn.vote().unwrap();
    let mine = txn.finish().unwrap();
    assert!(mine > first);
    assert_eq!(text(&store, 2).as_deref(), Some("a title of the fork"));
    assert_eq!(text(&store, 1), None);
    assert_eq!(
        store
            .text_before(catalog, "Title", 1, mine)
            .unwrap()
            .map(|live| live.text)
            .as_deref(),
        Some("the first title")
    );
    let changes: Vec<Tid> = store
        .text_changed(Tid::ZERO, Tid::MAX)
        .unwrap()
        .into_iter()
        .map(|change| change.tid)
        .collect();
    assert_eq!(changes, [first, first, mine, mine]);
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    let base = Store::open_read_only(&base_dir).unwrap();
    assert_eq!(text(&base, 1).as_deref(), Some("the second title"));
    assert_eq!(text(&base, 2).as_deref(), Some("another title"));
    let changes: Vec<Tid> = base
        .text_changed(Tid::ZERO, Tid::MAX)
        .unwrap()
        .into_iter()
        .map(|change| change.tid)
        .collect();
    assert_eq!(changes, [first, first, second]);
}

#[test]
fn a_fork_keeps_no_derivation_and_refuses_each_write_of_one() {
    let root = testing::fresh_dir("fork-derivations");
    let base_dir = root.join("base");
    let (oid, tid) = {
        let store = Store::open(&base_dir).unwrap();
        let oid = store.new_oid().unwrap();
        let tid = commit(&store, oid, Tid::ZERO, b"x");
        store
            .derivation_put(oid, tid, "preview", "small", b"a value", None)
            .unwrap();
        store.sync().unwrap();
        (oid, tid)
    };
    let before = files(&base_dir);
    Store::create_fork(&base_dir, root.join("fork"), None, None).unwrap();
    let store = Store::open(root.join("fork")).unwrap();
    // A read finds no value, of the base or of the overlay.
    assert_eq!(
        store.derivation_get(oid, tid, "preview", "small").unwrap(),
        None
    );
    assert!(store.derivation_list(oid, "preview").unwrap().is_empty());
    // Each write fails with `Fork`, also for a record of the overlay.
    let mine = commit(&store, oid, tid, b"y");
    for result in [
        store.derivation_put(oid, mine, "preview", "small", b"another", None),
        store.derivation_delete(oid, tid, "preview", "small"),
        store.derivation_drop("preview", 10).map(drop),
    ] {
        assert!(matches!(result, Err(ZoeError::Fork(_))), "{result:?}");
    }
    assert!(!store.has_derivations().unwrap());
    drop(store);
    assert!(files(&base_dir) == before, "a byte of the base changed");
    let base = Store::open_read_only(&base_dir).unwrap();
    assert_eq!(
        base.derivation_get(oid, tid, "preview", "small")
            .unwrap()
            .as_deref(),
        Some(&b"a value"[..])
    );
}
