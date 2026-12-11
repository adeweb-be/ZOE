//! Acceptance test of the migration tool (ADR 0060, section 2; ADR 0067,
//! section 2; N19).
//!
//! A store of `ZOE format 3` fails to open with `Format`, and the message
//! names `zoe migrate`. `Store::migrate`, the work of `zoe migrate`, opens
//! it with the rules of format 3, folds its write-ahead log, then writes
//! the row `format` and creates the tables `text_deltas` and `text_txn` in
//! one backend write with a sync. The moved store opens with every record,
//! transaction row, blob record, sequence and namespace row of the
//! original, and with no delta. A second run changes nothing. Another
//! format is refused with `Format`. A crash during the tool leaves a store
//! of format 3 or of the format of this build, never a mix.
//!
//! A store of `ZOE format 4` fails every kind of open with `Format`, and
//! the message names `zoe migrate`. The tool folds its log with the rules
//! of format 4, then writes the row `format` with `ZOE format 5` in one
//! backend write with a sync. The moved store reads each record,
//! transaction row, blob record, sequence, namespace row and text delta as
//! before. A second run writes nothing. A crash during the tool leaves a
//! store of format 4 or of format 5. An entry of the log with an op of
//! format 5 fails the tool with `Format`, and the store keeps format 4.
//!
//! The test makes a store of format 3 with the test hook
//! `zoe_core::testing::write_previous_format`, which removes the tables of
//! the deltas and writes the name of format 3, and a store of format 4
//! with `zoe_core::testing::write_meta`, which writes the name of format
//! 4.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use redb::StorageBackend;
use zoe_core::testing::format::{FORMAT_4_NAME, KeySpace, MAIN_BRANCH, encode_frame, outbox};
use zoe_core::testing::{self, commit, new_oid};
use zoe_core::vfs::MemVfs;
use zoe_core::{
    Flavour, Migrated, Oid, Options, Store, StoredFormat, SystemClock, TextChange, Tid, TxnInfo,
    WriteLog, ZoeError,
};

const PICKLE: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00datag\x01s.";

const OTHER: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x05\x00\x00\x00otherg\x01s.";

/// What a store of format 3 holds before the move.
struct Original {
    records: Vec<(Oid, Tid, Vec<u8>)>,
    blob: (Oid, Tid),
    tids: Vec<Tid>,
    sequence: u64,
}

/// A write-ahead log that keeps its commits until the close.
fn held() -> Options {
    Options {
        write_log: WriteLog {
            fold_bytes: 1 << 40,
            fold_age: std::time::Duration::from_secs(3600),
            backlog_bytes: 1 << 41,
            ..WriteLog::default()
        },
        ..Options::default()
    }
}

/// Write records, a blob, a sequence and namespace rows into a new store in
/// `vfs`, make it a store of format 3 and close it.
fn format_3(vfs: &MemVfs) -> Original {
    let store = Store::open_full(vfs.clone(), SystemClock, held()).unwrap();
    let a = new_oid(&store);
    let b = new_oid(&store);
    let t1 = commit(&store, a, Tid::ZERO, PICKLE);
    let t2 = commit(&store, b, Tid::ZERO, OTHER);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of a blob").unwrap();
    let mut txn = store.tpc_begin(b"user", b"blob", b"").unwrap();
    txn.store_blob(b, t2, PICKLE, file).unwrap();
    txn.vote().unwrap();
    let t3 = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"title", b"site", None)
        .unwrap();
    txn.vote().unwrap();
    let t4 = txn.finish().unwrap();
    let sequence = store.sequence("intids").next().unwrap();
    testing::write_previous_format(&store).unwrap();
    // A commit after the change of the name goes through the log. The
    // close folds it.
    let t5 = commit(&store, a, t1, OTHER);
    assert!(store.backlog_bytes() > 0);
    drop(store);
    Original {
        records: vec![
            (a, t1, PICKLE.to_vec()),
            (b, t2, OTHER.to_vec()),
            (b, t3, PICKLE.to_vec()),
            (a, t5, OTHER.to_vec()),
        ],
        blob: (b, t3),
        tids: vec![t1, t2, t3, t4, t5],
        sequence,
    }
}

/// Check that `store` holds everything of `original` and no delta.
fn check(store: &Store, original: &Original) {
    for (oid, tid, data) in &original.records {
        let record = store.load_serial(*oid, *tid).unwrap();
        assert_eq!(&record, data);
    }
    let (oid, tid) = original.blob;
    let mut blob = Vec::new();
    store
        .open_blob(oid, tid)
        .unwrap()
        .read_to_end(&mut blob)
        .unwrap();
    assert_eq!(blob, b"the bytes of a blob");
    let tids: Vec<Tid> = store
        .iterator(None, None)
        .unwrap()
        .map(|txn| txn.unwrap().tid)
        .collect();
    assert_eq!(tids, original.tids);
    assert_eq!(
        store
            .kv_get(Flavour::Durable, "registry", b"title")
            .unwrap()
            .as_deref(),
        Some(&b"site"[..])
    );
    assert!(store.sequence("intids").next().unwrap() > original.sequence);
    assert_eq!(store.object_count(), Some(2));
    assert!(store.text_changed(Tid::ZERO, Tid::MAX).unwrap().is_empty());
    assert_eq!(
        store.text_before(Oid(1), "Title", 1, Tid::MAX).unwrap(),
        None
    );
    let checked = store.verify_text().unwrap();
    assert!(checked.findings.is_empty(), "{checked:?}");
    assert_eq!(checked.text_deltas + checked.clear_deltas, 0);
}

/// Tell if `error` is the refusal of a store of format 3.
fn refused_format_3(error: &ZoeError) -> bool {
    matches!(error, ZoeError::Format(text) if text.contains("ZOE format 3") && text.contains("zoe migrate"))
}

#[test]
fn a_store_of_format_3_is_refused_and_moves_with_the_tool() {
    let vfs = MemVfs::new();
    let original = format_3(&vfs);
    match Store::open_vfs(vfs.clone()) {
        Err(error) => assert!(refused_format_3(&error), "{error}"),
        Ok(_) => panic!("a store of format 3 opened"),
    }
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    let store = Store::open_vfs(vfs.clone()).unwrap();
    check(&store, &original);
    // The moved store takes deltas.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_set(
        Oid(1),
        "Title",
        1,
        "en",
        "a title",
        Tid(store.last_transaction().0 + 1),
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    drop(store);

    // A second run changes nothing.
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Current
    );
    let store = Store::open_vfs(vfs).unwrap();
    assert_eq!(
        store
            .text_before(Oid(1), "Title", 1, Tid::MAX)
            .unwrap()
            .map(|live| live.text),
        Some("a title".to_owned())
    );
}

#[test]
fn a_read_only_open_of_a_store_of_format_3_is_refused_and_names_the_tool() {
    let dir = testing::fresh_dir("format-3-read-only");
    {
        let store = Store::open(&dir).unwrap();
        let oid = new_oid(&store);
        commit(&store, oid, Tid::ZERO, PICKLE);
        testing::write_previous_format(&store).unwrap();
    }
    match Store::open_read_only_repairing(&dir, Options::default()) {
        Err(error) => assert!(refused_format_3(&error), "{error}"),
        Ok(_) => panic!("a store of format 3 opened"),
    }
    assert_eq!(Store::migrate(&dir).unwrap(), Migrated::Moved);
    assert_eq!(Store::migrate(&dir).unwrap(), Migrated::Current);
    let store = Store::open_read_only_repairing(&dir, Options::default()).unwrap();
    assert_eq!(store.object_count(), Some(1));
}

#[test]
fn another_format_is_refused_and_gets_no_write() {
    let vfs = MemVfs::new();
    {
        let store = Store::open_vfs(vfs.clone()).unwrap();
        let oid = new_oid(&store);
        commit(&store, oid, Tid::ZERO, PICKLE);
        testing::write_meta(&store, "format", b"ZOE format 2").unwrap();
    }
    match Store::migrate_in(vfs.clone(), SystemClock) {
        Err(ZoeError::Format(text)) => assert!(text.contains("ZOE format 2"), "{text}"),
        other => panic!("{other:?}"),
    }
    // The store keeps its name: a second run refuses it the same way.
    assert!(matches!(
        Store::migrate_in(vfs, SystemClock),
        Err(ZoeError::Format(_))
    ));
    // A directory without a store gets nothing.
    let dir = testing::fresh_dir("no-store");
    assert!(Store::migrate(&dir).is_err());
    assert!(!Store::exists(&dir));
}

#[test]
fn a_crash_during_the_tool_leaves_a_store_of_format_3_or_of_format_4() {
    let vfs = MemVfs::new();
    let original = format_3(&vfs);
    vfs.mark("migrating");
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    vfs.mark("moved");
    let images = vfs.crash_images();
    let (mut old, mut new) = (0, 0);
    for image in images.iter().filter(|image| image.is_after("migrating")) {
        match Store::open_vfs(image.vfs()) {
            Ok(store) => {
                new += 1;
                check(&store, &original);
            }
            Err(error) => {
                assert!(refused_format_3(&error), "{image:?}: {error}");
                assert!(!image.is_after("moved"), "{image:?}");
                old += 1;
                // The tool runs again on such a store.
                let moved = image.vfs();
                assert_eq!(
                    Store::migrate_in(moved.clone(), SystemClock).unwrap(),
                    Migrated::Moved,
                    "{image:?}"
                );
                check(&Store::open_vfs(moved).unwrap(), &original);
            }
        }
    }
    assert!(old > 0 && new > 0, "{old} {new}");
}

#[test]
fn a_store_of_format_3_whose_log_holds_commits_moves_with_the_tool() {
    let vfs = MemVfs::new();
    let store = Store::open_full(vfs.clone(), SystemClock, held()).unwrap();
    let a = new_oid(&store);
    let t1 = commit(&store, a, Tid::ZERO, PICKLE);
    testing::write_previous_format(&store).unwrap();
    let t2 = commit(&store, a, t1, OTHER);
    assert!(store.backlog_bytes() > 0);
    // A crash: the log holds the last commit, and no close folds it.
    let image = vfs.crash_now(|_| 0);
    drop(store);
    assert_eq!(
        Store::migrate_in(image.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    let store = Store::open_vfs(image).unwrap();
    assert_eq!(store.load(a).unwrap(), (OTHER.to_vec(), t2));
    assert_eq!(store.load_serial(a, t1).unwrap(), PICKLE);
    let tids: Vec<Tid> = store
        .iterator(None, None)
        .unwrap()
        .map(|txn| txn.unwrap().tid)
        .collect();
    assert_eq!(tids, [t1, t2]);
    let checked = store.verify_text().unwrap();
    assert!(checked.findings.is_empty(), "{checked:?}");
}

/// What a store of format 4 holds before the move.
struct Original4 {
    /// Each record, with its pickle.
    records: Vec<(Oid, Tid, Vec<u8>)>,
    /// The current record of each oid.
    current: Vec<(Oid, Vec<u8>, Tid)>,
    /// The blob record.
    blob: (Oid, Tid),
    /// The transactions, as the iterator gives them.
    txns: Vec<TxnInfo>,
    /// The deltas, as `text_changed` gives them.
    deltas: Vec<TextChange>,
    /// The last value of the sequence.
    sequence: u64,
}

/// Write records, a blob, a sequence, durable and ephemeral namespace rows
/// and a text delta into a new store in `vfs`, then make it a store of
/// format 4. With `close`, the close folds the log, and the call gives
/// `vfs` back. Else it gives the image of a crash, whose log holds the
/// last commit.
fn format_4(vfs: &MemVfs, close: bool) -> (Original4, MemVfs) {
    let store = Store::open_full(vfs.clone(), SystemClock, held()).unwrap();
    let a = new_oid(&store);
    let b = new_oid(&store);
    let t1 = commit(&store, a, Tid::ZERO, PICKLE);
    let t2 = commit(&store, b, Tid::ZERO, OTHER);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of a blob").unwrap();
    let mut txn = store.tpc_begin(b"user", b"blob", b"ext").unwrap();
    txn.store_blob(b, t2, PICKLE, file).unwrap();
    txn.vote().unwrap();
    let t3 = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"namespaces", b"").unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"title", b"site", None)
        .unwrap();
    txn.kv_set(
        Flavour::Ephemeral,
        "sessions",
        b"token",
        b"value",
        Some(Duration::from_secs(3600)),
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"delta", b"").unwrap();
    let before = Tid(store.last_transaction().0 + 1);
    txn.text_set(Oid(1), "Title", 1, "en", "a title", before)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    let sequence = store.sequence("intids").next().unwrap();
    testing::write_meta(&store, "format", FORMAT_4_NAME).unwrap();
    // A commit after the change of the name goes through the log.
    let t6 = commit(&store, a, t1, OTHER);
    assert!(store.backlog_bytes() > 0);
    let txns: Vec<TxnInfo> = store
        .iterator(None, None)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let deltas = store.text_changed(Tid::ZERO, Tid::MAX).unwrap();
    assert_eq!(deltas.len(), 1);
    let image = if close {
        drop(store);
        vfs.clone()
    } else {
        let image = vfs.crash_now(|_| 0);
        drop(store);
        image
    };
    let original = Original4 {
        records: vec![
            (a, t1, PICKLE.to_vec()),
            (b, t2, OTHER.to_vec()),
            (b, t3, PICKLE.to_vec()),
            (a, t6, OTHER.to_vec()),
        ],
        current: vec![(a, OTHER.to_vec(), t6), (b, PICKLE.to_vec(), t3)],
        blob: (b, t3),
        txns,
        deltas,
        sequence,
    };
    (original, image)
}

/// Check that `store` holds everything of `original`, and the format of
/// this build with no declaration.
fn check_4(store: &Store, original: &Original4) {
    for (oid, tid, data) in &original.records {
        assert_eq!(&store.load_serial(*oid, *tid).unwrap(), data);
    }
    for (oid, data, tid) in &original.current {
        assert_eq!(store.load(*oid).unwrap(), (data.clone(), *tid));
    }
    let (oid, tid) = original.blob;
    let mut blob = Vec::new();
    store
        .open_blob(oid, tid)
        .unwrap()
        .read_to_end(&mut blob)
        .unwrap();
    assert_eq!(blob, b"the bytes of a blob");
    let txns: Vec<TxnInfo> = store
        .iterator(None, None)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(txns, original.txns);
    assert_eq!(
        store
            .kv_get(Flavour::Durable, "registry", b"title")
            .unwrap()
            .as_deref(),
        Some(&b"site"[..])
    );
    assert_eq!(
        store
            .kv_get(Flavour::Ephemeral, "sessions", b"token")
            .unwrap()
            .as_deref(),
        Some(&b"value"[..])
    );
    assert_eq!(
        store.text_changed(Tid::ZERO, Tid::MAX).unwrap(),
        original.deltas
    );
    assert_eq!(
        store
            .text_before(Oid(1), "Title", 1, Tid::MAX)
            .unwrap()
            .map(|live| (live.language, live.text)),
        Some(("en".to_owned(), "a title".to_owned()))
    );
    let checked = store.verify_text().unwrap();
    assert!(checked.findings.is_empty(), "{checked:?}");
    assert_eq!(checked.text_deltas, 1);
    assert_eq!(store.object_count(), Some(2));
    assert_eq!(
        store.stored_format().unwrap(),
        Some(StoredFormat {
            name: "ZOE format 5".to_owned(),
            held: Vec::new(),
        })
    );
    assert!(store.sequence("intids").next().unwrap() > original.sequence);
}

/// Tell if `error` is the refusal of a store of format 4.
fn refused_format_4(error: &ZoeError) -> bool {
    matches!(error, ZoeError::Format(text) if text.contains("ZOE format 4") && text.contains("zoe migrate"))
}

/// Return the files of `vfs` with their bytes.
fn files(vfs: &MemVfs) -> BTreeMap<String, Vec<u8>> {
    vfs.names()
        .into_iter()
        .map(|name| {
            let file = vfs.file(&name);
            let mut bytes = vec![0; file.len().unwrap() as usize];
            file.read(0, &mut bytes).unwrap();
            (name, bytes)
        })
        .collect()
}

/// Return every entry under `dir`, by path: the bytes of a file, `None`
/// for a directory.
fn tree(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path.clone());
                entries.insert(path, None);
            } else {
                entries.insert(path.clone(), Some(fs::read(&path).unwrap()));
            }
        }
    }
    entries
}

#[test]
fn a_store_of_format_4_is_refused_and_moves_with_the_tool() {
    let vfs = MemVfs::new();
    let (original, _) = format_4(&vfs, true);
    match Store::open_vfs(vfs.clone()) {
        Err(error) => assert!(refused_format_4(&error), "{error}"),
        Ok(_) => panic!("a store of format 4 opened"),
    }
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    let store = Store::open_vfs(vfs.clone()).unwrap();
    check_4(&store, &original);
    drop(store);

    // A second run writes nothing.
    let before = files(&vfs);
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Current
    );
    assert!(files(&vfs) == before, "the second run wrote");
    let store = Store::open_vfs(vfs).unwrap();
    check_4(&store, &original);
}

/// An open of the store in a directory.
type Open = fn(&Path) -> zoe_core::Result<Store>;

#[test]
fn every_open_of_a_store_of_format_4_is_refused_and_names_the_tool() {
    let dir = testing::fresh_dir("format-4-opens");
    let oid = {
        let store = Store::open(&dir).unwrap();
        let oid = new_oid(&store);
        commit(&store, oid, Tid::ZERO, PICKLE);
        testing::write_meta(&store, "format", FORMAT_4_NAME).unwrap();
        oid
    };
    let before = tree(&dir);
    let opens: [(&str, Open); 4] = [
        ("read-only", |dir| Store::open_read_only(dir)),
        ("tables", |dir| {
            Store::open_read_only_tables(dir, Options::default())
        }),
        ("repairing", |dir| {
            Store::open_read_only_repairing(dir, Options::default())
        }),
        ("writer", |dir| Store::open(dir)),
    ];
    for (kind, open) in opens {
        match open(&dir) {
            Err(error) => assert!(refused_format_4(&error), "{kind}: {error}"),
            Ok(_) => panic!("the {kind} open of a store of format 4 opened"),
        }
        if kind != "writer" {
            assert!(tree(&dir) == before, "the {kind} open changed a byte");
        }
    }
    assert_eq!(Store::migrate(&dir).unwrap(), Migrated::Moved);
    let moved = tree(&dir);
    assert_eq!(Store::migrate(&dir).unwrap(), Migrated::Current);
    assert!(tree(&dir) == moved, "the second run wrote");
    let store = Store::open_read_only_repairing(&dir, Options::default()).unwrap();
    assert_eq!(store.load(oid).unwrap().0, PICKLE);
    assert_eq!(
        store.stored_format().unwrap().map(|format| format.name),
        Some("ZOE format 5".to_owned())
    );
}

#[test]
fn a_crash_during_the_tool_leaves_a_store_of_format_4_or_of_format_5() {
    let vfs = MemVfs::new();
    let (original, _) = format_4(&vfs, true);
    vfs.mark("migrating");
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    vfs.mark("moved");
    let images = vfs.crash_images();
    let (mut old, mut new) = (0, 0);
    for image in images.iter().filter(|image| image.is_after("migrating")) {
        match Store::open_vfs(image.vfs()) {
            Ok(store) => {
                new += 1;
                check_4(&store, &original);
            }
            Err(error) => {
                assert!(refused_format_4(&error), "{image:?}: {error}");
                assert!(!image.is_after("moved"), "{image:?}");
                old += 1;
                // The tool runs again on such a store.
                let moved = image.vfs();
                assert_eq!(
                    Store::migrate_in(moved.clone(), SystemClock).unwrap(),
                    Migrated::Moved,
                    "{image:?}"
                );
                check_4(&Store::open_vfs(moved).unwrap(), &original);
            }
        }
    }
    assert!(old > 0 && new > 0, "{old} {new}");
}

#[test]
fn a_store_of_format_4_whose_log_holds_commits_moves_with_the_tool() {
    let vfs = MemVfs::new();
    let (original, image) = format_4(&vfs, false);
    match Store::open_vfs(image.clone()) {
        Err(error) => assert!(refused_format_4(&error), "{error}"),
        Ok(_) => panic!("a store of format 4 opened"),
    }
    assert_eq!(
        Store::migrate_in(image.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    check_4(&Store::open_vfs(image).unwrap(), &original);
}

#[test]
fn an_op_of_format_5_in_the_log_of_a_store_of_format_4_fails_the_tool() {
    let key = outbox::message_key(outbox::MessageKey {
        topic: "events",
        tid: Tid(1),
        index: 0,
    })
    .unwrap();
    let frame = encode_frame(KeySpace::Outbox, &key, MAIN_BRANCH, Tid::ZERO, b"message");
    let ops = [
        (testing::log_op(10, &key, Some(&frame)), "the outbox"),
        (testing::log_op(11, &key, Some(&frame)), "the marks"),
        (testing::log_op(12, &key, None), "the marks"),
    ];
    for (op, mechanism) in ops {
        let vfs = MemVfs::new();
        let (_, image) = format_4(&vfs, false);
        testing::add_log_op(&image, &op).unwrap();
        let before = files(&image);
        match Store::migrate_in(image.clone(), SystemClock) {
            Err(ZoeError::Format(text)) => assert!(text.contains(mechanism), "{text}"),
            other => panic!("{other:?}"),
        }
        // The log keeps the entry, and the store keeps format 4.
        let after = files(&image);
        for (name, bytes) in &before {
            if name.starts_with("wal/") {
                assert!(after.get(name) == Some(bytes), "{name} changed");
            }
        }
        match Store::open_vfs(image) {
            Err(error) => assert!(refused_format_4(&error), "{error}"),
            Ok(_) => panic!("a store of format 4 opened"),
        }
    }
}
