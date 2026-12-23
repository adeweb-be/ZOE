//! Acceptance test of the migration tool (ADR 0060, section 2; ADR 0067,
//! section 2; ADR 0071, section "What format 6 declares"; ADR 0075,
//! section "What format 7 declares"; N19).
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
//! of format 4, then writes the row `format` with `ZOE format 7` in one
//! backend write with a sync. The moved store reads each record,
//! transaction row, blob record, sequence, namespace row and text delta as
//! before. A second run writes nothing. A crash during the tool leaves a
//! store of format 4 or of format 7. An entry of the log with an op of
//! format 5 fails the tool with `Format`, and the store keeps format 4. So
//! a store of format 4 and a store of format 3 reach format 7 in one run.
//!
//! A store of `ZOE format 5` or of `ZOE format 6` fails every kind of
//! open with `Format`, and the message names `zoe migrate`. The log of
//! format 7 is the log of format 5 and of format 6, so the tool folds
//! nothing and changes no file of the log: it writes the row `format`
//! with `ZOE format 7` in one backend write with a sync, and the next
//! writer open replays the log. The moved store reads each record,
//! transaction row, blob record, sequence, namespace row, text delta,
//! message, consumer, part of a derivation, window, mark and kept
//! revision as before. A second run writes nothing. A crash during the
//! tool leaves a store of the older format or of format 7. An encrypted
//! store moves without its key. A store of format 5 that holds the table
//! `vectors` fails the tool with `Format`, and the message names the
//! vectors. A store of format 6 keeps its vectors. A fork of either
//! format moves after its base: the tool fails with `Fork` and names the
//! base while the base has another format, and never writes the base.
//!
//! The write of the format name also writes a new identity of the store,
//! for each older format (ADR 0075). The next writer open writes it into
//! the blob directory. A second run keeps it.
//!
//! The test makes a store of format 3 with the test hook
//! `zoe_core::testing::write_previous_format`, which removes the tables
//! of the deltas and writes the name of format 3, and a store of format
//! 4, 5 or 6 with `zoe_core::testing::write_meta`, which writes the name
//! of its format. It removes the identity, which these formats do not
//! have.

mod common;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::time::Duration;

use common::files::{file_bytes, mem_files as files, tree};
use common::pickles::PICKLE;
use common::stores::{Open, held_options as held};
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::format::{
    FORMAT_4_NAME, FORMAT_5_NAME, FORMAT_6_NAME, KeySpace, MAIN_BRANCH, encode_frame, outbox, pair,
    vectors,
};
use zoe_core::testing::{self, commit, new_oid};
use zoe_core::vfs::{MemVfs, Vfs};
use zoe_core::{
    Consumer, Declared, Flavour, Identity, KeptRevision, Mark, Message, Migrated, Oid, Options,
    PackWindow, Passage, Store, StoredFormat, SystemClock, TextChange, Tid, TxnInfo,
    VectorEncoding, ZoeError,
};

const OTHER: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x05\x00\x00\x00otherg\x01s.";

/// The file of the blob directory that holds the identity of the store.
const IDENTITY_FILE: &str = "blobs/.identity";

/// Remove the identity of the blob directory in `vfs`: an older format has
/// none.
fn remove_identity_file(vfs: &MemVfs) {
    Vfs::remove(vfs, IDENTITY_FILE).unwrap();
    vfs.sync_dir_at("blobs").unwrap();
}

/// Check that the blob directory in `vfs` holds the identity of `store`.
/// Return that identity.
fn check_identity(store: &Store, vfs: &MemVfs) -> Identity {
    let identity = store.identity();
    assert_eq!(
        file_bytes(vfs, IDENTITY_FILE),
        identity.to_string().as_bytes()
    );
    assert!(store.terms().is_empty());
    assert_eq!((store.standby(), store.solo()), (None, None));
    identity
}

/// What a store of format 3 holds before the move.
struct Original {
    records: Vec<(Oid, Tid, Vec<u8>)>,
    blob: (Oid, Tid),
    tids: Vec<Tid>,
    sequence: u64,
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
    testing::remove_meta(&store, pair::IDENTITY).unwrap();
    testing::write_previous_format(&store).unwrap();
    // A commit after the change of the name goes through the log. The
    // close folds it.
    let t5 = commit(&store, a, t1, OTHER);
    assert!(store.backlog_bytes() > 0);
    drop(store);
    remove_identity_file(vfs);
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
    check_identity(&store, &vfs);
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
        let image_vfs = image.vfs();
        match Store::open_vfs(image_vfs.clone()) {
            Ok(store) => {
                new += 1;
                check(&store, &original);
                check_identity(&store, &image_vfs);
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
                let store = Store::open_vfs(moved.clone()).unwrap();
                check(&store, &original);
                check_identity(&store, &moved);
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
    testing::remove_meta(&store, pair::IDENTITY).unwrap();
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
    remove_identity_file(&image);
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
            name: "ZOE format 7".to_owned(),
            held: Vec::new(),
        })
    );
    assert!(store.sequence("intids").next().unwrap() > original.sequence);
}

/// Tell if `error` is the refusal of a store of format 4.
fn refused_format_4(error: &ZoeError) -> bool {
    matches!(error, ZoeError::Format(text) if text.contains("ZOE format 4") && text.contains("zoe migrate"))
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
    let identity = check_identity(&store, &vfs);
    drop(store);

    // A second run writes nothing.
    let before = files(&vfs);
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Current
    );
    assert!(files(&vfs) == before, "the second run wrote");
    let store = Store::open_vfs(vfs.clone()).unwrap();
    check_4(&store, &original);
    assert_eq!(check_identity(&store, &vfs), identity);
}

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
        Some("ZOE format 7".to_owned())
    );
}

#[test]
fn a_crash_during_the_tool_leaves_a_store_of_format_4_or_of_format_7() {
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
        let image_vfs = image.vfs();
        match Store::open_vfs(image_vfs.clone()) {
            Ok(store) => {
                new += 1;
                check_4(&store, &original);
                check_identity(&store, &image_vfs);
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
                let store = Store::open_vfs(moved.clone()).unwrap();
                check_4(&store, &original);
                check_identity(&store, &moved);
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

/// The topic of the messages of a store of format 5.
const TOPIC: &str = "events";
/// The consumer of `TOPIC`.
const CONSUMER: &str = "indexer";
/// The owner of the mark.
const OWNER: &str = "versions";

/// What a store of format 5 or of format 6 holds before the move.
struct Original5 {
    /// Each record, with its pickle: a kept revision too.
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
    /// The messages of `TOPIC` after the position of `CONSUMER`.
    messages: Vec<Message>,
    /// The consumers of the outbox.
    consumers: Vec<Consumer>,
    /// The key of the value of the derivation: the oid and the tid.
    derivation: (Oid, Tid),
    /// The retention windows.
    windows: Vec<PackWindow>,
    /// The marks.
    marks: Vec<Mark>,
    /// The kept revisions.
    kept: Vec<KeptRevision>,
    /// The declarations that the store holds.
    held: Vec<Declared>,
    /// The key and the frame of the vector of a store of format 6.
    vector: Option<(Vec<u8>, Vec<u8>)>,
}

/// The options of a store of format 5 or 6 before the move: a log that keeps
/// its commits until the close, a pack without garbage collection that
/// opens a retention window, and the key `key`.
fn options_5(key: Option<&WrappingKey>) -> Options {
    Options {
        encryption_key: key.cloned(),
        pack_gc: false,
        pack_retention: 7,
        ..held()
    }
}

/// Write each kind of row of format 5 into a new store in `vfs`, with the
/// key `key`: records, a blob, a sequence, durable and ephemeral namespace
/// rows, a text delta, a message and a consumer of the outbox, a part of a
/// derivation, a retention window, a mark and a kept revision. A store of
/// format 6 without a key gets a vector too. Then make it a store of the
/// format `name`, without an identity. A commit after the change of the
/// name, with a message, goes through the log. With `close`, the close folds the log,
/// and the call gives `vfs` back. Else it gives the image of a crash, whose
/// log holds that commit.
fn format_5_or_6(
    vfs: &MemVfs,
    name: &[u8],
    close: bool,
    key: Option<&WrappingKey>,
) -> (Original5, MemVfs) {
    let store = Store::open_full(vfs.clone(), SystemClock, options_5(key)).unwrap();
    store.outbox_subscribe(TOPIC, CONSUMER).unwrap();
    let a = new_oid(&store);
    let b = new_oid(&store);
    let c = new_oid(&store);
    let t1 = commit(&store, a, Tid::ZERO, PICKLE);
    let t2 = commit(&store, c, Tid::ZERO, PICKLE);
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of a blob").unwrap();
    let mut txn = store.tpc_begin(b"user", b"blob", b"ext").unwrap();
    txn.store_blob(b, Tid::ZERO, PICKLE, file).unwrap();
    txn.vote().unwrap();
    let t3 = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"rows", b"").unwrap();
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
    txn.outbox_put(TOPIC, b"a message").unwrap();
    let before = Tid(store.last_transaction().0 + 1);
    txn.text_set(Oid(1), "Title", 1, "en", "a title", before)
        .unwrap();
    txn.keep(a, Some(t1), OWNER).unwrap();
    txn.vote().unwrap();
    let t4 = txn.finish().unwrap();
    let t5 = commit(&store, a, t1, OTHER);
    let t6 = commit(&store, c, t2, OTHER);
    store
        .derivation_put(b, t3, "image.scale", "thumb", b"the bytes of a scale", None)
        .unwrap();
    // The pack moves the marked revision of `a` into `pack_kept`, and the
    // older revision of `c` into a retention window.
    store.pack(t6).unwrap();
    assert_eq!(store.kept_revisions(None, 10).unwrap().len(), 1);
    assert_eq!(store.pack_windows().unwrap().len(), 1);
    let sequence = store.sequence("intids").next().unwrap();
    let vector = (name == FORMAT_6_NAME && key.is_none()).then(|| put_vector(&store, t4));
    testing::write_meta(&store, "format", name).unwrap();
    testing::remove_meta(&store, pair::IDENTITY).unwrap();
    // A commit after the change of the name goes through the log.
    let mut txn = store.tpc_begin(b"", b"logged", b"").unwrap();
    txn.store(a, t5, PICKLE).unwrap();
    txn.outbox_put(TOPIC, b"a logged message").unwrap();
    txn.vote().unwrap();
    let t7 = txn.finish().unwrap();
    assert!(store.backlog_bytes() > 0);
    let original = Original5 {
        records: vec![
            (a, t1, PICKLE.to_vec()),
            (a, t5, OTHER.to_vec()),
            (a, t7, PICKLE.to_vec()),
            (b, t3, PICKLE.to_vec()),
            (c, t6, OTHER.to_vec()),
        ],
        current: vec![
            (a, PICKLE.to_vec(), t7),
            (b, PICKLE.to_vec(), t3),
            (c, OTHER.to_vec(), t6),
        ],
        blob: (b, t3),
        txns: store
            .iterator(None, None)
            .unwrap()
            .map(Result::unwrap)
            .collect(),
        deltas: store.text_changed(Tid::ZERO, Tid::MAX).unwrap(),
        sequence,
        messages: store.outbox_read(TOPIC, CONSUMER, None, 100).unwrap(),
        consumers: store.outbox_consumers().unwrap(),
        derivation: (b, t3),
        windows: store.pack_windows().unwrap(),
        marks: store.marks(None, 100).unwrap(),
        kept: store.kept_revisions(None, 100).unwrap(),
        held: store.stored_format().unwrap().unwrap().held,
        vector,
    };
    assert_eq!(original.deltas.len(), 1);
    assert_eq!(original.messages.len(), 2);
    assert_eq!(original.marks.len(), 1);
    let image = if close {
        drop(store);
        vfs.clone()
    } else {
        let image = vfs.crash_now(|_| 0);
        drop(store);
        image
    };
    remove_identity_file(&image);
    (original, image)
}

/// Put a vector for the delta of the text `Title` that `tid` wrote. Return
/// its key and its frame.
fn put_vector(store: &Store, tid: Tid) -> (Vec<u8>, Vec<u8>) {
    let passage = Passage {
        start: 0,
        end: 7,
        vector: &[0.25, -0.5, 1.0],
    };
    let encoding = VectorEncoding::Float16;
    store
        .vector_put(Oid(1), "Title", 1, tid, "model", &[passage], encoding)
        .unwrap();
    store.sync().unwrap();
    let frames = testing::stored_frames(store).unwrap();
    let vector = frames
        .into_iter()
        .find(|frame| frame.space == KeySpace::Vectors)
        .unwrap();
    (vector.key, vector.frame)
}

/// Check that `store` holds everything of `original`, with the format of
/// this build and the declarations of `original`.
fn check_5(store: &Store, original: &Original5) {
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
    assert_eq!(
        store.outbox_read(TOPIC, CONSUMER, None, 100).unwrap(),
        original.messages
    );
    assert_eq!(store.outbox_consumers().unwrap(), original.consumers);
    let (oid, tid) = original.derivation;
    assert_eq!(
        store
            .derivation_get(oid, tid, "image.scale", "thumb")
            .unwrap()
            .as_deref(),
        Some(&b"the bytes of a scale"[..])
    );
    assert_eq!(store.pack_windows().unwrap(), original.windows);
    assert_eq!(store.marks(None, 100).unwrap(), original.marks);
    assert_eq!(store.kept_revisions(None, 100).unwrap(), original.kept);
    assert_eq!(store.object_count(), Some(3));
    assert_eq!(
        store.stored_format().unwrap(),
        Some(StoredFormat {
            name: "ZOE format 7".to_owned(),
            held: original.held.clone(),
        })
    );
    if let Some((key, frame)) = &original.vector {
        assert_eq!(&testing::read_vector_frame(store, key).unwrap(), frame);
    }
    assert!(store.sequence("intids").next().unwrap() > original.sequence);
}

/// Return the number of the format `name`.
fn number(name: &[u8]) -> char {
    char::from(name[name.len() - 1])
}

/// Tell if `error` is the refusal of a store of the format `name`.
fn refused_format(error: &ZoeError, name: &[u8]) -> bool {
    let name = str::from_utf8(name).unwrap();
    matches!(error, ZoeError::Format(text) if text.contains(name) && text.contains("zoe migrate"))
}

/// Check that the files of the log in `after` are the files of `before`,
/// byte for byte.
fn same_log(before: &BTreeMap<String, Vec<u8>>, after: &BTreeMap<String, Vec<u8>>) {
    let log = |files: &BTreeMap<String, Vec<u8>>| -> BTreeMap<String, Vec<u8>> {
        files
            .iter()
            .filter(|(name, _)| name.starts_with("wal/"))
            .map(|(name, bytes)| (name.clone(), bytes.clone()))
            .collect()
    };
    let (before, after) = (log(before), log(after));
    assert!(!before.is_empty());
    assert!(before == after, "the tool changed a file of the log");
}

#[test]
fn a_store_of_format_5_is_refused_and_moves_with_the_tool() {
    is_refused_and_moves(FORMAT_5_NAME);
}

#[test]
fn a_store_of_format_6_is_refused_and_moves_with_the_tool() {
    is_refused_and_moves(FORMAT_6_NAME);
}

/// Check that a store of the format `name` is refused, moves with the
/// tool, and moves once.
fn is_refused_and_moves(name: &[u8]) {
    let vfs = MemVfs::new();
    let (original, _) = format_5_or_6(&vfs, name, true, None);
    match Store::open_vfs(vfs.clone()) {
        Err(error) => assert!(refused_format(&error, name), "{error}"),
        Ok(_) => panic!("an older store opened"),
    }
    let before = files(&vfs);
    let copy = vfs.durable_copy();
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    same_log(&before, &files(&vfs));
    let store = Store::open_vfs(vfs.clone()).unwrap();
    check_5(&store, &original);
    let identity = check_identity(&store, &vfs);
    drop(store);

    // Each move gives a new identity.
    Store::migrate_in(copy.clone(), SystemClock).unwrap();
    assert_ne!(Store::open_vfs(copy).unwrap().identity(), identity);

    // A second run writes nothing.
    let before = files(&vfs);
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Current
    );
    assert!(files(&vfs) == before, "the second run wrote");
    let store = Store::open_vfs(vfs.clone()).unwrap();
    check_5(&store, &original);
    assert_eq!(check_identity(&store, &vfs), identity);
}

#[test]
fn a_store_of_format_5_whose_log_holds_commits_moves_without_a_fold() {
    moves_without_a_fold(FORMAT_5_NAME);
}

#[test]
fn a_store_of_format_6_whose_log_holds_commits_moves_without_a_fold() {
    moves_without_a_fold(FORMAT_6_NAME);
}

/// Check that the move of a store of the format `name` keeps the log.
fn moves_without_a_fold(name: &[u8]) {
    let vfs = MemVfs::new();
    let (original, image) = format_5_or_6(&vfs, name, false, None);
    match Store::open_vfs(image.clone()) {
        Err(error) => assert!(refused_format(&error, name), "{error}"),
        Ok(_) => panic!("an older store opened"),
    }
    let before = files(&image);
    assert_eq!(
        Store::migrate_in(image.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    // The tool folds nothing: the next writer open replays the log.
    same_log(&before, &files(&image));
    check_5(&Store::open_vfs(image).unwrap(), &original);
}

#[test]
fn every_open_of_a_store_of_format_5_is_refused_and_names_the_tool() {
    every_open_is_refused(FORMAT_5_NAME);
}

#[test]
fn every_open_of_a_store_of_format_6_is_refused_and_names_the_tool() {
    every_open_is_refused(FORMAT_6_NAME);
}

/// Check that each kind of open refuses a store of the format `name`.
fn every_open_is_refused(name: &[u8]) {
    let dir = testing::fresh_dir(&format!("format-{}-opens", number(name)));
    let oid = {
        let store = Store::open(&dir).unwrap();
        let oid = new_oid(&store);
        commit(&store, oid, Tid::ZERO, PICKLE);
        testing::write_meta(&store, "format", name).unwrap();
        oid
    };
    let before = tree(&dir);
    let opens: [(&str, Open); 5] = [
        ("read-only", |dir| Store::open_read_only(dir)),
        ("read-only with options", |dir| {
            Store::open_read_only_with(dir, Options::default())
        }),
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
            Err(error) => assert!(refused_format(&error, name), "{kind}: {error}"),
            Ok(_) => panic!("the {kind} open of an older store opened"),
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
        Some("ZOE format 7".to_owned())
    );
}

#[test]
fn a_crash_during_the_tool_leaves_a_store_of_format_5_or_of_format_7() {
    a_crash_leaves_a_whole_format(FORMAT_5_NAME);
}

#[test]
fn a_crash_during_the_tool_leaves_a_store_of_format_6_or_of_format_7() {
    a_crash_leaves_a_whole_format(FORMAT_6_NAME);
}

/// Check that a crash during the move of a store of the format `name`
/// leaves that format or the one of this build, whole.
fn a_crash_leaves_a_whole_format(name: &[u8]) {
    let vfs = MemVfs::new();
    let (original, _) = format_5_or_6(&vfs, name, true, None);
    vfs.mark("migrating");
    assert_eq!(
        Store::migrate_in(vfs.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    vfs.mark("moved");
    let images = vfs.crash_images();
    let (mut old, mut new) = (0, 0);
    for image in images.iter().filter(|image| image.is_after("migrating")) {
        let image_vfs = image.vfs();
        match Store::open_vfs(image_vfs.clone()) {
            Ok(store) => {
                new += 1;
                check_5(&store, &original);
                check_identity(&store, &image_vfs);
            }
            Err(error) => {
                assert!(refused_format(&error, name), "{image:?}: {error}");
                assert!(!image.is_after("moved"), "{image:?}");
                old += 1;
                // The tool runs again on such a store.
                let moved = image.vfs();
                assert_eq!(
                    Store::migrate_in(moved.clone(), SystemClock).unwrap(),
                    Migrated::Moved,
                    "{image:?}"
                );
                let store = Store::open_vfs(moved.clone()).unwrap();
                check_5(&store, &original);
                check_identity(&store, &moved);
            }
        }
    }
    assert!(old > 0 && new > 0, "{old} {new}");
}

#[test]
fn an_encrypted_store_of_format_5_moves_without_its_key() {
    moves_without_its_key(FORMAT_5_NAME);
}

#[test]
fn an_encrypted_store_of_format_6_moves_without_its_key() {
    moves_without_its_key(FORMAT_6_NAME);
}

/// Check that an encrypted store of the format `name` moves without its
/// key.
fn moves_without_its_key(name: &[u8]) {
    let key = WrappingKey::from_bytes(std::array::from_fn(|i| 7u8.wrapping_add(i as u8)));
    let vfs = MemVfs::new();
    let (original, image) = format_5_or_6(&vfs, name, false, Some(&key));
    let open = |vfs: &MemVfs| Store::open_full(vfs.clone(), SystemClock, options_5(Some(&key)));
    match open(&image) {
        Err(error) => assert!(refused_format(&error, name), "{error}"),
        Ok(_) => panic!("an older encrypted store opened"),
    }
    let before = files(&image);
    assert_eq!(
        Store::migrate_in(image.clone(), SystemClock).unwrap(),
        Migrated::Moved
    );
    same_log(&before, &files(&image));
    assert!(matches!(
        Store::open_vfs(image.clone()),
        Err(ZoeError::KeyRequired)
    ));
    let store = open(&image).unwrap();
    check_5(&store, &original);
    assert!(
        original
            .held
            .iter()
            .any(|declared| declared.name == "encryption")
    );
}

#[test]
fn a_store_of_format_5_that_holds_the_table_vectors_fails_the_tool() {
    let vfs = MemVfs::new();
    {
        let store = Store::open_vfs(vfs.clone()).unwrap();
        let oid = new_oid(&store);
        commit(&store, oid, Tid::ZERO, PICKLE);
        testing::create_table(&store, vectors::VECTORS).unwrap();
        testing::write_meta(&store, "format", FORMAT_5_NAME).unwrap();
    }
    let before = files(&vfs);
    for _ in 0..2 {
        match Store::migrate_in(vfs.clone(), SystemClock) {
            Err(ZoeError::Format(text)) => {
                assert!(
                    text.contains("the table `vectors`") && text.contains("the vectors"),
                    "{text}"
                );
            }
            other => panic!("{other:?}"),
        }
    }
    same_log(&before, &files(&vfs));
    // The store keeps format 5.
    match Store::open_vfs(vfs) {
        Err(error) => assert!(refused_format(&error, FORMAT_5_NAME), "{error}"),
        Ok(_) => panic!("a store of format 5 opened"),
    }
}

#[test]
fn a_fork_of_format_5_moves_after_its_base() {
    a_fork_moves_after_its_base(FORMAT_5_NAME);
}

#[test]
fn a_fork_of_format_6_moves_after_its_base() {
    a_fork_moves_after_its_base(FORMAT_6_NAME);
}

/// Check that a fork of the format `name` moves after its base, and that
/// each of the two gets its own identity.
fn a_fork_moves_after_its_base(name: &[u8]) {
    let root = testing::fresh_dir(&format!("format-{}-fork", number(name)));
    let (base_dir, fork_dir) = (root.join("base"), root.join("fork"));
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    let (a, b) = {
        let base = Store::open_with(&base_dir, options).unwrap();
        let a = new_oid(&base);
        commit(&base, a, Tid::ZERO, PICKLE);
        let fork = base.fork_to(&fork_dir, Options::default(), true).unwrap();
        let b = new_oid(&fork);
        commit(&fork, b, Tid::ZERO, OTHER);
        testing::write_meta(&fork, "format", name).unwrap();
        testing::remove_meta(&fork, pair::IDENTITY).unwrap();
        drop(fork);
        testing::write_meta(&base, "format", name).unwrap();
        testing::remove_meta(&base, pair::IDENTITY).unwrap();
        (a, b)
    };

    // The base has format 5: the tool refuses the fork, names the base, and
    // writes neither store.
    let (base_before, fork_before) = (tree(&base_dir), tree(&fork_dir));
    match Store::migrate(&fork_dir) {
        Err(ZoeError::Fork(text)) => {
            assert!(
                text.contains(str::from_utf8(name).unwrap())
                    && text.contains("migrate the base first"),
                "{text}"
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(tree(&base_dir) == base_before, "the tool wrote the base");
    assert!(tree(&fork_dir) == fork_before, "the tool wrote the fork");

    // The base moves first, then the fork, which never writes the base.
    assert_eq!(Store::migrate(&base_dir).unwrap(), Migrated::Moved);
    let base_moved = tree(&base_dir);
    assert_eq!(Store::migrate(&fork_dir).unwrap(), Migrated::Moved);
    assert_eq!(Store::migrate(&fork_dir).unwrap(), Migrated::Current);
    assert!(tree(&base_dir) == base_moved, "the tool wrote the base");
    let fork = Store::open(&fork_dir).unwrap();
    assert_eq!(fork.load(a).unwrap().0, PICKLE);
    assert_eq!(fork.load(b).unwrap().0, OTHER);
    assert_eq!(
        fork.stored_format().unwrap().map(|format| format.name),
        Some("ZOE format 7".to_owned())
    );
    let identity = fork.identity();
    drop(fork);
    assert_ne!(Store::open(&base_dir).unwrap().identity(), identity);

    // A fork in memory has no folder of its base: the tool refuses it.
    let vfs = MemVfs::new();
    {
        let base = Store::open_vfs(MemVfs::new()).unwrap();
        let fork = base
            .fork_in(vfs.clone(), SystemClock, Options::default())
            .unwrap();
        testing::write_meta(&fork, "format", name).unwrap();
    }
    assert!(matches!(
        Store::migrate_in(vfs, SystemClock),
        Err(ZoeError::Fork(_))
    ));
}
