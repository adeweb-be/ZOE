//! Acceptance test of encryption at rest in the core (ADR 0065).
//!
//! - Every key space reads back on an encrypted store: the records, their
//!   history and the transaction iterator with the users and the
//!   descriptions, the undo log, the sequences, both kinds of namespace,
//!   the text deltas, the derivations, the messages and the consumers of
//!   the outbox, the marks and the kept revisions. The reads hold from the
//!   backlog of the write-ahead log, after the fold and after a reopen. A
//!   put of a derivation checks a record that the fold wrote to the
//!   tables. The rows of a retention window are sealed, and a revert with
//!   the key gives back the records that the pack moved.
//! - A byte scan of every file of the store, the segments of the log and
//!   the spill files included, finds none of the pickles, the texts, the
//!   namespace values, the messages, the users and the descriptions, also
//!   in the rows of a retention window. The
//!   same scan of a plain store with the same writes finds each of them.
//! - An open with a wrong key fails with `WrongKey`, and an open without a
//!   key with `KeyRequired`, for each kind of open. Neither gives data, and
//!   no message holds a key. A read-only open without the key reads no
//!   payload.
//! - An open of a plain store with a key fails with `NotEncrypted`.
//! - A rekey keeps every read, and the old key then fails with `WrongKey`.
//! - Each state that a crash leaves opens with the key, keeps every
//!   acknowledged commit and holds no payload in plain bytes.
//! - No two frames share a nonce: over a run with restores, rows that a
//!   pack writes again, a pack and reopens, each seal takes a new nonce,
//!   and each stored frame is sealed under one of them.
//! - A fork of an encrypted store is encrypted under its own data key, and
//!   one key opens every level; a level whose row does not open names its
//!   folder. The derivations of the base read through the fork, and a put
//!   of the fork on a record of the base goes to the overlay, sealed. The
//!   pack of the overlay keeps every read, and the rows that it writes
//!   again are sealed.
//! - An encrypted store takes no blob file by its path: `Protocol`, and
//!   the refusal makes no blob directory. `tests/encryption_blobs.rs`
//!   tests the sealed blob files.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use redb::StorageBackend;
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::format::{FLAG_SEALED, HEADER_LEN, KeySpace};
use zoe_core::testing::{self, commit, new_oid};
use zoe_core::vfs::{CrashImage, MemVfs};
use zoe_core::{
    Compression, Flavour, LiveText, Oid, Options, Store, SystemClock, Tid, WriteLog, ZoeError,
};

/// The catalog of the text deltas.
const CATALOG: Oid = Oid(0x7a7a);
/// The index of the text deltas.
const INDEX: &str = "SearchableText";
/// The kind of the derivations.
const KIND: &str = "summary";
/// The topic of the messages of the outbox.
const TOPIC: &str = "events";
/// The consumer of the topic.
const CONSUMER: &str = "audit";
/// The owner of the marks.
const OWNER: &str = "backup";
/// The length of the nonce of a sealed frame: the first bytes of its
/// stored payload, right after the header.
const NONCE_LEN: usize = 12;

/// Return the bytes of the key of the test number `n`.
fn key_bytes(n: u8) -> [u8; 32] {
    std::array::from_fn(|i| n.wrapping_mul(31).wrapping_add(i as u8))
}

/// Return the key of the test number `n`.
fn key(n: u8) -> WrappingKey {
    WrappingKey::from_bytes(key_bytes(n))
}

/// Return `path` with each symbolic link and each `..` resolved.
fn canonical(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap()
}

/// Return the plain bytes that the test writes as `what` number `n`. No
/// other file content holds them by chance.
fn marker(what: &str, n: usize) -> String {
    format!("zq-{what}-{n:03}-plain-canary-7f3")
}

/// Settings under which no fold starts by itself, so that the commits stay
/// in the log until the test folds or closes the store.
fn held() -> WriteLog {
    WriteLog {
        fold_bytes: 1 << 40,
        fold_age: Duration::from_secs(3600),
        backlog_bytes: 1 << 41,
        ..WriteLog::default()
    }
}

/// Return the options of a store with the key `key`, or of a plain store
/// for `None`. The store compresses nothing, so the plain control finds
/// each payload as it was written.
fn options(key: Option<&WrappingKey>) -> Options {
    Options {
        encryption_key: key.cloned(),
        compression: Compression::None,
        write_log: held(),
        pack_gc: false,
        pack_retention: 7,
        ..Options::default()
    }
}

/// What the workload wrote, to check each read.
#[derive(Default)]
struct Expected {
    /// The last pickle and tid of each oid.
    records: BTreeMap<Oid, (Vec<u8>, Tid)>,
    /// The user and the description of each transaction.
    txns: BTreeMap<Tid, (Vec<u8>, Vec<u8>)>,
    /// The durable and the ephemeral values, by key.
    durable: BTreeMap<Vec<u8>, Vec<u8>>,
    ephemeral: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The live text of each rid.
    texts: BTreeMap<i32, String>,
    /// The derivation of each record.
    derived: BTreeMap<(Oid, Tid), Vec<u8>>,
    /// The message of the outbox of each transaction.
    messages: BTreeMap<Tid, Vec<u8>>,
    /// The values that the sequence gave.
    sequence: Vec<u64>,
    /// The revision of each mark.
    marks: BTreeSet<(Oid, Tid)>,
    /// The pickle of each kept revision.
    kept: BTreeMap<(Oid, Tid), Vec<u8>>,
    /// The pickle of each revision that a pack moved into its window.
    windowed: BTreeMap<(Oid, Tid), Vec<u8>>,
    /// Every plain payload that the workload wrote.
    markers: Vec<String>,
}

/// Commit `count` transactions on `store`, each with a record, a durable
/// and an ephemeral namespace value, a text delta, a message of the
/// outbox, a user and a description, and a mark of its record, then a
/// derivation of each record and a few sequence values. Each payload is a
/// marker. The consumer of the topic subscribes first, so the messages
/// stay.
fn workload(store: &Store, expected: &mut Expected, count: usize) {
    store.outbox_subscribe(TOPIC, CONSUMER).unwrap();
    let start = expected.records.len();
    for i in start..start + count {
        let oid = new_oid(store);
        let pickle = marker("pickle", i).into_bytes();
        let user = marker("user", i).into_bytes();
        let description = marker("description", i).into_bytes();
        let durable = marker("durable", i).into_bytes();
        let ephemeral = marker("ephemeral", i).into_bytes();
        let text = marker("text", i);
        let message = marker("message", i).into_bytes();
        let before = Tid(store.last_transaction().0 + 1);
        let mut txn = store.tpc_begin(&user, &description, b"").unwrap();
        txn.store(oid, Tid::ZERO, &pickle).unwrap();
        let row = format!("k{i}").into_bytes();
        txn.kv_set(Flavour::Durable, "registry", &row, &durable, None)
            .unwrap();
        txn.kv_set(
            Flavour::Ephemeral,
            "sessions",
            &row,
            &ephemeral,
            Some(Duration::from_secs(3600)),
        )
        .unwrap();
        let rid = i32::try_from(i).unwrap();
        txn.text_set(CATALOG, INDEX, rid, "en", &text, before)
            .unwrap();
        txn.outbox_put(TOPIC, &message).unwrap();
        txn.keep(oid, None, OWNER).unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        expected.marks.insert((oid, tid));
        expected.records.insert(oid, (pickle, tid));
        expected.messages.insert(tid, message);
        expected
            .txns
            .insert(tid, (user.clone(), description.clone()));
        expected.durable.insert(row.clone(), durable);
        expected.ephemeral.insert(row, ephemeral);
        expected.texts.insert(rid, text);
        for what in [
            "pickle",
            "user",
            "description",
            "durable",
            "ephemeral",
            "text",
            "message",
        ] {
            expected.markers.push(marker(what, i));
        }
        let derived = marker("derivation", i).into_bytes();
        store
            .derivation_put(oid, tid, KIND, "", &derived, None)
            .unwrap();
        expected.derived.insert((oid, tid), derived);
        expected.markers.push(marker("derivation", i));
    }
    for _ in 0..3 {
        expected
            .sequence
            .push(store.sequence("ids").next().unwrap());
    }
}

/// Commit two revisions of each of `count` new oids on `store`, and mark
/// the first revision, then pack at the last tid: each marked revision
/// moves into `pack_kept`. Each pickle is a marker.
fn keep_revisions(store: &Store, expected: &mut Expected, count: usize) {
    let start = expected.kept.len();
    for i in start..start + count {
        let oid = new_oid(store);
        let old = marker("kept", i).into_bytes();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, &old).unwrap();
        txn.keep(oid, None, OWNER).unwrap();
        txn.vote().unwrap();
        let tid = txn.finish().unwrap();
        commit(store, oid, tid, marker("kept-current", i).as_bytes());
        expected.marks.insert((oid, tid));
        expected.kept.insert((oid, tid), old);
        expected.markers.push(marker("kept", i));
        expected.markers.push(marker("kept-current", i));
    }
    let report = store.pack(store.last_transaction()).unwrap();
    assert!(report.kept >= count as u64, "{report:?}");
}

/// Commit two revisions of each of `count` new oids on `store`, then pack
/// at the last tid: the pack moves each first revision into its window.
/// Each pickle is a marker.
fn window_revisions(store: &Store, expected: &mut Expected, count: usize) {
    let start = expected.windowed.len();
    for i in start..start + count {
        let oid = new_oid(store);
        let old = marker("window", i);
        let tid = commit(store, oid, Tid::ZERO, old.as_bytes());
        let current = marker("window-current", i);
        commit(store, oid, tid, current.as_bytes());
        expected
            .windowed
            .insert((oid, tid), old.clone().into_bytes());
        expected.markers.push(old);
        expected.markers.push(current);
    }
    let last = store.last_transaction();
    let report = store.pack(last).unwrap();
    assert_eq!(report.window, Some(last), "{report:?}");
    assert!(report.records >= count as u64, "{report:?}");
}

/// Check that every read of `store` gives what `expected` holds.
fn check_reads(store: &Store, expected: &Expected) {
    for (&oid, (pickle, tid)) in &expected.records {
        assert_eq!(store.load(oid).unwrap(), (pickle.clone(), *tid), "{oid:?}");
        let before = store.load_before(oid, Tid(tid.0 + 1)).unwrap().unwrap();
        assert_eq!(before.data, *pickle);
        assert_eq!(store.history(oid, 10).unwrap().len(), 1);
    }
    let mut seen = 0;
    for txn in store.iterator(None, None).unwrap() {
        let txn = txn.unwrap();
        let Some((user, description)) = expected.txns.get(&txn.tid) else {
            continue;
        };
        assert_eq!(&txn.user, user);
        assert_eq!(&txn.description, description);
        for record in &txn.records {
            let (pickle, _) = &expected.records[&record.oid];
            assert_eq!(record.data.as_deref(), Some(&pickle[..]));
        }
        seen += 1;
    }
    assert_eq!(seen, expected.txns.len());
    for row in store.undo_log(Tid::MAX, 1000).unwrap() {
        if let Some((user, description)) = expected.txns.get(&row.tid) {
            assert_eq!(&row.user[..], &user[..]);
            assert_eq!(&row.description[..], &description[..]);
        }
    }
    for (row, value) in &expected.durable {
        let got = store.kv_get(Flavour::Durable, "registry", row).unwrap();
        assert_eq!(got.as_ref(), Some(value));
    }
    for (row, value) in &expected.ephemeral {
        let got = store.kv_get(Flavour::Ephemeral, "sessions", row).unwrap();
        assert_eq!(got.as_ref(), Some(value));
    }
    for (&rid, text) in &expected.texts {
        let live = store.text_before(CATALOG, INDEX, rid, Tid::MAX).unwrap();
        let want = LiveText {
            language: "en".to_owned(),
            text: text.clone(),
        };
        assert_eq!(live, Some(want), "{rid}");
    }
    for (&(oid, tid), value) in &expected.derived {
        let got = store.derivation_get(oid, tid, KIND, "").unwrap();
        assert_eq!(got.as_ref(), Some(value));
    }
    if let Some(&last) = expected.sequence.last() {
        assert!(store.sequence_end("ids").unwrap().unwrap() > last);
    }
    if !expected.messages.is_empty() {
        let read = store
            .outbox_read(TOPIC, CONSUMER, Some(Tid::ZERO), 1000)
            .unwrap();
        let got: BTreeMap<Tid, Vec<u8>> = read
            .into_iter()
            .map(|message| {
                assert_eq!(message.index, 0);
                (message.tid, message.payload)
            })
            .collect();
        assert_eq!(got, expected.messages);
    }
    let marks: BTreeSet<(Oid, Tid)> = store
        .marks(None, 1000)
        .unwrap()
        .into_iter()
        .map(|mark| {
            assert_eq!(mark.owner, OWNER);
            (mark.oid, mark.tid)
        })
        .collect();
    assert_eq!(marks, expected.marks);
    for (&(oid, tid), pickle) in &expected.kept {
        assert_eq!(&store.load_serial(oid, tid).unwrap(), pickle, "{oid:?}");
    }
    let kept = store.kept_revisions(None, 1000).unwrap();
    assert_eq!(kept.len(), expected.kept.len());
}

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

/// Return the bytes of every file of `vfs`, by name.
fn mem_files(vfs: &MemVfs) -> BTreeMap<PathBuf, Vec<u8>> {
    vfs.names()
        .into_iter()
        .map(|name| {
            let file = vfs.file(&name);
            let mut bytes = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
            file.read(0, &mut bytes).unwrap();
            (PathBuf::from(name), bytes)
        })
        .collect()
}

/// Return each of `markers` that a file of `files` holds, with the file.
fn found<'a>(files: &BTreeMap<PathBuf, Vec<u8>>, markers: &'a [String]) -> Vec<(&'a str, PathBuf)> {
    let mut out = Vec::new();
    for marker in markers {
        for (path, bytes) in files {
            if bytes
                .windows(marker.len())
                .any(|window| window == marker.as_bytes())
            {
                out.push((marker.as_str(), path.clone()));
            }
        }
    }
    out
}

/// Return the number of the files of `files` in a folder named `folder`.
fn names_under(files: &BTreeMap<PathBuf, Vec<u8>>, folder: &str) -> usize {
    files
        .keys()
        .filter(|path| path.components().any(|part| part.as_os_str() == folder))
        .count()
}

/// Run the workload on a store in `dir` with `key`, and give the files at
/// each point of the scan to `scan`: in a transaction whose pickles,
/// values and texts are in the spill file, then with the commits in the
/// log, then after the close, which folds the log into the tables.
fn scanned_run(dir: &Path, key: Option<&WrappingKey>, scan: &mut dyn FnMut(&str, &[String])) {
    let spilling = Options {
        staging_memory: 0,
        ..options(key)
    };
    let mut expected = Expected::default();
    let store = Store::open_with(dir, spilling).unwrap();
    keep_revisions(&store, &mut expected, 2);
    window_revisions(&store, &mut expected, 2);
    workload(&store, &mut expected, 4);

    // A transaction with staging-memory 0 spills each pickle, value and
    // text. The scan runs before its vote.
    let spilled: Vec<String> = ["spill-pickle", "spill-value", "spill-text", "spill-message"]
        .iter()
        .map(|what| marker(what, 0))
        .collect();
    let oid = new_oid(&store);
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(oid, Tid::ZERO, spilled[0].as_bytes()).unwrap();
    txn.kv_set(Flavour::Durable, "spill", b"k", spilled[1].as_bytes(), None)
        .unwrap();
    txn.text_set(CATALOG, INDEX, 9999, "en", &spilled[2], before)
        .unwrap();
    txn.outbox_put(TOPIC, spilled[3].as_bytes()).unwrap();
    scan("in a transaction that spills", &spilled);
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    expected
        .messages
        .insert(tid, spilled[3].clone().into_bytes());

    scan("with the commits in the log", &expected.markers);
    check_reads(&store, &expected);
    drop(store);
    scan("after the close", &expected.markers);
    let store = Store::open_with(dir, options(key)).unwrap();
    check_reads(&store, &expected);
}

#[test]
fn a_byte_scan_of_an_encrypted_store_finds_no_payload() {
    let root = testing::fresh_dir("encryption-scan");

    // The control: the same writes on a plain store leave each payload in
    // plain bytes, so the scan finds what it looks for.
    let dir = root.join("plain");
    let mut points = 0;
    scanned_run(&dir, None, &mut |point, markers| {
        let files = files(&dir);
        let hits = found(&files, markers);
        let missing: Vec<_> = markers
            .iter()
            .filter(|marker| !hits.iter().any(|(hit, _)| hit == marker))
            .collect();
        assert!(
            missing.is_empty(),
            "plain store, {point}: not found {missing:?}"
        );
        points += 1;
    });
    assert_eq!(points, 3);

    let dir = root.join("encrypted");
    let key = key(1);
    let mut points = 0;
    scanned_run(&dir, Some(&key), &mut |point, markers| {
        let files = files(&dir);
        match point {
            "in a transaction that spills" => {
                assert_eq!(names_under(&files, "staging"), 1, "{point}");
            }
            "with the commits in the log" => {
                assert!(names_under(&files, "wal") > 0, "{point}");
            }
            _ => {}
        }
        let hits = found(&files, markers);
        assert!(hits.is_empty(), "encrypted store, {point}: {hits:?}");
        points += 1;
    });
    assert_eq!(points, 3);
}

#[test]
fn every_key_space_reads_back_from_the_log_after_the_fold_and_after_a_reopen() {
    let dir = testing::fresh_dir("encryption-reads");
    let key = key(2);
    let mut expected = Expected::default();
    let store = Store::open_with(&dir, options(Some(&key))).unwrap();
    assert!(store.is_encrypted());
    keep_revisions(&store, &mut expected, 2);
    window_revisions(&store, &mut expected, 2);
    workload(&store, &mut expected, 6);
    check_reads(&store, &expected);
    store.fold().unwrap();
    check_reads(&store, &expected);
    // The put reads its record in the tables: the fold took the backlog.
    let (&oid, &(_, tid)) = expected.records.iter().next().unwrap();
    let folded = marker("folded-derivation", 0).into_bytes();
    store
        .derivation_put(oid, tid, KIND, "folded", &folded, None)
        .unwrap();
    let got = store.derivation_get(oid, tid, KIND, "folded").unwrap();
    assert_eq!(got, Some(folded));
    workload(&store, &mut expected, 3);
    drop(store);
    let store = Store::open_with(&dir, options(Some(&key))).unwrap();
    check_reads(&store, &expected);
    // Each stored frame has the flag and no typed-field slot.
    let frames = testing::stored_frames(&store).unwrap();
    assert!(frames.len() > 9 * 6, "{}", frames.len());
    for space in [
        KeySpace::PackWindow,
        KeySpace::PackMarks,
        KeySpace::PackKept,
    ] {
        assert!(frames.iter().any(|frame| frame.space == space), "{space:?}");
    }
    for frame in &frames {
        assert_eq!(frame.frame[1], FLAG_SEALED, "{:?}", frame.space);
        assert_eq!(&frame.frame[20..22], &[0, 0], "{:?}", frame.space);
    }
    for &(oid, tid) in expected.windowed.keys() {
        assert!(store.load_serial(oid, tid).is_err(), "{oid:?}");
    }
    drop(store);
    let store = Store::open_read_only_with(&dir, options(Some(&key))).unwrap();
    check_reads(&store, &expected);
    drop(store);
    // The revert opens each row of the window with the key.
    let store = Store::open_with(&dir, options(Some(&key))).unwrap();
    let reverted = store.pack_revert().unwrap();
    assert!(
        reverted.records >= expected.windowed.len() as u64,
        "{reverted:?}"
    );
    for (&(oid, tid), pickle) in &expected.windowed {
        assert_eq!(&store.load_serial(oid, tid).unwrap(), pickle, "{oid:?}");
    }
}

/// The opens that take options: the writer, the read-only opens and the
/// repairing open.
type Open = fn(&Path, Options) -> zoe_core::Result<Store>;

const OPENS: [(&str, Open); 4] = [
    ("writer", |dir, options| Store::open_with(dir, options)),
    ("read-only", |dir, options| {
        Store::open_read_only_with(dir, options)
    }),
    ("tables", |dir, options| {
        Store::open_read_only_tables(dir, options)
    }),
    ("repairing", |dir, options| {
        Store::open_read_only_repairing(dir, options)
    }),
];

/// Return the hex text of the bytes of `key`, as a key file holds it.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn a_wrong_key_or_no_key_gives_no_data_and_a_plain_store_refuses_a_key() {
    let root = testing::fresh_dir("encryption-keys");
    let dir = root.join("encrypted");
    let right = key(3);
    let wrong = key(4);
    let mut expected = Expected::default();
    {
        let store = Store::open_with(&dir, options(Some(&right))).unwrap();
        workload(&store, &mut expected, 2);
        keep_revisions(&store, &mut expected, 1);
    }
    let texts = [hex(&key_bytes(3)), hex(&key_bytes(4))];
    for (kind, open) in OPENS {
        match open(&dir, options(Some(&wrong))) {
            Err(ZoeError::WrongKey {
                store,
                given,
                folder,
            }) => {
                assert_eq!(store, right.key_id(), "{kind}");
                assert_eq!(given, wrong.key_id(), "{kind}");
                assert_eq!(
                    canonical(&folder.clone().unwrap()),
                    canonical(&dir),
                    "{kind}"
                );
                let error = ZoeError::WrongKey {
                    store,
                    given,
                    folder,
                };
                let text = format!("{error} {error:?}");
                assert!(text.contains(&right.key_id().to_string()), "{text}");
                for key in &texts {
                    assert!(!text.contains(&key[..16]), "{kind}: {text}");
                }
            }
            Err(other) => panic!("{kind}, wrong key: {other}"),
            Ok(_) => panic!("{kind}: a wrong key opened the store"),
        }
        match open(&dir, options(None)) {
            Err(ZoeError::KeyRequired) => {}
            Err(other) => panic!("{kind}, no key: {other}"),
            Ok(_) => panic!("{kind}: no key opened the store"),
        }
    }
    assert!(matches!(
        Store::open_read_only(&dir),
        Err(ZoeError::KeyRequired)
    ));
    // A writer open never opens without the key.
    let without = Options {
        without_key: true,
        ..options(None)
    };
    assert!(matches!(
        Store::open_with(&dir, without.clone()),
        Err(ZoeError::KeyRequired)
    ));
    // A read-only open without the key opens, for the scrub, and reads no
    // payload.
    let store = Store::open_read_only_with(&dir, without).unwrap();
    let (&oid, (_, tid)) = expected.records.iter().next().unwrap();
    assert!(matches!(store.load(oid), Err(ZoeError::KeyRequired)));
    assert!(matches!(
        store.load_before(oid, Tid::MAX),
        Err(ZoeError::KeyRequired)
    ));
    match store.iterator(None, None) {
        Ok(mut txns) => assert!(txns.any(|txn| matches!(txn, Err(ZoeError::KeyRequired)))),
        Err(error) => assert!(matches!(error, ZoeError::KeyRequired), "{error}"),
    }
    assert!(matches!(
        store.kv_get(Flavour::Durable, "registry", b"k0"),
        Err(ZoeError::KeyRequired)
    ));
    assert!(matches!(
        store.text_before(CATALOG, INDEX, 0, Tid::MAX),
        Err(ZoeError::KeyRequired)
    ));
    assert!(matches!(
        store.derivation_get(oid, *tid, KIND, ""),
        Err(ZoeError::KeyRequired)
    ));
    assert!(matches!(
        store.outbox_read(TOPIC, CONSUMER, Some(Tid::ZERO), 10),
        Err(ZoeError::KeyRequired)
    ));
    assert!(matches!(store.marks(None, 10), Err(ZoeError::KeyRequired)));
    let (&(kept_oid, kept_tid), _) = expected.kept.iter().next().unwrap();
    assert!(matches!(
        store.load_serial(kept_oid, kept_tid),
        Err(ZoeError::KeyRequired)
    ));
    let report = store.scrub(&mut |_| std::ops::ControlFlow::Continue(()));
    assert!(
        report.report().faults.is_empty(),
        "{:?}",
        report.report().faults
    );
    assert!(report.report().frames > 0);
    drop(store);

    // A plain store refuses a key. The read-only opens change no byte.
    let plain = root.join("plain");
    drop(Store::open_with(&plain, options(None)).unwrap());
    let before = files(&plain);
    for (kind, open) in OPENS.iter().rev() {
        match open(&plain, options(Some(&right))) {
            Err(ZoeError::NotEncrypted) => {}
            Err(other) => panic!("{kind}, plain store: {other}"),
            Ok(_) => panic!("{kind}: a plain store opened with a key"),
        }
        if *kind != "writer" {
            assert!(files(&plain) == before, "the {kind} open changed a byte");
        }
    }
    let store = Store::open_with(&plain, options(None)).unwrap();
    assert!(!store.is_encrypted());
}

#[test]
fn a_rekey_keeps_every_read_and_the_old_key_then_fails() {
    let dir = testing::fresh_dir("encryption-rekey");
    let old = key(5);
    let new = key(6);
    let mut expected = Expected::default();
    let store = Store::open_with(&dir, options(Some(&old))).unwrap();
    workload(&store, &mut expected, 3);
    // The store lock stops a rekey while the store is open.
    assert!(matches!(
        Store::rekey(&dir, &old, &new),
        Err(ZoeError::Locked)
    ));
    drop(store);
    // A rekey with a wrong current key changes nothing.
    assert!(matches!(
        Store::rekey(&dir, &new, &old),
        Err(ZoeError::WrongKey { .. })
    ));
    Store::rekey(&dir, &old, &new).unwrap();
    let store = Store::open_with(&dir, options(Some(&new))).unwrap();
    check_reads(&store, &expected);
    workload(&store, &mut expected, 2);
    drop(store);
    match Store::open_with(&dir, options(Some(&old))) {
        Err(ZoeError::WrongKey { store, given, .. }) => {
            assert_eq!(store, new.key_id());
            assert_eq!(given, old.key_id());
        }
        Err(other) => panic!("the old key: {other}"),
        Ok(_) => panic!("the old key opened the store"),
    }
    let store = Store::open_read_only_with(&dir, options(Some(&new))).unwrap();
    check_reads(&store, &expected);
    drop(store);
    // A plain store has no key to change.
    let plain = testing::fresh_dir("encryption-rekey-plain");
    drop(Store::open_with(&plain, options(None)).unwrap());
    assert!(matches!(
        Store::rekey(&plain, &old, &new),
        Err(ZoeError::NotEncrypted)
    ));
}

/// Open the store of `vfs` with `key`.
fn open_vfs(vfs: MemVfs, key: &WrappingKey) -> zoe_core::Result<Store> {
    Store::open_full(vfs, SystemClock, options(Some(key)))
}

#[test]
fn every_crash_image_opens_with_the_key_and_keeps_each_acknowledged_commit() {
    let key = key(7);
    // The record starts before the creation, so the images cover the write
    // of the row `encryption` too.
    let vfs = MemVfs::new();
    let store = open_vfs(vfs.clone(), &key).unwrap();
    vfs.mark("created");
    let mut commits = Vec::new();
    let mut markers = Vec::new();
    for n in 0..5 {
        if n == 3 {
            store.fold().unwrap();
            vfs.mark("folded");
        }
        let oid = new_oid(&store);
        let pickle = marker("crash", n);
        commits.push((oid, commit(&store, oid, Tid::ZERO, pickle.as_bytes())));
        markers.push(pickle);
        vfs.mark(&format!("acknowledged {n}"));
    }
    let images: Vec<CrashImage> = vfs.crash_images();
    drop(store);
    assert!(images.iter().any(|image| image.is_after("acknowledged 4")));
    for image in &images {
        let hits = found(&mem_files(&image.vfs()), &markers);
        assert!(hits.is_empty(), "{image:?}: {hits:?}");
        let store =
            open_vfs(image.vfs(), &key).unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
        assert!(store.is_encrypted(), "{image:?}");
        let held: Vec<bool> = commits
            .iter()
            .map(|&(oid, tid)| match store.load(oid) {
                Ok((_, serial)) => {
                    assert_eq!(serial, tid, "{image:?}");
                    true
                }
                Err(ZoeError::NotFound { .. }) => false,
                Err(e) => panic!("{image:?}: {oid:?}: {e}"),
            })
            .collect();
        let prefix = held.iter().take_while(|&&p| p).count();
        assert!(held[prefix..].iter().all(|&p| !p), "{image:?}: {held:?}");
        for (n, &p) in held.iter().enumerate() {
            if image.is_after(&format!("acknowledged {n}")) {
                assert!(p, "{image:?}: acknowledged commit {n} is lost");
            }
        }
    }
}

/// Return the nonce of each stored frame of `store`, and check that each
/// frame has the flag.
fn stored_nonces(store: &Store) -> Vec<[u8; NONCE_LEN]> {
    testing::stored_frames(store)
        .unwrap()
        .iter()
        .map(|frame| {
            assert_eq!(frame.frame[1], FLAG_SEALED, "{:?}", frame.space);
            frame.frame[HEADER_LEN..HEADER_LEN + NONCE_LEN]
                .try_into()
                .unwrap()
        })
        .collect()
}

/// Add `nonces` to `given`, and fail when one of them is there already.
fn add_unique(given: &mut BTreeSet<[u8; NONCE_LEN]>, nonces: Vec<[u8; NONCE_LEN]>) {
    for nonce in nonces {
        assert!(given.insert(nonce), "the nonce {nonce:02x?} came twice");
    }
}

#[test]
fn no_two_frames_share_a_nonce_across_restores_a_pack_and_reopens() {
    let key = key(8);
    let vfs = MemVfs::new();
    let mut given = BTreeSet::new();
    let mut expected = Expected::default();

    let store = open_vfs(vfs.clone(), &key).unwrap();
    workload(&store, &mut expected, 4);
    // Each oid gets two more revisions, so a pack has records to remove
    // and transaction rows to write again with a lower oid count.
    let oids: Vec<Oid> = expected.records.keys().copied().collect();
    for round in 0..2 {
        let writes: Vec<(Oid, Tid, Vec<u8>)> = oids
            .iter()
            .map(|&oid| {
                let (_, serial) = store.load(oid).unwrap();
                (oid, serial, marker("revision", round).into_bytes())
            })
            .collect();
        testing::commit_all(&store, &writes);
    }
    add_unique(&mut given, testing::sealed_nonces(&store));
    drop(store);

    // A reopen draws a new seed. A restore transaction copies records with
    // a tid of the client.
    let store = open_vfs(vfs.clone(), &key).unwrap();
    let tid = Tid(store.last_transaction().0 + 1000);
    let mut txn = store.tpc_begin_restore(tid, b"copy", b"", b"").unwrap();
    let copied = new_oid(&store);
    txn.restore(copied, Some(&b"a restored record"[..]))
        .unwrap();
    txn.restore(oids[0], Some(&b"a restored revision"[..]))
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    let report = store.pack(store.last_transaction()).unwrap();
    assert!(report.records > 0, "the pack removed nothing");
    workload(&store, &mut expected, 2);
    let nonces = testing::sealed_nonces(&store);
    let stored = stored_nonces(&store);
    add_unique(&mut given, nonces);
    drop(store);

    let store = open_vfs(vfs.clone(), &key).unwrap();
    workload(&store, &mut expected, 1);
    let stored_last = stored_nonces(&store);
    add_unique(&mut given, testing::sealed_nonces(&store));

    // No two stored frames share a nonce, and each stored frame was sealed
    // under a nonce that a seal gave.
    for stored in [stored, stored_last] {
        let unique: BTreeSet<_> = stored.iter().copied().collect();
        assert_eq!(
            unique.len(),
            stored.len(),
            "two stored frames share a nonce"
        );
        assert!(
            unique.is_subset(&given),
            "a stored frame has a nonce no seal gave"
        );
    }
    assert_eq!(store.load(copied).unwrap().0, b"a restored record".to_vec());
}

#[test]
fn a_fork_of_an_encrypted_store_is_encrypted_and_one_key_opens_every_level() {
    let root = testing::fresh_dir("encryption-fork");
    let base_dir = root.join("base");
    let fork_dir = root.join("fork");
    let key = key(9);
    let mut expected = Expected::default();
    {
        let store = Store::open_with(&base_dir, options(Some(&key))).unwrap();
        workload(&store, &mut expected, 3);
    }
    let base_files = files(&base_dir);
    // No key, or a wrong key, makes no fork.
    assert!(matches!(
        Store::create_fork(&base_dir, root.join("none"), None, None),
        Err(ZoeError::KeyRequired)
    ));
    Store::create_fork_with(&base_dir, &fork_dir, None, None, Some(&key)).unwrap();
    let store = Store::open_with(&fork_dir, options(Some(&key))).unwrap();
    assert!(store.is_encrypted());
    // The fork reads the records of the base, and its first write to a
    // namespace copies the rows of the base into the overlay.
    for (&oid, (pickle, tid)) in &expected.records {
        assert_eq!(store.load(oid).unwrap(), (pickle.clone(), *tid));
    }
    // The derivations of the base read through the fork, and a put on a
    // record of the base goes to the overlay.
    for (&(oid, tid), value) in &expected.derived {
        let got = store.derivation_get(oid, tid, KIND, "").unwrap();
        assert_eq!(got.as_ref(), Some(value));
    }
    let (&base_oid, &(_, base_tid)) = expected.records.iter().next().unwrap();
    let derived = marker("fork-derivation", 0).into_bytes();
    store
        .derivation_put(base_oid, base_tid, KIND, "fork", &derived, None)
        .unwrap();
    let got = store.derivation_get(base_oid, base_tid, KIND, "fork");
    assert_eq!(got.unwrap(), Some(derived));
    let oid = new_oid(&store);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(oid, Tid::ZERO, marker("fork-pickle", 0).as_bytes())
        .unwrap();
    txn.kv_set(
        Flavour::Durable,
        "registry",
        b"fork",
        marker("fork-value", 0).as_bytes(),
        None,
    )
    .unwrap();
    txn.outbox_put(TOPIC, marker("fork-message", 0).as_bytes())
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    for (row, value) in &expected.durable {
        let got = store.kv_get(Flavour::Durable, "registry", row).unwrap();
        assert_eq!(got.as_ref(), Some(value));
    }
    // The fork writes a record of the base twice. The pack of the overlay
    // removes the older revision and writes the row of its transaction
    // again, with the other record that stays.
    let mut base_records = expected.records.iter().skip(1);
    let (&twice, &(_, twice_serial)) = base_records.next().unwrap();
    let (&once, &(_, once_serial)) = base_records.next().unwrap();
    let pack_user = marker("fork-pack-user", 0);
    let mut txn = store.tpc_begin(pack_user.as_bytes(), b"", b"").unwrap();
    txn.store(twice, twice_serial, marker("fork-pack-old", 0).as_bytes())
        .unwrap();
    txn.store(once, once_serial, marker("fork-pack-kept", 0).as_bytes())
        .unwrap();
    txn.vote().unwrap();
    let first = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(twice, first, marker("fork-pack-new", 0).as_bytes())
        .unwrap();
    txn.vote().unwrap();
    let second = txn.finish().unwrap();
    let report = store.pack(second).unwrap();
    assert_eq!(report.records, 1);
    let new = (marker("fork-pack-new", 0).into_bytes(), second);
    assert_eq!(store.load(twice).unwrap(), new);
    let kept = (marker("fork-pack-kept", 0).into_bytes(), first);
    assert_eq!(store.load(once).unwrap(), kept);
    let row = store
        .iterator(Some(first), Some(first))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(row.user, pack_user.as_bytes());
    assert_eq!(row.records.len(), 1);
    for frame in testing::stored_frames(&store).unwrap() {
        assert_eq!(frame.frame[1], FLAG_SEALED, "{:?}", frame.space);
    }
    drop(store);
    let mut markers = expected.markers.clone();
    markers.push(marker("fork-pickle", 0));
    markers.push(marker("fork-value", 0));
    markers.push(marker("fork-message", 0));
    markers.push(marker("fork-derivation", 0));
    for what in [
        "fork-pack-user",
        "fork-pack-old",
        "fork-pack-kept",
        "fork-pack-new",
    ] {
        markers.push(marker(what, 0));
    }
    let hits = found(&files(&fork_dir), &markers);
    assert!(hits.is_empty(), "{hits:?}");
    assert!(files(&base_dir) == base_files, "a byte of the base changed");

    // The overlay has a data key of its own: a rekey of the base alone
    // leaves the overlay under the old key, and the open then fails on the
    // base, with its folder.
    let other = self::key(10);
    Store::rekey(&base_dir, &key, &other).unwrap();
    match Store::open_with(&fork_dir, options(Some(&key))) {
        Err(ZoeError::Fork(text)) => panic!("the base: {text}"),
        Err(ZoeError::WrongKey { folder, store, .. }) => {
            assert_eq!(store, other.key_id());
            assert_eq!(canonical(&folder.unwrap()), canonical(&base_dir));
        }
        Err(other) => panic!("the base: {other}"),
        Ok(_) => panic!("the old key opened the base"),
    }
    match Store::open_with(&fork_dir, options(Some(&other))) {
        Err(ZoeError::WrongKey { folder, store, .. }) => {
            assert_eq!(store, key.key_id());
            assert_eq!(canonical(&folder.unwrap()), canonical(&fork_dir));
        }
        Err(other) => panic!("the overlay: {other}"),
        Ok(_) => panic!("the new key opened the overlay"),
    }
    Store::rekey(&fork_dir, &key, &other).unwrap();
    let store = Store::open_with(&fork_dir, options(Some(&other))).unwrap();
    assert_eq!(
        store.load(oid).unwrap().0,
        marker("fork-pickle", 0).into_bytes()
    );
}

#[test]
fn an_encrypted_store_takes_no_blob_file_by_its_path() {
    let root = testing::fresh_dir("encryption-blobs");
    let dir = root.join("store");
    let store = Store::open_with(&dir, options(Some(&key(11)))).unwrap();
    assert!(matches!(store.blob_temp_dir(), Err(ZoeError::Protocol(_))));
    let oid = new_oid(&store);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let path = root.join("client.tmp");
    std::fs::write(&path, b"a blob").unwrap();
    assert!(matches!(
        txn.store_blob_at(oid, Tid::ZERO, b"a pickle", &path),
        Err(ZoeError::Protocol(_))
    ));
    assert!(matches!(
        txn.store_blob_shared(oid, Tid::ZERO, b"a pickle", "client.tmp"),
        Err(ZoeError::Protocol(_))
    ));
    assert!(path.exists(), "a refused call leaves the file in its place");
    drop(txn);
    assert!(
        !dir.join("blobs").exists(),
        "the store made a blob directory"
    );
}
