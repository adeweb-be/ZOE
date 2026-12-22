//! The unit tests of the backups, the restores and the checks of a
//! backup.

use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use zoe_core::crypt::WrappingKey;
use zoe_core::{DurableRow, Flavour, Oid, Options, Store, Tid, TxnInfo, ZoeError};

use super::backup::{TEMP_SUFFIX, lock_dir};
use super::chain::{dump_name, parse_name};
use super::check::CHECK_PREFIX;
use super::dump::{HASH, HEADER};
use super::restore::{DATABASE, WORK_SUFFIX};
use super::*;
use crate::filestorage::tests::test_dir;
use crate::fsutil::sibling;

/// Compare the dumps in `dumps` with `store`, through a copy in
/// `scratch`.
fn check_dumps(store: &Store, dumps: &Path, scratch: &Path) -> Result<BackupCheck, Error> {
    verify_backup(dumps, scratch, || Ok::<_, Error>(store))
}

/// The record of a blob.
const BLOB_RECORD: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// A record of a `PersistentMapping` that holds `value`, with no
/// reference.
fn pickle(value: &[u8]) -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
    pickle.extend_from_slice(b"\x80\x03}q\x00X\x01\x00\x00\x00vq\x01C");
    pickle.push(u8::try_from(value.len()).unwrap());
    pickle.extend_from_slice(value);
    pickle.extend_from_slice(b"q\x02s.");
    pickle
}

/// A write of a restore transaction: a pickle, a deletion or a blob.
enum W<'a> {
    Data(u64, &'a [u8]),
    Delete(u64),
    Blob(u64, &'a [u8]),
}

/// Commit a restore transaction at `tid` with `writes`.
fn commit(store: &Store, tid: u64, writes: &[W<'_>]) {
    let description = format!("at {tid}");
    let mut txn = store
        .tpc_begin_restore(Tid(tid), b"user", description.as_bytes(), b"ext")
        .unwrap();
    for write in writes {
        match write {
            W::Data(oid, data) => txn.restore(Oid(*oid), Some(data)).unwrap(),
            W::Delete(oid) => txn.restore(Oid(*oid), None).unwrap(),
            W::Blob(oid, bytes) => {
                let mut file = store.new_blob_file().unwrap();
                file.write_all(bytes).unwrap();
                txn.restore_blob(Oid(*oid), BLOB_RECORD, file).unwrap();
            }
        }
    }
    txn.vote().unwrap();
    assert_eq!(txn.finish().unwrap(), Tid(tid));
}

/// A store in `dir` with two transactions, a deletion, a blob and a
/// sequence.
fn sample(dir: &Path) -> Store {
    let store = Store::open(dir).unwrap();
    commit(&store, 100, &[W::Data(1, b"one"), W::Data(2, b"two")]);
    commit(&store, 200, &[W::Delete(2), W::Blob(3, &[7; 70_000])]);
    for _ in 0..3 {
        store.sequence("intids").next().unwrap();
    }
    store
}

fn transactions(store: &Store) -> Vec<TxnInfo> {
    store
        .iterator(None, None)
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn blob(store: &Store, oid: u64, tid: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    store
        .open_blob(Oid(oid), Tid(tid))
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

/// The dump files of `dir`, in name order.
fn dump_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    files.sort();
    files
}

/// A write of a namespace: a flavour, a name, a key and a value or
/// `None` for a delete.
type KvWrite<'a> = (zoe_core::Flavour, &'a str, &'a [u8], Option<&'a [u8]>);

/// Commit `writes` of the namespaces in a normal transaction. Return
/// the tid.
fn commit_kv(store: &Store, writes: &[KvWrite<'_>]) -> Tid {
    use zoe_core::Flavour;
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for &(flavour, name, key, value) in writes {
        match value {
            Some(value) => {
                let ttl =
                    (flavour == Flavour::Ephemeral).then(|| std::time::Duration::from_secs(3600));
                txn.kv_set(flavour, name, key, value, ttl).unwrap();
            }
            None => txn.kv_delete(flavour, name, key).unwrap(),
        }
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

#[test]
fn a_dump_holds_every_durable_row_and_the_restore_writes_those_of_the_last_dump() {
    use zoe_core::Flavour::{Durable, Ephemeral};
    let dir = test_dir("backup-durable");
    let (source, dumps, target) = (dir.join("store"), dir.join("dumps"), dir.join("target"));
    let store = sample(&source);
    let first = commit_kv(
        &store,
        &[
            (Durable, "registry", b"a", Some(b"1")),
            (Durable, "registry", b"b", Some(b"2")),
            (Ephemeral, "sessions", b"s", Some(b"secret")),
        ],
    );
    let full = backup(&store, &dumps).unwrap();
    // Two keys and the generation row; the ephemeral row stays out.
    assert_eq!(full.durable_rows, 3);
    let second = commit_kv(
        &store,
        &[
            (Durable, "registry", b"a", None),
            (Durable, "registry", b"c", Some(b"3")),
            (Durable, "other", b"x", Some(b"4")),
        ],
    );
    let incremental = backup(&store, &dumps).unwrap();
    assert_eq!(incremental.durable_rows, 5);
    // A backup with nothing new writes nothing.
    assert_eq!(backup(&store, &dumps).unwrap().dump, None);
    assert!(
        check_dumps(&store, &dumps, &dir)
            .unwrap()
            .differences
            .is_empty()
    );
    drop(store);

    let restored = restore(&dumps, &target).unwrap();
    assert_eq!(restored.durable_rows, 5);
    let copy = Store::open(&target).unwrap();
    let get = |name, key: &[u8]| copy.kv_get(Durable, name, key).unwrap();
    assert_eq!(get("registry", b"a"), None);
    assert_eq!(get("registry", b"b").as_deref(), Some(&b"2"[..]));
    assert_eq!(get("registry", b"c").as_deref(), Some(&b"3"[..]));
    assert_eq!(get("other", b"x").as_deref(), Some(&b"4"[..]));
    assert_eq!(copy.kv_generation("registry").unwrap(), second);
    assert!(first < second);
    assert_eq!(copy.kv_get(Ephemeral, "sessions", b"s").unwrap(), None);
    // The rows of the restored store verify: no generation after its
    // last tid. The pickles of the sample are not real pickles.
    let report = crate::verify(&copy, None);
    assert!(report.checksums.is_empty(), "{report:?}");
    assert_eq!(report.durable_keys, 3);
    drop(copy);
    let _ = fs::remove_dir_all(&dir);
}

/// A store in `dir` whose last commit writes a namespace only, then
/// packed at that commit, as `zoe pack --days 0` packs. The root holds a
/// real pickle, so the pack can read its references.
fn packed_with_an_empty_tail(dir: &Path) -> (Store, Tid) {
    use zoe_core::Flavour::Durable;
    let store = Store::open(dir).unwrap();
    let root = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01.";
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(0), Tid::ZERO, root).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    let last = commit_kv(&store, &[(Durable, "registry", b"title", Some(b"site"))]);
    store.pack(last).unwrap();
    (store, last)
}

#[test]
fn a_backup_after_a_pack_at_an_empty_last_commit_continues() {
    use zoe_core::Flavour::Durable;
    let dir = test_dir("backup-pack-empty-tail");
    let (source, dumps) = (dir.join("store"), dir.join("dumps"));
    let store = Store::open(&source).unwrap();
    let root = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01.";
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(0), Tid::ZERO, root).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    let last = commit_kv(&store, &[(Durable, "registry", b"a", Some(b"1"))]);
    backup(&store, &dumps).unwrap();
    // The pack at the last tid keeps the row of the last commit, which
    // the dumps end at.
    store.pack(last).unwrap();
    commit_kv(&store, &[(Durable, "registry", b"b", Some(b"2"))]);
    let next = backup(&store, &dumps).unwrap();
    assert_eq!(next.after, last);
    assert!(next.dump.is_some());
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_backup_after_a_gc_pack_that_empties_the_last_commit_continues() {
    use zoe_core::Flavour::Durable;
    let dir = test_dir("backup-gc-pack-tail");
    let (source, dumps) = (dir.join("store"), dir.join("dumps"));
    let store = Store::open(&source).unwrap();
    let mapping = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01.";
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(0), Tid::ZERO, mapping).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    // The last commit writes only an object that nothing refers to.
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(1), Tid::ZERO, mapping).unwrap();
    txn.vote().unwrap();
    let last = txn.finish().unwrap();
    backup(&store, &dumps).unwrap();
    // The pack removes the only record of the last commit, and keeps
    // its row, which the dumps end at.
    store.pack(last).unwrap();
    assert!(store.load(Oid(1)).is_err());
    assert_eq!(store.last_transaction(), last);
    commit_kv(&store, &[(Durable, "registry", b"b", Some(b"2"))]);
    let next = backup(&store, &dumps).unwrap();
    assert_eq!(next.after, last);
    assert!(next.dump.is_some());
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_restore_after_a_pack_at_an_empty_last_commit_has_the_same_last_tid() {
    let dir = test_dir("restore-pack-empty-tail");
    let (source, dumps, target) = (dir.join("store"), dir.join("dumps"), dir.join("target"));
    let (store, last) = packed_with_an_empty_tail(&source);
    backup(&store, &dumps).unwrap();
    drop(store);
    restore(&dumps, &target).unwrap();
    let copy = Store::open(&target).unwrap();
    assert_eq!(copy.last_transaction(), last);
    assert_eq!(copy.kv_generation("registry").unwrap(), last);
    let report = crate::verify(&copy, None);
    assert_eq!(report.problems(), 0, "{report:?}");
    drop(copy);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_check_of_a_backup_finds_a_durable_row_that_differs() {
    use zoe_core::Flavour::Durable;
    let dir = test_dir("backup-durable-check");
    let (source, dumps) = (dir.join("store"), dir.join("dumps"));
    let store = sample(&source);
    commit_kv(&store, &[(Durable, "registry", b"title", Some(b"site"))]);
    backup(&store, &dumps).unwrap();
    // A change of the row that no commit made: the dumps differ.
    let write_row = |payload: &[u8]| {
        let row = DurableRow {
            name: "registry".to_owned(),
            key: b"title".to_vec(),
            payload: payload.to_vec(),
        };
        store.kv_restore_durable(&[row]).unwrap();
    };
    write_row(b"other");
    let check = check_dumps(&store, &dumps, &dir).unwrap();
    assert_eq!(check.differences.len(), 1, "{:?}", check.differences);
    let text = &check.differences[0];
    assert!(
        text.contains("\"registry\"") && text.contains("another value"),
        "{text}"
    );
    assert!(!text.contains("title"), "a difference names no key: {text}");
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_restore_refuses_a_dump_of_version_1() {
    let dir = test_dir("backup-version-1");
    let (source, dumps, target) = (dir.join("store"), dir.join("dumps"), dir.join("target"));
    let store = sample(&source);
    let full = backup(&store, &dumps).unwrap();
    drop(store);
    // A dump of version 1 gets the refusal of an unknown version, 7.
    let path = full.dump.unwrap();
    let good = fs::read(&path).unwrap();
    let mut refusals = Vec::new();
    for version in [1, 7] {
        let mut bytes = good.clone();
        bytes[7] = version;
        let end = bytes.len() - HASH;
        let hash = blake3::hash(&bytes[..end]);
        bytes[end..].copy_from_slice(hash.as_bytes());
        fs::write(&path, bytes).unwrap();
        let error = restore(&dumps, &target).unwrap_err();
        assert!(
            matches!(&error, Error::Dump { reason, .. } if reason == "not a dump file of ZOE"),
            "version {version}: {error}"
        );
        assert!(!target.exists(), "version {version} left a target");
        refusals.push(error.to_string());
    }
    assert_eq!(refusals[0], refusals[1]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_name_gives_back_its_tids() {
    let name = dump_name(Tid(0), Tid(0x03f6_db4f_2222_2222));
    assert_eq!(name, "0000000000000000-03f6db4f22222222.zoedump");
    assert_eq!(
        parse_name(&name),
        Some((Tid(0), Tid(0x03f6_db4f_2222_2222)))
    );
    for other in [
        "0000000000000000-03F6DB4F22222222.zoedump",
        "0000000000000000-03f6db4f2222222.zoedump",
        "0000000000000000-03f6db4f22222222.zoedump.tmp",
        "0000000000000000_03f6db4f22222222.zoedump",
        "+000000000000000-03f6db4f22222222.zoedump",
    ] {
        assert_eq!(parse_name(other), None, "{other}");
    }
}

#[test]
fn a_restore_gives_back_the_store() {
    let dir = test_dir("backup-round-trip");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let store = sample(&source);
    let full = backup(&store, &dumps).unwrap();
    assert_eq!((full.after, full.last), (Tid::ZERO, Tid(200)));
    assert_eq!((full.transactions, full.records, full.blobs), (2, 4, 1));
    assert_eq!((full.blob_bytes, full.sequences), (70_000, 1));

    commit(
        &store,
        300,
        &[W::Data(1, b"one again"), W::Data(4, b"four")],
    );
    let mut empty = store.tpc_begin(b"", b"empty", b"").unwrap();
    empty.vote().unwrap();
    empty.finish().unwrap();
    // A second block of the sequence: its end is in the next dump.
    let sequence = store.sequence("intids");
    let last_value = (0..120).map(|_| sequence.next().unwrap()).max().unwrap();
    let incremental = backup(&store, &dumps).unwrap();
    assert_eq!(incremental.after, Tid(200));
    assert_eq!(incremental.transactions, 2);
    drop(store);

    let restored = restore(&dumps, &target).unwrap();
    assert_eq!((restored.dumps, restored.transactions), (2, 4));
    assert_eq!(
        (restored.records, restored.blobs, restored.sequences),
        (6, 1, 1)
    );
    assert!(!sibling(&target, WORK_SUFFIX).unwrap().exists());

    let source = Store::open(&source).unwrap();
    let target = Store::open(&target).unwrap();
    assert_eq!(transactions(&source), transactions(&target));
    assert_eq!(source.last_transaction(), target.last_transaction());
    assert_eq!(blob(&target, 3, 200), vec![7; 70_000]);
    assert_eq!(
        source.load_blob(Oid(3), Tid(200)).unwrap(),
        target.load_blob(Oid(3), Tid(200)).unwrap()
    );
    assert!(target.sequence("intids").next().unwrap() > last_value);
    assert!(target.new_oid().unwrap() > Oid(4));
    drop((source, target));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_backup_writes_a_new_file_and_nothing_when_nothing_is_new() {
    let dir = test_dir("backup-files");
    let (source, dumps) = (dir.join("source"), dir.join("dumps"));
    let store = sample(&source);
    backup(&store, &dumps).unwrap();
    let first = dump_files(&dumps);
    assert_eq!(first.len(), 1);
    let bytes = fs::read(&first[0]).unwrap();

    // Nothing new: nothing written.
    let nothing = backup(&store, &dumps).unwrap();
    assert_eq!(nothing.dump, None);
    assert_eq!(dump_files(&dumps), first);

    // A stopped backup leaves a temporary file. The next one removes it.
    let leftover = dumps.join(format!("{}{TEMP_SUFFIX}", dump_name(Tid(200), Tid(250))));
    fs::write(&leftover, b"partial").unwrap();
    let foreign = dumps.join("notes.txt");
    fs::write(&foreign, b"kept").unwrap();
    commit(&store, 300, &[W::Data(1, b"one again")]);
    let written = backup(&store, &dumps).unwrap();
    let name = dump_name(Tid(200), Tid(300));
    assert_eq!(written.dump, Some(dumps.join(&name)));
    assert!(!leftover.exists());
    assert!(foreign.exists());
    assert_eq!(fs::read(&first[0]).unwrap(), bytes);
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn an_empty_store_gives_a_full_dump_that_a_later_dump_follows() {
    let dir = test_dir("backup-empty");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let store = Store::open(&source).unwrap();
    let empty = backup(&store, &dumps).unwrap();
    assert_eq!(empty.dump, Some(dumps.join(dump_name(Tid(0), Tid(0)))));
    assert_eq!(backup(&store, &dumps).unwrap().dump, None);
    commit(&store, 100, &[W::Data(1, b"one")]);
    backup(&store, &dumps).unwrap();
    drop(store);
    let restored = restore(&dumps, &target).unwrap();
    assert_eq!((restored.dumps, restored.transactions), (2, 1));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_damaged_dump_fails_the_restore_before_it_writes_anything() {
    let dir = test_dir("backup-damage");
    let (source, dumps) = (dir.join("source"), dir.join("dumps"));
    let store = sample(&source);
    backup(&store, &dumps).unwrap();
    drop(store);
    let file = dump_files(&dumps).remove(0);
    let good = fs::read(&file).unwrap();
    let len = good.len();
    let target = dir.join("target");

    let flips = [
        0,
        9,
        20,
        HEADER,
        HEADER + 5,
        len / 2,
        len - HASH - 1,
        len - 1,
    ];
    for at in flips {
        let mut bytes = good.clone();
        bytes[at] ^= 0x01;
        fs::write(&file, &bytes).unwrap();
        let error = restore(&dumps, &target).unwrap_err();
        assert!(
            matches!(error, Error::Dump { .. }),
            "a flip at {at}: {error}"
        );
        // After the header, the hash pass finds the damage before a
        // parse reads a length.
        if at >= HEADER {
            assert!(error.to_string().contains("checksum"), "{at}: {error}");
        }
        assert!(!target.exists(), "a flip at {at} left a target");
    }
    for bytes in [
        &good[..len - 1],
        &good[..len / 2],
        &[good.clone(), vec![0]].concat(),
    ] {
        fs::write(&file, bytes).unwrap();
        let error = restore(&dumps, &target).unwrap_err();
        assert!(matches!(error, Error::Dump { .. }), "{error}");
        assert!(!target.exists());
    }
    fs::write(&file, &good).unwrap();
    restore(&dumps, &target).unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_missing_dump_breaks_the_chain() {
    let dir = test_dir("backup-chain");
    let (source, dumps) = (dir.join("source"), dir.join("dumps"));
    let store = sample(&source);
    backup(&store, &dumps).unwrap();
    for tid in [300, 400] {
        commit(&store, tid, &[W::Data(1, format!("{tid}").as_bytes())]);
        backup(&store, &dumps).unwrap();
    }
    let files = dump_files(&dumps);
    assert_eq!(files.len(), 3);
    let target = dir.join("target");

    let middle = fs::read(&files[1]).unwrap();
    fs::remove_file(&files[1]).unwrap();
    let error = restore(&dumps, &target).unwrap_err();
    assert!(error.to_string().contains("a dump is missing"), "{error}");
    // A backup does not add a dump after a gap.
    commit(&store, 500, &[W::Data(1, b"500")]);
    assert!(matches!(backup(&store, &dumps), Err(Error::Dump { .. })));
    fs::write(&files[1], &middle).unwrap();

    fs::rename(&files[0], dir.join("away")).unwrap();
    let error = restore(&dumps, &target).unwrap_err();
    assert!(
        error.to_string().contains("full dump is missing"),
        "{error}"
    );
    fs::rename(dir.join("away"), &files[0]).unwrap();

    // Two dumps that start after the same tid.
    let overlap = dumps.join(dump_name(Tid(200), Tid(350)));
    fs::copy(&files[1], &overlap).unwrap();
    let error = restore(&dumps, &target).unwrap_err();
    assert!(error.to_string().contains("the dumps overlap"), "{error}");
    fs::remove_file(&overlap).unwrap();

    // A dump under the name of another range.
    let renamed = dumps.join(dump_name(Tid(400), Tid(450)));
    fs::copy(&files[2], &renamed).unwrap();
    let error = restore(&dumps, &target).unwrap_err();
    assert!(error.to_string().contains("header"), "{error}");
    fs::remove_file(&renamed).unwrap();

    assert!(!target.exists());
    let empty = dir.join("empty");
    fs::create_dir(&empty).unwrap();
    assert!(matches!(
        restore(&empty, &target),
        Err(Error::NoDump { .. })
    ));
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_backup_refuses_the_dumps_of_another_store() {
    let dir = test_dir("backup-diverged");
    let (one, two, dumps) = (dir.join("one"), dir.join("two"), dir.join("dumps"));
    let first = sample(&one);
    backup(&first, &dumps).unwrap();
    let other = Store::open(&two).unwrap();
    commit(&other, 150, &[W::Data(1, b"other")]);
    commit(&other, 250, &[W::Data(1, b"other again")]);
    let error = backup(&other, &dumps).unwrap_err();
    assert!(matches!(error, Error::BackupDiverged { .. }), "{error}");
    // A store behind the dumps does not continue them.
    let behind = Store::open(dir.join("three")).unwrap();
    commit(&behind, 100, &[W::Data(1, b"one")]);
    let error = backup(&behind, &dumps).unwrap_err();
    assert!(matches!(error, Error::BackupDiverged { .. }), "{error}");
    // A store made after the dumps and packed after their last tid
    // does not continue them either.
    let later = Store::open(dir.join("four")).unwrap();
    commit(&later, 300, &[W::Data(0, &pickle(b"root"))]);
    commit(&later, 400, &[W::Data(1, &pickle(b"later"))]);
    later.pack(Tid(400)).unwrap();
    let error = backup(&later, &dumps).unwrap_err();
    assert!(matches!(error, Error::BackupDiverged { .. }), "{error}");
    assert!(
        error
            .to_string()
            .contains("new full dump into a new directory")
    );
    assert_eq!(dump_files(&dumps).len(), 1);
    drop((first, other, behind, later));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_backup_takes_the_lock_of_its_directory() {
    let dir = test_dir("backup-lock");
    let (source, dumps) = (dir.join("source"), dir.join("dumps"));
    let store = sample(&source);
    fs::create_dir(&dumps).unwrap();
    let held = lock_dir(&dumps).unwrap();
    assert!(matches!(backup(&store, &dumps), Err(Error::Locked { .. })));
    assert!(dump_files(&dumps).is_empty());
    drop(held);
    backup(&store, &dumps).unwrap();
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

/// Return each entry under `dir`, by path, with the bytes of a file, or
/// `None` for a directory.
fn entries(dir: &Path) -> std::collections::BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut found = std::collections::BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(next) = todo.pop() {
        for entry in fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                found.insert(path.clone(), None);
                todo.push(path);
            } else {
                let bytes = fs::read(&path).unwrap();
                found.insert(path, Some(bytes));
            }
        }
    }
    found
}

/// Check that a backup of `store` into `target` is refused, with a message
/// that names `target` and the directory `folder` of the store.
fn refused_inside(store: &Store, target: &Path, folder: &Path) {
    let error = backup(store, target).unwrap_err();
    assert!(
        matches!(error, Error::InStore { .. }),
        "{target:?}: {error}"
    );
    let message = error.to_string();
    let folder = fs::canonicalize(folder).unwrap();
    for path in [target, &folder] {
        let path = path.to_str().unwrap();
        assert!(message.contains(path), "{path}: {message}");
    }
}

#[test]
fn a_backup_writes_nothing_in_the_directories_of_the_store() {
    use std::os::unix::fs::symlink;
    let dir = test_dir("backup-inside");
    let (source, dumps, moved) = (dir.join("source"), dir.join("dumps"), dir.join("moved"));
    let links = dir.join("links");
    fs::create_dir(&links).unwrap();
    drop(sample(&source));
    // A directory in the store that exists, and links to the directories.
    let existing = source.join("existing");
    fs::create_dir(&existing).unwrap();
    symlink(&source, links.join("store")).unwrap();
    symlink(&existing, links.join("existing")).unwrap();
    symlink(source.join("blobs"), links.join("blobs")).unwrap();
    let store = Store::open_read_only(&source).unwrap();
    let before = entries(&source);
    for target in [
        source.clone(),
        existing.clone(),
        source.join("new"),
        source.join("new").join("dumps"),
        source.join("blobs"),
        source.join("blobs").join("new"),
        links.join("store"),
        links.join("store").join("new"),
        links.join("existing"),
        links.join("blobs"),
    ] {
        refused_inside(&store, &target, &source);
        assert!(entries(&source) == before, "{target:?}: the store changed");
    }

    // A directory beside the store takes the dump.
    let full = backup(&store, &dumps).unwrap();
    assert!(full.dump.is_some());
    assert!(entries(&source) == before, "a backup changed the store");
    drop(store);

    // A chain whose directory lies in the store is refused, and goes on
    // after a move of the directory out of the store.
    fs::remove_dir(&existing).unwrap();
    fs::rename(&dumps, &existing).unwrap();
    let store = Store::open(&source).unwrap();
    commit(&store, 300, &[W::Data(4, b"four")]);
    refused_inside(&store, &existing, &source);
    assert_eq!(dump_files(&existing).len(), 1);
    fs::rename(&existing, &moved).unwrap();
    let next = backup(&store, &moved).unwrap();
    assert_eq!((next.after, next.last), (Tid(200), Tid(300)));
    let target = dir.join("target");
    restore(&moved, &target).unwrap();
    let copy = Store::open(&target).unwrap();
    assert_eq!(transactions(&copy), transactions(&store));
}

#[test]
fn a_backup_writes_nothing_in_a_blob_directory_elsewhere() {
    let dir = test_dir("backup-inside-blobs");
    let (source, blobs, dumps) = (dir.join("source"), dir.join("blobs"), dir.join("dumps"));
    fs::create_dir(&blobs).unwrap();
    let options = || Options {
        blob_dir: Some(blobs.clone()),
        ..Options::default()
    };
    let store = Store::open_with(&source, options()).unwrap();
    commit(&store, 100, &[W::Data(1, b"one")]);
    let before = entries(&blobs);
    for target in [blobs.clone(), blobs.join("new")] {
        refused_inside(&store, &target, &blobs);
        assert!(entries(&blobs) == before, "{target:?}: a file is new");
    }
    backup(&store, &dumps).unwrap();
    drop(store);

    // The store has no blob yet. The next open for writes takes its blob
    // directory, and a blob goes there.
    let store = Store::open_with(&source, options()).unwrap();
    commit(&store, 200, &[W::Blob(2, b"a blob")]);
    assert_eq!(blob(&store, 2, 200), b"a blob");
}

#[test]
fn a_target_whose_database_entry_is_a_directory_or_a_dangling_link_holds_a_store() {
    let dir = test_dir("backup-target-entry");
    let (source, dumps) = (dir.join("source"), dir.join("dumps"));
    let store = sample(&source);
    backup(&store, &dumps).unwrap();
    drop(store);

    // Any entry with the name of the database file counts.
    let folder = dir.join("folder");
    fs::create_dir_all(folder.join(DATABASE)).unwrap();
    let link = dir.join("link");
    fs::create_dir(&link).unwrap();
    std::os::unix::fs::symlink(dir.join("nowhere"), link.join(DATABASE)).unwrap();
    for target in [&folder, &link] {
        match restore(&dumps, target) {
            Err(Error::Target { reason, .. }) => {
                assert!(reason.starts_with("holds a store"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_restore_writes_only_into_a_new_or_an_empty_directory() {
    let dir = test_dir("backup-target");
    let (source, dumps) = (dir.join("source"), dir.join("dumps"));
    let store = sample(&source);
    backup(&store, &dumps).unwrap();
    drop(store);

    let refused = |target: &Path| match restore(&dumps, target) {
        Err(Error::Target { reason, .. }) => reason,
        other => panic!("{other:?}"),
    };
    assert!(refused(&source).starts_with("holds a store"));
    let busy = dir.join("busy");
    fs::create_dir(&busy).unwrap();
    fs::write(busy.join("file"), b"kept").unwrap();
    assert!(refused(&busy).starts_with("not empty"));
    assert!(refused(&busy.join("file")).starts_with("not a directory"));

    // A work directory that exists can belong to another restore.
    let target = dir.join("target");
    let work = sibling(&target, WORK_SUFFIX).unwrap();
    fs::create_dir(&work).unwrap();
    assert!(refused(&target).starts_with("exists"));
    assert!(work.exists() && !target.exists());
    fs::remove_dir(&work).unwrap();

    // An empty directory takes the store, also given with a slash.
    fs::create_dir(&target).unwrap();
    let with_slash = PathBuf::from(format!("{}/", target.display()));
    restore(&dumps, &with_slash).unwrap();
    assert!(target.join(DATABASE).exists());
    assert!(!work.exists());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_check_of_a_backup_finds_each_difference() {
    let dir = test_dir("backup-check");
    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let store = sample(&source);
    backup(&store, &dumps).unwrap();

    // A commit after the dumps is no difference.
    commit(&store, 300, &[W::Data(1, b"after")]);
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());
    assert_eq!(
        (check.restored.transactions, check.restored.last_tid),
        (2, Tid(200))
    );
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    drop(store);

    // Another store with the same tids differs in a record, lacks the
    // blob and a transaction, and has an older sequence.
    let other = Store::open(dir.join("other")).unwrap();
    commit(&other, 100, &[W::Data(1, b"ONE"), W::Data(2, b"two")]);
    commit(&other, 150, &[W::Data(5, b"five")]);
    let check = check_dumps(&other, &dumps, &scratch).unwrap();
    let text = check.differences.join("\n");
    assert!(
        text.contains("oid 0x0000000000000001 at 0x0000000000000064: the record differs"),
        "{text}"
    );
    // The transaction at 150 and the object of oid 5 are at or before the
    // last tid of the first dump, where a revert of a pack gives back
    // what a chain lacks: no difference (ADR 0066, section 10). The test
    // `a_revert_of_a_pack_that_a_chain_started_after_is_no_difference`
    // checks such a difference after the first dump.
    assert!(
        !text.contains("transaction 0x0000000000000096, which the dumps do not have"),
        "{text}"
    );
    assert!(
        text.contains("lacks transaction 0x00000000000000c8"),
        "{text}"
    );
    assert!(
        text.contains("sequence \"intids\": the store has no row"),
        "{text}"
    );
    // At the last tid of the dumps, the current records of oids 1, 2
    // and 3 differ: another pickle, a deletion and a blob.
    for oid in [1, 2, 3] {
        let line = format!(
            "oid {} at 0x00000000000000c8: the current record differs",
            Oid(oid).hex()
        );
        assert!(text.contains(&line), "{text}");
    }
    assert_eq!(check.differences.len(), 6, "{text}");
    drop(other);

    // A damaged dump fails the check.
    let file = dump_files(&dumps).remove(0);
    let mut bytes = fs::read(&file).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x01;
    fs::write(&file, &bytes).unwrap();
    // The check restores the dumps before it opens the store, so it
    // fails before the open.
    let error = verify_backup(&dumps, &scratch, || -> Result<Store, Error> {
        panic!("the check opened the store")
    })
    .unwrap_err();
    assert!(matches!(error, Error::Dump { .. }), "{error}");
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn records_that_a_pack_removed_are_no_difference() {
    let dir = test_dir("backup-pack");
    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let store = Store::open(&source).unwrap();
    // Oids 1 and 2 are not reachable from the root, so a pack removes
    // every record of them at or before the pack tid.
    commit(
        &store,
        100,
        &[W::Data(0, &pickle(b"root")), W::Data(1, &pickle(b"a"))],
    );
    commit(&store, 200, &[W::Data(1, &pickle(b"b"))]);
    commit(&store, 300, &[W::Data(1, &pickle(b"c"))]);
    commit(&store, 400, &[W::Data(2, &pickle(b"d"))]);
    backup(&store, &dumps).unwrap();
    store.pack(Tid(250)).unwrap();
    assert!(store.load_serial(Oid(1), Tid(200)).is_err());
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());

    // A pack before the last tid of the dumps lets the backups go on.
    commit(&store, 500, &[W::Data(0, &pickle(b"root again"))]);
    let written = backup(&store, &dumps).unwrap();
    assert_eq!((written.after, written.transactions), (Tid(400), 1));
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());
    assert_eq!((check.restored.dumps, check.restored.transactions), (2, 5));

    // A pack at the last tid of the dumps removes only history that the
    // dumps hold, so the backups go on.
    store.pack(Tid(500)).unwrap();
    assert!(store.load_serial(Oid(0), Tid(100)).is_err());
    assert!(store.load_serial(Oid(2), Tid(400)).is_err());
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());
    commit(&store, 600, &[W::Data(0, &pickle(b"root once more"))]);
    let written = backup(&store, &dumps).unwrap();
    assert_eq!((written.after, written.transactions), (Tid(500), 1));
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());
    assert_eq!((check.restored.dumps, check.restored.transactions), (3, 6));

    // A pack after the last tid of the dumps stops the backups, and it
    // is a difference. The pack keeps the root at 600, so the last
    // transaction of the dumps stays in the store.
    commit(&store, 700, &[W::Data(3, &pickle(b"f"))]);
    store.pack(Tid(700)).unwrap();
    match backup(&store, &dumps) {
        Err(Error::BackupPacked {
            last, watermark, ..
        }) => assert_eq!((last, watermark), (Tid(600), Tid(700))),
        other => panic!("{other:?}"),
    }
    assert_eq!(dump_files(&dumps).len(), 3);
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences.len(), 1, "{:?}", check.differences);
    assert!(check.differences[0].starts_with(
        "the store was packed at tid 0x00000000000002bc, after the last tid 0x0000000000000258"
    ));
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_revert_of_a_pack_that_a_chain_started_after_is_no_difference() {
    let dir = test_dir("backup-revert");
    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let options = zoe_core::Options {
        pack_retention: 7,
        ..zoe_core::Options::default()
    };
    let store = Store::open_with(&source, options).unwrap();
    // The root refers to no object, so the pack removes each record of
    // oids 1 and 2, and the whole transaction at 150.
    commit(
        &store,
        100,
        &[
            W::Data(0, &pickle(b"root")),
            W::Data(1, &pickle(b"4")),
            W::Data(2, &pickle(b"two")),
        ],
    );
    commit(&store, 150, &[W::Data(1, &pickle(b"5"))]);
    commit(&store, 200, &[W::Data(1, &pickle(b"6")), W::Delete(2)]);
    let report = store.pack(Tid(200)).unwrap();
    assert_eq!(report.window, Some(Tid(200)));

    // A chain that starts in the window holds the packed store.
    backup(&store, &dumps).unwrap();
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());

    // The revert gives back records, a transaction and current records
    // that the chain lacks, all at or before the last tid of its first
    // dump.
    store.pack_revert().unwrap();
    assert_eq!(store.pack_watermark().unwrap(), Tid::ZERO);
    assert_eq!(store.load_serial(Oid(1), Tid(150)).unwrap(), pickle(b"5"));
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());
    // The chain lacks the current record of oid 1. The current record of
    // oid 2 is a deletion.
    assert_eq!(check.missing, 1);

    // The chain does not go on after the revert, with nothing new and with
    // a new commit.
    let refused = || match backup(&store, &dumps) {
        Err(Error::BackupReverted {
            path,
            dumps: packed,
            watermark,
        }) => assert_eq!(
            (path, packed, watermark),
            (dumps.clone(), Tid(200), Tid::ZERO)
        ),
        other => panic!("{other:?}"),
    };
    refused();
    commit(&store, 300, &[W::Data(0, &pickle(b"root again"))]);
    refused();
    assert_eq!(dump_files(&dumps).len(), 1);

    // A new full dump in a new directory holds what the revert gave back.
    let (fresh, target) = (dir.join("fresh"), dir.join("target"));
    backup(&store, &fresh).unwrap();
    let check = check_dumps(&store, &fresh, &scratch).unwrap();
    assert_eq!((check.differences, check.missing), (Vec::new(), 0));
    drop(store);
    restore(&fresh, &target).unwrap();
    let restored = Store::open(&target).unwrap();
    assert_eq!(restored.load(Oid(1)).unwrap(), (pickle(b"6"), Tid(200)));
    assert_eq!(
        restored.load_serial(Oid(1), Tid(150)).unwrap(),
        pickle(b"5")
    );
    drop(restored);

    // After the first dump, a transaction that the chain lacks still
    // differs. The chain goes on with a copy of the first dump and a commit
    // at 300. Another copy goes on with another commit at 250 and the
    // commit at 300.
    let part = dir.join("part");
    fs::create_dir(&part).unwrap();
    let full = dump_files(&dumps).remove(0);
    fs::copy(&full, part.join(full.file_name().unwrap())).unwrap();
    let next = dir.join("next");
    restore(&part, &next).unwrap();
    let next = Store::open(&next).unwrap();
    commit(&next, 300, &[W::Data(1, &pickle(b"7"))]);
    backup(&next, &dumps).unwrap();
    drop(next);
    let other = dir.join("other");
    restore(&part, &other).unwrap();
    let other = Store::open(&other).unwrap();
    commit(&other, 250, &[W::Data(5, &pickle(b"five"))]);
    commit(&other, 300, &[W::Data(1, &pickle(b"7"))]);
    let check = check_dumps(&other, &dumps, &scratch).unwrap();
    let text = check.differences.join("\n");
    assert!(
        text.contains("transaction 0x00000000000000fa, which the dumps do not have"),
        "{text}"
    );
    let five = "oid 0x0000000000000005 at 0x000000000000012c: the current record differs";
    assert!(text.contains(five), "{text}");
    drop(other);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_chain_that_started_before_a_pack_goes_on_after_its_revert() {
    let dir = test_dir("backup-revert-before");
    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let options = Options {
        pack_retention: 7,
        ..Options::default()
    };
    let store = Store::open_with(&source, options).unwrap();
    // The root refers to no object, so the pack removes oid 1.
    commit(
        &store,
        100,
        &[W::Data(0, &pickle(b"root")), W::Data(1, &pickle(b"x"))],
    );
    commit(&store, 200, &[W::Data(0, &pickle(b"root 2"))]);
    backup(&store, &dumps).unwrap();
    store.pack(Tid(200)).unwrap();
    assert!(store.load(Oid(1)).is_err());
    commit(&store, 300, &[W::Data(0, &pickle(b"root 3"))]);
    backup(&store, &dumps).unwrap();

    store.pack_revert().unwrap();
    assert_eq!(store.pack_watermark().unwrap(), Tid::ZERO);
    assert_eq!(backup(&store, &dumps).unwrap().dump, None);
    commit(&store, 400, &[W::Data(0, &pickle(b"root 4"))]);
    backup(&store, &dumps).unwrap();
    assert_eq!(dump_files(&dumps).len(), 3);
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!((check.differences, check.missing), (Vec::new(), 0));

    let target = dir.join("target");
    restore(&dumps, &target).unwrap();
    let restored = Store::open(&target).unwrap();
    assert_eq!(restored.load(Oid(1)).unwrap(), (pickle(b"x"), Tid(100)));
    drop((store, restored));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_check_counts_what_a_chain_lacks_after_a_revert_and_one_more_pack() {
    let dir = test_dir("backup-revert-pack");
    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let options = |pack_gc| Options {
        pack_gc,
        pack_retention: 7,
        ..Options::default()
    };
    let store = Store::open_with(&source, options(true)).unwrap();
    // The root refers to no object, so the pack removes oids 1 and 2.
    commit(
        &store,
        100,
        &[
            W::Data(0, &pickle(b"root")),
            W::Data(1, &pickle(b"x")),
            W::Data(2, &pickle(b"y")),
        ],
    );
    commit(&store, 200, &[W::Data(1, &pickle(b"x again"))]);
    store.pack(Tid(200)).unwrap();
    backup(&store, &dumps).unwrap();
    store.pack_revert().unwrap();
    drop(store);

    // The next pack keeps oids 1 and 2, and raises the watermark to the one
    // of the first dump. So the backup goes on, and the check finds what
    // the chain lacks.
    let store = Store::open_with(&source, options(false)).unwrap();
    store.pack(Tid(200)).unwrap();
    assert_eq!(store.pack_watermark().unwrap(), Tid(200));
    commit(&store, 300, &[W::Data(0, &pickle(b"root again"))]);
    backup(&store, &dumps).unwrap();
    let check = check_dumps(&store, &dumps, &scratch).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());
    assert_eq!(check.missing, 2);
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_store_restored_from_a_part_of_the_dumps_does_not_continue_them() {
    let dir = test_dir("backup-rollback");
    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let store = Store::open(&source).unwrap();
    commit(
        &store,
        100,
        &[W::Data(0, &pickle(b"root")), W::Data(1, &pickle(b"4"))],
    );
    backup(&store, &dumps).unwrap();
    commit(&store, 200, &[W::Data(1, &pickle(b"5"))]);
    backup(&store, &dumps).unwrap();
    drop(store);

    // A restore of the full dump alone, then other commits.
    let part = dir.join("part");
    fs::create_dir(&part).unwrap();
    let full = dump_files(&dumps).remove(0);
    fs::copy(&full, part.join(full.file_name().unwrap())).unwrap();
    let rolled = dir.join("rolled");
    restore(&part, &rolled).unwrap();
    let rolled = Store::open(&rolled).unwrap();
    for tid in [300, 400, 500] {
        commit(&rolled, tid, &[W::Data(2, &pickle(b"other"))]);
    }
    let error = backup(&rolled, &dumps).unwrap_err();
    assert!(matches!(error, Error::BackupDiverged { .. }), "{error}");
    let check = check_dumps(&rolled, &dumps, &scratch).unwrap();
    let text = check.differences.join("\n");
    assert!(
        text.contains("the store lacks transaction 0x00000000000000c8"),
        "{text}"
    );
    let differs = "oid 0x0000000000000001 at 0x00000000000000c8: the current record differs";
    assert!(text.contains(differs), "{text}");

    // A pack does not hide it.
    rolled.pack(Tid(500)).unwrap();
    let error = backup(&rolled, &dumps).unwrap_err();
    assert!(matches!(error, Error::BackupDiverged { .. }), "{error}");
    let check = check_dumps(&rolled, &dumps, &scratch).unwrap();
    let text = check.differences.join("\n");
    assert!(text.starts_with("the store was packed at tid"), "{text}");
    assert_eq!(dump_files(&dumps).len(), 2);
    drop(rolled);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_check_removes_the_directories_of_a_killed_check() {
    let dir = test_dir("backup-stale");
    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let store = sample(&source);
    backup(&store, &dumps).unwrap();
    // No process has the id u32::MAX, and this process keeps its own.
    let gone = scratch.join(format!("{CHECK_PREFIX}{}-0{WORK_SUFFIX}", u32::MAX));
    let mine = scratch.join(format!("{CHECK_PREFIX}{}-999", std::process::id()));
    let other = scratch.join("zoe-backup-check-notes");
    for path in [&gone, &mine, &other] {
        fs::create_dir_all(path.join("inside")).unwrap();
    }
    check_dumps(&store, &dumps, &scratch).unwrap();
    assert!(!gone.exists());
    assert!(mine.exists() && other.exists());
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn an_open_that_fails_fails_the_check_and_removes_the_copy() {
    let dir = test_dir("backup-open");
    let (source, dumps, scratch) = (dir.join("source"), dir.join("dumps"), dir.join("scratch"));
    let store = sample(&source);
    backup(&store, &dumps).unwrap();
    // The copy is already built when the open fails.
    let error = verify_backup(&dumps, &scratch, || {
        Err::<Store, _>(Error::Store(ZoeError::Locked))
    })
    .unwrap_err();
    assert!(matches!(error, Error::Store(_)), "{error}");
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

/// A marker that the records and the durable rows of the sealed dumps
/// hold.
const MARKER: &[u8] = b"a plain marker of a sealed dump";

/// A text of a text delta of the sealed dumps.
const TEXT: &str = "the plain words of a sealed dump";

/// The wrapping key `n` of the tests.
fn wrapping_key(n: u8) -> WrappingKey {
    WrappingKey::from_bytes(std::array::from_fn(|i| (i as u8).wrapping_mul(n)))
}

/// Open the encrypted store in `dir` under `key`, or create it.
fn open_sealed(dir: &Path, key: &WrappingKey) -> Store {
    let options = Options {
        encryption_key: Some(key.clone()),
        ..Options::default()
    };
    Store::open_with(dir, options).unwrap()
}

/// Commit a text delta of the catalog 9 and a durable row in a normal
/// transaction. Return the tid.
fn commit_text(store: &Store, rid: i32, text: &str) -> Tid {
    let mut txn = store.tpc_begin(b"", b"text", b"").unwrap();
    txn.text_set(Oid(9), "Title", rid, "en", text, Tid::ZERO)
        .unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"k", MARKER, None)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// An encrypted store in `dir` under `key`, with two restore
/// transactions, a record of several chunks, a deletion, a text delta, a
/// durable row and a sequence.
fn sealed_sample(dir: &Path, key: &WrappingKey) -> Store {
    let store = open_sealed(dir, key);
    let (marked, large) = (pickle(MARKER), MARKER.repeat(5_000));
    commit(
        &store,
        100,
        &[W::Data(1, &marked), W::Data(2, b"two"), W::Data(3, &large)],
    );
    commit(&store, 200, &[W::Delete(2)]);
    commit_text(&store, 7, TEXT);
    store.sequence("intids").next().unwrap();
    store
}

/// Tell if `bytes` holds `needle`.
fn holds(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|window| window == needle)
}

/// Return the paths of the files under `dir` that hold `needle`.
fn holders(dir: &Path, needle: &[u8]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut todo = vec![dir.to_owned()];
    while let Some(dir) = todo.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else if holds(&fs::read(&path).unwrap(), needle) {
                found.push(path);
            }
        }
    }
    found
}

/// Check that each dump file of `dir` is a sealed dump, and that no file
/// of `dir` holds a plain marker, a plain text or a plain dump.
fn assert_sealed_dumps(dir: &Path) {
    for file in dump_files(dir) {
        let bytes = fs::read(&file).unwrap();
        assert_eq!(&bytes[..8], b"ZOESDMP\x01", "{}", file.display());
    }
    for needle in [MARKER, TEXT.as_bytes(), b"ZOEDUMP", b"registry"] {
        let found = holders(dir, needle);
        assert!(found.is_empty(), "{found:?}");
    }
}

#[test]
fn a_sealed_dump_restores_with_its_key_only() {
    let dir = test_dir("backup-sealed");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let key = wrapping_key(3);
    let store = sealed_sample(&source, &key);
    let full = backup(&store, &dumps).unwrap();
    assert_eq!((full.transactions, full.records, full.deltas), (3, 4, 1));
    assert_eq!((full.sequences, full.durable_rows), (1, 2));
    commit(
        &store,
        store.last_transaction().0 + 1,
        &[W::Data(4, b"four")],
    );
    let last = commit_text(&store, 8, "more words");
    let incremental = backup(&store, &dumps).unwrap();
    assert_eq!((incremental.last, incremental.transactions), (last, 2));
    assert_eq!(dump_files(&dumps).len(), 2);
    assert_sealed_dumps(&dumps);

    // Without the key, and with another key, the restore writes nothing.
    let error = restore(&dumps, &target).unwrap_err();
    assert!(
        matches!(error, Error::Store(ZoeError::KeyRequired)),
        "{error}"
    );
    let other = wrapping_key(5);
    let error = restore_with(&dumps, &target, Some(&other)).unwrap_err();
    match &error {
        Error::Store(ZoeError::WrongKey {
            store,
            given,
            folder,
        }) => {
            assert_eq!((*store, *given), (key.key_id(), other.key_id()));
            assert_eq!(folder.as_deref(), Some(dump_files(&dumps)[0].as_path()));
        }
        error => panic!("{error}"),
    }
    assert!(!target.exists());
    assert!(!sibling(&target, WORK_SUFFIX).unwrap().exists());

    let restored = restore_with(&dumps, &target, Some(&key)).unwrap();
    assert_eq!((restored.dumps, restored.transactions), (2, 5));
    assert_eq!((restored.records, restored.deltas), (5, 2));
    assert_eq!((restored.sequences, restored.durable_rows), (1, 2));
    let copy = open_sealed(&target, &key);
    assert!(copy.is_encrypted());
    assert_eq!(transactions(&store), transactions(&copy));
    assert_eq!(copy.load(Oid(1)).unwrap().0, pickle(MARKER));
    for (rid, text) in [(7, TEXT), (8, "more words")] {
        let live = copy.text_before(Oid(9), "Title", rid, Tid::MAX).unwrap();
        assert_eq!(live.unwrap().text, text);
    }
    assert_eq!(
        copy.kv_get(Flavour::Durable, "registry", b"k").unwrap(),
        Some(MARKER.to_vec())
    );
    assert!(copy.sequence("intids").next().unwrap() > 1);
    drop(copy);
    let found = holders(&target, MARKER);
    assert!(found.is_empty(), "{found:?}");

    // The check of the backup needs the key too, and leaves no copy.
    let scratch = dir.join("scratch");
    fs::create_dir(&scratch).unwrap();
    let error = check_dumps(&store, &dumps, &scratch).unwrap_err();
    assert!(
        matches!(error, Error::Store(ZoeError::KeyRequired)),
        "{error}"
    );
    let check =
        verify_backup_with(&dumps, &scratch, Some(&key), || Ok::<_, Error>(&store)).unwrap();
    assert!(check.differences.is_empty(), "{:?}", check.differences);
    assert_eq!(check.restored.last_tid, last);
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_damaged_sealed_dump_fails_the_restore_before_it_writes_anything() {
    let dir = test_dir("backup-sealed-damage");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let key = wrapping_key(3);
    let store = sealed_sample(&source, &key);
    backup(&store, &dumps).unwrap();
    drop(store);
    let file = dump_files(&dumps).remove(0);
    let good = fs::read(&file).unwrap();
    let len = good.len();
    // The magic, its version, `after`, the key id, the sealed dump key, a
    // chunk, its tag and the trailer.
    for at in [0, 7, 10, 28, 60, 99, len / 2, len - HASH - 1, len - 1] {
        let mut bytes = good.clone();
        bytes[at] ^= 0x01;
        fs::write(&file, &bytes).unwrap();
        let error = restore_with(&dumps, &target, Some(&key)).unwrap_err();
        assert!(
            matches!(error, Error::Dump { .. }),
            "a flip at {at}: {error}"
        );
        assert!(!target.exists(), "a flip at {at} left a target");
    }
    // A chunk that does not open, under a trailer that matches.
    let mut bytes = good.clone();
    bytes[len / 2] ^= 0x01;
    let trailer = *blake3::hash(&bytes[..len - HASH]).as_bytes();
    bytes[len - HASH..].copy_from_slice(&trailer);
    fs::write(&file, &bytes).unwrap();
    let error = restore_with(&dumps, &target, Some(&key)).unwrap_err();
    assert!(matches!(error, Error::Dump { .. }), "{error}");
    assert!(error.to_string().contains("does not open"), "{error}");
    assert!(!target.exists());
    assert!(!sibling(&target, WORK_SUFFIX).unwrap().exists());
    // A cut dump.
    fs::write(&file, &good[..len - 1]).unwrap();
    let error = restore_with(&dumps, &target, Some(&key)).unwrap_err();
    assert!(matches!(error, Error::Dump { .. }), "{error}");
    fs::write(&file, &good).unwrap();
    restore_with(&dumps, &target, Some(&key)).unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_chain_holds_one_kind_of_dump_and_one_key() {
    let dir = test_dir("backup-sealed-chain");
    let key = wrapping_key(3);
    let source = dir.join("sealed");
    let plain = sample(&dir.join("plain"));
    let sealed = sealed_sample(&source, &key);

    // Plain dumps, then an encrypted store, and the reverse.
    let (plain_dumps, sealed_dumps) = (dir.join("plain-dumps"), dir.join("sealed-dumps"));
    backup(&plain, &plain_dumps).unwrap();
    backup(&sealed, &sealed_dumps).unwrap();
    let error = backup(&sealed, &plain_dumps).unwrap_err();
    assert!(
        matches!(error, Error::BackupKind { sealed: false, .. }),
        "{error}"
    );
    let error = backup(&plain, &sealed_dumps).unwrap_err();
    assert!(
        matches!(error, Error::BackupKind { sealed: true, .. }),
        "{error}"
    );
    assert!(error.to_string().contains("new full dump"), "{error}");
    assert_eq!(dump_files(&plain_dumps).len(), 1);
    assert_eq!(dump_files(&sealed_dumps).len(), 1);
    drop(plain);

    // A plain dump after a sealed full dump breaks the chain.
    let last = sealed.last_transaction();
    let other = Store::open(dir.join("other")).unwrap();
    let other_dumps = dir.join("other-dumps");
    commit(&other, last.0, &[W::Data(1, b"one")]);
    backup(&other, &other_dumps).unwrap();
    commit(&other, last.0 + 1, &[W::Data(1, b"two")]);
    let plain_incremental = backup(&other, &other_dumps).unwrap().dump.unwrap();
    drop(other);
    let mixed = dir.join("mixed");
    fs::create_dir(&mixed).unwrap();
    for file in [&dump_files(&sealed_dumps)[0], &plain_incremental] {
        fs::copy(file, mixed.join(file.file_name().unwrap())).unwrap();
    }
    let error = restore_with(&mixed, &dir.join("target"), Some(&key)).unwrap_err();
    assert!(matches!(error, Error::Dump { .. }), "{error}");
    assert!(error.to_string().contains("one kind of dump"), "{error}");

    // After a new wrapping key, the chain of the old key does not go on,
    // also with nothing new, and the backup writes nothing.
    drop(sealed);
    let new = wrapping_key(5);
    Store::rekey(&source, &key, &new).unwrap();
    let sealed = open_sealed(&source, &new);
    let before = dump_files(&sealed_dumps);
    for round in 0..2 {
        let error = backup(&sealed, &sealed_dumps).unwrap_err();
        match &error {
            Error::BackupKey { dumps, store, .. } => {
                assert_eq!((*dumps, *store), (key.key_id(), new.key_id()));
            }
            error => panic!("{round}: {error}"),
        }
        let text = error.to_string();
        for id in [key.key_id(), new.key_id()] {
            assert!(text.contains(&id.to_string()), "{text}");
        }
        assert!(text.contains("new full dump"), "{text}");
        assert_eq!(dump_files(&sealed_dumps), before);
        commit(
            &sealed,
            sealed.last_transaction().0 + 1,
            &[W::Data(5, b"five")],
        );
    }
    drop(sealed);

    // An encrypted store that opened without its key writes no dump.
    let options = Options {
        without_key: true,
        ..Options::default()
    };
    let locked = Store::open_read_only_with(&source, options).unwrap();
    let fresh = dir.join("fresh");
    let error = backup(&locked, &fresh).unwrap_err();
    assert!(
        matches!(error, Error::Store(ZoeError::KeyRequired)),
        "{error}"
    );
    assert!(!fresh.exists());
    drop(locked);
    let _ = fs::remove_dir_all(&dir);
}

/// Commit the marks of `keeps` and the releases of `releases` in a normal
/// transaction, with a store of the root when `root` holds a value. Return
/// the tid.
fn commit_marks(
    store: &Store,
    root: Option<&[u8]>,
    keeps: &[(u64, Option<u64>, &str)],
    releases: &[(u64, u64, &str)],
) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    if let Some(value) = root {
        let (_, serial) = store.load(Oid(0)).unwrap();
        txn.store(Oid(0), serial, &pickle(value)).unwrap();
    }
    for &(oid, tid, owner) in keeps {
        txn.keep(Oid(oid), tid.map(Tid), owner).unwrap();
    }
    for &(oid, tid, owner) in releases {
        txn.release(Oid(oid), Tid(tid), owner).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

#[test]
fn a_dump_holds_the_marks_and_the_kept_revisions_and_the_restore_writes_those_of_the_last_dump() {
    let dir = test_dir("backup-marks");
    let (source, dumps, target) = (dir.join("store"), dir.join("dumps"), dir.join("target"));
    let store = Store::open(&source).unwrap();
    let (root, a1, a2) = (pickle(b"root"), pickle(b"a1"), pickle(b"a2"));
    commit(
        &store,
        100,
        &[W::Data(0, &root), W::Data(1, &a1), W::Blob(3, &[1; 1000])],
    );
    commit(&store, 200, &[W::Data(1, &a2), W::Blob(3, &[2; 1000])]);
    let marked = commit_marks(
        &store,
        None,
        &[(1, Some(100), "versions"), (3, Some(100), "versions")],
        &[],
    );
    // No reader reaches oids 1 and 3: the pack moves their marked
    // revisions into `pack_kept` and removes the others.
    store.pack(marked).unwrap();
    assert_eq!(store.kept_revisions(None, 10).unwrap().len(), 2);
    let full = backup(&store, &dumps).unwrap();
    assert_eq!((full.marks, full.kept), (2, 2));

    let later = commit_marks(
        &store,
        Some(b"root2"),
        &[(0, None, "other")],
        &[(3, 100, "versions")],
    );
    let incremental = backup(&store, &dumps).unwrap();
    assert_eq!((incremental.marks, incremental.kept), (2, 2));
    assert!(
        check_dumps(&store, &dumps, &dir)
            .unwrap()
            .differences
            .is_empty()
    );
    let marks = store.marks(None, 10).unwrap();
    let kept = store.kept_revisions(None, 10).unwrap();
    assert_eq!(marks.len(), 2);
    assert_eq!(marks[0].tid, later);
    drop(store);

    let restored = restore(&dumps, &target).unwrap();
    assert_eq!((restored.marks, restored.kept), (2, 2));
    let copy = Store::open(&target).unwrap();
    assert_eq!(copy.marks(None, 10).unwrap(), marks);
    assert_eq!(copy.kept_revisions(None, 10).unwrap(), kept);
    assert_eq!(copy.load_serial(Oid(1), Tid(100)).unwrap(), a1);
    assert_eq!(blob(&copy, 3, 100), [1; 1000]);
    let check = copy.verify_marks().unwrap();
    assert!(check.findings.is_empty(), "{check:?}");
    assert_eq!((check.marks, check.kept), (2, 2));
    // A load and the iterator do not see a kept revision.
    assert!(copy.load_before(Oid(1), Tid(201)).is_err());
    assert_eq!(transactions(&copy).last().unwrap().tid, later);
    drop(copy);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_kept_revision_that_an_earlier_dump_holds_is_its_record() {
    let dir = test_dir("backup-kept-record");
    let (source, dumps, target) = (dir.join("store"), dir.join("dumps"), dir.join("target"));
    let store = Store::open(&source).unwrap();
    let (root, a1, a2) = (pickle(b"root"), pickle(b"a1"), pickle(b"a2"));
    commit(&store, 100, &[W::Data(0, &root), W::Data(1, &a1)]);
    commit(&store, 200, &[W::Data(1, &a2)]);
    let marked = commit_marks(&store, None, &[(1, Some(100), "versions")], &[]);
    backup(&store, &dumps).unwrap();
    // A pack at the last tid of the dumps: the dumps hold what it moves.
    store.pack(marked).unwrap();
    assert_eq!(store.kept_revisions(None, 10).unwrap().len(), 1);
    commit_marks(&store, Some(b"root2"), &[], &[]);
    let incremental = backup(&store, &dumps).unwrap();
    assert_eq!((incremental.marks, incremental.kept), (1, 1));
    assert!(
        check_dumps(&store, &dumps, &dir)
            .unwrap()
            .differences
            .is_empty()
    );
    drop(store);

    let restored = restore(&dumps, &target).unwrap();
    assert_eq!((restored.marks, restored.kept), (1, 0));
    let copy = Store::open(&target).unwrap();
    assert!(copy.kept_revisions(None, 10).unwrap().is_empty());
    assert_eq!(copy.load_serial(Oid(1), Tid(100)).unwrap(), a1);
    let check = copy.verify_marks().unwrap();
    assert!(check.findings.is_empty(), "{check:?}");
    assert_eq!(check.marks, 1);
    drop(copy);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_restore_refuses_a_dump_of_version_3() {
    let dir = test_dir("backup-version-3");
    let (source, dumps, target) = (dir.join("store"), dir.join("dumps"), dir.join("target"));
    let store = sample(&source);
    let full = backup(&store, &dumps).unwrap();
    drop(store);
    let path = full.dump.unwrap();
    let mut bytes = fs::read(&path).unwrap();
    bytes[7] = 3;
    let end = bytes.len() - HASH;
    let hash = blake3::hash(&bytes[..end]);
    bytes[end..].copy_from_slice(hash.as_bytes());
    fs::write(&path, bytes).unwrap();
    let error = restore(&dumps, &target).unwrap_err();
    assert!(
        matches!(&error, Error::Dump { reason, .. }
            if reason.contains("version 3") && reason.contains("new full dump")),
        "{error}"
    );
    assert!(!target.exists());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_restore_refuses_a_dump_whose_pack_watermark_breaks_the_layout() {
    let dir = test_dir("backup-watermark-entry");
    let (source, dumps, target) = (dir.join("store"), dir.join("dumps"), dir.join("target"));
    let store = sample(&source);
    let full = backup(&store, &dumps).unwrap();
    drop(store);
    let path = full.dump.unwrap();
    let good = fs::read(&path).unwrap();
    // The first entry of a store that was never packed: the tid 0.
    assert_eq!(good[HEADER..HEADER + 9], [b'W', 0, 0, 0, 0, 0, 0, 0, 0]);
    let mut second = good.clone();
    second.splice(HEADER..HEADER, good[HEADER..HEADER + 9].iter().copied());
    let mut after = good.clone();
    after[HEADER + 8] = 201;
    let mut missing = good.clone();
    missing.drain(HEADER..HEADER + 9);
    for (mut bytes, part) in [
        (second, "an unexpected tag 0x57 at offset 33"),
        (after, "0x00000000000000c9 is after tid 0x00000000000000c8"),
        (missing, "not the pack watermark"),
    ] {
        let end = bytes.len() - HASH;
        let hash = blake3::hash(&bytes[..end]);
        bytes[end..].copy_from_slice(hash.as_bytes());
        fs::write(&path, bytes).unwrap();
        let error = restore(&dumps, &target).unwrap_err();
        assert!(
            matches!(&error, Error::Dump { reason, .. } if reason.contains(part)),
            "{part}: {error}"
        );
        assert_nothing_at(&target);
    }
    let _ = fs::remove_dir_all(&dir);
}

/// The owner of the marks of the sealed dumps.
const SEALED_OWNER: &str = "a plain owner of a sealed mark";

/// A piece of the blob of a kept revision of the sealed dumps.
const KEPT_BLOB: &[u8] = b"a plain piece of the blob of a kept revision";

#[test]
fn a_sealed_dump_holds_the_marks_and_the_kept_revisions_sealed() {
    let dir = test_dir("backup-sealed-marks");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let key = wrapping_key(7);
    let store = open_sealed(&source, &key);
    let (root, a1, a2) = (pickle(b"root"), pickle(MARKER), pickle(b"a2"));
    let kept_blob = KEPT_BLOB.repeat(2_000);
    commit(
        &store,
        100,
        &[W::Data(0, &root), W::Data(1, &a1), W::Blob(3, &kept_blob)],
    );
    commit(&store, 200, &[W::Data(1, &a2), W::Blob(3, b"a later blob")]);
    let marked = commit_marks(
        &store,
        None,
        &[(1, Some(100), SEALED_OWNER), (3, Some(100), SEALED_OWNER)],
        &[],
    );
    // No reader reaches oids 1 and 3: the pack moves their marked
    // revisions into `pack_kept`.
    store.pack(marked).unwrap();
    let full = backup(&store, &dumps).unwrap();
    assert_eq!((full.marks, full.kept), (2, 2));
    assert_sealed_dumps(&dumps);
    for needle in [KEPT_BLOB, SEALED_OWNER.as_bytes()] {
        let found = holders(&dumps, needle);
        assert!(found.is_empty(), "{found:?}");
    }
    let scratch = dir.join("scratch");
    fs::create_dir(&scratch).unwrap();
    let check =
        verify_backup_with(&dumps, &scratch, Some(&key), || Ok::<_, Error>(&store)).unwrap();
    assert!(check.differences.is_empty(), "{:?}", check.differences);
    let marks = store.marks(None, 10).unwrap();
    let kept = store.kept_revisions(None, 10).unwrap();
    assert_eq!((marks.len(), kept.len()), (2, 2));
    drop(store);

    let restored = restore_with(&dumps, &target, Some(&key)).unwrap();
    assert_eq!((restored.marks, restored.kept), (2, 2));
    let copy = open_sealed(&target, &key);
    assert_eq!(copy.marks(None, 10).unwrap(), marks);
    assert_eq!(copy.kept_revisions(None, 10).unwrap(), kept);
    assert_eq!(copy.load_serial(Oid(1), Tid(100)).unwrap(), a1);
    assert_eq!(blob(&copy, 3, 100), kept_blob);
    // The restore seals the blob file of the kept revision.
    let path = copy.blob_path(Oid(3), Tid(100)).unwrap();
    assert_eq!(&fs::read(&path).unwrap()[..8], b"ZOEBLOB\x01");
    drop(copy);
    // The owner of a mark stays plain in the store: it is in the key of
    // `pack_marks` (ADR 0065, section 14).
    for needle in [MARKER, KEPT_BLOB] {
        let found = holders(&target, needle);
        assert!(found.is_empty(), "{found:?}");
    }
    let _ = fs::remove_dir_all(&dir);
}

/// Commit a text delta of the catalog 9 and a durable row, as
/// `commit_text` does, with the last tid as the snapshot of the delta. A
/// snapshot at or before the pack watermark fails the vote.
fn commit_text_after_pack(store: &Store, rid: i32, text: &str) {
    let snapshot = store.last_transaction();
    let mut txn = store.tpc_begin(b"", b"text", b"").unwrap();
    txn.text_set(Oid(9), "Title", rid, "en", text, snapshot)
        .unwrap();
    txn.kv_set(Flavour::Durable, "registry", b"k", MARKER, None)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// Make an encrypted store under `key` in `dir`, with records, a
/// deletion, blobs, marks, kept revisions, text deltas, a durable row and
/// a sequence, and a chain of two sealed dumps of it in `dumps`. Return
/// the store.
fn sealed_chain(dir: &Path, dumps: &Path, key: &WrappingKey) -> Store {
    let store = open_sealed(dir, key);
    let (root, a1, a2) = (pickle(b"root"), pickle(MARKER), pickle(b"a2"));
    let kept_blob = KEPT_BLOB.repeat(2_000);
    commit(
        &store,
        100,
        &[
            W::Data(0, &root),
            W::Data(1, &a1),
            W::Data(2, b"two"),
            W::Blob(3, &kept_blob),
        ],
    );
    commit(
        &store,
        200,
        &[W::Data(1, &a2), W::Delete(2), W::Blob(3, b"a later blob")],
    );
    let marked = commit_marks(
        &store,
        None,
        &[(1, Some(100), SEALED_OWNER), (3, Some(100), SEALED_OWNER)],
        &[],
    );
    // No reader reaches oids 1 and 3: the pack moves their marked
    // revisions into `pack_kept`.
    store.pack(marked).unwrap();
    commit(
        &store,
        store.last_transaction().0 + 1,
        &[W::Data(6, b"six")],
    );
    commit_text_after_pack(&store, 7, TEXT);
    store.sequence("intids").next().unwrap();
    backup(&store, dumps).unwrap();
    commit(
        &store,
        store.last_transaction().0 + 1,
        &[W::Data(4, b"four"), W::Blob(5, &[9; 70_000])],
    );
    commit_text_after_pack(&store, 8, "more words");
    backup(&store, dumps).unwrap();
    assert_eq!(dump_files(dumps).len(), 2);
    assert_sealed_dumps(dumps);
    store
}

/// Check that `copy` holds the records, the blobs, the marks, the kept
/// revisions, the deltas, the durable rows and the sequences of `store`.
fn assert_same_content(store: &Store, copy: &Store) {
    let txns = transactions(store);
    assert_eq!(txns, transactions(copy));
    let mut blobs = 0;
    for txn in &txns {
        let deltas = store.text_deltas_at(txn.tid).unwrap();
        assert_eq!(deltas, copy.text_deltas_at(txn.tid).unwrap());
        for record in &txn.records {
            if record.data.as_deref() == Some(BLOB_RECORD) {
                let (oid, tid) = (record.oid.0, txn.tid.0);
                assert_eq!(blob(store, oid, tid), blob(copy, oid, tid));
                blobs += 1;
            }
        }
    }
    assert!(blobs > 0);
    let marks = store.marks(None, 10).unwrap();
    assert_eq!(marks.len(), 2);
    assert_eq!(marks, copy.marks(None, 10).unwrap());
    let kept = store.kept_revisions(None, 10).unwrap();
    assert_eq!(kept.len(), 2);
    assert_eq!(kept, copy.kept_revisions(None, 10).unwrap());
    assert_eq!(blob(copy, 3, 100), KEPT_BLOB.repeat(2_000));
    for (rid, text) in [(7, TEXT), (8, "more words")] {
        let live = copy.text_before(Oid(9), "Title", rid, Tid::MAX).unwrap();
        assert_eq!(live.unwrap().text, text);
    }
    assert_eq!(
        copy.kv_get(Flavour::Durable, "registry", b"k").unwrap(),
        Some(MARKER.to_vec())
    );
    assert!(copy.sequence("intids").next().unwrap() > 1);
}

/// Open the store in `dir` for writes with `key`.
fn open_with_key(dir: &Path, key: &WrappingKey) -> Result<Store, ZoeError> {
    let options = Options {
        encryption_key: Some(key.clone()),
        ..Options::default()
    };
    Store::open_with(dir, options)
}

/// Check that a restore into `target` failed before it wrote anything.
fn assert_nothing_at(target: &Path) {
    assert!(!target.exists(), "{}", target.display());
    assert!(!sibling(target, WORK_SUFFIX).unwrap().exists());
}

#[test]
fn a_restore_opens_sealed_dumps_with_one_key_and_seals_the_new_store_under_another() {
    let dir = test_dir("backup-new-key");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let (old, new) = (wrapping_key(3), wrapping_key(5));
    let store = sealed_chain(&source, &dumps, &old);

    let restored = restore_with_keys(&dumps, &target, Some(&old), Some(&new)).unwrap();
    assert_eq!((restored.dumps, restored.deltas), (2, 2));
    assert_eq!((restored.marks, restored.kept), (2, 2));

    // The new store opens with the new key, and not with the key of the
    // dumps.
    match open_with_key(&target, &old) {
        Err(ZoeError::WrongKey { store, given, .. }) => {
            assert_eq!((store, given), (new.key_id(), old.key_id()));
        }
        Err(error) => panic!("{error}"),
        Ok(_) => panic!("the key of the dumps opens the new store"),
    }
    let copy = open_with_key(&target, &new).unwrap();
    assert!(copy.is_encrypted());
    assert_same_content(&store, &copy);
    drop(copy);
    drop(store);
    let found = holders(&target, MARKER);
    assert!(found.is_empty(), "{found:?}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn no_file_of_a_store_restored_under_a_new_key_holds_the_key_id_of_the_dumps() {
    let dir = test_dir("backup-new-key-scan");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let (old, new) = (wrapping_key(3), wrapping_key(5));
    drop(sealed_chain(&source, &dumps, &old));
    // The dumps hold the key id of their key, so the scan finds a key id.
    assert!(!holders(&dumps, &old.key_id().0).is_empty());

    restore_with_keys(&dumps, &target, Some(&old), Some(&new)).unwrap();
    let found = holders(&target, &old.key_id().0);
    assert!(found.is_empty(), "the key id of the dumps is in {found:?}");
    // The row `encryption` of the new store names the new key.
    let found = holders(&target, &new.key_id().0);
    assert_eq!(found, [target.join(DATABASE)]);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_wrong_key_of_the_dumps_fails_a_restore_under_a_new_key_before_it_writes_anything() {
    let dir = test_dir("backup-new-key-wrong");
    let (source, dumps, target) = (dir.join("source"), dir.join("dumps"), dir.join("target"));
    let (old, new, other) = (wrapping_key(3), wrapping_key(5), wrapping_key(7));
    drop(sealed_chain(&source, &dumps, &old));

    for key in [&new, &other] {
        let error = restore_with_keys(&dumps, &target, Some(key), Some(&new)).unwrap_err();
        match &error {
            Error::Store(ZoeError::WrongKey {
                store,
                given,
                folder,
            }) => {
                assert_eq!((*store, *given), (old.key_id(), key.key_id()));
                assert_eq!(folder.as_deref(), Some(dump_files(&dumps)[0].as_path()));
            }
            error => panic!("{error}"),
        }
        assert_nothing_at(&target);
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_keys_of_a_restore_follow_the_table_of_the_keys() {
    let dir = test_dir("backup-new-key-table");
    let (a, b) = (wrapping_key(3), wrapping_key(5));
    let sealed_dumps = dir.join("sealed-dumps");
    let sealed = sealed_sample(&dir.join("sealed"), &a);
    backup(&sealed, &sealed_dumps).unwrap();
    drop(sealed);
    let plain_dumps = dir.join("plain-dumps");
    let plain = sample(&dir.join("plain"));
    backup(&plain, &plain_dumps).unwrap();
    drop(plain);
    // The key id of the key of the restored store `name`, or `None` for a
    // plain store.
    let key_of = |name: &str| {
        let path = dir.join(name);
        if let Ok(store) = Store::open(&path) {
            assert!(!store.is_encrypted());
            return None;
        }
        let key = [&a, &b]
            .into_iter()
            .find(|key| open_with_key(&path, key).is_ok());
        Some(key.expect("no key opens the store").key_id())
    };
    let restore =
        |dumps: &Path, name: &str, key: Option<&WrappingKey>, new: Option<&WrappingKey>| {
            restore_with_keys(dumps, &dir.join(name), key, new).map(|_| ())
        };

    // Sealed dumps, key A and key B: encrypted under B.
    restore(&sealed_dumps, "ab", Some(&a), Some(&b)).unwrap();
    assert_eq!(key_of("ab"), Some(b.key_id()));
    // Sealed dumps, key A, no new key: encrypted under A.
    restore(&sealed_dumps, "a", Some(&a), None).unwrap();
    assert_eq!(key_of("a"), Some(a.key_id()));
    // A new key equal to the key of the dumps: encrypted under A.
    restore(&sealed_dumps, "aa", Some(&a), Some(&a)).unwrap();
    assert_eq!(key_of("aa"), Some(a.key_id()));
    // Sealed dumps without a key of the dumps: `KeyRequired`.
    for new in [Some(&b), None] {
        let error = restore(&sealed_dumps, "none", None, new).unwrap_err();
        assert!(
            matches!(error, Error::Store(ZoeError::KeyRequired)),
            "{error}"
        );
        assert_nothing_at(&dir.join("none"));
    }

    // Plain dumps, key B alone: encrypted under B.
    restore(&plain_dumps, "plain-b", None, Some(&b)).unwrap();
    assert_eq!(key_of("plain-b"), Some(b.key_id()));
    // Plain dumps, key A alone: encrypted under A.
    restore(&plain_dumps, "plain-a", Some(&a), None).unwrap();
    assert_eq!(key_of("plain-a"), Some(a.key_id()));
    // Plain dumps, no key: plain.
    restore(&plain_dumps, "plain-none", None, None).unwrap();
    assert_eq!(key_of("plain-none"), None);
    // Plain dumps, key A and key B: refused, also when they are one key.
    for new in [&b, &a] {
        let error = restore(&plain_dumps, "plain-ab", Some(&a), Some(new)).unwrap_err();
        match &error {
            Error::PlainDumps { path } => assert_eq!(path, &plain_dumps),
            error => panic!("{error}"),
        }
        assert!(error.to_string().contains("plain"), "{error}");
        assert_nothing_at(&dir.join("plain-ab"));
    }
    let _ = fs::remove_dir_all(&dir);
}
