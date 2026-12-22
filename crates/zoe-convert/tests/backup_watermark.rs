//! Acceptance test of the pack watermark in the dumps (ADR 0030; F11,
//! N15). Nothing is undoable at or before the last pack.
//!
//! A dump holds the pack watermark of its store, and a restore gives it to
//! the new store. So the new store refuses the undo of each packed
//! transaction: from one dump, from a chain with a pack between its dumps,
//! from a sealed dump, and from a chain whose store reverted the pack after
//! the full dump. The check of a backup finds a store that lost its pack
//! watermark. `backup` and `restore` refuse a dump of version 5.

use std::path::{Path, PathBuf};

use zoe_convert::{Error, backup, restore, restore_with, verify_backup};
use zoe_core::crypt::WrappingKey;
use zoe_core::{Oid, Options, Store, Tid, ZoeError};

mod support;
use support::fresh_dir;

/// The object with two revisions: the root, which a pack keeps.
const X: Oid = Oid(0);

/// Another object, which no reader reaches.
const OTHER: Oid = Oid(1);

/// A `PersistentMapping` whose state holds the number `n`, with no
/// reference.
fn record(n: u8) -> Vec<u8> {
    let mut pickle = b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.".to_vec();
    pickle.extend_from_slice(b"\x80\x03}q\x00X\x01\x00\x00\x00vq\x01K");
    pickle.push(n);
    pickle.extend_from_slice(b"s.");
    pickle
}

/// Commit the record `n` of `oid` over `serial`. Return the tid.
fn commit(store: &Store, oid: Oid, serial: Tid, n: u8) -> Tid {
    let mut txn = store.tpc_begin(b"user", b"", b"").unwrap();
    txn.store(oid, serial, &record(n)).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Commit two revisions of X. Return the tid of the last one.
fn two_revisions(store: &Store) -> Tid {
    let first = commit(store, X, Tid::ZERO, 1);
    commit(store, X, first, 2)
}

/// Undo `tid` in a transaction of its own.
fn undo(store: &Store, tid: Tid) -> Result<Tid, ZoeError> {
    let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
    txn.undo(tid)?;
    txn.vote()?;
    txn.finish()
}

/// Return the tids of the undo log of `store`, newest first.
fn undoable(store: &Store) -> Vec<Tid> {
    let log = store.undo_log(Tid::MAX, 100).unwrap();
    log.iter().map(|row| row.tid).collect()
}

/// Check that `store` refuses the undo of `packed`, the last revision of X,
/// that its undo log holds `later` only, and that X loads.
fn assert_packed(store: &Store, packed: Tid, later: &[Tid]) {
    let undone = undo(store, packed);
    assert!(matches!(undone, Err(ZoeError::Undo { .. })), "{undone:?}");
    assert_eq!(undoable(store), later);
    assert_eq!(store.load(X).unwrap(), (record(2), packed));
}

/// Return the files of the backup directory `dumps`, in the order of their
/// names.
fn files(dumps: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dumps)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    files.sort();
    files
}

#[test]
fn a_restored_store_refuses_the_undo_of_a_packed_transaction() {
    let dir = fresh_dir("one-dump");
    let (dumps, target) = (dir.join("dumps"), dir.join("target"));
    let store = Store::open(dir.join("source")).unwrap();
    let last = two_revisions(&store);
    store.pack(last).unwrap();
    assert_packed(&store, last, &[]);
    backup(&store, &dumps).unwrap();

    restore(&dumps, &target).unwrap();
    let copy = Store::open(&target).unwrap();
    assert_eq!(copy.pack_watermark().unwrap(), last);
    assert_packed(&copy, last, &[]);
}

#[test]
fn a_chain_with_a_pack_between_its_dumps_gives_the_pack_watermark() {
    let dir = fresh_dir("chain");
    let (dumps, target) = (dir.join("dumps"), dir.join("target"));
    let store = Store::open(dir.join("source")).unwrap();
    let last = two_revisions(&store);
    backup(&store, &dumps).unwrap();
    store.pack(last).unwrap();
    let later = commit(&store, OTHER, Tid::ZERO, 3);
    backup(&store, &dumps).unwrap();
    assert_eq!(files(&dumps).len(), 2);

    restore(&dumps, &target).unwrap();
    let copy = Store::open(&target).unwrap();
    assert_eq!(copy.pack_watermark().unwrap(), last);
    assert_packed(&copy, last, &[later]);
}

#[test]
fn a_sealed_dump_gives_the_pack_watermark() {
    let dir = fresh_dir("sealed");
    let (dumps, target) = (dir.join("dumps"), dir.join("target"));
    let key = WrappingKey::from_bytes([7; 32]);
    let open = |path: &Path| {
        let options = Options {
            encryption_key: Some(key.clone()),
            ..Options::default()
        };
        Store::open_with(path, options).unwrap()
    };
    let store = open(&dir.join("source"));
    let last = two_revisions(&store);
    store.pack(last).unwrap();
    backup(&store, &dumps).unwrap();

    restore_with(&dumps, &target, Some(&key)).unwrap();
    let copy = open(&target);
    assert_eq!(copy.pack_watermark().unwrap(), last);
    assert_packed(&copy, last, &[]);
}

#[test]
fn a_revert_after_the_full_dump_does_not_lower_the_watermark_of_a_restore() {
    let dir = fresh_dir("revert");
    let (dumps, target) = (dir.join("dumps"), dir.join("target"));
    let earlier = dir.join("earlier");
    let options = Options {
        pack_retention: 7,
        ..Options::default()
    };
    let store = Store::open_with(dir.join("source"), options).unwrap();
    let last = two_revisions(&store);
    // A chain that starts before the pack, with the same last tid.
    backup(&store, &earlier).unwrap();
    store.pack(last).unwrap();
    backup(&store, &dumps).unwrap();
    // The revert gives the first revision of X back to the store. The full
    // dump of `dumps` does not hold it, so the backup refuses that chain.
    store.pack_revert().unwrap();
    assert_eq!(store.pack_watermark().unwrap(), Tid::ZERO);
    let later = commit(&store, OTHER, Tid::ZERO, 3);
    let written = files(&dumps);
    match backup(&store, &dumps) {
        Err(Error::BackupReverted {
            path,
            dumps: packed,
            watermark,
        }) => assert_eq!((path, packed, watermark), (dumps.clone(), last, Tid::ZERO)),
        other => panic!("{other:?}"),
    }
    assert_eq!(files(&dumps), written);
    // `backup` never writes a chain whose last dump has a lower watermark
    // than its full dump. A restore of such a chain still takes the higher
    // one, so the test makes it: the next dump comes from the other chain,
    // whose dumps have the watermark 0.
    backup(&store, &earlier).unwrap();
    let next = files(&earlier).remove(1);
    std::fs::copy(&next, dumps.join(next.file_name().unwrap())).unwrap();

    restore(&dumps, &target).unwrap();
    let copy = Store::open(&target).unwrap();
    assert_eq!(copy.pack_watermark().unwrap(), last);
    assert_packed(&copy, last, &[later]);

    let check = verify_backup(&dumps, &dir.join("scratch"), || Ok::<_, Error>(&store)).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());
}

#[test]
fn the_check_of_a_backup_finds_a_store_that_lost_its_pack_watermark() {
    let dir = fresh_dir("lost");
    let (dumps, scratch) = (dir.join("dumps"), dir.join("scratch"));
    let store = Store::open(dir.join("source")).unwrap();
    let last = two_revisions(&store);
    store.pack(last).unwrap();
    backup(&store, &dumps).unwrap();
    let check = verify_backup(&dumps, &scratch, || Ok::<_, Error>(&store)).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());

    // A copy of the transactions alone has the pack watermark 0.
    let copy = Store::open(dir.join("copy")).unwrap();
    for txn in store.iterator(None, None).unwrap() {
        let txn = txn.unwrap();
        let mut restored = copy
            .tpc_begin_restore(txn.tid, &txn.user, &txn.description, &txn.extension)
            .unwrap();
        for record in &txn.records {
            restored
                .restore(record.oid, record.data.as_deref())
                .unwrap();
        }
        restored.vote().unwrap();
        restored.finish().unwrap();
    }
    let check = verify_backup(&dumps, &scratch, || Ok::<_, Error>(&copy)).unwrap();
    assert_eq!(check.differences.len(), 1, "{:?}", check.differences);
    let line = &check.differences[0];
    assert!(
        line.starts_with("the pack watermark of the store is 0x0000000000000000")
            && line.contains(&last.hex()),
        "{line}"
    );

    copy.restore_pack_watermark(last).unwrap();
    let check = verify_backup(&dumps, &scratch, || Ok::<_, Error>(&copy)).unwrap();
    assert_eq!(check.differences, Vec::<String>::new());
}

#[test]
fn a_dump_of_version_5_is_refused_by_backup_and_by_restore() {
    let dir = fresh_dir("version-5");
    let (dumps, target) = (dir.join("dumps"), dir.join("target"));
    let store = Store::open(dir.join("source")).unwrap();
    let last = two_revisions(&store);
    backup(&store, &dumps).unwrap();
    // The commands read the header before the hash of the file.
    let dump = files(&dumps).remove(0);
    let mut bytes = std::fs::read(&dump).unwrap();
    assert_eq!(&bytes[..8], b"ZOEDUMP\x06");
    bytes[7] = 5;
    std::fs::write(&dump, &bytes).unwrap();
    commit(&store, X, last, 3);

    let refused = |error: Error| {
        let text = error.to_string();
        assert!(matches!(error, Error::Dump { .. }), "{text}");
        assert!(
            text.contains("version 5")
                && text.contains("write a new full dump into a new directory"),
            "{text}"
        );
    };
    refused(backup(&store, &dumps).unwrap_err());
    assert_eq!(files(&dumps).len(), 1, "the backup wrote a dump");
    assert_eq!(std::fs::read(&dump).unwrap(), bytes);
    refused(restore(&dumps, &target).unwrap_err());
    assert!(!target.exists());
}
