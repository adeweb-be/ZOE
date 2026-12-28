//! Acceptance test of the number that the quota counts
//! (`Store::stored_bytes`).
//!
//! In each case, the number before a close equals the number after the
//! reopen, which the store keeps, and the number of a new walk of the
//! tables. It returns to its first value when the content goes:
//!
//! - a blob of an encrypted store counts the plain size of its file, on the
//!   path of the write-ahead log and on the direct path;
//! - a retention window counts its rows and not its blob files (ADR 0066,
//!   section 10), and a revert gives back the number before the pack;
//! - a vector counts its row.
//!
//! A blob takes an encrypted store to its quota.

mod common;
mod support;

use common::blobs::commit_blob_as;
use common::pickles::BLOB_PICKLE as PICKLE;
use common::stores::DAY;
use support::{WalkCounter, recounted};
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::{self, ManualClock};
use zoe_core::vfs::MemVfs;
use zoe_core::{Oid, Options, Passage, Store, Tid, VectorEncoding, WriteLog, ZoeError};

const BLOB: Oid = Oid(1);
const OTHER: Oid = Oid(2);
const CATALOG: Oid = Oid(3);

/// The size of each blob.
const SIZE: u64 = 100_000;

/// A store in memory that a test closes and opens again.
struct Files {
    vfs: MemVfs,
    clock: WalkCounter<ManualClock>,
    options: Options,
}

impl Files {
    fn new(options: Options) -> Self {
        Self {
            vfs: MemVfs::new(),
            clock: WalkCounter::new(ManualClock::new()),
            options,
        }
    }

    fn open(&self) -> Store {
        Store::open_full(self.vfs.clone(), self.clock.clone(), self.options.clone()).unwrap()
    }

    /// Close `store`, whose number is `bytes`, and open it again. Check that
    /// the open knows the number without a walk, and that a walk gives the
    /// same.
    fn reopen(&self, store: Store, bytes: u64) -> Store {
        drop(store);
        assert_eq!(recounted(&self.vfs.durable_copy(), &self.options), bytes);
        let walks = self.clock.walks();
        let store = self.open();
        assert_eq!(store.stored_bytes(), bytes);
        assert_eq!(self.clock.walks(), walks, "the open walked");
        store
    }

    /// Tell if the store has a blob file.
    fn has_blob_file(&self) -> bool {
        self.vfs.names().iter().any(|name| name.ends_with(".blob"))
    }
}

/// The options of an encrypted store, or of a plain store, whose pack
/// collects no garbage: the pack of a deletion removes the object.
fn options(encrypted: bool) -> Options {
    Options {
        encryption_key: encrypted.then(|| WrappingKey::from_bytes([7; 32])),
        pack_gc: false,
        ..Options::default()
    }
}

/// Return the number of `store` after the walk of its tables, with no
/// commit in the log.
fn number(store: &Store) -> u64 {
    store.fold().unwrap();
    store.count_stored_bytes().unwrap()
}

/// Commit a new blob of `SIZE` bytes. Return its serial.
fn put_blob(store: &Store) -> Tid {
    let bytes = vec![5; SIZE as usize];
    commit_blob_as(store, b"", BLOB, Tid::ZERO, PICKLE, &bytes)
}

/// Commit the deletion of the blob, then pack at its tid.
fn delete_and_pack(store: &Store, serial: Tid) {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.delete(BLOB, serial).unwrap();
    txn.vote().unwrap();
    let last = txn.finish().unwrap();
    store.pack(last).unwrap();
}

#[test]
fn the_number_counts_the_blob_files_of_an_encrypted_store() {
    for enabled in [true, false] {
        let files = Files::new(Options {
            write_log: WriteLog {
                enabled,
                ..WriteLog::default()
            },
            ..options(true)
        });
        let store = files.open();
        // A pack leaves the row of its tid and the watermark. So the first
        // value is the number after a blob that is gone.
        let serial = put_blob(&store);
        delete_and_pack(&store, serial);
        let first = number(&store);

        let serial = put_blob(&store);
        let full = number(&store);
        assert!(full >= first + SIZE, "log {enabled}: {full}, first {first}");
        let store = files.reopen(store, full);
        assert_eq!(number(&store), full, "log {enabled}");

        delete_and_pack(&store, serial);
        assert_eq!(number(&store), first, "log {enabled}");
        let store = files.reopen(store, first);
        assert_eq!(number(&store), first, "log {enabled}");
    }
}

#[test]
fn the_number_counts_the_rows_of_a_retention_window_and_not_its_blob_files() {
    for encrypted in [false, true] {
        let files = Files::new(Options {
            pack_retention: 1,
            ..options(encrypted)
        });
        let store = files.open();
        let serial = put_blob(&store);
        delete_and_pack(&store, serial);
        files.clock.clock.advance(DAY);
        assert_eq!(store.close_windows().unwrap().windows.len(), 1);
        assert!(!files.has_blob_file());
        let first = number(&store);

        // The window holds the blob record, and the blob file stays.
        let serial = put_blob(&store);
        delete_and_pack(&store, serial);
        let windowed = number(&store);
        let windows = store.pack_windows().unwrap();
        assert_eq!(windows.len(), 1, "{windows:?}");
        assert!(files.has_blob_file());
        assert!(
            windowed >= first + windows[0].bytes && windowed < first + SIZE,
            "encrypted {encrypted}: {windowed}, first {first}, {windows:?}"
        );
        let store = files.reopen(store, windowed);
        assert_eq!(number(&store), windowed, "encrypted {encrypted}");

        // The revert gives back the blob record, which counts its file.
        store.pack_revert().unwrap();
        let reverted = number(&store);
        assert!(
            reverted >= first + SIZE,
            "encrypted {encrypted}: {reverted}, first {first}"
        );
        let store = files.reopen(store, reverted);
        assert_eq!(number(&store), reverted, "encrypted {encrypted}");
        store.pack(store.last_transaction()).unwrap();
        assert_eq!(number(&store), windowed, "encrypted {encrypted}");

        // The close removes the rows and the blob file.
        let store = files.reopen(store, windowed);
        files.clock.clock.advance(DAY);
        assert_eq!(store.close_windows().unwrap().windows.len(), 1);
        assert!(testing::window_keys(&store).unwrap().is_empty());
        assert!(!files.has_blob_file());
        assert_eq!(number(&store), first, "encrypted {encrypted}");
        let store = files.reopen(store, first);
        assert_eq!(number(&store), first, "encrypted {encrypted}");
    }
}

#[test]
fn the_number_counts_the_vectors() {
    let files = Files::new(options(false));
    let store = files.open();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let before = Tid(store.last_transaction().0 + 1);
    txn.text_set(CATALOG, "Title", 1, "en", "one title", before)
        .unwrap();
    txn.vote().unwrap();
    let tid = txn.finish().unwrap();
    let first = number(&store);

    let put = |store: &Store, passages: &[Passage<'_>]| {
        let encoding = VectorEncoding::Float32;
        store
            .vector_put(CATALOG, "Title", 1, tid, "model", passages, encoding)
            .unwrap();
        // A put has no sync of its own.
        store.sync().unwrap();
    };
    let vector = [0.5; 256];
    let passage = Passage {
        start: 0,
        end: 3,
        vector: &vector,
    };
    put(&store, &[passage]);
    let full = number(&store);
    assert!(full >= first + 4 * 256, "{full}, first {first}");
    let store = files.reopen(store, full);
    assert_eq!(number(&store), full);

    // A put with no passage removes the vectors of the delta.
    put(&store, &[]);
    assert_eq!(number(&store), first);
    let store = files.reopen(store, first);
    assert_eq!(number(&store), first);
}

#[test]
fn a_blob_takes_an_encrypted_store_to_its_quota() {
    let mut files = Files::new(options(true));
    let empty = number(&files.open());
    let quota = empty + SIZE;
    files.options.quota = Some(quota);
    let store = files.open();
    store.count_stored_bytes().unwrap();
    put_blob(&store);

    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(OTHER, Tid::ZERO, PICKLE).unwrap();
    let error = txn.vote().unwrap_err();
    assert!(
        matches!(error, ZoeError::QuotaExceeded { bytes, quota: q } if bytes >= quota && q == quota),
        "{error:?}"
    );
}
