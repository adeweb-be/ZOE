//! Acceptance test of `Store::load_before_held`: a long pickle that the
//! store holds as it is comes without a copy, from the log and from the
//! tables. It keeps its bytes while the store changes, and after the store
//! closed. Each other pickle comes as a copy. A load checks every record.

mod common;

use common::stores::{held, open, options, zstd};
use zoe_core::testing::{self, Key, commit, compressible, new_oid};
use zoe_core::vfs::MemVfs;
use zoe_core::{Oid, Options, Pickle, Store, SystemClock, Tid, ZoeError};

/// The length of a long pickle. It is below the length of a large record,
/// so its commit goes into the log.
const LONG: usize = 20 << 10;

/// Return `len` bytes that depend on `seed`.
fn bytes(seed: u8, len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ seed).collect()
}

/// Load the version of `oid` before `tid`, and check its serials against
/// `load_before`.
fn load(store: &Store, oid: Oid, tid: Tid) -> Pickle {
    let loaded = store.load_before_held(oid, tid).unwrap().unwrap();
    let copy = store.load_before(oid, tid).unwrap().unwrap();
    assert_eq!((loaded.serial, loaded.next), (copy.serial, copy.next));
    assert!(*loaded.data == *copy.data);
    loaded.data
}

#[test]
fn a_long_pickle_stays_in_the_store_and_keeps_its_bytes() {
    let vfs = MemVfs::new();
    // No object is reachable from the root here.
    let without_gc = Options {
        pack_gc: false,
        ..options(held())
    };
    let store = Store::open_full(vfs.clone(), SystemClock, without_gc).unwrap();
    let oid = new_oid(&store);
    let first = commit(&store, oid, Tid::ZERO, &bytes(1, LONG));

    let from_log = load(&store, oid, Tid::MAX);
    assert!(from_log.is_held());
    store.fold().unwrap();
    let from_tables = load(&store, oid, Tid::MAX);
    assert!(from_tables.is_held());

    // Newer versions, and a pack that removes the version of the pickles.
    let second = commit(&store, oid, first, &bytes(2, LONG));
    let third = commit(&store, oid, second, &bytes(3, LONG));
    store.fold().unwrap();
    assert!(*load(&store, oid, second) == bytes(1, LONG));
    store.pack(third).unwrap();
    for seed in 4..40 {
        commit(&store, new_oid(&store), Tid::ZERO, &bytes(seed, LONG));
    }
    store.fold().unwrap();
    assert!(store.load_serial(oid, first).is_err());
    drop(store);
    for pickle in [from_log, from_tables] {
        assert!(*pickle == bytes(1, LONG));
        assert!(Vec::from(pickle) == bytes(1, LONG));
    }

    let store = open(&vfs, held());
    assert!(*load(&store, oid, Tid::MAX) == bytes(3, LONG));
}

#[test]
fn a_short_pickle_and_a_compressed_one_come_as_copies() {
    let store = open(&MemVfs::new(), held());
    let oid = new_oid(&store);
    commit(&store, oid, Tid::ZERO, b"short");
    for _ in 0..2 {
        let pickle = load(&store, oid, Tid::MAX);
        assert!(!pickle.is_held());
        assert_eq!(&*pickle, b"short");
        store.fold().unwrap();
    }

    let store = Store::open_full(MemVfs::new(), SystemClock, zstd()).unwrap();
    let data = compressible().repeat(100);
    assert!(data.len() > LONG);
    let oid = new_oid(&store);
    commit(&store, oid, Tid::ZERO, &data);
    for _ in 0..2 {
        let pickle = load(&store, oid, Tid::MAX);
        assert!(!pickle.is_held());
        assert!(*pickle == data);
        store.fold().unwrap();
    }
}

#[test]
fn a_load_of_a_long_record_with_a_flipped_bit_fails() {
    let store = open(&MemVfs::new(), held());
    let oid = new_oid(&store);
    let tid = commit(&store, oid, Tid::ZERO, &bytes(1, LONG));
    store.fold().unwrap();
    let key = Key::Record(oid, tid);
    let frame = testing::read_frame(&store, key).unwrap();
    for at in [40, frame.len() / 2, frame.len() - 1] {
        let mut damaged = frame.clone();
        damaged[at] ^= 1;
        testing::write_frame(&store, key, &damaged).unwrap();
        let error = store.load_before_held(oid, Tid::MAX).unwrap_err();
        assert!(matches!(error, ZoeError::CorruptRecord { .. }), "{error:?}");
    }
}
