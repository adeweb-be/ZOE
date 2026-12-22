//! The commit, the restore and the read of a blob.

use std::io::{Read, Write};

use zoe_core::testing::commit_txn;
use zoe_core::vfs::MemVfs;
use zoe_core::{Oid, Store, Tid, Txn};

use super::pickles::{BLOB_PICKLE, blob_record};

/// The tid of the durable restore of [`base_store`].
pub const BASE: Tid = Tid(10);

/// Commit a blob record of `oid` over `serial` with the pickle `data` and
/// the bytes `bytes`, in a transaction with the description `description`.
/// Return the tid.
pub fn commit_blob_as(
    store: &Store,
    description: &[u8],
    oid: Oid,
    serial: Tid,
    data: &[u8],
    bytes: &[u8],
) -> Tid {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(bytes).unwrap();
    let mut txn = store.tpc_begin(b"", description, b"").unwrap();
    txn.store_blob(oid, serial, data, file).unwrap();
    commit_txn(txn)
}

/// Commit one blob for `oid` over `serial` and return the tid.
pub fn commit_blob(store: &Store, oid: Oid, serial: Tid, bytes: &[u8]) -> Tid {
    commit_blob_as(store, b"blob", oid, serial, BLOB_PICKLE, bytes)
}

/// Store a blob of `bytes` for `oid` over `serial` in `txn`.
pub fn store_blob(store: &Store, txn: &mut Txn<&Store>, oid: Oid, serial: Tid, bytes: &[u8]) {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(bytes).unwrap();
    txn.store_blob(oid, serial, &blob_record(), file).unwrap();
}

/// Read the whole blob of `oid` at `tid`.
pub fn read_blob(store: &Store, oid: Oid, tid: Tid) -> Vec<u8> {
    try_read_blob(store, oid, tid).unwrap()
}

/// Read the whole blob of `oid` at `tid`, or return the text of the error.
pub fn try_read_blob(store: &Store, oid: Oid, tid: Tid) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    let mut reader = store.open_blob(oid, tid).map_err(|e| e.to_string())?;
    reader.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    Ok(bytes)
}

/// The bytes of the blob that [`restore_blob`] writes for `oid`.
pub fn blob_bytes(oid: Oid) -> Vec<u8> {
    format!("the blob of oid {}", oid.0).into_bytes()
}

/// What waits for the next durable commit after a deferred restore.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deferred {
    /// The commit: the finish places the blob, and commits without a sync.
    Commit,
    /// The commit and the blob, which stays in `blobs/tmp/`.
    CommitAndBlobs,
}

/// Restore one blob record of `oid` under `tid`. The restore is durable for
/// `None`, and deferred as `deferred` says.
pub fn restore_blob(store: &Store, tid: Tid, oid: Oid, deferred: Option<Deferred>) {
    let mut file = store.new_blob_file().unwrap();
    file.write_all(&blob_bytes(oid)).unwrap();
    let txn = match deferred {
        None => store.tpc_begin_restore(tid, b"copier", b"durable", b""),
        Some(Deferred::Commit) => {
            store.tpc_begin_restore_deferred(tid, b"copier", b"deferred", b"")
        }
        Some(Deferred::CommitAndBlobs) => {
            store.tpc_begin_restore_deferred_blobs(tid, b"copier", b"deferred", b"")
        }
    };
    let mut txn = txn.unwrap();
    txn.restore_blob(oid, BLOB_PICKLE, file).unwrap();
    assert_eq!(commit_txn(txn), tid);
}

/// Open a store in `vfs` with one durable blob restore under `BASE`, for
/// the oid 1.
pub fn base_store(vfs: &MemVfs) -> Store {
    let store = Store::open_vfs(vfs.clone()).unwrap();
    restore_blob(&store, BASE, Oid(1), None);
    store
}

/// Read the blob that [`restore_blob`] wrote for `oid` at `tid`, and check
/// its bytes, its size and its hash.
pub fn assert_blob(store: &Store, oid: Oid, tid: Tid) {
    assert_eq!(read_blob(store, oid, tid), blob_bytes(oid));
    store.verify_blob(oid, tid).unwrap();
}
