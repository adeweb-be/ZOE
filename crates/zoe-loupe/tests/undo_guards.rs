//! Tests of the guards of the undo of a transaction on a folder.
//!
//! The fields of `UndoPreview` are public, so a caller can give the undo a
//! preview that leaves out an object of the transaction. The undo marks
//! read-current only the objects of the preview, so an object outside it
//! could change unseen. The undo then fails with `Conflict` and writes
//! nothing, as the server path does at its vote.

mod common;

use std::path::Path;

use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{Editor, Error, Folder, UndoKind, UndoPreview};

/// The record of an `IIBucket` of `items`, as ZODB's pickler writes it.
fn bucket(items: &[(u8, u8)]) -> Vec<u8> {
    let mut record = b"\x80\x03cBTrees.IIBTree\nIIBucket\nq\x00.\x80\x03(".to_vec();
    for (key, value) in items {
        record.extend([b'K', *key, b'K', *value]);
    }
    record.extend(b"tq\x01\x85q\x02.");
    record
}

/// The record of an object of the class `m.C` whose state is the int `n`.
fn plain(n: u8) -> Vec<u8> {
    let mut record = b"\x80\x03cm\nC\nq\x00.\x80\x03K".to_vec();
    record.extend([n, b'.']);
    record
}

/// Commit `writes`, each an oid, the serial that it read and its record,
/// in one transaction of `store`, and return the tid.
fn commit(store: &Store, writes: &[(Oid, Tid, Vec<u8>)]) -> Tid {
    let mut txn = store.tpc_begin(b"someone", b"a change", b"").unwrap();
    for (oid, serial, record) in writes {
        txn.store(*oid, *serial, record).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Write a store in `dir` with three transactions: the first creates the
/// oids 1 and 2, the transaction to undo changes both and creates the oid
/// 3, and a later transaction changes the bucket of the oid 1 again.
/// Return the folder that writes, with expert mode on, the tid to undo and
/// the later tid.
fn prepare(dir: &Path) -> (Folder, Tid, Tid) {
    let (undone, later) = {
        let store = Store::open(dir).unwrap();
        let first = commit(
            &store,
            &[
                (Oid(1), Tid(0), bucket(&[(1, 1), (2, 2)])),
                (Oid(2), Tid(0), plain(1)),
            ],
        );
        let undone = commit(
            &store,
            &[
                (Oid(1), first, bucket(&[(1, 1), (2, 5)])),
                (Oid(2), first, plain(2)),
                (Oid(3), Tid(0), plain(3)),
            ],
        );
        let later = commit(
            &store,
            &[(Oid(1), undone, bucket(&[(1, 1), (2, 5), (3, 3)]))],
        );
        (undone, later)
    };
    let folder = Folder::open(dir).unwrap().into_writer().unwrap();
    folder.set_expert(true).unwrap();
    (folder, undone, later)
}

/// Return `preview` without the object `oid`.
fn without(preview: &UndoPreview, oid: Oid) -> UndoPreview {
    let mut preview = preview.clone();
    preview.objects.retain(|object| object.oid != oid);
    preview
}

#[test]
fn an_undo_refuses_a_preview_that_leaves_out_an_object() {
    let dir = common::fresh_dir("undo-guards-left-out");
    let (folder, undone, later) = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let preview = editor.undo_preview(undone).unwrap();
    let kinds: Vec<(Oid, UndoKind)> = preview
        .objects
        .iter()
        .map(|object| (object.oid, object.kind))
        .collect();
    assert_eq!(
        kinds,
        [
            (Oid(1), UndoKind::Merge),
            (Oid(2), UndoKind::Current),
            (Oid(3), UndoKind::Current),
        ]
    );

    // Tier 1 merges the bucket, but the preview does not list it, so the
    // undo has no read-current mark for it.
    let error = editor
        .undo(&without(&preview, Oid(1)), "undo without the bucket")
        .unwrap_err();
    assert!(
        matches!(error, Error::Conflict { oid: Oid(1), .. }),
        "{error:?}"
    );
    // A current object that the preview leaves out fails the same way.
    let error = editor
        .undo(&without(&preview, Oid(3)), "undo without the new object")
        .unwrap_err();
    assert!(
        matches!(error, Error::Conflict { oid: Oid(3), .. }),
        "{error:?}"
    );

    // Nothing was written, and the store takes the undo of the whole
    // preview after the refusals.
    assert_eq!(folder.last_tid(), later);
    assert_eq!(
        folder.store().load(Oid(1)).unwrap().0,
        bucket(&[(1, 1), (2, 5), (3, 3)])
    );
    let tid = editor.undo(&preview, "undo the whole transaction").unwrap();
    assert!(tid > later);
    let merged = folder.object(Oid(1)).unwrap();
    assert_eq!(merged.serial, tid);
    assert_eq!(merged.state, serde_json::json!([[1, 1, 2, 2, 3, 3]]));
}
