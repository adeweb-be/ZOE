//! Tests of the guards of the undo of Loupe through `zoe serve`.
//!
//! The undo marks each object of its preview read-current at the serial of
//! the preview. So when another client changes an object that the preview
//! marks current, the vote fails with a read conflict: the undo is a
//! conflict and writes nothing, and the merge tiers never run on an object
//! that the preview marks current. An undone object that the preview does
//! not list is a conflict too.

mod common;

use std::path::Path;

use zoe_core::{Oid, Tid};
use zoe_loupe::{Editor, Error, Server, Settings, Source, UndoKind, UndoPreview};

use common::{Server as Serve, commit, fresh_dir, load, open_store};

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

/// Write a store in `dir` with two transactions: the first creates the
/// bucket of the oid 1 and the object of the oid 2, the second changes
/// both. Close the store and return the tid of the second.
fn prepare(dir: &Path) -> Tid {
    let store = open_store(dir);
    let mut txn = store.tpc_begin(b"someone", b"create", b"").unwrap();
    txn.store(Oid(1), Tid(0), &bucket(&[(1, 1), (2, 2)]))
        .unwrap();
    txn.store(Oid(2), Tid(0), &plain(1)).unwrap();
    txn.vote().unwrap();
    let first = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"someone", b"change", b"").unwrap();
    txn.store(Oid(1), first, &bucket(&[(1, 1), (2, 5)]))
        .unwrap();
    txn.store(Oid(2), first, &plain(2)).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// The oid, the current serial and the kind of each object of `preview`.
fn kinds(preview: &UndoPreview) -> Vec<(Oid, Tid, UndoKind)> {
    preview
        .objects
        .iter()
        .map(|object| (object.oid, object.serial, object.kind))
        .collect()
}

#[test]
fn a_change_after_the_preview_is_a_conflict_and_writes_nothing() {
    let dir = fresh_dir("loupe-undo-guards-read-conflict");
    let store = dir.join("store");
    let undone = prepare(&store);
    let serve = Serve::path(&store);
    let loupe = Server::connect(&Settings::new(serve.addr.to_string())).unwrap();
    let editor: &dyn Editor = &loupe;
    let source: &dyn Source = &loupe;
    editor.set_expert(true).unwrap();

    // Each record of the transaction is still current.
    let preview = editor.undo_preview(undone).unwrap();
    assert!(preview.undoable);
    assert_eq!(
        kinds(&preview),
        [
            (Oid(1), undone, UndoKind::Current),
            (Oid(2), undone, UndoKind::Current),
        ]
    );

    // Another client adds a key to the bucket after the preview. Tier 1
    // could merge the undo with that change, but the preview promised a
    // plain undo.
    let mut other = serve.client("1");
    let later = commit(
        &mut other,
        1,
        &[(1, undone.0, bucket(&[(1, 1), (2, 5), (3, 3)]))],
    )
    .unwrap();
    let error = editor.undo(&preview, "undo the change").unwrap_err();
    assert!(
        matches!(error, Error::Conflict { oid: Oid(1), .. }),
        "{error:?}"
    );

    // The undo wrote nothing.
    assert_eq!(source.last_transaction().unwrap().0, later);
    assert_eq!(
        load(&mut other, 1).unwrap(),
        (bucket(&[(1, 1), (2, 5), (3, 3)]), later)
    );
    assert_eq!(load(&mut other, 2).unwrap(), (plain(2), undone.0));

    // A new preview shows the merge, and its undo keeps the later key.
    let preview = editor.undo_preview(undone).unwrap();
    assert_eq!(
        kinds(&preview),
        [
            (Oid(1), Tid(later), UndoKind::Merge),
            (Oid(2), undone, UndoKind::Current),
        ]
    );
    let tid = editor.undo(&preview, "undo the change").unwrap();
    assert!(tid.0 > later);
    let merged = source.latest().unwrap().object(Oid(1)).unwrap();
    assert_eq!(merged.serial, tid);
    assert_eq!(merged.state, serde_json::json!([[1, 1, 2, 2, 3, 3]]));
    assert_eq!(load(&mut other, 2).unwrap(), (plain(1), tid.0));
}

#[test]
fn an_undone_object_outside_the_preview_is_a_conflict() {
    let dir = fresh_dir("loupe-undo-guards-left-out");
    let store = dir.join("store");
    let undone = prepare(&store);
    let serve = Serve::path(&store);
    let loupe = Server::connect(&Settings::new(serve.addr.to_string())).unwrap();
    let editor: &dyn Editor = &loupe;
    let source: &dyn Source = &loupe;
    editor.set_expert(true).unwrap();

    // The fields of a preview are public: this one leaves out the bucket.
    let mut preview = editor.undo_preview(undone).unwrap();
    preview.objects.retain(|object| object.oid != Oid(1));
    let error = editor
        .undo(&preview, "undo without the bucket")
        .unwrap_err();
    assert!(
        matches!(error, Error::Conflict { oid: Oid(1), .. }),
        "{error:?}"
    );
    assert_eq!(source.last_transaction().unwrap(), undone);
    let mut other = serve.client("1");
    assert_eq!(
        load(&mut other, 1).unwrap(),
        (bucket(&[(1, 1), (2, 5)]), undone.0)
    );
}
