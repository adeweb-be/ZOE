//! Acceptance test of the undo of a transaction in Loupe ("Full CRUD", the
//! undo of the time-travel view; F11 and "Undo").
//!
//! In expert mode, the operator picks a transaction and undoes it. The
//! preview lists each object of the transaction: its record is still
//! current (a plain undo), a later transaction changed it (the undo goes
//! through the merge tiers), or it makes the undo fail. The undo is one
//! transaction with the user of Loupe and a description that starts with
//! `loupe:undo`. A refusal of the tiers gives its oid and writes nothing.
//! A transaction at or before the pack watermark has no undo. What the
//! preview marks current is undone plainly, or not at all.

mod common;

use std::path::Path;

use zoe_core::{Oid, Options, Store, Tid, ZoeError};
use zoe_loupe::{
    Editor, Error, Folder, Source, UndoKind, UndoPreview, commit_user, undo_description,
};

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

/// The tids of the store of `prepare`: the first transaction, which
/// creates the oids 1 and 2, and the transaction to undo, which changes
/// both and creates the oid 3.
struct Tids {
    first: Tid,
    undone: Tid,
}

/// Write the two transactions of [`Tids`] to a new store in `dir`, with
/// `options`, and return the folder that writes, with expert mode on.
fn prepare(dir: &Path, options: Options) -> (Folder, Tids) {
    let (first, undone) = {
        let store = Store::open_with(dir, options.clone()).unwrap();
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
        (first, undone)
    };
    let folder = Folder::open_with(dir, options)
        .unwrap()
        .into_writer()
        .unwrap();
    folder.set_expert(true).unwrap();
    (folder, Tids { first, undone })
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
fn the_preview_marks_each_current_record_and_then_a_later_change_as_a_merge() {
    let dir = common::fresh_dir("undo-preview");
    let (folder, tids) = prepare(&dir, Options::default());
    let editor: &dyn Editor = &folder;

    // Each record of the transaction is still current.
    let preview = editor.undo_preview(tids.undone).unwrap();
    assert_eq!(preview.tid, tids.undone);
    assert!(preview.undoable);
    assert_eq!(preview.user, "someone");
    assert_eq!(preview.description, "a change");
    assert_eq!(
        kinds(&preview),
        [
            (Oid(1), tids.undone, UndoKind::Current),
            (Oid(2), tids.undone, UndoKind::Current),
            (Oid(3), tids.undone, UndoKind::Current),
        ]
    );
    let classes: Vec<Option<&str>> = preview
        .objects
        .iter()
        .map(|object| object.class.as_deref())
        .collect();
    assert_eq!(
        classes,
        [Some("BTrees.IIBTree.IIBucket"), Some("m.C"), Some("m.C")]
    );
    assert!(preview.objects.iter().all(|object| object.reason.is_none()));

    // The preview reads only.
    assert_eq!(folder.last_tid(), tids.undone);

    // A later transaction changes the bucket: its undo goes through the
    // merge tiers. The other records are still current.
    let later = commit(
        folder.store(),
        &[(Oid(1), tids.undone, bucket(&[(1, 1), (2, 5), (3, 3)]))],
    );
    let preview = editor.undo_preview(tids.undone).unwrap();
    assert!(preview.undoable);
    assert_eq!(
        kinds(&preview),
        [
            (Oid(1), later, UndoKind::Merge),
            (Oid(2), tids.undone, UndoKind::Current),
            (Oid(3), tids.undone, UndoKind::Current),
        ]
    );

    // The JSON of the window: ids in ZODB form, the kind in lower case.
    let json = serde_json::to_value(&preview).unwrap();
    assert_eq!(json["tid"], tids.undone.repr());
    assert_eq!(json["objects"][0]["oid"], "0x01");
    assert_eq!(json["objects"][0]["serial"], later.repr());
    assert_eq!(json["objects"][0]["kind"], "merge");
    assert_eq!(json["objects"][1]["kind"], "current");
}

#[test]
fn an_undo_restores_each_state_in_one_transaction_of_loupe() {
    let dir = common::fresh_dir("undo-restore");
    let (folder, tids) = prepare(&dir, Options::default());
    let editor: &dyn Editor = &folder;
    let preview = editor.undo_preview(tids.undone).unwrap();

    let tid = editor.undo(&preview, "put the old values back").unwrap();
    assert!(tid > tids.undone);
    assert_eq!(folder.last_tid(), tid);

    // Each object has its state before the undone transaction. The object
    // that it created is deleted.
    let store = folder.store();
    assert_eq!(
        store.load_serial(Oid(1), tid).unwrap(),
        bucket(&[(1, 1), (2, 2)])
    );
    assert_eq!(store.load_serial(Oid(2), tid).unwrap(), plain(1));
    let created = folder.history(Oid(3)).unwrap();
    assert_eq!((created[0].tid, created[0].size), (tid, 0));
    assert!(matches!(
        folder.object(Oid(3)),
        Err(Error::Store(ZoeError::NotFound { .. }))
    ));
    assert_eq!(
        folder.diff(Oid(2), tids.first, tid).unwrap(),
        Vec::new(),
        "the state of the oid 2 is the state of the first transaction"
    );

    // One transaction, with the user of Loupe, the description of the
    // undo and the extension of the tool.
    let txns: Vec<_> = store
        .iterator(Some(tid), None)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(txns.len(), 1);
    let txn = &txns[0];
    assert_eq!(txn.tid, tid);
    assert_eq!(txn.user, commit_user().into_bytes());
    let description = undo_description(tids.undone, "put the old values back");
    assert_eq!(
        description,
        format!("loupe:undo {}: put the old values back", tids.undone.repr())
    );
    assert_eq!(txn.description, description.into_bytes());
    let extension = &txn.extension;
    assert!(extension.windows(5).any(|window| window == b"loupe"));
    let oids: Vec<Oid> = txn.records.iter().map(|record| record.oid).collect();
    assert_eq!(oids, [Oid(1), Oid(2), Oid(3)]);
}

#[test]
fn an_undo_of_a_changed_bucket_goes_through_the_merge_tiers() {
    let dir = common::fresh_dir("undo-merge");
    let (folder, tids) = prepare(&dir, Options::default());
    let editor: &dyn Editor = &folder;
    let later = commit(
        folder.store(),
        &[(Oid(1), tids.undone, bucket(&[(1, 1), (2, 5), (3, 3)]))],
    );
    let preview = editor.undo_preview(tids.undone).unwrap();
    assert_eq!(preview.objects[0].kind, UndoKind::Merge);
    assert_eq!(preview.objects[0].serial, later);

    let tid = editor.undo(&preview, "undo, keep the later key").unwrap();
    assert!(tid > later);
    // Tier 1 merges the bucket: the undone change goes, the later key
    // stays.
    let merged = folder.object(Oid(1)).unwrap();
    assert_eq!(merged.serial, tid);
    assert_eq!(merged.state, serde_json::json!([[1, 1, 2, 2, 3, 3]]));
    assert_eq!(folder.store().load_serial(Oid(2), tid).unwrap(), plain(1));
}

#[test]
fn an_undo_that_the_tiers_refuse_gives_its_oid_and_writes_nothing() {
    let dir = common::fresh_dir("undo-refused");
    let (folder, tids) = prepare(&dir, Options::default());
    let editor: &dyn Editor = &folder;
    // A later transaction changes the same key of the bucket again, so
    // tier 1 refuses the merge of the undo.
    let later = commit(
        folder.store(),
        &[(Oid(1), tids.undone, bucket(&[(1, 1), (2, 7)]))],
    );
    let preview = editor.undo_preview(tids.undone).unwrap();
    assert_eq!(preview.objects[0].kind, UndoKind::Merge);

    let refused = editor.undo(&preview, "undo the change");
    assert!(
        matches!(&refused, Err(Error::Undo { oid: Some(oid), reason }) if *oid == Oid(1) && !reason.is_empty()),
        "{refused:?}"
    );
    assert_eq!(folder.last_tid(), later);
    let store = folder.store();
    assert_eq!(
        store.load_before(Oid(1), Tid::MAX).unwrap().unwrap().data,
        bucket(&[(1, 1), (2, 7)])
    );
    assert_eq!(
        store.load_before(Oid(2), Tid::MAX).unwrap().unwrap().data,
        plain(2)
    );
}

#[test]
fn an_object_that_makes_the_undo_fail_shows_in_the_preview_and_stops_the_undo() {
    let dir = common::fresh_dir("undo-fails");
    let (folder, tids) = prepare(&dir, Options::default());
    let editor: &dyn Editor = &folder;
    // A later transaction changes the object that the undone transaction
    // created: no undo can delete it.
    let later = commit(folder.store(), &[(Oid(3), tids.undone, plain(9))]);
    let preview = editor.undo_preview(tids.undone).unwrap();
    assert!(preview.undoable);
    let created = &preview.objects[2];
    assert_eq!((created.oid, created.serial), (Oid(3), later));
    assert_eq!(created.kind, UndoKind::Fails);
    assert!(
        created
            .reason
            .as_deref()
            .is_some_and(|reason| !reason.is_empty())
    );
    assert_eq!(preview.objects[0].kind, UndoKind::Current);

    let refused = editor.undo(&preview, "undo the change");
    assert!(
        matches!(&refused, Err(Error::Undo { oid: Some(oid), .. }) if *oid == Oid(3)),
        "{refused:?}"
    );
    assert_eq!(folder.last_tid(), later);
}

#[test]
fn the_undo_of_what_the_preview_marked_current_never_merges() {
    let dir = common::fresh_dir("undo-plain");
    let (folder, tids) = prepare(&dir, Options::default());
    let editor: &dyn Editor = &folder;
    let preview = editor.undo_preview(tids.undone).unwrap();
    assert_eq!(preview.objects[0].kind, UndoKind::Current);

    // Another transaction adds a key to the bucket after the preview. Tier
    // 1 could merge the undo, but the preview promised a plain undo.
    let later = commit(
        folder.store(),
        &[(Oid(1), tids.undone, bucket(&[(1, 1), (2, 5), (3, 3)]))],
    );
    let failed = editor.undo(&preview, "undo the change");
    assert!(
        matches!(&failed, Err(Error::Conflict { oid, .. }) if *oid == Oid(1)),
        "{failed:?}"
    );
    assert_eq!(folder.last_tid(), later);
    assert_eq!(
        folder
            .store()
            .load_before(Oid(2), Tid::MAX)
            .unwrap()
            .unwrap()
            .data,
        plain(2)
    );
}

#[test]
fn a_transaction_at_or_before_the_pack_watermark_is_refused() {
    let dir = common::fresh_dir("undo-packed");
    // A pack without garbage collection keeps the current records of the
    // objects that no root reaches.
    let options = Options {
        pack_gc: false,
        ..Options::default()
    };
    let (folder, tids) = prepare(&dir, options);
    let editor: &dyn Editor = &folder;
    let store = folder.store();
    let after = commit(store, &[(Oid(4), Tid(0), plain(4))]);
    let early = editor.undo_preview(tids.undone).unwrap();
    assert!(early.undoable);

    store.pack(tids.undone).unwrap();
    assert_eq!(store.pack_watermark().unwrap(), tids.undone);

    // At and before the watermark: no undo.
    for tid in [tids.first, tids.undone] {
        let preview = editor.undo_preview(tid).unwrap();
        assert_eq!(preview.tid, tid);
        assert!(!preview.undoable, "{tid:?}");
        let refused = editor.undo(&preview, "undo a packed transaction");
        assert!(matches!(refused, Err(Error::Undo { .. })), "{refused:?}");
    }
    // A preview from before the pack is refused too.
    let refused = editor.undo(&early, "undo a packed transaction");
    assert!(matches!(refused, Err(Error::Undo { .. })), "{refused:?}");
    assert_eq!(folder.last_tid(), after);

    // A transaction after the watermark keeps its undo.
    let preview = editor.undo_preview(after).unwrap();
    assert!(preview.undoable);
    assert_eq!(kinds(&preview), [(Oid(4), after, UndoKind::Current)]);
}

#[test]
fn without_expert_mode_the_preview_and_the_undo_are_refused() {
    let dir = common::fresh_dir("undo-expert");
    let (folder, tids) = prepare(&dir, Options::default());
    let editor: &dyn Editor = &folder;
    let preview = editor.undo_preview(tids.undone).unwrap();

    editor.set_expert(false).unwrap();
    let refused = editor.undo_preview(tids.undone);
    assert!(matches!(refused, Err(Error::NotExpert)), "{refused:?}");
    let refused = editor.undo(&preview, "undo the change");
    assert!(matches!(refused, Err(Error::NotExpert)), "{refused:?}");
    // A direct call of the trait, past `undo`, checks expert mode itself.
    let refused = editor.write_undo(&preview, "undo the change");
    assert!(matches!(refused, Err(Error::NotExpert)), "{refused:?}");
    assert_eq!(folder.last_tid(), tids.undone);

    // In expert mode, the undo needs a description.
    editor.set_expert(true).unwrap();
    for description in ["", " \n\t"] {
        let refused = editor.undo(&preview, description);
        assert!(
            matches!(refused, Err(Error::EmptyDescription)),
            "{refused:?}"
        );
        let refused = editor.write_undo(&preview, description);
        assert!(
            matches!(refused, Err(Error::EmptyDescription)),
            "{refused:?}"
        );
    }
    assert_eq!(folder.last_tid(), tids.undone);

    // A folder that is not open for writes refuses the undo.
    drop(folder);
    let reader = Folder::open(&dir).unwrap();
    let editor: &dyn Editor = &reader;
    editor.set_expert(true).unwrap();
    let refused = editor.undo(&preview, "undo the change");
    assert!(matches!(refused, Err(Error::ReadOnly)), "{refused:?}");
    let source: &dyn Source = &reader;
    assert_eq!(source.last_transaction().unwrap(), tids.undone);
}
