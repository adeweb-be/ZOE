//! Acceptance test of the editor of Loupe ("Full CRUD", rows Update and
//! Revert).
//!
//! In expert mode, an edit changes one value of the decoded tree of a
//! record, by a JSON pointer of the state, and the encoder writes each
//! untouched node back in its form. The dry run shows the diff of the two
//! decoded states. The commit is one transaction with the user
//! `loupe:<operating-system user>`, a typed description and the extension
//! of the tool. A commit over a changed record is a conflict and writes
//! nothing. A revert stores the record of an earlier tid as a new record.
//! Without expert mode, each editor call is refused.
//!
//! The reindex queue of `zoe.plone` ("Application invariants", guard 3):
//! while the store holds the marker of the queue, a commit, a plan and an
//! undo of the editor stage one key in the durable namespace of the queue
//! for each object that they write, in their own transaction. They stage a
//! second key, the security key, for an object whose local roles or
//! permissions they change, but not for one that they create or delete.
//! Without the marker, they stage none. A commit that fails stages none
//! either.

mod common;

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::path::PathBuf;

use serde_json::Value as Json;
use zoe_core::{Flavour, Oid, Store, Tid};
use zoe_loupe::{
    Draft, Edit, Editor, Error, Folder, Link, NewOids, Operation, Place, REINDEX_MARKER,
    REINDEX_NAMESPACE, ReindexQueue, Typed, UndoKind, VERSION, commit_user,
};

/// The records of the round-trip corpus of zoe-pickle, by file name.
fn corpus() -> Vec<(String, Vec<u8>)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../zoe-pickle/tests/corpus");
    let mut records: Vec<(String, Vec<u8>)> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "record"))
        .map(|path| {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            (name, std::fs::read(&path).unwrap())
        })
        .collect();
    records.sort();
    assert!(
        records.len() > 50,
        "the corpus holds {} records",
        records.len()
    );
    records
}

/// Write each record of the corpus to a new store in `dir`, the record of
/// index `i` under the oid `i + 1`, in one transaction.
fn corpus_store(dir: &std::path::Path, records: &[(String, Vec<u8>)]) {
    let store = Store::open(dir).unwrap();
    let mut txn = store.tpc_begin_restore(Tid(0x10), b"", b"", b"").unwrap();
    for (i, (_, data)) in records.iter().enumerate() {
        txn.restore(Oid(i as u64 + 1), Some(data)).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// Add the segment `segment` to the JSON pointer `at`.
fn push(at: &str, segment: &str) -> String {
    format!("{at}/{}", segment.replace('~', "~0").replace('/', "~1"))
}

/// The leaves of a JSON state that an editor can set: each pointer, with
/// the typed value that the state shows there.
fn leaves(state: &Json) -> Vec<(String, Typed)> {
    let mut found = Vec::new();
    let mut stack = vec![(String::new(), state)];
    while let Some((at, value)) = stack.pop() {
        match value {
            Json::Null => found.push((at, Typed::None)),
            Json::Bool(b) => found.push((at, Typed::Bool(*b))),
            Json::Number(n) => match n.as_i64() {
                Some(i) => found.push((at, Typed::Int(i.to_string()))),
                None => found.push((at, Typed::Float(n.as_f64().unwrap()))),
            },
            Json::String(s) => found.push((at, Typed::Str(s.clone()))),
            Json::Array(items) => {
                for (i, item) in items.iter().enumerate() {
                    stack.push((push(&at, &i.to_string()), item));
                }
            }
            Json::Object(map) => {
                if let Some(Json::String(int)) = map.get("$int")
                    && map.len() == 1
                {
                    found.push((at, Typed::Int(int.clone())));
                } else if let Some(Json::String(float)) = map.get("$float")
                    && map.len() == 1
                {
                    let value = match float.as_str() {
                        "nan" => f64::NAN,
                        "inf" => f64::INFINITY,
                        "-inf" => f64::NEG_INFINITY,
                        text => text.parse().unwrap(),
                    };
                    found.push((at, Typed::Float(value)));
                } else if let Some(Json::Array(pairs)) = map.get("$dict") {
                    for (i, pair) in pairs.iter().enumerate() {
                        let at = push(&push(&at, "$dict"), &i.to_string());
                        stack.push((push(&at, "1"), &pair[1]));
                    }
                } else if !map.keys().any(|key| key.starts_with('$')) {
                    for (key, item) in map {
                        stack.push((push(&at, key), item));
                    }
                }
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found
}

/// Another value of the same kind as `value`.
fn other(value: &Typed) -> Typed {
    match value {
        Typed::None => Typed::Str("edited".into()),
        Typed::Bool(b) => Typed::Bool(!b),
        Typed::Int(text) => {
            let n: i128 = match text.strip_prefix("0x") {
                Some(hex) => i128::from_str_radix(hex, 16).unwrap_or(1),
                None => text.parse().unwrap_or(1),
            };
            Typed::Int(n.wrapping_add(1).to_string())
        }
        // A large float does not change when it adds 1.5.
        Typed::Float(f) if f.is_finite() && f + 1.5 != *f => Typed::Float(f + 1.5),
        Typed::Float(f) if f.is_finite() => Typed::Float(f / 2.0),
        Typed::Float(_) => Typed::Float(0.5),
        Typed::Str(s) => Typed::Str(format!("{s}!")),
        other => panic!("no other value for {other:?}"),
    }
}

/// Tell if the change at `path` covers the pointer `at`: `path` is `at`
/// or a value that holds it.
fn covers(path: &str, at: &str) -> bool {
    at == path || at.starts_with(&format!("{path}/"))
}

fn set(at: &str, value: Typed) -> Edit {
    Edit::Set {
        at: at.to_owned(),
        value,
    }
}

#[test]
fn an_edit_of_the_corpus_changes_the_decoded_tree_only_at_its_pointer() {
    let dir = common::fresh_dir("editor-corpus");
    let records = corpus();
    corpus_store(&dir, &records);
    let folder = Folder::open(&dir).unwrap();
    let editor: &dyn Editor = &folder;
    editor.set_expert(true).unwrap();

    let (mut edits, mut refusals) = (0, 0);
    for (i, (name, data)) in records.iter().enumerate() {
        let oid = Oid(i as u64 + 1);
        let object = folder.object(oid).unwrap();
        if object.error.is_some() {
            continue;
        }
        for (at, value) in leaves(&object.state).into_iter().take(24) {
            // A set to the value itself gives the record byte for byte.
            match editor.update(oid, object.serial, &[set(&at, value.clone())]) {
                Ok(draft) => assert_eq!(&draft.record, data, "{name} {at}: a set to itself"),
                Err(Error::Edit { .. }) => {}
                Err(error) => panic!("{name} {at}: {error}"),
            }
            match editor.update(oid, object.serial, &[set(&at, other(&value))]) {
                Ok(draft) => {
                    edits += 1;
                    zoe_pickle::decode_record(&draft.record).unwrap();
                    let dry = editor.dry_run(&draft, None).unwrap();
                    assert_eq!(dry.changes.len(), 1, "{name} {at}: {:?}", dry.changes);
                    assert!(
                        covers(&dry.changes[0].path, &at),
                        "{name} {at}: {:?}",
                        dry.changes
                    );
                    assert!(!dry.changed);
                    assert!(dry.bytes > 0, "{name} {at}");
                }
                // A value that another place shares is not editable.
                Err(Error::Edit { .. }) => refusals += 1,
                Err(error) => panic!("{name} {at}: {error}"),
            }
        }
    }
    assert!(edits > 200, "{edits} edits, {refusals} refusals");
    assert!(refusals * 4 < edits, "{edits} edits, {refusals} refusals");
}

#[test]
fn an_edit_inside_an_opaque_node_is_refused() {
    let dir = common::fresh_dir("editor-opaque");
    let records = corpus();
    corpus_store(&dir, &records);
    let folder = Folder::open(&dir).unwrap();
    let editor: &dyn Editor = &folder;
    editor.set_expert(true).unwrap();

    let mut opaque = 0;
    for (i, _) in records.iter().enumerate() {
        let oid = Oid(i as u64 + 1);
        let object = folder.object(oid).unwrap();
        let mut stack = vec![(String::new(), &object.state)];
        while let Some((at, value)) = stack.pop() {
            match value {
                Json::Object(map) if map.contains_key("$opaque") => {
                    opaque += 1;
                    for below in [push(&at, "pickle"), push(&at, "0"), push(&at, "$opaque")] {
                        let refused =
                            editor.update(oid, object.serial, &[set(&below, Typed::None)]);
                        assert!(
                            matches!(refused, Err(Error::Edit { .. })),
                            "{below}: {refused:?}"
                        );
                    }
                }
                Json::Object(map) => {
                    for (key, item) in map {
                        stack.push((push(&at, key), item));
                    }
                }
                Json::Array(items) => {
                    for (i, item) in items.iter().enumerate() {
                        stack.push((push(&at, &i.to_string()), item));
                    }
                }
                _ => {}
            }
        }
    }
    assert!(opaque > 0);
}

/// The fixture store as a folder that writes, in expert mode, with the oid
/// of `/plone/folder/doc`.
fn writer(name: &str) -> (zoe_core::testing::TempDir, Folder, Oid) {
    let (dir, fixture, folder) = common::open(name);
    let (doc, _) = fixture.at_path("/plone/folder/doc");
    let folder = folder.into_writer().unwrap();
    assert!(folder.is_writer());
    folder.set_expert(true).unwrap();
    (dir, folder, doc)
}

/// The current serial of `oid` in `folder`.
fn serial(folder: &Folder, oid: Oid) -> Tid {
    folder.object(oid).unwrap().serial
}

/// The pickle of the extension that a commit of Loupe writes.
fn extension() -> Vec<u8> {
    let mut pickle = b"\x80\x03}(".to_vec();
    for text in ["tool", "loupe", "version", VERSION] {
        pickle.push(b'X');
        pickle.extend((text.len() as u32).to_le_bytes());
        pickle.extend(text.as_bytes());
    }
    pickle.extend(b"u.");
    pickle
}

#[test]
fn a_folder_commit_writes_one_transaction_with_its_user_description_and_extension() {
    let (_dir, folder, doc) = writer("editor-commit");
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();
    let read = serial(&folder, doc);

    let draft = editor
        .update(doc, read, &[set("/title", Typed::Str("Doc, third".into()))])
        .unwrap();
    let dry = editor.dry_run(&draft, Some("/plone/folder/doc")).unwrap();
    assert_eq!(dry.changes.len(), 1);
    assert_eq!(dry.changes[0].path, "/title");
    assert_eq!(dry.changes[0].after, Some(Json::from("Doc, third")));
    assert!(!dry.changed);
    assert!(dry.catalog.is_none());

    let tid = editor.commit(&draft, "retitle the document").unwrap();
    assert!(tid > before);
    let txns: Vec<_> = folder
        .store()
        .iterator(Some(Tid(before.0 + 1)), None)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(txns.len(), 1);
    let txn = &txns[0];
    assert_eq!(txn.tid, tid);
    assert_eq!(txn.user, commit_user().into_bytes());
    assert!(commit_user().starts_with("loupe:"));
    assert_eq!(txn.description, b"retitle the document");
    assert_eq!(txn.extension, extension());
    assert_eq!(txn.records.len(), 1);
    assert_eq!(txn.records[0].oid, doc);
    assert_eq!(txn.records[0].data.as_deref(), Some(&draft.record[..]));
    assert_eq!(
        folder.object(doc).unwrap().state["title"],
        Json::from("Doc, third")
    );

    // The dry run equals the diff of the two committed records.
    assert_eq!(folder.diff(doc, read, tid).unwrap(), dry.changes);
}

#[test]
fn the_dry_run_equals_the_diff_of_the_two_committed_records() {
    let (_dir, folder, doc) = writer("editor-dry-run");
    let editor: &dyn Editor = &folder;
    let read = serial(&folder, doc);
    let edits = [
        set("/title", Typed::Str("Doc, fourth".into())),
        set("/text", Typed::Int("12".into())),
        Edit::Add {
            at: "/note".into(),
            value: Typed::List(vec![Typed::Bool(true), Typed::None]),
        },
    ];
    let draft = editor.update(doc, read, &edits).unwrap();
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(dry.changes.len(), 3, "{:?}", dry.changes);
    let tid = editor.commit(&draft, "edit three values").unwrap();
    assert_eq!(folder.diff(doc, read, tid).unwrap(), dry.changes);
    let state = folder.object(doc).unwrap().state;
    assert_eq!(state["text"], Json::from(12));
    assert_eq!(state["note"], serde_json::json!([true, null]));
}

#[test]
fn an_empty_description_is_refused() {
    let (_dir, folder, doc) = writer("editor-empty");
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();
    let draft = editor
        .update(
            doc,
            serial(&folder, doc),
            &[set("/title", Typed::Str("x".into()))],
        )
        .unwrap();
    for description in ["", "   ", "\n\t"] {
        let refused = editor.commit(&draft, description);
        assert!(
            matches!(refused, Err(Error::EmptyDescription)),
            "{refused:?}"
        );
    }
    assert_eq!(folder.last_tid(), before);
}

#[test]
fn a_commit_over_a_changed_record_fails_with_the_conflict_and_writes_nothing() {
    let (_dir, folder, doc) = writer("editor-conflict");
    let editor: &dyn Editor = &folder;
    let read = serial(&folder, doc);
    let draft = editor
        .update(doc, read, &[set("/title", Typed::Str("mine".into()))])
        .unwrap();

    // Another writer changes the document after the pane read it.
    let theirs = editor
        .update(doc, read, &[set("/title", Typed::Str("theirs".into()))])
        .unwrap();
    let store = folder.store();
    let mut txn = store.tpc_begin(b"other", b"another edit", b"").unwrap();
    txn.store(doc, read, &theirs.record).unwrap();
    txn.vote().unwrap();
    let changed = txn.finish().unwrap();

    // The dry run tells it, and the commit fails with the conflict.
    let dry = editor.dry_run(&draft, None).unwrap();
    assert!(dry.changed);
    assert_eq!(dry.current, Some(changed));
    let failed = editor.commit(&draft, "retitle");
    assert!(
        matches!(failed, Err(Error::Conflict { oid, .. }) if oid == doc),
        "{failed:?}"
    );
    assert_eq!(folder.last_tid(), changed);
    assert_eq!(
        folder.object(doc).unwrap().state["title"],
        Json::from("theirs")
    );
}

#[test]
fn a_revert_gives_a_record_whose_state_equals_the_old_one() {
    let (_dir, folder, doc) = writer("editor-revert");
    let editor: &dyn Editor = &folder;
    let history = folder.history(doc).unwrap();
    let first = history.last().unwrap().tid;
    let current = history[0].tid;
    let old = folder.store().load_serial(doc, first).unwrap();

    let draft = editor.revert(doc, current, first).unwrap();
    assert_eq!(draft.record, old);
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(dry.changes, folder.diff(doc, current, first).unwrap());
    let tid = editor.commit(&draft, "revert the document").unwrap();
    assert_eq!(folder.store().load_serial(doc, tid).unwrap(), old);
    assert!(folder.diff(doc, first, tid).unwrap().is_empty());
    assert_eq!(
        folder.history(doc).unwrap()[0].description,
        "revert the document"
    );
}

#[test]
fn a_new_blob_file_replaces_the_blob_of_an_object() {
    let (_dir, folder, _) = writer("editor-blob");
    let editor: &dyn Editor = &folder;
    let blob_record = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";
    let store = folder.store();
    let oid = store.new_oid().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"old bytes").unwrap();
    txn.store_blob(oid, Tid(0), blob_record, file).unwrap();
    txn.vote().unwrap();
    let first = txn.finish().unwrap();

    let draft = editor.replace_blob(oid, first, b"new bytes").unwrap();
    assert_eq!(draft.record, blob_record);
    let tid = editor.commit(&draft, "replace the file").unwrap();
    let mut bytes = Vec::new();
    store
        .open_blob(oid, tid)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes, b"new bytes");

    // A revert gives the old file back.
    let draft = editor.revert(oid, tid, first).unwrap();
    assert_eq!(draft.blob.as_deref(), Some(&b"old bytes"[..]));
    let reverted = editor.commit(&draft, "revert the file").unwrap();
    bytes.clear();
    store
        .open_blob(oid, reverted)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes, b"old bytes");

    // An object that is not a blob has no file to replace.
    let doc = common::fixture().at_path("/plone/folder/doc").0;
    let refused = editor.replace_blob(doc, serial(&folder, doc), b"x");
    assert!(matches!(refused, Err(Error::Edit { .. })), "{refused:?}");
}

#[test]
fn without_expert_mode_every_write_call_is_refused() {
    let (_dir, fixture, folder) = common::open("editor-not-expert");
    let (doc, _) = fixture.at_path("/plone/folder/doc");
    let read = serial(&folder, doc);
    let before = folder.last_tid();

    // Expert mode is off at each open, also for a folder that writes.
    let folder = folder.into_writer().unwrap();
    let check = |folder: &Folder| {
        let editor: &dyn Editor = folder;
        assert!(!editor.expert());
        let edits = [set("/title", Typed::Str("x".into()))];
        let draft = Draft {
            oid: doc,
            serial: read,
            record: folder.store().load_serial(doc, read).unwrap(),
            blob: None,
        };
        let refused = [
            editor.update(doc, read, &edits).err(),
            editor.dry_run(&draft, None).err(),
            editor.commit(&draft, "edit").err(),
            editor.revert(doc, read, fixture.txns[1].tid).err(),
            editor.replace_blob(doc, read, b"x").err(),
        ];
        for error in refused {
            assert!(matches!(error, Some(Error::NotExpert)), "{error:?}");
        }
    };
    check(&folder);
    // A switch off after a switch on refuses again.
    folder.set_expert(true).unwrap();
    assert!(folder.expert());
    folder.set_expert(false).unwrap();
    check(&folder);
    assert_eq!(folder.last_tid(), before);
}

/// The marker of the reindex queue, as the backend `reindex` of
/// `zoe.plone` writes it: the paths of the sites of the store, as JSON.
const MARKER: &[u8] = br#"{"sites":["/plone"]}"#;

/// Write the marker of the reindex queue into the store of `folder`, in a
/// transaction of its own.
fn mark(folder: &Folder) {
    let store = folder.store();
    let mut txn = store.tpc_begin(b"System Processes", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        REINDEX_NAMESPACE,
        REINDEX_MARKER,
        MARKER,
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// The oids of the keys of the reindex queue of the store of `folder`. The
/// marker is not the key of an object.
fn queued(folder: &Folder) -> BTreeSet<Oid> {
    let pairs = folder
        .store()
        .kv_scan(Flavour::Durable, REINDEX_NAMESPACE, None, None, 1000)
        .unwrap();
    pairs
        .into_iter()
        .filter(|(key, _)| key != REINDEX_MARKER)
        .map(|(key, value)| {
            // The value is the time of the commit in microseconds, 8 bytes.
            assert_eq!(value.len(), 8, "{value:?}");
            Oid(u64::from_be_bytes(key.try_into().unwrap()))
        })
        .collect()
}

/// The tid of the last commit that wrote the reindex queue.
fn generation(folder: &Folder) -> Tid {
    folder.store().kv_generation(REINDEX_NAMESPACE).unwrap()
}

/// A create of an item that the attribute `note` of `doc` links.
fn create_under(folder: &Folder, doc: Oid) -> Operation {
    Operation::Create {
        class: "m.Item".into(),
        state: Typed::Dict(vec![(
            Typed::Str("title".into()),
            Typed::Str("item".into()),
        )]),
        link: Some(Link {
            container: doc,
            serial: serial(folder, doc),
            place: Place::Attribute { at: "/note".into() },
        }),
    }
}

#[test]
fn with_the_marker_each_commit_of_the_editor_stages_one_key_for_each_object_it_writes() {
    let (_dir, folder, doc) = writer("editor-reindex-queue");
    let editor: &dyn Editor = &folder;
    mark(&folder);
    let queue = ReindexQueue {
        sites: vec!["/plone".into()],
    };
    assert_eq!(editor.reindex_queue().unwrap(), Some(queue.clone()));

    // An edit: one key, for the object, in the transaction of the edit.
    let draft = editor
        .update(
            doc,
            serial(&folder, doc),
            &[set("/title", Typed::Str("queued".into()))],
        )
        .unwrap();
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(dry.reindex, Some(queue.clone()));
    let edited = editor.commit(&draft, "retitle the document").unwrap();
    assert_eq!(queued(&folder), BTreeSet::from([doc]));
    assert_eq!(generation(&folder), edited);

    // A plan: one key for each record of the plan, the new object and the
    // container that links it.
    let plan = editor
        .plan(&create_under(&folder, doc), None, NewOids::Allocate)
        .unwrap();
    assert_eq!(plan.created.len(), 1);
    let item = plan.created[0];
    assert_eq!(editor.dry_run_plan(&plan).unwrap().reindex, Some(queue));
    let created = editor.commit_plan(&plan, "create an item").unwrap();
    assert_eq!(queued(&folder), BTreeSet::from([doc, item]));
    assert_eq!(generation(&folder), created);

    // The drain of the backend deletes the keys.
    let store = folder.store();
    let mut txn = store.tpc_begin(b"System Processes", b"", b"").unwrap();
    for oid in [doc, item] {
        txn.kv_delete(Flavour::Durable, REINDEX_NAMESPACE, &oid.0.to_be_bytes())
            .unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
    assert!(queued(&folder).is_empty());

    // An undo of the plan: one key for each object that it writes back.
    let preview = editor.undo_preview(created).unwrap();
    let undone = editor.undo(&preview, "take the item back").unwrap();
    let objects: BTreeSet<Oid> = preview.objects.iter().map(|object| object.oid).collect();
    assert_eq!(objects, BTreeSet::from([doc, item]));
    assert_eq!(queued(&folder), objects);
    assert_eq!(generation(&folder), undone);
}

#[test]
fn without_the_marker_no_commit_of_the_editor_stages_a_key() {
    let (_dir, folder, doc) = writer("editor-no-reindex-queue");
    let editor: &dyn Editor = &folder;
    assert_eq!(editor.reindex_queue().unwrap(), None);

    let draft = editor
        .update(
            doc,
            serial(&folder, doc),
            &[set("/title", Typed::Str("not queued".into()))],
        )
        .unwrap();
    assert_eq!(editor.dry_run(&draft, None).unwrap().reindex, None);
    editor.commit(&draft, "retitle the document").unwrap();
    let plan = editor
        .plan(&create_under(&folder, doc), None, NewOids::Allocate)
        .unwrap();
    assert_eq!(editor.dry_run_plan(&plan).unwrap().reindex, None);
    let created = editor.commit_plan(&plan, "create an item").unwrap();
    let preview = editor.undo_preview(created).unwrap();
    editor.undo(&preview, "take the item back").unwrap();

    assert!(queued(&folder).is_empty());
    // No commit wrote the namespace.
    assert_eq!(generation(&folder), Tid(0));
}

#[test]
fn a_commit_that_fails_stages_no_key() {
    let (_dir, folder, doc) = writer("editor-reindex-conflict");
    let editor: &dyn Editor = &folder;
    mark(&folder);
    let marked = generation(&folder);
    let read = serial(&folder, doc);
    let draft = editor
        .update(doc, read, &[set("/title", Typed::Str("mine".into()))])
        .unwrap();

    // Another writer changes the document after the pane read it.
    let theirs = editor
        .update(doc, read, &[set("/title", Typed::Str("theirs".into()))])
        .unwrap();
    let store = folder.store();
    let mut txn = store.tpc_begin(b"other", b"another edit", b"").unwrap();
    txn.store(doc, read, &theirs.record).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();

    let failed = editor.commit(&draft, "retitle");
    assert!(matches!(failed, Err(Error::Conflict { .. })), "{failed:?}");
    assert!(queued(&folder).is_empty());
    assert_eq!(generation(&folder), marked);
}

/// The keys of the reindex queue of the store of `folder`, without the
/// marker. Delete them, as the drain of the backend does.
fn drain(folder: &Folder) -> BTreeSet<Vec<u8>> {
    let store = folder.store();
    let pairs = store
        .kv_scan(Flavour::Durable, REINDEX_NAMESPACE, None, None, 1000)
        .unwrap();
    let mut txn = store.tpc_begin(b"System Processes", b"", b"").unwrap();
    let mut keys = BTreeSet::new();
    for (key, value) in pairs {
        if key == REINDEX_MARKER {
            continue;
        }
        assert_eq!(value.len(), 8, "{key:?} has the value {value:?}");
        txn.kv_delete(Flavour::Durable, REINDEX_NAMESPACE, &key)
            .unwrap();
        keys.insert(key);
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
    keys
}

/// The first key of each object of `oids`.
fn first(oids: &[Oid]) -> BTreeSet<Vec<u8>> {
    oids.iter().map(|oid| oid.0.to_be_bytes().into()).collect()
}

/// The two keys of the object `oid`: the oid, and the oid with `s`.
fn both(oid: Oid) -> BTreeSet<Vec<u8>> {
    let mut security = oid.0.to_be_bytes().to_vec();
    security.push(b's');
    BTreeSet::from([oid.0.to_be_bytes().into(), security])
}

/// The local roles of an object: one role of one user.
fn roles() -> Typed {
    let role = Typed::List(vec![Typed::Str("Reader".into())]);
    Typed::Dict(vec![(Typed::Str("reader".into()), role)])
}

/// Commit `edit` of the current record of `oid`, and return the tid.
fn edited(folder: &Folder, oid: Oid, edit: Edit) -> Tid {
    let editor: &dyn Editor = folder;
    let draft = editor.update(oid, serial(folder, oid), &[edit]).unwrap();
    editor.commit(&draft, "edit one value").unwrap()
}

/// Undo the transaction `tid`, and return the tid of the undo.
fn undone(folder: &Folder, tid: Tid) -> Tid {
    let editor: &dyn Editor = folder;
    let preview = editor.undo_preview(tid).unwrap();
    editor.undo(&preview, "put it back").unwrap()
}

/// Commit the plan of `operation`, and return the new object and the tid.
fn planned(folder: &Folder, operation: &Operation) -> (Oid, Tid) {
    let editor: &dyn Editor = folder;
    let plan = editor.plan(operation, None, NewOids::Allocate).unwrap();
    assert_eq!(plan.created.len(), 1);
    let tid = editor.commit_plan(&plan, "make an object").unwrap();
    (plan.created[0], tid)
}

/// A create of an item with local roles that the place `at` of `container`
/// links.
fn create_with_roles(folder: &Folder, container: Oid, at: &str) -> Operation {
    Operation::Create {
        class: "m.Item".into(),
        state: Typed::Dict(vec![
            (Typed::Str("title".into()), Typed::Str("item".into())),
            (Typed::Str("__ac_local_roles__".into()), roles()),
        ]),
        link: Some(Link {
            container,
            serial: serial(folder, container),
            place: Place::Attribute { at: at.into() },
        }),
    }
}

#[test]
fn an_edit_of_the_security_of_an_object_and_its_undo_stage_both_keys() {
    let (_dir, folder, doc) = writer("editor-reindex-security");
    mark(&folder);
    let block = "/__ac_local_roles_block__";
    let manager = Typed::Tuple(vec![Typed::Str("Manager".into())]);
    for (at, value) in [
        ("/__ac_local_roles__", roles()),
        (block, Typed::Bool(true)),
        ("/_View_Permission", manager),
    ] {
        let at = at.to_owned();
        let tid = edited(&folder, doc, Edit::Add { at, value });
        assert_eq!(generation(&folder), tid);
        assert_eq!(drain(&folder), both(doc));
        let tid = undone(&folder, tid);
        assert_eq!(generation(&folder), tid);
        assert_eq!(drain(&folder), both(doc));
    }

    // A change inside the local roles, then their removal.
    let at = "/__ac_local_roles__".to_owned();
    let value = roles();
    edited(&folder, doc, Edit::Add { at, value });
    drain(&folder);
    let role = Typed::Str("Editor".into());
    edited(&folder, doc, set("/__ac_local_roles__/reader/0", role));
    assert_eq!(drain(&folder), both(doc));
    let at = "/__ac_local_roles__".to_owned();
    edited(&folder, doc, Edit::Remove { at });
    assert_eq!(drain(&folder), both(doc));
}

#[test]
fn an_edit_of_the_title_and_its_undo_stage_no_security_key() {
    let (_dir, folder, doc) = writer("editor-reindex-title");
    mark(&folder);
    let at = "/__ac_local_roles__".to_owned();
    let value = roles();
    edited(&folder, doc, Edit::Add { at, value });
    drain(&folder);

    let tid = edited(&folder, doc, set("/title", Typed::Str("other".into())));
    assert_eq!(drain(&folder), first(&[doc]));
    undone(&folder, tid);
    assert_eq!(drain(&folder), first(&[doc]));
}

#[test]
fn a_later_edit_of_the_title_keeps_the_security_key() {
    let (_dir, folder, doc) = writer("editor-reindex-later");
    mark(&folder);
    let at = "/__ac_local_roles__".to_owned();
    let value = roles();
    edited(&folder, doc, Edit::Add { at, value });
    edited(&folder, doc, set("/title", Typed::Str("other".into())));
    assert_eq!(drain(&folder), both(doc));
}

#[test]
fn without_the_marker_an_edit_of_the_local_roles_stages_no_key() {
    let (_dir, folder, doc) = writer("editor-no-reindex-security");
    let at = "/__ac_local_roles__".to_owned();
    let value = roles();
    let tid = edited(&folder, doc, Edit::Add { at, value });
    undone(&folder, tid);
    assert!(queued(&folder).is_empty());
    assert_eq!(generation(&folder), Tid(0));
}

#[test]
fn a_create_and_a_copy_stage_no_security_key_for_the_new_object() {
    let (_dir, folder, doc) = writer("editor-reindex-create");
    mark(&folder);
    let create = create_with_roles(&folder, doc, "/note");
    let (item, _) = planned(&folder, &create);
    assert_eq!(drain(&folder), first(&[doc, item]));

    let copy = Operation::Copy {
        oid: item,
        serial: serial(&folder, item),
        to: Link {
            container: doc,
            serial: serial(&folder, doc),
            place: Place::Attribute { at: "/copy".into() },
        },
    };
    let (copy, copied) = planned(&folder, &copy);
    assert_eq!(drain(&folder), first(&[doc, copy]));
    // The undo deletes the copy.
    undone(&folder, copied);
    assert_eq!(drain(&folder), first(&[doc, copy]));
}

#[test]
fn an_edit_over_a_state_that_does_not_decode_stages_both_keys() {
    let (_dir, folder, doc) = writer("editor-reindex-unreadable");
    mark(&folder);
    let read = serial(&folder, doc);
    let record = folder.store().load_serial(doc, read).unwrap();
    let store = folder.store();
    let mut txn = store.tpc_begin(b"other", b"a bad record", b"").unwrap();
    txn.store(doc, read, b"\x80\x03cm\nC\n.\x80\x03}").unwrap();
    txn.vote().unwrap();
    let bad = txn.finish().unwrap();

    let draft = Draft {
        oid: doc,
        serial: bad,
        record,
        blob: None,
    };
    let editor: &dyn Editor = &folder;
    editor.commit(&draft, "put the record back").unwrap();
    assert_eq!(drain(&folder), both(doc));
}

#[test]
fn an_undo_that_merges_stages_the_security_key_of_what_it_puts_back() {
    let (_dir, folder, doc) = writer("editor-reindex-merge");
    // The merge policy lets tier 2 merge the items by attribute.
    let text = |text: &str| Typed::Str(text.into());
    let entry = Typed::Dict(vec![(text("tier2"), text("on"))]);
    let policy = Operation::Create {
        class: "zoe.policy.MergePolicy".into(),
        state: Typed::Dict(vec![
            (text("version"), Typed::Int("1".into())),
            (text("classes"), Typed::Dict(vec![(text("m.Item"), entry)])),
        ]),
        link: Some(Link {
            container: Oid(0),
            serial: serial(&folder, Oid(0)),
            place: Place::Attribute {
                at: "/data/zoe.merge_policy".into(),
            },
        }),
    };
    planned(&folder, &policy);
    let create = create_with_roles(&folder, doc, "/note");
    let (item, _) = planned(&folder, &create);
    mark(&folder);

    let role = set("/__ac_local_roles__/reader/0", text("Editor"));
    let shared = edited(&folder, item, role);
    let retitled = edited(&folder, item, set("/title", text("later")));
    drain(&folder);
    // The later title stays, and the undo puts the local roles back.
    let preview = (&folder as &dyn Editor).undo_preview(shared).unwrap();
    assert_eq!(preview.objects[0].kind, UndoKind::Merge);
    undone(&folder, shared);
    let state = folder.object(item).unwrap().state;
    assert_eq!(state["title"], "later");
    assert_eq!(state["__ac_local_roles__"]["reader"][0], "Reader");
    assert_eq!(drain(&folder), both(item));
    // The undo of the title merges too, and changes no local role.
    let preview = (&folder as &dyn Editor).undo_preview(retitled).unwrap();
    assert_eq!(preview.objects[0].kind, UndoKind::Merge);
    undone(&folder, retitled);
    assert_eq!(folder.object(item).unwrap().state["title"], "item");
    assert_eq!(drain(&folder), first(&[item]));
}
