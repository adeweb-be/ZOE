//! Acceptance test of the kept revisions in Loupe (ADR 0069, section 6).
//!
//! A pack moves a marked revision into `pack_kept`. `history` gives it,
//! and `load_before` does not. So Loupe lists it in the history of its
//! object, and a view as of its tid reads it with `load_serial`: the view
//! shows the object as it was at that tid, and a diff against it works.
//! A view before the first revision of the object still has no record.
//! An object that has only kept revisions has no current record: the dry
//! run of a revert that refers to it names it, and an update and a create
//! that refer to it are refused.

mod common;

use std::path::Path;

use serde_json::json;
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{Action, Edit, Editor, Error, Folder, Link, NewOids, Operation, Place, Typed};

use common::fresh_dir;

fn global(p: &mut Vec<u8>, module: &str, name: &str) {
    p.push(b'c');
    p.extend_from_slice(module.as_bytes());
    p.push(b'\n');
    p.extend_from_slice(name.as_bytes());
    p.push(b'\n');
}

fn text(p: &mut Vec<u8>, s: &str) {
    p.push(b'X');
    p.extend_from_slice(&(s.len() as u32).to_le_bytes());
    p.extend_from_slice(s.as_bytes());
}

/// Return a protocol-3 record of a mapping whose state holds `title` and a
/// reference to each oid of `refs`.
fn record(title: &str, refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03".to_vec();
    global(&mut p, "persistent.mapping", "PersistentMapping");
    p.extend_from_slice(b".\x80\x03}(");
    text(&mut p, "title");
    text(&mut p, title);
    for (i, oid) in refs.iter().enumerate() {
        text(&mut p, &format!("ref{i}"));
        p.extend_from_slice(b"C\x08");
        p.extend_from_slice(&oid.0.to_be_bytes());
        global(&mut p, "persistent.mapping", "PersistentMapping");
        p.extend_from_slice(b"\x86Q");
    }
    p.extend_from_slice(b"u.");
    p
}

/// Commit the records `writes`, with a keep of each revision of `keeps`.
fn commit(
    store: &Store,
    user: &str,
    writes: &[(Oid, Tid, Vec<u8>)],
    keeps: &[(Oid, Option<Tid>)],
) -> Tid {
    let mut txn = store
        .tpc_begin(user.as_bytes(), user.as_bytes(), b"")
        .unwrap();
    for (oid, serial, data) in writes {
        txn.store(*oid, *serial, data).unwrap();
    }
    for (oid, tid) in keeps {
        txn.keep(*oid, *tid, "versions/test").unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

#[test]
fn a_view_as_of_a_kept_revision_shows_it() {
    let dir = fresh_dir("kept");
    let a = Oid(1);
    let (t1, t2, t3) = {
        let store = Store::open(&dir).unwrap();
        let t1 = commit(
            &store,
            "one",
            &[
                (Oid(0), Tid::ZERO, record("root", &[a])),
                (a, Tid::ZERO, record("first", &[])),
            ],
            &[],
        );
        let t2 = commit(
            &store,
            "two",
            &[(a, t1, record("second", &[]))],
            &[(a, None)],
        );
        let t3 = commit(&store, "three", &[(a, t2, record("third", &[]))], &[]);
        store.pack(t3).unwrap();
        (t1, t2, t3)
    };
    let folder = Folder::open(&dir).unwrap();

    // The history lists the kept revision at 2. A pack removed the row of
    // its transaction, so its user and description are empty.
    let history: Vec<_> = folder
        .history(a)
        .unwrap()
        .into_iter()
        .map(|revision| (revision.tid, revision.user, revision.description))
        .collect();
    assert_eq!(
        history,
        [
            (t3, "three".to_owned(), "three".to_owned()),
            (t2, String::new(), String::new()),
        ]
    );

    // The view as of the kept revision shows it, with its tid as the
    // serial.
    let kept = folder.as_of(t2).object(a).unwrap();
    assert_eq!(kept.serial, t2);
    assert_eq!(kept.state["title"], json!("second"));
    let current = folder.as_of(t3).object(a).unwrap();
    assert_eq!(current.state["title"], json!("third"));

    // A diff against the kept revision works.
    let diff = folder.diff(a, t2, t3).unwrap();
    assert_eq!(diff.len(), 1, "{diff:?}");
    assert_eq!(diff[0].path, "/title");
    assert_eq!(diff[0].before, Some(json!("second")));
    assert_eq!(diff[0].after, Some(json!("third")));

    // The pack removed the revision at 1, which no mark kept: the view as
    // of 1 has no record of a.
    assert!(matches!(
        folder.as_of(t1).object(a),
        Err(Error::NoRecordAsOf { oid, tid }) if oid == a && tid == t1
    ));
}

#[test]
fn a_revert_names_an_object_that_has_only_a_kept_revision() {
    let dir = fresh_dir("kept-revert");
    let a = Oid(1);
    let (t1, t2) = {
        let store = Store::open(&dir).unwrap();
        // A mark on each of the two revisions.
        let t1 = commit(
            &store,
            "one",
            &[
                (Oid(0), Tid::ZERO, record("root", &[a])),
                (a, Tid::ZERO, record("first", &[])),
            ],
            &[(Oid(0), None), (a, None)],
        );
        let t2 = commit(&store, "two", &[(Oid(0), t1, record("root", &[]))], &[]);
        // Nothing refers to a: the pack removes it, and keeps its marked
        // revision.
        store.pack(t2).unwrap();
        (t1, t2)
    };
    let folder = Folder::open(&dir).unwrap().into_writer().unwrap();
    folder.set_expert(true).unwrap();
    assert_eq!(folder.history(a).unwrap().len(), 1);

    let editor: &dyn Editor = &folder;
    let draft = editor.revert(Oid(0), t2, t1).unwrap();
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(dry.dangling, [a]);
    assert_eq!(dry.dangling_error, None);
}

/// The object that only a kept revision holds.
const KEPT: Oid = Oid(1);
/// An object with a current record.
const LIVE: Oid = Oid(2);

/// Write a store into `dir` that a pack removed `KEPT` from, but for its
/// marked revision, and open it in expert mode. Return the folder, the
/// serial of that revision and the last tid.
fn packed(dir: &Path) -> (Folder, Tid, Tid) {
    let (t1, t2) = {
        let store = Store::open(dir).unwrap();
        let t1 = commit(
            &store,
            "one",
            &[
                (Oid(0), Tid::ZERO, record("root", &[LIVE, KEPT])),
                (KEPT, Tid::ZERO, record("kept", &[])),
                (LIVE, Tid::ZERO, record("live", &[])),
            ],
            &[(KEPT, None)],
        );
        let root = record("root", &[LIVE]);
        let t2 = commit(&store, "two", &[(Oid(0), t1, root)], &[]);
        store.pack(t2).unwrap();
        (t1, t2)
    };
    let folder = Folder::open(dir).unwrap().into_writer().unwrap();
    folder.set_expert(true).unwrap();
    // The view gives the kept revision, and the store gives no record.
    assert_eq!(folder.object(KEPT).unwrap().serial, t1);
    assert!(folder.store().load_before(KEPT, Tid::MAX).is_err());
    (folder, t1, t2)
}

/// Check that `result` is the refusal of a reference to `KEPT`.
fn assert_no_record<T: std::fmt::Debug>(result: Result<T, Error>) {
    match result {
        Err(Error::Edit { reason, .. }) => {
            assert!(reason.contains("oid 0x01: no current record"), "{reason}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_update_refuses_a_reference_to_an_object_that_has_only_a_kept_revision() {
    let dir = fresh_dir("kept-update");
    let (folder, _, last) = packed(&dir);
    let editor: &dyn Editor = &folder;
    let edit = |target: Oid| Edit::Add {
        at: "/note".into(),
        value: Typed::Reference(target.repr()),
    };

    assert_no_record(editor.update(Oid(0), last, &[edit(KEPT)]));
    assert_eq!(folder.last_tid(), last);

    // The same edit passes with an object that has a current record.
    let draft = editor.update(Oid(0), last, &[edit(LIVE)]).unwrap();
    let tid = editor.commit(&draft, "add a reference").unwrap();
    let root = folder.object(Oid(0)).unwrap();
    assert_eq!(root.serial, tid);
    assert_eq!(root.state["note"]["$ref"], json!("0x02"));
}

#[test]
fn a_create_refuses_a_reference_to_an_object_that_has_only_a_kept_revision() {
    let dir = fresh_dir("kept-create");
    let (folder, _, last) = packed(&dir);
    let editor: &dyn Editor = &folder;
    let create = |target: Oid| Operation::Create {
        class: "m.Item".into(),
        state: Typed::Dict(vec![(
            Typed::Str("target".into()),
            Typed::Reference(target.repr()),
        )]),
        link: None,
    };

    for oids in [NewOids::Provisional, NewOids::Allocate] {
        assert_no_record(editor.plan(&create(KEPT), None, oids));
    }
    assert_eq!(folder.last_tid(), last);

    // The same create passes with an object that has a current record.
    let plan = editor.plan(&create(LIVE), None, NewOids::Allocate).unwrap();
    let tid = editor.commit_plan(&plan, "create an item").unwrap();
    let created = folder.object(plan.created[0]).unwrap();
    assert_eq!(created.serial, tid);
    assert_eq!(created.state["target"]["$ref"], json!("0x02"));
}

#[test]
fn a_dry_run_gives_no_current_serial_for_an_object_that_has_only_a_kept_revision() {
    let dir = fresh_dir("kept-dry-run");
    let (folder, kept, last) = packed(&dir);
    let editor: &dyn Editor = &folder;

    let edit = Edit::Add {
        at: "/note".into(),
        value: Typed::Bool(true),
    };
    let draft = editor.update(KEPT, kept, &[edit]).unwrap();
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(dry.current, None);
    assert!(dry.changed);

    // A copy marks its original read-current.
    let copy = Operation::Copy {
        oid: KEPT,
        serial: kept,
        to: Link {
            container: Oid(0),
            serial: last,
            place: Place::Attribute { at: "/copy".into() },
        },
    };
    let plan = editor.plan(&copy, None, NewOids::Provisional).unwrap();
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert!(dry.changed);
    let original = dry
        .objects
        .iter()
        .find(|object| object.action == Action::Read)
        .unwrap();
    assert_eq!((original.oid, original.current), (KEPT, None));
}
