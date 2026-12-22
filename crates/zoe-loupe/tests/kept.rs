//! Acceptance test of the kept revisions in Loupe (ADR 0069, section 6).
//!
//! A pack moves a marked revision into `pack_kept`. `history` gives it,
//! and `load_before` does not. So Loupe lists it in the history of its
//! object, and a view as of its tid reads it with `load_serial`: the view
//! shows the object as it was at that tid, and a diff against it works.
//! A view before the first revision of the object still has no record.
//! An object that has only kept revisions has no current record, and the
//! dry run of a revert that refers to it names it.

mod common;

use serde_json::json;
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{Editor, Error, Folder};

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
