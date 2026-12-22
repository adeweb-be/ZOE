//! Acceptance test of the create, the delete, the move and the copy of the
//! editor of Loupe ("Full CRUD, and what each operation really does": the
//! rows Create, Delete, Move and copy; F16).
//!
//! In expert mode, the operator creates an object of a class and links it
//! from a container, deletes an object that nothing refers to (or unlinks
//! it, or deletes it with the objects that the delete leaves unreferenced),
//! and moves or copies an object between two containers. Each operation is
//! a plan of records, with a dry run, and one transaction of Loupe. A
//! delete reads the reverse-reference index, which must be at the last tid
//! of the store: it never leaves a reference that the index knew without
//! its object.
//!
//! A revert of the container after a delete gives such a reference back.
//! Its dry run names the objects without a current record, and the revert
//! stays possible.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::path::Path;

use zoe_core::{Oid, Store, Tid, ZoeError};
use zoe_loupe::{
    Edit, Editor, Error, Folder, INDEX_DIR, Link, NewOids, Operation, Place, Progress, Removal,
    ReverseIndex, Source, Typed, commit_user,
};
use zoe_pickle::testing::{record, reference, text};

/// A strong reference to `oid`.
fn strong(oid: u64) -> Vec<u8> {
    reference(oid, "m", "Item")
}

/// The pickle of a dict with str keys: EMPTY_DICT, then MARK, each key
/// and its value, and SETITEMS.
fn dict(entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
    if entries.is_empty() {
        return b"}".to_vec();
    }
    let mut pickle = b"}(".to_vec();
    for (key, value) in entries {
        pickle.extend(text(key));
        pickle.extend(value);
    }
    pickle.push(b'u');
    pickle
}

/// The pickle of a list of strong references.
fn list(oids: &[u64]) -> Vec<u8> {
    let mut pickle = b"](".to_vec();
    for oid in oids {
        pickle.extend(strong(*oid));
    }
    pickle.push(b'e');
    pickle
}

/// The pickle of a small int: BININT1.
fn small(n: u8) -> Vec<u8> {
    vec![b'K', n]
}

/// A record of the class `m.<class>` whose state is a dict of `entries`.
fn object(class: &str, entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
    record("m", class, &dict(entries))
}

/// The records of the test store.
///
/// The root is a `PersistentMapping` that holds `a`, `b`, `c`, `d` and
/// `box`. The object 1 has two sources: the root and the object 5. The
/// object 2 owns a graph for the cascade: 6, 7, 8 and 12 have no other
/// source, 9 also has the source 5, 10 and 11 refer to each other, and 99
/// has no record. The object 13 has no source. The object 14 has one
/// source, the root.
fn records() -> Vec<(u64, Vec<u8>)> {
    let root = record(
        "persistent.mapping",
        "PersistentMapping",
        &dict(&[(
            "data",
            dict(&[
                ("a", strong(1)),
                ("b", strong(2)),
                ("c", strong(5)),
                ("d", strong(14)),
                ("box", strong(3)),
            ]),
        )]),
    );
    vec![
        (0, root),
        (
            1,
            object("Item", &[("title", text("one")), ("child", strong(4))]),
        ),
        (
            2,
            object("Item", &[("title", text("two")), ("child", strong(6))]),
        ),
        (3, object("Box", &[("title", text("box"))])),
        (4, object("Leaf", &[("n", small(4))])),
        (
            5,
            object(
                "Item",
                &[
                    ("title", text("five")),
                    ("link", strong(1)),
                    ("also", strong(9)),
                ],
            ),
        ),
        (6, object("Leaf", &[("kids", list(&[7, 8, 9, 10, 99]))])),
        (
            7,
            object("Leaf", &[("next", strong(8)), ("more", strong(12))]),
        ),
        (8, object("Leaf", &[("n", small(8))])),
        (9, object("Leaf", &[("n", small(9))])),
        (10, object("Leaf", &[("next", strong(11))])),
        (11, object("Leaf", &[("next", strong(10))])),
        (12, object("Leaf", &[("n", small(12))])),
        (13, object("Leaf", &[("n", small(13))])),
        (
            14,
            object("Item", &[("title", text("fourteen")), ("n", small(14))]),
        ),
    ]
}

/// Write the records of [`records`] in one transaction to a new store in
/// `dir`, and return the folder that writes, with expert mode on.
fn prepare(dir: &Path) -> Folder {
    {
        let store = Store::open(dir).unwrap();
        let mut txn = store.tpc_begin(b"someone", b"the store", b"").unwrap();
        for (oid, data) in records() {
            txn.store(Oid(oid), Tid(0), &data).unwrap();
        }
        // The store gives new oids after its highest oid, also after a
        // reopen. A record at the oid 120, which nothing refers to, puts
        // the next oids after the records.
        txn.store(Oid(120), Tid(0), &object("Leaf", &[])).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
    }
    let folder = Folder::open(dir).unwrap().into_writer().unwrap();
    folder.set_expert(true).unwrap();
    folder
}

fn go_on(_: Progress) -> ControlFlow<()> {
    ControlFlow::Continue(())
}

/// Open the reverse-reference index of `folder` at its last tid.
fn index(folder: &Folder, dir: &Path) -> ReverseIndex {
    ReverseIndex::open(folder, &dir.join(INDEX_DIR), go_on)
        .unwrap()
        .0
}

/// The serial of the current record of `oid`.
fn serial(folder: &Folder, oid: u64) -> Tid {
    folder.object(Oid(oid)).unwrap().serial
}

/// A link of the root at the key `key` of its mapping, at the serial that
/// the pane read.
fn root_key(folder: &Folder, key: &str) -> Link {
    Link {
        container: Oid(0),
        serial: serial(folder, 0),
        place: Place::Attribute {
            at: format!("/data/{key}"),
        },
    }
}

/// A link of the box, the object 3, at its attribute `name`.
fn box_attribute(folder: &Folder, name: &str) -> Link {
    Link {
        container: Oid(3),
        serial: serial(folder, 3),
        place: Place::Attribute {
            at: format!("/{name}"),
        },
    }
}

/// The strong references of every current record, by source, from a
/// brute-force scan of the store.
fn scan(folder: &Folder) -> BTreeMap<Oid, BTreeSet<Oid>> {
    let source: &dyn Source = folder;
    let mut sources = BTreeMap::new();
    let mut next = None;
    while let Some(current) = source.record_iternext(next).unwrap() {
        let targets = zoe_pickle::persistent_ids(&current.data)
            .unwrap()
            .iter()
            .filter_map(|id| id.oid_u64().map(|oid| Oid(oid.unwrap())))
            .collect();
        sources.insert(current.oid, targets);
        match current.next {
            Some(oid) => next = Some(oid),
            None => break,
        }
    }
    sources
}

/// The sources of `target` in a scan.
fn sources_of(scan: &BTreeMap<Oid, BTreeSet<Oid>>, target: Oid) -> BTreeSet<Oid> {
    scan.iter()
        .filter(|(_, targets)| targets.contains(&target))
        .map(|(source, _)| *source)
        .collect()
}

/// The objects of a scan with a current record and no source, the root
/// left out.
fn unreferenced(scan: &BTreeMap<Oid, BTreeSet<Oid>>) -> BTreeSet<Oid> {
    let referenced: BTreeSet<Oid> = scan.values().flatten().copied().collect();
    scan.keys()
        .filter(|oid| **oid != Oid(0) && !referenced.contains(oid))
        .copied()
        .collect()
}

/// Check that the transactions after `before` are exactly one transaction
/// of Loupe with the tid `tid` and the description `description`.
fn one_transaction(folder: &Folder, before: Tid, tid: Tid, description: &str) {
    let source: &dyn Source = folder;
    let commits: Vec<_> = source
        .commits(Some(Tid(before.0 + 1)), None)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].tid, tid);
    assert_eq!(commits[0].user, commit_user().into_bytes());
    assert_eq!(commits[0].description, description.as_bytes());
    assert_eq!(source.last_transaction().unwrap(), tid);
}

/// A typed str.
fn str(value: &str) -> Typed {
    Typed::Str(value.to_owned())
}

#[test]
fn a_created_object_loads_with_its_class_and_state_and_is_linked_where_the_operator_said() {
    let dir = common::fresh_dir("crud-create");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();

    let operation = Operation::Create {
        class: "m.Item".into(),
        state: Typed::Dict(vec![
            (str("title"), str("new")),
            (str("count"), Typed::Int("3".into())),
            (str("target"), Typed::Reference("0x04".into())),
        ]),
        link: Some(root_key(&folder, "new")),
    };
    let plan = editor.plan(&operation, None, NewOids::Allocate).unwrap();
    assert_eq!(plan.created.len(), 1);
    let new = plan.created[0];
    assert!(new >= Oid(100), "{new:?}");
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert!(!dry.changed);
    // The root links the object, so it is not garbage.
    assert_eq!(dry.garbage, Some(Vec::new()));

    let tid = editor.commit_plan(&plan, "create an item").unwrap();
    one_transaction(&folder, before, tid, "create an item");

    let created = folder.object(new).unwrap();
    assert_eq!(created.serial, tid);
    assert_eq!(created.class.as_deref(), Some("m.Item"));
    assert_eq!(created.state["title"], "new");
    assert_eq!(created.state["count"], 3);
    assert_eq!(created.state["target"]["$ref"], "0x04");
    assert_eq!(created.state["target"]["class"], "m.Leaf");

    // The root links it under the key that the operator gave, and nothing
    // else refers to it.
    let root = folder.object(Oid(0)).unwrap();
    assert_eq!(root.state["data"]["new"]["$ref"], new.repr());
    assert_eq!(root.state["data"]["new"]["class"], "m.Item");
    assert_eq!(root.state["data"]["a"]["$ref"], "0x01");
    let scan = scan(&folder);
    assert_eq!(sources_of(&scan, new), BTreeSet::from([Oid(0)]));
}

#[test]
fn a_created_object_that_no_container_links_is_garbage_to_be() {
    let dir = common::fresh_dir("crud-create-garbage");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();

    let operation = Operation::Create {
        class: "m.Leaf".into(),
        state: Typed::Dict(vec![(str("n"), Typed::Int("1".into()))]),
        link: None,
    };
    let plan = editor.plan(&operation, None, NewOids::Allocate).unwrap();
    let new = plan.created[0];
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert_eq!(dry.garbage, Some(vec![new]));
    let tid = editor.commit_plan(&plan, "a loose leaf").unwrap();
    one_transaction(&folder, before, tid, "a loose leaf");
    assert_eq!(folder.object(new).unwrap().state["n"], 1);
    assert!(sources_of(&scan(&folder), new).is_empty());
}

#[test]
fn a_delete_with_an_inbound_reference_is_refused_and_one_without_removes_the_object() {
    let dir = common::fresh_dir("crud-delete");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let index = index(&folder, &dir);

    // The object 1 has a source other than the root: the object 5.
    let before = folder.last_tid();
    let operation = Operation::Delete {
        oid: Oid(1),
        serial: serial(&folder, 1),
        link: Some(root_key(&folder, "a")),
        removal: Removal::Delete,
    };
    let refused = editor.plan(&operation, Some(&index), NewOids::Allocate);
    assert!(
        matches!(&refused, Err(Error::Referenced { oid, sources }) if *oid == Oid(1) && sources == &[Oid(5)]),
        "{refused:?}"
    );
    assert_eq!(folder.last_tid(), before);

    // The object 14 has one source, the root, and the delete unlinks it
    // there.
    let operation = Operation::Delete {
        oid: Oid(14),
        serial: serial(&folder, 14),
        link: Some(root_key(&folder, "d")),
        removal: Removal::Delete,
    };
    let plan = editor
        .plan(&operation, Some(&index), NewOids::Allocate)
        .unwrap();
    assert_eq!(plan.deletes, [(Oid(14), serial(&folder, 14))]);
    let tid = editor.commit_plan(&plan, "delete fourteen").unwrap();
    one_transaction(&folder, before, tid, "delete fourteen");
    assert!(matches!(
        folder.object(Oid(14)),
        Err(Error::Store(ZoeError::NotFound { .. }))
    ));
    let root = folder.object(Oid(0)).unwrap();
    assert!(root.state["data"].get("d").is_none());
    assert_eq!(root.state["data"]["a"]["$ref"], "0x01");
    // The object 1 is still there, with its sources.
    let scan = scan(&folder);
    assert_eq!(sources_of(&scan, Oid(1)), BTreeSet::from([Oid(0), Oid(5)]));
}

/// Delete the object 14 together with its link in the root, in one
/// transaction, and return its tid.
fn delete_fourteen(folder: &Folder, dir: &Path) -> Tid {
    let editor: &dyn Editor = folder;
    let index = index(folder, dir);
    let operation = Operation::Delete {
        oid: Oid(14),
        serial: serial(folder, 14),
        link: Some(root_key(folder, "d")),
        removal: Removal::Delete,
    };
    let plan = editor
        .plan(&operation, Some(&index), NewOids::Allocate)
        .unwrap();
    editor.commit_plan(&plan, "delete fourteen").unwrap()
}

#[test]
fn the_dry_run_of_a_revert_names_the_references_to_objects_without_a_current_record() {
    let dir = common::fresh_dir("crud-revert-dangling");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();
    let deleted = delete_fourteen(&folder, &dir);

    // The record of the root before the delete refers to the object 14.
    // Its other references are in the current record too.
    let link = editor.revert(Oid(0), deleted, before).unwrap();
    let dry = editor.dry_run(&link, None).unwrap();
    assert_eq!(dry.dangling, [Oid(14)]);
    assert_eq!(dry.dangling_error, None);
    let json = serde_json::to_value(&dry).unwrap();
    assert_eq!(json["dangling"], serde_json::json!(["0x0e"]));

    // After a revert of the object 14, the same dry run names nothing.
    let object = editor.revert(Oid(14), deleted, before).unwrap();
    editor.commit(&object, "put fourteen back").unwrap();
    let dry = editor.dry_run(&link, None).unwrap();
    assert!(dry.dangling.is_empty());
    assert_eq!(dry.dangling_error, None);
}

#[test]
fn a_revert_that_gives_a_reference_to_a_deleted_object_back_commits() {
    let dir = common::fresh_dir("crud-revert-commits");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();
    let deleted = delete_fourteen(&folder, &dir);

    let link = editor.revert(Oid(0), deleted, before).unwrap();
    assert_eq!(editor.dry_run(&link, None).unwrap().dangling, [Oid(14)]);
    let tid = editor.commit(&link, "put the link back").unwrap();
    one_transaction(&folder, deleted, tid, "put the link back");
    let root = folder.object(Oid(0)).unwrap();
    assert_eq!(root.state["data"]["d"]["$ref"], "0x0e");
}

#[test]
fn the_dry_run_of_an_update_of_a_value_that_is_not_a_reference_names_no_object() {
    let dir = common::fresh_dir("crud-update-dangling");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    // The object 6 refers to the object 99, which has no record. The
    // current record holds that reference already.
    let title = Edit::Add {
        at: "/title".into(),
        value: str("six"),
    };
    let draft = editor.update(Oid(6), serial(&folder, 6), &[title]);
    let dry = editor.dry_run(&draft.unwrap(), None).unwrap();
    assert_eq!(dry.changes.len(), 1);
    assert!(dry.dangling.is_empty());
    assert_eq!(dry.dangling_error, None);
}

#[test]
fn a_record_whose_references_do_not_read_gives_the_error_and_no_object() {
    let dir = common::fresh_dir("crud-revert-unreadable");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    // The persistent id of the first record is an int, which zoe-pickle
    // decodes and which is no reference. The second record has none.
    let write = |serial, record: &[u8]| {
        let store = folder.store();
        let mut txn = store.tpc_begin(b"someone", b"a write", b"").unwrap();
        txn.store(Oid(13), serial, record).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap()
    };
    let odd = object("Leaf", &[("odd", [&small(5)[..], b"Q"].concat())]);
    let first = write(serial(&folder, 13), &odd);
    let second = write(first, &object("Leaf", &[]));

    let draft = editor.revert(Oid(13), second, first).unwrap();
    let dry = editor.dry_run(&draft, None).unwrap();
    assert!(dry.dangling.is_empty());
    let error = dry.dangling_error.unwrap();
    assert!(error.contains("references"), "{error}");
    // The revert stays possible.
    let tid = editor.commit(&draft, "put the odd leaf back").unwrap();
    assert_eq!(folder.store().load_serial(Oid(13), tid).unwrap(), odd);
}

#[test]
fn an_index_that_is_not_current_refuses_the_delete() {
    let dir = common::fresh_dir("crud-index");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let index = index(&folder, &dir);

    // The object 13 has no source: a delete without a link removes it.
    let before = folder.last_tid();
    let operation = Operation::Delete {
        oid: Oid(13),
        serial: serial(&folder, 13),
        link: None,
        removal: Removal::Delete,
    };
    let plan = editor
        .plan(&operation, Some(&index), NewOids::Allocate)
        .unwrap();
    let tid = editor.commit_plan(&plan, "delete thirteen").unwrap();
    one_transaction(&folder, before, tid, "delete thirteen");
    assert!(matches!(
        folder.object(Oid(13)),
        Err(Error::Store(ZoeError::NotFound { .. }))
    ));

    // The index is of the tid before that commit now.
    let operation = Operation::Delete {
        oid: Oid(3),
        serial: serial(&folder, 3),
        link: Some(root_key(&folder, "box")),
        removal: Removal::Delete,
    };
    let refused = editor.plan(&operation, Some(&index), NewOids::Allocate);
    assert!(
        matches!(&refused, Err(Error::IndexNotCurrent { index: Some(at), last }) if *at == before && *last == tid),
        "{refused:?}"
    );
    // Without an index, a delete is refused too, and an unlink is not.
    let refused = editor.plan(&operation, None, NewOids::Allocate);
    assert!(
        matches!(&refused, Err(Error::IndexNotCurrent { index: None, .. })),
        "{refused:?}"
    );
    let unlink = Operation::Delete {
        oid: Oid(3),
        serial: serial(&folder, 3),
        link: Some(root_key(&folder, "box")),
        removal: Removal::Unlink,
    };
    assert!(editor.plan(&unlink, None, NewOids::Allocate).is_ok());
    assert_eq!(folder.last_tid(), tid);

    // A current index lets the delete through.
    let index = self::index(&folder, &dir);
    let plan = editor
        .plan(&operation, Some(&index), NewOids::Allocate)
        .unwrap();
    let deleted = editor.commit_plan(&plan, "delete the box").unwrap();
    one_transaction(&folder, tid, deleted, "delete the box");
    assert!(matches!(
        folder.object(Oid(3)),
        Err(Error::Store(ZoeError::NotFound { .. }))
    ));
    assert!(sources_of(&scan(&folder), Oid(3)).is_empty());
}

#[test]
fn an_unlink_leaves_the_object_as_garbage_to_be() {
    let dir = common::fresh_dir("crud-unlink");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let index = index(&folder, &dir);
    let before = folder.last_tid();

    let operation = Operation::Delete {
        oid: Oid(14),
        serial: serial(&folder, 14),
        link: Some(root_key(&folder, "d")),
        removal: Removal::Unlink,
    };
    let plan = editor
        .plan(&operation, Some(&index), NewOids::Allocate)
        .unwrap();
    assert!(plan.deletes.is_empty());
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert_eq!(dry.garbage, Some(vec![Oid(14)]));
    let tid = editor.commit_plan(&plan, "unlink fourteen").unwrap();
    one_transaction(&folder, before, tid, "unlink fourteen");
    // The object stays, and nothing refers to it.
    assert_eq!(folder.object(Oid(14)).unwrap().state["title"], "fourteen");
    assert!(sources_of(&scan(&folder), Oid(14)).is_empty());
}

#[test]
fn the_cascade_deletes_exactly_the_objects_that_a_brute_force_scan_finds_unreferenced() {
    let dir = common::fresh_dir("crud-cascade");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let index = index(&folder, &dir);
    let before = folder.last_tid();
    let scan_before = scan(&folder);

    let operation = Operation::Delete {
        oid: Oid(2),
        serial: serial(&folder, 2),
        link: Some(root_key(&folder, "b")),
        removal: Removal::Cascade,
    };
    let plan = editor
        .plan(&operation, Some(&index), NewOids::Allocate)
        .unwrap();
    let deleted: BTreeSet<Oid> = plan.deletes.iter().map(|(oid, _)| *oid).collect();
    for (oid, read) in &plan.deletes {
        assert_eq!(*read, serial(&folder, oid.0));
    }
    let tid = editor.commit_plan(&plan, "delete two and below").unwrap();
    one_transaction(&folder, before, tid, "delete two and below");

    // The brute-force answer: from the store before the delete, without
    // the link of the root and without the object 2, take away each object
    // whose sources are all taken away, until none is left.
    let mut gone = BTreeSet::from([Oid(2)]);
    loop {
        let more: Vec<Oid> = scan_before
            .keys()
            .filter(|oid| **oid != Oid(0) && !gone.contains(oid))
            .filter(|oid| {
                let sources = sources_of(&scan_before, **oid);
                !sources.is_empty() && sources.iter().all(|source| gone.contains(source))
            })
            .copied()
            .collect();
        if more.is_empty() {
            break;
        }
        gone.extend(more);
    }
    assert_eq!(deleted, gone);
    assert_eq!(
        deleted,
        BTreeSet::from([Oid(2), Oid(6), Oid(7), Oid(8), Oid(12)])
    );

    // Each deleted object is a deletion, and the store after the delete
    // has no unreferenced object that it did not have before.
    for oid in &deleted {
        assert!(
            matches!(
                folder.object(*oid),
                Err(Error::Store(ZoeError::NotFound { .. }))
            ),
            "{oid:?}"
        );
    }
    let scan_after = scan(&folder);
    assert_eq!(unreferenced(&scan_after), unreferenced(&scan_before));
    for kept in [9, 10, 11] {
        assert!(scan_after.contains_key(&Oid(kept)), "{kept}");
    }
    let root = folder.object(Oid(0)).unwrap();
    assert!(root.state["data"].get("b").is_none());
}

#[test]
fn a_move_leaves_one_reference_to_the_object_in_the_target() {
    let dir = common::fresh_dir("crud-move");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();

    let operation = Operation::Move {
        oid: Oid(14),
        serial: serial(&folder, 14),
        from: root_key(&folder, "d"),
        to: box_attribute(&folder, "first"),
    };
    let plan = editor.plan(&operation, None, NewOids::Allocate).unwrap();
    assert!(plan.created.is_empty());
    assert!(plan.deletes.is_empty());
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert!(!dry.changed);
    assert_eq!(dry.garbage, Some(Vec::new()));
    let tid = editor.commit_plan(&plan, "move fourteen").unwrap();
    one_transaction(&folder, before, tid, "move fourteen");

    let scan = scan(&folder);
    assert_eq!(sources_of(&scan, Oid(14)), BTreeSet::from([Oid(3)]));
    let boxed = folder.object(Oid(3)).unwrap();
    assert_eq!(boxed.state["first"]["$ref"], "0x0e");
    assert_eq!(boxed.state["title"], "box");
    let root = folder.object(Oid(0)).unwrap();
    assert!(root.state["data"].get("d").is_none());
    // The object itself did not change.
    assert_eq!(folder.object(Oid(14)).unwrap().serial, before);
}

#[test]
fn a_copy_has_a_new_oid_and_an_equal_state() {
    let dir = common::fresh_dir("crud-copy");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();

    let operation = Operation::Copy {
        oid: Oid(1),
        serial: serial(&folder, 1),
        to: box_attribute(&folder, "copy"),
    };
    let plan = editor.plan(&operation, None, NewOids::Allocate).unwrap();
    assert_eq!(plan.created.len(), 1);
    let copy = plan.created[0];
    assert_ne!(copy, Oid(1));
    let tid = editor.commit_plan(&plan, "copy one").unwrap();
    one_transaction(&folder, before, tid, "copy one");

    let original = folder.object(Oid(1)).unwrap();
    let copied = folder.object(copy).unwrap();
    assert_eq!(copied.class, original.class);
    assert_eq!(copied.state, original.state);
    assert_eq!(original.serial, before);
    let scan = scan(&folder);
    assert_eq!(sources_of(&scan, copy), BTreeSet::from([Oid(3)]));
    // The original keeps its sources. The copy refers to the child of the
    // original: the copy of a record shares the objects below it.
    assert_eq!(sources_of(&scan, Oid(1)), BTreeSet::from([Oid(0), Oid(5)]));
    assert_eq!(sources_of(&scan, Oid(4)), BTreeSet::from([Oid(1), copy]));
}

#[test]
fn an_operation_without_expert_mode_or_over_a_changed_container_writes_nothing() {
    let dir = common::fresh_dir("crud-guards");
    let folder = prepare(&dir);
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();
    let link = root_key(&folder, "new");
    let operation = Operation::Create {
        class: "m.Leaf".into(),
        state: Typed::Dict(Vec::new()),
        link: Some(link.clone()),
    };

    editor.set_expert(false).unwrap();
    assert!(matches!(
        editor.plan(&operation, None, NewOids::Allocate),
        Err(Error::NotExpert)
    ));
    editor.set_expert(true).unwrap();
    let plan = editor.plan(&operation, None, NewOids::Allocate).unwrap();
    assert!(matches!(
        editor.commit_plan(&plan, "  "),
        Err(Error::EmptyDescription)
    ));

    // Another transaction changes the root after the pane read it: the
    // dry run says so, and the commit is a conflict.
    let moved = Operation::Move {
        oid: Oid(14),
        serial: serial(&folder, 14),
        from: root_key(&folder, "d"),
        to: box_attribute(&folder, "first"),
    };
    let moved = editor.plan(&moved, None, NewOids::Allocate).unwrap();
    let changed = editor.commit_plan(&moved, "move fourteen").unwrap();
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert!(dry.changed);
    let conflict = editor.commit_plan(&plan, "create a leaf");
    assert!(
        matches!(&conflict, Err(Error::Conflict { oid, .. }) if *oid == Oid(0)),
        "{conflict:?}"
    );
    assert_eq!(folder.last_tid(), changed);
    one_transaction(&folder, before, changed, "move fourteen");

    // A plan with provisional oids is for a dry run only.
    let provisional = editor
        .plan(
            &Operation::Create {
                class: "m.Leaf".into(),
                state: Typed::Dict(Vec::new()),
                link: Some(root_key(&folder, "new")),
            },
            None,
            NewOids::Provisional,
        )
        .unwrap();
    assert!(provisional.provisional);
    assert!(editor.dry_run_plan(&provisional).is_ok());
    assert!(matches!(
        editor.commit_plan(&provisional, "create a leaf"),
        Err(Error::Edit { .. })
    ));
    assert_eq!(folder.last_tid(), changed);
}
