//! Guards of the plans of the editor of Loupe, on a folder: the root is
//! never deleted, a delete refuses an index that holds records whose
//! references zoe-pickle refuses, a move into the object itself or below
//! it is refused, also when another object refers to the target, the
//! garbage counts only the references that a path from the root reaches,
//! a plan that deletes the root writes nothing, and new oids need expert
//! mode.

mod common;

use std::ops::ControlFlow;
use std::path::Path;

use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{
    Editor, Error, Folder, INDEX_DIR, Link, NewOids, Operation, Place, Plan, Removal, ReverseIndex,
};
use zoe_pickle::testing::{record, reference, text};

/// A strong reference to `oid`.
fn strong(oid: u64) -> Vec<u8> {
    reference(oid, "m", "Item")
}

/// The pickle of a dict with str keys.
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

/// A record of the class `m.Item` whose state is a dict of `entries`.
fn item(entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
    record("m", "Item", &dict(entries))
}

/// The record of a root `PersistentMapping` that holds `entries`.
fn root(entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
    record(
        "persistent.mapping",
        "PersistentMapping",
        &dict(&[("data", dict(entries))]),
    )
}

/// Write `records` in one transaction to a new store in `dir`, and return
/// the folder that writes, with expert mode on.
fn prepare(dir: &Path, records: &[(u64, Vec<u8>)]) -> Folder {
    {
        let store = Store::open(dir).unwrap();
        let mut txn = store.tpc_begin_restore(Tid(0x10), b"", b"", b"").unwrap();
        for (oid, data) in records {
            txn.restore(Oid(*oid), Some(data)).unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
    }
    let folder = Folder::open(dir).unwrap().into_writer().unwrap();
    folder.set_expert(true).unwrap();
    folder
}

/// Open the reverse-reference index of `folder` at its last tid.
fn index(folder: &Folder, dir: &Path) -> ReverseIndex {
    ReverseIndex::open(folder, &dir.join(INDEX_DIR), |_| ControlFlow::Continue(()))
        .unwrap()
        .0
}

/// The serial of the current record of `oid`.
fn serial(folder: &Folder, oid: u64) -> Tid {
    folder.object(Oid(oid)).unwrap().serial
}

/// A link of the root at the key `key` of its mapping.
fn root_key(folder: &Folder, key: &str) -> Link {
    Link {
        container: Oid(0),
        serial: serial(folder, 0),
        place: Place::Attribute {
            at: format!("/data/{key}"),
        },
    }
}

/// A link of the object `container` at its attribute `name`.
fn attribute(folder: &Folder, container: u64, name: &str) -> Link {
    Link {
        container: Oid(container),
        serial: serial(folder, container),
        place: Place::Attribute {
            at: format!("/{name}"),
        },
    }
}

/// Tell if `result` is a refusal of the editor whose reason holds `text`.
fn refused_with<T: std::fmt::Debug>(result: &zoe_loupe::Result<T>, text: &str) -> bool {
    matches!(result, Err(Error::Edit { reason, .. }) if reason.contains(text))
}

#[test]
fn the_root_is_never_deleted() {
    let dir = common::fresh_dir("crud-guard-root");
    let folder = prepare(&dir, &[(0, root(&[("a", strong(1))])), (1, item(&[]))]);
    let editor: &dyn Editor = &folder;
    let index = index(&folder, &dir);
    for removal in [Removal::Delete, Removal::Cascade] {
        let operation = Operation::Delete {
            oid: Oid(0),
            serial: serial(&folder, 0),
            link: None,
            removal,
        };
        for oids in [NewOids::Provisional, NewOids::Allocate] {
            let refused = editor.plan(&operation, Some(&index), oids);
            assert!(refused_with(&refused, "root"), "{refused:?}");
        }
    }
}

#[test]
fn a_delete_refuses_an_index_with_records_whose_references_zoe_pickle_refuses() {
    let dir = common::fresh_dir("crud-guard-unreadable");
    // A state of more nodes than the node budget, which refers to 3: a
    // list of 2^20 ints and the reference.
    let mut big = b"](".to_vec();
    big.extend(b"K\x01".repeat(zoe_pickle::NODE_BUDGET));
    big.extend(b"e");
    big.extend(strong(3));
    big.extend(b"\x86");
    let folder = prepare(
        &dir,
        &[
            (0, root(&[("a", strong(1)), ("b", strong(2))])),
            (1, item(&[])),
            (2, record("m", "Big", &big)),
            (3, item(&[])),
            (4, b"not a pickle".to_vec()),
        ],
    );
    let editor: &dyn Editor = &folder;
    let index = index(&folder, &dir);
    assert_eq!(index.unreadable_sources(), [Oid(2), Oid(4)]);
    // The index lists no source of 3, but the record 2 refers to it.
    assert!(index.inbound(Oid(3)).is_empty());
    for removal in [Removal::Delete, Removal::Cascade] {
        for oid in [1, 3] {
            let operation = Operation::Delete {
                oid: Oid(oid),
                serial: serial(&folder, oid),
                link: (oid == 1).then(|| root_key(&folder, "a")),
                removal,
            };
            let refused = editor.plan(&operation, Some(&index), NewOids::Provisional);
            assert!(
                matches!(&refused, Err(Error::Unreadable { oids }) if *oids == [Oid(2), Oid(4)]),
                "{refused:?}"
            );
        }
    }
    // An unlink needs no index. Its garbage is unknown, because a record
    // that the index cannot read can refer to the object.
    let unlink = Operation::Delete {
        oid: Oid(1),
        serial: serial(&folder, 1),
        link: Some(root_key(&folder, "a")),
        removal: Removal::Unlink,
    };
    let plan = editor
        .plan(&unlink, Some(&index), NewOids::Provisional)
        .unwrap();
    assert_eq!(plan.garbage, None);
}

#[test]
fn a_move_and_a_copy_of_a_record_past_the_node_budget_are_refused() {
    let dir = common::fresh_dir("crud-guard-nodes");
    let mut ints = b"](".to_vec();
    ints.extend(b"K\x01".repeat(zoe_pickle::NODE_BUDGET));
    ints.extend(b"e");
    let folder = prepare(
        &dir,
        &[
            (0, root(&[("a", strong(1)), ("b", strong(2))])),
            (1, item(&[("ints", ints)])),
            (2, item(&[])),
        ],
    );
    let editor: &dyn Editor = &folder;
    let moved = Operation::Move {
        oid: Oid(1),
        serial: serial(&folder, 1),
        from: root_key(&folder, "a"),
        to: attribute(&folder, 2, "inner"),
    };
    let refused = editor.plan(&moved, None, NewOids::Provisional);
    assert!(refused_with(&refused, "cannot read"), "{refused:?}");
    let copied = Operation::Copy {
        oid: Oid(1),
        serial: serial(&folder, 1),
        to: attribute(&folder, 2, "inner"),
    };
    let refused = editor.plan(&copied, None, NewOids::Provisional);
    assert!(refused_with(&refused, "nodes"), "{refused:?}");
}

#[test]
fn a_move_into_the_object_or_below_it_is_refused() {
    let dir = common::fresh_dir("crud-guard-move");
    // The root holds 1, 3 and the holder 5. The object 1 holds 2. The
    // holder refers to 1 and 2, as the key references of the `IntIds` of
    // Plone refer to each content object. The object 4 has no source.
    let folder = prepare(
        &dir,
        &[
            (
                0,
                root(&[("a", strong(1)), ("b", strong(3)), ("ids", strong(5))]),
            ),
            (1, item(&[("child", strong(2))])),
            (2, item(&[])),
            (3, item(&[])),
            (4, item(&[])),
            (5, item(&[("one", strong(1)), ("two", strong(2))])),
        ],
    );
    let editor: &dyn Editor = &folder;
    let index = index(&folder, &dir);
    let moved = |to: u64| Operation::Move {
        oid: Oid(1),
        serial: serial(&folder, 1),
        from: root_key(&folder, "a"),
        to: attribute(&folder, to, "inner"),
    };
    for current in [Some(&index), None] {
        // Into the object itself, and into the object 2 below it, which
        // the holder also refers to.
        for to in [1, 2] {
            let refused = editor.plan(&moved(to), current, NewOids::Provisional);
            assert!(refused_with(&refused, "lies below it"), "{refused:?}");
        }
        // Into the object 3, which the root holds.
        let plan = editor
            .plan(&moved(3), current, NewOids::Provisional)
            .unwrap();
        assert_eq!(plan.garbage, Some(Vec::new()));
        assert_eq!(plan.rooted, current.is_some());
    }
    // With an index, a target that no path from the root reaches is
    // refused too: the move would leave the object without one.
    let refused = editor.plan(&moved(4), Some(&index), NewOids::Provisional);
    assert!(
        refused_with(&refused, "no path from the root"),
        "{refused:?}"
    );
    assert!(editor.plan(&moved(4), None, NewOids::Provisional).is_ok());
}

#[test]
fn a_move_whose_walk_passes_its_budget_is_refused() {
    // The walk down from the object visits at most 10,000 objects.
    const BUDGET: u64 = 10_000;
    for (children, allowed) in [(BUDGET - 1, true), (BUDGET, false)] {
        let dir = common::fresh_dir(&format!("crud-guard-budget-{children}"));
        // The object 1 refers to `children` oids without a record.
        let mut kids = b"](".to_vec();
        for child in 0..children {
            kids.extend(strong(1_000 + child));
        }
        kids.push(b'e');
        let folder = prepare(
            &dir,
            &[
                (0, root(&[("a", strong(1)), ("b", strong(2))])),
                (1, item(&[("kids", kids)])),
                (2, item(&[])),
            ],
        );
        let editor: &dyn Editor = &folder;
        let index = index(&folder, &dir);
        let operation = Operation::Move {
            oid: Oid(1),
            serial: serial(&folder, 1),
            from: root_key(&folder, "a"),
            to: attribute(&folder, 2, "inner"),
        };
        for current in [Some(&index), None] {
            let plan = editor.plan(&operation, current, NewOids::Provisional);
            if allowed {
                assert!(plan.is_ok(), "{plan:?}");
            } else {
                assert!(refused_with(&plan, "passed its budget"), "{plan:?}");
            }
        }
    }
}

#[test]
fn the_garbage_counts_only_references_that_a_path_from_the_root_reaches() {
    let dir = common::fresh_dir("crud-guard-garbage");
    // The root holds 1. The objects 1 and 2 refer to each other.
    let folder = prepare(
        &dir,
        &[
            (0, root(&[("a", strong(1))])),
            (1, item(&[("next", strong(2))])),
            (2, item(&[("back", strong(1))])),
        ],
    );
    let editor: &dyn Editor = &folder;
    let index = index(&folder, &dir);
    let unlink = Operation::Delete {
        oid: Oid(1),
        serial: serial(&folder, 1),
        link: Some(root_key(&folder, "a")),
        removal: Removal::Unlink,
    };
    // After the unlink, only 2 refers to 1, and no path from the root
    // reaches 2.
    let plan = editor
        .plan(&unlink, Some(&index), NewOids::Provisional)
        .unwrap();
    assert_eq!(plan.garbage, Some(vec![Oid(1)]));
}

#[test]
fn a_plan_that_deletes_the_root_writes_nothing() {
    let dir = common::fresh_dir("crud-guard-root-plan");
    let folder = prepare(&dir, &[(0, root(&[]))]);
    let editor: &dyn Editor = &folder;
    let before = folder.last_tid();
    // A plan that a caller builds by hand: `plan` never gives it.
    let plan = Plan {
        stores: Vec::new(),
        deletes: vec![(Oid(0), serial(&folder, 0))],
        reads: Vec::new(),
        created: Vec::new(),
        garbage: None,
        rooted: false,
        notes: Vec::new(),
        provisional: false,
    };
    let refused = editor.commit_plan(&plan, "delete the root");
    assert!(refused_with(&refused, "root"), "{refused:?}");
    assert_eq!(folder.last_tid(), before);
    assert!(folder.object(Oid(0)).is_ok());
}

#[test]
fn new_oids_need_expert_mode() {
    let dir = common::fresh_dir("crud-guard-oids");
    let folder = prepare(&dir, &[(0, root(&[]))]);
    let editor: &dyn Editor = &folder;
    folder.set_expert(false).unwrap();
    assert!(matches!(editor.new_oids(1), Err(Error::NotExpert)));
    folder.set_expert(true).unwrap();
    assert_eq!(editor.new_oids(2).unwrap().len(), 2);
}
