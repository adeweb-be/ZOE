//! Acceptance test of Loupe on a fork (ADR 0063, section 10).
//!
//! The base holds the first half of the transactions of the fixture. A fork
//! of the base at the tid of the last of them holds the other half, with
//! their tids. A store that holds every transaction of the fixture is the
//! reference. Loupe opens the fork as it opens a store, and:
//!
//! - the browser gives the objects of the reference: each oid as of each
//!   tid of the fixture, and each path of the fixture as of each tid;
//! - the history of each oid is the history in the reference;
//! - the space, and the size and the space of each path, are those of the
//!   reference;
//! - `Folder::base` names the base and the fork tid, for the window; the
//!   reference is not a fork and gives none;
//! - a panel that writes a file or a folder refuses a path in the base, and
//!   in the base of a base;
//! - Loupe changes no byte of the base.

mod common;

use std::ops::ControlFlow;
use std::path::Path;

use zoe_core::{Store, Tid};
use zoe_loupe::{Base, Error, Folder, operations};

use common::{Fixture, files, fixture, fresh_dir, write_store};

/// Restore the transactions `txns` of the fixture into `store`, with their
/// tids.
fn restore(store: &Store, txns: &[common::Txn]) {
    for txn in txns {
        let mut copy = store
            .tpc_begin_restore(txn.tid, &txn.user, &txn.description, &txn.extension)
            .unwrap();
        for (oid, data) in &txn.records {
            copy.restore(*oid, Some(data.as_slice())).unwrap();
        }
        copy.vote().unwrap();
        assert_eq!(copy.finish().unwrap(), txn.tid);
    }
}

/// A base with the first half of the fixture, and a fork of it at the tid
/// of the last transaction of that half with the other half. Return the
/// fork tid.
fn write_fork(base: &Path, fork: &Path, fixture: &Fixture) -> Tid {
    let half = fixture.txns.len() / 2;
    let store = Store::open(base).unwrap();
    restore(&store, &fixture.txns[..half]);
    drop(store);
    let at = fixture.txns[half - 1].tid;
    let fork_tid = Store::create_fork(base, fork, Some(at), None).unwrap();
    assert_eq!(fork_tid, at);
    let store = Store::open(fork).unwrap();
    restore(&store, &fixture.txns[half..]);
    drop(store);
    fork_tid
}

/// Give an error as its text, so two results compare.
fn text<T>(result: zoe_loupe::Result<T>) -> Result<T, String> {
    result.map_err(|e| e.to_string())
}

#[test]
fn the_browser_the_history_and_the_space_of_a_fork_are_those_of_the_same_records() {
    let dir = fresh_dir("fork");
    let (base, fork, whole) = (dir.join("base"), dir.join("fork"), dir.join("whole"));
    let fixture = fixture();
    let fork_tid = write_fork(&base, &fork, &fixture);
    write_store(&whole);
    // The fork holds revisions of objects of the base.
    let half = fixture.txns.len() / 2;
    let created = fixture.created();
    assert!(
        fixture.txns[half..]
            .iter()
            .flat_map(|txn| &txn.records)
            .any(|(oid, _)| created[oid] <= fork_tid),
        "the fixture changes no object of the base after the fork tid"
    );
    let before = files(&base);

    let forked = Folder::open(&fork).unwrap();
    let reference = Folder::open(&whole).unwrap();
    assert_eq!(forked.last_tid(), reference.last_tid());
    assert_eq!(
        forked.base(),
        Some(Base {
            path: std::path::absolute(&base).unwrap().display().to_string(),
            tid: fork_tid,
        })
    );
    assert_eq!(reference.base(), None);

    // The browser: each oid and each path as of each tid.
    assert_eq!(forked.root().unwrap(), reference.root().unwrap());
    for txn in &fixture.txns {
        let (mine, theirs) = (forked.as_of(txn.tid), reference.as_of(txn.tid));
        for oid in created.keys() {
            assert_eq!(
                text(mine.object(*oid)),
                text(theirs.object(*oid)),
                "{oid:?} as of {:?}",
                txn.tid
            );
        }
        for (path, _) in &txn.paths {
            assert_eq!(
                text(mine.resolve(path)),
                text(theirs.resolve(path)),
                "{path} as of {:?}",
                txn.tid
            );
        }
    }

    // The history of each oid.
    for oid in created.keys() {
        assert_eq!(
            forked.history(*oid).unwrap(),
            reference.history(*oid).unwrap()
        );
    }

    // The space, and the size and the space of each path.
    assert_eq!(forked.space(5).unwrap(), reference.space(5).unwrap());
    let go = |_| ControlFlow::Continue(());
    for (path, _) in &fixture.txns.last().unwrap().paths {
        assert_eq!(
            text(forked.path_size(path)),
            text(reference.path_size(path))
        );
        assert_eq!(
            text(forked.path_space(path, go)),
            text(reference.path_space(path, go)),
            "{path}"
        );
    }
    drop(forked);
    assert!(files(&base) == before, "Loupe changed the base");
}

#[test]
fn a_panel_on_a_fork_writes_nothing_in_the_folders_of_its_bases() {
    let dir = fresh_dir("fork-targets");
    let (base, fork, second) = (dir.join("base"), dir.join("fork"), dir.join("second"));
    write_fork(&base, &fork, &fixture());
    Store::create_fork(&fork, &second, None, None).unwrap();
    let before = files(&dir);

    let folder = Folder::open(&second).unwrap();
    let refused = |result: zoe_loupe::Result<()>, target: &Path| {
        assert!(
            matches!(result, Err(Error::Tool { .. })),
            "{target:?}: {result:?}"
        );
    };
    let class = "app.content.Document";
    let attributes = ["title".to_owned()];
    for store in [&second, &fork, &base] {
        for target in [store.join("zoe.redb"), store.join("blobs").join("new")] {
            let export = operations::export(&folder, &target, class, &attributes, None);
            refused(export.map(|_| ()), &target);
            refused(operations::check_target(&folder, &target), &target);
        }
        let target = store.join("new");
        refused(operations::check_fork_target(&folder, &target), &target);
    }
    assert!(files(&dir) == before, "a refused panel changed a file");

    // A path beside the stores.
    operations::check_fork_target(&folder, &dir.join("new")).unwrap();
    let out = dir.join("export.parquet");
    operations::export(&folder, &out, class, &attributes, None).unwrap();
    drop(folder);
    std::fs::remove_file(&out).unwrap();
    assert!(files(&dir) == before, "an export changed a store");
}
