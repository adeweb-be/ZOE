//! The kept revisions (ADR 0069, section 6) in the server mode of Loupe.
//!
//! A pack moves a marked revision into the kept revisions. `history` gives
//! it, and `loadBefore` does not. A view of a server as of its tid reads it
//! with `loadSerial`. So the history, the views and the diff of a server
//! equal those of a folder on a copy of the same store.

mod common;

use std::path::Path;

use serde_json::{Value as Json, json};
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{Error, Folder, Server, Settings, Source};

use common::{Server as Serve, fresh_dir, record, spawn_lock};

/// Commit a new revision of the root over `serial`, with `value` in its
/// state. With `keep`, the commit also marks the revision that it writes.
fn commit(store: &Store, user: &str, serial: Tid, value: &[u8], keep: bool) -> Tid {
    let mut txn = store
        .tpc_begin(user.as_bytes(), user.as_bytes(), b"")
        .unwrap();
    txn.store(Oid(0), serial, &record(value)).unwrap();
    if keep {
        txn.keep(Oid(0), None, "versions/test").unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Copy the directory `from` and everything in it to `to`.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// The JSON of an answer of Loupe. An error gives its text, so errors
/// compare too.
fn json<T: serde::Serialize>(answer: zoe_loupe::Result<T>) -> Json {
    match answer {
        Ok(value) => serde_json::to_value(value).unwrap(),
        Err(error) => json!({ "error": error.to_string() }),
    }
}

#[test]
fn a_view_of_a_server_as_of_a_kept_revision_equals_the_view_of_its_folder() {
    let dir = fresh_dir("kept");
    let store = dir.join("store");
    let root = Oid(0);
    let (t1, t2, t3) = {
        let _spawn = spawn_lock();
        let store = Store::open(&store).unwrap();
        let t1 = commit(&store, "one", Tid::ZERO, b"first", false);
        let t2 = commit(&store, "two", t1, b"second", true);
        let t3 = commit(&store, "three", t2, b"third", false);
        // The pack keeps the revision at 3, moves the marked revision at 2
        // into the kept revisions, and removes the revision at 1.
        store.pack(t3).unwrap();
        (t1, t2, t3)
    };
    copy_dir(&store, &dir.join("copy"));
    let serve = Serve::path(&store);
    let folder = {
        let _spawn = spawn_lock();
        Folder::open(dir.join("copy")).unwrap()
    };
    let loupe = Server::connect(&Settings::new(serve.addr.to_string())).unwrap();
    let server: &dyn Source = &loupe;
    let folder: &dyn Source = &folder;

    // The history of the server lists the kept revision.
    let history = server.history(root).unwrap();
    assert_eq!(
        history
            .iter()
            .map(|revision| revision.tid)
            .collect::<Vec<_>>(),
        [t3, t2]
    );
    assert_eq!(json(server.history(root)), json(folder.history(root)));

    // The view as of the kept revision shows it, with its tid as the
    // serial. The view as of 1 has no record.
    assert_eq!(server.as_of(t2).root().unwrap().serial, t2);
    assert!(matches!(
        server.as_of(t1).root(),
        Err(Error::NoRecordAsOf { oid, tid }) if oid == root && tid == t1
    ));
    for tid in [t1, t2, t3] {
        assert_eq!(
            json(server.as_of(tid).root()),
            json(folder.as_of(tid).root()),
            "{tid:?}"
        );
    }

    // A diff against the kept revision works.
    let diff = server.diff(root, t2, t3).unwrap();
    assert_eq!(diff.len(), 1, "{diff:?}");
    assert_eq!(
        json(server.diff(root, t2, t3)),
        json(folder.diff(root, t2, t3))
    );
}
