//! Acceptance test of the editor of Loupe on a server ("Full CRUD", rows
//! Update and Revert, server mode).
//!
//! Loupe commits an edit through `zoe serve` as any ZEO client does: one
//! transaction with the user `loupe:<operating-system user>`, a typed
//! description and the extension of the tool. Another client gets the
//! invalidation of the commit and loads the change. A commit over a
//! changed record is a conflict and writes nothing. A read-only connection
//! has no expert mode, and refuses each editor call before any
//! `tpc_begin`.
//!
//! The store is the fixture of the zoe-loupe tests, a small site with the
//! shapes of a Plone site.

mod common;

use std::path::Path;
use std::time::Duration;

use rmpv::Value;
use serde_json::Value as Json;
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{Edit, Editor, Error, Server, Settings, Source, Typed, VERSION, commit_user};

use common::{Server as Serve, bytes_of, fresh_dir, items, load, p64, spawn_lock, u64_of};

/// The fixture of the zoe-loupe tests: the transactions of a small site,
/// which `fixture/generate.py` of zoe-loupe wrote with ZODB.
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../zoe-loupe/tests/fixture/records.txt"
);

fn hex_bytes(field: &str) -> Vec<u8> {
    let hex = field.strip_prefix('x').unwrap();
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

/// Write the transactions of the fixture to a new store in `dir`, with
/// their tids, and close the store.
fn generate(dir: &Path) {
    let text = std::fs::read_to_string(FIXTURE).unwrap();
    let _spawn = spawn_lock();
    let store = Store::open(dir).unwrap();
    let mut txn: Option<zoe_core::Txn<&Store>> = None;
    for line in text.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        match fields[..] {
            ["txn", tid, user, description, extension] => {
                if let Some(mut copy) = txn.take() {
                    copy.vote().unwrap();
                    copy.finish().unwrap();
                }
                let tid = Tid(u64::from_str_radix(tid, 16).unwrap());
                let (user, description) = (hex_bytes(user), hex_bytes(description));
                txn = Some(
                    store
                        .tpc_begin_restore(tid, &user, &description, &hex_bytes(extension))
                        .unwrap(),
                );
            }
            ["rec", oid, data] => {
                let oid = Oid(u64::from_str_radix(oid, 16).unwrap());
                let data = hex_bytes(data);
                txn.as_mut().unwrap().restore(oid, Some(&data)).unwrap();
            }
            _ => {}
        }
    }
    let mut copy = txn.unwrap();
    copy.vote().unwrap();
    copy.finish().unwrap();
}

fn set(at: &str, value: Typed) -> Edit {
    Edit::Set {
        at: at.to_owned(),
        value,
    }
}

/// The value of `key` in the msgpack map `map`.
fn get<'v>(map: &'v Value, key: &str) -> Option<&'v Value> {
    map.as_map()?
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

#[test]
fn a_commit_through_the_server_reaches_another_client() {
    let dir = fresh_dir("loupe-editor");
    let store = dir.join("store");
    generate(&store);
    let serve = Serve::path(&store);
    let loupe = Server::connect(&Settings::new(serve.addr.to_string())).unwrap();
    assert!(!loupe.read_only());
    let editor: &dyn Editor = &loupe;
    let source: &dyn Source = &loupe;
    let doc = source
        .latest()
        .unwrap()
        .resolve("/plone/folder/doc")
        .unwrap();
    let before = source.last_transaction().unwrap();

    // Another client of the storage.
    let mut other = serve.client("1");

    // Expert mode is off at the connect.
    assert!(!editor.expert());
    let edits = [set("/title", Typed::Str("Doc, from the server".into()))];
    assert!(matches!(
        editor.update(doc.oid, doc.serial, &edits),
        Err(Error::NotExpert)
    ));
    editor.set_expert(true).unwrap();

    let draft = editor.update(doc.oid, doc.serial, &edits).unwrap();
    let dry = editor.dry_run(&draft, Some("/plone/folder/doc")).unwrap();
    assert_eq!(dry.changes.len(), 1);
    assert_eq!(dry.changes[0].path, "/title");
    assert!(!dry.changed);
    assert!(matches!(
        editor.commit(&draft, " "),
        Err(Error::EmptyDescription)
    ));
    let tid = editor.commit(&draft, "retitle on the server").unwrap();
    assert!(tid > before);

    // The other client gets the invalidation, then loads the change.
    let invalidation = other
        .wait_for("invalidateTransaction", Duration::from_secs(10))
        .expect("an invalidation");
    let parts = items(&invalidation);
    assert_eq!(u64_of(&parts[0]), tid.0);
    let oids: Vec<u64> = items(&parts[1]).iter().map(u64_of).collect();
    assert_eq!(oids, [doc.oid.0]);
    let (data, serial) = load(&mut other, doc.oid.0).unwrap();
    assert_eq!(serial, tid.0);
    assert_eq!(data, draft.record);
    assert_eq!(
        source.latest().unwrap().object(doc.oid).unwrap().state["title"],
        Json::from("Doc, from the server")
    );

    // One transaction, with the user, the description and the extension
    // of Loupe.
    assert_eq!(source.last_transaction().unwrap(), tid);
    let id = other
        .call("iterator_start", vec![p64(before.0 + 1), Value::Nil])
        .unwrap();
    let txn = other.call("iterator_next", vec![id.clone()]).unwrap();
    let txn = items(&txn);
    assert_eq!(u64_of(&txn[0]), tid.0);
    assert_eq!(bytes_of(&txn[2]), commit_user().into_bytes());
    assert_eq!(bytes_of(&txn[3]), b"retitle on the server");
    assert_eq!(get(&txn[4], "tool").and_then(Value::as_str), Some("loupe"));
    assert_eq!(
        get(&txn[4], "version").and_then(Value::as_str),
        Some(VERSION)
    );
    assert!(other.call("iterator_next", vec![id]).unwrap().is_nil());

    // The dry run equals the diff of the two committed records.
    assert_eq!(source.diff(doc.oid, doc.serial, tid).unwrap(), dry.changes);

    // A commit over the changed record is a conflict, and writes nothing.
    let failed = editor.commit(&draft, "retitle again");
    assert!(
        matches!(failed, Err(Error::Conflict { oid, .. }) if oid == doc.oid),
        "{failed:?}"
    );
    assert_eq!(source.last_transaction().unwrap(), tid);
    assert!(editor.dry_run(&draft, None).unwrap().changed);

    // A revert stores the old record as a new record.
    let reverted = editor.revert(doc.oid, tid, doc.serial).unwrap();
    let back = editor.commit(&reverted, "revert the title").unwrap();
    assert!(source.diff(doc.oid, doc.serial, back).unwrap().is_empty());
}

#[test]
fn a_read_only_connection_is_refused_before_any_tpc_begin() {
    let dir = fresh_dir("loupe-editor-read-only");
    let store = dir.join("store");
    generate(&store);
    let serve = Serve::path(&store);
    let mut settings = Settings::new(serve.addr.to_string());
    settings.read_only = true;
    let loupe = Server::connect(&settings).unwrap();
    assert!(loupe.read_only());
    let editor: &dyn Editor = &loupe;
    let source: &dyn Source = &loupe;
    let before = source.last_transaction().unwrap();
    let doc = source
        .latest()
        .unwrap()
        .resolve("/plone/folder/doc")
        .unwrap();

    // A read-only connection has no expert mode.
    assert!(matches!(editor.set_expert(true), Err(Error::ReadOnly)));
    assert!(!editor.expert());
    let edits = [set("/title", Typed::Str("x".into()))];
    assert!(matches!(
        editor.update(doc.oid, doc.serial, &edits),
        Err(Error::NotExpert)
    ));
    assert!(matches!(
        editor.revert(doc.oid, doc.serial, doc.serial),
        Err(Error::NotExpert)
    ));
    assert!(matches!(
        editor.replace_blob(doc.oid, doc.serial, b"x"),
        Err(Error::NotExpert)
    ));
    let draft = zoe_loupe::Draft {
        oid: doc.oid,
        serial: doc.serial,
        record: source.load_serial(doc.oid, doc.serial).unwrap(),
        blob: None,
    };
    assert!(matches!(
        editor.commit(&draft, "edit"),
        Err(Error::NotExpert)
    ));
    assert_eq!(source.last_transaction().unwrap(), before);
    assert!(loupe.is_connected());
}
