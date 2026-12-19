//! Acceptance test of the editor of Loupe on a server ("Full CRUD", rows
//! Update and Revert, server mode).
//!
//! Loupe commits an edit through `zoe serve` as any ZEO client does: one
//! transaction with the user `loupe:<operating-system user>`, a typed
//! description and the extension of the tool. Another client gets the
//! invalidation of the commit and loads the change. A commit over a
//! changed record is a conflict and writes nothing. The undo of a
//! transaction goes through `undoa` and the vote, as for any ZEO client,
//! and another client gets its invalidation. A read-only connection has no
//! expert mode, and refuses each editor call before any `tpc_begin`.
//!
//! The reindex queue of `zoe.plone` ("Application invariants", guard 3):
//! while the store holds the marker of the queue, an edit, a plan and an
//! undo through the server stage one key for each object that they write,
//! in their own transaction. Without the marker, they stage none. A server
//! that did not accept the extension `kv` gets no call of the queue, and
//! the editor stages no key there. A read of the marker that fails gives
//! its error in the dry run, and the commit fails before it writes.
//!
//! The store is the fixture of the zoe-loupe tests, a small site with the
//! shapes of a Plone site.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rmpv::Value;
use serde_json::Value as Json;
use zoe_core::{Flavour, Oid, Store, Tid};
use zoe_loupe::{
    Edit, Editor, Error, Link, NewOids, Operation, Place, REINDEX_MARKER, REINDEX_NAMESPACE,
    ReindexQueue, Server, Settings, Source, Typed, UndoKind, VERSION, commit_user,
    undo_description,
};

use common::{Conn, Server as Serve, bytes_of, fresh_dir, items, load, p64, spawn_lock, u64_of};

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
fn an_undo_through_the_server_reaches_another_client() {
    let dir = fresh_dir("loupe-editor-undo");
    let store = dir.join("store");
    generate(&store);
    let serve = Serve::path(&store);
    let loupe = Server::connect(&Settings::new(serve.addr.to_string())).unwrap();
    let editor: &dyn Editor = &loupe;
    let source: &dyn Source = &loupe;
    let doc = source
        .latest()
        .unwrap()
        .resolve("/plone/folder/doc")
        .unwrap();
    editor.set_expert(true).unwrap();

    // A commit of the editor is the transaction to undo.
    let edits = [set("/title", Typed::Str("Doc, to undo".into()))];
    let draft = editor.update(doc.oid, doc.serial, &edits).unwrap();
    let edited = editor.commit(&draft, "retitle on the server").unwrap();

    // Without expert mode, no preview and no undo.
    editor.set_expert(false).unwrap();
    assert!(matches!(editor.undo_preview(edited), Err(Error::NotExpert)));
    editor.set_expert(true).unwrap();

    // The record of the transaction is still current.
    let preview = editor.undo_preview(edited).unwrap();
    assert_eq!(preview.tid, edited);
    assert!(preview.undoable);
    assert_eq!(preview.user, commit_user());
    assert_eq!(preview.description, "retitle on the server");
    let kinds: Vec<_> = preview
        .objects
        .iter()
        .map(|object| (object.oid, object.serial, object.kind))
        .collect();
    assert_eq!(kinds, [(doc.oid, edited, UndoKind::Current)]);
    editor.set_expert(false).unwrap();
    assert!(matches!(
        editor.undo(&preview, "undo the retitle"),
        Err(Error::NotExpert)
    ));
    assert_eq!(source.last_transaction().unwrap(), edited);
    editor.set_expert(true).unwrap();

    // Another client of the storage.
    let mut other = serve.client("1");
    let tid = editor.undo(&preview, "undo the retitle").unwrap();
    assert!(tid > edited);

    // The other client gets the invalidation, then loads the record of
    // the object before the undone transaction.
    let invalidation = other
        .wait_for("invalidateTransaction", Duration::from_secs(10))
        .expect("an invalidation");
    let parts = items(&invalidation);
    assert_eq!(u64_of(&parts[0]), tid.0);
    let oids: Vec<u64> = items(&parts[1]).iter().map(u64_of).collect();
    assert_eq!(oids, [doc.oid.0]);
    let (data, serial) = load(&mut other, doc.oid.0).unwrap();
    assert_eq!(serial, tid.0);
    assert_eq!(data, source.load_serial(doc.oid, doc.serial).unwrap());
    assert!(source.diff(doc.oid, doc.serial, tid).unwrap().is_empty());

    // One transaction, with the user of Loupe, the description of the
    // undo and the extension of the tool.
    assert_eq!(source.last_transaction().unwrap(), tid);
    let id = other
        .call("iterator_start", vec![p64(edited.0 + 1), Value::Nil])
        .unwrap();
    let txn = other.call("iterator_next", vec![id.clone()]).unwrap();
    let txn = items(&txn);
    assert_eq!(u64_of(&txn[0]), tid.0);
    assert_eq!(bytes_of(&txn[2]), commit_user().into_bytes());
    assert_eq!(
        bytes_of(&txn[3]),
        undo_description(edited, "undo the retitle").into_bytes()
    );
    assert!(bytes_of(&txn[3]).starts_with(b"loupe:undo "));
    assert_eq!(get(&txn[4], "tool").and_then(Value::as_str), Some("loupe"));
    assert!(other.call("iterator_next", vec![id]).unwrap().is_nil());

    // The undo changed the object later, so a second undo of the same
    // transaction goes through the merge tiers.
    let again = editor.undo_preview(edited).unwrap();
    assert_eq!(again.objects[0].kind, UndoKind::Merge);
    assert_eq!(again.objects[0].serial, tid);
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

/// The marker of the reindex queue, as the backend `reindex` writes it.
const MARKER: &[u8] = br#"{"sites":["/plone"]}"#;

/// Write the marker of the reindex queue into the store in `dir`, in a
/// transaction of its own, and close the store.
fn mark(dir: &Path) {
    let _spawn = spawn_lock();
    let store = Store::open(dir).unwrap();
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

/// A client of the storage `1` that declares the extension `kv`.
fn kv_client(serve: &Serve) -> Conn {
    let mut conn = serve.connect();
    let declaration = Value::Array(vec![Value::from("kv")]);
    conn.call(
        "register",
        vec![Value::from("1"), Value::Boolean(false), declaration],
    )
    .unwrap();
    conn
}

/// The keys of the reindex queue, without the marker: the oid and the
/// value of each key.
fn queued(conn: &mut Conn) -> BTreeMap<Oid, Vec<u8>> {
    let args = vec![
        Value::from("durable"),
        Value::from(REINDEX_NAMESPACE),
        Value::Nil,
        Value::Nil,
        Value::from(1000),
    ];
    let pairs = conn.call("kv_scan", args).unwrap();
    let mut keys = BTreeMap::new();
    for pair in items(&pairs) {
        let pair = items(&pair);
        let key = bytes_of(&pair[0]);
        if key == REINDEX_MARKER {
            continue;
        }
        // The value is the time of the commit in microseconds, 8 bytes.
        let value = bytes_of(&pair[1]);
        assert_eq!(value.len(), 8, "{value:?}");
        keys.insert(Oid(u64::from_be_bytes(key.try_into().unwrap())), value);
    }
    keys
}

/// The tid of the last commit that wrote the reindex queue.
fn generation(conn: &mut Conn) -> Tid {
    let tid = conn
        .call("kv_generation", vec![Value::from(REINDEX_NAMESPACE)])
        .unwrap();
    Tid(u64_of(&tid))
}

/// A create of an item that the attribute `note` of the object `container`
/// links, at the serial `serial` of the container.
fn create_under(container: Oid, serial: Tid) -> Operation {
    Operation::Create {
        class: "m.Item".into(),
        state: Typed::Dict(vec![(
            Typed::Str("title".into()),
            Typed::Str("item".into()),
        )]),
        link: Some(Link {
            container,
            serial,
            place: Place::Attribute { at: "/note".into() },
        }),
    }
}

/// Run an edit, a plan and an undo of `loupe` on the document of the
/// fixture. With `queue`, check the keys of the queue after each commit.
/// Without it, check that no commit stages a key.
fn edit_plan_and_undo(loupe: &Server, reader: &mut Conn, queue: Option<ReindexQueue>) {
    let editor: &dyn Editor = loupe;
    let source: &dyn Source = loupe;
    assert_eq!(editor.reindex_queue().unwrap(), queue);
    let marked = generation(reader);
    let doc = source
        .latest()
        .unwrap()
        .resolve("/plone/folder/doc")
        .unwrap();
    editor.set_expert(true).unwrap();

    // An edit: the key of the object, in the transaction of the edit.
    let edits = [set("/title", Typed::Str("Doc, queued".into()))];
    let draft = editor.update(doc.oid, doc.serial, &edits).unwrap();
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(dry.reindex, queue);
    assert_eq!(dry.reindex_error, None);
    let edited = editor.commit(&draft, "retitle on the server").unwrap();
    let after_edit = queued(reader);

    // A plan: the keys of the new object and of the container that links
    // it.
    let plan = editor
        .plan(&create_under(doc.oid, edited), None, NewOids::Allocate)
        .unwrap();
    assert_eq!(plan.created.len(), 1);
    let item = plan.created[0];
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert_eq!(dry.reindex, queue);
    assert_eq!(dry.reindex_error, None);
    let created = editor.commit_plan(&plan, "create an item").unwrap();
    let after_plan = queued(reader);

    // An undo of the plan: the keys of the objects that it writes back.
    let preview = editor.undo_preview(created).unwrap();
    let objects: BTreeSet<Oid> = preview.objects.iter().map(|object| object.oid).collect();
    assert_eq!(objects, BTreeSet::from([doc.oid, item]));
    let undone = editor.undo(&preview, "take the item back").unwrap();
    let after_undo = queued(reader);

    if queue.is_none() {
        assert!(after_edit.is_empty() && after_plan.is_empty() && after_undo.is_empty());
        // No commit wrote the namespace.
        assert_eq!(generation(reader), marked);
        return;
    }
    assert_eq!(after_edit.keys().copied().collect::<Vec<_>>(), [doc.oid]);
    let keys: BTreeSet<Oid> = after_plan.keys().copied().collect();
    assert_eq!(keys, objects);
    // The plan staged the key of the container again, with a later time.
    assert!(after_plan[&doc.oid] > after_edit[&doc.oid]);
    let keys: BTreeSet<Oid> = after_undo.keys().copied().collect();
    assert_eq!(keys, objects);
    for oid in &objects {
        assert!(after_undo[oid] > after_plan[oid], "{oid:?}");
    }
    // The last commit that wrote the namespace is the undo.
    assert_eq!(generation(reader), undone);
}

#[test]
fn with_the_marker_an_edit_a_plan_and_an_undo_through_the_server_stage_their_keys() {
    let dir = fresh_dir("loupe-editor-reindex");
    let store = dir.join("store");
    generate(&store);
    mark(&store);
    let serve = Serve::path(&store);
    let loupe = Server::connect(&Settings::new(serve.addr.to_string())).unwrap();
    let mut reader = kv_client(&serve);
    let queue = ReindexQueue {
        sites: vec!["/plone".into()],
    };
    edit_plan_and_undo(&loupe, &mut reader, Some(queue));
}

#[test]
fn without_the_marker_no_commit_through_the_server_stages_a_key() {
    let dir = fresh_dir("loupe-editor-no-reindex");
    let store = dir.join("store");
    generate(&store);
    let serve = Serve::path(&store);
    let loupe = Server::connect(&Settings::new(serve.addr.to_string())).unwrap();
    let mut reader = kv_client(&serve);
    edit_plan_and_undo(&loupe, &mut reader, None);
    assert_eq!(generation(&mut reader), Tid(0));
}

/// A proxy between Loupe and the server. It gives the method and the
/// arguments of each call of Loupe to its rewrite, and keeps the method.
struct Proxy {
    addr: SocketAddr,
    methods: Arc<Mutex<Vec<String>>>,
}

/// Take the extension `kv` out of the declaration of `register`.
fn undeclare_kv(method: &str, args: &mut [Value]) {
    if method == "register"
        && let Some(Value::Array(names)) = args.get_mut(2)
    {
        names.retain(|name| name.as_str() != Some("kv"));
    }
}

/// Give `kv_get` a flavour that the server refuses with `ValueError`.
fn break_kv_get(method: &str, args: &mut [Value]) {
    if method == "kv_get" {
        args[0] = Value::from("nowhere");
    }
}

impl Proxy {
    fn start(server: SocketAddr, rewrite: fn(&str, &mut [Value])) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let methods = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&methods);
        thread::spawn(move || {
            let (mut client, _) = listener.accept().unwrap();
            let mut up = TcpStream::connect(server).unwrap();
            let mut down = up.try_clone().unwrap();
            let mut back = client.try_clone().unwrap();
            thread::spawn(move || std::io::copy(&mut down, &mut back));
            // The first frame is the protocol, not a message.
            let mut first = true;
            loop {
                let mut length = [0; 4];
                if client.read_exact(&mut length).is_err() {
                    break;
                }
                let mut bytes = vec![0; u32::from_be_bytes(length) as usize];
                if client.read_exact(&mut bytes).is_err() {
                    break;
                }
                if !first {
                    let mut message = rmpv::decode::read_value(&mut &bytes[..]).unwrap();
                    let Value::Array(parts) = &mut message else {
                        panic!("a message is an array: {message:?}");
                    };
                    let method = parts[2].as_str().unwrap().to_owned();
                    if let Value::Array(args) = &mut parts[3] {
                        rewrite(&method, args);
                    }
                    seen.lock().unwrap().push(method);
                    bytes.clear();
                    rmpv::encode::write_value(&mut bytes, &message).unwrap();
                }
                first = false;
                let length = u32::try_from(bytes.len()).unwrap().to_be_bytes();
                if up.write_all(&length).is_err() || up.write_all(&bytes).is_err() {
                    break;
                }
            }
        });
        Proxy { addr, methods }
    }

    fn methods(&self) -> Vec<String> {
        self.methods.lock().unwrap().clone()
    }
}

#[test]
fn a_server_that_did_not_accept_kv_gets_no_call_of_the_queue() {
    let dir = fresh_dir("loupe-editor-reindex-no-kv");
    let store = dir.join("store");
    generate(&store);
    mark(&store);
    let serve = Serve::path(&store);
    let proxy = Proxy::start(serve.addr, undeclare_kv);
    let loupe = Server::connect(&Settings::new(proxy.addr.to_string())).unwrap();
    // The server accepted `sequences` alone: it is `zoe serve`, without
    // `kv` for this connection.
    assert!(loupe.is_zoe());
    let mut reader = kv_client(&serve);
    edit_plan_and_undo(&loupe, &mut reader, None);
    // The store holds the marker, and Loupe never read it.
    let methods = proxy.methods();
    assert!(methods.iter().any(|method| method == "tpc_finish"));
    assert!(
        !methods.iter().any(|method| method.starts_with("kv_")),
        "{methods:?}"
    );
}

#[test]
fn a_read_of_the_marker_that_fails_does_not_fail_the_dry_run() {
    let dir = fresh_dir("loupe-editor-reindex-read");
    let store = dir.join("store");
    generate(&store);
    mark(&store);
    let serve = Serve::path(&store);
    let proxy = Proxy::start(serve.addr, break_kv_get);
    let loupe = Server::connect(&Settings::new(proxy.addr.to_string())).unwrap();
    let editor: &dyn Editor = &loupe;
    let source: &dyn Source = &loupe;
    let doc = source
        .latest()
        .unwrap()
        .resolve("/plone/folder/doc")
        .unwrap();
    let before = source.last_transaction().unwrap();
    editor.set_expert(true).unwrap();
    assert!(editor.reindex_queue().is_err());

    // The dry runs give the error in the place of the queue.
    let edits = [set("/title", Typed::Str("Doc, not read".into()))];
    let draft = editor.update(doc.oid, doc.serial, &edits).unwrap();
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(dry.reindex, None);
    let error = dry.reindex_error.expect("the error of the read");
    assert!(error.contains("flavour"), "{error}");
    let plan = editor
        .plan(&create_under(doc.oid, doc.serial), None, NewOids::Allocate)
        .unwrap();
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert_eq!(dry.reindex, None);
    assert!(dry.reindex_error.is_some());

    // The commit reads the marker again, and fails before it writes.
    assert!(editor.commit(&draft, "retitle on the server").is_err());
    assert!(loupe.is_connected());
    assert_eq!(source.last_transaction().unwrap(), before);
}
