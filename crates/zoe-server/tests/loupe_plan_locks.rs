//! Acceptance test of the locks in the dry run of a plan and in the
//! preview of an undo of Loupe on a server (ADR 0062, item 8 of the
//! amendment).
//!
//! Connected to `zoe serve` with the address of its admin port, Loupe
//! reads the lock table once for the objects that the commit of a plan or
//! of an undo writes. The dry run of the plan and the preview of the undo
//! then list the locks of the voted transactions of other clients on these
//! objects, as the dry run of an edit does. A move into a folder of Plone
//! writes the `_tree` of the folder, so a lock on that `_tree` shows in
//! the dry run of the move. A lock table that does not answer gives its
//! error in the dry run and in the preview, and the commit and the undo
//! stay possible.
//!
//! The store is the fixture of the zoe-loupe tests, a small site with the
//! shapes of a Plone site. Its folders have no `_mt_index`: the test gives
//! one to `/plone/folder` first, through Loupe.

mod common;

use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::time::{Duration, Instant};

use zoe_core::{Oid, Store, Tid};
use zoe_loupe::admin::Admin;
use zoe_loupe::{
    Action, Editor, Link, NewOids, Object, Operation, Place, Server, Settings, Source, Typed,
};

use common::{Conn, Server as Serve, Value, fresh_dir, load, p64, s, spawn_lock};

/// The fixture of the zoe-loupe tests: the transactions of a small site,
/// which `fixture/generate.py` of zoe-loupe wrote with ZODB.
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../zoe-loupe/tests/fixture/records.txt"
);

/// The folder that the move goes into.
const FOLDER: &str = "/plone/folder";

/// The document of the folder. The note is in its attribute `note` first.
const DOC: &str = "/plone/folder/doc";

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

/// Serve a new store of the fixture with an admin port. Return the
/// server and its admin address.
fn serve(name: &str) -> (common::Fresh, Serve, SocketAddr) {
    let dir = fresh_dir(name);
    let store = dir.join("store");
    generate(&store);
    let server = Serve::start(&["--path", s(&store), "--admin-listen", "127.0.0.1:0"], &[]);
    let admin = server.admin.expect("the server has an admin port");
    (dir, server, admin)
}

/// Connect Loupe to `server` with the admin address `admin`, in expert
/// mode.
fn loupe(server: &Serve, admin: &str) -> Server {
    let loupe = Server::connect(&Settings::new(server.addr.to_string()))
        .unwrap()
        .with_admin(Admin::new(admin, "1"));
    let editor: &dyn Editor = &loupe;
    editor.set_expert(true).unwrap();
    loupe
}

/// Open a connection with the label `label`, and begin the transaction 1.
/// Return the connection and the current record of `oid` with its serial.
fn begin(addr: SocketAddr, label: &str, oid: Oid) -> (Conn, Vec<u8>, u64) {
    let mut conn = Conn::open(addr);
    conn.register("1", false).unwrap();
    conn.send_async("set_client_label", vec![Value::from(label)]);
    let (data, serial) = load(&mut conn, oid.0).unwrap();
    conn.send_async(
        "tpc_begin",
        vec![
            Value::from(1),
            Value::Binary(b"holder".to_vec()),
            Value::Binary(b"hold a lock".to_vec()),
            Value::Map(vec![]),
            Value::Nil,
            Value::from(" "),
        ],
    );
    (conn, data, serial)
}

/// Open a connection with the label `label`, and vote a transaction that
/// stores the current record of `oid` again, so it holds the exclusive
/// lock of `oid` until it ends.
fn hold(addr: SocketAddr, label: &str, oid: Oid) -> Conn {
    let (mut conn, data, serial) = begin(addr, label, oid);
    conn.send_async(
        "storea",
        vec![p64(oid.0), p64(serial), Value::Binary(data), Value::from(1)],
    );
    conn.call("vote", vec![Value::from(1)]).unwrap();
    conn
}

/// Open a connection with the label `label`, and vote a transaction that
/// marks `oid` read-current, so it holds the shared lock of `oid` until it
/// ends.
fn hold_current(addr: SocketAddr, label: &str, oid: Oid) -> Conn {
    let (mut conn, _, serial) = begin(addr, label, oid);
    conn.send_async(
        "checkCurrentSerialInTransaction",
        vec![p64(oid.0), p64(serial), Value::from(1)],
    );
    conn.call("vote", vec![Value::from(1)]).unwrap();
    conn
}

/// The object at `path` in the last transaction.
fn at(source: &dyn Source, path: &str) -> Object {
    source.latest().unwrap().resolve(path).unwrap()
}

/// The object that the attribute `name` of `object` refers to.
fn attribute(object: &Object, name: &str) -> Oid {
    let at = format!("/{name}");
    object
        .references
        .iter()
        .find(|reference| reference.at == at)
        .unwrap_or_else(|| panic!("no reference at {at}: {:?}", object.references))
        .oid
}

/// Give the folder at `FOLDER` an empty `_mt_index`, as `BTreeFolder2`
/// has, and an item with the id `note` in the attribute `note` of the
/// document at `DOC`. Return the tid of the transaction of the note and the
/// oid of the note.
fn prepare(editor: &dyn Editor) -> (Tid, Oid) {
    let source: &dyn Source = editor;
    let folder = at(source, FOLDER);
    let index = Operation::Create {
        class: "BTrees.OOBTree.OOBTree".into(),
        state: Typed::None,
        link: Some(Link {
            container: folder.oid,
            serial: folder.serial,
            place: Place::Attribute {
                at: "/_mt_index".into(),
            },
        }),
    };
    let plan = editor.plan(&index, None, NewOids::Allocate).unwrap();
    editor
        .commit_plan(&plan, "give the folder an index")
        .unwrap();

    let doc = at(source, DOC);
    let note = Operation::Create {
        class: "app.content.Document".into(),
        state: Typed::Dict(vec![
            (Typed::Str("id".into()), Typed::Str("note".into())),
            (Typed::Str("title".into()), Typed::Str("Note".into())),
        ]),
        link: Some(Link {
            container: doc.oid,
            serial: doc.serial,
            place: Place::Attribute { at: "/note".into() },
        }),
    };
    let plan = editor.plan(&note, None, NewOids::Allocate).unwrap();
    let created = plan.created[0];
    let tid = editor.commit_plan(&plan, "add a note").unwrap();
    (tid, created)
}

/// The move of the note from the attribute `note` of the document into
/// the folder, as its item `note`.
fn move_note(source: &dyn Source, note: Oid) -> Operation {
    let doc = at(source, DOC);
    let folder = at(source, FOLDER);
    let serial = source.latest().unwrap().object(note).unwrap().serial;
    Operation::Move {
        oid: note,
        serial,
        from: Link {
            container: doc.oid,
            serial: doc.serial,
            place: Place::Attribute { at: "/note".into() },
        },
        to: Link {
            container: folder.oid,
            serial: folder.serial,
            place: Place::Item {
                id: "note".into(),
                meta_type: Some("Document".into()),
            },
        },
    }
}

#[test]
fn the_dry_run_of_a_move_and_the_preview_of_an_undo_list_the_locks_of_other_clients() {
    let (_dir, server, admin) = serve("loupe-plan-locks");
    let connection = loupe(&server, &admin.to_string());
    let editor: &dyn Editor = &connection;
    let source: &dyn Source = &connection;
    let (added, note) = prepare(editor);
    let folder = at(source, FOLDER);
    let tree = attribute(&folder, "_tree");
    let doc = at(source, DOC).oid;

    // The move writes the `_tree` of the folder, a child of the folder.
    // It only reads the folder, and the note, which keeps its id. No other
    // transaction holds a lock: the list is empty.
    let moved = move_note(source, note);
    let plan = editor.plan(&moved, None, NewOids::Provisional).unwrap();
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert!(
        dry.objects
            .iter()
            .any(|object| object.oid == tree && object.action == Action::Update),
        "{:?}",
        dry.objects
    );
    assert!(
        dry.objects
            .iter()
            .any(|object| object.oid == folder.oid && object.action == Action::Read),
        "{:?}",
        dry.objects
    );
    assert!(
        dry.objects
            .iter()
            .any(|object| object.oid == note && object.action == Action::Read),
        "{:?}",
        dry.objects
    );
    assert_eq!(dry.locks, Some(Vec::new()));
    assert_eq!(dry.locks_error, None);

    // Another client votes a change of the `_tree` of the folder: the dry
    // run of the move names its transaction.
    let mut holder = hold(server.addr, "holder", tree);
    let dry = editor.dry_run_plan(&plan).unwrap();
    let locks = dry.locks.expect("the dry run reads the lock table");
    assert_eq!(locks.len(), 1, "{locks:?}");
    assert_eq!(locks[0].oid, tree);
    assert_eq!(locks[0].client, "holder");
    assert_eq!(locks[0].mode, "exclusive");
    assert_eq!(dry.locks_error, None);
    holder.call("tpc_abort", vec![Value::from(1)]).unwrap();
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert_eq!(dry.locks, Some(Vec::new()));

    // Another client votes a change of the note. The vote of the move
    // marks the note read-current, so it waits for that exclusive lock:
    // the dry run names the transaction.
    let mut holder = hold(server.addr, "writer", note);
    let dry = editor.dry_run_plan(&plan).unwrap();
    let locks = dry.locks.expect("the dry run reads the lock table");
    assert_eq!(locks.len(), 1, "{locks:?}");
    assert_eq!(locks[0].oid, note);
    assert_eq!(locks[0].client, "writer");
    assert_eq!(locks[0].mode, "exclusive");
    holder.call("tpc_abort", vec![Value::from(1)]).unwrap();

    // Another client marks the folder read-current. Its shared lock does
    // not stop the vote of the move, which only reads the folder: the dry
    // run lists no lock.
    let mut holder = hold_current(server.addr, "reader", folder.oid);
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert_eq!(dry.locks, Some(Vec::new()));
    holder.call("tpc_abort", vec![Value::from(1)]).unwrap();

    // The undo of the note writes the document and the note. Another
    // client votes a change of the document: the preview names its
    // transaction, and no lock on the note.
    let preview = editor.undo_preview(added).unwrap();
    assert_eq!(preview.locks, Some(Vec::new()));
    let mut holder = hold(server.addr, "other", doc);
    let preview = editor.undo_preview(added).unwrap();
    let oids: Vec<Oid> = preview.objects.iter().map(|object| object.oid).collect();
    assert!(oids.contains(&doc) && oids.contains(&note), "{oids:?}");
    let locks = preview.locks.expect("the preview reads the lock table");
    assert_eq!(locks.len(), 1, "{locks:?}");
    assert_eq!(locks[0].oid, doc);
    assert_eq!(locks[0].client, "other");
    assert_eq!(locks[0].mode, "exclusive");
    assert_eq!(preview.locks_error, None);
    holder.call("tpc_abort", vec![Value::from(1)]).unwrap();

    // A connection without the admin address reads no lock table.
    let bare_connection = Server::connect(&Settings::new(server.addr.to_string())).unwrap();
    let bare: &dyn Editor = &bare_connection;
    bare.set_expert(true).unwrap();
    let dry = bare.dry_run_plan(&plan).unwrap();
    assert_eq!((dry.locks, dry.locks_error), (None, None));
    let preview = bare.undo_preview(added).unwrap();
    assert_eq!((preview.locks, preview.locks_error), (None, None));
}

#[test]
fn a_lock_table_that_does_not_answer_gives_its_error_and_the_commit_stays_possible() {
    let (_dir, server, _) = serve("loupe-plan-locks-silent");
    // An admin port that takes the connect and never replies.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let connection = loupe(&server, &silent.local_addr().unwrap().to_string());
    let editor: &dyn Editor = &connection;
    let source: &dyn Source = &connection;
    let (_, note) = prepare(editor);

    // The dry run of the move gives the error of the read in the place of
    // the list. The commit then moves the note.
    let start = Instant::now();
    let plan = editor
        .plan(&move_note(source, note), None, NewOids::Allocate)
        .unwrap();
    let dry = editor.dry_run_plan(&plan).unwrap();
    assert_eq!(dry.locks, None);
    let error = dry.locks_error.expect("the error of the read");
    assert!(!error.is_empty());
    assert!(!dry.changed);
    let moved = editor.commit_plan(&plan, "move the note").unwrap();
    assert_eq!(source.last_transaction().unwrap(), moved);
    assert_eq!(at(source, "/plone/folder/note").oid, note);

    // The preview of the undo of the move gives the error too, and the
    // undo puts the note back in the document.
    let preview = editor.undo_preview(moved).unwrap();
    assert_eq!(preview.locks, None);
    assert!(preview.locks_error.is_some(), "{preview:?}");
    let undone = editor.undo(&preview, "take the move back").unwrap();
    assert_eq!(source.last_transaction().unwrap(), undone);
    assert!(
        source
            .latest()
            .unwrap()
            .resolve("/plone/folder/note")
            .is_err()
    );
    assert_eq!(attribute(&at(source, DOC), "note"), note);
    // Each read waits at most 5 seconds for its reply, after the connect.
    assert!(
        start.elapsed() < Duration::from_secs(30),
        "{:?}",
        start.elapsed()
    );
    drop(silent);
}
