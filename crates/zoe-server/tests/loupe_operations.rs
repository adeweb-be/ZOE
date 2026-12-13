//! Acceptance test of the operations screen of Loupe on a server
//! ("Operations tools in Loupe", server mode).
//!
//! Connected to `zoe serve` with the address of its admin port, Loupe
//! reads the connected clients and the lock table of the storage through
//! `GET /admin/clients` and `GET /admin/locks`, and gives the same lists as
//! the admin port. A read-write connection packs the store through the
//! ZEO call `pack`, and drains and resumes the storage through the admin
//! port, in expert mode and with the word of the operation typed by the
//! operator. Loupe checks a read-only connection itself, before it sends
//! anything: the server lets a connection that registered read-only by
//! its own choice pack. The dry run of an edit names each transaction that
//! holds a lock on the object.
//!
//! The case `holder_of_the_end_to_end_test` is the other client of
//! `apps/loupe/tests/e2e/operations_server.spec.ts`. Without the variable
//! `ZOE_LOUPE_HOLDER`, it does nothing.
//!
//! The store is the fixture of the zoe-loupe tests, a small site with the
//! shapes of a Plone site.

mod common;

use std::io::{BufRead, Read, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::time::Duration;

use serde_json::Value as Json;
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::admin::{self, Admin, Maintenance};
use zoe_loupe::operations::Write;
use zoe_loupe::{Edit, Editor, Error, Server, Settings, Source, Typed};

use common::{Conn, Server as Serve, Value, fresh_dir, load, p64, s, spawn_lock};

/// The fixture of the zoe-loupe tests: the transactions of a small site,
/// which `fixture/generate.py` of zoe-loupe wrote with ZODB.
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../zoe-loupe/tests/fixture/records.txt"
);

/// The path of the object that the tests edit and lock.
const DOC: &str = "/plone/folder/doc";

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(60);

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

/// Connect Loupe to `server`, read-only when `read_only` is true, with
/// the admin address `admin`.
fn loupe(server: &Serve, admin: SocketAddr, read_only: bool) -> Server {
    let mut settings = Settings::new(server.addr.to_string());
    settings.read_only = read_only;
    Server::connect(&settings)
        .unwrap()
        .with_admin(Admin::new(admin.to_string(), "1"))
}

/// Send `GET target` to the admin port. Return the status and the body.
fn get(admin: SocketAddr, target: &str) -> (u16, String) {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(
        stream,
        "GET {target} HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

/// Return the JSON reply of `GET target`, which must give 200.
fn json(admin: SocketAddr, target: &str) -> Json {
    let (status, body) = get(admin, target);
    assert_eq!(status, 200, "{target}: {body}");
    serde_json::from_str(&body).unwrap()
}

/// Open a connection with the label `label`, and vote a transaction that
/// stores the current record of `oid` again, so it holds the lock of
/// `oid` until it ends.
fn hold(addr: SocketAddr, label: &str, oid: Oid) -> Conn {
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
    conn.send_async(
        "storea",
        vec![p64(oid.0), p64(serial), Value::Binary(data), Value::from(1)],
    );
    conn.call("vote", vec![Value::from(1)]).unwrap();
    conn
}

/// The oid of the object at `path`.
fn oid_at(source: &dyn Source, path: &str) -> (Oid, Tid) {
    let found = source.latest().unwrap().resolve(path).unwrap();
    (found.oid, found.serial)
}

fn set_title(title: &str) -> Edit {
    Edit::Set {
        at: "/title".into(),
        value: Typed::Str(title.into()),
    }
}

#[test]
fn loupe_gives_the_lists_of_the_admin_port() {
    let (_dir, server, admin) = serve("loupe-operations-lists");
    let loupe = loupe(&server, admin, false);
    let (doc, _) = oid_at(&loupe, DOC);
    let holder = hold(server.addr, "holder", doc);
    let reads = Admin::new(admin.to_string(), "1");

    // The clients: Loupe with its label, and the holder with its voted
    // transaction. Each field of Loupe equals the field of the reply,
    // except the age, which grows between two calls.
    let clients = reads.clients().unwrap();
    let raw = json(admin, "/admin/clients?storage=1");
    let raw = raw["clients"].as_array().unwrap();
    assert_eq!(clients.len(), 2, "{clients:?}");
    assert_eq!(raw.len(), 2, "{raw:?}");
    for (client, raw) in clients.iter().zip(raw) {
        assert_eq!(Json::from(client.connection), raw["connection"]);
        assert_eq!(Json::from(client.client.as_str()), raw["client"]);
        assert_eq!(
            client.address.as_deref().map(Json::from),
            raw["address"].as_str().map(Json::from)
        );
        assert_eq!(Json::from(client.read_only), raw["read_only"]);
        assert_eq!(Json::from(client.connected), raw["connected"]);
        match &client.transaction {
            None => assert!(raw["transaction"].is_null(), "{raw}"),
            Some(transaction) => {
                assert_eq!(
                    Json::from(transaction.state.as_str()),
                    raw["transaction"]["state"]
                );
                assert_eq!(Json::from(transaction.since), raw["transaction"]["since"]);
            }
        }
    }
    let by_name = |name: &str| clients.iter().find(|client| client.client == name).unwrap();
    assert!(by_name("loupe").transaction.is_none());
    assert_eq!(
        by_name("holder").transaction.as_ref().unwrap().state,
        "voted"
    );

    // The locks: the oid of the document, held by the holder.
    let locks = reads.locks().unwrap();
    let raw = json(admin, "/admin/locks?storage=1");
    let raw = raw["locks"].as_array().unwrap();
    assert_eq!(locks.len(), raw.len(), "{locks:?} {raw:?}");
    for (lock, raw) in locks.iter().zip(raw) {
        assert_eq!(Json::from(lock.oid.repr()), raw["oid"]);
        assert_eq!(Json::from(lock.mode.as_str()), raw["mode"]);
        assert_eq!(Json::from(lock.connection), raw["connection"]);
        assert_eq!(Json::from(lock.client.as_str()), raw["client"]);
        assert_eq!(Json::from(lock.since), raw["since"]);
    }
    assert_eq!(locks.len(), 1, "{locks:?}");
    assert_eq!(locks[0].oid, doc);
    assert_eq!(locks[0].client, "holder");
    assert_eq!(locks[0].connection, by_name("holder").connection);

    // The state of the maintenance mode, from `/readyz`.
    assert_eq!(reads.maintenance().unwrap(), Maintenance::Serving);

    // An unknown storage is an error of the server.
    let unknown = Admin::new(admin.to_string(), "nothing").clients();
    assert!(matches!(unknown, Err(Error::Server { .. })), "{unknown:?}");
    drop(holder);
}

/// Tell if the server still has the record of `oid` at `serial`.
fn has_revision(conn: &mut Conn, oid: Oid, serial: Tid) -> bool {
    conn.call("loadSerial", vec![p64(oid.0), p64(serial.0)])
        .is_ok()
}

#[test]
fn a_pack_through_a_read_write_connection_packs_and_a_read_only_connection_is_refused() {
    let (_dir, server, admin) = serve("loupe-operations-pack");
    let reader = loupe(&server, admin, true);
    assert!(reader.read_only());
    let (doc, old) = oid_at(&reader, DOC);

    // A new revision of the document makes the old one packable.
    let mut other = hold(server.addr, "other", doc);
    other.call("tpc_finish", vec![Value::from(1)]).unwrap();
    assert!(has_revision(&mut other, doc, old));

    // A read-only connection refuses the pack before it sends anything:
    // the server would pack for it. The store keeps the old revision.
    let refused = admin::pack(&reader, Write::Pack.word(), 0.0);
    assert!(matches!(refused, Err(Error::ReadOnly)), "{refused:?}");
    assert!(has_revision(&mut other, doc, old));

    // A read-write connection needs expert mode, then the word.
    let writer = loupe(&server, admin, false);
    let refused = admin::pack(&writer, Write::Pack.word(), 0.0);
    assert!(matches!(refused, Err(Error::NotExpert)), "{refused:?}");
    writer.set_expert(true).unwrap();
    let refused = admin::pack(&writer, "packed", 0.0);
    assert!(
        matches!(refused, Err(Error::NotConfirmed { word: "pack" })),
        "{refused:?}"
    );
    assert!(has_revision(&mut other, doc, old));

    // The pack at a time 1 day ago keeps the old revision: the new one is
    // later. The pack at the last tid removes it.
    admin::pack(&writer, Write::Pack.word(), 1.0).unwrap();
    assert!(has_revision(&mut other, doc, old));
    admin::pack(&writer, Write::Pack.word(), 0.0).unwrap();
    assert!(!has_revision(&mut other, doc, old));
    let source: &dyn Source = &writer;
    assert_eq!(source.history(doc).unwrap().len(), 1);
}

#[test]
fn a_drain_and_a_resume_through_loupe_change_the_state_of_readyz() {
    let (_dir, server, admin) = serve("loupe-operations-drain");
    let reads = Admin::new(admin.to_string(), "1");
    assert_eq!(get(admin, "/readyz"), (200, "1: ready\n".to_owned()));

    // Without expert mode, with another word, and on a read-only
    // connection, the call is refused and the storage serves.
    let reader = loupe(&server, admin, true);
    let refused = admin::drain(&reader, &reads, Write::Drain.word());
    assert!(matches!(refused, Err(Error::ReadOnly)), "{refused:?}");
    let writer = loupe(&server, admin, false);
    let refused = admin::drain(&writer, &reads, Write::Drain.word());
    assert!(matches!(refused, Err(Error::NotExpert)), "{refused:?}");
    writer.set_expert(true).unwrap();
    let refused = admin::drain(&writer, &reads, "drained");
    assert!(
        matches!(refused, Err(Error::NotConfirmed { word: "drain" })),
        "{refused:?}"
    );
    assert_eq!(get(admin, "/readyz"), (200, "1: ready\n".to_owned()));
    assert_eq!(reads.maintenance().unwrap(), Maintenance::Serving);

    // The drain gives the report of the storage, and `/readyz` shows it.
    let report = admin::drain(&writer, &reads, Write::Drain.word()).unwrap();
    assert_eq!(report["storages"][0]["storage"], "1", "{report}");
    assert_eq!(report["storages"][0]["state"], "drained", "{report}");
    assert_eq!(get(admin, "/readyz"), (503, "1: drained\n".to_owned()));
    assert_eq!(reads.maintenance().unwrap(), Maintenance::Drained);

    // The drain closed the connection of Loupe, but its settings and its
    // expert mode stay for the resume. The resume needs its word too.
    let refused = admin::resume(&writer, &reads, "drain");
    assert!(
        matches!(refused, Err(Error::NotConfirmed { word: "resume" })),
        "{refused:?}"
    );
    let refused = admin::resume(&reader, &reads, Write::Resume.word());
    assert!(matches!(refused, Err(Error::ReadOnly)), "{refused:?}");
    assert_eq!(get(admin, "/readyz"), (503, "1: drained\n".to_owned()));
    let resumed = admin::resume(&writer, &reads, Write::Resume.word()).unwrap();
    assert_eq!(resumed["storages"][0]["state"], "serving", "{resumed}");
    assert_eq!(get(admin, "/readyz"), (200, "1: ready\n".to_owned()));
    assert_eq!(reads.maintenance().unwrap(), Maintenance::Serving);

    // A new connection serves again.
    let again = loupe(&server, admin, false);
    let source: &dyn Source = &again;
    assert!(source.last_transaction().is_ok());
}

#[test]
fn the_dry_run_names_the_transaction_that_holds_a_lock_on_the_object() {
    let (_dir, server, admin) = serve("loupe-operations-dry-run");
    let connection = loupe(&server, admin, false);
    let editor: &dyn Editor = &connection;
    let (doc, serial) = oid_at(&connection, DOC);
    editor.set_expert(true).unwrap();
    let draft = editor
        .update(doc, serial, &[set_title("Doc, locked")])
        .unwrap();

    // No other transaction holds a lock: the list is empty.
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(
        dry.locks.as_deref().map(<[_]>::len),
        Some(0),
        "{:?}",
        dry.locks
    );

    // Another client votes a change of the object: the dry run names its
    // transaction.
    let mut holder = hold(server.addr, "holder", doc);
    let dry = editor.dry_run(&draft, None).unwrap();
    let locks = dry.locks.expect("the dry run reads the lock table");
    assert_eq!(locks.len(), 1, "{locks:?}");
    assert_eq!(locks[0].oid, doc);
    assert_eq!(locks[0].client, "holder");
    assert_eq!(locks[0].mode, "exclusive");
    let clients = Admin::new(admin.to_string(), "1").clients().unwrap();
    let held_by = clients
        .iter()
        .find(|client| client.client == "holder")
        .unwrap();
    assert_eq!(locks[0].connection, held_by.connection);

    // After its abort, the list is empty again.
    holder.call("tpc_abort", vec![Value::from(1)]).unwrap();
    let dry = editor.dry_run(&draft, None).unwrap();
    assert_eq!(
        dry.locks.as_deref().map(<[_]>::len),
        Some(0),
        "{:?}",
        dry.locks
    );

    // A connection without the admin address reads no lock table.
    let bare_connection = Server::connect(&Settings::new(server.addr.to_string())).unwrap();
    let bare: &dyn Editor = &bare_connection;
    bare.set_expert(true).unwrap();
    let draft = bare.update(doc, serial, &[set_title("Doc, bare")]).unwrap();
    assert!(bare.dry_run(&draft, None).unwrap().locks.is_none());
}

/// The other client of the end-to-end test of the operations screen on a
/// server. With `ZOE_LOUPE_HOLDER` set to the address of a server and
/// `ZOE_LOUPE_HOLDER_OID` to an oid in ZODB form, it connects with the
/// label `holder`, votes a transaction that stores the current record of
/// the oid again, and writes the line `voted` to stdout. It holds the lock
/// until a line or the end of stdin, then aborts, and writes `ended`.
/// Without the variables, it does nothing.
#[test]
fn holder_of_the_end_to_end_test() {
    let Ok(address) = std::env::var("ZOE_LOUPE_HOLDER") else {
        return;
    };
    let oid = std::env::var("ZOE_LOUPE_HOLDER_OID").unwrap();
    let oid = zoe_loupe::parse_oid(&oid).unwrap();
    let mut conn = hold(address.parse().unwrap(), "holder", oid);
    let mut stdout = std::io::stdout();
    writeln!(stdout, "voted").unwrap();
    stdout.flush().unwrap();
    let mut line = String::new();
    let _ = std::io::stdin().lock().read_line(&mut line);
    conn.call("tpc_abort", vec![Value::from(1)]).unwrap();
    writeln!(stdout, "ended").unwrap();
    stdout.flush().unwrap();
}
