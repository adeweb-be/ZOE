//! Acceptance test of the admin calls `GET /admin/clients` and
//! `GET /admin/locks` (ADR 0062, section 12, and its amendments).
//!
//! `GET /admin/clients?storage=NAME` lists the registered connections of
//! the storage: the label or the address of each, whether it registered
//! read-only, and its open transaction with its state and its start.
//! `GET /admin/locks?storage=NAME` lists each oid that a transaction holds
//! a lock on after a vote that passed, with the connection that holds it,
//! the mode and the age of the lock. A reply holds no user, no
//! description and no pickle bytes. An unknown storage gives 404.
//!
//! `/admin/locks` reads the lock table of the core (ADR 0062, the second
//! amendment). So it lists a lock that the split merge keeps on an oid
//! that leaves the staging. A reply lists at most 10,000 locks, and gives
//! `truncated` and `count`.
//!
//! An admin read takes no lock that a vote, a finish or the hub takes. Of
//! the core, it takes the mutex of the lock table for a copy only. So the
//! calls answer while a vote waits for a lock, and a read that a test hook
//! holds in the middle of its walk of the table delays no commit. The
//! tests run the server in the process, so the hook can hold the read.
//! They wait on conditions, never on a guessed time.
//!
//! `zoe admin clients|locks --admin HOST:PORT [--storage-name NAME]`
//! calls the port and prints the JSON reply on stdout, as it comes. The
//! storage name is 1 by default. An error reply of the port, and a port
//! that does not answer, end the command with 1 and the message that the
//! other admin commands give.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::Output;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value as Json;
use zoe_core::{Oid, testing};
use zoe_pickle::btrees::new_bucket_state;
use zoe_pickle::python::{Heap, Value as PyValue};
use zoe_server::serve::{ServeOptions, Server, StorageOptions};

mod common;

use common::{
    Conn, Value, assert_exit, commit, fresh_dir, new_oids, p64, record, spawn_lock, u64_of, zoe,
};

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(60);

/// The texts that a transaction of the tests carries in its user, its
/// description, its extension and its pickles. No reply may hold them.
const USER: &[u8] = b"user-of-the-admin-test";
const DESCRIPTION: &[u8] = b"description-of-the-admin-test";
const EXTENSION: &str = "extension-of-the-admin-test";
const PICKLE: &[u8] = b"pickle-of-the-admin-test";

/// Start a server in the process with the storage `name` in `path`, an
/// admin port and a lock timeout that no test reaches. The start opens a
/// store, so it holds the mutex of the spawns.
fn start(name: &str, path: &Path) -> Server {
    let options = ServeOptions::with_storages([StorageOptions::new(name, path)])
        .admin_listen(SocketAddr::from(([127, 0, 0, 1], 0)))
        .lock_timeout(Duration::from_secs(600));
    let _spawn = spawn_lock();
    Server::start(options).unwrap()
}

/// Send `GET target` to the admin port. Return the status, the head and
/// the body of the reply.
fn get(admin: SocketAddr, target: &str) -> (u16, String, String) {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(
        stream,
        "GET {target} HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("no reply to GET {target}: {response:?}"));
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, head.to_owned(), body.to_owned())
}

/// Send `GET target` to the admin port, and return the JSON object of a
/// reply with the status 200, after a check of its content type and of
/// its text: no user, description, extension or pickle bytes.
fn read(admin: SocketAddr, target: &str) -> Json {
    let (status, head, body) = get(admin, target);
    assert_eq!(status, 200, "{target}: {head}\n{body}");
    assert!(
        head.lines()
            .any(|line| line.eq_ignore_ascii_case("content-type: application/json")),
        "{head}"
    );
    assert_private(&body);
    serde_json::from_str(&body).unwrap_or_else(|error| panic!("{error}: {body:?}"))
}

/// Check that `text` holds none of the texts of the transactions of the
/// tests, as text or as hex digits.
fn assert_private(text: &str) {
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    for secret in [USER, DESCRIPTION, EXTENSION.as_bytes(), PICKLE] {
        let plain = String::from_utf8(secret.to_vec()).unwrap();
        assert!(!text.contains(&plain), "the reply holds {plain:?}: {text}");
        assert!(
            !text.to_lowercase().contains(&hex(secret)),
            "the reply holds the bytes of {plain:?}: {text}"
        );
    }
}

/// Return the clients of the reply of `GET /admin/clients` for `storage`.
fn clients(admin: SocketAddr, storage: &str) -> Vec<Json> {
    let reply = read(admin, &format!("/admin/clients?storage={storage}"));
    reply["clients"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("{reply}"))
}

/// Return the locks of the reply of `GET /admin/locks` for `storage`.
fn locks(admin: SocketAddr, storage: &str) -> Vec<Json> {
    let reply = read(admin, &format!("/admin/locks?storage={storage}"));
    reply["locks"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("{reply}"))
}

/// Return the client of `clients` whose label or address is `name`.
fn client<'c>(clients: &'c [Json], name: &str) -> &'c Json {
    let mut found = clients.iter().filter(|client| client["client"] == name);
    let client = found
        .next()
        .unwrap_or_else(|| panic!("no client {name:?} in {clients:?}"));
    assert!(
        found.next().is_none(),
        "two clients {name:?} in {clients:?}"
    );
    client
}

/// Return the state of the open transaction of `client`, or `None`.
fn state(client: &Json) -> Option<&str> {
    match &client["transaction"] {
        Json::Null => None,
        transaction => Some(transaction["state"].as_str().unwrap()),
    }
}

/// Wait until `done` is true. Check it again after each pause of 10 ms,
/// for at most `WAIT`.
fn wait_until(what: &str, done: impl Fn() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < WAIT, "{what}: not within {WAIT:?}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// Return `n` in ZODB form.
fn repr(n: u64) -> String {
    let bytes = n.to_be_bytes();
    let first = bytes.iter().position(|&byte| byte != 0).unwrap_or(7);
    let digits: String = bytes[first..].iter().map(|b| format!("{b:02x}")).collect();
    format!("0x{digits}")
}

/// Open a connection to `addr`, register it with `storage` and give it
/// the label `label`. A call with a reply follows the label, so the label
/// holds when the call returns.
fn connect(addr: SocketAddr, storage: &str, label: &str) -> Conn {
    let mut conn = Conn::open(addr);
    conn.register(storage, false).unwrap();
    conn.send_async("set_client_label", vec![Value::from(label)]);
    conn.call("lastTransaction", vec![]).unwrap();
    conn
}

/// Begin the transaction `txn` with the user, the description and the
/// extension of the tests.
fn begin(conn: &mut Conn, txn: i64) {
    conn.send_async(
        "tpc_begin",
        vec![
            Value::from(txn),
            Value::Binary(USER.to_vec()),
            Value::Binary(DESCRIPTION.to_vec()),
            Value::Map(vec![(Value::from("note"), Value::from(EXTENSION))]),
            Value::Nil,
            Value::from(" "),
        ],
    );
}

/// Stage a record of the pickle of the tests for `oid` over `serial` in
/// the transaction `txn`.
fn store(conn: &mut Conn, txn: i64, oid: u64, serial: u64) {
    conn.send_async(
        "storea",
        vec![
            p64(oid),
            p64(serial),
            Value::Binary(record(PICKLE)),
            Value::from(txn),
        ],
    );
}

/// Commit a new object through `conn`. Return its oid and its serial.
fn create(conn: &mut Conn, txn: i64) -> (u64, u64) {
    let oid = new_oids(conn, 1)[0];
    begin(conn, txn);
    store(conn, txn, oid, 0);
    conn.call("vote", vec![Value::from(txn)]).unwrap();
    let tid = conn.call("tpc_finish", vec![Value::from(txn)]).unwrap();
    (oid, u64_of(&tid))
}

#[test]
fn the_clients_and_the_locks_of_three_clients_with_one_voted_transaction() {
    let dir = fresh_dir("admin-calls-lists");
    let server = start("1", &dir.join("store"));
    let admin = server.admin_addr().unwrap();

    // Before any connection, both lists are empty.
    assert!(clients(admin, "1").is_empty());
    assert!(locks(admin, "1").is_empty());

    let mut idle = connect(server.addr(), "1", "idle");
    let (current, serial) = create(&mut idle, 1);
    let mut open = connect(server.addr(), "1", "open");
    begin(&mut open, 1);
    let mut voted = connect(server.addr(), "1", "voted");
    let written = new_oids(&mut voted, 2);
    begin(&mut voted, 1);
    for &oid in &written {
        store(&mut voted, 1, oid, 0);
    }
    voted.send_async(
        "checkCurrentSerialInTransaction",
        vec![p64(current), p64(serial), Value::from(1)],
    );
    voted.call("vote", vec![Value::from(1)]).unwrap();
    // A call with a reply after `tpc_begin` shows that the begin ran.
    open.call("lastTransaction", vec![]).unwrap();

    let listed = clients(admin, "1");
    assert_eq!(listed.len(), 3, "{listed:?}");
    for entry in &listed {
        assert_eq!(entry["read_only"], false, "{entry}");
        assert!(entry["connection"].is_u64(), "{entry}");
        assert!(entry["address"].is_string(), "{entry}");
        assert!(entry["connected"].is_number(), "{entry}");
    }
    assert_eq!(state(client(&listed, "idle")), None);
    assert_eq!(state(client(&listed, "open")), Some("open"));
    let holder = client(&listed, "voted");
    assert_eq!(state(holder), Some("voted"));
    assert!(holder["transaction"]["since"].is_number(), "{holder}");
    assert!(
        holder["transaction"]["age"].as_f64().unwrap() >= 0.0,
        "{holder}"
    );
    let connections: Vec<u64> = listed
        .iter()
        .map(|entry| entry["connection"].as_u64().unwrap())
        .collect();
    assert!(
        connections
            .iter()
            .all(|id| connections.iter().filter(|other| *other == id).count() == 1),
        "{connections:?}"
    );

    // The locks of the voted transaction: an exclusive lock on each oid
    // that it wrote, and a shared lock on the oid that it read current, in
    // oid order, each with its holder.
    let held = locks(admin, "1");
    let mut expected: Vec<(String, &str)> = written
        .iter()
        .map(|&oid| (repr(oid), "exclusive"))
        .chain([(repr(current), "shared")])
        .collect();
    expected.sort_by_key(|(oid, _)| u64::from_str_radix(&oid[2..], 16).unwrap());
    let got: Vec<(String, &str)> = held
        .iter()
        .map(|lock| {
            (
                lock["oid"].as_str().unwrap().to_owned(),
                lock["mode"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(got, expected, "{held:?}");
    for lock in &held {
        assert_eq!(lock["client"], "voted", "{lock}");
        assert_eq!(lock["connection"], holder["connection"], "{lock}");
        assert!(lock["since"].is_number(), "{lock}");
        assert!(lock["age"].as_f64().unwrap() >= 0.0, "{lock}");
    }

    // After the finish, no lock is left, and the connection has no
    // transaction. The reply of the finish comes after the end.
    voted.call("tpc_finish", vec![Value::from(1)]).unwrap();
    assert!(locks(admin, "1").is_empty());
    assert_eq!(state(client(&clients(admin, "1"), "voted")), None);

    // An abort ends the open transaction too, and a closed connection
    // leaves the list.
    open.call("tpc_abort", vec![Value::from(1)]).unwrap();
    assert_eq!(state(client(&clients(admin, "1"), "open")), None);
    idle.drop_now();
    wait_until("the closed connection leaves the list", || {
        clients(admin, "1").len() == 2
    });
    drop((open, voted));
    server.stop();
}

#[test]
fn a_read_only_connection_shows_as_read_only() {
    let dir = fresh_dir("admin-calls-read-only");
    let server = start("1", &dir.join("store"));
    let admin = server.admin_addr().unwrap();
    let mut reader = Conn::open(server.addr());
    reader.register("1", true).unwrap();
    let listed = clients(admin, "1");
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0]["read_only"], true);
    // Without a label, the client is the address of the connection.
    assert_eq!(listed[0]["client"], listed[0]["address"]);
    drop(reader);
    server.stop();
}

#[test]
fn an_unknown_storage_gives_404_and_the_calls_follow_the_rule_of_the_admin_calls() {
    let dir = fresh_dir("admin-calls-rule");
    let server = start("1", &dir.join("store"));
    let admin = server.admin_addr().unwrap();
    for call in ["clients", "locks"] {
        let (status, _, body) = get(admin, &format!("/admin/{call}?storage=nothing"));
        assert_eq!(status, 404, "{body}");
        let reply: Json = serde_json::from_str(&body).unwrap();
        assert_eq!(reply["error"], "unknown_storage", "{reply}");
        assert!(reply["message"].is_string(), "{reply}");
        for target in [
            format!("/admin/{call}"),
            format!("/admin/{call}?storage=1&storage=1"),
            format!("/admin/{call}?storage=1&consumer=a"),
        ] {
            let (status, _, body) = get(admin, &target);
            assert_eq!(status, 400, "{target}: {body}");
            let reply: Json = serde_json::from_str(&body).unwrap();
            assert_eq!(reply["error"], "bad_request", "{reply}");
        }
        let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        write!(
            stream,
            "POST /admin/{call}?storage=1 HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 405 "), "{response}");
        assert!(
            response.lines().any(|line| line == "Allow: GET"),
            "{response}"
        );
    }
    server.stop();
}

#[test]
fn the_calls_answer_while_a_vote_waits_for_a_lock() {
    let dir = fresh_dir("admin-calls-wait");
    let server = start("1", &dir.join("store"));
    let admin = server.admin_addr().unwrap();
    let mut first = connect(server.addr(), "1", "first");
    let (oid, serial) = create(&mut first, 1);

    // The first client holds the lock of the object after its vote.
    begin(&mut first, 2);
    store(&mut first, 2, oid, serial);
    first.call("vote", vec![Value::from(2)]).unwrap();

    // The vote of the waiter waits for that lock.
    let mut waiter = connect(server.addr(), "1", "waiter");
    begin(&mut waiter, 1);
    store(&mut waiter, 1, oid, serial);
    let vote = waiter.send_call("vote", vec![Value::from(1)]);
    wait_until("the vote of the waiter runs", || {
        state(client(&clients(admin, "1"), "waiter")) == Some("voting")
    });

    // While the vote waits, both calls answer. The lock belongs to the
    // first client, and the waiter holds none.
    let held = locks(admin, "1");
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0]["oid"], repr(oid));
    assert_eq!(held[0]["client"], "first");
    assert_eq!(state(client(&clients(admin, "1"), "first")), Some("voted"));
    assert_eq!(
        state(client(&clients(admin, "1"), "waiter")),
        Some("voting")
    );

    // The finish of the first client lets the vote go on. The serial of
    // the waiter is stale now, so its vote lists the conflict for the
    // client to resolve, and its transaction holds the lock.
    first.call("tpc_finish", vec![Value::from(2)]).unwrap();
    let listed = waiter.reply_to(&vote).unwrap();
    assert_eq!(common::items(&listed).len(), 1, "{listed:?}");
    let held = locks(admin, "1");
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0]["client"], "waiter");
    waiter.call("tpc_abort", vec![Value::from(1)]).unwrap();
    assert!(locks(admin, "1").is_empty());
    server.stop();
}

/// A gate that the hook of the table reads of one storage waits at.
struct Gate {
    /// True while the gate holds the reads.
    closed: Mutex<bool>,
    opened: std::sync::Condvar,
}

#[test]
fn a_read_held_in_the_middle_of_its_walk_delays_no_commit() {
    const NAME: &str = "held";
    let dir = fresh_dir("admin-calls-held");
    let server = start(NAME, &dir.join("store"));
    let admin = server.admin_addr().unwrap();
    let mut writer = connect(server.addr(), NAME, "writer");
    let (oid, serial) = create(&mut writer, 1);

    // The hook holds each read of the table of the storage while the read
    // holds the table, until the test opens the gate. The reads of the
    // other tests of this binary pass.
    let gate = Arc::new(Gate {
        closed: Mutex::new(true),
        opened: std::sync::Condvar::new(),
    });
    let (entered, held) = mpsc::channel();
    let entered = Mutex::new(entered);
    let hook_gate = Arc::clone(&gate);
    zoe_server::table_hook(Some(Arc::new(move |storage: &str| {
        if storage != NAME {
            return;
        }
        let _ = entered.lock().unwrap().send(());
        let mut closed = hook_gate.closed.lock().unwrap();
        while *closed {
            closed = hook_gate.opened.wait(closed).unwrap();
        }
    })));
    let reader = thread::spawn(move || clients(admin, NAME));
    held.recv_timeout(WAIT)
        .expect("the read of the table reaches the hook");

    // While the read waits in the hook, a whole commit runs: begin, store,
    // vote and finish. Each reply comes within the read timeout of the
    // connection, or the call fails.
    begin(&mut writer, 2);
    store(&mut writer, 2, oid, serial);
    writer.call("vote", vec![Value::from(2)]).unwrap();
    let tid = writer.call("tpc_finish", vec![Value::from(2)]).unwrap();
    assert!(u64_of(&tid) > serial);
    assert!(!reader.is_finished(), "the read did not wait in the hook");

    *gate.closed.lock().unwrap() = false;
    gate.opened.notify_all();
    let listed = reader.join().unwrap();
    zoe_server::table_hook(None);
    assert!(
        listed.iter().any(|entry| entry["client"] == "writer"),
        "{listed:?}"
    );
    drop(writer);
    server.stop();
}

/// Return the text of a stream of a command.
fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Return the JSON object that `zoe admin` printed on stdout, after a
/// check of its text: no user, description, extension or pickle bytes.
fn printed(output: &Output) -> Json {
    let stdout = text(&output.stdout);
    assert_private(&stdout);
    serde_json::from_str(&stdout).unwrap_or_else(|error| panic!("{error}: {stdout:?}"))
}

#[test]
fn zoe_admin_clients_and_zoe_admin_locks_print_the_replies_of_the_port() {
    let dir = fresh_dir("admin-calls-command");
    let server = start("1", &dir.join("store"));
    let admin = server.admin_addr().unwrap();
    let address = admin.to_string();

    // Two connected clients: one without a transaction, and one with a
    // voted transaction that writes two oids and reads one oid current.
    let mut idle = connect(server.addr(), "1", "idle");
    let (current, serial) = create(&mut idle, 1);
    let mut voted = connect(server.addr(), "1", "voted");
    let written = new_oids(&mut voted, 2);
    begin(&mut voted, 1);
    for &oid in &written {
        store(&mut voted, 1, oid, 0);
    }
    voted.send_async(
        "checkCurrentSerialInTransaction",
        vec![p64(current), p64(serial), Value::from(1)],
    );
    voted.call("vote", vec![Value::from(1)]).unwrap();

    // `zoe admin clients` prints both connections. The storage name is 1
    // by default, and the twins give the options.
    let twins = [("ZOE_ADMIN", address.as_str()), ("ZOE_STORAGE_NAME", "1")];
    let mut holders = Vec::new();
    for (args, env) in [
        (
            vec![
                "admin",
                "clients",
                "--admin",
                &address,
                "--storage-name",
                "1",
            ],
            &[][..],
        ),
        (vec!["admin", "clients", "--admin", &address], &[][..]),
        (vec!["admin", "clients"], &twins[..]),
    ] {
        let what = args.join(" ");
        let output = zoe(&args, env);
        assert_exit(&output, 0, &what);
        assert!(output.stderr.is_empty(), "{what}: {}", text(&output.stderr));
        let reply = printed(&output);
        let listed = reply["clients"]
            .as_array()
            .unwrap_or_else(|| panic!("{what}: {reply}"));
        assert_eq!(listed.len(), 2, "{what}: {reply}");
        assert_eq!(state(client(listed, "idle")), None, "{what}");
        let holder = client(listed, "voted");
        assert_eq!(state(holder), Some("voted"), "{what}");
        holders.push(holder["connection"].clone());
    }
    assert!(holders.iter().all(|holder| *holder == holders[0]));

    // `zoe admin locks` prints the locks of the voted transaction: an
    // exclusive lock on each oid that it wrote, and a shared lock on the
    // oid that it read current, in oid order, each with its holder.
    let mut expected: Vec<(String, &str)> = written
        .iter()
        .map(|&oid| (repr(oid), "exclusive"))
        .chain([(repr(current), "shared")])
        .collect();
    expected.sort_by_key(|(oid, _)| u64::from_str_radix(&oid[2..], 16).unwrap());
    for (args, env) in [
        (
            vec!["admin", "locks", "--admin", &address, "--storage-name", "1"],
            &[][..],
        ),
        (vec!["admin", "locks"], &twins[..]),
    ] {
        let what = args.join(" ");
        let output = zoe(&args, env);
        assert_exit(&output, 0, &what);
        assert!(output.stderr.is_empty(), "{what}: {}", text(&output.stderr));
        let reply = printed(&output);
        let held = reply["locks"]
            .as_array()
            .unwrap_or_else(|| panic!("{what}: {reply}"));
        let got: Vec<(String, &str)> = held
            .iter()
            .map(|lock| {
                (
                    lock["oid"].as_str().unwrap().to_owned(),
                    lock["mode"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(got, expected, "{what}: {reply}");
        for lock in held {
            assert_eq!(lock["client"], "voted", "{what}: {lock}");
            assert_eq!(lock["connection"], holders[0], "{what}: {lock}");
        }
    }

    // After the finish, the reply of the port holds no time, and the
    // command prints it byte for byte.
    voted.call("tpc_finish", vec![Value::from(1)]).unwrap();
    let (status, _, body) = get(admin, "/admin/locks?storage=1");
    assert_eq!(status, 200, "{body}");
    let output = zoe(&["admin", "locks", "--admin", &address], &[]);
    assert_exit(&output, 0, "zoe admin locks after the finish");
    assert_eq!(text(&output.stdout), body);
    drop((idle, voted));
    server.stop();
}

#[test]
fn zoe_admin_clients_and_zoe_admin_locks_fail_as_the_other_admin_commands() {
    let dir = fresh_dir("admin-calls-command-errors");
    let server = start("1", &dir.join("store"));
    let admin = server.admin_addr().unwrap();
    let address = admin.to_string();

    // An unknown storage name ends the command with 1, and the message
    // names the status, the error and the message of the 404 of the port.
    for call in ["clients", "locks"] {
        let (status, _, body) = get(admin, &format!("/admin/{call}?storage=nothing"));
        assert_eq!(status, 404, "{body}");
        let reply: Json = serde_json::from_str(&body).unwrap();
        let output = zoe(
            &[
                "admin",
                call,
                "--admin",
                &address,
                "--storage-name",
                "nothing",
            ],
            &[],
        );
        assert_exit(
            &output,
            1,
            &format!("zoe admin {call} of an unknown storage"),
        );
        assert!(output.stdout.is_empty(), "{}", text(&output.stdout));
        assert_eq!(
            text(&output.stderr),
            format!(
                "zoe admin: the server refused the call with 404 unknown_storage: {}\n",
                reply["message"].as_str().unwrap()
            )
        );
    }

    // A port that does not answer ends the command with 1, and with the
    // message of a failed connect, as it ends `zoe admin resume`.
    server.stop();
    let resume = zoe(&["admin", "resume", "--admin", &address], &[]);
    assert_exit(
        &resume,
        1,
        "zoe admin resume on a port that does not answer",
    );
    let failed = text(&resume.stderr);
    assert!(
        failed.starts_with(&format!("zoe admin: the admin port {address}: ")),
        "{failed}"
    );
    for call in ["clients", "locks"] {
        let output = zoe(&["admin", call, "--admin", &address], &[]);
        assert_exit(
            &output,
            1,
            &format!("zoe admin {call} on a port that does not answer"),
        );
        assert!(output.stdout.is_empty(), "{}", text(&output.stdout));
        assert_eq!(text(&output.stderr), failed);
    }
}

/// The most locks that a reply of `/admin/locks` lists.
const MAX_LOCKS: usize = 10_000;

/// Return the reply of `GET /admin/locks` for `storage`, after a check of
/// its bound: `truncated` and `count` are there, and `count` is the number
/// of the locks when the reply is not cut.
fn lock_reply(admin: SocketAddr, storage: &str) -> Json {
    let reply = read(admin, &format!("/admin/locks?storage={storage}"));
    let listed = reply["locks"]
        .as_array()
        .unwrap_or_else(|| panic!("{reply}"));
    let count = reply["count"].as_u64().unwrap_or_else(|| panic!("{reply}"));
    match reply["truncated"].as_bool() {
        Some(false) => assert_eq!(listed.len() as u64, count, "{reply}"),
        Some(true) => assert_eq!(listed.len(), MAX_LOCKS, "{reply}"),
        None => panic!("no truncated in {reply}"),
    }
    reply
}

/// Return the oid and the mode of each lock of `reply`.
fn modes(reply: &Json) -> Vec<(String, String)> {
    reply["locks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|lock| {
            (
                lock["oid"].as_str().unwrap().to_owned(),
                lock["mode"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// Open a connection as `connect` does, for a client that declares the
/// extension `server_writes`: its vote may write records that it did not
/// store (ADR 0049).
fn connect_writing(addr: SocketAddr, storage: &str, label: &str) -> Conn {
    let mut conn = Conn::open(addr);
    conn.call(
        "register",
        vec![
            Value::from(storage),
            Value::Boolean(false),
            Value::Array(vec![Value::from("server_writes")]),
        ],
    )
    .unwrap();
    conn.send_async("set_client_label", vec![Value::from(label)]);
    conn.call("lastTransaction", vec![]).unwrap();
    conn
}

/// The module of the tree of the split merge.
const MODULE: &str = "BTrees.IIBTree";

/// Return a persistent reference to the bucket `oid`.
fn reference(heap: &mut Heap, oid: u64) -> PyValue {
    let bytes = heap.new_bytes(&oid.to_be_bytes());
    let class = heap.new_class(MODULE, "IIBucket");
    let data = heap.new_tuple(vec![bytes, class]);
    heap.new_reference(data).unwrap()
}

/// Return the record of a bucket of `keys`, each with the value 1, and its
/// next bucket.
fn bucket(keys: &[i128], next: Option<u64>) -> Vec<u8> {
    let mut heap = Heap::with_instances();
    let class = heap.new_class(MODULE, "IIBucket");
    let items = keys
        .iter()
        .flat_map(|&key| [PyValue::Int(key), PyValue::Int(1)])
        .collect();
    let next = next.map(|oid| reference(&mut heap, oid));
    let state = new_bucket_state(&mut heap, items, next);
    testing::record(&heap, class, state)
}

/// Return the record of a node whose children are buckets: its first
/// child, then each separator and its child.
fn node(first: u64, children: &[(i128, u64)]) -> Vec<u8> {
    let mut heap = Heap::with_instances();
    let class = heap.new_class(MODULE, "IIBTree");
    let mut items = vec![reference(&mut heap, first)];
    for &(separator, oid) in children {
        items.push(PyValue::Int(separator));
        items.push(reference(&mut heap, oid));
    }
    let children = heap.new_tuple(items);
    let first = reference(&mut heap, first);
    let state = heap.new_tuple(vec![children, first]);
    testing::record(&heap, class, state)
}

/// Return the record of a merge policy that turns the split merge on.
fn policy() -> Vec<u8> {
    let mut heap = Heap::new();
    let class = heap.new_class("zoe.policy", "MergePolicy");
    let classes = heap.new_dict(Vec::new());
    let items = vec![
        (heap.new_str("version"), PyValue::Int(1)),
        (heap.new_str("classes"), classes),
        (heap.new_str("split_merges"), heap.new_str("on")),
    ];
    let state = heap.new_dict(items);
    testing::record(&heap, class, state)
}

/// Return the writes of a split of the bucket `anchor` of a tree of two
/// buckets, `first` and `anchor`, under `root`: `anchor` keeps `left`, and
/// the new bucket `new` gets `right`. The transaction read them at `tid`.
fn split_writes(
    (root, first, anchor): (u64, u64, u64),
    tid: u64,
    new: u64,
    left: &[i128],
    right: &[i128],
) -> Vec<(u64, u64, Vec<u8>)> {
    vec![
        (root, tid, node(first, &[(40, anchor), (right[0], new)])),
        (anchor, tid, bucket(left, Some(new))),
        (new, 0, bucket(right, None)),
    ]
}

#[test]
fn a_lock_that_the_split_merge_keeps_on_an_oid_that_leaves_the_staging_is_in_the_reply() {
    let dir = fresh_dir("admin-calls-split-merge");
    let server = start("1", &dir.join("store"));
    let admin = server.admin_addr().unwrap();
    let mut split = connect_writing(server.addr(), "1", "split");
    let mut other = connect(server.addr(), "1", "other");

    // The merge policy, the root of ZODB that names it, and a tree of two
    // buckets, [10, 20, 30] and [40, 50, 60].
    let oids: Vec<u64> = new_oids(&mut split, 10)
        .into_iter()
        .filter(|&oid| oid != 0)
        .collect();
    let [policy_oid, root, first, second, x, y] = oids[..6] else {
        panic!("{oids:?}");
    };
    commit(&mut split, 1, &[(policy_oid, 0, policy())]).unwrap();
    commit(&mut split, 2, &[(0, 0, testing::root(Oid(policy_oid)))]).unwrap();
    let tid = commit(
        &mut split,
        3,
        &[
            (root, 0, node(first, &[(40, second)])),
            (first, 0, bucket(&[10, 20, 30], Some(second))),
            (second, 0, bucket(&[40, 50, 60], None)),
        ],
    )
    .unwrap();
    let tree = (root, first, second);

    // The other side splits the second bucket into [40, 50] and Y.
    commit(
        &mut other,
        1,
        &split_writes(tree, tid, y, &[40, 50], &[60, 70]),
    )
    .unwrap();

    // The transaction splits it into [40, 45] and X. The vote merges with
    // rule 3 of ADR 0049: it resolves the node and X without a record, so
    // they leave the staging and keep their locks, and it locks Y and
    // writes it.
    begin(&mut split, 4);
    for (oid, serial, data) in split_writes(tree, tid, x, &[40, 45], &[50, 60]) {
        split.send_async(
            "storea",
            vec![p64(oid), p64(serial), Value::Binary(data), Value::from(4)],
        );
    }
    split.call("vote", vec![Value::from(4)]).unwrap();

    // The reply lists the four exclusive locks of the transaction: the
    // node and X, which left the staging, the bucket and Y.
    let listed = clients(admin, "1");
    let holder = client(&listed, "split");
    assert_eq!(state(holder), Some("voted"));
    let reply = lock_reply(admin, "1");
    let mut locked = [root, second, x, y];
    locked.sort_unstable();
    let expected: Vec<(String, String)> = locked
        .iter()
        .map(|&oid| (repr(oid), "exclusive".to_owned()))
        .collect();
    assert_eq!(modes(&reply), expected, "{reply}");
    assert_eq!(reply["truncated"], false, "{reply}");
    assert_eq!(reply["count"], 4, "{reply}");
    for lock in reply["locks"].as_array().unwrap() {
        assert_eq!(lock["client"], "split", "{lock}");
        assert_eq!(lock["connection"], holder["connection"], "{lock}");
    }

    // The finish releases the locks.
    split.call("tpc_finish", vec![Value::from(4)]).unwrap();
    let reply = lock_reply(admin, "1");
    assert_eq!(reply["locks"], Json::Array(Vec::new()), "{reply}");
    assert_eq!(reply["count"], 0, "{reply}");
    drop((split, other));
    server.stop();
}

#[test]
fn a_voted_transaction_with_more_locks_than_the_bound_gives_the_first_ones_and_the_count() {
    let dir = fresh_dir("admin-calls-bound");
    let server = start("1", &dir.join("store"));
    let admin = server.admin_addr().unwrap();
    let mut voted = connect(server.addr(), "1", "large");

    // One transaction writes 50 oids more than the bound.
    let total = MAX_LOCKS + 50;
    let mut written = Vec::new();
    while written.len() < total {
        written.extend(new_oids(&mut voted, 100));
    }
    written.truncate(total);
    begin(&mut voted, 1);
    for &oid in &written {
        store(&mut voted, 1, oid, 0);
    }
    voted.call("vote", vec![Value::from(1)]).unwrap();

    // The reply lists the first locks in oid order, up to the bound, and
    // counts them all.
    let reply = lock_reply(admin, "1");
    assert_eq!(reply["truncated"], true);
    assert_eq!(reply["count"], total as u64);
    written.sort_unstable();
    let expected: Vec<(String, String)> = written[..MAX_LOCKS]
        .iter()
        .map(|&oid| (repr(oid), "exclusive".to_owned()))
        .collect();
    assert_eq!(modes(&reply), expected);
    for lock in reply["locks"].as_array().unwrap() {
        assert_eq!(lock["client"], "large", "{lock}");
    }
    let (_, _, body) = get(admin, "/admin/locks?storage=1");
    assert!(body.len() < 10_000_000, "{} bytes", body.len());

    // After the finish, the reply is empty and not cut.
    voted.call("tpc_finish", vec![Value::from(1)]).unwrap();
    let reply = lock_reply(admin, "1");
    assert_eq!(reply["truncated"], false, "{reply}");
    assert_eq!(reply["count"], 0, "{reply}");
    drop(voted);
    server.stop();
}
