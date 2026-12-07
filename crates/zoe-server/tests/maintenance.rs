//! Acceptance test of the maintenance mode (F27): `POST /admin/drain` and
//! `POST /admin/resume` on the admin port of `zoe serve`, and `zoe admin`.
//!
//! A drain puts a storage into maintenance mode. From the drain on, a
//! `tpc_begin` on that storage fails and a `register` is refused. A
//! transaction whose vote passed finishes and gets its reply. Then each
//! connection of the storage closes as at a stop: its last frame, then a
//! FIN, never a reset. The drain returns when the storage is quiet, with a
//! report: the connections that it closed, the transactions that finished
//! and that aborted, and the last tid. `/readyz` gives 503 with the line of
//! the storage, `/healthz` and `/metrics` answer, and the other storages
//! keep serving. A drained storage keeps its store open and its lock held.
//! A drain of a drained storage gives the same report. A resume ends the
//! mode.
//!
//! `zoe admin drain|resume --admin HOST:PORT [--storage-name NAME]
//! [--timeout SECONDS]` calls the port and prints the reply. Without a
//! storage name, the call acts on every storage.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};

mod common;

use common::{
    Conn, Fault, Server, Value, assert_exit, begin, commit, fresh_dir, load, new_oids, p64, record,
    s, u64_of, zoe,
};

/// The class of the error of a `tpc_begin` and of a `register` that a
/// drain refuses: the class of the error that a stop gives.
const STORAGE_ERROR: &str = "ZODB.POSException.StorageError";

/// The writers that commit while the storage drains.
const WRITERS: usize = 4;

/// The longest time that a test waits for a state or a reply.
const WAIT: Duration = Duration::from_secs(60);

/// The shutdown timeout of the servers of the tests, in seconds: the
/// default timeout of a drain.
const SHUTDOWN_TIMEOUT: u64 = 20;

/// Start `zoe serve` with the storage `1` in `dir/one`, the storage
/// `other` in `dir/other`, an admin port and the shutdown timeout
/// `shutdown_timeout`.
fn serve(dir: &Path, shutdown_timeout: u64) -> Server {
    let other = format!("other={}", s(&dir.join("other")));
    Server::start(
        &[
            "--path",
            s(&dir.join("one")),
            "--storage",
            &other,
            "--admin-listen",
            "127.0.0.1:0",
            "--shutdown-timeout",
            &shutdown_timeout.to_string(),
        ],
        &[],
    )
}

/// The admin address of `server`.
fn admin(server: &Server) -> SocketAddr {
    server.admin.expect("the server has an admin port")
}

/// Send a request without a body to the admin port, and return the
/// status, the head and the body of the reply, or `None` when the
/// connection ends without a reply.
fn try_http(admin: SocketAddr, method: &str, target: &str) -> Option<(u16, String, String)> {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(
        stream,
        "{method} {target} HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let (head, body) = response.split_once("\r\n\r\n")?;
    let status = head.split_whitespace().nth(1)?.parse().ok()?;
    Some((status, head.to_owned(), body.to_owned()))
}

/// Send a request without a body to the admin port, and return the status
/// and the body of the reply.
fn http(admin: SocketAddr, method: &str, target: &str) -> (u16, String) {
    let (status, _, body) =
        try_http(admin, method, target).unwrap_or_else(|| panic!("no reply to {method} {target}"));
    (status, body)
}

fn get(admin: SocketAddr, path: &str) -> (u16, String) {
    http(admin, "GET", path)
}

/// Send a call to the admin port. Return the status and the JSON object of
/// the reply, after a check of its content type.
fn post(admin: SocketAddr, target: &str) -> (u16, Json) {
    let (status, head, body) =
        try_http(admin, "POST", target).unwrap_or_else(|| panic!("no reply to POST {target}"));
    assert!(
        head.lines()
            .any(|line| line.eq_ignore_ascii_case("content-type: application/json")),
        "{head}"
    );
    let json = serde_json::from_str(&body).unwrap_or_else(|error| panic!("{error}: {body:?}"));
    (status, json)
}

/// Return the value of the gauge `name` of the storage `storage` in the
/// text of `/metrics`.
fn gauge(metrics: &str, name: &str, storage: &str) -> Option<f64> {
    let prefix = format!("{name}{{storage=\"{storage}\"}} ");
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .map(|value| value.parse().unwrap())
}

/// Wait until `/readyz` holds the line `line`. Return its status and its
/// body.
fn wait_for_line(admin: SocketAddr, line: &str) -> (u16, String) {
    let started = Instant::now();
    loop {
        let (status, body) = get(admin, "/readyz");
        if body.lines().any(|l| l == line) {
            return (status, body);
        }
        assert!(started.elapsed() < WAIT, "no line {line:?} in {body:?}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// Wait until `done` is true.
fn wait_until(what: &str, done: impl Fn() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < WAIT, "{what}: not within {WAIT:?}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// Return `n` in ZODB form: `0x`, then the hex digits of its big-endian
/// bytes without the leading zero bytes, at least one byte.
fn repr(n: u64) -> String {
    let bytes = n.to_be_bytes();
    let first = bytes.iter().position(|&byte| byte != 0).unwrap_or(7);
    let digits: String = bytes[first..]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("0x{digits}")
}

/// Read an id in ZODB form, and check that it has that form.
fn id_of(text: &str) -> u64 {
    let hex = text
        .strip_prefix("0x")
        .unwrap_or_else(|| panic!("not an id in ZODB form: {text:?}"));
    let id = u64::from_str_radix(hex, 16).unwrap();
    assert_eq!(text, repr(id), "not an id in ZODB form");
    id
}

/// Read the messages of `conn` until its end. Return how it ended:
/// `UnexpectedEof` after a FIN, `ConnectionReset` after a reset.
fn end_of(conn: &mut Conn) -> io::ErrorKind {
    loop {
        if let Err(error) = conn.recv() {
            return error.kind();
        }
    }
}

/// Stage a record of `value` for `oid` in the transaction `txn` of `conn`,
/// and vote. Return the reply of the vote.
fn vote(conn: &mut Conn, txn: i64, oid: u64, value: &[u8]) -> Result<Value, Fault> {
    begin(conn, txn);
    conn.send_async(
        "storea",
        vec![
            p64(oid),
            p64(0),
            Value::Binary(record(value)),
            Value::from(txn),
        ],
    );
    conn.call("vote", vec![Value::from(txn)])
}

/// What a writer saw.
struct Written {
    /// Each commit that the server acknowledged: its oid, its value and
    /// its tid.
    acknowledged: Vec<(u64, Vec<u8>, u64)>,
    /// The error of the vote that the drain refused.
    refusal: Fault,
    /// How the connection ended.
    end: io::ErrorKind,
}

/// Commit on the storage `1` of `addr` until the drain refuses a vote.
/// Each `tpc_finish` follows a vote that passed, and must get its reply.
/// After the refusal, send nothing more, tell `refused`, and read until
/// the end of the connection.
fn write_until_refused(
    addr: SocketAddr,
    writer: usize,
    commits: &AtomicUsize,
    refused: &mpsc::Sender<()>,
) -> Written {
    let mut conn = Conn::open(addr);
    conn.register("1", false).unwrap();
    let mut acknowledged = Vec::new();
    let mut txn = 0;
    let refusal = loop {
        txn += 1;
        let oid = new_oids(&mut conn, 1)[0];
        let value = format!("writer {writer} commit {txn}").into_bytes();
        if let Err(fault) = vote(&mut conn, txn, oid, &value) {
            break fault;
        }
        let tid = conn
            .call("tpc_finish", vec![Value::from(txn)])
            .unwrap_or_else(|fault| panic!("the finish of a vote that passed fails: {fault:?}"));
        acknowledged.push((oid, value, u64_of(&tid)));
        commits.fetch_add(1, Ordering::Relaxed);
    };
    refused.send(()).unwrap();
    let end = end_of(&mut conn);
    Written {
        acknowledged,
        refusal,
        end,
    }
}

#[test]
fn a_drain_under_writers_finishes_each_voted_transaction_closes_each_client_cleanly_and_reports() {
    let dir = fresh_dir("drain");
    let server = serve(&dir, SHUTDOWN_TIMEOUT);
    let admin = admin(&server);
    assert_eq!(
        get(admin, "/readyz"),
        (200, "1: ready\nother: ready\n".to_owned())
    );

    // Writers commit on the storage 1.
    let commits = Arc::new(AtomicUsize::new(0));
    let (refused, refusals) = mpsc::channel();
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let (addr, commits, refused) = (server.addr, Arc::clone(&commits), refused.clone());
            thread::spawn(move || write_until_refused(addr, writer, &commits, &refused))
        })
        .collect();
    // A client whose transaction voted and waits for its finish, and a
    // client without a transaction.
    let mut held = server.client("1");
    let mut idle = server.client("1");
    let held_oid = new_oids(&mut held, 1)[0];
    vote(&mut held, 1, held_oid, b"held").unwrap();
    wait_until("the writers commit", || {
        commits.load(Ordering::Relaxed) >= 4 * WRITERS
    });

    // The drain waits for the transaction that voted.
    let drain = thread::spawn(move || post(admin, "/admin/drain?storage=1"));
    let (status, ready) = wait_for_line(admin, "1: draining");
    assert_eq!(
        (status, ready.as_str()),
        (503, "1: draining\nother: ready\n")
    );
    assert_eq!(get(admin, "/healthz").0, 200);
    let (status, metrics) = get(admin, "/metrics");
    assert_eq!(status, 200);
    assert_eq!(gauge(&metrics, "zoe_maintenance", "1"), Some(1.0));
    assert_eq!(gauge(&metrics, "zoe_maintenance", "other"), Some(0.0));
    // A resume waits for the end of the drain.
    let (status, conflict) = post(admin, "/admin/resume?storage=1");
    assert_eq!((status, &conflict["error"]), (409, &json!("conflict")));

    // Each writer: a vote after the drain fails.
    for _ in 0..WRITERS {
        refusals
            .recv_timeout(WAIT)
            .expect("the drain refuses the vote of a writer");
    }
    // A tpc_begin after the drain fails, with the error that a stop gives.
    let oid = new_oids(&mut idle, 1)[0];
    let fault = vote(&mut idle, 1, oid, b"refused").unwrap_err();
    assert_eq!(fault.class, STORAGE_ERROR, "{fault:?}");
    // A register is refused.
    let mut late = server.connect();
    let fault = late.register("1", false).unwrap_err();
    assert_eq!(fault.class, STORAGE_ERROR, "{fault:?}");
    // The other storage serves.
    let mut other = server.client("other");
    let other_oid = new_oids(&mut other, 1)[0];
    commit(&mut other, 1, &[(other_oid, 0, record(b"other"))]).unwrap();

    // The transaction that voted finishes, and gets its reply.
    let held_tid = u64_of(&held.call("tpc_finish", vec![Value::from(1)]).unwrap());

    // The drain returns its report once the storage is quiet.
    let (status, report) = drain.join().unwrap();
    assert_eq!(status, 200, "{report}");
    let storages = report["storages"].as_array().expect("a list of storages");
    assert_eq!(storages.len(), 1, "{report}");
    let drained = &storages[0];
    assert_eq!(drained["storage"], "1", "{report}");
    assert_eq!(drained["state"], "drained", "{report}");
    // The writers, the client that voted and the client without a
    // transaction.
    assert_eq!(drained["connections_closed"], WRITERS + 2, "{report}");
    assert!(
        drained["transactions_finished"].as_u64().unwrap() >= 1,
        "{report}"
    );
    assert!(
        drained["transactions_aborted"].as_u64().unwrap() <= WRITERS as u64,
        "{report}"
    );
    let last = id_of(drained["last_tid"].as_str().unwrap());

    // Each client got its last frame, then a FIN, not a reset.
    assert_eq!(end_of(&mut held), io::ErrorKind::UnexpectedEof);
    assert_eq!(end_of(&mut idle), io::ErrorKind::UnexpectedEof);
    let mut acknowledged = vec![(held_oid, b"held".to_vec(), held_tid)];
    for writer in writers {
        let written = writer.join().unwrap();
        assert_eq!(
            written.refusal.class, STORAGE_ERROR,
            "{:?}",
            written.refusal
        );
        assert_eq!(written.end, io::ErrorKind::UnexpectedEof);
        acknowledged.extend(written.acknowledged);
    }
    // No commit has a tid after the last tid of the report.
    let newest = acknowledged.iter().map(|&(_, _, tid)| tid).max().unwrap();
    assert_eq!(newest, last);

    // The storage stays drained, and the probes answer.
    let (status, ready) = get(admin, "/readyz");
    assert_eq!(
        (status, ready.as_str()),
        (503, "1: drained\nother: ready\n")
    );
    assert_eq!(get(admin, "/healthz").0, 200);
    let (status, metrics) = get(admin, "/metrics");
    assert_eq!(status, 200);
    assert_eq!(gauge(&metrics, "zoe_maintenance", "1"), Some(1.0));
    let fault = server.connect().register("1", false).unwrap_err();
    assert_eq!(fault.class, STORAGE_ERROR, "{fault:?}");
    // A drained storage keeps its store open and its lock held.
    {
        let _spawn = common::spawn_lock();
        let error = zoe_core::Store::open(dir.join("one")).err();
        assert!(
            matches!(error, Some(zoe_core::ZoeError::Locked)),
            "{error:?}"
        );
    }
    // The other storage still serves.
    let serial = load(&mut other, other_oid).unwrap().1;
    commit(&mut other, 2, &[(other_oid, serial, record(b"again"))]).unwrap();
    // A drain of a drained storage gives the same state.
    let (status, again) = post(admin, "/admin/drain?storage=1");
    assert_eq!((status, &again), (200, &report));

    // After a resume, a client registers and commits.
    let (status, resumed) = post(admin, "/admin/resume?storage=1");
    assert_eq!(
        (status, resumed),
        (
            200,
            json!({"storages": [{"storage": "1", "state": "serving"}]})
        )
    );
    assert_eq!(
        get(admin, "/readyz"),
        (200, "1: ready\nother: ready\n".to_owned())
    );
    let (_, metrics) = get(admin, "/metrics");
    assert_eq!(gauge(&metrics, "zoe_maintenance", "1"), Some(0.0));
    let mut client = server.connect();
    // Nothing committed between the report and the resume.
    assert_eq!(u64_of(&client.register("1", false).unwrap()), last);
    for (oid, value, tid) in &acknowledged {
        assert_eq!(load(&mut client, *oid).unwrap(), (record(value), *tid));
    }
    let oid = new_oids(&mut client, 1)[0];
    let tid = commit(&mut client, 1, &[(oid, 0, record(b"resumed"))]).unwrap();
    assert!(tid > last);
}

#[test]
fn zoe_admin_drains_and_resumes_one_storage_or_every_storage() {
    let dir = fresh_dir("cli");
    let server = serve(&dir, SHUTDOWN_TIMEOUT);
    let admin = admin(&server);
    let address = admin.to_string();
    let mut one = server.client("1");
    let mut other = server.client("other");
    let reply = |output: &std::process::Output| -> Json {
        serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
            panic!(
                "{error}: {}",
                String::from_utf8_lossy(&output.stdout).into_owned()
            )
        })
    };

    // A storage name drains that storage only.
    let output = zoe(
        &[
            "admin",
            "drain",
            "--admin",
            &address,
            "--storage-name",
            "other",
            "--timeout",
            "5",
        ],
        &[],
    );
    assert_exit(&output, 0, "zoe admin drain --storage-name other");
    let report = reply(&output);
    let storages = report["storages"].as_array().unwrap();
    assert_eq!(storages.len(), 1, "{report}");
    assert_eq!(
        (&storages[0]["storage"], &storages[0]["state"]),
        (&json!("other"), &json!("drained"))
    );
    assert_eq!(storages[0]["connections_closed"], 1, "{report}");
    assert_eq!(end_of(&mut other), io::ErrorKind::UnexpectedEof);
    let oid = new_oids(&mut one, 1)[0];
    commit(&mut one, 1, &[(oid, 0, record(b"one"))]).unwrap();
    assert_eq!(
        get(admin, "/readyz"),
        (503, "1: ready\nother: drained\n".to_owned())
    );

    // The twins give the address and the storage name.
    let output = zoe(
        &["admin", "resume"],
        &[("ZOE_ADMIN", &address), ("ZOE_STORAGE_NAME", "other")],
    );
    assert_exit(&output, 0, "zoe admin resume with the twins");
    assert_eq!(
        reply(&output),
        json!({"storages": [{"storage": "other", "state": "serving"}]})
    );
    assert_eq!(get(admin, "/readyz").0, 200);

    // Without a storage name, the drain and the resume act on every
    // storage.
    let output = zoe(&["admin", "drain", "--admin", &address], &[]);
    assert_exit(&output, 0, "zoe admin drain");
    let report = reply(&output);
    let states: Vec<(&Json, &Json)> = report["storages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|storage| (&storage["storage"], &storage["state"]))
        .collect();
    let drained = json!("drained");
    assert_eq!(
        states,
        [(&json!("1"), &drained), (&json!("other"), &drained)],
        "{report}"
    );
    assert_eq!(end_of(&mut one), io::ErrorKind::UnexpectedEof);
    assert_eq!(
        get(admin, "/readyz"),
        (503, "1: drained\nother: drained\n".to_owned())
    );
    for name in ["1", "other"] {
        let fault = server.connect().register(name, false).unwrap_err();
        assert_eq!(fault.class, STORAGE_ERROR, "{fault:?}");
    }
    let output = zoe(&["admin", "resume", "--admin", &address], &[]);
    assert_exit(&output, 0, "zoe admin resume");
    assert_eq!(
        reply(&output),
        json!({"storages": [
            {"storage": "1", "state": "serving"},
            {"storage": "other", "state": "serving"},
        ]})
    );
    for name in ["1", "other"] {
        let mut client = server.client(name);
        let oid = new_oids(&mut client, 1)[0];
        commit(&mut client, 1, &[(oid, 0, record(b"resumed"))]).unwrap();
    }

    // A storage that the server does not serve fails the command.
    let output = zoe(
        &[
            "admin",
            "drain",
            "--admin",
            &address,
            "--storage-name",
            "nothing",
        ],
        &[],
    );
    assert_exit(&output, 1, "zoe admin drain of an unknown storage");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unknown_storage"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // The timeout is an option of the drain only.
    let output = zoe(
        &["admin", "resume", "--admin", &address, "--timeout", "5"],
        &[],
    );
    assert_exit(&output, 2, "zoe admin resume --timeout");
}

#[test]
fn the_calls_follow_the_rule_of_the_admin_calls() {
    let dir = fresh_dir("rule");
    let server = serve(&dir, SHUTDOWN_TIMEOUT);
    let admin = admin(&server);
    let error = |status: u16, target: &str| {
        let (got, reply) = post(admin, target);
        assert_eq!(got, status, "{target}: {reply}");
        assert!(reply["message"].is_string(), "{target}: {reply}");
        reply["error"].as_str().unwrap().to_owned()
    };
    assert_eq!(
        error(404, "/admin/drain?storage=nothing"),
        "unknown_storage"
    );
    assert_eq!(
        error(404, "/admin/resume?storage=nothing"),
        "unknown_storage"
    );
    for target in [
        "/admin/drain?storage=1&storage=1",
        "/admin/drain?store=1",
        "/admin/drain?timeout=soon",
        "/admin/drain?timeout=-1",
        "/admin/resume?timeout=5",
    ] {
        assert_eq!(error(400, target), "bad_request");
    }
    let (status, head, _) = try_http(admin, "GET", "/admin/drain").unwrap();
    assert_eq!(status, 405, "{head}");
    assert!(head.lines().any(|line| line == "Allow: POST"), "{head}");

    // A request with a body gets 400.
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream
        .write_all(b"POST /admin/drain HTTP/1.1\r\nHost: zoe\r\nContent-Length: 2\r\n\r\n{}")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 400 "), "{response}");

    // None of these changed a storage.
    assert_eq!(
        get(admin, "/readyz"),
        (200, "1: ready\nother: ready\n".to_owned())
    );
    // A resume of a storage that serves leaves it serving.
    let (status, resumed) = post(admin, "/admin/resume?storage=other");
    assert_eq!(
        (status, resumed),
        (
            200,
            json!({"storages": [{"storage": "other", "state": "serving"}]})
        )
    );
}

#[test]
fn a_sigterm_during_a_drain_stops_the_server_within_its_timeout() {
    const TIMEOUT: u64 = 4;
    let dir = fresh_dir("sigterm");
    let mut server = serve(&dir, TIMEOUT);
    let admin = admin(&server);
    // A transaction that voted holds the drain: its client never finishes
    // it.
    let mut held = server.client("1");
    let oid = new_oids(&mut held, 1)[0];
    vote(&mut held, 1, oid, b"held").unwrap();
    // The drain may wait far longer than the stop.
    let drain =
        thread::spawn(move || try_http(admin, "POST", "/admin/drain?storage=1&timeout=600"));
    wait_for_line(admin, "1: draining");

    let (status, took) = server.terminate(WAIT);
    assert_eq!(status.code(), Some(0), "zoe serve did not exit cleanly");
    assert!(
        took < Duration::from_secs(TIMEOUT),
        "the stop took {took:?}"
    );
    // The call gets 503 `stopping`, or no reply when the stop of the
    // runtime comes first.
    if let Some((status, _, body)) = drain.join().unwrap() {
        assert_eq!(status, 503, "{body}");
        let reply: Json = serde_json::from_str(&body).unwrap();
        assert_eq!(reply["error"], "stopping", "{body}");
    }
    // The client got a clean close, and the transaction that voted
    // aborted.
    assert_eq!(end_of(&mut held), io::ErrorKind::UnexpectedEof);
    let _spawn = common::spawn_lock();
    let store = zoe_core::Store::open_read_only(dir.join("one")).unwrap();
    assert!(store.load(zoe_core::Oid(oid)).is_err());
}
