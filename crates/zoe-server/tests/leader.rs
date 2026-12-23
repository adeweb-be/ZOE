//! Acceptance test of a leader with a standby (ADR 0075, sections 2, 3
//! and 4): `zoe serve` with `--peer` and `--replication-timeout`.
//!
//! - No client gets a reply, an invalidation or a read of a commit before
//!   the standby confirmed it. The feed, a consumer of the outbox and a
//!   backup do not see it either. The same holds for a value of a sequence.
//! - A standby that stops: the commits wait for the timeout, then the
//!   server writes the row `solo` and goes on alone, with each of its
//!   storages. When the standby is back, each commit waits for it again,
//!   and the row goes.
//! - A stop and a drain wait for the last confirmation inside their
//!   timeout. A commit that nobody confirmed gets no reply.
//!
//! The test plays the standby by hand on the replication port. So the test
//! decides when the standby confirms.

use std::io::{self, BufRead as _, BufReader, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use zoe_core::{Oid, Tid};

mod common;

use common::admin::{get_status, id_of, json_of, repr, request, sample};
use common::frames::{encode, framed};
use common::{
    Conn, MAX, Server, TIMEOUT, Value, begin, commit, fresh_dir, items, last_tid, load, open_store,
    p64, record, s, stage, status, u64_of, wait_until,
};

/// The time after which a test takes the absence of a message as final.
const QUIET: Duration = Duration::from_millis(500);

/// Two objects that each store holds.
const OBJECT: u64 = 1;
const OTHER: u64 = 2;
/// An object that no store holds at the start.
const NEW: u64 = 3;

const NAMESPACE: &str = "registry";
const TOPIC: &[u8] = b"mail";
const CONSUMER: &[u8] = b"sender";

/// Make a store with the root and two objects in `path`. Return its last
/// tid.
fn fill(path: &Path) -> u64 {
    let store = open_store(path);
    let mut txn = store.tpc_begin(b"user", b"create", b"").unwrap();
    for oid in [0, OBJECT, OTHER] {
        txn.store(Oid(oid), Tid::ZERO, &record(b"0")).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap().0
}

/// Start a server that leads a pair, with `args`, a replication port and an
/// admin port. Nothing listens at the address of its peer.
fn lead(args: &[&str]) -> Server {
    let ports = ["--replication-listen", "--admin-listen"];
    let ports = ports.map(|port| [port, "127.0.0.1:0"]).concat();
    let peer = ["--peer", "127.0.0.1:9"];
    Server::start(&[args, &ports, &peer].concat(), &[])
}

/// Start a server that leads a pair with the store in `path`. It waits
/// `timeout` seconds for its standby.
fn lead_store(path: &Path, timeout: &str) -> Server {
    lead(&["--path", s(path), "--replication-timeout", timeout])
}

/// Return the row `solo` of the store in `path`, which no server serves.
fn solo(path: &Path) -> Option<u64> {
    open_store(path).solo().map(|tid| tid.0)
}

fn in_sync(server: &Server, storage: &str) -> bool {
    let labels = format!("storage=\"{storage}\"");
    let gauge = sample(server.admin.unwrap(), "zoe_replication_in_sync", &labels);
    gauge.expect("no gauge of the standby") == 1.0
}

/// A reader of the replication port.
struct Reader {
    stream: TcpStream,
    /// The number of the last message.
    number: u64,
}

impl Reader {
    /// Ask for the storage `storage` after `last`, as the standby of the
    /// server or as another reader.
    fn open(server: &Server, storage: &str, last: u64, standby: bool) -> Reader {
        let port = server.replication.expect("no replication address");
        let stream = TcpStream::connect_timeout(&port, TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        let mut reader = Reader { stream, number: 0 };
        let format = String::from_utf8(zoe_core::FORMAT_NAME.to_vec()).unwrap();
        let pairs = [
            ("version", Value::from(1)),
            ("format", Value::from(format)),
            ("storage", Value::from(storage)),
            ("identity", Value::Nil),
            ("term", Value::from(0)),
            ("last", p64(last)),
            ("standby", Value::from(standby)),
        ];
        let pairs = pairs.map(|(key, value)| (Value::from(key), value));
        reader.send(vec![Value::from("hello"), Value::Map(pairs.to_vec())]);
        reader
    }

    fn standby(server: &Server, storage: &str, last: u64) -> Reader {
        Reader::open(server, storage, last, true)
    }

    /// Connect as a standby that has nothing, and confirm the whole state.
    fn whole(server: &Server, storage: &str) -> Reader {
        let mut standby = Reader::standby(server, storage, 0);
        standby.follow(0);
        standby
    }

    /// Read the state and each transaction up to `last`, and confirm them.
    fn follow(&mut self, last: u64) {
        let mut tid = self.state();
        while tid < last {
            tid = self.transaction();
        }
        self.confirm();
    }

    fn send(&mut self, message: Vec<Value>) {
        let bytes = framed(&encode(&Value::Array(message)));
        self.stream.write_all(&bytes).unwrap();
    }

    /// Confirm each message that the reader read.
    fn confirm(&mut self) {
        self.confirm_number(self.number);
    }

    fn confirm_number(&mut self, number: u64) {
        self.send(vec![Value::from("confirm"), Value::from(number)]);
    }

    /// Read the next message: its kind and its values.
    fn next(&mut self) -> io::Result<(String, Vec<Value>)> {
        let mut len = [0; 4];
        self.stream.read_exact(&mut len)?;
        let mut payload = vec![0; u32::from_be_bytes(len) as usize];
        self.stream.read_exact(&mut payload)?;
        let message = rmpv::decode::read_value(&mut &payload[..]).unwrap();
        let mut parts = items(&message);
        self.number += 1;
        assert_eq!(parts[0].as_u64(), Some(self.number));
        let mut values = items(&parts.remove(1));
        let kind = values.remove(0).as_str().unwrap().to_owned();
        Ok((kind, values))
    }

    /// Read messages until one of the kind `kind`, and return its values.
    fn until(&mut self, kind: &str) -> Vec<Value> {
        loop {
            let (found, values) = self.next().unwrap();
            if found == kind {
                return values;
            }
        }
    }

    /// Read messages up to the end of the state, and return the tid that
    /// the state is as of.
    fn state(&mut self) -> u64 {
        loop {
            let rows = self.until("rows");
            if rows[0].as_str() == Some("watermark") && !items(&rows[4]).is_empty() {
                return u64_of(&rows[3]);
            }
        }
    }

    /// Read messages up to the next transaction, and return its tid.
    fn transaction(&mut self) -> u64 {
        u64_of(&self.until("transaction")[0])
    }

    /// Check that no transaction comes before two more beats, and that each
    /// beat gives `last`.
    fn quiet(&mut self, last: u64) {
        let mut beats = 0;
        while beats < 2 {
            let (kind, values) = self.next().unwrap();
            assert_ne!(kind, "transaction");
            if kind == "beat" {
                assert_eq!(u64_of(&values[0]), last);
                beats += 1;
            }
        }
    }

    /// Check that the server closes the connection.
    fn ends(mut self) {
        let started = Instant::now();
        while let Ok(message) = self.next() {
            assert!(started.elapsed() < TIMEOUT, "still open: {message:?}");
        }
        assert!(started.elapsed() < TIMEOUT, "still open");
    }
}

/// Vote a transaction that stores `data` for `oid` over `serial`, and ask
/// for its finish. Return the id of the call.
fn send_commit(conn: &mut Conn, oid: u64, serial: u64, data: &[u8]) -> Value {
    begin(conn, 1);
    stage(conn, 1, oid, serial, record(data));
    conn.call("vote", vec![Value::from(1)]).unwrap();
    conn.send_call("tpc_finish", vec![Value::from(1)])
}

/// Check that no reply comes to `conn`.
fn no_reply(conn: &mut Conn) {
    let reply = conn.wait_for(".reply", QUIET);
    assert_eq!(reply, None, "a reply before the confirmation");
}

/// Return the tid that the reply to the finish `id` gives.
fn finished(conn: &mut Conn, id: &Value) -> u64 {
    u64_of(&conn.reply_to(id).unwrap())
}

/// The lines of the feed of the storage `1` from `from`.
fn feed(admin: SocketAddr, from: u64) -> mpsc::Receiver<u64> {
    let mut stream = TcpStream::connect_timeout(&admin, TIMEOUT).unwrap();
    let from = repr(from);
    write!(
        stream,
        "GET /feed?storage=1&from={from} HTTP/1.1\r\nHost: zoe\r\n\r\n"
    )
    .unwrap();
    let mut lines = BufReader::new(stream).lines();
    assert!(lines.next().unwrap().unwrap().contains(" 200 "));
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        // The head ends at the first empty line. A later one is a
        // heartbeat.
        for line in lines.map_while(Result::ok).filter(|line| !line.is_empty()) {
            if let Ok(message) = serde_json::from_str::<serde_json::Value>(&line) {
                let tid = id_of(message["tid"].as_str().unwrap());
                if sender.send(tid).is_err() {
                    return;
                }
            }
        }
    });
    receiver
}

/// Return the answer of each call that can show a commit after `first`.
/// An error gives its class.
fn view(conn: &mut Conn, first: u64) -> Vec<(String, Value)> {
    let durable = || Value::from("durable");
    let calls: Vec<(&str, Vec<Value>)> = vec![
        ("lastTransaction", vec![]),
        ("getInvalidations", vec![p64(first)]),
        ("getTid", vec![p64(OBJECT)]),
        ("loadBefore", vec![p64(OBJECT), Value::Binary(MAX.to_vec())]),
        // The end tid of the revision that the client knows.
        ("loadBefore", vec![p64(OBJECT), p64(first + 1)]),
        ("loadBefore", vec![p64(NEW), Value::Binary(MAX.to_vec())]),
        ("history", vec![p64(OBJECT), Value::from(10)]),
        ("undoLog", vec![Value::from(0), Value::from(100)]),
        ("undoInfo", vec![Value::from(0), Value::from(100)]),
        ("record_iternext", vec![p64(NEW)]),
        (
            "kv_get",
            vec![durable(), Value::from(NAMESPACE), Value::from(&b"k"[..])],
        ),
        (
            "kv_scan",
            vec![
                durable(),
                Value::from(NAMESPACE),
                Value::Nil,
                Value::Nil,
                Value::from(10),
            ],
        ),
        ("kv_generation", vec![Value::from(NAMESPACE)]),
        (
            "outbox_read",
            vec![
                Value::from(TOPIC),
                Value::from(CONSUMER),
                Value::Nil,
                Value::from(10),
            ],
        ),
    ];
    let mut seen: Vec<(String, Value)> = calls
        .into_iter()
        .map(|(method, args)| {
            let what = format!("{method} {args:?}");
            let answer = conn.call(method, args);
            (
                what,
                answer.unwrap_or_else(|fault| Value::from(fault.class)),
            )
        })
        .collect();
    let iterator = conn.call("iterator_start", vec![Value::Nil, Value::Nil]);
    let iterator = iterator.unwrap();
    let mut tids = Vec::new();
    loop {
        match conn.call("iterator_next", vec![iterator.clone()]).unwrap() {
            Value::Nil => break,
            transaction => tids.push(items(&transaction)[0].clone()),
        }
    }
    seen.push(("the iterator".to_owned(), Value::Array(tids)));
    let last = status(conn, "last-transaction");
    seen.push(("the status".to_owned(), last));
    seen
}

#[test]
fn no_reader_sees_a_commit_before_the_standby_confirms_it() {
    let dir = fresh_dir("waits");
    let path = dir.join("store");
    let first = fill(&path);
    let server = lead_store(&path, "60");
    let admin = server.admin.unwrap();

    // No client comes in before the standby holds the whole store.
    assert_eq!(get_status(admin, "/readyz").0, 503);
    let mut early = TcpStream::connect_timeout(&server.addr, TIMEOUT).unwrap();
    early.set_read_timeout(Some(QUIET)).unwrap();
    assert!(early.read(&mut [0; 1]).is_err(), "the server took a client");
    let mut standby = Reader::standby(&server, "1", 0);
    assert_eq!(standby.state(), first);
    assert!(!in_sync(&server, "1"));
    standby.confirm();
    let extensions = ["kv", "outbox"];
    let mut writer = Conn::open_with(server.addr, "1", false, &extensions);
    assert_eq!(get_status(admin, "/readyz").0, 200);
    assert!(in_sync(&server, "1"));

    let mut other = Conn::open_with(server.addr, "1", false, &extensions);
    let consumer = vec![Value::from(TOPIC), Value::from(CONSUMER)];
    other.call("outbox_subscribe", consumer).unwrap();
    let lines = feed(admin, first);
    let mut backup = Reader::open(&server, "1", 0, false);
    assert_eq!(backup.state(), first);
    let before = view(&mut other, first);

    begin(&mut writer, 1);
    stage(&mut writer, 1, OBJECT, first, record(b"1"));
    stage(&mut writer, 1, NEW, 0, record(b"new"));
    let pair = vec![
        Value::from("durable"),
        Value::from(NAMESPACE),
        Value::from(&b"k"[..]),
        Value::from(&b"v"[..]),
        Value::Nil,
    ];
    writer.send_async("kv_set", pair);
    let message = vec![Value::from(TOPIC), Value::from(&b"a message"[..])];
    writer.send_async("outbox_put", message);
    writer.call("vote", vec![Value::from(1)]).unwrap();
    let finish = writer.send_call("tpc_finish", vec![Value::from(1)]);

    // The standby has the commit, and nobody else.
    let tid = standby.transaction();
    assert!(tid > first);
    no_reply(&mut writer);
    assert_eq!(other.wait_for("invalidateTransaction", QUIET), None);
    assert_eq!(view(&mut other, first), before);
    let mut late = server.connect();
    assert_eq!(u64_of(&late.register("1", false).unwrap()), first);
    assert!(lines.recv_timeout(QUIET).is_err(), "the feed gave a commit");
    backup.quiet(first);
    // A later commit waits too. Its reader reads the store as before.
    let (_, serial) = load(&mut other, OTHER).unwrap();
    let second = send_commit(&mut other, OTHER, serial, b"2");
    let next = standby.transaction();
    no_reply(&mut other);

    // The confirmation of the first one publishes this one only.
    standby.confirm_number(standby.number - 1);
    let confirmed = finished(&mut writer, &finish);
    assert_eq!(confirmed, tid);
    let invalidation = other.wait_for("invalidateTransaction", TIMEOUT).unwrap();
    assert_eq!(u64_of(&items(&invalidation)[0]), tid);
    no_reply(&mut other);
    assert_eq!(last_tid(&mut late), tid);
    assert_eq!(lines.recv_timeout(TIMEOUT), Ok(tid));
    assert_eq!(backup.transaction(), tid);
    let after = view(&mut late_view(&server), first);
    for ((what, old), (_, new)) in before.iter().zip(&after) {
        assert_ne!(old, new, "{what} does not show the commit");
    }

    standby.confirm();
    assert_eq!(finished(&mut other, &second), next);
    assert_eq!(lines.recv_timeout(TIMEOUT), Ok(next));
    assert_eq!(backup.transaction(), next);
    let confirmations = "zoe_replication_confirm_seconds_count";
    assert_eq!(sample(admin, confirmations, "storage=\"1\""), Some(2.0));
}

/// Return a new client that can read all that `view` reads.
fn late_view(server: &Server) -> Conn {
    Conn::open_with(server.addr, "1", false, &["kv", "outbox"])
}

#[test]
fn a_value_of_a_sequence_waits_for_the_confirmation_of_its_block() {
    let dir = fresh_dir("sequence");
    let path = dir.join("store");
    fill(&path);
    let server = lead_store(&path, "60");
    let mut standby = Reader::whole(&server, "1");
    let mut client = Conn::open_with(server.addr, "1", false, &["sequences"]);
    let name = || vec![Value::from("ids")];
    let value = client.send_call("sequence_next", name());
    assert_eq!(standby.until("sequence")[0].as_str(), Some("ids"));
    no_reply(&mut client);
    // The other calls of the connection do not wait.
    client.call("lastTransaction", vec![]).unwrap();
    standby.confirm();
    assert_eq!(client.reply_to(&value).unwrap().as_u64(), Some(1));
    // The standby holds the block of the next value.
    let next = client.call("sequence_next", name()).unwrap();
    assert_eq!(next.as_u64(), Some(2));
}

#[test]
fn a_leader_goes_alone_when_its_standby_stops_and_waits_again_when_it_is_back() {
    let dir = fresh_dir("solo");
    let path = dir.join("store");
    let first = fill(&path);
    let mut server = lead_store(&path, "4");
    let mut standby = Reader::whole(&server, "1");
    let (mut a, mut b) = (server.client("1"), server.client("1"));

    // The standby reads, and confirms nothing.
    let started = Instant::now();
    let one = send_commit(&mut a, OBJECT, first, b"1");
    let two = send_commit(&mut b, OTHER, first, b"1");
    no_reply(&mut a);
    no_reply(&mut b);
    let one = finished(&mut a, &one);
    let two = finished(&mut b, &two);
    let waited = started.elapsed();
    assert!(waited >= Duration::from_secs(3), "only {waited:?}");
    assert!(!in_sync(&server, "1"));
    // The server goes on alone.
    let three = commit(&mut a, 1, &[(OBJECT, one, record(b"2"))]).unwrap();

    // The standby is back.
    while standby.transaction() < three {}
    standby.confirm();
    wait_until("the standby in sync", || in_sync(&server, "1"));
    let four = send_commit(&mut a, OBJECT, three, b"3");
    let tid = standby.transaction();
    no_reply(&mut a);
    assert_eq!(last_tid(&mut b), three);
    standby.confirm();
    assert_eq!(finished(&mut a, &four), tid);
    server.kill();
    assert_eq!(solo(&path), None);

    // A crash while the server is alone leaves the row. It holds a tid that
    // the standby confirmed.
    let mut server = lead_store(&path, "4");
    let _standby = Reader::whole(&server, "1");
    let mut client = server.client("1");
    commit(&mut client, 1, &[(OTHER, two, record(b"2"))]).unwrap();
    server.kill();
    assert_eq!(solo(&path), Some(tid));
}

#[test]
fn a_server_with_the_row_solo_starts_alone_and_waits_when_its_standby_is_back() {
    let dir = fresh_dir("start");
    let path = dir.join("store");
    let first = fill(&path);
    // No standby comes: the server takes its clients after the timeout.
    let mut server = lead_store(&path, "1");
    let one = commit(&mut server.client("1"), 1, &[(OBJECT, first, record(b"1"))]).unwrap();
    server.kill();
    assert_eq!(solo(&path), Some(first));

    // The next start does not wait for the timeout. The reply to a call of
    // a client comes within `TIMEOUT`.
    let mut server = lead_store(&path, "10m");
    let mut client = server.client("1");
    let two = commit(&mut client, 1, &[(OBJECT, one, record(b"2"))]).unwrap();
    assert!(!in_sync(&server, "1"));
    let mut standby = Reader::standby(&server, "1", first);
    standby.follow(two);
    wait_until("the standby in sync", || in_sync(&server, "1"));
    let three = send_commit(&mut client, OBJECT, two, b"3");
    let tid = standby.transaction();
    no_reply(&mut client);
    standby.confirm();
    assert_eq!(finished(&mut client, &three), tid);
    server.kill();
    assert_eq!(solo(&path), None);
}

#[test]
fn a_storage_without_its_standby_puts_each_storage_alone() {
    let dir = fresh_dir("storages");
    let (a, b) = (dir.join("a"), dir.join("b"));
    let (first_a, first_b) = (fill(&a), fill(&b));
    let mut server = lead(&[
        "--storage",
        &format!("a={}", s(&a)),
        "--storage",
        &format!("b={}", s(&b)),
        "--replication-timeout",
        "4",
    ]);
    let _standbys = ["a", "b"].map(|name| Reader::whole(&server, name));
    let mut client = server.client("b");
    // The storage `b` waits, and nothing waits in the storage `a`.
    let finish = send_commit(&mut client, OBJECT, first_b, b"1");
    no_reply(&mut client);
    finished(&mut client, &finish);
    let gauges = ["a", "b"].map(|name| in_sync(&server, name));
    assert_eq!(gauges, [false, false]);
    server.kill();
    assert_eq!((solo(&a), solo(&b)), (Some(first_a), Some(first_b)));
}

#[test]
fn a_standby_that_connects_again_changes_nothing() {
    let dir = fresh_dir("again");
    let path = dir.join("store");
    let first = fill(&path);
    let mut server = lead_store(&path, "30");
    let mut standby = Reader::whole(&server, "1");
    let mut client = server.client("1");

    // The standby has the commit, and its connection ends before the
    // confirmation. Its next hello confirms the commit.
    let one = send_commit(&mut client, OBJECT, first, b"1");
    let tid = standby.transaction();
    drop(standby);
    no_reply(&mut client);
    let mut standby = Reader::standby(&server, "1", tid);
    assert_eq!(finished(&mut client, &one), tid);
    assert_eq!(standby.state(), tid);
    standby.confirm();
    wait_until("the standby in sync", || in_sync(&server, "1"));

    // A new copy while a commit waits: the state is as of the confirmed
    // tid, and the commit comes after it.
    drop(standby);
    let two = send_commit(&mut client, OBJECT, tid, b"2");
    let mut standby = Reader::standby(&server, "1", 0);
    assert_eq!(standby.state(), tid);
    let next = standby.transaction();
    no_reply(&mut client);
    standby.confirm();
    assert_eq!(finished(&mut client, &two), next);

    // A number that the server did not send ends the connection.
    standby.confirm_number(1 << 40);
    standby.ends();
    server.kill();
    assert_eq!(solo(&path), None);
}

#[test]
fn a_stop_waits_for_the_last_confirmation() {
    let dir = fresh_dir("stop");
    let path = dir.join("store");
    let first = fill(&path);
    let mut server = lead_store(&path, "10m");
    let mut standby = Reader::whole(&server, "1");
    let mut client = server.client("1");
    let one = send_commit(&mut client, OBJECT, first, b"1");
    let tid = standby.transaction();
    let stop = thread::spawn(move || server.terminate(TIMEOUT));
    no_reply(&mut client);
    standby.confirm();
    assert_eq!(finished(&mut client, &one), tid);
    let (status, _) = stop.join().unwrap();
    assert_eq!(status.code(), Some(0));
    assert_eq!(solo(&path), None);
}

#[test]
fn a_commit_that_nobody_confirms_before_the_stop_gets_no_reply() {
    let dir = fresh_dir("cut");
    let path = dir.join("store");
    let first = fill(&path);
    let mut server = lead(&[
        "--path",
        s(&path),
        "--replication-timeout",
        "10m",
        "--shutdown-timeout",
        "2",
    ]);
    let mut standby = Reader::whole(&server, "1");
    let mut client = server.client("1");
    send_commit(&mut client, OBJECT, first, b"1");
    let tid = standby.transaction();
    let (status, _) = server.terminate(TIMEOUT);
    assert_eq!(status.code(), Some(0));
    assert!(client.closed_within(TIMEOUT));
    let replies = client.received.iter();
    assert_eq!(replies.filter(|m| m.method == ".reply").count(), 0);

    // The commit is in the store, and waits for the standby again.
    let server = lead_store(&path, "10m");
    let mut standby = Reader::standby(&server, "1", first);
    assert_eq!(standby.state(), first);
    assert_eq!(standby.transaction(), tid);
    standby.confirm();
    assert_eq!(last_tid(&mut server.client("1")), tid);
}

#[test]
fn a_drain_waits_for_the_last_confirmation() {
    let dir = fresh_dir("drain");
    let path = dir.join("store");
    let first = fill(&path);
    let server = lead_store(&path, "10m");
    let admin = server.admin.unwrap();
    let mut standby = Reader::whole(&server, "1");
    let mut client = server.client("1");
    let one = send_commit(&mut client, OBJECT, first, b"1");
    let tid = standby.transaction();
    let drain = thread::spawn(move || request(admin, "POST", "/admin/drain?storage=1"));
    no_reply(&mut client);
    assert!(!drain.is_finished(), "the drain did not wait");
    standby.confirm();
    assert_eq!(finished(&mut client, &one), tid);
    let (status, head, body) = drain.join().unwrap();
    assert_eq!(status, 200, "{body}");
    let last = &json_of(&head, &body)["storages"][0]["last_tid"];
    assert_eq!(id_of(last.as_str().unwrap()), tid);
}
