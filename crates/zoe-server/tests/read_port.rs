//! Acceptance test of the reads from the servers of a pair (ADR 0075,
//! section 7; requirement F27): the port of `--read-listen`.
//!
//! Each test runs two `zoe serve` processes that name each other with
//! `--peer`. The standby reaches its leader through a relay, which can hold
//! the confirmations of the standby back. Then the standby holds a commit
//! that its leader does not publish.
//!
//! - **The bound.** Each call that reads gives nothing of such a commit.
//!   After the publication, it gives what the leader gives. The port
//!   refuses each write.
//! - **A promotion.** A connection to the standby goes on when the leader
//!   dies and when the standby takes the lead. It then gets the commits of
//!   the new leader. No tid that it sees goes back.
//! - **An old leader that returns** gives its readers no commit that only it
//!   had. The new leader tells a client whose cache holds such a commit to
//!   drop the cache.
//! - **A new copy** closes the connections of the readers first. The port
//!   opens again with the store of the leader.
//! - **The catalog and the text queries** of the standby give the answers of
//!   the leader at each tid that the leader published.

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use zoe_catalog::testing::{self as catalog_testing, CatalogModel, IndexKind, TextOp};
use zoe_catalog::value::Val;
use zoe_core::{Oid, Tid};

#[path = "common/catalog.rs"]
mod catalog;
mod common;

use catalog::{atom, commit_over_current, get, kv_set, of_type, plan, rids_of, settings};
use common::admin::{metrics, request, sample};
use common::{
    Conn, Fault, MAX, POS_KEY_ERROR, Server, TIMEOUT, Value, begin, commit, fresh_dir, items, load,
    open_store, p64, record, s, stage, status, u64_of, wait_until,
};

const LOCAL: &str = "127.0.0.1:0";
const LABELS: &str = "storage=\"1\"";
const READ_ONLY_ERROR: &str = "ZODB.POSException.ReadOnlyError";

/// Each extension that adds a call.
const EXTENSIONS: &[&str] = &[
    "kv",
    "catalog_query",
    "text",
    "outbox",
    "derivations",
    "sequences",
    "lock_intent",
    "marks",
];

const OBJECT: u64 = 1;
const BLOB: u64 = 2;
/// An object that only the second commit writes.
const NEW: u64 = 3;

const NAMESPACE: &str = "registry";
const TOPIC: &[u8] = b"mail";
const CONSUMER: &[u8] = b"sender";
const KIND: &str = "preview";
const NAME: &[u8] = b"small";

/// A `--replication-timeout` that never ends in a test.
const NEVER: &str = "10m";

/// A time after which the leader sent more than one `beat`.
const BEATS: Duration = Duration::from_millis(2500);

/// Return an address that nothing listens on.
fn free_address() -> SocketAddr {
    TcpListener::bind(LOCAL).unwrap().local_addr().unwrap()
}

/// Passes the stream of a leader to its standby. While it holds, the bytes
/// of the standby wait. After `cut`, no connection passes until `mend`.
struct Relay {
    addr: SocketAddr,
    holds: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
}

impl Relay {
    fn new(leader: SocketAddr) -> Self {
        let listener = TcpListener::bind(LOCAL).unwrap();
        let relay = Self {
            addr: listener.local_addr().unwrap(),
            holds: Arc::default(),
            closed: Arc::default(),
        };
        let (holds, closed) = (Arc::clone(&relay.holds), Arc::clone(&relay.closed));
        thread::spawn(move || {
            for standby in listener.incoming().map_while(Result::ok) {
                // The drop closes the connection.
                if closed.load(Ordering::SeqCst) {
                    continue;
                }
                let Ok(leader) = TcpStream::connect(leader) else {
                    continue;
                };
                let never = Arc::new(AtomicBool::new(false));
                for (from, to, holds) in [(&standby, &leader, &holds), (&leader, &standby, &never)]
                {
                    let (from, to) = (from.try_clone().unwrap(), to.try_clone().unwrap());
                    let (holds, closed) = (Arc::clone(holds), Arc::clone(&closed));
                    thread::spawn(move || pass(from, to, &holds, &closed));
                }
            }
        });
        relay
    }

    fn hold(&self, holds: bool) {
        self.holds.store(holds, Ordering::SeqCst);
    }

    fn cut(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }

    fn mend(&self) {
        self.closed.store(false, Ordering::SeqCst);
    }
}

/// Copy the bytes of `from` to `to` until one of the two or the relay
/// closes. Copy nothing while `holds` is true.
fn pass(mut from: TcpStream, mut to: TcpStream, holds: &AtomicBool, closed: &AtomicBool) {
    let pause = Duration::from_millis(10);
    from.set_read_timeout(Some(pause)).unwrap();
    let mut bytes = [0; 1 << 16];
    while !closed.load(Ordering::SeqCst) {
        if holds.load(Ordering::SeqCst) {
            thread::sleep(pause);
            continue;
        }
        let read = match from.read(&mut bytes) {
            Ok(0) => break,
            Ok(read) => read,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        };
        // A hold that starts during the read holds these bytes too.
        while holds.load(Ordering::SeqCst) && !closed.load(Ordering::SeqCst) {
            thread::sleep(pause);
        }
        // A cut that starts during the read drops these bytes.
        if closed.load(Ordering::SeqCst) || to.write_all(&bytes[..read]).is_err() {
            break;
        }
    }
    let _ = from.shutdown(Shutdown::Both);
    let _ = to.shutdown(Shutdown::Both);
}

/// One server of a pair: its directory and its ports, which stay the same.
struct Node {
    path: PathBuf,
    zeo: SocketAddr,
    replication: SocketAddr,
    read: SocketAddr,
}

impl Node {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            zeo: free_address(),
            replication: free_address(),
            read: free_address(),
        }
    }

    /// Start the server with the peer at `peer`. A leader waits `timeout`
    /// for its standby.
    fn start(&self, peer: SocketAddr, timeout: &str) -> Server {
        let [listen, replication, read, peer] =
            [self.zeo, self.replication, self.read, peer].map(|addr| addr.to_string());
        let args = [
            "--path",
            s(&self.path),
            "--listen",
            &listen,
            "--replication-listen",
            &replication,
            "--read-listen",
            &read,
            "--peer",
            &peer,
            "--replication-timeout",
            timeout,
            "--admin-listen",
            LOCAL,
            "--shutdown-timeout",
            "10",
            // No root names the objects of the tests.
            "--pack-gc=false",
        ];
        let mut server = Server::start(&args, &[]);
        // A standby does not print the address.
        server.addr = self.zeo;
        server
    }

    /// Register a client that only reads with the read port, once it is
    /// open.
    fn reader(&self) -> Conn {
        wait_until("the read port", || {
            TcpStream::connect_timeout(&self.read, TIMEOUT).is_ok()
        });
        Conn::open_with(self.read, "1", true, EXTENSIONS)
    }

    /// Register a client that writes with the ZEO port, once it is open.
    fn writer(&self) -> Conn {
        wait_until("the port of the clients", || {
            TcpStream::connect_timeout(&self.zeo, TIMEOUT).is_ok()
        });
        Conn::open_with(self.zeo, "1", false, EXTENSIONS)
    }
}

/// Two servers. The standby reaches its leader through the relay.
struct Pair {
    a: Node,
    b: Node,
    relay: Relay,
}

impl Pair {
    fn new(dir: &Path) -> Self {
        let a = Node::new(dir.join("a"));
        Self {
            relay: Relay::new(a.replication),
            b: Node::new(dir.join("b")),
            a,
        }
    }

    /// Start `a` as the leader and `b` as its standby. Return them once the
    /// standby is in sync.
    fn start(&self, timeout: &str) -> (Server, Server) {
        let a = self.a.start(self.b.replication, timeout);
        let b = self.b.start(self.relay.addr, timeout);
        assert!(!a.standby && b.standby);
        wait_in_sync(&a);
        (a, b)
    }
}

fn wait_in_sync(leader: &Server) {
    let admin = leader.admin.unwrap();
    wait_until("the standby in sync", || {
        sample(admin, "zoe_replication_in_sync", LABELS) == Some(1.0)
    });
}

/// Create the store in `path` with the root, `OBJECT` and `BLOB`.
fn create(path: &Path) {
    let store = open_store(path);
    let mut txn = store.tpc_begin(b"user", b"create", b"").unwrap();
    for oid in [0, OBJECT, BLOB] {
        txn.store(Oid(oid), Tid::ZERO, &record(b"0")).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// Return the last tid that `server` holds with a sync, as its metrics give
/// it. The value of `sample` has fewer digits.
fn held(server: &Server) -> u64 {
    let prefix = format!("zoe_replication_applied_tid{{{LABELS}}} ");
    let metrics = metrics(server.admin.unwrap());
    let line = metrics.lines().find_map(|line| line.strip_prefix(&prefix));
    line.map_or(0, |value| value.parse().unwrap())
}

/// Promote `server` after the stop of its peer.
fn promote(server: &Server) {
    let target = "/admin/promote?leader-is-stopped=yes";
    let (status, _, body) = request(server.admin.unwrap(), "POST", target);
    assert_eq!(status, 200, "{body}");
}

/// Ask for a commit of each kind of write, with the text `text`. Return the
/// id of the call `tpc_finish`.
fn send_everything(conn: &mut Conn, text: &str) -> Value {
    let serial = |conn: &mut Conn, oid| load(conn, oid).map_or(0, |(_, serial)| serial);
    let (object, blob) = (serial(conn, OBJECT), serial(conn, BLOB));
    let new = serial(conn, NEW);
    begin(conn, 1);
    stage(conn, 1, OBJECT, object, record(text.as_bytes()));
    stage(conn, 1, NEW, new, record(text.as_bytes()));
    conn.send_async("storeBlobStart", vec![]);
    let bytes = text.repeat(100).into_bytes();
    conn.send_async("storeBlobChunk", vec![Value::Binary(bytes)]);
    let data = Value::Binary(record(b"a blob"));
    let end = vec![p64(BLOB), p64(blob), data, Value::from(1)];
    conn.send_async("storeBlobEnd", end);
    let (method, args) = kv_set(NAMESPACE, b"key", text.as_bytes());
    conn.send_async(method, args);
    let message = vec![
        Value::Binary(TOPIC.to_vec()),
        Value::Binary(text.as_bytes().to_vec()),
    ];
    conn.send_async("outbox_put", message);
    conn.call("vote", vec![Value::from(1)]).unwrap();
    conn.send_call("tpc_finish", vec![Value::from(1)])
}

/// Return the arguments of `derivation_put` for `OBJECT` at `tid`.
fn derivation(tid: u64) -> Vec<Value> {
    let value = Value::Binary(tid.to_string().into_bytes());
    vec![
        p64(OBJECT),
        p64(tid),
        Value::from(KIND),
        Value::Binary(NAME.to_vec()),
        value,
        Value::Nil,
    ]
}

/// Iterate over the transactions and their records.
fn iterated(conn: &mut Conn) -> Vec<Value> {
    let start = conn.call("iterator_start", vec![Value::Nil, Value::Nil]);
    let transactions = start.unwrap();
    let mut all = Vec::new();
    loop {
        let next = conn.call("iterator_next", vec![transactions.clone()]);
        let transaction = next.unwrap();
        if transaction.is_nil() {
            return all;
        }
        let tid = items(&transaction)[0].clone();
        all.push(transaction);
        let args = vec![transactions.clone(), tid];
        let records = conn.call("iterator_record_start", args).unwrap();
        loop {
            let record = conn.call("iterator_record_next", vec![records.clone()]);
            let record = record.unwrap();
            if record.is_nil() {
                break;
            }
            all.push(record);
        }
    }
}

/// Make each call that reads. `tids` are the tids of the commits, published
/// or not.
fn seen(conn: &mut Conn, tids: &[u64]) -> Vec<(String, Result<Value, Fault>)> {
    let topic = [TOPIC, CONSUMER].map(|name| Value::Binary(name.to_vec()));
    let read = [&topic[..], &[p64(0), Value::from(100)]].concat();
    let text = Value::from;
    let mut calls = vec![
        ("lastTransaction", vec![]),
        ("getInvalidations", vec![p64(tids[0])]),
        ("undoLog", vec![text(0), text(100)]),
        ("undoInfo", vec![text(0), text(100), Value::Nil]),
        (
            "kv_get",
            vec![
                Value::from("durable"),
                Value::from(NAMESPACE),
                Value::Binary(b"key".to_vec()),
            ],
        ),
        (
            "kv_scan",
            vec![
                Value::from("durable"),
                Value::from(NAMESPACE),
                Value::Nil,
                Value::Nil,
                text(100),
            ],
        ),
        ("kv_generation", vec![Value::from(NAMESPACE)]),
        ("outbox_read", read),
        ("derivation_list", vec![p64(OBJECT), Value::from(KIND)]),
    ];
    for oid in [0, OBJECT, BLOB, NEW] {
        calls.push(("loadBefore", vec![p64(oid), Value::Binary(MAX.to_vec())]));
        calls.push(("getTid", vec![p64(oid)]));
        calls.push(("history", vec![p64(oid), text(100)]));
        calls.push(("record_iternext", vec![p64(oid)]));
        for &tid in tids {
            calls.push(("loadBefore", vec![p64(oid), p64(tid)]));
            calls.push(("loadBefore", vec![p64(oid), p64(tid + 1)]));
            calls.push(("loadSerial", vec![p64(oid), p64(tid)]));
        }
    }
    for &tid in tids {
        calls.push(("sendBlob", vec![p64(BLOB), p64(tid)]));
        let name = Value::Binary(NAME.to_vec());
        let args = vec![p64(OBJECT), p64(tid), Value::from(KIND), name];
        calls.push(("derivation_get", args));
    }
    let call = |(method, args): (&str, Vec<Value>)| {
        let reply = conn.call(method, args.clone());
        (format!("{method} {args:?}"), reply)
    };
    let mut seen: Vec<_> = calls.into_iter().map(call).collect();
    seen.push(("iteration".to_owned(), Ok(Value::Array(iterated(conn)))));
    let last = status(conn, "last-transaction");
    seen.push(("server_status".to_owned(), Ok(last)));
    seen
}

/// Wait for the invalidation of the commit `tid`, and return its oids.
fn invalidated(conn: &mut Conn, tid: u64) -> Vec<u64> {
    loop {
        let args = conn.wait_for("invalidateTransaction", TIMEOUT);
        let args = items(&args.expect("an invalidation"));
        assert!(u64_of(&args[0]) <= tid, "a later commit came first");
        if u64_of(&args[0]) == tid {
            let mut oids: Vec<_> = items(&args[1]).iter().map(u64_of).collect();
            oids.sort_unstable();
            return oids;
        }
    }
}

fn last_tid(conn: &mut Conn) -> u64 {
    u64_of(&conn.call("lastTransaction", vec![]).unwrap())
}

#[test]
fn a_reader_of_the_standby_sees_only_what_the_leader_published() {
    let dir = fresh_dir("read-port-bound");
    let pair = Pair::new(&dir);
    create(&pair.a.path);
    let (_a, b) = pair.start(NEVER);
    let mut writer = pair.a.writer();
    let topic = [TOPIC, CONSUMER].map(|name| Value::Binary(name.to_vec()));
    writer.call("outbox_subscribe", topic.to_vec()).unwrap();
    let mut reader = pair.b.reader();

    let finish = send_everything(&mut writer, "first");
    let first = u64_of(&writer.reply_to(&finish).unwrap());
    assert_eq!(invalidated(&mut reader, first), [OBJECT, BLOB, NEW]);
    writer.call("derivation_put", derivation(first)).unwrap();
    let mut on_leader = pair.a.reader();
    let published = seen(&mut on_leader, &[first]);
    // A derivation has no transaction.
    wait_until("the derivation", || {
        seen(&mut pair.b.reader(), &[first]) == published
    });

    // The standby holds the second commit, and the leader does not know it.
    pair.relay.hold(true);
    let finish = send_everything(&mut writer, "second");
    wait_until("the standby holds the commit", || held(&b) > first);
    let second = held(&b);
    let quiet = reader.wait_for("invalidateTransaction", BEATS);
    assert_eq!(quiet, None);
    let tids = [first, second];
    let without = seen(&mut on_leader, &tids);
    for (what, reply) in &without {
        if what.starts_with("loadSerial") && what.contains(&format!("{:?}", p64(second))) {
            let fault = reply.as_ref().expect_err(what);
            assert_eq!(fault.class, POS_KEY_ERROR);
        }
    }
    assert_eq!(seen(&mut reader, &tids), without);
    let mut late = pair.b.reader();
    assert_eq!(last_tid(&mut late), first);
    assert_eq!(seen(&mut late, &tids), without);

    pair.relay.hold(false);
    assert_eq!(u64_of(&writer.reply_to(&finish).unwrap()), second);
    writer.call("derivation_put", derivation(second)).unwrap();
    for conn in [&mut reader, &mut late] {
        assert_eq!(invalidated(conn, second), [OBJECT, BLOB, NEW]);
    }
    let published = seen(&mut on_leader, &tids);
    assert_ne!(published, without);
    wait_until("the derivation", || {
        seen(&mut pair.b.reader(), &tids) == published
    });
    assert_eq!(seen(&mut reader, &tids), published);
}

#[test]
fn the_read_port_refuses_each_write() {
    let dir = fresh_dir("read-port-writes");
    let pair = Pair::new(&dir);
    create(&pair.a.path);
    let (_a, _b) = pair.start(NEVER);
    let mut leader = pair.a.writer();
    let (_, serial) = load(&mut leader, OBJECT).unwrap();
    let [topic, consumer] = [TOPIC, CONSUMER].map(|name| Value::Binary(name.to_vec()));
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let name = Value::Binary(NAME.to_vec());
    let calls = [
        ("new_oids", vec![]),
        ("sequence_next", vec![Value::from("numbers")]),
        ("pack", vec![Value::F64(now.as_secs_f64())]),
        ("outbox_subscribe", vec![topic.clone(), consumer.clone()]),
        (
            "outbox_acknowledge",
            vec![topic.clone(), consumer.clone(), p64(serial)],
        ),
        ("outbox_unsubscribe", vec![topic, consumer]),
        ("derivation_put", derivation(serial)),
        (
            "derivation_delete",
            vec![p64(OBJECT), p64(serial), Value::from(KIND), name],
        ),
        ("derivation_drop", vec![Value::from(KIND), Value::from(10)]),
        ("lock_intent", vec![Value::Array(vec![p64(OBJECT)])]),
    ];
    for node in [&pair.a, &pair.b] {
        let mut conn = node.reader();
        for (method, args) in &calls {
            let fault = conn.call(method, args.clone()).expect_err(method);
            assert_eq!(fault.class, READ_ONLY_ERROR, "{method}");
        }
        begin(&mut conn, 1);
        stage(&mut conn, 1, OBJECT, serial, record(b"a write"));
        let fault = conn.call("vote", vec![Value::from(1)]).unwrap_err();
        assert_eq!(fault.class, READ_ONLY_ERROR);

        // A client that wants to write learns it at its start. The
        // connection stays open for the other way.
        let mut conn = Conn::open(node.read);
        let fault = conn.register("1", false).unwrap_err();
        assert_eq!(fault.class, READ_ONLY_ERROR);
        assert_eq!(u64_of(&conn.register("1", true).unwrap()), serial);
    }
}

#[test]
fn the_readers_of_a_standby_go_on_through_its_promotion() {
    let dir = fresh_dir("read-port-promotion");
    let pair = Pair::new(&dir);
    create(&pair.a.path);
    let (mut a, b) = pair.start(NEVER);
    let mut writer = pair.a.writer();
    let mut reader = pair.b.reader();
    let (_, serial) = load(&mut writer, OBJECT).unwrap();
    let first = commit(&mut writer, 1, &[(OBJECT, serial, record(b"1"))]).unwrap();
    invalidated(&mut reader, first);

    // The leader dies with a commit that no client saw.
    pair.relay.hold(true);
    begin(&mut writer, 1);
    stage(&mut writer, 1, OBJECT, first, record(b"2"));
    writer.call("vote", vec![Value::from(1)]).unwrap();
    writer.send_call("tpc_finish", vec![Value::from(1)]);
    wait_until("the standby holds the commit", || held(&b) > first);
    let second = held(&b);
    a.kill();
    // The dead leader publishes nothing.
    assert_eq!(reader.wait_for("invalidateTransaction", BEATS), None);
    assert_eq!(load(&mut reader, OBJECT).unwrap(), (record(b"1"), first));
    assert_eq!(last_tid(&mut pair.b.reader()), first);

    promote(&b);
    assert_eq!(invalidated(&mut reader, second), [OBJECT]);
    assert_eq!(load(&mut reader, OBJECT).unwrap(), (record(b"2"), second));
    let mut writer = pair.b.writer();
    let third = commit(&mut writer, 1, &[(OBJECT, second, record(b"3"))]).unwrap();
    assert_eq!(invalidated(&mut reader, third), [OBJECT]);
    assert_eq!(load(&mut reader, OBJECT).unwrap(), (record(b"3"), third));

    // The old leader takes readers again once it follows.
    pair.relay.hold(false);
    let a = pair.a.start(pair.b.replication, NEVER);
    wait_in_sync(&b);
    let mut old = pair.a.reader();
    assert_eq!(last_tid(&mut old), third);
    let fourth = commit(&mut writer, 1, &[(OBJECT, third, record(b"4"))]).unwrap();
    for conn in [&mut old, &mut reader] {
        assert_eq!(invalidated(conn, fourth), [OBJECT]);
    }
    assert!(a.standby);
}

#[test]
fn an_old_leader_that_returns_shows_no_commit_that_only_it_had() {
    let dir = fresh_dir("read-port-return");
    let pair = Pair::new(&dir);
    create(&pair.a.path);
    let (mut a, b) = pair.start(NEVER);
    let mut writer = pair.a.writer();
    let (_, serial) = load(&mut writer, OBJECT).unwrap();
    let mut reader = pair.b.reader();
    let first = commit(&mut writer, 1, &[(OBJECT, serial, record(b"1"))]).unwrap();
    invalidated(&mut reader, first);

    // Only the leader gets the next commit, and no client sees it.
    pair.relay.cut();
    let mut reader = pair.a.reader();
    begin(&mut writer, 1);
    stage(&mut writer, 1, OBJECT, first, record(b"nobody"));
    writer.call("vote", vec![Value::from(1)]).unwrap();
    writer.send_call("tpc_finish", vec![Value::from(1)]);
    assert_eq!(reader.wait_for("invalidateTransaction", BEATS), None);
    assert_eq!(load(&mut reader, OBJECT).unwrap(), (record(b"1"), first));
    a.kill();
    promote(&b);
    let mut writer = pair.b.writer();
    let second = commit(&mut writer, 1, &[(OBJECT, first, record(b"2"))]).unwrap();

    let _a = pair.a.start(pair.b.replication, NEVER);
    wait_in_sync(&b);
    let mut reader = pair.a.reader();
    assert_eq!(load(&mut reader, OBJECT).unwrap(), (record(b"2"), second));
    let told = reader.call("getInvalidations", vec![p64(first)]).unwrap();
    assert_eq!(
        told,
        Value::Array(vec![p64(second), Value::Array(vec![p64(OBJECT)])])
    );
}

#[test]
fn a_client_with_a_commit_that_the_store_lacks_drops_its_cache() {
    let dir = fresh_dir("read-port-lacks");
    let pair = Pair::new(&dir);
    create(&pair.a.path);
    // The leader goes alone soon, and acknowledges a commit that the standby
    // never gets.
    let (mut a, b) = pair.start("1");
    let mut writer = pair.a.writer();
    let (_, serial) = load(&mut writer, OBJECT).unwrap();
    pair.relay.cut();
    let lost = commit(&mut writer, 1, &[(OBJECT, serial, record(b"lost"))]).unwrap();
    a.kill();
    promote(&b);
    let mut writer = pair.b.writer();
    let next = commit(&mut writer, 1, &[(BLOB, serial, record(b"next"))]).unwrap();
    assert!(next > lost);

    // The invalidations after the lost commit do not name its object.
    for mut conn in [writer, pair.b.reader()] {
        let told = conn.call("getInvalidations", vec![p64(lost)]).unwrap();
        assert_eq!(told, Value::Nil);
        let told = conn.call("getInvalidations", vec![p64(serial)]).unwrap();
        assert_eq!(u64_of(&items(&told)[0]), next);
    }
}

#[test]
fn a_new_copy_closes_the_readers_of_the_standby() {
    let dir = fresh_dir("read-port-copy");
    let pair = Pair::new(&dir);
    create(&pair.a.path);
    let (a, _b) = pair.start("1");
    let mut writer = pair.a.writer();
    let mut reader = pair.b.reader();
    let before = last_tid(&mut reader);

    // The leader packs what the standby misses.
    pair.relay.cut();
    let mut serial = load(&mut writer, OBJECT).unwrap().1;
    for turn in 0..5 {
        let data = record(turn.to_string().as_bytes());
        serial = commit(&mut writer, 1, &[(OBJECT, serial, data)]).unwrap();
    }
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let args = vec![Value::F64(now.as_secs_f64()), Value::Boolean(true)];
    writer.call("pack", args).unwrap();
    // The readers go on without the leader.
    assert_eq!(last_tid(&mut reader), before);
    assert_eq!(load(&mut reader, OBJECT).unwrap().0, record(b"0"));

    pair.relay.mend();
    assert!(reader.closed_within(TIMEOUT));
    wait_in_sync(&a);
    let mut reader = pair.b.reader();
    assert_eq!(last_tid(&mut reader), serial);
    let next = commit(&mut writer, 1, &[(OBJECT, serial, record(b"next"))]).unwrap();
    assert_eq!(invalidated(&mut reader, next), [OBJECT]);
}

#[test]
fn a_server_without_a_peer_has_a_read_port_too() {
    let dir = fresh_dir("read-port-single");
    create(&dir);
    let read = free_address();
    let listen = read.to_string();
    let args = ["--path", s(&dir), "--read-listen", &listen];
    let mut server = Server::start(&args, &[]);
    let mut writer = server.client("1");
    wait_until("the read port", || {
        TcpStream::connect_timeout(&read, TIMEOUT).is_ok()
    });
    let mut reader = Conn::open_with(read, "1", true, EXTENSIONS);
    let (_, serial) = load(&mut reader, OBJECT).unwrap();
    let tid = commit(&mut writer, 1, &[(OBJECT, serial, record(b"1"))]).unwrap();
    assert_eq!(invalidated(&mut reader, tid), [OBJECT]);
    let (status, _) = server.terminate(TIMEOUT);
    assert!(status.success(), "{status}");
    assert!(reader.closed_within(TIMEOUT));
}

/// The index of the texts, and a document of the catalog.
const INDEX: &str = "Title";
const RID: i32 = 1000;

/// Create a store in `path` with a catalog of ten entries, and their texts.
fn create_catalog(path: &Path) -> CatalogModel {
    let store = open_store(path);
    let mut model = CatalogModel::new(10, &[("portal_type", IndexKind::Field)], &["getId"]);
    for i in 0..10 {
        let kind = if i % 2 == 0 { "Document" } else { "Folder" };
        catalog_entry(&mut model, i, kind);
    }
    catalog_testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
    let texts = (0..10).map(|i| TextOp::Set {
        index: INDEX,
        rid: RID + i,
        language: "en",
        text: if i % 3 == 0 { "kalo mite" } else { "kalo" },
    });
    let texts: Vec<_> = texts.collect();
    let settings = settings(INDEX);
    catalog_testing::commit_text(&store, model.oid(), &texts, Some(&settings), false).unwrap();
    model
}

fn catalog_entry(model: &mut CatalogModel, i: i32, kind: &str) {
    let values = [
        ("portal_type", Val::Str(kind.into())),
        ("getId", Val::Str(format!("{i:04}").into())),
    ];
    model.catalog(RID + i, &format!("/site/item-{i}"), &values);
}

/// Ask for a type, for a word through the catalog and for the word through
/// the text index, at the snapshot before `tid`. Return the replies without
/// the scores, which depend on the deleted texts that an index still counts,
/// or `None` when one of the indexes is not ready yet.
fn asked(conn: &mut Conn, catalog: u64, tid: u64) -> Option<Vec<Value>> {
    let words = catalog::text_query_clause(INDEX, atom(&["mite"]));
    let through = catalog::text_clause(INDEX, atom(&["mite"]));
    let mut replies = Vec::new();
    for clause in [of_type("Folder"), through] {
        let plan = plan(vec![clause], Some(&["getId"]), 10);
        let reply = catalog::query(conn, catalog, tid, &plan).unwrap();
        if get(&reply, "e").is_some() {
            return None;
        }
        assert!(rids_of(&reply).len() < 10);
        replies.push(without_scores(&reply));
    }
    let args = vec![p64(catalog), p64(tid), words, Value::Nil];
    let reply = conn.call("text_query", args).unwrap();
    if get(&reply, "e").is_some() {
        return None;
    }
    replies.push(without_scores(&reply));
    let args = vec![p64(catalog), Value::from(INDEX), p64(tid), Value::from(RID)];
    replies.push(conn.call("text_info", args).unwrap());
    Some(replies)
}

/// Return `reply` with its rids in their order, and without the scores.
fn without_scores(reply: &Value) -> Value {
    let mut rids = rids_of(reply);
    rids.sort_unstable();
    let rids = rids.into_iter().map(Value::from).collect();
    let rest = ["n", "a"].map(|key| get(reply, key).cloned().unwrap_or(Value::Nil));
    Value::Array([&[Value::Array(rids)][..], &rest].concat())
}

#[test]
fn the_queries_of_the_standby_give_the_answers_of_the_leader() {
    let dir = fresh_dir("read-port-catalog");
    let pair = Pair::new(&dir);
    let mut model = create_catalog(&pair.a.path);
    let (_a, b) = pair.start(NEVER);
    let catalog = model.oid();
    let mut writer = pair.a.writer();
    let (mut leader, mut standby) = (pair.a.reader(), pair.b.reader());
    let mut tids = vec![last_tid(&mut writer)];
    for conn in [&mut leader, &mut standby] {
        wait_until_some(|| asked(conn, catalog, tids[0] + 1));
    }

    for n in 0..5 {
        // Each commit changes a text and the type of an entry.
        let kind = if n % 2 == 0 { "Folder" } else { "Document" };
        catalog_entry(&mut model, 2, kind);
        let before = tids.last().unwrap() + 1;
        let text = format!("mite {n}").repeat(n + 1);
        let call = catalog::text_set(catalog, INDEX, RID + 1, &text, before);
        let records = model.records();
        let changed: Vec<_> = records
            .iter()
            .map(|(oid, data)| (*oid, data.clone()))
            .collect();
        let tid = commit_over_current(&mut writer, &changed, vec![call]);
        invalidated(&mut standby, tid);
        tids.push(tid);
        // The queries at the old tids too.
        for &tid in &tids {
            let answer = wait_until_some(|| asked(&mut leader, catalog, tid + 1));
            let same = wait_until_some(|| asked(&mut standby, catalog, tid + 1));
            assert_eq!(same, answer, "at {tid:016x}");
        }
    }

    // A commit that waits changes no answer at the last published tid.
    let last = *tids.last().unwrap();
    let answer = wait_until_some(|| asked(&mut leader, catalog, last + 1));
    pair.relay.hold(true);
    begin(&mut writer, 1);
    let (method, args) = catalog::text_set(catalog, INDEX, RID + 1, "nothing", last + 1);
    writer.send_async(method, args);
    writer.call("vote", vec![Value::from(1)]).unwrap();
    let finish = writer.send_call("tpc_finish", vec![Value::from(1)]);
    wait_until("the standby holds the commit", || held(&b) > last);
    let next = held(&b);
    for tid in [last + 1, next + 1] {
        let args = vec![
            p64(catalog),
            Value::from(INDEX),
            p64(tid),
            Value::from(RID + 1),
        ];
        let on_leader = leader.call("text_info", args.clone()).unwrap();
        assert_eq!(standby.call("text_info", args).unwrap(), on_leader);
    }
    assert_eq!(asked(&mut standby, catalog, last + 1), Some(answer.clone()));
    pair.relay.hold(false);
    assert_eq!(u64_of(&writer.reply_to(&finish).unwrap()), next);
    let changed = wait_until_some(|| asked(&mut leader, catalog, next + 1));
    assert_ne!(changed, answer);
    invalidated(&mut standby, next);
    let same = wait_until_some(|| asked(&mut standby, catalog, next + 1));
    assert_eq!(same, changed);
}

/// Call `ask` until it gives a value.
fn wait_until_some<T>(mut ask: impl FnMut() -> Option<T>) -> T {
    let deadline = std::time::Instant::now() + TIMEOUT;
    loop {
        if let Some(value) = ask() {
            return value;
        }
        assert!(std::time::Instant::now() < deadline, "no answer");
        thread::sleep(Duration::from_millis(20));
    }
}
