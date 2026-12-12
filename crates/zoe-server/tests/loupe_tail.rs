//! Acceptance test of the live tail and the writes-on-GET report of Loupe
//! (F15, F32, the screen row "Live tail").
//!
//! The tail of Loupe reads the feed of a storage (ADR 0062) from the admin
//! port of `zoe serve`, after the tid of its start. It shows each commit of
//! the feed once, in tid order, with its user, its description and the
//! class of each of its objects. A pause closes the stream, and the resume
//! reads the feed again after the last tid that the tail holds. So does
//! the tail after a lost stream, as at a restart of the server. The tests
//! wait for the tids of the feed, never for a time.
//!
//! The report counts, by class, the records of the transactions whose
//! extension holds `zoe.request_method` with GET or HEAD, as the metric
//! `zoe_writes_on_get_total` counts them. A transaction without the mark, a
//! deletion, a record whose class does not decode and a write of a
//! namespace count nothing. The report of a range reads the transactions
//! with the iterator: on a server, and on the store folder. The tail counts
//! the same from the messages of the feed.

mod common;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant};

use zoe_core::{Oid, Tid};
use zoe_loupe::{Folder, Requests, Server, Settings, Tail, TailState, TailStatus, WritesOnGet};

use common::{
    Conn, Server as Serve, Value, fresh_dir, new_oids, open_store, p64, s, spawn_lock, u64_of,
};

/// The longest time that a test waits for the tail.
const WAIT: Duration = Duration::from_secs(60);

/// The durable namespace that the tests write.
const NAMESPACE: &str = "loupe.tail.test";

const MAPPING: (&str, &str) = ("persistent.mapping", "PersistentMapping");
const LIST: (&str, &str) = ("persistent.list", "PersistentList");
const TREE: (&str, &str) = ("BTrees.OOBTree", "OOBTree");

/// Return `module.name` of a class.
fn class((module, name): (&str, &str)) -> String {
    format!("{module}.{name}")
}

/// A record of an instance of `class` whose state is a dict that holds
/// `value` under the key `v`.
fn instance((module, name): (&str, &str), value: &[u8]) -> Vec<u8> {
    assert!(value.len() < 256);
    let mut pickle = b"\x80\x03c".to_vec();
    pickle.extend_from_slice(format!("{module}\n{name}\n").as_bytes());
    pickle.extend_from_slice(b"q\x00.\x80\x03}q\x00X\x01\x00\x00\x00vq\x01C");
    pickle.push(value.len() as u8);
    pickle.extend_from_slice(value);
    pickle.extend_from_slice(b"q\x02s.");
    pickle
}

/// Start `zoe serve` on the store in `dir`, with an admin port.
fn serve(dir: &Path) -> Serve {
    Serve::start(&["--path", s(dir), "--admin-listen", "127.0.0.1:0"], &[])
}

/// The admin address of `server`.
fn admin(server: &Serve) -> SocketAddr {
    server.admin.expect("the server has an admin port")
}

/// Connect to `server` and register with the storage `1`. The connection
/// declares the extension `kv`.
fn client(server: &Serve) -> Conn {
    let mut conn = server.connect();
    conn.call(
        "register",
        vec![
            Value::from("1"),
            Value::Boolean(false),
            Value::Array(vec![Value::from("kv")]),
        ],
    )
    .unwrap();
    conn
}

/// A transaction that a test commits.
#[derive(Clone, Default)]
struct Txn {
    user: Vec<u8>,
    description: Vec<u8>,
    /// The value of `zoe.request_method` in the extension, if any.
    method: Option<&'static str>,
    /// Each `(oid, serial, record)` to store.
    stores: Vec<(u64, u64, Vec<u8>)>,
    /// Each `(oid, serial)` to delete.
    deletes: Vec<(u64, u64)>,
    /// Each `(key, value)` to write in the durable namespace `NAMESPACE`.
    writes: Vec<(Vec<u8>, Vec<u8>)>,
}

/// A transaction of the request method `method` that stores each record
/// of `stores`.
fn request(method: Option<&'static str>, stores: Vec<(u64, u64, Vec<u8>)>) -> Txn {
    Txn {
        method,
        stores,
        ..Txn::default()
    }
}

/// Commit `txn` through `conn`. Return its tid.
fn commit(conn: &mut Conn, txn: &Txn) -> u64 {
    let id = Value::from(1);
    let extension = match txn.method {
        Some(method) => vec![(Value::from("zoe.request_method"), Value::from(method))],
        None => Vec::new(),
    };
    conn.send_async(
        "tpc_begin",
        vec![
            id.clone(),
            Value::Binary(txn.user.clone()),
            Value::Binary(txn.description.clone()),
            Value::Map(extension),
            Value::Nil,
            Value::from(" "),
        ],
    );
    for (oid, serial, record) in &txn.stores {
        conn.send_async(
            "storea",
            vec![
                p64(*oid),
                p64(*serial),
                Value::Binary(record.clone()),
                id.clone(),
            ],
        );
    }
    for (oid, serial) in &txn.deletes {
        conn.send_async("deleteObject", vec![p64(*oid), p64(*serial), id.clone()]);
    }
    for (key, value) in &txn.writes {
        conn.send_async(
            "kv_set",
            vec![
                Value::from("durable"),
                Value::from(NAMESPACE),
                Value::Binary(key.clone()),
                Value::Binary(value.clone()),
                Value::Nil,
            ],
        );
    }
    conn.call("vote", vec![id.clone()]).unwrap();
    u64_of(&conn.call("tpc_finish", vec![id]).unwrap())
}

/// Commit `n` transactions that each store a new revision of `oid`, from
/// `serial` on. Return their tids.
fn commits(conn: &mut Conn, oid: u64, mut serial: u64, n: usize) -> Vec<u64> {
    (0..n)
        .map(|i| {
            let value = (i as u32).to_be_bytes();
            serial = commit(
                conn,
                &request(None, vec![(oid, serial, instance(MAPPING, &value))]),
            );
            serial
        })
        .collect()
}

/// Wait until the state of `tail` passes `until`, at most `WAIT`. Return
/// that state. The wait ends at each change of the state, never after a
/// guessed time.
fn follow(tail: &Tail, until: impl Fn(&TailState) -> bool) -> TailState {
    let deadline = Instant::now() + WAIT;
    loop {
        let state = tail.state();
        if until(&state) {
            return state;
        }
        let left = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or_else(|| panic!("the tail did not reach the state: {state:?}"));
        tail.wait(state.version, left);
    }
}

/// Wait until the tail holds the commit `tid`.
fn follow_to(tail: &Tail, tid: u64) -> TailState {
    follow(tail, |state| state.last >= Tid(tid))
}

/// The tids of the commits that `tail` holds, oldest first. Check that
/// their numbers follow each other from 1.
fn held(tail: &Tail) -> Vec<u64> {
    let commits = tail.commits();
    for (at, commit) in commits.iter().enumerate() {
        assert_eq!(commit.seq, at as u64 + 1, "the numbers of the tail");
    }
    commits.iter().map(|commit| commit.tid.0).collect()
}

/// The samples of `zoe_writes_on_get_total` of the storage `1`, by class.
fn metric(admin: SocketAddr) -> BTreeMap<String, u64> {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: zoe\r\n\r\n")
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert!(line.starts_with("HTTP/1.1 200"), "{line}");
    let mut body = String::new();
    reader.read_to_string(&mut body).unwrap();
    let prefix = "zoe_writes_on_get_total{storage=\"1\",class=\"";
    body.lines()
        .filter_map(|line| line.strip_prefix(prefix))
        .map(|rest| {
            let (class, count) = rest.split_once("\"} ").unwrap();
            (class.to_owned(), count.parse().unwrap())
        })
        .collect()
}

/// The count of each class of a report.
fn counts(report: &WritesOnGet) -> BTreeMap<String, u64> {
    report
        .by_class
        .iter()
        .map(|(class, writes)| (class.clone(), writes.count))
        .collect()
}

/// The report of the server at `addr` from `from` to `to`.
fn server_report(addr: SocketAddr, from: u64, to: u64) -> WritesOnGet {
    let server = Server::connect(&Settings::new(addr.to_string())).unwrap();
    let source: &dyn Requests = &server;
    source.writes_on_get(Tid(from), Tid(to)).unwrap()
}

#[test]
fn each_commit_of_a_client_shows_once_in_order_with_its_user_description_and_classes() {
    let dir = fresh_dir("fields");
    let server = serve(&dir);
    let mut conn = client(&server);
    let oids = new_oids(&mut conn, 3);
    // The tail starts after this commit, so it does not show it.
    let start = commit(
        &mut conn,
        &request(None, vec![(oids[0], 0, instance(MAPPING, b"0"))]),
    );
    let tail = Tail::start(&admin(&server).to_string(), "1", Tid(start)).unwrap();

    let first = commit(
        &mut conn,
        &Txn {
            user: b"editor".to_vec(),
            description: "café /front-page".as_bytes().to_vec(),
            method: Some("POST"),
            stores: vec![
                (oids[1], 0, instance(LIST, b"1")),
                (oids[2], 0, instance(TREE, b"1")),
            ],
            ..Txn::default()
        },
    );
    let second = commit(
        &mut conn,
        &Txn {
            user: b"caf\xe9".to_vec(),
            description: b"/folder/item".to_vec(),
            stores: vec![(oids[0], start, instance(MAPPING, b"2"))],
            deletes: vec![(oids[1], first)],
            ..Txn::default()
        },
    );
    let third = commit(
        &mut conn,
        &Txn {
            user: b"editor".to_vec(),
            description: b"a namespace only".to_vec(),
            writes: vec![(b"key".to_vec(), b"value".to_vec())],
            ..Txn::default()
        },
    );

    follow_to(&tail, third);
    let commits = tail.commits();
    let shown: Vec<_> = commits
        .iter()
        .map(|commit| {
            let objects: Vec<_> = commit
                .objects
                .iter()
                .map(|object| (object.oid, object.class.clone()))
                .collect();
            (
                commit.tid,
                commit.user.as_str(),
                commit.description.as_str(),
                commit.count,
                objects,
            )
        })
        .collect();
    assert_eq!(
        shown,
        vec![
            (
                Tid(first),
                "editor",
                "café /front-page",
                2,
                vec![
                    (Oid(oids[1]), Some(class(LIST))),
                    (Oid(oids[2]), Some(class(TREE))),
                ],
            ),
            (
                Tid(second),
                "caf\u{fffd}",
                "/folder/item",
                2,
                vec![(Oid(oids[0]), Some(class(MAPPING))), (Oid(oids[1]), None)],
            ),
            (Tid(third), "editor", "a namespace only", 0, vec![]),
        ]
    );
    assert_eq!(commits[0].method.as_deref(), Some("POST"));
    assert_eq!(commits[1].method, None);
    assert_eq!(held(&tail), [first, second, third]);
    let state = tail.state();
    assert_eq!(state.status, TailStatus::Following);
    assert_eq!(state.after, Tid(start));
    assert_eq!(state.last, Tid(third));
    assert_eq!(state.received, 3);
}

#[test]
fn after_a_pause_during_which_100_commits_were_made_the_tail_holds_each_of_them_once() {
    let dir = fresh_dir("pause");
    let server = serve(&dir);
    let mut conn = client(&server);
    let oid = new_oids(&mut conn, 1)[0];
    let start = commits(&mut conn, oid, 0, 1)[0];
    let tail = Tail::start(&admin(&server).to_string(), "1", Tid(start)).unwrap();

    let mut made = commits(&mut conn, oid, start, 3);
    follow_to(&tail, made[2]);
    tail.pause();
    assert_eq!(tail.state().status, TailStatus::Paused);

    let during = commits(&mut conn, oid, made[2], 100);
    // The pause closed the stream before these commits, so the tail holds
    // none of them.
    let paused = tail.state();
    assert_eq!(paused.status, TailStatus::Paused);
    assert_eq!(paused.last, Tid(made[2]));
    assert_eq!(held(&tail), made);

    tail.resume();
    made.extend(&during);
    let state = follow_to(&tail, made[made.len() - 1]);
    assert_eq!(state.status, TailStatus::Following);
    assert_eq!(held(&tail), made);
    assert_eq!(state.received, 103);
    assert!(state.connects >= 2, "the resume connects again: {state:?}");
}

#[test]
fn a_restart_of_the_server_in_between_loses_no_commit() {
    let dir = fresh_dir("restart");
    let mut server = serve(&dir);
    let mut conn = client(&server);
    let oid = new_oids(&mut conn, 1)[0];
    let start = commits(&mut conn, oid, 0, 1)[0];
    let tail = Tail::start(&admin(&server).to_string(), "1", Tid(start)).unwrap();

    let mut made = commits(&mut conn, oid, start, 3);
    follow_to(&tail, made[2]);
    // The tail may read these commits before the kill, or after the
    // restart from the store.
    made.extend(commits(&mut conn, oid, made[2], 3));
    server.kill();
    follow(&tail, |state| state.status != TailStatus::Following);
    server.restart();
    let mut conn = client(&server);
    made.extend(commits(&mut conn, oid, made[5], 3));

    let state = follow_to(&tail, made[8]);
    assert_eq!(held(&tail), made);
    assert_eq!(state.received, 9);
    assert!(state.connects >= 2, "the tail connects again: {state:?}");
}

#[test]
fn the_report_counts_the_records_of_get_and_head_transactions_as_the_metric_does() {
    let dir = fresh_dir("report");
    let mut server = serve(&dir);
    let mut conn = client(&server);
    let oids = new_oids(&mut conn, 10);
    let get = Some("GET");

    // A transaction of a GET request before the range of the report.
    let before = commit(
        &mut conn,
        &request(get, vec![(oids[0], 0, instance(MAPPING, b"0"))]),
    );
    let tail = Tail::start(&admin(&server).to_string(), "1", Tid(before)).unwrap();

    // Each transaction of the range, and what the test counts for it.
    let mut expected: BTreeMap<String, u64> = BTreeMap::new();
    let mut count = |of: (&str, &str), n: u64| *expected.entry(class(of)).or_default() += n;

    // New objects of a GET request count.
    let first = commit(
        &mut conn,
        &request(
            get,
            vec![
                (oids[1], 0, instance(MAPPING, b"1")),
                (oids[2], 0, instance(MAPPING, b"1")),
                (oids[3], 0, instance(LIST, b"1")),
            ],
        ),
    );
    count(MAPPING, 2);
    count(LIST, 1);
    // The transactions of other requests, and without a mark, count nothing.
    commit(
        &mut conn,
        &request(
            Some("POST"),
            vec![(oids[1], first, instance(MAPPING, b"2"))],
        ),
    );
    let unmarked = commit(
        &mut conn,
        &request(None, vec![(oids[3], first, instance(LIST, b"2"))]),
    );
    // A HEAD request counts, and the method has any case.
    let head = commit(
        &mut conn,
        &request(
            Some("HEAD"),
            vec![(oids[2], first, instance(MAPPING, b"3"))],
        ),
    );
    count(MAPPING, 1);
    commit(
        &mut conn,
        &request(Some("get"), vec![(oids[4], 0, instance(TREE, b"1"))]),
    );
    count(TREE, 1);
    // A deletion counts nothing; the store beside it counts.
    commit(
        &mut conn,
        &Txn {
            method: get,
            stores: vec![(oids[3], unmarked, instance(LIST, b"3"))],
            deletes: vec![(oids[2], head)],
            ..Txn::default()
        },
    );
    count(LIST, 1);
    // A record whose class does not decode counts nothing.
    commit(
        &mut conn,
        &request(
            get,
            vec![
                (oids[5], 0, b"not a pickle".to_vec()),
                (oids[6], 0, instance(TREE, b"2")),
            ],
        ),
    );
    count(TREE, 1);
    // A write of a namespace counts nothing.
    let last = commit(
        &mut conn,
        &Txn {
            method: get,
            writes: vec![(b"key".to_vec(), b"value".to_vec())],
            ..Txn::default()
        },
    );

    // The report of the range on the server.
    let report = server_report(server.addr, first, last);
    assert_eq!(counts(&report), expected);
    assert_eq!((report.from, report.to), (Tid(first), Tid(last)));
    assert_eq!(report.transactions, 6, "the GET and HEAD transactions");
    assert_eq!(report.records, expected.values().sum::<u64>());

    // The metric counts every transaction since the start of the server:
    // the report from the first tid gives the same counts.
    let whole = server_report(server.addr, 0, last);
    assert_eq!(counts(&whole), metric(admin(&server)));
    assert_eq!(whole.by_class[&class(MAPPING)].count, 4);

    // The tail counts the same from the messages of the feed.
    follow_to(&tail, last);
    assert_eq!(tail.report(), server_report(server.addr, before + 1, last));

    // The report of the store folder equals the report of the server.
    server.terminate(WAIT);
    let folder = {
        let _spawn = spawn_lock();
        Folder::open(&dir).unwrap()
    };
    let source: &dyn Requests = &folder;
    assert_eq!(source.writes_on_get(Tid(first), Tid(last)).unwrap(), report);
    assert_eq!(source.writes_on_get(Tid(0), Tid(last)).unwrap(), whole);
}

/// The extension pickle of `{"zoe.request_method": "GET"}`.
const MARKED: &[u8] =
    b"\x80\x03}q\x00X\x12\x00\x00\x00zoe.request_methodq\x01X\x03\x00\x00\x00GETq\x02s.";

/// The extension pickle of `{"zoe.request_method": "GET", "n": 2 ** 70}`.
/// msgpack cannot carry the int, so `zoe serve` cannot give the extension.
const UNREAD: &[u8] = b"\x80\x03}q\x00(X\x12\x00\x00\x00zoe.request_methodq\x01X\x03\x00\x00\x00GETq\x02X\x01\x00\x00\x00nq\x03\x8a\x09\x00\x00\x00\x00\x00\x00\x00\x00\x40u.";

#[test]
fn a_transaction_whose_extension_the_server_cannot_give_counts_as_unread() {
    let dir = fresh_dir("unread");
    let record = instance(MAPPING, b"1");
    {
        let store = open_store(&dir);
        for (tid, extension) in [(0x10, MARKED), (0x20, UNREAD), (0x30, MARKED)] {
            let mut txn = store
                .tpc_begin_restore(Tid(tid), b"user", b"description", extension)
                .unwrap();
            txn.restore(Oid(1), Some(record.as_slice())).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
    }
    let mut server = serve(&dir);

    // The server fails `iterator_next` for 0x20 with `ValueError`, after
    // its iterator moved past it. The walk goes on, and counts 0x20 as a
    // transaction without the mark.
    let report = server_report(server.addr, 0, 0x30);
    assert_eq!((report.transactions, report.unread), (2, 1));
    assert_eq!(counts(&report), BTreeMap::from([(class(MAPPING), 2)]));

    // The feed gives the extension of 0x20 as `null`, so the tail counts
    // the same.
    let tail = Tail::start(&admin(&server).to_string(), "1", Tid(0)).unwrap();
    follow_to(&tail, 0x30);
    assert_eq!(tail.state().received, 3);
    assert_eq!(tail.report(), server_report(server.addr, 1, 0x30));

    // The folder decodes the extension of 0x20 and counts its mark.
    server.terminate(WAIT);
    let folder = {
        let _spawn = spawn_lock();
        Folder::open(&dir).unwrap()
    };
    let source: &dyn Requests = &folder;
    let report = source.writes_on_get(Tid(0), Tid(0x30)).unwrap();
    assert_eq!((report.transactions, report.unread), (3, 0));
    assert_eq!(counts(&report), BTreeMap::from([(class(MAPPING), 3)]));
}
