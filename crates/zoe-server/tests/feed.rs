//! Acceptance test of the feed (F23, ADR 0062): `GET /feed` on the admin
//! port of `zoe serve`, and `zoe feed`.
//!
//! `GET /feed?storage=NAME&from=TID` streams one JSON object per line, one
//! for each transaction after `from`, in tid order, once: first the
//! transaction rows of the store, then each commit after the hub published
//! it. A message holds the tid, the user, the description, the extension
//! and the pairs `[oid, class]` of the records of the transaction. The
//! class comes from the class pickle of the record at that tid, and a
//! deletion has no class. An empty line is a heartbeat, which a consumer
//! skips.
//!
//! A consumer keeps its own tid. It connects again with the tid of the last
//! message that it handled, also after a kill of the server, and gets each
//! transaction after it once. A start tid whose row a pack removed gets 410
//! with the first tid that the store holds.
//!
//! `zoe feed --admin HOST:PORT --storage-name NAME --after TID` prints the lines
//! of the stream, and connects again from its last tid when the stream
//! ends. A 403 of the port, for the stream or for an acknowledgement, ends
//! the command with its message. The first connect that fails writes one
//! line to stderr, and so does the stream that then starts. An
//! acknowledgement without a reply does not stop the lines.

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};

mod common;

use common::{
    Conn, Server, Value, assert_exit, fresh_dir, new_oids, p64, s, spawn_lock, spawn_until_output,
    u64_of, zoe, zoe_command,
};

/// The longest time that a test waits for a line of a feed.
const WAIT: Duration = Duration::from_secs(30);

/// The time after which a test takes the absence of a message as final.
const QUIET: Duration = Duration::from_millis(500);

/// The most streams that the server serves at once (ADR 0062, section 7).
const MAX_FEEDS: usize = 32;

/// The durable namespace that the tests write.
const NAMESPACE: &str = "feed.test";

/// The class of `common::record` and of `instance(MAPPING, ...)`.
const MAPPING: (&str, &str) = ("persistent.mapping", "PersistentMapping");
const TREE: (&str, &str) = ("BTrees.OOBTree", "OOBTree");
const LIST: (&str, &str) = ("persistent.list", "PersistentList");

/// Return `module.name` of a class.
fn class((module, name): (&str, &str)) -> Option<String> {
    Some(format!("{module}.{name}"))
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
fn serve(dir: &Path) -> Server {
    Server::start(&["--path", s(dir), "--admin-listen", "127.0.0.1:0"], &[])
}

/// The admin address of `server`.
fn admin(server: &Server) -> SocketAddr {
    server.admin.expect("the server has an admin port")
}

/// Connect to `server` and register with the storage `name`. The
/// connection declares the extension `kv`.
fn client(server: &Server, name: &str) -> Conn {
    let mut conn = server.connect();
    conn.call(
        "register",
        vec![
            Value::from(name),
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
    /// The extension, as a msgpack map.
    extension: Vec<(Value, Value)>,
    /// Each `(oid, serial, record)` to store.
    stores: Vec<(u64, u64, Vec<u8>)>,
    /// Each `(oid, serial)` to delete.
    deletes: Vec<(u64, u64)>,
    /// Each `(key, value)` to write in the durable namespace `NAMESPACE`.
    writes: Vec<(Vec<u8>, Vec<u8>)>,
}

/// A transaction that stores `record` for `oid` over `serial`.
fn store(oid: u64, serial: u64, record: Vec<u8>) -> Txn {
    Txn {
        stores: vec![(oid, serial, record)],
        ..Txn::default()
    }
}

/// Commit `txn` through `conn`, which declared the extension `kv`. Return
/// its tid.
fn commit(conn: &mut Conn, txn: &Txn) -> u64 {
    let id = Value::from(1);
    conn.send_async(
        "tpc_begin",
        vec![
            id.clone(),
            Value::Binary(txn.user.clone()),
            Value::Binary(txn.description.clone()),
            Value::Map(txn.extension.clone()),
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
            serial = commit(conn, &store(oid, serial, instance(MAPPING, &[i as u8])));
            serial
        })
        .collect()
}

/// Read the status line and the headers of a reply. The header names are
/// in lower case.
fn read_head(reader: &mut BufReader<TcpStream>) -> (u16, Vec<(String, String)>) {
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let status = line
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("not a status line: {line:?}"));
    let mut headers = Vec::new();
    loop {
        line.clear();
        reader.read_line(&mut line).unwrap();
        let field = line.trim_end();
        if field.is_empty() {
            return (status, headers);
        }
        let (name, value) = field.split_once(':').unwrap();
        headers.push((name.to_ascii_lowercase(), value.trim().to_owned()));
    }
}

/// The value of the header `name`, in lower case.
fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

/// Send the request `head` to `admin`, and read the whole reply. Return
/// its status, its headers and its body.
fn send(admin: SocketAddr, head: &str) -> (u16, Vec<(String, String)>, Vec<u8>) {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream.write_all(head.as_bytes()).unwrap();
    let mut reader = BufReader::new(stream);
    let (status, headers) = read_head(&mut reader);
    let mut body = Vec::new();
    reader.read_to_end(&mut body).unwrap();
    (status, headers, body)
}

/// The value of the sample `name{storage="STORAGE"}` of `/metrics`.
fn metric(admin: SocketAddr, name: &str, storage: &str) -> Option<f64> {
    let (status, _, body) = send(admin, "GET /metrics HTTP/1.1\r\nHost: zoe\r\n\r\n");
    assert_eq!(status, 200);
    let prefix = format!("{name}{{storage=\"{storage}\"}} ");
    String::from_utf8(body)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(&prefix).map(|v| v.parse().unwrap()))
}

/// A refusal of the admin port: its status, its headers and the JSON
/// object of its body.
#[derive(Debug)]
struct Refusal {
    status: u16,
    headers: Vec<(String, String)>,
    body: Json,
}

/// What the next read of a stream gives.
enum Next {
    /// A line that is not empty, with its `\n`.
    Line(Vec<u8>),
    /// No line within the wait.
    Quiet,
    /// The server closed the stream.
    End,
}

/// One message of a feed.
#[derive(Debug, Clone, PartialEq)]
struct Message {
    tid: u64,
    user: String,
    description: String,
    extension: Json,
    /// The pairs `[oid, class]`, with `None` for a class of `null`.
    objects: Vec<(u64, Option<String>)>,
}

impl Message {
    /// Read a line of a stream. Check its form.
    fn parse(line: &[u8]) -> Message {
        let text = String::from_utf8_lossy(line);
        assert!(text.ends_with('\n'), "a line without its end: {text:?}");
        assert!(
            text.starts_with("{\"tid\":\"0x"),
            "the tid comes first: {text:?}"
        );
        let value: Json = serde_json::from_slice(line)
            .unwrap_or_else(|error| panic!("not JSON: {error}: {text:?}"));
        let object = value.as_object().expect("a message is an object");
        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["description", "extension", "objects", "tid", "user"],
            "{text:?}"
        );
        let objects = value["objects"]
            .as_array()
            .expect("the objects are an array")
            .iter()
            .map(|pair| match pair.as_array().map(Vec::as_slice) {
                Some([Json::String(oid), Json::Null]) => (id_of(oid), None),
                Some([Json::String(oid), Json::String(class)]) => (id_of(oid), Some(class.clone())),
                _ => panic!("not a pair [oid, class]: {pair}"),
            })
            .collect();
        Message {
            tid: id_of(value["tid"].as_str().expect("the tid is a string")),
            user: value["user"].as_str().expect("the user is a string").into(),
            description: value["description"]
                .as_str()
                .expect("the description is a string")
                .into(),
            extension: value["extension"].clone(),
            objects,
        }
    }
}

/// An open stream of the feed.
struct Feed {
    reader: BufReader<TcpStream>,
    /// The tid of the header `Zoe-Last-Tid`.
    last_tid: u64,
    /// The bytes of a line that did not end yet.
    partial: Vec<u8>,
}

impl Feed {
    /// Send `GET /feed?QUERY` to `admin`. Return the stream after its
    /// head, or the refusal.
    fn open(admin: SocketAddr, query: &str) -> Result<Feed, Refusal> {
        let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        write!(stream, "GET /feed?{query} HTTP/1.1\r\nHost: zoe\r\n\r\n").unwrap();
        let mut reader = BufReader::new(stream);
        let (status, headers) = read_head(&mut reader);
        if status != 200 {
            let mut body = Vec::new();
            reader.read_to_end(&mut body).unwrap();
            assert_eq!(
                header(&headers, "content-type"),
                Some("application/json"),
                "{status}"
            );
            let body = serde_json::from_slice(&body)
                .unwrap_or_else(|error| panic!("{error}: {:?}", String::from_utf8_lossy(&body)));
            return Err(Refusal {
                status,
                headers,
                body,
            });
        }
        assert_eq!(
            header(&headers, "content-type"),
            Some("application/x-ndjson")
        );
        assert_eq!(header(&headers, "content-length"), None);
        let last_tid = id_of(header(&headers, "zoe-last-tid").expect("a Zoe-Last-Tid header"));
        Ok(Feed {
            reader,
            last_tid,
            partial: Vec::new(),
        })
    }

    /// Read the next line that is not empty, within `wait`. Skip the empty
    /// lines, the heartbeats.
    fn line(&mut self, wait: Duration) -> Next {
        let deadline = Instant::now() + wait;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Next::Quiet;
            }
            self.reader.get_ref().set_read_timeout(Some(left)).unwrap();
            match self.reader.read_until(b'\n', &mut self.partial) {
                Ok(0) => return Next::End,
                Ok(_) if self.partial.ends_with(b"\n") => {
                    let line = std::mem::take(&mut self.partial);
                    if line != b"\n" {
                        return Next::Line(line);
                    }
                }
                // The stream ended inside a line.
                Ok(_) => return Next::End,
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(error) if error.kind() == ErrorKind::ConnectionReset => return Next::End,
                Err(error) => panic!("the stream failed: {error}"),
            }
        }
    }

    /// Read the next line of a message, as the server sent it.
    fn raw(&mut self) -> Vec<u8> {
        match self.line(WAIT) {
            Next::Line(line) => line,
            Next::Quiet => panic!("no message within {WAIT:?}"),
            Next::End => panic!("the stream ended"),
        }
    }

    /// Read the next message.
    fn message(&mut self) -> Message {
        Message::parse(&self.raw())
    }

    /// Read the next `n` messages.
    fn messages(&mut self, n: usize) -> Vec<Message> {
        (0..n).map(|_| self.message()).collect()
    }

    /// Read the tids of the next `n` messages.
    fn tids(&mut self, n: usize) -> Vec<u64> {
        self.messages(n).iter().map(|m| m.tid).collect()
    }

    /// Check that no message comes within `QUIET`, and that the stream
    /// stays open.
    fn assert_quiet(&mut self) {
        match self.line(QUIET) {
            Next::Quiet => {}
            Next::Line(line) => panic!("one message too many: {}", String::from_utf8_lossy(&line)),
            Next::End => panic!("the stream ended"),
        }
    }

    /// Tell if the server ends the stream within `WAIT`, after the
    /// messages that come before the end.
    fn ends(&mut self) -> bool {
        loop {
            match self.line(WAIT) {
                Next::End => return true,
                Next::Quiet => return false,
                Next::Line(_) => {}
            }
        }
    }
}

/// Open the feed of `storage` from `from`.
fn feed(admin: SocketAddr, storage: &str, from: u64) -> Feed {
    Feed::open(admin, &format!("storage={storage}&from={}", repr(from)))
        .unwrap_or_else(|refusal| panic!("the feed was refused: {refusal:?}"))
}

/// Wait until the hub of `storage` has published `tid`. The client that
/// commits gets the reply of `tpc_finish` before the hub publishes the tid
/// (ADR 0062). So a stream that opens just after a commit can start before
/// that tid. Each probe is a stream from `tid`. Its `Zoe-Last-Tid` is the
/// last published tid. Then wait until the server ends the probes, so the
/// gauge of the clients counts only the streams of the test.
fn published(admin: SocketAddr, storage: &str, tid: u64) {
    let clients = || metric(admin, "zoe_feed_clients", storage).unwrap_or(0.0);
    let before = clients();
    let deadline = Instant::now() + WAIT;
    while feed(admin, storage, tid).last_tid < tid {
        assert!(
            Instant::now() < deadline,
            "the hub did not publish {tid:#x} within {WAIT:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    while clients() != before {
        assert!(
            Instant::now() < deadline,
            "the probes of the feed did not end within {WAIT:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Return the refusal of `GET /feed?QUERY`.
fn refusal(admin: SocketAddr, query: &str) -> Refusal {
    match Feed::open(admin, query) {
        Ok(_) => panic!("the feed {query:?} started"),
        Err(refusal) => refusal,
    }
}

#[test]
fn a_feed_from_tid_zero_gives_each_transaction_once_in_tid_order_with_its_fields() {
    let dir = fresh_dir("from-zero");
    let server = serve(&dir);
    let mut conn = client(&server, "1");
    let oids = new_oids(&mut conn, 2);
    let (a, b) = (oids[0], oids[1]);

    let first = commit(
        &mut conn,
        &Txn {
            user: b"editor".to_vec(),
            description: "café /front-page".as_bytes().to_vec(),
            extension: vec![
                (Value::from("zoe.request_method"), Value::from("POST")),
                (Value::from("n"), Value::from(3)),
                (
                    Value::from("tags"),
                    Value::Array(vec![Value::from("a"), Value::from("b")]),
                ),
                (
                    Value::from("nested"),
                    Value::Map(vec![(Value::from("k"), Value::Boolean(true))]),
                ),
                (Value::from("none"), Value::Nil),
                (Value::from("raw"), Value::Binary(b"bytes".to_vec())),
            ],
            stores: vec![
                (a, 0, instance(MAPPING, b"1")),
                (b, 0, instance(TREE, b"1")),
            ],
            ..Txn::default()
        },
    );
    // The class of `a` changes: each message gives the class of the record
    // at its tid.
    let second = commit(&mut conn, &store(a, first, instance(LIST, b"2")));
    let third = commit(
        &mut conn,
        &Txn {
            user: b"caf\xe9".to_vec(),
            description: b"bytes that are not UTF-8".to_vec(),
            stores: vec![(b, first, instance(TREE, b"3"))],
            ..Txn::default()
        },
    );

    published(admin(&server), "1", third);
    let mut stream = feed(admin(&server), "1", 0);
    assert_eq!(stream.last_tid, third);
    let messages = stream.messages(3);
    assert_eq!(
        messages[0],
        Message {
            tid: first,
            user: "editor".into(),
            description: "café /front-page".into(),
            extension: json!({
                "zoe.request_method": "POST",
                "n": 3,
                "tags": ["a", "b"],
                "nested": {"k": true},
                "none": null,
                "raw": "bytes",
            }),
            objects: vec![(a, class(MAPPING)), (b, class(TREE))],
        }
    );
    assert_eq!(
        messages[1],
        Message {
            tid: second,
            user: String::new(),
            description: String::new(),
            extension: json!({}),
            objects: vec![(a, class(LIST))],
        }
    );
    assert_eq!(messages[2].tid, third);
    assert_eq!(messages[2].user, "caf\u{fffd}");
    assert_eq!(messages[2].objects, [(b, class(TREE))]);
    stream.assert_quiet();

    assert_eq!(metric(admin(&server), "zoe_feed_clients", "1"), Some(1.0));
    assert_eq!(
        metric(admin(&server), "zoe_feed_messages_total", "1"),
        Some(3.0)
    );
}

#[test]
fn a_feed_from_a_tid_in_the_middle_starts_just_after_it() {
    let dir = fresh_dir("middle");
    let server = serve(&dir);
    let mut conn = client(&server, "1");
    let oid = new_oids(&mut conn, 1)[0];
    let tids = commits(&mut conn, oid, 0, 5);
    published(admin(&server), "1", tids[4]);

    let mut stream = feed(admin(&server), "1", tids[1]);
    assert_eq!(stream.tids(3), tids[2..]);
    stream.assert_quiet();

    // A tid that has no row starts the stream after it too.
    let mut stream = feed(admin(&server), "1", tids[1] + 1);
    assert_eq!(stream.tids(3), tids[2..]);
    stream.assert_quiet();

    // From the last tid, the stream waits for the next commit.
    let mut stream = feed(admin(&server), "1", tids[4]);
    assert_eq!(stream.last_tid, tids[4]);
    stream.assert_quiet();
}

#[test]
fn a_commit_made_while_the_stream_is_open_comes_after_the_replay_once() {
    let dir = fresh_dir("live");
    let server = serve(&dir);
    let mut conn = client(&server, "1");
    let oid = new_oids(&mut conn, 1)[0];
    let replayed = commits(&mut conn, oid, 0, 3);
    published(admin(&server), "1", replayed[2]);

    let mut stream = feed(admin(&server), "1", 0);
    assert_eq!(stream.last_tid, replayed[2]);
    assert_eq!(stream.tids(3), replayed);

    let live = commits(&mut conn, oid, replayed[2], 1);
    assert_eq!(stream.tids(1), live);
    assert!(live[0] > stream.last_tid);
    stream.assert_quiet();

    // Commits that come while the consumer reads nothing wait for it.
    let more = commits(&mut conn, oid, live[0], 2);
    assert_eq!(stream.tids(2), more);
    stream.assert_quiet();
}

#[test]
fn a_deletion_has_no_class() {
    let dir = fresh_dir("deletion");
    let server = serve(&dir);
    let mut conn = client(&server, "1");
    let oids = new_oids(&mut conn, 2);
    let (a, b) = (oids[0], oids[1]);
    let stored = commit(
        &mut conn,
        &Txn {
            stores: vec![
                (a, 0, instance(MAPPING, b"1")),
                (b, 0, instance(TREE, b"1")),
            ],
            ..Txn::default()
        },
    );
    let deleted = commit(
        &mut conn,
        &Txn {
            stores: vec![(b, stored, instance(TREE, b"2"))],
            deletes: vec![(a, stored)],
            ..Txn::default()
        },
    );

    let mut stream = feed(admin(&server), "1", stored);
    let message = stream.message();
    assert_eq!(message.tid, deleted);
    assert_eq!(message.objects, [(a, None), (b, class(TREE))]);
}

#[test]
fn a_commit_that_writes_only_a_namespace_gives_a_message_with_no_pair() {
    let dir = fresh_dir("namespace");
    let server = serve(&dir);
    let mut conn = client(&server, "1");
    let tid = commit(
        &mut conn,
        &Txn {
            user: b"indexer".to_vec(),
            description: b"queue".to_vec(),
            writes: vec![(b"key".to_vec(), b"value".to_vec())],
            ..Txn::default()
        },
    );

    let mut stream = feed(admin(&server), "1", 0);
    assert_eq!(
        stream.message(),
        Message {
            tid,
            user: "indexer".into(),
            description: "queue".into(),
            extension: json!({}),
            objects: vec![],
        }
    );
    stream.assert_quiet();
}

#[test]
fn two_storages_give_two_feeds_that_do_not_mix() {
    let (a, b) = (fresh_dir("storage-a"), fresh_dir("storage-b"));
    let server = Server::start(
        &[
            "--storage",
            &format!("a={}", s(&a)),
            "--storage",
            &format!("b={}", s(&b)),
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let (mut on_a, mut on_b) = (client(&server, "a"), client(&server, "b"));
    let (oid_a, oid_b) = (new_oids(&mut on_a, 1)[0], new_oids(&mut on_b, 1)[0]);
    let (mut tids_a, mut tids_b) = (Vec::new(), Vec::new());
    let (mut serial_a, mut serial_b) = (0, 0);
    for i in 0..3u8 {
        let mut txn = store(oid_a, serial_a, instance(MAPPING, &[i]));
        txn.description = format!("a{i}").into_bytes();
        serial_a = commit(&mut on_a, &txn);
        tids_a.push(serial_a);
        let mut txn = store(oid_b, serial_b, instance(TREE, &[i]));
        txn.description = format!("b{i}").into_bytes();
        serial_b = commit(&mut on_b, &txn);
        tids_b.push(serial_b);
    }

    let mut feed_a = feed(admin(&server), "a", 0);
    let mut feed_b = feed(admin(&server), "b", 0);
    let messages_a = feed_a.messages(3);
    let messages_b = feed_b.messages(3);
    feed_a.assert_quiet();
    feed_b.assert_quiet();
    assert_eq!(messages_a.iter().map(|m| m.tid).collect::<Vec<_>>(), tids_a);
    assert_eq!(messages_b.iter().map(|m| m.tid).collect::<Vec<_>>(), tids_b);
    for (i, (a, b)) in messages_a.iter().zip(&messages_b).enumerate() {
        assert_eq!(a.description, format!("a{i}"));
        assert_eq!(a.objects, [(oid_a, class(MAPPING))]);
        assert_eq!(b.description, format!("b{i}"));
        assert_eq!(b.objects, [(oid_b, class(TREE))]);
    }

    // A commit on one storage goes only to its own feed.
    let live = commit(&mut on_b, &store(oid_b, serial_b, instance(TREE, b"x")));
    assert_eq!(feed_b.tids(1), [live]);
    feed_a.assert_quiet();
}

#[test]
fn a_feed_from_a_tid_that_a_pack_removed_gets_the_error_with_the_first_tid() {
    let dir = fresh_dir("packed");
    // No root reaches the objects of the test, so the pack runs without its
    // garbage collection.
    let server = Server::start(
        &[
            "--path",
            s(&dir),
            "--admin-listen",
            "127.0.0.1:0",
            "--pack-gc=false",
        ],
        &[],
    );
    let mut conn = client(&server, "1");
    let oids = new_oids(&mut conn, 2);
    let (a, b) = (oids[0], oids[1]);
    // The pack removes the record of `a` at `first`, which `second`
    // replaced, and so the row of `first`. It keeps the rows of `second`
    // and `third`, which hold the current records.
    let first = commit(&mut conn, &store(a, 0, instance(MAPPING, b"1")));
    let second = commit(&mut conn, &store(a, first, instance(MAPPING, b"2")));
    let third = commit(&mut conn, &store(b, 0, instance(TREE, b"1")));
    // A pack time far ahead packs at the last published tid.
    conn.call("pack", vec![Value::F64(4.0e9), Value::Boolean(true)])
        .unwrap();

    let refused = refusal(admin(&server), &format!("storage=1&from={}", repr(first)));
    assert_eq!(refused.status, 410);
    assert_eq!(refused.body["error"], "packed");
    assert_eq!(refused.body["first"], repr(second));
    assert_eq!(refused.body["watermark"], repr(third));
    assert!(refused.body["message"].is_string());

    // From tid 0, the feed gives each row that the store holds.
    let mut stream = feed(admin(&server), "1", 0);
    assert_eq!(stream.tids(2), [second, third]);
    stream.assert_quiet();
    // A tid whose row the store holds starts a feed, also before the
    // watermark (ADR 0062, section 6).
    let mut stream = feed(admin(&server), "1", second);
    assert_eq!(stream.tids(1), [third]);
    stream.assert_quiet();
    // The watermark starts a feed.
    let mut stream = feed(admin(&server), "1", third);
    stream.assert_quiet();
}

#[test]
fn a_consumer_that_reads_nothing_does_not_delay_a_commit() {
    let dir = fresh_dir("stalled");
    let server = serve(&dir);
    let mut conn = client(&server, "1");
    let oid = new_oids(&mut conn, 1)[0];
    // This consumer reads nothing. Its messages fill the buffers of the
    // socket long before the last commit.
    let mut stalled = feed(admin(&server), "1", 0);
    let description = vec![b'd'; 64 * 1024];
    let mut serial = 0;
    let mut tids = Vec::new();
    let mut slowest = Duration::ZERO;
    for i in 0..200 {
        let started = Instant::now();
        let mut txn = store(oid, serial, instance(MAPPING, &[i as u8]));
        txn.description.clone_from(&description);
        serial = commit(&mut conn, &txn);
        slowest = slowest.max(started.elapsed());
        tids.push(serial);
    }
    assert!(
        slowest < Duration::from_secs(5),
        "a commit took {slowest:?} while a consumer read nothing"
    );

    // The consumer only lagged: it gets every message, in order.
    let messages = stalled.messages(tids.len());
    assert_eq!(messages.iter().map(|m| m.tid).collect::<Vec<_>>(), tids);
    assert!(
        messages
            .iter()
            .all(|m| m.description.len() == description.len())
    );
    stalled.assert_quiet();
}

#[test]
fn the_feeds_have_their_own_bound_and_the_probes_keep_theirs() {
    let dir = fresh_dir("bound");
    let server = serve(&dir);
    let admin = admin(&server);
    let mut streams: Vec<Feed> = (0..MAX_FEEDS).map(|_| feed(admin, "1", 0)).collect();

    let busy = refusal(admin, "storage=1&from=0x00");
    assert_eq!(busy.status, 503);
    assert_eq!(busy.body["error"], "busy");
    assert_eq!(header(&busy.headers, "retry-after"), Some("1"));

    // The streams hold no place of the probes.
    let (status, _, body) = send(admin, "GET /readyz HTTP/1.1\r\nHost: zoe\r\n\r\n");
    assert_eq!((status, body.as_slice()), (200, &b"1: ready\n"[..]));

    // A consumer that closes gives its place back.
    drop(streams.pop());
    let deadline = Instant::now() + WAIT;
    loop {
        match Feed::open(admin, "storage=1&from=0x00") {
            Ok(stream) => {
                streams.push(stream);
                break;
            }
            Err(refusal) if refusal.status == 503 && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(refusal) => panic!("the place did not come back: {refusal:?}"),
        }
    }
    assert_eq!(
        metric(admin, "zoe_feed_clients", "1"),
        Some(MAX_FEEDS as f64)
    );
}

#[test]
fn a_bad_request_gets_the_error_of_the_record() {
    let dir = fresh_dir("errors");
    let server = serve(&dir);
    let admin = admin(&server);

    let unknown = refusal(admin, "storage=nope&from=0x00");
    assert_eq!(unknown.status, 404);
    assert_eq!(unknown.body["error"], "unknown_storage");
    for query in [
        "from=0x00",
        "storage=1",
        "storage=1&from=12",
        "storage=1&from=0x",
        "storage=1&from=0x00000000000000001",
        "storage=1&from=0x00&storage=1",
        "storage=1&from=0x00&other=1",
        "storage=1&from=0x00&consumer=indexer",
    ] {
        let refused = refusal(admin, query);
        assert_eq!(refused.status, 400, "{query}");
        assert_eq!(refused.body["error"], "bad_request", "{query}");
    }
    let (status, headers, body) = send(
        admin,
        "POST /feed?storage=1&from=0x00 HTTP/1.1\r\nHost: zoe\r\n\r\n",
    );
    assert_eq!(status, 405);
    assert_eq!(header(&headers, "allow"), Some("GET"));
    let body: Json = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"], "method_not_allowed");
}

#[test]
fn a_kill_a_restart_and_a_feed_from_the_last_tid_give_the_missing_transactions_and_no_other() {
    let dir = fresh_dir("kill");
    let mut server = serve(&dir);
    let mut conn = client(&server, "1");
    let oid = new_oids(&mut conn, 1)[0];
    let handled = commits(&mut conn, oid, 0, 4);
    let mut stream = feed(admin(&server), "1", 0);
    assert_eq!(stream.tids(4), handled);
    let last = handled[3];

    let mut missing = commits(&mut conn, oid, last, 3);
    server.kill();
    // The kill ends the stream.
    assert!(stream.ends());
    server.restart();
    let mut conn = client(&server, "1");
    missing.extend(commits(&mut conn, oid, missing[2], 1));

    let mut stream = feed(admin(&server), "1", last);
    assert_eq!(stream.tids(missing.len()), missing);
    stream.assert_quiet();
}

/// Read the lines of a stream of a child on a thread, and send each to the
/// channel.
fn lines_of(stream: impl BufRead + Send + 'static) -> mpsc::Receiver<Vec<u8>> {
    let (send, lines) = mpsc::channel();
    std::thread::spawn(move || {
        let mut stream = stream;
        loop {
            let mut line = Vec::new();
            match stream.read_until(b'\n', &mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {
                    if send.send(line).is_err() {
                        return;
                    }
                }
            }
        }
    });
    lines
}

#[test]
fn zoe_feed_prints_the_lines_of_the_stream_and_connects_again_after_a_restart() {
    let dir = fresh_dir("command");
    let mut server = serve(&dir);
    let address = admin(&server).to_string();
    let mut conn = client(&server, "1");
    let oid = new_oids(&mut conn, 1)[0];
    let tids = commits(&mut conn, oid, 0, 3);
    let mut stream = feed(admin(&server), "1", 0);
    let lines: Vec<Vec<u8>> = (0..3).map(|_| stream.raw()).collect();
    drop(stream);

    // `--storage-name` is `1` by default.
    let mut command = zoe_command(&["feed", "--admin", &address, "--after", "0x00"], &[]);
    command.stderr(Stdio::inherit());
    let (mut child, stdout) = spawn_until_output(&mut command);
    let printed = lines_of(stdout);
    for line in &lines {
        assert_eq!(&printed.recv_timeout(WAIT).unwrap(), line);
    }

    // After a kill and a restart, it connects again from its last tid.
    server.kill();
    server.restart();
    let mut conn = client(&server, "1");
    let later = commits(&mut conn, oid, tids[2], 2);
    for tid in later {
        let line = printed.recv_timeout(WAIT).unwrap();
        assert_eq!(Message::parse(&line).tid, tid);
    }
    assert!(printed.recv_timeout(QUIET).is_err(), "one line too many");
    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn zoe_feed_refuses_a_bad_start() {
    let dir = fresh_dir("command-errors");
    let server = serve(&dir);
    let address = admin(&server).to_string();

    let output = zoe(&["feed", "--admin", &address], &[]);
    assert_exit(&output, 2, "zoe feed without --after");

    let output = zoe(
        &[
            "feed",
            "--admin",
            &address,
            "--storage-name",
            "nope",
            "--after",
            "0x00",
        ],
        &[],
    );
    assert_exit(&output, 1, "zoe feed of an unknown storage");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("zoe feed:"), "{stderr}");
    assert!(stderr.contains("unknown_storage"), "{stderr}");
    assert!(output.stdout.is_empty());
}

/// Run `zoe` with `args` to its end, and return its output. The test fails
/// when the command still runs after `WAIT`.
fn ended(args: &[&str]) -> Output {
    let _spawn = spawn_lock();
    let mut child = zoe_command(args, &[]).spawn().unwrap();
    let deadline = Instant::now() + WAIT;
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let output = child.wait_with_output().unwrap();
            panic!("zoe {args:?} does not end: {output:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child.wait_with_output().unwrap()
}

#[test]
fn zoe_feed_ends_with_the_message_of_a_403() {
    let dir = fresh_dir("command-forbidden");
    let server = serve(&dir);
    // The port listens on 127.0.0.1. A connect to 0.0.0.0 reaches it, but
    // the port refuses this address in `Host`.
    let address = format!("0.0.0.0:{}", admin(&server).port());
    let output = ended(&["feed", "--admin", &address, "--after", "0x00"]);
    assert_exit(&output, 1, "zoe feed with a forbidden Host");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("zoe feed:"), "{stderr}");
    assert!(
        stderr.contains("403 forbidden: the header Host"),
        "{stderr}"
    );
    assert!(output.stdout.is_empty());
}

/// Listen as an admin port on a thread. Give the head of each request and
/// its stream to `reply`. Return the address.
fn scripted(mut reply: impl FnMut(&str, TcpStream) + Send + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut reader = BufReader::new(stream.unwrap());
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") && reader.read_line(&mut head).unwrap() > 0 {}
            reply(&head, reader.into_inner());
        }
    });
    address
}

/// Write the reply `status` with the JSON object `body`.
fn refuse(mut stream: TcpStream, status: &str, body: &str) {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}

/// Return the line of a message with the tid `tid` and no object.
fn empty_message(tid: u64) -> String {
    format!(
        "{{\"tid\":\"{}\",\"user\":\"\",\"description\":\"\",\"extension\":{{}},\"objects\":[]}}\n",
        repr(tid)
    )
}

#[test]
fn zoe_feed_ends_with_the_message_of_a_403_of_an_acknowledgement() {
    // A port that gives a stream with one line, which stays open, and
    // refuses each other request.
    let refused = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&refused);
    let mut open = Vec::new();
    let address = scripted(move |head, mut stream| {
        if head.starts_with("GET /feed?storage=1&consumer=mirror ") {
            let line = empty_message(1);
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nZoe-Last-Tid: 0x01\r\n\r\n{line}"
            )
            .unwrap();
            open.push(stream);
            return;
        }
        count.fetch_add(1, Ordering::SeqCst);
        let body = "{\"error\":\"forbidden\",\"message\":\"not this name\"}";
        refuse(stream, "403 Forbidden", body);
    });
    let output = ended(&["feed", "--admin", &address, "--consumer", "mirror"]);
    assert_exit(&output, 1, "zoe feed with a forbidden acknowledgement");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("403 forbidden: not this name"), "{stderr}");
    assert_eq!(String::from_utf8_lossy(&output.stdout), empty_message(1));
    // The end of the command does not send the refused tid again.
    assert_eq!(refused.load(Ordering::SeqCst), 1);
}

#[test]
fn an_acknowledgement_without_a_reply_does_not_stop_the_lines_of_zoe_feed() {
    // A port that gives a stream with two lines, which stays open, and
    // takes each other request without a reply.
    let mut open = Vec::new();
    let address = scripted(move |head, mut stream| {
        if head.starts_with("GET /feed?") {
            let lines = [empty_message(1), empty_message(2)].concat();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nZoe-Last-Tid: 0x02\r\n\r\n{lines}"
            )
            .unwrap();
        }
        open.push(stream);
    });
    let mut command = zoe_command(&["feed", "--admin", &address, "--consumer", "mirror"], &[]);
    command.stderr(Stdio::inherit());
    let (mut child, stdout) = spawn_until_output(&mut command);
    let printed = lines_of(stdout);
    let lines = [printed.recv_timeout(WAIT), printed.recv_timeout(WAIT)];
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(
        lines,
        [1, 2].map(|tid| Ok(empty_message(tid).into_bytes())),
        "the command waits for the reply of the acknowledgement"
    );
}

/// A `zoe feed` after its first line on stderr.
struct Noted {
    child: Child,
    /// The first line of stderr.
    first: String,
    /// The lines of stdout.
    printed: mpsc::Receiver<Vec<u8>>,
    /// The next lines of stderr.
    noted: mpsc::Receiver<Vec<u8>>,
}

impl Noted {
    /// Start `zoe feed` on the admin port `admin` after the tid 0, and wait
    /// for its first line on stderr.
    fn start(admin: &str) -> Noted {
        let _spawn = spawn_lock();
        let mut child = zoe_command(&["feed", "--admin", admin, "--after", "0x00"], &[])
            .spawn()
            .unwrap();
        let printed = lines_of(BufReader::new(child.stdout.take().unwrap()));
        let noted = lines_of(BufReader::new(child.stderr.take().unwrap()));
        let first = noted.recv_timeout(WAIT);
        let mut feed = Noted {
            child,
            first: String::new(),
            printed,
            noted,
        };
        feed.first = String::from_utf8(first.expect("no line on stderr")).unwrap();
        feed
    }
}

impl Drop for Noted {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn zoe_feed_names_a_failed_connect_once_and_the_stream_that_then_starts() {
    let dir = fresh_dir("command-refused");
    let mut server = serve(&dir);
    let address = admin(&server).to_string();
    let mut conn = client(&server, "1");
    let oid = new_oids(&mut conn, 1)[0];
    let tids = commits(&mut conn, oid, 0, 2);
    server.kill();

    // Nobody listens on the port.
    let feed = Noted::start(&address);
    let first = &feed.first;
    assert!(first.starts_with("zoe feed: "), "{first}");
    assert!(first.contains(&address), "{first}");
    // The next try comes after a second, and writes no line.
    let next = feed.noted.recv_timeout(Duration::from_secs(2));
    assert!(next.is_err(), "{next:?}");

    server.restart();
    for tid in tids {
        let line = feed.printed.recv_timeout(WAIT).unwrap();
        assert_eq!(Message::parse(&line).tid, tid);
    }
    let started = String::from_utf8(feed.noted.recv_timeout(WAIT).unwrap()).unwrap();
    assert!(started.starts_with("zoe feed: "), "{started}");
    assert!(started.contains("starts"), "{started}");
    let next = feed.noted.recv_timeout(QUIET);
    assert!(next.is_err(), "{next:?}");
}

#[test]
fn zoe_feed_names_the_message_of_a_503() {
    let address = scripted(|_, stream| {
        let body = "{\"error\":\"busy\",\"message\":\"no place for a stream\"}";
        refuse(stream, "503 Service Unavailable", body);
    });
    let feed = Noted::start(&address);
    let first = &feed.first;
    assert!(first.starts_with("zoe feed: "), "{first}");
    assert!(first.contains("503 busy: no place for a stream"), "{first}");
    assert!(feed.printed.try_recv().is_err());
}
