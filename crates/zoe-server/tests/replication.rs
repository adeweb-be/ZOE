//! Acceptance test of the replication port of `zoe serve` (ADR 0075,
//! sections 2 and 9; N6, N15).
//!
//! `--replication-listen` opens the port. A reader sends `hello`, and the
//! server answers `welcome`. Then the whole store follows, or the
//! transactions after the last tid of the reader: the transactions, the
//! state, and each new commit.
//!
//! - A reader that reads nothing, that stops in a blob or that sends bad
//!   bytes makes no commit wait. No connection but its own ends.
//! - A pack waits for the end of a copy, and not for a live stream. A copy
//!   that stops leaves nothing behind on the server.
//! - The server refuses a reader of another version, format or identity,
//!   an unknown storage, and a stream past its bound, with a stable code.
//! - An encrypted store gives no stream on a plain connection.
//!
//! The tests speak the messages by hand, so they check the bytes of the
//! protocol. The tests of `zoe backup --server` read the content.

use std::io::{self, Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use zoe_core::crypt::WrappingKey;
use zoe_core::{Oid, Store, Tid};

mod common;

use common::admin::sample;
use common::commands::dump_files;
use common::frames::{encode, framed};
use common::keys::{key_text, open_encrypted, write_key};
use common::records::{BLOB_RECORD, references};
use common::streams::stderr;
use common::tls::certs;
use common::{
    Conn, Server, TIMEOUT, Value, assert_exit, commit, fresh_dir, load, open_store, p64, record, s,
    u64_of, wait_until, zoe,
};

/// The object that the commits of the tests change.
const COUNTER: u64 = 1;
/// A large blob that the root reaches.
const BLOB: u64 = 2;
/// An object that no object reaches.
const GARBAGE: u64 = 3;

/// The size of the blob: more than the buffers of a connection hold. So a
/// reader that stops in it stops the stream there.
const BLOB_BYTES: usize = 64 << 20;

/// Fill the new store `store`.
fn fill(store: &Store) {
    let mut file = store.new_blob_file().unwrap();
    let chunk: Vec<u8> = (0..1u32 << 20).map(|at| (at % 251) as u8).collect();
    for _ in 0..BLOB_BYTES / chunk.len() {
        file.write_all(&chunk).unwrap();
    }
    let mut txn = store.tpc_begin(b"user", b"create", b"").unwrap();
    let root = references(&[Oid(COUNTER), Oid(BLOB)]);
    txn.store(Oid(0), Tid::ZERO, &root).unwrap();
    for oid in [COUNTER, GARBAGE] {
        txn.store(Oid(oid), Tid::ZERO, &record(b"0")).unwrap();
    }
    txn.store_blob(Oid(BLOB), Tid::ZERO, BLOB_RECORD, file)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// Serve a new store in `dir` with a replication port and an admin port.
fn serve(dir: &Path) -> (Server, SocketAddr) {
    let path = dir.join("store");
    fill(&open_store(&path));
    start(&["--path", s(&path)])
}

/// Start a server with `args`, a replication port and an admin port.
fn start(args: &[&str]) -> (Server, SocketAddr) {
    let ports = ["--replication-listen", "--admin-listen"];
    let ports = ports.map(|port| [port, "127.0.0.1:0"]).concat();
    let server = Server::start(&[args, &ports].concat(), &[]);
    let port = server.replication.expect("no replication address");
    (server, port)
}

/// Return the number of open streams that the server counts.
fn streams(server: &Server) -> f64 {
    let admin = server.admin.unwrap();
    sample(admin, "zoe_replication_streams", "storage=\"1\"").expect("no gauge of the streams")
}

/// Return the first message of a reader whose last tid is `last`.
fn hello(version: u64, format: &str, storage: &str, last: u64) -> Value {
    let pairs = [
        ("version", Value::from(version)),
        ("format", Value::from(format)),
        ("storage", Value::from(storage)),
        ("identity", Value::Nil),
        ("term", Value::from(0)),
        ("last", p64(last)),
        ("standby", Value::from(false)),
    ];
    let pairs = pairs.map(|(key, value)| (Value::from(key), value));
    Value::Array(vec![Value::from("hello"), Value::Map(pairs.to_vec())])
}

/// Return a first message of a reader whose store has the identity
/// `identity` and no transaction.
fn hello_of(identity: &[u8]) -> Value {
    let mut first = hello(1, &format(), "1", 0);
    if let Value::Array(parts) = &mut first
        && let Value::Map(pairs) = &mut parts[1]
    {
        pairs.retain(|(key, _)| key.as_str() != Some("identity"));
        pairs.push((Value::from("identity"), Value::Binary(identity.to_vec())));
    }
    first
}

/// Return the format name of this build.
fn format() -> String {
    String::from_utf8(zoe_core::FORMAT_NAME.to_vec()).unwrap()
}

/// A connection to the replication port.
struct Reader {
    stream: TcpStream,
    /// The number of the last message.
    number: u64,
}

impl Reader {
    /// Connect to `port` and send nothing.
    fn open(port: SocketAddr) -> Reader {
        let stream = TcpStream::connect_timeout(&port, TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        Reader { stream, number: 0 }
    }

    /// Connect to `port` and send `first`.
    fn with(port: SocketAddr, first: &Value) -> Reader {
        let mut reader = Reader::open(port);
        reader.send(&framed(&encode(first)));
        reader
    }

    /// Connect to `port` and ask for the storage `1` after `last`.
    fn after(port: SocketAddr, last: u64) -> Reader {
        Reader::with(port, &hello(1, &format(), "1", last))
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    /// Read the next message: its kind, then its values. Check that its
    /// number follows the last one.
    fn next(&mut self) -> io::Result<Vec<Value>> {
        let mut len = [0; 4];
        self.stream.read_exact(&mut len)?;
        let mut payload = vec![0; u32::from_be_bytes(len) as usize];
        self.stream.read_exact(&mut payload)?;
        let message = rmpv::decode::read_value(&mut &payload[..]).unwrap();
        let mut parts = common::items(&message);
        assert_eq!(parts.len(), 2, "a message is its number and its values");
        self.number += 1;
        assert_eq!(parts[0].as_u64(), Some(self.number));
        Ok(common::items(&parts.remove(1)))
    }

    /// Read messages until one of the kind `kind`, and return its values.
    fn until(&mut self, kind: &str) -> Vec<Value> {
        loop {
            let mut message = self.next().unwrap();
            if message[0].as_str() == Some(kind) {
                message.remove(0);
                return message;
            }
        }
    }

    /// Read `welcome`, and return the value of `key` in it.
    fn welcome(&mut self, key: &str) -> Value {
        let message = self.next().unwrap();
        assert_eq!(message[0].as_str(), Some("welcome"));
        let Value::Map(pairs) = message[1].clone() else {
            panic!("a welcome without a map");
        };
        let mut pairs = pairs.into_iter();
        let found = pairs.find(|(name, _)| name.as_str() == Some(key));
        found.unwrap_or_else(|| panic!("no {key} in the welcome")).1
    }

    /// Read `welcome`, and return the first word of what follows, and the
    /// code of a refusal.
    fn follows(&mut self) -> Vec<String> {
        let follows = common::items(&self.welcome("follows"));
        let words = follows.iter().take(2).filter_map(Value::as_str);
        words.map(str::to_owned).collect()
    }

    /// Read messages up to the end of the state, and return the tid that
    /// the state is as of.
    fn state(&mut self) -> u64 {
        loop {
            let rows = self.until("rows");
            if rows[0].as_str() == Some("watermark") {
                return u64_of(&rows[3]);
            }
        }
    }

    /// Check that the server closes the connection, after the messages that
    /// it sent before.
    fn ends(mut self, what: &str) {
        let started = Instant::now();
        loop {
            match self.next() {
                Ok(_) => assert!(started.elapsed() < TIMEOUT, "{what}: still open"),
                Err(error) => {
                    let ended = [
                        io::ErrorKind::UnexpectedEof,
                        io::ErrorKind::ConnectionReset,
                        io::ErrorKind::BrokenPipe,
                    ];
                    assert!(ended.contains(&error.kind()), "{what}: {error}");
                    return;
                }
            }
        }
    }
}

/// Commit `times` transactions through `conn`, and check that none waits
/// for a reader: the server gives a reader 60 seconds. Return the tid of
/// the last one.
fn commits(conn: &mut Conn, times: u64) -> u64 {
    let (_, mut serial) = load(conn, COUNTER).unwrap();
    for n in 0..times {
        let started = Instant::now();
        let data = record(format!("{serial} {n}").as_bytes());
        serial = commit(conn, 1, &[(COUNTER, serial, data)]).unwrap();
        let took = started.elapsed();
        assert!(took < TIMEOUT, "a commit took {took:?}");
    }
    serial
}

/// Return the arguments of a pack at this time that collects garbage.
fn pack_now() -> Vec<Value> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    vec![Value::F64(now.as_secs_f64()), Value::Boolean(true)]
}

#[test]
fn a_reader_that_stops_or_sends_bad_bytes_ends_no_connection_but_its_own() {
    let dir = fresh_dir("slow");
    let (mut server, port) = serve(&dir);
    let mut client = server.client("1");
    commits(&mut client, 5);
    assert_eq!(streams(&server), 0.0);

    // One reader reads nothing. The other one stops in the blob.
    let slow = Reader::after(port, 0);
    let mut stopped = Reader::after(port, 0);
    assert_eq!(stopped.follows(), ["copy"]);
    let part = stopped.until("blob");
    assert_eq!((u64_of(&part[0]), part[2].as_u64()), (BLOB, Some(0)));
    wait_until("two streams", || streams(&server) == 2.0);
    let last = commits(&mut client, 50);

    // A third reader gets the whole store meanwhile.
    let mut whole = Reader::after(port, 0);
    assert_eq!(whole.state(), last);

    // Bytes that are no message end their own connection only.
    let bad: [(&str, Vec<u8>); 4] = [
        ("no msgpack", framed(&[0xc1; 16])),
        ("a frame that is too long", vec![0xff; 64]),
        ("another array", framed(&encode(&Value::Array(vec![])))),
        (
            "a confirm before the hello",
            framed(&encode(&Value::Array(vec![
                Value::from("confirm"),
                Value::from(1),
            ]))),
        ),
    ];
    for (what, bytes) in &bad[..] {
        let mut reader = Reader::open(port);
        reader.send(bytes);
        reader.ends(what);
    }
    let mut late = Reader::after(port, last);
    late.state();
    late.send(&framed(&[0xc1; 16]));
    late.ends("bad bytes after the hello");

    // The others go on: the two readers, the live stream and the client.
    wait_until("three streams", || streams(&server) == 3.0);
    let tid = commits(&mut client, 1);
    assert_eq!(u64_of(&whole.until("transaction")[0]), tid);
    assert!(server.running());

    // The end of a reader frees its stream.
    drop((slow, whole));
    wait_until("one stream", || streams(&server) == 1.0);
    // A reader that reads nothing does not hold the stop.
    let (status, _) = server.terminate(Duration::from_secs(60));
    assert_eq!(status.code(), Some(0));
    stopped.ends("the stop of the server");
}

#[test]
fn a_pack_waits_for_the_end_of_a_copy_and_not_for_a_live_stream() {
    let dir = fresh_dir("pack");
    let (server, port) = serve(&dir);
    let mut client = server.client("1");
    let old = commits(&mut client, 3);
    let mut packer = server.client("1");

    let mut stopped = Reader::after(port, 0);
    stopped.until("blob");
    let pack = packer.send_call("pack", pack_now());
    let early = Some(Duration::from_millis(500));
    packer.stream().set_read_timeout(early).unwrap();
    let message = packer.recv();
    assert!(message.is_err(), "the pack did not wait: {message:?}");
    packer.stream().set_read_timeout(Some(TIMEOUT)).unwrap();
    assert!(load(&mut client, GARBAGE).is_ok());
    // The commits do not wait for the pack that waits.
    commits(&mut client, 3);

    // The copy stops, and the pack runs.
    drop(stopped);
    assert_eq!(packer.reply_to(&pack), Ok(Value::Nil));
    assert!(load(&mut client, GARBAGE).is_err());

    // A live stream gets each commit, and the end of each pack.
    let mut live = Reader::after(port, 0);
    live.state();
    let tid = commits(&mut client, 1);
    let transaction = live.until("transaction");
    assert_eq!(u64_of(&transaction[0]), tid);
    let head = common::items(&transaction[1]);
    assert_eq!(head[0], Value::Binary(b"user".to_vec()));
    assert_eq!(packer.call("pack", pack_now()), Ok(Value::Nil));
    live.until("packed");

    // A reader goes on after a tid that the store holds, when no pack was
    // after it. Another reader gets a copy.
    let last = commits(&mut client, 1);
    let next = commits(&mut client, 1);
    let mut reader = Reader::after(port, last);
    assert_eq!(reader.follows(), ["follow"]);
    assert_eq!(u64_of(&reader.until("transaction")[0]), next);
    for (what, tid) in [("before a pack", old), ("of no commit", next + 1)] {
        let mut reader = Reader::after(port, tid);
        assert_eq!(reader.follows(), ["copy"], "a tid {what}");
    }
}

#[test]
fn a_reader_that_does_not_fit_gets_a_refusal() {
    let dir = fresh_dir("refused");
    let (server, port) = serve(&dir);
    // The welcome holds the identity of the store.
    let identity = common::bytes_of(&Reader::after(port, 0).welcome("identity"));
    assert_eq!(identity.len(), 16);
    let same = Reader::with(port, &hello_of(&identity)).follows();
    assert_eq!(same, ["copy"]);
    let other: Vec<u8> = identity.iter().map(|byte| !byte).collect();
    let refused = [
        ("identity", hello_of(&other)),
        ("version", hello(0, &format(), "1", 0)),
        ("format", hello(1, "ZOE format 0", "1", 0)),
        ("unknown_storage", hello(1, &format(), "other", 0)),
    ];
    for (code, first) in &refused {
        let mut reader = Reader::with(port, first);
        assert_eq!(reader.follows(), ["refused", code]);
        reader.ends(code);
    }

    // The leader upgrades last, so it serves a newer reader.
    let mut newer = Reader::with(port, &hello(2, &format(), "1", 0));
    assert_eq!(newer.welcome("version").as_u64(), Some(1));
    drop(newer);
    wait_until("no stream", || streams(&server) == 0.0);

    // Four streams of a storage at most.
    let mut readers: Vec<Reader> = (0..4).map(|_| Reader::after(port, 0)).collect();
    for reader in &mut readers {
        assert_eq!(reader.follows(), ["copy"]);
    }
    let mut fifth = Reader::after(port, 0);
    assert_eq!(fifth.follows(), ["refused", "busy"]);
    fifth.ends("busy");
    readers.pop();
    wait_until("a free stream", || streams(&server) == 3.0);
    assert_eq!(Reader::after(port, 0).follows(), ["copy"]);
    drop(readers);
    drop(server);
    let store = open_store(&dir.join("store"));
    assert_eq!(store.identity().as_bytes()[..], identity[..]);
}

#[test]
fn an_encrypted_store_gives_no_stream_on_a_plain_connection() {
    let dir = fresh_dir("encrypted");
    let (path, key_file, dumps) = (dir.join("store"), dir.join("key"), dir.join("dumps"));
    let hex = key_text(1);
    write_key(&key_file, &hex);
    let key = WrappingKey::parse(hex.as_bytes()).unwrap();
    fill(&open_encrypted(&path, &key));
    let store = ["--path", s(&path), "--encryption-key-file", s(&key_file)];
    let sealed = ["--encryption-key-file", s(&key_file)];

    // A port without TLS.
    let (server, port) = start(&store);
    let mut reader = Reader::after(port, 0);
    assert_eq!(reader.follows(), ["refused", "tls"]);
    reader.ends("a plain connection");
    let to = |port: SocketAddr, more: &[&str]| {
        let port = port.to_string();
        let args = ["backup", "--server", &port, "--to", s(&dumps)];
        zoe(&[&args[..], more].concat(), &[])
    };
    let plain = to(port, &sealed);
    assert_exit(&plain, 1, "a backup without TLS");
    assert!(stderr(&plain).contains("TLS"), "{}", stderr(&plain));
    // The ZEO port takes its clients as before.
    assert!(load(&mut server.client("1"), COUNTER).is_ok());
    drop(server);

    // A port with TLS and client certificates.
    let file = |name: &str| s(&certs().join(name)).to_owned();
    let (cert, private) = (file("server.pem"), file("server.key"));
    let client_ca = file("client-ca.pem");
    let tls = [
        "--tls-cert",
        &cert,
        "--tls-key",
        &private,
        "--tls-client-ca",
        &client_ca,
    ];
    let (_server, port) = start(&[&store[..], &tls].concat());
    let mut reader = Reader::after(port, 0);
    let mut bytes = Vec::new();
    let _ = reader.stream.read_to_end(&mut bytes);
    let welcome = bytes.windows(7).any(|window| window == b"welcome");
    assert!(!welcome, "a plain connection got a welcome");

    let ca = file("server-ca.pem");
    let (cert, private) = (file("writer.pem"), file("writer.key"));
    let server_ca = ["--tls-ca", ca.as_str()];
    let client = [
        &server_ca[..],
        &["--tls-cert", &cert, "--tls-key", &private],
    ]
    .concat();
    let refused = to(port, &[&sealed[..], &server_ca].concat());
    assert_exit(&refused, 1, "a backup without a client certificate");
    let refused = to(port, &client);
    assert_exit(&refused, 1, "a backup without the key");
    assert_eq!(dump_files(&dumps), Vec::<std::path::PathBuf>::new());

    let written = to(port, &[&sealed[..], &client].concat());
    assert_exit(&written, 0, "a backup over TLS");
    let files = dump_files(&dumps);
    assert_eq!(files.len(), 1);
    let dump = std::fs::read(&files[0]).unwrap();
    assert_eq!(&dump[..7], b"ZOESDMP", "the dump is not sealed");
    let target = dir.join("target");
    let args = ["restore", "--from", s(&dumps), "--path", s(&target)];
    let restored = zoe(&[&args[..], &sealed].concat(), &[]);
    assert_exit(&restored, 0, "restore");
    let copy = open_encrypted(&target, &key);
    let mut blob = copy.open_blob(Oid(BLOB), copy.last_transaction()).unwrap();
    let copied = io::copy(&mut blob, &mut io::sink()).unwrap();
    assert_eq!(copied, BLOB_BYTES as u64);
}
