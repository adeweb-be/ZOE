//! The store that the tests of Loupe read and change, and the helpers of
//! these tests.

use std::fmt::Display;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;

use rmpv::Value;
use serde::Serialize;
use serde_json::{Value as Json, json};
use zoe_core::{Oid, Store, Tid};

use super::records::BLOB_RECORD;
use super::{Conn, Fresh, Server, begin_with, fresh_dir, load, open_store, s, stage};

/// The fixture of the tests of `zoe-loupe`: the transactions of a small
/// site, which `fixture/generate.py` of `zoe-loupe` wrote with ZODB.
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../zoe-loupe/tests/fixture/records.txt"
);

/// The path of a document of the fixture. Its attribute `note` holds a
/// note.
pub const DOC: &str = "/plone/folder/doc";

/// One transaction of the fixture.
struct Txn {
    tid: Tid,
    user: Vec<u8>,
    description: Vec<u8>,
    extension: Vec<u8>,
    records: Vec<(Oid, Vec<u8>)>,
}

/// What a test knows of the store that `generate_with_blob` makes.
pub struct Generated {
    /// The tid of each transaction, in commit order.
    pub tids: Vec<Tid>,
    /// Every oid with a record.
    pub oids: Vec<Oid>,
    /// The paths of the fixture.
    pub paths: Vec<String>,
    /// The oid that the last transaction but one deletes.
    pub deleted: Oid,
}

fn hex_bytes(field: &str) -> Vec<u8> {
    let hex = field.strip_prefix('x').unwrap();
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

/// Read the transactions and the paths of the fixture.
fn fixture() -> (Vec<Txn>, Vec<String>) {
    let text = std::fs::read_to_string(FIXTURE).unwrap();
    let mut txns: Vec<Txn> = Vec::new();
    let mut paths: Vec<String> = Vec::new();
    for line in text.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        match fields[..] {
            ["txn", tid, user, description, extension] => txns.push(Txn {
                tid: Tid(u64::from_str_radix(tid, 16).unwrap()),
                user: hex_bytes(user),
                description: hex_bytes(description),
                extension: hex_bytes(extension),
                records: Vec::new(),
            }),
            ["rec", oid, data] => txns
                .last_mut()
                .unwrap()
                .records
                .push((Oid(u64::from_str_radix(oid, 16).unwrap()), hex_bytes(data))),
            ["path", path, ..] => {
                if !paths.iter().any(|p| p == path) {
                    paths.push(path.to_owned());
                }
            }
            _ => panic!("unknown line in records.txt: {line}"),
        }
    }
    (txns, paths)
}

/// Write `txns` in `store` with their tids. Return the tids and every oid
/// with a record.
fn restore(store: &Store, txns: &[Txn]) -> (Vec<Tid>, Vec<Oid>) {
    let mut tids = Vec::new();
    let mut oids: Vec<Oid> = Vec::new();
    for txn in txns {
        let mut copy = store
            .tpc_begin_restore(txn.tid, &txn.user, &txn.description, &txn.extension)
            .unwrap();
        for (oid, data) in &txn.records {
            copy.restore(*oid, Some(data.as_slice())).unwrap();
            if !oids.contains(oid) {
                oids.push(*oid);
            }
        }
        copy.vote().unwrap();
        tids.push(copy.finish().unwrap());
    }
    (tids, oids)
}

/// Write the transactions of the fixture to a new store in `dir`, with
/// their tids, and close the store.
pub fn generate(dir: &Path) {
    restore(&open_store(dir), &fixture().0);
}

/// Write the fixture to a new store in `dir`, with its tids. Then delete
/// one object and store a blob, each in a transaction of its own, and
/// close the store.
pub fn generate_with_blob(dir: &Path) -> Generated {
    let (txns, paths) = fixture();
    let store = open_store(dir);
    let (mut tids, mut oids) = restore(&store, &txns);

    // The deletion: the last object of the fixture.
    let deleted = *oids.last().unwrap();
    let serial = store
        .load_before(deleted, Tid::MAX)
        .unwrap()
        .unwrap()
        .serial;
    let mut txn = store
        .tpc_begin(b"editor", b"delete an object", b"")
        .unwrap();
    txn.delete(deleted, serial).unwrap();
    txn.vote().unwrap();
    tids.push(txn.finish().unwrap());

    // The blob, in an object of its own.
    let blob = store.new_oid().unwrap();
    let mut txn = store.tpc_begin(b"editor", b"add a blob", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of the blob").unwrap();
    txn.store_blob(blob, Tid(0), BLOB_RECORD, file).unwrap();
    txn.vote().unwrap();
    tids.push(txn.finish().unwrap());
    oids.push(blob);
    drop(store);

    Generated {
        tids,
        oids,
        paths,
        deleted,
    }
}

/// Serve a new store of the fixture with an admin port. Return the
/// server and its admin address.
pub fn serve(name: &str) -> (Fresh, Server, SocketAddr) {
    let dir = fresh_dir(name);
    let store = dir.join("store");
    generate(&store);
    let server = Server::start(&["--path", s(&store), "--admin-listen", "127.0.0.1:0"], &[]);
    let admin = server.admin.expect("the server has an admin port");
    (dir, server, admin)
}

/// Return the JSON of an answer of Loupe. An error gives its text, so
/// errors compare too.
pub fn json<T: Serialize, E: Display>(answer: Result<T, E>) -> Json {
    match answer {
        Ok(value) => serde_json::to_value(value).unwrap(),
        Err(error) => json!({ "error": error.to_string() }),
    }
}

/// Return the record of an `IIBucket` of `items`, as ZODB's pickler writes
/// it.
pub fn bucket(items: &[(u8, u8)]) -> Vec<u8> {
    let mut record = b"\x80\x03cBTrees.IIBTree\nIIBucket\nq\x00.\x80\x03(".to_vec();
    for (key, value) in items {
        record.extend([b'K', *key, b'K', *value]);
    }
    record.extend(b"tq\x01\x85q\x02.");
    record
}

/// Open a connection with the label `label`, and begin the transaction 1.
/// Return the connection and the current record of `oid` with its serial.
pub fn begin(addr: SocketAddr, label: &str, oid: Oid) -> (Conn, Vec<u8>, u64) {
    let mut conn = Conn::open(addr);
    conn.register("1", false).unwrap();
    conn.send_async("set_client_label", vec![Value::from(label)]);
    let (data, serial) = load(&mut conn, oid.0).unwrap();
    begin_with(&mut conn, 1, b"holder", b"hold a lock", vec![]);
    (conn, data, serial)
}

/// Open a connection with the label `label`, and vote a transaction that
/// stores the current record of `oid` again, so it holds the exclusive
/// lock of `oid` until it ends.
pub fn hold(addr: SocketAddr, label: &str, oid: Oid) -> Conn {
    let (mut conn, data, serial) = begin(addr, label, oid);
    stage(&mut conn, 1, oid.0, serial, data);
    conn.call("vote", vec![Value::from(1)]).unwrap();
    conn
}

/// Changes the arguments of the message of a method.
type Rewrite = fn(&str, &mut [Value]);

/// A proxy of one connection that lists the methods that the client
/// sends to the server.
pub struct Proxy {
    pub addr: SocketAddr,
    methods: Arc<Mutex<Vec<String>>>,
}

impl Proxy {
    /// Start a proxy to `server` that sends each frame as it is.
    pub fn listing(server: SocketAddr) -> Proxy {
        Proxy::run(server, None)
    }

    /// Start a proxy to `server` that gives each message of the client to
    /// `rewrite`, then sends it.
    pub fn start(server: SocketAddr, rewrite: Rewrite) -> Proxy {
        Proxy::run(server, Some(rewrite))
    }

    fn run(server: SocketAddr, rewrite: Option<Rewrite>) -> Proxy {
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
                    if let Some(rewrite) = rewrite {
                        if let Value::Array(args) = &mut parts[3] {
                            rewrite(&method, args);
                        }
                        bytes.clear();
                        rmpv::encode::write_value(&mut bytes, &message).unwrap();
                    }
                    seen.lock().unwrap().push(method);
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

    /// Return the methods that the client sent.
    pub fn methods(&self) -> Vec<String> {
        self.methods.lock().unwrap().clone()
    }
}
