//! The guards of the editor of Loupe on `zoe serve`.
//!
//! A vote whose reply lists a resolved oid aborts: Loupe shows the
//! conflict and never commits a record that tier 1 merged. A read-only
//! connection refuses `Editor::write` before it sends anything, and the
//! server gets no `tpc_begin` from it.

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use rmpv::Value;
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{Draft, Edit, Editor, Error, Server, Settings, Source, Typed};

use common::{Server as Serve, begin, commit, fresh_dir, items, p64, spawn_lock};

/// The record of an `IIBucket` of `items`, as ZODB's pickler writes it.
fn bucket(items: &[(u8, u8)]) -> Vec<u8> {
    let mut record = b"\x80\x03cBTrees.IIBTree\nIIBucket\nq\x00.\x80\x03(".to_vec();
    for (key, value) in items {
        record.extend([b'K', *key, b'K', *value]);
    }
    record.extend(b"tq\x01\x85q\x02.");
    record
}

/// Write a new store in `dir` with the bucket `{1: 1, 2: 2}` at the oid 1,
/// close it, and return the tid of the bucket.
fn bucket_store(dir: &std::path::Path) -> Tid {
    let _spawn = spawn_lock();
    let store = Store::open(dir).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(1), Tid(0), &bucket(&[(1, 1), (2, 2)]))
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

#[test]
fn a_vote_that_lists_a_resolved_oid_is_a_conflict_and_commits_nothing() {
    let dir = fresh_dir("loupe-guards-resolved");
    let store = dir.join("store");
    let read = bucket_store(&store);
    let serve = Serve::path(&store);
    let loupe = Server::connect(&Settings::new(serve.addr.to_string())).unwrap();
    let editor: &dyn Editor = &loupe;
    let source: &dyn Source = &loupe;
    editor.set_expert(true).unwrap();
    let edit = Edit::Set {
        at: "/0/3".into(),
        value: Typed::Int("5".into()),
    };
    let draft = editor.update(Oid(1), read, &[edit]).unwrap();

    // Another client adds a key. Tier 1 of the server merges the two
    // changes, and the reply of the vote of the draft lists the oid.
    let mut other = serve.client("1");
    let committed = bucket(&[(1, 1), (2, 2), (3, 3)]);
    let tid = Tid(commit(&mut other, 1, &[(1, read.0, committed.clone())]).unwrap());
    // The vote of the same store from the other client lists the oid as
    // resolved. That client aborts.
    begin(&mut other, 2);
    let args = vec![
        p64(1),
        p64(read.0),
        Value::Binary(draft.record.clone()),
        2.into(),
    ];
    other.send_async("storea", args);
    let voted = other.call("vote", vec![2.into()]).unwrap();
    assert_eq!(items(&voted), [p64(1)]);
    other.call("tpc_abort", vec![2.into()]).unwrap();

    // The same store from Loupe, over the serial that it read.
    let failed = editor.commit(&draft, "edit a stale bucket");
    assert!(
        matches!(failed, Err(Error::Conflict { oid, .. }) if oid == Oid(1)),
        "{failed:?}"
    );
    assert_eq!(source.last_transaction().unwrap(), tid);
    assert_eq!(source.load_serial(Oid(1), tid).unwrap(), committed);
    assert_eq!(source.history(Oid(1)).unwrap().len(), 2);
    assert!(loupe.is_connected());
}

/// A proxy of one connection that lists the methods that the client
/// sends to the server.
struct Proxy {
    addr: SocketAddr,
    methods: Arc<Mutex<Vec<String>>>,
}

impl Proxy {
    fn start(server: SocketAddr) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let methods = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&methods);
        thread::spawn(move || {
            let (mut client, _) = listener.accept().unwrap();
            let upstream = TcpStream::connect(server).unwrap();
            let mut down = upstream.try_clone().unwrap();
            let mut back = client.try_clone().unwrap();
            thread::spawn(move || std::io::copy(&mut down, &mut back));
            let mut up = upstream;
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
                // The first frame is the protocol, not a message.
                if !first {
                    let message = rmpv::decode::read_value(&mut &bytes[..]).unwrap();
                    let method = message.as_array().unwrap()[2].as_str().unwrap();
                    seen.lock().unwrap().push(method.to_owned());
                }
                first = false;
                if up.write_all(&length).is_err() || up.write_all(&bytes).is_err() {
                    break;
                }
            }
        });
        Proxy { addr, methods }
    }

    fn methods(&self) -> Vec<String> {
        self.methods.lock().unwrap().clone()
    }
}

#[test]
fn a_read_only_connection_sends_no_tpc_begin() {
    let dir = fresh_dir("loupe-guards-read-only");
    let store = dir.join("store");
    let read = bucket_store(&store);
    let serve = Serve::path(&store);
    let proxy = Proxy::start(serve.addr);
    let mut settings = Settings::new(proxy.addr.to_string());
    settings.read_only = true;
    let loupe = Server::connect(&settings).unwrap();
    assert!(loupe.read_only());
    assert!(loupe.is_zoe());
    let editor: &dyn Editor = &loupe;
    let source: &dyn Source = &loupe;

    // A direct write, past the switch and past `commit`.
    let draft = Draft {
        oid: Oid(1),
        serial: read,
        record: bucket(&[(1, 1), (2, 5)]),
        blob: None,
    };
    for description in ["edit", ""] {
        let refused = editor.write(&draft, None, description);
        assert!(matches!(refused, Err(Error::ReadOnly)), "{refused:?}");
    }
    assert!(matches!(editor.set_expert(true), Err(Error::ReadOnly)));
    assert!(matches!(
        editor.commit(&draft, "edit"),
        Err(Error::NotExpert)
    ));

    // A call with a reply: the proxy saw each frame that came before it.
    assert_eq!(source.last_transaction().unwrap(), read);
    let methods = proxy.methods();
    assert!(methods.iter().any(|method| method == "register"));
    assert!(methods.iter().any(|method| method == "lastTransaction"));
    let writes = ["tpc_begin", "storea", "vote", "tpc_finish", "tpc_abort"];
    assert!(
        !methods
            .iter()
            .any(|method| writes.contains(&method.as_str())),
        "{methods:?}"
    );
}
