//! Tests of the stores that wait in a transaction, against a scripted
//! server on an in-memory stream that counts the writes of the client.

mod common;

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use common::bin8;
use rmpv::Value;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use zoe_client::runtime::{BoxFuture, Stream};
use zoe_client::{Client, Connect, Error, Options, Pool, Runtime, Transaction};
use zoe_core::{Oid, Tid};

/// The side of the client: it counts each write that took bytes.
struct Counted(DuplexStream, Arc<AtomicUsize>);

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Counted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.0).poll_write(cx, buf);
        if let Poll::Ready(Ok(_)) = written {
            self.1.fetch_add(1, Ordering::SeqCst);
        }
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// A runtime for one connection: an in-memory stream.
struct One(Mutex<Option<Counted>>);

impl Runtime for One {
    fn connect(&self, _addr: SocketAddr) -> BoxFuture<io::Result<Box<dyn Stream>>> {
        let stream = self.0.lock().unwrap().take().unwrap();
        Box::pin(async move { Ok(Box::new(stream) as Box<dyn Stream>) })
    }

    fn spawn(&self, task: BoxFuture<()>) {
        tokio::spawn(task);
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// The side of the server.
struct Peer(DuplexStream);

impl Peer {
    async fn frame(&mut self) -> Vec<u8> {
        let mut length = [0; 4];
        self.0.read_exact(&mut length).await.unwrap();
        let mut payload = vec![0; u32::from_be_bytes(length) as usize];
        self.0.read_exact(&mut payload).await.unwrap();
        payload
    }

    async fn send(&mut self, payload: &[u8]) {
        let length = u32::try_from(payload.len()).unwrap();
        self.0.write_all(&length.to_be_bytes()).await.unwrap();
        self.0.write_all(payload).await.unwrap();
    }

    /// Read one call: its id, its method and its arguments.
    async fn call(&mut self) -> (Value, String, Vec<Value>) {
        let payload = self.frame().await;
        let Value::Array(items) = rmpv::decode::read_value(&mut payload.as_slice()).unwrap() else {
            panic!("not an array");
        };
        let [id, _flags, method, args]: [Value; 4] = items.try_into().unwrap();
        let Value::Array(args) = args else {
            panic!("the arguments are not an array");
        };
        (id, method.as_str().unwrap().to_owned(), args)
    }

    async fn reply(&mut self, id: Value, value: Value) {
        let message = Value::Array(vec![id, 0.into(), ".reply".into(), value]);
        let mut payload = Vec::new();
        rmpv::encode::write_value(&mut payload, &message).unwrap();
        self.send(&payload).await;
    }

    /// Read the calls up to one of `method`, answer it with `value`, and
    /// return each call before it: its method and the oid that it names.
    async fn until(&mut self, method: &str, value: Value) -> Vec<(String, u64)> {
        let mut calls = Vec::new();
        loop {
            let (id, name, args) = self.call().await;
            if name == method {
                self.reply(id, value).await;
                return calls;
            }
            let oid = match args.first() {
                Some(Value::Binary(oid)) if oid.len() == 8 => {
                    u64::from_be_bytes(oid.as_slice().try_into().unwrap())
                }
                _ => 0,
            };
            calls.push((name, oid));
        }
    }
}

/// Open a client on a stream that holds `room` bytes. Return it with the
/// server and the count of the writes.
async fn connect(room: usize) -> (Client, Peer, Arc<AtomicUsize>) {
    let (client, server) = tokio::io::duplex(room);
    let writes = Arc::new(AtomicUsize::new(0));
    let runtime = One(Mutex::new(Some(Counted(client, writes.clone()))));
    let script = tokio::spawn(async move {
        let mut server = Peer(server);
        server.send(b"M5").await;
        assert_eq!(server.frame().await, b"M5");
        server.until("register", bin8(1)).await;
        let info = Value::Map(vec![("length".into(), 0.into())]);
        server.until("get_info", info).await;
        server
    });
    let addr = SocketAddr::from(([127, 0, 0, 1], 1));
    let options = Options::default();
    let client = Client::open(Arc::new(runtime), addr, "1", &options).await;
    (client.unwrap(), script.await.unwrap(), writes)
}

/// Open a client as `connect` does, and begin a transaction.
async fn begin(room: usize) -> (Client, Transaction, Peer, Arc<AtomicUsize>) {
    let (client, mut server, writes) = connect(room).await;
    let txn = client.begin(b"", b"", b"").await.unwrap();
    assert_eq!(server.call().await.1, "tpc_begin");
    writes.store(0, Ordering::SeqCst);
    (client, txn, server, writes)
}

/// Return the calls of a store of each oid in `oids`.
fn stores(oids: std::ops::Range<u64>) -> Vec<(String, u64)> {
    oids.map(|oid| ("storea".to_owned(), oid)).collect()
}

/// The reply of a vote that resolved no oid and lists no conflict.
fn voted_all() -> Value {
    Value::Array(Vec::new())
}

#[tokio::test]
async fn a_store_goes_out_at_once() {
    let (_client, mut txn, mut server, _writes) = begin(1 << 20).await;
    for oid in 1..31 {
        txn.store(Oid(oid), Tid(1), &[7; 1000]).await.unwrap();
        // The client makes no other call.
        assert_eq!(server.call().await.1, "storea");
    }
}

#[tokio::test]
async fn small_stores_that_wait_go_out_with_the_vote_in_one_write() {
    let (_client, mut txn, mut server, writes) = begin(1 << 20).await;
    for oid in 1..31 {
        assert!(!txn.stage(Oid(oid), Tid(1), &[7; 1000], false).unwrap());
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(writes.load(Ordering::SeqCst), 0);
    let (voted, calls) = tokio::join!(txn.vote(), server.until("vote", voted_all()));
    voted.unwrap();
    assert_eq!(calls, stores(1..31));
    assert_eq!(writes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn many_stores_that_wait_go_out_in_large_writes_before_the_vote() {
    let (_client, mut txn, mut server, writes) = begin(1 << 20).await;
    for oid in 1..201 {
        assert!(!txn.stage(Oid(oid), Tid(1), &[7; 1000], false).unwrap());
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    // 200 stores of about 1 KB hold three times 64 KiB, and a rest.
    assert_eq!(writes.load(Ordering::SeqCst), 3);
    let (voted, calls) = tokio::join!(txn.vote(), server.until("vote", voted_all()));
    voted.unwrap();
    assert_eq!(calls, stores(1..201));
    assert_eq!(writes.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn the_stores_of_a_pool_wait_only_beside_another_transaction() {
    let (listener, _listens, _) = connect(1 << 20).await;
    let (first, mut server, writes) = connect(1 << 20).await;
    let (second, _other, _) = connect(1 << 20).await;
    // The pool takes the last connection first.
    let ready = Arc::new(Mutex::new(vec![second, first]));
    let open: Connect = Arc::new(move || {
        let client = ready.lock().unwrap().pop().unwrap();
        Box::pin(async move { Ok(client) })
    });
    let runtime = Arc::new(One(Mutex::new(None)));
    let pool = Pool::new(runtime, listener, open, 2);

    let mut txn = pool.begin_with(b"", b"", b"", None, " ").await.unwrap();
    assert_eq!(server.call().await.1, "tpc_begin");
    txn.store(Oid(1), Tid(1), b"alone").await.unwrap();
    assert_eq!(server.call().await.1, "storea");

    let other = pool.begin_with(b"", b"", b"", None, " ").await.unwrap();
    writes.store(0, Ordering::SeqCst);
    txn.store(Oid(2), Tid(1), b"beside").await.unwrap();
    txn.store(Oid(3), Tid(1), b"beside").await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(writes.load(Ordering::SeqCst), 0);

    drop(other);
    // The other transaction ends soon after its drop. Then a store sends
    // the stores that wait.
    while writes.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
        txn.store(Oid(4), Tid(1), b"alone").await.unwrap();
    }
    assert_eq!(server.call().await.2[0], bin8(2));
    assert_eq!(server.call().await.2[0], bin8(3));
}

#[tokio::test]
async fn the_calls_of_a_transaction_keep_their_order() {
    let (_client, mut txn, mut server, _writes) = begin(1 << 20).await;
    txn.stage(Oid(1), Tid(1), b"one", false).unwrap();
    txn.delete_object(Oid(2), Tid(1)).await.unwrap();
    txn.stage(Oid(3), Tid(1), b"three", false).unwrap();
    txn.check_current_serial(Oid(4), Tid(1)).await.unwrap();
    txn.stage(Oid(5), Tid(1), b"five", false).unwrap();
    let (voted, calls) = tokio::join!(txn.vote(), server.until("vote", voted_all()));
    voted.unwrap();
    let names = [
        "storea",
        "deleteObject",
        "storea",
        "checkCurrentSerialInTransaction",
        "storea",
    ];
    let expected: Vec<_> = names.into_iter().map(str::to_owned).zip(1..).collect();
    assert_eq!(calls, expected);
}

#[tokio::test]
async fn a_store_that_is_dropped_while_the_queue_is_full_loses_no_store() {
    let (_client, mut txn, mut server, _writes) = begin(1 << 10).await;
    // The server reads nothing, so the queue fills.
    let data = vec![7; 70_000];
    let mut oid = 0;
    loop {
        oid += 1;
        let store = txn.store(Oid(oid), Tid(1), &data);
        if tokio::time::timeout(Duration::from_millis(100), store)
            .await
            .is_err()
        {
            break;
        }
        assert!(oid < 1000, "the queue never fills");
    }
    let (voted, calls) = tokio::join!(txn.vote(), server.until("vote", voted_all()));
    voted.unwrap();
    assert_eq!(calls, stores(1..oid + 1));
}

#[tokio::test]
async fn the_end_of_a_transaction_drops_the_stores_that_wait() {
    let (client, mut txn, mut server, _writes) = begin(1 << 20).await;
    txn.stage(Oid(1), Tid(1), b"one", false).unwrap();
    let (aborted, calls) = tokio::join!(txn.abort(), server.until("tpc_abort", Value::Nil));
    aborted.unwrap();
    assert_eq!(calls, []);
    // The drop of an open transaction sends its abort alone too.
    let mut txn = client.begin(b"", b"", b"").await.unwrap();
    txn.stage(Oid(2), Tid(1), b"two", false).unwrap();
    drop(txn);
    let calls = server.until("tpc_abort", Value::Nil).await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "tpc_begin");
}

#[tokio::test]
async fn a_store_on_a_closed_connection_fails() {
    let (client, mut txn, server, _writes) = begin(1 << 20).await;
    drop(server);
    client.closed().await;
    let stored = txn.store(Oid(1), Tid(1), b"one").await;
    assert!(matches!(stored, Err(Error::Disconnected)), "{stored:?}");
}
