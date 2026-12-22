//! The progress of the bytes that go out to a client.
//!
//! A client that reads nothing fills its socket, then the writer of its
//! connection waits. `stalled` ends when the socket took no byte for the
//! idle timeout. It counts the bytes that the socket takes (`Counted`), not
//! the frames: one frame can hold many MiB, and a slow client can take a
//! long time to read it.
//!
//! Over TLS, the count is under the TLS stream. rustls holds up to 64 KiB
//! of bytes that the socket did not take yet. So a write can end while the
//! socket takes nothing, and the socket can take bytes while a write or a
//! flush waits.
//!
//! The kernel wakes the writer only when a large part of the send buffer
//! is free. A slow client can need more than the idle timeout for that. So
//! `stalled` also reads the send queue of the socket: a queue that got
//! smaller is progress.

use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::os::fd::RawFd;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::send_queue;
use crate::runtime::Runtime;

/// The count of the bytes that a `Counted` stream took.
#[derive(Clone, Default)]
pub(crate) struct Taken(Arc<AtomicU64>);

impl Taken {
    fn add(&self, bytes: usize) {
        self.0.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// A stream, or its write half, that counts the bytes that it takes.
pub(crate) struct Counted<S> {
    stream: S,
    taken: Taken,
}

impl<S> Counted<S> {
    pub(crate) fn new(stream: S) -> Self {
        Self {
            stream,
            taken: Taken::default(),
        }
    }

    /// Return the count of the bytes that the stream takes.
    pub(crate) fn taken(&self) -> Taken {
        self.taken.clone()
    }

    /// Count the bytes of the write `written`.
    fn count(&self, written: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        if let Poll::Ready(Ok(bytes)) = written {
            self.taken.add(bytes);
        }
        written
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Counted<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Counted<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(cx, bytes);
        self.count(written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        parts: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write_vectored(cx, parts);
        self.count(written)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Wait until the client takes no byte for `timeout`, on the clock of
/// `runtime`. Wait forever without a timeout. `taken` counts the bytes that
/// the socket of the client takes. `socket` is the descriptor of that
/// socket, which the caller holds open, or `None` for a stream without one.
///
/// Poll the write first, and this wait after it, in one task. Then a write
/// that took bytes starts the time again before this wait reads the clock.
/// The time starts at the first poll, so a write that does not wait starts
/// no timer.
pub(super) async fn stalled(
    taken: &Taken,
    socket: Option<RawFd>,
    runtime: &dyn Runtime,
    timeout: Option<Duration>,
) {
    let Some(timeout) = timeout else {
        return std::future::pending().await;
    };
    let unread = || socket.and_then(|fd| send_queue::unacked(fd).ok());
    let mut count = taken.count();
    let mut queue = unread();
    // The time of the last progress that this wait saw.
    let mut last = runtime.now();
    let mut timer = runtime.sleep(timeout);
    poll_fn(|cx| {
        loop {
            if taken.count() != count {
                count = taken.count();
                last = runtime.now();
            }
            ready!(timer.as_mut().poll(cx));
            // Only the client makes the queue smaller.
            let before = std::mem::replace(&mut queue, unread());
            if let (Some(before), Some(now)) = (before, queue)
                && now < before
            {
                last = runtime.now();
            }
            let left = last.saturating_add(timeout).saturating_sub(runtime.now());
            if left.is_zero() {
                return Poll::Ready(());
            }
            timer = runtime.sleep(left);
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use rmpv::Value;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
    use tokio::sync::watch;
    use tokio::task::JoinHandle;
    use zoe_core::{Oid, Store, Tid};
    use zoe_wire::p64;

    use super::*;
    use crate::protocol::testing::{
        Clock, Fresh, TIMEOUT, bytes, call_bytes, commit_blob, decode, fresh_dir, never_stops, poll,
    };
    use crate::protocol::{
        Connection, NamedStorage, PROTOCOL, Pool, Queues, Storages, frame, serve_stream,
    };

    /// The idle timeout of the tests, on the clock of the test.
    const IDLE: Duration = Duration::from_secs(300);

    /// The bytes that the stream of a client holds in each direction.
    const SOCKET: usize = 4 * 1024;

    /// The size of the record and of the blob: more than the server lets
    /// wait for one client.
    const LARGE: usize = 4 << 20;

    /// The oid of the record of `LARGE` bytes and the oid of the blob.
    const RECORD: Oid = Oid(1);
    const BLOB: Oid = Oid(2);

    /// Bytes that differ from one place to the next.
    fn large() -> Vec<u8> {
        (0..LARGE).map(|i| (i % 253) as u8).collect()
    }

    /// A client that is registered with a storage that holds a large record
    /// and a large blob. The server runs on the clock of the test.
    struct Peer {
        stream: DuplexStream,
        clock: Clock,
        /// The task of the connection.
        served: JoinHandle<()>,
        storage: Arc<NamedStorage>,
        store: Arc<Store>,
        blob: Tid,
        _dir: Fresh,
    }

    impl Peer {
        async fn register(name: &str, idle_timeout: Option<Duration>) -> Self {
            let dir = fresh_dir(name);
            let store = Arc::new(Store::open(&dir).unwrap());
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.store(RECORD, Tid::ZERO, &large()).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
            let blob = commit_blob(&store, BLOB, &large());
            let storage = NamedStorage::new("1", &dir, Arc::clone(&store), Queues::DEFAULT);
            let storage = Arc::new(storage);
            let storages = Storages::new(vec![Arc::clone(&storage)], Queues::DEFAULT.client);
            let clock = Clock::new();
            let (near, far) = tokio::io::duplex(SOCKET);
            let connection = Connection {
                peer: "test".to_owned(),
                runtime: Arc::new(clock.clone()),
                max_frame_size: crate::serve::DEFAULT_MAX_FRAME_SIZE.get(),
                idle_timeout,
                read_only: false,
                socket: None,
            };
            // A drain can drop the task, as the accept loop lets it.
            let stopping = never_stops().connection();
            let served = tokio::spawn(async move {
                let (reader, writer) = tokio::io::split(far);
                let signal = stopping.clone();
                tokio::select! {
                    biased;
                    () = stopping.dropped() => {}
                    () = serve_stream(reader, writer, connection, Arc::new(storages), signal) => {}
                }
            });
            let mut peer = Self {
                stream: near,
                clock,
                served,
                storage,
                store,
                blob,
                _dir: dir,
            };
            assert_eq!(peer.read().await, PROTOCOL);
            frame::write(&mut peer.stream, PROTOCOL).await.unwrap();
            let args = vec![Value::from("1"), Value::Boolean(false)];
            peer.send(1, "register", args).await;
            peer.read().await;
            peer
        }

        /// Send a call. The id 0 is a call without a reply.
        async fn send(&mut self, id: i64, method: &str, args: Vec<Value>) {
            let call = call_bytes(id, method, args);
            frame::write(&mut self.stream, &call).await.unwrap();
        }

        async fn read(&mut self) -> Vec<u8> {
            let frame = frame::read(&mut self.stream, u32::MAX).await;
            frame.unwrap().expect("the server closed the connection")
        }

        /// Ask for the blob, and read the first bytes of its first frame.
        /// The download then runs until the client reads most of the blob.
        async fn start_download(&mut self) {
            let args = vec![p64(BLOB.0), p64(self.blob.0)];
            self.send(3, "sendBlob", args).await;
            self.stream.read_exact(&mut [0; 4]).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_client_that_reads_nothing_of_its_download_loses_its_connection_and_its_locks() {
        let mut peer = Peer::register("unread-download", Some(IDLE)).await;
        let txn = Value::from(7);
        let begin = vec![txn.clone(), Value::Nil, Value::Nil, Value::Map(vec![])];
        peer.send(0, "tpc_begin", begin).await;
        let pickle = Value::Binary(b"pickle".to_vec());
        let store = vec![p64(3), p64(0), pickle, txn.clone()];
        peer.send(0, "storea", store).await;
        peer.send(2, "vote", vec![txn]).await;
        let (id, flags, _, _) = decode(&peer.read().await);
        assert_eq!((id, flags), (2.into(), 0.into()));
        assert!(!peer.store.lock_table_is_empty());

        peer.start_download().await;
        // The task of the connection ends after each thread of its calls.
        peer.clock.pass(IDLE, &mut peer.served).await.unwrap();
        assert!(peer.store.lock_table_is_empty());
    }

    #[tokio::test]
    async fn a_client_that_reads_nothing_after_the_end_of_its_side_loses_its_connection() {
        let mut peer = Peer::register("unread-record", Some(IDLE)).await;
        let args = vec![p64(RECORD.0), p64(u64::MAX >> 1)];
        peer.send(2, "loadBefore", args).await;
        peer.stream.shutdown().await.unwrap();
        // The reply is on its way.
        peer.stream.read_exact(&mut [0; 4]).await.unwrap();
        peer.clock.pass(IDLE, &mut peer.served).await.unwrap();
    }

    #[tokio::test]
    async fn a_drain_closes_the_socket_of_a_client_that_reads_nothing() {
        let mut peer = Peer::register("unread-drain", None).await;
        peer.start_download().await;
        // The connection does not end by itself, so the drain drops its task.
        let maintenance = &peer.storage.maintenance;
        let drain = maintenance.enter(peer.clock.now(), Duration::ZERO);
        let store = Arc::downgrade(&peer.store);
        let pool = Pool::new(std::num::NonZeroUsize::MIN);
        let mut stop = watch::channel(false).1;
        let settled = maintenance.settle(&drain, &store, &pool, &peer.clock, &mut stop);
        let report = peer.clock.pass(Duration::from_secs(1), settled).await;
        assert_eq!(report.unwrap().connections_closed, 1);
        // A write of the client fails when no half of the stream is left.
        let closed = async { while peer.stream.write_all(&[0; 1024]).await.is_ok() {} };
        tokio::time::timeout(TIMEOUT, closed)
            .await
            .expect("the socket stays open");
    }

    #[tokio::test]
    async fn a_client_that_takes_a_few_bytes_in_each_idle_timeout_gets_its_whole_blob() {
        let mut peer = Peer::register("slow-download", Some(IDLE)).await;
        let args = vec![p64(BLOB.0), p64(peer.blob.0)];
        peer.send(3, "sendBlob", args).await;
        // One chunk of 64 KiB takes many idle timeouts. The download runs
        // all that time, because most of the blob still waits.
        let mut taken = Vec::new();
        for _ in 0..200 {
            let mut piece = [0; 1024];
            let n = peer.stream.read(&mut piece).await.unwrap();
            assert!(n > 0, "the server closed after {} bytes", taken.len());
            taken.extend_from_slice(&piece[..n]);
            peer.clock.advance(IDLE / 10 * 9);
        }
        // The client reads the rest at once.
        let mut stream = taken.as_slice().chain(&mut peer.stream);
        let mut blob = Vec::new();
        loop {
            let frame = frame::read(&mut stream, u32::MAX).await.unwrap().unwrap();
            let (id, flags, method, args) = decode(&frame);
            match method.as_str() {
                "receiveBlobChunk" => blob.extend_from_slice(bytes(&args[2])),
                ".reply" => {
                    assert_eq!((id, flags, args), (3.into(), 0.into(), Value::Nil));
                    break;
                }
                _ => {}
            }
        }
        assert!(blob == large(), "another blob of {} bytes", blob.len());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn a_send_queue_that_gets_smaller_starts_the_time_again() {
        use std::io::{Read, Write};
        use std::os::fd::AsRawFd;
        use std::os::unix::net::UnixStream;

        let (mut near, mut far) = UnixStream::pair().unwrap();
        near.set_nonblocking(true).unwrap();
        while near.write(&[0; 4096]).is_ok() {}
        let (clock, taken) = (Clock::new(), Taken::default());
        let socket = Some(near.as_raw_fd());
        let mut stalled = pin!(stalled(&taken, socket, &clock, Some(IDLE)));
        assert!(poll(&mut stalled).is_pending());
        // The client reads too few bytes to wake a writer.
        far.read_exact(&mut [0; 8192]).unwrap();
        clock.advance(IDLE);
        assert!(poll(&mut stalled).is_pending());
        // Then it reads nothing.
        clock.advance(IDLE);
        assert!(poll(&mut stalled).is_ready());
    }
}
