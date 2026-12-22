//! The bounds of the connections that did not register.
//!
//! A peer can open connections and send nothing. Each one holds a file
//! descriptor, and the process has a limit of them. So a connection is a
//! newcomer from its accept until the frame of its `register`, or its
//! `ruok`, arrived, and the server bounds the newcomers:
//!
//! - in time: the frame must arrive within [`REGISTER_WITHIN`] of the
//!   accept, the TLS handshake included. The heartbeats do not extend the
//!   time. The time that the server takes to run the call does not count,
//!   so a busy server closes no client that sent it;
//! - in number: past [`MOST`], a new connection closes the oldest newcomer.
//!   The server never stops accepting, so silent peers do not keep a client
//!   out;
//! - in bytes: a frame has at most [`MAX_FRAME`] bytes, or
//!   `--max-frame-size` when that is less.
//!
//! A `register` that fails leaves the connection open, and a client can
//! register again on it, as one with `read_only_fallback` does. The
//! connection is then a newcomer again, as a connection that the server
//! accepts when the reply goes into the queue.
//!
//! These bounds have no option. They hold with `--idle-timeout 0` too. An
//! idle timeout shorter than [`REGISTER_WITHIN`] closes a silent newcomer
//! sooner.
//!
//! A stock client and the native client send the protocol, then `register`,
//! as soon as they read the protocol of the server. A stock client with
//! several addresses registers with one server at a time: its connection to
//! the second server waits for the end of the `register` and of the cache
//! verification on the first one.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use super::Stopping;
use crate::runtime::{BoxFuture, Runtime};
use crate::serve::failures::Sparse;

/// The longest time from the accept of a connection until the frame of its
/// `register` arrived.
pub(crate) const REGISTER_WITHIN: Duration = Duration::from_secs(10);

/// The most newcomers of a server at once. It is more than the clients of a
/// large deployment that connect in the time of one `register`, and it
/// leaves a quarter of a limit of 1,024 descriptors to the stores and to the
/// clients that registered.
const MOST: usize = 768;

/// The longest frame of a newcomer, in bytes. The longest one that a client
/// sends is `register`: a storage name, a flag and a list of extensions.
/// The newcomers hold at most 12 MiB of frames together.
pub(crate) const MAX_FRAME: u32 = 16 << 10;

/// Log that the time of the newcomer `peer` is over.
pub(crate) fn log_late(peer: &str) {
    tracing::info!(
        client = peer,
        seconds = REGISTER_WITHIN.as_secs(),
        "no register in the time after the accept: closing the connection"
    );
}

/// The newcomers of a server.
pub(crate) struct Newcomers {
    most: usize,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The number of the next newcomer.
    next: u64,
    /// The signal that closes each newcomer, by its number. The first one is
    /// the oldest.
    waiting: BTreeMap<u64, Stopping>,
    /// The log line of the newcomers that the bound closes.
    closed: Sparse,
}

impl Default for Newcomers {
    fn default() -> Self {
        Self::with_most(MOST)
    }
}

impl Newcomers {
    /// Return a table of at most `most` newcomers.
    fn with_most(most: usize) -> Self {
        Self {
            most,
            state: Mutex::default(),
        }
    }

    /// Add the connection that `stopping` closes, which the server accepted
    /// at the time `now` of its runtime.
    pub(crate) fn accept(self: &Arc<Self>, now: Duration, stopping: Stopping) -> Newcomer {
        let number = self.add(now, stopping.clone());
        Newcomer {
            until: now.saturating_add(REGISTER_WITHIN),
            place: Some(Place {
                table: Arc::clone(self),
                stopping,
                number: Some(number),
            }),
        }
    }

    /// Add a newcomer and return its number. Past the bound, drop the task
    /// of the oldest one: that closes its connection at once, also when its
    /// peer reads nothing.
    fn add(&self, now: Duration, stopping: Stopping) -> u64 {
        let (number, oldest, line) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let number = state.next;
            state.next += 1;
            state.waiting.insert(number, stopping);
            let oldest = (state.waiting.len() > self.most)
                .then(|| state.waiting.pop_first())
                .flatten();
            let line = oldest.as_ref().and_then(|_| state.closed.event(now));
            (number, oldest, line)
        };
        if let Some((_, oldest)) = oldest {
            oldest.drop_task();
        }
        if let Some(closed) = line {
            tracing::warn!(
                closed,
                most = self.most,
                "too many connections that did not register: closing the oldest"
            );
        }
        number
    }

    /// Remove the newcomer `number`, when the bound did not close it.
    fn remove(&self, number: u64) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.waiting.remove(&number);
    }
}

/// The place of a connection among the newcomers of its server. Its drop
/// removes it.
struct Place {
    table: Arc<Newcomers>,
    /// The signal that closes the connection.
    stopping: Stopping,
    /// The number of the newcomer, or `None` while the connection is not
    /// one.
    number: Option<u64>,
}

impl Place {
    fn leave(&mut self) {
        if let Some(number) = self.number.take() {
            self.table.remove(number);
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.leave();
    }
}

/// The bounds of one connection while it is a newcomer.
pub(crate) struct Newcomer {
    /// The time on the clock of the runtime at which the server closes it.
    until: Duration,
    /// `None` for a connection that no table counts.
    place: Option<Place>,
}

impl Newcomer {
    /// Return the bounds of a connection that the server accepted at the
    /// time `now` and that no table counts.
    #[cfg(any(test, feature = "sim"))]
    pub(crate) fn uncounted(now: Duration) -> Self {
        Self {
            until: now.saturating_add(REGISTER_WITHIN),
            place: None,
        }
    }

    /// Wait on `runtime` until the time of the newcomer is over.
    pub(crate) fn late(&self, runtime: &dyn Runtime) -> BoxFuture<()> {
        runtime.sleep(self.until.saturating_sub(runtime.now()))
    }

    /// Tell if the time of the newcomer is over on `runtime`.
    pub(crate) fn is_late(&self, runtime: &dyn Runtime) -> bool {
        runtime.now() >= self.until
    }

    /// The frame of `register` or `ruok` arrived: the connection is not a
    /// newcomer any more.
    pub(crate) fn arrived(&mut self) {
        if let Some(place) = &mut self.place {
            place.leave();
        }
    }

    /// The `register` failed: the connection is a newcomer again, accepted
    /// at the time `now`.
    pub(crate) fn again(&mut self, now: Duration) {
        self.until = now.saturating_add(REGISTER_WITHIN);
        if let Some(place) = &mut self.place {
            place.leave();
            place.number = Some(place.table.add(now, place.stopping.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use rmpv::Value;
    use tokio::io::{AsyncWriteExt, DuplexStream};
    use tokio::sync::watch;
    use zoe_core::Store;

    use super::super::testing::{Fresh, TIMEOUT, call_bytes, decode, fresh_dir, never_stops};
    use super::super::{
        Close, Connection, NamedStorage, PROTOCOL, Pool, Queues, RUOK, Storages, frame,
        serve_newcomer,
    };
    use super::*;
    use crate::runtime::Tokio;

    /// A runtime on tokio whose time moves only when the test moves it.
    #[derive(Clone)]
    struct Clock(Arc<watch::Sender<Duration>>);

    impl Clock {
        fn new() -> Self {
            Self(Arc::new(watch::channel(Duration::from_secs(1_000)).0))
        }

        fn advance(&self, by: Duration) {
            self.0.send_modify(|now| *now += by);
        }
    }

    impl Runtime for Clock {
        fn spawn(&self, task: BoxFuture<()>) {
            Tokio.spawn(task);
        }

        fn spawn_blocking(&self, work: Box<dyn FnOnce() + Send>) {
            Tokio.spawn_blocking(work);
        }

        fn sleep(&self, duration: Duration) -> BoxFuture<()> {
            let until = self.now() + duration;
            let mut time = self.0.subscribe();
            Box::pin(async move {
                if time.wait_for(|now| *now >= until).await.is_err() {
                    std::future::pending::<()>().await;
                }
            })
        }

        fn now(&self) -> Duration {
            *self.0.borrow()
        }
    }

    /// A connection to a server without an idle timeout, whose client end
    /// is in the hands of the test.
    struct Peer {
        stream: DuplexStream,
        clock: Clock,
        newcomers: Arc<Newcomers>,
        /// The read pool of the server: one thread.
        pool: Pool,
        _dir: Fresh,
    }

    impl Peer {
        /// Connect to a server whose time is in the hands of the test, and
        /// read its protocol.
        async fn connect(name: &str) -> Self {
            let clock = Clock::new();
            Self::connect_on(name, clock.clone(), clock).await
        }

        /// Connect to a server on `runtime`, and read its protocol.
        async fn connect_on(name: &str, clock: Clock, runtime: impl Runtime) -> Self {
            let dir = fresh_dir(name);
            let store = Arc::new(Store::open(&dir).unwrap());
            let storage = NamedStorage::new("1", &dir, store, Queues::DEFAULT);
            let pool = Pool::new(NonZeroUsize::MIN);
            let storages = Storages::new(vec![Arc::new(storage)], Queues::DEFAULT.client)
                .with_pool(pool.clone());
            let (near, far) = tokio::io::duplex(1 << 20);
            let (reader, writer) = tokio::io::split(far);
            let newcomers = Arc::new(Newcomers::default());
            let stopping = never_stops().connection();
            let newcomer = newcomers.accept(runtime.now(), stopping.clone());
            let connection = Connection {
                peer: "test".to_owned(),
                runtime: Arc::new(runtime),
                max_frame_size: crate::serve::DEFAULT_MAX_FRAME_SIZE.get(),
                idle_timeout: None,
                read_only: false,
                socket: None,
            };
            tokio::spawn(serve_newcomer(
                reader,
                writer,
                connection,
                newcomer,
                Arc::new(storages),
                stopping,
            ));
            let mut peer = Self {
                stream: near,
                clock,
                newcomers,
                pool,
                _dir: dir,
            };
            assert_eq!(peer.read().await.unwrap(), PROTOCOL);
            peer
        }

        async fn write(&mut self, payload: &[u8]) {
            frame::write(&mut self.stream, payload).await.unwrap();
        }

        /// Read a frame, or `None` when the server closed the connection.
        async fn read(&mut self) -> Option<Vec<u8>> {
            tokio::time::timeout(TIMEOUT, frame::read(&mut self.stream, u32::MAX))
                .await
                .expect("no frame and no close")
                .unwrap()
        }

        /// Send `register` for the storage `name`.
        async fn register(&mut self, name: &str) {
            let args = vec![Value::from(name), Value::Boolean(false)];
            self.write(&call_bytes(1, "register", args)).await;
        }

        /// Read a reply. Tell if it is an error.
        async fn failed(&mut self) -> bool {
            let (_, flags, method, _) = decode(&self.read().await.expect("the server closed"));
            assert_eq!(method, ".reply");
            flags == Value::from(2)
        }

        /// Wait until the server read the frame that ends the time of the
        /// newcomer.
        async fn arrived(&self) {
            let arrived = async {
                while !self.newcomers.state.lock().unwrap().waiting.is_empty() {
                    tokio::task::yield_now().await;
                }
            };
            tokio::time::timeout(TIMEOUT, arrived)
                .await
                .expect("the frame did not arrive");
        }

        /// Take the thread of the read pool of the server until the sender
        /// that it returns drops.
        fn occupy(&self) -> std::sync::mpsc::Sender<()> {
            let (release, released) = std::sync::mpsc::channel::<()>();
            let taken = self.pool.try_start(&Tokio, move || {
                let _ = released.recv();
            });
            assert!(taken.is_ok(), "the thread of the pool is not free");
            release
        }
    }

    const HEARTBEAT: [u8; 11] = *b"\x94\xff\x00\xa6.reply\xc0";

    #[tokio::test]
    async fn a_peer_that_does_not_answer_the_protocol_has_the_time_of_a_newcomer() {
        let mut peer = Peer::connect("silent").await;
        peer.clock.advance(REGISTER_WITHIN);
        assert_eq!(peer.read().await, None);
    }

    #[tokio::test]
    async fn neither_the_protocol_nor_a_heartbeat_extends_the_time_of_a_newcomer() {
        let mut peer = Peer::connect("heartbeats").await;
        let step = REGISTER_WITHIN / 4;
        peer.clock.advance(step);
        peer.write(PROTOCOL).await;
        for _ in 0..2 {
            peer.clock.advance(step);
            peer.write(&HEARTBEAT).await;
        }
        peer.clock.advance(step);
        assert_eq!(peer.read().await, None);
    }

    #[tokio::test]
    async fn a_register_that_fails_gives_the_client_the_whole_time_again() {
        let mut peer = Peer::connect("again").await;
        let most = REGISTER_WITHIN - Duration::from_secs(1);
        peer.write(PROTOCOL).await;
        for _ in 0..3 {
            peer.clock.advance(most);
            peer.register("unknown").await;
            assert!(peer.failed().await);
        }
        peer.clock.advance(most);
        peer.register("1").await;
        assert!(!peer.failed().await);
        // The time does not run for a client that registered.
        for id in 2..5 {
            peer.clock.advance(REGISTER_WITHIN);
            peer.write(&call_bytes(id, "ping", vec![])).await;
            assert!(!peer.failed().await);
        }
    }

    #[tokio::test]
    async fn the_time_after_a_register_that_failed_ends_too() {
        let mut peer = Peer::connect("failed").await;
        peer.write(PROTOCOL).await;
        peer.register("unknown").await;
        assert!(peer.failed().await);
        // The server can put the reply before it starts the time again. So
        // the clock moves on until the close.
        let mut byte = [0; 1];
        let closed = async {
            loop {
                peer.clock.advance(REGISTER_WITHIN);
                let read = tokio::io::AsyncReadExt::read(&mut peer.stream, &mut byte);
                if let Ok(read) = tokio::time::timeout(Duration::from_millis(10), read).await {
                    return read.unwrap();
                }
            }
        };
        assert_eq!(tokio::time::timeout(TIMEOUT, closed).await, Ok(0));
    }

    #[tokio::test]
    async fn a_busy_server_keeps_a_client_whose_register_arrived() {
        let mut peer = Peer::connect("busy").await;
        let release = peer.occupy();
        peer.write(PROTOCOL).await;
        peer.register("1").await;
        peer.arrived().await;
        peer.clock.advance(REGISTER_WITHIN * 10);
        drop(release);
        assert!(!peer.failed().await);
    }

    #[tokio::test]
    async fn a_busy_server_answers_ruok() {
        let mut peer = Peer::connect("ruok").await;
        let release = peer.occupy();
        peer.write(RUOK).await;
        peer.arrived().await;
        peer.clock.advance(REGISTER_WITHIN * 10);
        drop(release);
        let status: serde_json::Value =
            serde_json::from_slice(&peer.read().await.expect("no status")).unwrap();
        assert!(status.get("1").is_some(), "{status}");
        assert_eq!(peer.read().await, None);
    }

    #[tokio::test]
    async fn a_newcomer_that_announces_a_long_frame_is_closed_at_once() {
        // The close waits for the last bytes of the client, on real time.
        let mut peer = Peer::connect_on("frame", Clock::new(), Tokio).await;
        peer.write(PROTOCOL).await;
        // The length only: the server does not wait for the payload.
        let length = (MAX_FRAME + 1).to_be_bytes();
        peer.stream.write_all(&length).await.unwrap();
        assert_eq!(peer.read().await, None);

        // The longest frame passes.
        let mut peer = Peer::connect("longest-frame").await;
        peer.write(PROTOCOL).await;
        let longest = MAX_FRAME as usize;
        let name = |len| Value::from("n".repeat(len));
        let register = |len| call_bytes(1, "register", vec![name(len), false.into()]);
        let around = register(longest / 2).len() - longest / 2;
        let payload = register(longest - around);
        assert_eq!(payload.len(), longest);
        peer.write(&payload).await;
        assert!(peer.failed().await);
    }

    #[test]
    fn past_the_bound_the_oldest_newcomer_closes_and_the_new_one_stays() {
        let table = Arc::new(Newcomers::with_most(3));
        let now = Duration::from_secs(1);
        let accept = || {
            let stopping = never_stops().connection();
            (table.accept(now, stopping.clone()), stopping)
        };
        let closed =
            |of: &[&Stopping]| -> Vec<bool> { of.iter().map(|s| s.closed(Close::Drop)).collect() };
        let (mut first, a) = accept();
        let (_second, b) = accept();
        let (mut third, c) = accept();
        assert_eq!(closed(&[&a, &b, &c]), [false; 3]);

        // A client that registers gives its place back.
        first.arrived();
        let (_fourth, d) = accept();
        assert_eq!(closed(&[&a, &b, &c, &d]), [false; 4]);

        // The next one closes the oldest.
        let (_fifth, e) = accept();
        assert_eq!(
            closed(&[&a, &b, &c, &d, &e]),
            [false, true, false, false, false]
        );

        // After a `register` that failed, a connection is the newest one.
        third.arrived();
        third.again(now);
        let (_sixth, f) = accept();
        assert_eq!(
            closed(&[&a, &c, &d, &e, &f]),
            [false, false, true, false, false]
        );

        // The end of a connection gives its place back.
        drop(third);
        let (_seventh, g) = accept();
        assert_eq!(closed(&[&a, &e, &f, &g]), [false; 4]);
    }
}
