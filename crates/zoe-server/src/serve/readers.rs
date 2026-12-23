//! The read port (ADR 0075, section 7): `--read-listen` opens it for clients
//! that only read, on a server that leads and on one that follows.
//!
//! The port is open while each storage of the server can show its commits to
//! a client (`replication::Reads`). Then one accept loop runs, as for the ZEO
//! port. When one storage closes, the port closes for all of them, and each
//! connection ends before the close of the storage goes on.
//!
//! A closed port refuses each connection at the level of TCP: the server
//! holds its address and does not listen. A stock client tries such an
//! address again soon. After a connection that opens and then fails, it does
//! not try the address again while another server answers.

use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::watch;

use super::ServeOptions;
use super::listener::{Listener, Reserved, Running, Tasks, accept};
use crate::protocol::{DOWNLOADS, NamedStorage, Pool, Stopping, Storages};
use crate::replication::Gate;
use crate::tls::Tls;

/// The time that the connections have to end by themselves when the port
/// closes.
const GRACE: Duration = Duration::from_secs(1);

/// The pause after a listen that failed.
const RETRY: Duration = Duration::from_secs(1);

/// The clients of the read port of a server.
pub(super) struct Readers {
    state: Mutex<State>,
    rounds: UnboundedSender<Round>,
    pool: Pool,
    /// The most invalidations that wait for one client.
    client_queue: usize,
}

struct State {
    /// The storages that can take clients, by their number.
    storages: Vec<Option<Arc<NamedStorage>>>,
    /// The last round. It can have ended.
    last: Option<Arc<Ending>>,
    /// The server stops, so the port opens no more.
    over: bool,
}

/// The port from an open to the next close.
struct Round {
    storages: Storages,
    stopping: Stopping,
    tasks: Arc<Tasks>,
    /// The accept loop counts as a task from the start of the round.
    accepting: Running,
}

/// The way to end a round.
struct Ending {
    stop: watch::Sender<bool>,
    tasks: Arc<Tasks>,
}

impl Ending {
    /// End the round, and wait until each connection is closed.
    fn end(&self) {
        self.stop.send_replace(true);
        if self.tasks.wait(GRACE) > 0 {
            self.tasks.drop_all();
            while self.tasks.wait(GRACE) > 0 {}
        }
    }
}

impl Readers {
    /// The threads that the clients of the port can hold, next to those of
    /// the other clients.
    pub(super) fn threads(options: &ServeOptions) -> usize {
        options.pool_threads().get().saturating_add(DOWNLOADS)
    }

    /// Return the clients of the port of a server with `options`, and its
    /// rounds for `ReadPort::run`.
    pub(super) fn new(options: &ServeOptions) -> (Arc<Self>, Rounds) {
        let (rounds, opened) = mpsc::unbounded_channel();
        let readers = Self {
            state: Mutex::new(State {
                storages: vec![None; options.storages.len()],
                last: None,
                over: false,
            }),
            rounds,
            pool: Pool::new(options.pool_threads()),
            client_queue: options.queues.client,
        };
        (Arc::new(readers), Rounds(opened))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Return the gate of the storage number `n`.
    pub(super) fn gate(self: &Arc<Self>, n: usize) -> Box<dyn Gate> {
        let readers = Arc::clone(self);
        Box::new(Place { readers, n })
    }

    /// Tell the port to close for good. Do not wait.
    pub(super) fn signal(&self) {
        let last = {
            let mut state = self.lock();
            state.over = true;
            state.storages.fill(None);
            state.last.clone()
        };
        if let Some(last) = last {
            last.stop.send_replace(true);
        }
    }

    /// Wait at most `time` for the connections after `signal`. Then drop the
    /// ones that remain.
    pub(super) fn wait(&self, time: Duration) {
        let last = self.lock().last.clone();
        if let Some(last) = last
            && last.tasks.wait(time) > 0
        {
            last.tasks.drop_all();
        }
    }

    fn opens(&self, n: usize, storage: &Arc<NamedStorage>) {
        let mut state = self.lock();
        if state.over || state.storages[n].is_some() {
            return;
        }
        state.storages[n] = Some(Arc::clone(storage));
        let all: Option<Vec<_>> = state.storages.iter().cloned().collect();
        let Some(all) = all else {
            return;
        };
        let (stop, stopping) = Stopping::new();
        let tasks = Arc::new(Tasks::default());
        let round = Round {
            storages: Storages::new(all, self.client_queue)
                .with_pool(self.pool.clone())
                .only_reads(),
            stopping,
            accepting: tasks.start(),
            tasks: Arc::clone(&tasks),
        };
        state.last = Some(Arc::new(Ending { stop, tasks }));
        // Without `ReadPort::run`, the runtime stops: the round drops.
        let _ = self.rounds.send(round);
    }

    fn closes(&self, n: usize) {
        let last = {
            let mut state = self.lock();
            state.storages[n] = None;
            state.last.clone()
        };
        // Another storage can have ended the round, and still wait.
        if let Some(last) = last {
            last.end();
        }
    }
}

/// One storage of the port.
struct Place {
    readers: Arc<Readers>,
    n: usize,
}

impl Gate for Place {
    fn opens(&self, storage: &Arc<NamedStorage>) {
        self.readers.opens(self.n, storage);
    }

    fn closes(&self) {
        self.readers.closes(self.n);
    }
}

/// The rounds that `ReadPort::run` serves.
pub(super) struct Rounds(UnboundedReceiver<Round>);

/// The address of the port, and the settings of its connections.
pub(super) struct ReadPort {
    pub(super) address: Reserved,
    pub(super) max_frame_size: u32,
    pub(super) idle_timeout: Option<Duration>,
    pub(super) tls: Option<Arc<Tls>>,
}

impl ReadPort {
    /// Serve each of `rounds`, one after the other.
    pub(super) async fn run(mut self, mut rounds: Rounds) {
        while let Some(round) = rounds.0.recv().await {
            let Round {
                storages,
                mut stopping,
                tasks,
                accepting,
            } = round;
            match self.listen(&mut stopping).await {
                Some(listener) => {
                    tracing::info!(address = %self.address.address(), "the read port is open");
                    accept(
                        Listener::Tcp(listener),
                        Arc::new(storages),
                        self.max_frame_size,
                        self.idle_timeout,
                        stopping,
                        tasks,
                        self.tls.clone(),
                    )
                    .await;
                    tracing::info!(address = %self.address.address(), "the read port is closed");
                }
                None => drop(storages),
            }
            // A listen of the next round tries again.
            let _ = self.address.hold();
            drop(accepting);
        }
    }

    /// Listen on the address. Return `None` when the round ends first.
    async fn listen(&mut self, stopping: &mut Stopping) -> Option<TcpListener> {
        let mut said = false;
        loop {
            if stopping.is_set() {
                return None;
            }
            let error: io::Error = match self.address.listen() {
                Ok(listener) => return Some(listener),
                Err(error) => error,
            };
            if !std::mem::replace(&mut said, true) {
                tracing::error!(
                    address = %self.address.address(),
                    "the read port does not open, and tries again: {error}"
                );
            }
            tokio::select! {
                biased;
                () = stopping.wait() => return None,
                () = tokio::time::sleep(RETRY) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{SocketAddr, TcpStream};
    use std::time::Instant;

    use zoe_core::Store;

    use super::super::StorageOptions;
    use super::*;
    use crate::protocol::Queues;
    use crate::protocol::testing::fresh_dir;

    /// Wait until a connection to `address` opens, or until it fails.
    fn wait(address: SocketAddr, open: bool) -> Option<TcpStream> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let stream = TcpStream::connect(address).ok();
            if stream.is_some() == open {
                return stream;
            }
            assert!(Instant::now() < deadline, "the port: not {open}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Wait until the test alone holds `storage`.
    fn wait_alone(storage: &Arc<NamedStorage>) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while Arc::strong_count(storage) > 1 {
            assert!(Instant::now() < deadline, "the port holds the storage");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn the_port_is_open_while_each_storage_takes_clients() {
        let dir = fresh_dir("read-port");
        let names = ["a", "b"];
        let storages = names.map(|name| {
            let store = Arc::new(Store::open(dir.join(name)).unwrap());
            let named = NamedStorage::new(name, &dir.join(name), store, Queues::DEFAULT);
            Arc::new(named)
        });
        let options = names.map(|name| StorageOptions::new(name, dir.join(name)));
        let options = ServeOptions::with_storages(options);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (readers, rounds) = Readers::new(&options);
        let address = {
            let _enter = runtime.enter();
            Reserved::new("127.0.0.1:0".parse().unwrap()).unwrap()
        };
        let addr = address.address();
        let port = ReadPort {
            address,
            max_frame_size: 1 << 20,
            idle_timeout: None,
            tls: None,
        };
        runtime.spawn(port.run(rounds));
        let gates = [readers.gate(0), readers.gate(1)];
        assert!(TcpStream::connect(addr).is_err());
        gates[0].opens(&storages[0]);
        assert!(TcpStream::connect(addr).is_err());
        gates[1].opens(&storages[1]);
        let connection = wait(addr, true);

        // The connection of a client that says nothing ends too.
        gates[1].closes();
        assert!(TcpStream::connect(addr).is_err());
        wait_alone(&storages[1]);
        drop(connection);

        // The port opens at the same address, and closes for good.
        gates[1].opens(&storages[1]);
        wait(addr, true);
        readers.signal();
        readers.wait(GRACE);
        wait(addr, false);
        gates[1].opens(&storages[1]);
        wait_alone(&storages[1]);
    }
}
