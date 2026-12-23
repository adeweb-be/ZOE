//! The runtime of the simulation, and the accept of a connection.
//!
//! The same runtime serves the server and the clients: its tasks are tasks
//! of the driver, its blocking threads run under the baton, and its sleeps
//! run on the simulated clock. A connection of the server runs
//! `protocol::serve_stream`, the code that `zoe serve` runs for each
//! connection, and the clients run `zoe-client`. A connection to the admin
//! port runs `admin::connection`, the code of the admin port of `zoe
//! serve`, and so the feed.

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Weak};
use std::time::Duration;

use tokio::sync::watch;

use super::net::{self, LinkStream, SimStream};
use super::world::{self, Owner, Shared, Task, killed};
use crate::admin::{self, Health};
use crate::protocol::newcomer::Newcomer;
use crate::protocol::{self, Connection, Stopping, Storages};
use crate::replication::{self, Port, Security};
use crate::runtime::{BoxFuture, Runtime, block_on};
use crate::serve::{DEFAULT_IDLE_TIMEOUT, DEFAULT_MAX_FRAME_SIZE};

/// The runtime of one actor of the simulation.
pub(crate) struct SimRuntime {
    shared: Arc<Shared>,
    owner: Owner,
    /// The client of the actor, or of the connection of the server.
    client: Option<usize>,
    /// The connection of the server that the actor serves.
    conn: Option<u64>,
    /// The bytes that a catch-up of a standby holds, and those of one
    /// write of a copy (`zoe_core::testing::with_catch_up`).
    catch_up: Option<(usize, usize)>,
}

impl SimRuntime {
    /// Return the runtime of `client`.
    pub(crate) fn client(shared: &Arc<Shared>, client: usize) -> Self {
        Self {
            shared: Arc::clone(shared),
            owner: Owner::Client(client),
            client: Some(client),
            conn: None,
            catch_up: None,
        }
    }

    /// Return the runtime of the process `generation`, for the connection
    /// `conn` when it serves one.
    pub(crate) fn server(
        shared: &Arc<Shared>,
        generation: u32,
        client: Option<usize>,
        conn: Option<u64>,
    ) -> Self {
        Self {
            shared: Arc::clone(shared),
            owner: Owner::Server(generation),
            client,
            conn,
            catch_up: None,
        }
    }

    /// Bound the catch-ups that start on a thread of the runtime: `held`
    /// bytes wait at most, and a write of a copy takes `write` bytes.
    pub(crate) fn catch_up(mut self, held: usize, write: usize) -> Self {
        self.catch_up = Some((held, write));
        self
    }

    fn spawn_task(&self, task: Task) {
        let mut state = self.shared.lock();
        state.spawn(&self.shared.ready, self.owner, task);
    }

    fn sleep_for(&self, duration: Duration) -> BoxFuture<()> {
        let process = match self.owner {
            Owner::Server(generation) => Some(generation),
            Owner::Client(_) => None,
        };
        Box::pin(world::sleep_of(&self.shared, process, duration))
    }
}

impl Runtime for SimRuntime {
    fn spawn(&self, task: BoxFuture<()>) {
        self.spawn_task(task);
    }

    fn spawn_blocking(&self, work: Box<dyn FnOnce() + Send>) {
        let Owner::Server(generation) = self.owner else {
            unreachable!("only the server starts a blocking thread");
        };
        let work: Box<dyn FnOnce() + Send> = match self.catch_up {
            Some((held, write)) => {
                Box::new(move || zoe_core::testing::with_catch_up(held, write, work))
            }
            None => work,
        };
        world::spawn_thread(&self.shared, generation, self.client, self.conn, work);
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<()> {
        self.sleep_for(duration)
    }

    fn now(&self) -> Duration {
        let state = self.shared.lock();
        match self.owner {
            Owner::Server(generation) => state.clock_of(generation),
            Owner::Client(_) => state.now,
        }
    }
}

impl zoe_client::Runtime for SimRuntime {
    fn connect(
        &self,
        addr: SocketAddr,
    ) -> zoe_client::runtime::BoxFuture<io::Result<Box<dyn zoe_client::runtime::Stream>>> {
        let shared = Arc::clone(&self.shared);
        let client = self.client.expect("a client connects");
        Box::pin(async move {
            let node = shared.lock().pair.at(addr);
            let stream = match node {
                Some(node) => net::connect_node(&shared, client, node).await?,
                None => net::connect(&shared, client).await?,
            };
            Ok(Box::new(stream) as Box<dyn zoe_client::runtime::Stream>)
        })
    }

    fn spawn(&self, task: zoe_client::runtime::BoxFuture<()>) {
        self.spawn_task(task);
    }

    fn sleep(&self, duration: Duration) -> zoe_client::runtime::BoxFuture<()> {
        self.sleep_for(duration)
    }
}

/// The time between two looks at the connections of a ZEO port that closes.
const LOOK: Duration = Duration::from_millis(10);

/// The close of a ZEO port, as each connection of the port sees it.
#[derive(Clone)]
pub(crate) struct Closing {
    pub(crate) stopping: Stopping,
    /// True once each connection must drop.
    dropped: watch::Receiver<bool>,
    /// The share of a connection that runs. `Closer::close` waits for the
    /// drop of each one.
    _open: Arc<()>,
}

/// The one that closes a ZEO port.
pub(crate) struct Closer {
    stop: watch::Sender<bool>,
    drop: watch::Sender<bool>,
    /// The connections that run.
    open: Weak<()>,
}

impl Closing {
    pub(crate) fn new() -> (Closer, Self) {
        let (stop, stopping) = Stopping::new();
        let (drop, dropped) = watch::channel(false);
        let open = Arc::new(());
        let closer = Closer {
            stop,
            drop,
            open: Arc::downgrade(&open),
        };
        let closing = Self {
            stopping,
            dropped,
            _open: open,
        };
        (closer, closing)
    }

    /// Return the close of a port that no stop closes.
    pub(crate) fn never() -> Self {
        Self::new().1
    }

    /// Run `serve`, which serves a connection of the port, until it ends or
    /// must drop. The future holds its share of the port until then.
    async fn runs(mut self, serve: impl Future<Output = ()>) {
        tokio::select! {
            biased;
            Ok(_) = self.dropped.wait_for(|dropped| *dropped) => {}
            () = serve => {}
        }
    }
}

impl Closer {
    /// Close each connection of the port of `storages` as the stop of `zoe
    /// serve` does: the calls that the server received end first. After
    /// `time`, drop the connections that are left. The call blocks. The
    /// caller first removes the port, which has a `Closing` too.
    pub(crate) fn close(self, storages: &Storages, runtime: &dyn Runtime, time: Duration) {
        self.stop.send_replace(true);
        storages.wake_packs();
        let until = runtime.now() + time;
        while self.open.strong_count() > 0 && !killed() {
            if runtime.now() >= until {
                self.drop.send_replace(true);
            }
            block_on(runtime.sleep(LOOK));
        }
    }
}

/// Return the task that serves the connection `conn` of `client` to the
/// server of `generation` on `stream`, as the accept loop of `zoe serve`
/// starts it, with the default bounds of `zoe serve`. `closing` is the
/// close of its port.
pub(crate) fn accept(
    shared: &Arc<Shared>,
    client: usize,
    conn: u64,
    generation: u32,
    stream: SimStream,
    storages: Arc<Storages>,
    closing: Closing,
) -> Task {
    let runtime = SimRuntime::server(shared, generation, Some(client), Some(conn));
    let connection = Connection {
        peer: format!("c{client}"),
        runtime: Arc::new(runtime),
        max_frame_size: DEFAULT_MAX_FRAME_SIZE.get(),
        idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
        read_only: false,
        // The stream of the simulator has no socket.
        socket: None,
    };
    // A drain closes the connection through its own signal, and can drop its
    // task, as `zoe serve` does.
    let stopping = closing.stopping.connection();
    let serve = protocol::serve_stream(
        stream.clone(),
        stream,
        connection,
        storages,
        stopping.clone(),
    );
    Box::pin(closing.runs(async move {
        tokio::select! {
            biased;
            () = stopping.dropped() => {}
            () = serve => {}
        }
    }))
}

/// Return the task that serves the connection `conn` of `client` to the
/// admin port of the server of `generation` on `stream`, as the admin port
/// of `zoe serve` starts it.
pub(crate) fn accept_admin(
    shared: &Arc<Shared>,
    client: usize,
    conn: u64,
    generation: u32,
    stream: SimStream,
    health: Arc<Health>,
) -> Task {
    let runtime = SimRuntime::server(shared, generation, Some(client), Some(conn));
    // The admin port of the simulation has no bound of its connections.
    Box::pin(admin::connection(
        stream,
        format!("c{client}"),
        health,
        Arc::new(runtime),
        None,
    ))
}

/// Return the task that serves the connection `conn` to the replication
/// port of the server of `generation`, as the replication port of `zoe
/// serve` starts it at the time `now` of its clock. The reader has a name and
/// the end `stream` of the connection. `port` gives the answer in each role.
pub(crate) fn accept_link(
    shared: &Arc<Shared>,
    conn: u64,
    generation: u32,
    now: Duration,
    (peer, stream): (String, LinkStream),
    port: Arc<Port>,
) -> Task {
    let runtime = SimRuntime::server(shared, generation, None, Some(conn));
    let (_, never) = Stopping::new();
    Box::pin(replication::serve(
        stream,
        peer,
        Security::Plain,
        port,
        Newcomer::uncounted(now),
        never,
        Arc::new(runtime),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_holds_its_port_until_its_end() {
        let (closer, closing) = Closing::new();
        let connection = closing.clone().runs(std::future::pending());
        drop(closing);
        assert_eq!(closer.open.strong_count(), 1);
        drop(connection);
        assert_eq!(closer.open.strong_count(), 0);
    }
}
