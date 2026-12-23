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
use std::sync::Arc;
use std::time::Duration;

use super::net::{self, LinkStream, SimStream};
use super::world::{self, Owner, Shared, Task};
use crate::admin::{self, Health};
use crate::protocol::newcomer::Newcomer;
use crate::protocol::{self, Connection, Stopping, Storages};
use crate::replication::{self, Leader, Security};
use crate::runtime::{BoxFuture, Runtime};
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
        Box::pin(world::sleep(&self.shared, duration))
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
        self.shared.now()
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

/// Return the task that serves the connection `conn` of `client` to the
/// server of `generation` on `stream`, as the accept loop of `zoe serve`
/// starts it, with the default bounds of `zoe serve`.
pub(crate) fn accept(
    shared: &Arc<Shared>,
    client: usize,
    conn: u64,
    generation: u32,
    stream: SimStream,
    storages: Arc<Storages>,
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
    // No stop of the server comes: the simulator stops a server by a
    // crash or at the end of a run. A drain closes the connection through
    // its own signal, and can drop its task, as `zoe serve` does.
    let (_, never) = Stopping::new();
    let stopping = never.connection();
    let serve = protocol::serve_stream(
        stream.clone(),
        stream,
        connection,
        storages,
        stopping.clone(),
    );
    Box::pin(async move {
        tokio::select! {
            biased;
            () = stopping.dropped() => {}
            () = serve => {}
        }
    })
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
/// serve` starts it at the time `now`. The reader has a name and the end
/// `stream` of the connection.
pub(crate) fn accept_link(
    shared: &Arc<Shared>,
    conn: u64,
    generation: u32,
    now: Duration,
    (peer, stream): (String, LinkStream),
    leader: Arc<Leader>,
) -> Task {
    let runtime = SimRuntime::server(shared, generation, None, Some(conn));
    let (_, never) = Stopping::new();
    Box::pin(replication::serve(
        stream,
        peer,
        Security::Plain,
        leader,
        Newcomer::uncounted(now),
        never,
        Arc::new(runtime),
    ))
}
