//! What a server runs for its clients: the ZEO port, the MCP listener, the
//! feeds, the calls of the admin port, the sweep and the scrub.
//!
//! A server without a peer runs it from its start to its stop. A server with
//! a peer runs it while it leads (`replication::role`), so the end of
//! `Clients` leaves nothing that holds a store.

use std::net::SocketAddr;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::watch;

use super::listener::{Listener, SocketFile, Tasks, accept};
use super::{Error, FORCED_CLOSE, ServeOptions, mcp};
use crate::admin::{self, Health, StoreHealth};
use crate::feed::Feeds;
use crate::protocol::scrub::{self, Scrubber};
use crate::protocol::{NamedStorage, Pool, Stopping, Storages, sweep};
use crate::replication::Serving;
use crate::runtime::Tokio;
use crate::tls::Tls;

/// The ports of the clients. Each accepts after the open of the stores.
pub(super) struct Ports {
    pub(super) zeo: Listener,
    pub(super) socket_file: Option<SocketFile>,
    pub(super) mcp: Option<(TcpListener, SocketAddr)>,
}

/// The clients of a server.
pub(super) struct Clients {
    /// The sender of the stop to the accept loops and to each connection.
    stop: watch::Sender<bool>,
    storages: Arc<Storages>,
    /// The MCP server of the listener. The stop waits for its calls.
    mcp: Option<Arc<zoe_mcp::Http>>,
    /// The thread of the scrub, when the server has a scrub interval.
    scrubber: Option<Scrubber>,
    /// The accept loop and the connections that run.
    pub(super) tasks: Arc<Tasks>,
    /// The socket file of a unix domain socket. The stop removes it.
    socket_file: Option<SocketFile>,
    timeout: Duration,
}

impl Clients {
    /// Serve the clients of `storages` on `ports`, with the tasks on
    /// `runtime`. With `opened`, the ports and `/readyz` open once it gives
    /// true.
    pub(super) fn start(
        runtime: &Handle,
        options: &ServeOptions,
        tls: Option<Arc<Tls>>,
        health: &Arc<Health>,
        ports: Ports,
        storages: &[Arc<NamedStorage>],
        opened: Option<watch::Receiver<bool>>,
    ) -> Result<Self, Error> {
        let (stop, stopping) = Stopping::new();
        let gate = Gate {
            opened,
            stopping: stopping.clone(),
        };
        let found = storages.iter().map(|storage| StoreHealth {
            name: storage.name().to_owned(),
            no_stale_locks: storage.store().lock_table_is_empty(),
        });
        let found: Vec<_> = found.collect();
        let exported: Vec<_> = storages.iter().map(|storage| storage.exported()).collect();
        // The read port holds no store until it opens.
        let read: Vec<_> = storages.iter().map(Arc::downgrade).collect();
        let pool = Pool::new(options.pool_threads());
        let storages = Storages::new(storages.to_vec(), options.queues.client);
        let storages = Arc::new(storages.with_pool(pool.clone()));
        // The walks of the scrub run on a thread of their own. A thread that
        // does not start fails the start, as a store that does not open does.
        let pace = zoe_core::Pace::new(options.scrub_rate);
        let scrubber = Scrubber::start(scrub::stores(&storages), options.scrub_interval, pace)
            .map_err(Error::Runtime)?;
        health.measured(exported.clone());
        let mcp = ports.mcp.map(|(listener, addr)| {
            let http = Arc::new(mcp::http(
                exported.clone(),
                addr.ip().is_loopback(),
                options.mcp_principal.clone(),
                options.mcp_answers_memory,
            ));
            runtime.spawn(gate.clone().run(mcp::serve(
                listener,
                Arc::clone(&http),
                tls.clone(),
                stopping.clone(),
            )));
            http
        });
        health.calls(admin::Calls {
            storages: exported.clone(),
            pool: pool.clone(),
            timeout: options.shutdown_timeout,
        });
        let feeds = Feeds::new(exported, pool, stopping.clone(), options.feed_connections);
        // The expired keys of the ephemeral namespaces go once a minute.
        let swept = sweep::stores(&storages);
        runtime.spawn(sweep::run(swept, stopping.clone(), Arc::new(Tokio)));
        let tasks = Arc::new(Tasks::default());
        // The accept loop counts as a task from now on, so a stop waits for
        // it.
        let accepting = tasks.start();
        let accept = gate.clone().run(accept(
            ports.zeo,
            Arc::clone(&storages),
            options.max_frame_size.get(),
            (!options.idle_timeout.is_zero()).then_some(options.idle_timeout),
            stopping,
            Arc::clone(&tasks),
            tls,
        ));
        runtime.spawn(async move {
            accept.await;
            drop(accepting);
        });
        // Each open loaded the last tid of its store.
        let ready = {
            let health = Arc::clone(health);
            move || {
                health.feeds(feeds);
                health.opened(found);
                for storage in read.iter().filter_map(Weak::upgrade) {
                    if let Some(reads) = storage.reads() {
                        reads.opens(&storage);
                    }
                }
            }
        };
        if gate.opened.is_some() {
            runtime.spawn(gate.run(async move { ready() }));
        } else {
            ready();
        }
        Ok(Self {
            stop,
            storages,
            mcp,
            scrubber,
            tasks,
            socket_file: ports.socket_file,
            timeout: options.shutdown_timeout,
        })
    }

    /// Tell everything to stop, as `end` does, and the followers of the
    /// vectors too.
    pub(super) fn signal(&self) {
        self.end();
        // The follower of the vectors ends its step, and a call of its
        // provider ends at its next check.
        self.storages.signal_followers();
    }

    /// Tell what runs for the clients to stop. The accept loop drops the
    /// listener, and each connection reads no more calls. The sessions run
    /// the calls that wait, then end. Each connection drops the bytes that
    /// arrive until it closes.
    fn end(&self) {
        self.stop.send_replace(true);
        // The MCP sessions end, and an MCP call that did not start fails.
        if let Some(http) = &self.mcp {
            http.stop();
        }
        // A pack, or a close of the windows in the sweep, ends after its
        // step: the wake ends its pause.
        self.storages.wake_packs();
        // A walk of the scrub ends after its current chunk.
        if let Some(scrubber) = &self.scrubber {
            scrubber.signal();
        }
    }

    /// Wait at most `time` for the connections. Return false when some
    /// remain.
    pub(super) fn wait(&self, time: Duration) -> bool {
        let ended = self.tasks.wait(time) == 0;
        if !ended {
            tracing::warn!("the shutdown timeout ends: closing the connections that remain");
        }
        ended
    }

    /// Wait until `deadline` for what runs beside the connections, after
    /// their end. Return the storages.
    pub(super) fn finish(mut self, deadline: Instant) -> Arc<Storages> {
        // The listener is gone. The drop removes the socket file.
        drop(self.socket_file.take());
        // An MCP call holds the store that it reads while it runs, and does
        // not stop.
        if let Some(http) = self.mcp.take()
            && !http.wait(deadline)
        {
            tracing::warn!(
                "an MCP call still runs at the end of the shutdown timeout: \
                 the store that it reads does not close cleanly"
            );
        }
        // A walk of the scrub holds its store. The stop signal ends the walk
        // after its current chunk. Wait for the thread until the deadline.
        if let Some(scrubber) = self.scrubber.take()
            && !scrubber.wait(deadline)
        {
            tracing::warn!(
                "a walk of the scrub still runs at the end of the shutdown timeout: \
                 its store does not close cleanly"
            );
        }
        self.storages
    }

    /// Wait for the end of the connections, after a signal, and end what
    /// remains at the shutdown timeout.
    fn ends(self) {
        let timeout = self.timeout.min(super::LONGEST_SHUTDOWN_TIMEOUT);
        let deadline = Instant::now() + timeout;
        if !self.wait(timeout - FORCED_CLOSE.min(timeout / 2)) {
            // The sessions end after their current call.
            self.tasks.drop_all();
            self.tasks
                .wait(deadline.saturating_duration_since(Instant::now()));
        }
        self.finish(deadline);
    }
}

impl Serving for Clients {
    fn stop(self: Box<Self>) {
        self.signal();
        self.ends();
    }

    fn close(self: Box<Self>) {
        // A follower of the vectors that stopped does not start again.
        self.end();
        self.ends();
    }
}

/// The gate of the ports of a server for its clients. It opens when the
/// standby of a leader is in sync, or the leader acknowledges alone. A
/// server without a peer has it open.
#[derive(Clone)]
struct Gate {
    opened: Option<watch::Receiver<bool>>,
    stopping: Stopping,
}

impl Gate {
    /// Run `work` once the gate is open. A stop before that drops it.
    async fn run(mut self, work: impl Future<Output = ()> + Send) {
        if let Some(mut opened) = self.opened {
            tokio::select! {
                biased;
                () = self.stopping.wait() => return,
                opened = opened.wait_for(|opened| *opened) => if opened.is_err() {
                    return;
                },
            }
        }
        work.await;
    }
}
