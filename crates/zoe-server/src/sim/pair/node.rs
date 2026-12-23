//! A server process of a pair: it opens its store, takes its role and runs
//! the code of `zoe serve` for that role.
//!
//! The start of the process is a thread of the simulation, because the open
//! of a store syncs and starts the threads of the store. The role is the one
//! that `zoe serve` takes: a store with the row `standby` and an empty store
//! follow the peer, and another store leads.
//!
//! - A leader serves its ZEO port and its replication port, and sweeps its
//!   store.
//! - A standby runs `replication::Standby`, with a `Dial` on the simulated
//!   network and an `Open` on the simulated disk. The task owns the store,
//!   so nothing here keeps it: `World` has a weak reference.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use zoe_client::runtime::Stream;
use zoe_core::testing::with_identity;
use zoe_core::{Clock, Identity, SWEEP_INTERVAL, Store, Tid};

use super::super::disk::{NodeClock, SimClock, SimVfs};
use super::super::net;
use super::super::server::SimRuntime;
use super::super::world::{Owner, Shared, killed};
use super::super::{SIM_POOL, STORE_PATH};
use super::plan::Settings;
use super::{NODES, Ports, Role, name};
use crate::protocol::{NamedStorage, Pool, Queues, STORAGE_NAME, Stopping, Storages};
use crate::replication::{Leader, Opened, Standby};
use crate::runtime::Runtime;

/// The threads of the pool of a standby.
const THREADS: std::num::NonZeroUsize = std::num::NonZeroUsize::new(Standby::THREADS).unwrap();

/// A server process that starts.
pub(super) struct Process {
    pub(super) shared: Arc<Shared>,
    pub(super) node: usize,
    pub(super) generation: u32,
    /// The disk of the server, with the caches that the driver reads at a
    /// stop.
    pub(super) vfs: SimVfs,
    pub(super) settings: Arc<Settings>,
}

impl Process {
    /// Start the server, on a thread of the process.
    pub(super) fn run(self) {
        let opened = self.open(false);
        if killed() {
            return;
        }
        match opened {
            Ok(store) if store.standby().is_some() || store.last_transaction() == Tid::ZERO => {
                self.follow(store);
            }
            Ok(store) => self.lead(store),
            Err(error) => {
                let mut state = self.shared.lock();
                let fault = format!("the store of {} does not open: {error}", name(self.node));
                state.trace(&fault);
                state.pair.nodes[self.node].halted = Some(fault);
            }
        }
    }

    fn clock(&self) -> NodeClock {
        NodeClock {
            clock: SimClock(Arc::clone(&self.shared)),
            node: self.node,
        }
    }

    /// Open the store. With `renews`, put an empty standby in its place
    /// first.
    fn open(&self, renews: bool) -> Result<Arc<Store>, String> {
        let (vfs, options) = (self.vfs.clone(), self.settings.options());
        // A new store has a random identity. The one of a run comes from the
        // server, so that a seed gives the same bytes.
        let identity = Identity::from_bytes([self.node as u8 + 1; 16]);
        let opened = with_identity(identity, || {
            if renews {
                Store::renew_standby_in(vfs, self.clock(), options)
            } else {
                Store::open_full(vfs, self.clock(), options)
            }
        });
        let store = Arc::new(opened.map_err(|error| error.to_string())?);
        if killed() {
            return Ok(store);
        }
        let mut state = self.shared.lock();
        let node = &mut state.pair.nodes[self.node];
        node.store = Arc::downgrade(&store);
        node.renewed |= renews;
        if renews {
            state.trace(format!("{} starts a new copy", name(self.node)));
            state.pair.count("a new copy");
        }
        Ok(store)
    }

    fn storage(&self, store: Arc<Store>) -> NamedStorage {
        NamedStorage::new(STORAGE_NAME, Path::new(STORE_PATH), store, Queues::DEFAULT)
            .started_at(self.clock().now())
            .in_memory()
    }

    fn opened(&self, store: Arc<Store>) -> Opened {
        let storage = self.storage(store);
        // As `Builder::standby` does: the metrics give the role.
        storage.lag();
        Opened::new(storage, None)
    }

    fn runtime(&self) -> SimRuntime {
        SimRuntime::server(&self.shared, self.generation, None, None)
    }

    /// Serve the clients and the standby with `store`.
    fn lead(self, store: Arc<Store>) {
        let storage = Arc::new(self.storage(store));
        let pool = Pool::new(SIM_POOL);
        let leader = Leader::new(std::slice::from_ref(&storage));
        let storages = Storages::new(vec![Arc::clone(&storage)], Queues::DEFAULT.client);
        let ports = Ports {
            storages: Arc::new(storages.with_pool(pool.clone())),
            leader: Arc::new(leader),
        };
        let task = sweep(self.runtime(), pool, storage);
        let mut state = self.shared.lock();
        state.trace(format!("{} leads", name(self.node)));
        let node = &mut state.pair.nodes[self.node];
        node.role = Role::Leads;
        node.ports = Some(ports);
        let owner = Owner::Server(self.generation);
        state.spawn(&self.shared.ready, owner, Box::pin(task));
    }

    /// Follow the peer with `store`.
    fn follow(self, store: Arc<Store>) {
        let opened = self.opened(store);
        let (node, generation) = (self.node, self.generation);
        let peer = (node + 1) % NODES;
        let shared = Arc::clone(&self.shared);
        let network = Arc::clone(&self.shared);
        let (held, write) = self.settings.catch_up;
        let runtime = Arc::new(self.runtime().catch_up(held, write));
        // No stop of the server comes: the simulator kills a process.
        let (_, stopping) = Stopping::new();
        let standby = Standby {
            name: STORAGE_NAME.to_owned(),
            peer: name(peer),
            dial: Arc::new(move || {
                let network = Arc::clone(&network);
                Box::pin(async move {
                    let link = net::connect_link(&network, (node, generation), peer).await;
                    let link = link.map_err(|error| error.to_string())?;
                    Ok(Box::new(link) as Box<dyn Stream>)
                })
            }),
            open: Arc::new(move |renews| Ok(self.opened(self.open(renews)?))),
            runtime,
            pool: Pool::new(THREADS),
            stopping,
        };
        let mut state = shared.lock();
        state.trace(format!("{} follows {}", name(node), name(peer)));
        state.pair.nodes[node].role = Role::Follows;
        let task = Box::pin(standby.run(opened));
        state.spawn(&shared.ready, Owner::Server(generation), task);
    }
}

/// Sweep the store of `storage`, a leader, as the task of `zoe serve` does.
/// That task has the timer of tokio, so the simulator cannot run it.
async fn sweep(runtime: SimRuntime, pool: Pool, storage: Arc<NamedStorage>) {
    let walked = Arc::new(AtomicU64::new(0));
    let (_, never) = Stopping::new();
    loop {
        Runtime::sleep(&runtime, SWEEP_INTERVAL).await;
        let (storage, walked) = (Arc::clone(&storage), Arc::clone(&walked));
        let never = never.clone();
        let round = move || storage.sweep(&walked, &never);
        pool.run(&runtime, round).await;
    }
}
