//! A server process of a pair: the role of production on a simulated host.
//!
//! `replication::Role` decides if the server waits, follows or leads, and
//! runs each change. The confirmations of the standby, the return of an old
//! leader and the promotion come with it. `Server` is its `Host`: the store
//! on the simulated disk, and the clients on the simulated network. It does
//! the steps of `serve::pair` and of `serve::clients`.
//!
//! The replication port is open from the start of the process on. The ZEO
//! port is open while the server leads, from the moment at which its
//! standby is in sync or it acknowledges alone.
//!
//! With an election, the server gets its way to the Lease (`lease`). A leader
//! that closes its clients can then open the ZEO port again.
//!
//! The role owns the store, so nothing here keeps it: `World` has a weak
//! reference. No stop signal comes to a process: the driver kills it.

use std::io;
use std::path::Path;
use std::sync::Arc;

use tokio::sync::watch;
use zoe_client::runtime::Stream;
use zoe_core::testing::with_identity;
use zoe_core::{Clock, Identity, Standby, Standing, Store, Term, Tid, ZoeError};

use super::super::disk::{NodeClock, SimClock, SimVfs};
use super::super::net;
use super::super::server::{Closer, Closing, SimRuntime};
use super::super::world::{Owner, Shared, killed};
use super::super::{SIM_POOL, STORE_PATH};
use super::plan::Settings;
use super::{Lead, NODES, Ports, lease, name, opens};
use crate::protocol::{NamedStorage, Pool, Queues, STORAGE_NAME, Stopping, Storages, sweep};
use crate::replication::{Host, Opened, Opens, Port, Role, RoleSettings, Serving, Shown, Stores};
use crate::serve::{DEFAULT_REPLICATION_TIMEOUT, DEFAULT_SHUTDOWN_TIMEOUT};

/// A server process.
pub(super) struct Server {
    pub(super) shared: Arc<Shared>,
    pub(super) node: usize,
    pub(super) generation: u32,
    /// The disk of the server, with the caches that the driver reads at a
    /// stop.
    pub(super) vfs: SimVfs,
    pub(super) settings: Arc<Settings>,
}

impl Server {
    /// Start the process: its replication port and the task of its role.
    pub(super) fn start(self) {
        let (node, generation) = (self.node, self.generation);
        let peer = (node + 1) % NODES;
        let shared = Arc::clone(&self.shared);
        let network = Arc::clone(&self.shared);
        let settings = RoleSettings {
            names: vec![STORAGE_NAME.to_owned()],
            peer: name(peer),
            timeout: DEFAULT_REPLICATION_TIMEOUT,
            drain: DEFAULT_SHUTDOWN_TIMEOUT,
        };
        let dial = Arc::new(move || {
            let network = Arc::clone(&network);
            let dialed: crate::runtime::BoxFuture<Result<Box<dyn Stream>, String>> =
                Box::pin(async move {
                    let link = net::connect_link(&network, (node, generation), peer).await;
                    let link = link.map_err(|error| error.to_string())?;
                    Ok(Box::new(link) as Box<dyn Stream>)
                });
            dialed
        });
        let port = Port::new([STORAGE_NAME.to_owned()]);
        let (held, write) = self.settings.catch_up;
        let runtime = Arc::new(self.runtime().catch_up(held, write));
        let (_, never) = Stopping::new();
        let host = Arc::new(self);
        let (mut role, promotions) =
            Role::new(settings, dial, host, Arc::clone(&port), runtime, never);
        if shared.lock().pair.lease.is_some() {
            role.elects(lease::elects(&shared, node, generation));
        }
        let decided = role.decided();
        let ended = Arc::clone(&shared);
        let task = async move {
            role.run().await;
            let first = decided.borrow().clone();
            let mut state = ended.lock();
            let fault = format!("the role of {} ended, after {first:?}", name(node));
            state.pair.nodes[node].halted = Some(fault);
        };
        let mut state = shared.lock();
        let server = &mut state.pair.nodes[node];
        server.port = Some(port);
        server.promotions = Some(promotions);
        state.spawn(&shared.ready, Owner::Server(generation), Box::pin(task));
    }

    fn clock(&self) -> NodeClock {
        NodeClock {
            clock: SimClock(Arc::clone(&self.shared)),
            node: self.node,
            generation: self.generation,
        }
    }

    fn runtime(&self) -> SimRuntime {
        SimRuntime::server(&self.shared, self.generation, None, None)
    }

    /// Return the text of an error of the store. The run fails with it: no
    /// step of a run damages a store.
    fn failed(&self, what: &str, error: &ZoeError) -> String {
        let text = format!("the store of {} does not {what}: {error}", name(self.node));
        if !killed() {
            self.shared.lock().pair.nodes[self.node].halted = Some(text.clone());
        }
        text
    }

    /// Open the store, as `serve::pair` does.
    fn open_store(&self, how: Opens) -> Result<Store, ZoeError> {
        let options = self.settings.served();
        if how == Opens::Copies {
            let store = Store::open_full(self.vfs.clone(), self.clock(), options.clone())?;
            if store.standby().is_none() {
                store.set_standby(Standby::Copying, store.identity(), &store.terms())?;
            }
        }
        let (vfs, clock) = (self.vfs.clone(), self.clock());
        let store = match how {
            Opens::Copies => Store::renew_standby_in(vfs, clock, options)?,
            Opens::Kept | Opens::Leads { .. } => Store::open_full(vfs, clock, options)?,
        };
        if let Opens::Leads { term } = how
            && store.terms().last().is_none_or(|last| last.term < term)
        {
            store.promote(term)?;
        }
        Ok(store)
    }
}

impl Stores for Server {
    fn standing(&self, _: usize) -> Result<Option<Standing>, String> {
        match Store::standing_in(self.vfs.clone(), &self.settings.served()) {
            Ok(standing) => Ok(Some(standing)),
            Err(ZoeError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(self.failed("read", &error)),
        }
    }

    fn cut(&self, _: usize, after: Tid, terms: &[Term]) -> Result<(), String> {
        {
            let mut state = self.shared.lock();
            state.trace(format!(
                "{} cuts its store after {after:?}",
                name(self.node)
            ));
            state.pair.count("a cut of a store");
        }
        Store::cut_in(self.vfs.clone(), &self.settings.served(), after, terms)
            .map_err(|error| self.failed("take the cut", &error))
    }

    fn open(&self, _: usize, how: Opens) -> Result<Opened, String> {
        // A new store has a random identity. The one of a run comes from the
        // process, so that a seed gives the same bytes.
        let identity = Identity::from_bytes([self.generation as u8; 16]);
        let store = with_identity(identity, || self.open_store(how));
        let store = Arc::new(store.map_err(|error| self.failed("open", &error))?);
        let weak = Arc::downgrade(&store);
        let storage =
            NamedStorage::new(STORAGE_NAME, Path::new(STORE_PATH), store, Queues::DEFAULT)
                .started_at(self.clock().now())
                .in_memory();
        if !matches!(how, Opens::Leads { .. }) {
            // The metrics give the role.
            storage.lag();
        }
        if !killed() {
            let mut state = self.shared.lock();
            let server = &mut state.pair.nodes[self.node];
            server.store = weak;
            if how == Opens::Copies {
                server.renewed = true;
                state.trace(format!("{} starts a new copy", name(self.node)));
                state.pair.count("a new copy");
            }
        }
        Ok(Opened::new(storage, None))
    }

    fn shows(&self, _: usize, shown: Shown) {
        let mut state = self.shared.lock();
        let now = state.now;
        let server = &mut state.pair.nodes[self.node];
        if server.generation != Some(self.generation)
            || server
                .shown
                .as_ref()
                .is_some_and(|(last, _)| *last == shown)
        {
            return;
        }
        let text = format!("{} shows {shown:?}", name(self.node));
        let stops = matches!(shown, Shown::Stopped(_));
        if !matches!(shown, Shown::Closed(_)) {
            server.closed = None;
        }
        // The text of a stop can change while the server stays stopped.
        let since = match &server.shown {
            Some((Shown::Stopped(_), since)) if stops => *since,
            _ => now,
        };
        server.shown = Some((shown, since));
        state.trace(text);
        if stops && since == now {
            state.pair.count("a server stops with a word");
        }
    }
}

impl Host for Server {
    fn serve(
        &self,
        storages: &[Arc<NamedStorage>],
        opened: watch::Receiver<bool>,
    ) -> Result<Box<dyn Serving>, String> {
        let storage = &storages[0];
        let term = storage.store().terms().last().map_or(0, |last| last.term);
        let alone = storage.store().solo().is_some();
        let exported = storage.exported();
        let served = Storages::new(storages.to_vec(), Queues::DEFAULT.client);
        let served = Arc::new(served.with_pool(Pool::new(SIM_POOL)));
        let (closer, closing) = Closing::new();
        let runtime = Arc::new(self.runtime());
        let swept = sweep::run(sweep::stores(&served), closing.stopping.clone(), runtime);
        let ports = Ports {
            storages: Arc::clone(&served),
            closing,
        };
        let gate = gate(Arc::clone(&self.shared), self.node, ports, opened);
        let mut state = self.shared.lock();
        state.trace(format!("{} leads in the term {term}", name(self.node)));
        let now = state.now;
        state.pair.seen.led.entry(term).or_insert(now);
        let owner = Owner::Server(self.generation);
        state.spawn(&self.shared.ready, owner, Box::pin(swept));
        state.spawn(&self.shared.ready, owner, Box::pin(gate));
        // A question of this server gets no answer while its direction of
        // the link is cut. The peer still says hello.
        let cut = |node| state.partitioned(net::link(node)).is_some();
        let heard = cut(self.node) && !cut((self.node + 1) % NODES) && !alone;
        let server = &mut state.pair.nodes[self.node];
        server.shown = None;
        // A leader that closed its clients goes on in its term.
        let closed = server.closed.take().filter(|(of, _)| *of == term);
        let again = closed.is_some();
        server.lead = Some(Lead {
            term,
            ports: None,
            exported,
            acked: closed.map_or(0, |(_, acked)| acked),
        });
        if heard && server.words == 0 {
            state.pair.count("a lead by a hello of the peer");
        }
        if again {
            state.pair.count("a leader takes clients again");
        }
        Ok(Box::new(Clients {
            shared: Arc::clone(&self.shared),
            node: self.node,
            storages: served,
            closer,
            runtime: self.runtime(),
        }))
    }
}

/// Open the ZEO port `ports` of the server `node` once `opened` gives true,
/// unless the port closes first.
async fn gate(shared: Arc<Shared>, node: usize, ports: Ports, mut opened: watch::Receiver<bool>) {
    let mut stopping = ports.closing.stopping.clone();
    tokio::select! {
        biased;
        () = stopping.wait() => return,
        opened = opened.wait_for(|opened| *opened) => if opened.is_err() {
            return;
        },
    }
    opens(&mut shared.lock(), node, ports);
}

/// The clients of a server that leads.
struct Clients {
    shared: Arc<Shared>,
    node: usize,
    storages: Arc<Storages>,
    closer: Closer,
    runtime: SimRuntime,
}

impl Serving for Clients {
    fn stop(self: Box<Self>) {
        let lead = self.shared.lock().pair.nodes[self.node].lead.take();
        // The drop of the port can take the state.
        drop(lead);
        self.end();
    }

    fn close(self: Box<Self>) {
        let lead = {
            let mut state = self.shared.lock();
            let server = &mut state.pair.nodes[self.node];
            let lead = server.lead.take();
            // The process can be dead.
            if let Some(Lead { term, acked, .. }) = &lead {
                server.closed = Some((*term, *acked));
                let name = name(self.node);
                state.trace(format!("{name} closes its clients in the term {term}"));
                state.pair.count("a leader closes its clients");
            }
            lead
        };
        drop(lead);
        self.end();
    }
}

impl Clients {
    /// End the connections of the clients.
    fn end(self) {
        let Self {
            storages,
            closer,
            runtime,
            ..
        } = self;
        closer.close(&storages, &runtime, DEFAULT_SHUTDOWN_TIMEOUT);
    }
}
