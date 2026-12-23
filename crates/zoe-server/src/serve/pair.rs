//! The stores and the clients of a server with a peer, as its role
//! (`replication::role`) uses them: the directories of the options, and the
//! ports that open when the server leads.
//!
//! The server takes the addresses of its clients at its start and refuses
//! each connection there until it leads. So an address that another process
//! has fails the start, not the promotion.

use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::net::{TcpListener, TcpSocket};
use tokio::runtime::Handle;
use tokio::sync::watch;
use zoe_core::{Standby, Standing, Store, Term, Tid, ZoeError};

use super::clients::{Clients, Ports};
use super::listener::{Listener, listen, reserve};
use super::{Address, Builder, Error, ServeOptions, StorageOptions, open_store, open_writer};
use crate::admin::Health;
use crate::protocol::NamedStorage;
use crate::replication::{Host, Opened, Opens, Serving, Shown, Stores};
use crate::tls::Tls;

#[cfg(test)]
mod tests;

/// A TCP address that the server listens on while it leads.
struct Reserved {
    address: SocketAddr,
    /// The socket that holds the address until the server leads.
    socket: Option<TcpSocket>,
}

impl Reserved {
    fn new(address: SocketAddr) -> io::Result<Self> {
        let socket = reserve(address)?;
        Ok(Self {
            address: socket.local_addr()?,
            socket: Some(socket),
        })
    }

    fn listen(&mut self) -> io::Result<TcpListener> {
        let socket = match self.socket.take() {
            Some(socket) => socket,
            None => reserve(self.address)?,
        };
        listen(socket)
    }
}

/// The ZEO port of a server with a peer.
enum Zeo {
    Tcp(Reserved),
    Unix(PathBuf),
}

/// The addresses of the clients of a server with a peer.
pub(super) struct Addresses {
    zeo: Zeo,
    mcp: Option<Reserved>,
}

impl Addresses {
    /// Take the addresses that `options` give.
    pub(super) fn reserve(options: &ServeOptions) -> Result<Self, Error> {
        let zeo = match &options.listen {
            Address::Tcp(addr) => {
                let failed = |error| Error::Listen(options.listen.clone(), error);
                Zeo::Tcp(Reserved::new(*addr).map_err(failed)?)
            }
            Address::Unix(path) => Zeo::Unix(path.clone()),
        };
        let mcp = options.mcp_listen.map(|addr| {
            let failed = |error| Error::McpListen(addr, error);
            Reserved::new(addr).map_err(failed)
        });
        Ok(Self {
            zeo,
            mcp: mcp.transpose()?,
        })
    }

    /// The address of the ZEO port, with the port that it took.
    pub(super) fn zeo(&self) -> Address {
        match &self.zeo {
            Zeo::Tcp(reserved) => Address::Tcp(reserved.address),
            Zeo::Unix(path) => Address::Unix(path.clone()),
        }
    }

    /// The address of the MCP listener, with the port that it took.
    pub(super) fn mcp(&self) -> Option<SocketAddr> {
        self.mcp.as_ref().map(|reserved| reserved.address)
    }

    /// Listen on each address. The call runs in the context of a runtime.
    fn listen(&mut self) -> Result<Ports, Error> {
        let address = self.zeo();
        let failed = |error| Error::Listen(address.clone(), error);
        let (zeo, socket_file) = match &mut self.zeo {
            Zeo::Tcp(reserved) => (Listener::Tcp(reserved.listen().map_err(failed)?), None),
            Zeo::Unix(_) => Listener::bind(&address).map_err(failed)?,
        };
        let mcp = self.mcp.as_mut().map(|reserved| {
            let addr = reserved.address;
            let failed = |error| Error::McpListen(addr, error);
            Ok((reserved.listen().map_err(failed)?, addr))
        });
        Ok(Ports {
            zeo,
            socket_file,
            mcp: mcp.transpose()?,
        })
    }
}

/// The stores and the clients of a server with a peer.
pub(super) struct Pair {
    pub(super) builder: Builder,
    pub(super) runtime: Handle,
    pub(super) tls: Option<Arc<Tls>>,
    pub(super) health: Arc<Health>,
    pub(super) addresses: Mutex<Addresses>,
}

impl Pair {
    fn storage(&self, n: usize) -> (&StorageOptions, zoe_core::Options) {
        let options = &*self.builder.options;
        let storage = &options.storages[n];
        (storage, options.store_options(storage))
    }

    /// Return the text of an error of the store of `storage`.
    fn failed(storage: &StorageOptions, error: ZoeError) -> String {
        Error::Store(storage.path.clone(), error).to_string()
    }
}

impl Stores for Pair {
    fn standing(&self, n: usize) -> Result<Option<Standing>, String> {
        let (storage, options) = self.storage(n);
        match Store::standing(&storage.path, &options) {
            Ok(standing) => Ok(Some(standing)),
            Err(ZoeError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Self::failed(storage, error)),
        }
    }

    fn cut(&self, n: usize, after: Tid, terms: &[Term]) -> Result<(), String> {
        let (storage, options) = self.storage(n);
        Store::cut(&storage.path, &options, after, terms)
            .map_err(|error| Self::failed(storage, error))
    }

    fn open(&self, n: usize, how: Opens) -> Result<Opened, String> {
        let (storage, options) = self.storage(n);
        let failed = |error| Self::failed(storage, error);
        if how == Opens::Copies {
            // Only a standby gives its place to an empty store, so that a
            // crash leaves one of the two.
            let store = Store::open_with(&storage.path, options).map_err(failed)?;
            if store.standby().is_none() {
                let (identity, terms) = (store.identity(), store.terms());
                let copies = store.set_standby(Standby::Copying, identity, &terms);
                copies.map_err(failed)?;
            }
        }
        let logs_conflicts = self.builder.conflict_log.is_some();
        let store = open_store(
            &self.builder.options,
            storage,
            logs_conflicts,
            &mut |_, path, options| match how {
                Opens::Copies => Store::renew_standby(path, options)
                    .map(Arc::new)
                    .map_err(|error| Error::Store(path.to_path_buf(), error)),
                Opens::Kept | Opens::Leads { .. } => open_writer(path, options),
            },
        );
        let store = store.map_err(|error| error.to_string())?;
        let opened = match how {
            Opens::Leads { term } => {
                if store.terms().last().is_none_or(|last| last.term < term) {
                    store.promote(term).map_err(failed)?;
                }
                Opened::new(self.builder.storage(n, store), None)
            }
            Opens::Kept | Opens::Copies => {
                let opened = self.builder.standby(n, store);
                opened.map_err(|error| Error::Runtime(error).to_string())?
            }
        };
        self.health.measured_one(n, opened.storage().exported());
        Ok(opened)
    }

    fn shows(&self, n: usize, shown: Shown) {
        let name = &self.builder.options.storages[n].name;
        self.health.shows(n, name, shown);
    }
}

impl Host for Pair {
    fn serve(
        &self,
        storages: &[Arc<NamedStorage>],
        opened: watch::Receiver<bool>,
    ) -> Result<Box<dyn Serving>, String> {
        let _enter = self.runtime.enter();
        let ports = {
            let addresses = self.addresses.lock();
            let mut addresses = addresses.unwrap_or_else(PoisonError::into_inner);
            addresses.listen().map_err(|error| error.to_string())?
        };
        for storage in storages {
            // The catalog mirrors of a registered catalog build in the
            // background, so the call does not wait for them. Those of a
            // standby run already.
            storage.start_catalog();
            storage.start_follower();
        }
        self.health.leads();
        let clients = Clients::start(
            &self.runtime,
            &self.builder.options,
            self.tls.clone(),
            &self.health,
            ports,
            storages,
            Some(opened),
        );
        Ok(Box::new(clients.map_err(|error| error.to_string())?))
    }
}
