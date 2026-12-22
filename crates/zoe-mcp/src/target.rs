//! Where the tools read: a store folder, a running server, or a store that
//! the process holds open.
//!
//! A folder opens once, at the start, and stays open. A server connects
//! once at the start too, read-only. When its connection closes, the read
//! that finds it closed fails, and the next read connects again with the
//! same settings. So a stop of the server fails the reads until it runs
//! again, and the session goes on.
//!
//! The content tools of `zoe mcp --server` read the catalog through a
//! second connection, [`Link`]: it registers read-only and declares the
//! extensions `catalog_query`, `text` and `kv`. A server that does not
//! accept them gets no content tool. The link connects again as the
//! connection of Loupe does.
//!
//! An open store is a store of `zoe serve`, for its MCP listener. The
//! target holds only a weak reference to it, and each read holds the store
//! only while it runs. So a session keeps no store open between its calls,
//! and a read after the close fails with `Closed`. A read that runs at the
//! stop of the server holds its store until it ends: the stop waits for it
//! until its deadline (`Http::wait`).

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use rmpv::Value as Mp;
use zoe_client::{Client, Options};
use zoe_core::{Flavour, Oid, Store, Tid, ZoeError};
use zoe_loupe::{Connection, Folder, Server, Settings, Source};
use zoe_wire::extension::{CATALOG_QUERY, KV, TEXT};

use crate::content::{Catalogs, Pairs};

/// Where the tools read.
pub(crate) enum Target {
    /// A store folder, open for reads only.
    Folder(Box<Folder>),
    /// A running server, with a read-only connection.
    Server(Remote),
    /// A store that the process holds open.
    Open(Weak<Store>),
}

impl Target {
    /// Run `read` on the source. On a server, connect again first when the
    /// connection is closed. A connect that fails is the error of `read`.
    /// On an open store, a store that closed is the error `Closed`.
    pub(crate) fn read<T, E>(&self, read: impl FnOnce(&dyn Source) -> Result<T, E>) -> Result<T, E>
    where
        E: From<zoe_loupe::Error>,
    {
        match self {
            Target::Folder(folder) => read(&**folder),
            Target::Server(remote) => remote.read(read),
            Target::Open(store) => read(&*upgrade(store)?),
        }
    }

    /// Run `check` on the store of a folder or on an open store. Return
    /// `None` for a server, which gives no files.
    pub(crate) fn with_store<T, E>(
        &self,
        check: impl FnOnce(&Store) -> Result<T, E>,
    ) -> Option<Result<T, E>>
    where
        E: From<zoe_loupe::Error>,
    {
        match self {
            Target::Folder(folder) => Some(check(folder.store())),
            Target::Server(_) => None,
            Target::Open(store) => Some(
                upgrade(store)
                    .map_err(E::from)
                    .and_then(|store| check(&store)),
            ),
        }
    }
}

/// Return the store of `store`, or `Closed` when it closed.
fn upgrade(store: &Weak<Store>) -> zoe_loupe::Result<Arc<Store>> {
    store
        .upgrade()
        .ok_or(zoe_loupe::Error::Store(ZoeError::Closed))
}

/// A running server and the settings of its connection. The connection
/// declares the extensions `sequences` and `kv`, as Loupe does, and no tool
/// calls one of their methods.
pub(crate) struct Remote {
    /// The settings of each connect. They register read-only.
    settings: Settings,
    /// The open connection, or `None` after a connect that failed.
    server: Mutex<Option<Arc<Server>>>,
}

impl Remote {
    /// Connect to the server of `settings`, and register read-only.
    pub(crate) fn connect(settings: Settings) -> zoe_loupe::Result<Self> {
        let settings = Settings {
            read_only: true,
            ..settings
        };
        let server = Server::connect(&settings)?;
        Ok(Remote {
            settings,
            server: Mutex::new(Some(Arc::new(server))),
        })
    }

    /// Run `read` on the open connection. Connect again first when it is
    /// closed.
    fn read<T, E>(&self, read: impl FnOnce(&dyn Source) -> Result<T, E>) -> Result<T, E>
    where
        E: From<zoe_loupe::Error>,
    {
        let server = self.server()?;
        read(&*server)
    }

    /// Return the open connection. When it is closed, connect again with
    /// the same settings.
    fn server(&self) -> zoe_loupe::Result<Arc<Server>> {
        // The lock holds during a connect, so the reads of other tools
        // wait for it, and the session opens one connection at a time.
        let mut open = self.server.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(server) = open.as_ref().filter(|server| server.is_connected()) {
            return Ok(Arc::clone(server));
        }
        // Drop the closed connection before the connect.
        *open = None;
        let server = Arc::new(Server::connect(&self.settings)?);
        *open = Some(Arc::clone(&server));
        Ok(server)
    }
}

/// The label of the connection of the content tools in the log lines of
/// the server.
const CLIENT_LABEL: &str = "zoe-mcp";

/// The extensions that the link declares, and that the server must accept.
const EXTENSIONS: [&str; 3] = [CATALOG_QUERY, TEXT, KV];

/// The connection of the content tools to a running server.
pub(crate) struct Link {
    /// The settings of each connect. They register read-only.
    settings: Settings,
    /// The open connection, or `None` after a connect that failed.
    open: Mutex<Option<Arc<Connection>>>,
}

impl Link {
    /// Connect to the server of `settings`, read-only. Return `None` when
    /// the server does not accept the extensions of the content tools.
    pub(crate) fn connect(settings: &Settings) -> zoe_loupe::Result<Option<Self>> {
        let settings = Settings {
            read_only: true,
            ..settings.clone()
        };
        let connection = connection(&settings)?;
        let accepted = connection.client().extensions();
        if !EXTENSIONS.iter().all(|e| accepted.iter().any(|a| a == e)) {
            return Ok(None);
        }
        Ok(Some(Link {
            settings,
            open: Mutex::new(Some(Arc::new(connection))),
        }))
    }

    /// Return the open connection. When it is closed, connect again with
    /// the same settings.
    fn connection(&self) -> Result<Arc<Connection>, String> {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = open.as_ref().filter(|c| c.client().is_connected()) {
            return Ok(Arc::clone(found));
        }
        *open = None;
        let found = Arc::new(connection(&self.settings).map_err(|e| e.to_string())?);
        *open = Some(Arc::clone(&found));
        Ok(found)
    }

    /// Run `call` with the client of the open connection, and wait for its
    /// result.
    fn call<T, F>(&self, call: impl FnOnce(Arc<Client>) -> F) -> Result<T, String>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, zoe_client::Error>> + Send + 'static,
    {
        self.connection()?
            .call(call)
            .ok_or_else(|| "the runtime of the connection stopped".to_owned())?
            .map_err(|e| e.to_string())
    }
}

impl Catalogs for Link {
    fn published(&self) -> Result<Tid, String> {
        let reply =
            self.call(|client| async move { client.call("lastTransaction", Vec::new()).await })?;
        zoe_wire::u64_of(&reply)
            .map(Tid)
            .ok_or_else(|| format!("lastTransaction gave {reply}"))
    }

    fn query(&self, catalog: Oid, before: Tid, plan: Mp) -> Result<Mp, String> {
        self.call(move |client| async move {
            client.catalog_query(catalog, before, plan, Mp::Nil).await
        })
    }

    fn text(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        before: Tid,
    ) -> Result<Option<String>, String> {
        let index = index.to_owned();
        let reply = self.call(move |client| async move {
            client.text_info(catalog, &index, before, Some(rid)).await
        })?;
        let field = |key: &str| {
            reply
                .as_map()
                .and_then(|items| items.iter().find(|(k, _)| k.as_str() == Some(key)))
                .map(|(_, v)| v.clone())
        };
        if let Some(error) = field("e") {
            let why = field("why").unwrap_or(Mp::Nil);
            return Err(format!("text_info gave {error}: {why}"));
        }
        Ok(field("text").and_then(|text| text.as_str().map(str::to_owned)))
    }

    fn kv_get(&self, name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let (name, key) = (name.to_owned(), key.to_vec());
        self.call(move |client| async move { client.kv_get(Flavour::Durable, &name, &key).await })
    }

    fn kv_scan(&self, name: &str, start: Option<&[u8]>, limit: u64) -> Result<Pairs, String> {
        let (name, start) = (name.to_owned(), start.map(<[u8]>::to_vec));
        self.call(move |client| async move {
            client
                .kv_scan(Flavour::Durable, &name, start.as_deref(), None, limit)
                .await
        })
    }

    fn kv_generation(&self, name: &str) -> Result<Tid, String> {
        let name = name.to_owned();
        self.call(move |client| async move { client.kv_generation(&name).await })
    }
}

/// Open a connection of the link with `settings`, on a runtime of its own
/// with one thread.
fn connection(settings: &Settings) -> zoe_loupe::Result<Connection> {
    let options = Options {
        read_only: true,
        read_only_fallback: true,
        extensions: EXTENSIONS.iter().map(|e| (*e).to_owned()).collect(),
        client_label: Some(CLIENT_LABEL.to_owned()),
    };
    Connection::open(settings, options, "zoe-mcp-link", 1)
}
