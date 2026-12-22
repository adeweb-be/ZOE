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
use std::net::ToSocketAddrs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, Weak, mpsc};
use std::time::Duration;

use rmpv::Value as Mp;
use tokio::runtime::Runtime;
use zoe_client::{Address, Client, Endpoint, Options, Tls, TlsOptions};
use zoe_core::{CurrentRecord, Flavour, Oid, Store, Tid, ZoeError};
use zoe_loupe::{
    Commit, Commits, Folder, Growth, Revision, Server, Settings, Source, Transactions, note,
};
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
            Target::Open(store) => read(&Live(upgrade(store)?)),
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

/// A running server and the settings of its connection.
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

/// The longest time that a connect of the link waits for the server.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// The extensions that the link declares, and that the server must accept.
const EXTENSIONS: [&str; 3] = [CATALOG_QUERY, TEXT, KV];

/// The connection of the content tools to a running server.
pub(crate) struct Link {
    /// The settings of each connect. They register read-only.
    settings: Settings,
    /// The open connection, or `None` after a connect that failed.
    open: Mutex<Option<Arc<Connection>>>,
}

/// An open connection of the link, on a runtime of its own.
struct Connection {
    client: Arc<Client>,
    runtime: Option<Runtime>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.client.disconnect();
        // A shutdown without a wait never blocks, so a drop in a task of
        // another runtime is safe.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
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
        let accepted = connection.client.extensions();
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
        if let Some(found) = open.as_ref().filter(|c| c.client.is_connected()) {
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
        let connection = self.connection()?;
        let Some(runtime) = &connection.runtime else {
            return Err("the connection closed".to_owned());
        };
        run(runtime, call(Arc::clone(&connection.client)))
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
    let failed = |message: String| zoe_loupe::Error::Connect {
        address: settings.address.clone(),
        message,
    };
    let (address, host) = parse_address(&settings.address).map_err(failed)?;
    let mut endpoint = Endpoint::new(address);
    if let Some(tls) = &settings.tls {
        let name =
            tls.server_hostname.clone().or(host).ok_or_else(|| {
                failed("TLS on a unix domain socket needs the server name".into())
            })?;
        let loaded = Tls::load(&tls_options(tls)).map_err(failed)?;
        endpoint = endpoint
            .tls(loaded, &name)
            .map_err(|error| failed(error.to_string()))?;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("zoe-mcp-link")
        .enable_all()
        .build()
        .map_err(|error| failed(error.to_string()))?;
    let options = Options {
        read_only: true,
        read_only_fallback: true,
        extensions: EXTENSIONS.iter().map(|e| (*e).to_owned()).collect(),
        client_label: Some(CLIENT_LABEL.to_owned()),
    };
    let storage = settings.storage.clone();
    let opened = run(&runtime, async move {
        let runtime = Arc::new(zoe_client::Tokio);
        let open = Client::open_endpoint(runtime, &endpoint, &storage, &options);
        match tokio::time::timeout(CONNECT_TIMEOUT, open).await {
            Ok(opened) => opened.map_err(|error| error.to_string()),
            Err(_) => Err(format!(
                "the server gave no answer within {} seconds",
                CONNECT_TIMEOUT.as_secs()
            )),
        }
    })
    .unwrap_or_else(|| Err("the runtime of the client stopped".to_owned()));
    match opened {
        Ok(client) => Ok(Connection {
            client: Arc::new(client),
            runtime: Some(runtime),
        }),
        Err(message) => {
            runtime.shutdown_background();
            Err(failed(message))
        }
    }
}

/// Run `future` on `runtime`, and wait for its result. Return `None` when
/// the runtime stopped.
fn run<T: Send + 'static>(
    runtime: &Runtime,
    future: impl Future<Output = T> + Send + 'static,
) -> Option<T> {
    let (send, receive) = mpsc::sync_channel(1);
    runtime.spawn(async move {
        let _ = send.send(future.await);
    });
    receive.recv().ok()
}

/// Return the TLS options of `zoe-client` for `tls`, as Loupe gives them.
fn tls_options(tls: &zoe_loupe::TlsSettings) -> TlsOptions {
    let options = match &tls.certificate {
        Some(certificate) => {
            let options = match &tls.authenticate {
                Some(authenticate) => TlsOptions::new(certificate, authenticate),
                None => TlsOptions::system(certificate),
            };
            match &tls.key {
                Some(key) => options.key(key),
                None => options,
            }
        }
        None => TlsOptions::without_certificate(tls.authenticate.as_deref()),
    };
    options.check_hostname(tls.check_hostname)
}

/// Return the address of `text` and the host in it, as Loupe reads them.
/// A text with a `/` is the path of a unix domain socket, without a host.
fn parse_address(text: &str) -> Result<(Address, Option<String>), String> {
    if text.contains('/') {
        return Ok((Address::Unix(PathBuf::from(text)), None));
    }
    let addr = text
        .to_socket_addrs()
        .map_err(|error| format!("the address does not resolve: {error}"))?
        .next()
        .ok_or_else(|| "the address does not resolve".to_owned())?;
    let host = text.rsplit_once(':').map(|(host, _)| {
        host.trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned()
    });
    Ok((Address::Tcp(addr), host))
}

/// An open store as a source of Loupe. It reads as the folder source of
/// Loupe reads its store, so a tool gives the same JSON on both.
struct Live(Arc<Store>);

impl Source for Live {
    fn last_transaction(&self) -> zoe_loupe::Result<Tid> {
        Ok(self.0.last_transaction())
    }

    fn load_before(&self, oid: Oid, before: Tid) -> zoe_loupe::Result<Option<(Vec<u8>, Tid)>> {
        Ok(self
            .0
            .load_before(oid, before)?
            .map(|record| (record.data, record.serial)))
    }

    fn load_serial(&self, oid: Oid, serial: Tid) -> zoe_loupe::Result<Vec<u8>> {
        Ok(self.0.load_serial(oid, serial)?)
    }

    fn revisions(&self, oid: Oid, size: usize) -> zoe_loupe::Result<Vec<Revision>> {
        let entries = self.0.history(oid, size)?;
        Ok(entries
            .into_iter()
            .map(|entry| Revision {
                tid: entry.tid,
                user: note(&entry.user),
                description: note(&entry.description),
                size: entry.size,
            })
            .collect())
    }

    fn record_iternext(&self, next: Option<Oid>) -> zoe_loupe::Result<Option<CurrentRecord>> {
        Ok(self.0.record_iternext(next)?)
    }

    fn transactions(&self, stop: Tid) -> zoe_loupe::Result<Transactions<'_>> {
        let transactions = self.0.iterator(None, Some(stop))?;
        Ok(Box::new(transactions.map(|txn| {
            let txn = txn?;
            let bytes = txn
                .records
                .iter()
                .map(|record| record.data.as_ref().map_or(0, |data| data.len() as u64))
                .sum();
            Ok(Growth {
                tid: txn.tid,
                bytes,
            })
        })))
    }

    fn blob_size(&self, oid: Oid, tid: Tid, _record: &[u8]) -> zoe_loupe::Result<Option<u64>> {
        // As the folder source: a blob record without its file is
        // `CorruptBlob`, as for a read of the blob.
        let path = match self.0.blob_path(oid, tid) {
            Ok(path) => path,
            Err(ZoeError::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        match std::fs::metadata(&path) {
            Ok(metadata) => Ok(Some(metadata.len())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(ZoeError::CorruptBlob { oid, tid }.into())
            }
            Err(e) => Err(ZoeError::Io(e).into()),
        }
    }

    fn commits(&self, start: Option<Tid>, stop: Option<Tid>) -> zoe_loupe::Result<Commits<'_>> {
        let transactions = self.0.iterator(start, stop)?;
        Ok(Box::new(transactions.map(|txn| {
            let txn = txn?;
            Ok(Commit {
                tid: txn.tid,
                user: txn.user,
                description: txn.description,
                records: txn.records,
            })
        })))
    }
}
