//! A running server, read through `zoe-client` over the ZEO protocol.
//!
//! [`Server::connect`] opens one connection with the settings of
//! `<zoeclient>`: the address, the storage and the TLS files. The
//! connection registers read-write first. A server that refuses it with
//! `ReadOnlyError`, as for a read-only client certificate or a read-only
//! store, gets a second register, read-only, and [`Server::read_only`]
//! then tells it. With [`Settings::read_only`], the connection registers
//! read-only at once.
//!
//! [`Connection`] is the connection alone, for a caller that declares its
//! own extensions, such as the content tools of `zoe mcp`.
//!
//! The client runs on a tokio runtime of its own, with two threads. Each
//! read is a task of that runtime, and the caller waits for its result on
//! a channel. So the calls are synchronous, as the reads of a folder are,
//! and a caller in any thread can make them, a thread of another runtime
//! too.
//!
//! The source reads, and writes only through the write path of
//! [`Editor`](crate::Editor) in expert mode: one transaction for each
//! commit. A read-only connection cannot switch expert mode on, so it
//! sends no `tpc_begin`. Neither can a connection to a classic ZEO
//! server: [`Server::is_zoe`] tells it. A lost connection fails each later
//! call with `Disconnected`. A new `Server::connect` opens a new
//! connection.
//!
//! With the admin address of the server ([`Server::with_admin`]), the dry
//! run of an edit or of a plan and the preview of an undo also read the
//! lock table of the admin port, once, and name each transaction that
//! holds a lock that the commit waits for.

use std::collections::BTreeSet;
use std::future::Future;
use std::net::ToSocketAddrs;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::runtime::Runtime;
use zoe_client::{Address, Client, Endpoint, Error as ClientError, Options, Tls, TlsOptions};
use zoe_core::{CurrentRecord, Flavour, Oid, RecordInfo, Tid, ZoeError};
use zoe_wire::class::{MULTIPLE_UNDO_ERRORS, POS_KEY_ERROR, VALUE_ERROR};
use zoe_wire::extension::{KV, SEQUENCES};
use zoe_wire::{p64, u64_of};

use crate::admin::{Admin, DRY_RUN_WAIT, Lock};
use crate::model::{Revision, note};
use crate::reindex::{REINDEX_MARKER, REINDEX_NAMESPACE, ReindexQueue};
use crate::report::{REQUEST_METHOD, RequestRow, RequestRows, Requests, is_get};
use crate::source::{Commit, Commits, Source, Transactions};
use crate::space::Growth;
use crate::{Error, Result};

/// The label of the connection in the log lines of the server.
const CLIENT_LABEL: &str = "loupe";

/// The threads of the runtime of the client.
const WORKERS: usize = 2;

/// The longest time that a connect waits for the server.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// The class of a blob record, as `ZODB.blob.is_blob_record` reads it.
const BLOB_CLASS: &str = "ZODB.blob.Blob";

/// The settings of a connection to a server, as `<zoeclient>` gives them.
///
/// They hold an address, a name and the paths of files: no key material
/// and no password. In JSON, the keys are camelCase.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Settings {
    /// The address of the server: `HOST:PORT`, or the path of a unix
    /// domain socket. A text with a `/` is a path.
    pub address: String,
    /// The name of the storage, `1` by default.
    pub storage: String,
    /// The TLS of the connection, or `None` for a connection without TLS.
    pub tls: Option<TlsSettings>,
    /// Register read-only at once, for a client that never asks to write,
    /// such as `zoe mcp`. Without it, the connection registers read-write
    /// first. False by default.
    pub read_only: bool,
}

impl Settings {
    /// Return the settings of a connection to `address` without TLS, with
    /// the storage `1`.
    pub fn new(address: impl Into<String>) -> Self {
        Settings {
            address: address.into(),
            ..Settings::default()
        }
    }
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            address: String::new(),
            storage: "1".to_owned(),
            tls: None,
            read_only: false,
        }
    }
}

/// The TLS files and checks of a connection, as the `<ssl>` section of
/// `<zoeclient>` gives them. The files are PEM.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TlsSettings {
    /// The client certificate chain. Without it, the client sends no
    /// certificate.
    pub certificate: Option<PathBuf>,
    /// The private key of the certificate, when the certificate file does
    /// not hold it.
    pub key: Option<PathBuf>,
    /// The CA certificates that the server certificate must chain to: a
    /// file or a directory. Without it, the CA certificates of the system.
    pub authenticate: Option<PathBuf>,
    /// Check that the server certificate is valid for the server name.
    pub check_hostname: bool,
    /// The name of the server, for the check. Without it, the host of the
    /// address.
    pub server_hostname: Option<String>,
}

impl Default for TlsSettings {
    fn default() -> Self {
        TlsSettings {
            certificate: None,
            key: None,
            authenticate: None,
            check_hostname: true,
            server_hostname: None,
        }
    }
}

impl TlsSettings {
    /// Return the options of the TLS of `zoe-client`.
    fn options(&self) -> TlsOptions {
        let options = match &self.certificate {
            Some(certificate) => {
                let options = match &self.authenticate {
                    Some(authenticate) => TlsOptions::new(certificate, authenticate),
                    None => TlsOptions::system(certificate),
                };
                match &self.key {
                    Some(key) => options.key(key),
                    None => options,
                }
            }
            None => TlsOptions::without_certificate(self.authenticate.as_deref()),
        };
        options.check_hostname(self.check_hostname)
    }
}

/// An open connection to a storage of a server, on a tokio runtime of its
/// own. The drop closes the connection.
pub struct Connection {
    client: Arc<Client>,
    /// The runtime of the client. The drop shuts it down without a wait.
    runtime: Option<Runtime>,
}

impl Connection {
    /// Connect to the server of `settings`, and register with its storage
    /// with `options`. The client runs on `workers` threads with the name
    /// `thread`.
    ///
    /// The call fails with `Connect` when the address does not resolve,
    /// when a TLS file does not read, when the server does not answer
    /// within 30 seconds, and when the server refuses the connection, the
    /// handshake or the storage. The message names the file or the reason,
    /// never key material.
    pub fn open(
        settings: &Settings,
        options: Options,
        thread: &str,
        workers: usize,
    ) -> Result<Self> {
        let failed = |message: String| Error::Connect {
            address: settings.address.clone(),
            message,
        };
        let (address, host) = parse_address(&settings.address).map_err(failed)?;
        let mut endpoint = Endpoint::new(address);
        if let Some(tls) = &settings.tls {
            let name = tls.server_hostname.clone().or(host).ok_or_else(|| {
                failed("TLS on a unix domain socket needs the server name".into())
            })?;
            let loaded = Tls::load(&tls.options()).map_err(failed)?;
            endpoint = endpoint
                .tls(loaded, &name)
                .map_err(|error| failed(error.to_string()))?;
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name(thread)
            .enable_all()
            .build()
            .map_err(|error| failed(error.to_string()))?;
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

    /// Return the client of the connection.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Run `call` with the client on the runtime of the connection, and
    /// wait for its result in this thread. Return `None` when the runtime
    /// drops the task.
    pub fn call<T, F>(&self, call: impl FnOnce(Arc<Client>) -> F) -> Option<T>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        run(self.runtime.as_ref()?, call(Arc::clone(&self.client)))
    }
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

/// A connection to a running server. It writes only in expert mode.
pub struct Server {
    connection: Connection,
    /// The address of the settings.
    address: String,
    /// Expert mode. It is off at each connect.
    pub(crate) expert: AtomicBool,
    /// The admin port of the server, for the storage of the connection,
    /// or `None` without the admin address.
    admin: Option<Admin>,
}

impl Server {
    /// Connect to the server of `settings`, and register with its storage:
    /// read-write first, then read-only when the server refuses with
    /// `ReadOnlyError`. With `Settings::read_only`, register read-only.
    ///
    /// The call fails with `Connect` as [`Connection::open`] does.
    pub fn connect(settings: &Settings) -> Result<Self> {
        let options = client_options(settings);
        let connection = Connection::open(settings, options, "loupe-client", WORKERS)?;
        Ok(Server {
            connection,
            address: settings.address.clone(),
            expert: AtomicBool::new(false),
            admin: None,
        })
    }

    /// Return the address of the settings of the connection.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Read the lock table of `admin`, the admin port of the server for
    /// the storage of the connection, in each dry run.
    #[must_use]
    pub fn with_admin(mut self, admin: Admin) -> Self {
        self.admin = Some(admin);
        self
    }

    /// Return the admin port of the server, or `None` without the admin
    /// address.
    pub fn admin(&self) -> Option<&Admin> {
        self.admin.as_ref()
    }

    /// Return the locks that the voted transactions hold on the objects
    /// `oids`, as the admin port lists them: in oid order, then in the
    /// order of the connections. The call reads the lock table once.
    /// Without the admin address, return `None`. A read that fails, or that
    /// waits more than `DRY_RUN_WAIT` for its reply, gives the text of its
    /// error.
    pub(crate) fn locks_on(&self, oids: &[Oid]) -> std::result::Result<Option<Vec<Lock>>, String> {
        let Some(admin) = self.admin.as_ref() else {
            return Ok(None);
        };
        let locks = admin
            .locks_within(DRY_RUN_WAIT)
            .map_err(|error| error.to_string())?;
        let oids: BTreeSet<Oid> = oids.iter().copied().collect();
        Ok(Some(
            locks
                .into_iter()
                .filter(|lock| oids.contains(&lock.oid))
                .collect(),
        ))
    }

    /// Return the reindex queue of `zoe.plone` of the store: `kv_get` of
    /// its marker. A server that did not accept the extension `kv` has no
    /// queue, and gets no call.
    pub(crate) fn reindex_queue(&self) -> Result<Option<ReindexQueue>> {
        if !self
            .connection
            .client
            .extensions()
            .iter()
            .any(|name| name == KV)
        {
            return Ok(None);
        }
        let marker = self
            .call(move |client| async move {
                client
                    .kv_get(Flavour::Durable, REINDEX_NAMESPACE, REINDEX_MARKER)
                    .await
            })
            .map_err(|error| self.failure(error))?;
        Ok(marker.map(|value| ReindexQueue::from_marker(&value)))
    }

    /// Pack the store with the ZEO call `pack` at `time`, in seconds since
    /// the Unix epoch, and wait for the end of the pack.
    pub(crate) fn pack_at(&self, time: f64) -> Result<()> {
        let args = vec![Value::F64(time), Value::Boolean(true)];
        self.call(move |client| async move { client.call("pack", args).await })
            .map(|_| ())
            .map_err(|error| self.failure(error))
    }

    /// Tell if the connection is read-only: [`Settings::read_only`] asked
    /// for it, or the server refused a read-write register, for a read-only
    /// client certificate or a read-only store.
    pub fn read_only(&self) -> bool {
        self.connection.client.read_only()
    }

    /// Tell if the server is `zoe serve`: it accepted the extension that
    /// the connection declares. Loupe only reads a classic ZEO server.
    pub fn is_zoe(&self) -> bool {
        !self.connection.client.extensions().is_empty()
    }

    /// Tell if the connection is open.
    pub fn is_connected(&self) -> bool {
        self.connection.client.is_connected()
    }

    /// Close the connection. Each read that waits, and each later read,
    /// fails with `Disconnected`.
    pub fn disconnect(&self) {
        self.connection.client.disconnect();
    }

    /// Return a future that ends when the connection closes: the server
    /// went away, or [`Server::disconnect`] closed it. Any runtime can poll
    /// it.
    pub fn closed(&self) -> impl Future<Output = ()> + Send + 'static {
        let client = Arc::clone(&self.connection.client);
        async move { client.closed().await }
    }

    /// Run `call` with the client on the runtime of the connection, and
    /// wait for its result.
    fn call<T, F>(&self, call: impl FnOnce(Arc<Client>) -> F) -> std::result::Result<T, ClientError>
    where
        T: Send + 'static,
        F: Future<Output = std::result::Result<T, ClientError>> + Send + 'static,
    {
        self.connection
            .call(call)
            .unwrap_or(Err(ClientError::Disconnected))
    }

    /// Return the error of Loupe for the error `error` of the client.
    fn failure(&self, error: ClientError) -> Error {
        match error {
            ClientError::Disconnected | ClientError::Io(_) => Error::Disconnected {
                address: self.address.clone(),
            },
            other => Error::Server {
                address: self.address.clone(),
                message: other.to_string(),
            },
        }
    }

    /// Run the commit `call` with the client, and return its tid. The call
    /// gives `Err` with the error of Loupe when it aborted the transaction
    /// itself, as for a vote that merged a record. A conflict of the vote
    /// is `Conflict`. A `MultipleUndoErrors` of the server is `Undo`.
    pub(crate) fn commit_with<F>(&self, call: impl FnOnce(Arc<Client>) -> F) -> Result<Tid>
    where
        F: Future<Output = std::result::Result<Result<Tid>, ClientError>> + Send + 'static,
    {
        match self.call(call) {
            Ok(outcome) => outcome,
            Err(
                ClientError::Conflict { oid, serials, .. }
                | ClientError::ReadConflict { oid, serials },
            ) => Err(Error::Conflict { oid, serials }),
            Err(ClientError::Server { class, value, .. }) if class == MULTIPLE_UNDO_ERRORS => {
                Err(undo_errors(&value))
            }
            Err(error) => Err(self.failure(error)),
        }
    }

    /// Return `n` new oids of the server: the call `new_oids`.
    pub(crate) fn allocate_oids(&self, n: usize) -> Result<Vec<Oid>> {
        self.call(move |client| async move { client.new_oids(n).await })
            .map_err(|error| self.failure(error))
    }

    /// Tell if the undo log of the server holds the transaction `tid`. The
    /// log holds the transactions after the last pack, and its entry of
    /// `tid` has the undo id of `tid`. The server reads its log from the
    /// newest transaction back to the entry, so the call costs more for an
    /// older transaction.
    ///
    /// A key `id` of the extension of a transaction replaces the undo id in
    /// its entry. The call does not find such a transaction.
    pub(crate) fn in_undo_log(&self, tid: Tid) -> Result<bool> {
        let specification = Value::Map(vec![(
            Value::from("id"),
            Value::Binary(zoe_core::undo_id(tid)),
        )]);
        let args = vec![Value::from(0), Value::from(1), specification];
        let reply = self.call(move |client| async move {
            match client.call("undoInfo", args).await? {
                Value::Array(entries) => Ok(!entries.is_empty()),
                other => Err(bad("undoInfo", &other)),
            }
        });
        reply.map_err(|error| self.failure(error))
    }

    /// Return the bytes of the blob file that `tid` wrote for `oid`, or
    /// `None` when the server has no such file.
    pub(crate) fn blob(&self, oid: Oid, tid: Tid) -> Result<Option<Vec<u8>>> {
        let bytes = self.call(move |client| async move {
            let mut bytes = Vec::new();
            match client.send_blob(oid, tid, &mut bytes).await {
                Ok(_) => Ok(Some(bytes)),
                Err(ClientError::Server { class, .. }) if class == POS_KEY_ERROR => Ok(None),
                Err(error) => Err(error),
            }
        });
        bytes.map_err(|error| self.failure(error))
    }

    /// Return the error of Loupe for the error `error` of a read of `oid`.
    /// The `POSKeyError` of the server is the store error `NotFound`, as
    /// for a folder.
    fn read_failure(&self, oid: Oid, error: ClientError) -> Error {
        match error {
            ClientError::Server { class, .. } if class == POS_KEY_ERROR => {
                Error::Store(ZoeError::NotFound { oid })
            }
            other => self.failure(other),
        }
    }

    /// Start a transaction iterator on the server, from `start` to `stop`.
    /// `None` leaves that end open. Return the iterator, which gives each
    /// transaction with `next`.
    fn iterator<T>(
        &self,
        start: Option<Tid>,
        stop: Option<Tid>,
        next: fn(&Server, &Value) -> Result<Option<T>>,
    ) -> Result<ServerTransactions<'_, T>> {
        let tid = |tid: Option<Tid>| tid.map_or(Value::Nil, |tid| p64(tid.0));
        let (start, stop) = (tid(start), tid(stop));
        let id = self
            .call(
                move |client| async move { client.call("iterator_start", vec![start, stop]).await },
            )
            .map_err(|error| self.failure(error))?;
        Ok(ServerTransactions {
            server: self,
            id: Some(id),
            next,
        })
    }

    /// Read the next transaction of the iterator `id`, with its user, its
    /// description and its records. Return `None` at the end: the server
    /// then removed the iterator.
    ///
    /// The records come in oid order. A server of ZEO gives them in the
    /// order of its file, so the call sorts them.
    fn next_commit(&self, id: &Value) -> Result<Option<Commit>> {
        let id = id.clone();
        self.call(move |client| async move {
            let method = "iterator_next";
            let next = client.call(method, vec![id.clone()]).await?;
            if next.is_nil() {
                return Ok(None);
            }
            let Some([tid, _status, user, description, ..]) = next.as_array().map(Vec::as_slice)
            else {
                return Err(bad(method, &next));
            };
            let tid = Tid(number(tid, method)?);
            let text = |value: &Value| value.as_slice().map(<[u8]>::to_vec);
            let (Some(user), Some(description)) = (text(user), text(description)) else {
                return Err(bad(method, &next));
            };
            let records = client
                .call("iterator_record_start", vec![id, p64(tid.0)])
                .await?;
            let mut found = Vec::new();
            loop {
                let record = client
                    .call("iterator_record_next", vec![records.clone()])
                    .await?;
                if record.is_nil() {
                    break;
                }
                found.push(record_info(&record)?);
            }
            found.sort_by_key(|record| record.oid);
            Ok(Some(Commit {
                tid,
                user,
                description,
                records: found,
            }))
        })
        .map_err(|error| self.failure(error))
    }

    /// Read the next transaction of the iterator `id` with the method of
    /// its request. Read its records only when the method is a GET or a
    /// HEAD request, in oid order. Return `None` at the end: the server
    /// then removed the iterator.
    ///
    /// The extension is the msgpack map that the server gives, and the
    /// method is the str value of its key `zoe.request_method`. When the
    /// server cannot give the extension, it fails the call with the
    /// `ValueError` of [`unread_extension`], after its iterator moved past
    /// the transaction. The row of that transaction is then unread, and the
    /// walk goes on.
    fn next_request(&self, id: &Value) -> Result<Option<RequestRow>> {
        let id = id.clone();
        self.call(move |client| async move {
            let method = "iterator_next";
            let next = client.call(method, vec![id.clone()]).await;
            if let Err(ClientError::Server { class, value, .. }) = &next
                && class == VALUE_ERROR
                && let Some(tid) = unread_extension(value)
            {
                return Ok(Some(RequestRow {
                    tid,
                    method: None,
                    commit: None,
                    unread: true,
                }));
            }
            let next = next?;
            if next.is_nil() {
                return Ok(None);
            }
            let Some([tid, _status, user, description, extension, ..]) =
                next.as_array().map(Vec::as_slice)
            else {
                return Err(bad(method, &next));
            };
            let tid = Tid(number(tid, method)?);
            let request = request_method(extension);
            if !request.as_deref().is_some_and(is_get) {
                return Ok(Some(RequestRow {
                    tid,
                    method: request,
                    commit: None,
                    unread: false,
                }));
            }
            let text = |value: &Value| value.as_slice().map(<[u8]>::to_vec);
            let (Some(user), Some(description)) = (text(user), text(description)) else {
                return Err(bad(method, &next));
            };
            let records = client
                .call("iterator_record_start", vec![id, p64(tid.0)])
                .await?;
            let mut found = Vec::new();
            loop {
                let record = client
                    .call("iterator_record_next", vec![records.clone()])
                    .await?;
                if record.is_nil() {
                    break;
                }
                found.push(record_info(&record)?);
            }
            found.sort_by_key(|record| record.oid);
            Ok(Some(RequestRow {
                tid,
                method: request,
                commit: Some(Commit {
                    tid,
                    user,
                    description,
                    records: found,
                }),
                unread: false,
            }))
        })
        .map_err(|error| self.failure(error))
    }

    /// Read the next transaction of the iterator `id`, and every record of
    /// it. Return `None` at the end: the server then removed the iterator.
    fn next_transaction(&self, id: &Value) -> Result<Option<Growth>> {
        let id = id.clone();
        self.call(move |client| async move {
            let next = client.call("iterator_next", vec![id.clone()]).await?;
            if next.is_nil() {
                return Ok(None);
            }
            let tid = match next.as_array().and_then(|items| items.first()) {
                Some(tid) => Tid(number(tid, "iterator_next")?),
                None => return Err(bad("iterator_next", &next)),
            };
            let records = client
                .call("iterator_record_start", vec![id, p64(tid.0)])
                .await?;
            let mut bytes = 0;
            loop {
                let record = client
                    .call("iterator_record_next", vec![records.clone()])
                    .await?;
                if record.is_nil() {
                    break;
                }
                // The data of a deletion is nil, and adds 0.
                match record.as_array().and_then(|items| items.get(2)) {
                    Some(Value::Binary(data)) => bytes += data.len() as u64,
                    Some(Value::Nil) => {}
                    _ => return Err(bad("iterator_record_next", &record)),
                }
            }
            Ok(Some(Growth { tid, bytes }))
        })
        .map_err(|error| self.failure(error))
    }
}

impl Source for Server {
    fn last_transaction(&self) -> Result<Tid> {
        self.call(|client| async move {
            let tid = client.call("lastTransaction", Vec::new()).await?;
            Ok(Tid(number(&tid, "lastTransaction")?))
        })
        .map_err(|error| self.failure(error))
    }

    fn load_before(&self, oid: Oid, before: Tid) -> Result<Option<(Vec<u8>, Tid)>> {
        self.call(move |client| async move { client.load_before(oid, before).await })
            .map(|record| record.map(|record| (record.data, record.tid)))
            .map_err(|error| self.read_failure(oid, error))
    }

    fn load_serial(&self, oid: Oid, serial: Tid) -> Result<Vec<u8>> {
        self.call(move |client| async move { client.load_serial(oid, serial).await })
            .map_err(|error| self.read_failure(oid, error))
    }

    fn revisions(&self, oid: Oid, size: usize) -> Result<Vec<Revision>> {
        let entries = self
            .call(move |client| async move { client.history(oid, size).await })
            .map_err(|error| self.read_failure(oid, error))?;
        Ok(entries
            .into_iter()
            .map(|entry| Revision {
                tid: entry.tid,
                user: note(&entry.user_name),
                description: note(&entry.description),
                size: entry.size,
            })
            .collect())
    }

    fn record_iternext(&self, next: Option<Oid>) -> Result<Option<CurrentRecord>> {
        let start = next.map_or(Value::Nil, |oid| p64(oid.0));
        let reply = self.call(move |client| async move {
            match client.call("record_iternext", vec![start]).await {
                Ok(reply) => Ok(Some(reply)),
                // No oid at or after the start has a current record.
                Err(ClientError::Server { class, .. }) if class == VALUE_ERROR => Ok(None),
                Err(error) => Err(error),
            }
        });
        let reply = match reply {
            Ok(Some(reply)) => reply,
            Ok(None) => return Ok(None),
            Err(error) => return Err(self.failure(error)),
        };
        let record = current_record(&reply).map_err(|error| self.failure(error))?;
        Ok(Some(record))
    }

    fn transactions(&self, stop: Tid) -> Result<Transactions<'_>> {
        let walk = self.iterator(None, Some(stop), Server::next_transaction)?;
        Ok(Box::new(walk))
    }

    fn blob_size(&self, oid: Oid, tid: Tid, record: &[u8]) -> Result<Option<u64>> {
        let class = zoe_pickle::decode_class_key(record).ok().flatten();
        if class.as_deref() != Some(BLOB_CLASS) {
            return Ok(None);
        }
        // The server sends the whole file, and the call counts its bytes.
        let size = self.call(move |client| async move {
            match client.send_blob(oid, tid, &mut std::io::sink()).await {
                Ok(size) => Ok(Some(size)),
                // The record has no blob.
                Err(ClientError::Server { class, .. }) if class == POS_KEY_ERROR => Ok(None),
                Err(error) => Err(error),
            }
        });
        size.map_err(|error| self.failure(error))
    }

    fn commits(&self, start: Option<Tid>, stop: Option<Tid>) -> Result<Commits<'_>> {
        let walk = self.iterator(start, stop, Server::next_commit)?;
        Ok(Box::new(walk))
    }
}

impl Requests for Server {
    fn requests(&self, start: Tid, stop: Tid) -> Result<RequestRows<'_>> {
        let walk = self.iterator(Some(start), Some(stop), Server::next_request)?;
        Ok(Box::new(walk))
    }
}

/// Return the method of the request of the extension map `extension`, as
/// `iterator_next` gives it: the value of its key `zoe.request_method` when
/// both are str.
fn request_method(extension: &Value) -> Option<String> {
    extension
        .as_map()?
        .iter()
        .rev()
        .find(|(key, _)| key.as_str() == Some(REQUEST_METHOD))
        .and_then(|(_, value)| value.as_str())
        .map(str::to_owned)
}

/// The start of the text of the `ValueError` of `zoe serve` for an
/// extension that msgpack cannot carry. The tid follows it, in 16 hex
/// digits.
const UNREAD_EXTENSION: &str = "the extension of the transaction ";

/// Return the tid of the `ValueError` args `args` when they are those of
/// an extension that `zoe serve` cannot give, as `iterator_next` fails
/// with them.
fn unread_extension(args: &Value) -> Option<Tid> {
    let text = args.as_array()?.first()?.as_str()?;
    let hex = text.strip_prefix(UNREAD_EXTENSION)?.get(..16)?;
    u64::from_str_radix(hex, 16).ok().map(Tid)
}

/// The transaction iterator of a server. It reads each transaction with
/// its function `next`. The drop of an iterator before its end removes it
/// on the server. A record iterator that an error stops stays open on the
/// server until the connection closes.
struct ServerTransactions<'a, T> {
    server: &'a Server,
    /// The id of the iterator on the server, or `None` after its end.
    id: Option<Value>,
    /// The read of the next transaction of the iterator.
    next: fn(&Server, &Value) -> Result<Option<T>>,
}

impl<T> Iterator for ServerTransactions<'_, T> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Result<T>> {
        let id = self.id.as_ref()?;
        match (self.next)(self.server, id) {
            Ok(Some(growth)) => Some(Ok(growth)),
            Ok(None) => {
                self.id = None;
                None
            }
            Err(error) => {
                self.remove();
                Some(Err(error))
            }
        }
    }
}

impl<T> ServerTransactions<'_, T> {
    /// Remove the iterator on the server, when it is open. A lost
    /// connection removes it too, so a failed call changes nothing.
    fn remove(&mut self) {
        if let Some(id) = self.id.take() {
            let _ = self.server.call(move |client| async move {
                client
                    .notify("iterator_gc", vec![Value::Array(vec![id])])
                    .await
            });
        }
    }
}

impl<T> Drop for ServerTransactions<'_, T> {
    fn drop(&mut self) {
        self.remove();
    }
}

/// Run `future` on `runtime`, and wait for its result in this thread.
/// Return `None` when the runtime drops the task.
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

/// Return the options of the client for `settings`. The client declares
/// the extensions `sequences` and `kv`: `zoe serve` accepts them, and a
/// classic ZEO server refuses the declaration, so the client tells them
/// apart. It calls no method of `sequences`. It calls `kv_get` for the
/// marker of the reindex queue of `zoe.plone`, and `kv_set` for the keys
/// of the queue in a commit of the editor.
fn client_options(settings: &Settings) -> Options {
    Options {
        read_only: settings.read_only,
        read_only_fallback: true,
        extensions: vec![SEQUENCES.to_owned(), KV.to_owned()],
        client_label: Some(CLIENT_LABEL.to_owned()),
    }
}

/// Return the address of `text` and the host in it. A text with a `/` is
/// the path of a unix domain socket, without a host. Another text is
/// `HOST:PORT`, and the host resolves to its first address.
fn parse_address(text: &str) -> std::result::Result<(Address, Option<String>), String> {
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

/// Return the number of the 8 bytes of `value`, the reply of `method`.
fn number(value: &Value, method: &str) -> std::result::Result<u64, ClientError> {
    u64_of(value).ok_or_else(|| bad(method, value))
}

/// Return the error of a reply of `method` that the protocol does not
/// allow.
fn bad(method: &str, reply: &Value) -> ClientError {
    ClientError::Protocol(format!("{method} gave {reply}"))
}

/// Return the error `Undo` for the value of a `MultipleUndoErrors` of the
/// server: the map `{"_errs": [[oid, reason], ...]}`. Its first error
/// gives the oid, or nil, and the reason.
fn undo_errors(value: &Value) -> Error {
    let first = value
        .as_map()
        .and_then(|items| items.iter().find(|(key, _)| key.as_str() == Some("_errs")))
        .and_then(|(_, errors)| errors.as_array())
        .and_then(|errors| errors.first())
        .and_then(Value::as_array);
    match first.map(Vec::as_slice) {
        Some([oid, reason]) => Error::Undo {
            oid: u64_of(oid).map(Oid),
            reason: match reason {
                Value::String(text) => text.as_str().unwrap_or_default().to_owned(),
                Value::Binary(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                other => other.to_string(),
            },
        },
        _ => Error::Undo {
            oid: None,
            reason: format!("{MULTIPLE_UNDO_ERRORS}: {value}"),
        },
    }
}

/// Return the record of a reply of `iterator_record_next`: `[oid, tid,
/// data, data_txn]`. The data of a deletion is nil.
fn record_info(reply: &Value) -> std::result::Result<RecordInfo, ClientError> {
    let method = "iterator_record_next";
    let Some([oid, tid, data, ..]) = reply.as_array().map(Vec::as_slice) else {
        return Err(bad(method, reply));
    };
    let data = match data {
        Value::Binary(data) => Some(data.clone()),
        Value::Nil => None,
        _ => return Err(bad(method, reply)),
    };
    Ok(RecordInfo {
        oid: Oid(number(oid, method)?),
        tid: Tid(number(tid, method)?),
        data,
    })
}

/// Return the current record of a reply of `record_iternext`: `[oid, tid,
/// data, next oid or nil]`.
fn current_record(reply: &Value) -> std::result::Result<CurrentRecord, ClientError> {
    let method = "record_iternext";
    let Some([oid, tid, Value::Binary(data), next]) = reply.as_array().map(Vec::as_slice) else {
        return Err(bad(method, reply));
    };
    let next = match next {
        Value::Nil => None,
        next => Some(Oid(number(next, method)?)),
    };
    Ok(CurrentRecord {
        oid: Oid(number(oid, method)?),
        tid: Tid(number(tid, method)?),
        data: data.clone(),
        next,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_is_a_socket_address_or_the_path_of_a_socket() {
        let (address, host) = parse_address("127.0.0.1:8100").unwrap();
        assert_eq!(address, Address::Tcp("127.0.0.1:8100".parse().unwrap()));
        assert_eq!(host.as_deref(), Some("127.0.0.1"));
        let (address, host) = parse_address("[::1]:8100").unwrap();
        assert_eq!(address, Address::Tcp("[::1]:8100".parse().unwrap()));
        assert_eq!(host.as_deref(), Some("::1"));
        let (address, host) = parse_address("./var/zeo.sock").unwrap();
        assert_eq!(address, Address::Unix(PathBuf::from("./var/zeo.sock")));
        assert_eq!(host, None);
        assert!(parse_address("no port").is_err());
    }

    #[test]
    fn the_settings_read_json_with_defaults() {
        let settings: Settings = serde_json::from_value(serde_json::json!({
            "address": "localhost:8100",
            "tls": {"certificate": "/etc/loupe/reader.pem", "serverHostname": "zeo"},
        }))
        .unwrap();
        assert_eq!(settings.storage, "1");
        let tls = settings.tls.unwrap();
        assert!(tls.check_hostname);
        assert_eq!(tls.key, None);
        assert_eq!(tls.server_hostname.as_deref(), Some("zeo"));
        assert!(!settings.read_only);
        assert_eq!(
            serde_json::to_value(Settings::new("/run/zeo.sock")).unwrap(),
            serde_json::json!({
                "address": "/run/zeo.sock",
                "storage": "1",
                "tls": null,
                "readOnly": false,
            })
        );
    }

    #[test]
    fn a_read_only_settings_registers_read_only_at_once() {
        let options = client_options(&Settings::new("127.0.0.1:8100"));
        assert!(!options.read_only);
        assert!(options.read_only_fallback);
        let settings = Settings {
            read_only: true,
            ..Settings::new("127.0.0.1:8100")
        };
        assert!(client_options(&settings).read_only);
        assert_eq!(options.client_label.as_deref(), Some("loupe"));
        // The declaration tells `zoe serve` from a classic server, and
        // gives the calls of the reindex queue.
        assert_eq!(options.extensions, [SEQUENCES, KV]);
    }

    #[test]
    fn a_reply_of_record_iternext_is_a_current_record() {
        let reply = Value::Array(vec![
            p64(1),
            p64(0x0100),
            Value::Binary(b"x".to_vec()),
            p64(3),
        ]);
        assert_eq!(
            current_record(&reply).unwrap(),
            CurrentRecord {
                oid: Oid(1),
                tid: Tid(0x0100),
                data: b"x".to_vec(),
                next: Some(Oid(3)),
            }
        );
        let last = Value::Array(vec![
            p64(3),
            p64(0x0100),
            Value::Binary(Vec::new()),
            Value::Nil,
        ]);
        assert_eq!(current_record(&last).unwrap().next, None);
        assert!(current_record(&Value::Nil).is_err());
    }

    #[test]
    fn a_reply_of_iterator_record_next_is_a_record() {
        let reply = Value::Array(vec![
            p64(1),
            p64(0x0100),
            Value::Binary(b"x".to_vec()),
            Value::Nil,
        ]);
        assert_eq!(
            record_info(&reply).unwrap(),
            RecordInfo {
                oid: Oid(1),
                tid: Tid(0x0100),
                data: Some(b"x".to_vec()),
            }
        );
        // The data of a deletion is nil.
        let deletion = Value::Array(vec![p64(2), p64(0x0100), Value::Nil, Value::Nil]);
        assert_eq!(record_info(&deletion).unwrap().data, None);
        assert!(record_info(&Value::Nil).is_err());
        let text = Value::Array(vec![p64(2), p64(0x0100), Value::from("x"), Value::Nil]);
        assert!(record_info(&text).is_err());
    }

    #[test]
    fn a_multiple_undo_errors_gives_its_first_oid_and_reason() {
        let errors =
            |error: Value| Value::Map(vec![(Value::from("_errs"), Value::Array(vec![error]))]);
        let value = errors(Value::Array(vec![p64(3), Value::from("changed")]));
        assert!(matches!(
            undo_errors(&value),
            Error::Undo { oid: Some(Oid(3)), reason } if reason == "changed"
        ));
        let value = errors(Value::Array(vec![Value::Nil, Value::from("packed")]));
        assert!(matches!(
            undo_errors(&value),
            Error::Undo { oid: None, reason } if reason == "packed"
        ));
        // Another form keeps the whole value in the reason.
        assert!(matches!(
            undo_errors(&Value::Nil),
            Error::Undo { oid: None, reason } if reason.starts_with(MULTIPLE_UNDO_ERRORS)
        ));
    }

    #[test]
    fn a_connect_without_a_server_fails_with_connect() {
        // A port that no server listens on: the port of a socket that
        // closed.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let address = format!("127.0.0.1:{port}");
        let error = Server::connect(&Settings::new(address.clone())).err();
        assert!(
            matches!(&error, Some(Error::Connect { address: a, .. }) if *a == address),
            "{error:?}"
        );
        let mut settings = Settings::new(address);
        settings.tls = Some(TlsSettings {
            certificate: Some(PathBuf::from("/nonexistent/loupe.pem")),
            ..TlsSettings::default()
        });
        let error = Server::connect(&settings).err().unwrap();
        assert!(
            error.to_string().contains("/nonexistent/loupe.pem"),
            "{error}"
        );
    }
}
