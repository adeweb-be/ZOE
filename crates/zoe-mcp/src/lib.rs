//! The MCP server for ops agents. Specification: "AI-native: MCP server
//! and retrieval".
//!
//! [`serve_stdio`] opens a store folder for reads only, with the blob
//! directory of the store, and speaks MCP on stdin and stdout, with the
//! `rmcp` SDK. [`serve_server_stdio`] does the same on a storage of a
//! running server, through a read-only connection. They offer the
//! read-only ops tools `object_get`, `history`, `diff`, `references`,
//! `space`, `verify` and `explain_conflict`, and the prompts
//! `explain_transaction`, `why_conflict` and `summarise_changes`. The
//! tools are the functions of Loupe with an agent face: most call
//! `zoe-loupe` and give its JSON. `verify` calls `zoe_convert::verify` on
//! a folder, and is a tool error on a server. `explain_conflict` reads the
//! transactions with `Source::commits` of Loupe. Each prompt carries the
//! data that its tools give.
//!
//! [`serve_server_stdio_with_tail`] adds the resource `zoe://tail/NAME`:
//! the newest lines of the feed of the storage, from a [`Tail`] that
//! follows the admin port of the server. [`Http`] serves the same tools,
//! prompts and resources over streamable HTTP, for the listener of
//! `zoe serve`, on the stores that the server holds open.
//!
//! The content tools `search`, `get_document`, `list_children` and
//! `similar` read the catalog of a store as a [`Principal`] (ADR 0074).
//! Inside `zoe serve` they read it through [`Catalogs`], which the server
//! implements on its mirrors. Over `--server` they read it through a
//! second connection to the server. A session with a principal gets only
//! the content tools. A session without one is the ops role: it gets the
//! ops tools, the prompts and the tail, and the content tools as
//! Anonymous when a storage has a registered catalog. `--path` gives no
//! content tool.
//!
//! Inside `zoe serve`, a listener with a principal also gets the answer
//! cache of each storage, in memory, with the tools `answer_lookup` and
//! `answer_store` ([`HttpSettings::answers_memory`]). A lookup gives an
//! answer only while each cited row, object and passage still holds at the
//! last published tid.
//!
//! The server runs as the user who starts the process. No tool writes the
//! store, and it does not offer `pack` or `backup`. `answer_store` writes
//! the memory of the process only.
//!
//! An error of a tool is a tool result with `isError`. The session goes
//! on.

mod answers;
mod content;
mod gate;
mod http;
mod ops;
mod principal;
mod prompts;
mod service;
mod target;
#[cfg(test)]
mod testing;
mod txn;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use rmcp::model::JsonRpcMessage;
use rmcp::service::{RxJsonRpcMessage, ServerInitializeError, TxJsonRpcMessage};
use rmcp::transport::{IntoTransport, Transport};
use rmcp::{RoleServer, ServiceExt};
use tokio::sync::watch;
use zoe_core::{Options, Store, Tid};
use zoe_loupe::Folder;

use crate::gate::Gate;
use crate::ops::Ops;
use crate::service::{Content, Service, Shared};
use crate::target::{Link, Remote, Target};

/// The lowest cosine of two questions for a hit of the answer cache.
pub use crate::answers::THRESHOLD as ANSWER_THRESHOLD;
pub use crate::content::{Catalogs, Pairs};
pub use crate::gate::CALLS;
pub use crate::http::{Http, HttpSettings, PATH};
pub use crate::principal::{Principal, TOKEN_BYTES};
/// The settings of a connection to a server, for [`serve_server_stdio`].
pub use zoe_loupe::{Settings, TlsSettings};

/// The most lines that the resource `zoe://tail/NAME` gives.
pub const TAIL_LINES: usize = 100;

/// The feed of the storages of a target, for the resource
/// `zoe://tail/NAME`.
pub trait Tail: Send + Sync + 'static {
    /// Return the newest lines of the feed of the storage `storage`, at
    /// most [`TAIL_LINES`], oldest first, each with its line feed, or the
    /// message of an error. The call can block: the session runs it on the
    /// blocking pool.
    fn read(&self, storage: &str) -> Result<String, String>;

    /// Return a watch of the last tid of the feed of `storage`, or `None`
    /// when the feed does not run. It changes after each commit that the
    /// feed gives.
    fn watch(&self, storage: &str) -> Option<watch::Receiver<Tid>>;
}

/// The observer of the sessions and of the calls of the tools, for the
/// metrics of a server. Each call must be short and must not block.
pub trait Observer: Send + Sync + 'static {
    /// A session started: its `initialize` passed.
    fn session_opened(&self) {}

    /// A session ended.
    fn session_closed(&self) {}

    /// A session called the tool `tool` on the storage `storage`.
    fn tool_called(&self, storage: &str, tool: &str) {
        let _ = (storage, tool);
    }

    /// A session got a refusal of the reason `reason` on the storage
    /// `storage`: `ops_tool`, `filter`, `not_visible` or `citation`.
    fn denied(&self, storage: &str, reason: &str) {
        let _ = (storage, reason);
    }

    /// A tool of the answer cache of the storage `storage` gave the outcome
    /// `outcome`: `hit`, `miss`, `stale`, `unavailable`, `stored`, `kept`
    /// or `refused`.
    fn answered(&self, storage: &str, outcome: &str) {
        let _ = (storage, outcome);
    }

    /// The follower or the bound dropped `entries` entries of the answer
    /// cache of the storage `storage`.
    fn answers_dropped(&self, storage: &str, entries: u64) {
        let _ = (storage, entries);
    }

    /// The answer cache of the storage `storage` now holds `entries`
    /// entries of `bytes` bytes in all.
    fn answers_held(&self, storage: &str, entries: u64, bytes: u64) {
        let _ = (storage, entries, bytes);
    }
}

/// A store that the process holds open, under its storage name.
pub struct OpenStorage {
    /// The storage name.
    pub name: String,
    /// The store. The tools hold it only while they read.
    pub store: Weak<Store>,
    /// The catalog of the store for the content tools, or `None`. `zoe
    /// serve` gives it for each storage, also for one without a registered
    /// catalog.
    pub catalogs: Option<Arc<dyn Catalogs>>,
}

/// An error of the server.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The store does not open. For example, the folder holds no store, or
    /// another process holds the lock of the store.
    #[error("{}", open_failure(.path, .source))]
    Open {
        /// The folder of the store.
        path: PathBuf,
        /// The error of Loupe.
        source: zoe_loupe::Error,
    },

    /// The first connection to the server fails. For example, no server
    /// listens on the address, the TLS handshake fails, or the server has
    /// no storage of the name.
    #[error("{0}")]
    Connect(zoe_loupe::Error),

    /// The MCP session fails. For example, the first message of the client
    /// is a notification.
    #[error("the MCP session failed: {0}")]
    Session(String),
}

/// Return the message of a store that does not open.
fn open_failure(path: &Path, error: &zoe_loupe::Error) -> String {
    match error {
        // This message already names the folder.
        zoe_loupe::Error::NoStore { .. } => error.to_string(),
        _ => format!("{}: {error}", path.display()),
    }
}

/// Open the store in the folder `path` for reads only, and serve the
/// read-only ops tools over MCP on stdin and stdout. Return when the
/// client closes stdin, also before the `initialize` request.
///
/// `options` give the blob directory of the store and the wrapping key of
/// an encrypted store. The store does not record its blob directory. With
/// `Options::blob_dir` `None`, it is `blobs` in the folder. On a store that
/// was closed cleanly, the open creates nothing and changes no byte. It
/// repairs a store that a writer left open (ADR 0032): then it writes only
/// the database file, and the call writes one line to stderr that holds
/// `repaired the store`. A repair that fails is an `Open` error.
///
/// The server holds the lock of the store while it runs. So a running
/// instance and the server never share a store. The server writes only
/// MCP messages to stdout.
pub fn serve_stdio(path: &Path, options: Options) -> Result<(), Error> {
    let folder = Folder::open_with(path, options).map_err(|source| Error::Open {
        path: path.to_owned(),
        source,
    })?;
    if folder.store().repaired() {
        // stdout carries only MCP messages, so the line goes to stderr. A
        // failed write of the line does not stop the session.
        let _ = writeln!(
            std::io::stderr(),
            "zoe mcp: {}",
            Store::repair_message(path)
        );
    }
    serve_target_stdio(
        Target::Folder(Box::new(folder)),
        "1".to_owned(),
        Content::default(),
        None,
    )
}

/// Connect to the server of `settings`, and serve the read-only tools of
/// its storage over MCP on stdin and stdout. Return when the client closes
/// stdin, also before the `initialize` request.
///
/// With `principal`, the session gets only the content tools, as that
/// principal. Without it, the session is the ops role. The content tools
/// read the catalog through a second connection that declares the
/// extensions `catalog_query`, `text` and `kv`. A server that does not
/// accept them gets no content tool.
///
/// The connections register read-only, whatever `Settings::read_only`
/// says. The first connects happen before the session: when one fails, the
/// call returns `Connect` and writes nothing to stdout. When a connection
/// closes later, the read that finds it closed is a tool error, and the
/// next read connects again with the same settings.
pub fn serve_server_stdio(settings: Settings, principal: Option<Principal>) -> Result<(), Error> {
    serve_server(settings, None, principal)
}

/// Serve as [`serve_server_stdio`] does, with the resource
/// `zoe://tail/NAME` of the storage of `settings` from `tail`, and its
/// notifications. A session with a principal does not give the tail.
pub fn serve_server_stdio_with_tail(
    settings: Settings,
    tail: Arc<dyn Tail>,
    principal: Option<Principal>,
) -> Result<(), Error> {
    serve_server(settings, Some(tail), principal)
}

/// Connect to the server of `settings`, and serve its storage.
fn serve_server(
    settings: Settings,
    tail: Option<Arc<dyn Tail>>,
    principal: Option<Principal>,
) -> Result<(), Error> {
    let name = settings.storage.clone();
    let link = Link::connect(&settings).map_err(Error::Connect)?;
    let remote = Remote::connect(settings).map_err(Error::Connect)?;
    let content = Content {
        catalogs: vec![link.map(|link| Arc::new(link) as Arc<dyn Catalogs>)],
        principal,
        // `zoe mcp --server` has no answer cache.
        answers: Vec::new(),
    };
    serve_target_stdio(Target::Server(remote), name, content, tail)
}

/// Serve the read-only tools of `target`, the storage `name`, over MCP on
/// stdin and stdout, with the content side `content` and the tail of
/// `tail`.
fn serve_target_stdio(
    target: Target,
    name: String,
    content: Content,
    tail: Option<Arc<dyn Tail>>,
) -> Result<(), Error> {
    // One thread runs the session. The tools run on the blocking pool,
    // through a gate of `CALLS` places.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| Error::Session(e.to_string()))?;
    let ops = Ops::new(target, Gate::new(CALLS));
    let shared = Shared::new(vec![(name, ops)], content, tail, None, None);
    let result = runtime.block_on(serve(shared, rmcp::transport::stdio()));
    // The read of stdin cannot stop. Do not wait for it.
    runtime.shutdown_background();
    result
}

/// Serve a session of `shared` on `transport`. Return when the client
/// closes the transport, also before the `initialize` request. Fail when
/// the first message of the client is a notification.
async fn serve<T, E, A>(shared: Arc<Shared>, transport: T) -> Result<(), Error>
where
    T: IntoTransport<RoleServer, E, A>,
    E: std::error::Error + Send + Sync + 'static,
{
    let session = |error: &dyn std::fmt::Display| Error::Session(error.to_string());
    // rmcp drops a notification that comes before the first request, and
    // the session waits. So read the first message here.
    let mut transport = transport.into_transport();
    let first = match transport.receive().await {
        // The client closed the transport before `initialize`. Nothing
        // failed.
        None => return Ok(()),
        Some(JsonRpcMessage::Notification(_)) => {
            return Err(Error::Session(
                "the first message is a notification, not a request".to_owned(),
            ));
        }
        Some(message) => message,
    };
    let transport = Replay {
        first: Some(first),
        transport,
    };
    let service = match Service::new(shared).serve(transport).await {
        Ok(service) => service,
        // The client closed the transport before `initialize`. Nothing
        // failed.
        Err(ServerInitializeError::ConnectionClosed(_)) => return Ok(()),
        Err(e) => return Err(session(&e)),
    };
    service.waiting().await.map_err(|e| session(&e))?;
    Ok(())
}

/// A transport that gives a message that `serve` already read, and then
/// the messages of `transport`.
struct Replay<T> {
    /// The message that `serve` read, until rmcp receives it.
    first: Option<RxJsonRpcMessage<RoleServer>>,
    /// The transport of the client.
    transport: T,
}

impl<T: Transport<RoleServer>> Transport<RoleServer> for Replay<T> {
    type Error = T::Error;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleServer>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        self.transport.send(item)
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleServer>> {
        match self.first.take() {
            Some(message) => Some(message),
            None => self.transport.receive().await,
        }
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.transport.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_folder_without_a_store_does_not_open() {
        let missing = std::env::temp_dir().join(format!("zoe-mcp-none-{}", std::process::id()));
        let error = serve_stdio(&missing, Options::default()).err();
        assert!(
            matches!(
                error,
                Some(Error::Open {
                    source: zoe_loupe::Error::NoStore { .. },
                    ..
                })
            ),
            "{error:?}"
        );
        // The message names the folder once.
        let message = error.unwrap().to_string();
        let folder = missing.display().to_string();
        assert_eq!(message.matches(&folder).count(), 1, "{message}");
    }

    #[test]
    fn a_server_that_does_not_answer_fails_before_the_session() {
        // The port of a socket that closed: no server listens on it.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let address = format!("127.0.0.1:{port}");
        let error = serve_server_stdio(Settings::new(address.clone()), None).err();
        assert!(
            matches!(
                &error,
                Some(Error::Connect(zoe_loupe::Error::Connect { .. }))
            ),
            "{error:?}"
        );
        // The message names the address.
        let message = error.unwrap().to_string();
        assert!(message.starts_with(&address), "{message}");
    }

    /// A store with an empty root, in a new folder.
    fn folder(name: &str) -> Folder {
        let dir = std::env::temp_dir().join(format!("zoe-mcp-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = zoe_core::Store::open(&dir).unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        let root = b"\x80\x03cm\nC\n.\x80\x03}.";
        txn.store(zoe_core::Oid(0), zoe_core::Tid(0), root).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        drop(store);
        Folder::open(&dir).unwrap()
    }

    /// Serve `folder` to a client that writes `input` and then closes its
    /// end. Return the result of the session and what the server wrote.
    fn session(folder: Folder, input: &'static [u8]) -> (Result<(), Error>, String) {
        let folder = Target::Folder(Box::new(folder));
        let ops = Ops::new(folder, Gate::new(CALLS));
        let shared = Shared::new(
            vec![("1".to_owned(), ops)],
            Content::default(),
            None,
            None,
            None,
        );
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let (client, server) = tokio::io::duplex(1 << 16);
                let session = tokio::spawn(serve(shared, server));
                let (mut read, mut write) = tokio::io::split(client);
                write.write_all(input).await.unwrap();
                write.shutdown().await.unwrap();
                let mut output = String::new();
                read.read_to_string(&mut output).await.unwrap();
                (session.await.unwrap(), output)
            })
    }

    #[test]
    fn a_client_that_leaves_before_initialize_ends_the_session_cleanly() {
        let (result, output) = session(folder("eof"), b"");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(output, "");
        // rmcp skips a line that is not JSON.
        let (result, output) = session(folder("not-json"), b"not json\n");
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(output, "");
    }

    #[test]
    fn a_request_before_initialize_gets_a_reply_and_the_session_waits() {
        let line = b"{\"jsonrpc\": \"2.0\", \"id\": 1, \"method\": \"tools/list\"}\n";
        let (result, output) = session(folder("request-first"), line);
        assert!(result.is_ok(), "{result:?}");
        let reply: serde_json::Value = serde_json::from_str(output.trim()).unwrap();
        assert_eq!(reply["id"], 1, "{output}");
    }

    #[test]
    fn a_notification_before_initialize_fails_the_session() {
        let line = b"{\"jsonrpc\": \"2.0\", \"method\": \"notifications/initialized\"}\n";
        let (result, _) = session(folder("no-initialize"), line);
        assert!(matches!(result, Err(Error::Session(_))), "{result:?}");
    }

    #[test]
    fn a_notification_after_a_first_request_does_not_fail_the_session() {
        let lines = b"{\"jsonrpc\": \"2.0\", \"id\": 1, \"method\": \"ping\"}\n\
            {\"jsonrpc\": \"2.0\", \"method\": \"notifications/initialized\"}\n";
        let (result, output) = session(folder("request-then-notification"), lines);
        assert!(result.is_ok(), "{result:?}");
        let reply: serde_json::Value = serde_json::from_str(output.trim()).unwrap();
        assert_eq!(reply["id"], 1, "{output}");
    }
}
