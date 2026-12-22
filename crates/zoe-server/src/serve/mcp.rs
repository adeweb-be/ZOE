//! The MCP listener of `zoe serve` (`--mcp-listen`): the read-only ops
//! tools, the prompts and the tail of each storage over MCP with
//! streamable HTTP, through `zoe_mcp::Http`.
//!
//! The content tools (ADR 0074) answer their plans on the mirrors of the
//! hub of each storage, as `catalog_query` does, without the wire, within
//! `catalog-wait`. They read the live text of a row with
//! `Store::text_before`, and the keys of a namespace with `Store::kv_get`
//! and `Store::kv_scan`. With `--mcp-principal`, each session runs as that
//! principal and gets only the content tools.
//!
//! The tools read the stores that the server holds open, through weak
//! references, on the blocking pool of the runtime, never in the hub. The
//! tail reads the watch of the hub and the store (`feed::tail`). The ZEO
//! port takes its threads from the same pool: the thread of each
//! transaction, the calls of its own lane and the read pool. So the
//! tools, the prompts and the reads of the tail of all the sessions hold
//! at most `zoe_mcp::CALLS` threads of the pool at once, and a call past
//! them waits without a thread. A session takes no mutex of the hub and
//! no lock of the store, and holds a thread of the pool only while a call
//! runs. Its reads can still slow the commits a little, as any read of
//! the disk does.
//!
//! With the TLS files of the server, the listener speaks TLS with the same
//! acceptor as the ZEO port. An address that is not loopback needs TLS with
//! a client CA, because the tools give decoded object state: a client
//! without a certificate that the CA verifies fails its handshake. A
//! certificate of the read-only client CA gets the same tools as one of
//! the client CA: no tool writes the store.
//!
//! At most `SESSIONS` sessions run at once, and at most `CONNECTIONS`
//! connections are open: the accept loop waits for a free place before it
//! accepts, and the clients past them wait in the queue of the socket. A
//! request of a client without a session (MCP 2026-07-28 and later) takes
//! no session, but takes a connection. A session ends after `KEEP_ALIVE`
//! without a message. The stop signal ends the sessions and the accept
//! loop. The connections are not tasks of the stop: the stop of the
//! runtime drops those that remain. `Server::shutdown` then waits for the
//! calls that run (`Http::wait`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rmpv::Value;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use zoe_catalog::{Wire, encode_reply, split_text, split_vector};
use zoe_core::{Flavour, Oid, Store, Tid};
use zoe_mcp::{Catalogs, Http, HttpSettings, Observer, OpenStorage, Pairs, Principal};
use zoe_vectors::Provider;

use super::Error;
use super::failures::AcceptFailures;
use crate::feed::tail::Tails;
use crate::protocol::Stopping;
use crate::protocol::metrics::{Exported, Metrics};
use crate::tls::{Tls, TlsOptions};

/// The most sessions of the listener that run at once.
const SESSIONS: usize = 64;

/// The most connections of the listener that are open at once.
const CONNECTIONS: usize = 256;

/// The time without a message after which a session ends.
const KEEP_ALIVE: Duration = Duration::from_secs(300);

/// The longest time of a TLS handshake.
const HANDSHAKE: Duration = Duration::from_secs(10);

/// Fail when `addr` is not a loopback address and `tls` has no client CA.
pub(super) fn check(addr: SocketAddr, tls: Option<&TlsOptions>) -> Result<(), Error> {
    if addr.ip().is_loopback() || tls.is_some_and(TlsOptions::has_client_ca) {
        return Ok(());
    }
    Err(Error::McpNeedsClientCa(addr))
}

/// The metrics of the listener: the sessions in the metrics of the first
/// storage, and the calls of each storage in its own.
struct Counts {
    storages: Vec<(String, Arc<Metrics>)>,
}

impl Observer for Counts {
    fn session_opened(&self) {
        if let Some((_, metrics)) = self.storages.first() {
            metrics.mcp_sessions.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn session_closed(&self) {
        if let Some((_, metrics)) = self.storages.first() {
            metrics.mcp_sessions.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn tool_called(&self, storage: &str, tool: &str) {
        if let Some((_, metrics)) = self.storages.iter().find(|(name, _)| name == storage) {
            metrics.add_mcp_call(tool);
        }
    }

    fn denied(&self, storage: &str, reason: &str) {
        if let Some(metrics) = self.metrics(storage) {
            metrics.add_mcp_denied(reason);
        }
    }

    fn answered(&self, storage: &str, outcome: &str) {
        if let Some(metrics) = self.metrics(storage) {
            metrics.add_mcp_answer(outcome);
        }
    }

    fn answers_dropped(&self, storage: &str, entries: u64) {
        if let Some(metrics) = self.metrics(storage) {
            metrics
                .mcp_answers_dropped
                .fetch_add(entries, Ordering::Relaxed);
        }
    }

    fn answers_held(&self, storage: &str, entries: u64, bytes: u64) {
        if let Some(metrics) = self.metrics(storage) {
            metrics
                .mcp_answers_entries
                .store(entries, Ordering::Relaxed);
            metrics.mcp_answers_bytes.store(bytes, Ordering::Relaxed);
        }
    }
}

impl Counts {
    /// Return the metrics of the storage `storage`.
    fn metrics(&self, storage: &str) -> Option<&Metrics> {
        self.storages
            .iter()
            .find(|(name, _)| name == storage)
            .map(|(_, metrics)| &**metrics)
    }
}

/// The catalog of a storage of the server, for the content tools: the
/// mirrors of its hub and its store. It holds the store only while a call
/// runs.
struct Hosted(Exported);

impl Hosted {
    /// Return the store, or the text of an error when it closed.
    fn store(&self) -> Result<Arc<Store>, String> {
        self.0
            .store
            .upgrade()
            .ok_or_else(|| "the store closed".to_owned())
    }
}

impl Catalogs for Hosted {
    fn published(&self) -> Result<Tid, String> {
        Ok(self.0.hub.published())
    }

    fn query(&self, catalog: Oid, before: Tid, plan: Value) -> Result<Value, String> {
        let plan = Wire::from_value(&plan)?;
        if self.store()?.is_encrypted() {
            // An encrypted store has no text index and no vector index.
            let (rest, text) = split_text(&plan).map_err(|e| format!("{e:?}"))?;
            let (_, vector) = split_vector(&rest, text.is_some());
            if text.is_some() || vector.is_some() {
                return Err("an encrypted store has no text index and no vector index".to_owned());
            }
        }
        let Some(mirrors) = self.0.hub.follower() else {
            return Err("the store has no registration key".to_owned());
        };
        let answer = mirrors.query_wire(catalog.0, before.0, &plan)?;
        crate::protocol::catalog::log(mirrors);
        Ok(encode_reply(before.0, &answer).into_value())
    }

    fn text(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        before: Tid,
    ) -> Result<Option<String>, String> {
        let text = self
            .store()?
            .text_before(catalog, index, rid, before)
            .map_err(|e| e.to_string())?;
        Ok(text.map(|live| live.text))
    }

    fn kv_get(&self, name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        self.store()?
            .kv_get(Flavour::Durable, name, key)
            .map_err(|e| e.to_string())
    }

    fn kv_scan(&self, name: &str, start: Option<&[u8]>, limit: u64) -> Result<Pairs, String> {
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        self.store()?
            .kv_scan(Flavour::Durable, name, start, None, limit)
            .map_err(|e| e.to_string())
    }

    fn kv_generation(&self, name: &str) -> Result<Tid, String> {
        self.store()?.kv_generation(name).map_err(|e| e.to_string())
    }

    fn embed_question(&self, model: &str, text: &str) -> Option<Result<Vec<f32>, String>> {
        let embedder = self.0.embedder.as_deref()?;
        (embedder.model() == model).then(|| zoe_vectors::embed_query(embedder, text))
    }
}

/// Return the MCP server of the storages of `exported`, in their order.
/// Take any `Host` header when `loopback` is false: the client CA then
/// guards the listener. With `principal`, each session runs as it, and
/// each storage with a catalog gets an answer cache of at most
/// `answers_memory` bytes, when it is above 0.
pub(super) fn http(
    exported: Vec<Exported>,
    loopback: bool,
    principal: Option<Principal>,
    answers_memory: usize,
) -> Http {
    let open = exported
        .iter()
        .map(|storage| OpenStorage {
            name: storage.name.clone(),
            store: storage.store.clone(),
            catalogs: Some(Arc::new(Hosted(storage.clone())) as Arc<dyn Catalogs>),
        })
        .collect();
    let counts = Counts {
        storages: exported
            .iter()
            .map(|storage| (storage.name.clone(), Arc::clone(&storage.metrics)))
            .collect(),
    };
    Http::new(
        open,
        Arc::new(Tails::new(exported)),
        HttpSettings {
            sessions: SESSIONS,
            keep_alive: KEEP_ALIVE,
            any_host: !loopback,
            observer: Some(Arc::new(counts)),
            principal,
            answers_memory,
        },
    )
}

/// Start the followers of the answer caches of `http`. Then accept the
/// clients of the listener until `stopping` tells that the server stops.
/// Then end the sessions and the followers of `http` and drop the
/// listener. With `tls`, each connection starts with the TLS handshake. At
/// most `CONNECTIONS` connections are open at once. After an accept that
/// fails, the loop waits (`AcceptFailures`), and a stop ends the wait.
pub(super) async fn serve(
    listener: TcpListener,
    http: Arc<Http>,
    tls: Option<Arc<Tls>>,
    mut stopping: Stopping,
) {
    http.follow();
    let places = Arc::new(Semaphore::new(CONNECTIONS));
    let mut failures = AcceptFailures::new("mcp");
    loop {
        let place = tokio::select! {
            biased;
            () = stopping.wait() => break,
            place = Arc::clone(&places).acquire_owned() => place,
        };
        // The semaphore never closes.
        let Ok(place) = place else { break };
        let accepted = tokio::select! {
            biased;
            () = stopping.wait() => break,
            accepted = listener.accept() => accepted,
        };
        match accepted {
            Ok((stream, peer)) => {
                failures.passed();
                let _ = stream.set_nodelay(true);
                let http = Arc::clone(&http);
                tokio::spawn(connection(stream, peer, http, tls.clone(), place));
            }
            Err(error) => tokio::select! {
                biased;
                () = stopping.wait() => break,
                () = failures.failed(&error) => {}
            },
        }
    }
    http.stop();
}

/// Serve one connection of `peer`, after the TLS handshake with `tls`.
/// The connection holds `_place` until it ends.
async fn connection(
    stream: TcpStream,
    peer: SocketAddr,
    http: Arc<Http>,
    tls: Option<Arc<Tls>>,
    _place: OwnedSemaphorePermit,
) {
    let Some(tls) = tls else {
        http.serve_connection(stream).await;
        return;
    };
    match tokio::time::timeout(HANDSHAKE, tls.accept(stream)).await {
        // No tool writes the store, so a read-only certificate gets them all.
        Ok(Ok((stream, _read_only))) => http.serve_connection(stream).await,
        Ok(Err(error)) => {
            tracing::warn!(client = %peer, "MCP: the TLS handshake failed: {error}");
        }
        Err(_) => {
            tracing::warn!(client = %peer, "MCP: the TLS handshake took too long");
        }
    }
}
