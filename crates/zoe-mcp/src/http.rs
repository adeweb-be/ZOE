//! MCP over streamable HTTP, for the listener of `zoe serve`.
//!
//! [`Http`] is the streamable HTTP server of rmcp on the path `/mcp`, with
//! the sessions of rmcp in memory. Each session gets a [`Service`] over
//! the open stores of the server. The caller accepts the connections,
//! runs the TLS handshake and gives each stream of bytes to
//! [`Http::serve_connection`], which speaks HTTP/1.1 on it with hyper.
//!
//! [`Http::stop`] ends the sessions: the session tasks of rmcp and their
//! streams of server-sent events end, and each connection then closes
//! after its requests.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::{Service as _, service_fn};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::sync::CancellationToken;

use crate::ops::Ops;
use crate::service::{Service, Sessions, Shared};
use crate::target::Target;
use crate::{Observer, OpenStorage, Tail};

/// The path of the MCP endpoint.
pub const PATH: &str = "/mcp";

/// The longest time that the head of a request takes to arrive.
const HEAD_TIMEOUT: Duration = Duration::from_secs(30);

/// The settings of [`Http`].
pub struct HttpSettings {
    /// The most sessions that run at once. An `initialize` past it fails.
    pub sessions: usize,
    /// Take a request with any `Host` header. Without it, only the
    /// loopback names (`localhost`, `127.0.0.1`, `::1`) pass, as rmcp
    /// checks them against DNS rebinding.
    pub any_host: bool,
    /// The observer of the sessions and the calls, or `None`.
    pub observer: Option<Arc<dyn Observer>>,
}

/// The MCP server over streamable HTTP of the open stores of a server.
pub struct Http {
    service: StreamableHttpService<Service, LocalSessionManager>,
    stop: CancellationToken,
}

impl Http {
    /// Return the server of `storages`, with the feed of `tail`.
    /// `storages` holds one storage at least.
    pub fn new(storages: Vec<OpenStorage>, tail: Arc<dyn Tail>, settings: HttpSettings) -> Self {
        let storages = storages
            .into_iter()
            .map(|storage| (storage.name, Ops::new(Target::Open(storage.store))))
            .collect();
        let sessions = Sessions::new(settings.sessions);
        let shared = Shared::new(storages, Some(tail), settings.observer, Some(sessions));
        let stop = CancellationToken::new();
        let mut config =
            StreamableHttpServerConfig::default().with_cancellation_token(stop.clone());
        if settings.any_host {
            config = config.disable_allowed_hosts();
        }
        let service = StreamableHttpService::new(
            move || Ok(Service::new(Arc::clone(&shared))),
            Arc::new(LocalSessionManager::default()),
            config,
        );
        Self { service, stop }
    }

    /// Serve the requests of one connection on `io` until the client
    /// closes it, or until the stop and the end of its requests. A request
    /// for another path than [`PATH`] gets 404.
    pub async fn serve_connection<I>(&self, io: I)
    where
        I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let mcp = TowerToHyperService::new(self.service.clone());
        let service = service_fn(move |request: Request<Incoming>| {
            let call = (request.uri().path() == PATH).then(|| mcp.call(request));
            async move {
                match call {
                    Some(call) => call.await,
                    None => Ok(not_found()),
                }
            }
        });
        let mut builder = hyper::server::conn::http1::Builder::new();
        builder
            .timer(TokioTimer::new())
            .header_read_timeout(HEAD_TIMEOUT);
        let connection = builder.serve_connection(TokioIo::new(io), service);
        let mut connection = std::pin::pin!(connection);
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => connection.as_mut().graceful_shutdown(),
            // A connection that fails only ends.
            _ = connection.as_mut() => return,
        }
        let _ = connection.await;
    }

    /// End the sessions and their streams. Each connection closes after
    /// its requests.
    pub fn stop(&self) {
        self.stop.cancel();
    }
}

/// The reply to a request for another path than [`PATH`].
fn not_found() -> Response<BoxBody<Bytes, Infallible>> {
    let mut response = Response::new(Full::new(Bytes::from_static(b"not found\n")).boxed());
    *response.status_mut() = StatusCode::NOT_FOUND;
    response
}
