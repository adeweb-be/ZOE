//! MCP over streamable HTTP, for the listener of `zoe serve`.
//!
//! [`Http`] is the streamable HTTP server of rmcp on the path `/mcp`, with
//! the sessions of rmcp in memory. Each session gets a [`Service`] over
//! the open stores of the server. The caller accepts the connections,
//! runs the TLS handshake and gives each stream of bytes to
//! [`Http::serve_connection`], which speaks HTTP/1.1 on it with hyper.
//!
//! The tools, the prompts and the reads of the tail of all the sessions
//! go through one gate: at most [`CALLS`](crate::CALLS) run at once, each
//! on a thread of the blocking pool. A call past them waits for a place
//! and holds no thread.
//!
//! A session ends after [`HttpSettings::keep_alive`] without a message.
//! A subscription to the tail pings its client once in a quarter of that
//! time, and ends when the client does not answer within it. So a session
//! whose client went away ends, also while commits come.
//!
//! [`Http::stop`] ends the sessions: the session tasks of rmcp and their
//! streams of server-sent events end, and each connection then closes
//! after its requests. A call that did not start fails, and a call that
//! runs goes on: [`Http::wait`] waits for it.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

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

use crate::answers::Answers;
use crate::content::{Content, Principal};
use crate::gate::{CALLS, Gate};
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
    /// The time without a message after which a session ends. A
    /// subscription pings its client once in a quarter of it.
    pub keep_alive: Duration,
    /// Take a request with any `Host` header. Without it, only the
    /// loopback names (`localhost`, `127.0.0.1`, `::1`) pass, as rmcp
    /// checks them against DNS rebinding.
    pub any_host: bool,
    /// The observer of the sessions and the calls, or `None`.
    pub observer: Option<Arc<dyn Observer>>,
    /// The principal of every session, or `None` for the ops role. A
    /// session with a principal gets the content tools and the answer
    /// cache only.
    pub principal: Option<Principal>,
}

/// The MCP server over streamable HTTP of the open stores of a server.
pub struct Http {
    service: StreamableHttpService<Service, LocalSessionManager>,
    stop: CancellationToken,
    /// The gate of the work of all the storages.
    gate: Arc<Gate>,
    /// What the sessions share, for the follower of the answer caches.
    shared: Arc<Shared>,
    /// The feed of the storages.
    tail: Arc<dyn Tail>,
}

impl Http {
    /// Return the server of `storages`, with the feed of `tail`.
    /// `storages` holds one storage at least.
    pub fn new(storages: Vec<OpenStorage>, tail: Arc<dyn Tail>, settings: HttpSettings) -> Self {
        let gate = Gate::new(CALLS);
        let with_principal = settings.principal.is_some();
        let contents = storages
            .iter()
            .map(|storage| {
                storage.catalog.clone().map(|catalog| Content {
                    catalog,
                    answers: with_principal.then(|| Arc::new(Answers::default())),
                })
            })
            .collect();
        let storages = storages
            .into_iter()
            .map(|storage| {
                let ops = Ops::new(Target::Open(storage.store), Arc::clone(&gate));
                (storage.name, ops)
            })
            .collect();
        let sessions = Sessions::new(settings.sessions, settings.keep_alive / 4);
        let shared = Shared::new(
            storages,
            Some(Arc::clone(&tail)),
            settings.observer,
            Some(sessions),
            settings.principal,
            contents,
        );
        let follow = Arc::clone(&shared);
        let stop = CancellationToken::new();
        let mut config =
            StreamableHttpServerConfig::default().with_cancellation_token(stop.clone());
        if settings.any_host {
            config = config.disable_allowed_hosts();
        }
        let mut manager = LocalSessionManager::default();
        manager.session_config.keep_alive = Some(settings.keep_alive);
        let service = StreamableHttpService::new(
            move || Ok(Service::new(Arc::clone(&shared))),
            Arc::new(manager),
            config,
        );
        Self {
            service,
            stop,
            gate,
            shared: follow,
            tail,
        }
    }

    /// Return the answer cache of each storage that has one, by name.
    pub fn answers(&self) -> Vec<(String, Arc<Answers>)> {
        self.shared
            .storages()
            .iter()
            .zip(&self.shared.contents)
            .filter_map(|((name, _), content)| {
                let answers = content.as_ref()?.answers.clone()?;
                Some((name.clone(), answers))
            })
            .collect()
    }

    /// Drop the entries of each answer cache that cite an oid of a commit
    /// of the feed, until the stop. The entries need no drop to stay
    /// true: a lookup checks each citation. The drops keep the dead
    /// entries out of the bound.
    pub async fn follow_answers(&self) {
        let mut tasks = Vec::new();
        for ((name, ops), content) in self.shared.storages().iter().zip(&self.shared.contents) {
            let Some(answers) = content.as_ref().and_then(|c| c.answers.clone()) else {
                continue;
            };
            let Some(changes) = self.tail.watch(name) else {
                continue;
            };
            let target = Arc::clone(&ops.target);
            tasks.push(tokio::spawn(follow(
                changes,
                target,
                answers,
                self.stop.clone(),
            )));
        }
        for task in tasks {
            let _ = task.await;
        }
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
    /// its requests. A tool, a prompt or a read of the tail that did not
    /// start fails. One that runs goes on.
    pub fn stop(&self) {
        self.gate.stop();
        self.stop.cancel();
    }

    /// Wait until no tool, prompt or read of the tail runs, at most until
    /// `deadline`. Return false when one still runs then. The call blocks:
    /// do not call it on a thread of the runtime.
    pub fn wait(&self, deadline: Instant) -> bool {
        self.gate.wait(deadline)
    }
}

/// The reply to a request for another path than [`PATH`].
fn not_found() -> Response<BoxBody<Bytes, Infallible>> {
    let mut response = Response::new(Full::new(Bytes::from_static(b"not found\n")).boxed());
    *response.status_mut() = StatusCode::NOT_FOUND;
    response
}

/// The most transactions that one read of the follower of an answer cache
/// takes. Past it, the follower empties the cache.
const FOLLOW_LIMIT: usize = 10_000;

/// Drop the entries of `answers` that cite an oid of each commit after the
/// last tid that `changes` gave, until `stop`.
async fn follow(
    mut changes: tokio::sync::watch::Receiver<zoe_core::Tid>,
    target: Arc<Target>,
    answers: Arc<Answers>,
    stop: CancellationToken,
) {
    let mut seen = *changes.borrow_and_update();
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            changed = changes.changed() => if changed.is_err() { return },
        }
        let now = *changes.borrow_and_update();
        if now <= seen {
            continue;
        }
        let from = zoe_core::Tid(seen.0 + 1);
        let target = Arc::clone(&target);
        let read = tokio::task::spawn_blocking(move || {
            target.with_store(|store| {
                store
                    .written_oids(from, now, FOLLOW_LIMIT)
                    .map_err(zoe_loupe::Error::Store)
            })
        })
        .await;
        match read {
            Ok(Some(Ok(Some(oids)))) => {
                answers.drop_oids(&oids);
            }
            // Too many commits, or a read that fails: the follower does not
            // know the oids, so it drops every entry.
            _ => answers.clear(),
        }
        seen = now;
    }
}

// rmcp marks `resources/subscribe` as a method of the sessions of
// `initialize`, which `Http` serves.
#[allow(deprecated)]
#[cfg(test)]
mod tests {
    use std::sync::Weak;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rmcp::model::{
        ClientConfig, ProtocolVersion, ResourceUpdatedNotificationParam, SubscribeRequestParams,
    };
    use rmcp::service::{NotificationContext, RunningService};
    use rmcp::transport::StreamableHttpClientTransport;
    use rmcp::{ClientHandler, RoleClient, ServiceExt};
    use tokio::runtime::Runtime;
    use tokio::sync::watch;
    use zoe_core::Tid;

    use super::*;

    /// The keep-alive time of the sessions of the tests.
    const KEEP_ALIVE: Duration = Duration::from_secs(4);

    /// The longest time that a test waits for a change.
    const WAIT: Duration = Duration::from_secs(30);

    /// A feed with one storage, whose last tid moves on each commit of the
    /// test.
    struct Feed(watch::Receiver<Tid>);

    impl Tail for Feed {
        fn read(&self, _storage: &str) -> Result<String, String> {
            Ok(String::new())
        }

        fn watch(&self, _storage: &str) -> Option<watch::Receiver<Tid>> {
            Some(self.0.clone())
        }
    }

    /// The count of the sessions that started and that ended.
    #[derive(Default)]
    struct Count {
        opened: AtomicUsize,
        closed: AtomicUsize,
    }

    impl Observer for Count {
        fn session_opened(&self) {
            self.opened.fetch_add(1, Ordering::SeqCst);
        }

        fn session_closed(&self) {
            self.closed.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A client of rmcp that counts its notifications.
    #[derive(Clone)]
    struct Client(Arc<AtomicUsize>);

    impl ClientHandler for Client {
        // A subscription needs a session, so the client starts with
        // `initialize`.
        fn get_info(&self) -> ClientConfig {
            ClientConfig::default().with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
        }

        async fn on_resource_updated(
            &self,
            _params: ResourceUpdatedNotificationParam,
            _context: NotificationContext<RoleClient>,
        ) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A runtime with `threads` threads.
    fn runtime(threads: usize) -> Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .unwrap()
    }

    /// Serve `http` on a new port of the loopback address, on `rt`. Return
    /// the address.
    fn listen(rt: &Runtime, http: Arc<Http>) -> std::net::SocketAddr {
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let http = Arc::clone(&http);
                tokio::spawn(async move { http.serve_connection(stream).await });
            }
        });
        addr
    }

    /// Open a session at `addr` on `rt`, and subscribe to the tail. Return
    /// the session and the count of its notifications.
    fn subscribe(
        rt: &Runtime,
        addr: std::net::SocketAddr,
    ) -> (RunningService<RoleClient, Client>, Arc<AtomicUsize>) {
        let updates = Arc::new(AtomicUsize::new(0));
        // The transport starts its worker task at once, in the runtime.
        let _runtime = rt.enter();
        let transport = StreamableHttpClientTransport::from_uri(format!("http://{addr}{PATH}"));
        let client = rt
            .block_on(Client(Arc::clone(&updates)).serve(transport))
            .unwrap();
        rt.block_on(client.subscribe(SubscribeRequestParams::new("zoe://tail/1")))
            .unwrap();
        (client, updates)
    }

    /// Wait until `done` is true, at most `WAIT`.
    fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn a_session_with_a_subscription_ends_when_its_client_goes_away() {
        let server = runtime(2);
        let (commits, feed) = watch::channel(Tid(1));
        let count = Arc::new(Count::default());
        let observer: Arc<dyn Observer> = count.clone();
        let storage = OpenStorage {
            name: "1".to_owned(),
            store: Weak::new(),
            catalog: None,
        };
        let settings = HttpSettings {
            sessions: 8,
            keep_alive: KEEP_ALIVE,
            any_host: false,
            observer: Some(observer),
            principal: None,
        };
        let http = Arc::new(Http::new(vec![storage], Arc::new(Feed(feed)), settings));
        let addr = listen(&server, Arc::clone(&http));
        // A commit each 200 ms: each subscription gets a notification each
        // second, and rmcp counts each one as a message of its session.
        server.spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(200)).await;
                commits.send_modify(|tid| tid.0 += 1);
            }
        });

        let gone = runtime(1);
        let (gone_client, gone_updates) = subscribe(&gone, addr);
        let live = runtime(1);
        let (live_client, live_updates) = subscribe(&live, addr);
        wait_until("a notification to each client", || {
            gone_updates.load(Ordering::SeqCst) > 0 && live_updates.load(Ordering::SeqCst) > 0
        });
        assert_eq!(count.opened.load(Ordering::SeqCst), 2);

        // The client goes away without `DELETE`: nothing of it runs.
        gone.shutdown_background();
        drop(gone_client);
        let left = Instant::now();
        wait_until(
            "the end of the session of the client that went away",
            || count.closed.load(Ordering::SeqCst) == 1,
        );
        let took = left.elapsed();
        assert!(
            took < 3 * KEEP_ALIVE,
            "the session ended {took:?} after its client went away"
        );

        // The client that stays keeps its session and its notifications.
        let before = live_updates.load(Ordering::SeqCst);
        std::thread::sleep(KEEP_ALIVE + KEEP_ALIVE / 2);
        assert_eq!(count.closed.load(Ordering::SeqCst), 1);
        assert!(live_updates.load(Ordering::SeqCst) > before);
        live.block_on(live_client.list_resources(None)).unwrap();
        http.stop();
    }
}
