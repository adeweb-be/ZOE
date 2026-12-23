//! The admin port of `zoe serve`: a small HTTP/1.1 server for the probes
//! of a supervisor, such as the liveness and readiness probes of
//! Kubernetes, and for the feed.
//!
//! - `GET /healthz` gives 200 while every store is open.
//! - `GET /readyz` gives 200 when every store loaded its last tid and its
//!   lock table held no entry at the open, and the server does not stop.
//!   Otherwise it gives 503.
//! - On a server with a peer that does not lead (ADR 0075), both say
//!   `standby`, `waiting: REASON` or `stopped: REASON` for each storage.
//!   `/healthz` gives 200, and `/readyz` gives 503, so nothing sends a client
//!   there. The feed and the calls give 503 with the code `standby` or
//!   `waiting`, except `promote`.
//! - `GET /metrics` gives the metrics of each storage in the Prometheus
//!   text format once every store is open, and 503 before.
//! - `GET /feed?storage=NAME&from=TID` streams the transactions of a
//!   storage after `from`, one JSON object per line (`feed`, ADR 0062). It
//!   takes only `GET`, and its refusals are JSON objects.
//! - `POST /admin/drain?storage=NAME&timeout=SECONDS` puts a storage, or
//!   every storage without `storage`, into maintenance mode, and replies
//!   when each one is quiet, with its report (F27,
//!   `protocol::maintenance`). `POST /admin/resume?storage=NAME` ends the
//!   mode.
//! - `POST /admin/promote[?leader-is-stopped=yes]` makes a standby or a
//!   server that waits lead (`replication::role`), and replies when it
//!   serves.
//! - `POST /admin/subscribe?storage=NAME&consumer=NAME[&from=TID]`,
//!   `POST /admin/acknowledge?storage=NAME&consumer=NAME&tid=TID`,
//!   `POST /admin/unsubscribe?storage=NAME&consumer=NAME` and
//!   `GET /admin/consumers?storage=NAME` act on the named consumers of the
//!   feed, and list every consumer of the outbox (ADR 0064, section 5).
//! - `GET /admin/clients?storage=NAME` lists the registered connections
//!   of a storage, with the state of the open transaction of each, and
//!   `GET /admin/locks?storage=NAME` the locks of the voted transactions
//!   with their holders, at most 10,000 of them (ADR 0062, the amendments
//!   on the clients and the lock table). Both read the table of the
//!   clients of the storage on a blocking thread, and take no lock that a
//!   vote, a finish or the hub takes. The read of the locks copies the
//!   lock table of the core under its mutex first, and takes no other lock
//!   of the core.
//! - The calls follow the rule of ADR 0062, section 12: the parameters in
//!   the query, no body, a JSON object as the reply.
//! - Each other path gives 404. A probe with a method other than `GET` or
//!   `HEAD` gives 405, and a call with another method than its own too.
//! - A request that a web page can send gives 403 (`refusal_of_a_page`,
//!   ADR 0062, the third amendment): a request for `/feed` or under
//!   `/admin/` with a header `Origin`, and, on a loopback address, a
//!   request for any path whose `Host` names another address.
//!
//! The body of the probes is plain text, one line for each storage. A reply to `HEAD`
//! has no body, whatever its status. The server reads one request on each
//! connection, sends one reply and closes the connection. A stream of the
//! feed is one reply that lasts until the stream ends.
//! It never speaks ZEO on this port. The admin port is not a task of the
//! stop: it answers 503 to `/readyz` from the stop signal on, and closes
//! when the runtime stops, before the stores close.
//!
//! The port serves at most `MAX_CONNECTIONS` connections at once. A stream
//! of the feed gives its place back when it starts, and takes a place of
//! the feeds (`--feed-connections`). So the streams never hold a place of
//! the probes. A call holds its place until its reply.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use std::time::{Duration, SystemTime};

use serde_json::{Value as Json, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use zoe_core::{ConsumerState, Store, Tid, ZoeError};
use zoe_vectors::endpoint::is_loopback;

use crate::feed::{self, Feeds};
use crate::protocol::maintenance::{Drain, Phase, Report, Unsettled};
use crate::protocol::metrics::{self, Exported};
use crate::protocol::{self, Pool};
use crate::replication::{self, Promotions, Shown};
use crate::runtime::{Runtime, Tokio};
use crate::serve::failures::AcceptFailures;

/// The longest request head, in bytes, with the empty line at its end. A
/// longer head gets 431.
const MAX_HEAD: usize = 8 * 1024;

/// The longest time that a client takes to send its request head. Then the
/// server closes the connection without a reply. A probe sends its head at
/// once, so this time is short: silent clients hold a place of
/// `MAX_CONNECTIONS` at most this long.
const READ_TIMEOUT: Duration = Duration::from_secs(2);

/// The most locks that a reply of `/admin/locks` lists (ADR 0062, the
/// second amendment). A lock takes at most about 900 bytes of JSON, so a
/// reply stays below 10 MB.
const MAX_LOCKS: usize = 10_000;

/// The most admin connections that the server serves at the same time.
/// The next connection waits in the backlog of the port.
const MAX_CONNECTIONS: usize = 64;

/// The state that the probes read. It holds no store, so it never keeps a
/// store open.
pub(crate) struct Health {
    /// The stores, in the order of the configuration. It is empty until
    /// every store is open.
    stores: RwLock<Vec<StoreHealth>>,
    /// The metrics of each open storage, by its number in the
    /// configuration.
    metrics: RwLock<BTreeMap<usize, Exported>>,
    /// What a server with a peer does with each store while it does not
    /// lead, by the number of the storage, with its name. Empty on a server
    /// that leads or has no peer.
    away: RwLock<BTreeMap<usize, (String, Shown)>>,
    /// True from the first time that a server with a peer leads. Its stores
    /// are open then, and only its clients wait.
    led: AtomicBool,
    /// The way to promote a server with a peer.
    promotions: OnceLock<Promotions>,
    /// The stop signal of the server. `true` from the stop on.
    stopping: watch::Receiver<bool>,
    /// The feeds of the storages. It is empty until every store is open.
    feeds: RwLock<Option<Arc<Feeds>>>,
    /// What the admin calls act on. It is empty until every store is open.
    calls: RwLock<Option<Arc<Calls>>>,
    /// True when the port listens on a loopback address. It is empty until
    /// `serve` starts, and in the simulator.
    loopback: OnceLock<bool>,
}

/// What the admin calls act on.
pub(crate) struct Calls {
    /// The storages, in the order of the configuration. They hold no store.
    pub(crate) storages: Vec<Exported>,
    /// The read pool of the server, for the reads of a store.
    pub(crate) pool: Pool,
    /// The timeout of a drain without the parameter `timeout`: the
    /// shutdown timeout of the server.
    pub(crate) timeout: Duration,
}

/// What the server found when it opened one store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoreHealth {
    /// The storage name.
    pub(crate) name: String,
    /// True when the lock table of the store held no entry after the open.
    pub(crate) no_stale_locks: bool,
}

impl Health {
    /// Return the state of a server whose stores are not open yet.
    /// `stopping` is the stop signal of the server.
    pub(crate) fn new(stopping: watch::Receiver<bool>) -> Arc<Self> {
        Arc::new(Self {
            stores: RwLock::default(),
            metrics: RwLock::default(),
            away: RwLock::default(),
            led: AtomicBool::new(false),
            promotions: OnceLock::new(),
            stopping,
            feeds: RwLock::default(),
            calls: RwLock::default(),
            loopback: OnceLock::new(),
        })
    }

    /// Record the feeds of the storages, once every store is open.
    pub(crate) fn feeds(&self, feeds: Feeds) {
        *write(&self.feeds) = Some(Arc::new(feeds));
    }

    /// Record what the admin calls act on, once every store is open.
    pub(crate) fn calls(&self, calls: Calls) {
        *write(&self.calls) = Some(Arc::new(calls));
    }

    /// Record the address of the port, before its first connection. An
    /// address that does not read counts as loopback, so the check of the
    /// `Host` runs.
    fn listens(&self, listener: &TcpListener) {
        let loopback = listener
            .local_addr()
            .map_or(true, |addr| addr.ip().to_canonical().is_loopback());
        let _ = self.loopback.set(loopback);
    }

    /// Return the phase of the maintenance mode of the storage `name`, or
    /// `None` before the stores open.
    fn phase(&self, name: &str) -> Option<Phase> {
        let calls = read(&self.calls).clone()?;
        let storage = calls.storages.iter().find(|storage| storage.name == name)?;
        Some(storage.maintenance.phase())
    }

    /// Record that every store is open. The open of a store loads its last
    /// tid.
    pub(crate) fn opened(&self, stores: Vec<StoreHealth>) {
        *write(&self.stores) = stores;
    }

    /// Record the metrics of each storage, once every store is open.
    pub(crate) fn measured(&self, storages: Vec<Exported>) {
        *write(&self.metrics) = storages.into_iter().enumerate().collect();
    }

    /// Record the metrics of the storage number `n`, whose store opened, in
    /// the place of those that it had.
    pub(crate) fn measured_one(&self, n: usize, storage: Exported) {
        write(&self.metrics).insert(n, storage);
    }

    /// Record the way to promote the server.
    pub(crate) fn promotions(&self, promotions: Promotions) {
        let _ = self.promotions.set(promotions);
    }

    /// Record what a server that does not lead does with the storage number
    /// `n`. A store that is closed has no metrics.
    pub(crate) fn shows(&self, n: usize, name: &str, shown: Shown) {
        if matches!(shown, Shown::Waiting(_) | Shown::Stopped(_)) {
            write(&self.metrics).remove(&n);
        }
        write(&self.away).insert(n, (name.to_owned(), shown));
    }

    /// Record that the server takes the lead. `opened` comes once its ports
    /// are open.
    pub(crate) fn leads(&self) {
        self.led.store(true, Ordering::Relaxed);
        write(&self.stores).clear();
        write(&self.away).clear();
    }

    /// Return the refusal of a feed or of a call on a server that does not
    /// lead, or `None`.
    fn refusal_of_a_role(&self) -> Option<Reply> {
        let away = read(&self.away);
        let (_, shown) = away.values().next()?;
        let (code, message) = match shown {
            Shown::Standby => (
                "standby",
                "the server is a standby: ask its leader".to_owned(),
            ),
            Shown::Waiting(why) | Shown::Stopped(why) | Shown::Closed(why) => {
                ("waiting", format!("the server serves no client: {why}"))
            }
        };
        let status = Status::Unavailable;
        Some(feed::refusal(status, code, &message, Json::Null))
    }

    /// The reply to `/metrics`.
    fn metrics(&self) -> Reply {
        // The copy holds no store, and the reads of the stores hold no lock.
        let storages: Vec<_> = read(&self.metrics).values().cloned().collect();
        if storages.is_empty() && read(&self.away).is_empty() {
            return Reply::text(Status::Unavailable, "starting\n".to_owned());
        }
        let body = [
            metrics::render(&storages),
            protocol::catalog::render(&storages),
            replication::render(&storages),
        ];
        Reply {
            content_type: metrics::CONTENT_TYPE,
            ..Reply::text(Status::Ok, body.concat())
        }
    }

    /// Return one line for each store of a server that does not lead, or
    /// `None` for another server.
    fn away(&self) -> Option<String> {
        let away = read(&self.away);
        let line = |(name, shown): &(String, Shown)| match shown {
            Shown::Standby => format!("{name}: standby\n"),
            Shown::Waiting(why) => format!("{name}: waiting: {why}\n"),
            Shown::Stopped(why) => format!("{name}: stopped: {why}\n"),
            Shown::Closed(why) => format!("{name}: closed: {why}\n"),
        };
        (!away.is_empty()).then(|| away.values().map(line).collect())
    }

    /// Tell if the server is a standby that can take the lead now.
    fn can_take_over(&self) -> bool {
        let promotions = self.promotions.get();
        let follows = |(_, shown): &(String, Shown)| *shown == Shown::Standby;
        read(&self.away).values().all(follows) && promotions.is_some_and(Promotions::can_take_over)
    }

    /// The reply to `/healthz`.
    fn live(&self) -> Reply {
        if let Some(body) = self.away() {
            return Reply::text(Status::Ok, body);
        }
        let stores = read(&self.stores);
        if stores.is_empty() {
            // A server that leads can wait for its standby for a long time.
            // A probe must not end it.
            let status = if self.led.load(Ordering::Relaxed) {
                Status::Ok
            } else {
                Status::Unavailable
            };
            return Reply::text(status, "starting\n".to_owned());
        }
        Reply::text(Status::Ok, lines(&stores, |_| "open"))
    }

    /// The reply to `/readyz`. With `standby_is_ready`, a standby that can
    /// take the lead now is ready too.
    fn ready(&self, standby_is_ready: bool) -> Reply {
        let (away, stores) = (self.away(), read(&self.stores).clone());
        if away.is_none() && stores.is_empty() {
            return Reply::text(Status::Unavailable, "starting\n".to_owned());
        }
        if *self.stopping.borrow() {
            return Reply::text(Status::Unavailable, "stopping\n".to_owned());
        }
        if let Some(body) = away {
            let status = if standby_is_ready && self.can_take_over() {
                Status::Ok
            } else {
                Status::Unavailable
            };
            return Reply::text(status, body);
        }
        // Read each phase once, so the body and the status agree.
        let states: Vec<&'static str> = stores
            .iter()
            .map(|store| match self.phase(&store.name) {
                Some(Phase::Draining) => "draining",
                Some(Phase::Drained(_)) => "drained",
                _ if store.no_stale_locks => "ready",
                _ => "not ready: the lock table held entries at the open",
            })
            .collect();
        let mut states_of = states.iter();
        let body = lines(&stores, |_| states_of.next().copied().unwrap_or_default());
        if states.iter().all(|state| *state == "ready") {
            Reply::text(Status::Ok, body)
        } else {
            Reply::text(Status::Unavailable, body)
        }
    }
}

fn read<T>(state: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    state.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(state: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    state.write().unwrap_or_else(PoisonError::into_inner)
}

/// Return one line for each store: its name, then `state`.
fn lines(stores: &[StoreHealth], mut state: impl FnMut(&StoreHealth) -> &'static str) -> String {
    stores
        .iter()
        .map(|store| format!("{}: {}\n", store.name, state(store)))
        .collect()
}

/// The status of a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Status {
    Ok,
    BadRequest,
    Forbidden,
    NotFound,
    MethodNotAllowed,
    Conflict,
    Gone,
    HeadTooLarge,
    Unavailable,
}

impl Status {
    /// Return the code and the reason phrase.
    fn line(self) -> (u16, &'static str) {
        match self {
            Self::Ok => (200, "OK"),
            Self::BadRequest => (400, "Bad Request"),
            Self::Forbidden => (403, "Forbidden"),
            Self::NotFound => (404, "Not Found"),
            Self::MethodNotAllowed => (405, "Method Not Allowed"),
            Self::Conflict => (409, "Conflict"),
            Self::Gone => (410, "Gone"),
            Self::HeadTooLarge => (431, "Request Header Fields Too Large"),
            Self::Unavailable => (503, "Service Unavailable"),
        }
    }
}

/// The content type of a plain text reply.
const TEXT: &str = "text/plain; charset=utf-8";

/// An HTTP reply.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Reply {
    pub(crate) status: Status,
    pub(crate) content_type: &'static str,
    /// The header lines after the standard ones, each with its `\r\n`.
    pub(crate) headers: &'static str,
    pub(crate) body: String,
}

impl Reply {
    /// Return a plain text reply.
    pub(crate) fn text(status: Status, body: impl Into<String>) -> Self {
        Self {
            status,
            content_type: TEXT,
            headers: "",
            body: body.into(),
        }
    }

    /// Return the bytes of the reply. A reply to `HEAD` has no body, but
    /// keeps the length of the body.
    pub(crate) fn bytes(&self, head_only: bool) -> Vec<u8> {
        let (code, reason) = self.status.line();
        let mut out = format!(
            "HTTP/1.1 {code} {reason}\r\n\
             Content-Type: {}\r\n\
             Content-Length: {}\r\n\
             Cache-Control: no-store\r\n\
             Connection: close\r\n\
             {}\r\n",
            self.content_type,
            self.body.len(),
            self.headers,
        )
        .into_bytes();
        if !head_only {
            out.extend_from_slice(self.body.as_bytes());
        }
        out
    }
}

/// What the port does with a request.
#[derive(Debug)]
enum Answer {
    /// Send this reply and close.
    Reply(Reply),
    /// Serve a stream of the feed.
    Feed(feed::Query),
    /// Run an admin call, then send its reply and close.
    Call(Call),
}

/// What the port does after it read a request head, when it does not
/// send a reply at once.
#[derive(Debug)]
enum Ask {
    /// Serve a stream of the feed.
    Feed(feed::Query),
    /// Run an admin call.
    Call(Call),
}

/// An admin call of ADR 0062, section 12.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Call {
    /// `POST /admin/drain`: put the storage, or each storage when it is
    /// `None`, into maintenance mode. The transactions whose first vote
    /// started may finish for `timeout`, or for the shutdown timeout of the
    /// server when it is `None`.
    Drain {
        storage: Option<String>,
        timeout: Option<Duration>,
    },
    /// `POST /admin/resume`: end the maintenance mode of the storage, or
    /// of each storage when it is `None`.
    Resume { storage: Option<String> },
    /// A call on the consumers of the storage `storage` (ADR 0064, section
    /// 5).
    Consumers { storage: String, act: Act },
    /// A read of the table of the clients of the storage `storage`.
    Table { storage: String, list: List },
    /// `POST /admin/promote`: make the server lead. With
    /// `leader_is_stopped`, a person looked at a leader that does not
    /// answer.
    Promote { leader_is_stopped: bool },
}

/// What a read of the table of the clients lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum List {
    /// `GET /admin/clients`: the registered connections.
    Clients,
    /// `GET /admin/locks`: the locks of the voted transactions.
    Locks,
}

/// What a call on the consumers does.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Act {
    /// `GET /admin/consumers`: list every consumer of the outbox.
    List,
    /// A write of a named consumer of the feed.
    Write(Write),
}

/// A write of a named consumer of the feed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Write {
    /// `POST /admin/subscribe`: create the consumer at `from`, or at the
    /// last published tid.
    Subscribe { consumer: String, from: Option<Tid> },
    /// `POST /admin/acknowledge`: move the position of the consumer to
    /// `tid`.
    Acknowledge { consumer: String, tid: Tid },
    /// `POST /admin/unsubscribe`: remove the consumer.
    Unsubscribe { consumer: String },
}

/// Return the method and the target of the request line of `head`, or
/// `None` when the line is not a request line of HTTP/1.
fn request_line(head: &[u8]) -> Option<(&str, &str)> {
    let line = head.split(|&byte| byte == b'\n').next().unwrap_or_default();
    let line = std::str::from_utf8(line).ok()?;
    let mut parts = line.trim_end_matches('\r').split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    version.starts_with("HTTP/1.").then_some((method, target))
}

/// Return the path of the target of a request, without its query.
fn path_of(target: &str) -> &str {
    target.split_once('?').map_or(target, |(path, _)| path)
}

/// The `Host` that Loupe sends to the port, whatever the address. It has no
/// port, and a browser gives the port of each address but port 80. So a page
/// at a site of this name does not pass.
const LOUPE_HOST: &str = "zoe";

/// Tell if `host`, the value of a header `Host`, names a loopback address:
/// `localhost` in any case, an address of `127.0.0.0/8` or `[::1]`, each
/// with or without a port. The name that Loupe sends passes too.
fn is_loopback_host(host: &str) -> bool {
    let name = host
        .rsplit_once(':')
        .filter(|(_, port)| port.bytes().all(|byte| byte.is_ascii_digit()))
        .map_or(host, |(name, _)| name);
    host == LOUPE_HOST || is_loopback(host) || is_loopback(name)
}

/// Return the refusal of the request head `head` when a web page in the
/// browser of an operator can send it, or `None`. The port has no
/// authentication, so it takes no request of a page.
///
/// - A browser puts `Origin` in each `POST` of a page, and in each request
///   to another site whose reply the page can read. `/feed` and the calls
///   under `/admin/` refuse each request with this header. The probes and
///   `/metrics` change nothing and allow no other site to read them, so
///   they answer it.
/// - A page can also give its own name the address of the port (DNS
///   rebinding), and then reads each reply. Its requests hold its name in
///   `Host`. So on a loopback address, every path refuses a `Host` that
///   does not name a loopback address. A browser always sends `Host`, so a
///   request without one passes. On another address, the server does not
///   know the names of the port, and checks no `Host`.
fn refusal_of_a_page(health: &Health, head: &[u8]) -> Option<Reply> {
    let (_, target) = request_line(head)?;
    let path = path_of(target);
    let call = path == "/feed" || path.starts_with("/admin/");
    let loopback = health.loopback.get().copied().unwrap_or(false);
    let hosts = feed::header_values(head, "host");
    let message = if loopback && !hosts.iter().all(|host| is_loopback_host(host)) {
        "the header Host does not name a loopback address, and the admin port listens on one"
    } else if call && !feed::header_values(head, "origin").is_empty() {
        "the request has a header Origin: the admin port takes no request of a web page"
    } else {
        return None;
    };
    Some(if call {
        feed::refusal(Status::Forbidden, "forbidden", message, Json::Null)
    } else {
        Reply::text(Status::Forbidden, format!("{message}\n"))
    })
}

/// Return what the port does with the request head `head`. `more` tells
/// if bytes came after the head.
fn route(health: &Health, head: &[u8], more: bool) -> Answer {
    if let Some(reply) = refusal_of_a_page(health, head) {
        return Answer::Reply(reply);
    }
    match request_line(head) {
        Some((method, target)) if path_of(target) == "/feed" => {
            match feed::request(method, target, head, more) {
                Ok(query) => Answer::Feed(query),
                Err(reply) => Answer::Reply(reply),
            }
        }
        Some((method, target)) if path_of(target).starts_with("/admin/") => {
            match call(method, target, head, more) {
                Ok(call) => Answer::Call(call),
                Err(reply) => Answer::Reply(reply),
            }
        }
        _ => Answer::Reply(respond(health, head)),
    }
}

/// Return the admin call of a request for `/admin/NAME`, or the reply that
/// refuses it. `method` and `target` come from the request line of `head`,
/// the whole request head. `more` tells if bytes came after the head.
fn call(method: &str, target: &str, head: &[u8], more: bool) -> Result<Call, Reply> {
    let name = &path_of(target)["/admin/".len()..];
    let (known, own, allow): (&[&str], _, _) = match name {
        "drain" => (&["storage", "timeout"], "POST", "Allow: POST\r\n"),
        "resume" => (&["storage"], "POST", "Allow: POST\r\n"),
        "promote" => (&["leader-is-stopped"], "POST", "Allow: POST\r\n"),
        "subscribe" => (&["storage", "consumer", "from"], "POST", "Allow: POST\r\n"),
        "acknowledge" => (&["storage", "consumer", "tid"], "POST", "Allow: POST\r\n"),
        "unsubscribe" => (&["storage", "consumer"], "POST", "Allow: POST\r\n"),
        "consumers" => (&["storage"], "GET", "Allow: GET\r\n"),
        "clients" | "locks" => (&["storage"], "GET", "Allow: GET\r\n"),
        _ => return Err(Reply::text(Status::NotFound, "not found\n")),
    };
    if method != own {
        let message = format!("/admin/{name} takes only {own}");
        return Err(Reply {
            headers: allow,
            ..feed::refusal(
                Status::MethodNotAllowed,
                "method_not_allowed",
                &message,
                Json::Null,
            )
        });
    }
    let bad =
        |message: String| feed::refusal(Status::BadRequest, "bad_request", &message, Json::Null);
    if more || feed::has_body(head) {
        return Err(bad("a call of the admin port has no body".to_owned()));
    }
    let query = target.split_once('?').map_or("", |(_, query)| query);
    let mut values = parameters(query, known).map_err(bad)?;
    let storage = values.remove("storage");
    if storage.as_deref() == Some("") {
        return Err(bad("the parameter storage names no storage".to_owned()));
    }
    if name == "resume" {
        return Ok(Call::Resume { storage });
    }
    if name == "promote" {
        let leader_is_stopped = match values.remove("leader-is-stopped").as_deref() {
            None | Some("no") => false,
            Some("yes") => true,
            Some(_) => return Err(bad("leader-is-stopped is yes or no".to_owned())),
        };
        return Ok(Call::Promote { leader_is_stopped });
    }
    if name == "clients" || name == "locks" {
        let storage =
            storage.ok_or_else(|| bad("the parameter storage is necessary".to_owned()))?;
        let list = if name == "clients" {
            List::Clients
        } else {
            List::Locks
        };
        return Ok(Call::Table { storage, list });
    }
    if name != "drain" {
        let storage =
            storage.ok_or_else(|| bad("the parameter storage is necessary".to_owned()))?;
        let act = consumers_act(name, &mut values).map_err(bad)?;
        return Ok(Call::Consumers { storage, act });
    }
    let timeout = match values.remove("timeout") {
        None => None,
        Some(value) => Some(value.parse().map(Duration::from_secs).map_err(|_| {
            bad(format!(
                "timeout {value:?} is not a whole number of seconds, 0 or more"
            ))
        })?),
    };
    Ok(Call::Drain { storage, timeout })
}

/// Return what the call `/admin/NAME` on the consumers does, from its
/// parameters `values` without `storage`.
fn consumers_act(name: &str, values: &mut BTreeMap<String, String>) -> Result<Act, String> {
    if name == "consumers" {
        return Ok(Act::List);
    }
    let consumer = match values.remove("consumer") {
        Some(consumer) if !consumer.is_empty() => consumer,
        Some(_) => return Err("the parameter consumer names no consumer".to_owned()),
        None => return Err("the parameter consumer is necessary".to_owned()),
    };
    let tid = |parameter: &str, value: String| {
        Tid::parse(&value).ok_or_else(|| {
            format!("{parameter} {value:?} is not a tid in ZODB form: 0x and 1 to 16 hex digits")
        })
    };
    Ok(Act::Write(match name {
        "subscribe" => Write::Subscribe {
            consumer,
            from: values
                .remove("from")
                .map(|value| tid("from", value))
                .transpose()?,
        },
        "acknowledge" => Write::Acknowledge {
            consumer,
            tid: tid(
                "tid",
                values
                    .remove("tid")
                    .ok_or("the parameter tid is necessary")?,
            )?,
        },
        _ => Write::Unsubscribe { consumer },
    }))
}

/// Read the parameters of `query`, in the form encoding of HTML forms.
/// Each name must be one of `known`, and come once.
fn parameters(query: &str, known: &[&str]) -> Result<BTreeMap<String, String>, String> {
    let mut values = BTreeMap::new();
    for pair in query.split('&').filter(|_| !query.is_empty()) {
        let (name, value) = pair
            .split_once('=')
            .ok_or_else(|| format!("the parameter {pair:?} has no value"))?;
        let name = feed::decode(name)?;
        if !known.contains(&name.as_str()) {
            return Err(format!("unknown parameter {name:?}"));
        }
        if values.insert(name.clone(), feed::decode(value)?).is_some() {
            return Err(format!("the parameter {name} comes twice"));
        }
    }
    Ok(values)
}

/// The refusal of a call from the stop signal on.
fn stopping() -> Reply {
    feed::refusal(
        Status::Unavailable,
        "stopping",
        "the server stops",
        Json::Null,
    )
}

/// Run the admin call `call` on `runtime`, and return its reply.
///
/// A drain first puts each storage that it names into maintenance mode,
/// then waits until each one is quiet, in turn. A resume refuses a storage
/// that drains with 409, and then changes no storage. From the stop
/// signal on, each call gets 503 `stopping`.
async fn run(health: &Health, call: Call, runtime: &dyn Runtime) -> Reply {
    let mut stop = health.stopping.clone();
    if *stop.borrow() {
        return stopping();
    }
    if let Call::Promote { leader_is_stopped } = call {
        return promote(health, leader_is_stopped).await;
    }
    let calls = read(&health.calls).clone();
    let Some(calls) = calls.as_deref() else {
        return feed::starting();
    };
    // A drain gets its timeout, and a resume none.
    let (storage, drain_for) = match call {
        Call::Drain { storage, timeout } => (storage, Some(timeout.unwrap_or(calls.timeout))),
        Call::Resume { storage } => (storage, None),
        Call::Consumers { storage, act } => {
            let Some(exported) = calls.storages.iter().find(|s| s.name == storage) else {
                let message = format!("the server serves no storage {storage:?}");
                return feed::refusal(Status::NotFound, "unknown_storage", &message, Json::Null);
            };
            return consumers(exported, act, calls, runtime).await;
        }
        Call::Table { storage, list } => {
            let Some(exported) = calls.storages.iter().find(|s| s.name == storage) else {
                let message = format!("the server serves no storage {storage:?}");
                return feed::refusal(Status::NotFound, "unknown_storage", &message, Json::Null);
            };
            return table(exported, list, runtime).await;
        }
        // The call ran above.
        Call::Promote { .. } => return feed::starting(),
    };
    let storages: Vec<&Exported> = match &storage {
        None => calls.storages.iter().collect(),
        Some(name) => match calls.storages.iter().find(|storage| &storage.name == name) {
            Some(storage) => vec![storage],
            None => {
                let message = format!("the server serves no storage {name:?}");
                return feed::refusal(Status::NotFound, "unknown_storage", &message, Json::Null);
            }
        },
    };
    let states = match drain_for {
        Some(timeout) => drain(&storages, calls, timeout, runtime, &mut stop).await,
        None => resume(&storages),
    };
    match states {
        Ok(states) => Reply {
            content_type: "application/json",
            ..Reply::text(Status::Ok, format!("{}\n", json!({ "storages": states })))
        },
        Err(reply) => reply,
    }
}

/// Promote the server, and return the reply once it serves its clients. A
/// refusal gives 409 with its code.
async fn promote(health: &Health, leader_is_stopped: bool) -> Reply {
    let refuse = |code, text: &str| feed::refusal(Status::Conflict, code, text, Json::Null);
    let Some(promotions) = health.promotions.get() else {
        return refuse(
            "no_peer",
            "the server has no peer (--peer), so it leads always",
        );
    };
    match promotions.promote(leader_is_stopped).await {
        Ok(promoted) => {
            let storage =
                |(name, last): &(String, Tid)| json!({"storage": name, "last_tid": last.repr()});
            let storages: Vec<_> = promoted.storages.iter().map(storage).collect();
            let body = json!({ "term": promoted.term, "storages": storages });
            Reply {
                content_type: "application/json",
                ..Reply::text(Status::Ok, format!("{body}\n"))
            }
        }
        Err(refused) => refuse(refused.code, &refused.text),
    }
}

/// Put each of `storages` into maintenance mode, with `timeout` for the
/// transactions whose first vote started, then wait until each one is
/// quiet. Return the state of each, or the refusal of the call.
async fn drain(
    storages: &[&Exported],
    calls: &Calls,
    timeout: Duration,
    runtime: &dyn Runtime,
    stop: &mut watch::Receiver<bool>,
) -> Result<Vec<Json>, Reply> {
    let now = runtime.now();
    // A storage that is drained already gives its report again, and logs
    // nothing.
    let drains: Vec<(Drain, bool)> = storages
        .iter()
        .map(|storage| {
            let drain = storage.maintenance.enter(now, timeout);
            let runs = drain.report().is_none();
            (drain, runs)
        })
        .collect();
    for (storage, _) in storages.iter().zip(&drains).filter(|(_, (_, runs))| *runs) {
        tracing::info!(
            storage = storage.name.as_str(),
            timeout_s = timeout.as_secs(),
            "the storage drains"
        );
    }
    let mut states = Vec::with_capacity(storages.len());
    for (storage, (drain, runs)) in storages.iter().zip(&drains) {
        let settled = storage
            .maintenance
            .settle(drain, &storage.store, &calls.pool, runtime, stop)
            .await;
        match settled {
            Ok(report) => {
                if *runs {
                    tracing::info!(
                        storage = storage.name.as_str(),
                        connections_closed = report.connections_closed,
                        transactions_finished = report.transactions_finished,
                        transactions_aborted = report.transactions_aborted,
                        last_tid = report.last_tid.repr().as_str(),
                        "the storage is drained"
                    );
                }
                states.push(drained(&storage.name, &report));
            }
            Err(Unsettled::Stopping) => return Err(stopping()),
            Err(Unsettled::Unavailable(why)) => {
                tracing::warn!(
                    storage = storage.name.as_str(),
                    "the drain cannot check the store: {why}"
                );
                let message = format!("the storage {}: {why}", storage.name);
                return Err(feed::refusal(
                    Status::Unavailable,
                    "unavailable",
                    &message,
                    Json::Null,
                ));
            }
        }
    }
    Ok(states)
}

/// End the maintenance mode of each of `storages`. Return the state of
/// each, or 409 when one of them drains, or when the server gives its lead
/// away.
fn resume(storages: &[&Exported]) -> Result<Vec<Json>, Reply> {
    let busy = |name: &str| {
        let message = format!(
            "the storage {name} drains, or the server gives its lead away or closes its clients: \
             resume it after that"
        );
        feed::refusal(Status::Conflict, "conflict", &message, Json::Null)
    };
    if let Some(storage) = storages
        .iter()
        .find(|storage| storage.maintenance.phase() == Phase::Draining)
    {
        return Err(busy(&storage.name));
    }
    let mut states = Vec::with_capacity(storages.len());
    for storage in storages {
        let served = storage.maintenance.serves();
        if storage.maintenance.resume().is_err() {
            return Err(busy(&storage.name));
        }
        if !served {
            tracing::info!(storage = storage.name.as_str(), "the storage serves again");
        }
        states.push(json!({ "storage": storage.name, "state": "serving" }));
    }
    Ok(states)
}

/// Run the call `act` on the consumers of `storage`, and return its reply.
/// A write runs on a blocking thread of its own, as a write of a consumer
/// of the extension `outbox` does, and the list on the read pool.
async fn consumers(storage: &Exported, act: Act, calls: &Calls, runtime: &dyn Runtime) -> Reply {
    let store = storage.store.clone();
    let name = storage.name.clone();
    let done = match act {
        Act::List => calls.pool.run(runtime, move || consumer_list(&store)).await,
        Act::Write(write) => blocking(runtime, move || consumer_write(&name, &store, write)).await,
    };
    match done {
        Some(Ok(body)) => Reply {
            content_type: "application/json",
            ..Reply::text(Status::Ok, format!("{body}\n"))
        },
        Some(Err(refused)) => consumer_refusal(&storage.name, refused),
        None => feed::refusal(
            Status::Unavailable,
            "unavailable",
            "the call ended before its reply",
            Json::Null,
        ),
    }
}

/// A test hook that runs in each read of the table of the clients of a
/// storage, with the name of the storage, while the read holds the mutex
/// of the table.
#[cfg(feature = "sim")]
pub type TableHook = Arc<dyn Fn(&str) + Send + Sync>;

/// The test hook of the reads of the table of the clients.
#[cfg(feature = "sim")]
static TABLE_HOOK: std::sync::Mutex<Option<TableHook>> = std::sync::Mutex::new(None);

/// Run `hook` in each later read of the table of the clients, or no hook
/// for `None`. A test holds a read in the middle of its walk with it.
#[cfg(feature = "sim")]
pub fn table_hook(hook: Option<TableHook>) {
    *TABLE_HOOK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = hook;
}

/// Run the test hook of the reads of the table of the storage `name`, if
/// any. A build without the feature `sim` has no hook.
fn table_held(name: &str) {
    #[cfg(feature = "sim")]
    {
        let hook = TABLE_HOOK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(hook) = hook {
            hook(name);
        }
    }
    #[cfg(not(feature = "sim"))]
    let _ = name;
}

/// Read the table of the clients of `storage` on a blocking thread, and
/// return the reply of `list`. The read takes the mutex of the table and
/// of each slot for a copy, and no lock of a vote, a finish or the hub. The
/// read of the locks also copies the lock table of the core under its
/// mutex, and takes no other lock of the core.
async fn table(storage: &Exported, list: List, runtime: &dyn Runtime) -> Reply {
    let storage = storage.clone();
    let body = blocking(runtime, move || match list {
        List::Clients => clients_body(&storage),
        List::Locks => locks_body(&storage),
    })
    .await;
    match body {
        Some(body) => Reply {
            content_type: "application/json",
            ..Reply::text(Status::Ok, format!("{body}\n"))
        },
        None => feed::refusal(
            Status::Unavailable,
            "unavailable",
            "the call ended before its reply",
            Json::Null,
        ),
    }
}

/// Return the seconds from the Unix epoch to `time`.
fn epoch_seconds(time: SystemTime) -> f64 {
    time.duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs_f64()
}

/// Return the seconds from `time` to `now`, or 0 when `time` is later.
fn age(time: SystemTime, now: SystemTime) -> f64 {
    now.duration_since(time)
        .unwrap_or(Duration::ZERO)
        .as_secs_f64()
}

/// Return the JSON body of `/admin/clients` for `storage`: each registered
/// connection, in the order of `register`, with its open transaction or
/// null.
fn clients_body(storage: &Exported) -> Json {
    let now = SystemTime::now();
    let clients: Vec<Json> = storage
        .stats
        .clients
        .read(|| table_held(&storage.name))
        .iter()
        .map(|client| {
            let transaction = client.transaction().map(|shown| {
                json!({
                    "state": shown.state(),
                    "since": epoch_seconds(shown.since()),
                    "age": age(shown.since(), now),
                })
            });
            json!({
                "connection": client.connection,
                "client": client.client,
                "address": client.address,
                "read_only": client.read_only,
                "connected": epoch_seconds(client.connected),
                "transaction": transaction,
            })
        })
        .collect();
    json!({ "clients": clients })
}

/// Return the JSON body of `/admin/locks` for `storage`: the first
/// `MAX_LOCKS` locks of the voted transactions, in oid order, then in the
/// order of the connections, each with the connection that holds it;
/// `truncated`, true when the voted transactions hold more locks; and
/// `count`, the number of their locks.
///
/// The call copies the lock table of the core first. The copy holds the
/// mutex of the lock table and no other lock. Then the call reads the
/// table of the clients. A closed store has no lock.
fn locks_body(storage: &Exported) -> Json {
    let now = SystemTime::now();
    let held = storage
        .store
        .upgrade()
        .map(|store| store.lock_table())
        .unwrap_or_default();
    let clients = storage.stats.clients.read(|| table_held(&storage.name));
    let (listed, count) = protocol::voted_locks(&held, &clients, MAX_LOCKS);
    let locks: Vec<Json> = listed
        .iter()
        .map(|lock| {
            json!({
                "oid": lock.oid.repr(),
                "mode": lock.mode.name(),
                "connection": lock.client.connection,
                "client": lock.client.client,
                "since": epoch_seconds(lock.since),
                "age": age(lock.since, now),
            })
        })
        .collect();
    json!({
        "locks": locks,
        "truncated": count > locks.len(),
        "count": count,
    })
}

/// Run `work` on a blocking thread of `runtime`. Return `None` when `work`
/// panics, or when the runtime drops it.
async fn blocking<T: Send + 'static>(
    runtime: &dyn Runtime,
    work: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let (sender, output) = oneshot::channel();
    runtime.spawn_blocking(Box::new(move || {
        let _ = sender.send(work());
    }));
    output.await.ok()
}

/// Why a call on the consumers fails.
enum Refused {
    /// The store closed.
    Closed,
    /// A pack removed the row of `from`: the oldest tid that the store
    /// holds, and the pack watermark.
    Packed(Option<Tid>, Tid),
    /// The store refused the call.
    Store(ZoeError),
}

impl From<ZoeError> for Refused {
    fn from(error: ZoeError) -> Self {
        Self::Store(error)
    }
}

/// Run `write` on the named consumer of the feed of `store`, the store of
/// the storage `name`. Return the JSON body of the reply.
fn consumer_write(name: &str, store: &Weak<Store>, write: Write) -> Result<Json, Refused> {
    let store = store.upgrade().ok_or(Refused::Closed)?;
    match write {
        Write::Subscribe { consumer, from } => match store.feed_subscribe(&consumer, from) {
            Ok(subscribed) => {
                if subscribed.revived {
                    protocol::sweep::revived(name, "", &consumer);
                }
                Ok(json!({ "consumer": consumer, "position": subscribed.position.repr() }))
            }
            Err(ZoeError::FeedPacked { watermark, .. }) => {
                let first = store.txn_rows().next().transpose()?.map(|row| row.tid);
                Err(Refused::Packed(first, watermark))
            }
            Err(error) => Err(error.into()),
        },
        Write::Acknowledge { consumer, tid } => {
            let position = store.feed_acknowledge(&consumer, tid)?;
            Ok(json!({ "consumer": consumer, "position": position.repr() }))
        }
        Write::Unsubscribe { consumer } => {
            let removed = store.feed_unsubscribe(&consumer)?;
            Ok(json!({ "consumer": consumer, "removed": removed }))
        }
    }
}

/// Return the JSON body of the list of the consumers of `store`: each
/// consumer of the feed and of each topic, with its position, its state,
/// what it has not passed (up to `zoe_core::BEHIND_LIMIT`) and the tid of
/// the oldest of it.
fn consumer_list(store: &Weak<Store>) -> Result<Json, Refused> {
    let store = store.upgrade().ok_or(Refused::Closed)?;
    let consumers: Vec<Json> = store
        .outbox_consumers()?
        .into_iter()
        .map(|consumer| {
            json!({
                "topic": consumer.topic,
                "consumer": consumer.name,
                "position": consumer.position.repr(),
                "state": match consumer.state {
                    ConsumerState::Live => "live",
                    ConsumerState::Dropped => "dropped",
                },
                "behind": consumer.behind,
                "oldest": consumer.oldest.map(Tid::repr),
            })
        })
        .collect();
    Ok(json!({ "consumers": consumers }))
}

/// Return the reply of a call on the consumers of the storage `name` that
/// failed with `refused`.
fn consumer_refusal(name: &str, refused: Refused) -> Reply {
    let refuse = |status, error, message: &str| feed::refusal(status, error, message, Json::Null);
    match refused {
        Refused::Closed => refuse(Status::Unavailable, "stopping", "the store closed"),
        Refused::Packed(first, watermark) => feed::refusal(
            Status::Gone,
            "packed",
            "a pack removed the transaction of from: start from first, or from 0x00",
            json!({ "first": first.map(Tid::repr), "watermark": watermark.repr() }),
        ),
        Refused::Store(error @ ZoeError::InvalidOutbox(_)) => {
            refuse(Status::BadRequest, "bad_request", &error.to_string())
        }
        Refused::Store(error @ ZoeError::UnknownConsumer { .. }) => {
            refuse(Status::NotFound, "unknown_consumer", &error.to_string())
        }
        Refused::Store(error @ ZoeError::ConsumerDropped { .. }) => {
            refuse(Status::Gone, "consumer_dropped", &error.to_string())
        }
        Refused::Store(ZoeError::ReadOnly) => {
            refuse(Status::Conflict, "read_only", "the storage is read-only")
        }
        Refused::Store(error) => {
            tracing::warn!(storage = name, "a call on the consumers failed: {error}");
            let message = format!("the storage {name}: {error}");
            refuse(Status::Unavailable, "unavailable", &message)
        }
    }
}

/// Return the state of the drained storage `name`, with the report of its
/// drain.
fn drained(name: &str, report: &Report) -> Json {
    json!({
        "storage": name,
        "state": "drained",
        "connections_closed": report.connections_closed,
        "transactions_finished": report.transactions_finished,
        "transactions_aborted": report.transactions_aborted,
        "last_tid": report.last_tid.repr(),
    })
}

/// Return the reply of a probe to the request head `head`.
fn respond(health: &Health, head: &[u8]) -> Reply {
    let Some((method, target)) = request_line(head) else {
        return Reply::text(Status::BadRequest, "bad request\n");
    };
    let query = target.split_once('?').map_or("", |(_, query)| query);
    let reply = match path_of(target) {
        "/healthz" => health.live(),
        // A name that the probe does not know changes nothing.
        "/readyz" => health.ready(query.split('&').any(|part| part == "standby=ok")),
        "/metrics" => health.metrics(),
        // Each new probe of the admin port goes here. A call of ADR 0062,
        // section 12, goes to `call`.
        _ => return Reply::text(Status::NotFound, "not found\n"),
    };
    match method {
        "GET" | "HEAD" => reply,
        _ => Reply {
            headers: "Allow: GET, HEAD\r\n",
            ..Reply::text(Status::MethodNotAllowed, "method not allowed\n")
        },
    }
}

/// Tell if the request head `head` asks for `HEAD`. Then the reply has no
/// body, whatever its status.
fn head_only(head: &[u8]) -> bool {
    head.starts_with(b"HEAD ")
}

/// What the bytes of a request head show.
#[derive(Debug, PartialEq, Eq)]
enum Scan {
    /// The head ends at this length, with its empty line.
    End(usize),
    /// The head is longer than `MAX_HEAD`.
    TooLarge,
    /// The head needs more bytes.
    More,
}

/// Look for the end of the head in `head`, from `from` on. The bytes
/// before `from` were searched already. A head ends with an empty line:
/// `\r\n\r\n`, or `\n\n`, which some clients send. Only the first
/// `MAX_HEAD` bytes count.
fn scan(head: &[u8], from: usize) -> Scan {
    let limit = head.len().min(MAX_HEAD);
    // A line end of 3 bytes can start in the bytes searched already.
    let start = from.saturating_sub(3).min(limit);
    let searched = &head[..limit];
    for n in start..limit {
        if searched[n] != b'\n' {
            continue;
        }
        match searched.get(n + 1..) {
            Some([b'\n', ..]) => return Scan::End(n + 2),
            Some([b'\r', b'\n', ..]) => return Scan::End(n + 3),
            _ => {}
        }
    }
    if head.len() >= MAX_HEAD {
        Scan::TooLarge
    } else {
        Scan::More
    }
}

/// Serve the admin port on `listener` until the runtime stops. After an
/// accept that fails, the loop waits (`AcceptFailures`).
pub(crate) async fn serve(listener: TcpListener, health: Arc<Health>) {
    health.listens(&listener);
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut failures = AcceptFailures::new("admin");
    let runtime: Arc<dyn Runtime> = Arc::new(Tokio);
    loop {
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            return;
        };
        match listener.accept().await {
            Ok((stream, peer)) => {
                failures.passed();
                tokio::spawn(connection(
                    stream,
                    peer.to_string(),
                    Arc::clone(&health),
                    Arc::clone(&runtime),
                    Some(permit),
                ));
            }
            Err(error) => failures.failed(&error).await,
        }
    }
}

/// Serve one connection of the admin port on `stream`, from the client
/// `peer`. Read one request head within `READ_TIMEOUT`, then send the
/// reply and close, run an admin call and send its reply, or serve a
/// stream of the feed. `place` is the place of the connection among
/// `MAX_CONNECTIONS`, which a stream gives back when it starts, and a
/// call after its reply.
pub(crate) async fn connection<S>(
    mut stream: S,
    peer: String,
    health: Arc<Health>,
    runtime: Arc<dyn Runtime>,
    place: Option<OwnedSemaphorePermit>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let ask = tokio::select! {
        biased;
        ask = answer(&mut stream, &health) => ask,
        () = runtime.sleep(READ_TIMEOUT) => None,
    };
    match ask {
        Some(Ask::Feed(query)) => {
            drop(place);
            let feeds = read(&health.feeds).clone();
            feed::serve(stream, peer, query, feeds, runtime).await;
        }
        Some(Ask::Call(call)) => {
            // A drain waits without a bound of time. The write of its small
            // reply has the bound of a read.
            let reply = run(&health, call, &*runtime).await;
            tokio::select! {
                biased;
                () = send(&mut stream, &reply, false) => {}
                () = runtime.sleep(READ_TIMEOUT) => {}
            }
            drop(place);
        }
        None => drop(place),
    }
}

/// Send `reply` on `stream`, without its body when `head_only` is true,
/// and close the side of the server.
async fn send<S>(stream: &mut S, reply: &Reply, head_only: bool)
where
    S: AsyncWrite + Unpin,
{
    if stream.write_all(&reply.bytes(head_only)).await.is_ok() {
        let _ = stream.shutdown().await;
    }
}

/// Read one request head from `stream`. Send the reply and close, or
/// return the query of a stream of the feed or an admin call.
async fn answer<S>(stream: &mut S, health: &Health) -> Option<Ask>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut head = Vec::with_capacity(1024);
    let mut buffer = [0; 1024];
    let reply = loop {
        let from = head.len();
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => head.extend_from_slice(&buffer[..n]),
        }
        match scan(&head, from) {
            Scan::End(end) => match route(health, &head[..end], head.len() > end) {
                Answer::Reply(reply) => break reply,
                Answer::Call(call @ Call::Promote { .. }) => return Some(Ask::Call(call)),
                Answer::Feed(query) => match health.refusal_of_a_role() {
                    Some(refusal) => break refusal,
                    None => return Some(Ask::Feed(query)),
                },
                Answer::Call(call) => match health.refusal_of_a_role() {
                    Some(refusal) => break refusal,
                    None => return Some(Ask::Call(call)),
                },
            },
            Scan::TooLarge => break Reply::text(Status::HeadTooLarge, "request head too large\n"),
            Scan::More => {}
        }
    };
    send(stream, &reply, head_only(&head)).await;
    None
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpStream;

    use super::*;

    fn health(locks: &[bool]) -> (watch::Sender<bool>, Arc<Health>) {
        let (stop, stopping) = watch::channel(false);
        let health = Health::new(stopping);
        health.opened(
            locks
                .iter()
                .enumerate()
                .map(|(n, &no_stale_locks)| StoreHealth {
                    name: format!("s{n}"),
                    no_stale_locks,
                })
                .collect(),
        );
        (stop, health)
    }

    fn get(health: &Health, path: &str) -> Reply {
        let head = format!("GET {path} HTTP/1.1\r\nHost: zoe\r\n\r\n");
        respond(health, head.as_bytes())
    }

    fn code(reply: &Reply) -> u16 {
        reply.status.line().0
    }

    #[test]
    fn a_server_whose_stores_are_not_open_is_neither_healthy_nor_ready() {
        let (_stop, stopping) = watch::channel(false);
        let health = Health::new(stopping);
        assert_eq!(code(&get(&health, "/healthz")), 503);
        assert_eq!(code(&get(&health, "/readyz")), 503);
        assert_eq!(get(&health, "/readyz").body, "starting\n");
    }

    #[test]
    fn a_server_that_does_not_lead_is_healthy_and_not_ready_and_says_why() {
        let (stop, stopping) = watch::channel(false);
        let health = Health::new(stopping);
        health.shows(1, "b", Shown::Stopped("two leaders".to_owned()));
        health.shows(0, "a", Shown::Standby);
        let lines = "a: standby\nb: stopped: two leaders\n";
        assert_eq!(get(&health, "/healthz"), Reply::text(Status::Ok, lines));
        let ready = get(&health, "/readyz");
        assert_eq!(ready, Reply::text(Status::Unavailable, lines));
        assert_eq!(code(&get(&health, "/metrics")), 200);
        health.shows(1, "b", Shown::Waiting("no peer".to_owned()));
        assert!(
            get(&health, "/readyz")
                .body
                .ends_with("b: waiting: no peer\n")
        );
        let refusal = health.refusal_of_a_role().unwrap();
        assert!(
            refusal.body.contains("\"error\":\"standby\""),
            "{}",
            refusal.body
        );

        // The server takes the lead, and its ports open later.
        health.leads();
        assert_eq!(get(&health, "/readyz").body, "starting\n");
        assert_eq!(health.refusal_of_a_role(), None);
        // Its stores are open, so a probe does not end it meanwhile.
        assert_eq!(
            get(&health, "/healthz"),
            Reply::text(Status::Ok, "starting\n")
        );
        health.opened(vec![StoreHealth {
            name: "a".to_owned(),
            no_stale_locks: true,
        }]);
        assert_eq!(get(&health, "/readyz").body, "a: ready\n");
        health.shows(0, "a", Shown::Closed("no Lease".to_owned()));
        let closed = "a: closed: no Lease\n";
        assert_eq!(get(&health, "/healthz"), Reply::text(Status::Ok, closed));
        assert_eq!(
            get(&health, "/readyz"),
            Reply::text(Status::Unavailable, closed)
        );
        health.shows(0, "a", Shown::Standby);
        assert_eq!(get(&health, "/healthz").body, "a: standby\n");
        // Nothing says that this standby can take the lead.
        assert_eq!(code(&get(&health, "/readyz?standby=ok")), 503);
        stop.send(true).unwrap();
        assert_eq!(get(&health, "/readyz").body, "stopping\n");
    }

    #[test]
    fn a_promotion_takes_the_word_of_a_person_about_the_leader() {
        let (_stop, health) = health(&[true]);
        let call = |head: &str| parsed(&health, head, false);
        let promote = |leader_is_stopped| Ok(Call::Promote { leader_is_stopped });
        assert_eq!(call("POST /admin/promote HTTP/1.1\r\n\r\n"), promote(false));
        assert_eq!(
            call("POST /admin/promote?leader-is-stopped=yes HTTP/1.1\r\n\r\n"),
            promote(true)
        );
        for bad in ["leader-is-stopped=maybe", "storage=1"] {
            let head = format!("POST /admin/promote?{bad} HTTP/1.1\r\n\r\n");
            assert_eq!(call(&head).unwrap_err().0, 400, "{bad}");
        }
        let head = "GET /admin/promote HTTP/1.1\r\n\r\n";
        assert_eq!(call(head).unwrap_err().0, 405);
    }

    #[test]
    fn open_stores_are_healthy_and_ready_and_each_has_a_line() {
        let (_stop, health) = health(&[true, true]);
        let live = get(&health, "/healthz");
        assert_eq!(
            (code(&live), live.body.as_str()),
            (200, "s0: open\ns1: open\n")
        );
        let ready = get(&health, "/readyz?verbose");
        assert_eq!(
            (code(&ready), ready.body.as_str()),
            (200, "s0: ready\ns1: ready\n")
        );
    }

    #[test]
    fn a_store_with_lock_entries_at_the_open_is_not_ready() {
        let (_stop, health) = health(&[true, false]);
        assert_eq!(code(&get(&health, "/healthz")), 200);
        let ready = get(&health, "/readyz");
        assert_eq!(code(&ready), 503);
        assert!(ready.body.contains("s1: not ready"), "{}", ready.body);
    }

    #[test]
    fn a_stop_makes_the_server_not_ready_and_keeps_it_healthy() {
        let (stop, health) = health(&[true]);
        stop.send_replace(true);
        assert_eq!(code(&get(&health, "/healthz")), 200);
        let ready = get(&health, "/readyz");
        assert_eq!((code(&ready), ready.body.as_str()), (503, "stopping\n"));
    }

    #[test]
    fn metrics_come_in_the_text_format_once_the_stores_are_open() {
        let (_stop, stopping) = watch::channel(false);
        let health = Health::new(stopping);
        let starting = get(&health, "/metrics");
        assert_eq!((code(&starting), starting.content_type), (503, TEXT));

        let dir = std::env::temp_dir().join(format!("zoe-admin-metrics-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(zoe_core::Store::open(&dir).unwrap());
        let storage =
            crate::protocol::NamedStorage::new("1", &dir, store, crate::protocol::Queues::DEFAULT);
        health.measured(vec![storage.exported()]);
        drop(storage);
        // The admin port holds no store: the store closed.
        drop(zoe_core::Store::open(&dir).unwrap());
        let reply = get(&health, "/metrics");
        assert_eq!(code(&reply), 200);
        assert_eq!(reply.content_type, metrics::CONTENT_TYPE);
        assert!(
            reply.body.contains("zoe_loads_total{storage=\"1\"} 0\n"),
            "{}",
            reply.body
        );
        let head = respond(&health, b"HEAD /metrics HTTP/1.1\r\n\r\n").bytes(true);
        assert!(String::from_utf8(head).unwrap().ends_with("\r\n\r\n"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn other_paths_methods_and_bad_requests() {
        let (_stop, health) = health(&[true]);
        assert_eq!(code(&get(&health, "/")), 404);
        assert_eq!(code(&get(&health, "/metrics/")), 404);
        assert_eq!(code(&get(&health, "/healthz/")), 404);
        let reply = respond(&health, b"POST /readyz HTTP/1.1\r\n\r\n");
        assert_eq!(code(&reply), 405);
        assert!(
            String::from_utf8(reply.bytes(false))
                .unwrap()
                .contains("\r\nAllow: GET, HEAD\r\n")
        );
        for head in [
            &b"\r\n\r\n"[..],
            b"GET /readyz\r\n\r\n",
            b"GET /readyz HTTP/2.0\r\n\r\n",
            b"M5\r\n\r\n",
            b"\xff\xfe /readyz HTTP/1.1\r\n\r\n",
        ] {
            assert_eq!(code(&respond(&health, head)), 400, "{head:?}");
        }
    }

    #[test]
    fn a_request_for_the_feed_is_a_query_or_a_json_refusal() {
        let (_stop, health) = health(&[true]);
        let head = b"GET /feed?storage=1&from=0x00 HTTP/1.1\r\nHost: zoe\r\n\r\n";
        match route(&health, head, false) {
            Answer::Feed(query) => assert_eq!(query.storage, "1"),
            other => panic!("{other:?}"),
        }
        let refused = |head: &[u8], more| match route(&health, head, more) {
            Answer::Reply(reply) => reply,
            other => panic!("{other:?}"),
        };
        let reply = refused(head, true);
        assert_eq!(
            (code(&reply), reply.content_type),
            (400, "application/json")
        );
        let reply = refused(b"POST /feed?storage=1&from=0x00 HTTP/1.1\r\n\r\n", false);
        assert_eq!((code(&reply), reply.headers), (405, "Allow: GET\r\n"));
        let reply = refused(b"GET /feed?storage=1 HTTP/1.1\r\n\r\n", false);
        assert_eq!(code(&reply), 400);
        // A path that only starts with /feed is another path.
        assert_eq!(code(&refused(b"GET /feeds HTTP/1.1\r\n\r\n", false)), 404);
    }

    /// Return the call of the request `head`, or the code and the body of
    /// its refusal.
    fn parsed(health: &Health, head: &str, more: bool) -> Result<Call, (u16, String)> {
        match route(health, head.as_bytes(), more) {
            Answer::Call(call) => Ok(call),
            Answer::Reply(reply) => Err((code(&reply), reply.body)),
            Answer::Feed(query) => panic!("{query:?}"),
        }
    }

    #[test]
    fn a_call_of_the_admin_port_reads_its_parameters_from_the_query() {
        let (_stop, health) = health(&[true]);
        let call = |head: &str| parsed(&health, head, false);
        assert_eq!(
            call("POST /admin/drain HTTP/1.1\r\n\r\n"),
            Ok(Call::Drain {
                storage: None,
                timeout: None
            })
        );
        assert_eq!(
            call("POST /admin/drain?storage=a%20b&timeout=0 HTTP/1.1\r\nContent-Length: 0\r\n\r\n"),
            Ok(Call::Drain {
                storage: Some("a b".to_owned()),
                timeout: Some(Duration::ZERO)
            })
        );
        assert_eq!(
            call("POST /admin/resume?storage=1 HTTP/1.1\r\n\r\n"),
            Ok(Call::Resume {
                storage: Some("1".to_owned())
            })
        );
        for head in [
            "POST /admin/drain?storage=1&storage=2 HTTP/1.1\r\n\r\n",
            "POST /admin/drain?store=1 HTTP/1.1\r\n\r\n",
            "POST /admin/drain?storage HTTP/1.1\r\n\r\n",
            "POST /admin/drain?storage= HTTP/1.1\r\n\r\n",
            "POST /admin/drain?timeout=soon HTTP/1.1\r\n\r\n",
            "POST /admin/drain?timeout=-1 HTTP/1.1\r\n\r\n",
            "POST /admin/drain?timeout=5s HTTP/1.1\r\n\r\n",
            "POST /admin/resume?timeout=5 HTTP/1.1\r\n\r\n",
            "POST /admin/drain HTTP/1.1\r\nContent-Length: 2\r\n\r\n",
            "POST /admin/drain HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n",
        ] {
            let (status, body) = call(head).unwrap_err();
            assert_eq!(status, 400, "{head:?}");
            assert!(
                body.contains("\"error\":\"bad_request\""),
                "{head:?}: {body}"
            );
        }
        let (status, body) =
            parsed(&health, "POST /admin/drain HTTP/1.1\r\n\r\n", true).unwrap_err();
        assert_eq!(status, 400, "{body}");
        assert_eq!(
            call("POST /admin/pack HTTP/1.1\r\n\r\n").unwrap_err().0,
            404
        );
        assert_eq!(call("POST /admin/ HTTP/1.1\r\n\r\n").unwrap_err().0, 404);
        let reply = match route(&health, b"GET /admin/resume HTTP/1.1\r\n\r\n", false) {
            Answer::Reply(reply) => reply,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            (code(&reply), reply.headers, reply.content_type),
            (405, "Allow: POST\r\n", "application/json")
        );
    }

    #[test]
    fn a_call_on_the_consumers_needs_its_storage_and_its_consumer() {
        let (_stop, health) = health(&[true]);
        let call = |head: &str| parsed(&health, head, false);
        let consumers = |storage: &str, act| {
            Ok(Call::Consumers {
                storage: storage.to_owned(),
                act,
            })
        };
        assert_eq!(
            call("POST /admin/subscribe?storage=1&consumer=mirror HTTP/1.1\r\n\r\n"),
            consumers(
                "1",
                Act::Write(Write::Subscribe {
                    consumer: "mirror".to_owned(),
                    from: None
                })
            )
        );
        assert_eq!(
            call("POST /admin/subscribe?storage=1&consumer=a+b&from=0x0f HTTP/1.1\r\n\r\n"),
            consumers(
                "1",
                Act::Write(Write::Subscribe {
                    consumer: "a b".to_owned(),
                    from: Some(Tid(15))
                })
            )
        );
        assert_eq!(
            call("POST /admin/acknowledge?storage=1&consumer=m&tid=0x10 HTTP/1.1\r\n\r\n"),
            consumers(
                "1",
                Act::Write(Write::Acknowledge {
                    consumer: "m".to_owned(),
                    tid: Tid(16)
                })
            )
        );
        assert_eq!(
            call("POST /admin/unsubscribe?storage=1&consumer=m HTTP/1.1\r\n\r\n"),
            consumers(
                "1",
                Act::Write(Write::Unsubscribe {
                    consumer: "m".to_owned()
                })
            )
        );
        assert_eq!(
            call("GET /admin/consumers?storage=1 HTTP/1.1\r\n\r\n"),
            consumers("1", Act::List)
        );
        for head in [
            "POST /admin/subscribe?consumer=m HTTP/1.1\r\n\r\n",
            "POST /admin/subscribe?storage=1 HTTP/1.1\r\n\r\n",
            "POST /admin/subscribe?storage=1&consumer= HTTP/1.1\r\n\r\n",
            "POST /admin/subscribe?storage=1&consumer=m&from=12 HTTP/1.1\r\n\r\n",
            "POST /admin/subscribe?storage=1&consumer=m&tid=0x01 HTTP/1.1\r\n\r\n",
            "POST /admin/acknowledge?storage=1&consumer=m HTTP/1.1\r\n\r\n",
            "POST /admin/acknowledge?storage=1&consumer=m&tid=0x HTTP/1.1\r\n\r\n",
            "POST /admin/unsubscribe?storage=1&consumer=m&from=0x01 HTTP/1.1\r\n\r\n",
            "GET /admin/consumers HTTP/1.1\r\n\r\n",
            "GET /admin/consumers?storage=1&consumer=m HTTP/1.1\r\n\r\n",
        ] {
            let (status, body) = call(head).unwrap_err();
            assert_eq!(status, 400, "{head:?}");
            assert!(
                body.contains("\"error\":\"bad_request\""),
                "{head:?}: {body}"
            );
        }
        for (head, allow) in [
            (
                "GET /admin/subscribe?storage=1&consumer=m HTTP/1.1\r\n\r\n",
                "Allow: POST\r\n",
            ),
            (
                "POST /admin/consumers?storage=1 HTTP/1.1\r\n\r\n",
                "Allow: GET\r\n",
            ),
        ] {
            let reply = match route(&health, head.as_bytes(), false) {
                Answer::Reply(reply) => reply,
                other => panic!("{other:?}"),
            };
            assert_eq!((code(&reply), reply.headers), (405, allow), "{head:?}");
        }
    }

    #[test]
    fn a_host_is_a_loopback_name_in_any_case_with_or_without_a_port() {
        for host in [
            "localhost",
            "LOCALHOST:8101",
            "localhost:",
            "127.0.0.1",
            "127.255.0.9:80",
            "[::1]",
            "[::1]:8101",
            // `zoe admin --admin ::1:8101` sends this one.
            "::1:8101",
            "[::ffff:127.0.0.1]:8101",
            // Loupe sends this one.
            "zoe",
        ] {
            assert!(is_loopback_host(host), "{host}");
        }
        for host in [
            "",
            ":8101",
            "zoe:8101",
            "zoe.example.org",
            "localhost.example.org:8101",
            "localhost:80:80",
            "localhost@example.org",
            "example.org:127.0.0.1",
            "0.0.0.0:8101",
            "10.0.0.1",
            "[::2]:8101",
            "127.0.0.1.example.org",
        ] {
            assert!(!is_loopback_host(host), "{host}");
        }
    }

    #[test]
    fn a_request_of_a_web_page_is_forbidden() {
        let status = |health: &Health, request: &str, headers: &str| {
            let head = format!("{request} HTTP/1.1\r\n{headers}\r\n");
            match route(health, head.as_bytes(), false) {
                Answer::Reply(reply) => code(&reply),
                Answer::Feed(_) | Answer::Call(_) => 0,
            }
        };
        let calls = [
            "POST /admin/drain",
            "GET /admin/clients?storage=1",
            "GET /feed?storage=1&from=0x00",
        ];
        let page = "Host: example.org:8101\r\n";
        // An address that is not loopback checks the `Origin` of the calls
        // and of the feed only.
        let (_stop, other) = health(&[true]);
        // A loopback address also checks the `Host` of every path.
        let (_stop, loopback) = health(&[true]);
        loopback.loopback.set(true).unwrap();
        for request in calls {
            for health in [&other, &loopback] {
                assert_eq!(status(health, request, ""), 0, "{request}");
                for origin in ["Origin: http://example.org\r\n", "origin: null\r\n"] {
                    assert_eq!(status(health, request, origin), 403, "{request}");
                }
            }
            assert_eq!(status(&other, request, page), 0, "{request}");
            assert_eq!(status(&loopback, request, page), 403, "{request}");
        }
        for request in ["GET /healthz", "HEAD /readyz"] {
            let origin = "Host: localhost\r\nOrigin: http://example.org\r\n";
            assert_eq!(status(&other, request, page), 200, "{request}");
            assert_eq!(status(&loopback, request, origin), 200, "{request}");
            assert_eq!(status(&loopback, request, page), 403, "{request}");
        }
        // The path of the call does not count.
        assert_eq!(
            status(&other, "GET /admin/none", "Origin: http://example.org\r\n"),
            403
        );
    }

    #[test]
    fn a_storage_in_maintenance_mode_is_not_ready_and_the_others_are() {
        let dir = std::env::temp_dir().join(format!("zoe-admin-drain-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (_stop, health) = health(&[true, true]);
        let storages: Vec<_> = ["s0", "s1"]
            .into_iter()
            .map(|name| {
                let store = Arc::new(zoe_core::Store::open(dir.join(name)).unwrap());
                crate::protocol::NamedStorage::new(
                    name,
                    &dir.join(name),
                    store,
                    crate::protocol::Queues::DEFAULT,
                )
            })
            .collect();
        health.calls(Calls {
            storages: storages.iter().map(|storage| storage.exported()).collect(),
            pool: Pool::new(std::num::NonZeroUsize::MIN),
            timeout: Duration::from_secs(1),
        });
        let calls = read(&health.calls).clone().unwrap();
        let maintenance = &calls.storages[1].maintenance;
        let drain = maintenance.enter(Duration::ZERO, Duration::ZERO);
        assert_eq!(drain.report(), None);
        let ready = get(&health, "/readyz");
        assert_eq!(
            (code(&ready), ready.body.as_str()),
            (503, "s0: ready\ns1: draining\n")
        );
        let resumed = resume(&[&calls.storages[1]]);
        let (status, body) = match resumed {
            Err(reply) => (code(&reply), reply.body),
            Ok(states) => panic!("{states:?}"),
        };
        assert_eq!(status, 409);
        assert!(body.contains("\"error\":\"conflict\""), "{body}");
        drop(storages);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_head_reply_has_the_length_of_the_body_and_no_body_whatever_its_status() {
        let (stop, health) = health(&[true]);
        let cases: [(&[u8], u16); 4] = [
            (b"HEAD /readyz HTTP/1.1\r\n\r\n", 200),
            (b"HEAD /nothing HTTP/1.1\r\n\r\n", 404),
            (b"HEAD /readyz HTTP/2.0\r\n\r\n", 400),
            (b"HEAD /readyz HTTP/1.1\r\n\r\n", 503),
        ];
        for (n, (head, status)) in cases.into_iter().enumerate() {
            if n == 3 {
                stop.send_replace(true);
            }
            assert!(head_only(head));
            let reply = respond(&health, head);
            assert_eq!(code(&reply), status);
            let text = String::from_utf8(reply.bytes(head_only(head))).unwrap();
            let length = format!("\r\nContent-Length: {}\r\n", reply.body.len());
            assert!(!reply.body.is_empty() && text.contains(&length), "{text}");
            assert!(text.ends_with("\r\n\r\n"), "{text}");
        }
        assert!(!head_only(b"GET /readyz HTTP/1.1\r\n\r\n"));
        let large = Reply::text(Status::HeadTooLarge, "request head too large\n");
        assert!(
            String::from_utf8(large.bytes(true))
                .unwrap()
                .ends_with("\r\n\r\n")
        );
    }

    #[test]
    fn a_head_ends_with_an_empty_line_of_either_form() {
        assert_eq!(
            scan(b"GET / HTTP/1.1\r\nHost: zoe\r\n\r\n", 0),
            Scan::End(29)
        );
        assert_eq!(scan(b"GET / HTTP/1.1\nHost: zoe\n\n", 0), Scan::End(26));
        assert_eq!(scan(b"GET / HTTP/1.1\r\nHost: zoe\r\n", 0), Scan::More);
        // The end arrives in two reads: the search looks back 3 bytes.
        assert_eq!(scan(b"GET / HTTP/1.1\r\n\r\n", 15), Scan::End(18));
        assert_eq!(scan(b"GET / HTTP/1.1\n\n", 15), Scan::End(16));
        let reply = respond(&health(&[true]).1, b"GET /readyz HTTP/1.1\nHost: zoe\n\n");
        assert_eq!(code(&reply), 200);
    }

    #[test]
    fn the_head_limit_is_exact_also_in_one_read() {
        let head = |len: usize| {
            let mut head = b"GET /readyz HTTP/1.1\r\nX: ".to_vec();
            head.resize(len - 4, b'a');
            head.extend_from_slice(b"\r\n\r\n");
            head
        };
        assert_eq!(scan(&head(MAX_HEAD), 0), Scan::End(MAX_HEAD));
        assert_eq!(scan(&head(MAX_HEAD + 1), 0), Scan::TooLarge);
        assert_eq!(scan(&head(MAX_HEAD + 100), 0), Scan::TooLarge);
        assert_eq!(scan(&[b'a'; MAX_HEAD - 1], 0), Scan::More);
        assert_eq!(scan(&[b'a'; MAX_HEAD], 0), Scan::TooLarge);
    }

    #[test]
    fn the_port_answers_one_request_and_closes() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (_stop, health) = health(&[true]);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(serve(listener, health));
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream
                .write_all(b"GET /readyz HTTP/1.1\r\nHost: zoe\r\n\r\n")
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
            assert!(response.ends_with("\r\n\r\ns0: ready\n"), "{response}");

            // A head of the bound without its end gets 431.
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(&[b'a'; MAX_HEAD]).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with("HTTP/1.1 431 "), "{response}");
        });
    }
}
