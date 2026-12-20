//! The endpoint provider (ADR 0072, sections 2 and 3): a server that speaks
//! the common JSON embeddings API.
//!
//! ```text
//! POST <embed-endpoint>
//! {"model": "<embed-request-model>", "input": ["...", "..."], "encoding_format": "float"}
//!
//! 200
//! {"data": [{"index": 0, "embedding": [0.01, ...]}, ...]}
//! ```
//!
//! The client is blocking and has no async runtime. A text goes only to
//! the host of the URL: the client follows no redirect, uses no proxy, and
//! resolves `localhost` only to `127.0.0.1` and `::1`. A host that is not a
//! loopback address is remote: it needs `embed-remote` and `https`. A
//! reason of an error names a status, a kind of failure and a count of
//! bytes. It never quotes a text, an answer, a header or the token.

use std::fmt;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use serde::Deserialize;
use ureq::Agent;
use ureq::config::Config;
use ureq::http::Uri;
use ureq::tls::{Certificate, PemItem, RootCerts, TlsConfig, TlsProvider};
use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::{DefaultConnector, NextTimeout};

use crate::metrics::Counters;
use crate::provider::{EmbedError, Outcome, Provider, Refusal, Role, Stop, normalise};
use crate::settings::Refused;

/// The default of `embed-batch` for an endpoint.
pub const BATCH: usize = 32;
/// The default of `embed-request-bytes`: 1 MiB.
pub const REQUEST_BYTES: usize = 1 << 20;
/// The default of `embed-concurrency`.
pub const CONCURRENCY: usize = 4;
/// The default of `embed-timeout`.
pub const TIMEOUT: Duration = Duration::from_secs(30);
/// The default of `embed-retries`.
pub const RETRIES: u32 = 3;
/// The wait before the first retry. Each next wait is twice as long.
pub const BACKOFF: Duration = Duration::from_millis(500);
/// The text that tells a provider that refuses every text from one that
/// refuses some texts.
pub const PROBE: &str = "zoe";

/// The longest connect.
const CONNECT: Duration = Duration::from_secs(10);
/// The most bytes of an answer.
const ANSWER_BYTES: u64 = 16 << 20;
/// The most addresses of a name that the resolver keeps.
const ADDRESSES: usize = 16;
/// The longest wait between two reads of the stop flag.
const POLL: Duration = Duration::from_millis(10);

/// The settings of an endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EndpointConfig {
    /// The model id that the endpoint answers for.
    pub model: String,
    /// The URL of the embeddings route, such as
    /// `http://127.0.0.1:8080/v1/embeddings`.
    pub url: String,
    /// The value of `model` in each request. `None` sends the model id.
    pub request_model: Option<String>,
    /// A file of one line: the bearer token.
    pub token_file: Option<PathBuf>,
    /// The opt-in of a host that is not a loopback address.
    pub remote: bool,
    /// A PEM file of the certificates that sign the certificate of an
    /// `https` endpoint. `None` takes those of the system.
    pub tls_ca: Option<PathBuf>,
    /// The most texts of one request.
    pub batch: usize,
    /// The most bytes of the body of one request.
    pub request_bytes: usize,
    /// The most requests at once, for all the callers together.
    pub concurrency: usize,
    /// The longest time of one request, from the connect to the last byte
    /// of the answer.
    pub timeout: Duration,
    /// The retries of a request of a passage.
    pub retries: u32,
    /// The wait before the first retry.
    pub backoff: Duration,
    /// The text before each query.
    pub query_prefix: String,
    /// The text before each passage.
    pub passage_prefix: String,
    /// The dimension that each answer must have. `None` takes the
    /// dimension of the first answer.
    pub dimension: Option<usize>,
}

impl EndpointConfig {
    /// The defaults, for the model id `model` and the URL `url`.
    pub fn new(model: &str, url: &str) -> Self {
        Self {
            model: model.into(),
            url: url.into(),
            request_model: None,
            token_file: None,
            remote: false,
            tls_ca: None,
            batch: BATCH,
            request_bytes: REQUEST_BYTES,
            concurrency: CONCURRENCY,
            timeout: TIMEOUT,
            retries: RETRIES,
            backoff: BACKOFF,
            query_prefix: String::new(),
            passage_prefix: String::new(),
            dimension: None,
        }
    }
}

/// Tell if `host`, as a URL gives it, is a loopback address: `localhost`
/// in any case, or a literal address of `127.0.0.0/8`, `::1` or
/// `::ffff:127.0.0.0/104`. The rule reads the host as written. It resolves
/// no name.
pub fn is_loopback(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => ip.is_loopback(),
        Ok(IpAddr::V6(ip)) => {
            ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
        Err(_) => false,
    }
}

/// Where an endpoint sends its texts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Target {
    /// The host as the URL gives it.
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) https: bool,
    /// True when the host is not a loopback address.
    pub(crate) remote: bool,
}

/// Check the URL `url` of `embed-endpoint` and the rule of a remote host.
/// It reads no file and resolves no name.
pub(crate) fn target(url: &str, opt_in: bool) -> Result<Target, Refused> {
    let not_url = || Refused::Key("embed-endpoint: not an http or https URL".into());
    let uri: Uri = url.parse().map_err(|_| not_url())?;
    let https = match uri.scheme_str() {
        Some("http") => false,
        Some("https") => true,
        _ => return Err(not_url()),
    };
    let authority = uri.authority().ok_or_else(not_url)?;
    if authority.as_str().contains('@') {
        return Err(Refused::Key(
            "embed-endpoint: a URL with a user or a password is refused: give the token \
             with embed-token-file"
                .into(),
        ));
    }
    let host = authority.host().to_owned();
    if host.is_empty() {
        return Err(not_url());
    }
    let port = authority.port_u16().unwrap_or(if https { 443 } else { 80 });
    let remote = !is_loopback(&host);
    if remote && !opt_in {
        return Err(Refused::Remote(format!(
            "embed-endpoint: the host {host} is not a loopback address: set embed-remote \
             to send texts to it"
        )));
    }
    if remote && !https {
        return Err(Refused::Remote(format!(
            "embed-endpoint: the host {host} is remote, so it needs https, also with \
             embed-remote"
        )));
    }
    Ok(Target {
        host,
        port,
        https,
        remote,
    })
}

/// A token that no format writes.
struct Token(String);

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(..)")
    }
}

/// Read the token of `embed-token-file`: one line of visible ASCII.
fn token(path: &Path) -> Result<Token, Refused> {
    let refused =
        |what: &str| Refused::Open(format!("embed-token-file: {}: {what}", path.display()));
    let text = fs::read_to_string(path).map_err(|e| refused(&e.kind().to_string()))?;
    let text = text.strip_suffix('\n').unwrap_or(&text);
    let text = text.strip_suffix('\r').unwrap_or(text);
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(refused(
            "the file must hold one line with the token, in visible ASCII",
        ));
    }
    Ok(Token(text.to_owned()))
}

/// The TLS settings: the ring provider of rustls, and the certificates of
/// `embed-tls-ca`, else those of the system.
fn tls(tls_ca: Option<&Path>) -> Result<TlsConfig, Refused> {
    let roots: Vec<Certificate<'static>> = match tls_ca {
        Some(path) => {
            let refused =
                |what: String| Refused::Open(format!("embed-tls-ca: {}: {what}", path.display()));
            let pem = fs::read(path).map_err(|e| refused(e.kind().to_string()))?;
            let certs: Vec<_> = ureq::tls::parse_pem(&pem)
                .filter_map(|item| match item {
                    Ok(PemItem::Certificate(cert)) => Some(cert.to_owned()),
                    _ => None,
                })
                .collect();
            if certs.is_empty() {
                return Err(refused("no certificate".into()));
            }
            certs
        }
        None => {
            let certs: Vec<_> = rustls_native_certs::load_native_certs()
                .certs
                .into_iter()
                .map(|der| Certificate::from_der(der.as_ref()).to_owned())
                .collect();
            if certs.is_empty() {
                return Err(Refused::Open(
                    "embed-endpoint: an https endpoint needs certificates, and the system \
                     gives none: name them with embed-tls-ca"
                        .into(),
                ));
            }
            certs
        }
    };
    // The workspace keeps the ring provider of rustls.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    Ok(TlsConfig::builder()
        .provider(TlsProvider::Rustls)
        .root_certs(RootCerts::Specific(Arc::new(roots)))
        .unversioned_rustls_crypto_provider(Arc::new(provider))
        .build())
}

/// The resolver of the client. `localhost` connects only to `127.0.0.1`
/// and `::1`, never through `/etc/hosts` or DNS. A literal address is
/// itself. Another name resolves through the system, on the calling
/// thread: the resolver starts no thread.
#[derive(Debug)]
struct Resolve;

impl Resolver for Resolve {
    fn resolve(
        &self,
        uri: &Uri,
        _config: &Config,
        _timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, ureq::Error> {
        let authority = uri.authority().ok_or(ureq::Error::HostNotFound)?;
        let https = uri.scheme_str() == Some("https");
        let port = authority.port_u16().unwrap_or(if https { 443 } else { 80 });
        let host = authority
            .host()
            .trim_start_matches('[')
            .trim_end_matches(']');
        let mut found = self.empty();
        if host.eq_ignore_ascii_case("localhost") {
            found.push(SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
            found.push(SocketAddr::from((Ipv6Addr::LOCALHOST, port)));
        } else if let Ok(ip) = host.parse::<IpAddr>() {
            found.push(SocketAddr::new(ip, port));
        } else {
            let addrs = (host, port)
                .to_socket_addrs()
                .map_err(|_| ureq::Error::HostNotFound)?;
            for addr in addrs.take(ADDRESSES) {
                found.push(addr);
            }
        }
        if found.is_empty() {
            Err(ureq::Error::HostNotFound)
        } else {
            Ok(found)
        }
    }
}

/// The places of the requests in flight, for all the callers together.
struct Places {
    free: Mutex<usize>,
    freed: Condvar,
}

impl Places {
    /// Take a place, or return `None` when the stop comes first.
    fn take(&self, stop: &Stop) -> Option<Place<'_>> {
        let mut free = self.free.lock().unwrap_or_else(PoisonError::into_inner);
        while *free == 0 {
            if stop.is_stopped() {
                return None;
            }
            free = self
                .freed
                .wait_timeout(free, POLL)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        *free -= 1;
        Some(Place(self))
    }
}

/// A query in a call. Its drop ends it.
struct Query<'a>(&'a AtomicUsize);

impl<'a> Query<'a> {
    /// Enter a call, or return `None` when `most` queries are in a call.
    fn enter(count: &'a AtomicUsize, most: usize) -> Option<Query<'a>> {
        count
            .try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |n| {
                (n < most).then_some(n + 1)
            })
            .ok()
            .map(|_| Query(count))
    }
}

impl Drop for Query<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AtomicOrdering::AcqRel);
    }
}

/// A place in flight. Its drop gives it back.
struct Place<'a>(&'a Places);

impl Drop for Place<'_> {
    fn drop(&mut self) {
        *self.0.free.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        self.0.freed.notify_one();
    }
}

#[derive(Deserialize)]
struct Data {
    data: Vec<Item>,
}

#[derive(Deserialize)]
struct Item {
    index: usize,
    embedding: Vec<f32>,
}

/// What a request gave, after its retries.
enum Answer {
    /// One vector of unit length for each text, in order.
    Vectors(Vec<Vec<f32>>),
    /// The endpoint does not take the request: a 400, 413 or 422, a 500
    /// after the retries, or an answer that is not valid.
    NotTaken(String),
}

/// What one attempt gave.
enum Attempt {
    Done(Answer),
    /// A failure that a retry can mend, with the wait that the answer asks
    /// for. After the retries, `not_taken` makes it `Answer::NotTaken`,
    /// else `EmbedError::Unavailable`.
    Again {
        reason: String,
        after: Option<Duration>,
        not_taken: bool,
    },
    /// A failure that a retry does not mend.
    Final(EmbedError),
}

/// The endpoint provider.
pub struct Endpoint {
    config: EndpointConfig,
    target: Target,
    token: Option<Token>,
    agent: Agent,
    places: Places,
    /// The queries in a call: at most `embed-concurrency` (ADR 0072,
    /// section 10).
    queries: AtomicUsize,
    /// The JSON of the model of the requests.
    model_json: String,
    /// The bytes of a body with no text.
    overhead: usize,
    dimension: OnceLock<usize>,
    counters: Arc<Counters>,
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("model", &self.config.model)
            .field("host", &self.target.host)
            .field("port", &self.target.port)
            .field("remote", &self.target.remote)
            .finish_non_exhaustive()
    }
}

/// The JSON of `text`, as a body holds it.
fn json(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

impl Endpoint {
    /// Check the settings, read the token and the certificates, and make
    /// the provider. It connects to nothing. An error names the key to
    /// change.
    pub fn new(config: EndpointConfig) -> Result<Self, Refused> {
        let target = target(&config.url, config.remote)?;
        let token = config.token_file.as_deref().map(token).transpose()?;
        let mut builder = Agent::config_builder()
            .proxy(None)
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_global(Some(config.timeout))
            .timeout_connect(Some(config.timeout.min(CONNECT)))
            .user_agent("zoe");
        if target.https {
            builder = builder.tls_config(tls(config.tls_ca.as_deref())?);
        }
        let agent = Agent::with_parts(builder.build(), DefaultConnector::new(), Resolve);
        let model_json = json(config.request_model.as_deref().unwrap_or(&config.model));
        let overhead = body(&model_json, &[]).len();
        Ok(Self {
            places: Places {
                free: Mutex::new(config.concurrency.max(1)),
                freed: Condvar::new(),
            },
            queries: AtomicUsize::new(0),
            config,
            target,
            token,
            agent,
            model_json,
            overhead,
            dimension: OnceLock::new(),
            counters: Arc::default(),
        })
    }

    /// The line that the open logs: the provider, the model id, the host
    /// and port, and whether the host is remote. It holds no path, no query
    /// and no token.
    pub fn start_line(&self) -> String {
        format!(
            "embedding provider endpoint for the model {}: host {}:{}, {}",
            self.config.model,
            self.target.host,
            self.target.port,
            if self.target.remote {
                "remote (embed-remote)"
            } else {
                "loopback"
            }
        )
    }

    /// Tell if the host is not a loopback address.
    pub fn is_remote(&self) -> bool {
        self.target.remote
    }

    /// The counters of the provider.
    pub fn counters(&self) -> &Arc<Counters> {
        &self.counters
    }

    /// Send one request of `texts`, with its retries. A query gets no
    /// retry.
    fn send(&self, texts: &[String], role: Role, stop: &Stop) -> Result<Answer, EmbedError> {
        let items: Vec<String> = texts.iter().map(|text| json(text)).collect();
        let body = body(&self.model_json, &items);
        let retries = match role {
            Role::Query => 0,
            Role::Passage => self.config.retries,
        };
        let mut wait = self.config.backoff;
        let mut attempt = 0;
        loop {
            let (reason, after, not_taken) = match self.attempt(&body, texts.len(), stop) {
                Attempt::Done(answer) => return Ok(answer),
                Attempt::Final(error) => return Err(error),
                Attempt::Again {
                    reason,
                    after,
                    not_taken,
                } => (reason, after, not_taken),
            };
            if attempt >= retries {
                let reason = format!("{reason}, after {} attempts", attempt + 1);
                return match not_taken {
                    true => Ok(Answer::NotTaken(reason)),
                    false => Err(EmbedError::Unavailable(reason)),
                };
            }
            attempt += 1;
            let pause = after.map_or(wait, |after| after.max(wait));
            if !stop.wait(pause.min(self.config.timeout)) {
                return Err(EmbedError::Stopped);
            }
            wait = wait.saturating_mul(2);
        }
    }

    /// Send `body`, a request of `count` texts, once.
    fn attempt(&self, body: &[u8], count: usize, stop: &Stop) -> Attempt {
        if stop.is_stopped() {
            return Attempt::Final(EmbedError::Stopped);
        }
        let Some(_place) = self.places.take(stop) else {
            return Attempt::Final(EmbedError::Stopped);
        };
        // The deadline of the call covers the wait for a place.
        let timeout = match stop.remaining() {
            Some(left) if left.is_zero() => return Attempt::Final(EmbedError::Stopped),
            Some(left) => left.min(self.config.timeout),
            None => self.config.timeout,
        };
        self.counters.sent(body.len());
        let mut request = self
            .agent
            .post(&self.config.url)
            .header("content-type", "application/json")
            .header("accept", "application/json");
        if let Some(token) = &self.token {
            request = request.header("authorization", format!("Bearer {}", token.0));
        }
        let request = request
            .config()
            .timeout_global(Some(timeout))
            .timeout_connect(Some(timeout.min(CONNECT)))
            .build();
        let mut answer = match request.send(body) {
            Ok(answer) => answer,
            Err(error) => return transport(&error),
        };
        let status = answer.status().as_u16();
        let after = answer
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(retry_after);
        let bytes = match answer
            .body_mut()
            .with_config()
            .limit(ANSWER_BYTES)
            .read_to_vec()
        {
            Ok(bytes) => bytes,
            Err(error) => return transport(&error),
        };
        let reason = format!("status {status}, {} bytes of answer", bytes.len());
        match status {
            200 => Attempt::Done(match self.vectors(&bytes, count) {
                Ok(vectors) => Answer::Vectors(vectors),
                Err(reason) => Answer::NotTaken(format!("an answer not valid: {reason}")),
            }),
            400 | 413 | 422 => Attempt::Done(Answer::NotTaken(reason)),
            500 => Attempt::Again {
                reason,
                after,
                not_taken: true,
            },
            429 | 502 | 503 | 504 => Attempt::Again {
                reason,
                after,
                not_taken: false,
            },
            300..=399 => Attempt::Final(EmbedError::Unavailable(format!(
                "{reason}: the provider follows no redirect"
            ))),
            _ => Attempt::Final(EmbedError::Unavailable(reason)),
        }
    }

    /// Read the vectors of an answer to a request of `count` texts. Place
    /// each by its index, check its dimension and make it unit length.
    fn vectors(&self, bytes: &[u8], count: usize) -> Result<Vec<Vec<f32>>, String> {
        let data: Data = serde_json::from_slice(bytes).map_err(|e| {
            format!(
                "not the JSON of the protocol, at line {} column {}",
                e.line(),
                e.column()
            )
        })?;
        let mut vectors: Vec<Option<Vec<f32>>> = vec![None; count];
        for item in data.data {
            match vectors.get_mut(item.index) {
                Some(slot @ None) => *slot = Some(item.embedding),
                Some(Some(_)) => return Err(format!("the index {} comes twice", item.index)),
                None => return Err(format!("the index {} is out of range", item.index)),
            }
        }
        let mut dimension = self.dimension();
        let mut out = Vec::with_capacity(count);
        for vector in vectors {
            let mut vector =
                vector.ok_or_else(|| format!("fewer vectors than the {count} texts"))?;
            match dimension {
                Some(d) if vector.len() != d => {
                    return Err(format!("a vector of {} components, not {d}", vector.len()));
                }
                Some(_) => {}
                None => dimension = Some(vector.len()),
            }
            normalise(&mut vector)?;
            out.push(vector);
        }
        if let Some(d) = dimension {
            // The first valid answer gives the dimension.
            let _ = self.dimension.set(d);
        }
        Ok(out)
    }

    /// Embed `texts` in one request, or cut them in halves when the
    /// endpoint does not take the request, down to the texts that it does
    /// not take.
    fn cut(
        &self,
        texts: &[String],
        role: Role,
        stop: &Stop,
        out: &mut Vec<Outcome>,
    ) -> Result<(), EmbedError> {
        match self.send(texts, role, stop)? {
            Answer::Vectors(vectors) => out.extend(vectors.into_iter().map(Ok)),
            Answer::NotTaken(reason) if texts.len() == 1 => out.push(Err(Refusal { reason })),
            Answer::NotTaken(_) => {
                let (left, right) = texts.split_at(texts.len() / 2);
                self.cut(left, role, stop, out)?;
                self.cut(right, role, stop, out)?;
            }
        }
        Ok(())
    }

    /// Embed the probe text. A vector lets the refusals of the call stand.
    fn probe(&self, prefix: &str, role: Role, stop: &Stop) -> Result<(), EmbedError> {
        match self.send(&[format!("{prefix}{PROBE}")], role, stop) {
            Ok(Answer::Vectors(_)) => Ok(()),
            Ok(Answer::NotTaken(reason)) => Err(EmbedError::Invalid(format!(
                "every text and the probe refused: {reason}"
            ))),
            Err(EmbedError::Unavailable(reason)) => Err(EmbedError::Unavailable(format!(
                "every text refused, and the probe got no answer: {reason}"
            ))),
            Err(error) => Err(error),
        }
    }

    fn embed_all(
        &self,
        role: Role,
        texts: &[&str],
        stop: &Stop,
    ) -> Result<Vec<Outcome>, EmbedError> {
        if stop.is_stopped() {
            return Err(EmbedError::Stopped);
        }
        let prefix = match role {
            Role::Query => &self.config.query_prefix,
            Role::Passage => &self.config.passage_prefix,
        };
        let texts: Vec<String> = texts.iter().map(|text| format!("{prefix}{text}")).collect();
        let sizes: Vec<usize> = texts.iter().map(|text| json(text).len()).collect();
        let mut out = Vec::with_capacity(texts.len());
        let mut start = 0;
        while start < texts.len() {
            // Cut by count and by the bytes of the body, as it serialises.
            let mut end = start;
            let mut bytes = self.overhead;
            while end < texts.len() && end - start < self.config.batch.max(1) {
                let size = sizes[end] + usize::from(end > start);
                if bytes + size > self.config.request_bytes {
                    break;
                }
                bytes += size;
                end += 1;
            }
            if end == start {
                // The request of this text alone passes the bound.
                out.push(Err(Refusal {
                    reason: "longer than embed-request-bytes".into(),
                }));
                start += 1;
                continue;
            }
            self.cut(&texts[start..end], role, stop, &mut out)?;
            start = end;
        }
        if !out.is_empty() && out.iter().all(Result::is_err) {
            self.probe(prefix, role, stop)?;
        }
        Ok(out)
    }
}

/// The body of a request with the JSON of the model and the JSON of each
/// text.
fn body(model_json: &str, items: &[String]) -> Vec<u8> {
    let mut body = String::from("{\"model\":");
    body.push_str(model_json);
    body.push_str(",\"input\":[");
    body.push_str(&items.join(","));
    body.push_str("],\"encoding_format\":\"float\"}");
    body.into_bytes()
}

/// Read `retry-after`: a count of seconds or an HTTP date.
fn retry_after(value: &str) -> Option<Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let at = httpdate::parse_http_date(value).ok()?;
    Some(
        at.duration_since(std::time::SystemTime::now())
            .unwrap_or(Duration::ZERO),
    )
}

/// The attempt of a transport that failed. A refused or reset connection
/// and a time-out get a retry. A host that does not resolve and a failure
/// of TLS do not. The reason holds no URL and no header.
fn transport(error: &ureq::Error) -> Attempt {
    use std::io::ErrorKind;

    let again = |reason: &str| Attempt::Again {
        reason: reason.into(),
        after: None,
        not_taken: false,
    };
    let last = |reason: String| Attempt::Final(EmbedError::Unavailable(reason));
    match error {
        ureq::Error::Timeout(_) => again("time-out"),
        ureq::Error::Io(e) => match e.kind() {
            ErrorKind::ConnectionRefused => again("connection refused"),
            ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::BrokenPipe
            | ErrorKind::UnexpectedEof => again("connection reset"),
            ErrorKind::TimedOut | ErrorKind::WouldBlock => again("time-out"),
            kind => last(format!("io: {kind}")),
        },
        ureq::Error::ConnectionFailed => again("connection failed"),
        ureq::Error::HostNotFound => last("host not found".into()),
        ureq::Error::BodyExceedsLimit(_) => {
            last(format!("an answer longer than {ANSWER_BYTES} bytes"))
        }
        ureq::Error::Tls(_) | ureq::Error::Rustls(_) | ureq::Error::Pem(_) => last("tls".into()),
        ureq::Error::TooManyRedirects | ureq::Error::RedirectFailed => {
            last("a redirect: the provider follows no redirect".into())
        }
        _ => last("transport".into()),
    }
}

impl Provider for Endpoint {
    fn model(&self) -> &str {
        &self.config.model
    }

    fn dimension(&self) -> Option<usize> {
        self.config
            .dimension
            .or_else(|| self.dimension.get().copied())
    }

    fn max_batch(&self) -> usize {
        self.config.batch
    }

    fn embed(&self, role: Role, texts: &[&str], stop: &Stop) -> Result<Vec<Outcome>, EmbedError> {
        // A query past `embed-concurrency` queries in a call fails at once:
        // it does not wait for a place.
        let _query = match role {
            Role::Query => Some(
                Query::enter(&self.queries, self.config.concurrency.max(1)).ok_or_else(|| {
                    EmbedError::Unavailable(format!(
                        "busy: {} queries wait for the endpoint",
                        self.config.concurrency.max(1)
                    ))
                })?,
            ),
            Role::Passage => None,
        };
        let start = Instant::now();
        let outcomes = self.embed_all(role, texts, stop);
        self.counters.observe(role, start.elapsed());
        outcomes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_hosts() {
        for host in [
            "localhost",
            "LocalHost",
            "127.0.0.1",
            "127.9.9.9",
            "[::1]",
            "::1",
            "[::ffff:127.0.0.1]",
        ] {
            assert!(is_loopback(host), "{host}");
        }
        for host in [
            "10.0.0.1",
            "192.168.1.2",
            "example.org",
            "localhost.example.org",
            "[::2]",
            "0.0.0.0",
            "[::ffff:10.0.0.1]",
        ] {
            assert!(!is_loopback(host), "{host}");
        }
    }

    #[test]
    fn the_body_has_the_size_that_the_cut_measures() {
        let items = [json("a \"quoted\" text"), json("é\n")];
        let model = json("m");
        let body = body(&model, &items);
        let overhead = body_len_of(&model);
        assert_eq!(body.len(), overhead + items[0].len() + 1 + items[1].len());
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["input"][0], "a \"quoted\" text");
        assert_eq!(value["encoding_format"], "float");
    }

    fn body_len_of(model: &str) -> usize {
        body(model, &[]).len()
    }

    #[test]
    fn retry_after_takes_seconds_or_a_date() {
        assert_eq!(retry_after(" 2 "), Some(Duration::from_secs(2)));
        assert_eq!(
            retry_after("Sun, 06 Nov 1994 08:49:37 GMT"),
            Some(Duration::ZERO)
        );
        assert_eq!(retry_after("soon"), None);
    }

    #[test]
    fn a_url_with_a_password_is_refused_without_the_password() {
        let error = target("http://user:secret@127.0.0.1:1/v1/embeddings", false).unwrap_err();
        assert!(!error.to_string().contains("secret"), "{error}");
        assert!(error.to_string().contains("embed-token-file"), "{error}");
    }
}
