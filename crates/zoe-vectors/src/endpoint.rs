//! The endpoint provider: a server that speaks the common JSON embeddings
//! API.
//!
//! One request sends a batch of texts and gets one vector for each:
//!
//! ```text
//! POST <url>
//! {"model": "<model>", "input": ["...", "..."], "encoding_format": "float"}
//!
//! {"data": [{"index": 0, "embedding": [0.1, ...]}, ...]}
//! ```
//!
//! The client is blocking and has no async runtime. It follows no
//! redirect and uses no proxy, so a text goes only to the host of the
//! URL. An error never quotes the body of an answer, and never holds the
//! token.

use std::fmt;
use std::fs;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use ureq::Agent;
use ureq::http::Uri;
use ureq::tls::{Certificate, RootCerts, TlsConfig, TlsProvider};

use crate::provider::{EmbedError, Outcome, Provider, Refusal, Role, check, normalise};

/// The settings of an endpoint, as the keys of `embed-*` give them.
#[derive(Clone, Debug)]
pub struct EndpointConfig {
    /// The model id of the policy that this endpoint answers for.
    pub model: String,
    /// The URL of the embeddings route, such as
    /// `http://127.0.0.1:8080/v1/embeddings`.
    pub url: String,
    /// The value of `model` in each request. `None` sends the model id.
    pub request_model: Option<String>,
    /// A file that holds the bearer token.
    pub token_file: Option<PathBuf>,
    /// The opt-in of an endpoint whose host is not a loopback address.
    pub remote: bool,
    /// A PEM file of the certificates of the authorities that sign the
    /// certificate of the endpoint. `None` takes those of the system.
    pub tls_ca: Option<PathBuf>,
    /// The most texts of one request.
    pub batch: usize,
    /// The most bytes of the body of one request.
    pub request_bytes: usize,
    /// The most requests at once, for all callers together.
    pub concurrency: usize,
    /// The longest time of one request, from the connect to the last
    /// byte of the answer.
    pub timeout: Duration,
    /// The retries after a failed connect, a time-out, a 429 or a 5xx.
    pub retries: u32,
    /// The wait before the first retry. Each next wait is twice as long.
    pub backoff: Duration,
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
            batch: 32,
            request_bytes: 1 << 20,
            concurrency: 4,
            timeout: Duration::from_secs(30),
            retries: 3,
            backoff: Duration::from_millis(500),
        }
    }
}

/// A token that no format writes.
struct Token(String);

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(..)")
    }
}

/// A counting semaphore: the requests in flight.
struct Slots {
    free: Mutex<usize>,
    freed: Condvar,
}

impl Slots {
    fn take(&self) -> SlotGuard<'_> {
        let mut free = self.free.lock().unwrap_or_else(|e| e.into_inner());
        while *free == 0 {
            free = self.freed.wait(free).unwrap_or_else(|e| e.into_inner());
        }
        *free -= 1;
        SlotGuard(self)
    }
}

struct SlotGuard<'a>(&'a Slots);

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        *self.0.free.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        self.0.freed.notify_one();
    }
}

/// The endpoint provider.
pub struct Endpoint {
    config: EndpointConfig,
    host: String,
    port: u16,
    remote: bool,
    token: Option<Token>,
    agent: Agent,
    slots: Slots,
    dimension: OnceLock<usize>,
    remote_bytes: AtomicU64,
    requests: AtomicU64,
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("model", &self.config.model)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("remote", &self.remote)
            .finish_non_exhaustive()
    }
}

/// Tell if `host`, as a URL gives it, is a loopback address. A name is
/// loopback only when it is `localhost`: the start does not resolve a name.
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

#[derive(Deserialize)]
struct Answer {
    data: Vec<Item>,
}

#[derive(Deserialize)]
struct Item {
    index: usize,
    embedding: Vec<f32>,
}

/// What one request gave.
enum Sent {
    Vectors(Vec<Vec<f32>>),
    /// The endpoint refused the input: 400, 413 or 422.
    Refused(u16),
}

impl Endpoint {
    /// Check the settings and make the provider. It connects to nothing.
    /// The error names the key to change.
    pub fn new(config: EndpointConfig) -> Result<Self, String> {
        let uri: Uri = config
            .url
            .parse()
            .map_err(|_| "embed-url: not a URL".to_string())?;
        let https = match uri.scheme_str() {
            Some("http") => false,
            Some("https") => true,
            _ => return Err("embed-url: the scheme must be http or https".into()),
        };
        let authority = uri
            .authority()
            .ok_or_else(|| "embed-url: no host".to_string())?;
        if authority.as_str().contains('@') {
            return Err(
                "embed-url: a URL with a user or a password is refused; use embed-token-file"
                    .into(),
            );
        }
        let host = authority.host().to_string();
        let port = authority.port_u16().unwrap_or(if https { 443 } else { 80 });
        let remote = !is_loopback(&host);
        if remote && !config.remote {
            return Err(format!(
                "embed-url: the host {host} is not a loopback address; set embed-remote to send texts to it"
            ));
        }
        if remote && !https {
            return Err(format!(
                "embed-url: the host {host} is remote and needs https"
            ));
        }
        if config.batch == 0 || config.concurrency == 0 || config.request_bytes == 0 {
            return Err(
                "embed-batch, embed-concurrency and embed-request-bytes need 1 or more".into(),
            );
        }
        let token = match &config.token_file {
            None => None,
            Some(path) => {
                let text = fs::read_to_string(path)
                    .map_err(|e| format!("embed-token-file: {}: {}", path.display(), e.kind()))?;
                let text = text.trim();
                if text.is_empty() || text.contains(['\r', '\n']) {
                    return Err(format!(
                        "embed-token-file: {}: one line with the token, not empty",
                        path.display()
                    ));
                }
                Some(Token(text.to_string()))
            }
        };
        let mut builder = Agent::config_builder()
            .proxy(None)
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_global(Some(config.timeout))
            .timeout_connect(Some(config.timeout.min(Duration::from_secs(10))))
            .user_agent("zoe-vectors");
        if https {
            builder = builder.tls_config(tls(&config)?);
        }
        let agent = builder.build().new_agent();
        Ok(Self {
            slots: Slots {
                free: Mutex::new(config.concurrency),
                freed: Condvar::new(),
            },
            config,
            host,
            port,
            remote,
            token,
            agent,
            dimension: OnceLock::new(),
            remote_bytes: AtomicU64::new(0),
            requests: AtomicU64::new(0),
        })
    }

    /// The line that the start logs: the model, the host and whether it
    /// is remote. It holds no path, no query and no token.
    pub fn start_line(&self) -> String {
        format!(
            "embedding provider endpoint for the model {}: host {}:{}, {}",
            self.config.model,
            self.host,
            self.port,
            if self.remote {
                "remote (embed-remote)"
            } else {
                "loopback"
            }
        )
    }

    /// Tell if the host is remote.
    pub fn is_remote(&self) -> bool {
        self.remote
    }

    /// The bytes of the bodies of the requests to a remote host:
    /// `zoe_vectors_remote_bytes_total` of this provider.
    pub fn remote_bytes(&self) -> u64 {
        self.remote_bytes.load(Ordering::Relaxed)
    }

    /// The requests sent so far, retries included.
    pub fn requests(&self) -> u64 {
        self.requests.load(Ordering::Relaxed)
    }

    fn body(&self, texts: &[&str]) -> Vec<u8> {
        let model = self
            .config
            .request_model
            .as_deref()
            .unwrap_or(&self.config.model);
        serde_json::to_vec(&serde_json::json!({
            "model": model,
            "input": texts,
            "encoding_format": "float",
        }))
        .expect("a JSON value always encodes")
    }

    /// Send one request, with its retries.
    fn send(&self, texts: &[&str]) -> Result<Sent, EmbedError> {
        let body = self.body(texts);
        let mut wait = self.config.backoff;
        let mut attempt = 0;
        loop {
            let failure = match self.attempt(&body, texts.len()) {
                Ok(sent) => return Ok(sent),
                Err(Attempt::Final(error)) => return Err(error),
                Err(Attempt::Again(reason, after)) => {
                    if let Some(after) = after {
                        wait = wait.max(after.min(self.config.timeout));
                    }
                    reason
                }
            };
            if attempt >= self.config.retries {
                return Err(EmbedError::Unavailable(format!(
                    "{failure}, after {} attempts",
                    attempt + 1
                )));
            }
            attempt += 1;
            thread::sleep(wait);
            wait *= 2;
        }
    }

    fn attempt(&self, body: &[u8], count: usize) -> Result<Sent, Attempt> {
        let _slot = self.slots.take();
        self.requests.fetch_add(1, Ordering::Relaxed);
        if self.remote {
            self.remote_bytes
                .fetch_add(body.len() as u64, Ordering::Relaxed);
        }
        let mut request = self
            .agent
            .post(&self.config.url)
            .header("content-type", "application/json")
            .header("accept", "application/json");
        if let Some(token) = &self.token {
            request = request.header("authorization", format!("Bearer {}", token.0));
        }
        let mut answer = match request.send(body) {
            Ok(answer) => answer,
            Err(error) => return Err(Attempt::Again(transport(&error), None)),
        };
        let status = answer.status().as_u16();
        let retry_after = answer
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        let bytes = answer
            .body_mut()
            .with_config()
            .limit(16 << 20)
            .read_to_vec()
            .map_err(|error| Attempt::Again(transport(&error), None))?;
        match status {
            200 => {}
            400 | 413 | 422 => return Ok(Sent::Refused(status)),
            429 | 500 | 502 | 503 | 504 => {
                return Err(Attempt::Again(format!("status {status}"), retry_after));
            }
            300..=399 => {
                return Err(Attempt::Final(EmbedError::Unavailable(format!(
                    "status {status}: the provider follows no redirect"
                ))));
            }
            _ => {
                return Err(Attempt::Final(EmbedError::Unavailable(format!(
                    "status {status}, {} bytes of answer",
                    bytes.len()
                ))));
            }
        }
        let answer: Answer = serde_json::from_slice(&bytes).map_err(|e| {
            Attempt::Final(EmbedError::Invalid(format!(
                "the answer is not the JSON of the protocol, at line {} column {}",
                e.line(),
                e.column()
            )))
        })?;
        let mut vectors: Vec<Option<Vec<f32>>> = vec![None; count];
        for item in answer.data {
            match vectors.get_mut(item.index) {
                Some(slot @ None) => *slot = Some(item.embedding),
                _ => {
                    return Err(Attempt::Final(EmbedError::Invalid(format!(
                        "the index {} is out of range or comes twice",
                        item.index
                    ))));
                }
            }
        }
        let mut out = Vec::with_capacity(count);
        for vector in vectors {
            let mut vector = vector.ok_or_else(|| {
                Attempt::Final(EmbedError::Invalid(format!(
                    "fewer vectors than the {count} texts"
                )))
            })?;
            normalise(&mut vector).map_err(|e| Attempt::Final(EmbedError::Invalid(e)))?;
            out.push(vector);
        }
        Ok(Sent::Vectors(out))
    }

    /// Embed `texts` in one request, or cut them in halves when the
    /// endpoint refuses the request, down to the one text that it refuses.
    fn embed_part(&self, texts: &[&str], out: &mut Vec<Outcome>) -> Result<(), EmbedError> {
        match self.send(texts)? {
            Sent::Vectors(vectors) => {
                out.extend(vectors.into_iter().map(Ok));
                Ok(())
            }
            Sent::Refused(status) if texts.len() == 1 => {
                out.push(Err(Refusal {
                    reason: format!("status {status}"),
                }));
                Ok(())
            }
            Sent::Refused(_) => {
                let (left, right) = texts.split_at(texts.len() / 2);
                self.embed_part(left, out)?;
                self.embed_part(right, out)
            }
        }
    }
}

enum Attempt {
    /// A failure that a retry can mend, with the wait that the endpoint
    /// asked for.
    Again(String, Option<Duration>),
    /// A failure that a retry does not mend.
    Final(EmbedError),
}

/// A short reason for a failed transport, with no URL and no header.
fn transport(error: &ureq::Error) -> String {
    match error {
        ureq::Error::Timeout(_) => "time-out".into(),
        ureq::Error::HostNotFound => "host not found".into(),
        ureq::Error::Io(e) => format!("io: {}", e.kind()),
        ureq::Error::BodyExceedsLimit(_) => "the answer is longer than 16 MiB".into(),
        ureq::Error::Tls(_) | ureq::Error::Rustls(_) => "tls".into(),
        _ => "transport".into(),
    }
}

/// The TLS settings: the ring provider of rustls, and the authorities of
/// `embed-tls-ca` or of the system.
fn tls(config: &EndpointConfig) -> Result<TlsConfig, String> {
    let roots: Vec<Certificate<'static>> = match &config.tls_ca {
        Some(path) => {
            let pem = fs::read(path)
                .map_err(|e| format!("embed-tls-ca: {}: {}", path.display(), e.kind()))?;
            let certs: Vec<_> = ureq::tls::parse_pem(&pem)
                .filter_map(|item| match item {
                    Ok(ureq::tls::PemItem::Certificate(cert)) => Some(cert.to_owned()),
                    _ => None,
                })
                .collect();
            if certs.is_empty() {
                return Err(format!("embed-tls-ca: {}: no certificate", path.display()));
            }
            certs
        }
        None => rustls_native_certs::load_native_certs()
            .certs
            .into_iter()
            .map(|der| Certificate::from_der(der.as_ref()).to_owned())
            .collect(),
    };
    Ok(TlsConfig::builder()
        .provider(TlsProvider::Rustls)
        .root_certs(RootCerts::Specific(Arc::new(roots)))
        .unversioned_rustls_crypto_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .build())
}

impl Provider for Endpoint {
    fn model(&self) -> &str {
        &self.config.model
    }

    fn dimension(&self) -> Option<usize> {
        self.dimension.get().copied()
    }

    fn max_batch(&self) -> usize {
        self.config.batch
    }

    fn embed(&self, _role: Role, texts: &[&str]) -> Result<Vec<Outcome>, EmbedError> {
        let mut out = Vec::with_capacity(texts.len());
        let mut start = 0;
        while start < texts.len() {
            // Cut by count and by bytes. One text longer than the bound
            // is refused alone.
            let mut end = start;
            let mut bytes = 64;
            while end < texts.len() && end - start < self.config.batch {
                let size = texts[end].len() * 2 + 4;
                if end > start && bytes + size > self.config.request_bytes {
                    break;
                }
                bytes += size;
                end += 1;
            }
            if end == start + 1 && bytes > self.config.request_bytes {
                out.push(Err(Refusal {
                    reason: "longer than embed-request-bytes".into(),
                }));
            } else {
                self.embed_part(&texts[start..end], &mut out)?;
            }
            start = end;
        }
        let dimension = match out.iter().flatten().next() {
            Some(vector) => *self.dimension.get_or_init(|| vector.len()),
            None => return Ok(out),
        };
        check(&out, texts.len(), dimension)?;
        Ok(out)
    }
}

/// The time of one call, for `zoe_embed_latency_seconds`.
pub fn timed<T>(f: impl FnOnce() -> T) -> (T, Duration) {
    let start = Instant::now();
    let value = f();
    (value, start.elapsed())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_hosts() {
        for host in [
            "localhost",
            "LOCALHOST",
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
        ] {
            assert!(!is_loopback(host), "{host}");
        }
    }

    #[test]
    fn a_remote_host_needs_the_opt_in_and_https() {
        let refused = Endpoint::new(EndpointConfig::new(
            "m",
            "https://embed.example.org/v1/embeddings",
        ));
        assert!(refused.unwrap_err().contains("embed-remote"));
        let mut config = EndpointConfig::new("m", "http://embed.example.org/v1/embeddings");
        config.remote = true;
        assert!(Endpoint::new(config).unwrap_err().contains("https"));
        let mut config = EndpointConfig::new("m", "https://embed.example.org/v1/embeddings");
        config.remote = true;
        let endpoint = Endpoint::new(config).unwrap();
        assert!(endpoint.is_remote());
        assert!(endpoint.start_line().contains("remote"));
    }

    #[test]
    fn a_url_with_a_password_is_refused() {
        let error = Endpoint::new(EndpointConfig::new(
            "m",
            "http://user:secret@127.0.0.1:1/v1/embeddings",
        ))
        .unwrap_err();
        assert!(!error.contains("secret"));
    }
}
