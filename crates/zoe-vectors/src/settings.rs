//! The keys of a provider (ADR 0072, section 8), the checks of their
//! values, and the open of the provider of a store.
//!
//! Each skin gives the keys of one store: `zoe serve` from its options,
//! their twins and its configuration file, `zoe.Storage` from its keyword
//! arguments. `Settings::set` reads the text of a key, `Settings::check`
//! checks the values and the rule of a remote host without a file or a
//! name lookup, and `Settings::open` makes the provider. A store without
//! any key has no provider, so nothing is embedded.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::endpoint::{self, Endpoint, EndpointConfig};
use crate::metrics::Counters;
use crate::onnx::{self, Pooling};
use crate::provider::{EmbedError, Outcome, Provider, Role, Stop};
use crate::stub::Stub;

/// The keys of a provider, in the order of the table of ADR 0072.
pub const KEYS: [&str; 19] = [
    "embed-provider",
    "embed-model",
    "embed-endpoint",
    "embed-request-model",
    "embed-token-file",
    "embed-remote",
    "embed-tls-ca",
    "embed-batch",
    "embed-request-bytes",
    "embed-concurrency",
    "embed-timeout",
    "embed-retries",
    "embed-model-dir",
    "embed-threads",
    "embed-pooling",
    "embed-query-prefix",
    "embed-passage-prefix",
    "embed-max-tokens",
    "embed-dimension",
];

/// The keys of the endpoint only.
const ENDPOINT_KEYS: [&str; 9] = [
    "embed-endpoint",
    "embed-request-model",
    "embed-token-file",
    "embed-remote",
    "embed-tls-ca",
    "embed-request-bytes",
    "embed-concurrency",
    "embed-timeout",
    "embed-retries",
];

/// The keys of the ONNX provider only.
const ONNX_KEYS: [&str; 4] = [
    "embed-model-dir",
    "embed-threads",
    "embed-pooling",
    "embed-max-tokens",
];

/// The most bytes of a model id.
pub const MODEL_BYTES: usize = 200;

/// The largest dimension of a vector that the store takes.
pub const MAX_DIMENSION: usize = 65_535;

/// The kind of a provider: the value of `embed-provider`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A server of the common JSON embeddings API, the default.
    Endpoint,
    /// The local ONNX provider, in a build with the feature `onnx` only.
    Onnx,
    /// The stub, whose vectors come from the words of a text.
    Stub,
}

impl Kind {
    /// The value of `embed-provider`, and of the label `provider`.
    pub fn name(self) -> &'static str {
        match self {
            Kind::Endpoint => "endpoint",
            Kind::Onnx => "onnx",
            Kind::Stub => "stub",
        }
    }
}

impl std::str::FromStr for Kind {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text.trim() {
            "endpoint" => Ok(Kind::Endpoint),
            "onnx" => Ok(Kind::Onnx),
            "stub" => Ok(Kind::Stub),
            _ => Err(format!(
                "embed-provider: {text} is not endpoint, onnx or stub"
            )),
        }
    }
}

/// Why the keys of a store give no provider.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// A value out of its range, or keys that do not agree. The text names
    /// the key. `zoe serve` fails with a usage error, `zoe.Storage` with
    /// `ValueError`.
    Key(String),
    /// A host that is not a loopback address without `embed-remote`, or a
    /// remote host without `https`. The text names `embed-remote` and the
    /// host. `zoe serve` fails with a usage error, `zoe.Storage` with
    /// `StorageError`.
    Remote(String),
    /// A file of a key does not read, or an `https` endpoint finds no
    /// certificate. The text names the key, never the token.
    Open(String),
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Key(text) | Self::Remote(text) | Self::Open(text) => f.write_str(text),
        }
    }
}

impl std::error::Error for Refused {}

/// The keys of the provider of one store. `None` is a key that is not
/// given.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    /// `embed-provider`.
    pub provider: Option<Kind>,
    /// `embed-model`.
    pub model: Option<String>,
    /// `embed-endpoint`.
    pub endpoint: Option<String>,
    /// `embed-request-model`.
    pub request_model: Option<String>,
    /// `embed-token-file`. A leading `~` is the home directory.
    pub token_file: Option<PathBuf>,
    /// `embed-remote`.
    pub remote: Option<bool>,
    /// `embed-tls-ca`. A leading `~` is the home directory.
    pub tls_ca: Option<PathBuf>,
    /// `embed-batch`.
    pub batch: Option<usize>,
    /// `embed-request-bytes`.
    pub request_bytes: Option<usize>,
    /// `embed-concurrency`.
    pub concurrency: Option<usize>,
    /// `embed-timeout`.
    pub timeout: Option<Duration>,
    /// `embed-retries`.
    pub retries: Option<u32>,
    /// `embed-model-dir`. A leading `~` is the home directory.
    pub model_dir: Option<PathBuf>,
    /// `embed-threads`.
    pub threads: Option<usize>,
    /// `embed-pooling`.
    pub pooling: Option<Pooling>,
    /// `embed-query-prefix`.
    pub query_prefix: Option<String>,
    /// `embed-passage-prefix`.
    pub passage_prefix: Option<String>,
    /// `embed-max-tokens`.
    pub max_tokens: Option<usize>,
    /// `embed-dimension`.
    pub dimension: Option<usize>,
}

impl Settings {
    /// Read `text`, the value of the key `key`, with the syntax of the key:
    /// a boolean for `embed-remote`; a whole number for `embed-batch`,
    /// `embed-concurrency`, `embed-retries`, `embed-threads`,
    /// `embed-max-tokens` and `embed-dimension`; a size with `KB`, `MB` or
    /// `GB` (powers of 1024) for `embed-request-bytes`; whole seconds with
    /// `s`, `m`, `h` or `d` for `embed-timeout`; `cls` or `mean` for
    /// `embed-pooling`; text for the others. The ranges are for `check`.
    /// The error names the key.
    pub fn set(&mut self, key: &str, text: &str) -> Result<(), String> {
        let bad = |what: &str| format!("{key}: {text} is not {what}");
        let number = || {
            text.trim()
                .parse::<usize>()
                .map_err(|_| bad("a whole number"))
        };
        match key {
            "embed-provider" => self.provider = Some(text.parse()?),
            "embed-model" => self.model = Some(text.to_owned()),
            "embed-endpoint" => self.endpoint = Some(text.trim().to_owned()),
            "embed-request-model" => self.request_model = Some(text.to_owned()),
            "embed-token-file" => self.token_file = Some(PathBuf::from(text)),
            "embed-remote" => self.remote = Some(boolean(text).ok_or_else(|| bad("a boolean"))?),
            "embed-tls-ca" => self.tls_ca = Some(PathBuf::from(text)),
            "embed-batch" => self.batch = Some(number()?),
            "embed-request-bytes" => {
                self.request_bytes = Some(byte_size(text).ok_or_else(|| bad("a size in bytes"))?)
            }
            "embed-concurrency" => self.concurrency = Some(number()?),
            "embed-timeout" => {
                self.timeout = Some(seconds(text).ok_or_else(|| bad("a whole number of seconds"))?)
            }
            "embed-retries" => {
                let retries = number()?;
                self.retries = Some(u32::try_from(retries).map_err(|_| bad("a number of retries"))?)
            }
            "embed-model-dir" => self.model_dir = Some(PathBuf::from(text)),
            "embed-threads" => self.threads = Some(number()?),
            "embed-pooling" => self.pooling = Some(text.parse()?),
            "embed-max-tokens" => self.max_tokens = Some(number()?),
            "embed-query-prefix" => self.query_prefix = Some(text.to_owned()),
            "embed-passage-prefix" => self.passage_prefix = Some(text.to_owned()),
            "embed-dimension" => self.dimension = Some(number()?),
            _ => return Err(format!("{key} is not a key of an embedding provider")),
        }
        Ok(())
    }

    /// The keys that are given, in the order of `KEYS`.
    pub fn given(&self) -> Vec<&'static str> {
        let given = [
            self.provider.is_some(),
            self.model.is_some(),
            self.endpoint.is_some(),
            self.request_model.is_some(),
            self.token_file.is_some(),
            self.remote.is_some(),
            self.tls_ca.is_some(),
            self.batch.is_some(),
            self.request_bytes.is_some(),
            self.concurrency.is_some(),
            self.timeout.is_some(),
            self.retries.is_some(),
            self.model_dir.is_some(),
            self.threads.is_some(),
            self.pooling.is_some(),
            self.query_prefix.is_some(),
            self.passage_prefix.is_some(),
            self.max_tokens.is_some(),
            self.dimension.is_some(),
        ];
        KEYS.iter()
            .zip(given)
            .filter_map(|(key, given)| given.then_some(*key))
            .collect()
    }

    /// Check the values and their agreement, and the rule of a remote host.
    /// Read no file and resolve no name. Return the kind of the provider,
    /// or `None` when no key is given: then the store has no provider.
    pub fn check(&self) -> Result<Option<Kind>, Refused> {
        let given = self.given();
        if given.is_empty() {
            return Ok(None);
        }
        let key = |text: String| Err(Refused::Key(text));
        let kind = self.provider.unwrap_or(Kind::Endpoint);
        if kind == Kind::Onnx && !onnx::in_this_build() {
            return Err(onnx::not_in_this_build());
        }
        let at_least_one = [
            ("embed-batch", self.batch),
            ("embed-request-bytes", self.request_bytes),
            ("embed-concurrency", self.concurrency),
            ("embed-threads", self.threads),
            ("embed-max-tokens", self.max_tokens),
        ];
        for (name, value) in at_least_one {
            if value == Some(0) {
                return key(format!("{name}: 1 or more"));
            }
        }
        if self.timeout == Some(Duration::ZERO) {
            return key("embed-timeout: more than 0 seconds".into());
        }
        if let Some(model) = &self.model
            && (model.is_empty() || model.len() > MODEL_BYTES)
        {
            return key(format!("embed-model: 1 to {MODEL_BYTES} bytes of UTF-8"));
        }
        if self.request_model.as_deref() == Some("") {
            return key("embed-request-model: 1 byte or more".into());
        }
        if let Some(d) = self.dimension
            && !(1..=MAX_DIMENSION).contains(&d)
        {
            return key(format!("embed-dimension: 1 to {MAX_DIMENSION}"));
        }
        match kind {
            Kind::Stub => {
                if let Some(other) = given
                    .iter()
                    .find(|k| !["embed-provider", "embed-dimension"].contains(k))
                {
                    return key(format!(
                        "{other} does not apply to embed-provider stub: the stub takes only \
                         embed-dimension, and its model id is stub-<dimension>"
                    ));
                }
                if self.dimension.is_none() {
                    return key("embed-dimension: necessary with embed-provider stub".into());
                }
            }
            Kind::Endpoint => {
                if let Some(other) = given.iter().find(|k| ONNX_KEYS.contains(k)) {
                    return key(format!(
                        "{other} does not apply to embed-provider endpoint: it is a key of \
                         embed-provider onnx"
                    ));
                }
                let Some(url) = &self.endpoint else {
                    return key(format!(
                        "embed-endpoint: necessary with embed-provider endpoint, which {} \
                         gives",
                        given.join(", ")
                    ));
                };
                if self.model.is_none() {
                    return key("embed-model: necessary with embed-provider endpoint".into());
                }
                endpoint::target(url, self.remote.unwrap_or(false))?;
            }
            Kind::Onnx => {
                if let Some(other) = given.iter().find(|k| ENDPOINT_KEYS.contains(k)) {
                    return key(format!(
                        "{other} does not apply to embed-provider onnx: it is a key of \
                         embed-provider endpoint"
                    ));
                }
                if self.model.is_none() {
                    return key("embed-model: necessary with embed-provider onnx".into());
                }
                if self.model_dir.is_none() {
                    return key("embed-model-dir: necessary with embed-provider onnx".into());
                }
            }
        }
        Ok(Some(kind))
    }

    /// The settings of the endpoint of these keys, with the defaults of
    /// the keys that are not given.
    pub fn endpoint_config(&self) -> EndpointConfig {
        let mut config = EndpointConfig::new(
            self.model.as_deref().unwrap_or_default(),
            self.endpoint.as_deref().unwrap_or_default(),
        );
        config.request_model = self.request_model.clone();
        config.token_file = self.token_file.as_deref().map(home);
        config.remote = self.remote.unwrap_or(false);
        config.tls_ca = self.tls_ca.as_deref().map(home);
        config.batch = self.batch.unwrap_or(endpoint::BATCH);
        config.request_bytes = self.request_bytes.unwrap_or(endpoint::REQUEST_BYTES);
        config.concurrency = self.concurrency.unwrap_or(endpoint::CONCURRENCY);
        config.timeout = self.timeout.unwrap_or(endpoint::TIMEOUT);
        config.retries = self.retries.unwrap_or(endpoint::RETRIES);
        config.query_prefix = self.query_prefix.clone().unwrap_or_default();
        config.passage_prefix = self.passage_prefix.clone().unwrap_or_default();
        config.dimension = self.dimension;
        config
    }

    /// The settings of the ONNX provider of these keys, with the defaults
    /// of the keys that are not given.
    #[cfg(feature = "onnx")]
    pub fn onnx_config(&self) -> onnx::OnnxConfig {
        let dir = self.model_dir.as_deref().map(home).unwrap_or_default();
        let mut config = onnx::OnnxConfig::new(self.model.as_deref().unwrap_or_default(), dir);
        config.batch = self.batch.unwrap_or(onnx::BATCH);
        config.threads = self.threads.unwrap_or_else(onnx::threads);
        config.pooling = self.pooling;
        config.max_tokens = self.max_tokens.unwrap_or(onnx::MAX_TOKENS);
        config.query_prefix = self.query_prefix.clone().unwrap_or_default();
        config.passage_prefix = self.passage_prefix.clone().unwrap_or_default();
        config.dimension = self.dimension;
        config
    }

    /// Check the model directory of the ONNX provider and make it. It loads
    /// nothing.
    #[cfg(feature = "onnx")]
    fn open_onnx(&self) -> Result<Embedder, Refused> {
        let onnx = Arc::new(onnx::Onnx::new(self.onnx_config())?);
        let files = Arc::clone(&onnx);
        Ok(Embedder {
            line: onnx.start_line(),
            counters: Arc::clone(onnx.counters()),
            kind: Kind::Onnx,
            remote: false,
            identity: self.identity(),
            read_identity: Some(Arc::new(move || files.identity())),
            provider: onnx,
        })
    }

    /// A build without the feature `onnx` has no ONNX provider.
    #[cfg(not(feature = "onnx"))]
    fn open_onnx(&self) -> Result<Embedder, Refused> {
        Err(onnx::not_in_this_build())
    }

    /// Check the keys, read their files and make the provider of the store.
    /// It sends no request. Return `None` when no key is given.
    pub fn open(&self) -> Result<Option<Embedder>, Refused> {
        let Some(kind) = self.check()? else {
            return Ok(None);
        };
        let embedder = match kind {
            Kind::Stub => {
                let stub = Stub::new(self.dimension.unwrap_or(1));
                Embedder {
                    line: format!(
                        "embedding provider stub for the model {}: its vectors carry no \
                         meaning",
                        stub.model()
                    ),
                    counters: Arc::clone(stub.counters()),
                    kind,
                    remote: false,
                    identity: self.identity(),
                    read_identity: None,
                    provider: Arc::new(stub),
                }
            }
            Kind::Onnx => self.open_onnx()?,
            Kind::Endpoint => {
                let endpoint = Endpoint::new(self.endpoint_config())?;
                Embedder {
                    line: endpoint.start_line(),
                    counters: Arc::clone(endpoint.counters()),
                    kind,
                    remote: endpoint.is_remote(),
                    identity: self.identity(),
                    read_identity: None,
                    provider: Arc::new(endpoint),
                }
            }
        };
        Ok(Some(embedder))
    }

    /// The identity of the model behind the model id (ADR 0072, section 5,
    /// and its open point 5): the keys that change a stored vector, as a
    /// compact JSON object with sorted keys. For an endpoint, they are the
    /// model of each request and the prefix of a passage. The stub has
    /// none: its model id names its dimension. The address of an endpoint
    /// and the prefix of a query change no stored vector, so they are not
    /// in it. The ONNX provider has none here: it reads its identity from
    /// its files (`Embedder::read_identity`).
    pub fn identity(&self) -> String {
        let mut keys = std::collections::BTreeMap::new();
        if self.provider.unwrap_or(Kind::Endpoint) == Kind::Endpoint {
            let model = self.model.as_deref().unwrap_or_default();
            keys.insert(
                "passage-prefix",
                self.passage_prefix.as_deref().unwrap_or(""),
            );
            keys.insert(
                "request-model",
                self.request_model.as_deref().unwrap_or(model),
            );
        }
        serde_json::to_string(&keys).unwrap_or_default()
    }
}

/// The provider of a store, with what its skin logs and counts.
pub struct Embedder {
    provider: Arc<dyn Provider>,
    kind: Kind,
    remote: bool,
    line: String,
    counters: Arc<Counters>,
    identity: String,
    read_identity: Option<ReadIdentity>,
}

/// Reads the identity of a model from its files.
pub type ReadIdentity = Arc<dyn Fn() -> Result<String, String> + Send + Sync>;

impl fmt::Debug for Embedder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Embedder")
            .field("kind", &self.kind)
            .field("model", &self.provider.model())
            .field("remote", &self.remote)
            .finish_non_exhaustive()
    }
}

impl Embedder {
    /// The kind of the provider.
    pub fn kind(&self) -> Kind {
        self.kind
    }

    /// Tell if the provider sends its texts to a host that is not a
    /// loopback address.
    pub fn is_remote(&self) -> bool {
        self.remote
    }

    /// The line that the open of the store logs: the provider, the model
    /// id, and for an endpoint its host and port and whether the host is
    /// remote. It holds no path, no query and no token.
    pub fn start_line(&self) -> &str {
        &self.line
    }

    /// Tell if the open logs the start line at WARN, not INFO: the vectors
    /// of the stub carry no meaning.
    pub fn warns(&self) -> bool {
        self.kind == Kind::Stub
    }

    /// The counters of the provider.
    pub fn counters(&self) -> &Counters {
        &self.counters
    }

    /// The identity of the model behind the model id: `Settings::identity`.
    /// The follower of the vectors puts its fingerprint in the name of its
    /// consumers.
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// Reads the identity of the model from its files, when the identity
    /// needs them: the ONNX provider gives the sha256 of `model.onnx` and
    /// of `tokenizer.json` with its keys. The open reads no such file
    /// (ADR 0072, section 4).
    pub fn read_identity(&self) -> Option<ReadIdentity> {
        self.read_identity.clone()
    }
}

impl Provider for Embedder {
    fn model(&self) -> &str {
        self.provider.model()
    }

    fn dimension(&self) -> Option<usize> {
        self.provider.dimension()
    }

    fn max_batch(&self) -> usize {
        self.provider.max_batch()
    }

    fn embed(&self, role: Role, texts: &[&str], stop: &Stop) -> Result<Vec<Outcome>, EmbedError> {
        self.provider.embed(role, texts, stop)
    }
}

/// Replace a leading `~` of `path` with the home directory.
fn home(path: &Path) -> PathBuf {
    match (path.strip_prefix("~"), std::env::var_os("HOME")) {
        (Ok(rest), Some(home)) => PathBuf::from(home).join(rest),
        _ => path.to_path_buf(),
    }
}

/// Read a boolean as ZConfig does: `true`, `on`, `yes` or `1`, and
/// `false`, `off`, `no` or `0`, in any case.
fn boolean(text: &str) -> Option<bool> {
    match text.trim().to_ascii_lowercase().as_str() {
        "true" | "on" | "yes" | "1" => Some(true),
        "false" | "off" | "no" | "0" => Some(false),
        _ => None,
    }
}

/// Read a size in bytes, as ZConfig's `byte-size` does: a whole number
/// with the suffix `KB`, `MB` or `GB` in any case, or none for bytes.
pub(crate) fn byte_size(text: &str) -> Option<usize> {
    let text = text.trim().to_ascii_lowercase();
    let (number, unit) = match text.len().checked_sub(2).map(|n| text.split_at(n)) {
        Some((number, "kb")) => (number, 1 << 10),
        Some((number, "mb")) => (number, 1 << 20),
        Some((number, "gb")) => (number, 1 << 30),
        _ => (text.as_str(), 1),
    };
    number.trim_end().parse::<usize>().ok()?.checked_mul(unit)
}

/// Read whole seconds, as ZConfig's `time-interval` does: a whole number
/// with the suffix `s`, `m`, `h` or `d` in any case, or none for seconds.
fn seconds(text: &str) -> Option<Duration> {
    let text = text.trim().to_ascii_lowercase();
    let (number, unit) = match text.as_bytes().last() {
        Some(b's') => (&text[..text.len() - 1], 1),
        Some(b'm') => (&text[..text.len() - 1], 60),
        Some(b'h') => (&text[..text.len() - 1], 3_600),
        Some(b'd') => (&text[..text.len() - 1], 86_400),
        _ => (text.as_str(), 1),
    };
    let seconds = number.parse::<u64>().ok()?.checked_mul(unit)?;
    Some(Duration::from_secs(seconds))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(pairs: &[(&str, &str)]) -> Settings {
        let mut settings = Settings::default();
        for (key, text) in pairs {
            settings.set(key, text).unwrap();
        }
        settings
    }

    #[test]
    fn no_key_gives_no_provider() {
        assert_eq!(Settings::default().check(), Ok(None));
        assert!(Settings::default().open().unwrap().is_none());
    }

    #[test]
    fn each_key_reads_its_syntax() {
        let s = settings(&[
            ("embed-remote", "on"),
            ("embed-request-bytes", "2MB"),
            ("embed-timeout", "2m"),
            ("embed-retries", "0"),
        ]);
        assert_eq!(s.remote, Some(true));
        assert_eq!(s.request_bytes, Some(2 << 20));
        assert_eq!(s.timeout, Some(Duration::from_secs(120)));
        assert_eq!(s.retries, Some(0));
        let mut s = Settings::default();
        for (key, text) in [
            ("embed-remote", "maybe"),
            ("embed-batch", "-1"),
            ("embed-timeout", "1.5"),
            ("embed-provider", "cloud"),
            ("embed-other", "x"),
        ] {
            let error = s.set(key, text).unwrap_err();
            assert!(error.contains(key), "{error}");
        }
    }

    #[test]
    fn the_stub_takes_its_dimension_only() {
        let stub = settings(&[("embed-provider", "stub"), ("embed-dimension", "8")]);
        assert_eq!(stub.check(), Ok(Some(Kind::Stub)));
        let embedder = stub.open().unwrap().unwrap();
        assert_eq!(embedder.model(), "stub-8");
        assert!(embedder.warns());
        assert!(embedder.start_line().contains("stub-8"));
        for key in KEYS
            .iter()
            .filter(|k| !["embed-provider", "embed-dimension"].contains(k))
        {
            let mut other = stub.clone();
            let text = match *key {
                "embed-remote" => "true",
                "embed-pooling" => "cls",
                _ => "1",
            };
            other.set(key, text).unwrap();
            let error = other.check().unwrap_err().to_string();
            assert!(error.starts_with(key), "{error}");
        }
        let error = settings(&[("embed-provider", "stub")]).check().unwrap_err();
        assert!(error.to_string().contains("embed-dimension"), "{error}");
    }

    #[cfg(not(feature = "onnx"))]
    #[test]
    fn onnx_names_its_feature() {
        let error = settings(&[("embed-provider", "onnx")]).check().unwrap_err();
        assert!(error.to_string().contains("feature onnx"), "{error}");
        let s = settings(&[
            ("embed-provider", "onnx"),
            ("embed-model", "m"),
            ("embed-model-dir", "/models/m"),
        ]);
        let error = s.open().unwrap_err();
        assert!(error.to_string().contains("feature onnx"), "{error}");
    }

    #[cfg(feature = "onnx")]
    #[test]
    fn onnx_needs_its_model_and_its_directory() {
        let error = settings(&[("embed-provider", "onnx")]).check().unwrap_err();
        assert!(error.to_string().starts_with("embed-model"), "{error}");
        let error = settings(&[("embed-provider", "onnx"), ("embed-model", "m")])
            .check()
            .unwrap_err();
        assert!(error.to_string().starts_with("embed-model-dir"), "{error}");
        let s = settings(&[
            ("embed-provider", "onnx"),
            ("embed-model", "m"),
            ("embed-model-dir", "/models/m"),
            ("embed-pooling", "cls"),
            ("embed-query-prefix", "query: "),
        ]);
        assert_eq!(s.check(), Ok(Some(Kind::Onnx)));
        let config = s.onnx_config();
        assert_eq!(config.batch, onnx::BATCH);
        assert_eq!(config.threads, onnx::threads());
        assert_eq!(config.max_tokens, onnx::MAX_TOKENS);
        assert_eq!(config.pooling, Some(Pooling::Cls));
        for key in ENDPOINT_KEYS {
            let mut other = s.clone();
            let text = match key {
                "embed-remote" => "true",
                "embed-endpoint" => "http://127.0.0.1:1/v1/embeddings",
                _ => "1",
            };
            other.set(key, text).unwrap();
            let error = other.check().unwrap_err().to_string();
            assert!(error.starts_with(key), "{error}");
        }
        for (key, text) in [("embed-threads", "0"), ("embed-max-tokens", "0")] {
            let mut other = s.clone();
            other.set(key, text).unwrap();
            let error = other.check().unwrap_err().to_string();
            assert!(error.starts_with(key), "{error}");
        }
    }

    #[test]
    fn the_keys_of_onnx_do_not_apply_to_an_endpoint() {
        for (key, text) in [
            ("embed-model-dir", "/models/m"),
            ("embed-threads", "2"),
            ("embed-pooling", "mean"),
            ("embed-max-tokens", "128"),
        ] {
            let s = settings(&[
                ("embed-endpoint", "http://127.0.0.1:1/v1/embeddings"),
                ("embed-model", "m"),
                (key, text),
            ]);
            let error = s.check().unwrap_err().to_string();
            assert!(error.starts_with(key), "{error}");
        }
        let error = Settings::default().set("embed-pooling", "max").unwrap_err();
        assert!(error.starts_with("embed-pooling"), "{error}");
    }

    #[test]
    fn an_endpoint_needs_its_url_and_its_model() {
        let error = settings(&[("embed-model", "m")]).check().unwrap_err();
        assert!(error.to_string().starts_with("embed-endpoint"), "{error}");
        let error = settings(&[("embed-endpoint", "http://127.0.0.1:1/v1/embeddings")])
            .check()
            .unwrap_err();
        assert!(error.to_string().starts_with("embed-model"), "{error}");
        let s = settings(&[
            ("embed-endpoint", "http://localhost:1/v1/embeddings"),
            ("embed-model", "m"),
        ]);
        assert_eq!(s.check(), Ok(Some(Kind::Endpoint)));
    }

    #[test]
    fn a_remote_host_needs_the_opt_in_and_https() {
        let s = settings(&[
            ("embed-endpoint", "https://embed.example.org/v1/embeddings"),
            ("embed-model", "m"),
        ]);
        match s.check() {
            Err(Refused::Remote(text)) => {
                assert!(text.contains("embed-remote") && text.contains("embed.example.org"))
            }
            other => panic!("{other:?}"),
        }
        let mut plain = s.clone();
        plain.endpoint = Some("http://embed.example.org/v1/embeddings".into());
        plain.remote = Some(true);
        assert!(matches!(plain.check(), Err(Refused::Remote(text)) if text.contains("https")));
        let mut opted = s;
        opted.remote = Some(true);
        assert_eq!(opted.check(), Ok(Some(Kind::Endpoint)));
    }

    #[test]
    fn the_ranges_name_their_keys() {
        for (key, text) in [
            ("embed-batch", "0"),
            ("embed-request-bytes", "0"),
            ("embed-concurrency", "0"),
            ("embed-timeout", "0"),
            ("embed-dimension", "0"),
            ("embed-dimension", "65536"),
            ("embed-request-model", ""),
        ] {
            let mut s = settings(&[
                ("embed-endpoint", "http://127.0.0.1:1/v1/embeddings"),
                ("embed-model", "m"),
            ]);
            s.set(key, text).unwrap();
            let error = s.check().unwrap_err().to_string();
            assert!(error.starts_with(key), "{error}");
        }
        let mut s = settings(&[("embed-endpoint", "http://127.0.0.1:1/v1/embeddings")]);
        s.model = Some("m".repeat(MODEL_BYTES + 1));
        assert!(
            s.check()
                .unwrap_err()
                .to_string()
                .starts_with("embed-model")
        );
    }

    #[test]
    fn a_leading_tilde_is_the_home_directory() {
        let Some(home_dir) = std::env::var_os("HOME") else {
            return;
        };
        assert_eq!(home(Path::new("~/t")), PathBuf::from(home_dir).join("t"));
        assert_eq!(home(Path::new("/a/~")), PathBuf::from("/a/~"));
    }
}
