//! The embedding provider of `zoe.Storage` (ADR 0072): its keyword
//! arguments, its open before the open of the store, its start line and
//! its counts.

use std::path::PathBuf;
use std::time::Duration;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyInt};
use zoe_vectors::{Embedder, Provider, Refused, Role, Settings};

use crate::errors;

/// The keyword arguments of a provider, as `zoe.Storage` takes them.
pub(super) struct Args<'py> {
    pub(super) provider: Option<String>,
    pub(super) model: Option<String>,
    pub(super) endpoint: Option<String>,
    pub(super) request_model: Option<String>,
    pub(super) token_file: Option<PathBuf>,
    pub(super) remote: Option<bool>,
    pub(super) tls_ca: Option<PathBuf>,
    pub(super) batch: Option<Bound<'py, PyInt>>,
    pub(super) request_bytes: Option<Bound<'py, PyInt>>,
    pub(super) concurrency: Option<Bound<'py, PyInt>>,
    pub(super) timeout: Option<f64>,
    pub(super) retries: Option<Bound<'py, PyInt>>,
    pub(super) model_dir: Option<PathBuf>,
    pub(super) threads: Option<Bound<'py, PyInt>>,
    pub(super) pooling: Option<String>,
    pub(super) query_prefix: Option<String>,
    pub(super) passage_prefix: Option<String>,
    pub(super) max_tokens: Option<Bound<'py, PyInt>>,
    pub(super) dimension: Option<Bound<'py, PyInt>>,
}

/// Return the whole number of the key `key`, or `ValueError`, also for an
/// int that no `usize` holds.
fn whole(key: &str, value: Option<Bound<'_, PyInt>>) -> PyResult<Option<usize>> {
    value
        .map(|value| {
            value
                .extract::<usize>()
                .map_err(|_| PyValueError::new_err(format!("{key}: {value} is not a whole number")))
        })
        .transpose()
}

impl Args<'_> {
    /// Return the keys of these arguments. A value that has not the type
    /// of its key raises `ValueError`, which names the key.
    fn settings(self) -> PyResult<Settings> {
        let provider = match self.provider {
            Some(text) => Some(text.parse().map_err(PyValueError::new_err)?),
            None => None,
        };
        let pooling = match self.pooling {
            Some(text) => Some(text.parse().map_err(PyValueError::new_err)?),
            None => None,
        };
        let timeout = match self.timeout {
            Some(seconds) => Some(
                Duration::try_from_secs_f64(seconds)
                    .map_err(|_| PyValueError::new_err("embed-timeout: more than 0 seconds"))?,
            ),
            None => None,
        };
        Ok(Settings {
            provider,
            model: self.model,
            endpoint: self.endpoint,
            request_model: self.request_model,
            token_file: self.token_file,
            remote: self.remote,
            tls_ca: self.tls_ca,
            batch: whole("embed-batch", self.batch)?,
            request_bytes: whole("embed-request-bytes", self.request_bytes)?,
            concurrency: whole("embed-concurrency", self.concurrency)?,
            timeout,
            retries: whole("embed-retries", self.retries)?
                .map(|n| {
                    u32::try_from(n)
                        .map_err(|_| PyValueError::new_err("embed-retries: too many retries"))
                })
                .transpose()?,
            model_dir: self.model_dir,
            threads: whole("embed-threads", self.threads)?,
            pooling,
            query_prefix: self.query_prefix,
            passage_prefix: self.passage_prefix,
            max_tokens: whole("embed-max-tokens", self.max_tokens)?,
            dimension: whole("embed-dimension", self.dimension)?,
        })
    }

    /// Check the keys, read their files, make the provider and log its
    /// start line under the logger `zoe.storage`, at WARN for the stub. It
    /// sends no request. Keys that do not agree raise `ValueError`; a
    /// remote host without `embed-remote`, a key file or a model directory
    /// that does not read and an `https` endpoint without certificates
    /// raise `StorageError`.
    /// Without a key, return `None`.
    pub(super) fn open(self, py: Python<'_>) -> PyResult<Option<Embedder>> {
        let settings = self.settings()?;
        let embedder = py
            .detach(|| settings.open())
            .map_err(|refused| match refused {
                Refused::Key(text) => PyValueError::new_err(text),
                Refused::Remote(text) | Refused::Open(text) => errors::storage_failure(py, text),
            })?;
        if let Some(embedder) = &embedder {
            let logger = py
                .import("logging")
                .and_then(|logging| logging.call_method1("getLogger", ("zoe.storage",)));
            if let Ok(logger) = logger {
                let level = if embedder.warns() { "warning" } else { "info" };
                let _ = logger.call_method1(level, ("%s", embedder.start_line()));
            }
        }
        Ok(embedder)
    }
}

/// Return the counts of the provider `embedder` (ADR 0072, section 9) as
/// a dict, or `None` without a provider: `provider`, `model`, `remote`,
/// `zoe_embed_latency_seconds` with the buckets, the count and the sum of
/// each role, and `zoe_vectors_remote_bytes_total`.
pub(super) fn counts<'py>(
    py: Python<'py>,
    embedder: Option<&Embedder>,
) -> PyResult<Option<Bound<'py, PyDict>>> {
    let Some(embedder) = embedder else {
        return Ok(None);
    };
    let counters = embedder.counters();
    let dict = PyDict::new(py);
    dict.set_item("provider", embedder.kind().name())?;
    dict.set_item("model", embedder.model())?;
    dict.set_item("remote", embedder.is_remote())?;
    let latency = PyDict::new(py);
    for role in Role::ALL {
        let times = counters.latency(role);
        let one = PyDict::new(py);
        one.set_item("buckets", times.buckets)?;
        one.set_item("count", times.count)?;
        one.set_item("sum", times.sum)?;
        latency.set_item(role.name(), one)?;
    }
    dict.set_item("zoe_embed_latency_seconds", latency)?;
    dict.set_item("zoe_vectors_remote_bytes_total", counters.sent_bytes())?;
    Ok(Some(dict))
}
