//! The follower of the vectors of `zoe.Storage` (ADR 0071, section 6): its
//! settings, its log lines and its counts.
//!
//! The follower runs in a thread of the catalog mirrors, with no Python
//! thread state. It queues its log lines. The storage writes them to the
//! logger `zoe.vectors` at each commit and at each `_catalog_counts`.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use zoe_vectors::Embedder;
use zoe_vectors::follower::{Config, Counts, Level, Model};

use crate::logs;

/// The most lines that the queue holds. A line past it replaces the
/// oldest one.
const MOST_LINES: usize = 1_000;

/// The log lines of the follower that Python did not log yet.
#[derive(Default)]
pub(super) struct Lines(Mutex<VecDeque<(Level, String)>>);

impl Lines {
    fn push(&self, level: Level, text: &str) {
        let mut lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if lines.len() >= MOST_LINES {
            lines.pop_front();
        }
        lines.push_back((level, text.to_owned()));
    }

    fn take(&self) -> VecDeque<(Level, String)> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// The settings of the follower of a storage with the provider
/// `embedder`, or `None` without a provider. A read-only storage starts no
/// follower.
pub(super) fn config(
    embedder: Option<&Arc<Embedder>>,
    read_only: bool,
    lines: &Arc<Lines>,
) -> Option<Config> {
    let embedder = embedder?;
    if !read_only {
        logs::followed();
    }
    let lines = Arc::clone(lines);
    Some(Config {
        models: vec![Model::of(embedder)],
        read_only,
        log: Some(Arc::new(move |level, text| lines.push(level, text))),
        ..Config::default()
    })
}

/// Write the queued lines of the follower to the logger `zoe.vectors`.
pub(super) fn log(py: Python<'_>, lines: &Lines) {
    let lines = lines.take();
    if lines.is_empty() {
        return;
    }
    let Ok(logger) = py
        .import("logging")
        .and_then(|logging| logging.call_method1("getLogger", ("zoe.vectors",)))
    else {
        return;
    };
    for (level, text) in lines {
        let method = match level {
            Level::Info => "info",
            Level::Warn => "warning",
            Level::Error => "error",
        };
        let _ = logger.call_method1(method, ("%s", text));
    }
}

/// Return the counts of the follower as a dict: `off`, why no follower
/// runs or `None`; `catalogs`, by the 8 bytes of the oid of each catalog
/// with a key in `zoe.vectors`, its `invalid` reason or `None` and its
/// `models`; and `zoe_vectors_puts_total`, by model and outcome. Each model
/// of a catalog gives `state`, `reason`, `consumer`, `position` (8 bytes or
/// `None`), `zoe_vectors_lag_tids`, `zoe_vectors_lag_seconds`, `put`,
/// `miss`, `refused`, `embedded` and `copied`.
pub(super) fn counts<'py>(py: Python<'py>, counts: &Counts) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("off", counts.off.as_deref())?;
    let catalogs = PyDict::new(py);
    for c in &counts.catalogs {
        let one = PyDict::new(py);
        one.set_item("invalid", c.invalid.as_deref())?;
        let models = PyDict::new(py);
        for m in &c.models {
            let lane = PyDict::new(py);
            lane.set_item("state", m.state)?;
            lane.set_item("reason", m.reason.as_deref())?;
            lane.set_item("consumer", m.consumer.as_deref())?;
            lane.set_item(
                "position",
                m.position.map(|p| PyBytes::new(py, &p.to_be_bytes())),
            )?;
            lane.set_item("zoe_vectors_lag_tids", m.lag_tids)?;
            lane.set_item("zoe_vectors_lag_seconds", m.lag_seconds)?;
            lane.set_item("put", m.put)?;
            lane.set_item("miss", m.miss)?;
            lane.set_item("refused", m.refused)?;
            lane.set_item("embedded", m.embedded)?;
            lane.set_item("copied", m.copied)?;
            models.set_item(&m.model, lane)?;
        }
        one.set_item("models", models)?;
        catalogs.set_item(PyBytes::new(py, &c.catalog.to_be_bytes()), one)?;
    }
    out.set_item("catalogs", catalogs)?;
    let puts = PyDict::new(py);
    for (model, p) in &counts.puts {
        let one = PyDict::new(py);
        one.set_item("put", p.put)?;
        one.set_item("miss", p.miss)?;
        one.set_item("refused", p.refused)?;
        puts.set_item(model, one)?;
    }
    out.set_item("zoe_vectors_puts_total", puts)?;
    Ok(out)
}
