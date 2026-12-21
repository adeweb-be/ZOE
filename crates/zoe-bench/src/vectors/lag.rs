//! The scenario `lag`: the lag of the follower of the vectors under a
//! write load (ADR 0072, section 11, G4).
//!
//! The scenario reads `GET /metrics` of the admin port of `zoe serve` at a
//! fixed interval for a fixed time, while another process writes. Each
//! sample takes the largest `zoe_vectors_lag_seconds` and the largest
//! `zoe_vectors_lag_tids` over the catalogs and the models. The result
//! gives the p50, the p99 and the maximum of both, and the commits of
//! `zoe_commits_total` in the window and their rate. After the window, the
//! follower must catch up: the scenario waits until each
//! `zoe_vectors_lag_tids` is 0, and fails after the drain timeout. So a
//! server whose follower cannot reach its provider fails the run.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};

use super::{Error, spread};
use crate::catalog::server::scrape;

/// The gauge of the age of the oldest transaction behind the follower.
pub const LAG_SECONDS: &str = "zoe_vectors_lag_seconds";
/// The gauge of the transactions behind the follower.
pub const LAG_TIDS: &str = "zoe_vectors_lag_tids";
/// The counter of the commits of `tpc_finish`.
pub const COMMITS: &str = "zoe_commits_total";

/// The settings of `lag`.
#[derive(Clone, Debug)]
pub struct LagSettings {
    /// The admin address of `zoe serve`.
    pub admin: SocketAddr,
    /// The time of the window, in seconds.
    pub seconds: f64,
    /// The time between two samples.
    pub interval: Duration,
    /// The longest wait for the gauges of the follower before the window.
    pub ready_timeout: Duration,
    /// The longest wait for the follower to catch up after the window.
    pub drain_timeout: Duration,
}

/// Each value of the samples of the metric `name` in `text`, whatever
/// their labels.
pub fn values(text: &str, name: &str) -> Vec<f64> {
    text.lines()
        .filter_map(|line| {
            let rest = line.strip_prefix(name)?;
            if !(rest.starts_with('{') || rest.starts_with(' ')) {
                return None;
            }
            let (_, value) = rest.rsplit_once(' ')?;
            value.trim().parse().ok()
        })
        .collect()
}

fn largest(values: &[f64]) -> f64 {
    values.iter().copied().fold(0.0, f64::max)
}

async fn read(admin: SocketAddr) -> Result<String, Error> {
    scrape(admin)
        .await
        .map_err(|e| Error::Run(format!("the admin port does not answer: {e}")))
}

/// Run `lag` and return its entry of `scenarios`.
pub async fn lag(settings: LagSettings) -> Result<Json, Error> {
    let started = Instant::now();
    let mut text = loop {
        let found = scrape(settings.admin).await.ok();
        if let Some(text) = found.filter(|text| !values(text, LAG_SECONDS).is_empty()) {
            break text;
        }
        if started.elapsed() >= settings.ready_timeout {
            return Err(Error::Run(format!(
                "no {LAG_SECONDS} on the admin port after {:.0} s: the server has no \
                 follower of the vectors",
                settings.ready_timeout.as_secs_f64()
            )));
        }
        tokio::time::sleep(settings.interval).await;
    };
    let first = values(&text, COMMITS).iter().sum::<f64>();
    let window = Instant::now();
    let mut seconds = Vec::new();
    let mut tids = Vec::new();
    loop {
        let lag_seconds = values(&text, LAG_SECONDS);
        let lag_tids = values(&text, LAG_TIDS);
        if lag_seconds.is_empty() || lag_tids.is_empty() {
            return Err(Error::Run(format!(
                "the follower of the vectors left the metrics after {:.0} s",
                window.elapsed().as_secs_f64()
            )));
        }
        seconds.push(largest(&lag_seconds));
        tids.push(largest(&lag_tids));
        let next = settings.interval * u32::try_from(seconds.len()).unwrap_or(u32::MAX);
        if next.as_secs_f64() > settings.seconds {
            break;
        }
        tokio::time::sleep(next.saturating_sub(window.elapsed())).await;
        text = read(settings.admin).await?;
    }
    let elapsed = window.elapsed().as_secs_f64();
    let commits = values(&text, COMMITS).iter().sum::<f64>() - first;
    let drain = Instant::now();
    loop {
        let behind = largest(&values(&text, LAG_TIDS));
        if behind == 0.0 {
            break;
        }
        if drain.elapsed() >= settings.drain_timeout {
            return Err(Error::Run(format!(
                "the follower of the vectors is {behind} transactions behind {:.0} s after \
                 the window",
                settings.drain_timeout.as_secs_f64()
            )));
        }
        tokio::time::sleep(settings.interval).await;
        text = read(settings.admin).await?;
    }
    Ok(json!({
        "name": "lag",
        "seconds": elapsed,
        "samples": seconds.len(),
        "commits": commits.max(0.0) as u64,
        "commits_per_second": if elapsed > 0.0 { commits.max(0.0) / elapsed } else { 0.0 },
        "lag_seconds": spread(&seconds),
        "lag_tids": spread(&tids),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_values_of_a_metric_come_from_each_of_its_samples() {
        let text = "# HELP zoe_vectors_lag_seconds The age.\n\
                    # TYPE zoe_vectors_lag_seconds gauge\n\
                    zoe_vectors_lag_seconds{storage=\"1\",catalog=\"0000000000000005\",model=\"m\"} 2.5\n\
                    zoe_vectors_lag_seconds{storage=\"1\",catalog=\"0000000000000006\",model=\"m\"} 0\n\
                    zoe_vectors_lag_seconds_other 9\n\
                    zoe_commits_total 12\n";
        assert_eq!(values(text, LAG_SECONDS), vec![2.5, 0.0]);
        assert_eq!(values(text, COMMITS), vec![12.0]);
        assert!(values(text, LAG_TIDS).is_empty());
    }
}
