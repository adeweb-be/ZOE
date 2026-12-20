//! The trait of an embedding provider, and what a call gives back (ADR
//! 0072, section 1).

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// What a text is for. A model can put a prefix before a query or a
/// passage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// The text of a search.
    Query,
    /// A passage of a stored text.
    Passage,
}

impl Role {
    /// The two roles, in the order of their metrics.
    pub const ALL: [Role; 2] = [Role::Query, Role::Passage];

    /// The name of the role in the label `role` of a metric.
    pub fn name(self) -> &'static str {
        match self {
            Role::Query => "query",
            Role::Passage => "passage",
        }
    }
}

/// The reason why a provider refuses one text. The other texts of the
/// call still get their vectors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// A short reason. It never quotes a text, an answer or a header.
    pub reason: String,
}

/// The outcome for one text: its vector of unit length, or a refusal.
pub type Outcome = Result<Vec<f32>, Refusal>;

/// A call that gives no outcome at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EmbedError {
    /// The provider cannot answer now: no connection, a time-out, a status
    /// 429, 502, 503 or 504 after the retries, a 401, 403 or 404, or a
    /// redirect. A later call can succeed.
    Unavailable(String),
    /// The configuration or the provider is wrong: the provider refused
    /// every text and the probe. A later call fails the same way until the
    /// operator changes the provider.
    Invalid(String),
    /// The stop of the call ended it.
    Stopped,
}

impl fmt::Display for EmbedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(reason) => write!(f, "embedding provider unavailable: {reason}"),
            Self::Invalid(reason) => write!(f, "embedding provider not valid: {reason}"),
            Self::Stopped => f.write_str("embedding call stopped"),
        }
    }
}

impl std::error::Error for EmbedError {}

/// The end of a call: a deadline, a stop flag, both or none.
#[derive(Clone, Debug, Default)]
pub struct Stop {
    deadline: Option<Instant>,
    flag: Option<Arc<AtomicBool>>,
}

/// The longest sleep between two reads of the stop flag.
const POLL: Duration = Duration::from_millis(10);

impl Stop {
    /// A stop that never comes.
    pub fn never() -> Self {
        Self::default()
    }

    /// A stop at `deadline`.
    pub fn at(deadline: Instant) -> Self {
        Self {
            deadline: Some(deadline),
            flag: None,
        }
    }

    /// A stop when `flag` becomes true.
    pub fn on(flag: Arc<AtomicBool>) -> Self {
        Self {
            deadline: None,
            flag: Some(flag),
        }
    }

    /// This stop, with the deadline `deadline` too.
    #[must_use]
    pub fn and_at(mut self, deadline: Instant) -> Self {
        self.deadline = Some(self.deadline.map_or(deadline, |d| d.min(deadline)));
        self
    }

    /// Tell if the call must end now.
    pub fn is_stopped(&self) -> bool {
        self.flag
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
            || self.deadline.is_some_and(|d| Instant::now() >= d)
    }

    /// The time left before the deadline, or `None` without a deadline.
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(Instant::now()))
    }

    /// Wait for `duration`, or less when the stop comes first. Return
    /// false when the stop came.
    pub fn wait(&self, duration: Duration) -> bool {
        let end = Instant::now() + duration;
        loop {
            if self.is_stopped() {
                return false;
            }
            let now = Instant::now();
            if now >= end {
                return true;
            }
            thread::sleep((end - now).min(POLL));
        }
    }
}

/// What embeds texts. A provider is blocking, and safe to call from
/// several threads at once.
pub trait Provider: Send + Sync {
    /// The model id, as the policy of `zoe.vectors` lists it.
    fn model(&self) -> &str;

    /// The dimension of each vector. `None` until the provider knows it.
    fn dimension(&self) -> Option<usize>;

    /// The most texts of one call. A caller cuts a longer list.
    fn max_batch(&self) -> usize;

    /// Embed `texts` for `role`. Give one outcome for each text, in the
    /// order of the texts: a vector of unit length, or a refusal of that
    /// text. `stop` ends the call early with `EmbedError::Stopped`.
    fn embed(&self, role: Role, texts: &[&str], stop: &Stop) -> Result<Vec<Outcome>, EmbedError>;
}

/// Make `vector` unit length. Fail when a component is not finite, or
/// when the vector has no length.
pub fn normalise(vector: &mut [f32]) -> Result<(), String> {
    if vector.iter().any(|v| !v.is_finite()) {
        return Err("a component is not finite".into());
    }
    let norm = vector
        .iter()
        .map(|&v| f64::from(v) * f64::from(v))
        .sum::<f64>()
        .sqrt();
    if norm == 0.0 || !norm.is_finite() {
        return Err("the vector has no length".into());
    }
    vector
        .iter_mut()
        .for_each(|v| *v = (f64::from(*v) / norm) as f32);
    Ok(())
}

/// The cosine of two vectors of unit length.
pub fn cosine(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// The deadline of the embedding of a query (ADR 0072, section 10). It
/// covers the wait for a place and the request. An endpoint also ends a
/// request at `embed-timeout`, so the deadline is the smaller of the two.
pub const QUERY_DEADLINE: Duration = Duration::from_secs(5);

/// Embed the text of a query with `provider`, with `Role::Query` and the
/// deadline `QUERY_DEADLINE`. A query gets no retry. The error is the
/// reason: a refusal of the text, a provider that is unavailable or not
/// valid, "busy", or "time-out". It never holds the text.
pub fn embed_query(provider: &dyn Provider, text: &str) -> Result<Vec<f32>, String> {
    let stop = Stop::at(Instant::now() + QUERY_DEADLINE);
    match provider.embed(Role::Query, &[text], &stop) {
        Ok(mut outcomes) if outcomes.len() == 1 => match outcomes.pop() {
            Some(Ok(vector)) => Ok(vector),
            Some(Err(refusal)) => Err(format!(
                "the provider refused the query: {}",
                refusal.reason
            )),
            None => Err("the provider gave no vector".to_owned()),
        },
        Ok(outcomes) => Err(format!(
            "the provider gave {} outcomes for one query",
            outcomes.len()
        )),
        Err(EmbedError::Stopped) => Err("time-out".to_owned()),
        Err(EmbedError::Unavailable(why)) => Err(format!("the provider is unavailable: {why}")),
        Err(EmbedError::Invalid(why)) => Err(format!("the provider is not valid: {why}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_flag_ends_a_wait_at_once() {
        let flag = Arc::new(AtomicBool::new(false));
        let stop = Stop::on(Arc::clone(&flag));
        assert!(stop.wait(Duration::from_millis(1)));
        flag.store(true, Ordering::Relaxed);
        let start = Instant::now();
        assert!(!stop.wait(Duration::from_secs(10)));
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn a_deadline_stops_and_bounds_the_time_left() {
        let stop = Stop::at(Instant::now() + Duration::from_secs(60));
        assert!(!stop.is_stopped());
        assert!(stop.remaining().unwrap() <= Duration::from_secs(60));
        let past = Stop::never().and_at(Instant::now());
        assert!(past.is_stopped());
        assert_eq!(Stop::never().remaining(), None);
    }

    #[test]
    fn a_vector_becomes_unit_length() {
        let mut v = vec![3.0, 4.0];
        normalise(&mut v).unwrap();
        assert!((cosine(&v, &v) - 1.0).abs() < 1e-6);
        assert!(normalise(&mut [0.0, 0.0]).is_err());
        assert!(normalise(&mut [f32::NAN, 1.0]).is_err());
    }
}
