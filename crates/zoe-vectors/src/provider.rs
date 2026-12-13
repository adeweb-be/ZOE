//! The trait of an embedding provider, and what a call gives back.

use std::fmt;

/// What a text is for. A model can put a prefix before a query or a
/// passage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// The text of a search.
    Query,
    /// A passage of a stored text.
    Passage,
}

/// The reason why a provider refuses one text. The other texts of the
/// call still get their vectors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// A short reason, with no text of the input.
    pub reason: String,
}

/// The outcome for one text: its vector, or a refusal.
pub type Outcome = Result<Vec<f32>, Refusal>;

/// A call that gives no vector at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EmbedError {
    /// No answer: a refused connection, a time-out, a status 429 or 5xx
    /// after the retries, or a runtime that does not load. A later call
    /// can succeed.
    Unavailable(String),
    /// An answer that does not keep the protocol: a wrong count, a wrong
    /// dimension, a component that is not finite. A later call fails the
    /// same way until the operator changes the provider.
    Invalid(String),
}

impl fmt::Display for EmbedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(reason) => write!(f, "embedding provider unavailable: {reason}"),
            Self::Invalid(reason) => write!(f, "embedding provider answer not valid: {reason}"),
        }
    }
}

impl std::error::Error for EmbedError {}

/// What embeds texts. A provider is blocking, and safe to call from
/// several threads at once.
pub trait Provider: Send + Sync {
    /// The id of the model, as the policy of `zoe.vectors` lists it.
    fn model(&self) -> &str;

    /// The dimension of each vector. `None` until the provider knows it.
    fn dimension(&self) -> Option<usize>;

    /// The most texts of one call. A caller cuts a longer list.
    fn max_batch(&self) -> usize;

    /// Embed `texts` for `role`. Each outcome is a vector of unit length,
    /// in the order of the texts, or a refusal of that text.
    fn embed(&self, role: Role, texts: &[&str]) -> Result<Vec<Outcome>, EmbedError>;
}

/// Make `vector` unit length. Fail when a component is not finite, or
/// when the vector is zero.
pub fn normalise(vector: &mut [f32]) -> Result<(), String> {
    if vector.iter().any(|v| !v.is_finite()) {
        return Err("a component is not finite".into());
    }
    let norm = vector.iter().map(|v| v * v).sum::<f32>().sqrt();
    if norm == 0.0 || !norm.is_finite() {
        return Err("the vector has no length".into());
    }
    vector.iter_mut().for_each(|v| *v /= norm);
    Ok(())
}

/// Check that `outcomes` holds one entry for each of `count` texts, and
/// that each vector has `dimension` components.
pub fn check(outcomes: &[Outcome], count: usize, dimension: usize) -> Result<(), EmbedError> {
    if outcomes.len() != count {
        return Err(EmbedError::Invalid(format!(
            "{} vectors for {count} texts",
            outcomes.len()
        )));
    }
    for vector in outcomes.iter().flatten() {
        if vector.len() != dimension {
            return Err(EmbedError::Invalid(format!(
                "a vector of {} components, not {dimension}",
                vector.len()
            )));
        }
    }
    Ok(())
}
