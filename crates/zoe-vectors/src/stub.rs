//! The stub provider (ADR 0072, section 6): the value `stub` of
//! `embed-provider`, in every build.
//!
//! The vector of a text comes from its words. Each word, in lower case,
//! adds +1 or -1 to one component that xxh3-64 of the word picks. Then the
//! vector becomes unit length. When the signs of the words cancel out, the
//! word with the smallest hash gives the vector alone. So texts that share
//! words give near vectors, and one text gives the same bits on every
//! machine and in every build. Only a text with no word is refused. The
//! vectors carry no meaning: the model id is always `stub-<dimension>`, so
//! they never stand under the id of a real model.

use std::sync::Arc;
use std::time::Instant;

use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::metrics::Counters;
use crate::provider::{EmbedError, Outcome, Provider, Refusal, Role, Stop, normalise};

/// The seed of the hash of a word. A change of it changes every vector.
const SEED: u64 = 0x5a4f_455f_5354_5542;

/// The most texts of one call of the stub.
const MAX_BATCH: usize = 256;

/// The stub provider.
#[derive(Debug)]
pub struct Stub {
    model: String,
    dimension: usize,
    counters: Arc<Counters>,
}

impl Stub {
    /// A stub of `dimension` components, 1 or more, with the model id
    /// `stub-<dimension>`.
    pub fn new(dimension: usize) -> Self {
        assert!(dimension > 0, "a stub needs one component or more");
        Self {
            model: format!("stub-{dimension}"),
            dimension,
            counters: Arc::default(),
        }
    }

    /// The counters of the stub. It sends no byte.
    pub fn counters(&self) -> &Arc<Counters> {
        &self.counters
    }

    /// The vector of one text, or a refusal when the text has no word.
    pub fn vector(&self, text: &str) -> Outcome {
        let mut vector = vec![0f32; self.dimension];
        let mut smallest: Option<u64> = None;
        for word in text.split(|c: char| !c.is_alphanumeric()) {
            if word.is_empty() {
                continue;
            }
            let hash = xxh3_64_with_seed(word.to_lowercase().as_bytes(), SEED);
            let (index, sign) = self.place(hash);
            vector[index] += sign;
            smallest = Some(smallest.map_or(hash, |s| s.min(hash)));
        }
        let Some(smallest) = smallest else {
            return Err(Refusal {
                reason: "no word".into(),
            });
        };
        // Words whose signs cancel out leave a vector of no length. The word
        // with the smallest hash then gives the vector alone, whatever the
        // order of the words.
        if vector.iter().all(|v| *v == 0.0) {
            let (index, sign) = self.place(smallest);
            vector[index] = sign;
        }
        normalise(&mut vector).map_err(|reason| Refusal { reason })?;
        Ok(vector)
    }

    /// The component and the sign of a word, from the hash of the word.
    fn place(&self, hash: u64) -> (usize, f32) {
        let index = usize::try_from(hash % self.dimension as u64).unwrap_or(0);
        (index, if hash >> 63 == 0 { 1.0 } else { -1.0 })
    }
}

impl Provider for Stub {
    fn model(&self) -> &str {
        &self.model
    }

    fn dimension(&self) -> Option<usize> {
        Some(self.dimension)
    }

    fn max_batch(&self) -> usize {
        MAX_BATCH
    }

    fn embed(&self, role: Role, texts: &[&str], stop: &Stop) -> Result<Vec<Outcome>, EmbedError> {
        let start = Instant::now();
        let outcomes = if stop.is_stopped() {
            Err(EmbedError::Stopped)
        } else {
            Ok(texts.iter().map(|text| self.vector(text)).collect())
        };
        self.counters.observe(role, start.elapsed());
        outcomes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::cosine;

    #[test]
    fn a_text_with_no_word_is_refused() {
        let stub = Stub::new(16);
        let outcomes = stub
            .embed(Role::Passage, &["...", "one word"], &Stop::never())
            .unwrap();
        assert!(outcomes[0].is_err());
        assert!(outcomes[1].is_ok());
    }

    #[test]
    fn a_text_whose_words_cancel_out_gets_a_vector() {
        // The signs of these four words cancel out in 8 components.
        let stub = Stub::new(8);
        let a = stub.vector("budget before its removal.").unwrap();
        let b = stub.vector("Removal its before BUDGET").unwrap();
        assert_eq!(a, b);
        assert!((cosine(&a, &a) - 1.0).abs() < 1e-6);
        let outcomes = stub
            .embed(
                Role::Passage,
                &["budget before its removal."],
                &Stop::never(),
            )
            .unwrap();
        assert_eq!(outcomes[0].as_ref().unwrap(), &a);
    }

    #[test]
    fn case_and_order_do_not_change_the_vector() {
        let stub = Stub::new(8);
        let a = stub.vector("alpha beta gamma").unwrap();
        let b = stub.vector("Gamma, BETA; alpha.").unwrap();
        assert_eq!(a, b);
        assert!((cosine(&a, &a) - 1.0).abs() < 1e-6);
    }
}
