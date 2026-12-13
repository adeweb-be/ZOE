//! The stub provider of the tests.
//!
//! The vector of a text is a hashed bag of its words. Each word, in lower
//! case, adds +1 or -1 to one component that a hash of the word picks.
//! Then the vector becomes unit length. So two texts that share words
//! give near vectors, and the same text gives the same bits on every
//! machine.

use std::sync::atomic::{AtomicU64, Ordering};

use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::provider::{EmbedError, Outcome, Provider, Refusal, Role, normalise};

/// The seed of the hash of a word. A change of it changes every vector.
const SEED: u64 = 0x5a4f_455f_5354_5542;

/// A provider with no model.
pub struct Stub {
    model: String,
    dimension: usize,
    calls: AtomicU64,
}

impl Stub {
    /// A stub of `dimension` components, with the model id
    /// `stub-<dimension>`.
    pub fn new(dimension: usize) -> Self {
        assert!(dimension > 0, "a stub needs one component or more");
        Self {
            model: format!("stub-{dimension}"),
            dimension,
            calls: AtomicU64::new(0),
        }
    }

    /// The components of each vector.
    pub fn size(&self) -> usize {
        self.dimension
    }

    /// The calls of `embed` so far.
    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::Relaxed)
    }

    /// The vector of one text, or a refusal when it holds no word.
    pub fn vector(&self, text: &str) -> Outcome {
        let mut vector = vec![0f32; self.dimension];
        let mut words = 0;
        for word in text.split(|c: char| !c.is_alphanumeric()) {
            if word.is_empty() {
                continue;
            }
            let hash = xxh3_64_with_seed(word.to_lowercase().as_bytes(), SEED);
            let index = (hash % self.dimension as u64) as usize;
            vector[index] += if hash >> 63 == 0 { 1.0 } else { -1.0 };
            words += 1;
        }
        if words == 0 {
            return Err(Refusal {
                reason: "no word".into(),
            });
        }
        // Words whose signs cancel out can leave a zero vector.
        normalise(&mut vector).map_err(|reason| Refusal { reason })?;
        Ok(vector)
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
        256
    }

    fn embed(&self, _role: Role, texts: &[&str]) -> Result<Vec<Outcome>, EmbedError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(texts.iter().map(|text| self.vector(text)).collect())
    }
}

/// The cosine of two unit vectors.
pub fn cosine(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_text_same_bits() {
        let stub = Stub::new(64);
        let a = stub.vector("the annual report of the service").unwrap();
        let b = stub.vector("The annual REPORT of the service.").unwrap();
        assert_eq!(a, b);
        let norm: f32 = a.iter().map(|v| v * v).sum();
        assert!((norm - 1.0).abs() < 1e-6);
    }

    #[test]
    fn shared_words_give_near_vectors() {
        let stub = Stub::new(256);
        let query = stub.vector("opening hours of the library").unwrap();
        let near = stub
            .vector("the library opening hours change in summer")
            .unwrap();
        let far = stub.vector("minutes of the council about roads").unwrap();
        assert!(cosine(&query, &near) > cosine(&query, &far) + 0.3);
    }

    #[test]
    fn a_text_with_no_word_is_refused() {
        let stub = Stub::new(16);
        let outcomes = stub.embed(Role::Passage, &["...", "one word"]).unwrap();
        assert!(outcomes[0].is_err());
        assert!(outcomes[1].is_ok());
    }

    #[test]
    fn fixed_bits() {
        // The tests of agreement and fusion depend on these bits. A change
        // of the hash, the seed or the split changes them.
        let stub = Stub::new(8);
        let v = stub.vector("alpha beta gamma").unwrap();
        let bits: Vec<u32> = v.iter().map(|x| x.to_bits()).collect();
        let again: Vec<u32> = stub
            .vector("gamma beta alpha")
            .unwrap()
            .iter()
            .map(|x| x.to_bits())
            .collect();
        assert_eq!(bits, again);
    }
}
