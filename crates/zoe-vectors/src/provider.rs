//! The provider of the embeddings, and a stub for the spike.

use xxhash_rust::xxh3::xxh3_64;

/// What embeds the passages.
pub trait Provider: Send + Sync {
    /// The id of the model: the model part of each key of `vectors`.
    fn model(&self) -> &str;
    /// The dimension of each vector.
    fn dimension(&self) -> usize;
    /// Return the vector of each text, in order.
    fn embed(&self, texts: &[&str]) -> Vec<Vec<f32>>;
}

/// A provider with no model: the vector of a text is a unit vector that
/// a hash of the text seeds. One text always gives one vector.
pub struct Stub {
    model: String,
    dimension: usize,
}

impl Stub {
    /// Return a stub of `dimension` components, with the model id
    /// `stub-<dimension>`.
    pub fn new(dimension: usize) -> Self {
        Self {
            model: format!("stub-{dimension}"),
            dimension,
        }
    }
}

/// Return the next value of the splitmix64 sequence of `state`.
fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl Provider for Stub {
    fn model(&self) -> &str {
        &self.model
    }

    fn dimension(&self) -> usize {
        self.dimension
    }

    fn embed(&self, texts: &[&str]) -> Vec<Vec<f32>> {
        texts
            .iter()
            .map(|text| {
                let mut state = xxh3_64(text.as_bytes());
                let mut vector: Vec<f32> = (0..self.dimension)
                    .map(|_| (splitmix(&mut state) >> 40) as f32 / (1u64 << 24) as f32 - 0.5)
                    .collect();
                let norm = vector
                    .iter()
                    .map(|v| v * v)
                    .sum::<f32>()
                    .sqrt()
                    .max(f32::MIN_POSITIVE);
                vector.iter_mut().for_each(|v| *v /= norm);
                vector
            })
            .collect()
    }
}
