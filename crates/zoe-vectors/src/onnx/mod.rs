//! The local ONNX provider (ADR 0072, section 4): the value `onnx` of
//! `embed-provider`, in a build with the feature `onnx`.
//!
//! The keys of the provider exist in every build, so `Pooling` and the
//! defaults are here. The provider, its graph on tract and its tokenizer
//! are in a build with the feature only. A build without it refuses
//! `embed-provider onnx`, and the message names the feature.

use std::str::FromStr;
use std::thread;

use crate::settings::Refused;

#[cfg(feature = "onnx")]
mod graph;
#[cfg(feature = "onnx")]
mod provider;

#[cfg(feature = "onnx")]
pub use provider::{Onnx, OnnxConfig};

/// The most texts of one run of the graph, by default.
pub const BATCH: usize = 1;

/// The most threads of one call, by default, before the bound of the
/// cores of the machine.
pub const THREADS: usize = 4;

/// The most tokens of one text, by default.
pub const MAX_TOKENS: usize = 512;

/// The default of `embed-threads`: `THREADS`, at most the cores of the
/// machine.
pub fn threads() -> usize {
    let cores = thread::available_parallelism().map_or(1, usize::from);
    THREADS.min(cores)
}

/// Tell if this build has the ONNX provider.
pub const fn in_this_build() -> bool {
    cfg!(feature = "onnx")
}

/// The refusal of `embed-provider onnx` in a build without the feature.
pub(crate) fn not_in_this_build() -> Refused {
    Refused::Key(
        "embed-provider onnx needs a build with the feature onnx: this build has no ONNX \
         provider"
            .into(),
    )
}

/// How the vectors of the tokens of a text become one vector: the value
/// of `embed-pooling`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pooling {
    /// The vector of the first token.
    Cls,
    /// The mean of the vectors of the tokens that the attention mask
    /// keeps.
    Mean,
}

impl Pooling {
    /// The value of `embed-pooling`.
    pub fn name(self) -> &'static str {
        match self {
            Pooling::Cls => "cls",
            Pooling::Mean => "mean",
        }
    }
}

impl FromStr for Pooling {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text.trim() {
            "cls" => Ok(Pooling::Cls),
            "mean" => Ok(Pooling::Mean),
            _ => Err(format!("embed-pooling: {text} is not cls or mean")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pooling_reads_its_two_values() {
        assert_eq!("cls".parse(), Ok(Pooling::Cls));
        assert_eq!(" mean ".parse(), Ok(Pooling::Mean));
        let error = "max".parse::<Pooling>().unwrap_err();
        assert!(error.starts_with("embed-pooling"), "{error}");
        assert!((1..=THREADS).contains(&threads()));
    }
}
