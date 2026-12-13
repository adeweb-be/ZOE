//! Native retrieval: versioned passages, embedding providers, the
//! `VectorIndex` trait and hybrid search.
//!
//! The prototype of the embedding providers: the trait, the stub of the
//! tests, the endpoint, and the ONNX provider behind its feature.

pub mod chunk;
pub mod endpoint;
#[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
pub mod onnx;
pub mod provider;
pub mod stub;
pub mod testing;
