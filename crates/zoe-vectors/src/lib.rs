//! Native retrieval: versioned passages, embedding providers, the
//! `VectorIndex` trait and hybrid search.
//!
//! The prototype of the embedding providers: the trait, the stub of the
//! tests, the endpoint, and the ONNX provider behind its feature. The
//! prototype of the vector index: the trait, the backend `builtin` with its
//! exact search and its graph, the search as of a tid, and the fusion.

pub mod asof;
pub mod builtin;
pub mod chunk;
pub mod endpoint;
pub mod fusion;
pub mod hnsw;
pub mod index;
#[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
pub mod onnx;
pub mod provider;
pub mod simd;
pub mod stub;
pub mod testing;
