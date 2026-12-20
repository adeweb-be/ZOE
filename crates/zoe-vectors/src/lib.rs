//! Native retrieval: versioned passages, embedding providers, the
//! `VectorIndex` trait and hybrid search.
//!
//! The embedding providers (ADR 0072): the trait (`provider`), the
//! endpoint (`endpoint`), the stub (`stub`), their counters (`metrics`),
//! and the keys that make the provider of a store (`settings`). A provider
//! is blocking: the crate has no async runtime, and a provider starts no
//! thread outside a call.
//!
//! The local ONNX provider (`onnx`), in a build with the feature `onnx`:
//! a model directory, its tokenizer and its graph on tract, in the
//! process. Its threads exist only during a call.
//!
//! The vector index (ADR 0073): the trait and its types (`index`), the
//! backend `builtin` with its exact search, its graph and its file
//! (`builtin`), the index holder of a store and its search as of a tid
//! (`index::holder`), and the policy of the vectors of a catalog
//! (`policy`). The holder starts its threads when a host starts it, never
//! at import.

pub mod builtin;
pub mod endpoint;
pub mod index;
pub mod metrics;
pub mod policy;
pub mod provider;
pub mod settings;
pub mod stub;

pub mod onnx;

pub use provider::{EmbedError, Outcome, Provider, Refusal, Role, Stop};
pub use settings::{Embedder, Kind, Refused, Settings};
