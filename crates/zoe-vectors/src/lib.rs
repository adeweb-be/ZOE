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
//! The passages and their vectors (ADR 0071): the cut of a text
//! (`chunk`), the policy of the vectors of a catalog (`policy`), and the
//! follower that embeds the live texts and puts their vectors
//! (`follower`). The follower starts its thread when a host starts it,
//! never at import.
//!
//! The vector index (ADR 0073): the trait and its types (`index`), the
//! backend `builtin` with its exact search, its graph and its file
//! (`builtin`), and the index holder of a store and its search as of a tid
//! (`index::holder`). The holder starts its threads when a host starts it,
//! never at import.
//!
//! The rebuild of the vectors and of the vector indexes of a store that
//! no process holds (`rebuild`), for `zoe catalog rebuild-vectors`.

pub mod builtin;
pub mod chunk;
pub mod endpoint;
pub mod follower;
pub mod index;
pub mod metrics;
pub mod policy;
pub mod provider;
pub mod rebuild;
pub mod settings;
pub mod stub;

pub mod onnx;

pub use provider::{EmbedError, Outcome, Provider, Refusal, Role, Stop, embed_query};
pub use settings::{Embedder, Kind, Refused, Settings};
