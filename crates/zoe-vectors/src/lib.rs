//! Native retrieval: versioned passages, embedding providers, the
//! `VectorIndex` trait and hybrid search.
//!
//! The embedding providers (ADR 0072): the trait (`provider`), the
//! endpoint (`endpoint`), the stub (`stub`), their counters (`metrics`),
//! and the keys that make the provider of a store (`settings`). A provider
//! is blocking: the crate has no async runtime and starts no thread.

pub mod endpoint;
pub mod metrics;
pub mod provider;
pub mod settings;
pub mod stub;

pub use provider::{EmbedError, Outcome, Provider, Refusal, Role, Stop};
pub use settings::{Embedder, Kind, Refused, Settings};
