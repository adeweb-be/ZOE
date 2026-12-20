//! Native retrieval: versioned passages, embedding providers, the
//! `VectorIndex` trait and hybrid search.
//!
//! The embedding providers (ADR 0072): the trait (`provider`), the
//! endpoint (`endpoint`), the stub (`stub`), their counters (`metrics`),
//! and the keys that make the provider of a store (`settings`). A provider
//! is blocking: the crate has no async runtime, and a provider starts no
//! thread.
//!
//! The passages and their vectors (ADR 0071): the cut of a text
//! (`chunk`), the policy of the vectors of a catalog (`policy`), and the
//! follower that embeds the live texts and puts their vectors
//! (`follower`). The follower starts its thread when a host starts it,
//! never at import.

pub mod chunk;
pub mod endpoint;
pub mod follower;
pub mod metrics;
pub mod policy;
pub mod provider;
pub mod settings;
pub mod stub;

pub use provider::{EmbedError, Outcome, Provider, Refusal, Role, Stop};
pub use settings::{Embedder, Kind, Refused, Settings};
