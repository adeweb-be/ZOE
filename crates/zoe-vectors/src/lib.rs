//! Native retrieval: versioned passages, embedding providers, the
//! `VectorIndex` trait and hybrid search.
//!
//! The vector index (ADR 0073): the trait and its types (`index`), the
//! backend `builtin` with its exact search, its graph and its file
//! (`builtin`), the index holder of a store and its search as of a tid
//! (`index::holder`), and the policy of the vectors of a catalog
//! (`policy`). The holder starts its thread when a host starts it, never
//! at import.

pub mod builtin;
pub mod index;
pub mod policy;
