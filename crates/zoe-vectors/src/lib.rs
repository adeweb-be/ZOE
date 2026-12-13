//! Native retrieval: versioned passages, embedding providers, the
//! `VectorIndex` trait and hybrid search.
//!
//! This branch holds the prototype of the spike of the passages: the cut of
//! a text into passages, the policy of a catalog, a stub provider, and the
//! follower that puts the vectors of the live texts into the store.

pub mod chunk;
pub mod follow;
pub mod policy;
pub mod provider;
