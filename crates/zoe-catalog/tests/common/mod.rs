//! The helpers that the integration tests of `zoe-catalog` share.
//!
//! - `data`: the files of `tests/data/`, their records and their plans, and
//!   the check of an answer of ZCatalog.
//! - `mirrors`: a store in memory, its mirrors, a commit and the wait for
//!   it.
//! - `model`: the values and the plans of a test on a `CatalogModel`, and
//!   the check against a fresh build.
//! - `trees`: the record of a tree or of a bucket, written again from its
//!   decoded state.
//! - `text`: the clauses of a text query, the deltas, and the mirrors of a
//!   store with its text indexes.

// Each test binary uses a part of the helpers.
#![allow(dead_code)]

pub mod data;
pub mod mirrors;
pub mod model;
pub mod text;
pub mod trees;
