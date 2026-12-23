//! The helpers that the integration tests of `zoe-core` share: the data
//! that the tests write, and the checks of what a store holds. `tests/support`
//! holds the instruments of the tests: a clock and a filesystem that count,
//! a seeded generator and a reader of the write-ahead log.
//!
//! - `blobs`: the commit, the restore and the read of a blob.
//! - `commits`: a commit of one object or of one namespace row, an undo, the
//!   messages of the outbox.
//! - `files`: the files of a store, on disk and in a `MemVfs`.
//! - `frames`: the stored frames, the damage of a frame, the walk of a store
//!   and the scrub.
//! - `gate`: a point that stops the thread of a finish.
//! - `pairs`: a leader and its standby, and the stream between them.
//! - `pickles`: the records that the tests store, and bytes that no codec
//!   shrinks.
//! - `stores`: the options and the opens of a store.
//! - `texts`: the text deltas and the vectors of a text.
//! - `trees`: the records of a BTree and the policy of the split merge.

// Each test binary uses a part of the helpers.
#![allow(dead_code)]

pub mod blobs;
pub mod commits;
pub mod files;
pub mod frames;
pub mod gate;
pub mod pairs;
pub mod pickles;
pub mod stores;
pub mod texts;
pub mod trees;
