//! The replication port (ADR 0075): `--replication-listen` opens it, and a
//! server gives its stores there as streams.
//!
//! `leader` serves the port. `message` holds the messages of the stream.
//! `reader` reads a stream, and `backup` writes it into a dump, for
//! `zoe backup --server`. `terms` decides what a store does to follow a
//! leader, and `start` what a server does with its stores when it starts.

mod backup;
mod leader;
mod message;
mod reader;
#[cfg_attr(not(test), expect(dead_code))]
mod start;
#[cfg_attr(not(test), expect(dead_code))]
mod terms;

pub(crate) use backup::{Settings, backup};
pub(crate) use leader::{Leader, STREAMS, serve};
