//! The replication port (ADR 0075): `--replication-listen` opens it, and a
//! server gives its stores there as streams.
//!
//! `leader` serves the port, and `leading` holds the wait of a leader for
//! its standby. `message` holds the messages of the stream. `reader` reads a
//! stream. `backup` writes it into a dump, for `zoe backup --server`, and
//! `standby` into the store of a server that follows its peer. `lag` holds
//! the metrics of the replication. `terms` decides what a store does to
//! follow a leader, and `start` what a server does with its stores when it
//! starts. `role` runs the role of a server with a peer after these two, and
//! `port` tells what the replication port answers in each role. `reads` holds
//! the clients of the read port back until the leader published what they
//! read.

mod backup;
mod lag;
mod leader;
mod leading;
mod message;
mod port;
mod reader;
mod reads;
mod role;
mod standby;
mod start;
mod terms;

pub(crate) use backup::{Settings, backup};
pub(crate) use lag::{Lag, render};
pub(crate) use leader::{Leader, STREAMS, Security, serve};
pub(crate) use leading::Confirmations;
pub(crate) use port::{Doing, Port};
pub(crate) use reads::{Gate, Reads};
pub(crate) use role::{Decided, Host, Promotions, Role, Serving, Settings as RoleSettings};
pub(crate) use standby::{Opened, Opens, Shown, Stores, dial};

/// The other server of a pair.
#[derive(Clone, Debug)]
pub(crate) struct Peer {
    /// The address of its replication port, as `HOST:PORT`.
    pub(crate) address: String,
    /// The TLS of the connection. The certificate of the peer must be valid
    /// for the host of `address`.
    pub(crate) tls: Option<zoe_client::TlsOptions>,
}
