//! The replication port (ADR 0075): `--replication-listen` opens it, and a
//! server gives its stores there as streams.
//!
//! `leader` serves the port, and `leading` holds the wait of a leader for
//! its standby. `message` holds the messages of the stream. `reader` reads a
//! stream, and `backup` writes it into a dump, for `zoe backup --server`.

mod backup;
mod leader;
mod leading;
mod message;
mod reader;

pub(crate) use backup::{Settings, backup};
pub(crate) use leader::{Leader, STREAMS, serve};
pub(crate) use leading::{Confirmations, Leading};

/// The other server of a pair.
#[derive(Clone, Debug)]
pub(crate) struct Peer {
    /// The address of its replication port, as `HOST:PORT`.
    pub(crate) address: String,
    /// The TLS of the connection. The certificate of the peer must be valid
    /// for the host of `address`.
    pub(crate) tls: Option<zoe_client::TlsOptions>,
}
