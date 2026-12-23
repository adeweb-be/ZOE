//! The `zoe` command and the `zoe serve` process.
//!
//! [`cli`] parses the command line and runs the subcommands. The binary
//! `zoe` and the console script of the `zoedb` wheel both call
//! [`cli::main`].
//!
//! `zoe serve` is a tokio server that speaks the ZEO 6 msgpack protocol, so
//! that an unmodified `ZEO.ClientStorage` connects. Its code compiles only
//! with the feature `serve`. This crate uses tokio only under that
//! feature, for `zoe serve` and for `zoe mcp`, so the extension module
//! never links it. It has no Python inside.
//!
//! With `ZOE_OTLP_ENDPOINT` set, `zoe serve` exports its spans over OTLP
//! (`telemetry`).
//!
//! The feature `fuzz` adds the module `fuzz`, the entry of the fuzz
//! targets in `fuzz/`.

#[cfg(feature = "serve")]
mod admin;
// The hook of the tests that holds a read of the table of the clients.
#[cfg(feature = "sim")]
pub use admin::{TableHook, table_hook};
pub mod cli;
pub mod conflicts;
mod defaults;
// Nothing calls the election yet: only its tests use it.
#[cfg(feature = "serve")]
#[cfg_attr(not(test), expect(dead_code))]
mod election;
// The extension of a transaction. `zoe replay` reads the read set from it
// in every build, so it compiles without the feature `serve` too.
#[cfg_attr(not(feature = "serve"), allow(dead_code))]
mod extension;
#[cfg(feature = "serve")]
mod feed;
#[cfg(all(feature = "serve", any(test, feature = "fuzz")))]
pub use protocol::fuzz;
#[cfg(feature = "serve")]
mod protocol;
pub mod qdrant;
#[cfg(feature = "serve")]
mod replication;
#[cfg(feature = "serve")]
mod runtime;
#[cfg(feature = "serve")]
pub mod serve;
pub mod settings;
#[cfg(feature = "sim")]
pub mod sim;
#[cfg(feature = "serve")]
mod telemetry;
#[cfg(feature = "serve")]
mod tls;
