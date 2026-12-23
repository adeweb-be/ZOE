//! `zoe backup --server`: the reader of a stream that writes a dump (ADR
//! 0075, section 9).
//!
//! The backup asks for the transactions after the last dump of its
//! directory, or for the whole store without a dump. It reads until the end
//! of the state, closes the connection, then writes the dump. So the server
//! holds back a pack during the stream only. A backup is no standby: it
//! sends no `confirm`.
//!
//! `zoe_convert::StreamBackup` checks the chain and writes the dump.

use std::net::ToSocketAddrs;
use std::path::Path;

use zoe_client::{Endpoint, Tls, TlsOptions};
use zoe_convert::{Backup, Source, StreamBackup};
use zoe_core::FORMAT_NAME;
use zoe_core::crypt::WrappingKey;

use super::message::{Follows, Hello, VERSION};
use super::reader::{Part, Reader};

/// The server that a backup reads.
#[derive(Clone, Debug)]
pub(crate) struct Settings {
    /// The address of the replication port, as `HOST:PORT`.
    pub(crate) address: String,
    /// The storage name.
    pub(crate) storage: String,
    /// The TLS of the connection. The certificate of the server must be
    /// valid for the host of `address`.
    pub(crate) tls: Option<TlsOptions>,
}

/// Write the next dump of the storage of `settings` into the backup
/// directory `to`, sealed under `key` for an encrypted store, and return
/// what it holds.
pub(crate) fn backup(
    settings: &Settings,
    to: &Path,
    key: Option<WrappingKey>,
) -> Result<Backup, String> {
    let failed = |error: String| format!("{}: {error}", settings.address);
    let endpoints = endpoints(settings).map_err(failed)?;
    let mut backup = StreamBackup::open(to, key).map_err(|error| error.to_string())?;
    // The files of the backup are the only other work of this thread, so
    // they can block it.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("cannot start the runtime: {error}"))?;
    match runtime.block_on(read(&endpoints, settings, &mut backup))? {
        Some(nothing_new) => Ok(nothing_new),
        None => backup.finish().map_err(|error| error.to_string()),
    }
}

/// Return where to connect: each address that the host resolves to.
fn endpoints(settings: &Settings) -> Result<Vec<Endpoint>, String> {
    let resolved = settings.address.to_socket_addrs();
    let endpoints = resolved
        .map_err(|error| format!("the address does not resolve: {error}"))?
        .map(Endpoint::new);
    let Some(tls) = &settings.tls else {
        return Ok(endpoints.collect());
    };
    let tls = Tls::load(tls)?;
    let host = settings.address.rsplit_once(':');
    let host = host.map_or(settings.address.as_str(), |(host, _)| host);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    endpoints
        .map(|endpoint| endpoint.tls(tls.clone(), host))
        .collect::<Result<_, _>>()
        .map_err(|error| error.to_string())
}

/// Read the stream of the server into `backup`, up to the end of the state.
/// Return the report when the store has nothing new.
async fn read(
    endpoints: &[Endpoint],
    settings: &Settings,
    backup: &mut StreamBackup,
) -> Result<Option<Backup>, String> {
    let failed = |error: String| format!("{}: {error}", settings.address);
    let refused = |error: zoe_convert::Error| error.to_string();
    let hello = Hello {
        version: VERSION,
        format: String::from_utf8_lossy(FORMAT_NAME).into_owned(),
        storage: settings.storage.clone(),
        // A dump does not hold the identity of its store.
        identity: None,
        term: 0,
        last: backup.after(),
        standby: false,
    };
    let (mut reader, welcome) = Reader::open(endpoints, hello).await.map_err(failed)?;
    let source = Source {
        last: welcome.last,
        watermark: welcome.watermark,
        encrypted: welcome.encrypted,
        follows: welcome.follows == Follows::Follow,
    };
    if let Some(nothing_new) = backup.begin(source).map_err(refused)? {
        return Ok(Some(nothing_new));
    }
    loop {
        match reader.next().await.map_err(failed)? {
            Part::Blob {
                oid,
                tid,
                offset,
                bytes,
            } => backup.blob(oid, tid, offset, &bytes).map_err(refused)?,
            Part::Commit(commit) => backup.transaction(&commit).map_err(refused)?,
            Part::Sequence { name, end } => backup.sequence(name, end),
            Part::Rows(rows) => {
                if backup.rows(&rows).map_err(refused)? {
                    return Ok(None);
                }
            }
            // The leader runs no pack before the end of the state.
            Part::Packed => {}
        }
    }
}
