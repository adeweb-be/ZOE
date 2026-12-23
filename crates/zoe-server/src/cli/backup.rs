//! `zoe backup`: write a dump of a store into a backup directory.
//!
//! `zoe_convert::backup` does the work. The command opens the store
//! read-only, so it changes no byte of a store that was closed cleanly.
//! It repairs a store that a writer left open, and says so. The first
//! dump of a directory is the full dump. A later dump holds the
//! transactions after the last dump. With nothing new, the command writes
//! nothing.
//!
//! With `--server`, the command opens no store. It reads the stream of the
//! replication port of a running `zoe serve` (ADR 0075, section 9), and
//! writes the same dump. A chain can hold dumps of both.
//!
//! A dump holds the blobs, so the command takes the blob directory of the
//! store and checks it before it writes anything (`open_with_blobs`).
//!
//! An encrypted store opens with its key (`KeyArgs`), as in the other
//! commands, and its dumps are sealed dumps under that key (ADR 0065,
//! section 11). The plain dump never reaches a file in plain bytes.

use std::fmt;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use clap::Args;
use zoe_convert::Backup;
use zoe_core::Options;

use super::{Failure, KeyArgs, open_with_blobs, write_counts};

/// The options of `zoe backup`.
#[derive(Debug, Args)]
pub(super) struct BackupArgs {
    /// The directory of the store. No server and no other process may hold
    /// it. Give --path or --server, and not both. The twins count: with
    /// ZOE_PATH set, --server is a usage error.
    #[arg(
        long,
        env = "ZOE_PATH",
        value_name = "STORE",
        required_unless_present = "server",
        conflicts_with = "server"
    )]
    path: Option<PathBuf>,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The store does not record its blob directory. A store with blobs whose
    /// blob directory has no layout file, or is the one of another store,
    /// fails the command before it writes anything. It has no use with
    /// --server.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    /// The replication port of a running server, as HOST:PORT: the address
    /// of its --replication-listen. The clients of the server go on
    /// meanwhile. The dump holds each transaction up to the end of the
    /// read, and the state as of its last tid.
    ///
    /// For an encrypted store, give the key as with --path: it seals the
    /// dumps. The stream of an encrypted store needs TLS.
    #[arg(long, env = "ZOE_BACKUP_SERVER", value_name = "HOST:PORT")]
    server: Option<String>,

    /// The storage name of the store on the server. The default is 1. It
    /// has no use without --server.
    #[arg(long, env = "ZOE_STORAGE", value_name = "NAME")]
    storage: Option<String>,

    /// The certificate chain of the client, as PEM. With --tls-cert or
    /// --tls-ca, the connection speaks TLS and checks the name of the
    /// server. Without --tls-cert, the client sends no certificate. It has
    /// no use without --server.
    #[arg(long, env = "ZOE_TLS_CERT", value_name = "FILE")]
    tls_cert: Option<PathBuf>,

    /// The private key of --tls-cert, as PEM, when the file of --tls-cert
    /// does not hold it. It has no use without --tls-cert.
    #[arg(long, env = "ZOE_TLS_KEY", value_name = "FILE")]
    tls_key: Option<PathBuf>,

    /// The CA certificates that the certificate of the server must chain
    /// to, as PEM: a file or a directory. Without it, the CA certificates
    /// of the system. It has no use without --server.
    #[arg(long, env = "ZOE_TLS_CA", value_name = "FILE")]
    tls_ca: Option<PathBuf>,

    /// The backup directory.
    ///
    /// The command creates it when it is missing, writes the full dump
    /// there the first time, then a dump of the transactions after the
    /// last dump. It never changes a dump.
    #[arg(long, env = "ZOE_TO", value_name = "DIR")]
    to: PathBuf,

    #[command(flatten)]
    key: KeyArgs,
}

/// Run `zoe backup` and write its report to `out`.
pub(super) fn run(args: &BackupArgs, out: &mut dyn Write) -> Result<(), Failure> {
    if let Some(server) = &args.server {
        return run_server(args, server, out);
    }
    // clap requires --path without --server.
    let path = args.path.as_deref().unwrap_or_else(|| ".".as_ref());
    let options = Options {
        blob_dir: args.blob_dir.clone(),
        ..args.key.options()?
    };
    // A read-only open changes no byte of a clean store, and fails on a
    // directory without a store. An encrypted store needs its key. A wrong
    // blob directory fails here, before the backup writes anything.
    let store = open_with_blobs(path, options)?;
    let report = zoe_convert::backup(&store, &args.to)
        .map_err(|error| Failure::Message(error.to_string()))?;
    drop(store);
    write_report(out, &path.display(), &args.to, &report)?;
    Ok(())
}

/// Run `zoe backup --server` with the replication port `server`.
#[cfg(feature = "serve")]
fn run_server(args: &BackupArgs, server: &str, out: &mut dyn Write) -> Result<(), Failure> {
    use zoe_client::TlsOptions;

    use crate::replication::{Settings, backup};

    let tls = match (&args.tls_cert, &args.tls_ca) {
        (None, None) => None,
        (None, Some(ca)) => Some(TlsOptions::without_certificate(Some(ca))),
        (Some(cert), ca) => {
            let tls = match ca {
                Some(ca) => TlsOptions::new(cert, ca),
                None => TlsOptions::system(cert),
            };
            Some(match &args.tls_key {
                Some(key) => tls.key(key),
                None => tls,
            })
        }
    };
    let settings = Settings {
        address: server.to_owned(),
        storage: args.storage.clone().unwrap_or_else(|| "1".to_owned()),
        tls,
    };
    let report = backup(&settings, &args.to, args.key.key()?).map_err(Failure::Message)?;
    let store = format!("{} of {server}", settings.storage);
    write_report(out, &store, &args.to, &report)?;
    Ok(())
}

/// Fail: this build has no client of a server.
#[cfg(not(feature = "serve"))]
fn run_server(_args: &BackupArgs, _server: &str, _out: &mut dyn Write) -> Result<(), Failure> {
    Err(Failure::Message(
        "this build does not read a server; run the `zoe` binary".to_owned(),
    ))
}

/// Write the report of a backup of `store`, the path of a store, or a
/// storage name and the address of its server.
fn write_report(
    out: &mut dyn Write,
    store: &dyn fmt::Display,
    to: &Path,
    report: &Backup,
) -> io::Result<()> {
    let Some(dump) = &report.dump else {
        return writeln!(
            out,
            "Nothing new: the dumps in {} end at tid {}, the last tid of the store {}",
            to.display(),
            report.last.hex(),
            store
        );
    };
    let kind = if report.after.0 == 0 {
        "full"
    } else {
        "incremental"
    };
    writeln!(out, "Backed up the store {} into {}", store, to.display())?;
    let (blobs, bytes) = (report.blobs, report.blob_bytes);
    write_counts(
        out,
        14,
        &[
            ("dump", &format!("{} ({kind})", dump.display())),
            ("after tid", &report.after.hex()),
            ("last tid", &report.last.hex()),
            ("transactions", &report.transactions),
            ("records", &report.records),
            ("blobs", &format!("{blobs} ({bytes} bytes)")),
            ("sequences", &report.sequences),
            ("durable rows", &report.durable_rows),
            ("deltas", &report.deltas),
            ("marks", &report.marks),
            ("kept", &report.kept),
            ("vectors", &report.vectors),
        ],
    )
}

#[cfg(test)]
mod tests {
    use zoe_core::Tid;

    use super::*;

    fn report(dump: Option<&str>, after: u64) -> Backup {
        Backup {
            dump: dump.map(PathBuf::from),
            after: Tid(after),
            last: Tid(7),
            transactions: 2,
            records: 3,
            blobs: 1,
            blob_bytes: 10,
            sequences: 1,
            durable_rows: 0,
            deltas: 2,
            marks: 0,
            kept: 0,
            vectors: 3,
        }
    }

    fn text(report: &Backup) -> String {
        let mut out = Vec::new();
        write_report(&mut out, &"store", Path::new("dumps"), report).unwrap();
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn the_report_names_the_dump_and_its_kind() {
        let full = text(&report(Some("dumps/a.zoedump"), 0));
        assert!(full.contains("dumps/a.zoedump (full)\n"), "{full}");
        assert!(full.contains("  blobs         1 (10 bytes)\n"), "{full}");
        assert!(full.contains("  vectors       3\n"), "{full}");
        let incremental = text(&report(Some("dumps/b.zoedump"), 5));
        assert!(incremental.contains("(incremental)\n"), "{incremental}");
    }

    #[test]
    fn the_report_says_when_nothing_is_new() {
        let nothing = text(&report(None, 7));
        assert!(nothing.starts_with("Nothing new: "), "{nothing}");
        assert!(nothing.contains("0x0000000000000007"), "{nothing}");
    }
}
