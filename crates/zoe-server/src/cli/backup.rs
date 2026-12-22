//! `zoe backup`: write a dump of a store into a backup directory.
//!
//! `zoe_convert::backup` does the work. The command opens the store
//! read-only, so it changes no byte of a store that was closed cleanly.
//! It repairs a store that a writer left open, and says so. The first
//! dump of a directory is the full dump. A later dump holds the
//! transactions after the last dump. With nothing new, the command writes
//! nothing.
//!
//! A dump holds the blobs, so the command takes the blob directory of the
//! store and checks it before it writes anything (`open_with_blobs`).
//!
//! An encrypted store opens with its key (`KeyArgs`), as in the other
//! commands, and its dumps are sealed dumps under that key (ADR 0065,
//! section 11). The plain dump never reaches a file in plain bytes.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use clap::Args;
use zoe_convert::Backup;
use zoe_core::Options;

use super::{Failure, KeyArgs, open_with_blobs, write_counts};

/// The options of `zoe backup`.
#[derive(Debug, Args)]
pub(super) struct BackupArgs {
    /// The directory of the store.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: PathBuf,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The store does not record its blob directory. A store with blobs whose
    /// blob directory has no layout file, or is the one of another store,
    /// fails the command before it writes anything.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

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
    let path = &args.path;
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
    write_report(out, path, &args.to, &report)?;
    Ok(())
}

/// Write the report of a backup.
fn write_report(out: &mut dyn Write, path: &Path, to: &Path, report: &Backup) -> io::Result<()> {
    let Some(dump) = &report.dump else {
        return writeln!(
            out,
            "Nothing new: the dumps in {} end at tid {}, the last tid of the store {}",
            to.display(),
            report.last.hex(),
            path.display()
        );
    };
    let kind = if report.after.0 == 0 {
        "full"
    } else {
        "incremental"
    };
    writeln!(
        out,
        "Backed up the store {} into {}",
        path.display(),
        to.display()
    )?;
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
        write_report(&mut out, Path::new("store"), Path::new("dumps"), report).unwrap();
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
