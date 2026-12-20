//! `zoe restore`: rebuild a store from the dumps of a backup directory.
//!
//! `zoe_convert::restore` does the work. It checks every dump before it
//! writes anything, and never writes into a directory that holds a store.
//! A restore that fails leaves nothing at the target. With a wrapping key
//! (`KeyArgs`), the new store is encrypted (ADR 0065, section 11). Sealed
//! dumps need the key that seals them: without it, the command fails and
//! makes no store.
//!
//! The new key (`--new-key-file`, `--new-key-command` or the variables
//! `ZOE_NEW_ENCRYPTION_KEY_FILE`, `ZOE_NEW_ENCRYPTION_KEY_COMMAND` and the
//! key text in `ZOE_NEW_ENCRYPTION_KEY`, as for `zoe rekey`) seals the new
//! store (ADR 0065, the amendment of a restore under a new key). The key
//! of `KeyArgs` then opens the sealed dumps only, so it never wraps a key
//! of the new store. The command reads both keys before it reads a dump.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use clap::Args;
use zoe_convert::Restored;
use zoe_core::crypt::{KeySource, NEW};
use zoe_core::{Tid, civil_from_tid};

use super::{Failure, KeyArgs, write_counts};

/// The options of `zoe restore`.
#[derive(Debug, Args)]
pub(super) struct RestoreArgs {
    /// The backup directory.
    #[arg(long, env = "ZOE_FROM", value_name = "DIR")]
    from: PathBuf,

    /// The directory of the new store.
    ///
    /// It must not exist, or be an empty directory. The command refuses a
    /// directory that holds a store.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: PathBuf,

    #[command(flatten)]
    key: KeyArgs,

    /// A file that holds the wrapping key of the new store: 64 hexadecimal
    /// digits or the base64 of 32 bytes. Twin: ZOE_NEW_ENCRYPTION_KEY_FILE.
    ///
    /// With a new key, the key of the dumps (--encryption-key-file,
    /// --encryption-key-command or their variables) opens sealed dumps
    /// only, and the new key alone seals the new store. Plain dumps then
    /// take no key of the dumps. Without this option and
    /// --new-key-command, the new key comes from
    /// ZOE_NEW_ENCRYPTION_KEY_FILE, ZOE_NEW_ENCRYPTION_KEY_COMMAND or
    /// ZOE_NEW_ENCRYPTION_KEY, the key text. Two of them fail the command.
    /// Without a new key, the key of the dumps seals the new store.
    #[arg(long, value_name = "PATH", conflicts_with = "new_key_command")]
    new_key_file: Option<PathBuf>,

    /// A command that prints the wrapping key of the new store, as
    /// --encryption-key-command does. Twin: ZOE_NEW_ENCRYPTION_KEY_COMMAND.
    #[arg(long, value_name = "COMMAND")]
    new_key_command: Option<String>,
}

/// Run `zoe restore` and write its report to `out`.
pub(super) fn run(args: &RestoreArgs, out: &mut dyn Write) -> Result<(), Failure> {
    let key = args.key.key()?;
    let new_key = KeySource::choose(
        args.new_key_file.as_deref(),
        args.new_key_command.as_deref(),
        NEW,
    )
    .and_then(|source| source.map(|source| source.read()).transpose())
    .map_err(|error| Failure::Message(error.to_string()))?;
    let report =
        zoe_convert::restore_with_keys(&args.from, &args.path, key.as_ref(), new_key.as_ref())
            .map_err(restore_failure)?;
    write_report(out, &args.from, &args.path, &report)?;
    Ok(())
}

/// Return the failure of a restore. The refusal of a key of plain dumps
/// names the options and the variables of that key.
fn restore_failure(error: zoe_convert::Error) -> Failure {
    let text = error.to_string();
    match error {
        zoe_convert::Error::PlainDumps { .. } => Failure::Message(format!(
            "{text}; remove --encryption-key-file, --encryption-key-command and the \
             variables ZOE_ENCRYPTION_KEY_FILE, ZOE_ENCRYPTION_KEY_COMMAND and \
             ZOE_ENCRYPTION_KEY"
        )),
        _ => Failure::Message(text),
    }
}

/// Write the report of a restore.
fn write_report(
    out: &mut dyn Write,
    from: &Path,
    path: &Path,
    report: &Restored,
) -> io::Result<()> {
    writeln!(
        out,
        "Restored the store {} from {}",
        path.display(),
        from.display()
    )?;
    let (last, time) = (report.last_tid.hex(), utc(report.last_tid));
    write_counts(
        out,
        14,
        &[
            ("dumps", &report.dumps),
            ("last tid", &format!("{last} ({time})")),
            ("transactions", &report.transactions),
            ("records", &report.records),
            ("blobs", &report.blobs),
            ("sequences", &report.sequences),
            ("durable rows", &report.durable_rows),
            ("deltas", &report.deltas),
            ("marks", &report.marks),
            ("kept", &report.kept),
            ("vectors", &vectors(report)),
        ],
    )
}

/// Return the count of the vectors of a restore, with the vectors that a
/// restore into an encrypted store left out.
fn vectors(report: &Restored) -> String {
    match report.vectors_left_out {
        0 => report.vectors.to_string(),
        left => format!(
            "{} ({left} left out: an encrypted store holds no vector)",
            report.vectors
        ),
    }
}

/// Return the time of `tid` in UTC, as `YYYY-MM-DD HH:MM:SS.mmm UTC`.
pub(super) fn utc(tid: Tid) -> String {
    let (year, month, day, hour, minute) = civil_from_tid(tid);
    // Round to the millisecond, and stay below the next minute.
    let millis = ((((tid.0 & 0xffff_ffff) * 60_000) + (1 << 31)) >> 32).min(59_999);
    let (second, milli) = (millis / 1000, millis % 1000);
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{milli:03} UTC")
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::*;
    use crate::cli::Cli;

    #[test]
    fn restore_takes_one_source_of_the_new_key() {
        let restore = ["zoe", "restore", "--from", "dumps", "--path", "store"];
        let with = |options: &[&str]| {
            let mut args = restore.to_vec();
            args.extend_from_slice(options);
            Cli::try_parse_from(args)
        };
        assert!(with(&[]).is_ok());
        assert!(with(&["--new-key-file", "new.key"]).is_ok());
        assert!(with(&["--new-key-command", "print-key"]).is_ok());
        let keys = [
            "--encryption-key-file",
            "old.key",
            "--new-key-command",
            "print-key",
        ];
        assert!(with(&keys).is_ok());
        let both = [
            "--new-key-file",
            "new.key",
            "--new-key-command",
            "print-key",
        ];
        assert!(with(&both).is_err());

        let mut command = Cli::command();
        let help = command.find_subcommand_mut("restore").unwrap();
        let help = help.render_long_help().to_string();
        for twin in [
            "ZOE_NEW_ENCRYPTION_KEY_FILE",
            "ZOE_NEW_ENCRYPTION_KEY_COMMAND",
        ] {
            assert!(help.contains(twin), "no {twin} in:\n{help}");
        }
    }

    #[test]
    fn the_refusal_of_a_key_of_plain_dumps_names_its_options() {
        let error = zoe_convert::Error::PlainDumps {
            path: PathBuf::from("dumps"),
        };
        let Failure::Message(message) = restore_failure(error) else {
            panic!("not a message");
        };
        assert!(
            message.starts_with("dumps: the dumps are plain"),
            "{message}"
        );
        for name in [
            "--encryption-key-file",
            "--encryption-key-command",
            "ZOE_ENCRYPTION_KEY",
        ] {
            assert!(message.contains(name), "{message}");
        }
    }

    #[test]
    fn the_time_of_a_tid_is_its_utc_time() {
        // `persistent.timestamp.TimeStamp` gives this tid for 1709186828,
        // in seconds since 1970.
        assert_eq!(
            utc(Tid(0x03f6_db4f_2222_2222)),
            "2024-02-29 06:07:08.000 UTC"
        );
        assert_eq!(utc(Tid(0)), "1900-01-01 00:00:00.000 UTC");
        assert_eq!(
            utc(Tid(0x03f6_db4f_ffff_ffff)),
            "2024-02-29 06:07:59.999 UTC"
        );
    }

    #[test]
    fn the_report_counts_what_the_restore_wrote() {
        let report = Restored {
            dumps: 2,
            transactions: 8,
            records: 12,
            blobs: 2,
            sequences: 1,
            durable_rows: 0,
            deltas: 1,
            marks: 0,
            kept: 0,
            vectors: 0,
            vectors_left_out: 4,
            last_tid: Tid(0x10),
        };
        let mut out = Vec::new();
        write_report(&mut out, Path::new("dumps"), Path::new("store"), &report).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.starts_with("Restored the store store from dumps\n"),
            "{text}"
        );
        assert!(
            text.contains("  last tid      0x0000000000000010 (1900-01-01 00:00:00.000 UTC)\n"),
            "{text}"
        );
        assert!(text.contains("  records       12\n"), "{text}");
        assert!(
            text.contains("  vectors       0 (4 left out: an encrypted store holds no vector)\n"),
            "{text}"
        );
    }
}
