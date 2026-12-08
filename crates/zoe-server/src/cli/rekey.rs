//! `zoe rekey`: wrap the data key of an encrypted store under a new
//! wrapping key (ADR 0065, section 7).
//!
//! `zoe_core::Store::rekey` does the work. The command takes the current
//! key from the usual sources (`KeyArgs`) and the new key from
//! `--new-key-file`, `--new-key-command` or the environment:
//! `ZOE_NEW_ENCRYPTION_KEY_FILE`, `ZOE_NEW_ENCRYPTION_KEY_COMMAND` or the
//! key text in `ZOE_NEW_ENCRYPTION_KEY`. It reads both keys before it opens
//! the store. It takes the lock of the store, so a store that another
//! process holds fails with `Locked`. It writes the row `encryption` in one
//! backend write with a sync. No frame and no blob file changes. A fork
//! has one row in each folder: run the command on each level.

use std::io::Write;
use std::path::PathBuf;

use clap::Args;
use zoe_core::Store;
use zoe_core::crypt::{KeySource, NEW};

use super::{Failure, KeyArgs, store_failure};

/// The options of `zoe rekey`.
#[derive(Debug, Args)]
pub(super) struct RekeyArgs {
    /// The directory of the store. No process may hold it.
    #[arg(long, env = "ZOE_PATH", value_name = "STORE")]
    path: PathBuf,

    #[command(flatten)]
    key: KeyArgs,

    /// A file that holds the new wrapping key: 64 hexadecimal digits or
    /// the base64 of 32 bytes. Twin: ZOE_NEW_ENCRYPTION_KEY_FILE.
    ///
    /// Without this option and --new-key-command, the new key comes from
    /// ZOE_NEW_ENCRYPTION_KEY_FILE, ZOE_NEW_ENCRYPTION_KEY_COMMAND or
    /// ZOE_NEW_ENCRYPTION_KEY, the key text. Two of them fail the command.
    #[arg(long, value_name = "PATH", conflicts_with = "new_key_command")]
    new_key_file: Option<PathBuf>,

    /// A command that prints the new wrapping key, as
    /// --encryption-key-command does. Twin: ZOE_NEW_ENCRYPTION_KEY_COMMAND.
    #[arg(long, value_name = "COMMAND")]
    new_key_command: Option<String>,
}

/// Run `zoe rekey` and write its report to `out`.
pub(super) fn run(args: &RekeyArgs, out: &mut dyn Write) -> Result<(), Failure> {
    let path = &args.path;
    let current = args.key.key()?.ok_or_else(|| {
        Failure::Message(
            "no current key: give --encryption-key-file, --encryption-key-command, \
             ZOE_ENCRYPTION_KEY_FILE, ZOE_ENCRYPTION_KEY_COMMAND or ZOE_ENCRYPTION_KEY"
                .to_owned(),
        )
    })?;
    let source = KeySource::choose(
        args.new_key_file.as_deref(),
        args.new_key_command.as_deref(),
        NEW,
    )
    .map_err(|error| Failure::Message(error.to_string()))?
    .ok_or_else(|| {
        Failure::Message(
            "no new key: give --new-key-file, --new-key-command, \
             ZOE_NEW_ENCRYPTION_KEY_FILE, ZOE_NEW_ENCRYPTION_KEY_COMMAND or \
             ZOE_NEW_ENCRYPTION_KEY"
                .to_owned(),
        )
    })?;
    let new = source
        .read()
        .map_err(|error| Failure::Message(error.to_string()))?;
    Store::rekey(path, &current, &new).map_err(|error| store_failure(path, error))?;
    writeln!(
        out,
        "Wrapped the data key of the store {} under the key {}",
        path.display(),
        new.key_id()
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use crate::cli::Cli;

    #[test]
    fn rekey_needs_a_path_and_takes_one_source_of_each_key() {
        assert!(Cli::try_parse_from(["zoe", "rekey"]).is_err());
        assert!(Cli::try_parse_from(["zoe", "rekey", "--path", "store"]).is_ok());
        let both = [
            "zoe",
            "rekey",
            "--path",
            "store",
            "--new-key-file",
            "new.key",
            "--new-key-command",
            "print-key",
        ];
        assert!(Cli::try_parse_from(both).is_err());
        let both = [
            "zoe",
            "rekey",
            "--path",
            "store",
            "--encryption-key-file",
            "old.key",
            "--encryption-key-command",
            "print-key",
        ];
        assert!(Cli::try_parse_from(both).is_err());
    }
}
