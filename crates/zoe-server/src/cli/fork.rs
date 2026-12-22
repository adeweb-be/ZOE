//! `zoe fork`: make a fork of a store (ADR 0063, sections 2 and 12).
//!
//! `zoe_core::Store::create_fork_with` does the work. It opens the base
//! read-only with a shared lock, so a writer that holds the base fails the
//! command, and it writes no byte of the base. The fork tid is the newest
//! tid of the base at or before `--at`, or the last tid of the base. The
//! command writes the fork rows into the new folder FORK, and prints the
//! fork tid in ZODB form. FORK must be missing or empty, and outside the
//! directories of the base and of each base below it. The command copies no
//! record, so its time does not grow with the base. Deleting the folder
//! discards the fork. A fork of an encrypted base is encrypted: the key of
//! the base (`KeyArgs`) opens each level of the base, and wraps the data
//! key of the new fork (ADR 0065, section 5).
//!
//! A failure exits with 1. A FORK that holds a file, a FORK in a directory
//! of a base, a missing base, a base that a writer holds or that a writer
//! left open, a tid before the first transaction of the base, and a base
//! packed after the fork tid fail before the command writes anything in
//! FORK.

use std::io::Write;
use std::path::PathBuf;

use clap::Args;
use zoe_core::{Store, Tid, ZoeError};

use super::{Failure, KeyArgs, export};

/// The options of `zoe fork`.
#[derive(Debug, Args)]
pub(super) struct ForkArgs {
    /// The directory of the base store. A writer may not hold it.
    #[arg(env = "ZOE_BASE", value_name = "BASE")]
    base: PathBuf,

    /// The directory of the new fork. It must be missing or empty, and
    /// outside the store and blob directories of BASE and of each base
    /// below it.
    #[arg(env = "ZOE_PATH", value_name = "FORK")]
    fork: PathBuf,

    /// Fork the base as of this tid, in ZODB form, such as
    /// 0x03f1a2b3c4d5e6f7: the fork tid is the newest tid of the base at or
    /// before it. The default is the last tid of the base. A tid before the
    /// pack watermark of the base fails the command.
    #[arg(long, env = "ZOE_AT", value_name = "TID", value_parser = export::tid)]
    at: Option<Tid>,

    /// The blob directory of the base, when it is not blobs in BASE. The
    /// fork records it as an absolute path.
    #[arg(long, env = "ZOE_BASE_BLOB_DIR", value_name = "DIR")]
    base_blob_dir: Option<PathBuf>,

    #[command(flatten)]
    key: KeyArgs,
}

/// Run `zoe fork` and write the fork tid to `out`.
pub(super) fn run(args: &ForkArgs, out: &mut dyn Write) -> Result<(), Failure> {
    let key = args.key.key()?;
    let tid = Store::create_fork_with(
        &args.base,
        &args.fork,
        args.at,
        args.base_blob_dir.as_deref(),
        key.as_ref(),
    )
    .map_err(|error| match error {
        ZoeError::Fork(text) => Failure::Message(text),
        error => Failure::Message(format!("{}: {error}", args.fork.display())),
    })?;
    writeln!(out, "{}", tid.hex())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::cli::{Cli, Command};

    fn fork(args: &[&str]) -> Result<ForkArgs, clap::Error> {
        let mut line = vec!["zoe", "fork"];
        line.extend(args);
        match Cli::try_parse_from(line)?.command {
            Command::Fork(args) => Ok(args),
            other => panic!("not fork: {other:?}"),
        }
    }

    #[test]
    fn at_takes_a_tid_in_zodb_form() {
        let args = fork(&["base", "fork", "--at", "0x0100"]).unwrap();
        assert_eq!(args.at, Some(Tid(0x0100)));
        assert!(fork(&["base", "fork", "--at", "256"]).is_err());
        assert_eq!(fork(&["base", "fork"]).unwrap().at, None);
    }
}
