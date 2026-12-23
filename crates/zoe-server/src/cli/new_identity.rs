//! `zoe new-identity`: give a store and its blob directory a new identity
//! (ADR 0075, section "What format 7 declares").
//!
//! A copy of the folder of a store has the identity of the original, so the
//! blob directory of one passes the check of the other. The command gives
//! the copy its own identity.
//!
//! `zoe_core::Store::renew_identity` does the work. The command opens the
//! store for writes, so it takes the lock of the store and makes each check
//! of that open: a store that another process holds, a standby, and a blob
//! directory that is not the one of the store fail, and nothing changes. A
//! run that stops part way leaves the old identity or the new one, and a
//! blob directory without an identity. The next open for writes writes the
//! identity of the store there, and so does a second run.

use std::io::Write;
use std::path::PathBuf;

use clap::Args;
use zoe_core::Options;

use super::pack::open_existing;
use super::{Failure, KeyArgs, store_failure};

/// The options of `zoe new-identity`.
#[derive(Debug, Args)]
pub(super) struct NewIdentityArgs {
    /// The directory of the store. No process may hold it.
    #[arg(env = "ZOE_PATH", value_name = "STORE")]
    store: PathBuf,

    /// The blob directory of the store, the key blob-dir of the <zoe>
    /// section. The default is blobs in the store directory.
    ///
    /// The directory gets the new identity too. A copy of a store needs its
    /// own copy of the blob directory: the original does not open with a
    /// directory that has the identity of the copy.
    #[arg(long, env = "ZOE_BLOB_DIR", value_name = "DIR")]
    blob_dir: Option<PathBuf>,

    #[command(flatten)]
    key: KeyArgs,
}

/// Run `zoe new-identity` and write its report to `out`.
pub(super) fn run(args: &NewIdentityArgs, out: &mut dyn Write) -> Result<(), Failure> {
    let path = &args.store;
    let options = Options {
        blob_dir: args.blob_dir.clone(),
        ..args.key.options()?
    };
    let store = open_existing(path, options)?;
    let identity = store
        .renew_identity()
        .map_err(|error| store_failure(path, error))?;
    writeln!(
        out,
        "Gave the store {} the identity {identity}",
        path.display()
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use crate::cli::Cli;

    #[test]
    fn new_identity_needs_a_store_and_takes_a_blob_directory() {
        assert!(Cli::try_parse_from(["zoe", "new-identity"]).is_err());
        let args = ["zoe", "new-identity", "store", "--blob-dir", "blobs"];
        assert!(Cli::try_parse_from(args).is_ok());
    }
}
