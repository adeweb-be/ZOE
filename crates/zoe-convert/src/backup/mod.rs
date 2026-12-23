//! Dumps of a store: [`backup`], [`StreamBackup`], [`restore`] and
//! [`verify_backup`].
//!
//! A backup directory holds a chain of dump files. The first one is the
//! full dump: every transaction of the store up to its last tid. Each later
//! one is an incremental dump: the transactions after the last tid of the
//! dump before it. A dump also holds the pack watermark, the blob of each
//! blob record, the end of each sequence, every row of the durable KV
//! namespaces with their generation rows (ADR 0043), the text deltas of
//! each transaction (ADR 0060, section 6), every mark and kept revision
//! (ADR 0066, section 10), and the vectors of the text deltas of each
//! transaction (ADR 0071, section 10). ADR 0030 gives the layout, and its
//! amendments the versions 3 to 6. A restore reads only version 6, and
//! writes the durable rows, the marks and the kept revisions of the last
//! dump of the chain. A backup and a restore refuse a dump of version 2,
//! 3, 4 or 5.
//!
//! The dump of an encrypted store is a sealed dump (ADR 0065, section 11):
//! the plain dump in chunks sealed under a dump key, which the wrapping key
//! of the store wraps. A chain holds one kind of dump and one key id. A
//! restore and a check of sealed dumps need the key. A restore with a new
//! key ([`restore_with_keys`]) opens the dumps with the key of the dumps,
//! and wraps the data key of the new store under the new key only.
//!
//! A backup of a store that another process holds takes the parts of a
//! stream of it ([`StreamBackup`], ADR 0075, section 9), and writes the same
//! dump.
//!
//! A backup reads the store through its transaction iterator. It writes a
//! dump file once, under a temporary name, syncs it and renames it into
//! place. So it never changes a dump file that the directory holds.
//!
//! A restore checks every dump file before it writes anything. It builds
//! the store in a work directory beside the target, and renames the work
//! directory to the target at the end. So a restore that fails leaves
//! nothing at the target.

use std::fs;
use std::path::{Path, PathBuf};

use zoe_core::Tid;

use crate::Error;
use crate::fsutil::io_error;

// The module of the backup command has the name of its parent.
#[allow(clippy::module_inception)]
mod backup;
mod chain;
mod check;
mod dump;
mod restore;
mod scratch;
mod stream;
#[cfg(test)]
mod tests;

pub use backup::{Backup, backup};
pub use check::{BackupCheck, verify_backup, verify_backup_with};
pub use restore::{Restored, restore, restore_with, restore_with_keys};
pub use stream::{Source, StreamBackup};

/// One dump file of a backup directory, as [`dumps`] gives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DumpInfo {
    /// The path of the file.
    pub path: PathBuf,
    /// The last tid of the dump before it, or `Tid::ZERO` for the full
    /// dump.
    pub after: Tid,
    /// The last tid that the dump covers.
    pub last: Tid,
    /// True for a sealed dump (ADR 0065, section 11).
    pub sealed: bool,
    /// The size of the file, in bytes.
    pub bytes: u64,
    /// The text of the failed check of the BLAKE3 hash of the file, or
    /// `None` when the hash matches.
    pub problem: Option<String>,
}

/// Return the dump files of the backup directory `dir`, in the order of
/// the chain, each with the check of its BLAKE3 hash. The check reads each
/// file as a stream, as a restore does before it writes anything, and
/// needs no key. A chain that does not hold together fails with `Dump`, as
/// for a restore. The call writes nothing.
pub fn dumps(dir: &Path) -> Result<Vec<DumpInfo>, Error> {
    chain::chain(dir)?
        .into_iter()
        .map(|dump| {
            let bytes = fs::metadata(&dump.path)
                .map_err(|source| io_error(&dump.path, source))?
                .len();
            let problem = dump::check_hash(&dump).err().map(|e| e.to_string());
            Ok(DumpInfo {
                sealed: matches!(dump.kind, chain::Kind::Sealed(_)),
                path: dump.path,
                after: dump.after,
                last: dump.last,
                bytes,
                problem,
            })
        })
        .collect()
}

/// Return the `Dump` error of the dump file `path`.
fn damaged(path: &Path, reason: String) -> Error {
    Error::Dump {
        path: path.to_owned(),
        reason,
    }
}
