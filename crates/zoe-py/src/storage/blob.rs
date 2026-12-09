//! The take of a blob file that a client gives to `storeBlob` or
//! `restoreBlob`: by rename from the blob temporary directory, by copy
//! from elsewhere, never from the store. An encrypted store takes every
//! file by copy, because it seals each blob file as its bytes come.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use zoe_core::{BlobFile, Oid, Store, Tid, ZoeError};

use super::SharedTxn;
use super::plain::PlainBlobs;
use super::table::Entry;
use crate::errors::Failure;

/// Stage the blob in the file `path` in the transaction of `entry`.
///
/// A file in the blob temporary directory of `store`, or in one of its
/// subdirectories, goes to `at`, which takes it by rename. A file of the
/// store directory `store_dir` or of the blob directory outside that
/// temporary directory, the database or a committed blob file for example,
/// is refused with `Protocol`: the store owns it. Another file is copied
/// into a new blob file of `store`, which goes to `copied`, and then it is
/// removed. A refused call leaves the file in its place. `blob_dir` is the
/// blob directory of the store.
///
/// An encrypted store has no blob temporary directory for a client, so it
/// copies each file that is not a file of the store. With `kept`, the
/// plain blob directory of the store and the oid of the blob, the call
/// does not remove the copied file: the file waits in the plain blob
/// directory, and the commit keeps it as the plain copy of the blob.
#[allow(clippy::too_many_arguments)]
pub(super) fn take_blob(
    store: &Store,
    store_dir: &Path,
    blob_dir: &Path,
    entry: &Entry,
    path: &Path,
    kept: Option<(&PlainBlobs, Oid)>,
    at: impl FnOnce(&mut SharedTxn, &Path) -> zoe_core::Result<()>,
    copied: impl FnOnce(&mut SharedTxn, BlobFile) -> zoe_core::Result<()>,
) -> Result<(), Failure> {
    match blob_source(store, store_dir, blob_dir, path)? {
        Source::Temporary(temporary) => entry.with(|txn| Ok(at(txn, &temporary)?)),
        Source::Store => Err(refused()),
        Source::Elsewhere => {
            let mut file = store.new_blob_file()?;
            io::copy(&mut File::open(path)?, &mut file)?;
            entry.with(|txn| Ok(copied(txn, file)?))?;
            match kept {
                Some((plain, oid)) => {
                    if let Some(held) = plain.hold(path) {
                        entry.hold(oid, held);
                    }
                }
                None => fs::remove_file(path)?,
            }
            Ok(())
        }
    }
}

/// Fail with `Protocol` when the file `path` is a file of the store
/// directory `store_dir`, or of the blob directory `blob_dir` outside the
/// blob temporary directory: `take_blob` refuses such a file. The call
/// changes nothing.
pub(super) fn refuse_store_file(
    store: &Store,
    store_dir: &Path,
    blob_dir: &Path,
    path: &Path,
) -> Result<(), Failure> {
    match blob_source(store, store_dir, blob_dir, path)? {
        Source::Store => Err(refused()),
        Source::Temporary(_) | Source::Elsewhere => Ok(()),
    }
}

/// The refusal of a file of the store.
fn refused() -> Failure {
    ZoeError::Protocol("the blob file is a file of the store, not a new blob").into()
}

/// Return the path of the blob file of `oid` at `tid` in the blob
/// directory `blob_dir`. The core writes the BushyLayout of ZODB: one
/// directory for each byte of the oid, then the tid as ZODB's `tid_repr`
/// writes it, with the suffix `.blob`. The call reads no file.
pub(super) fn committed_path(blob_dir: &Path, oid: Oid, tid: Tid) -> PathBuf {
    let mut path = blob_dir.to_path_buf();
    for byte in oid.0.to_be_bytes() {
        path.push(format!("0x{byte:02x}"));
    }
    let hex = format!("{:x}", tid.0);
    let pad = if hex.len() % 2 == 1 { "0" } else { "" };
    path.push(format!("0x{pad}{hex}.blob"));
    path
}

/// Where a blob file that a client gives is.
enum Source {
    /// In the blob temporary directory or in one of its subdirectories,
    /// with the path that the core gives to the file.
    Temporary(PathBuf),
    /// In the store directory or in the blob directory, outside the blob
    /// temporary directory.
    Store,
    /// Elsewhere.
    Elsewhere,
}

/// Tell where the file `path` is. `store_dir` is the real path of the
/// store directory, and `blob_dir` the path of the blob directory.
///
/// The directories compare by their real paths, so a path through a
/// symbolic link or a relative path is found too. The name of the file
/// stays as it is: the core refuses a symbolic link.
fn blob_source(
    store: &Store,
    store_dir: &Path,
    blob_dir: &Path,
    path: &Path,
) -> Result<Source, Failure> {
    let temp = match store.is_encrypted() {
        true => None,
        false => Some(store.blob_temp_dir()?),
    };
    let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
        return Ok(Source::Elsewhere);
    };
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    let Ok(dir) = fs::canonicalize(dir) else {
        return Ok(Source::Elsewhere);
    };
    if let Some(temp) = temp {
        let Ok(real_temp) = fs::canonicalize(&temp) else {
            return Ok(Source::Elsewhere);
        };
        if let Ok(rest) = dir.strip_prefix(&real_temp) {
            return Ok(Source::Temporary(temp.join(rest).join(name)));
        }
    }
    let in_blob_dir = fs::canonicalize(blob_dir).is_ok_and(|blobs| dir.starts_with(blobs));
    if in_blob_dir || dir.starts_with(store_dir) {
        return Ok(Source::Store);
    }
    Ok(Source::Elsewhere)
}
