//! The file system helpers of the conversions, the backups, the restores
//! and the exports. An error names the path of its file or its directory.

use std::fs::{self, File, TryLockError};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use zoe_core::Store;

use crate::Error;

/// The size of the buffer of a blob copy or a blob comparison.
pub(crate) const CHUNK: usize = 1 << 16;

/// Create the directory `path` and its missing parents. Sync the parent of
/// each directory that the call creates, so that its entry is durable.
pub(crate) fn create_dirs(path: &Path) -> io::Result<()> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => return Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            create_dirs(parent(path))?;
            match fs::create_dir(path) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::AlreadyExists => return Ok(()),
                Err(error) => return Err(error),
            }
        }
        Err(error) => return Err(error),
    }
    File::open(parent(path))?.sync_all()
}

/// Sync the directory `path`, so that its entries are durable.
pub(crate) fn sync_dir(path: &Path) -> Result<(), Error> {
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(|source| io_error(path, source))
}

/// Return the directory of `path`. A bare name is in the current directory.
pub(crate) fn parent(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Return the path beside `path` whose name is the name of `path` with
/// `suffix` after it.
pub(crate) fn sibling(path: &Path, suffix: &str) -> Result<PathBuf, Error> {
    let Some(name) = path.file_name() else {
        let error = io::Error::new(ErrorKind::InvalidInput, "the path has no file name");
        return Err(io_error(path, error));
    };
    let mut name = name.to_owned();
    name.push(suffix);
    Ok(path.with_file_name(name))
}

/// Tell if something exists at `path`.
pub(crate) fn exists(path: &Path) -> Result<bool, Error> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(path, error)),
    }
}

/// Check that `target`, a file or a directory that a caller is about to
/// write, is outside each directory of the open store `store`: its folder
/// and its blob directory, and those of each base below a fork
/// (`Store::directories`). Else fail with `InStore`. The check resolves the
/// symbolic links of the part of each path that exists. It writes nothing.
pub fn outside_open_store(store: &Store, target: &Path) -> Result<(), Error> {
    outside(&store.directories(), target)
}

/// Check that `target` is outside the store directory `store` and outside
/// its blob directory `blob_dir`, or `blobs` in `store` for `None`, as
/// `outside_open_store` does, for a store that is not open. The check does
/// not read the store, so it does not know the base of a fork: a caller
/// with an open store calls `outside_open_store`.
pub fn outside_store(store: &Path, blob_dir: Option<&Path>, target: &Path) -> Result<(), Error> {
    let blobs = blob_dir.map_or_else(|| store.join("blobs"), Path::to_owned);
    outside(&[store.to_owned(), blobs], target)
}

/// Check that `blob_dir`, the blob directory of a `Data.fs`, and
/// `store_blobs`, the blob directory of the store that a conversion writes,
/// share no file: they are not one directory, and neither lies in the other.
/// Else fail with `SharedBlobDir`. The check resolves the symbolic links of
/// the part of each path that exists. It writes nothing.
///
/// The store and the `Data.fs` give their blob files the same names. So a
/// conversion into a shared directory replaces the files of its source.
/// `from_datafs` makes this check on its open store. The open of a store
/// for writes creates the store and recovers its blob directory, so a
/// caller that opens the store makes the check first.
pub fn separate_blob_dirs(blob_dir: &Path, store_blobs: &Path) -> Result<(), Error> {
    let (source, target) = (resolved(blob_dir), resolved(store_blobs));
    if source.starts_with(&target) || target.starts_with(&source) {
        return Err(Error::SharedBlobDir {
            path: blob_dir.to_owned(),
            store: store_blobs.to_owned(),
        });
    }
    Ok(())
}

/// Check that `target` is in none of the directories `folders`, else fail
/// with `InStore`, which names the directory.
fn outside(folders: &[PathBuf], target: &Path) -> Result<(), Error> {
    let file = resolved(target);
    for folder in folders {
        let folder = resolved(folder);
        if file.starts_with(&folder) {
            return Err(Error::InStore {
                path: target.to_owned(),
                folder,
            });
        }
    }
    Ok(())
}

/// Return `path` as an absolute path, with the symbolic links of its
/// longest part that exists resolved, and the rest of the path after it.
fn resolved(path: &Path) -> PathBuf {
    let Ok(path) = std::path::absolute(path) else {
        return path.to_path_buf();
    };
    let mut rest = Vec::new();
    let mut part = path.as_path();
    loop {
        if let Ok(found) = fs::canonicalize(part) {
            return rest.iter().rev().fold(found, |path, name| path.join(name));
        }
        match (part.parent(), part.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name);
                part = parent;
            }
            _ => return path.clone(),
        }
    }
}

/// Take an exclusive `flock` on `file`, which is open at `path`, without a
/// wait. Return the file, which holds the lock until its drop. When another
/// file handle holds the lock, the call fails with `Locked`.
pub(crate) fn try_lock(file: File, path: &Path) -> Result<File, Error> {
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Locked {
            path: path.to_owned(),
        }),
        Err(TryLockError::Error(source)) => Err(io_error(path, source)),
    }
}

/// Return the `Io` error of `source` at `path`.
pub(crate) fn io_error(path: &Path, source: io::Error) -> Error {
    Error::Io {
        path: path.to_owned(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;

    /// Return a new directory of the test `name`.
    fn fresh_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("zoe-fsutil-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Check that `outside_store` refuses `target`, and that the error
    /// names `target` and the directory `folder`.
    fn refused(store: &Path, blob_dir: Option<&Path>, target: &Path, folder: &Path) {
        let folder = fs::canonicalize(folder).unwrap();
        match outside_store(store, blob_dir, target) {
            Err(Error::InStore {
                path,
                folder: found,
            }) => assert_eq!((path.as_path(), found), (target, folder)),
            other => panic!("{target:?}: {other:?}"),
        }
    }

    #[test]
    fn a_path_in_the_store_directory_is_refused() {
        let root = fresh_dir("store");
        let store = root.join("store");
        fs::create_dir(&store).unwrap();
        fs::write(store.join("zoe.redb"), b"bytes").unwrap();
        for target in [
            store.clone(),
            store.join("zoe.redb"),
            store.join("new"),
            store.join("new").join("file"),
            store.join("blobs").join("file"),
            root.join("store").join("..").join("store").join("new"),
        ] {
            refused(&store, None, &target, &store);
        }

        // A link to the file, and a link to the directory.
        let file = root.join("file");
        symlink(store.join("zoe.redb"), &file).unwrap();
        refused(&store, None, &file, &store);
        let dir = root.join("dir");
        symlink(&store, &dir).unwrap();
        refused(&store, None, &dir.join("new"), &store);
        // The store through a link, the target through its own path.
        refused(&dir, None, &store.join("new"), &store);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_path_in_the_blob_directory_is_refused() {
        let root = fresh_dir("blobs");
        let (store, blobs) = (root.join("store"), root.join("elsewhere"));
        fs::create_dir(&store).unwrap();
        fs::create_dir(&blobs).unwrap();
        let target = blobs.join("file");
        outside_store(&store, None, &target).unwrap();
        refused(&store, Some(&blobs), &target, &blobs);

        // The directory `blobs` of the store is a link.
        symlink(&blobs, store.join("blobs")).unwrap();
        refused(&store, None, &target, &blobs);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_path_in_a_directory_of_an_open_store_is_refused() {
        let root = fresh_dir("open");
        let (dir, blobs) = (root.join("store"), root.join("elsewhere"));
        let options = zoe_core::Options {
            blob_dir: Some(blobs.clone()),
            ..zoe_core::Options::default()
        };
        let store = Store::open_with(&dir, options).unwrap();
        fs::create_dir_all(&blobs).unwrap();
        for (target, folder) in [
            (dir.join("zoe.redb"), &dir),
            (dir.join("new"), &dir),
            (blobs.join("new"), &blobs),
        ] {
            let folder = fs::canonicalize(folder).unwrap();
            match outside_open_store(&store, &target) {
                Err(Error::InStore {
                    path,
                    folder: found,
                }) => assert_eq!((path, found), (target, folder)),
                other => panic!("{target:?}: {other:?}"),
            }
        }
        outside_open_store(&store, &root.join("file")).unwrap();
        drop(store);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn two_blob_directories_that_share_files_are_refused() {
        let root = fresh_dir("shared");
        let (blobs, link) = (root.join("blobs"), root.join("link"));
        fs::create_dir(&blobs).unwrap();
        symlink(&blobs, &link).unwrap();
        for other in [
            blobs.clone(),
            link.clone(),
            blobs.join("new"),
            link.join("new"),
            root.clone(),
        ] {
            for (source, target) in [(&blobs, &other), (&other, &blobs)] {
                match separate_blob_dirs(source, target) {
                    Err(Error::SharedBlobDir { path, store }) => {
                        assert_eq!((&path, &store), (source, target));
                    }
                    found => panic!("{source:?} and {target:?}: {found:?}"),
                }
            }
        }

        // Directories beside each other. One of them does not exist.
        for other in ["blobs2", "new"] {
            separate_blob_dirs(&blobs, &root.join(other)).unwrap();
            separate_blob_dirs(&root.join(other), &blobs).unwrap();
        }
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_path_beside_the_store_is_taken() {
        let root = fresh_dir("beside");
        let store = root.join("store");
        fs::create_dir(&store).unwrap();
        for target in [
            root.join("file"),
            root.join("store.parquet"),
            root.join("new").join("file"),
        ] {
            outside_store(&store, None, &target).unwrap();
        }
        fs::remove_dir_all(&root).unwrap();
    }
}
