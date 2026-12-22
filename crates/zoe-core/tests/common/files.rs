//! The files of a store, on disk and in a `MemVfs`.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use redb::StorageBackend;
use zoe_core::vfs::{MemVfs, Vfs};

/// The database file of a store.
pub const DATABASE: &str = "zoe.redb";

/// Return every entry under `dir`, by path: the bytes of a file, `None`
/// for a directory.
pub fn tree(dir: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path.clone());
                entries.insert(path, None);
            } else {
                entries.insert(path.clone(), Some(fs::read(&path).unwrap()));
            }
        }
    }
    entries
}

/// Return the bytes of every file under `dir`, by path.
pub fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    tree(dir)
        .into_iter()
        .filter_map(|(path, bytes)| Some((path, bytes?)))
        .collect()
}

/// Check that only `zoe.redb` differs between `before` and `after`, two
/// trees of `dir`: the same entries, and the same bytes in every other
/// file.
pub fn assert_only_the_database_changed(
    dir: &Path,
    before: &BTreeMap<PathBuf, Option<Vec<u8>>>,
    after: &BTreeMap<PathBuf, Option<Vec<u8>>>,
) {
    let database = dir.join(DATABASE);
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>(),
        "the open added or removed an entry"
    );
    for (path, bytes) in before {
        if *path != database {
            assert!(after[path] == *bytes, "the open changed {}", path.display());
        }
    }
}

/// Return the number of blob files under `dir`: 0 when `dir` does not
/// exist.
pub fn count_blob_files(dir: &Path) -> usize {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    entries
        .map(|entry| entry.unwrap().path())
        .map(|path| {
            if path.is_dir() {
                count_blob_files(&path)
            } else {
                usize::from(path.extension().is_some_and(|ext| ext == "blob"))
            }
        })
        .sum()
}

/// Return the bytes of every file of `vfs`, by name.
pub fn mem_files(vfs: &MemVfs) -> BTreeMap<String, Vec<u8>> {
    vfs.names()
        .into_iter()
        .map(|name| {
            let file = vfs.file(&name);
            let mut bytes = vec![0; file.len().unwrap() as usize];
            file.read(0, &mut bytes).unwrap();
            (name, bytes)
        })
        .collect()
}

/// Return the bytes of every file of `vfs`, by path, as [`files`] gives
/// those of a directory.
pub fn mem_files_by_path(vfs: &MemVfs) -> BTreeMap<PathBuf, Vec<u8>> {
    mem_files(vfs)
        .into_iter()
        .map(|(name, bytes)| (PathBuf::from(name), bytes))
        .collect()
}

/// Return the bytes of the file `name` of `vfs`.
pub fn file_bytes(vfs: &MemVfs, name: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    vfs.read_file(name)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

/// Return the names of the blob files of the store in `vfs`, outside
/// `blobs/tmp/`.
pub fn blob_files(vfs: &MemVfs) -> Vec<String> {
    let mut names = vfs.names();
    names.retain(|name| {
        name.starts_with("blobs/") && name.ends_with(".blob") && !name.starts_with("blobs/tmp/")
    });
    names
}

/// Return the names of the files in `blobs/tmp/` of the store in `vfs`.
pub fn tmp_files(vfs: &MemVfs) -> Vec<String> {
    let mut names = vfs.names();
    names.retain(|name| name.starts_with("blobs/tmp/"));
    names
}
