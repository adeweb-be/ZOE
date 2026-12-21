//! The checks of a blob directory when the store opens, and the removal
//! of the leftovers of a crash in `blobs/tmp/`.

use std::collections::BTreeSet;
use std::io::Read;
use std::ops::Bound::{Excluded, Included};

use super::{BlobStore, is_owned_name, oid_levels};
use crate::backend::Backend;
use crate::error::{Result, ZoeError};
use crate::format::blob::{
    BLOB_DIR, LAYOUT, LAYOUT_FILE, NEW_LAYOUT_FILE, TMP_DIR, blob_name, intent_tid, oid_dir,
};
use crate::format::{KeySpace, record_key, window};
use crate::types::{Oid, Tid};
use crate::vfs::parent;

impl BlobStore {
    /// Check the blob store when the store opens.
    ///
    /// The layout file must name the bushy layout. A writer refuses a blob
    /// directory without a layout file in two cases. When `backend` has
    /// blob records, it is not the blob directory of the store:
    /// `MissingBlobDir`. When the directory holds files of another
    /// program, the store must not take it: `NotBlobDir`.
    ///
    /// A writer takes the lock on the blob directory first, when the
    /// directory exists. A blob directory that another open store holds
    /// fails the open with `Locked`, before the open reads or removes
    /// anything there.
    ///
    /// Then a writer removes the leftovers of a crash in `blobs/tmp/`: the
    /// blob files that an intent file names and that `backend` has no blob
    /// record for, in its key spaces or in an open retention window, then
    /// the intent files and the temporary files. In `blobs/tmp/` it removes
    /// only the regular files whose names the store owns
    /// (`is_owned_name`). Other files stay. It does this only when the
    /// layout file exists. The first blob writes the layout file before any
    /// intent file or temporary file, so a directory without it holds none,
    /// and its other files are never removed.
    ///
    /// A read-only store only reads the layout file and changes nothing.
    /// It leaves the leftovers of a crash to the next writer. A blob file
    /// that a crash left without its blob record stays invisible, because
    /// every blob read starts from the blob record.
    pub(crate) fn open(&self, backend: &dyn Backend, read_only: bool) -> Result<()> {
        if !read_only && self.dir.exists(BLOB_DIR)? {
            self.lock_dir()?;
        }
        let layout = self.dir.exists(LAYOUT_FILE)?;
        if layout {
            let mut text = String::new();
            self.dir.read_file(LAYOUT_FILE)?.read_to_string(&mut text)?;
            if text.trim() != LAYOUT {
                return Err(ZoeError::Format(format!(
                    "blob layout {:?}: only {LAYOUT:?} is supported",
                    text.trim()
                )));
            }
        }
        if read_only {
            return Ok(());
        }
        if !layout {
            self.check_present(backend)?;
            return self.check_new();
        }
        if self.dir.exists(TMP_DIR)? {
            self.recover(backend)?;
        }
        Ok(())
    }

    /// Fail with `MissingBlobDir` when `backend` has blob records and the
    /// blob directory has no layout file. The first blob of a store makes
    /// its layout file durable before any blob record. So such a directory
    /// is not the blob directory of the store. The call changes nothing.
    pub(crate) fn check_present(&self, backend: &dyn Backend) -> Result<()> {
        if !self.dir.exists(LAYOUT_FILE)? && backend.has_blobs()? {
            return Err(ZoeError::MissingBlobDir {
                path: self.dir.path(BLOB_DIR),
            });
        }
        Ok(())
    }

    /// Check that a blob directory without a layout file holds no file of
    /// another program, and fail with `NotBlobDir` when it does. A missing
    /// directory passes. A directory passes when it is empty, or when it
    /// holds only `tmp/`, empty or with only the new layout file: the first
    /// blob of a store creates these before the layout file.
    pub(super) fn check_new(&self) -> Result<()> {
        if !self.dir.exists(BLOB_DIR)? {
            return Ok(());
        }
        let tmp = &TMP_DIR[BLOB_DIR.len() + 1..];
        let new_layout = &NEW_LAYOUT_FILE[TMP_DIR.len() + 1..];
        let fresh = match &self.dir.list_entries(BLOB_DIR)?[..] {
            [] => true,
            [name] if name == tmp && !self.dir.list_files(BLOB_DIR)?.contains(name) => {
                let entries = self.dir.list_entries(TMP_DIR)?;
                entries.is_empty()
                    || (entries == [new_layout] && self.dir.list_files(TMP_DIR)? == [new_layout])
            }
            _ => false,
        };
        if fresh {
            Ok(())
        } else {
            Err(ZoeError::NotBlobDir {
                path: self.dir.path(BLOB_DIR),
            })
        }
    }

    /// Remove the leftovers of a crash in `blobs/tmp/`. Only regular
    /// files with a name that the store owns are removed there. Other
    /// files stay: with a shared blob directory, a ZEO client keeps its
    /// temporary files in `blobs/tmp/`.
    fn recover(&self, backend: &dyn Backend) -> Result<()> {
        let mut leftovers = Vec::new();
        let mut intents = Vec::new();
        for file in self.dir.list_files(TMP_DIR)? {
            if !is_owned_name(&file) {
                continue;
            }
            let name = format!("{TMP_DIR}/{file}");
            if let Some(tid) = intent_tid(&file) {
                // An intent that does not decode was not synced, so its
                // finish created no directory and renamed no blob file.
                if let Some(oids) = self.read_intent(&name, tid)? {
                    intents.push((tid, oids));
                }
            }
            leftovers.push(name);
        }

        // A finish creates oid directories only after its intent file is
        // durable. A process that stops between a creation and the sync
        // of the parent leaves a directory that exists but that a power
        // loss can remove. A later finish does not create it again, so
        // the sync happens here. The set gives a parent before its
        // children.
        let mut parents = BTreeSet::new();
        for oid in intents.iter().flat_map(|(_, oids)| oids) {
            for level in oid_levels(*oid) {
                if !self.dir.exists(&level)? {
                    break;
                }
                parents.insert(parent(&level).to_owned());
            }
        }
        for dir in &parents {
            self.dir.sync_dir_at(dir)?;
        }

        let windows = Windows::read(backend)?;
        let mut orphan_dirs = BTreeSet::new();
        for (tid, oids) in &intents {
            for &oid in oids {
                if has_blob_record(backend, oid, *tid)? || windows.hold_blob(oid, *tid)? {
                    continue;
                }
                let blob = blob_name(oid, *tid);
                if self.dir.exists(&blob)? {
                    self.dir.remove(&blob)?;
                }
                // An open that a crash stopped can have removed the file
                // without a sync of its directory. A power loss then brings
                // the file back. So the directory is synced also when the
                // file is gone.
                let dir = oid_dir(oid);
                if self.dir.exists(&dir)? {
                    orphan_dirs.insert(dir);
                }
            }
        }
        // The removals of the blob files are durable before the removal of
        // their intent file.
        for dir in &orphan_dirs {
            self.dir.sync_dir_at(dir)?;
        }
        for name in &leftovers {
            self.dir.remove(name)?;
        }
        if !leftovers.is_empty() {
            self.dir.sync_dir_at(TMP_DIR)?;
        }
        Ok(())
    }
}

/// Tell if `backend` has the blob record of `oid` at `tid`. A damaged blob
/// record is a blob record: its commit is durable.
fn has_blob_record(backend: &dyn Backend, oid: Oid, tid: Tid) -> Result<bool> {
    match backend.load_blob(oid, tid) {
        Ok(found) => Ok(found.is_some()),
        Err(ZoeError::CorruptBlob { .. } | ZoeError::Format(_)) => Ok(true),
        Err(e) => Err(e),
    }
}

/// The retention windows of a store that a revert can give back (ADR
/// 0066).
struct Windows<'a> {
    /// The backend that holds the rows of the windows: the overlay of a
    /// fork, else the store.
    rows: &'a dyn Backend,
    /// The pack tid of each window that has a header.
    packs: Vec<Tid>,
}

impl<'a> Windows<'a> {
    /// Read the headers of the windows of `backend`.
    ///
    /// A window without a header is a close that a crash or a stop left. No
    /// revert gives it back, so its blob files can go now: the next close
    /// removes its rows, and accepts a blob file that is gone.
    fn read(backend: &'a dyn Backend) -> Result<Self> {
        let rows = backend.overlay().unwrap_or(backend);
        // The keys of the headers start with the byte 0, and no key of a
        // row does.
        let headers = rows.window_rows(Included(&[0]), Excluded(&[1]), usize::MAX)?;
        let packs = headers
            .iter()
            .filter_map(|(key, _)| Some(Tid(u64::from_be_bytes(key.get(1..)?.try_into().ok()?))))
            .collect();
        Ok(Self { rows, packs })
    }

    /// Tell if a window holds the blob record of `oid` at `tid`. The call
    /// reads at most two rows of each window: the record, and the kept
    /// revision. It never scans a window.
    fn hold_blob(&self, oid: Oid, tid: Tid) -> Result<bool> {
        let revision = record_key(oid, tid);
        // A pack moves only revisions at or before its tid.
        for &pack in self.packs.iter().filter(|&&pack| pack >= tid) {
            for space in [KeySpace::Records, KeySpace::PackKept] {
                let key = window::row_key(space, pack, &revision)
                    .expect("a window keeps the rows of these key spaces");
                let mut found = self.rows.window_rows(Included(&key), Included(&key), 1)?;
                if let Some((_, row)) = found.pop()
                    && self.names_blob(space, &key, &revision, &row)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Tell if `row`, the stored frame of the row `key` of a window, holds
    /// a blob record. The row holds `revision` of `space`. A row that does
    /// not read counts as a blob record, as a damaged blob record does: the
    /// close of its window takes the blob file.
    fn names_blob(&self, space: KeySpace, key: &[u8], revision: &[u8], row: &[u8]) -> bool {
        let frames = self.rows.frames();
        let Ok(outer) = frames.decode(KeySpace::PackWindow, key, row) else {
            return true;
        };
        if space == KeySpace::Records {
            return window::decode_record(&outer.data).is_none_or(|(_, blob)| blob.is_some());
        }
        let Ok(kept) = frames.decode(KeySpace::PackKept, revision, &outer.data) else {
            return true;
        };
        window::decode_kept(&kept.data).is_none_or(|(_, _, blob)| blob.is_some())
    }
}
