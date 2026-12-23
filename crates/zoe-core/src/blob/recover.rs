//! The checks of a blob directory when the store opens, and the removal
//! of the leftovers of a crash in `blobs/tmp/`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::ops::Bound::{Excluded, Included};
use std::sync::atomic::Ordering;

use super::{BlobStore, is_owned_name, oid_levels, temp_number};
use crate::backend::Backend;
use crate::error::{Result, ZoeError};
use crate::format::blob::{
    BLOB_DIR, LAYOUT, LAYOUT_FILE, NEW_LAYOUT_FILE, TMP_DIR, blob_name, intent_tid, oid_dir,
};
use crate::format::{KeySpace, record_key, window};
use crate::types::{Oid, Tid};
use crate::vfs::parent;

/// The blob records whose files the check of the owner looks for.
pub(super) const OWNER_RECORDS: usize = 16;

/// The directories of the blob tree that the check of the owner lists at
/// most. A level of the tree holds at most 256 directories, and the last
/// one holds the revisions of one blob.
pub(super) const OWNER_DIRS: usize = 1024;

/// The blob files without a record that end the check of the owner.
const OWNER_FILES: usize = 64;

/// The levels of the directory of an oid: one for each byte.
const OID_LEVELS: usize = 8;

impl BlobStore {
    /// Check the blob store when the store opens.
    ///
    /// The layout file must name the bushy layout. A writer refuses a blob
    /// directory without a layout file in two cases. When `backend` has
    /// blob records, it is not the blob directory of the store:
    /// `MissingBlobDir`. When the directory holds files of another
    /// program, the store must not take it: `NotBlobDir`. A writer also
    /// refuses the blob directory of another store, with `ForeignBlobDir`:
    /// one that holds another identity (`check_identity`), and one that
    /// holds the blob files of another store (`check_owner`).
    ///
    /// A writer takes the lock on the blob directory first, when the
    /// directory exists. A blob directory that another open store holds
    /// fails the open with `Locked`, before the open reads or removes
    /// anything there. The checks come next, so a refused open changes
    /// nothing in the directory.
    ///
    /// Then a writer removes the leftovers of a crash in `blobs/tmp/`: the
    /// blob files that an intent file names and that `backend` has no blob
    /// record for, in its key spaces or in an open retention window, then
    /// the intent files and the temporary files. In `blobs/tmp/` it removes
    /// only the regular files whose names the store owns
    /// (`is_owned_name`). Other files stay. It does this only when the
    /// layout file exists. The first blob writes the layout file before any
    /// intent file or temporary file, so a directory without it holds none,
    /// and its other files are never removed. Last, it writes the identity
    /// of the store into a directory with a layout file and without an
    /// identity (`keep_identity`).
    ///
    /// A read-only store only reads the layout file and changes nothing.
    /// It leaves the leftovers of a crash to the next writer. A blob file
    /// that a crash left without its blob record stays invisible, because
    /// every blob read starts from the blob record.
    pub(crate) fn open(&self, backend: &dyn Backend, read_only: bool) -> Result<()> {
        if read_only {
            self.check_layout()?;
            return Ok(());
        }
        if !self.check_dir(backend)? {
            return Ok(());
        }
        if self.dir.exists(TMP_DIR)? {
            self.recover(backend)?;
        }
        let identity = crate::lock(&self.ready).identity;
        self.keep_identity(identity)
    }

    /// Take the lock on the blob directory and check the directory, as
    /// `open` tells for a writer. Change nothing. Tell if the directory has
    /// a layout file.
    pub(crate) fn check_dir(&self, backend: &dyn Backend) -> Result<bool> {
        if self.dir.exists(BLOB_DIR)? {
            self.lock_dir()?;
        }
        if !self.check_layout()? {
            self.check_present(backend)?;
            self.check_new()?;
            return Ok(false);
        }
        self.check_identity()?;
        self.check_owner(backend)?;
        Ok(true)
    }

    /// Check that the layout file names the bushy layout. Return false when
    /// there is no layout file.
    fn check_layout(&self) -> Result<bool> {
        if !self.dir.exists(LAYOUT_FILE)? {
            return Ok(false);
        }
        let mut text = String::new();
        self.dir.read_file(LAYOUT_FILE)?.read_to_string(&mut text)?;
        if text.trim() != LAYOUT {
            return Err(ZoeError::Format(format!(
                "blob layout {:?}: only {LAYOUT:?} is supported",
                text.trim()
            )));
        }
        Ok(true)
    }

    /// Write an intent file for each commit of `blobs`: the oids of its
    /// blobs by the tid of the commit. The caller then removes the commits
    /// from the store, and the next writer open removes the blob files
    /// (`open`). `backend` gives the rows that stay.
    ///
    /// The call first checks the directory. A directory without a layout
    /// file is not the blob directory of these commits: `MissingBlobDir`.
    ///
    /// The store is not open, so `blobs/tmp/` can hold the leftovers of a
    /// crash. They stay for the next writer open: before a fold, only that
    /// open knows which blob files the log still names.
    pub(crate) fn intend_drop(
        &self,
        backend: &dyn Backend,
        blobs: &BTreeMap<Tid, Vec<Oid>>,
    ) -> Result<()> {
        if blobs.is_empty() {
            return Ok(());
        }
        if !self.check_dir(backend)? {
            return Err(ZoeError::MissingBlobDir {
                path: self.dir.path(BLOB_DIR),
            });
        }
        self.skip_temp_names()?;
        for (&tid, oids) in blobs {
            self.intend_removal(tid, oids)?;
        }
        Ok(())
    }

    /// Start the numbers of the new temporary files after each number that
    /// a name in `blobs/tmp/` has.
    fn skip_temp_names(&self) -> Result<()> {
        if !self.dir.exists(TMP_DIR)? {
            return Ok(());
        }
        let names = self.dir.list_entries(TMP_DIR)?;
        let last = names.iter().filter_map(|name| temp_number(name)).max();
        if let Some(last) = last {
            let next = last.saturating_add(1);
            self.waiting.next_temp.fetch_max(next, Ordering::Relaxed);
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

    /// Fail with `ForeignBlobDir` when `backend` has blob records and the
    /// blob directory is the one of another store (`is_foreign`). The call
    /// changes nothing.
    ///
    /// The check refuses a directory only on evidence. A read that fails
    /// is none, so the store then opens.
    pub(crate) fn check_owner(&self, backend: &dyn Backend) -> Result<()> {
        if self.is_foreign(backend).unwrap_or(false) {
            return Err(ZoeError::ForeignBlobDir {
                path: self.dir.path(BLOB_DIR),
            });
        }
        Ok(())
    }

    /// Tell if the blob directory is the one of another store.
    ///
    /// A durable blob record always has its file. So the first blob record
    /// whose file is in its place ends the check: an open looks at one file
    /// as a rule. When none of the first `OWNER_RECORDS` blob records has
    /// its file, the call walks the blob tree. It answers true when it
    /// finds a blob file that the store does not know, and none that the
    /// store knows. So a store that lost its blob files still opens, with an
    /// empty tree or with a part of its files. The walk lists at most
    /// `OWNER_DIRS` directories, whatever the size of the tree. A pack
    /// leaves empty directories, so it can end before it finds a file.
    ///
    /// Two cases pass: a store without a blob record, and a copy of a store
    /// that gets the directory of the original. `check_identity` refuses
    /// them when the two stores do not have the same identity.
    fn is_foreign(&self, backend: &dyn Backend) -> Result<bool> {
        // The blob directory of a fork holds the files of its overlay only.
        let rows = backend.overlay().unwrap_or(backend);
        let records = rows.first_blobs(OWNER_RECORDS)?;
        if records.is_empty() {
            return Ok(false);
        }
        for (oid, tid) in records {
            if self.dir.exists(&blob_name(oid, tid))? {
                return Ok(false);
            }
        }
        let windows = Windows::read(rows)?;
        let mut unknown = 0;
        // The directories to list, the next one last: the name, the bytes of
        // the oid that it gives, and their number.
        let mut dirs = vec![(BLOB_DIR.to_owned(), 0, 0)];
        for _ in 0..OWNER_DIRS {
            let Some((dir, oid, level)) = dirs.pop() else {
                break;
            };
            if level < OID_LEVELS {
                let names = self.dir.list_entries(&dir)?;
                for (name, byte) in names.iter().rev().filter_map(|n| Some((n, oid_byte(n)?))) {
                    dirs.push((format!("{dir}/{name}"), oid << 8 | byte, level + 1));
                }
                continue;
            }
            for file in self.dir.list_files(&dir)? {
                let Some(tid) = blob_tid(Oid(oid), &file) else {
                    continue;
                };
                if knows_blob(rows, &windows, Oid(oid), tid)? {
                    return Ok(false);
                }
                unknown += 1;
                if unknown == OWNER_FILES {
                    return Ok(true);
                }
            }
        }
        Ok(unknown > 0)
    }

    /// Remove each blob file that the store of `backend` does not know
    /// (`knows_blob`), and make the removals durable. A placed blob has no
    /// blob record before the commit of its finish, so no finish may run.
    pub(crate) fn remove_unknown(&self, backend: &dyn Backend) -> Result<()> {
        if !self.dir.exists(BLOB_DIR)? {
            return Ok(());
        }
        let windows = Windows::read(backend)?;
        // A call that stopped can have removed a file without the sync of its
        // directory. So the sync takes each directory.
        let mut visited = Vec::new();
        // The directories to read: the name, the bytes of the oid that it
        // gives, and their number.
        let mut dirs = vec![(BLOB_DIR.to_owned(), 0, 0)];
        while let Some((dir, oid, level)) = dirs.pop() {
            if level < OID_LEVELS {
                let names = self.dir.list_entries(&dir)?;
                for (name, byte) in names.iter().filter_map(|n| Some((n, oid_byte(n)?))) {
                    dirs.push((format!("{dir}/{name}"), oid << 8 | byte, level + 1));
                }
                continue;
            }
            for file in self.dir.list_files(&dir)? {
                if let Some(tid) = blob_tid(Oid(oid), &file)
                    && !knows_blob(backend, &windows, Oid(oid), tid)?
                {
                    self.dir.remove(&format!("{dir}/{file}"))?;
                }
            }
            visited.push(dir);
        }
        if !visited.is_empty() {
            self.dir.sync_many(&[], &visited)?;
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

/// Return the byte of the oid that `name` gives, the name of a directory of
/// the blob tree. Return `None` for another name, such as `tmp`.
fn oid_byte(name: &str) -> Option<u64> {
    let byte = u8::from_str_radix(name.strip_prefix("0x")?, 16).ok()?;
    (name == format!("0x{byte:02x}")).then_some(byte.into())
}

/// Return the tid of `file`, a name in the directory of `oid`. Return `None`
/// when `file` is not the name of a blob file.
fn blob_tid(oid: Oid, file: &str) -> Option<Tid> {
    let (digits, _) = file.strip_prefix("0x")?.split_once('.')?;
    let tid = Tid(u64::from_str_radix(digits, 16).ok()?);
    (blob_name(oid, tid) == format!("{}/{file}", oid_dir(oid))).then_some(tid)
}

/// Tell if the store of `rows`, whose retention windows are `windows`,
/// knows the blob file of `oid` at `tid`: by a blob record, by a record, or
/// by a row of a window. The record tells it also when the key of the blob
/// record is damaged.
fn knows_blob(rows: &dyn Backend, windows: &Windows<'_>, oid: Oid, tid: Tid) -> Result<bool> {
    Ok(has_blob_record(rows, oid, tid)?
        || rows.load_serial(oid, tid)?.is_some()
        || windows.hold_blob(oid, tid)?)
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
