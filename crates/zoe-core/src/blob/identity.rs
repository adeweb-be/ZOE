//! The identity of the store in its blob directory: the file `.identity`
//! (ADR 0075, section "What format 7 declares").
//!
//! The file goes into place by a rename, and only into a directory with a
//! durable layout file. A directory without the file is one of an older
//! format, or one that a crash left: the next writer open writes the file
//! after its other checks.

use std::io::Read;
use std::sync::MutexGuard;

use super::{BlobStore, Ready};
use crate::error::{Result, ZoeError};
use crate::format::blob::{BLOB_DIR, IDENTITY_FILE, LAYOUT_FILE, TMP_DIR};
use crate::format::pair::Identity;

/// A change of the identity between its two steps. The blob directory has
/// no file `.identity`, and no other thread writes one.
pub(crate) struct IdentityChange<'a> {
    blobs: &'a BlobStore,
    ready: MutexGuard<'a, Ready>,
    identity: Identity,
}

impl BlobStore {
    /// Fail with `ForeignBlobDir` when the blob directory holds the
    /// identity of another store. A directory without the file passes. The
    /// call changes nothing.
    pub(crate) fn check_identity(&self) -> Result<()> {
        self.holds_identity(crate::lock(&self.ready).identity)?;
        Ok(())
    }

    /// Tell if the blob directory holds `identity`. A directory without the
    /// file gives false, and another identity is `ForeignBlobDir`.
    fn holds_identity(&self, identity: Identity) -> Result<bool> {
        if !self.dir.exists(IDENTITY_FILE)? {
            return Ok(false);
        }
        let mut text = String::new();
        self.dir
            .read_file(IDENTITY_FILE)?
            .read_to_string(&mut text)?;
        let held: Identity = text.trim().parse().map_err(|error| {
            let path = self.dir.path(IDENTITY_FILE);
            ZoeError::Format(format!(
                "{}: {error}: remove the file, and the next open for writes writes it again",
                path.display()
            ))
        })?;
        if held != identity {
            return Err(ZoeError::ForeignBlobDir {
                path: self.dir.path(BLOB_DIR),
            });
        }
        Ok(true)
    }

    /// Check the identity in the blob directory as `check_identity` does,
    /// and write the file when it is missing. The layout file is durable.
    pub(super) fn keep_identity(&self, identity: Identity) -> Result<()> {
        if self.holds_identity(identity)? {
            return Ok(());
        }
        if !self.dir.exists(TMP_DIR)? {
            self.dir.create_dir(TMP_DIR)?;
        }
        // The rename puts a whole file into place. `blobs/tmp/` needs no
        // sync: a crash that loses the file leaves a directory without it.
        let temp = self.new_temp_name();
        self.write_synced(&temp, identity.to_string().as_bytes())?;
        self.dir.rename(&temp, IDENTITY_FILE)?;
        self.dir.sync_dir_at(BLOB_DIR)?;
        Ok(())
    }

    /// Begin a change to the identity `identity`: remove the file of the
    /// blob directory and make the removal durable. The caller then writes
    /// the row `identity`, and calls `finish`. So a crash never leaves a
    /// file that names another identity than the row.
    ///
    /// The caller holds the commit sequencer. The holder of the change
    /// takes no other lock.
    pub(crate) fn change_identity(&self, identity: Identity) -> Result<IdentityChange<'_>> {
        let ready = crate::lock(&self.ready);
        if self.dir.exists(IDENTITY_FILE)? {
            self.dir.remove(IDENTITY_FILE)?;
            self.dir.sync_dir_at(BLOB_DIR)?;
        }
        Ok(IdentityChange {
            blobs: self,
            ready,
            identity,
        })
    }
}

impl IdentityChange<'_> {
    /// End the change after the write of the row: write the file of the
    /// blob directory. A store without a blob directory gets the file with
    /// its first blob.
    pub(crate) fn finish(mut self) -> Result<()> {
        self.ready.identity = self.identity;
        if self.blobs.dir.exists(LAYOUT_FILE)? {
            self.blobs.keep_identity(self.identity)?;
        }
        Ok(())
    }
}
