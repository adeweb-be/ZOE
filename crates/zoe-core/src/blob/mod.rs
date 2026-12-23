//! The blob store: one file per blob, beside the store, in the BushyLayout
//! of ZODB. `format::blob` gives the names.
//!
//! A new blob goes into a temporary file in `blobs/tmp/`. The file
//! computes the BLAKE3 hash of the bytes while they are written.
//! `store_blob` syncs the file. A client can also write the file itself in
//! `blobs/tmp/` and give its path: `store_blob_at` syncs the file, renames
//! it to a temporary name of the core and computes its hash. The core never
//! copies the file. `finish` places the blobs before the
//! backend commit: it writes and syncs an intent file that names the tid
//! and the oids, renames each blob file into its place, and syncs each
//! directory. The blob record holds the hash and the size, in the same
//! backend write transaction as the record. After the commit, `finish`
//! removes the intent file. A deferred commit has no sync, so it keeps its
//! intent file until a durable commit covers it.
//!
//! A placement of a finish that fails keeps what it made: its intent file
//! and the blob files that it renamed. No blob record names these files,
//! and the next writer open removes them. `Unplaced` tells if the failure
//! fails one commit or halts the store.
//!
//! A deferred restore can also defer its blobs
//! (`begin_restore_deferred_blobs`). Its blob files stay in `blobs/tmp/`
//! without a sync, and its finish places nothing. Before the next durable
//! commit, `Waiting::place` places all the waiting blobs at once: it
//! writes an intent file for each tid, makes the blob files, the intent
//! files and `blobs/tmp/` durable with one `Vfs::sync_many`, renames each
//! blob file into its place, then makes the directories durable with a
//! second `Vfs::sync_many`. A read of a waiting blob places them first. So
//! the syncs of the blobs come once per durable commit, not once per blob,
//! and an intent file is durable before any blob file that it names goes
//! into the tree.
//!
//! So a durable blob record always has its file. A crash can leave a blob
//! file without its blob record, but then the intent file is on disk.
//! Opening a store reads only `blobs/tmp/`: it removes the blob files that
//! an intent file names and that have no blob record, then the intent
//! files and the temporary files. In `blobs/tmp/` it removes only the
//! regular files whose names the store owns: `<digits>.tmp`, the intent
//! files and `layout.tmp`. Every other file stays. With a shared blob
//! directory, `blobs/tmp/` is also the temporary directory of each ZEO
//! client, so the files of the clients stay.
//!
//! Pack uses the same intent files. Before it commits the removal of blob
//! records, it writes and syncs an intent file for each tid of them. After
//! the commit, it removes the blob files, syncs their directories and
//! removes the intent files. So a crash after the commit leaves the intent
//! file, and the next open removes the files.
//!
//! `dir` holds the directories of a blob store other than the store
//! directory, `recover` the checks and the recovery of an open, `identity`
//! the identity of the store in the blob directory, and `file` the blob
//! files that a transaction writes and reads.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::backend::{BeforeSync, BlobRecord};
use crate::crypt::{self, CheckReader, OpenReader, SealWriter};
use crate::error::{Result, ZoeError};
use crate::format::blob::{
    BLOB_DIR, LAYOUT, LAYOUT_FILE, NEW_LAYOUT_FILE, TMP_DIR, blob_name, decode_intent_in,
    encode_intent_in, intent_name, intent_tid, oid_dir, sealed_head, sealed_salt,
};
use crate::format::pair::Identity;
use crate::format::seal::{
    BLOB_HEAD_LEN, BLOB_MAGIC, CHUNK_LEN, SALT_LEN, TRAILER_LEN, sealed_blob_len,
};
use crate::format::{FrameError, Frames};
use crate::store::Opened;
use crate::types::{Oid, Tid};
use crate::vfs::{Dir, DirLock, WriteFile, parent};

mod dir;
mod file;
mod identity;
#[cfg(test)]
mod owner_tests;
mod recover;
#[cfg(test)]
mod tests;

pub(crate) use dir::{ReadOnlyDir, Relocated};
pub use file::{BlobFile, BlobReader, CheckedBlob};
pub(crate) use file::{PendingBlob, Sink};
pub(crate) use identity::IdentityChange;

/// The blob files of a store.
pub(crate) struct BlobStore {
    /// The store directory. It holds the single-writer lock while the
    /// store is open. The staging area shares it through an `Arc`, and
    /// nothing outside `Opened` holds it.
    dir: Arc<dyn Dir>,
    /// What `make_ready` prepares. Its holder takes no other lock than
    /// `dir_lock`, so a holder of the commit sequencer can take it.
    ready: Mutex<Ready>,
    /// The lock on the blob directory itself, once a writer took it. Two
    /// open stores never share a blob directory.
    dir_lock: Mutex<Option<DirLock>>,
    /// The waiting blobs and the kept intent files. The backend shares it,
    /// to place the blobs before a durable commit.
    waiting: Arc<Waiting>,
    /// How the store writes its frames: the intent files carry its branch
    /// id, and an encrypted store seals them.
    frames: Frames,
}

/// The state of the blob directory.
struct Ready {
    /// True when `blobs/`, `blobs/tmp/` and the layout file are durable, and
    /// the directory holds the identity.
    done: bool,
    /// The identity of the store.
    identity: Identity,
}

/// The blobs of the deferred commits that defer their blobs, and the intent
/// files of the deferred commits that no durable commit covers yet.
pub(crate) struct Waiting {
    /// The directory of the blob store.
    dir: Arc<dyn Dir>,
    /// The number of the next temporary file of the blob store.
    next_temp: AtomicU64,
    /// The waiting blobs. The holder of this mutex takes only the mutex of
    /// `fresh` or of `kept` under it. A leader and `Store::sync` take it
    /// under the commit sequencer, `BeforeSync` inside a durable redb
    /// commit, and a read of a blob on its own. So its holder never waits
    /// for the commit sequencer or for the writer of redb.
    state: Mutex<WaitingState>,
    /// The levels of oid directories that a placement created, and whose
    /// parents it has not synced yet. A finish that fails before that sync
    /// leaves its level here. The holder of this mutex takes no other lock.
    fresh: Mutex<BTreeSet<String>>,
    /// The intent files of the deferred commits that no durable commit
    /// covers yet. The holder of this mutex takes no other lock.
    kept: Mutex<Vec<String>>,
    /// How the store writes its frames: the intent files carry its branch
    /// id, and an encrypted store seals them.
    frames: Frames,
}

/// The waiting blobs, and the outcome of the placements.
#[derive(Default)]
struct WaitingState {
    /// The blobs that wait in `blobs/tmp/` for `place`, in commit order.
    blobs: Vec<WaitingBlob>,
    /// True after a placement failed. The blobs then stay waiting for
    /// good: no call places them, and no commit makes their records
    /// durable.
    failed: bool,
}

/// The error of a placement of a finish.
pub(crate) struct Unplaced {
    pub(crate) error: ZoeError,
    /// True when a sync failed. The directory entries that it did not make
    /// durable can be lost, and a later sync can report no error for them.
    /// Later commits need these directories: each blob goes through
    /// `blobs/tmp/`, an oid directory holds each revision of its blob, and
    /// a level of an oid directory holds the levels below it. False when no
    /// later commit depends on what the placement left.
    pub(crate) halts: bool,
}

impl Unplaced {
    /// Return the error of a sync that failed.
    fn synced(error: io::Error) -> Self {
        Self {
            error: error.into(),
            halts: true,
        }
    }
}

/// The error of a step that is not a sync.
impl From<io::Error> for Unplaced {
    fn from(error: io::Error) -> Self {
        Self {
            error: error.into(),
            halts: false,
        }
    }
}

impl From<Unplaced> for ZoeError {
    fn from(unplaced: Unplaced) -> Self {
        unplaced.error
    }
}

/// A blob of a deferred commit that waits in `blobs/tmp/`.
struct WaitingBlob {
    oid: Oid,
    tid: Tid,
    /// The temporary file of the blob.
    temp: String,
    /// True when the file is a hard link of a committed blob file.
    linked: bool,
}

impl BlobStore {
    /// Return the blob store of the store directory `dir` of a store that
    /// is not a fork. This reads nothing: `open` checks the store
    /// directory.
    #[cfg(test)]
    pub(crate) fn new(dir: Arc<dyn Dir>) -> Self {
        let frames = Frames::plain(crate::format::MAIN_BRANCH);
        Self::new_in(dir, frames, Identity::from_bytes([0; 16]))
    }

    /// Return the blob store of the store directory `dir` of the store
    /// whose frames are `frames` and whose identity is `identity`, as `new`
    /// does.
    pub(crate) fn new_in(dir: Arc<dyn Dir>, frames: Frames, identity: Identity) -> Self {
        let waiting = Arc::new(Waiting {
            dir: Arc::clone(&dir),
            next_temp: AtomicU64::new(0),
            state: Mutex::new(WaitingState::default()),
            fresh: Mutex::new(BTreeSet::new()),
            kept: Mutex::new(Vec::new()),
            frames: frames.clone(),
        });
        Self {
            dir,
            ready: Mutex::new(Ready {
                done: false,
                identity,
            }),
            dir_lock: Mutex::new(None),
            waiting,
            frames,
        }
    }

    /// Return the work that the backend runs before a durable commit:
    /// the placement of the waiting blobs.
    pub(crate) fn before_sync(&self) -> Arc<dyn BeforeSync> {
        Arc::clone(&self.waiting) as Arc<dyn BeforeSync>
    }

    /// Place the waiting blobs. See `Waiting::place`.
    pub(crate) fn place_waiting(&self) -> Result<()> {
        self.waiting.place()
    }

    /// Tell if the blob file of `oid` at `tid` exists. This reads no byte
    /// of the file. The waiting blobs go into their place first.
    pub(crate) fn has_file(&self, oid: Oid, tid: Tid) -> Result<bool> {
        self.waiting.place_for(oid, tid)?;
        Ok(self.dir.exists(&blob_name(oid, tid))?)
    }

    /// Take the lock on the blob directory itself, when this store does not
    /// hold it yet. The lock is `flock` on a descriptor of the directory,
    /// so it adds no file to the directory. A lock that another open store
    /// holds fails with `Locked`, and that store keeps its files. A
    /// filesystem that cannot lock a directory fails the call: the store
    /// never runs without the lock.
    fn lock_dir(&self) -> Result<()> {
        let mut held = crate::lock(&self.dir_lock);
        if held.is_some() {
            return Ok(());
        }
        match self.dir.lock_dir(BLOB_DIR) {
            Ok(lock) => {
                *held = Some(lock);
                Ok(())
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Err(ZoeError::Locked),
            Err(e) => {
                let path = self.dir.path(BLOB_DIR);
                let message = format!("cannot lock the blob directory {}: {e}", path.display());
                Err(io::Error::new(e.kind(), message).into())
            }
        }
    }

    /// Create `blobs/`, `blobs/tmp/` and the layout file when they do not
    /// exist, and make them durable. Then check the identity in the
    /// directory, or write it (`keep_identity`).
    ///
    /// A process that stops before a sync can leave these entries in a
    /// state that exists but is not durable. So the parents are synced
    /// also when the entries exist.
    fn make_ready(&self) -> Result<()> {
        let mut ready = crate::lock(&self.ready);
        if ready.done {
            return Ok(());
        }
        if !self.dir.exists(BLOB_DIR)? {
            self.dir.create_dir(BLOB_DIR)?;
        }
        self.lock_dir()?;
        self.dir.sync_dir_at(parent(BLOB_DIR))?;
        // The directory can come after the open. A layout file goes only
        // into a directory that holds no file of another program.
        if !self.dir.exists(LAYOUT_FILE)? {
            self.check_new()?;
        }
        if !self.dir.exists(TMP_DIR)? {
            self.dir.create_dir(TMP_DIR)?;
        }
        if !self.dir.exists(LAYOUT_FILE)? {
            // The layout file is renamed into place, so a crash cannot
            // leave a partial one.
            if self.dir.exists(NEW_LAYOUT_FILE)? {
                self.dir.remove(NEW_LAYOUT_FILE)?;
            }
            self.write_synced(NEW_LAYOUT_FILE, LAYOUT.as_bytes())?;
            // The creation is durable before the rename. So the sync of
            // `blobs/` below makes the layout file durable, before any
            // temporary file or intent file exists: the open recovers only
            // a directory with a layout file.
            self.dir.sync_dir_at(TMP_DIR)?;
            self.dir.rename(NEW_LAYOUT_FILE, LAYOUT_FILE)?;
        }
        self.dir.sync_dir_at(BLOB_DIR)?;
        // `blobs/tmp/` of a directory without a durable layout file holds
        // only the new layout file (`check_new`), so the identity comes
        // after it.
        self.keep_identity(ready.identity)?;
        ready.done = true;
        Ok(())
    }

    /// Create the directory `dir` when it does not exist, and make it
    /// durable. Its parent must exist and be durable. A directory that
    /// exists is durable: `make_ready` and `recover` sync the ones that a
    /// stopped process can leave. A fresh level is the exception: another
    /// placement created it and did not sync its parent, so the call syncs
    /// the parent.
    fn create_dir(&self, dir: &str) -> std::result::Result<(), Unplaced> {
        if !self.dir.exists(dir)? {
            // The level is fresh from before its creation, so each
            // placement that finds it syncs its parent.
            self.waiting.lock_fresh().insert(dir.to_owned());
            create_new_dir(&*self.dir, dir)?;
        } else if !self.waiting.is_fresh(dir) {
            return Ok(());
        }
        self.sync_placed(parent(dir))?;
        self.waiting.lock_fresh().remove(dir);
        Ok(())
    }

    /// Sync the directory `dir` for the placement of a finish. Without a
    /// free descriptor, the call does not open the directory, so the sync
    /// does not start. The next commit that needs the directory syncs it.
    fn sync_placed(&self, dir: &str) -> std::result::Result<(), Unplaced> {
        self.dir.sync_dir_at(dir).map_err(|error| {
            if no_descriptor(&error) {
                error.into()
            } else {
                Unplaced::synced(error)
            }
        })
    }

    /// Return a new name for a temporary file in `blobs/tmp/`. The core
    /// gives only names of this form to its temporary files.
    fn new_temp_name(&self) -> String {
        self.waiting.new_temp_name()
    }

    /// Return a new temporary file for a blob of the store `store`. On an
    /// encrypted store, the file seals the bytes as they come.
    pub(crate) fn new_file(&self, store: Weak<Opened>) -> Result<BlobFile> {
        self.make_ready()?;
        let name = self.new_temp_name();
        let file = self.dir.create_file(&name)?;
        // The blob file owns the new file from here, so an error removes
        // it.
        let mut blob = BlobFile {
            store,
            name,
            file: None,
            hasher: blake3::Hasher::new(),
            size: 0,
        };
        blob.file = Some(self.sink(file)?);
        Ok(blob)
    }

    /// Return the sink of the new blob file `file`: the file itself on a
    /// plain store, or a seal under the key of a new random salt on an
    /// encrypted store. The seal writes the head of the file.
    fn sink(&self, file: Box<dyn WriteFile>) -> Result<Sink> {
        if !self.frames.is_sealed() {
            return Ok(Sink::Plain(file));
        }
        let key = self.frames.key().ok_or(ZoeError::KeyRequired)?;
        let mut salt = [0; SALT_LEN];
        crypt::random(&mut salt)?;
        let head = sealed_head(&salt).to_vec();
        let seal = SealWriter::new(file, key.blob_file_key(&salt), head)?;
        Ok(Sink::Sealed(Box::new(seal)))
    }

    /// Return the path of `blobs/tmp/`. Create the blob store when it does
    /// not exist.
    pub(crate) fn temp_dir(&self) -> Result<PathBuf> {
        self.make_ready()?;
        Ok(self.dir.path(TMP_DIR))
    }

    /// Take the file at `path` for a blob of the store `store`, and return
    /// the blob.
    ///
    /// The file must be a regular file in `blobs/tmp/` or in one of its
    /// subdirectories. The call syncs the file. It syncs the directory of a
    /// file in a subdirectory, so that the creation of the file is durable.
    /// Then it renames the file to a new temporary name in `blobs/tmp/` and
    /// computes the BLAKE3 hash of the file. So the file is durable before
    /// the intent file of the finish, as a file from `new_file` is.
    ///
    /// A path outside `blobs/tmp/`, or the name of a file that the core
    /// makes in `blobs/tmp/`, is refused with `Protocol`. An error before
    /// the rename leaves the file in its place. After the rename, the blob
    /// owns the file: an error drops the blob, and that removes the file.
    pub(crate) fn take(&self, store: Weak<Opened>, path: &Path) -> Result<PendingBlob> {
        self.make_ready()?;
        let name = self.temp_name(path).ok_or(ZoeError::Protocol(
            "the blob file is not in the blob temporary directory",
        ))?;
        self.dir.sync_file(&name)?;
        let dir = parent(&name);
        if dir != TMP_DIR {
            self.dir.sync_dir_at(dir)?;
        }
        self.adopt(store, &name)
    }

    /// Take the file `name` in the directory of `oid` for a blob of the
    /// store `store`, and return the blob. This is the file of a client
    /// that shares the blob directory, as ZEO's `storeBlobShared` gives it.
    ///
    /// `name` is a name, never a path: it has no `/`, and it ends in `.tmp`
    /// or `.tmp-`. Another name is refused with `Protocol`, before the call
    /// reads or changes anything. The file must be a regular file when the
    /// call syncs it. The client has the trust of the user of the store: a
    /// link that it puts in place of the file after the sync is followed.
    ///
    /// The client created the levels of the oid directory, and a stop of
    /// the client can leave them not durable. So the call syncs the parent
    /// of each level from the top down, then the oid directory, so that the
    /// directory is durable before `finish` puts the blob file in it. Then
    /// it takes the file as `take` does: it syncs it, renames it to a new
    /// temporary name in `blobs/tmp/` and computes its BLAKE3 hash. An error
    /// or a crash before the rename leaves the file in its place, and the
    /// store never removes it there. After the rename, the blob owns the
    /// file.
    pub(crate) fn take_shared(
        &self,
        store: Weak<Opened>,
        oid: Oid,
        name: &str,
    ) -> Result<PendingBlob> {
        if !is_shared_name(name) {
            return Err(ZoeError::Protocol(
                "the blob file name is not a temporary name in the directory of its oid",
            ));
        }
        self.make_ready()?;
        let dir = oid_dir(oid);
        let file = format!("{dir}/{name}");
        self.dir.sync_file(&file)?;
        for level in oid_levels(oid) {
            self.dir.sync_dir_at(parent(&level))?;
        }
        self.dir.sync_dir_at(&dir)?;
        self.adopt(store, &file)
    }

    /// Rename the synced file `name` to a new temporary name in
    /// `blobs/tmp/`, compute its BLAKE3 hash and return the blob. After the
    /// rename, the blob owns the file: an error drops the blob, and that
    /// removes the file.
    fn adopt(&self, store: Weak<Opened>, name: &str) -> Result<PendingBlob> {
        let temp = self.new_temp_name();
        self.dir.rename(name, &temp)?;
        let mut blob = PendingBlob {
            store,
            temp: Some(temp.clone()),
            record: BlobRecord {
                hash: [0; 32],
                size: 0,
            },
            linked: false,
        };
        blob.record = self.hash(&temp)?;
        Ok(blob)
    }

    /// Return a blob of the store `store` whose file is a hard link to the
    /// committed blob file of `oid` at `tid`. `record` is the blob record of
    /// that file. The link gets a new temporary name in `blobs/tmp/`, so
    /// `place` renames it into its place as it does any other blob. No byte
    /// is copied, and the committed file does not change. A missing file is
    /// a corrupt blob.
    ///
    /// The committed file is durable, so the link needs no sync before the
    /// intent file of the finish. A crash before the finish leaves the
    /// temporary name, and the next open removes it, not the committed
    /// file.
    ///
    /// When the filesystem cannot link (`cannot_link`), the call copies the
    /// bytes into a new temporary file and syncs it. So it writes a new
    /// file, and no blob file is written again.
    pub(crate) fn link(
        &self,
        store: Weak<Opened>,
        oid: Oid,
        tid: Tid,
        record: BlobRecord,
    ) -> Result<PendingBlob> {
        self.make_ready()?;
        self.waiting.place_for(oid, tid)?;
        let committed = blob_name(oid, tid);
        let temp = self.new_temp_name();
        let linked = match self.dir.hard_link(&committed, &temp) {
            Ok(()) => true,
            Err(e) if cannot_link(&e) => false,
            Err(e) => return Err(missing_is_corrupt(e, oid, tid)),
        };
        if linked {
            return Ok(PendingBlob {
                store,
                temp: Some(temp),
                record,
                linked,
            });
        }
        let mut file = self.dir.create_file(&temp)?;
        // The blob owns the new file from here, so an error removes it.
        let blob = PendingBlob {
            store,
            temp: Some(temp),
            record,
            linked,
        };
        let mut source = self
            .dir
            .read_file(&committed)
            .map_err(|e| missing_is_corrupt(e, oid, tid))?;
        io::copy(&mut source, &mut file)?;
        file.sync()?;
        Ok(blob)
    }

    /// Stage a copy of the committed blob file of `oid` at `tid` of the
    /// blob store `source`, another store, with its blob record `record`.
    /// The undo of a fork stages a blob of its base with it. The call
    /// reads the blob of `source` as `reader` does, writes its bytes into a
    /// new temporary file of this store and syncs it. So a sealed blob of
    /// the base opens under the key of the base, and the copy is sealed
    /// under the key of this store with a new salt. It never makes a hard
    /// link: the base can be on another filesystem, and a link changes the
    /// inode of the base. A missing file, and a file that does not match
    /// its blob record, are a corrupt blob.
    pub(crate) fn copy_from(
        &self,
        store: Weak<Opened>,
        source: &BlobStore,
        oid: Oid,
        tid: Tid,
        record: BlobRecord,
    ) -> Result<PendingBlob> {
        self.make_ready()?;
        let mut from = source.reader(oid, tid, record)?;
        let temp = self.new_temp_name();
        let file = self.dir.create_file(&temp)?;
        // The blob owns the new file from here, so an error removes it.
        let blob = PendingBlob {
            store,
            temp: Some(temp),
            record,
            linked: false,
        };
        let mut sink = self.sink(file)?;
        io::copy(&mut from, &mut sink).map_err(|e| read_error(e, oid, tid))?;
        sink.finish()?.sync()?;
        Ok(blob)
    }

    /// Return the name of the file at `path` in `blobs/tmp/`. Return `None`
    /// when `path` is not in `blobs/tmp/`, or when it names a file that the
    /// core makes there: a temporary file, an intent file or the new
    /// layout file. Only a file in a subdirectory can have any name.
    fn temp_name(&self, path: &Path) -> Option<String> {
        let rest = path.strip_prefix(self.dir.path(TMP_DIR)).ok()?;
        let mut parts = Vec::new();
        for component in rest.components() {
            match component {
                Component::Normal(part) => parts.push(part.to_str()?),
                _ => return None,
            }
        }
        let name = format!("{TMP_DIR}/{}", parts.join("/"));
        let own = match parts[..] {
            [] => true,
            [file] => is_temp_name(file) || intent_tid(file).is_some() || name == NEW_LAYOUT_FILE,
            _ => false,
        };
        (!own).then_some(name)
    }

    /// Read the file `name` and return its blob record: the BLAKE3 hash and
    /// the size of its bytes.
    fn hash(&self, name: &str) -> Result<BlobRecord> {
        let mut hasher = blake3::Hasher::new();
        let size = io::copy(&mut self.dir.read_file(name)?, &mut hasher)?;
        Ok(BlobRecord {
            hash: *hasher.finalize().as_bytes(),
            size,
        })
    }

    /// Place the blobs of the finish `tid` before the backend commit, and
    /// return the name of the intent file.
    ///
    /// The intent file is durable before the first rename. Each blob file
    /// is renamed into its place, then it becomes read-only with the read
    /// bits of its oid directory, as ZODB gives them, then its directory
    /// is synced. So each blob file is durable when this returns.
    ///
    /// A step that fails ends the placement, and its files stay. Their
    /// names hold `tid`, so the caller gives `tid` to no other commit after
    /// a failure. A failed sync of the intent file halts the store too: some
    /// filesystems sync `blobs/tmp/` with a new file in it.
    pub(crate) fn place(
        &self,
        tid: Tid,
        blobs: &mut BTreeMap<Oid, PendingBlob>,
    ) -> std::result::Result<Option<String>, Unplaced> {
        if blobs.is_empty() {
            return Ok(None);
        }
        let intent = intent_name(tid);
        let oids: Vec<Oid> = blobs.keys().copied().collect();
        let mut file = self.dir.create_file(&intent)?;
        file.write_all(&encode_intent_in(tid, &oids, &self.frames))?;
        file.sync().map_err(Unplaced::synced)?;
        drop(file);
        self.sync_placed(TMP_DIR)?;

        for (&oid, blob) in blobs.iter_mut() {
            let dir = oid_dir(oid);
            // Each level of the oid directory is durable before the next
            // one is created.
            for level in oid_levels(oid) {
                self.create_dir(&level)?;
            }
            let temp = blob.temp.as_deref().expect("a blob is placed once");
            let name = blob_name(oid, tid);
            self.dir.rename(temp, &name)?;
            blob.temp = None;
            // A link names a committed file, which is read-only already.
            if !blob.linked {
                self.dir.set_read_only(&name)?;
            }
            self.sync_placed(&dir)?;
        }
        Ok(Some(intent))
    }

    /// Move the blobs of the deferred commit `tid` to the waiting blobs,
    /// before its backend commit. Their files stay in `blobs/tmp/`, and
    /// `Waiting::place` places them before the next durable commit. A
    /// crash before that leaves only temporary files, and the next open
    /// removes them.
    pub(crate) fn defer(&self, tid: Tid, blobs: &mut BTreeMap<Oid, PendingBlob>) {
        let mut waiting = self.waiting.lock_state();
        for (&oid, blob) in blobs.iter_mut() {
            let temp = blob.temp.take().expect("a blob is placed once");
            waiting.blobs.push(WaitingBlob {
                oid,
                tid,
                temp,
                linked: blob.linked,
            });
        }
    }

    /// Remove the intent file of a finish after its backend commit, or of
    /// a pack after its blob files are gone. A failure leaves the file for
    /// the next open, which keeps the blob files that have their blob
    /// record.
    pub(crate) fn finished(&self, intent: Option<String>) {
        if let Some(intent) = intent {
            let _ = self.dir.remove(&intent);
        }
    }

    /// Keep the intent file of a deferred commit after its backend commit.
    /// A crash before a durable commit leaves the file, and the next open
    /// removes the blob files of the lost commit.
    pub(crate) fn keep(&self, intent: Option<String>) {
        if let Some(intent) = intent {
            self.waiting.lock_kept().push(intent);
        }
    }

    /// Remove the kept intent files after a durable commit that covers
    /// their commits. A file that a pack removed already is not an error.
    pub(crate) fn release_kept(&self) {
        let kept = std::mem::take(&mut *self.waiting.lock_kept());
        for intent in kept {
            self.finished(Some(intent));
        }
    }

    /// Write the intent file of `tid` before a pack commits the removal of
    /// the blob records of `oids` at `tid`, and make it durable. Return
    /// its name.
    ///
    /// An intent file of `tid` that exists keeps its oids: the new file
    /// names them too. The new file goes in under a temporary name and
    /// replaces the old one by a rename, so a crash leaves one of the two.
    pub(crate) fn intend_removal(&self, tid: Tid, oids: &[Oid]) -> Result<String> {
        self.make_ready()?;
        let intent = intent_name(tid);
        let mut named: BTreeSet<Oid> = oids.iter().copied().collect();
        if self.dir.exists(&intent)? {
            // An intent that does not decode was not synced, so it names
            // nothing that a commit removed.
            if let Some(old) = self.read_intent(&intent, tid)? {
                named.extend(old);
            }
        }
        let named: Vec<Oid> = named.into_iter().collect();
        let temp = self.new_temp_name();
        self.write_synced(&temp, &encode_intent_in(tid, &named, &self.frames))?;
        self.dir.rename(&temp, &intent)?;
        self.dir.sync_dir_at(TMP_DIR)?;
        Ok(intent)
    }

    /// Remove the blob files of `blobs` after a pack made the removal of
    /// their blob records durable, and sync their directories. A file that
    /// is not there is not an error.
    ///
    /// The directory of a file that is not there is synced too, when it
    /// exists. A killed process can remove a file and stop before the
    /// sync, and then the removal is not durable.
    pub(crate) fn remove_files(&self, blobs: &[(Oid, Tid)]) -> Result<()> {
        let mut dirs = BTreeSet::new();
        for &(oid, tid) in blobs {
            let dir = oid_dir(oid);
            match self.dir.remove(&blob_name(oid, tid)) {
                Ok(()) => {
                    dirs.insert(dir);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    if self.dir.exists(&dir)? {
                        dirs.insert(dir);
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        for dir in &dirs {
            self.dir.sync_dir_at(dir)?;
        }
        Ok(())
    }

    /// Open the blob file of `oid` at `tid`, whose blob record is
    /// `record`. A missing file is a corrupt blob. On an encrypted store,
    /// the call checks the stored bytes of the file first, as `open_sealed`
    /// does.
    pub(crate) fn reader(&self, oid: Oid, tid: Tid, record: BlobRecord) -> Result<BlobReader> {
        let file: Box<dyn Read + Send> = if self.frames.is_sealed() {
            Box::new(self.open_sealed(oid, tid, record.size, 0)?)
        } else {
            self.stored(oid, tid)?
        };
        Ok(BlobReader {
            file,
            hasher: Some(blake3::Hasher::new()),
            record,
            read: 0,
            oid,
            tid,
        })
    }

    /// Open the blob file of `oid` at `tid`, whose blob record is
    /// `record`, from the byte `offset` of the blob. A read from the size
    /// of the blob on gives no byte. The reader checks the size at the end
    /// of the file, not the hash. On an encrypted store, the call checks
    /// the stored bytes of the file first, as `open_sealed` does, and opens
    /// no chunk before the chunk that holds `offset`.
    pub(crate) fn reader_from(
        &self,
        oid: Oid,
        tid: Tid,
        record: BlobRecord,
        offset: u64,
    ) -> Result<BlobReader> {
        let offset = offset.min(record.size);
        let mut file: Box<dyn Read + Send> = if self.frames.is_sealed() {
            let first = offset / CHUNK_LEN as u64;
            let mut file = self.open_sealed(oid, tid, record.size, first)?;
            let skip = offset - first * CHUNK_LEN as u64;
            io::copy(&mut (&mut file).take(skip), &mut io::sink())
                .map_err(|e| read_error(e, oid, tid))?;
            Box::new(file)
        } else {
            self.stored(oid, tid)?
        };
        let read = if self.frames.is_sealed() {
            offset
        } else {
            io::copy(&mut (&mut file).take(offset), &mut io::sink())?
        };
        Ok(BlobReader {
            file,
            hasher: None,
            record,
            read,
            oid,
            tid,
        })
    }

    /// Read the whole blob file of `oid` at `tid`, whose blob record is
    /// `record`, once, and check the size and the BLAKE3 hash of the blob.
    /// A mismatch is a corrupt blob. On an encrypted store, the same read
    /// checks the stored bytes of the file (the magic, the length and the
    /// trailer) and opens each chunk. The result keeps the head of the
    /// sealed file.
    pub(crate) fn check(&self, oid: Oid, tid: Tid, record: BlobRecord) -> Result<CheckedBlob> {
        let corrupt = || ZoeError::CorruptBlob { oid, tid };
        let mut checked = CheckedBlob {
            oid,
            tid,
            record,
            head: None,
        };
        if !self.frames.is_sealed() {
            let mut reader = self.reader(oid, tid, record)?;
            io::copy(&mut reader, &mut io::sink()).map_err(|e| read_error(e, oid, tid))?;
            return Ok(checked);
        }
        let key = self.frames.key().ok_or(ZoeError::KeyRequired)?;
        let mut stored = CheckReader::new(self.stored(oid, tid)?, &BLOB_MAGIC, BLOB_HEAD_LEN);
        let mut head = [0; BLOB_HEAD_LEN];
        stored
            .read_exact(&mut head)
            .map_err(|e| read_error(e, oid, tid))?;
        let salt = sealed_salt(&head).ok_or_else(corrupt)?;
        let len = sealed_blob_len(record.size);
        let body = len - (BLOB_HEAD_LEN + TRAILER_LEN) as u64;
        let mut chunks = OpenReader::new(stored, key.blob_file_key(&salt), head.to_vec(), body, 0)
            .map_err(|e| read_error(e, oid, tid))?;
        let mut hasher = blake3::Hasher::new();
        let size = io::copy(&mut chunks, &mut hasher).map_err(|e| read_error(e, oid, tid))?;
        let stored = chunks
            .into_inner()
            .finish()
            .map_err(|e| read_error(e, oid, tid))?;
        let intact = stored.sound
            && stored.len == len
            && size == record.size
            && *hasher.finalize().as_bytes() == record.hash;
        if !intact {
            return Err(corrupt());
        }
        checked.head = Some(head);
        Ok(checked)
    }

    /// Open the blob that `checked` names, as `reader` does. On an
    /// encrypted store, the call reads the file once more and checks no
    /// trailer: `check` did. A file whose head is not the head that
    /// `check` read is a corrupt blob, so the reader opens each chunk under
    /// the key of the checked file before it gives its bytes.
    pub(crate) fn checked_reader(&self, checked: &CheckedBlob) -> Result<BlobReader> {
        let CheckedBlob {
            oid,
            tid,
            record,
            head,
        } = *checked;
        let file: Box<dyn Read + Send> = match head {
            None => self.stored(oid, tid)?,
            Some(head) => Box::new(self.open_chunks(oid, tid, record.size, 0, Some(&head))?),
        };
        Ok(BlobReader {
            file,
            hasher: Some(blake3::Hasher::new()),
            record,
            read: 0,
            oid,
            tid,
        })
    }

    /// Return the stored bytes of the blob file of `oid` at `tid`. The
    /// waiting blobs go into their place first. A missing file is a
    /// corrupt blob.
    pub(crate) fn stored(&self, oid: Oid, tid: Tid) -> Result<Box<dyn Read + Send>> {
        self.waiting.place_for(oid, tid)?;
        self.dir
            .read_file(&blob_name(oid, tid))
            .map_err(|e| missing_is_corrupt(e, oid, tid))
    }

    /// Open the sealed blob file of `oid` at `tid`, of a blob of `size`
    /// plain bytes, from the chunk `first` on.
    ///
    /// The call reads the whole file once and checks its stored bytes
    /// before it opens a seal: the magic, the length of a sealed blob of
    /// `size` bytes and the trailer. A file that fails is a corrupt blob.
    /// Then it reads the file again and gives the reader of its chunks, as
    /// `open_chunks` does.
    fn open_sealed(
        &self,
        oid: Oid,
        tid: Tid,
        size: u64,
        first: u64,
    ) -> Result<OpenReader<Box<dyn Read + Send>>> {
        let checked = crypt::check_stream(self.stored(oid, tid)?, &BLOB_MAGIC, BLOB_HEAD_LEN)?;
        if !checked.sound || checked.len != sealed_blob_len(size) {
            return Err(ZoeError::CorruptBlob { oid, tid });
        }
        self.open_chunks(oid, tid, size, first, None)
    }

    /// Return the reader of the chunks of the sealed blob file of `oid` at
    /// `tid`, of a blob of `size` plain bytes, from the chunk `first` on.
    /// It opens each chunk under the key of the salt of the file before it
    /// gives its bytes. With `expected`, a file with another head is a
    /// corrupt blob. The call checks no trailer.
    fn open_chunks(
        &self,
        oid: Oid,
        tid: Tid,
        size: u64,
        first: u64,
        expected: Option<&[u8; BLOB_HEAD_LEN]>,
    ) -> Result<OpenReader<Box<dyn Read + Send>>> {
        let corrupt = || ZoeError::CorruptBlob { oid, tid };
        let key = self.frames.key().ok_or(ZoeError::KeyRequired)?;
        let mut file = self.stored(oid, tid)?;
        let mut head = [0; BLOB_HEAD_LEN];
        file.read_exact(&mut head)
            .map_err(|e| read_error(e, oid, tid))?;
        if expected.is_some_and(|expected| *expected != head) {
            return Err(corrupt());
        }
        let salt = sealed_salt(&head).ok_or_else(corrupt)?;
        let body = sealed_blob_len(size) - (BLOB_HEAD_LEN + TRAILER_LEN) as u64;
        OpenReader::new(file, key.blob_file_key(&salt), head.to_vec(), body, first)
            .map_err(|e| read_error(e, oid, tid))
    }

    /// Return the path of the blob file of `oid` at `tid`. The waiting
    /// blobs go into their place first.
    pub(crate) fn path(&self, oid: Oid, tid: Tid) -> Result<PathBuf> {
        self.waiting.place_for(oid, tid)?;
        Ok(self.dir.path(&blob_name(oid, tid)))
    }

    /// Write `bytes` into the new file `name` and sync the file. An intent
    /// file and the layout file are written so.
    fn write_synced(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let mut file = self.dir.create_file(name)?;
        file.write_all(bytes)?;
        file.sync()?;
        Ok(())
    }

    /// Read the intent file `name` of `tid`, and return the oids that it
    /// names. Return `None` when the intent does not decode.
    fn read_intent(&self, name: &str, tid: Tid) -> Result<Option<Vec<Oid>>> {
        read_intent(&*self.dir, name, tid, &self.frames)
    }
}

impl Waiting {
    fn lock_state(&self) -> std::sync::MutexGuard<'_, WaitingState> {
        crate::lock(&self.state)
    }

    fn lock_fresh(&self) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
        crate::lock(&self.fresh)
    }

    fn lock_kept(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        crate::lock(&self.kept)
    }

    /// Return a new name for a temporary file in `blobs/tmp/`. The core
    /// gives only names of this form to its temporary files.
    fn new_temp_name(&self) -> String {
        let n = self.next_temp.fetch_add(1, Ordering::Relaxed);
        format!("{TMP_DIR}/{n}.tmp")
    }

    /// Tell if `dir` is a level that a placement created and has not made
    /// durable yet.
    fn is_fresh(&self, dir: &str) -> bool {
        self.lock_fresh().contains(dir)
    }

    /// Place the waiting blobs, as `place` does, before a read of the blob
    /// of `oid` at `tid`. After a failed placement, only a read of a
    /// waiting blob fails: the other blobs read as before.
    fn place_for(&self, oid: Oid, tid: Tid) -> Result<()> {
        let mut state = self.lock_state();
        if state.failed {
            let waits = state
                .blobs
                .iter()
                .any(|blob| blob.oid == oid && blob.tid == tid);
            return if waits { Err(failed()) } else { Ok(()) };
        }
        self.place_locked(&mut state)
    }

    /// Place the waiting blobs, and keep their intent files until a
    /// durable commit covers their commits. With no waiting blob, this
    /// does nothing. See `place_all`.
    ///
    /// A failed placement fails each later call too, and the blobs stay
    /// waiting. A sync that failed can leave bytes that never reach the
    /// disk, and a second sync can report no error for them. So no call
    /// renames those files into their place, and no durable commit makes
    /// their records durable: the hook of the backend and the durable
    /// commits of the store fail, and the drop of the store abandons the
    /// database (`Backend::abandon`).
    fn place(&self) -> Result<()> {
        let mut state = self.lock_state();
        self.place_locked(&mut state)
    }

    fn place_locked(&self, state: &mut WaitingState) -> Result<()> {
        if state.failed {
            return Err(failed());
        }
        if state.blobs.is_empty() {
            return Ok(());
        }
        match self.place_all(&state.blobs) {
            Ok(intents) => {
                state.blobs.clear();
                self.lock_kept().extend(intents);
                Ok(())
            }
            Err(error) => {
                state.failed = true;
                Err(error)
            }
        }
    }

    /// Place `blobs`, and return the names of their intent files.
    ///
    /// The call writes an intent file for each tid of the blobs, without a
    /// sync. Then one `Vfs::sync_many` makes the blob files, the intent
    /// files and `blobs/tmp/` durable. Then the call creates the missing
    /// levels of each oid directory, renames each blob file into its place
    /// and makes it read-only with the read bits of its oid directory, all
    /// without a sync. A second
    /// `Vfs::sync_many` makes the new directories and the renames durable.
    /// So each blob file is durable in its place when this returns, and an
    /// intent file names it before it can be on disk in the tree.
    ///
    /// A blob file can go into its place before the backend commit of its
    /// record, as in a finish. A crash then leaves the intent file, and
    /// the next open removes the blob files without a blob record.
    fn place_all(&self, blobs: &[WaitingBlob]) -> Result<Vec<String>> {
        let mut tids: BTreeMap<Tid, Vec<Oid>> = BTreeMap::new();
        for blob in blobs {
            tids.entry(blob.tid).or_default().push(blob.oid);
        }
        let mut files: Vec<String> = blobs.iter().map(|blob| blob.temp.clone()).collect();
        let mut intents = Vec::new();
        for (tid, oids) in tids {
            let intent = intent_name(tid);
            self.write_intent(&intent, tid, oids)?;
            files.push(intent.clone());
            intents.push(intent);
        }
        self.dir.sync_many(&files, &[TMP_DIR.to_owned()])?;

        // The set gives a parent before its children.
        let mut dirs = BTreeSet::new();
        let mut created = Vec::new();
        for blob in blobs {
            for level in oid_levels(blob.oid) {
                if !self.dir.exists(&level)? {
                    // A finish that finds the level syncs its parent
                    // until the sync below.
                    self.lock_fresh().insert(level.clone());
                    create_new_dir(&*self.dir, &level)?;
                } else if !self.is_fresh(&level) {
                    continue;
                }
                dirs.insert(parent(&level).to_owned());
                created.push(level);
            }
            let name = blob_name(blob.oid, blob.tid);
            self.dir.rename(&blob.temp, &name)?;
            // A link names a committed file, which is read-only already.
            if !blob.linked {
                self.dir.set_read_only(&name)?;
            }
            dirs.insert(oid_dir(blob.oid));
        }
        let dirs: Vec<String> = dirs.into_iter().collect();
        self.dir.sync_many(&[], &dirs)?;
        let mut fresh = self.lock_fresh();
        for level in &created {
            fresh.remove(level);
        }
        Ok(intents)
    }

    /// Write the intent file `name` of `tid`, which names `oids`, without a
    /// sync: the first `sync_many` of `place_all` makes it durable.
    ///
    /// An intent file of `tid` that exists keeps its oids, as in
    /// `intend_removal`: the new file goes in under a temporary name, is
    /// synced, and replaces the old one by a rename. So a crash leaves one
    /// of the two, each whole.
    fn write_intent(&self, name: &str, tid: Tid, oids: Vec<Oid>) -> Result<()> {
        let mut named: BTreeSet<Oid> = oids.into_iter().collect();
        if !self.dir.exists(name)? {
            let named: Vec<Oid> = named.into_iter().collect();
            let mut file = self.dir.create_file(name)?;
            file.write_all(&encode_intent_in(tid, &named, &self.frames))?;
            file.flush()?;
            return Ok(());
        }
        if let Some(old) = read_intent(&*self.dir, name, tid, &self.frames)? {
            named.extend(old);
        }
        let named: Vec<Oid> = named.into_iter().collect();
        let temp = self.new_temp_name();
        let mut file = self.dir.create_file(&temp)?;
        file.write_all(&encode_intent_in(tid, &named, &self.frames))?;
        file.sync()?;
        drop(file);
        self.dir.rename(&temp, name)?;
        Ok(())
    }
}

/// Return the error of a placement after a failed one.
fn failed() -> ZoeError {
    io::Error::other(
        "an earlier placement of the waiting blob files failed: \
         their commits do not become durable",
    )
    .into()
}

impl BeforeSync for Waiting {
    fn before_sync(&self) -> Result<()> {
        self.place()
    }
}

/// Read the intent file `name` of `tid` in `dir`, the blob directory of
/// the store whose frames are `own`, and return the oids that it names.
/// Return `None` when the intent does not decode. An intent that passes
/// its checksum with a header that this build does not read, a flag or a
/// codec, fails with `Format`: a build with a mechanism of format 5 wrote
/// it (ADR 0067). So does an intent with another branch id: another store
/// wrote it. An intent of an encrypted store opened without its key fails
/// with `KeyRequired`.
fn read_intent(dir: &dyn Dir, name: &str, tid: Tid, own: &Frames) -> Result<Option<Vec<Oid>>> {
    let mut bytes = Vec::new();
    dir.read_file(name)?.read_to_end(&mut bytes)?;
    match decode_intent_in(tid, &bytes, own) {
        Ok(oids) => Ok(Some(oids)),
        Err(FrameError::Unsupported { offset, value }) => Err(ZoeError::Format(format!(
            "the intent file {name}: header byte {offset} is {value:#04x}, which this build cannot read"
        ))),
        Err(FrameError::Branch(branch)) => Err(ZoeError::Format(format!(
            "the intent file {name}: the branch id is {branch}, and the store has the branch id {}",
            own.branch()
        ))),
        Err(FrameError::KeyRequired) => Err(ZoeError::KeyRequired),
        Err(_) => Ok(None),
    }
}

/// Create the directory `name` in `dir`. A directory that another thread
/// created since the check is not an error.
fn create_new_dir(dir: &dyn Dir, name: &str) -> io::Result<()> {
    match dir.create_dir(name) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        other => other,
    }
}

/// Tell if `error`, of the sync of a directory, says that the process or
/// the system has no free descriptor. The open of the directory gives this
/// error. fsync(2) opens no file, so it does not give it.
fn no_descriptor(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(code) if code == libc::EMFILE || code == libc::ENFILE)
}

/// Tell if `error`, of a hard link, says that the filesystem cannot link
/// the file: the two names are on two devices, the filesystem refuses or
/// does not have links, or the file has the most links that it can have.
/// FAT and exFAT on macOS give `ENOTSUP`, which Rust does not map to
/// `Unsupported`, so the code of the system counts too. On Linux
/// `ENOTSUP` is `EOPNOTSUPP`.
fn cannot_link(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::CrossesDevices
            | io::ErrorKind::PermissionDenied
            | io::ErrorKind::Unsupported
    ) || matches!(error.raw_os_error(), Some(code) if code == libc::EMLINK || code == libc::ENOTSUP)
}

/// Tell if `file`, a name in `blobs/tmp/`, has the form of a temporary file
/// of the core: digits, then `.tmp`.
fn is_temp_name(file: &str) -> bool {
    file.strip_suffix(".tmp")
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Return the number of `file`, a name in `blobs/tmp/`, when it has the
/// form of a temporary file of the core. A number that the core never
/// reaches gives `None`.
fn temp_number(file: &str) -> Option<u64> {
    let number = file.strip_suffix(".tmp").filter(|_| is_temp_name(file));
    number?.parse().ok()
}

/// Tell if `file`, a name in `blobs/tmp/`, is a name that the store owns:
/// a temporary file of the core, an intent file or the new layout file. A
/// writer open removes only these files in `blobs/tmp/`.
fn is_owned_name(file: &str) -> bool {
    is_temp_name(file)
        || intent_tid(file).is_some()
        || format!("{TMP_DIR}/{file}") == NEW_LAYOUT_FILE
}

/// Tell if `name` is a name that `take_shared` takes: one part without `/`
/// or NUL, that ends in `.tmp` or `.tmp-`. A ZEO client with a shared blob
/// directory gives a name that ends in `.tmp-`.
fn is_shared_name(name: &str) -> bool {
    !name.contains(['/', '\0']) && (name.ends_with(".tmp") || name.ends_with(".tmp-"))
}

/// Return the 8 levels of the directory of `oid`, from the top down:
/// `blobs/0xAA`, `blobs/0xAA/0xBB`, and so on to `oid_dir(oid)`.
fn oid_levels(oid: Oid) -> Vec<String> {
    let dir = oid_dir(oid);
    let ends = dir.match_indices('/').skip(1).map(|(end, _)| end);
    ends.chain([dir.len()])
        .map(|end| dir[..end].to_owned())
        .collect()
}

/// Read from `reader`, for example a blob, until `buf` is full or the
/// reader is at its end. Return the number of bytes read.
pub fn fill(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

/// Return the error of `error`, of a read of the bytes of the blob of `oid`
/// at `tid`. Bytes that do not match the blob, and a file that ends too
/// soon, are a corrupt blob.
fn read_error(error: io::Error, oid: Oid, tid: Tid) -> ZoeError {
    match error.kind() {
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => {
            ZoeError::CorruptBlob { oid, tid }
        }
        _ => error.into(),
    }
}

/// Return the error of `error`, of a read or a link of the blob file of
/// `oid` at `tid`. A missing file is a corrupt blob.
fn missing_is_corrupt(error: io::Error, oid: Oid, tid: Tid) -> ZoeError {
    if error.kind() == io::ErrorKind::NotFound {
        ZoeError::CorruptBlob { oid, tid }
    } else {
        error.into()
    }
}
