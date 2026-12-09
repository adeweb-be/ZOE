//! The plain blob directory of an encrypted store (ADR 0065, section 8).
//!
//! ZODB opens a committed blob by the path that `loadBlob` gives, and
//! writes each new blob into a file of `temporaryDirectory()`. An encrypted
//! store seals its blob files. So an encrypted `zoe.Storage` makes a
//! directory of its own, outside the store folder: `loadBlob` gives a plain
//! copy there, and its subdirectory `tmp` is `temporaryDirectory()`. The
//! plain file that `storeBlob` seals becomes the copy of the blob at the
//! tid of its commit. The directory stays after `close`, so `loadBlob` of a
//! closed storage gives a copy that the directory holds. The drop of the
//! storage removes it.

use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use zoe_core::{Oid, Store, Tid, ZoeError};

/// The variable that names the directory in which the storage makes its
/// plain blob directory, when the call does not name one.
const PLAIN_BLOB_DIR: &str = "ZOE_PLAIN_BLOB_DIR";

/// The directory that the storage takes without `plain-blob-dir`.
const RUNTIME_DIR: &str = "XDG_RUNTIME_DIR";

/// The start of the name of each plain blob directory. The open removes a
/// directory with this name whose lock it can take.
const PREFIX: &str = "zoe-plain-";

/// The start of the name of a plain blob directory that a storage makes.
/// The storage renames it to its final name after it locks it.
const NEW_PREFIX: &str = ".zoe-plain-new-";

/// The lock file in a plain blob directory.
const LOCK: &str = "lock";

/// The subdirectory of `temporaryDirectory()`.
const TMP: &str = "tmp";

/// The time for which a copy stays after a `loadBlob` gave its path.
const KEPT: Duration = Duration::from_secs(60);

/// The bound of the plain copies without `plain-blob-cache-size`: 256 MiB.
pub(super) const DEFAULT_BOUND: u64 = 256 << 20;

/// The text of the error when no directory is named.
pub(super) const MISSING: &str = "an encrypted store needs a plain blob directory for \
    the blobs of ZODB in this process: set plain-blob-dir (ZOE_PLAIN_BLOB_DIR) to a \
    file system in memory, or XDG_RUNTIME_DIR";

/// The count of the names that this process makes.
static NAMES: AtomicU64 = AtomicU64::new(0);

/// Return the directory in which an encrypted storage makes its plain
/// blob directory: `given`, else `ZOE_PLAIN_BLOB_DIR`, else
/// `XDG_RUNTIME_DIR`. An empty variable counts as not set.
pub(super) fn parent(given: Option<PathBuf>) -> Option<PathBuf> {
    given.or_else(|| {
        [PLAIN_BLOB_DIR, RUNTIME_DIR]
            .into_iter()
            .filter_map(std::env::var_os)
            .find(|value| !value.is_empty())
            .map(PathBuf::from)
    })
}

/// Return the text of the refusal of `parent` when it is one of `dirs`, or
/// is inside one of them, else `None`. `dirs` are the store folder and the
/// blob directory: they hold no plain byte of a blob. The paths compare
/// with their links resolved. A directory of `dirs` that does not exist
/// holds nothing.
pub(super) fn refusal(parent: &Path, dirs: &[&Path]) -> io::Result<Option<String>> {
    let real = fs::canonicalize(parent).map_err(|error| named(parent, error))?;
    for dir in dirs {
        let Ok(dir) = fs::canonicalize(dir) else {
            continue;
        };
        if real.starts_with(&dir) {
            return Ok(Some(format!(
                "plain-blob-dir {} is in {}: the plain blob directory must be \
                 outside the store folder and the blob directory",
                parent.display(),
                dir.display(),
            )));
        }
    }
    Ok(None)
}

/// Return `error` with a text that names `plain-blob-dir` and `parent`.
fn named(parent: &Path, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("plain-blob-dir {}: {error}", parent.display()),
    )
}

/// The plain blob directory of an open storage. The drop removes it.
pub(super) struct PlainBlobs {
    /// The directory, with the mode `0700`.
    dir: PathBuf,
    /// The lock file of the directory. Its `flock` tells the open of
    /// another storage that the directory is in use.
    _lock: File,
    /// The bound of the copies, in bytes.
    bound: u64,
    copies: Mutex<Copies>,
}

/// The plain copies of the blobs that `loadBlob` gave.
#[derive(Default)]
struct Copies {
    /// Each copy by its oid and its tid.
    by_blob: HashMap<(Oid, Tid), Copy>,
    /// The copies, the oldest first.
    order: VecDeque<(Oid, Tid)>,
    /// The bytes of the copies.
    bytes: u64,
}

impl Copies {
    /// Forget the copy of `blob`, and return it. Its file stays.
    fn remove(&mut self, blob: (Oid, Tid)) -> Option<Copy> {
        let copy = self.by_blob.remove(&blob)?;
        self.order.retain(|&other| other != blob);
        self.bytes -= copy.size;
        Some(copy)
    }
}

/// A plain copy of a blob.
struct Copy {
    path: PathBuf,
    size: u64,
    /// The time of the last `loadBlob` that gave the path.
    given: Instant,
}

impl PlainBlobs {
    /// Make a new plain blob directory in `parent`, with copies of at most
    /// `bound` bytes. First remove each plain blob directory there whose
    /// lock this call can take: a storage that crashed left it.
    pub(super) fn make(parent: &Path, bound: u64) -> io::Result<Self> {
        let named = |error| named(parent, error);
        remove_stale(parent).map_err(named)?;
        let (dir, lock) = make_locked(parent).map_err(named)?;
        Ok(Self {
            dir,
            _lock: lock,
            bound,
            copies: Mutex::default(),
        })
    }

    /// Return `temporaryDirectory()`: `tmp` in the directory.
    pub(super) fn temporary_directory(&self) -> io::Result<PathBuf> {
        let tmp = self.dir.join(TMP);
        DirBuilder::new().mode(0o700).recursive(true).create(&tmp)?;
        Ok(tmp)
    }

    /// Return the path of a plain copy of the blob that `tid` wrote for
    /// `oid`. Make the copy when the directory does not hold it. The copy
    /// reads through `Store::open_blob`, which checks the size and the
    /// hash of the blob.
    ///
    /// First find the blob record, also for a copy that the directory
    /// holds: a pack can remove the revision of a copy. A revision without
    /// a blob record fails with `NotFound`, as on a plain store, and its
    /// copy goes (`forget`). A revision that a mark keeps has its blob
    /// record.
    pub(super) fn load(&self, store: &Store, oid: Oid, tid: Tid) -> zoe_core::Result<OsString> {
        if store.load_blob(oid, tid)?.is_none() {
            self.forget(oid, tid);
            return Err(ZoeError::NotFound { oid });
        }
        if let Some(path) = self.given(oid, tid) {
            return Ok(path.into_os_string());
        }
        let number = NAMES.fetch_add(1, Ordering::Relaxed);
        let path = self
            .dir
            .join(format!("{:016x}-{:016x}-{number}.blob", oid.0, tid.0));
        let size = match copy(store, oid, tid, &path) {
            Ok(size) => size,
            Err(error) => {
                let _ = fs::remove_file(&path);
                return Err(error);
            }
        };
        Ok(self.keep(oid, tid, path, size).into_os_string())
    }

    /// Move the plain file `path`, which `storeBlob` sealed into the store,
    /// into the directory under a new name, and return that name. The
    /// file waits there for the tid of its commit. When the file does not
    /// move, remove it and return `None`.
    pub(super) fn hold(&self, path: &Path) -> Option<PathBuf> {
        let number = NAMES.fetch_add(1, Ordering::Relaxed);
        let held = self.dir.join(format!("held-{number}"));
        match fs::rename(path, &held) {
            Ok(()) => Some(held),
            Err(_) => {
                let _ = fs::remove_file(path);
                None
            }
        }
    }

    /// Keep the held file `held` as the plain copy of the blob that `tid`
    /// wrote for `oid`, as `loadBlob` keeps a copy: the file becomes
    /// read-only and gets the name of a copy. When that fails, remove the
    /// file.
    pub(super) fn keep_committed(&self, oid: Oid, tid: Tid, held: &Path) {
        let number = NAMES.fetch_add(1, Ordering::Relaxed);
        let path = self
            .dir
            .join(format!("{:016x}-{:016x}-{number}.blob", oid.0, tid.0));
        let kept = fs::set_permissions(held, fs::Permissions::from_mode(0o400))
            .and_then(|()| fs::rename(held, &path))
            .and_then(|()| fs::metadata(&path));
        match kept {
            Ok(metadata) => {
                self.keep(oid, tid, path, metadata.len());
            }
            Err(_) => {
                let _ = fs::remove_file(held);
                let _ = fs::remove_file(&path);
            }
        }
    }

    /// Return the path of the copy of a blob, and note the time, when the
    /// directory holds it. Forget a copy whose file is gone. A closed
    /// storage reads the copies so: it holds no key.
    pub(super) fn given(&self, oid: Oid, tid: Tid) -> Option<PathBuf> {
        let mut copies = self.lock();
        let copy = copies.by_blob.get_mut(&(oid, tid))?;
        if fs::symlink_metadata(&copy.path).is_ok() {
            copy.given = Instant::now();
            return Some(copy.path.clone());
        }
        copies.remove((oid, tid));
        None
    }

    /// Remove the copy of a blob whose revision is gone, but not a copy
    /// whose path a call gave in the last minute: a reader can still open
    /// that path.
    fn forget(&self, oid: Oid, tid: Tid) {
        let mut copies = self.lock();
        let Some(copy) = copies.by_blob.get(&(oid, tid)) else {
            return;
        };
        if copy.given.elapsed() < KEPT {
            return;
        }
        if let Some(copy) = copies.remove((oid, tid)) {
            let _ = fs::remove_file(&copy.path);
        }
    }

    /// Keep the copy at `path`, and return the path to give. When another
    /// call kept a copy of the blob meanwhile, remove this one and give
    /// that one. Then remove the oldest copies over the bound, but those
    /// whose path a call gave in the last minute.
    fn keep(&self, oid: Oid, tid: Tid, path: PathBuf, size: u64) -> PathBuf {
        let now = Instant::now();
        let mut copies = self.lock();
        if let Some(copy) = copies.by_blob.get_mut(&(oid, tid)) {
            copy.given = now;
            let _ = fs::remove_file(&path);
            return copy.path.clone();
        }
        copies.by_blob.insert(
            (oid, tid),
            Copy {
                path: path.clone(),
                size,
                given: now,
            },
        );
        copies.order.push_back((oid, tid));
        copies.bytes += size;
        let mut index = 0;
        while copies.bytes > self.bound && index < copies.order.len() {
            let blob = copies.order[index];
            if copies
                .by_blob
                .get(&blob)
                .is_some_and(|copy| now.duration_since(copy.given) < KEPT)
            {
                index += 1;
                continue;
            }
            copies.order.remove(index);
            if let Some(copy) = copies.by_blob.remove(&blob) {
                let _ = fs::remove_file(&copy.path);
                copies.bytes -= copy.size;
            }
        }
        path
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Copies> {
        self.copies.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for PlainBlobs {
    /// Remove the directory, then release its lock.
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Copy the blob that `tid` wrote for `oid` into the new file `path`, and
/// make the file read-only, as ZODB makes a committed blob file. Return
/// the size of the blob.
fn copy(store: &Store, oid: Oid, tid: Tid, path: &Path) -> zoe_core::Result<u64> {
    let mut reader = store.open_blob(oid, tid)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    let size = io::copy(&mut reader, &mut file).map_err(|error| match error.kind() {
        io::ErrorKind::InvalidData => ZoeError::CorruptBlob { oid, tid },
        _ => error.into(),
    })?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o400))?;
    Ok(size)
}

/// Remove each plain blob directory in `parent` whose lock file this call
/// can lock: no open storage holds it.
fn remove_stale(parent: &Path) -> io::Result<()> {
    for entry in fs::read_dir(parent)? {
        let entry = entry?;
        let name = entry.file_name();
        if !name.to_string_lossy().starts_with(PREFIX) || !entry.file_type()?.is_dir() {
            continue;
        }
        let Ok(lock) = File::open(entry.path().join(LOCK)) else {
            continue;
        };
        if lock.try_lock().is_ok() {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
    Ok(())
}

/// Make a new plain blob directory in `parent`, with the mode `0700`, and
/// lock its lock file. The directory gets its final name only once its
/// lock file is locked, so no open removes it.
fn make_locked(parent: &Path) -> io::Result<(PathBuf, File)> {
    let stamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    loop {
        let number = NAMES.fetch_add(1, Ordering::Relaxed);
        let name = format!("{}-{stamp}-{number}", std::process::id());
        let new = parent.join(format!("{NEW_PREFIX}{name}"));
        match DirBuilder::new().mode(0o700).create(&new) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
        let made = (|| {
            let lock = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(new.join(LOCK))?;
            lock.try_lock().map_err(io::Error::from)?;
            DirBuilder::new().mode(0o700).create(new.join(TMP))?;
            let dir = parent.join(format!("{PREFIX}{name}"));
            fs::rename(&new, &dir)?;
            Ok((dir, lock))
        })();
        if made.is_err() {
            let _ = fs::remove_dir_all(&new);
        }
        return made;
    }
}
