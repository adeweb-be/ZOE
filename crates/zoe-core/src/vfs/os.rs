//! The directory of a store in the filesystem of the operating system.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufWriter, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(test)]
use std::sync::{Arc, Barrier};
use std::sync::{Mutex, MutexGuard};

use super::{DirLock, Vfs, WriteFile};
use crate::error::{Result, ZoeError};

/// A directory of the operating system.
///
/// It holds an exclusive lock on the file `lock` in the directory while it
/// exists, so that only one process writes the store.
#[derive(Debug)]
pub struct OsVfs {
    dir: PathBuf,
    /// The directory, open from the open of the store. `syncfs(2)` on it
    /// reports each writeback error of its filesystem since then, also an
    /// error that another descriptor already saw.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    root: File,
    /// The lock file of the store. A directory that holds the blob
    /// directory of a store has none.
    _lock: Option<File>,
    /// False for a store that no crash must survive, such as a fork that a
    /// test throws away. Then no call syncs a file or a directory.
    synced: bool,
}

impl OsVfs {
    /// Open the directory `dir`, create it if necessary, and take the lock.
    pub fn new(dir: &Path) -> Result<Self> {
        create_dir_durable(dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(LOCK))?;
        Self::locked(dir, lock)
    }

    /// Open the directory `dir`, create it if necessary, and take the lock,
    /// as `new` does. No call syncs a file or a directory of it, so a crash
    /// can leave any state: use it only for a store that no crash must
    /// survive.
    pub fn unsynced(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(LOCK))?;
        let mut vfs = Self::locked(dir, lock)?;
        vfs.synced = false;
        Ok(vfs)
    }

    /// Open the directory `dir` without a lock, and create it if necessary.
    /// It is the directory that holds the blob directory of a store whose
    /// blob files are outside the store directory. The lock of the store
    /// stays in the store directory.
    pub(crate) fn unlocked(dir: &Path) -> Result<Self> {
        create_dir_durable(dir)?;
        Ok(Self {
            dir: dir.to_owned(),
            root: File::open(dir)?,
            _lock: None,
            synced: true,
        })
    }

    /// Open the directory `dir` of an existing store to read it, and take
    /// the lock.
    ///
    /// The file `database` must be in `dir`. Otherwise the call fails and
    /// changes nothing. The call opens the lock file read-only. It creates
    /// the lock file only when the store has none.
    pub(crate) fn existing(dir: &Path, database: &str) -> Result<Self> {
        if !dir.join(database).is_file() {
            let message = format!("no store in {}", dir.display());
            return Err(io::Error::new(io::ErrorKind::NotFound, message).into());
        }
        let path = dir.join(LOCK);
        let lock = match File::open(&path) {
            Ok(lock) => lock,
            Err(e) if e.kind() == io::ErrorKind::NotFound => OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)?,
            Err(e) => return Err(e.into()),
        };
        Self::locked(dir, lock)
    }

    /// Open the directory `dir` of an existing store to read it as the
    /// base of a fork, and take a shared lock. Other forks can hold the
    /// shared lock at the same time. A writer, which takes the exclusive
    /// lock, cannot. The call creates the lock file only when the store has
    /// none, as `existing` does.
    pub(crate) fn existing_shared(dir: &Path, database: &str) -> Result<Self> {
        if !dir.join(database).is_file() {
            let message = format!("no store in {}", dir.display());
            return Err(io::Error::new(io::ErrorKind::NotFound, message).into());
        }
        let path = dir.join(LOCK);
        let lock = match File::open(&path) {
            Ok(lock) => lock,
            Err(e) if e.kind() == io::ErrorKind::NotFound => OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)?,
            Err(e) => return Err(e.into()),
        };
        match lock.try_lock_shared() {
            Ok(()) => Ok(Self {
                dir: dir.to_owned(),
                root: File::open(dir)?,
                _lock: Some(lock),
                synced: true,
            }),
            Err(TryLockError::WouldBlock) => Err(ZoeError::Locked),
            Err(TryLockError::Error(e)) => Err(e.into()),
        }
    }

    /// Take the exclusive lock on the open lock file `lock` of `dir`.
    fn locked(dir: &Path, lock: File) -> Result<Self> {
        match lock.try_lock() {
            Ok(()) => Ok(Self {
                dir: dir.to_owned(),
                root: File::open(dir)?,
                _lock: Some(lock),
                synced: true,
            }),
            Err(TryLockError::WouldBlock) => Err(ZoeError::Locked),
            Err(TryLockError::Error(e)) => Err(e.into()),
        }
    }

    /// Return the path of the file `name` in the directory.
    pub(crate) fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

/// The name of the lock file in the directory of a store.
pub(crate) const LOCK: &str = "lock";

impl Vfs for OsVfs {
    type File = OsFile;

    fn exists(&self, name: &str) -> io::Result<bool> {
        fs::exists(self.dir.join(name))
    }

    fn open(&self, name: &str) -> io::Result<Self::File> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join(name))?;
        OsFile::new(file, Mode::Database, self.synced)
    }

    fn open_log(&self, name: &str) -> io::Result<Self::File> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir.join(name))?;
        OsFile::new(file, Mode::Log, self.synced)
    }

    fn create_new(&self, name: &str) -> io::Result<Self::File> {
        // `create_new` sets `O_EXCL`. With it, the creation fails on any
        // entry of the name, a symbolic link included.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(self.dir.join(name))?;
        OsFile::new(file, Mode::Spill, self.synced)
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename(self.dir.join(from), self.dir.join(to))
    }

    fn hard_link(&self, from: &str, to: &str) -> io::Result<()> {
        fs::hard_link(self.dir.join(from), self.dir.join(to))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.dir.join(name))
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.sync_dir_at("")
    }

    fn sync_dir_at(&self, dir: &str) -> io::Result<()> {
        if !self.synced {
            return Ok(());
        }
        sync(&File::open(self.dir.join(dir))?)
    }

    fn create_dir(&self, name: &str) -> io::Result<()> {
        fs::create_dir(self.dir.join(name))
    }

    fn list_files(&self, dir: &str) -> io::Result<Vec<String>> {
        list_dir(&self.dir.join(dir), false)
    }

    fn list_entries(&self, dir: &str) -> io::Result<Vec<String>> {
        list_dir(&self.dir.join(dir), true)
    }

    fn create_file(&self, name: &str) -> io::Result<Box<dyn WriteFile>> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.dir.join(name))?;
        Ok(Box::new(OsWriteFile(BufWriter::new(file), self.synced)))
    }

    fn read_file(&self, name: &str) -> io::Result<Box<dyn Read + Send>> {
        Ok(Box::new(File::open(self.dir.join(name))?))
    }

    fn sync_file(&self, name: &str) -> io::Result<()> {
        if !self.synced {
            return Ok(());
        }
        let path = self.dir.join(name);
        // O_NOFOLLOW refuses a symbolic link. O_NONBLOCK keeps the open of
        // a pipe from waiting for a writer. A sync needs no write
        // permission.
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)?;
        // The type comes from the open file, so no other file can take its
        // place between the check and the sync.
        if !file.metadata()?.is_file() {
            let message = format!("not a regular file: {}", path.display());
            return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
        }
        sync(&file)
    }

    /// On Linux 5.8 or later, one `syncfs(2)` on the directory makes them
    /// all durable, when every name is on the filesystem of the directory
    /// and it is not FUSE, virtiofs included. Elsewhere, each file and each
    /// directory is synced, as the default does.
    fn sync_many(&self, files: &[String], dirs: &[String]) -> io::Result<()> {
        if !self.synced {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            if syncfs_is_sound(&self.root) {
                let dev = self.root.metadata()?.dev();
                let mut same = true;
                for name in dirs.iter().chain(files) {
                    if fs::metadata(self.dir.join(name))?.dev() != dev {
                        same = false;
                        break;
                    }
                }
                if same {
                    return syncfs(&self.root);
                }
            }
        }
        for file in files {
            self.sync_file(file)?;
        }
        for dir in dirs {
            self.sync_dir_at(dir)?;
        }
        Ok(())
    }

    /// The file keeps its other bits, as with ZODB's `set_not_writable`.
    /// So a file of the mode 0600 in a directory of the mode 0755 gets
    /// the mode 0444.
    fn set_read_only(&self, name: &str) -> io::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        const WRITE: u32 = 0o222;
        const READ: u32 = 0o444;
        let path = self.dir.join(name);
        let dir = path.parent().unwrap_or(&self.dir);
        let read = fs::metadata(dir)?.permissions().mode() & READ;
        let mode = fs::metadata(&path)?.permissions().mode() & 0o7777;
        fs::set_permissions(&path, fs::Permissions::from_mode((mode & !WRITE) | read))
    }

    fn lock_dir(&self, name: &str) -> io::Result<DirLock> {
        let path = self.dir.join(name);
        // flock on a descriptor of the directory itself: no file is
        // created in it.
        let dir = File::open(&path)?;
        if !dir.metadata()?.is_dir() {
            let message = format!("not a directory: {}", path.display());
            return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
        }
        match dir.try_lock() {
            Ok(()) => Ok(DirLock::new(dir)),
            Err(TryLockError::WouldBlock) => {
                let message = format!("{} is locked", path.display());
                Err(io::Error::new(io::ErrorKind::WouldBlock, message))
            }
            Err(TryLockError::Error(e)) => {
                let message = format!("cannot lock the directory {}: {e}", path.display());
                Err(io::Error::new(e.kind(), message))
            }
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

/// Return the names in the directory `dir`, without the directory part, in
/// order: the names of the regular files, as `Vfs::list_files` gives them,
/// or with `entries` the names of all the entries, as `Vfs::list_entries`
/// gives them.
pub(crate) fn list_dir(dir: &Path, entries: bool) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entries {
            names.push(entry.file_name().to_string_lossy().into_owned());
            continue;
        }
        // The file type of an entry does not follow a symbolic link.
        if !entry.file_type()?.is_file() {
            continue;
        }
        // A name that is not UTF-8 is not a name of the core.
        if let Ok(name) = entry.file_name().into_string() {
            names.push(name);
        }
    }
    names.sort();
    Ok(names)
}

/// A file of an `OsVfs` that the core writes, and whether its sync syncs.
struct OsWriteFile(BufWriter<File>, bool);

impl Write for OsWriteFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

impl WriteFile for OsWriteFile {
    fn sync(&mut self) -> io::Result<()> {
        self.0.flush()?;
        if !self.1 {
            return Ok(());
        }
        sync(self.0.get_ref())
    }
}

/// Create `dir` and its missing parents, one level at a time.
///
/// Each new directory and its parent are synced, so a power loss cannot
/// remove a directory that holds a durable store. `dir` and its parent are
/// synced also when `dir` exists: a run that stopped before its sync can
/// leave a directory that is not durable.
fn create_dir_durable(dir: &Path) -> io::Result<()> {
    let missing: Vec<&Path> = dir
        .ancestors()
        .take_while(|path| !path.as_os_str().is_empty() && !path.is_dir())
        .collect();
    for path in missing.into_iter().rev() {
        match fs::create_dir(path) {
            Ok(()) => {}
            // Another process can create the directory first.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {}
            Err(e) => return Err(e),
        }
        sync_with_parent(path)?;
    }
    sync_with_parent(dir)
}

/// Sync the directory `path`, then its parent.
fn sync_with_parent(path: &Path) -> io::Result<()> {
    sync(&File::open(path)?)?;
    let parent = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    sync(&File::open(parent)?)
}

/// The size of one write of zeros.
const ZERO_CHUNK: usize = 1 << 20;

/// The length from which a database file makes a write at once. The merge
/// of a long write with its neighbours saves less than its two copies cost.
const LONG_WRITE: usize = 64 << 10;

/// The unit of the zeros that a long write leaves out: a page of redb and a
/// block of the usual filesystems.
#[cfg(target_os = "linux")]
const BLOCK: usize = 4 << 10;

/// The most bytes of one write that `OsFile` makes of adjacent writes.
const MERGED_WRITE_MAX: usize = 1 << 20;

/// The most bytes of writes that an `OsFile` holds. A write beyond it
/// makes them all first.
const PENDING_MAX: usize = 64 << 20;

/// A file of an `OsVfs`: the file backend of redb, with the writes, the
/// sync and the growth below.
///
/// redb writes the pages of a commit one at a time, in the order of its
/// cache, and then syncs the file. A database file holds these writes, and makes
/// them in the order of their offsets before the sync, each run of
/// adjacent writes as one write. A read, a change of the length and the
/// close make them first too, so every call sees every write before it.
/// The sync makes them durable as before: the writes before a sync are
/// durable after it, and the writes after it are not.
///
/// redb gives a large record a page whose size is a power of two, and fills
/// the end of a new page with zeros. A long write of a database file leaves
/// these zeros out where the file has a hole: a hole reads as zeros.
#[derive(Debug)]
pub struct OsFile {
    backend: redb::backends::FileBackend,
    /// A second descriptor of the same open file, for the sync.
    file: File,
    /// The writes that the file has not made yet, by offset. They do not
    /// overlap.
    pending: Mutex<Pending>,
    /// True while `pending` holds a write. It turns false only after the
    /// writes are made. A read checks it without the mutex.
    has_pending: AtomicBool,
    /// What the file holds, which tells how it writes and grows.
    mode: Mode,
    /// False when the file of an unsynced directory: a sync only makes the
    /// pending writes.
    synced: bool,
    /// A test stops a `make` after its first write here: it waits on the
    /// first barrier, then on the second.
    #[cfg(test)]
    pause: Mutex<Option<(Arc<Barrier>, Arc<Barrier>)>>,
}

/// What a file of an `OsVfs` holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// The database file, the file of `Vfs::open`. It holds its writes
    /// until the next sync, read, change of the length or close, but it
    /// makes a write of `LONG_WRITE` bytes or more at once. It grows sparse.
    Database,
    /// A segment of the write-ahead log, the file of `Vfs::open_log`. It
    /// makes each write at once, so it holds no copy of an entry, and fills
    /// each growth with zeros.
    Log,
    /// A spill file of `Vfs::create_new`. It makes each write at once and
    /// grows sparse.
    Spill,
}

#[derive(Debug, Default)]
struct Pending {
    writes: BTreeMap<u64, Vec<u8>>,
    bytes: usize,
}

impl OsFile {
    fn new(file: File, mode: Mode, synced: bool) -> io::Result<Self> {
        let clone = file.try_clone()?;
        let backend = redb::backends::FileBackend::new(file);
        Ok(Self {
            backend,
            file: clone,
            pending: Mutex::new(Pending::default()),
            has_pending: AtomicBool::new(false),
            mode,
            synced,
            #[cfg(test)]
            pause: Mutex::new(None),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Pending> {
        crate::lock(&self.pending)
    }

    /// Wait on the barriers of a test, once.
    #[cfg(test)]
    fn paused(&self) {
        let pause = self.pause.lock().unwrap().take();
        if let Some((entered, release)) = pause {
            entered.wait();
            release.wait();
        }
    }

    /// Make the pending writes, if any, before a read. A read that finds no
    /// pending write takes no mutex: the flag turns false only after the
    /// writes are made.
    fn make_pending(&self) -> io::Result<()> {
        if self.has_pending.load(Ordering::Acquire) {
            self.make(&mut self.lock())?;
        }
        Ok(())
    }

    /// Return `data`, a write at `offset`, without the zeros at its end that
    /// the file gives already: whole blocks of zeros over a hole. An error
    /// of the look at the file gives all of `data`.
    #[cfg(target_os = "linux")]
    fn without_zeros<'a>(&self, offset: u64, data: &'a [u8]) -> &'a [u8] {
        const ZEROS: [u8; BLOCK] = [0; BLOCK];
        // A shorter block at the start is not equal to `ZEROS`.
        let zeros = data
            .rchunks(BLOCK)
            .take_while(|&block| *block == ZEROS)
            .count();
        let kept = data.len() - zeros * BLOCK;
        let start = offset + kept as u64;
        if zeros > 0 && is_hole(&self.file, start, offset + data.len() as u64) {
            &data[..kept]
        } else {
            data
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn without_zeros<'a>(&self, _offset: u64, data: &'a [u8]) -> &'a [u8] {
        data
    }

    /// Make the writes of `pending` in the order of their offsets, each run
    /// of adjacent writes as one write of at most `MERGED_WRITE_MAX` bytes.
    ///
    /// The caller holds the mutex, so no other thread makes them at the
    /// same time. The writes leave `pending` only when all of them are
    /// made. After an error they stay, and the next call makes them again.
    fn make(&self, pending: &mut Pending) -> io::Result<()> {
        let mut run = Vec::new();
        let mut start = 0;
        for (&offset, data) in &pending.writes {
            let next = start + run.len() as u64;
            if !run.is_empty() && (offset != next || run.len() + data.len() > MERGED_WRITE_MAX) {
                redb::StorageBackend::write(&self.backend, start, &run)?;
                #[cfg(test)]
                self.paused();
                run.clear();
            }
            if run.is_empty() {
                start = offset;
            }
            run.extend_from_slice(data);
        }
        if !run.is_empty() {
            redb::StorageBackend::write(&self.backend, start, &run)?;
        }
        pending.writes.clear();
        pending.bytes = 0;
        self.has_pending.store(false, Ordering::Release);
        Ok(())
    }
}

impl redb::StorageBackend for OsFile {
    fn len(&self) -> std::result::Result<u64, redb::BackendError> {
        self.make_pending()?;
        self.backend.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> std::result::Result<(), redb::BackendError> {
        self.make_pending()?;
        self.backend.read(offset, out)
    }

    /// Set the length of the file. A growth of a segment of the log gets
    /// zeros.
    ///
    /// A write into a hole of a sparse file allocates the blocks of the
    /// hole, and the next sync then writes that metadata too. Zeros written
    /// once give the new space its blocks. The fold grows a segment ahead of
    /// the commits, so no commit waits for these zeros. redb grows its file
    /// inside a commit, and doubles it. There the zeros would cost more than
    /// the metadata, so a database file stays sparse.
    fn set_len(&self, len: u64) -> std::result::Result<(), redb::BackendError> {
        // The mutex stays held, so no held write runs past the new end.
        let mut pending = self.lock();
        self.make(&mut pending)?;
        let old = self.backend.len()?;
        self.backend.set_len(len)?;
        if self.mode == Mode::Log {
            let zeros = vec![0; ZERO_CHUNK];
            let mut at = old;
            while at < len {
                let n = usize::try_from(len - at).map_or(ZERO_CHUNK, |n| n.min(ZERO_CHUNK));
                self.backend.write(at, &zeros[..n])?;
                at += n as u64;
            }
        }
        Ok(())
    }

    fn sync_data(&self) -> std::result::Result<(), redb::BackendError> {
        if !self.synced {
            return Ok(self.make(&mut self.lock())?);
        }
        // A segment of the log and a spill file hold no write, so their sync
        // does not wait for a growth that another thread makes.
        if self.mode != Mode::Database {
            return Ok(sync_data(&self.file)?);
        }
        // The mutex makes this sync wait for a `make` that another thread
        // runs: its writes can be writes of the commit that syncs.
        self.make(&mut self.lock())?;
        Ok(sync_data(&self.file)?)
    }

    fn write(&self, offset: u64, data: &[u8]) -> std::result::Result<(), redb::BackendError> {
        if self.mode != Mode::Database {
            return self.backend.write(offset, data);
        }
        if data.is_empty() {
            return Ok(());
        }
        let mut pending = self.lock();
        let end = offset + data.len() as u64;
        // The writes do not overlap. So the last write that starts before
        // `end` is the only one to check: an overlap includes it.
        let overlap = pending
            .writes
            .range(..end)
            .next_back()
            .map(|(&at, bytes)| (at, bytes.len()))
            .filter(|&(at, len)| at + len as u64 > offset);
        let long = data.len() >= LONG_WRITE;
        match overlap {
            // The same place again: the later bytes take the place.
            Some((at, len)) if at == offset && len == data.len() && !long => {}
            // Another overlap: the writes before it go first, so the later
            // bytes win.
            Some(_) => self.make(&mut pending)?,
            None => {}
        }
        if long {
            return self.backend.write(offset, self.without_zeros(offset, data));
        }
        if pending.bytes + data.len() > PENDING_MAX {
            self.make(&mut pending)?;
        }
        if let Some(old) = pending.writes.insert(offset, data.to_vec()) {
            pending.bytes -= old.len();
        }
        pending.bytes += data.len();
        self.has_pending.store(true, Ordering::Release);
        Ok(())
    }

    fn close(&self) -> std::result::Result<(), redb::BackendError> {
        self.make(&mut self.lock())?;
        self.backend.close()
    }
}

/// Make the data and the metadata of a file durable.
///
/// On Apple, `File::sync_all` and `File::sync_data` also flush the cache of
/// the drive (`F_FULLFSYNC`). There, ZOE calls `fsync(2)`, as FileStorage
/// and SQLite do by default. macOS is a platform for development only
/// (ADR 0038, ADR 0040). On the other systems, this is `File::sync_all`.
fn sync(file: &File) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    return fsync(file);
    #[cfg(not(target_vendor = "apple"))]
    file.sync_all()
}

/// Make the data of a file durable, as `sync` does. On the other systems
/// than Apple, this is `File::sync_data`.
fn sync_data(file: &File) -> io::Result<()> {
    #[cfg(target_vendor = "apple")]
    return fsync(file);
    #[cfg(not(target_vendor = "apple"))]
    file.sync_data()
}

/// Tell if the bytes of `file` from `start` to `end` are all inside the file
/// and in a hole, so they read as zeros. Bytes that no sync covered yet are
/// data. A filesystem that knows no holes gives false.
#[cfg(target_os = "linux")]
fn is_hole(file: &File, start: u64, end: u64) -> bool {
    use std::os::fd::AsRawFd;
    let inside = file.metadata().is_ok_and(|metadata| end <= metadata.len());
    let Ok(from) = libc::off_t::try_from(start) else {
        return false;
    };
    if !inside {
        return false;
    }
    // SAFETY: the descriptor belongs to `file`, which stays open for the
    // call. lseek(2) uses no memory of the process. It moves the position of
    // the file, which no read or write of an `OsFile` uses.
    #[allow(unsafe_code)]
    let data = unsafe { libc::lseek(file.as_raw_fd(), from, libc::SEEK_DATA) };
    match u64::try_from(data) {
        Ok(data) => data >= end,
        // No data from `start` to the end of the file.
        Err(_) => io::Error::last_os_error().raw_os_error() == Some(libc::ENXIO),
    }
}

/// The `f_type` of a FUSE filesystem in `statfs(2)`. virtiofs has it too.
#[cfg(target_os = "linux")]
const FUSE_SUPER_MAGIC: i64 = 0x6573_5546;

/// Tell if `syncfs(2)` makes the writes of the filesystem of `file`
/// durable and reports their errors. Before Linux 5.8, it reports no error
/// of the write-back. A FUSE filesystem can make a sync of the filesystem
/// do less than a sync of each file. A kernel or a filesystem that this
/// cannot tell gives false.
#[cfg(target_os = "linux")]
fn syncfs_is_sound(file: &File) -> bool {
    static KERNEL: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *KERNEL.get_or_init(|| {
        fs::read_to_string("/proc/sys/kernel/osrelease")
            .ok()
            .and_then(|release| kernel_version(&release))
            .is_some_and(|version| version >= (5, 8))
    }) && filesystem_type(file).is_some_and(|kind| kind != FUSE_SUPER_MAGIC)
}

/// Return the major and the minor number of the kernel release `release`,
/// such as `6.8.0-45-generic`.
#[cfg(target_os = "linux")]
fn kernel_version(release: &str) -> Option<(u32, u32)> {
    let mut parts = release.trim().split(['.', '-']);
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    Some((major, minor))
}

/// Return the `f_type` of the filesystem that holds `file`, from
/// `fstatfs(2)`, or `None` when the call fails.
#[cfg(target_os = "linux")]
fn filesystem_type(file: &File) -> Option<i64> {
    use std::mem::MaybeUninit;
    use std::os::fd::AsRawFd;
    let mut buf = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the descriptor belongs to `file`, which stays open for the
    // call, and `buf` has room for one `statfs`.
    #[allow(unsafe_code)]
    let done = unsafe { libc::fstatfs(file.as_raw_fd(), buf.as_mut_ptr()) };
    if done != 0 {
        return None;
    }
    // SAFETY: fstatfs(2) filled `buf`, since it returned 0.
    #[allow(unsafe_code)]
    let buf = unsafe { buf.assume_init() };
    #[allow(clippy::unnecessary_cast)]
    Some(buf.f_type as i64)
}

/// Make every write of the filesystem that holds `file` durable, with
/// `syncfs(2)`. Since Linux 5.8, the call reports an error of the
/// write-back of the filesystem.
#[cfg(target_os = "linux")]
fn syncfs(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: the descriptor belongs to `file`, which stays open for the
    // call. syncfs(2) reads no memory of the process.
    #[allow(unsafe_code)]
    let done = unsafe { libc::syncfs(file.as_raw_fd()) };
    if done == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(target_vendor = "apple")]
fn fsync(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: the descriptor belongs to `file`, which stays open for the
    // call. fsync(2) reads no memory of the process.
    loop {
        #[allow(unsafe_code)]
        let done = unsafe { libc::fsync(file.as_raw_fd()) };
        if done == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        // A signal can stop the call before it ends. Then it runs again.
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(test)]
mod tests {
    use redb::StorageBackend;

    use super::*;
    use crate::vfs::MemVfs;

    #[cfg(target_os = "linux")]
    #[test]
    fn kernel_releases_give_their_version() {
        assert_eq!(kernel_version("6.8.0-45-generic\n"), Some((6, 8)));
        assert_eq!(kernel_version("5.8"), Some((5, 8)));
        assert_eq!(kernel_version("4.19.0"), Some((4, 19)));
        assert_eq!(kernel_version("5"), None);
        assert_eq!(kernel_version("unknown"), None);
    }

    #[test]
    fn a_store_directory_is_created_with_its_missing_parents() {
        let root = std::env::temp_dir().join(format!("zoe-vfs-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let dir = root.join("a").join("b");
        drop(OsVfs::new(&dir).unwrap());
        assert!(dir.join("lock").is_file());

        fs::write(root.join("file"), b"").unwrap();
        assert!(OsVfs::new(&root.join("file").join("c")).is_err());
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn the_files_of_an_os_directory_work_as_the_core_needs() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!("zoe-vfs-files-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        vfs.create_dir("d").unwrap();
        vfs.sync_dir().unwrap();
        let mut file = vfs.create_file("d/f").unwrap();
        file.write_all(b"abc").unwrap();
        file.sync().unwrap();
        drop(file);
        assert!(vfs.create_file("d/f").is_err());
        vfs.sync_dir_at("d").unwrap();
        vfs.create_dir("d/e").unwrap();
        assert_eq!(vfs.list_files("d").unwrap(), ["f"]);

        vfs.set_read_only("d/f").unwrap();
        let mode = fs::metadata(vfs.path("d/f")).unwrap().permissions().mode();
        assert_eq!(mode & 0o222, 0, "{mode:o}");
        vfs.rename("d/f", "g").unwrap();
        let mut bytes = Vec::new();
        vfs.read_file("g").unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"abc");
        vfs.remove("g").unwrap();
        assert!(!vfs.exists("g").unwrap());
        assert!(vfs.exists("d").unwrap());
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_read_only_file_gets_the_read_bits_of_its_directory() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!("zoe-vfs-modes-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        for (dir, dir_mode, file_mode) in [("open", 0o755, 0o444), ("closed", 0o700, 0o400)] {
            vfs.create_dir(dir).unwrap();
            fs::set_permissions(vfs.path(dir), fs::Permissions::from_mode(dir_mode)).unwrap();
            let name = format!("{dir}/f");
            fs::write(vfs.path(&name), b"x").unwrap();
            fs::set_permissions(vfs.path(&name), fs::Permissions::from_mode(0o600)).unwrap();

            vfs.set_read_only(&name).unwrap();
            let mode = fs::metadata(vfs.path(&name)).unwrap().permissions().mode();
            assert_eq!(mode & 0o7777, file_mode, "{dir}: {mode:o}");
        }
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn an_os_file_sync_takes_only_a_regular_file() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let root = std::env::temp_dir().join(format!("zoe-vfs-sync-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        fs::write(vfs.path("f"), b"x").unwrap();
        fs::set_permissions(vfs.path("f"), fs::Permissions::from_mode(0o444)).unwrap();
        vfs.sync_file("f").unwrap();

        vfs.create_dir("d").unwrap();
        let error = vfs.sync_file("d").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
        let _socket = std::os::unix::net::UnixListener::bind(vfs.path("socket")).unwrap();
        assert!(vfs.sync_file("socket").is_err());
        symlink(vfs.path("f"), vfs.path("link")).unwrap();
        let error = vfs.sync_file("link").unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ELOOP), "{error}");
        assert_eq!(
            vfs.sync_file("missing").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_growth_of_a_segment_gets_blocks_and_one_of_the_database_file_stays_sparse() {
        use std::os::unix::fs::MetadataExt;

        let root = std::env::temp_dir().join(format!("zoe-vfs-grow-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        let len = 3 << 20;
        let log = vfs.open_log("log").unwrap();
        let database = vfs.open("database").unwrap();
        for file in [&log, &database] {
            file.write(0, b"data").unwrap();
            file.set_len(len).unwrap();
            assert_eq!(file.len().unwrap(), len);
            let mut read = vec![1; usize::try_from(len).unwrap()];
            file.read(0, &mut read).unwrap();
            assert_eq!(&read[..4], b"data");
            assert!(read[4..].iter().all(|&b| b == 0));
        }
        let blocks = |name| fs::metadata(vfs.path(name)).unwrap().blocks() * 512;
        assert!(blocks("log") >= len, "{} bytes", blocks("log"));
        assert!(blocks("database") < len, "{} bytes", blocks("database"));

        // A shrink writes nothing.
        for file in [log, database] {
            file.set_len(4096).unwrap();
            assert_eq!(file.len().unwrap(), 4096);
        }
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_database_file_makes_a_long_write_at_once() {
        let root = std::env::temp_dir().join(format!("zoe-vfs-long-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        let file = vfs.open("f").unwrap();
        file.set_len(1 << 20).unwrap();
        let on_disk = |at: usize| fs::read(vfs.path("f")).unwrap()[at];
        file.write(0, &[1; 4096]).unwrap();
        assert_eq!(on_disk(0), 0);
        file.write(8192, &vec![2; LONG_WRITE]).unwrap();
        assert_eq!((on_disk(0), on_disk(8192)), (0, 2));
        // A long write over a held write comes after it.
        file.write(0, &vec![3; LONG_WRITE]).unwrap();
        file.sync_data().unwrap();
        assert_eq!((on_disk(0), on_disk(LONG_WRITE - 1)), (3, 3));
        // A held write over a long write too.
        file.write(0, &[4; 4096]).unwrap();
        file.sync_data().unwrap();
        assert_eq!((on_disk(0), on_disk(4096)), (4, 3));
        drop(file);
        fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_long_write_leaves_out_its_last_zeros_only_over_a_hole() {
        use std::os::unix::fs::MetadataExt;

        const PAGE: usize = 2 * LONG_WRITE;
        let root = std::env::temp_dir().join(format!("zoe-vfs-zeros-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        let file = vfs.open("f").unwrap();
        file.set_len(4 * PAGE as u64).unwrap();
        let blocks = || fs::metadata(vfs.path("f")).unwrap().blocks() * 512;
        let page = |byte: u8, len: usize| {
            let mut page = vec![0; PAGE];
            page[..len].fill(byte);
            page
        };
        let on_disk = |at: usize| fs::read(vfs.path("f")).unwrap()[at..at + PAGE].to_vec();
        // The last block that holds a byte is written whole.
        let short = page(1, LONG_WRITE + 1);
        file.write(0, &short).unwrap();
        file.sync_data().unwrap();
        let used = blocks();
        assert!(on_disk(0) == short);
        // A filesystem without holes gives the file all its blocks.
        if used < 4 * PAGE as u64 {
            assert!(used < PAGE as u64, "{used} bytes for a page of {PAGE}");
        }
        // Over old data the zeros are written, also when no sync made that
        // data durable.
        file.write(PAGE as u64, &page(2, PAGE)).unwrap();
        file.write(PAGE as u64, &short).unwrap();
        assert!(on_disk(PAGE) == short);
        file.sync_data().unwrap();
        file.write(PAGE as u64, &page(3, LONG_WRITE)).unwrap();
        assert!(on_disk(PAGE) == page(3, LONG_WRITE));
        // Data after a hole keeps the zeros before it.
        let last = 3 * PAGE as u64;
        file.write(last + PAGE as u64 - 4096, &[4; 4096]).unwrap();
        file.sync_data().unwrap();
        file.write(last, &short).unwrap();
        assert!(on_disk(3 * PAGE) == short);
        // A page of zeros alone, and a write that makes the file longer.
        file.write(2 * PAGE as u64, &page(0, 0)).unwrap();
        assert!(on_disk(2 * PAGE) == page(0, 0));
        file.write(4 * PAGE as u64, &short).unwrap();
        assert_eq!(file.len().unwrap(), 5 * PAGE as u64);
        assert!(on_disk(4 * PAGE) == short);
        drop(file);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn an_os_file_holds_its_writes_until_a_read_or_a_sync() {
        let root = std::env::temp_dir().join(format!("zoe-vfs-merge-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        let file = vfs.open("f").unwrap();
        file.set_len(64 << 10).unwrap();
        let on_disk = || fs::read(vfs.path("f")).unwrap();

        // Adjacent writes in any order, and a write that takes the place
        // of another: none reaches the file before a sync.
        file.write(8192, &[3; 4096]).unwrap();
        file.write(0, &[1; 4096]).unwrap();
        file.write(4096, &[2; 4096]).unwrap();
        file.write(0, &[4; 4096]).unwrap();
        assert!(on_disk()[..12288].iter().all(|&b| b == 0));
        file.sync_data().unwrap();
        let bytes = on_disk();
        assert!(bytes[..4096].iter().all(|&b| b == 4));
        assert!(bytes[4096..8192].iter().all(|&b| b == 2));
        assert!(bytes[8192..12288].iter().all(|&b| b == 3));

        // A read sees a held write.
        file.write(20000, b"held").unwrap();
        let mut out = [0; 4];
        file.read(20000, &mut out).unwrap();
        assert_eq!(&out, b"held");

        // A write that overlaps a held write at another place comes after
        // it.
        file.write(30000, &[5; 100]).unwrap();
        file.write(30050, &[6; 100]).unwrap();
        let mut out = [0; 150];
        file.read(30000, &mut out).unwrap();
        assert!(out[..50].iter().all(|&b| b == 5));
        assert!(out[50..].iter().all(|&b| b == 6));

        // A change of the length and the close make the held writes first.
        file.write(40000, b"len").unwrap();
        file.set_len(48 << 10).unwrap();
        assert_eq!(&on_disk()[40000..40003], b"len");
        file.write(41000, b"close").unwrap();
        file.close().unwrap();
        drop(file);
        assert_eq!(&on_disk()[41000..41005], b"close");
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_sync_waits_for_the_held_writes_that_a_read_makes() {
        let root = std::env::temp_dir().join(format!("zoe-vfs-race-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        let file = Arc::new(vfs.open("f").unwrap());
        file.set_len(4 * 4096).unwrap();
        // Two pages that are not adjacent: two writes.
        file.write(0, &[1; 4096]).unwrap();
        file.write(2 * 4096, &[2; 4096]).unwrap();
        let entered = Arc::new(std::sync::Barrier::new(2));
        let release = Arc::new(std::sync::Barrier::new(2));
        *file.pause.lock().unwrap() = Some((entered.clone(), release.clone()));

        // A read makes the held writes, and stops after the first one.
        let reader = {
            let file = file.clone();
            std::thread::spawn(move || file.read(0, &mut [0; 8]).unwrap())
        };
        entered.wait();
        // A sync now must wait for the second write of the read.
        let synced = Arc::new(AtomicBool::new(false));
        let syncer = {
            let (file, synced) = (file.clone(), synced.clone());
            std::thread::spawn(move || {
                file.sync_data().unwrap();
                synced.store(true, Ordering::SeqCst);
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(!synced.load(Ordering::SeqCst), "the sync did not wait");
        release.wait();
        reader.join().unwrap();
        syncer.join().unwrap();
        let bytes = fs::read(vfs.path("f")).unwrap();
        assert!(bytes[..4096].iter().all(|&b| b == 1));
        assert!(bytes[2 * 4096..3 * 4096].iter().all(|&b| b == 2));
        drop(file);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn an_os_file_of_create_new_writes_at_once() {
        let root = std::env::temp_dir().join(format!("zoe-vfs-spill-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        let file = vfs.create_new("spill").unwrap();
        file.set_len(4096).unwrap();
        file.write(0, b"spilled").unwrap();
        // The bytes are in the file before any sync: a spill file holds no
        // write in memory.
        assert_eq!(&fs::read(vfs.path("spill")).unwrap()[..7], b"spilled");
        drop(file);
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_directory_lock_has_one_holder() {
        let root = std::env::temp_dir().join(format!("zoe-vfs-lock-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let vfs = OsVfs::new(&root).unwrap();
        vfs.create_dir("d").unwrap();
        let lock = vfs.lock_dir("d").unwrap();
        let error = vfs.lock_dir("d").err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock, "{error}");
        drop(lock);
        drop(vfs.lock_dir("d").unwrap());
        fs::write(vfs.path("f"), b"x").unwrap();
        let error = vfs.lock_dir("f").err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
        assert!(vfs.lock_dir("missing").is_err());
        // The lock adds no file to the directory.
        assert!(fs::read_dir(vfs.path("d")).unwrap().next().is_none());
        fs::remove_dir_all(&root).unwrap();

        // A simulated filesystem keeps its locks until they drop, or until
        // the process is killed.
        let vfs = MemVfs::new();
        Vfs::create_dir(&vfs, "d").unwrap();
        let lock = Vfs::lock_dir(&vfs, "d").unwrap();
        let error = Vfs::lock_dir(&vfs, "d").err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        std::mem::forget(lock);
        vfs.restart();
        drop(Vfs::lock_dir(&vfs, "d").unwrap());
    }
}
