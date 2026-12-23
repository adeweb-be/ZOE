//! The options and the opens of a store.

use std::path::Path;
use std::time::Duration;

use zoe_core::vfs::MemVfs;
use zoe_core::{Compression, Oid, Options, Store, StoredFormat, SystemClock, WriteLog};

/// The oid of the root object.
pub const ROOT: Oid = Oid(0);

pub const HOUR: Duration = Duration::from_secs(3600);
pub const DAY: Duration = Duration::from_secs(86_400);

/// An open of a store in a directory.
pub type Open = fn(&Path) -> zoe_core::Result<Store>;

/// The read-only opens, which change no byte.
pub const READ_ONLY: [(&str, Open); 4] = [
    ("read-only", |dir| Store::open_read_only(dir)),
    ("read-only with options", |dir| {
        Store::open_read_only_with(dir, Options::default())
    }),
    ("tables", |dir| {
        Store::open_read_only_tables(dir, Options::default())
    }),
    ("repairing", |dir| {
        Store::open_read_only_repairing(dir, Options::default())
    }),
];

/// Settings under which no fold starts by itself, by size or by age. The
/// commits stay in the log until a fold that the test asks for, a pack or
/// the close.
pub fn held() -> WriteLog {
    WriteLog {
        fold_bytes: 1 << 40,
        fold_age: HOUR,
        backlog_bytes: 1 << 41,
        ..WriteLog::default()
    }
}

/// Return the default options with the write-ahead log `write_log`.
pub fn options(write_log: WriteLog) -> Options {
    Options {
        write_log,
        ..Options::default()
    }
}

/// Return the default options with the write-ahead log of [`held`].
pub fn held_options() -> Options {
    options(held())
}

/// The options of a store that compresses its records with zstd at
/// level 3.
pub fn zstd() -> Options {
    Options {
        compression: Compression::Zstd { level: 3 },
        ..Options::default()
    }
}

/// The options of a store whose pack keeps a window of `days` and makes no
/// garbage collection.
pub fn retention(days: u64) -> Options {
    Options {
        pack_gc: false,
        pack_retention: days,
        ..Options::default()
    }
}

/// Open a new store in memory.
pub fn store() -> Store {
    Store::open_vfs(MemVfs::new()).unwrap()
}

/// Open the store in `vfs` with the write-ahead log `write_log`.
pub fn open(vfs: &MemVfs, write_log: WriteLog) -> Store {
    Store::open_full(vfs.clone(), SystemClock, options(write_log)).unwrap()
}

/// Open the store in `vfs`. Its pack makes a garbage collection when `gc`
/// is true.
pub fn open_gc(vfs: &MemVfs, gc: bool) -> Store {
    let options = Options {
        pack_gc: gc,
        ..Options::default()
    };
    Store::open_full(vfs.clone(), SystemClock, options).unwrap()
}

/// The format of a store that holds no declaration: the name of this
/// build, `ZOE format 7`.
pub fn plain() -> Option<StoredFormat> {
    Some(StoredFormat {
        name: "ZOE format 7".to_owned(),
        held: Vec::new(),
    })
}
