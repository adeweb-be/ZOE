//! Converters: `Data.fs` to ZOE and ZOE to `Data.fs`. Each conversion
//! verifies its result and writes a report.
//!
//! [`from_datafs`] converts a `Data.fs` and its blob directory into a ZOE
//! store. It reads the file as a stream, restores each transaction under
//! its own tid, and resumes after the last tid of the store. The caller
//! calls [`separate_blob_dirs`] before it opens the store, which refuses a
//! blob directory that the store and the `Data.fs` share.
//!
//! [`to_datafs`] converts a ZOE store into a `Data.fs` and a blob
//! directory that ZODB's FileStorage opens. It writes the file under a
//! temporary name and renames it at the end, and resumes after the last tid
//! of the file.
//!
//! [`verify`] checks a store without Python: the checksums of its frames,
//! its blob files, its persistent references and its classes.
//!
//! [`records_of_classes`] finds the current records of some classes, from
//! their class pickles, without Python.
//!
//! [`rename_classes`] rewrites the class names of the current records of a
//! store with a map of class names, without Python, in transactions of the
//! store.
//!
//! [`backup`] writes a dump of a store into a backup directory: a full
//! dump the first time, then the transactions after the last dump, with
//! their blobs and the ends of the sequences. [`restore`] rebuilds the
//! store from the dumps, and [`verify_backup`] compares them with a store.
//! The dumps of an encrypted store are sealed (ADR 0065, section 11).
//!
//! With the feature `parquet`, `export_parquet` writes the current records
//! of one class, with the attributes that the caller names, as a Parquet
//! file. The `zoe` binary and zoe-loupe turn the feature on. The caller
//! calls [`outside_open_store`] first, which refuses a file in the
//! directories of the store and of each base below it. The export itself
//! refuses a file in a blob directory.

use std::path::PathBuf;

use zoe_core::crypt::KeyId;
use zoe_core::{Tid, ZoeError};

mod backup;
mod blobs;
mod classes;
mod compare;
mod datafs;
#[cfg(feature = "parquet")]
mod export;
mod filestorage;
mod fsutil;
mod rename;
mod report;
#[cfg(test)]
mod testing;
mod to_datafs;
mod verify;
mod walk;
mod writer;

pub use backup::{
    Backup, BackupCheck, DumpInfo, Restored, Source, StreamBackup, backup, dumps, restore,
    restore_with, restore_with_keys, verify_backup, verify_backup_with,
};
pub use classes::{ClassRecord, records_of_classes};
pub use datafs::from_datafs;
#[cfg(feature = "parquet")]
pub use export::{ColumnType, ExportSource, Exported, export_parquet};
pub use fsutil::{outside_open_store, outside_store, separate_blob_dirs};
pub use rename::{
    ClassCounts, ClassMap, RENAME_BATCH, RENAME_USER, RenameReport, UnchangedRecord,
    UnreadableRecord, rename_classes,
};
pub use report::{ProblemKind, Report};
pub use to_datafs::to_datafs;
pub use verify::{
    BlobProblem, CountProblem, Dangling, FrameProblem, IdForm, LogProblem, PickleProblem,
    Verification, foreign_blob_dir, missing_blob_dir, verify, verify_with,
};

/// An error that stops a conversion.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The file does not start with the magic of a FileStorage file.
    #[error("{}: not a FileStorage file: the magic is \"{magic}\", not \"FS30\"", path.display())]
    NotDataFs {
        /// The path of the file.
        path: PathBuf,
        /// The first bytes of the file, escaped.
        magic: String,
    },

    /// The file breaks the FileStorage format.
    #[error("{}: corrupt at offset {pos}: {reason}", path.display())]
    Corrupt {
        /// The path of the file.
        path: PathBuf,
        /// The offset of the transaction or the record that breaks the
        /// format.
        pos: u64,
        /// What is wrong.
        reason: String,
    },

    /// The `.layout` file of the blob directory names a layout that is not
    /// bushy or lawn.
    #[error("{}: unknown blob layout \"{layout}\"", path.display())]
    Layout {
        /// The path of the blob directory.
        path: PathBuf,
        /// The name in the `.layout` file.
        layout: String,
    },

    /// The store is not empty, and its last tid is not a tid of the
    /// source. So the store does not hold a part of the source, and the
    /// conversion copies nothing.
    #[error(
        "the store does not continue the source: its last tid {} is not a tid of the source",
        .last.hex()
    )]
    Diverged {
        /// The last tid of the store.
        last: Tid,
    },

    /// The `Data.fs` that a conversion appends to is not empty, and its
    /// last tid is not a tid of the store. So the file does not hold a part
    /// of the store, and the conversion writes nothing.
    #[error(
        "{}: the Data.fs does not continue the store: its last tid {} is not a tid of the store",
        path.display(),
        .last.hex()
    )]
    DataFsDiverged {
        /// The path of the file.
        path: PathBuf,
        /// The last tid of the file.
        last: Tid,
    },

    /// The verification found that the `Data.fs` does not match the store.
    /// The conversion keeps the old file and removes the file that it
    /// wrote.
    #[error(
        "{}: the Data.fs does not match the store: {}",
        path.display(),
        .problems.first().map_or("", String::as_str)
    )]
    Mismatch {
        /// The path of the file.
        path: PathBuf,
        /// The differences, one per line, with the cap of
        /// `Report.problems`.
        problems: Vec<String>,
    },

    /// A field of a transaction is longer than a `Data.fs` holds. The
    /// header of a transaction record holds the length of the user, the
    /// description and the extension in 2 bytes each.
    #[error(
        "transaction {}: the {field} has {len} bytes, and a Data.fs holds at most 65535",
        .tid.hex()
    )]
    TooLong {
        /// The tid of the transaction.
        tid: Tid,
        /// The name of the field: `user`, `description` or `extension`.
        field: &'static str,
        /// The length of the field.
        len: usize,
    },

    /// Another process holds the lock of the `Data.fs`, for example a
    /// FileStorage that has the file open for writing. Or another backup
    /// holds the lock of the backup directory.
    #[error("{}: another process holds the lock", path.display())]
    Locked {
        /// The path of the lock file, or of the backup directory.
        path: PathBuf,
    },

    /// The blob directory of the output has the lawn layout. The converter
    /// writes only the bushy layout.
    #[error("{}: the blob directory has the lawn layout, not bushy", path.display())]
    NotBushy {
        /// The path of the blob directory.
        path: PathBuf,
    },

    /// A dump file is damaged, or does not follow the dump before it in
    /// its backup directory.
    #[error("{}: {reason}", path.display())]
    Dump {
        /// The path of the dump file.
        path: PathBuf,
        /// What is wrong.
        reason: String,
    },

    /// The backup directory holds no dump.
    #[error("{}: no dump", path.display())]
    NoDump {
        /// The path of the backup directory.
        path: PathBuf,
    },

    /// The dumps of a restore are plain, and the restore has a key of the
    /// dumps and a key of the new store (the amendment of ADR 0065 for a
    /// restore under a new key). Plain dumps take no key of the dumps, so
    /// the restore writes nothing.
    #[error(
        "{}: the dumps are plain, so they take no key of the dumps: \
         give the key of the new store alone",
        path.display()
    )]
    PlainDumps {
        /// The path of the backup directory.
        path: PathBuf,
    },

    /// The target of a restore holds a store or other files, or is not a
    /// directory. The restore writes nothing.
    #[error("{}: {reason}", path.display())]
    Target {
        /// The path of the target.
        path: PathBuf,
        /// What is wrong.
        reason: &'static str,
    },

    /// The last tid of the dumps is not a tid of the store. So the store
    /// does not continue the dumps: they are dumps of another store, or of
    /// another history of this store. The backup writes nothing.
    #[error(
        "{}: the store does not continue the dumps: their last tid {} is not a tid of the store; \
         write a new full dump into a new directory",
        path.display(),
        .last.hex()
    )]
    BackupDiverged {
        /// The path of the backup directory.
        path: PathBuf,
        /// The last tid of the dumps.
        last: Tid,
    },

    /// The store was packed after the last tid of the dumps. The pack
    /// changed history that the next dump must hold, so the backup writes
    /// nothing.
    #[error(
        "{}: the store was packed at tid {}, after the last tid {} of the dumps; \
         write a new full dump into a new directory",
        path.display(),
        .watermark.hex(),
        .last.hex()
    )]
    BackupPacked {
        /// The path of the backup directory.
        path: PathBuf,
        /// The last tid of the dumps.
        last: Tid,
        /// The pack watermark of the store.
        watermark: Tid,
    },

    /// The pack watermark of the store is before the one of the first
    /// dump: a revert gave back what a pack before that dump removed (ADR
    /// 0066, section 3). The dumps do not hold it, so the backup writes
    /// nothing.
    #[error(
        "{}: the pack watermark of the store is {}, before the pack watermark {} of the first \
         dump: the dumps do not hold what the revert of that pack gave back; \
         write a new full dump into a new directory",
        path.display(),
        .watermark.hex(),
        .dumps.hex()
    )]
    BackupReverted {
        /// The path of the backup directory.
        path: PathBuf,
        /// The pack watermark of the first dump.
        dumps: Tid,
        /// The pack watermark of the store.
        watermark: Tid,
    },

    /// The stream of a backup breaks its rules, or ends too early. The
    /// backup writes nothing.
    #[error("the stream of the store: {0}")]
    Stream(String),

    /// The dumps of the backup directory are sealed and the store is
    /// plain, or the reverse (ADR 0065, section 11). A chain holds one kind
    /// of dump, so the backup writes nothing.
    #[error(
        "{}: the dumps are {}, and the store is {}: a chain holds one kind of dump; \
         write a new full dump into a new directory",
        path.display(),
        if *.sealed { "sealed" } else { "plain" },
        if *.sealed { "plain" } else { "encrypted" }
    )]
    BackupKind {
        /// The path of the backup directory.
        path: PathBuf,
        /// The dumps are sealed.
        sealed: bool,
    },

    /// The last dump of the backup directory is sealed under another
    /// wrapping key than the key of the store (ADR 0065, section 11). A
    /// chain holds one key id, so the backup writes nothing.
    #[error(
        "{}: the dumps are sealed under the key {dumps}, and the store has the key {store}: \
         a chain holds one key; write a new full dump into a new directory",
        path.display()
    )]
    BackupKey {
        /// The path of the backup directory.
        path: PathBuf,
        /// The key id of the last dump.
        dumps: KeyId,
        /// The key id of the store.
        store: KeyId,
    },

    /// The file or the directory that a caller is about to write is in the
    /// store directory or in the blob directory of the store, or in one of
    /// a base below it.
    #[error(
        "{}: the path is in {}, a folder of the open store; pick a path outside it",
        path.display(),
        folder.display()
    )]
    InStore {
        /// The path, as the caller gave it.
        path: PathBuf,
        /// The store directory or the blob directory, with its symbolic
        /// links resolved.
        folder: PathBuf,
    },

    /// The file that a caller is about to write is in a blob directory.
    #[error(
        "{}: the path is in {}, a blob directory; pick a path outside it",
        path.display(),
        folder.display()
    )]
    InBlobDir {
        /// The path, as the caller gave it.
        path: PathBuf,
        /// The blob directory, with its symbolic links resolved.
        folder: PathBuf,
    },

    /// The blob directory of a `Data.fs` and the blob directory of the store
    /// that a conversion writes are one directory, or one lies in the other.
    #[error(
        "{}: the blob directory of the Data.fs and the blob directory of the store, {}, \
         are one directory, or one lies in the other; give the store a blob directory of its own",
        path.display(),
        store.display()
    )]
    SharedBlobDir {
        /// The blob directory of the `Data.fs`, as the caller gave it.
        path: PathBuf,
        /// The blob directory of the store, as the caller gave it.
        store: PathBuf,
    },

    /// The tid of an export is before the pack watermark of the store. A
    /// pack removed records of the view as of that tid, so the export
    /// writes nothing.
    #[error(
        "the store was packed at tid {}, after the tid {} of the export",
        .watermark.hex(),
        .tid.hex()
    )]
    PackedAfter {
        /// The tid of the export.
        tid: Tid,
        /// The pack watermark of the store.
        watermark: Tid,
    },

    /// The store is a standby that does not hold each write of its leader
    /// (ADR 0075). So it is no source of a dump, a conversion or an export.
    #[error(
        "the store is a standby that is not whole: it does not hold each write of its leader yet; \
         start its server again, and wait until its copy ends"
    )]
    NotWhole,

    /// A read or a write of a file failed.
    #[error("{}: {source}", path.display())]
    Io {
        /// The path of the file or the directory.
        path: PathBuf,
        /// The error.
        #[source]
        source: std::io::Error,
    },

    /// The store failed.
    #[error(transparent)]
    Store(#[from] ZoeError),
}
