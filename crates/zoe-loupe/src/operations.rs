//! The operations screen: one function for each panel, on a store folder.
//!
//! Each function calls the library of its tool, `zoe_convert` or the
//! core, and gives its report a JSON form, with the oids and the tids in
//! ZODB form. A panel adds no finding of its own.
//!
//! The panels that read work on a folder open for reads: the integrity
//! check (`verify`), the scrub, the dry runs of pack and of the rename of
//! classes, the retention windows, the dumps of a backup directory and
//! their check, and the Parquet export. They change no byte of the store.
//!
//! The panels that write need expert mode and the word of the panel
//! ([`Write::word`]), typed by the operator: the pack, the revert of a
//! pack, a new dump and the rename of classes. The pack, the revert and
//! the rename write to the store, so they also need a folder open for
//! writes ([`Folder::into_writer`]). A new dump only reads the store and
//! writes into the backup directory, so it runs on a folder for reads.
//!
//! A fork writes a new folder and no byte of the base. The core opens the
//! base under a shared lock, so the caller closes the folder of the base
//! first.
//!
//! A panel that writes a file or a folder, the export, the save of a
//! report and the fork, takes no path inside the folder of the store or
//! inside its blob directory ([`check_target`]). So a panel that reads
//! never writes over a file of the store.
//!
//! A long call takes a progress function and stops where its library can:
//! the integrity check after each transaction row and the records of each
//! oid, the scrub after each chunk, and the pack after each batch. A stop
//! gives `Stopped`. The dry run of pack, the revert, the dumps, the rename
//! and the export have no steps, so they cannot stop.

use std::collections::HashSet;
use std::io;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde::Serialize;
use serde_json::Value;
use zoe_convert::{
    Backup, BackupCheck, ClassMap, DumpInfo, ExportSource, Exported, IdForm, RenameReport,
    Verification,
};
use zoe_core::{
    Oid, Options, PackReport, PackRevert, PackWindow, Row, ScrubReport, Scrubbed, Store, Tid,
    WindowState, ZoeError,
};

use crate::folder::Folder;
use crate::ids::{oid_repr, serialize_tid, tid_repr};
use crate::space::{Progress, Reclaim, Walk};
use crate::{Error, Result};

/// The most findings of each kind that the JSON of the integrity check
/// lists. The counts of the report count every finding.
pub const FINDING_LIMIT: usize = 10_000;

/// The names that an attribute of an export cannot take: the key columns
/// of the file.
const KEY_COLUMNS: [&str; 2] = ["oid", "tid"];

/// The most rows of one batch of a pack: the batch of the full pack of
/// `zoe pack`.
pub const PACK_BATCH: usize = 1_000;

/// The text of the refusal of a revert when the store has no retention
/// window at its pack watermark.
const NO_WINDOW: &str = "the store has no retention window at its pack watermark: a revert \
     gives back only the window of the last pack";

/// A panel of the operations screen that writes, on a folder or on a
/// server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Write {
    /// A pack of the store.
    Pack,
    /// The revert of the last pack.
    Revert,
    /// A new dump into a backup directory.
    Dump,
    /// The rename of classes.
    Rename,
    /// The drain of a storage of a server ([`crate::admin::drain`]).
    Drain,
    /// The resume of a storage of a server ([`crate::admin::resume`]).
    Resume,
}

impl Write {
    /// Return the word that the operator types to confirm the panel.
    pub fn word(self) -> &'static str {
        match self {
            Write::Pack => "pack",
            Write::Revert => "revert",
            Write::Dump => "dump",
            Write::Rename => "rename",
            Write::Drain => "drain",
            Write::Resume => "resume",
        }
    }
}

/// Check that the panel `write` may run on `folder` with the confirmation
/// `confirm`: expert mode is on, else `NotExpert`, and `confirm` is the
/// word of the panel, else `NotConfirmed`. The call does not check that
/// the folder writes.
pub fn check(folder: &Folder, write: Write, confirm: &str) -> Result<()> {
    if !folder.expert.load(Ordering::SeqCst) {
        return Err(Error::NotExpert);
    }
    if confirm != write.word() {
        return Err(Error::NotConfirmed { word: write.word() });
    }
    Ok(())
}

/// Check the panel `write` as [`check`] does, then check that the folder
/// writes, else `ReadOnly`.
fn check_writer(folder: &Folder, write: Write, confirm: &str) -> Result<()> {
    check(folder, write, confirm)?;
    if !folder.is_writer() {
        return Err(Error::ReadOnly);
    }
    Ok(())
}

/// Return the error of Loupe for an error of a tool.
fn tool_error(error: zoe_convert::Error) -> Error {
    match error {
        zoe_convert::Error::Store(error) => Error::Store(error),
        other => Error::Tool {
            message: other.to_string(),
        },
    }
}

/// Run `verify` on the store of `folder`, and return its report as the
/// JSON of `Verification::to_json`, with the ids in ZODB form and at most
/// `FINDING_LIMIT` findings of each kind.
///
/// A store with blob records whose blob directory has no layout file
/// fails with `Tool` and the text of `zoe verify`, before the check: that
/// directory is not the one of the store.
///
/// `progress` gets the transaction rows while the check reads them, then
/// the records. When it gives `Break`, the check stops with `Stopped`.
pub fn integrity(
    folder: &Folder,
    progress: &mut dyn FnMut(Progress) -> ControlFlow<()>,
) -> Result<Value> {
    check_blob_dir(folder)?;
    let mut each = |report: &Verification| {
        let (walk, done) = match report.records {
            0 => (Walk::Transactions, report.transactions),
            records => (Walk::Records, records),
        };
        progress(Progress { walk, done })
    };
    let report = zoe_convert::verify_with(folder.store(), None, &mut each).ok_or(Error::Stopped)?;
    Ok(report.to_json(IdForm::Zodb, FINDING_LIMIT))
}

/// Check the blob directory of the store of `folder`, as `zoe verify`
/// does. A store with blob records whose blob directory has no layout file
/// fails with `Tool`, whose text names the directory.
fn check_blob_dir(folder: &Folder) -> Result<()> {
    match folder.store().check_blob_dir() {
        Ok(()) => Ok(()),
        Err(ZoeError::MissingBlobDir { path }) => Err(Error::Tool {
            message: format!(
                "{}: {}",
                folder.path().display(),
                zoe_convert::missing_blob_dir(&path)
            ),
        }),
        Err(error) => Err(error.into()),
    }
}

/// The report of a scrub, as the scrub panel shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Scrub {
    /// The frames that the walk checked.
    pub frames: u64,
    /// The bytes that the walk read.
    pub bytes: u64,
    /// The blob files that the walk checked.
    pub blob_files: u64,
    /// The entries of the write-ahead log that the walk checked.
    pub log_entries: u64,
    /// The faults, in the order of the walk.
    pub faults: Vec<ScrubFault>,
}

/// A fault of the scrub.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ScrubFault {
    /// The key space of the row.
    pub space: &'static str,
    /// The oid that the row names, in ZODB form: the object of a record,
    /// a key of the index, a part of a derivation or a mark, or the
    /// catalog of a delta. `None` for another row.
    pub oid: Option<String>,
    /// The tid that the row names, in ZODB form, or `None`.
    pub tid: Option<String>,
    /// What is wrong, as the scrub gives it.
    pub problem: String,
    /// The whole fault, as `zoe scrub` writes it.
    pub text: String,
}

impl Scrub {
    /// Return the report `report` of the scrub as the panel shows it.
    fn new(report: &ScrubReport) -> Self {
        let faults = report
            .faults
            .iter()
            .map(|fault| {
                let (oid, tid) = row_ids(&fault.row);
                ScrubFault {
                    space: fault.space.name(),
                    oid: oid.map(oid_repr),
                    tid: tid.map(tid_repr),
                    problem: fault.problem.clone(),
                    text: fault.to_string(),
                }
            })
            .collect();
        Scrub {
            frames: report.frames,
            bytes: report.bytes,
            blob_files: report.blob_files,
            log_entries: report.log_entries,
            faults,
        }
    }
}

/// Return the oid and the tid that the row `row` names.
fn row_ids(row: &Row) -> (Option<Oid>, Option<Tid>) {
    match row {
        Row::Record { oid, tid }
        | Row::Index { oid, tid }
        | Row::Derivation { oid, tid, .. }
        | Row::Mark { oid, tid, .. } => (Some(*oid), Some(*tid)),
        Row::Text { catalog, tid, .. } => (Some(*catalog), Some(*tid)),
        Row::Txn { tid } | Row::Message { tid, .. } => (None, Some(*tid)),
        Row::Header { pack } => (None, Some(*pack)),
        Row::Window { pack, row, .. } => match row_ids(row) {
            (oid, Some(tid)) => (oid, Some(tid)),
            (oid, None) => (oid, Some(*pack)),
        },
        _ => (None, None),
    }
}

/// Run the scrub of the core on the store of `folder`, and return its
/// report. `progress` gets the frames that the walk checked. When it gives
/// `Break`, the walk stops with `Stopped`.
pub fn scrub(
    folder: &Folder,
    progress: &mut dyn FnMut(Progress) -> ControlFlow<()>,
) -> Result<Scrub> {
    let mut each = |done: &zoe_core::Progress<'_>| {
        progress(Progress {
            walk: Walk::Frames,
            done: done.frames,
        })
    };
    match folder.store().scrub(&mut each) {
        Scrubbed::Done(report) => Ok(Scrub::new(&report)),
        Scrubbed::Stopped(_) => Err(Error::Stopped),
    }
}

/// The report of a pack, or of its dry run, as the pack panel shows it:
/// the report of the space screen, and the other counts of the report of
/// the core.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Packing {
    /// The tid of the pack, by class.
    #[serde(flatten)]
    pub reclaim: Reclaim,
    /// The text deltas that the pack removes.
    pub text_deltas: u64,
    /// The clear deltas that the pack removes.
    pub clear_deltas: u64,
    /// The values of derivations that the pack removes.
    pub derivations: u64,
    /// The marked records that the pack moves into the kept revisions.
    pub kept: u64,
    /// The bytes of these records.
    pub kept_bytes: u64,
    /// The marks that the pack removes.
    pub marks: u64,
}

impl Packing {
    /// Return the report `report` of a pack at `tid`.
    pub fn new(tid: Tid, report: &PackReport) -> Self {
        Packing {
            reclaim: Reclaim::new(tid, report),
            text_deltas: report.text_deltas,
            clear_deltas: report.clear_deltas,
            derivations: report.derivations,
            kept: report.kept,
            kept_bytes: report.kept_bytes,
            marks: report.marks,
        }
    }
}

/// Return what a pack at `at` would remove, by the dry run of the core on
/// the store of `folder`, with the options of its open. A tid after the
/// last transaction packs at the last transaction. The dry run has no
/// steps, so it cannot stop.
pub fn pack_dry_run(folder: &Folder, at: Tid) -> Result<Packing> {
    let at = at.min(folder.last_tid());
    Ok(Packing::new(at, &folder.reclaimable(at)?))
}

/// Return the options of a pack: `options`, with garbage collection, the
/// marks kept, and a retention window of `retention_days` days, 0 for
/// none. These are the defaults of `zoe pack`. The steps of the pack are
/// the batches of `zoe pack`: [`PACK_BATCH`] rows and no pause. The core
/// reads these options at the open of the store, so the folder opens for
/// writes with them ([`Folder::into_writer_with`]).
pub fn pack_options(options: &Options, retention_days: u64) -> Options {
    Options {
        pack_gc: true,
        pack_keep: true,
        pack_retention: retention_days,
        pack_step: PACK_BATCH,
        pack_pause: Duration::ZERO,
        ..options.clone()
    }
}

/// Pack the store of `folder` at `at` with `Store::pack_until`, and return
/// the report of the core. A tid after the last transaction packs at the
/// last transaction.
///
/// The call needs expert mode, the word `pack` in `confirm` and a folder
/// open for writes. The pack runs in the steps of the options of the open,
/// the batches of [`pack_options`], and `progress` gets the number of
/// steps after each one. When it gives `Break`, the pack stops after that
/// step with `Stopped`, and a later pack at the same tid removes what it
/// left.
pub fn pack(
    folder: &Folder,
    at: Tid,
    confirm: &str,
    progress: &mut dyn FnMut(Progress) -> ControlFlow<()>,
) -> Result<Packing> {
    check_writer(folder, Write::Pack, confirm)?;
    let at = at.min(folder.last_tid());
    let (mut steps, mut stopped) = (0, false);
    let packed = folder.store().pack_until(at, || {
        steps += 1;
        let progress = progress(Progress {
            walk: Walk::Steps,
            done: steps,
        });
        stopped = progress.is_break();
        stopped
    });
    match packed {
        Ok(report) => Ok(Packing::new(at, &report)),
        Err(ZoeError::Closed) if stopped => Err(Error::Stopped),
        Err(error) => Err(error.into()),
    }
}

/// A retention window, as the pack panel shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Window {
    /// The pack tid of the window.
    #[serde(serialize_with = "serialize_tid")]
    pub pack: Tid,
    /// The time of the pack, in milliseconds since the Unix epoch, or
    /// `None` for a window without a header: a close that a crash or a
    /// stop left.
    pub packed: Option<u64>,
    /// The close time, in milliseconds since the Unix epoch, or `None`.
    pub closes: Option<u64>,
    /// `open`, or `reverting` for a revert that stopped, or `None`.
    pub state: Option<&'static str>,
    /// The rows that the window holds.
    pub rows: u64,
    /// The bytes of these rows.
    pub bytes: u64,
    /// True for the window that a revert gives back: the window of the
    /// last pack, at the pack watermark, with its header.
    pub revert: bool,
}

impl Window {
    /// Return the window `window` of the core. `watermark` is the pack
    /// watermark of the store.
    fn new(window: &PackWindow, watermark: Tid) -> Self {
        let header = window.header.as_ref();
        Window {
            pack: window.pack,
            packed: header.map(|header| header.time),
            closes: header.map(|header| header.close),
            state: header.map(|header| match header.state {
                WindowState::Open => "open",
                WindowState::Reverting => "reverting",
            }),
            rows: window.rows,
            bytes: window.bytes,
            revert: reverts(window, watermark),
        }
    }
}

/// Tell if a revert gives back `window`, on a store whose pack watermark
/// is `watermark`. The core reverts only the window of the pack at the
/// watermark, and only when the window has its header.
fn reverts(window: &PackWindow, watermark: Tid) -> bool {
    watermark != Tid::ZERO && window.pack == watermark && window.header.is_some()
}

/// Return the retention windows of the store of `folder`, in the order of
/// their pack tids: what a revert gives back.
pub fn windows(folder: &Folder) -> Result<Vec<Window>> {
    let store = folder.store();
    let watermark = store.pack_watermark()?;
    Ok(store
        .pack_windows()?
        .iter()
        .map(|window| Window::new(window, watermark))
        .collect())
}

/// Return the pack tid of the window that a revert gives back on the store
/// of `folder`: the window of the pack at the pack watermark. A store
/// without that window fails with `Tool`. The call reads only, so a
/// caller can refuse a revert before it opens the folder for writes.
pub fn revert_window(folder: &Folder) -> Result<Tid> {
    let store = folder.store();
    let watermark = store.pack_watermark()?;
    let windows = store.pack_windows()?;
    match windows.iter().find(|window| reverts(window, watermark)) {
        Some(window) => Ok(window.pack),
        None => Err(Error::Tool {
            message: NO_WINDOW.to_owned(),
        }),
    }
}

/// What a revert gave back.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Reverted {
    /// The pack tid of the window.
    #[serde(serialize_with = "serialize_tid")]
    pub pack: Tid,
    /// The records that came back.
    pub records: u64,
    /// The transaction rows that came back.
    pub txns: u64,
    /// The text deltas and the clear deltas that came back.
    pub text_deltas: u64,
    /// The kept revisions that came back.
    pub kept: u64,
    /// The marks that came back.
    pub marks: u64,
}

impl From<PackRevert> for Reverted {
    fn from(revert: PackRevert) -> Self {
        Reverted {
            pack: revert.pack,
            records: revert.records,
            txns: revert.txns,
            text_deltas: revert.text_deltas,
            kept: revert.kept,
            marks: revert.marks,
        }
    }
}

/// Give back the retention window of the last pack of the store of
/// `folder` with `Store::pack_revert`, as `zoe pack --revert` does.
///
/// The call needs expert mode, the word `revert` in `confirm`, a folder
/// open for writes and the window of [`revert_window`]. The core checks
/// every row of the window first, and writes nothing when it refuses: its
/// refusal is `Tool`, with the text of the core.
pub fn revert(folder: &Folder, confirm: &str) -> Result<Reverted> {
    check_writer(folder, Write::Revert, confirm)?;
    revert_window(folder)?;
    match folder.store().pack_revert() {
        Ok(reverted) => Ok(reverted.into()),
        Err(error @ ZoeError::Undo { .. }) => Err(Error::Tool {
            message: error.to_string(),
        }),
        Err(error) => Err(error.into()),
    }
}

/// A dump file of a backup directory, as the backup panel shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Dump {
    /// The path of the file.
    pub path: String,
    /// The last tid of the dump before it, or `0x00` for the full dump.
    #[serde(serialize_with = "serialize_tid")]
    pub after: Tid,
    /// The last tid that the dump covers.
    #[serde(serialize_with = "serialize_tid")]
    pub last: Tid,
    /// True for a sealed dump.
    pub sealed: bool,
    /// The size of the file, in bytes.
    pub bytes: u64,
    /// The failed check of the hash of the file, or `None`.
    pub problem: Option<String>,
}

impl From<DumpInfo> for Dump {
    fn from(dump: DumpInfo) -> Self {
        Dump {
            path: dump.path.display().to_string(),
            after: dump.after,
            last: dump.last,
            sealed: dump.sealed,
            bytes: dump.bytes,
            problem: dump.problem,
        }
    }
}

/// Return the dump files of the backup directory `dir` with the check of
/// the hash of each one, by `zoe_convert::dumps`. A chain that does not
/// hold together fails with `Tool`.
pub fn dumps(dir: &Path) -> Result<Vec<Dump>> {
    let dumps = zoe_convert::dumps(dir).map_err(tool_error)?;
    Ok(dumps.into_iter().map(Dump::from).collect())
}

/// What a new dump wrote, as `zoe backup` reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Dumped {
    /// The dump file, or `None` when the store has no transaction after
    /// the dumps.
    pub file: Option<String>,
    /// The last tid of the dump before it.
    #[serde(serialize_with = "serialize_tid")]
    pub after: Tid,
    /// The last tid of the dump.
    #[serde(serialize_with = "serialize_tid")]
    pub last: Tid,
    /// The transactions of the dump.
    pub transactions: u64,
    /// The records of the dump, deletions too.
    pub records: u64,
    /// The blobs of the dump.
    pub blobs: u64,
    /// The bytes of these blobs.
    pub blob_bytes: u64,
    /// The sequences of the dump.
    pub sequences: u64,
    /// The durable rows of the KV namespaces.
    pub durable_rows: u64,
    /// The text deltas.
    pub deltas: u64,
    /// The marks.
    pub marks: u64,
    /// The kept revisions.
    pub kept: u64,
}

impl From<Backup> for Dumped {
    fn from(backup: Backup) -> Self {
        Dumped {
            file: backup.dump.map(|path| path.display().to_string()),
            after: backup.after,
            last: backup.last,
            transactions: backup.transactions,
            records: backup.records,
            blobs: backup.blobs,
            blob_bytes: backup.blob_bytes,
            sequences: backup.sequences,
            durable_rows: backup.durable_rows,
            deltas: backup.deltas,
            marks: backup.marks,
            kept: backup.kept,
        }
    }
}

/// Write a new dump of the store of `folder` into the backup directory
/// `dir` with `zoe_convert::backup`, as `zoe backup` does: a full dump the
/// first time, then the transactions after the last dump.
///
/// The call needs expert mode and the word `dump` in `confirm`. It reads
/// the store only, so a folder for reads runs it, and it writes only into
/// `dir`.
pub fn dump(folder: &Folder, dir: &Path, confirm: &str) -> Result<Dumped> {
    check(folder, Write::Dump, confirm)?;
    let backup = zoe_convert::backup(folder.store(), dir).map_err(tool_error)?;
    Ok(backup.into())
}

/// The comparison of the dumps of a backup directory with the store, as
/// `zoe verify --backup --format json` gives it, with the verdict `same`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BackupState {
    /// The dump files that the copy restored.
    pub dumps: u64,
    /// The last tid of the last dump.
    #[serde(serialize_with = "serialize_tid")]
    pub last_tid: Tid,
    /// The transactions of the copy.
    pub transactions: u64,
    /// The records of the copy.
    pub records: u64,
    /// The blobs of the copy.
    pub blobs: u64,
    /// The sequences of the copy.
    pub sequences: u64,
    /// The durable rows of the copy.
    pub durable_rows: u64,
    /// The text deltas of the copy.
    pub deltas: u64,
    /// The marks of the copy.
    pub marks: u64,
    /// The kept revisions of the copy.
    pub kept: u64,
    /// The rows of vectors of the copy.
    pub vectors: u64,
    /// The rows of vectors of the dumps that the copy leaves out, because
    /// an encrypted store holds no vector.
    pub vectors_left_out: u64,
    /// Each difference between the copy and the store.
    pub differences: Vec<String>,
    /// The current records of the store that the dumps lack, because a
    /// revert of a pack gave them back. They are no difference. Above 0,
    /// the chain is incomplete: only a new full dump in a new directory
    /// holds them.
    pub missing: u64,
    /// True when the dumps restore the store up to their last tid: there
    /// is no difference, and the dumps lack no current record.
    pub same: bool,
}

impl From<BackupCheck> for BackupState {
    fn from(check: BackupCheck) -> Self {
        let restored = check.restored;
        BackupState {
            dumps: restored.dumps,
            last_tid: restored.last_tid,
            transactions: restored.transactions,
            records: restored.records,
            blobs: restored.blobs,
            sequences: restored.sequences,
            durable_rows: restored.durable_rows,
            deltas: restored.deltas,
            marks: restored.marks,
            kept: restored.kept,
            vectors: restored.vectors,
            vectors_left_out: restored.vectors_left_out,
            same: check.differences.is_empty() && check.missing == 0,
            differences: check.differences,
            missing: check.missing,
        }
    }
}

/// Compare the dumps of the backup directory `dir` with the store of
/// `folder`, as `zoe verify --backup` does: restore them into a new
/// directory in `scratch`, compare, and remove the copy. The call writes
/// nothing outside `scratch`.
pub fn verify_backup(folder: &Folder, dir: &Path, scratch: &Path) -> Result<BackupState> {
    let open = || Ok::<_, zoe_convert::Error>(folder.store());
    let check = zoe_convert::verify_backup(dir, scratch, open).map_err(tool_error)?;
    Ok(check.into())
}

/// Make a fork of the store in the folder `base` at `at`, in the new
/// folder `target`, with `Store::create_fork`, as `zoe fork` does, and
/// return its fork tid: the newest tid of the base at or before `at`.
/// `options` are the options of the open of the base: its blob directory
/// and its key.
///
/// The core opens the base read-only under a shared lock, so no folder
/// may hold the base. The call writes only `target`, which must be
/// missing or an empty folder, outside the folder of the base and its blob
/// directory ([`check_fork_target`]), and no byte of the base.
pub fn fork(base: &Path, options: &Options, target: &Path, at: Tid) -> Result<Tid> {
    let blob_dir = options.blob_dir.as_deref();
    fork_target(base, blob_dir, target)?;
    let key = options.encryption_key.as_ref();
    Ok(Store::create_fork_with(
        base,
        target,
        Some(at),
        blob_dir,
        key,
    )?)
}

/// The report of a rename of classes, as `zoe rename-class --format json`
/// gives it, with the ids in ZODB form.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Renamed {
    /// True for a dry run, which writes nothing.
    pub dry_run: bool,
    /// The current records that the walk read.
    pub records: u64,
    /// The records that the rename stores with the new names.
    pub rewritten: u64,
    /// The transactions of the rename.
    pub transactions: u64,
    /// The counts of each class of the map.
    pub classes: Vec<RenamedClass>,
    /// The records that name an old class in a form that the rename does
    /// not change.
    pub unchanged: Vec<UnchangedRecord>,
    /// The records that hold the name of an old class and do not decode.
    pub unreadable: Vec<UnreadableRecord>,
}

/// The counts of one class of a rename.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RenamedClass {
    /// The old name.
    pub old: String,
    /// The new name.
    pub new: String,
    /// The records of the class.
    pub records: u64,
    /// The records with the class in their state.
    pub states: u64,
    /// The class hints of references.
    pub references: u64,
    /// The records that name the class and that the rename does not
    /// change.
    pub unchanged: u64,
}

/// A record that the rename does not change.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UnchangedRecord {
    /// The oid, in ZODB form.
    pub oid: String,
    /// The tid of the record, in ZODB form.
    pub tid: String,
    /// The old classes that it names.
    pub classes: Vec<String>,
}

/// A record that does not decode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UnreadableRecord {
    /// The oid, in ZODB form.
    pub oid: String,
    /// The tid of the record, in ZODB form.
    pub tid: String,
    /// The error of the decode.
    pub error: String,
}

impl From<RenameReport> for Renamed {
    fn from(report: RenameReport) -> Self {
        Renamed {
            dry_run: report.dry_run,
            records: report.records,
            rewritten: report.rewritten,
            transactions: report.transactions,
            classes: report
                .classes
                .into_iter()
                .map(|c| RenamedClass {
                    old: c.old,
                    new: c.new,
                    records: c.records,
                    states: c.states,
                    references: c.references,
                    unchanged: c.unchanged,
                })
                .collect(),
            unchanged: report
                .unchanged
                .into_iter()
                .map(|r| UnchangedRecord {
                    oid: oid_repr(r.oid),
                    tid: tid_repr(r.tid),
                    classes: r.classes,
                })
                .collect(),
            unreadable: report
                .unreadable
                .into_iter()
                .map(|r| UnreadableRecord {
                    oid: oid_repr(r.oid),
                    tid: tid_repr(r.tid),
                    error: r.error,
                })
                .collect(),
        }
    }
}

/// Return the class map of the text `map`, one line for each old class,
/// as `zoe rename-class` reads it. A map that does not parse fails with
/// `Tool`, and its text names the line. The call reads no store, so a
/// caller can refuse a map before it opens the folder for writes.
pub fn class_map(map: &str) -> Result<ClassMap> {
    ClassMap::parse(map).map_err(|message| Error::Tool { message })
}

/// Return what a rename of the classes of the map `map` would write, by
/// the dry run of `zoe_convert::rename_classes` on the store of `folder`.
/// The dry run writes nothing.
pub fn rename_preview(folder: &Folder, map: &str) -> Result<Renamed> {
    let map = class_map(map)?;
    let report = zoe_convert::rename_classes(folder.store(), &map, "", true).map_err(tool_error)?;
    Ok(report.into())
}

/// Rename the classes of the map `map` in the store of `folder` with
/// `zoe_convert::rename_classes`, as `zoe rename-class` does, and return
/// its report. Each transaction has the user `zoe:rename-class` and the
/// description `description`.
///
/// The call needs expert mode, the word `rename` in `confirm`, a folder
/// open for writes and a description that is not empty.
pub fn rename(folder: &Folder, map: &str, description: &str, confirm: &str) -> Result<Renamed> {
    check_writer(folder, Write::Rename, confirm)?;
    if description.trim().is_empty() {
        return Err(Error::EmptyDescription);
    }
    let map = class_map(map)?;
    let report = zoe_convert::rename_classes(folder.store(), &map, description, false)
        .map_err(tool_error)?;
    Ok(report.into())
}

/// What an export wrote, as `zoe export` reports it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ExportedFile {
    /// The path of the file.
    pub path: String,
    /// The class of the rows.
    pub class: String,
    /// The tid of the view.
    #[serde(serialize_with = "serialize_tid")]
    pub tid: Tid,
    /// The rows of the file.
    pub rows: u64,
    /// The records of the class that do not decode, and that the file
    /// leaves out.
    pub not_decoded: u64,
    /// The columns of the file, the key columns first, with their types.
    pub columns: Vec<Column>,
}

/// A column of an exported file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Column {
    /// The name of the column.
    pub name: String,
    /// The type of its values.
    pub kind: &'static str,
}

impl ExportedFile {
    /// Return the report `exported` of the export of `class` into `path`.
    fn new(path: &Path, class: &str, exported: Exported) -> Self {
        let keys = KEY_COLUMNS.map(|name| Column {
            name: name.to_owned(),
            kind: "uint64",
        });
        let attributes = exported.columns.into_iter().map(|(name, kind)| Column {
            name,
            kind: kind.name(),
        });
        ExportedFile {
            path: path.display().to_string(),
            class: class.to_owned(),
            tid: exported.tid,
            rows: exported.rows,
            not_decoded: exported.not_decoded,
            columns: keys.into_iter().chain(attributes).collect(),
        }
    }
}

/// Write the current records of `class` in the store of `folder`, as of
/// `as_of` or the last tid, with the attributes `attributes`, into the
/// Parquet file `out`, with `zoe_convert::export_parquet`, as `zoe export
/// --parquet` does.
///
/// The names of the attributes follow the rules of `zoe export`: at least
/// one, none empty, none twice, and neither `oid` nor `tid`. `out` is
/// outside the folder of the store and its blob directory
/// ([`check_target`]). The call changes no byte of the store.
pub fn export(
    folder: &Folder,
    out: &Path,
    class: &str,
    attributes: &[String],
    as_of: Option<Tid>,
) -> Result<ExportedFile> {
    check_attributes(attributes)?;
    check_target(folder, out)?;
    let exported =
        zoe_convert::export_parquet(folder, out, class, attributes, as_of).map_err(tool_error)?;
    Ok(ExportedFile::new(out, class, exported))
}

/// Check the names of the attributes of an export.
fn check_attributes(attributes: &[String]) -> Result<()> {
    let refuse = |message: String| Err(Error::Tool { message });
    if attributes.is_empty() {
        return refuse("an export needs one attribute at least".to_owned());
    }
    let mut seen = HashSet::new();
    for name in attributes {
        if name.is_empty() {
            return refuse("an attribute name is empty".to_owned());
        }
        if KEY_COLUMNS.contains(&name.as_str()) {
            return refuse(format!(
                "the attribute {name:?} has the name of the column {name} of the file"
            ));
        }
        if !seen.insert(name) {
            return refuse(format!("the attribute {name:?} comes twice"));
        }
    }
    Ok(())
}

/// Check that `target`, a file or a folder that a panel writes, is outside
/// the folder of the store of `folder` and outside its blob directory,
/// else fail with `Tool`. The check resolves the symbolic links of the
/// part of the path that exists.
pub fn check_target(folder: &Folder, target: &Path) -> Result<()> {
    outside_store(folder.path(), folder.options().blob_dir.as_deref(), target)
}

/// Check the target of a fork of the store of `folder`, as [`fork`] does:
/// a path outside the folder of the store and its blob directory, which
/// is missing or an empty folder. Else fail with `Tool`. A caller that
/// closes the folder before the fork checks the target first.
pub fn check_fork_target(folder: &Folder, target: &Path) -> Result<()> {
    fork_target(folder.path(), folder.options().blob_dir.as_deref(), target)
}

/// Check the target `target` of a fork of the store in `base`, whose blob
/// directory is `blob_dir`, or `blobs` in `base` for `None`.
fn fork_target(base: &Path, blob_dir: Option<&Path>, target: &Path) -> Result<()> {
    outside_store(base, blob_dir, target)?;
    let refuse = |why: &str| {
        Err(Error::Tool {
            message: format!("{}: {why}", target.display()),
        })
    };
    match std::fs::read_dir(target) {
        Ok(mut entries) => match entries.next() {
            Some(_) => {
                refuse("the folder is not empty, and a fork needs a missing or empty folder")
            }
            None => Ok(()),
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) if target.exists() => {
            refuse("the path is not a folder, and a fork needs a missing or empty folder")
        }
        Err(error) => refuse(&error.to_string()),
    }
}

/// Check that `target` is outside the folder `store` and outside the blob
/// directory `blob_dir`, else fail with `Tool`.
fn outside_store(store: &Path, blob_dir: Option<&Path>, target: &Path) -> Result<()> {
    let target = resolved(target);
    let mut folders = vec![resolved(store)];
    folders.extend(blob_dir.map(resolved));
    match folders.iter().find(|folder| target.starts_with(folder)) {
        Some(folder) => Err(Error::Tool {
            message: format!(
                "{}: the path is in {}, a folder of the open store; pick a path outside it",
                target.display(),
                folder.display()
            ),
        }),
        None => Ok(()),
    }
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
        if let Ok(found) = std::fs::canonicalize(part) {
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

impl ExportSource for Folder {
    fn store(&self) -> &Store {
        Folder::store(self)
    }

    fn state(&self, oid: Oid, tid: Tid) -> std::result::Result<Value, ZoeError> {
        match self.as_of(tid).object(oid) {
            Ok(object) => Ok(object.state),
            Err(Error::Store(error)) => Err(error),
            Err(other) => Err(ZoeError::Io(io::Error::other(other.to_string()))),
        }
    }
}
