//! The commands of the operations screen: one for each panel, on the open
//! store folder. Each one calls a function of `zoe_loupe::operations`,
//! which calls the library of its tool, and gives its report unchanged. A
//! server fails with `notOnServer`.
//!
//! The panels that read run on the folder as it is open, and change no
//! byte of the store. The integrity check, the scrub, the pack and the
//! read of the classes of the export are background jobs: they send
//! `job-progress` events, and `stop_jobs` with the name of the job stops
//! it and no other job.
//!
//! The pack, the revert of a pack and the rename of classes write. Each
//! one checks expert mode, the word that the operator typed and what the
//! tool refuses without a write on the folder first: the tid of the dry
//! run of a pack, the window of a revert, the map of a rename. Then it
//! opens the folder for writes, as a commit does
//! (`write::folder_for_writes`), and starts the job of the
//! reverse-reference index again at its end. A pack opens the folder
//! again with the options of the pack, also a folder that writes. A new
//! dump needs expert mode and its word too, but it only reads the store,
//! so it runs on the folder as it is open. After a panel that writes, the
//! window reads the mode and the last tid of the folder with
//! `folder_state`, whatever the outcome.
//!
//! The export, the save of a report and the fork refuse a path in the
//! folder of the store or in its blob directory. A fork closes the
//! folder, because the core opens the base under a shared lock, and makes
//! the fork. It checks its target before the close. The window then opens
//! the fork, or the base again when the fork fails.

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use serde::Serialize;
use serde_json::Value;
use tauri::{AppHandle, State};
use tauri_plugin_dialog::DialogExt;
use zoe_core::Tid;
use zoe_loupe::operations::{
    self, BackupState, Dump, Dumped, ExportedFile, Packing, Renamed, Reverted, Scrub, Window, Write,
};
use zoe_loupe::{Folder, Progress, Source, parse_tid, tid_repr};

use crate::failure::Failure;
use crate::inbound::Indexes;
use crate::write::{folder_for_writes, index_again};
use crate::{Loupe, Open, Opened, close_open, job_progress};

/// The refusal of a pack without the tid of its dry run.
const NO_DRY_RUN: &str = "a pack runs at the tid of its dry run: run the dry run first";

/// What a panel that writes gave: the report of its tool, and the folder
/// after it.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Written<T> {
    /// The report of the tool.
    report: T,
    /// The tid of the last transaction after the call, in ZODB form.
    last_tid: String,
    /// True when the folder is open for writes.
    writer: bool,
}

/// Return the open folder and the number of its open. A server fails
/// with `notOnServer`.
fn open_folder(loupe: &Loupe) -> Result<(Arc<Folder>, u64), Failure> {
    match &*loupe.open() {
        Some(Open {
            opened: Opened::Folder(folder),
            number,
            ..
        }) => Ok((Arc::clone(folder), *number)),
        Some(_) => Err(Failure::NotOnServer),
        None => Err(Failure::NotOpen),
    }
}

/// Return the stop flag of the jobs `name` of the open `number`. Fail
/// with `sourceChanged` when another source is open.
fn stop_flag(loupe: &Loupe, number: u64, name: &'static str) -> Result<Arc<AtomicBool>, Failure> {
    match &mut *loupe.open() {
        Some(open) if open.number == number => Ok(open.stops.of(name)),
        Some(_) => Err(Failure::SourceChanged),
        None => Err(Failure::NotOpen),
    }
}

/// Run `call` on the open folder in a thread of the blocking pool.
async fn on_folder<T: Send + 'static>(
    loupe: &Loupe,
    call: impl FnOnce(&Folder) -> zoe_loupe::Result<T> + Send + 'static,
) -> Result<T, Failure> {
    let (folder, _) = open_folder(loupe)?;
    run(folder, call).await
}

/// Run `call` on `folder` in a thread of the blocking pool. The thread
/// drops `folder` at the end of the call.
async fn run<T: Send + 'static>(
    folder: Arc<Folder>,
    call: impl FnOnce(&Folder) -> zoe_loupe::Result<T> + Send + 'static,
) -> Result<T, Failure> {
    let result = tauri::async_runtime::spawn_blocking(move || call(&folder))
        .await
        .map_err(Failure::other)?;
    Ok(result?)
}

/// Run `job` on `folder`, of the open `number`, as the background job
/// `name`, as `run_job` runs a job on a source.
async fn folder_job<T: Send + 'static>(
    app: AppHandle,
    loupe: &Loupe,
    folder: Arc<Folder>,
    number: u64,
    name: &'static str,
    job: impl FnOnce(&Folder, &mut dyn FnMut(Progress) -> ControlFlow<()>) -> zoe_loupe::Result<T>
    + Send
    + 'static,
) -> Result<T, Failure> {
    let stop = stop_flag(loupe, number, name)?;
    run(folder, move |folder| {
        job(folder, &mut job_progress(app, name, stop))
    })
    .await
}

/// Return the tid of the text `tid`, in ZODB form, or `None` for no text.
fn tid_of(tid: Option<String>) -> Result<Option<Tid>, Failure> {
    Ok(tid.as_deref().map(parse_tid).transpose()?)
}

/// Return the report of a panel that wrote, with the state of `folder`.
fn written<T>(report: T, folder: &Folder) -> Written<T> {
    Written {
        report,
        last_tid: tid_repr(folder.last_tid()),
        writer: folder.is_writer(),
    }
}

/// Run `verify` on the open folder, and return its report as `zoe verify
/// --format json` gives it, with the ids in ZODB form. A background job,
/// `integrity`.
#[tauri::command]
pub(crate) async fn integrity(app: AppHandle, loupe: State<'_, Loupe>) -> Result<Value, Failure> {
    let (folder, number) = open_folder(&loupe)?;
    folder_job(
        app,
        &loupe,
        folder,
        number,
        "integrity",
        |folder, progress| operations::integrity(folder, progress),
    )
    .await
}

/// Write `report`, the report of a panel, into the file `path` as JSON. A
/// path in the folder of the open store or in its blob directory fails
/// with `tool`.
#[tauri::command]
pub(crate) async fn save_report(
    loupe: State<'_, Loupe>,
    path: String,
    report: Value,
) -> Result<(), Failure> {
    let (folder, _) = open_folder(&loupe)?;
    operations::check_target(&folder, Path::new(&path))?;
    drop(folder);
    tauri::async_runtime::spawn_blocking(move || {
        let text = serde_json::to_vec_pretty(&report).map_err(Failure::other)?;
        std::fs::write(&path, text).map_err(|error| Failure::Tool {
            message: format!("{path}: {error}"),
        })
    })
    .await
    .map_err(Failure::other)?
}

/// Ask for the path of a new file in the native dialog, with the name
/// `name`. Return `None` when the user cancels.
#[tauri::command]
pub(crate) async fn pick_save_file(
    app: AppHandle,
    name: String,
) -> Result<Option<String>, Failure> {
    let picked = tauri::async_runtime::spawn_blocking(move || {
        app.dialog().file().set_file_name(name).blocking_save_file()
    })
    .await
    .map_err(Failure::other)?;
    Ok(picked.map(|path| path.to_string()))
}

/// Run the scrub of the core on the open folder, and return its faults. A
/// background job, `scrub`.
#[tauri::command]
pub(crate) async fn scrub(app: AppHandle, loupe: State<'_, Loupe>) -> Result<Scrub, Failure> {
    let (folder, number) = open_folder(&loupe)?;
    folder_job(app, &loupe, folder, number, "scrub", |folder, progress| {
        operations::scrub(folder, progress)
    })
    .await
}

/// Return what a pack at `tid` would remove, by the dry run of the core. A
/// tid of null, or after the last transaction, packs at the last
/// transaction.
#[tauri::command]
pub(crate) async fn pack_dry_run(
    loupe: State<'_, Loupe>,
    tid: Option<String>,
) -> Result<Packing, Failure> {
    let at = tid_of(tid)?;
    on_folder(&loupe, move |folder| {
        operations::pack_dry_run(folder, at.unwrap_or(folder.last_tid()))
    })
    .await
}

/// Pack the open folder at `tid`, the tid of the dry run that the window
/// shows, with a retention window of `retention` days, 0 for none, as `zoe
/// pack` does. It needs expert mode, the word `pack` in `confirm`, then a
/// tid: null fails with `tool`. The folder opens again for writes with the
/// options of the pack. A background job, `pack`: a stop ends the pack
/// after its batch.
#[tauri::command]
pub(crate) async fn pack(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    tid: Option<String>,
    retention: u64,
    confirm: String,
) -> Result<Written<Packing>, Failure> {
    let (folder, number) = open_folder(&loupe)?;
    operations::check(&folder, Write::Pack, &confirm)?;
    let at = tid_of(tid)?.ok_or_else(|| Failure::Tool {
        message: NO_DRY_RUN.to_owned(),
    })?;
    let options = operations::pack_options(folder.options(), retention);
    drop(folder);
    let packed = match folder_for_writes(&loupe, number, true, move |folder| {
        folder.into_writer_with(options)
    })
    .await
    {
        Ok(folder) => {
            folder_job(
                app.clone(),
                &loupe,
                folder,
                number,
                "pack",
                move |folder, progress| {
                    let report = operations::pack(folder, at, &confirm, progress)?;
                    Ok(written(report, folder))
                },
            )
            .await
        }
        Err(failure) => Err(failure),
    };
    // The open for writes stopped the index job, and a pack makes the
    // index late. Both need the job again.
    index_again(&app, &loupe, &indexes, number);
    packed
}

/// Return the retention windows of the open folder: what a revert gives
/// back.
#[tauri::command]
pub(crate) async fn windows(loupe: State<'_, Loupe>) -> Result<Vec<Window>, Failure> {
    on_folder(&loupe, operations::windows).await
}

/// Give back the retention window of the last pack, as `zoe pack
/// --revert` does. It needs expert mode, the word `revert` in `confirm`,
/// then the window of the pack at the pack watermark: a store without it
/// fails with `tool`. The folder opens for writes after these checks.
#[tauri::command]
pub(crate) async fn revert(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    confirm: String,
) -> Result<Written<Reverted>, Failure> {
    let (folder, number) = open_folder(&loupe)?;
    operations::check(&folder, Write::Revert, &confirm)?;
    run(folder, operations::revert_window).await?;
    let reverted = match folder_for_writes(&loupe, number, false, Folder::into_writer).await {
        Ok(folder) => {
            run(folder, move |folder| {
                Ok(written(operations::revert(folder, &confirm)?, folder))
            })
            .await
        }
        Err(failure) => Err(failure),
    };
    index_again(&app, &loupe, &indexes, number);
    reverted
}

/// Return the dump files of the backup directory `dir`, with the check of
/// the hash of each one.
#[tauri::command]
pub(crate) async fn dumps(dir: String) -> Result<Vec<Dump>, Failure> {
    let dumps = tauri::async_runtime::spawn_blocking(move || operations::dumps(Path::new(&dir)))
        .await
        .map_err(Failure::other)?;
    Ok(dumps?)
}

/// Write a new dump of the open folder into the backup directory `dir`, as
/// `zoe backup` does. It needs expert mode and the word `dump` in
/// `confirm`. It only reads the store.
#[tauri::command]
pub(crate) async fn dump(
    loupe: State<'_, Loupe>,
    dir: String,
    confirm: String,
) -> Result<Dumped, Failure> {
    on_folder(&loupe, move |folder| {
        operations::dump(folder, Path::new(&dir), &confirm)
    })
    .await
}

/// Compare the dumps of the backup directory `dir` with the open folder,
/// as `zoe verify --backup` does, with a copy in the temporary directory
/// of the system.
#[tauri::command]
pub(crate) async fn verify_backup(
    loupe: State<'_, Loupe>,
    dir: String,
) -> Result<BackupState, Failure> {
    on_folder(&loupe, move |folder| {
        operations::verify_backup(folder, Path::new(&dir), &std::env::temp_dir())
    })
    .await
}

/// Close the open folder, and make a fork of it at `tid`, or at the last
/// transaction for null, in the new folder `target`, as `zoe fork` does.
/// Return the fork tid. No source is open after the call: the window
/// opens the fork, or the base again. A target that is not a missing or
/// empty folder, or that is in the folder of the store or in its blob
/// directory, fails with `tool` before the close.
#[tauri::command]
pub(crate) async fn fork(
    loupe: State<'_, Loupe>,
    target: String,
    tid: Option<String>,
) -> Result<String, Failure> {
    let at = tid_of(tid)?;
    let (folder, _) = open_folder(&loupe)?;
    operations::check_fork_target(&folder, Path::new(&target))?;
    let (base, options) = (folder.path().to_path_buf(), folder.options().clone());
    let at = at.unwrap_or(folder.last_tid());
    drop(folder);
    close_open(&loupe).await?;
    let forked = tauri::async_runtime::spawn_blocking(move || {
        operations::fork(&base, &options, &PathBuf::from(target), at)
    })
    .await
    .map_err(Failure::other)?;
    Ok(tid_repr(forked?))
}

/// Return what a rename of the classes of the map `map` would write, by
/// the dry run of `zoe rename-class`.
#[tauri::command]
pub(crate) async fn rename_preview(
    loupe: State<'_, Loupe>,
    map: String,
) -> Result<Renamed, Failure> {
    on_folder(&loupe, move |folder| {
        operations::rename_preview(folder, &map)
    })
    .await
}

/// Rename the classes of the map `map`, as `zoe rename-class` does, with
/// the description `description`. It needs expert mode, the word `rename`
/// in `confirm`, a description and a map that parses: a map that does not
/// fails with `tool`. The folder opens for writes after these checks.
#[tauri::command]
pub(crate) async fn rename(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    map: String,
    description: String,
    confirm: String,
) -> Result<Written<Renamed>, Failure> {
    let (folder, number) = open_folder(&loupe)?;
    operations::check(&folder, Write::Rename, &confirm)?;
    if description.trim().is_empty() {
        return Err(Failure::EmptyDescription);
    }
    operations::class_map(&map)?;
    drop(folder);
    let renamed = match folder_for_writes(&loupe, number, false, Folder::into_writer).await {
        Ok(folder) => {
            run(folder, move |folder| {
                let report = operations::rename(folder, &map, &description, &confirm)?;
                Ok(written(report, folder))
            })
            .await
        }
        Err(failure) => Err(failure),
    };
    index_again(&app, &loupe, &indexes, number);
    renamed
}

/// The mode and the last tid of the open folder.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FolderState {
    /// The tid of the last transaction, in ZODB form.
    last_tid: String,
    /// True when the folder is open for writes.
    writer: bool,
}

/// Return the mode and the last tid of the open folder. The window reads
/// them after each panel that writes, whatever its outcome: a pack that
/// stopped, or a failure after the open for writes, can leave a folder
/// that writes and a store that changed.
#[tauri::command]
pub(crate) async fn folder_state(loupe: State<'_, Loupe>) -> Result<FolderState, Failure> {
    let (folder, _) = open_folder(&loupe)?;
    Ok(FolderState {
        last_tid: tid_repr(folder.last_tid()),
        writer: folder.is_writer(),
    })
}

/// Return the classes of the current records of the open folder, in name
/// order, from the walk of the space screen. A background job, `classes`,
/// for the export panel: its stop stops no walk of the space screen.
#[tauri::command]
pub(crate) async fn classes(
    app: AppHandle,
    loupe: State<'_, Loupe>,
) -> Result<Vec<String>, Failure> {
    let (folder, number) = open_folder(&loupe)?;
    folder_job(
        app,
        &loupe,
        folder,
        number,
        "classes",
        |folder, progress| {
            let source: &dyn Source = folder;
            let space = source.space_with(0, progress)?;
            Ok(space.by_class.into_keys().collect())
        },
    )
    .await
}

/// Write the current records of the class `class` as of `tid`, or as of
/// the last transaction for null, with the attributes `attributes`, into
/// the Parquet file `path`, as `zoe export --parquet` does. A path in the
/// folder of the store or in its blob directory fails with `tool`.
#[tauri::command]
pub(crate) async fn export(
    loupe: State<'_, Loupe>,
    path: String,
    class: String,
    attributes: Vec<String>,
    tid: Option<String>,
) -> Result<ExportedFile, Failure> {
    let as_of = tid_of(tid)?;
    on_folder(&loupe, move |folder| {
        operations::export(folder, Path::new(&path), &class, &attributes, as_of)
    })
    .await
}
