//! The write path of the window: expert mode, the dry run and the commit
//! of an edit, a revert or a new blob file, and the undo of a transaction.
//!
//! Expert mode is off at each open and each connect. A read-only server
//! connection and a classic ZEO server cannot switch it on. Each command
//! of this file but `set_expert` and `field` fails with `notExpert` while
//! it is off.
//!
//! The window sends the request of a change: the edits of the state, the
//! tid of a revert, or the path of a new blob file. Each command builds
//! the draft again from the serial that the pane read, so the window holds
//! no record. The dry run of a new blob file gives its size and its hash,
//! and the window sends them back with the commit: the commit reads the
//! file a chunk at a time and fails with `fileChanged` when it is not the
//! file of the dry run.
//!
//! A folder opens for reads only. The first commit opens it for writes.
//! Before that, the command builds the draft and checks it with the
//! reader: a refused edit, a changed object and a changed file fail there,
//! and the folder stays open for reads. Then the command stops the jobs of
//! the folder, waits at most `WRITER_WAIT` until no read holds it, and
//! opens it again for writes with `Folder::into_writer`. A read that holds
//! the folder longer fails the commit with `busy`, and the folder stays
//! open for reads. Then the folder keeps the lock of a writer until it
//! closes. Between the close of the reader and the open of the writer, the
//! folder holds no lock, and another process can take it: the commit then
//! fails with `locked`, and the command opens the folder again for reads.
//! When that open fails too, the commit fails with `folderClosed`, and no
//! folder is open. During the switch, no source is open, and the operator
//! can open another one. It wins: the folder closes, and the commit fails
//! with `sourceChanged`. The draft goes only to the source that checked
//! it. After each commit on a folder, the job of the reverse-reference
//! index starts again, so that the index catches up.
//!
//! The pack, the revert of a pack and the rename of classes of the
//! operations screen take the same switch (`folder_for_writes`). A pack
//! opens a folder that writes again, with the options of the pack.
//!
//! A create, a delete, a move and a copy take the same path. The window
//! sends the operation. `plan_dry_run` plans it with provisional oids, so
//! it allocates no oid and works on a folder open for reads. The window
//! sends back the action, the oid and the serial of each object that it
//! showed. `plan_commit` plans and checks the operation with the reader,
//! then opens the folder for writes, plans it again with new oids of the
//! store, and commits it. Each of the two plans must be the plan that the
//! window showed, else the commit fails with `conflict`. A delete reads the
//! reverse-reference index of the open folder, and refuses with
//! `indexNotCurrent` while its job runs or on a server.
//!
//! The undo of a transaction takes the same path. The window shows the
//! preview of the undo and sends back the serial of each object that it
//! showed. The command reads the preview again with the reader: a serial
//! that changed fails with `conflict`, and a preview without an undo, or
//! with an object that fails, with `undoRefused`. Then the folder opens for
//! writes, and the undo checks the serials of the preview again at the
//! vote.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, State};
use zoe_core::{Oid, Tid};
use zoe_loupe::{
    Draft, DryRun, Edit, Editor, Field, Folder, NewOids, Operation, Plan, PlanDryRun, Planned,
    ReverseIndex, UndoPreview, Upload, oid_repr, parse_oid, parse_tid, tid_repr,
};

use crate::failure::Failure;
use crate::inbound::{self, Indexes};
use crate::{CLOSE_POLL, Loupe, Open, Opened, Stops};

/// The longest time that the switch of a folder to a writer waits for the
/// reads and the jobs that hold the folder.
const WRITER_WAIT: Duration = Duration::from_secs(10);

/// A change of one object that the window asks for.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(crate) enum Request {
    /// The edits of the state, in order.
    Update { edits: Vec<Edit> },
    /// The record of the tid `to`, in ZODB form, as a new record.
    Revert { to: String },
    /// The file at the path `file` as the new blob file. A commit also
    /// takes the size and the hash that the dry run gave.
    Blob {
        file: String,
        #[serde(default)]
        size: Option<u64>,
        #[serde(default)]
        hash: Option<String>,
    },
}

/// The outcome of a commit.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Committed {
    /// The tid of the commit, in ZODB form.
    tid: String,
    /// True when the source is a folder open for writes.
    writer: bool,
}

impl Open {
    /// Return the source as an editor.
    fn editor(&self) -> Arc<dyn Editor> {
        match &self.opened {
            Opened::Folder(folder) => Arc::clone(folder) as Arc<dyn Editor>,
            Opened::Server { server, .. } => Arc::clone(server) as Arc<dyn Editor>,
        }
    }
}

impl Loupe {
    /// Return the open source as an editor, and the number of its open.
    fn editor(&self) -> Result<(Arc<dyn Editor>, u64), Failure> {
        match &*self.open() {
            Some(open) => Ok((open.editor(), open.number)),
            None => Err(Failure::NotOpen),
        }
    }
}

/// Return the draft of `request` for the object `oid`, from the serial
/// `serial` that the pane read, and the new blob file of a blob request.
/// The upload of a commit holds the size and the hash of the dry run; the
/// upload of a dry run reads them from the file.
fn draft(
    editor: &dyn Editor,
    oid: Oid,
    serial: Tid,
    request: Request,
    commit: bool,
) -> Result<(Draft, Option<Upload>), Failure> {
    if !editor.expert() {
        return Err(Failure::NotExpert);
    }
    Ok(match request {
        Request::Update { edits } => (editor.update(oid, serial, &edits)?, None),
        Request::Revert { to } => (editor.revert(oid, serial, parse_tid(&to)?)?, None),
        Request::Blob { file, size, hash } => {
            let upload = match (commit, size, hash) {
                (false, ..) => Upload::read(Path::new(&file))?,
                (true, Some(size), Some(hash)) => Upload {
                    path: PathBuf::from(&file),
                    size,
                    hash,
                },
                // A commit without a dry run has no file to compare with.
                (true, ..) => return Err(Failure::FileChanged { path: file }),
            };
            (editor.replace_blob_file(oid, serial)?, Some(upload))
        }
    })
}

/// Return the dry run of `draft` with its new blob file.
fn review(
    editor: &dyn Editor,
    draft: &Draft,
    upload: Option<&Upload>,
    path: Option<&str>,
) -> Result<DryRun, Failure> {
    Ok(match upload {
        Some(upload) => editor.dry_run_file(draft, upload, path)?,
        None => editor.dry_run(draft, path)?,
    })
}

/// Run `call` with the editor of the open source in a thread of the
/// blocking pool.
async fn with_editor<T: Send + 'static>(
    loupe: &Loupe,
    call: impl FnOnce(&dyn Editor) -> Result<T, Failure> + Send + 'static,
) -> Result<T, Failure> {
    let (editor, _) = loupe.editor()?;
    with(editor, call).await
}

/// Run `call` with `editor` in a thread of the blocking pool. The thread
/// drops `editor` at the end of the call.
async fn with<T: Send + 'static>(
    editor: Arc<dyn Editor>,
    call: impl FnOnce(&dyn Editor) -> Result<T, Failure> + Send + 'static,
) -> Result<T, Failure> {
    tauri::async_runtime::spawn_blocking(move || call(editor.as_ref()))
        .await
        .map_err(Failure::other)?
}

/// Switch expert mode of the open source on or off. A read-only
/// connection fails with `readOnly`, a classic ZEO server with
/// `classicServer`, and expert mode stays off.
#[tauri::command]
pub(crate) async fn set_expert(loupe: State<'_, Loupe>, on: bool) -> Result<(), Failure> {
    Ok(loupe.editor()?.0.set_expert(on)?)
}

/// Return what the editor can do with the value at the pointer `at` of the
/// state that `serial` wrote for `oid`: its kind, its typed value, and a
/// refusal.
#[tauri::command]
pub(crate) async fn field(
    loupe: State<'_, Loupe>,
    oid: String,
    serial: String,
    at: String,
) -> Result<Field, Failure> {
    let (oid, serial) = (parse_oid(&oid)?, parse_tid(&serial)?);
    with_editor(&loupe, move |editor| Ok(editor.field(oid, serial, &at)?)).await
}

/// Return what the commit of `request` on `oid` would change, from the
/// serial `serial` that the pane read. With the path of the object, also
/// return the catalog that indexes it.
#[tauri::command]
pub(crate) async fn dry_run(
    loupe: State<'_, Loupe>,
    oid: String,
    serial: String,
    request: Request,
    path: Option<String>,
) -> Result<DryRun, Failure> {
    let (oid, serial) = (parse_oid(&oid)?, parse_tid(&serial)?);
    with_editor(&loupe, move |editor| {
        let (draft, upload) = draft(editor, oid, serial, request, false)?;
        review(editor, &draft, upload.as_ref(), path.as_deref())
    })
    .await
}

/// Commit `request` on `oid` in one transaction with the description
/// `description`, from the serial `serial` that the pane read. A folder
/// opens for writes first, after the checks of the draft. A change of the
/// object since the pane read it fails with `conflict`, and the commit
/// writes nothing.
#[tauri::command]
pub(crate) async fn commit(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    oid: String,
    serial: String,
    request: Request,
    description: String,
) -> Result<Committed, Failure> {
    let (oid, serial) = (parse_oid(&oid)?, parse_tid(&serial)?);
    // The draft goes only to the source that builds and checks it: the
    // open `number`.
    let (editor, number) = loupe.editor()?;
    if !editor.expert() {
        return Err(Failure::NotExpert);
    }
    if description.trim().is_empty() {
        return Err(Failure::EmptyDescription);
    }
    // Build and check the draft before a folder opens for writes. The
    // thread drops this editor, so the switch can take the folder.
    let (draft, upload) = with(editor, move |editor| {
        let (draft, upload) = draft(editor, oid, serial, request, true)?;
        let dry = review(editor, &draft, upload.as_ref(), None)?;
        if dry.changed {
            return Err(Failure::Conflict {
                oid: zoe_loupe::oid_repr(oid),
                committed: dry.current.map(tid_repr),
                read: Some(tid_repr(serial)),
            });
        }
        if let Some(upload) = &upload {
            upload.check()?;
        }
        Ok((draft, upload))
    })
    .await?;
    let committed = match open_for_writes(&loupe, number).await {
        Ok(editor) => {
            with(editor, move |editor| {
                Ok(match &upload {
                    Some(upload) => editor.commit_file(&draft, upload, &description)?,
                    None => editor.commit(&draft, &description)?,
                })
            })
            .await
        }
        Err(failure) => Err(failure),
    };
    // The open for writes stopped the index job, and a commit makes the
    // index late. Both need the job again.
    let writer = index_again(&app, &loupe, &indexes, number);
    Ok(Committed {
        tid: tid_repr(committed?),
        writer,
    })
}

/// Return what the commit of `operation` would change: a create, a
/// delete, a move or a copy. The plan takes provisional oids, so the dry
/// run allocates no oid and works on a folder open for reads. A delete
/// reads the reverse-reference index of the open folder.
#[tauri::command]
pub(crate) async fn plan_dry_run(
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    operation: Operation,
) -> Result<PlanDryRun, Failure> {
    let index = indexes.ready();
    with_editor(&loupe, move |editor| {
        if !editor.expert() {
            return Err(Failure::NotExpert);
        }
        let plan = editor.plan(&operation, index.as_deref(), NewOids::Provisional)?;
        Ok(editor.dry_run_plan(&plan)?)
    })
    .await
}

/// An object of the dry run of a plan, as the window showed it.
#[derive(Debug, Deserialize)]
pub(crate) struct ShownPlanned {
    /// The action, as the JSON of the dry run names it.
    action: String,
    /// The oid, in ZODB form. The oid of a new object is provisional.
    oid: String,
    /// The serial that the plan read, in ZODB form, or null for a new
    /// object.
    serial: Option<String>,
}

/// Commit `operation` in one transaction with the description
/// `description`. `shown` holds the objects of the dry run that the window
/// showed. The command checks the plan with the reader first, as `commit`
/// checks a draft: a refused operation and a changed object fail there.
/// Then a folder opens for writes, and the command plans the operation
/// again with new oids of the store and commits it. A change of an object
/// since the pane or the dry run read it fails with `conflict`, and the
/// commit writes nothing.
#[tauri::command]
pub(crate) async fn plan_commit(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    operation: Operation,
    shown: Vec<ShownPlanned>,
    description: String,
) -> Result<Committed, Failure> {
    // The operation goes only to the source that plans and checks it: the
    // open `number`.
    let (editor, number) = loupe.editor()?;
    if !editor.expert() {
        return Err(Failure::NotExpert);
    }
    if description.trim().is_empty() {
        return Err(Failure::EmptyDescription);
    }
    let index = indexes.ready();
    // Plan and check before a folder opens for writes. The thread drops
    // this editor, so the switch can take the folder.
    let (operation, index, shown) = with(editor, move |editor| {
        check_plan(editor, &operation, index.as_deref(), &shown)?;
        Ok((operation, index, shown))
    })
    .await?;
    let committed = match open_for_writes(&loupe, number).await {
        Ok(editor) => {
            with(editor, move |editor| {
                commit_shown(editor, &operation, index.as_deref(), &shown, &description)
            })
            .await
        }
        Err(failure) => Err(failure),
    };
    // The open for writes stopped the index job, and a commit makes the
    // index late. Both need the job again.
    let writer = index_again(&app, &loupe, &indexes, number);
    Ok(Committed {
        tid: tid_repr(committed?),
        writer,
    })
}

/// Plan `operation` with provisional oids and check the plan. Fail with
/// `conflict` when it is not the plan that the window showed, or when
/// another transaction changed an object of it.
fn check_plan(
    editor: &dyn Editor,
    operation: &Operation,
    index: Option<&ReverseIndex>,
    shown: &[ShownPlanned],
) -> Result<(), Failure> {
    let plan = editor.plan(operation, index, NewOids::Provisional)?;
    compare_plan(&plan, shown)?;
    let dry = editor.dry_run_plan(&plan)?;
    match dry.objects.iter().find(|object| stale(object)) {
        Some(object) => Err(Failure::Conflict {
            oid: oid_repr(object.oid),
            committed: object.current.map(tid_repr),
            read: object.serial.map(tid_repr),
        }),
        None => Ok(()),
    }
}

/// Plan `operation` with new oids of the store and commit the plan. A plan
/// that is not the plan that the window showed fails with `conflict`, and
/// the call writes nothing.
fn commit_shown(
    editor: &dyn Editor,
    operation: &Operation,
    index: Option<&ReverseIndex>,
    shown: &[ShownPlanned],
    description: &str,
) -> Result<Tid, Failure> {
    let plan = editor.plan(operation, index, NewOids::Allocate)?;
    compare_plan(&plan, shown)?;
    Ok(editor.commit_plan(&plan, description)?)
}

/// Fail with `conflict` when the objects of `plan` are not the objects
/// that the window showed, each with the same action and the same serial.
///
/// The operation and the records that the plan read give the new records.
/// So equal oids at equal serials give an equal plan. Only one read is not
/// in the plan: the class of an object that the state of a new object
/// refers to. The oid of a new object is provisional in the window, so a
/// new object compares by its place and its action.
fn compare_plan(plan: &Plan, shown: &[ShownPlanned]) -> Result<(), Failure> {
    // The order of the objects of the dry run: the stores, the deletions,
    // the marks. The new oids are the highest oids in both plans, so the
    // new objects are the last stores.
    let stores = plan.stores.iter().map(|stored| {
        if stored.serial == Tid::ZERO {
            ("create", stored.oid, None)
        } else {
            ("update", stored.oid, Some(stored.serial))
        }
    });
    let deletes = plan.deletes.iter();
    let deletes = deletes.map(|&(oid, serial)| ("delete", oid, Some(serial)));
    let reads = plan.reads.iter();
    let reads = reads.map(|&(oid, serial)| ("read", oid, Some(serial)));
    let mut shown = shown.iter();
    for (action, oid, serial) in stores.chain(deletes).chain(reads) {
        let (oid, serial) = (oid_repr(oid), serial.map(tid_repr));
        let seen = shown.next();
        let same = seen.is_some_and(|seen| {
            seen.action == action
                && seen.serial == serial
                && (action == "create" || seen.oid == oid)
        });
        if !same {
            return Err(Failure::Conflict {
                oid,
                committed: serial,
                read: seen.and_then(|seen| seen.serial.clone()),
            });
        }
    }
    match shown.next() {
        Some(seen) => Err(Failure::Conflict {
            oid: seen.oid.clone(),
            committed: None,
            read: seen.serial.clone(),
        }),
        None => Ok(()),
    }
}

/// Tell if another transaction changed an object of a plan since the plan
/// read it: a new object that has a record, or an object whose current
/// serial is not the serial that the plan read.
fn stale(object: &Planned) -> bool {
    match object.serial {
        Some(serial) => object.current != Some(serial),
        None => object.current.is_some(),
    }
}

/// An object of the preview of an undo, as the window showed it.
#[derive(Debug, Deserialize)]
pub(crate) struct Shown {
    /// The oid, in ZODB form.
    oid: String,
    /// The serial of its current record, in ZODB form.
    serial: String,
}

/// Return the pack watermark of the open folder, in ZODB form: a
/// transaction at or before it has no undo, so the history shows no undo
/// button for it. A server gives null: it has no call that gives the
/// watermark, so the preview of the undo tells.
#[tauri::command]
pub(crate) async fn undo_floor(loupe: State<'_, Loupe>) -> Result<Option<String>, Failure> {
    let folder = match &*loupe.open() {
        Some(Open {
            opened: Opened::Folder(folder),
            ..
        }) => Arc::clone(folder),
        Some(_) => return Ok(None),
        None => return Err(Failure::NotOpen),
    };
    let watermark = tauri::async_runtime::spawn_blocking(move || folder.store().pack_watermark())
        .await
        .map_err(Failure::other)?
        .map_err(zoe_loupe::Error::from)?;
    Ok(Some(tid_repr(watermark)))
}

/// Return the preview of the undo of the transaction `tid`.
#[tauri::command]
pub(crate) async fn undo_preview(
    loupe: State<'_, Loupe>,
    tid: String,
) -> Result<UndoPreview, Failure> {
    let tid = parse_tid(&tid)?;
    with_editor(&loupe, move |editor| Ok(editor.undo_preview(tid)?)).await
}

/// Undo the transaction `tid` in one transaction with the description
/// `description`. `shown` holds the objects of the preview that the window
/// showed. A folder opens for writes first, after the checks of the
/// preview. A change of an object since the window read the preview fails
/// with `conflict`, and the undo writes nothing.
#[tauri::command]
pub(crate) async fn undo(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    tid: String,
    shown: Vec<Shown>,
    description: String,
) -> Result<Committed, Failure> {
    let tid = parse_tid(&tid)?;
    // The undo goes only to the source that reads and checks its preview:
    // the open `number`.
    let (editor, number) = loupe.editor()?;
    if !editor.expert() {
        return Err(Failure::NotExpert);
    }
    if description.trim().is_empty() {
        return Err(Failure::EmptyDescription);
    }
    // Read and check the preview before a folder opens for writes. The
    // thread drops this editor, so the switch can take the folder.
    let preview = with(editor, move |editor| {
        let preview = editor.undo_preview(tid)?;
        compare(&preview, &shown)?;
        preview.check()?;
        Ok(preview)
    })
    .await?;
    let undone = match open_for_writes(&loupe, number).await {
        Ok(editor) => {
            with(editor, move |editor| {
                Ok(editor.undo(&preview, &description)?)
            })
            .await
        }
        Err(failure) => Err(failure),
    };
    // The open for writes stopped the index job, and an undo makes the
    // index late. Both need the job again.
    let writer = index_again(&app, &loupe, &indexes, number);
    Ok(Committed {
        tid: tid_repr(undone?),
        writer,
    })
}

/// Fail with `conflict` when the objects of `preview` are not the objects
/// that the window showed, each with the same serial.
fn compare(preview: &UndoPreview, shown: &[Shown]) -> Result<(), Failure> {
    let mut shown = shown.iter();
    for object in &preview.objects {
        let oid = oid_repr(object.oid);
        let serial = tid_repr(object.serial);
        match shown.next() {
            Some(seen) if seen.oid == oid && seen.serial == serial => {}
            seen => {
                return Err(Failure::Conflict {
                    oid,
                    committed: Some(serial),
                    read: seen.map(|seen| seen.serial.clone()),
                });
            }
        }
    }
    match shown.next() {
        Some(seen) => Err(Failure::Conflict {
            oid: seen.oid.clone(),
            committed: None,
            read: Some(seen.serial.clone()),
        }),
        None => Ok(()),
    }
}

/// The start of the switch of the open `number` to a writer.
enum Start {
    /// The source writes already. The commit goes through it.
    Writes(Arc<dyn Editor>),
    /// The folder for reads, out of the state, with the tid of its "as
    /// of" switch. Its jobs stop.
    Switch(Arc<Folder>, Option<Tid>),
}

/// Start the switch of the open `number` to a writer. Fail with
/// `sourceChanged` when another source is open, and with `notOpen` when
/// no source is open.
fn start_switch(loupe: &Loupe, number: u64) -> Result<Start, Failure> {
    start_switch_with(loupe, number, false)
}

/// Start the switch of the open `number` to a writer, as `start_switch`
/// does. With `again`, a folder that writes also leaves the state, so
/// that it opens again.
fn start_switch_with(loupe: &Loupe, number: u64, again: bool) -> Result<Start, Failure> {
    let mut guard = loupe.open();
    let open = match &*guard {
        None => return Err(Failure::NotOpen),
        Some(open) if open.number != number => return Err(Failure::SourceChanged),
        Some(Open {
            opened: Opened::Folder(folder),
            ..
        }) if again || !folder.is_writer() => guard.take(),
        Some(open) => return Ok(Start::Writes(open.editor())),
    };
    let Some(Open {
        opened: Opened::Folder(folder),
        as_of,
        stops,
        closed,
        ..
    }) = open
    else {
        unreachable!("the guard took a folder");
    };
    // The jobs stop at their next step, and the index job drops the folder.
    stops.stop_all();
    closed.store(true, Ordering::Relaxed);
    Ok(Start::Switch(folder, as_of))
}

/// End the switch of the open `number` with the `outcome` and the `folder`
/// of `reopen_for_writes`. Put the folder back as the open `number`, and
/// return the folder for writes.
///
/// No source is open during the switch, so another open can come. It
/// wins: the folder closes, and the call fails with `sourceChanged`, also
/// for a folder that opened neither way. So the draft of the open
/// `number` never goes to another source, and the window does not show a
/// closed folder while another source is open.
fn end_switch(
    loupe: &Loupe,
    number: u64,
    as_of: Option<Tid>,
    outcome: Result<(), Failure>,
    folder: Option<Arc<Folder>>,
) -> Result<Arc<Folder>, Failure> {
    let mut guard = loupe.open();
    if guard.is_some() {
        return Err(Failure::SourceChanged);
    }
    let Some(folder) = folder else {
        // `reopen_for_writes` keeps no folder only with an error.
        return outcome.and(Err(Failure::NotOpen));
    };
    *guard = Some(Open {
        opened: Opened::Folder(Arc::clone(&folder)),
        as_of,
        stops: Stops::default(),
        closed: Arc::new(AtomicBool::new(false)),
        number,
    });
    outcome.map(|()| folder)
}

/// Open the folder of the open `number` for writes, unless it writes
/// already. Return the editor that the commit goes through: the folder
/// for writes, or the server. Fail with `sourceChanged` when another
/// source is open, before or after the switch.
async fn open_for_writes(loupe: &Loupe, number: u64) -> Result<Arc<dyn Editor>, Failure> {
    let (folder, as_of) = match start_switch(loupe, number)? {
        Start::Writes(editor) => return Ok(editor),
        Start::Switch(folder, as_of) => (folder, as_of),
    };
    let folder = switch(loupe, number, folder, as_of, Folder::into_writer).await?;
    Ok(folder)
}

/// Open the folder of the open `number` for writes with `writer`, and
/// return it. A folder that writes stays as it is, unless `again` is
/// true: then it opens again with `writer`, so that the options of a pack
/// count. A server fails with `notOnServer`. Fail with `sourceChanged`
/// when another source is open, before or after the switch.
pub(crate) async fn folder_for_writes(
    loupe: &Loupe,
    number: u64,
    again: bool,
    writer: impl FnOnce(Folder) -> zoe_loupe::Result<Folder> + Send + 'static,
) -> Result<Arc<Folder>, Failure> {
    let (folder, as_of) = match start_switch_with(loupe, number, again)? {
        Start::Writes(_) => return open_writer(loupe, number),
        Start::Switch(folder, as_of) => (folder, as_of),
    };
    switch(loupe, number, folder, as_of, writer).await
}

/// Return the folder of the open `number`, which writes. Fail with
/// `sourceChanged` when another source is open, and with `notOnServer`
/// for a server.
fn open_writer(loupe: &Loupe, number: u64) -> Result<Arc<Folder>, Failure> {
    match &*loupe.open() {
        None => Err(Failure::NotOpen),
        Some(open) if open.number != number => Err(Failure::SourceChanged),
        Some(Open {
            opened: Opened::Folder(folder),
            ..
        }) if folder.is_writer() => Ok(Arc::clone(folder)),
        Some(Open {
            opened: Opened::Folder(_),
            ..
        }) => Err(Failure::SourceChanged),
        Some(_) => Err(Failure::NotOnServer),
    }
}

/// Open `folder`, out of the state, again for writes with `writer` in a
/// thread of the blocking pool, and put it back as the open `number`.
async fn switch(
    loupe: &Loupe,
    number: u64,
    folder: Arc<Folder>,
    as_of: Option<Tid>,
    writer: impl FnOnce(Folder) -> zoe_loupe::Result<Folder> + Send + 'static,
) -> Result<Arc<Folder>, Failure> {
    let (outcome, folder) = tauri::async_runtime::spawn_blocking(move || {
        reopen_for_writes(folder, WRITER_WAIT, writer, |path| Folder::open(path))
    })
    .await
    .map_err(Failure::other)?;
    end_switch(loupe, number, as_of, outcome, folder)
}

/// Open the folder `shared` again for writes with `writer`, and return the
/// outcome and the folder to keep open.
///
/// The call waits at most `wait` until `shared` is the only holder of the
/// folder. Past it, the outcome is `busy`, and the folder stays as it is.
/// When `writer` fails, the call opens the folder again for reads with
/// `reader`, with expert mode on, and gives the error of `writer`. When
/// `reader` fails too, the outcome is `folderClosed`, and no folder stays
/// open.
fn reopen_for_writes(
    shared: Arc<Folder>,
    wait: Duration,
    writer: impl FnOnce(Folder) -> zoe_loupe::Result<Folder>,
    reader: impl FnOnce(&Path) -> zoe_loupe::Result<Folder>,
) -> (Result<(), Failure>, Option<Arc<Folder>>) {
    let deadline = Instant::now() + wait;
    let mut shared = shared;
    let folder = loop {
        match Arc::try_unwrap(shared) {
            Ok(folder) => break folder,
            Err(again) if Instant::now() >= deadline => {
                return (Err(Failure::Busy), Some(again));
            }
            Err(again) => {
                shared = again;
                std::thread::sleep(CLOSE_POLL);
            }
        }
    };
    let path = folder.path().to_path_buf();
    match writer(folder) {
        Ok(folder) => (Ok(()), Some(Arc::new(folder))),
        Err(error) => match reader(&path) {
            Ok(folder) => {
                let _ = folder.set_expert(true);
                (Err(Failure::from(error)), Some(Arc::new(folder)))
            }
            Err(_) => {
                let closed = Failure::FolderClosed {
                    path: path.display().to_string(),
                    message: error.to_string(),
                };
                (Err(closed), None)
            }
        },
    }
}

/// Start the job of the reverse-reference index of the open folder again,
/// so that it catches up with a commit. Stop the job that runs. Return
/// true when the open source is a folder open for writes. Another open
/// than the open `number` keeps its job, and gives false.
pub(crate) fn index_again(app: &AppHandle, loupe: &Loupe, indexes: &Indexes, number: u64) -> bool {
    let mut guard = loupe.open();
    let Some(open) = guard.as_mut().filter(|open| open.number == number) else {
        return false;
    };
    let Opened::Folder(folder) = &open.opened else {
        return false;
    };
    let folder = Arc::clone(folder);
    open.closed.store(true, Ordering::Relaxed);
    open.closed = Arc::new(AtomicBool::new(false));
    let closed = Arc::clone(&open.closed);
    drop(guard);
    let path = folder.path().display().to_string();
    let writer = folder.is_writer();
    inbound::start(app, indexes.begin(), folder, closed, &path);
    writer
}

#[cfg(test)]
mod tests {
    use zoe_core::{Store, ZoeError};
    use zoe_loupe::{Error, Link, Place, Stored, Typed};

    use super::*;

    /// A preview of the transaction 0x10 with the objects `objects`, each
    /// an oid and a serial.
    fn preview_of(objects: &[(u64, u64)]) -> UndoPreview {
        UndoPreview {
            tid: Tid(0x10),
            user: String::new(),
            description: String::new(),
            undoable: true,
            objects: objects
                .iter()
                .map(|&(oid, serial)| zoe_loupe::UndoObject {
                    oid: Oid(oid),
                    class: None,
                    serial: Tid(serial),
                    kind: zoe_loupe::UndoKind::Current,
                    reason: None,
                })
                .collect(),
            locks: None,
            locks_error: None,
        }
    }

    /// The objects that a window showed, each an oid and a serial.
    fn shown(objects: &[(&str, &str)]) -> Vec<Shown> {
        objects
            .iter()
            .map(|&(oid, serial)| Shown {
                oid: oid.into(),
                serial: serial.into(),
            })
            .collect()
    }

    #[test]
    fn an_undo_needs_the_serials_that_the_window_showed() {
        let preview = preview_of(&[(1, 0x10), (2, 0x20)]);
        assert!(compare(&preview, &shown(&[("0x01", "0x10"), ("0x02", "0x20")])).is_ok());
        // A later change of an object.
        let changed = compare(&preview, &shown(&[("0x01", "0x10"), ("0x02", "0x10")]));
        assert!(
            matches!(&changed, Err(Failure::Conflict { oid, committed: Some(committed), read: Some(read) })
                if oid == "0x02" && committed == "0x20" && read == "0x10"),
            "{changed:?}"
        );
        // An object more or less than the window showed.
        assert!(matches!(
            compare(&preview, &shown(&[("0x01", "0x10")])),
            Err(Failure::Conflict { read: None, .. })
        ));
        assert!(matches!(
            compare(
                &preview,
                &shown(&[("0x01", "0x10"), ("0x02", "0x20"), ("0x03", "0x10")])
            ),
            Err(Failure::Conflict {
                committed: None,
                ..
            })
        ));
        let shown: Vec<Shown> =
            serde_json::from_value(serde_json::json!([{"oid": "0x01", "serial": "0x10"}])).unwrap();
        assert_eq!(shown[0].oid, "0x01");
    }

    #[test]
    fn a_request_is_a_kind_with_its_values() {
        let request: Request = serde_json::from_value(serde_json::json!({
            "kind": "update",
            "edits": [{"op": "set", "at": "/title", "value": {"type": "str", "value": "x"}}],
        }))
        .unwrap();
        assert!(matches!(request, Request::Update { edits } if edits.len() == 1));
        let request: Request =
            serde_json::from_value(serde_json::json!({"kind": "revert", "to": "0x01"})).unwrap();
        assert!(matches!(request, Request::Revert { to } if to == "0x01"));
        let request: Request =
            serde_json::from_value(serde_json::json!({"kind": "blob", "file": "/tmp/f"})).unwrap();
        assert!(matches!(
            request,
            Request::Blob {
                size: None,
                hash: None,
                ..
            }
        ));
        let request: Request = serde_json::from_value(serde_json::json!({
            "kind": "blob", "file": "/tmp/f", "size": 3, "hash": "ab",
        }))
        .unwrap();
        assert!(matches!(
            request,
            Request::Blob { size: Some(3), hash: Some(hash), .. } if hash == "ab"
        ));
    }

    #[test]
    fn an_operation_of_the_window_reads_as_an_operation() {
        let operation: Operation = serde_json::from_value(serde_json::json!({
            "op": "delete",
            "oid": "0x05",
            "serial": "0x10",
            "link": {
                "container": "0x01",
                "serial": "0x0f",
                "place": {"kind": "item", "id": "doc", "meta_type": null},
            },
            "removal": "cascade",
        }))
        .unwrap();
        assert!(matches!(
            operation,
            Operation::Delete {
                oid: Oid(5),
                serial: Tid(0x10),
                link: Some(_),
                ..
            }
        ));
        let operation: Operation = serde_json::from_value(serde_json::json!({
            "op": "create",
            "class": "pkg.Thing",
            "state": {"type": "dict", "value": []},
            "link": null,
        }))
        .unwrap();
        assert!(matches!(operation, Operation::Create { link: None, .. }));
    }

    #[test]
    fn a_plan_object_is_stale_when_its_record_moved() {
        let planned = |serial, current| Planned {
            oid: Oid(1),
            action: zoe_loupe::Action::Update,
            class: None,
            serial,
            current,
            changes: Vec::new(),
            size: 0,
        };
        assert!(!stale(&planned(Some(Tid(1)), Some(Tid(1)))));
        assert!(stale(&planned(Some(Tid(1)), Some(Tid(2)))));
        assert!(stale(&planned(Some(Tid(1)), None)));
        assert!(!stale(&planned(None, None)));
        assert!(stale(&planned(None, Some(Tid(2)))));
    }

    /// A new store in a new directory of the temporary directory, open as
    /// a folder for reads. The directory goes at the end of the test.
    struct Fixture {
        dir: PathBuf,
    }

    impl Fixture {
        fn new(name: &str) -> (Fixture, Arc<Folder>) {
            let dir = std::env::temp_dir().join(format!("loupe-app-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            drop(Store::open(&dir).unwrap());
            let folder = Folder::open(&dir).unwrap();
            (Fixture { dir }, Arc::new(folder))
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// Create an object of the class `class` in one transaction, and
    /// return its oid.
    fn create(editor: &dyn Editor, class: &str, state: Typed, link: Option<Link>) -> Oid {
        let class = class.into();
        let operation = Operation::Create { class, state, link };
        let plan = editor.plan(&operation, None, NewOids::Allocate).unwrap();
        editor.commit_plan(&plan, "create an object").unwrap();
        plan.created[0]
    }

    /// A typed dict with str keys.
    fn dict(pairs: &[(&str, Typed)]) -> Typed {
        let pairs = pairs
            .iter()
            .map(|(key, value)| (Typed::Str((*key).into()), value.clone()));
        Typed::Dict(pairs.collect())
    }

    /// The objects that the window sends with the commit of `operation`,
    /// from the JSON of its dry run.
    fn shown_plan(editor: &dyn Editor, operation: &Operation) -> Vec<ShownPlanned> {
        let plan = editor.plan(operation, None, NewOids::Provisional).unwrap();
        let dry = serde_json::to_value(editor.dry_run_plan(&plan).unwrap()).unwrap();
        serde_json::from_value(dry["objects"].clone()).unwrap()
    }

    #[test]
    fn a_commit_of_an_operation_writes_only_the_plan_that_the_window_showed() {
        let (_fixture, folder) = Fixture::new("plan");
        let folder = Arc::into_inner(folder).unwrap().into_writer().unwrap();
        folder.set_expert(true).unwrap();
        let editor: &dyn Editor = &folder;

        // A root, and an empty folder with the data structures of
        // `BTreeFolder2`.
        let root = "persistent.mapping.PersistentMapping";
        create(editor, root, dict(&[("data", dict(&[]))]), None);
        let tree = create(editor, "BTrees.OOBTree.OOBTree", Typed::None, None);
        let zero = Typed::Int("0".into());
        let count = create(editor, "BTrees.Length.Length", zero, None);
        let index = create(editor, "BTrees.OOBTree.OOBTree", Typed::None, None);
        let reference = |oid| Typed::Reference(oid_repr(oid));
        let state = dict(&[
            ("_tree", reference(tree)),
            ("_count", reference(count)),
            ("_mt_index", reference(index)),
        ]);
        let container = create(editor, "m.Folder", state, None);
        let serial = folder.last_tid();
        let item = |id: &str, meta_type: &str| Link {
            container,
            serial,
            place: Place::Item {
                id: id.into(),
                meta_type: Some(meta_type.into()),
            },
        };
        let operation = Operation::Create {
            class: "m.Note".into(),
            state: dict(&[("id", Typed::Str("note".into()))]),
            link: Some(item("note", "Note")),
        };

        // Another client adds an item while the dialog is open. It changes
        // the BTrees of the folder, and not the record of the folder.
        let shown = shown_plan(editor, &operation);
        let state = dict(&[("id", Typed::Str("doc".into()))]);
        create(editor, "m.Doc", state, Some(item("doc", "Doc")));
        let last = folder.last_tid();
        // The check before the folder opens for writes, and the commit,
        // both refuse the plan.
        let checked = check_plan(editor, &operation, None, &shown);
        assert!(
            matches!(&checked, Err(Failure::Conflict { oid, .. }) if *oid == oid_repr(tree)),
            "{checked:?}"
        );
        let committed = commit_shown(editor, &operation, None, &shown, "add a note");
        assert!(
            matches!(&committed, Err(Failure::Conflict { oid, .. }) if *oid == oid_repr(tree)),
            "{committed:?}"
        );
        assert_eq!(folder.last_tid(), last);

        // The same commit without a change in between. The note and the ids
        // of its meta type are new, and the commit gives them oids that the
        // window did not show.
        let shown = shown_plan(editor, &operation);
        let new = shown.iter().filter(|object| object.action == "create");
        assert_eq!(new.count(), 2);
        check_plan(editor, &operation, None, &shown).unwrap();
        let tid = commit_shown(editor, &operation, None, &shown, "add a note").unwrap();
        assert!(tid > last);
        assert_eq!(folder.last_tid(), tid);
    }

    #[test]
    fn a_plan_needs_the_actions_the_oids_and_the_serials_that_the_window_showed() {
        let stored = |oid, serial| Stored {
            oid: Oid(oid),
            serial: Tid(serial),
            record: Vec::new(),
        };
        let plan = Plan {
            stores: vec![stored(1, 0x10), stored(8, 0)],
            deletes: vec![(Oid(2), Tid(0x20))],
            reads: vec![(Oid(3), Tid(0x30))],
            created: vec![Oid(8)],
            garbage: None,
            rooted: false,
            notes: Vec::new(),
            provisional: false,
        };
        let objects = [
            ("update", "0x01", Some("0x10")),
            ("create", "0xfffffffffffffffe", None),
            ("delete", "0x02", Some("0x20")),
            ("read", "0x03", Some("0x30")),
        ];
        // Compare the plan with `objects` after the change of `change`, and
        // return the oid of the conflict.
        let conflict = |change: &dyn Fn(&mut Vec<ShownPlanned>)| {
            let objects = objects.iter();
            let mut shown: Vec<ShownPlanned> = objects
                .map(|&(action, oid, serial)| ShownPlanned {
                    action: action.into(),
                    oid: oid.into(),
                    serial: serial.map(String::from),
                })
                .collect();
            change(&mut shown);
            match compare_plan(&plan, &shown) {
                Ok(()) => None,
                Err(Failure::Conflict { oid, .. }) => Some(oid),
                Err(failure) => panic!("{failure:?}"),
            }
        };
        assert_eq!(conflict(&|_| {}), None);
        let first = Some("0x01".to_owned());
        assert_eq!(
            conflict(&|shown| shown[0].serial = Some("0x0f".into())),
            first
        );
        assert_eq!(conflict(&|shown| shown[0].oid = "0x04".into()), first);
        assert_eq!(conflict(&|shown| shown[0].action = "read".into()), first);
        // An object less or more than the window showed.
        let last = Some("0x03".to_owned());
        assert_eq!(conflict(&|shown| drop(shown.pop())), last);
        assert_eq!(
            conflict(&|shown| drop(shown.remove(1))),
            Some("0x08".into())
        );
        let more = |shown: &mut Vec<ShownPlanned>| {
            shown.push(ShownPlanned {
                action: "read".into(),
                oid: "0x05".into(),
                serial: Some("0x10".into()),
            });
        };
        assert_eq!(conflict(&more), Some("0x05".into()));
    }

    #[test]
    fn a_folder_that_only_this_call_holds_opens_for_writes() {
        let (_fixture, folder) = Fixture::new("writer");
        let (outcome, folder) = reopen_for_writes(
            folder,
            Duration::from_secs(5),
            Folder::into_writer,
            |path| Folder::open(path),
        );
        assert!(outcome.is_ok());
        assert!(folder.unwrap().is_writer());
    }

    #[test]
    fn a_read_that_holds_the_folder_past_the_wait_is_busy() {
        let (_fixture, folder) = Fixture::new("busy");
        let read = Arc::clone(&folder);
        let (outcome, kept) = reopen_for_writes(
            folder,
            Duration::from_millis(30),
            |_| panic!("no open for writes"),
            |_| panic!("no open for reads"),
        );
        assert!(matches!(outcome, Err(Failure::Busy)), "{outcome:?}");
        let kept = kept.unwrap();
        assert!(Arc::ptr_eq(&kept, &read));
        assert!(!kept.is_writer());
    }

    #[test]
    fn a_failed_open_for_writes_opens_the_folder_for_reads_again() {
        let (_fixture, folder) = Fixture::new("reader");
        let (outcome, kept) = reopen_for_writes(
            folder,
            Duration::from_secs(5),
            |folder| {
                drop(folder);
                Err(Error::Store(ZoeError::Locked))
            },
            |path| Folder::open(path),
        );
        assert!(matches!(outcome, Err(Failure::Locked)), "{outcome:?}");
        let kept = kept.unwrap();
        assert!(!kept.is_writer());
        assert!(kept.expert());
    }

    #[test]
    fn a_folder_that_opens_neither_way_is_closed() {
        let (fixture, folder) = Fixture::new("closed");
        let (outcome, kept) = reopen_for_writes(
            folder,
            Duration::from_secs(5),
            |folder| {
                drop(folder);
                Err(Error::Store(ZoeError::Locked))
            },
            |_| Err(Error::Store(ZoeError::Locked)),
        );
        assert!(kept.is_none());
        let Err(Failure::FolderClosed { path, message }) = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(path, fixture.dir.display().to_string());
        assert_eq!(message, Error::Store(ZoeError::Locked).to_string());
        assert_eq!(
            serde_json::to_value(Failure::FolderClosed { path, message })
                .unwrap()
                .get("kind"),
            Some(&serde_json::json!("folderClosed"))
        );
    }

    /// The open `number` of `folder`.
    fn open_of(folder: Arc<Folder>, number: u64) -> Open {
        Open {
            opened: Opened::Folder(folder),
            as_of: None,
            stops: Stops::default(),
            closed: Arc::new(AtomicBool::new(false)),
            number,
        }
    }

    /// Return the number of the open source, and true when it writes.
    fn opened(loupe: &Loupe) -> Option<(u64, bool)> {
        loupe.open().as_ref().map(|open| match &open.opened {
            Opened::Folder(folder) => (open.number, folder.is_writer()),
            Opened::Server { .. } => (open.number, false),
        })
    }

    #[test]
    fn a_switch_with_no_other_open_gives_the_writer_to_commit_through() {
        let loupe = Loupe::default();
        let (_fixture, folder) = Fixture::new("switch");
        let number = loupe.next_number();
        *loupe.open() = Some(open_of(folder, number));
        let Ok(Start::Switch(folder, as_of)) = start_switch(&loupe, number) else {
            panic!("the folder reads only, so the switch starts");
        };
        assert_eq!(opened(&loupe), None);
        let (outcome, folder) = reopen_for_writes(
            folder,
            Duration::from_secs(5),
            Folder::into_writer,
            |path| Folder::open(path),
        );
        let editor = end_switch(&loupe, number, as_of, outcome, folder);
        assert!(editor.is_ok());
        assert_eq!(opened(&loupe), Some((number, true)));
        drop(editor);
        // The folder writes now, so the next commit goes through it.
        assert!(matches!(start_switch(&loupe, number), Ok(Start::Writes(_))));
    }

    #[test]
    fn a_commit_goes_only_to_the_source_that_checked_its_draft() {
        let loupe = Loupe::default();
        let (first_fixture, first) = Fixture::new("checked");
        let (_second_fixture, second) = Fixture::new("other");
        let number = loupe.next_number();
        *loupe.open() = Some(open_of(first, number));

        // A draft of an earlier open does not start a switch.
        let earlier = number - 1;
        assert!(matches!(
            start_switch(&loupe, earlier),
            Err(Failure::SourceChanged)
        ));
        assert_eq!(opened(&loupe), Some((number, false)));

        // The operator opens another folder during the switch.
        let Ok(Start::Switch(folder, as_of)) = start_switch(&loupe, number) else {
            panic!("the folder reads only, so the switch starts");
        };
        let other = loupe.next_number();
        *loupe.open() = Some(open_of(second, other));
        let (outcome, folder) = reopen_for_writes(
            folder,
            Duration::from_secs(5),
            Folder::into_writer,
            |path| Folder::open(path),
        );
        assert!(outcome.is_ok());
        let editor = end_switch(&loupe, number, as_of, outcome, folder);
        assert!(matches!(editor, Err(Failure::SourceChanged)));
        // The other folder stays open, for reads, and the commit has no
        // editor. The first folder closed, so its lock is free.
        assert_eq!(opened(&loupe), Some((other, false)));
        assert!(Folder::open(&first_fixture.dir).is_ok());
        assert_eq!(
            serde_json::to_value(Failure::SourceChanged)
                .unwrap()
                .get("kind"),
            Some(&serde_json::json!("sourceChanged"))
        );
    }

    #[test]
    fn a_folder_that_opens_neither_way_while_another_is_open_is_not_closed() {
        let closed = || Failure::FolderClosed {
            path: "folder".into(),
            message: "locked".into(),
        };
        let loupe = Loupe::default();
        let (_fixture, other) = Fixture::new("open");
        let number = loupe.next_number();
        let second = loupe.next_number();
        *loupe.open() = Some(open_of(other, second));
        let editor = end_switch(&loupe, number, None, Err(closed()), None);
        assert!(matches!(editor, Err(Failure::SourceChanged)));
        assert_eq!(opened(&loupe), Some((second, false)));

        // With no other open, the window shows the folder as closed.
        *loupe.open() = None;
        let editor = end_switch(&loupe, number, None, Err(closed()), None);
        assert!(matches!(editor, Err(Failure::FolderClosed { .. })));
        assert_eq!(opened(&loupe), None);
    }
}
