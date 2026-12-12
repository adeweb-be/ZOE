//! The write path of the window: expert mode, and the dry run and the
//! commit of an edit, a revert or a new blob file.
//!
//! Expert mode is off at each open and each connect. A read-only server
//! connection cannot switch it on. Each command of this file but
//! `set_expert` and `field` fails with `notExpert` while it is off.
//!
//! The window sends the request of a change: the edits of the state, the
//! tid of a revert, or the path of a new blob file. Each command builds
//! the draft again from the serial that the pane read, so the window holds
//! no record.
//!
//! A folder opens for reads only. The first commit opens it for writes:
//! the command stops the jobs of the folder, waits until no read holds it,
//! and opens it again for writes with `Folder::into_writer`. Then the
//! folder keeps the lock of a writer until it closes. Between the close of
//! the reader and the open of the writer, the folder holds no lock, and
//! another process can take it: the commit then fails with `locked`, and
//! the command opens the folder again for reads. After each commit on a
//! folder, the job of the reverse-reference index starts again, so that
//! the index catches up.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, State};
use zoe_core::{Oid, Tid};
use zoe_loupe::{Draft, DryRun, Edit, Editor, Field, Folder, parse_oid, parse_tid, tid_repr};

use crate::failure::Failure;
use crate::inbound::{self, Indexes};
use crate::{CLOSE_POLL, Loupe, Open, Opened};

/// A change of one object that the window asks for.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(crate) enum Request {
    /// The edits of the state, in order.
    Update { edits: Vec<Edit> },
    /// The record of the tid `to`, in ZODB form, as a new record.
    Revert { to: String },
    /// The file at the path `file` as the new blob file.
    Blob { file: String },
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
    /// Return the open source as an editor.
    fn editor(&self) -> Result<Arc<dyn Editor>, Failure> {
        match &*self.open() {
            Some(open) => Ok(open.editor()),
            None => Err(Failure::NotOpen),
        }
    }
}

/// Return the draft of `request` for the object `oid`, from the serial
/// `serial` that the pane read.
fn draft(editor: &dyn Editor, oid: Oid, serial: Tid, request: Request) -> Result<Draft, Failure> {
    if !editor.expert() {
        return Err(Failure::NotExpert);
    }
    Ok(match request {
        Request::Update { edits } => editor.update(oid, serial, &edits)?,
        Request::Revert { to } => editor.revert(oid, serial, parse_tid(&to)?)?,
        Request::Blob { file } => {
            let bytes = std::fs::read(&file).map_err(|error| Failure::File {
                path: file.clone(),
                message: error.to_string(),
            })?;
            editor.replace_blob(oid, serial, &bytes)?
        }
    })
}

/// Run `call` with the editor of the open source in a thread of the
/// blocking pool.
async fn with_editor<T: Send + 'static>(
    loupe: &Loupe,
    call: impl FnOnce(&dyn Editor) -> Result<T, Failure> + Send + 'static,
) -> Result<T, Failure> {
    let editor = loupe.editor()?;
    tauri::async_runtime::spawn_blocking(move || call(editor.as_ref()))
        .await
        .map_err(Failure::other)?
}

/// Switch expert mode of the open source on or off. A read-only
/// connection fails with `readOnly`, and expert mode stays off.
#[tauri::command]
pub(crate) async fn set_expert(loupe: State<'_, Loupe>, on: bool) -> Result<(), Failure> {
    Ok(loupe.editor()?.set_expert(on)?)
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
        let draft = draft(editor, oid, serial, request)?;
        Ok(editor.dry_run(&draft, path.as_deref())?)
    })
    .await
}

/// Commit `request` on `oid` in one transaction with the description
/// `description`, from the serial `serial` that the pane read. A folder
/// opens for writes first. A change of the object since the pane read it
/// fails with `conflict`, and the commit writes nothing.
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
    let editor = loupe.editor()?;
    if !editor.expert() {
        return Err(Failure::NotExpert);
    }
    if description.trim().is_empty() {
        return Err(Failure::EmptyDescription);
    }
    drop(editor);
    let committed = match open_for_writes(&loupe).await {
        Ok(()) => {
            with_editor(&loupe, move |editor| {
                let draft = draft(editor, oid, serial, request)?;
                Ok(editor.commit(&draft, &description)?)
            })
            .await
        }
        Err(failure) => Err(failure),
    };
    // The open for writes stopped the index job, and a commit makes the
    // index late. Both need the job again.
    let writer = index_again(&app, &loupe, &indexes);
    Ok(Committed {
        tid: tid_repr(committed?),
        writer,
    })
}

/// Open the open folder for writes, unless it writes already. A server
/// gives itself.
async fn open_for_writes(loupe: &Loupe) -> Result<(), Failure> {
    let open = {
        let mut guard = loupe.open();
        match &*guard {
            Some(Open {
                opened: Opened::Folder(folder),
                ..
            }) if !folder.is_writer() => guard.take(),
            Some(_) => return Ok(()),
            None => return Err(Failure::NotOpen),
        }
    };
    let Some(Open {
        opened: Opened::Folder(folder),
        as_of,
        stop,
        closed,
        number,
    }) = open
    else {
        unreachable!("the guard took a folder");
    };
    // The jobs stop at their next step, and the index job drops the folder.
    stop.store(true, Ordering::Relaxed);
    closed.store(true, Ordering::Relaxed);
    let (outcome, folder) = tauri::async_runtime::spawn_blocking(move || {
        let mut shared = folder;
        let folder = loop {
            match Arc::try_unwrap(shared) {
                Ok(folder) => break folder,
                Err(again) => {
                    shared = again;
                    std::thread::sleep(CLOSE_POLL);
                }
            }
        };
        let path = folder.path().to_path_buf();
        match folder.into_writer() {
            Ok(writer) => (Ok(()), Some(writer)),
            // Open the folder for reads again, with expert mode on.
            Err(error) => {
                let reader = Folder::open(&path).ok();
                if let Some(reader) = &reader {
                    let _ = reader.set_expert(true);
                }
                (Err(Failure::from(error)), reader)
            }
        }
    })
    .await
    .map_err(Failure::other)?;
    if let Some(folder) = folder {
        let mut guard = loupe.open();
        // Another open came during the wait. It wins, and the folder
        // closes.
        if guard.is_none() {
            *guard = Some(Open {
                opened: Opened::Folder(Arc::new(folder)),
                as_of,
                stop: Arc::new(AtomicBool::new(false)),
                closed: Arc::new(AtomicBool::new(false)),
                number,
            });
        }
    }
    outcome
}

/// Start the job of the reverse-reference index of the open folder again,
/// so that it catches up with a commit. Stop the job that runs. Return
/// true when the open source is a folder open for writes.
fn index_again(app: &AppHandle, loupe: &Loupe, indexes: &Indexes) -> bool {
    let mut guard = loupe.open();
    let Some(open) = guard.as_mut() else {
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
    use super::*;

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
    }
}
