//! The write path of the window: expert mode, and the dry run and the
//! commit of an edit, a revert or a new blob file.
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
//! folder is open. After each commit on a folder, the job of the
//! reverse-reference index starts again, so that the index catches up.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, State};
use zoe_core::{Oid, Tid};
use zoe_loupe::{
    Draft, DryRun, Edit, Editor, Field, Folder, Upload, parse_oid, parse_tid, tid_repr,
};

use crate::failure::Failure;
use crate::inbound::{self, Indexes};
use crate::{CLOSE_POLL, Loupe, Open, Opened};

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
    /// Return the open source as an editor.
    fn editor(&self) -> Result<Arc<dyn Editor>, Failure> {
        match &*self.open() {
            Some(open) => Ok(open.editor()),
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
    let editor = loupe.editor()?;
    tauri::async_runtime::spawn_blocking(move || call(editor.as_ref()))
        .await
        .map_err(Failure::other)?
}

/// Switch expert mode of the open source on or off. A read-only
/// connection fails with `readOnly`, a classic ZEO server with
/// `classicServer`, and expert mode stays off.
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
    let editor = loupe.editor()?;
    if !editor.expert() {
        return Err(Failure::NotExpert);
    }
    if description.trim().is_empty() {
        return Err(Failure::EmptyDescription);
    }
    drop(editor);
    // Build and check the draft before a folder opens for writes.
    let (draft, upload) = with_editor(&loupe, move |editor| {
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
    let committed = match open_for_writes(&loupe).await {
        Ok(()) => {
            with_editor(&loupe, move |editor| {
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
        reopen_for_writes(folder, WRITER_WAIT, Folder::into_writer, |path| {
            Folder::open(path)
        })
    })
    .await
    .map_err(Failure::other)?;
    if let Some(folder) = folder {
        let mut guard = loupe.open();
        // Another open came during the wait. It wins, and the folder
        // closes.
        if guard.is_none() {
            *guard = Some(Open {
                opened: Opened::Folder(folder),
                as_of,
                stop: Arc::new(AtomicBool::new(false)),
                closed: Arc::new(AtomicBool::new(false)),
                number,
            });
        }
    }
    outcome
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
    use zoe_core::{Store, ZoeError};
    use zoe_loupe::Error;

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
}
