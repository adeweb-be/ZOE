//! The inbound references of an object, from the reverse-reference index
//! of the open folder.
//!
//! `open_folder` starts a background job that opens the index: it reads
//! `loupe-index` in the store folder, brings it to the last transaction,
//! or builds it, and writes it back. For an encrypted store, the job
//! builds the index in memory at each open and writes no file (ADR 0065,
//! D8): `ReverseIndex::open` does it. The job runs in a thread of the
//! blocking pool. It sends its progress as `job-progress` events with the
//! job `index`, and the event `index-state` when it ends. While it runs,
//! `inbound` gives `building` and no list, so a list is whole or absent.
//! When the folder closes, the job stops at its next step and writes
//! nothing.
//!
//! The index is of the last transaction, whatever the "as of" switch
//! holds.
//!
//! The index needs a store folder. On a server, `inbound` fails with
//! `notOnServer`.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager, State};
use zoe_loupe::{Folder, INDEX_DIR, ReverseIndex};

use crate::failure::Failure;
use crate::{JobProgress, Loupe, PROGRESS_EVENT, PROGRESS_INTERVAL};

/// The event that tells the window that the index job of the open folder
/// ended.
const STATE_EVENT: &str = "index-state";

/// The index of the open folder, as the window sees it.
#[derive(Default)]
enum Inbound {
    /// The job opens the index.
    #[default]
    Building,
    /// The index is open.
    Ready(Arc<ReverseIndex>),
    /// The job failed.
    Failed(Failure),
}

/// The state of the index: the number of the open that it belongs to,
/// and the index.
#[derive(Default)]
struct Current {
    open: u64,
    inbound: Inbound,
}

/// The index of the open folder.
#[derive(Default)]
pub(crate) struct Indexes {
    current: Mutex<Current>,
}

impl Indexes {
    fn current(&self) -> MutexGuard<'_, Current> {
        self.current.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Forget the index of the folder that was open. Return the number of
    /// the new open. The job of an earlier open ends without a change.
    pub(crate) fn begin(&self) -> u64 {
        let mut current = self.current();
        current.open += 1;
        current.inbound = Inbound::Building;
        current.open
    }

    /// Keep the outcome of the job of the open `open`, unless a newer
    /// open began.
    fn end(&self, open: u64, outcome: zoe_loupe::Result<ReverseIndex>) {
        let mut current = self.current();
        if current.open == open {
            current.inbound = match outcome {
                Ok(index) => Inbound::Ready(Arc::new(index)),
                Err(error) => Inbound::Failed(error.into()),
            };
        }
    }

    /// Return the index of the open folder, when its job has opened it.
    /// A delete checks that it is at the last tid.
    pub(crate) fn ready(&self) -> Option<Arc<ReverseIndex>> {
        match &self.current().inbound {
            Inbound::Ready(index) => Some(Arc::clone(index)),
            _ => None,
        }
    }
}

/// The inbound references of an object, or why the window has none.
#[derive(Debug, Serialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub(crate) enum InboundReply {
    /// The job opens the index.
    Building,
    /// The objects whose current record refers to the object, at the tid
    /// of the index. Oids and the tid are in ZODB form.
    Ready { tid: String, sources: Vec<String> },
    /// The job failed.
    Failed { failure: Failure },
}

/// Start the index job of the open `open` on `folder`, the store folder
/// `path`. The job stops at its next step when `stop` is set.
pub(crate) fn start(
    app: &AppHandle,
    open: u64,
    folder: Arc<Folder>,
    stop: Arc<AtomicBool>,
    path: &str,
) {
    let app = app.clone();
    let dir = Path::new(path).join(INDEX_DIR);
    tauri::async_runtime::spawn_blocking(move || {
        let mut last: Option<Instant> = None;
        let outcome = ReverseIndex::open(&folder, &dir, |progress| {
            if stop.load(Ordering::Relaxed) {
                return std::ops::ControlFlow::Break(());
            }
            let now = Instant::now();
            if last.is_none_or(|last| now - last >= PROGRESS_INTERVAL) {
                last = Some(now);
                let event = JobProgress {
                    job: "index",
                    walk: progress.walk,
                    done: progress.done,
                };
                // A window that does not listen loses nothing.
                let _ = app.emit(PROGRESS_EVENT, event);
            }
            std::ops::ControlFlow::Continue(())
        })
        .map(|(index, _)| index);
        // A close waits until the job drops the folder.
        drop(folder);
        app.state::<Indexes>().end(open, outcome);
        let _ = app.emit(STATE_EVENT, ());
    });
}

/// Return the inbound references of the object `oid`, an oid in ZODB
/// form, from the index of the open folder. On a server, fail with
/// `notOnServer`.
#[tauri::command]
pub(crate) async fn inbound(
    loupe: State<'_, Loupe>,
    indexes: State<'_, Indexes>,
    oid: String,
) -> Result<InboundReply, Failure> {
    let oid = zoe_loupe::parse_oid(&oid)?;
    loupe.folder()?;
    Ok(reply(&indexes.current().inbound, oid))
}

/// Return the reply of `inbound` for `oid`.
fn reply(inbound: &Inbound, oid: zoe_core::Oid) -> InboundReply {
    match inbound {
        Inbound::Building => InboundReply::Building,
        Inbound::Ready(index) => InboundReply::Ready {
            tid: zoe_loupe::tid_repr(index.tid()),
            sources: index
                .inbound(oid)
                .into_iter()
                .map(zoe_loupe::oid_repr)
                .collect(),
        },
        Inbound::Failed(failure) => InboundReply::Failed {
            failure: failure.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use zoe_core::Oid;

    use super::*;

    #[test]
    fn a_reply_is_a_state_with_its_values() {
        let reply = |inbound: &Inbound| serde_json::to_value(reply(inbound, Oid(1))).unwrap();
        assert_eq!(
            reply(&Inbound::Building),
            serde_json::json!({"state": "building"})
        );
        assert_eq!(
            reply(&Inbound::Failed(Failure::Stopped)),
            serde_json::json!({"state": "failed", "failure": {"kind": "stopped"}})
        );
    }

    #[test]
    fn a_ready_reply_gives_the_tid_of_the_index_and_the_sources() {
        let dir = std::env::temp_dir().join(format!("loupe-inbound-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = zoe_core::Store::open(&dir).unwrap();
            let mut txn = store
                .tpc_begin_restore(zoe_core::Tid(0x10), b"", b"", b"")
                .unwrap();
            // A record of the class `m.C` whose state is a tuple of one
            // reference to 1.
            let record = [
                &b"\x80\x03cm\nC\n.\x80\x03(C\x08"[..],
                &1u64.to_be_bytes(),
                b"cm\nC\n\x86Qt.",
            ]
            .concat();
            txn.restore(Oid(0), Some(&record)).unwrap();
            txn.vote().unwrap();
            txn.finish().unwrap();
        }
        let folder = Folder::open(&dir).unwrap();
        let (index, _) = ReverseIndex::open(&folder, &dir.join(INDEX_DIR), |_| {
            std::ops::ControlFlow::Continue(())
        })
        .unwrap();
        assert_eq!(
            serde_json::to_value(reply(&Inbound::Ready(Arc::new(index)), Oid(1))).unwrap(),
            serde_json::json!({"state": "ready", "tid": "0x10", "sources": ["0x00"]})
        );
        drop(folder);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_job_of_an_earlier_open_changes_nothing() {
        let indexes = Indexes::default();
        let first = indexes.begin();
        let second = indexes.begin();
        indexes.end(first, Err(zoe_loupe::Error::Stopped));
        assert!(matches!(indexes.current().inbound, Inbound::Building));
        indexes.end(second, Err(zoe_loupe::Error::Stopped));
        assert!(matches!(
            indexes.current().inbound,
            Inbound::Failed(Failure::Stopped)
        ));
    }
}
