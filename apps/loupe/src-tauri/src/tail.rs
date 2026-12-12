//! The live tail and the writes-on-GET report.
//!
//! A connect with an admin address starts the tail of the storage: the
//! `Tail` of `zoe-loupe` reads the feed of the admin port after the last
//! tid of the connect, on a thread of its own. The tail belongs to the
//! open source, and the close of the source stops it. A thread sends the
//! event `tail-changed` with the state of the tail after each change, at
//! most once in `EVENT_INTERVAL`. The window then reads the new commits
//! with `tail_since`.
//!
//! The report of a range of tids (`writes_on_get`) is a background job of
//! the open source: a folder or a server. `tail_report` gives the report of
//! the commits of the tail, from the messages of the feed.
//!
//! The filter of a path of the tail reads the objects that the path
//! reaches with `path_reach`, a background job too.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use serde::Serialize;
use tauri::{AppHandle, Emitter, State};
use zoe_core::Tid;
use zoe_loupe::{PathReach, Requests, Tail, TailCommit, TailState, TailStatus, WritesOnGet};

use crate::failure::Failure;
use crate::{Loupe, Open, Opened, run_job_on};

/// The event of a change of the tail.
const CHANGED_EVENT: &str = "tail-changed";

/// The shortest time between two `tail-changed` events.
const EVENT_INTERVAL: Duration = Duration::from_millis(100);

/// The longest wait of the thread of the events for a change.
const EVENT_WAIT: Duration = Duration::from_secs(60);

/// The payload of a `tail-changed` event.
#[derive(Clone, Serialize)]
struct Changed {
    /// The number of the open of the tail.
    number: u64,
    state: TailState,
}

/// The commits of the tail after a number, as `tail_since` gives them.
#[derive(Serialize)]
pub(crate) struct TailPage {
    /// The number of the open of the tail. Another number is another tail.
    number: u64,
    state: TailState,
    /// The commits after the number of the call, oldest first.
    commits: Vec<TailCommit>,
}

impl Open {
    /// Return the tail of the open source, if any.
    fn tail(&self) -> Option<Arc<Tail>> {
        match &self.opened {
            Opened::Server { tail, .. } => tail.clone(),
            Opened::Folder(_) => None,
        }
    }

    /// Return the source as a source of request methods.
    fn requests(&self) -> Arc<dyn Requests> {
        match &self.opened {
            Opened::Folder(folder) => Arc::clone(folder) as Arc<dyn Requests>,
            Opened::Server { server, .. } => Arc::clone(server) as Arc<dyn Requests>,
        }
    }
}

impl Loupe {
    /// Return the tail of the open source and the number of its open. A
    /// source without a tail fails with `noTail`.
    fn tail(&self) -> Result<(Arc<Tail>, u64), Failure> {
        match &*self.open() {
            Some(open) => match open.tail() {
                Some(tail) => Ok((tail, open.number)),
                None => Err(Failure::NoTail),
            },
            None => Err(Failure::NotOpen),
        }
    }

    /// Return the open source as a source of request methods, and the stop
    /// flag of its jobs.
    fn requests(&self) -> Result<(Arc<dyn Requests>, Arc<AtomicBool>), Failure> {
        match &*self.open() {
            Some(open) => Ok((open.requests(), Arc::clone(&open.stop))),
            None => Err(Failure::NotOpen),
        }
    }
}

/// Start the tail of the storage `storage` at the admin address `admin`,
/// after the tid `after`, for the open `number`. Start the thread of its
/// events.
pub(crate) fn start(
    app: AppHandle,
    admin: &str,
    storage: &str,
    after: Tid,
    number: u64,
) -> Result<Arc<Tail>, Failure> {
    let tail = Arc::new(Tail::start(admin, storage, after)?);
    let watched = Arc::clone(&tail);
    std::thread::Builder::new()
        .name("loupe-tail-events".to_owned())
        .spawn(move || send_changes(&app, &watched, number))
        .map_err(Failure::other)?;
    Ok(tail)
}

/// Send a `tail-changed` event after each change of `tail`, at most once
/// in `EVENT_INTERVAL`, until the tail stops.
fn send_changes(app: &AppHandle, tail: &Tail, number: u64) {
    let mut sent = None;
    loop {
        let state = tail.state();
        if sent != Some(state.version) {
            sent = Some(state.version);
            let stopped = state.status == TailStatus::Stopped;
            // A window that does not listen loses nothing.
            let _ = app.emit(CHANGED_EVENT, Changed { number, state });
            if stopped {
                return;
            }
            let next = Instant::now() + EVENT_INTERVAL;
            std::thread::sleep(next.saturating_duration_since(Instant::now()));
        }
        if let Some(version) = sent {
            tail.wait(version, EVENT_WAIT);
        }
    }
}

/// Return the state of the tail and its commits after the number `seq`,
/// oldest first. A source without a tail fails with `noTail`.
#[tauri::command]
pub(crate) async fn tail_since(loupe: State<'_, Loupe>, seq: u64) -> Result<TailPage, Failure> {
    let (tail, number) = loupe.tail()?;
    Ok(TailPage {
        number,
        state: tail.state(),
        commits: tail.since(seq),
    })
}

/// Pause the tail: it closes its stream and takes no new commit. Return
/// its state.
#[tauri::command]
pub(crate) async fn tail_pause(loupe: State<'_, Loupe>) -> Result<TailState, Failure> {
    let (tail, _) = loupe.tail()?;
    tail.pause();
    Ok(tail.state())
}

/// Resume the tail: it reads the feed again after its last tid. Return
/// its state.
#[tauri::command]
pub(crate) async fn tail_resume(loupe: State<'_, Loupe>) -> Result<TailState, Failure> {
    let (tail, _) = loupe.tail()?;
    tail.resume();
    Ok(tail.state())
}

/// Return the writes on GET of the commits of the tail since its start.
#[tauri::command]
pub(crate) async fn tail_report(loupe: State<'_, Loupe>) -> Result<WritesOnGet, Failure> {
    let (tail, _) = loupe.tail()?;
    Ok(tail.report())
}

/// Return the writes on GET of the transactions from `from` to `to`, both
/// included, tids in ZODB form. `from` is `0x00` when it is null, and `to`
/// the last transaction when it is null. A background job, `writesOnGet`.
#[tauri::command]
pub(crate) async fn writes_on_get(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    from: Option<String>,
    to: Option<String>,
) -> Result<WritesOnGet, Failure> {
    let from = from.as_deref().map(zoe_loupe::parse_tid).transpose()?;
    let to = to.as_deref().map(zoe_loupe::parse_tid).transpose()?;
    let (source, stop) = loupe.requests()?;
    run_job_on(app, source, stop, "writesOnGet", move |source, progress| {
        let to = match to {
            Some(to) => to,
            None => source.last_transaction()?,
        };
        source.writes_on_get_with(from.unwrap_or(Tid::ZERO), to, progress)
    })
    .await
}

/// Return the objects that the Plone path `path` reaches as of the last
/// transaction, for the filter of the tail. A background job,
/// `pathReach`.
#[tauri::command]
pub(crate) async fn path_reach(
    app: AppHandle,
    loupe: State<'_, Loupe>,
    path: String,
) -> Result<PathReach, Failure> {
    let (source, stop) = loupe.job_source()?;
    run_job_on(app, source, stop, "pathReach", move |source, progress| {
        source.path_reach(&path, progress)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_event_holds_the_number_of_the_open_and_the_state() {
        let tail = Tail::start("127.0.0.1:1", "1", Tid(7)).unwrap();
        tail.stop();
        let event = Changed {
            number: 3,
            state: tail.state(),
        };
        let json = serde_json::to_value(event).unwrap();
        assert_eq!(json["number"], 3);
        assert_eq!(json["state"]["status"], "stopped");
        assert_eq!(json["state"]["after"], "0x07");
    }
}
