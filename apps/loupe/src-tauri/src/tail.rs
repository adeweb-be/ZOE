//! The live tail and the writes-on-GET report.
//!
//! A connect with an admin address starts the tail of the storage: the
//! `Tail` of `zoe-loupe` reads the feed of the admin port after the last
//! tid of the connect, on a thread of its own. The tail lives beside the
//! open source. A connect to the same admin address and storage keeps it,
//! with its number and its commits, when the last tid of the server is at
//! or after the last tid of the tail: so a reconnect after a lost
//! connection, as at a restart of the server, loses no commit, because
//! the tail connects again after its last tid by itself. A server whose
//! last tid is before the last tid of the tail holds another history, as
//! after the restore of a backup, and the connect starts a new tail. The
//! connect reads the last tid of the tail before the last tid of the
//! server, so a commit that the tail gets during the connect keeps the
//! tail. Another connect, a connect without an admin address, an open of a
//! folder and a disconnect stop it. A thread sends the event
//! `tail-changed` with the state of the tail after each change, at most
//! once in `EVENT_INTERVAL`. The window then reads the new commits with
//! `tail_since`.
//!
//! The report of a range of tids (`writes_on_get`) is a background job of
//! the open source: a folder or a server. `tail_report` gives the report of
//! the commits of the tail, from the messages of the feed.
//!
//! The filter of a path of the tail reads the objects that the path
//! reaches with `path_reach`, a background job too.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, MutexGuard};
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

/// The live tail of the window and its number.
pub(crate) struct Following {
    tail: Arc<Tail>,
    /// The number of the tail. Another number is another tail, which the
    /// window reads from its start.
    number: u64,
}

/// A tail that a connect keeps until it reads the last tid of the server:
/// its number, and its last tid before that read.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Kept {
    number: u64,
    last: Tid,
}

impl Following {
    /// Tell if a connect keeps this tail. `kept` is the tail that the
    /// connect kept before it read the last tid `after` of the server. A
    /// server whose last tid is before the last tid of the tail holds
    /// another history.
    fn keeps(&self, kept: Option<Kept>, after: Tid) -> bool {
        kept.is_some_and(|kept| kept.number == self.number && kept.last <= after)
    }
}

/// The payload of a `tail-changed` event.
#[derive(Clone, Serialize)]
struct Changed {
    /// The number of the tail.
    number: u64,
    state: TailState,
}

/// The commits of the tail after a number, as `tail_since` gives them.
#[derive(Serialize)]
pub(crate) struct TailPage {
    /// The number of the tail. Another number is another tail.
    number: u64,
    state: TailState,
    /// The commits after the number of the call, oldest first.
    commits: Vec<TailCommit>,
}

impl Open {
    /// Return the source as a source of request methods.
    fn requests(&self) -> Arc<dyn Requests> {
        match &self.opened {
            Opened::Folder(folder) => Arc::clone(folder) as Arc<dyn Requests>,
            Opened::Server { server, .. } => Arc::clone(server) as Arc<dyn Requests>,
        }
    }
}

impl Loupe {
    fn following(&self) -> MutexGuard<'_, Option<Following>> {
        self.tail.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Return the tail and its number. Without a tail, fail with `noTail`.
    fn tail(&self) -> Result<(Arc<Tail>, u64), Failure> {
        match &*self.following() {
            Some(following) => Ok((Arc::clone(&following.tail), following.number)),
            None => Err(Failure::NoTail),
        }
    }

    /// Stop the tail, if any.
    pub(crate) fn stop_tail(&self) {
        if let Some(following) = self.following().take() {
            following.tail.stop();
        }
    }

    /// Stop the tail unless it follows the storage `storage` at the admin
    /// address `admin`. Return the tail that stays, with its last tid.
    pub(crate) fn keep_tail(&self, admin: Option<&str>, storage: &str) -> Option<Kept> {
        let mut held = self.following();
        let kept = held
            .as_ref()
            .filter(|following| {
                Some(following.tail.admin()) == admin && following.tail.storage() == storage
            })
            .map(|following| Kept {
                number: following.number,
                last: following.tail.state().last,
            });
        if kept.is_none()
            && let Some(following) = held.take()
        {
            following.tail.stop();
        }
        kept
    }

    /// Return the open source as a source of request methods, and the stop
    /// flag of its jobs `name`.
    fn requests(
        &self,
        name: &'static str,
    ) -> Result<(Arc<dyn Requests>, Arc<AtomicBool>), Failure> {
        match &mut *self.open() {
            Some(open) => Ok((open.requests(), open.stops.of(name))),
            None => Err(Failure::NotOpen),
        }
    }
}

/// Follow the storage `storage` at the admin address `admin`, and return
/// the number of the tail. `after` is the last tid of the server, and
/// `kept` the tail that `Loupe::keep_tail` kept before the read of it.
/// Keep that tail when its last tid is at or before `after`: a tail that
/// the server refused then tries again. Otherwise stop the tail, and start
/// a new one after `after`.
pub(crate) fn follow(
    app: AppHandle,
    loupe: &Loupe,
    admin: &str,
    storage: &str,
    after: Tid,
    kept: Option<Kept>,
) -> Result<u64, Failure> {
    let mut held = loupe.following();
    if let Some(following) = held.as_ref()
        && following.keeps(kept, after)
    {
        if following.tail.state().status == TailStatus::Failed {
            following.tail.resume();
        }
        return Ok(following.number);
    }
    if let Some(following) = held.take() {
        following.tail.stop();
    }
    let number = loupe.next_number();
    let tail = start(app, admin, storage, after, number)?;
    *held = Some(Following { tail, number });
    Ok(number)
}

/// Start the tail of the storage `storage` at the admin address `admin`,
/// after the tid `after`, with the number `number`. Start the thread of
/// its events.
fn start(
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
    let (source, stop) = loupe.requests("writesOnGet")?;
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
    let (source, stop) = loupe.job_source("pathReach")?;
    run_job_on(app, source, stop, "pathReach", move |source, progress| {
        source.path_reach(&path, progress)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_event_holds_the_number_of_the_tail_and_the_state() {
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

    #[test]
    fn a_connect_keeps_the_tail_only_for_a_server_at_or_after_its_last_tid() {
        let tail = Arc::new(Tail::start("127.0.0.1:1", "1", Tid(7)).unwrap());
        tail.stop();
        let following = Following { tail, number: 3 };
        let kept = Some(Kept {
            number: 3,
            last: following.tail.state().last,
        });
        assert!(following.keeps(kept, Tid(7)));
        assert!(following.keeps(kept, Tid(9)));
        // A server before the last tid of the tail holds another history.
        assert!(!following.keeps(kept, Tid(6)));
        // A tail that the connect did not keep is another tail.
        assert!(!following.keeps(None, Tid(9)));
        let other = Some(Kept {
            number: 4,
            last: Tid(7),
        });
        assert!(!following.keeps(other, Tid(9)));
    }
}
