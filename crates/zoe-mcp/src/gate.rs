//! The gate of the blocking work: the tools, the prompts and the reads of
//! the tail.
//!
//! The reads of a source are synchronous, so the work runs on the blocking
//! pool of tokio. In `zoe serve`, the ZEO port uses the same pool for the
//! thread of each transaction, the calls of its own lane and the read
//! pool. So this work holds at most `CALLS` threads of the pool, whatever
//! the number of sessions, connections and requests. The read of the
//! registered catalogs for the list of the tools of a session takes no
//! place (`Shared::session_tools`).
//!
//! A call takes a place before it starts its thread, and moves the place
//! into the work. A call that finds no free place waits for one on the
//! async side, so it holds no thread while it waits. The place goes back
//! when the work ends, or when the runtime drops the work before it
//! starts. The places go in the order of the calls.
//!
//! [`Gate::stop`] refuses each later call and each call that waits for a
//! place. [`Gate::wait`] waits until no work runs.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The most tools, prompts and reads of the tail that run at once, for all
/// the sessions of one server together.
pub const CALLS: usize = 4;

/// Why a call did not give the result of its work.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Refused {
    /// The server stops: the call did not start.
    #[error("the MCP server stops")]
    Stopped,
    /// The work panicked.
    #[error("{0}")]
    Panicked(String),
}

/// The places of the blocking work of a server.
pub(crate) struct Gate {
    /// One permit for each place. The stop closes it.
    places: Arc<Semaphore>,
    /// The number of works that hold a place.
    running: Mutex<usize>,
    /// Signals the end of the last work that runs.
    ended: Condvar,
}

impl Gate {
    /// Return a gate with `calls` places.
    pub(crate) fn new(calls: usize) -> Arc<Self> {
        Arc::new(Self {
            places: Arc::new(Semaphore::new(calls)),
            running: Mutex::new(0),
            ended: Condvar::new(),
        })
    }

    /// Run `work` on the blocking pool when a place is free. Return its
    /// result.
    pub(crate) async fn run<T, F>(self: &Arc<Self>, work: F) -> Result<T, Refused>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let place = Arc::clone(&self.places)
            .acquire_owned()
            .await
            .map_err(|_| Refused::Stopped)?;
        let running = Running::start(self, place)?;
        tokio::task::spawn_blocking(move || {
            let _running = running;
            work()
        })
        .await
        .map_err(|error| Refused::Panicked(error.to_string()))
    }

    /// Refuse each later call, and each call that waits for a place. The
    /// works that run go on.
    pub(crate) fn stop(&self) {
        // Under the count, so that no call starts after `wait` reads it.
        let _running = self.running();
        self.places.close();
    }

    /// Wait until no work runs, at most until `deadline`. Return false when
    /// a work still runs then.
    pub(crate) fn wait(&self, deadline: Instant) -> bool {
        let mut running = self.running();
        while *running > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            running = self
                .ended
                .wait_timeout(running, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }

    /// Return the count of the works that run.
    fn running(&self) -> MutexGuard<'_, usize> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A work that holds a place. Its drop gives the place back.
struct Running {
    gate: Arc<Gate>,
    _place: OwnedSemaphorePermit,
}

impl Running {
    /// Count a work of `gate` that holds `place`. Refuse it when the gate
    /// stopped.
    fn start(gate: &Arc<Gate>, place: OwnedSemaphorePermit) -> Result<Self, Refused> {
        let mut running = gate.running();
        if gate.places.is_closed() {
            return Err(Refused::Stopped);
        }
        *running += 1;
        Ok(Self {
            gate: Arc::clone(gate),
            _place: place,
        })
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let mut running = self.gate.running();
        *running -= 1;
        if *running == 0 {
            self.gate.ended.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    /// A runtime with several threads, as the runtime of a server.
    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn the_gate_runs_at_most_its_places_at_once() {
        let rt = runtime();
        let gate = Gate::new(CALLS);
        let now = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let ran = rt.block_on(async {
            let mut calls = Vec::new();
            for _ in 0..64 {
                let (gate, now, most) = (Arc::clone(&gate), Arc::clone(&now), Arc::clone(&most));
                calls.push(tokio::spawn(async move {
                    gate.run(move || {
                        let at_once = now.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(at_once, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(5));
                        now.fetch_sub(1, Ordering::SeqCst);
                    })
                    .await
                }));
            }
            let mut ran = 0;
            for call in calls {
                call.await.unwrap().unwrap();
                ran += 1;
            }
            ran
        });
        assert_eq!(ran, 64);
        let most = most.load(Ordering::SeqCst);
        assert!((1..=CALLS).contains(&most), "{most} works ran at once");
        assert!(gate.wait(Instant::now()));
    }

    #[test]
    fn a_panic_of_the_work_is_an_error_and_gives_the_place_back() {
        let rt = runtime();
        let gate = Gate::new(1);
        let result: Result<(), _> = rt.block_on(gate.run(|| panic!("a test panic")));
        assert!(matches!(result, Err(Refused::Panicked(_))), "{result:?}");
        assert_eq!(rt.block_on(gate.run(|| 7)).unwrap(), 7);
    }

    #[test]
    fn a_stop_refuses_the_calls_that_wait_and_wait_sees_the_work_that_runs() {
        let rt = runtime();
        let gate = Gate::new(1);
        let (started, running) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let first = rt.spawn({
            let gate = Arc::clone(&gate);
            async move {
                gate.run(move || {
                    started.send(()).unwrap();
                    released.recv().unwrap();
                })
                .await
            }
        });
        running.recv_timeout(Duration::from_secs(10)).unwrap();
        // The second call waits for the place of the first.
        let second = rt.spawn({
            let gate = Arc::clone(&gate);
            async move { gate.run(|| ()).await }
        });
        gate.stop();
        let refused = rt.block_on(second).unwrap();
        assert!(matches!(refused, Err(Refused::Stopped)), "{refused:?}");
        let later = rt.block_on(gate.run(|| ()));
        assert!(matches!(later, Err(Refused::Stopped)), "{later:?}");
        // The first work still runs.
        assert!(!gate.wait(Instant::now() + Duration::from_millis(50)));
        release.send(()).unwrap();
        assert!(gate.wait(Instant::now() + Duration::from_secs(10)));
        rt.block_on(first).unwrap().unwrap();
    }
}
