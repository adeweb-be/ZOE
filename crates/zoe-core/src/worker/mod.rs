//! A thread that follows the commits of a store, for the crates that use
//! the core. The store itself does not use this module.
//!
//! A `Worker` is the thread, and its user gives the `Work`. The thread runs
//! a pass at each commit and at least each `TICK`, and the pass tells when
//! the next one is due. A `Signal` holds the mutex and the condition
//! variable of the thread, and no method of it runs code of the user while
//! it holds the mutex. The state of the user has a mutex of its own. So no
//! wait takes a mutex that its thread holds.

mod retry;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub use retry::Retry;

/// The longest time between two passes, except after a panic.
const TICK: Duration = Duration::from_secs(1);

/// When the next pass starts.
#[derive(Clone, Copy, Debug)]
pub enum Next {
    /// At the next commit or wake, or after `TICK`.
    Commit,
    /// As `Commit`, but not later than this time.
    By(Instant),
    /// Never: the thread ends.
    End,
}

/// The work of a thread.
pub trait Work: Send + 'static {
    /// One pass, up to `target`, the last published tid.
    fn pass(&mut self, target: u64) -> Next;

    /// The last work of the thread, after a stop or `Next::End`.
    fn last(&mut self) {}

    /// The pass or the last work panicked, `took` after its start. When
    /// this records a failure in `pause`, the next pass waits for the end of
    /// that wait. No commit ends it, and a stop does.
    fn panicked(&mut self, pause: &mut Retry, took: Duration);
}

struct Inner {
    /// The last published tid.
    target: u64,
    /// True when a commit or a wake came since the start of the last pass.
    dirty: bool,
    /// The count of the calls of `publish`.
    published: u64,
}

struct Shared {
    inner: Mutex<Inner>,
    changed: Condvar,
    /// It changes under the mutex, so a wait does not miss it.
    stop: Arc<AtomicBool>,
}

/// The signals between a thread, its user and the callers that wait for it.
#[derive(Clone)]
pub struct Signal(Arc<Shared>);

impl Signal {
    /// The signals of a thread that did not start. The store published each
    /// commit up to `target`. The first pass is due at once.
    pub fn new(target: u64) -> Signal {
        Signal(Arc::new(Shared {
            inner: Mutex::new(Inner {
                target,
                dirty: true,
                published: 0,
            }),
            changed: Condvar::new(),
            stop: Arc::default(),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        crate::lock(&self.0.inner)
    }

    fn change(&self, change: impl FnOnce(&mut Inner)) {
        change(&mut self.lock());
        self.0.changed.notify_all();
    }

    /// Hand the commit `tid` to the thread, after its publication. It never
    /// waits for a pass.
    pub fn committed(&self, tid: u64) {
        self.change(|i| (i.target, i.dirty) = (i.target.max(tid), true));
    }

    /// Ask for a pass with no commit.
    pub fn wake(&self) {
        self.change(|i| i.dirty = true);
    }

    /// Tell the callers of `wait` that the state of the user changed. The
    /// thread does it after each pass.
    pub fn publish(&self) {
        self.change(|i| i.published += 1);
    }

    /// Call `test` now and after each publication, until it gives a value
    /// or `deadline` passes.
    pub fn wait<T>(&self, deadline: Instant, mut test: impl FnMut() -> Option<T>) -> Option<T> {
        loop {
            // The count comes before the test: a publication during the
            // test gives another test.
            let seen = self.lock().published;
            let found = test();
            let rest = deadline.saturating_duration_since(Instant::now());
            if found.is_some() || rest.is_zero() {
                return found;
            }
            let same = |i: &mut Inner| i.published == seen;
            drop(self.0.changed.wait_timeout_while(self.lock(), rest, same));
        }
    }

    /// The last published tid. During a pass, it can be after the target of
    /// the pass.
    pub fn target(&self) -> u64 {
        self.lock().target
    }

    /// The flag that a stop and the end of the thread set, for the work that
    /// a pass waits for or starts.
    pub fn stop_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.0.stop)
    }

    /// Tell if a stop came, or if a pass gave `Next::End`.
    pub fn stopping(&self) -> bool {
        self.0.stop.load(Ordering::Relaxed)
    }

    fn stop(&self) {
        self.change(|_| self.0.stop.store(true, Ordering::Relaxed));
    }

    /// Wait until the pass `next` is due, or until the end of `pause`.
    /// Return its target, or `None` when the thread ends.
    fn due(&self, next: Next, pause: Duration) -> Option<u64> {
        let paused = !pause.is_zero();
        let timeout = match next {
            _ if paused => pause,
            Next::Commit => TICK,
            Next::By(at) => TICK.min(at.saturating_duration_since(Instant::now())),
            Next::End => return None,
        };
        let early = |i: &mut Inner| !self.stopping() && (paused || !i.dirty);
        let wait = self
            .0
            .changed
            .wait_timeout_while(self.lock(), timeout, early);
        let (mut inner, _) = wait.unwrap_or_else(PoisonError::into_inner);
        inner.dirty = false;
        (!self.stopping()).then_some(inner.target)
    }
}

/// A thread that runs a `Work`. Its drop stops the thread and does not wait
/// for it.
pub struct Worker {
    signal: Signal,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Worker {
    /// Start the thread `name`, which `signal` wakes. `None` when the system
    /// gives no thread.
    pub fn start(name: &str, signal: &Signal, work: impl Work) -> Option<Worker> {
        let wakes = signal.clone();
        let thread = thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || run(&wakes, work))
            .ok()?;
        Some(Worker {
            signal: signal.clone(),
            thread: Mutex::new(Some(thread)),
        })
    }

    /// Tell the thread to stop, and do not wait for it. The pass that runs
    /// ends first.
    pub fn signal_stop(&self) {
        self.signal.stop();
    }

    /// Stop the thread and wait for it.
    pub fn stop(&self) {
        self.signal_stop();
        let thread = crate::lock(&self.thread).take();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.signal_stop();
    }
}

fn run(signal: &Signal, mut work: impl Work) {
    let mut pause = Retry::default();
    let mut next = Next::Commit;
    loop {
        let target = signal.due(next, pause.rest(Instant::now()));
        if target.is_none() {
            // The last work can wait for the work that a pass started.
            signal.stop();
        }
        let started = Instant::now();
        match catch_unwind(AssertUnwindSafe(|| match target {
            Some(target) => work.pass(target),
            None => {
                work.last();
                Next::End
            }
        })) {
            Ok(due) => (next, pause) = (due, Retry::default()),
            Err(_) => {
                next = Next::Commit;
                work.panicked(&mut pause, started.elapsed());
            }
        }
        signal.publish();
        if target.is_none() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;
    use std::sync::mpsc::{self, Receiver, Sender};

    use super::*;

    /// The longest wait of a test for a thread.
    const WAIT: Duration = Duration::from_secs(60);

    /// The rounds of a test that must not wait for a tick in each round, and
    /// the bound of their time. With one tick in each round, they take
    /// twice that time.
    const ROUNDS: u64 = 20;
    const BOUND: Duration = Duration::from_secs(10);

    /// What the thread of a test does.
    #[derive(Debug, PartialEq)]
    enum Told {
        Pass(u64),
        Last,
        Panicked,
    }

    struct Passes<P> {
        pass: P,
        /// The time of the failures that a panic gives to the pause. `None`
        /// gives no pause.
        took: Option<Duration>,
        tells: Sender<Told>,
    }

    impl<P: FnMut(u64) -> Next + Send + 'static> Work for Passes<P> {
        fn pass(&mut self, target: u64) -> Next {
            let _ = self.tells.send(Told::Pass(target));
            (self.pass)(target)
        }

        fn last(&mut self) {
            let _ = self.tells.send(Told::Last);
        }

        fn panicked(&mut self, pause: &mut Retry, _: Duration) {
            if let Some(took) = self.took {
                pause.fail(Instant::now(), took);
            }
            let _ = self.tells.send(Told::Panicked);
        }
    }

    fn start(
        signal: &Signal,
        took: Option<Duration>,
        pass: impl FnMut(u64) -> Next + Send + 'static,
    ) -> (Worker, Receiver<Told>) {
        let (tells, told) = mpsc::channel();
        let work = Passes { pass, took, tells };
        (Worker::start("test", signal, work).unwrap(), told)
    }

    fn next(told: &Receiver<Told>) -> Told {
        told.recv_timeout(WAIT).expect("the thread runs")
    }

    /// Wait for `what`, and pass over what a tick does before it.
    fn until(told: &Receiver<Told>, what: &Told) {
        while next(told) != *what {}
    }

    /// Check that the thread does its last work and ends.
    fn ends(told: &Receiver<Told>) {
        until(told, &Told::Last);
        let after = told.recv_timeout(WAIT);
        assert_eq!(after, Err(mpsc::RecvTimeoutError::Disconnected));
    }

    #[test]
    fn a_commit_or_a_wake_starts_a_pass() {
        let signal = Signal::new(0);
        let (_worker, told) = start(&signal, None, |_| Next::Commit);
        assert_eq!(next(&told), Told::Pass(0), "the first pass is due at once");
        let started = Instant::now();
        for tid in 1..=ROUNDS {
            signal.committed(tid);
            until(&told, &Told::Pass(tid));
        }
        assert!(started.elapsed() < BOUND, "a commit does not wait");
        let started = Instant::now();
        // An older tid does not lower the target.
        signal.committed(1);
        for _ in 0..ROUNDS {
            signal.wake();
            assert_eq!(next(&told), Told::Pass(ROUNDS));
        }
        assert!(started.elapsed() < BOUND, "a wake does not wait");
    }

    #[test]
    fn a_tick_starts_a_pass_without_a_commit() {
        // The tick comes before the time that the pass gives.
        for due in [Next::Commit, Next::By(Instant::now() + 10 * WAIT)] {
            let (_worker, told) = start(&Signal::new(7), None, move |_| due);
            for _ in 0..3 {
                assert_eq!(next(&told), Told::Pass(7));
            }
        }
    }

    #[test]
    fn a_pass_gives_the_time_of_the_next_one() {
        let started = Instant::now();
        let (_worker, told) = start(&Signal::new(0), None, |_| Next::By(Instant::now()));
        for _ in 0..ROUNDS {
            assert_eq!(next(&told), Told::Pass(0));
        }
        assert!(
            started.elapsed() < BOUND,
            "a time that passed does not wait"
        );

        const REST: Duration = Duration::from_millis(100);
        let started = Instant::now();
        let (_worker, told) = start(&Signal::new(0), None, |_| Next::By(Instant::now() + REST));
        for pass in 0..4 {
            assert_eq!(next(&told), Told::Pass(0));
            assert!(started.elapsed() >= REST * pass, "the pass {pass}");
        }
    }

    #[test]
    fn a_commit_during_a_pass_starts_another_pass() {
        let signal = Signal::new(0);
        let commits = signal.clone();
        let started = Instant::now();
        let (_worker, told) = start(&signal, None, move |target| {
            if target < ROUNDS {
                commits.committed(target + 1);
            }
            Next::Commit
        });
        until(&told, &Told::Pass(ROUNDS));
        assert!(started.elapsed() < BOUND);
    }

    #[test]
    fn a_stop_ends_each_wait() {
        let started = Instant::now();
        for round in 0..ROUNDS {
            let by = Next::By(Instant::now() + WAIT);
            let due = if round % 2 == 0 { Next::Commit } else { by };
            let signal = Signal::new(0);
            let (worker, told) = start(&signal, None, move |_| due);
            assert_eq!(next(&told), Told::Pass(0));
            assert!(!signal.stopping());
            worker.stop();
            assert!(signal.stopping() && signal.stop_flag().load(Ordering::Relaxed));
            ends(&told);
            worker.stop();
        }
        assert!(started.elapsed() < BOUND);

        // A pause of 400 seconds.
        let started = Instant::now();
        let took = Some(Duration::from_secs(100));
        let (worker, told) = start(&Signal::new(0), took, |_| panic!("a panic of the test"));
        assert_eq!(next(&told), Told::Pass(0));
        assert_eq!(next(&told), Told::Panicked);
        worker.stop();
        assert_eq!(next(&told), Told::Last);
        assert!(started.elapsed() < WAIT);
    }

    #[test]
    fn a_pass_ends_the_thread() {
        let (worker, told) = start(&Signal::new(0), None, |_| Next::End);
        assert_eq!(next(&told), Told::Pass(0));
        ends(&told);
        worker.stop();
    }

    #[test]
    fn the_last_work_after_the_end_sees_the_stop_flag() {
        let signal = Signal::new(0);
        let (_worker, told) = start(&signal, None, |_| Next::End);
        until(&told, &Told::Last);
        assert!(signal.stopping());
    }

    #[test]
    fn the_drop_of_the_worker_does_not_wait_for_the_thread() {
        let (open, gate) = mpsc::channel();
        let (worker, told) = start(&Signal::new(0), None, move |_| {
            let _ = gate.recv_timeout(WAIT);
            Next::Commit
        });
        assert_eq!(next(&told), Told::Pass(0));
        drop(worker);
        open.send(()).expect("the pass still runs");
        ends(&told);
    }

    #[test]
    fn a_pass_that_panicked_runs_again_after_its_pause() {
        let signal = Signal::new(0);
        let started = Instant::now();
        let mut panics = true;
        let (_worker, told) = start(&signal, Some(Duration::ZERO), move |_| {
            assert!(!std::mem::take(&mut panics), "a panic of the test");
            Next::Commit
        });
        assert_eq!(next(&told), Told::Pass(0));
        assert_eq!(next(&told), Told::Panicked);
        // The commit does not end the pause of one second.
        signal.committed(1);
        assert_eq!(next(&told), Told::Pass(1));
        assert!(started.elapsed() >= Duration::from_secs(1));

        // Without a pause, a commit starts the next pass.
        let signal = Signal::new(0);
        let started = Instant::now();
        let (_worker, told) = start(&signal, None, |_| panic!("a panic of the test"));
        for tid in 1..=ROUNDS {
            signal.committed(tid);
            until(&told, &Told::Pass(tid));
            assert_eq!(next(&told), Told::Panicked);
        }
        assert!(started.elapsed() < BOUND);
    }

    #[test]
    fn a_waiter_sees_the_state_that_a_pass_published() {
        let signal = Signal::new(0);
        let state = Arc::new(AtomicU64::new(0));
        let writes = Arc::clone(&state);
        let (_worker, _told) = start(&signal, None, move |target| {
            writes.store(target, Ordering::Relaxed);
            Next::Commit
        });
        let started = Instant::now();
        for tid in 1..=ROUNDS {
            signal.committed(tid);
            let seen = signal.wait(Instant::now() + WAIT, || {
                (state.load(Ordering::Relaxed) == tid).then_some(tid)
            });
            assert_eq!(seen, Some(tid));
        }
        assert!(started.elapsed() < BOUND);
        // A wait whose time passed still tests once.
        assert_eq!(signal.wait(Instant::now(), || Some(1)), Some(1));
        let soon = Instant::now() + Duration::from_millis(10);
        assert_eq!(signal.wait(soon, || None::<u64>), None);
        assert!(Instant::now() >= soon);
    }
}
