//! The executor of a run: it polls the tasks, hands the baton to one
//! thread at a time, and ends the tasks and the threads of a process that
//! stops.
//!
//! **Real mutexes.** The core holds mutexes of the system across some
//! waits: the commit sequencer while a sync runs, and while a direct batch
//! or the apply of a standby waits for the fold. When the driver runs
//! another thread that takes the same mutex, that thread blocks for real
//! and never gives the baton back. `Turns` says which threads may run
//! then.
//!
//! **A pause of a server of a pair.** No task and no thread of its process
//! gets a turn until the pause ends. Its timers fire meanwhile, and the
//! network brings bytes to its connections, as a kernel does for a process
//! that is stopped. A pause starts between two steps only: what a task or a
//! thread does between two waits stays one piece.

use std::collections::BTreeMap;
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use super::choices::Choice;
use super::world::{
    self, Baton, IdSet, Owner, Resume, Shared, Task, TaskWaker, ThreadState, Wait, Why,
};

/// The longest real time that the driver waits for a thread to give the
/// baton back. A thread that takes longer is stuck, and the run fails with
/// the end of its trace.
const BATON_TIMEOUT: Duration = Duration::from_secs(60);

/// The most times that the threads of a process that stops get the baton.
const MAX_ENDS: u32 = 100_000;

/// How the threads of one process take turns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Turns {
    /// Each thread that does not wait can run, also while another one
    /// syncs. The calls of the run must then share no mutex that the core
    /// holds across a wait, as votes and finishes do.
    Any,
    /// While a thread syncs, no other thread of its process runs. While a
    /// thread waits for the fold, only the threads of the store run. So
    /// any call of the core can run beside any other one.
    OneWriter,
}

/// What the driver runs next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Picked {
    Task(u64),
    Thread(u64),
}

/// The threads that can run now, in the order of their ids, and the next
/// time at which another one can run without a wake.
#[derive(Debug, Default, PartialEq, Eq)]
struct Runnable {
    now: Vec<u64>,
    next: Option<Duration>,
}

impl Runnable {
    /// Add the thread `id`, which waits as `wait`.
    fn add(&mut self, id: u64, wait: Wait, now: Duration, permits: &IdSet) {
        let at = match wait {
            Wait::Ready => now,
            Wait::Syncing { until, .. } => until,
            Wait::Parked { waiter, .. } if permits.contains(waiter) => now,
            Wait::Parked { deadline, .. } => deadline,
        };
        if at <= now {
            self.now.push(id);
        } else if at != Duration::MAX {
            self.next = Some(self.next.map_or(at, |next| next.min(at)));
        }
    }
}

/// Tell if the thread waits on a waiter of the core without a deadline: for
/// the fold, or for the end of a thread of the store.
fn waits_for_store(thread: &ThreadState) -> bool {
    let without_end = matches!(
        thread.wait,
        Wait::Parked { waiter, deadline } if waiter != thread.own && deadline == Duration::MAX
    );
    thread.name.is_none() && without_end
}

/// Return the threads of one process that can run, with
/// `Turns::OneWriter`.
fn one_writer(threads: &[(u64, &ThreadState)], now: Duration, permits: &IdSet) -> Runnable {
    let mut runnable = Runnable::default();
    let syncs = |thread: &ThreadState| matches!(thread.wait, Wait::Syncing { .. });
    if let Some((id, thread)) = threads.iter().find(|(_, thread)| syncs(thread)) {
        runnable.add(*id, thread.wait, now, permits);
        return runnable;
    }
    if threads.iter().any(|(_, thread)| waits_for_store(thread)) {
        for (id, thread) in threads {
            if thread.name.is_some() || waits_for_store(thread) {
                runnable.add(*id, thread.wait, now, permits);
            }
        }
        if runnable != Runnable::default() {
            return runnable;
        }
    }
    for (id, thread) in threads {
        runnable.add(*id, thread.wait, now, permits);
    }
    runnable
}

/// The tasks and the threads of a run, as the driver holds them.
pub(super) struct Executor {
    shared: Arc<Shared>,
    turns: Turns,
    tasks: BTreeMap<u64, (Owner, Task)>,
    batons: BTreeMap<u64, Baton>,
    yields: mpsc::Receiver<(u64, Why)>,
}

impl Executor {
    /// Return the executor of the run `shared`, whose threads give the
    /// baton back through `yields`.
    pub(super) fn new(
        shared: &Arc<Shared>,
        yields: mpsc::Receiver<(u64, Why)>,
        turns: Turns,
    ) -> Self {
        Self {
            shared: Arc::clone(shared),
            turns,
            tasks: BTreeMap::new(),
            batons: BTreeMap::new(),
            yields,
        }
    }

    /// Take the tasks and the threads that the last step started.
    pub(super) fn adopt(&mut self) {
        let mut state = self.shared.lock();
        for (id, owner, task) in state.spawned.drain(..) {
            self.tasks.insert(id, (owner, task));
        }
        for (id, baton) in state.new_batons.drain(..) {
            self.batons.insert(id, baton);
        }
    }

    /// Return the threads that can run.
    fn runnable(&self) -> Runnable {
        let state = self.shared.lock();
        let (now, permits) = (state.now, &self.shared.permits);
        let mut runnable = Runnable::default();
        match self.turns {
            Turns::Any => {
                for (id, thread) in &state.threads {
                    runnable.add(*id, thread.wait, now, permits);
                }
            }
            Turns::OneWriter => {
                let mut processes: BTreeMap<u32, Vec<(u64, &ThreadState)>> = BTreeMap::new();
                for (id, thread) in &state.threads {
                    let threads = processes.entry(thread.generation).or_default();
                    threads.push((*id, thread));
                }
                processes.retain(|generation, _| !state.pair.is_paused(*generation));
                for threads in processes.values() {
                    let of_one = one_writer(threads, now, permits);
                    runnable.now.extend(of_one.now);
                    runnable.next = [runnable.next, of_one.next].into_iter().flatten().min();
                }
                runnable.now.sort_unstable();
            }
        }
        runnable
    }

    /// Return one task or one thread that can run, chosen by the seed, or
    /// `None` when nothing can run now.
    pub(super) fn pick(&self) -> Option<Picked> {
        let mut tasks = self.shared.ready.list();
        {
            let state = self.shared.lock();
            tasks.retain(|id| match self.tasks.get(id) {
                Some((Owner::Server(generation), _)) => !state.pair.is_paused(*generation),
                _ => true,
            });
        }
        let threads = self.runnable().now;
        let count = tasks.len() + threads.len();
        if count == 0 {
            return None;
        }
        let mut state = self.shared.lock();
        let pick = state.rng.below(count as u64) as usize;
        let picked = match tasks.get(pick) {
            Some(&task) => Picked::Task(task),
            None => Picked::Thread(threads[pick - tasks.len()]),
        };
        if let Some(choices) = state.rng.choices() {
            choices.note(Choice::Runs {
                now: state.now,
                picked,
                among: count,
            });
        }
        Some(picked)
    }

    pub(super) fn poll(&mut self, id: u64) {
        self.shared.ready.take(id);
        let Some((owner, mut task)) = self.tasks.remove(&id) else {
            return;
        };
        let waker = Waker::from(Arc::new(TaskWaker {
            id,
            shared: Arc::clone(&self.shared),
        }));
        let mut cx = Context::from_waker(&waker);
        if task.as_mut().poll(&mut cx) == Poll::Pending {
            self.tasks.insert(id, (owner, task));
        }
    }

    /// Take the thread `id` out of its wait, and return how it goes on.
    pub(super) fn turn(&self, id: u64) -> Resume {
        let mut state = self.shared.lock();
        let thread = state.threads.get_mut(&id);
        match thread.map(|thread| std::mem::replace(&mut thread.wait, Wait::Ready)) {
            Some(Wait::Syncing { resume, .. }) => resume,
            _ => Resume::Go,
        }
    }

    /// Tell if no thread of the process `generation` syncs or waits for the
    /// fold. Such a thread can hold a mutex of the core, so the driver reads
    /// the store of the process only without one.
    pub(super) fn is_free(&self, generation: u32) -> bool {
        let state = self.shared.lock();
        let mut threads = state.threads.values();
        !threads.any(|thread| {
            thread.generation == generation
                && (matches!(thread.wait, Wait::Syncing { .. }) || waits_for_store(thread))
        })
    }

    /// Hand the baton to `id` with `how`, wait until it gives it back, and
    /// note why.
    pub(super) fn resume(&mut self, id: u64, how: Resume) -> Why {
        let baton = self.batons.get(&id).expect("a thread of the simulation");
        baton
            .resume
            .send(how)
            .expect("the thread waits for the baton");
        let Ok((from, why)) = self.yields.recv_timeout(BATON_TIMEOUT) else {
            panic!(
                "the thread {id} does not give the baton back within {} s:\n{}",
                BATON_TIMEOUT.as_secs(),
                self.tail()
            );
        };
        assert_eq!(from, id, "only one thread runs at a time");
        let mut state = self.shared.lock();
        match why {
            Why::Parked { waiter, deadline } => {
                let now = state.now;
                if let Some(thread) = state.threads.get_mut(&id) {
                    thread.wait = Wait::Parked { waiter, deadline };
                    let (client, generation) = (thread.client, thread.generation);
                    // A finite deadline is a lock wait of the core. A thread
                    // of the store waits for its work.
                    let store = thread.name.is_some();
                    if deadline != Duration::MAX && how != Resume::Killed && !store {
                        let client = client.map_or_else(String::new, |c| format!("c{c} "));
                        let most = deadline.saturating_sub(now).as_millis();
                        let server = state.server_name(generation);
                        state.trace(format!(
                            "{server} {client}waits for a lock, {most} ms at most"
                        ));
                    }
                }
            }
            Why::Sync { .. } => {}
            Why::Exited => {
                state.threads.remove(&id);
                drop(state);
                let baton = self.batons.remove(&id).expect("a thread of the simulation");
                if let Err(panic) = baton.join.join() {
                    std::panic::resume_unwind(panic);
                }
            }
        }
        why
    }

    /// End the tasks and the threads of the process `generation`, as its
    /// death does, and drop `process`, what the run holds of it.
    ///
    /// Everything drops on threads of the process, never on the driver: the
    /// close of a store waits for the end of its fold, a thread of the
    /// process too. The tasks drop first. So each channel of the threads
    /// closes, and each thread ends at its next wait.
    pub(super) fn end(&mut self, generation: u32, process: Box<dyn Send>) {
        self.adopt();
        if self.turns == Turns::OneWriter {
            // The thread that syncs can hold a mutex that the drop of a task
            // takes.
            let syncing = self.ending(generation);
            if let [id] = syncing[..]
                && self.syncs(id)
            {
                self.resume(id, Resume::Killed);
                self.adopt();
            }
        }
        let of_process = |owner: Owner| owner == Owner::Server(generation);
        let (tasks, others): (BTreeMap<_, _>, BTreeMap<_, _>) = std::mem::take(&mut self.tasks)
            .into_iter()
            .partition(|(_, (owner, _))| of_process(*owner));
        self.tasks = others;
        let work = Box::new(move || drop(tasks));
        let id = world::spawn_thread(&self.shared, generation, None, None, work);
        self.adopt();
        self.resume(id, Resume::Killed);
        let work = Box::new(move || drop(process));
        world::spawn_thread(&self.shared, generation, None, None, work);
        self.adopt();
        let (mut resumes, mut last) = (0, 0);
        loop {
            let mut threads = self.ending(generation);
            if threads.is_empty() {
                return;
            }
            if self.turns == Turns::OneWriter {
                // What a thread does can change which one may run next.
                let next = threads.iter().find(|id| **id > last);
                last = *next.unwrap_or(&threads[0]);
                threads = vec![last];
            }
            for id in threads {
                resumes += 1;
                assert!(
                    resumes < MAX_ENDS,
                    "a thread of a dead server does not end:\n{}",
                    self.tail()
                );
                self.resume(id, Resume::Killed);
                self.adopt();
            }
        }
    }

    /// Tell if the thread `id` syncs.
    fn syncs(&self, id: u64) -> bool {
        let state = self.shared.lock();
        let thread = state.threads.get(&id);
        thread.is_some_and(|thread| matches!(thread.wait, Wait::Syncing { .. }))
    }

    /// Return the threads of the process `generation` that run next while
    /// it ends, in their order.
    ///
    /// A thread that syncs ends first: it can lead a commit batch that
    /// other threads wait for. Then each thread runs in turn until it waits
    /// or ends, so a thread that waits for another one, as the close of the
    /// store waits for its fold, lets it run.
    fn ending(&self, generation: u32) -> Vec<u64> {
        let state = self.shared.lock();
        let threads: Vec<(u64, &ThreadState)> = state
            .threads
            .iter()
            .filter(|(_, thread)| thread.generation == generation)
            .map(|(id, thread)| (*id, thread))
            .collect();
        let ids = |of: &dyn Fn(&ThreadState) -> bool| -> Vec<u64> {
            let threads = threads.iter().filter(|(_, thread)| of(thread));
            threads.map(|(id, _)| *id).collect()
        };
        let syncs = |thread: &ThreadState| matches!(thread.wait, Wait::Syncing { .. });
        match self.turns {
            Turns::Any => {
                let mut all = ids(&syncs);
                all.extend(ids(&|thread| !syncs(thread)));
                all
            }
            Turns::OneWriter => {
                let syncing = ids(&syncs);
                if !syncing.is_empty() {
                    return syncing;
                }
                let of_store = |thread: &ThreadState| thread.name.is_some();
                if threads.iter().any(|(_, thread)| of_store(thread))
                    && threads.iter().any(|(_, thread)| waits_for_store(thread))
                {
                    return ids(&|thread| of_store(thread) || waits_for_store(thread));
                }
                ids(&|_| true)
            }
        }
    }

    /// Move the clock to the next timer, or to the next time at which a
    /// thread can run. Return false when nothing waits for a time.
    pub(super) fn advance(&self) -> bool {
        let thread = self.runnable().next;
        let mut state = self.shared.lock();
        let next = [state.next_timer(), thread].into_iter().flatten().min();
        let Some(next) = next else {
            return false;
        };
        state.now = state.now.max(next);
        true
    }

    /// Return the end of the trace and the threads of the run, for a
    /// failure. A thread that is stuck can hold the state, so the call does
    /// not wait for it.
    pub(super) fn tail(&self) -> String {
        let Some(state) = self.shared.try_lock() else {
            return "(a stuck thread holds the state of the run)".to_owned();
        };
        let start = state.trace.len().saturating_sub(40);
        let mut lines = state.trace[start..].to_vec();
        for (id, thread) in &state.threads {
            let server = state.server_name(thread.generation);
            let name = thread.name.as_deref().unwrap_or("call");
            lines.push(format!(
                "thread {id} of {server}: {name}, {:?}",
                thread.wait
            ));
        }
        lines.join("\n")
    }
}

impl Drop for Executor {
    /// Drop the tasks, then end the threads that are left, so that no
    /// thread outlives the run.
    ///
    /// After a failure, a thread can be stuck and hold a mutex, and the
    /// drop of a store waits for its fold. So a failed run keeps its tasks,
    /// its threads and its state until the test process ends.
    fn drop(&mut self) {
        let tasks = std::mem::take(&mut self.tasks);
        let batons = std::mem::take(&mut self.batons);
        if std::thread::panicking() {
            std::mem::forget((tasks, batons, Arc::clone(&self.shared)));
            return;
        }
        drop(tasks);
        // The drop of a task can take the state.
        let spawned = std::mem::take(&mut self.shared.lock().spawned);
        drop(spawned);
        for (_, baton) in batons {
            let _ = baton.resume.send(Resume::Killed);
            drop(baton.resume);
            let _ = baton.join.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: Duration = Duration::from_secs(5);
    const LATER: Duration = Duration::from_secs(6);

    /// A thread whose own waiter is 1. A thread with a name is one of the
    /// store.
    fn thread(name: Option<&str>, wait: Wait) -> ThreadState {
        ThreadState {
            generation: 0,
            client: None,
            name: name.map(str::to_owned),
            own: 1,
            wait,
        }
    }

    fn parked(waiter: u64, deadline: Duration) -> Wait {
        Wait::Parked { waiter, deadline }
    }

    /// Return the threads that can run among `threads`, whose ids are their
    /// places, when the waiters `permits` got a wake.
    fn of(threads: &[ThreadState], permits: &[u64]) -> (Vec<u64>, Option<Duration>) {
        let set = IdSet::default();
        for permit in permits {
            set.insert(*permit);
        }
        let threads: Vec<_> = (0..).zip(threads).collect();
        let runnable = one_writer(&threads, NOW, &set);
        (runnable.now, runnable.next)
    }

    #[test]
    fn no_other_thread_runs_while_one_syncs() {
        let syncing = |until| Wait::Syncing {
            until,
            resume: Resume::Go,
        };
        let threads = [
            thread(None, Wait::Ready),
            thread(None, syncing(LATER)),
            thread(Some("fold"), Wait::Ready),
        ];
        assert_eq!(of(&threads, &[]), (vec![], Some(LATER)));
        let threads = [thread(None, Wait::Ready), thread(None, syncing(NOW))];
        assert_eq!(of(&threads, &[]), (vec![1], None));
    }

    #[test]
    fn only_the_store_runs_while_a_thread_waits_for_the_fold() {
        let waits = || thread(None, parked(7, Duration::MAX));
        let threads = [
            thread(None, Wait::Ready),
            waits(),
            thread(Some("fold"), parked(8, LATER)),
        ];
        // The fold got the request, then it works until a time, then the
        // thread that waits got its wake.
        assert_eq!(of(&threads, &[8]), (vec![2], None));
        assert_eq!(of(&threads, &[]), (vec![], Some(LATER)));
        assert_eq!(of(&threads, &[7]), (vec![1], Some(LATER)));
        // With nothing to wait for in the store, the others run.
        let idle = thread(Some("fold"), parked(8, Duration::MAX));
        let threads = [thread(None, Wait::Ready), waits(), idle];
        assert_eq!(of(&threads, &[]), (vec![0], None));
    }

    #[test]
    fn a_thread_that_waits_for_a_channel_or_a_lock_holds_no_other_back() {
        let threads = [
            thread(None, parked(1, Duration::MAX)),
            thread(None, parked(7, LATER)),
            thread(None, Wait::Ready),
        ];
        assert_eq!(of(&threads, &[]), (vec![2], Some(LATER)));
        assert_eq!(of(&threads, &[1]), (vec![0, 2], Some(LATER)));
    }
}
