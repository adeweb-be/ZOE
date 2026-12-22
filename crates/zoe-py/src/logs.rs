//! The events of the core, of the catalog mirrors and of the vectors, in the
//! `logging` module of Python.
//!
//! `Lines` is the subscriber of `tracing` of the process. It puts the text
//! of each event of ZOE from the level INFO on in a queue, and takes no
//! span. It runs on the thread of the event, which can hold a lock of the
//! core. So it never attaches to the interpreter and never calls `logging`.
//!
//! One thread of Python, `zoe-log`, gives the lines of the queue to
//! `logging` (`zoe._log`). It waits in `take`, with no thread state, and
//! logs in Python code, with no lock of ZOE held: a handler of the
//! application can call the storage. The open of a store starts the thread
//! when none runs, and the import of the module starts none. The thread
//! ends when no store is open and the queue is empty.
//!
//! The queue holds `MOST_LINES` lines. A line past them drops the oldest
//! one, and the thread logs how many lines were dropped.
//!
//! At the exit of the interpreter, a hook of `atexit` waits until the
//! thread logged the queue, for at most `BOUND`. The watcher of the signals
//! waits too, before it ends the process.
//!
//! A child of `os.fork()` has no thread of its parent, and a thread of the
//! parent can hold the mutex of the queue at the fork. So the child has a
//! queue of its own, and never logs a line of its parent. Its first open of
//! a store starts its thread.
//!
//! A process has one subscriber. The extension keeps one that is there
//! already: the queue then gets no event.

use std::collections::VecDeque;
use std::fmt::{self, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::subscriber::{Interest, set_global_default};
use tracing::{Event, Level, Metadata, Subscriber, span};
use zoe_core::{Tid, lock};

use crate::client::{count_forks, this_process};

/// The most lines that the queue holds.
const MOST_LINES: usize = 1_000;

/// The longest wait for the queue at the exit of the interpreter. A handler
/// that never returns does not hold the exit longer.
const BOUND: Duration = Duration::from_secs(5);

/// The target of the events of `zoe.Storage`. Their logger is
/// `zoe.storage`.
pub(crate) const STORAGE: &str = "zoe_storage";

/// The levels of the module `logging`.
const ERROR: u8 = 40;
pub(crate) const WARNING: u8 = 30;
const INFO: u8 = 20;

/// A log line: the name of its logger, its level and its text.
pub(crate) type Line = (String, u8, String);

/// The lines that Python did not log yet, and the stores of a process.
pub(crate) struct Queue {
    state: Mutex<State>,
    /// Wakes the thread at a line and at the close of a store, and a
    /// `settle` at each call of `take`.
    changed: Condvar,
    /// The queue of a child of this process.
    child: OnceLock<Box<Queue>>,
}

struct State {
    lines: VecDeque<Line>,
    /// The lines that a full queue dropped since the last `take`.
    lost: usize,
    /// The open stores.
    stores: usize,
    /// True while a thread logs the lines of the queue.
    running: bool,
    /// True while the thread logs the lines that it took.
    busy: bool,
}

/// The queue of the process that opened the first store.
static FIRST: Queue = Queue::new();

/// True when a storage of the process has a follower of the vectors.
static FOLLOWED: AtomicBool = AtomicBool::new(false);

impl Queue {
    pub(crate) const fn new() -> Self {
        Self {
            state: Mutex::new(State {
                lines: VecDeque::new(),
                lost: 0,
                stores: 0,
                running: false,
                busy: false,
            }),
            changed: Condvar::new(),
            child: OnceLock::new(),
        }
    }

    /// Add `line`. A full queue drops its oldest line.
    fn push(&self, line: Line) {
        let mut state = lock(&self.state);
        if state.lines.len() >= MOST_LINES {
            state.lines.pop_front();
            state.lost += 1;
        }
        state.lines.push_back(line);
        drop(state);
        self.changed.notify_all();
    }

    /// Wait for lines and take them. Return `None` when no store is open
    /// and no line waits: the thread that calls it then ends.
    pub(crate) fn take(&self) -> Option<Vec<Line>> {
        let mut state = lock(&self.state);
        state.busy = false;
        self.changed.notify_all();
        let mut state = self
            .changed
            .wait_while(state, |state| state.lines.is_empty() && state.stores > 0)
            .unwrap_or_else(PoisonError::into_inner);
        if state.lines.is_empty() {
            state.running = false;
            return None;
        }
        state.busy = true;
        let lines = std::mem::take(&mut state.lines);
        let lost = std::mem::take(&mut state.lost);
        drop(state);
        let lost = (lost > 0).then(|| {
            let text = format!("the queue of the log was full: its {lost} oldest lines are lost");
            ("zoe.storage".to_owned(), WARNING, text)
        });
        Some(lost.into_iter().chain(lines).collect())
    }

    /// Wait until the thread logged each line, for at most `bound`. Return
    /// at once when no thread runs. The caller has no thread state.
    pub(crate) fn settle(&self, bound: Duration) {
        let state = lock(&self.state);
        let _ = self.changed.wait_timeout_while(state, bound, |state| {
            state.running && (state.busy || !state.lines.is_empty())
        });
    }
}

/// The queue of this process.
pub(crate) fn current() -> &'static Queue {
    let mut queue = &FIRST;
    for _ in 0..this_process() {
        queue = queue.child.get_or_init(|| Box::new(Queue::new()));
    }
    queue
}

/// An open store: the thread of the queue runs while one exists. The drop
/// attaches to no interpreter.
pub(crate) struct Watch(&'static Queue);

impl Watch {
    /// Count a store, and start the thread when none runs. When the system
    /// gives no thread, the lines wait for the next open of a store.
    pub(crate) fn new(py: Python<'_>) -> PyResult<Self> {
        install(py)?;
        let queue = current();
        let running = {
            let mut state = lock(&queue.state);
            state.stores += 1;
            std::mem::replace(&mut state.running, true)
        };
        let watch = Self(queue);
        if !running && let Err(error) = start(py) {
            lock(&queue.state).running = false;
            if !error.is_instance_of::<PyRuntimeError>(py) {
                return Err(error);
            }
        }
        Ok(watch)
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        // The child of a fork leaves the queue of its parent alone.
        if std::ptr::eq(self.0, current()) {
            lock(&self.0.state).stores -= 1;
            self.0.changed.notify_all();
        }
    }
}

/// Install the hooks and the subscriber, once.
fn install(py: Python<'_>) -> PyResult<()> {
    static INSTALLED: PyOnceLock<()> = PyOnceLock::new();
    INSTALLED.get_or_try_init(py, || {
        count_forks(py)?;
        // `atexit` runs the last hook first, and the import of `logging`
        // registers the hook that closes the handlers. So the import comes
        // first, and the hook of the queue runs before that one.
        py.import("logging")?;
        py.import("atexit")?
            .call_method1("register", (wrap_pyfunction!(at_exit, py)?,))?;
        // An error means that the process has a subscriber: it stays.
        let _ = set_global_default(Lines { queue: current });
        Ok::<_, PyErr>(())
    })?;
    Ok(())
}

/// Start the thread that logs the lines.
fn start(py: Python<'_>) -> PyResult<()> {
    py.import("zoe._log")?
        .call_method1("start", (wrap_pyfunction!(take, py)?,))?;
    Ok(())
}

/// Wait for log lines, and return them as tuples of the name of the
/// logger, the level and the text. Return `None` when the thread that
/// calls it ends.
#[pyfunction]
fn take(py: Python<'_>) -> Option<Vec<Line>> {
    py.detach(|| current().take())
}

/// Wait until the thread logged the queue, for at most `BOUND`.
#[pyfunction]
fn at_exit(py: Python<'_>) {
    py.detach(|| current().settle(BOUND));
}

/// Log that the open of the store at `path` cut the damaged last entry of
/// the write-ahead log, on the calling thread: the line is in the log when
/// the open returns. `tids` are the tid before the entry and its last tid.
pub(crate) fn cut_at_open(py: Python<'_>, path: &Path, (previous, last): (Tid, Tid)) {
    let text = format!(
        "{}: the open cut the damaged last entry of the write-ahead log: the commits after \
         {:016x} up to {:016x} are lost",
        path.display(),
        previous.0,
        last.0
    );
    // The line is for the operator: an error of a handler does not fail the
    // open.
    let _ =
        get_logger(py, "zoe.storage").and_then(|logger| logger.call_method1("error", ("%s", text)));
}

/// Return the logger `name` of the module `logging`.
pub(crate) fn get_logger<'py>(py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
    py.import("logging")?.call_method1("getLogger", (name,))
}

/// Note that a storage of the process has a follower of the vectors.
pub(crate) fn followed() {
    FOLLOWED.store(true, Ordering::Relaxed);
}

/// Tell if an event repeats a line that a storage logs itself. The thread
/// of the vector indexes and the follower of the vectors each read the
/// policies, and the storage logs the lines of the follower.
fn repeats(target: &str, message: &str) -> bool {
    target == "zoe_vectors::index::holder"
        && message.starts_with("the policy of the vectors is not valid")
        && FOLLOWED.load(Ordering::Relaxed)
}

/// The subscriber of `tracing` that puts the events in the queue that
/// `queue` returns.
///
/// `tracing` keeps the answer of `register_callsite` for each place in the
/// code. So an event of the levels DEBUG and TRACE costs the read of one
/// atomic, and a span of the core the read of two.
pub(crate) struct Lines {
    pub(crate) queue: fn() -> &'static Queue,
}

impl Subscriber for Lines {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.enabled(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event()
            && *metadata.level() <= Level::INFO
            && metadata.target().starts_with("zoe_")
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::INFO)
    }

    fn event(&self, event: &Event<'_>) {
        let metadata = event.metadata();
        let mut text = Text::default();
        event.record(&mut text);
        if repeats(metadata.target(), &text.message) {
            return;
        }
        let level = match *metadata.level() {
            Level::ERROR => ERROR,
            Level::WARN => WARNING,
            _ => INFO,
        };
        (self.queue)().push((
            logger(metadata.target()),
            level,
            text.message + &text.fields,
        ));
    }

    // No span is enabled, so `tracing` does not call the methods below.
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

/// The name of the logger of the target `zoe_<crate>::<module>`:
/// `zoe.<crate>`.
fn logger(target: &str) -> String {
    let name = target.split("::").next().unwrap_or(target);
    name.replacen('_', ".", 1)
}

/// The text of an event: its message, then ` name=value` for each other
/// field. A field that is a string has quotes and escapes.
#[derive(Default)]
struct Text {
    message: String,
    fields: String,
}

impl Visit for Text {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        // A write to a string never fails.
        let _ = if field.name() == "message" {
            write!(self.message, "{value:?}")
        } else {
            write!(self.fields, " {}={value:?}", field.name())
        };
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::thread;

    use tracing::subscriber::with_default;

    use super::*;

    /// A subscriber and the queue of its own that it fills.
    macro_rules! lines {
        () => {{
            fn queue() -> &'static $crate::logs::Queue {
                static QUEUE: $crate::logs::Queue = $crate::logs::Queue::new();
                &QUEUE
            }
            ($crate::logs::Lines { queue }, queue())
        }};
    }
    pub(crate) use lines;

    fn line(logger: &str, level: u8, text: &str) -> Line {
        (logger.to_owned(), level, text.to_owned())
    }

    #[test]
    fn an_event_gives_a_line_with_its_logger_its_level_and_its_fields() {
        let (lines, queue) = lines!();
        with_default(lines, || {
            tracing::error!(target: "zoe_core::wal", tid = 7u64, why = "a \"b\"\nc", "the cut");
            tracing::warn!(target: "zoe_vectors::index::holder", "one of {}", 2);
            tracing::info!(target: "zoe_catalog", "built");
        });
        assert_eq!(
            queue.take().unwrap(),
            [
                line("zoe.core", ERROR, r#"the cut tid=7 why="a \"b\"\nc""#),
                line("zoe.vectors", WARNING, "one of 2"),
                line("zoe.catalog", INFO, "built"),
            ]
        );
    }

    #[test]
    fn a_span_a_debug_event_and_an_event_of_another_library_give_no_line() {
        let (lines, queue) = lines!();
        with_default(lines, || {
            let span = tracing::info_span!(target: "zoe_core::wal", "fsync", commits = 1);
            assert!(span.is_disabled());
            span.in_scope(|| tracing::debug!(target: "zoe_core::wal", "a detail"));
            tracing::error!(target: "other", "not of ZOE");
        });
        assert!(lock(&queue.state).lines.is_empty());
    }

    #[test]
    fn a_full_queue_drops_the_oldest_lines_and_tells_how_many() {
        let queue = Queue::new();
        for n in 0..MOST_LINES + 2 {
            queue.push(line("zoe.core", INFO, &n.to_string()));
        }
        let lines = queue.take().unwrap();
        assert_eq!(lines.len(), MOST_LINES + 1);
        assert_eq!(
            lines[0],
            line(
                "zoe.storage",
                WARNING,
                "the queue of the log was full: its 2 oldest lines are lost"
            )
        );
        assert_eq!(lines[1], line("zoe.core", INFO, "2"));
        // The next lines start a new count.
        queue.push(line("zoe.core", INFO, "next"));
        assert_eq!(queue.take().unwrap(), [line("zoe.core", INFO, "next")]);
    }

    #[test]
    fn the_thread_ends_after_the_last_store_and_the_last_line() {
        let queue = Queue::new();
        lock(&queue.state).running = true;
        queue.push(line("zoe.core", INFO, "last"));
        assert_eq!(queue.take().unwrap().len(), 1);
        assert_eq!(queue.take(), None);
        assert!(!lock(&queue.state).running);
    }

    #[test]
    fn a_settle_waits_for_the_lines_that_the_thread_took() {
        let queue = Queue::new();
        // Without a thread, a settle does not wait.
        queue.push(line("zoe.core", INFO, "one"));
        queue.settle(Duration::MAX);
        lock(&queue.state).running = true;
        assert_eq!(queue.take().unwrap().len(), 1);
        // The thread logs the line that it took: the settle ends at its
        // bound.
        queue.settle(Duration::ZERO);
        assert!(lock(&queue.state).busy);
        thread::scope(|scope| {
            let settled = scope.spawn(|| queue.settle(Duration::from_secs(60)));
            assert_eq!(queue.take(), None);
            settled.join().unwrap();
        });
        assert!(!lock(&queue.state).busy);
    }

    #[test]
    fn an_invalid_policy_gives_no_line_when_a_follower_gives_it() {
        let holder = "zoe_vectors::index::holder";
        let message = "the policy of the vectors is not valid: no model";
        assert!(!repeats(holder, message));
        followed();
        assert!(repeats(holder, message));
        assert!(!repeats(
            holder,
            "the policies of the vectors do not read: x"
        ));
        assert!(!repeats("zoe_core::wal", message));
    }
}
