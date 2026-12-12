//! The tail of the feed of a storage for `zoe mcp --server ... --admin
//! ...`: a thread that follows `GET /feed` on the admin port of the server
//! and keeps the newest lines, for the resource `zoe://tail/NAME`.
//!
//! The first fill reads the last published tid from the head of a stream
//! after the largest tid, which gives no line. Then it reads the lines
//! after windows of tids before that tid, each twice as long as the one
//! before, until a window holds `TAIL_LINES` lines or starts at tid 0. The
//! stream of the last window goes on, and gives each later commit. After
//! the end of a stream, the thread connects again after the tid of its
//! last line, after `FIRST_WAIT`. After a connect that fails, it fills the
//! tail again, after a wait that doubles up to `LONGEST_WAIT` while the
//! connects fail. Before the first fill, a read gives the error of the
//! last fill that failed. After it, a read gives the lines that the tail
//! holds.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use zoe_core::Tid;
use zoe_mcp::{TAIL_LINES, Tail};

use super::feed::client::{Opened, Stream, stream};

/// The first window of the fill: about one minute of tids.
const FIRST_WINDOW: u64 = 1 << 32;

/// The wait before a connect after an end or a failure.
const FIRST_WAIT: Duration = Duration::from_secs(1);

/// The longest wait before a connect.
const LONGEST_WAIT: Duration = Duration::from_secs(30);

/// The longest time that a read waits for the first fill.
const READY_WAIT: Duration = Duration::from_secs(20);

/// The tail of the feed of one storage.
pub(super) struct Follower {
    /// The admin port of the server, as HOST:PORT.
    admin: String,
    /// The storage name.
    storage: String,
    /// The lines and the state of the fill.
    state: Mutex<State>,
    /// Wakes the reads that wait for the first fill.
    filled: Condvar,
    /// The tid of the newest line after the fill.
    changes: watch::Sender<Tid>,
}

/// The lines of the tail.
#[derive(Default)]
struct State {
    /// The newest lines, at most `TAIL_LINES`, oldest first.
    lines: VecDeque<String>,
    /// True after a fill.
    filled: bool,
    /// The error of the last fill or stream that failed.
    error: Option<String>,
}

impl Follower {
    /// Start the thread that follows the feed of `storage` on the admin
    /// port `admin`.
    pub(super) fn start(admin: String, storage: String) -> std::io::Result<Arc<Self>> {
        let follower = Arc::new(Self {
            admin,
            storage,
            state: Mutex::default(),
            filled: Condvar::new(),
            changes: watch::Sender::new(Tid::ZERO),
        });
        let thread = Arc::clone(&follower);
        std::thread::Builder::new()
            .name("zoe-mcp-tail".to_owned())
            .spawn(move || thread.run())?;
        Ok(follower)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Fill the tail, follow the stream, and connect again after its end.
    fn run(&self) {
        let mut after = None;
        let mut wait = FIRST_WAIT;
        loop {
            let opened = match after {
                None => self.fill(),
                Some(after) => self.open(after).map(|stream| (stream, after)),
            };
            match opened {
                Ok((mut stream, position)) => {
                    wait = FIRST_WAIT;
                    after = Some(position);
                    while let Some(next) = stream.next() {
                        match next {
                            Ok((tid, line)) => {
                                self.push(line);
                                after = Some(tid);
                                self.changes.send_replace(tid);
                            }
                            Err(message) => {
                                self.fail(message);
                                break;
                            }
                        }
                    }
                }
                Err(message) => {
                    self.fail(message);
                    // A pack can remove the row of `after`, and a restore
                    // can give the server other tids: fill the tail again.
                    after = None;
                    std::thread::sleep(wait);
                    wait = (wait * 2).min(LONGEST_WAIT);
                    continue;
                }
            }
            std::thread::sleep(wait);
        }
    }

    /// Open a stream after `after`.
    fn open(&self, after: Tid) -> Result<Stream, String> {
        match stream(&self.admin, &self.storage, after) {
            Opened::Stream(stream) => Ok(stream),
            Opened::Refused(_, message) => Err(message),
            Opened::Failed => Err(self.failed()),
        }
    }

    /// Return the message of a stream that did not open.
    fn failed(&self) -> String {
        format!(
            "the admin port {} gives no feed of the storage {}",
            self.admin, self.storage
        )
    }

    /// Read the newest lines of the feed and keep them. Return the stream
    /// of the last window and the tid of its last line, or the start of
    /// the window when it gave none.
    fn fill(&self) -> Result<(Stream, Tid), String> {
        let last = self.open(Tid(u64::MAX))?.last;
        let mut window = FIRST_WINDOW;
        loop {
            let from = Tid(last.0.saturating_sub(window));
            let mut stream = match stream(&self.admin, &self.storage, from) {
                Opened::Stream(stream) => stream,
                // A pack removed the row at `from`: start at tid 0.
                Opened::Refused(410, _) if from != Tid::ZERO => {
                    window = u64::MAX;
                    continue;
                }
                Opened::Refused(_, message) => return Err(message),
                Opened::Failed => return Err(self.failed()),
            };
            let mut lines = VecDeque::with_capacity(TAIL_LINES);
            let mut position = from;
            while position < last {
                match stream.next() {
                    Some(Ok((tid, line))) => {
                        if lines.len() == TAIL_LINES {
                            lines.pop_front();
                        }
                        lines.push_back(line);
                        position = tid;
                    }
                    Some(Err(message)) => return Err(message),
                    None => {
                        return Err(format!(
                            "the feed of the admin port {} ended before its last tid",
                            self.admin
                        ));
                    }
                }
            }
            if lines.len() == TAIL_LINES || from == Tid::ZERO {
                let mut state = self.state();
                state.lines = lines;
                state.filled = true;
                state.error = None;
                drop(state);
                self.filled.notify_all();
                return Ok((stream, position));
            }
            window = window.saturating_mul(2);
        }
    }

    /// Add `line` as the newest line.
    fn push(&self, line: String) {
        let mut state = self.state();
        if state.lines.len() == TAIL_LINES {
            state.lines.pop_front();
        }
        state.lines.push_back(line);
        state.error = None;
    }

    /// Keep `message` as the error of the reads, and wake them.
    fn fail(&self, message: String) {
        self.state().error = Some(message);
        self.filled.notify_all();
    }
}

impl Tail for Follower {
    fn read(&self, storage: &str) -> Result<String, String> {
        if storage != self.storage {
            return Err(format!("unknown storage: {storage}"));
        }
        let deadline = Instant::now() + READY_WAIT;
        let mut state = self.state();
        while !state.filled && state.error.is_none() {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(format!(
                    "the feed of the admin port {} gives no lines yet",
                    self.admin
                ));
            }
            state = self
                .filled
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        if !state.filled {
            return Err(state.error.clone().unwrap_or_default());
        }
        Ok(state.lines.iter().map(String::as_str).collect())
    }

    fn watch(&self, storage: &str) -> Option<watch::Receiver<Tid>> {
        (storage == self.storage).then(|| self.changes.subscribe())
    }
}
