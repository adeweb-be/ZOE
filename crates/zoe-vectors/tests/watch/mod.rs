//! The watch of a test that starts the thread of an index holder or of a
//! follower of the vectors.
//!
//! A test that runs past its bound ends the process with the name of the
//! test and the names of the threads that still run. So a thread that does
//! not stop fails the run, and the log names it.
//!
//! The tests of `zoe-server` that start a holder or a follower take this
//! file by its path.

use std::io::Write as _;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

/// The bound of a test.
pub const BOUND: Duration = Duration::from_secs(600);

/// The watch of one test. It ends when the test ends.
pub struct Watchdog {
    _done: mpsc::Sender<()>,
}

/// Watch the test of the calling thread for `BOUND`.
pub fn watchdog() -> Watchdog {
    let test = std::thread::current().name().unwrap_or("a test").to_owned();
    let (done, ended) = mpsc::channel::<()>();
    std::thread::Builder::new()
        .name("watchdog".to_owned())
        .spawn(move || {
            if ended.recv_timeout(BOUND) == Err(RecvTimeoutError::Timeout) {
                // A direct write passes the capture of the test output.
                let _ = writeln!(
                    std::io::stderr(),
                    "{test} runs past {BOUND:?}. Its process has these threads: {}",
                    threads().join(", ")
                );
                std::process::exit(101);
            }
        })
        .unwrap();
    Watchdog { _done: done }
}

/// The names of the threads of this process, where `/proc` gives them.
pub fn threads() -> Vec<String> {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return vec!["(no /proc)".to_owned()];
    };
    let mut names: Vec<String> = tasks
        .filter_map(Result::ok)
        .filter_map(|task| std::fs::read_to_string(task.path().join("comm")).ok())
        .map(|name| name.trim().to_owned())
        .collect();
    names.sort();
    names
}
