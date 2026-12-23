//! A `zoe serve` that a run starts: its process, the lines of its stdout
//! and its stop.

use std::ffi::OsStr;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// The longest wait for the next line of a server that starts, from its
/// spawn, and for a server to stop.
const START_TIMEOUT: Duration = Duration::from_secs(300);
const STOP_TIMEOUT: Duration = Duration::from_secs(120);

/// A `zoe serve` that runs. The drop kills it.
pub struct Process {
    child: Child,
    lines: mpsc::Receiver<String>,
    /// The file of its stderr.
    pub log: PathBuf,
    /// The time of the spawn.
    pub started: Instant,
}

impl Process {
    /// Start `<binary> serve <args>`. No `ZOE_*` variable of this process
    /// reaches it. Its stderr goes to the end of the file `log`.
    pub fn serve<A: AsRef<OsStr>>(
        binary: &Path,
        args: impl IntoIterator<Item = A>,
        log: &Path,
    ) -> Result<Process, String> {
        let stderr = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log)
            .map_err(|e| format!("{}: {e}", log.display()))?;
        let mut command = Command::new(binary);
        command.arg("serve").args(args);
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("ZOE_") {
                command.env_remove(key);
            }
        }
        let started = Instant::now();
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .spawn()
            .map_err(|e| format!("{}: {e}", binary.display()))?;
        let stdout = child.stdout.take().expect("a piped stdout");
        let (sender, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Ok(Process {
            child,
            lines,
            log: log.to_owned(),
            started,
        })
    }

    /// Return the next line of stdout. Fail with the end of the log when
    /// the server ends, or when no line comes in time.
    pub fn next_line(&self) -> Result<String, String> {
        let wait = START_TIMEOUT.saturating_sub(self.started.elapsed());
        self.lines.recv_timeout(wait).map_err(|_| {
            let log = std::fs::read_to_string(&self.log).unwrap_or_default();
            let mut tail: Vec<&str> = log.lines().rev().take(20).collect();
            tail.reverse();
            format!("zoe serve did not start:\n{}", tail.join("\n"))
        })
    }

    /// The pid of the server.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Stop the server: SIGTERM, then SIGKILL after a wait.
    pub fn stop(mut self) {
        let term = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        if term.is_ok_and(|s| s.success()) {
            let deadline = Instant::now() + STOP_TIMEOUT;
            while Instant::now() < deadline {
                if let Ok(Some(_)) = self.child.try_wait() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        // The drop kills it.
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Both calls do nothing after the end of the process.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
