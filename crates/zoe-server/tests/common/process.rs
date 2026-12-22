//! The memory, the CPU time and the end of a process.

use std::process::{Child, Command, ExitStatus};
use std::time::{Duration, Instant};

use super::spawn_lock;

/// Return the value of `key`, for example `VmHWM:`, in the status of the
/// process `pid`, in KiB. Linux only.
pub fn status_kib(pid: u32, key: &str) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix(key))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|kib| kib.parse().ok())
        .unwrap()
}

/// Return the peak resident memory of the process `pid`, in KiB. Linux
/// only.
pub fn peak_kib(pid: u32) -> u64 {
    status_kib(pid, "VmHWM:")
}

/// Return the clock ticks of `/proc` in one second.
fn clock_ticks() -> u64 {
    let output = {
        let _spawn = spawn_lock();
        Command::new("getconf").arg("CLK_TCK").output().unwrap()
    };
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

/// Return the CPU time of the process `pid`, user and system, its threads
/// that ended included. Linux only.
pub fn cpu(pid: u32) -> Duration {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    // The name of the command is in parentheses and can hold spaces.
    let rest = &stat[stat.rfind(')').unwrap() + 2..];
    let fields: Vec<&str> = rest.split(' ').collect();
    // `utime` and `stime` are the fields 14 and 15 of the line, so 11 and
    // 12 after the state, in clock ticks.
    let ticks: u64 = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
    Duration::from_nanos(ticks * 1_000_000_000 / clock_ticks())
}

/// Send SIGTERM to `child`.
pub fn terminate(child: &Child) {
    let _spawn = spawn_lock();
    let sent = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
}

/// Wait at most `timeout` for the end of `child`, a `zoe serve`. Return its
/// exit status. After `timeout`, kill it and fail the test.
pub fn wait(child: &mut Child, timeout: Duration) -> ExitStatus {
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if started.elapsed() > timeout {
            let _ = child.kill();
            let _ = child.wait();
            panic!("zoe serve did not stop within {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}
