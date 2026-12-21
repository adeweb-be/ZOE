//! Acceptance test of the mode of the resolution log of `zoe serve` (ADR
//! 0042).
//!
//! The lines of the log hold users, descriptions and keys of the store. So
//! the server creates the file with the mode 0600, also under a umask that
//! gives each local user the read bit. A file that exists keeps its mode.

mod common;

use std::fs::{self, Permissions};
use std::io::BufRead;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};

use common::{ZOE, clear_zoe_env, fresh_dir, spawn_until_output};

/// Run `zoe serve` on the store `store` with the resolution log `log`,
/// under a umask of 022, until it listens. Then kill it. A shell sets the
/// umask of the child process and becomes the server, so the umask of the
/// test process does not change.
fn serve(store: &Path, log: &Path) {
    let mut command = Command::new("sh");
    clear_zoe_env(&mut command)
        .args(["-c", "umask 022 && exec \"$0\" \"$@\"", ZOE, "serve"])
        .args(["--listen", "127.0.0.1:0", "--path"])
        .arg(store)
        .arg("--resolution-log")
        .arg(log)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    let (mut child, mut stdout) = spawn_until_output(&mut command);
    let mut line = String::new();
    let read = stdout.read_line(&mut line);
    child.kill().unwrap();
    child.wait().unwrap();
    read.unwrap();
    assert!(line.starts_with("listening "), "{line:?}");
}

/// The permission bits of `path`.
fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

#[test]
fn the_resolution_log_is_readable_by_its_owner_only() {
    let dir = fresh_dir("resolution-log-mode");
    let store = dir.join("store");
    let log = dir.join("merges.log");
    serve(&store, &log);
    assert_eq!(mode(&log), 0o600);
    // The umask reached the server: the store has the read bits of 022.
    assert_eq!(mode(&store) & 0o055, 0o055);
    // A file that exists keeps its mode.
    fs::set_permissions(&log, Permissions::from_mode(0o640)).unwrap();
    serve(&store, &log);
    assert_eq!(mode(&log), 0o640);
}
