//! The sources of a wrapping key (ADR 0065, section 6): a file, a
//! command, or the key text in the environment.
//!
//! A source that the store names, a file or a command, wins over the
//! environment. Two sources of the store, or two of the environment, fail
//! with `KeySource`. The key text itself is never a key of a
//! configuration or of a command line. Every skin and every tool resolves
//! the source here, so they all read it the same way.
//!
//! The command runs with no shell: its text splits on ASCII white space
//! into a program and its arguments. It gets the environment of the
//! process, the standard input closed and the standard error of the
//! process. It prints the key text on its standard output. An exit status
//! other than 0, a run of more than 30 seconds, an output of more than 4
//! KiB, or an output that is not a key text fails with `KeySource`, whose
//! message names the program and the status, never the output. The call
//! writes zeros over the output after the parse.
//!
//! The call reads the output while the command runs, and the 30 seconds
//! cover both. A process that the command leaves behind can keep the
//! output open. So, when the command ended with the status 0, an output
//! that holds a key text is complete. Any other output is complete at its
//! end.

use std::fmt;
use std::io::{self, ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use zeroize::Zeroizing;

use super::WrappingKey;
use crate::error::{Result, ZoeError};

/// The longest run of a key command, the read of its output included.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The most bytes of the output of a key command.
const MAX_OUTPUT: usize = 4096;

/// The time between two checks of a key command and its output.
const POLL: Duration = Duration::from_millis(10);

/// The names of the environment variables of one key: the key text, a
/// file and a command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnvNames {
    /// The variable of the key text.
    pub key: &'static str,
    /// The variable of the path of a key file.
    pub file: &'static str,
    /// The variable of a key command.
    pub command: &'static str,
}

/// The variables of the key of a store.
pub const CURRENT: EnvNames = EnvNames {
    key: "ZOE_ENCRYPTION_KEY",
    file: "ZOE_ENCRYPTION_KEY_FILE",
    command: "ZOE_ENCRYPTION_KEY_COMMAND",
};

/// The variables of the new key of `zoe rekey` and `zoe restore`.
pub const NEW: EnvNames = EnvNames {
    key: "ZOE_NEW_ENCRYPTION_KEY",
    file: "ZOE_NEW_ENCRYPTION_KEY_FILE",
    command: "ZOE_NEW_ENCRYPTION_KEY_COMMAND",
};

/// A source of a wrapping key. Its `Debug` never gives a key text.
#[derive(Clone, PartialEq, Eq)]
pub enum KeySource {
    /// A file that holds the key text. The store reads it at each open.
    File(PathBuf),
    /// A command that prints the key text. The store runs it at each open.
    Command(String),
    /// The key text of an environment variable, with the name of the
    /// variable.
    Text(&'static str, Zeroizing<String>),
}

impl fmt::Debug for KeySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeySource::File(path) => write!(f, "KeySource::File({})", path.display()),
            KeySource::Command(command) => write!(f, "KeySource::Command({})", program(command)),
            KeySource::Text(name, _) => write!(f, "KeySource::Text({name})"),
        }
    }
}

/// Return the program of a key command: its first word.
fn program(command: &str) -> &str {
    command.split_ascii_whitespace().next().unwrap_or_default()
}

/// Return the value of the environment variable `name`, or `None` when it
/// is not set or is empty.
fn env(name: &str) -> Option<String> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(|value| value.to_string_lossy().into_owned())
}

impl KeySource {
    /// Return the source of a key: `file` or `command` when the store names
    /// one, else the source that the variables `names` give, or `None`
    /// when there is none. Two sources of the store, or two of the
    /// environment, fail with `KeySource`. An empty variable counts as not
    /// set.
    pub fn choose(
        file: Option<&Path>,
        command: Option<&str>,
        names: EnvNames,
    ) -> Result<Option<Self>> {
        match (file, command) {
            (Some(_), Some(_)) => {
                return Err(ZoeError::KeySource(
                    "the store names a key file and a key command: name one source".to_owned(),
                ));
            }
            (Some(file), None) => return Ok(Some(KeySource::File(file.to_owned()))),
            (None, Some(command)) => return Ok(Some(KeySource::Command(command.to_owned()))),
            (None, None) => {}
        }
        let mut found = Vec::new();
        if let Some(text) = env(names.key) {
            found.push((names.key, KeySource::Text(names.key, Zeroizing::new(text))));
        }
        if let Some(path) = env(names.file) {
            found.push((names.file, KeySource::File(PathBuf::from(path))));
        }
        if let Some(command) = env(names.command) {
            found.push((names.command, KeySource::Command(command)));
        }
        if found.len() > 1 {
            let set: Vec<&str> = found.iter().map(|(name, _)| *name).collect();
            return Err(ZoeError::KeySource(format!(
                "the environment gives two sources of the key ({}): set one",
                set.join(", ")
            )));
        }
        Ok(found.pop().map(|(_, source)| source))
    }

    /// Read the wrapping key of the source.
    pub fn read(&self) -> Result<WrappingKey> {
        match self {
            KeySource::File(path) => {
                let text = std::fs::read(path).map(Zeroizing::new).map_err(|e| {
                    ZoeError::KeySource(format!("the key file {}: {e}", path.display()))
                })?;
                WrappingKey::parse(&text).map_err(|_| {
                    ZoeError::KeySource(format!(
                        "the key file {} does not hold a key text: 64 hexadecimal digits or the \
                         base64 of 32 bytes",
                        path.display()
                    ))
                })
            }
            KeySource::Command(command) => run(command, TIMEOUT),
            KeySource::Text(name, text) => WrappingKey::parse(text.as_bytes()).map_err(|_| {
                ZoeError::KeySource(format!(
                    "{name} does not hold a key text: 64 hexadecimal digits or the base64 of 32 \
                     bytes"
                ))
            }),
        }
    }
}

/// Return the wrapping key of a store: from `file` or `command` when the
/// store names one, else from the environment of the process
/// (`ZOE_ENCRYPTION_KEY`, `ZOE_ENCRYPTION_KEY_FILE`,
/// `ZOE_ENCRYPTION_KEY_COMMAND`), or `None` when no source gives one.
pub fn resolve(file: Option<&Path>, command: Option<&str>) -> Result<Option<WrappingKey>> {
    KeySource::choose(file, command, CURRENT)?
        .map(|source| source.read())
        .transpose()
}

/// Run the key command `command`, with no shell, and read the key text
/// that it prints, for at most `timeout`. Kill the command when the call
/// fails before its end.
fn run(command: &str, timeout: Duration) -> Result<WrappingKey> {
    let mut words = command.split_ascii_whitespace();
    let program = words
        .next()
        .ok_or_else(|| ZoeError::KeySource("the key command is empty".to_owned()))?;
    let fail = |what: String| ZoeError::KeySource(format!("the key command {program} {what}"));
    let mut child = Command::new(program)
        .args(words)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|e| fail(format!("does not start: {e}")))?;
    let key = read_key(&mut child, timeout);
    // `kill` sends nothing to a command that `read_key` saw end. It fails
    // on a command that runs as another user: a wait for that one has no
    // limit.
    if key.is_err() && child.kill().is_ok() {
        let _ = child.wait();
    }
    key.map_err(fail)
}

/// Read the key text that `child` prints, for at most `timeout`. The error
/// says what failed, and never holds the output.
fn read_key(child: &mut Child, timeout: Duration) -> std::result::Result<WrappingKey, String> {
    let unread = |e: io::Error| format!("gave an output that does not read: {e}");
    let deadline = Instant::now() + timeout;
    let mut stdout = child.stdout.take().ok_or("has no output")?;
    set_nonblocking(&stdout).map_err(unread)?;
    // The byte after the bound shows an output that is too long. The buffer
    // never grows, so it leaves no copy of the key text in freed memory.
    let mut output = Zeroizing::new([0; MAX_OUTPUT + 1]);
    let mut len = 0;
    let mut closed = false;
    loop {
        // This check comes before the read. The read after the end of the
        // command then finds all that the command wrote.
        let status = child
            .try_wait()
            .map_err(|e| format!("cannot be waited for: {e}"))?;
        if let Some(status) = status.filter(|status| !status.success()) {
            return Err(format!("failed: {status}"));
        }
        while !closed {
            match stdout.read(&mut output[len..]) {
                Ok(0) => closed = true,
                Ok(read) => len += read,
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(unread(e)),
            }
            if len > MAX_OUTPUT {
                return Err(format!("printed more than {MAX_OUTPUT} bytes"));
            }
        }
        if status.is_some() {
            // The start of a key text is never a key text itself.
            if let Ok(key) = WrappingKey::parse(&output[..len]) {
                return Ok(key);
            }
            if closed {
                return Err(
                    "did not print a key text: 64 hexadecimal digits or the base64 of 32 bytes"
                        .to_owned(),
                );
            }
        }
        if Instant::now() >= deadline {
            let seconds = timeout.as_secs();
            return Err(match status {
                None => format!("ran for more than {seconds} seconds and was killed"),
                Some(_) => format!(
                    "ended without a key text, and a process that it started kept its output \
                     open for more than {seconds} seconds"
                ),
            });
        }
        std::thread::sleep(POLL);
    }
}

/// Make each read of `stdout` return at once, with `WouldBlock` when the
/// pipe is empty.
fn set_nonblocking(stdout: &ChildStdout) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: the descriptor belongs to `stdout`, which stays open for the
    // call. `F_SETFL` takes an integer and reads no memory of the process.
    #[allow(unsafe_code)]
    let done = unsafe { libc::fcntl(stdout.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
    if done == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

    fn expected() -> WrappingKey {
        WrappingKey::from_bytes(std::array::from_fn(|i| i as u8))
    }

    /// Write `body` as an executable script in a new directory, and return
    /// its path. A child process writes the file. A file that this process
    /// opens for writing can stay open in a child that another test starts,
    /// and Linux then refuses to run it.
    fn script(name: &str, body: &str) -> (crate::testing::TempDir, PathBuf) {
        let dir = crate::testing::fresh_dir(name);
        let path = dir.path().join("key");
        let written = Command::new("/bin/sh")
            .args(["-c", "printf '%s' \"$1\" > \"$0\" && chmod 700 \"$0\""])
            .arg(&path)
            .arg(format!("#!/bin/sh\n{body}\n"))
            .status()
            .unwrap();
        assert!(written.success(), "{written}");
        (dir, path)
    }

    #[test]
    fn a_command_prints_the_key_text() {
        let (_dir, path) = script("key-command", &format!("echo {HEX}"));
        assert_eq!(run(path.to_str().unwrap(), TIMEOUT).unwrap(), expected());
    }

    #[test]
    fn a_command_takes_arguments_and_runs_with_no_shell() {
        let (_dir, path) = script("key-command-args", "echo \"$1\"; echo \"$2\" >&2");
        let command = format!("{} {HEX} $HOME", path.display());
        assert_eq!(run(&command, TIMEOUT).unwrap(), expected());
    }

    #[test]
    fn a_failed_command_names_the_program_and_never_the_output() {
        let cases = [
            ("key-fails", format!("echo {HEX}; exit 3"), "exit status: 3"),
            (
                "key-long",
                format!("for i in $(seq 70); do echo {HEX}; done"),
                "more than 4096",
            ),
            (
                "key-text",
                "echo not-a-key".to_owned(),
                "did not print a key text",
            ),
        ];
        for (name, body, says) in cases {
            let (_dir, path) = script(name, &body);
            match run(path.to_str().unwrap(), TIMEOUT) {
                Err(ZoeError::KeySource(text)) => {
                    assert!(text.contains(path.to_str().unwrap()), "{text}");
                    assert!(text.contains(says), "{text}");
                    assert!(!text.contains(HEX) && !text.contains("not-a-key"), "{text}");
                }
                other => panic!("{name}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_command_that_runs_too_long_is_killed() {
        let (_dir, path) = script("key-slow", "sleep 20");
        let start = Instant::now();
        match run(path.to_str().unwrap(), Duration::from_millis(200)) {
            Err(ZoeError::KeySource(text)) => assert!(text.contains("killed"), "{text}"),
            other => panic!("{other:?}"),
        }
        assert!(start.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn a_process_that_keeps_the_output_open_does_not_hold_the_key_back() {
        let (_dir, path) = script("key-left-behind", &format!("sleep 20 &\necho {HEX}"));
        let start = Instant::now();
        assert_eq!(run(path.to_str().unwrap(), TIMEOUT).unwrap(), expected());
        assert!(start.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn the_timeout_covers_the_read_of_the_output() {
        let (_dir, path) = script("key-never-ends", "sleep 20 &\necho not-a-key");
        let start = Instant::now();
        match run(path.to_str().unwrap(), Duration::from_secs(2)) {
            Err(ZoeError::KeySource(text)) => {
                assert!(text.contains("kept its output open"), "{text}");
                assert!(!text.contains("not-a-key"), "{text}");
            }
            other => panic!("{other:?}"),
        }
        assert!(start.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn a_process_of_the_command_can_print_the_key_after_its_end() {
        // The background process prints when the call has taken the status
        // of the script: until then, the process id of the script exists.
        let body = format!("(while kill -0 $$ 2>/dev/null; do :; done; echo {HEX}) &");
        let (_dir, path) = script("key-late", &body);
        assert_eq!(run(path.to_str().unwrap(), TIMEOUT).unwrap(), expected());
    }

    #[test]
    fn a_command_that_fills_the_pipe_fails_on_the_size_and_is_reaped() {
        let (_dir, path) = script(
            "key-fills-pipe",
            "echo $$ > \"$0.pid\"\nexec head -c 1000000 /dev/zero",
        );
        match run(path.to_str().unwrap(), TIMEOUT) {
            Err(ZoeError::KeySource(text)) => assert!(text.contains("more than 4096"), "{text}"),
            other => panic!("{other:?}"),
        }
        // A process that nobody waited for still takes the signal 0.
        let pid = std::fs::read_to_string(path.with_extension("pid")).unwrap();
        let alive = Command::new("/bin/sh")
            .args(["-c", "kill -0 \"$0\"", pid.trim()])
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(
            !alive.success(),
            "the process {} is still there",
            pid.trim()
        );
    }

    #[test]
    fn a_missing_program_and_an_empty_command_fail() {
        assert!(matches!(
            run("/nonexistent/zoe-key", TIMEOUT),
            Err(ZoeError::KeySource(_))
        ));
        assert!(matches!(run("  ", TIMEOUT), Err(ZoeError::KeySource(_))));
    }

    #[test]
    fn a_key_file_holds_the_key_text() {
        let dir = crate::testing::fresh_dir("key-file");
        let path = dir.path().join("key");
        std::fs::write(&path, format!("{HEX}\n")).unwrap();
        assert_eq!(KeySource::File(path.clone()).read().unwrap(), expected());
        std::fs::write(&path, b"secret but not a key").unwrap();
        match KeySource::File(path).read() {
            Err(ZoeError::KeySource(text)) => assert!(!text.contains("secret"), "{text}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_store_names_one_source_at_most() {
        let names = EnvNames {
            key: "ZOE_TEST_UNSET_KEY",
            file: "ZOE_TEST_UNSET_KEY_FILE",
            command: "ZOE_TEST_UNSET_KEY_COMMAND",
        };
        let path = Path::new("/run/secrets/zoe");
        assert!(matches!(
            KeySource::choose(Some(path), Some("vault"), names),
            Err(ZoeError::KeySource(_))
        ));
        assert_eq!(
            KeySource::choose(Some(path), None, names).unwrap(),
            Some(KeySource::File(path.to_owned()))
        );
        assert_eq!(KeySource::choose(None, None, names).unwrap(), None);
    }

    #[test]
    fn the_debug_of_a_source_holds_no_key_text() {
        let text = KeySource::Text("ZOE_ENCRYPTION_KEY", Zeroizing::new(HEX.to_owned()));
        assert_eq!(format!("{text:?}"), "KeySource::Text(ZOE_ENCRYPTION_KEY)");
        let command = KeySource::Command(format!("print-key {HEX}"));
        assert_eq!(format!("{command:?}"), "KeySource::Command(print-key)");
    }
}
