//! Acceptance test of encryption at rest through the `zoe` command (ADR
//! 0065).
//!
//! - `zoe serve` with a key file serves a ZEO client, and no file of the
//!   store folder holds the pickle or the description of a commit, while
//!   the server runs and after it stops. The same scan of a plain store
//!   finds them.
//! - The key never appears in a log line of `zoe serve`, in `GET
//!   /metrics`, in the arguments of the process, or in an error message:
//!   a wrong key, a key file that holds no key, a key command that fails,
//!   two sources of the key.
//! - `zoe scrub` runs without the key. `zoe verify` without the key fails
//!   with the error of the key. With the key, it passes.
//! - A table of the config file names the key source of its store.
//! - `zoe rekey` wraps the data key under a new key.
//! - `zoe backup` of an encrypted store needs the key and writes sealed
//!   dumps. `zoe restore` with a key makes an encrypted store from plain
//!   dumps.
//! - `zoe restore` opens sealed dumps with the key of the dumps and seals
//!   the new store under the new key only: the store opens with the new
//!   key and not with the key of the dumps, and no file of the store holds
//!   the key id of the dumps. A wrong key of the dumps makes nothing. The
//!   new key comes from the options and the variables of `zoe rekey`.
//!
//! The python test `test_zoe_encryption.py` checks the arguments of the
//! process that `python -m zoe.serve` starts.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Output, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use zoe_core::crypt::WrappingKey;
use zoe_core::{Oid, Options, Store, Tid};

mod common;

use common::{
    Conn, Server, ZOE, assert_exit, clear_zoe_env, commit, fresh_dir, load, new_oids, record, s,
    spawn_lock, spawn_until_output, zoe,
};

/// The value that each test commits. It is the needle of the byte scans.
const MARKER: &[u8] = b"encryption-marker-of-the-client";

/// The class of the pickle that `record` makes.
const CLASS: &[u8] = b"persistent.mapping";

/// The description of each transaction of the raw client.
const DESCRIPTION: &[u8] = b"description";

/// Return a new key text: 64 hexadecimal digits, made at run time from the
/// clock, the process and `n`.
fn key_text(n: u8) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let mut state = nanos ^ u64::from(std::process::id()) ^ (u64::from(n) << 56);
    (0..32)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            format!("{:02x}", (state >> 56) as u8)
        })
        .collect()
}

/// Return the 32 bytes of the key text `hex`.
fn key_bytes(hex: &str) -> Vec<u8> {
    (0..32)
        .map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap())
        .collect()
}

/// Return the standard base64 of `bytes`, with its padding.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        for i in 0..4 {
            if i <= chunk.len() {
                text.push(ALPHABET[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                text.push('=');
            }
        }
    }
    text
}

/// Return each form of the key text `hex` that a leak can take: the hex
/// text in both cases, the base64 text, the raw bytes, and the first half
/// of the hex text.
fn forms(hex: &str) -> Vec<Vec<u8>> {
    let bytes = key_bytes(hex);
    vec![
        hex.as_bytes().to_vec(),
        hex.to_uppercase().into_bytes(),
        base64(&bytes).into_bytes(),
        hex.as_bytes()[..32].to_vec(),
        bytes,
    ]
}

/// Tell if `haystack` holds `needle`.
fn holds(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// Check that `text` holds no form of any key of `keys`.
fn assert_no_key(text: &[u8], keys: &[&str], what: &str) {
    for key in keys {
        for form in forms(key) {
            assert!(
                !holds(text, &form),
                "{what} holds a key:\n{}",
                String::from_utf8_lossy(text)
            );
        }
    }
}

/// Write the key text `hex` with a line feed in the file `path`.
fn write_key(path: &Path, hex: &str) {
    std::fs::write(path, format!("{hex}\n")).unwrap();
}

/// Return the bytes of every file under `dir`, with their paths.
fn files_of(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(dir) = todo.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else if let Ok(bytes) = std::fs::read(&path) {
                files.push((path, bytes));
            }
        }
    }
    files
}

/// Return the paths of the files under `dir` that hold `needle`.
fn holders(dir: &Path, needle: &[u8]) -> Vec<PathBuf> {
    files_of(dir)
        .into_iter()
        .filter(|(_, bytes)| holds(bytes, needle))
        .map(|(path, _)| path)
        .collect()
}

/// Check that no file under `store` holds the marker, the class or the
/// description of a commit.
fn assert_sealed(store: &Path, when: &str) {
    for needle in [MARKER, CLASS, DESCRIPTION] {
        let found = holders(store, needle);
        assert!(
            found.is_empty(),
            "{when}: {:?} is in plain bytes in {found:?}",
            String::from_utf8_lossy(needle)
        );
    }
}

/// Commit one record that holds the marker through `conn`, and read it
/// back. Return its oid.
fn commit_marker(conn: &mut Conn, txn: i64) -> u64 {
    let oid = new_oids(conn, 1)[0];
    let data = record(MARKER);
    commit(conn, txn, &[(oid, 0, data.clone())]).unwrap();
    assert_eq!(load(conn, oid).unwrap().0, data);
    oid
}

/// A `zoe serve` process whose stderr goes to a file.
struct Logged {
    child: Child,
    _stdout: BufReader<ChildStdout>,
    addr: SocketAddr,
    admin: SocketAddr,
}

impl Logged {
    /// Start `zoe serve` with `args`, an admin port and the variables
    /// `env`. Its stderr goes to `log`.
    fn start(args: &[&str], env: &[(&str, &str)], log: &Path) -> Logged {
        let mut command = Command::new(ZOE);
        clear_zoe_env(&mut command)
            .arg("serve")
            .args(args)
            .args(["--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0"])
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(File::create(log).unwrap());
        let (child, mut stdout) = spawn_until_output(&mut command);
        let mut admin = None;
        let addr = loop {
            let mut line = String::new();
            assert!(
                stdout.read_line(&mut line).unwrap() > 0,
                "zoe serve stopped:\n{}",
                std::fs::read_to_string(log).unwrap_or_default()
            );
            let line = line.trim_end();
            if let Some(addr) = line.strip_prefix("admin ") {
                admin = Some(addr.parse().unwrap());
            } else if let Some(addr) = line.strip_prefix("listening ") {
                break addr.parse().unwrap();
            }
        };
        Logged {
            child,
            _stdout: stdout,
            addr,
            admin: admin.expect("no admin port"),
        }
    }

    /// Return the arguments of the process, as the system shows them.
    fn arguments(&self) -> Vec<u8> {
        let pid = self.child.id();
        if let Ok(bytes) = std::fs::read(format!("/proc/{pid}/cmdline")) {
            return bytes;
        }
        let _spawn = spawn_lock();
        let output = Command::new("ps")
            .args(["-ww", "-o", "args=", "-p", &pid.to_string()])
            .output()
            .unwrap();
        assert!(output.status.success(), "ps failed");
        assert!(!output.stdout.is_empty(), "ps shows no arguments");
        output.stdout
    }

    /// Stop the server with SIGTERM, so that it closes its stores cleanly.
    fn stop(mut self) {
        let sent = {
            let _spawn = spawn_lock();
            Command::new("kill")
                .args(["-TERM", &self.child.id().to_string()])
                .status()
                .unwrap()
        };
        assert!(sent.success());
        let status = self.child.wait().unwrap();
        assert!(status.success(), "zoe serve stopped with {status}");
    }
}

impl Drop for Logged {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Return the body of `GET path` on the admin port `addr`.
fn get(addr: SocketAddr, path: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(10)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    assert!(response.starts_with(b"HTTP/1.1 200"), "GET {path} failed");
    response
}

/// Return the stdout and the stderr of `output`.
fn streams(output: &Output) -> Vec<u8> {
    [output.stdout.as_slice(), output.stderr.as_slice()].concat()
}

/// Return the stderr of `output` as text.
fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// Make an encrypted store in `store` with the key file `key_file`, with
/// one commit of the marker.
fn encrypted_store(store: &Path, key_file: &Path) {
    let server = Server::start(
        &["--path", s(store), "--encryption-key-file", s(key_file)],
        &[],
    );
    commit_marker(&mut server.client("1"), 1);
}

#[test]
fn serve_with_a_key_file_writes_no_pickle_and_shows_no_key() {
    let dir = fresh_dir("serve");
    let hex = key_text(1);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let store = dir.join("store");
    let log = dir.join("stderr.log");

    let server = Logged::start(
        &[
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&key_file),
            "--log-format",
            "json",
        ],
        &[],
        &log,
    );
    let mut conn = Conn::open(server.addr);
    conn.register("1", false).unwrap();
    let oid = commit_marker(&mut conn, 1);
    assert_sealed(&store, "while the server runs");
    assert_no_key(&get(server.admin, "/metrics"), &[&hex], "GET /metrics");
    assert_no_key(&server.arguments(), &[&hex], "the arguments of zoe serve");
    drop(conn);
    server.stop();
    assert_sealed(&store, "after the stop");
    assert_no_key(&std::fs::read(&log).unwrap(), &[&hex], "the log");

    // The store opens again with the key from the environment, and gives
    // the record back.
    let server = Logged::start(
        &["--path", s(&store)],
        &[("ZOE_ENCRYPTION_KEY", hex.as_str())],
        &log,
    );
    let mut conn = Conn::open(server.addr);
    conn.register("1", false).unwrap();
    assert_eq!(load(&mut conn, oid).unwrap().0, record(MARKER));
    assert_no_key(&get(server.admin, "/metrics"), &[&hex], "GET /metrics");
    drop(conn);
    server.stop();
    assert_no_key(&std::fs::read(&log).unwrap(), &[&hex], "the log");

    // The same scan of a plain store finds the marker, the class and the
    // description.
    let plain = dir.join("plain");
    let server = Server::path(&plain);
    commit_marker(&mut server.client("1"), 1);
    drop(server);
    for needle in [MARKER, CLASS, DESCRIPTION] {
        assert!(
            !holders(&plain, needle).is_empty(),
            "the scan of a plain store misses {:?}",
            String::from_utf8_lossy(needle)
        );
    }
}

#[test]
fn verify_needs_the_key_and_scrub_does_not() {
    let dir = fresh_dir("verify");
    let hex = key_text(2);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let store = dir.join("store");
    encrypted_store(&store, &key_file);

    let without = zoe(&["verify", "--path", s(&store)], &[]);
    assert_exit(&without, 1, "verify without the key");
    assert!(
        stderr(&without).contains("the store is encrypted: give its key"),
        "{}",
        stderr(&without)
    );

    let scrub = zoe(&["scrub", "--path", s(&store)], &[]);
    assert_exit(&scrub, 0, "scrub without the key");
    assert_no_key(&streams(&scrub), &[&hex], "the output of zoe scrub");

    let with = zoe(
        &[
            "verify",
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&key_file),
        ],
        &[],
    );
    assert_exit(&with, 0, "verify with the key file");
    for env in [
        ("ZOE_ENCRYPTION_KEY", hex.clone()),
        ("ZOE_ENCRYPTION_KEY_FILE", s(&key_file).to_owned()),
    ] {
        let with = zoe(&["verify", "--path", s(&store)], &[(env.0, env.1.as_str())]);
        assert_exit(&with, 0, env.0);
        assert_no_key(&streams(&with), &[&hex], env.0);
    }
    let pack = zoe(&["pack", "--path", s(&store), "--days", "0"], &[]);
    assert_exit(&pack, 1, "pack without the key");
    let pack = zoe(
        &[
            "pack",
            "--path",
            s(&store),
            "--days",
            "0",
            "--encryption-key-file",
            s(&key_file),
        ],
        &[],
    );
    assert_exit(&pack, 0, "pack with the key file");
}

#[test]
fn no_error_message_holds_a_key() {
    let dir = fresh_dir("errors");
    let hex = key_text(3);
    let wrong = key_text(4);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let wrong_file = dir.join("wrong");
    write_key(&wrong_file, &wrong);
    let store = dir.join("store");
    encrypted_store(&store, &key_file);
    let keys = [hex.as_str(), wrong.as_str()];

    // A wrong key, for a tool and for the server.
    let output = zoe(
        &[
            "verify",
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&wrong_file),
        ],
        &[],
    );
    assert_exit(&output, 1, "verify with a wrong key");
    assert!(stderr(&output).contains("wrong key"), "{}", stderr(&output));
    assert_no_key(&streams(&output), &keys, "the error of a wrong key");
    let output = zoe(
        &[
            "serve",
            "--path",
            s(&store),
            "--listen",
            "127.0.0.1:0",
            "--encryption-key-file",
            s(&wrong_file),
        ],
        &[],
    );
    assert!(!output.status.success(), "zoe serve opened a wrong key");
    assert!(stderr(&output).contains("wrong key"), "{}", stderr(&output));
    assert_no_key(&streams(&output), &keys, "the error of zoe serve");

    // A key file that holds a text that is nearly a key.
    let bad_file = dir.join("bad");
    std::fs::write(&bad_file, format!("zz{}\n", &wrong[2..])).unwrap();
    let output = zoe(
        &[
            "verify",
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&bad_file),
        ],
        &[],
    );
    assert_exit(&output, 1, "verify with a bad key file");
    assert!(
        stderr(&output).contains("encryption key"),
        "{}",
        stderr(&output)
    );
    assert!(
        !holds(&streams(&output), &wrong.as_bytes()[2..34]),
        "the error echoes the key file: {}",
        stderr(&output)
    );

    // A key command that prints the key and fails.
    let script = dir.join("fails.sh");
    std::fs::write(&script, format!("#!/bin/sh\necho {hex}\nexit 3\n")).unwrap();
    let chmod = {
        let _spawn = spawn_lock();
        Command::new("chmod")
            .args(["+x", s(&script)])
            .status()
            .unwrap()
    };
    assert!(chmod.success());
    let output = zoe(
        &[
            "verify",
            "--path",
            s(&store),
            "--encryption-key-command",
            s(&script),
        ],
        &[],
    );
    assert_exit(&output, 1, "verify with a failing key command");
    assert!(stderr(&output).contains("failed"), "{}", stderr(&output));
    assert_no_key(&streams(&output), &keys, "the error of a key command");

    // Two sources of the key in the environment.
    let output = zoe(
        &["verify", "--path", s(&store)],
        &[
            ("ZOE_ENCRYPTION_KEY", hex.as_str()),
            ("ZOE_ENCRYPTION_KEY_FILE", s(&key_file)),
        ],
    );
    assert_exit(&output, 1, "verify with two sources");
    assert_no_key(&streams(&output), &keys, "the error of two sources");

    // A key for a plain store.
    let plain = dir.join("plain");
    drop(Server::path(&plain));
    let output = zoe(
        &[
            "verify",
            "--path",
            s(&plain),
            "--encryption-key-file",
            s(&key_file),
        ],
        &[],
    );
    assert_exit(&output, 1, "verify of a plain store with a key");
    assert!(
        stderr(&output).contains("not encrypted"),
        "{}",
        stderr(&output)
    );
    assert_no_key(&streams(&output), &keys, "the error of a plain store");
}

#[test]
fn a_table_of_the_config_file_names_the_key_of_its_store() {
    let dir = fresh_dir("config");
    let hex = key_text(5);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let script = dir.join("prints.sh");
    std::fs::write(&script, format!("#!/bin/sh\necho {hex}\n")).unwrap();
    let chmod = {
        let _spawn = spawn_lock();
        Command::new("chmod")
            .args(["+x", s(&script)])
            .status()
            .unwrap()
    };
    assert!(chmod.success());
    let config = dir.join("zoe.toml");
    std::fs::write(
        &config,
        format!(
            "[storages.file]\npath = \"{}\"\nencryption-key-file = \"{}\"\n\n\
             [storages.command]\npath = \"{}\"\nencryption-key-command = \"{}\"\n",
            s(&dir.join("file")),
            s(&key_file),
            s(&dir.join("command")),
            s(&script),
        ),
    )
    .unwrap();
    let server = Server::start(
        &["--config", s(&config), "--path", s(&dir.join("plain"))],
        &[],
    );
    for (n, name) in ["file", "command", "1"].into_iter().enumerate() {
        commit_marker(&mut server.client(name), n as i64 + 1);
    }
    drop(server);
    assert_sealed(&dir.join("file"), "the store of the key file");
    assert_sealed(&dir.join("command"), "the store of the key command");
    assert!(!holders(&dir.join("plain"), MARKER).is_empty());
    for name in ["file", "command"] {
        let output = zoe(
            &["verify", "--path", s(&dir.join(name))],
            &[("ZOE_ENCRYPTION_KEY", hex.as_str())],
        );
        assert_exit(&output, 0, name);
    }

    // A table that names two sources fails the start.
    std::fs::write(
        &config,
        format!(
            "[storages.both]\npath = \"{}\"\nencryption-key-file = \"{}\"\n\
             encryption-key-command = \"{}\"\n",
            s(&dir.join("both")),
            s(&key_file),
            s(&script),
        ),
    )
    .unwrap();
    let output = zoe(
        &["serve", "--config", s(&config), "--listen", "127.0.0.1:0"],
        &[],
    );
    assert_exit(&output, 2, "a table with two sources");
}

#[test]
fn rekey_wraps_the_data_key_under_a_new_key() {
    let dir = fresh_dir("rekey");
    let hex = key_text(6);
    let new = key_text(7);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let new_file = dir.join("new");
    write_key(&new_file, &new);
    let store = dir.join("store");
    encrypted_store(&store, &key_file);

    let output = zoe(
        &[
            "rekey",
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&key_file),
        ],
        &[("ZOE_NEW_ENCRYPTION_KEY_FILE", s(&new_file))],
    );
    assert_exit(&output, 0, "rekey");
    assert_no_key(&streams(&output), &[&hex, &new], "the output of rekey");

    let old = zoe(
        &[
            "verify",
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&key_file),
        ],
        &[],
    );
    assert_exit(&old, 1, "verify with the old key");
    assert!(stderr(&old).contains("wrong key"), "{}", stderr(&old));
    let output = zoe(
        &[
            "verify",
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&new_file),
        ],
        &[],
    );
    assert_exit(&output, 0, "verify with the new key");

    let output = zoe(
        &[
            "rekey",
            "--path",
            s(&store),
            "--encryption-key-file",
            s(&new_file),
        ],
        &[],
    );
    assert_exit(&output, 1, "rekey without a new key");
}

#[test]
fn backup_seals_the_dumps_of_an_encrypted_store_and_restore_seals_plain_dumps() {
    let dir = fresh_dir("backup");
    let hex = key_text(8);
    let key_file = dir.join("key");
    write_key(&key_file, &hex);
    let store = dir.join("store");
    encrypted_store(&store, &key_file);

    // Without the key, the backup fails and writes no dump.
    let dumps = dir.join("dumps");
    let output = zoe(&["backup", "--path", s(&store), "--to", s(&dumps)], &[]);
    assert_exit(&output, 1, "backup of an encrypted store without the key");
    assert!(stderr(&output).contains("encrypted"), "{}", stderr(&output));
    assert!(
        !dumps.exists() || files_of(&dumps).is_empty(),
        "backup wrote a dump"
    );
    // With the key, the dumps are sealed.
    let output = zoe(
        &["backup", "--path", s(&store), "--to", s(&dumps)],
        &[("ZOE_ENCRYPTION_KEY_FILE", s(&key_file))],
    );
    assert_exit(&output, 0, "backup of an encrypted store");
    assert!(!files_of(&dumps).is_empty(), "the backup wrote no dump");
    assert_sealed(&dumps, "in the dumps");

    // A plain store, its dumps, and a restore with a key.
    let plain = dir.join("plain");
    let server = Server::path(&plain);
    let oid = commit_marker(&mut server.client("1"), 1);
    drop(server);
    let plain_dumps = dir.join("plain-dumps");
    let output = zoe(
        &["backup", "--path", s(&plain), "--to", s(&plain_dumps)],
        &[],
    );
    assert_exit(&output, 0, "backup of a plain store");
    let target = dir.join("target");
    let output = zoe(
        &[
            "restore",
            "--from",
            s(&plain_dumps),
            "--path",
            s(&target),
            "--encryption-key-file",
            s(&key_file),
        ],
        &[],
    );
    assert_exit(&output, 0, "restore with a key");
    assert_sealed(&target, "after the restore");
    let output = zoe(&["verify", "--path", s(&target)], &[]);
    assert_exit(&output, 1, "verify of the restore without the key");
    let server = Server::start(
        &["--path", s(&target)],
        &[("ZOE_ENCRYPTION_KEY", hex.as_str())],
    );
    let mut conn = server.client("1");
    assert_eq!(load(&mut conn, oid).unwrap().0, record(MARKER));
}

/// Return the key id of the key text `hex`: its bytes and its text.
fn key_id(hex: &str) -> ([u8; 8], String) {
    let id = WrappingKey::parse(hex.as_bytes()).unwrap().key_id();
    (id.0, id.to_string())
}

/// Run `zoe backup` of the store `store` into `dumps`, with the variables
/// `env`.
fn dump(store: &Path, dumps: &Path, env: &[(&str, &str)]) {
    let output = zoe(&["backup", "--path", s(store), "--to", s(dumps)], env);
    assert_exit(&output, 0, "backup");
}

/// Run `zoe restore` from `dumps` into `target` with `keys`, the key
/// options, and the variables `env`.
fn restore(dumps: &Path, target: &Path, keys: &[&str], env: &[(&str, &str)]) -> Output {
    let mut args = vec!["restore", "--from", s(dumps), "--path", s(target)];
    args.extend_from_slice(keys);
    zoe(&args, env)
}

/// Run `zoe verify` on `store` with the key file `key_file`, or without a
/// key.
fn verify(store: &Path, key_file: Option<&Path>) -> Output {
    let mut args = vec!["verify", "--path", s(store)];
    if let Some(file) = key_file {
        args.extend_from_slice(&["--encryption-key-file", s(file)]);
    }
    zoe(&args, &[])
}

/// Check that a restore into `target` made nothing.
fn assert_no_target(target: &Path, what: &str) {
    assert!(!target.exists(), "{what}: the target exists");
    let mut work = target.as_os_str().to_owned();
    work.push(".restore");
    assert!(
        !Path::new(&work).exists(),
        "{what}: the work directory exists"
    );
}

#[test]
fn restore_opens_the_sealed_dumps_with_one_key_and_seals_the_new_store_under_another() {
    let dir = fresh_dir("restore-new-key");
    let (old, new) = (key_text(9), key_text(10));
    let (old_file, new_file) = (dir.join("old"), dir.join("new"));
    write_key(&old_file, &old);
    write_key(&new_file, &new);
    let ((old_id, old_text), (new_id, new_text)) = (key_id(&old), key_id(&new));
    let store = dir.join("store");
    let server = Server::start(
        &["--path", s(&store), "--encryption-key-file", s(&old_file)],
        &[],
    );
    let oid = commit_marker(&mut server.client("1"), 1);
    drop(server);
    let dumps = dir.join("dumps");
    dump(&store, &dumps, &[("ZOE_ENCRYPTION_KEY_FILE", s(&old_file))]);
    assert_sealed(&dumps, "in the dumps");
    assert!(
        !holders(&dumps, &old_id).is_empty(),
        "no key id in the dumps"
    );

    // A wrong key of the dumps fails, and makes nothing.
    let target = dir.join("target");
    let keys = [
        "--encryption-key-file",
        s(&new_file),
        "--new-key-file",
        s(&new_file),
    ];
    let output = restore(&dumps, &target, &keys, &[]);
    assert_exit(&output, 1, "restore with a wrong key of the dumps");
    let text = stderr(&output);
    assert!(text.contains("wrong key"), "{text}");
    assert!(
        text.contains(&old_text) && text.contains(&new_text),
        "{text}"
    );
    assert_no_key(&streams(&output), &[&old, &new], "the output of restore");
    assert_no_target(&target, "a wrong key of the dumps");

    // The key of the dumps opens them, and the new key seals the new store.
    let keys = [
        "--encryption-key-file",
        s(&old_file),
        "--new-key-file",
        s(&new_file),
    ];
    let output = restore(&dumps, &target, &keys, &[]);
    assert_exit(&output, 0, "restore under a new key");
    assert_no_key(&streams(&output), &[&old, &new], "the output of restore");
    assert_sealed(&target, "after the restore under a new key");

    // No file of the new store holds the key id of the dumps, so no row
    // is wrapped under it. The row `encryption` names the new key.
    let found = holders(&target, &old_id);
    assert!(found.is_empty(), "the key id of the dumps is in {found:?}");
    assert!(!holders(&target, &new_id).is_empty(), "no new key id");

    let output = verify(&target, Some(&old_file));
    assert_exit(&output, 1, "verify with the key of the dumps");
    assert!(stderr(&output).contains("wrong key"), "{}", stderr(&output));
    assert_exit(
        &verify(&target, Some(&new_file)),
        0,
        "verify with the new key",
    );
    let server = Server::start(
        &["--path", s(&target)],
        &[("ZOE_ENCRYPTION_KEY", new.as_str())],
    );
    let mut conn = server.client("1");
    assert_eq!(load(&mut conn, oid).unwrap().0, record(MARKER));
}

/// Make a store in `dir` with one record of the marker, encrypted under
/// the key text `hex` or plain, and its dumps in `dumps`.
fn dumped_store(dir: &Path, hex: Option<&str>, dumps: &Path) {
    let options = Options {
        encryption_key: hex.map(|hex| WrappingKey::parse(hex.as_bytes()).unwrap()),
        ..Options::default()
    };
    let store = {
        let _spawn = spawn_lock();
        Store::open_with(dir, options).unwrap()
    };
    let mut txn = store.tpc_begin(b"", DESCRIPTION, b"").unwrap();
    txn.store(Oid(0), Tid::ZERO, &record(MARKER)).unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
    drop(store);
    match hex {
        Some(hex) => dump(dir, dumps, &[("ZOE_ENCRYPTION_KEY", hex)]),
        None => dump(dir, dumps, &[]),
    }
}

#[test]
fn restore_takes_the_key_of_the_new_store_as_rekey_takes_its_new_key() {
    let dir = fresh_dir("restore-new-key-table");
    let (old, new) = (key_text(11), key_text(12));
    let (old_file, new_file) = (dir.join("old"), dir.join("new"));
    write_key(&old_file, &old);
    write_key(&new_file, &new);
    let sealed = dir.join("sealed-dumps");
    dumped_store(&dir.join("sealed"), Some(&old), &sealed);
    let plain = dir.join("plain-dumps");
    dumped_store(&dir.join("plain"), None, &plain);
    let key_of_dumps = ["--encryption-key-file", s(&old_file)];
    let check = |target: &Path, key_file: &Path, what: &str| {
        assert_exit(&verify(target, Some(key_file)), 0, what);
        assert_exit(&verify(target, None), 1, what);
        assert_sealed(target, what);
    };

    // Both new key options are a usage error.
    let target = dir.join("both");
    let command = format!("cat {}", s(&new_file));
    let keys = [
        "--encryption-key-file",
        s(&old_file),
        "--new-key-file",
        s(&new_file),
        "--new-key-command",
        &command,
    ];
    assert_exit(&restore(&sealed, &target, &keys, &[]), 2, "both new keys");
    assert_no_target(&target, "both new keys");
    // Two variables of the new key fail.
    let env = [
        ("ZOE_NEW_ENCRYPTION_KEY_FILE", s(&new_file)),
        ("ZOE_NEW_ENCRYPTION_KEY", new.as_str()),
    ];
    let output = restore(&sealed, &target, &key_of_dumps, &env);
    assert_exit(&output, 1, "two variables of the new key");
    assert_no_key(&streams(&output), &[&old, &new], "the output of restore");
    assert_no_target(&target, "two variables of the new key");

    // The command and each variable give the new key.
    let target = dir.join("command");
    let mut keys = key_of_dumps.to_vec();
    keys.extend_from_slice(&["--new-key-command", &command]);
    assert_exit(&restore(&sealed, &target, &keys, &[]), 0, "a command");
    check(&target, &new_file, "a new key of a command");
    let variables = [
        ("ZOE_NEW_ENCRYPTION_KEY_FILE", s(&new_file)),
        ("ZOE_NEW_ENCRYPTION_KEY_COMMAND", command.as_str()),
        ("ZOE_NEW_ENCRYPTION_KEY", new.as_str()),
    ];
    for (name, value) in variables {
        let target = dir.join(name);
        let output = restore(&sealed, &target, &key_of_dumps, &[(name, value)]);
        assert_exit(&output, 0, name);
        check(&target, &new_file, name);
    }

    // A new key equal to the key of the dumps.
    let target = dir.join("same");
    let keys = [
        "--encryption-key-file",
        s(&old_file),
        "--new-key-file",
        s(&old_file),
    ];
    assert_exit(&restore(&sealed, &target, &keys, &[]), 0, "the same key");
    check(&target, &old_file, "the same key");

    // Sealed dumps with a new key and no key of the dumps fail.
    let target = dir.join("no-key");
    let keys = ["--new-key-file", s(&new_file)];
    let output = restore(&sealed, &target, &keys, &[]);
    assert_exit(&output, 1, "sealed dumps without their key");
    assert!(stderr(&output).contains("encrypted"), "{}", stderr(&output));
    assert_no_target(&target, "sealed dumps without their key");

    // Plain dumps and a new key alone give a store under the new key.
    let target = dir.join("plain-new");
    assert_exit(&restore(&plain, &target, &keys, &[]), 0, "plain dumps");
    check(&target, &new_file, "plain dumps and a new key");
    // Plain dumps take no key of the dumps.
    let target = dir.join("plain-both");
    let keys = [
        "--encryption-key-file",
        s(&old_file),
        "--new-key-file",
        s(&new_file),
    ];
    let output = restore(&plain, &target, &keys, &[]);
    assert_exit(&output, 1, "plain dumps with a key of the dumps");
    assert!(stderr(&output).contains("plain"), "{}", stderr(&output));
    assert_no_key(&streams(&output), &[&old, &new], "the output of restore");
    assert_no_target(&target, "plain dumps with a key of the dumps");
    let env = [("ZOE_ENCRYPTION_KEY", old.as_str())];
    let output = restore(&plain, &target, &["--new-key-file", s(&new_file)], &env);
    assert_exit(&output, 1, "plain dumps with a variable of the key");
    assert_no_target(&target, "plain dumps with a variable of the key");
}
