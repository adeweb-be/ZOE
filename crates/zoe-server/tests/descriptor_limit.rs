//! Acceptance test of `zoe serve` at its limit of open files.
//!
//! Each connection holds a file descriptor. At the limit of the process,
//! each accept fails at once, and the clients wait in the queue of the
//! socket. The accept loops of the ZEO port, of the admin port and of the
//! MCP listener wait after such a failure, and each logs at most one line in
//! some seconds. The server closes the connections that did not register
//! after 10 seconds, so a client that waited is served, and its commit with
//! a blob passes.
//!
//! At its start, the server raises its soft limit to the hard limit and logs
//! it.
//!
//! The shell sets the limits of the server process only, before it becomes
//! the server.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

mod common;

use common::{
    Conn, TIMEOUT, Value, ZOE, begin, clear_zoe_env, fresh_dir, load, new_oids, p64, record, s,
    spawn_until_output, u64_of,
};

/// A `zoe serve` process whose limits a shell set, with its log lines in a
/// file. The drop kills it.
struct Limited {
    child: Child,
    stdout: BufReader<ChildStdout>,
    log: PathBuf,
}

impl Limited {
    /// Start the server on the store in `dir` with `args`, after the shell
    /// command `limits`.
    fn start(dir: &Path, limits: &str, args: &[&str]) -> Self {
        let log = dir.join("stderr.log");
        let mut command = Command::new("sh");
        clear_zoe_env(&mut command)
            .args(["-c", &format!("{limits} && exec \"$0\" \"$@\""), ZOE])
            .args(["serve", "--path", s(&dir.join("store"))])
            .args(["--listen", "127.0.0.1:0"])
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(File::create(&log).unwrap());
        let (child, stdout) = spawn_until_output(&mut command);
        Self { child, stdout, log }
    }

    /// Return the address of the next line of stdout, which starts with
    /// `name`.
    fn address(&mut self, name: &str) -> SocketAddr {
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        let addr = line.trim().strip_prefix(name).map(str::trim);
        let addr = addr.unwrap_or_else(|| panic!("{line:?} is not the address of {name}"));
        addr.parse().unwrap()
    }

    /// Return the log lines that hold each text of `texts`.
    fn lines(&self, texts: &[&str]) -> Vec<String> {
        let log = std::fs::read_to_string(&self.log).unwrap();
        let holds = |line: &&str| texts.iter().all(|text| line.contains(text));
        log.lines().filter(holds).map(str::to_owned).collect()
    }

    /// Wait for a log line that holds each text of `texts`.
    fn wait_for_line(&self, texts: &[&str]) {
        let deadline = Instant::now() + TIMEOUT;
        while self.lines(texts).is_empty() {
            assert!(Instant::now() < deadline, "no log line with {texts:?}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Limited {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Commit an object with a blob through `conn`, and load it.
fn commit_a_blob(conn: &mut Conn) {
    let oid = new_oids(conn, 1)[0];
    let data = record(b"with a blob");
    let store = vec![p64(oid), p64(0), Value::Binary(data.clone()), 1.into()];
    begin(conn, 1);
    conn.send_async("storea", store.clone());
    conn.send_async("storeBlobStart", vec![]);
    conn.send_async("storeBlobChunk", vec![Value::Binary(vec![7; 100_000])]);
    conn.send_async("storeBlobEnd", store);
    conn.call("vote", vec![1.into()]).unwrap();
    let tid = u64_of(&conn.call("tpc_finish", vec![1.into()]).unwrap());
    assert_eq!(load(conn, oid).unwrap(), (data, tid));
}

#[test]
fn silent_connections_past_the_limit_flood_no_log_and_a_client_after_them_commits_a_blob() {
    let dir = fresh_dir("silent");
    let ports = [
        "--admin-listen",
        "127.0.0.1:0",
        "--mcp-listen",
        "127.0.0.1:0",
    ];
    let mut server = Limited::start(&dir, "ulimit -n 128", &ports);
    let admin = server.address("admin");
    let mcp = server.address("mcp");
    let addr = server.address("listening");

    // The kernel completes each connection, also those that the server
    // cannot accept. Then the two other ports find no free descriptor.
    let connect = |addr| TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    let _silent: Vec<TcpStream> = (0..160).map(|_| connect(addr)).collect();
    server.wait_for_line(&["accept failed", "zeo"]);
    let _probe = connect(admin);
    let _session = connect(mcp);
    server.wait_for_line(&["accept failed", "admin"]);
    server.wait_for_line(&["accept failed", "mcp"]);

    // Each loop logs at most one line in the second of the measure.
    let before = server.lines(&["accept failed"]).len();
    std::thread::sleep(Duration::from_secs(1));
    let lines = server.lines(&["accept failed"]).len() - before;
    assert!(lines <= 3, "{lines} lines in one second");

    // The silent peers keep their connections open. The server closes them,
    // then accepts the client that waits behind them.
    let mut conn = Conn::open(addr);
    conn.register("1", false).unwrap();
    commit_a_blob(&mut conn);
}

#[test]
fn the_start_raises_the_soft_limit_to_the_hard_limit_and_logs_it() {
    let dir = fresh_dir("raised");
    let mut server = Limited::start(&dir, "ulimit -n 512 && ulimit -Sn 64", &[]);
    let addr = server.address("listening");
    let lines = server.lines(&["the limit of open files", "limit=512", "before=64"]);
    assert_eq!(lines.len(), 1, "{lines:?}");

    // More clients than the soft limit of the start.
    let clients: Vec<Conn> = (0..100)
        .map(|_| {
            let mut conn = Conn::open(addr);
            conn.register("1", false).unwrap();
            conn
        })
        .collect();
    drop(clients);
}
