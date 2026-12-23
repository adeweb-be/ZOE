//! The servers of a run: `zoe serve` alone, and two of them as a pair. All
//! of them run on this machine, on ports of 127.0.0.1.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use zoe_core::{Flavour, Oid, Store, Tid};

use super::fail;
use super::writers::{Load, Span, Writers};
use crate::catalog::server::{log_path, sample, scrape};
use crate::load::Value;
use crate::pack::commit;
use crate::process::Process;

/// The time between two looks at a server that must reach a state.
const LOOK: Duration = Duration::from_millis(20);

/// The durable namespace of the rows of a store.
const NAMESPACE: &str = "bench";

/// The rows of one transaction of the build of a store.
const ROWS_PER_TXN: usize = 10_000;

/// Where a run finds the binary, and where it writes.
#[derive(Clone, Debug)]
pub struct Places {
    /// The `zoe` binary.
    pub binary: PathBuf,
    /// A new or empty directory for the stores of the run.
    pub dir: PathBuf,
    /// A new or empty directory for the store of the standby, such as one
    /// on a second disk. `None` puts it into `dir`.
    pub standby_dir: Option<PathBuf>,
}

impl Places {
    /// Make the directories. Fail when one of them holds something.
    pub fn prepare(&self) -> Result<(), String> {
        for dir in self.dirs() {
            fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
            if fs::read_dir(dir).map_err(fail)?.next().is_some() {
                return Err(format!("{} is not empty", dir.display()));
            }
        }
        Ok(())
    }

    /// Remove what the run wrote into the directories.
    pub fn clear(&self) -> io::Result<()> {
        for dir in self.dirs() {
            fs::remove_dir_all(dir)?;
            fs::create_dir(dir)?;
        }
        Ok(())
    }

    /// Return the store of the standby.
    pub fn standby(&self) -> PathBuf {
        let dir = self.standby_dir.as_ref().unwrap_or(&self.dir);
        dir.join("standby")
    }

    /// Tell if both stores of a pair are on one filesystem.
    pub fn same_filesystem(&self) -> io::Result<bool> {
        use std::os::unix::fs::MetadataExt;
        let Some(standby) = &self.standby_dir else {
            return Ok(true);
        };
        Ok(fs::metadata(&self.dir)?.dev() == fs::metadata(standby)?.dev())
    }

    fn dirs(&self) -> impl Iterator<Item = &Path> {
        [Some(&self.dir), self.standby_dir.as_ref()]
            .into_iter()
            .flatten()
            .map(PathBuf::as_path)
    }
}

/// Build a store in `dir` with `objects` objects and `rows` rows of a
/// namespace, each of `size` bytes. Return the oids of the objects.
pub fn build(dir: &Path, objects: usize, rows: usize, size: usize) -> Result<Vec<Oid>, String> {
    let store = Store::open(dir).map_err(fail)?;
    let mut value = Value::new(u64::MAX, size);
    let mut oids = Vec::with_capacity(objects);
    let mut records = Vec::with_capacity(objects);
    for _ in 0..objects {
        let oid = store.new_oid().map_err(fail)?;
        oids.push(oid);
        records.push((oid, Tid::ZERO, value.next_record()));
    }
    commit(&store, records).map_err(fail)?;
    for start in (0..rows).step_by(ROWS_PER_TXN) {
        let mut txn = store.tpc_begin(b"bench", b"rows", b"").map_err(fail)?;
        for row in start..rows.min(start + ROWS_PER_TXN) {
            let key = (row as u64).to_be_bytes();
            let value = value.next_bytes();
            txn.kv_set(Flavour::Durable, NAMESPACE, &key, &value, None)
                .map_err(fail)?;
        }
        txn.vote().map_err(fail)?;
        txn.finish().map_err(fail)?;
    }
    Ok(oids)
}

/// Return a port of 127.0.0.1 that no socket holds now. The two servers of
/// a pair name the port of each other, so both ports are known first.
fn free_port() -> Result<SocketAddr, String> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(fail)?;
    listener.local_addr().map_err(fail)
}

/// A server that runs. The drop kills it with SIGKILL.
pub struct Node {
    process: Process,
    /// The address for the clients. `None` on a standby, which takes none.
    pub addr: Option<SocketAddr>,
    /// The address of the admin port.
    pub admin: SocketAddr,
}

impl Node {
    /// Start a server without a peer on `store`.
    pub fn single(binary: &Path, store: &Path) -> Result<Node, String> {
        Node::ready(spawn(binary, store, &[])?)
    }

    /// Wait until `process` says which role it has.
    fn ready(process: Process) -> Result<Node, String> {
        let address = |text: &str| -> Result<SocketAddr, String> {
            text.trim().parse().map_err(|e| format!("{text}: {e}"))
        };
        let mut admin = None;
        let addr = loop {
            let line = process.next_line()?;
            match line.split_once(' ') {
                Some(("admin", rest)) => admin = Some(address(rest)?),
                Some(("listening", rest)) => break Some(address(rest)?),
                Some(("standby", _)) => break None,
                _ => {}
            }
        };
        Ok(Node {
            process,
            addr,
            admin: admin.ok_or("zoe serve gave no admin address")?,
        })
    }

    /// Wait until the server wrote each commit of its log into its tables.
    pub async fn settle(&self, timeout: Duration) -> Result<(), String> {
        self.reach("zoe_backlog_bytes", 0.0, timeout).await
    }

    /// Wait until the sample `name` of the metrics is `value`.
    async fn reach(&self, name: &str, value: f64, timeout: Duration) -> Result<(), String> {
        let deadline = Instant::now() + timeout;
        let log = self.process.log.display();
        loop {
            let text = scrape(self.admin)
                .await
                .map_err(|e| format!("{log}: the server does not answer: {e}"))?;
            let now = sample(&text, name, &[]);
            if now == Some(value) {
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err(format!(
                    "{log}: {name} is {now:?} and not {value} after {timeout:?}"
                ));
            }
            tokio::time::sleep(LOOK).await;
        }
    }

    /// Stop the server, with a clean close of its store.
    pub fn stop(self) {
        self.process.stop();
    }
}

/// Start a server on `store`, with `args` after its own ones.
fn spawn(binary: &Path, store: &Path, args: &[String]) -> Result<Process, String> {
    let mut all: Vec<OsString> = vec!["--path".into(), store.into()];
    let ports = ["--listen", "127.0.0.1:0", "--admin-listen", "127.0.0.1:0"];
    all.extend(ports.map(OsString::from));
    all.extend(args.iter().map(OsString::from));
    Process::serve(binary, all, &log_path(store))
}

/// The time that a standby took to come back.
#[derive(Clone, Copy, Debug)]
pub struct Return {
    /// From the spawn of the standby to its first line about its role: its
    /// store is open.
    pub opened: Duration,
    /// From the spawn of the standby until the leader has it in sync.
    pub live: Duration,
}

/// A leader and its standby. Each has a port of its own for the stream.
pub struct Pair {
    binary: PathBuf,
    standby_store: PathBuf,
    leader_port: SocketAddr,
    standby_port: SocketAddr,
    /// `--replication-timeout` of both servers, in seconds.
    timeout: u64,
    /// The longest wait for a state of the pair.
    wait: Duration,
    /// The leader.
    pub leader: Node,
    /// The standby, or `None` while it is away.
    pub standby: Option<Node>,
}

impl Pair {
    /// Start a leader on the store `leader`, and a standby with the empty
    /// store `standby`. Return once the standby is in sync.
    pub async fn start(
        binary: &Path,
        leader: &Path,
        standby: &Path,
        timeout: u64,
        wait: Duration,
    ) -> Result<Pair, String> {
        let (leader_port, standby_port) = (free_port()?, free_port()?);
        // A leader can ask its peer before it takes clients. So both start
        // before the wait for one of them.
        let args = peers(leader_port, standby_port, timeout);
        let leader = spawn(binary, leader, &args)?;
        let args = peers(standby_port, leader_port, timeout);
        let follower = spawn(binary, standby, &args)?;
        let pair = Pair {
            binary: binary.to_owned(),
            standby_store: standby.to_owned(),
            leader_port,
            standby_port,
            timeout,
            wait,
            leader: Node::ready(leader)?,
            standby: Some(Node::ready(follower)?),
        };
        if pair.leader.addr.is_none() {
            return Err("the server with the store does not lead".into());
        }
        pair.in_sync().await?;
        Ok(pair)
    }

    /// Return the address of the leader for the clients.
    pub fn addr(&self) -> SocketAddr {
        self.leader.addr.expect("a leader takes clients")
    }

    /// Wait until each commit waits for the standby, and the standby holds
    /// what a client saw.
    pub async fn in_sync(&self) -> Result<(), String> {
        let name = "zoe_replication_in_sync";
        self.leader.reach(name, 1.0, self.wait).await
    }

    /// Stop the standby. Return once the leader acknowledges alone: it
    /// gives the reply of a commit that no standby holds.
    pub async fn leave(&mut self, oids: &[Oid]) -> Result<(), String> {
        if let Some(standby) = self.standby.take() {
            standby.stop();
        }
        let name = "zoe_replication_in_sync";
        self.leader.reach(name, 0.0, self.wait).await?;
        let one = Load::small(1, 1, 1);
        let mut writer = Writers::connect(self.addr(), &one, oids).await?;
        writer.write(Span::Count(1)).await?;
        writer.close().await;
        Ok(())
    }

    /// Start the standby again. With `empty`, it has lost its store.
    pub async fn come_back(&mut self, empty: bool) -> Result<Return, String> {
        if empty {
            fs::remove_dir_all(&self.standby_store).map_err(fail)?;
        }
        let args = peers(self.standby_port, self.leader_port, self.timeout);
        let process = spawn(&self.binary, &self.standby_store, &args)?;
        let started = process.started;
        self.standby = Some(Node::ready(process)?);
        let opened = started.elapsed();
        self.in_sync().await?;
        Ok(Return {
            opened,
            live: started.elapsed(),
        })
    }

    /// Wait until both servers wrote their log into their tables.
    pub async fn settle(&self) -> Result<(), String> {
        for node in [Some(&self.leader), self.standby.as_ref()]
            .into_iter()
            .flatten()
        {
            node.settle(self.wait).await?;
        }
        Ok(())
    }

    /// Stop both servers. The leader stops first, so its standby confirms
    /// its last commits.
    pub fn stop(self) {
        self.leader.stop();
        if let Some(standby) = self.standby {
            standby.stop();
        }
    }
}

/// The options of a server of a pair, whose stream has the port `own` and
/// whose peer has the port `peer`.
fn peers(own: SocketAddr, peer: SocketAddr, timeout: u64) -> [String; 6] {
    [
        "--replication-listen".into(),
        own.to_string(),
        "--peer".into(),
        peer.to_string(),
        "--replication-timeout".into(),
        timeout.to_string(),
    ]
}
