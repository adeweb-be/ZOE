//! Acceptance test of the roles of a pair of servers (ADR 0075, sections 4
//! to 6): the start, the promotion, the hand-over of the lead, and the
//! return of a server that led.
//!
//! Each test runs two `zoe serve` processes that name each other with
//! `--peer`. At its end, it compares the two stores row by row.
//!
//! - **A switchover** under commits moves the lead and loses no commit.
//! - **A kill of the leader**: `zoe admin promote` fails and says why, and
//!   succeeds with `--leader-is-stopped`. The old leader comes back as a
//!   standby.
//! - **The commits of an old leader** that no standby confirmed go. An old
//!   leader that acknowledged alone stops, and changes nothing.
//! - **A leader that was replaced** while it ran learns it from its peer,
//!   closes its clients and follows.
//! - **A server that waits** for its peer leads when its standby is back, or
//!   when a person says so.
//! - **Two empty servers** wait until a person names the leader.
//! - **Of two standbys**, only the one with the later store takes the lead.
//! - **A pack** of the leader or of its standby that did not end refuses a
//!   switchover, and never a promotion after the loss of the leader. An old
//!   leader that packed more than the new one takes a new copy, so an undo on
//!   the new leader finds each object on both stores.

use std::io;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use zoe_core::testing::{assert_same, commit_all};
use zoe_core::{Oid, Options, Standby, Store, Tid, undo_id};

mod common;

use common::admin::{get_status, id_of, json_of, pack_steps, request, sample};
use common::records::references;
use common::streams::stderr;
use common::{
    Conn, Server, TIMEOUT, Value, assert_exit, begin, commit, finish, fresh_dir, load, open_store,
    record, s, spawn_lock, stage, wait_until, zoe,
};

const LOCAL: &str = "127.0.0.1:0";
const LABELS: &str = "storage=\"1\"";

/// The objects that the clients change.
const OBJECT: u64 = 1;
const OTHER: u64 = 2;

/// The objects that nothing refers to in the store of `Pair::to_pack`.
const GARBAGE: std::ops::Range<u64> = 10..70;

/// The options of a server whose pack takes a minute: one record each second.
const SLOW: [&str; 4] = ["--pack-step", "1", "--pack-pause", "1000"];

/// The time after which a test takes the absence of a reply as final.
const QUIET: Duration = Duration::from_millis(500);

/// A `--replication-timeout` that never ends in a test.
const NEVER: &str = "10m";

/// Return an address that nothing listens on.
fn free_address() -> SocketAddr {
    // The port of a listener that closed is free for the next one.
    TcpListener::bind(LOCAL).unwrap().local_addr().unwrap()
}

/// One server of a pair: its directory and its ports, which stay the same.
struct Node {
    path: PathBuf,
    zeo: SocketAddr,
    replication: SocketAddr,
}

impl Node {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            zeo: free_address(),
            replication: free_address(),
        }
    }

    /// Start the server with the peer at `peer`. A leader waits `timeout`
    /// for its standby.
    fn start(&self, peer: SocketAddr, timeout: &str) -> Server {
        self.start_with(peer, timeout, &[])
    }

    /// Start the server as `start` does, with the options `more`.
    fn start_with(&self, peer: SocketAddr, timeout: &str, more: &[&str]) -> Server {
        let (listen, port) = (self.zeo.to_string(), self.replication.to_string());
        let peer = peer.to_string();
        let args = [
            "--path",
            s(&self.path),
            "--listen",
            &listen,
            "--replication-listen",
            &port,
            "--peer",
            &peer,
            "--replication-timeout",
            timeout,
            "--admin-listen",
            LOCAL,
            "--shutdown-timeout",
            "10",
        ];
        let mut server = Server::start(&[&args[..], more].concat(), &[]);
        // A standby does not print the address.
        server.addr = self.zeo;
        server
    }

    /// Open the store of the server, in any role.
    fn store(&self) -> Store {
        let _spawn = spawn_lock();
        let options = Options {
            open_standby: true,
            ..Options::default()
        };
        Store::open_with(&self.path, options).unwrap()
    }

    /// Check that nothing listens for the clients.
    fn assert_closed(&self) {
        let connected = TcpStream::connect_timeout(&self.zeo, TIMEOUT);
        let error = connected.expect_err("the server takes clients");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }
}

/// Two servers. The store of `a` holds the root and two objects.
struct Pair {
    a: Node,
    b: Node,
}

impl Pair {
    fn new(dir: &Path) -> Self {
        let pair = Self::empty(dir);
        let store = open_store(&pair.a.path);
        let mut txn = store.tpc_begin(b"user", b"create", b"").unwrap();
        for oid in [0, OBJECT, OTHER] {
            txn.store(Oid(oid), Tid::ZERO, &record(b"0")).unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
        pair
    }

    /// Return two servers for the tests of the packs. In the first
    /// transaction of the store of `a`, the root refers to the two objects,
    /// and nothing refers to `GARBAGE`. The second transaction makes `OTHER`
    /// garbage. Return its tid too.
    fn to_pack(dir: &Path) -> (Self, u64) {
        let pair = Self::empty(dir);
        let store = open_store(&pair.a.path);
        let root = references(&[Oid(OBJECT), Oid(OTHER)]);
        let mut writes = vec![(Oid(0), Tid::ZERO, root)];
        let others = [OBJECT, OTHER].into_iter().chain(GARBAGE);
        writes.extend(others.map(|oid| (Oid(oid), Tid::ZERO, record(b"0"))));
        let first = commit_all(&store, &writes);
        let root = (Oid(0), first, references(&[Oid(OBJECT)]));
        let last = commit_all(&store, &[root]);
        (pair, last.0)
    }

    fn empty(dir: &Path) -> Self {
        Self {
            a: Node::new(dir.join("a")),
            b: Node::new(dir.join("b")),
        }
    }

    fn start_a(&self, timeout: &str) -> Server {
        self.a.start(self.b.replication, timeout)
    }

    fn start_b(&self, timeout: &str) -> Server {
        self.b.start(self.a.replication, timeout)
    }

    /// Start `a` as the leader and `b` as its standby. Return them once the
    /// standby is in sync.
    fn start(&self, timeout: &str) -> (Server, Server) {
        self.start_with(timeout, [&[], &[]])
    }

    /// Start the two servers as `start` does, `a` with the first options of
    /// `more` and `b` with the second ones.
    fn start_with(&self, timeout: &str, more: [&[&str]; 2]) -> (Server, Server) {
        let a = self.a.start_with(self.b.replication, timeout, more[0]);
        let b = self.b.start_with(self.a.replication, timeout, more[1]);
        assert!(!a.standby && b.standby);
        wait_in_sync(&a);
        (a, b)
    }
}

/// Wait until the standby of `leader` is in sync. Each commit waits for its
/// confirmation then.
fn wait_in_sync(leader: &Server) {
    let admin = leader.admin.unwrap();
    wait_until("the standby in sync", || {
        sample(admin, "zoe_replication_in_sync", LABELS) == Some(1.0)
    });
}

/// Register a client with `leader`, once its port is open.
fn client(leader: &Server) -> Conn {
    wait_until("the port of the clients", || {
        TcpStream::connect_timeout(&leader.addr, TIMEOUT).is_ok()
    });
    leader.client("1")
}

/// Wait until `standby` knows that its leader does not answer. A promotion
/// then needs the word of a person.
fn wait_no_answer(standby: &Server) {
    // The end of the connection can come a moment after the end of the
    // leader.
    wait_until("the standby lost its leader", || {
        promote(standby, "").1.contains("last contact")
    });
    assert_refused(standby, "", "no_answer");
}

/// Return what `/healthz` says of the storage of `server`.
fn health(server: &Server) -> String {
    let (status, body) = get_status(server.admin.unwrap(), "/healthz");
    assert_eq!(status, 200, "{body}");
    body.trim_end().to_owned()
}

/// Wait until `server` is a standby that takes no client.
fn wait_standby(server: &Server) {
    wait_until("the server follows", || health(server) == "1: standby");
    let (status, _) = get_status(server.admin.unwrap(), "/readyz");
    assert_eq!(status, 503);
}

/// Ask `server` to lead, through its admin port. Return the status and the
/// body of the reply.
fn promote(server: &Server, query: &str) -> (u16, String) {
    let target = format!("/admin/promote{query}");
    let (status, _, body) = request(server.admin.unwrap(), "POST", &target);
    (status, body)
}

/// Promote `server`, which must succeed. Return its term and the last tid
/// before the term.
fn promoted(server: &Server, query: &str) -> (u64, u64) {
    let target = format!("/admin/promote{query}");
    let (status, head, body) = request(server.admin.unwrap(), "POST", &target);
    assert_eq!(status, 200, "{body}");
    wait_until("the new leader is ready", || {
        get_status(server.admin.unwrap(), "/readyz").0 == 200
    });
    let reply = json_of(&head, &body);
    let storage = &reply["storages"][0];
    assert_eq!(storage["storage"], "1");
    let last = id_of(storage["last_tid"].as_str().unwrap());
    (reply["term"].as_u64().unwrap(), last)
}

/// Check that a promotion of `server` fails with `code`. Return its text.
fn assert_refused(server: &Server, query: &str, code: &str) -> String {
    let (status, body) = promote(server, query);
    assert_eq!(status, 409, "{body}");
    assert!(body.contains(&format!("\"error\":\"{code}\"")), "{body}");
    body
}

const STOPPED: &str = "?leader-is-stopped=yes";

/// Commit a change of `oid` through `conn`. Return its tid.
fn change(conn: &mut Conn, oid: u64) -> u64 {
    let (_, serial) = load(conn, oid).unwrap();
    let data = record(serial.to_string().as_bytes());
    commit(conn, 1, &[(oid, serial, data)]).unwrap()
}

/// Undo the transaction `tid` through `conn`.
fn undo(conn: &mut Conn, tid: u64) {
    begin(conn, 1);
    let id = Value::Binary(undo_id(Tid(tid)));
    conn.send_async("undoa", vec![id, Value::from(1)]);
    finish(conn, 1).unwrap();
}

/// Return the arguments of a pack with garbage collection at the last
/// transaction.
fn pack_now() -> Vec<Value> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    vec![Value::F64(now.as_secs_f64()), Value::Boolean(true)]
}

/// Vote a change of `oid` on `conn`, ask for its finish, and check that no
/// reply comes.
fn change_that_waits(conn: &mut Conn, oid: u64) {
    let (_, serial) = load(conn, oid).unwrap();
    begin(conn, 1);
    stage(conn, 1, oid, serial, record(b"nobody confirms it"));
    conn.call("vote", vec![Value::from(1)]).unwrap();
    conn.send_call("tpc_finish", vec![Value::from(1)]);
    let reply = conn.wait_for(".reply", QUIET);
    assert_eq!(reply, None, "a reply before the confirmation");
}

fn stop(mut server: Server) {
    let (status, _) = server.terminate(Duration::from_secs(60));
    assert!(status.success(), "{status}");
}

/// Stop both servers, and check that `leader` led in the last of `terms`,
/// that `standby` is its standby, and that their stores are equal.
fn check(leader: (Server, &Node), standby: (Server, &Node), terms: &[u64]) {
    stop(leader.0);
    stop(standby.0);
    let (leader, standby) = (leader.1.store(), standby.1.store());
    assert_eq!((leader.standby(), leader.solo()), (None, None));
    assert_eq!(standby.standby(), Some(Standby::Complete));
    assert_eq!(standby.identity(), leader.identity());
    let of = |store: &Store| -> Vec<u64> { store.terms().iter().map(|term| term.term).collect() };
    assert_eq!(
        (of(&leader), of(&standby)),
        (terms.to_vec(), terms.to_vec())
    );
    assert_same(&leader, &standby, true, "the two stores");
}

/// Commit to `OBJECT` on `server` until the server ends the connection or
/// refuses a call. Send the tid of each commit that got a reply.
fn commits_until_the_end(server: &Server) -> mpsc::Receiver<u64> {
    let (sender, receiver) = mpsc::channel();
    let mut conn = client(server);
    let (_, mut serial) = load(&mut conn, OBJECT).unwrap();
    thread::spawn(move || {
        // The end of the connection ends the thread with a panic.
        while let Ok(tid) = commit(&mut conn, 1, &[(OBJECT, serial, record(b"a commit"))]) {
            serial = tid;
            let _ = sender.send(tid);
        }
    });
    receiver
}

#[test]
fn a_switchover_under_commits_moves_the_lead_and_loses_no_commit() {
    let dir = fresh_dir("pair-switchover");
    let pair = Pair::new(&dir);
    let (a, b) = pair.start(NEVER);
    pair.b.assert_closed();
    let (mut leader, mut standby) = ((a, &pair.a), (b, &pair.b));
    for term in 2..=5 {
        let commits = commits_until_the_end(&leader.0);
        // The promotion comes while the client commits.
        let mut acknowledged = 0;
        for _ in 0..20 {
            acknowledged = commits.recv_timeout(TIMEOUT).unwrap();
        }
        let (started, last) = promoted(&standby.0, "");
        assert_eq!(started, term);
        acknowledged = commits.iter().last().unwrap_or(acknowledged);
        assert!(acknowledged <= last, "a commit that the new leader lacks");
        wait_standby(&leader.0);
        leader.1.assert_closed();
        (leader, standby) = (standby, leader);
        let mut conn = client(&leader.0);
        assert!(load(&mut conn, OBJECT).unwrap().1 >= acknowledged);
        // The new leader starts alone, and its standby comes back.
        change(&mut conn, OTHER);
        wait_in_sync(&leader.0);
        change(&mut conn, OTHER);
    }
    check(leader, standby, &[1, 2, 3, 4, 5]);
}

#[test]
fn a_person_promotes_the_standby_of_a_leader_that_a_kill_stops() {
    let dir = fresh_dir("pair-failover");
    let pair = Pair::new(&dir);
    let (mut a, b) = pair.start(NEVER);
    let last = change(&mut client(&a), OBJECT);
    // The leader answers, so nobody can say that it is stopped.
    let text = assert_refused(&b, STOPPED, "leader_answers");
    assert!(text.contains("without --leader-is-stopped"), "{text}");
    assert_refused(&a, "", "leads");
    a.kill();

    wait_no_answer(&b);
    let admin = b.admin.unwrap().to_string();
    let command = ["admin", "promote", "--admin", &admin];
    let refused = zoe(&command, &[]);
    assert_exit(&refused, 1, "a leader that does not answer");
    let said = stderr(&refused);
    for part in [
        "does not answer",
        "last contact",
        "seconds ago",
        &Tid(last).repr(),
        "--leader-is-stopped",
    ] {
        assert!(said.contains(part), "no {part:?} in {said}");
    }
    pair.b.assert_closed();

    let started = Instant::now();
    let promoted = zoe(&[&command[..], &["--leader-is-stopped"]].concat(), &[]);
    assert_exit(&promoted, 0, "a promotion");
    let reply: serde_json::Value = serde_json::from_slice(&promoted.stdout).unwrap();
    assert_eq!(reply["term"], 2);
    assert_eq!(reply["storages"][0]["last_tid"], Tid(last).repr());
    // The new leader waits for no standby.
    let mut conn = client(&b);
    assert_eq!(load(&mut conn, OBJECT).unwrap().1, last);
    change(&mut conn, OBJECT);
    let took = started.elapsed();
    assert!(took < Duration::from_secs(10), "the failover took {took:?}");

    let a = pair.start_a(NEVER);
    assert!(a.standby);
    wait_in_sync(&b);
    change(&mut conn, OBJECT);
    drop(conn);
    check((b, &pair.b), (a, &pair.a), &[1, 2]);
}

#[test]
fn an_old_leader_cuts_the_commits_that_nobody_confirmed() {
    let dir = fresh_dir("pair-cut");
    let pair = Pair::new(&dir);
    let (mut a, mut b) = pair.start(NEVER);
    let mut conn = client(&a);
    let last = change(&mut conn, OBJECT);
    b.kill();
    change_that_waits(&mut conn, OTHER);
    a.kill();
    drop(conn);

    let b = pair.start_b(NEVER);
    assert_eq!(promoted(&b, STOPPED), (2, last));
    let mut conn = client(&b);
    let (_, other) = load(&mut conn, OTHER).unwrap();
    assert!(other < last);
    change(&mut conn, OBJECT);
    let a = pair.start_a(NEVER);
    wait_in_sync(&b);
    change(&mut conn, OTHER);
    drop(conn);
    check((b, &pair.b), (a, &pair.a), &[1, 2]);
}

#[test]
fn an_old_leader_that_acknowledged_alone_stops_and_changes_nothing() {
    let dir = fresh_dir("pair-stops");
    let pair = Pair::new(&dir);
    let (mut a, mut b) = pair.start("1");
    let mut conn = client(&a);
    let shared = change(&mut conn, OBJECT);
    b.kill();
    // The leader goes alone after its timeout.
    let alone = change(&mut conn, OBJECT);
    a.kill();
    drop(conn);

    let b = pair.start_b("1");
    assert_eq!(promoted(&b, STOPPED), (2, shared));
    change(&mut client(&b), OTHER);
    let a = pair.start_a("1");
    wait_until("the old leader stops", || {
        health(&a).starts_with("1: stopped: ")
    });
    let (status, body) = get_status(a.admin.unwrap(), "/readyz");
    assert_eq!(status, 503, "{body}");
    pair.a.assert_closed();
    assert_refused(&a, "", "not_in_sync");
    // The new leader goes on alone.
    change(&mut client(&b), OTHER);
    stop(a);
    stop(b);
    let store = pair.a.store();
    assert_eq!(store.last_transaction(), Tid(alone));
    assert_eq!((store.standby(), store.solo()), (None, Some(Tid(shared))));
}

#[test]
fn a_server_that_waits_leads_when_its_standby_is_back_or_a_person_says_so() {
    let dir = fresh_dir("pair-waits");
    let pair = Pair::new(&dir);
    let (a, b) = pair.start(NEVER);
    let last = change(&mut client(&a), OBJECT);
    stop(b);
    stop(a);

    // The standby can have taken the lead, so the server waits for it.
    let a = pair.start_a(NEVER);
    assert!(!a.standby);
    let said = health(&a);
    assert!(said.starts_with("1: waiting: "), "{said}");
    let (status, _, body) = request(a.admin.unwrap(), "GET", "/feed?storage=1&from=0x00");
    assert_eq!(status, 503);
    assert!(body.contains("\"error\":\"waiting\""), "{body}");
    pair.a.assert_closed();
    let b = pair.start_b(NEVER);
    wait_in_sync(&a);
    assert_eq!(load(&mut client(&a), OBJECT).unwrap().1, last);
    stop(b);
    stop(a);

    let a = pair.start_a(NEVER);
    pair.a.assert_closed();
    let text = assert_refused(&a, "", "no_answer");
    assert!(text.contains("--leader-is-stopped"), "{text}");
    assert_eq!(promoted(&a, STOPPED), (2, last));
    change(&mut client(&a), OBJECT);
    let b = pair.start_b(NEVER);
    wait_in_sync(&a);
    check((a, &pair.a), (b, &pair.b), &[1, 2]);
}

#[test]
fn a_person_names_the_leader_of_two_empty_servers() {
    let dir = fresh_dir("pair-empty");
    let pair = Pair::empty(&dir);
    let (a, b) = (pair.start_a(NEVER), pair.start_b(NEVER));
    assert!(a.standby && b.standby);
    assert_eq!(promoted(&a, ""), (1, 0));
    let mut conn = client(&a);
    let writes = [(0, 0, record(b"the root"))];
    commit(&mut conn, 1, &writes).unwrap();
    wait_in_sync(&a);
    let (_, serial) = load(&mut conn, 0).unwrap();
    commit(&mut conn, 1, &[(0, serial, record(b"again"))]).unwrap();
    drop(conn);
    check((a, &pair.a), (b, &pair.b), &[1]);
}

#[test]
fn of_two_standbys_only_the_later_one_takes_the_lead() {
    let dir = fresh_dir("pair-standbys");
    let pair = Pair::new(&dir);
    let (mut a, mut b) = pair.start("1");
    b.kill();
    let last = change(&mut client(&a), OBJECT);
    a.kill();
    // The leader wrote the row, and its answer to the standby is lost.
    let store = pair.a.store();
    let (identity, terms) = (store.identity(), store.terms());
    store
        .set_standby(Standby::Complete, identity, &terms)
        .unwrap();
    drop(store);

    let (a, b) = (pair.start_a(NEVER), pair.start_b(NEVER));
    assert!(a.standby && b.standby);
    for query in ["", STOPPED] {
        let text = assert_refused(&b, query, "behind");
        assert!(text.contains(&pair.a.replication.to_string()), "{text}");
    }
    assert_eq!(promoted(&a, ""), (2, last));
    wait_in_sync(&a);
    change(&mut client(&a), OTHER);
    check((a, &pair.a), (b, &pair.b), &[1, 2]);
}

/// Passes each connection to its address on to another one, until `cut`.
struct Relay {
    addr: SocketAddr,
    open: Arc<AtomicBool>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
}

impl Relay {
    fn new(to: SocketAddr) -> Self {
        let listener = TcpListener::bind(LOCAL).unwrap();
        let relay = Self {
            addr: listener.local_addr().unwrap(),
            open: Arc::new(AtomicBool::new(true)),
            streams: Arc::default(),
        };
        let (open, streams) = (Arc::clone(&relay.open), Arc::clone(&relay.streams));
        thread::spawn(move || {
            for from in listener.incoming().map_while(Result::ok) {
                let mut streams = streams.lock().unwrap();
                // The drop closes the connection.
                if !open.load(Ordering::SeqCst) {
                    continue;
                }
                let Ok(to) = TcpStream::connect(to) else {
                    continue;
                };
                for (mut from, mut to) in [(&from, &to), (&to, &from)]
                    .map(|(from, to)| (from.try_clone().unwrap(), to.try_clone().unwrap()))
                {
                    thread::spawn(move || {
                        let _ = io::copy(&mut from, &mut to);
                        let _ = to.shutdown(Shutdown::Both);
                    });
                }
                streams.extend([from, to]);
            }
        });
        relay
    }

    /// Close each connection, and pass no later one on.
    fn cut(&self) {
        let mut streams = self.streams.lock().unwrap();
        self.open.store(false, Ordering::SeqCst);
        for stream in streams.drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

#[test]
fn a_leader_that_was_replaced_closes_its_clients_and_follows() {
    let dir = fresh_dir("pair-replaced");
    let pair = Pair::new(&dir);
    let relay = Relay::new(pair.a.replication);
    let a = pair.start_a(NEVER);
    let b = pair.b.start(relay.addr, NEVER);
    wait_in_sync(&a);
    let mut conn = client(&a);
    let last = change(&mut conn, OBJECT);

    // The standby reaches its leader no more. The leader still reaches its
    // peer.
    relay.cut();
    change_that_waits(&mut conn, OTHER);
    wait_no_answer(&b);
    assert_eq!(promoted(&b, STOPPED), (2, last));
    assert!(conn.closed_within(TIMEOUT));
    wait_standby(&a);
    wait_in_sync(&b);
    let mut conn = client(&b);
    assert!(load(&mut conn, OTHER).unwrap().1 < last);
    change(&mut conn, OTHER);
    drop(conn);
    check((b, &pair.b), (a, &pair.a), &[1, 2]);
}

#[test]
fn a_server_without_a_peer_has_no_promotion() {
    let dir = fresh_dir("pair-none");
    let server = Server::start(&["--path", s(&dir), "--admin-listen", LOCAL], &[]);
    let text = assert_refused(&server, "", "no_peer");
    assert!(text.contains("--peer"), "{text}");
}

#[test]
fn an_old_leader_that_packed_more_takes_a_new_copy() {
    // The row `standby` of the old store, and true when its pack ended. A
    // crash in the pack leaves no row. A switchover leaves the row of a whole
    // store. A crash inside a new copy leaves the row of a store that is not
    // whole.
    let old = [
        (None, false),
        (Some(Standby::Complete), false),
        (Some(Standby::Complete), true),
        (Some(Standby::Copying), false),
    ];
    for (row, ended) in old {
        let what = format!("the row {row:?}, the end of the pack {ended}");
        let dir = fresh_dir("pair-packed-more");
        let (pair, unlinked) = Pair::to_pack(&dir);
        let (mut a, b) = pair.start_with(NEVER, [&SLOW, &[]]);
        let mut packer = client(&a);
        packer.send_call("pack", pack_now());
        // The steps remove the first root, then `OTHER`.
        wait_until("the first steps", || pack_steps(a.admin.unwrap()) >= 3);

        // A switchover does not stop the pack, and no client of the leader.
        let text = assert_refused(&b, "", "leader_stays");
        assert!(text.contains("a pack runs"), "{what}: {text}");
        let last = change(&mut client(&a), OBJECT);
        assert!(pack_steps(a.admin.unwrap()) < GARBAGE.count() as u64);
        a.kill();
        drop(packer);
        wait_no_answer(&b);
        assert_eq!(promoted(&b, STOPPED), (2, last), "{what}");

        {
            let store = pair.a.store();
            assert!(store.load(Oid(OTHER)).is_err(), "{what}");
            assert_eq!(store.pack_watermark().unwrap(), Tid(unlinked), "{what}");
            if ended {
                store.pack(Tid(unlinked)).unwrap();
            }
            if let Some(row) = row {
                let (identity, terms) = (store.identity(), store.terms());
                store.set_standby(row, identity, &terms).unwrap();
            }
        }
        let a = pair.start_a(NEVER);
        assert!(a.standby, "{what}");
        wait_in_sync(&b);
        // The undo links `OTHER` again.
        let mut conn = client(&b);
        undo(&mut conn, unlinked);
        assert!(load(&mut conn, OTHER).is_ok(), "{what}");
        drop(conn);
        check((b, &pair.b), (a, &pair.a), &[1, 2]);
        for node in [&pair.a, &pair.b] {
            assert!(node.store().load(Oid(OTHER)).is_ok(), "{what}");
        }
    }
}

#[test]
fn a_standby_leads_in_its_pack_after_a_loss_and_never_after_a_switchover() {
    let dir = fresh_dir("pair-standby-packs");
    let (pair, _) = Pair::to_pack(&dir);
    let (mut a, b) = pair.start_with(NEVER, [&[], &SLOW]);
    let mut conn = client(&a);
    conn.call("pack", pack_now()).unwrap();
    // This transaction is after the pack, so an undo of it is possible.
    let (_, serial) = load(&mut conn, 0).unwrap();
    let root = references(&[]);
    let unlinked = commit(&mut conn, 1, &[(0, serial, root)]).unwrap();
    // The standby confirms this commit after it heard of the pack.
    let last = change(&mut conn, OBJECT);
    let text = assert_refused(&b, "", "not_packed");
    assert!(text.contains("run the command again"), "{text}");
    // The leader did not end the work of its clients.
    load(&mut conn, OBJECT).unwrap();
    a.kill();
    drop(conn);
    wait_no_answer(&b);
    let started = Instant::now();
    assert_eq!(promoted(&b, STOPPED), (2, last));
    let took = started.elapsed();
    assert!(took < Duration::from_secs(10), "the failover took {took:?}");

    let a = pair.start_a(NEVER);
    wait_in_sync(&b);
    let mut conn = client(&b);
    undo(&mut conn, unlinked);
    assert!(load(&mut conn, OBJECT).is_ok());
    drop(conn);
    stop(b);
    stop(a);
    // The new leader did not end its pack, so the next pack of the two
    // stores removes what it left.
    let stores = [pair.b.store(), pair.a.store()];
    for store in &stores {
        store.pack(store.last_transaction()).unwrap();
        assert!(store.load(Oid(OBJECT)).is_ok());
    }
    assert_same(&stores[0], &stores[1], true, "the two stores");
}

#[test]
fn a_switchover_after_a_pack_keeps_each_object_on_both_stores() {
    let dir = fresh_dir("pair-pack-ends");
    let (pair, _) = Pair::to_pack(&dir);
    let (a, b) = pair.start(NEVER);
    let mut conn = client(&a);
    conn.call("pack", pack_now()).unwrap();
    let (_, serial) = load(&mut conn, 0).unwrap();
    let unlinked = commit(&mut conn, 1, &[(0, serial, references(&[]))]).unwrap();
    let admin = b.admin.unwrap();
    wait_until("the pack of the standby", || {
        sample(admin, "zoe_replication_packed_tid", LABELS) > Some(0.0)
    });
    assert_eq!(promoted(&b, ""), (2, unlinked));
    drop(conn);
    wait_in_sync(&b);
    let mut conn = client(&b);
    undo(&mut conn, unlinked);
    assert!(load(&mut conn, OBJECT).is_ok());
    drop(conn);
    check((b, &pair.b), (a, &pair.a), &[1, 2]);
    for node in [&pair.a, &pair.b] {
        assert!(node.store().load(Oid(OBJECT)).is_ok());
        assert!(node.store().load(Oid(OTHER)).is_err());
    }
}
