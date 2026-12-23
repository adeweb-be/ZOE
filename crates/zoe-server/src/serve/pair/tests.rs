//! Two servers with their sockets, and an election whose Lease is in memory.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rmpv::Value;
use zoe_wire::p64;

use crate::election::testing::{Shared, Way};
use crate::protocol::testing::{Client, fresh_dir};
use crate::serve::{Error, ServeOptions, Server};

const NAMES: [&str; 2] = ["zoe-0", "zoe-1"];

/// The longest wait for a state of the pair.
const LONG: Duration = Duration::from_secs(60);

/// Return an address that nothing listens on.
fn free_address() -> SocketAddr {
    // The port of a listener that closed is free for the next one.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.local_addr().unwrap()
}

/// Send a request without a body to the admin port of `server`. Return the
/// status and the body of the reply.
fn ask(server: &Server, method: &str, target: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(server.admin_addr().unwrap()).unwrap();
    stream.set_read_timeout(Some(LONG)).unwrap();
    let head = format!(
        "{method} {target} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\
         Connection: close\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    let (head, body) = reply.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap();
    (status.parse().unwrap(), body.to_owned())
}

fn get(server: &Server, target: &str) -> u16 {
    ask(server, "GET", target).0
}

#[track_caller]
fn until(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < LONG, "not {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Start the server `n` of a pair, whose replication ports are `ports`.
fn start(dir: &Path, n: usize, ports: [SocketAddr; 2], lease: &Arc<Shared>) -> Server {
    let way = Way::new(lease);
    let options = ServeOptions::new(dir.join(NAMES[n]))
        .admin_listen(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .replication_listen(ports[n])
        .peer(ports[1 - n].to_string())
        .elects(way.elects(NAMES[n], NAMES[1 - n]));
    Server::start(options).unwrap()
}

#[test]
fn the_standby_in_sync_takes_the_place_of_a_leader_that_stops() {
    let dir = fresh_dir("failover");
    let (lease, ports) = (Arc::default(), [free_address(), free_address()]);
    // Both stores are empty.
    let servers = [0, 1].map(|n| start(&dir, n, ports, &lease));
    let in_sync = || {
        lease
            .record()
            .is_some_and(|record| record.in_sync.is_some())
    };
    until("a standby in sync", in_sync);
    let [first, second] = servers;
    let (leader, standby) = if lease.record().unwrap().leader == NAMES[0] {
        (first, second)
    } else {
        (second, first)
    };
    until("a leader that is ready", || get(&leader, "/readyz") == 200);
    let ready = || get(&standby, "/readyz?standby=ok") == 200;
    until("a standby that can lead", ready);
    assert_eq!(get(&standby, "/readyz"), 503);
    assert_eq!(get(&standby, "/healthz"), 200);
    assert_eq!(get(&leader, "/readyz?standby=ok"), 200);
    let (status, body) = ask(&standby, "POST", "/admin/promote?leader-is-stopped=yes");
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("\"error\":\"election\""), "{body}");

    let mut client = Client::connect(leader.addr());
    let (oid, txn) = (p64(1), Value::from(1));
    client.begin(&txn);
    let data = Value::Binary(b"pickle".to_vec());
    let store = vec![oid.clone(), p64(0), data.clone(), txn.clone()];
    client.send_async("storea", store);
    client.call("vote", vec![txn.clone()]);
    let tid = client.call("tpc_finish", vec![txn]);

    leader.stop();
    until("a new leader", || get(&standby, "/readyz") == 200);
    let record = lease.record().unwrap();
    assert_eq!((record.term, record.in_sync), (2, None));
    let mut client = Client::connect(standby.addr());
    let read = client.call("loadBefore", vec![oid, p64(u64::MAX >> 1)]);
    let read = read.as_array().unwrap();
    assert_eq!((&read[0], &read[1]), (&data, &tid));
    standby.stop();
}

#[test]
fn an_election_outside_a_pod_starts_no_server() {
    let dir = fresh_dir("no-pod");
    let options = ServeOptions::new(&dir)
        .replication_listen(free_address())
        .peer("zoe-1.zoe:8103")
        .kubernetes_election();
    let error = Server::start(options).map(drop).unwrap_err();
    assert!(matches!(error, Error::Election(_)), "{error}");
    assert!(!dir.exists());
}
