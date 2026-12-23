//! Acceptance test of a client whose host dies.
//!
//! A host that loses its power closes no connection. `zoe serve` ends the
//! connection of its client within 5 seconds, and the locks of the client
//! go, whatever the idle timeout: while nothing waits for the client, and
//! while the server has bytes on their way to it. A live client that reads
//! nothing for longer than that keeps its connection.
//!
//! The test stops the packets that arrive at the socket of the client, with
//! an option that needs no rights. Only Linux has this option.

#![cfg(target_os = "linux")]

use std::io;
use std::os::fd::AsRawFd;
use std::time::{Duration, Instant};

mod common;

use common::{
    MAX, Server, Value, begin, commit, fresh_dir, load, new_oids, p64, record, s, u64_of,
};

/// The longest wait for the locks of a client whose host died. The bound is
/// 5 seconds. The rest is for a slow machine.
const LIMIT: Duration = Duration::from_secs(8);

/// Stop the packets that arrive at `socket`, as the loss of its host does:
/// no answer goes out, and no reset. The socket drops each packet whose time
/// to live is below 255, and a packet leaves with 64.
#[allow(unsafe_code)]
fn stop_packets(socket: &impl AsRawFd) {
    let ttl: libc::c_int = 255;
    // SAFETY: `socket` holds its descriptor open for the whole call. The call
    // reads one `c_int` through its fourth argument, a local.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_IP,
            libc::IP_MINTTL,
            (&raw const ttl).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(result, 0, "{}", io::Error::last_os_error());
}

/// The host of a client dies after the vote of the client. Check that
/// another client gets its locks within `LIMIT`. With `invalidation`, the
/// server sends the dead client an invalidation, which nothing acknowledges.
fn the_locks_go(name: &str, invalidation: bool) {
    let dir = fresh_dir(name);
    let store = dir.join("store");
    let args = ["--path", s(&store), "--lock-timeout", "60"];
    let server = Server::start(&args, &[]);
    let mut other = server.client("1");
    let oids = new_oids(&mut other, 2);
    let (held, free) = (oids[0], oids[1]);
    let stores = [(held, 0, record(b"first")), (free, 0, record(b"first"))];
    let first = commit(&mut other, 1, &stores).unwrap();

    let mut holder = server.client("1");
    begin(&mut holder, 2);
    let args = |data: &[u8], txn: i64| {
        let data = Value::Binary(record(data));
        vec![p64(held), p64(first), data, Value::from(txn)]
    };
    holder.send_async("storea", args(b"lost", 2));
    holder.call("vote", vec![Value::from(2)]).unwrap();
    // The last packets of the vote pass.
    std::thread::sleep(Duration::from_millis(200));
    stop_packets(holder.stream());
    let died = Instant::now();
    if invalidation {
        commit(&mut other, 3, &[(free, first, record(b"second"))]).unwrap();
    }

    // The vote waits for the lock, and gets it at the end of the connection.
    begin(&mut other, 4);
    other.send_async("storea", args(b"after", 4));
    other.call("vote", vec![Value::from(4)]).unwrap();
    let waited = died.elapsed();
    assert!(
        waited >= Duration::from_secs(1),
        "the lock came after {waited:?}: the vote did not wait for it"
    );
    assert!(waited < LIMIT, "the lock came after {waited:?}");
    let tid = u64_of(&other.call("tpc_finish", vec![Value::from(4)]).unwrap());
    assert_eq!(load(&mut other, held).unwrap(), (record(b"after"), tid));
}

#[test]
fn an_idle_client_whose_host_dies_loses_its_locks() {
    the_locks_go("idle", false);
}

#[test]
fn a_client_whose_host_dies_before_an_invalidation_loses_its_locks() {
    the_locks_go("busy", true);
}

#[test]
fn a_live_client_that_reads_nothing_for_longer_keeps_its_connection() {
    let dir = fresh_dir("slow");
    let server = Server::start(&["--path", s(&dir.join("store"))], &[]);
    let mut client = server.client("1");
    let oid = new_oids(&mut client, 1)[0];
    // More bytes than the buffers of the two sockets hold.
    let data = vec![7; 16 << 20];
    let tid = commit(&mut client, 1, &[(oid, 0, data.clone())]).unwrap();
    let args = vec![p64(oid), Value::Binary(MAX.to_vec())];
    let id = client.send_call("loadBefore", args);
    std::thread::sleep(LIMIT);
    let reply = client.reply_to(&id).unwrap();
    let expected = vec![Value::Binary(data), p64(tid), Value::Nil];
    assert!(reply == Value::Array(expected), "another reply");
}
