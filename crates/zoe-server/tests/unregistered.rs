//! Acceptance test of the bounds of the connections that did not register.
//!
//! A connection has 10 seconds from its accept to send `register`, the TLS
//! handshake included, also with `--idle-timeout 0`. Past 768 connections
//! that did not register, a new one closes the oldest of them, so silent
//! peers never keep a client out. A client that registered has no such
//! bound.

use std::io::Read;
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

mod common;

use common::{Conn, Server, TIMEOUT, fresh_dir, s};

/// The time that a connection has to send `register`.
const TIME: Duration = Duration::from_secs(10);

/// The most connections that did not register.
const MOST: usize = 768;

#[test]
fn a_connection_that_does_not_register_closes_after_ten_seconds() {
    let dir = fresh_dir("time");
    let store = dir.join("store");
    let server = Server::start(&["--path", s(&store), "--idle-timeout", "0"], &[]);
    let mut registered = server.client("1");
    let started = Instant::now();
    let mut silent = Conn::open_silent(server.addr);
    let mut answered = server.connect();
    for conn in [&mut silent, &mut answered] {
        assert!(conn.closed_within(TIMEOUT));
    }
    assert!(started.elapsed() >= TIME - Duration::from_secs(1));
    registered.call("lastTransaction", vec![]).unwrap();
}

#[test]
fn a_peer_that_never_starts_the_tls_handshake_is_closed_after_ten_seconds() {
    let dir = fresh_dir("tls");
    let (cert, key) = (dir.join("server.pem"), dir.join("server.key"));
    let mut openssl = Command::new("openssl");
    openssl
        .args(["req", "-x509", "-newkey", "ec"])
        .args(["-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"])
        .args(["-subj", "/CN=localhost", "-days", "2"])
        .args(["-keyout", s(&key), "-out", s(&cert)])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    common::assert_exit(&common::output(&mut openssl), 0, "openssl");
    let store = dir.join("store");
    let tls = ["--tls-cert", s(&cert), "--tls-key", s(&key)];
    let args = [&["--path", s(&store), "--idle-timeout", "0"], &tls[..]].concat();
    let server = Server::start(&args, &[]);

    let started = Instant::now();
    let mut peer = TcpStream::connect(server.addr).unwrap();
    peer.set_read_timeout(Some(TIMEOUT)).unwrap();
    // The end of the stream: the server sent nothing before it.
    assert_eq!(peer.read(&mut [0; 1]).unwrap(), 0);
    assert!(started.elapsed() >= TIME - Duration::from_secs(1));
}

#[test]
fn past_the_bound_a_new_connection_closes_the_oldest_one_and_a_client_registers() {
    let dir = fresh_dir("number");
    let server = Server::path(&dir.join("store"));
    let mut registered = server.client("1");
    let mut silent: Vec<Conn> = (0..=MOST).map(|_| Conn::open_silent(server.addr)).collect();
    // The bound closes the first one, long before its time ends.
    assert!(silent[0].closed_within(TIME / 2));
    assert!(!silent[MOST].closed_within(Duration::from_millis(200)));
    let mut conn = server.client("1");
    conn.call("lastTransaction", vec![]).unwrap();
    registered.call("lastTransaction", vec![]).unwrap();
}
