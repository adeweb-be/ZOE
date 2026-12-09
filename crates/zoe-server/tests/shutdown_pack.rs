//! Acceptance test of a pack that runs when `zoe serve` gets SIGTERM (N10).
//!
//! The pack stops between two of its batches. The server then closes its
//! stores cleanly and exits with 0 within `--shutdown-timeout`. A stopped
//! pack loses nothing: each batch is one backend write, whole or absent,
//! and a later pack at the same tid removes what the stopped pack left
//! (ADR 0025).
//!
//! The pack of a client runs in steps of `--pack-step` rows with a pause
//! of `--pack-pause` after each (ADR 0066, section 8). A stop during a
//! pack in steps with a long pause ends within the timeout, and the next
//! pack goes on to the end. `zoe_pack_steps_total` counts the steps. The
//! stop wakes the pause, so a pack in a pause of 1 second ends at once.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod common;

use common::{Server, Value, fresh_dir, load, record, s};
use zoe_core::Tid;

/// The objects that no reader reaches. The pack removes them all, in
/// steps of 100 records by default.
const GARBAGE: usize = 50_000;

/// The objects that each transaction writes.
const PER_TXN: usize = 1_000;

/// Write `GARBAGE` objects that nothing refers to into a new store in
/// `path`. Return their oids, in ascending order.
fn write_garbage(path: &Path) -> Vec<u64> {
    let store = common::open_store(path);
    let mut oids = Vec::with_capacity(GARBAGE);
    for _ in 0..GARBAGE / PER_TXN {
        let mut txn = store.tpc_begin(b"user", b"garbage", b"").unwrap();
        for _ in 0..PER_TXN {
            let oid = store.new_oid().unwrap();
            txn.store(oid, Tid::ZERO, &record(b"garbage")).unwrap();
            oids.push(oid.0);
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
    }
    oids
}

#[test]
fn sigterm_stops_a_running_pack_between_two_batches() {
    let dir = fresh_dir("pack");
    let path = dir.join("store");
    let oids = write_garbage(&path);
    let mut server = Server::start(&["--path", s(&path), "--shutdown-timeout", "5"], &[]);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let mut packer = server.client("1");
    packer.send_call("pack", vec![Value::F64(now), Value::Boolean(true)]);

    // The pack still runs after 200 ms.
    let early = Some(Duration::from_millis(200));
    packer.stream().set_read_timeout(early).unwrap();
    let message = packer.recv();
    assert!(
        message.is_err(),
        "the pack ended before SIGTERM: {message:?}"
    );

    let (status, took) = server.terminate(Duration::from_secs(120));
    assert_eq!(status.code(), Some(0), "zoe serve did not exit cleanly");
    assert!(took < Duration::from_secs(5), "the shutdown took {took:?}");

    // The stores closed cleanly: a read-only open accepts the store.
    {
        let _spawn = common::spawn_lock();
        zoe_core::Store::open_read_only(&path).unwrap();
    }

    // The pack stopped before its end. It removes the records in oid
    // order, so the last object is still there.
    server.restart();
    let mut conn = server.client("1");
    let last = oids[GARBAGE - 1];
    assert!(load(&mut conn, last).is_ok(), "the pack ran to its end");

    // A later pack at the same time removes what the stopped pack left.
    let patient = Some(Duration::from_secs(300));
    conn.stream().set_read_timeout(patient).unwrap();
    let packed = conn.call("pack", vec![Value::F64(now), Value::Boolean(true)]);
    assert_eq!(packed, Ok(Value::Nil));
    for oid in [oids[1], last] {
        assert!(load(&mut conn, oid).is_err(), "oid {oid} is still there");
    }
}

/// Return the body of `GET /metrics` on the admin port `admin`.
fn metrics(admin: SocketAddr) -> String {
    let mut stream = TcpStream::connect(admin).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: zoe\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response.split_once("\r\n\r\n").unwrap().1.to_string()
}

/// Return the steps that `/metrics` counts for the storage `1`.
fn pack_steps(admin: SocketAddr) -> u64 {
    metrics(admin)
        .lines()
        .find_map(|line| line.strip_prefix("zoe_pack_steps_total{storage=\"1\"} "))
        .map_or(0, |value| value.parse().unwrap())
}

#[test]
fn sigterm_stops_a_pack_in_steps_within_the_timeout_and_the_next_pack_goes_on() {
    let dir = fresh_dir("pack-steps");
    let path = dir.join("store");
    let oids = write_garbage(&path);
    // Steps of 10 rows with a pause of 200 ms: the pack of `GARBAGE`
    // records takes more than 15 minutes, so it runs at the stop.
    let mut server = Server::start(
        &[
            "--path",
            s(&path),
            "--shutdown-timeout",
            "5",
            "--pack-step",
            "10",
            "--pack-pause",
            "200",
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let admin = server.admin.unwrap();
    assert_eq!(pack_steps(admin), 0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let mut packer = server.client("1");
    packer.send_call("pack", vec![Value::F64(now), Value::Boolean(true)]);

    // The steps start after the mark. Each one adds to the metric.
    let start = Instant::now();
    while pack_steps(admin) < 3 {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the pack took no step"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let early = Some(Duration::from_millis(100));
    packer.stream().set_read_timeout(early).unwrap();
    let message = packer.recv();
    assert!(
        message.is_err(),
        "the pack ended before SIGTERM: {message:?}"
    );

    let (status, took) = server.terminate(Duration::from_secs(120));
    assert_eq!(status.code(), Some(0), "zoe serve did not exit cleanly");
    assert!(took < Duration::from_secs(5), "the shutdown took {took:?}");
    {
        let _spawn = common::spawn_lock();
        zoe_core::Store::open_read_only(&path).unwrap();
    }

    // The next pack, with the default steps, goes on to the end.
    let next = Server::start(&["--path", s(&path), "--admin-listen", "127.0.0.1:0"], &[]);
    let admin = next.admin.unwrap();
    let mut conn = next.client("1");
    let last = oids[GARBAGE - 1];
    assert!(load(&mut conn, last).is_ok(), "the pack ran to its end");
    let patient = Some(Duration::from_secs(300));
    conn.stream().set_read_timeout(patient).unwrap();
    let packed = conn.call("pack", vec![Value::F64(now), Value::Boolean(true)]);
    assert_eq!(packed, Ok(Value::Nil));
    for oid in [oids[0], oids[GARBAGE / 2], last] {
        assert!(load(&mut conn, oid).is_err(), "oid {oid} is still there");
    }
    // The steps count from the start of the server. At 10 records in 200
    // ms, the first pack removed far fewer than 10,000 records before the
    // stop, so the second one takes at least 40,000 / 100 steps.
    let steps = pack_steps(admin);
    assert!(steps >= 400, "{steps} steps");
}

#[test]
fn sigterm_ends_the_pause_of_a_pack_at_once() {
    let dir = fresh_dir("pack-pause");
    let path = dir.join("store");
    write_garbage(&path);
    // Steps of 1 row with the longest pause, 1 second.
    let mut server = Server::start(
        &[
            "--path",
            s(&path),
            "--shutdown-timeout",
            "5",
            "--pack-step",
            "1",
            "--pack-pause",
            "1000",
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let admin = server.admin.unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let mut packer = server.client("1");
    let id = packer.send_call("pack", vec![Value::F64(now), Value::Boolean(true)]);

    // The metric counts a step at the end of its pause, and the next step
    // and its pause follow at once. So the next pause starts now.
    let start = Instant::now();
    let steps = loop {
        let steps = pack_steps(admin);
        if steps >= 1 {
            break steps;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the pack took no step"
        );
        std::thread::sleep(Duration::from_millis(5));
    };
    while pack_steps(admin) == steps {
        std::thread::sleep(Duration::from_millis(5));
    }
    let sent = Instant::now();
    let signal = {
        let _spawn = common::spawn_lock();
        std::process::Command::new("kill")
            .args(["-TERM", &server.pid().to_string()])
            .status()
            .unwrap()
    };
    assert!(signal.success());
    // The stop wakes the pause: the reply comes long before the pause of
    // 1 second ends.
    let patient = Some(Duration::from_secs(30));
    packer.stream().set_read_timeout(patient).unwrap();
    let fault = packer.reply_to(&id).unwrap_err();
    let waited = sent.elapsed();
    let text = format!("{:?}", fault.args);
    assert!(text.contains("pack stopped: the server stops"), "{text}");
    assert!(
        waited < Duration::from_millis(500),
        "the pack ended {waited:?} after SIGTERM"
    );
    let (status, _) = server.terminate(Duration::from_secs(120));
    assert_eq!(status.code(), Some(0), "zoe serve did not exit cleanly");
}
