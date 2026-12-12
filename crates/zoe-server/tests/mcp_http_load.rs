//! The bound of the work of the MCP listener of `zoe serve`.
//!
//! The tools of the MCP listener run on the blocking pool of the runtime,
//! as the thread of each ZEO transaction and the read pool do. At most
//! `zoe_mcp::CALLS` tools run at once, for all the sessions together, and
//! the others wait without a thread. So many slow calls do not make a ZEO
//! commit wait. A stop refuses the calls that wait, waits for the calls
//! that run, and closes the store cleanly.

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rmcp::model::{CallToolRequestParams, ClientConfig, ProtocolVersion};
use rmcp::service::RunningService;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{RoleClient, ServiceExt};
use tokio::runtime::Runtime;
use zoe_core::{Oid, Store, Tid};

use common::{Server as Serve, commit, fresh_dir, new_oids, open_store, record, s, spawn_lock};

/// The objects of the store: enough for a `verify` that takes a while.
const OBJECTS: u64 = 20_000;

/// The MCP sessions of the test.
const SESSIONS: usize = 4;

/// The `verify` calls of each session that run or wait at once.
const CALLS: usize = 64;

/// The longest time that a commit may take beside the MCP calls.
const COMMIT_BOUND: Duration = Duration::from_secs(5);

/// The longest time that the test waits for the server.
const WAIT: Duration = Duration::from_secs(60);

/// A session of the client of rmcp over streamable HTTP.
type Client = RunningService<RoleClient, ClientConfig>;

/// Make a store of `OBJECTS` objects in `dir`.
fn store(dir: &Path) {
    let store = open_store(dir);
    let mut next = 0;
    while next < OBJECTS {
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for oid in next..(next + 1_000).min(OBJECTS) {
            txn.store(Oid(oid), Tid::ZERO, &record(b"an object of the load"))
                .unwrap();
        }
        txn.vote().unwrap();
        txn.finish().unwrap();
        next += 1_000;
    }
}

/// Open a session on the MCP listener `mcp`, on `rt`.
fn connect(rt: &Runtime, mcp: SocketAddr) -> Client {
    // The transport starts its worker task at once, in the runtime.
    let _runtime = rt.enter();
    let transport = StreamableHttpClientTransport::from_uri(format!("http://{mcp}/mcp"));
    let config =
        ClientConfig::default().with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE);
    rt.block_on(config.serve(transport))
        .expect("a session over HTTP")
}

/// Return the count of the `verify` calls that the metrics of the admin
/// port `admin` give.
fn verify_calls(admin: SocketAddr) -> usize {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(stream, "GET /metrics HTTP/1.1\r\nHost: zoe\r\n\r\n").unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    let sample = "zoe_mcp_calls_total{storage=\"1\",tool=\"verify\"} ";
    reply
        .lines()
        .find_map(|line| line.strip_prefix(sample))
        .map_or(0, |count| count.parse().unwrap())
}

#[test]
fn many_slow_tool_calls_delay_no_commit_and_the_stop_waits_for_those_that_run() {
    let dir = fresh_dir("mcp-load");
    store(&dir.join("store"));
    let mut serve = Serve::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--mcp-listen",
            "127.0.0.1:0",
            "--admin-listen",
            "127.0.0.1:0",
            "--shutdown-timeout",
            "30",
        ],
        &[],
    );
    let mcp = serve.mcp.expect("the server writes the line mcp");
    let admin = serve.admin.expect("the server writes the line admin");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let clients: Vec<Client> = (0..SESSIONS).map(|_| connect(&rt, mcp)).collect();

    // One verify alone, for the time that it takes.
    let started = Instant::now();
    let alone = rt
        .block_on(clients[0].call_tool(CallToolRequestParams::new("verify")))
        .unwrap();
    assert_eq!(alone.is_error, Some(false), "{alone:?}");
    let one = started.elapsed();

    // Many verify calls of each session at once.
    let total = SESSIONS * CALLS;
    let ended = Arc::new(AtomicUsize::new(0));
    let mut calls = Vec::new();
    for client in &clients {
        for _ in 0..CALLS {
            let peer = client.peer().clone();
            let ended = Arc::clone(&ended);
            calls.push(rt.spawn(async move {
                let _ = peer.call_tool(CallToolRequestParams::new("verify")).await;
                ended.fetch_add(1, Ordering::SeqCst);
            }));
        }
    }
    // The server counts a call when it gets it, before the call runs.
    let deadline = Instant::now() + WAIT;
    while verify_calls(admin) < 1 + total {
        assert!(Instant::now() < deadline, "the calls did not arrive");
        std::thread::sleep(Duration::from_millis(20));
    }

    // A ZEO client commits beside them, for the time of a few calls.
    let mut zeo = serve.client("1");
    let oid = new_oids(&mut zeo, 1)[0];
    let mut serial = 0;
    let mut longest = Duration::ZERO;
    for txn in 0..20 {
        let started = Instant::now();
        serial = commit(&mut zeo, txn, &[(oid, serial, record(b"w"))]).unwrap();
        longest = longest.max(started.elapsed());
        std::thread::sleep(one / 8);
    }
    let done = ended.load(Ordering::SeqCst);
    assert!(
        done < total,
        "the {total} calls ended before the commits ({one:?} for one call)"
    );
    assert!(
        longest < COMMIT_BOUND,
        "a commit took {longest:?} beside {} verify calls",
        total - done
    );
    drop(zeo);

    // A stop with calls that run and calls that wait: the stop refuses
    // the calls that wait, waits for those that run, and the store closes
    // cleanly.
    let (status, took) = serve.terminate(WAIT);
    assert!(status.success(), "{status}");
    let bound = 8 * one + Duration::from_secs(5);
    assert!(
        took < bound,
        "the stop took {took:?} with {} calls ({one:?} for one call)",
        total - done
    );
    for call in calls {
        call.abort();
    }
    drop(clients);
    let _spawn = spawn_lock();
    Store::open_read_only(dir.join("store")).expect("a clean close");
}
