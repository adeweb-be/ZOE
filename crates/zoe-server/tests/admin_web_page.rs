//! Acceptance test of the requests of a web page on the admin port (ADR
//! 0062, the third amendment).
//!
//! The admin port has no authentication, so it refuses what a page in the
//! browser of an operator can send. A request for `/feed` or under
//! `/admin/` with a header `Origin` gets 403 and changes nothing. On a
//! loopback address, a request for any path whose `Host` names another
//! address gets 403, because a page can give its own name the address of
//! the port. On another address, the port checks no `Host`. The command
//! line, Loupe, Prometheus and the probes send no `Origin`, and their
//! requests pass.

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use serde_json::{Value as Json, json};
use zoe_loupe::admin::Admin;

use common::{Fresh, Server, assert_exit, commit, fresh_dir, new_oids, record, s, zoe};

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(60);

/// The paths of the port that read, each with 200 on a server that serves.
const READS: [&str; 6] = [
    "/healthz",
    "/readyz",
    "/metrics",
    "/admin/clients?storage=1",
    "/admin/locks?storage=1",
    "/admin/consumers?storage=1",
];

/// Start `zoe serve` on a new store, with the admin port at `address`.
/// Return the server and a loopback address of its admin port.
fn serve(name: &str, address: &str) -> (Fresh, Server, SocketAddr) {
    let dir = fresh_dir(name);
    let store = dir.join("store");
    let server = Server::start(&["--path", s(&store), "--admin-listen", address], &[]);
    let port = server.admin.expect("the server has an admin port").port();
    (dir, server, SocketAddr::from(([127, 0, 0, 1], port)))
}

/// Send `method target` with the header lines `headers`, each with its
/// line end. Return the status and the body of the reply.
fn send(admin: SocketAddr, method: &str, target: &str, headers: &str) -> (u16, String) {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(stream, "{method} {target} HTTP/1.1\r\n{headers}\r\n").unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("no reply to {method} {target}: {response:?}"));
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

/// Check that `reply` is the refusal of a request of a page.
fn assert_forbidden(reply: &(u16, String), what: &str) {
    assert_eq!(reply.0, 403, "{what}: {}", reply.1);
    let body: Json = serde_json::from_str(&reply.1).unwrap();
    assert_eq!(body["error"], "forbidden", "{what}: {body}");
}

#[test]
fn a_drain_of_a_web_page_gets_403_and_the_storage_serves() {
    let (_dir, server, admin) = serve("web-page-drain", "127.0.0.1:0");
    let host = format!("Host: {admin}\r\n");
    let mut client = server.client("1");
    for origin in ["http://example.org", "null", &format!("http://{admin}")] {
        let headers = format!("{host}Origin: {origin}\r\n");
        for (method, target) in [
            ("POST", "/admin/drain"),
            ("POST", "/admin/resume?storage=1"),
            ("POST", "/admin/subscribe?storage=1&consumer=page"),
            ("GET", "/admin/clients?storage=1"),
            ("GET", "/feed?storage=1&from=0x00"),
        ] {
            let reply = send(admin, method, target, &headers);
            assert_forbidden(&reply, &format!("{method} {target} of {origin}"));
        }
    }
    // The storage serves: it is ready, its client commits, and no call
    // made the consumer.
    assert_eq!(
        send(admin, "GET", "/readyz", &host),
        (200, "1: ready\n".to_owned())
    );
    let oid = new_oids(&mut client, 1)[0];
    commit(&mut client, 1, &[(oid, 0, record(b"kept"))]).unwrap();
    let (status, consumers) = send(admin, "GET", "/admin/consumers?storage=1", &host);
    let consumers: Json = serde_json::from_str(&consumers).unwrap();
    assert_eq!((status, consumers), (200, json!({"consumers": []})));
    // The same drain without the header runs.
    let (status, body) = send(admin, "POST", "/admin/drain", &host);
    assert_eq!(status, 200, "{body}");
    assert_eq!(send(admin, "GET", "/readyz", &host).0, 503);
}

#[test]
fn a_loopback_address_takes_only_the_loopback_names_as_host() {
    let (_dir, _server, admin) = serve("web-page-host", "127.0.0.1:0");
    let port = admin.port();
    for host in ["example.org", "localhost.example.org", "10.0.0.1"] {
        for headers in [
            format!("Host: {host}\r\n"),
            format!("Host: {host}:{port}\r\n"),
            // Each `Host` of the request counts.
            format!("Host: localhost\r\nhost: {host}\r\n"),
        ] {
            for target in ["/healthz", "/readyz", "/metrics", "/nothing"] {
                let (status, body) = send(admin, "GET", target, &headers);
                assert_eq!(status, 403, "{target} with {headers:?}: {body}");
            }
            for (method, target) in [
                ("GET", "/admin/clients?storage=1"),
                ("GET", "/feed?storage=1&from=0x00"),
                ("POST", "/admin/drain"),
            ] {
                let reply = send(admin, method, target, &headers);
                assert_forbidden(&reply, &format!("{method} {target} with {headers:?}"));
            }
        }
    }
    // The names of a port-forward, of Prometheus and of a probe, and a
    // request without a `Host`.
    for headers in [
        format!("Host: localhost:{port}\r\n"),
        "Host: LocalHost\r\n".to_owned(),
        format!("host: 127.0.0.1:{port}\r\n"),
        "Host: 127.1.2.3:9000\r\n".to_owned(),
        format!("Host: [::1]:{port}\r\n"),
        "Host: [::1]\r\n".to_owned(),
        String::new(),
    ] {
        for target in READS {
            let (status, body) = send(admin, "GET", target, &headers);
            assert_eq!(status, 200, "{target} with {headers:?}: {body}");
        }
    }
}

#[test]
fn another_address_takes_each_host_and_no_origin() {
    let (_dir, _server, admin) = serve("web-page-any", "0.0.0.0:0");
    let host = "Host: zoe-admin.example.org:8101\r\n";
    for target in READS {
        let (status, body) = send(admin, "GET", target, host);
        assert_eq!(status, 200, "{target}: {body}");
    }
    let headers = format!("{host}Origin: http://example.org\r\n");
    let reply = send(admin, "POST", "/admin/drain", &headers);
    assert_forbidden(&reply, "a drain on another address");
    // The probes and the metrics answer a page, which cannot read them.
    for target in ["/healthz", "/readyz", "/metrics"] {
        assert_eq!(send(admin, "GET", target, &headers).0, 200, "{target}");
    }
}

#[test]
fn the_command_line_and_loupe_call_a_loopback_address() {
    let (_dir, server, admin) = serve("web-page-clients", "127.0.0.1:0");
    let _client = server.client("1");
    let address = admin.to_string();
    let loupe = Admin::new(address.as_str(), "1");
    assert_eq!(loupe.clients().unwrap().len(), 1);
    for call in ["clients", "drain", "resume"] {
        let output = zoe(&["admin", call, "--admin", &address], &[]);
        assert_exit(&output, 0, &format!("zoe admin {call}"));
    }
}
