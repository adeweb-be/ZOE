//! A client of the admin port, and the ids as the admin port gives them.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use serde_json::Value as Json;

use super::Server;

/// The longest time that a call waits for the admin port.
const WAIT: Duration = Duration::from_secs(60);

/// The headers of a request that the admin port accepts, each with its
/// line end.
pub const HEADERS: &str = "Host: zoe\r\nConnection: close\r\n";

/// Return the admin address of `server`.
pub fn admin(server: &Server) -> SocketAddr {
    server.admin.expect("the server has an admin port")
}

/// Send `method target` without a body to the admin port, with the header
/// lines `headers`, each with its line end. Return the status, the head
/// and the body of the reply, or `None` when the connection fails or ends
/// without a reply.
pub fn try_send(
    admin: SocketAddr,
    method: &str,
    target: &str,
    headers: &str,
) -> Option<(u16, String, String)> {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).ok()?;
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(stream, "{method} {target} HTTP/1.1\r\n{headers}\r\n").ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let (head, body) = response.split_once("\r\n\r\n")?;
    let status = head.split_whitespace().nth(1)?.parse().ok()?;
    Some((status, head.to_owned(), body.to_owned()))
}

/// Send `method target` as `try_send` does. Fail the test when no reply
/// comes.
pub fn send(admin: SocketAddr, method: &str, target: &str, headers: &str) -> (u16, String, String) {
    try_send(admin, method, target, headers)
        .unwrap_or_else(|| panic!("no reply to {method} {target}"))
}

/// Send `method target` as `try_send` does, with the headers `HEADERS`.
pub fn try_request(admin: SocketAddr, method: &str, target: &str) -> Option<(u16, String, String)> {
    try_send(admin, method, target, HEADERS)
}

/// Send `method target` as `try_request` does. Fail the test when no reply
/// comes.
pub fn request(admin: SocketAddr, method: &str, target: &str) -> (u16, String, String) {
    send(admin, method, target, HEADERS)
}

/// Send `GET target` to the admin port. Return the body of a reply 200.
/// Fail the test on another reply.
pub fn get(admin: SocketAddr, target: &str) -> String {
    let (status, head, body) = request(admin, "GET", target);
    assert_eq!(status, 200, "GET {target}: {head}\n{body}");
    body
}

/// Send `GET target` to the admin port. Return the status and the body of
/// the reply.
pub fn get_status(admin: SocketAddr, target: &str) -> (u16, String) {
    let (status, _, body) = request(admin, "GET", target);
    (status, body)
}

/// Return the text of `GET /metrics` on the admin port.
pub fn metrics(admin: SocketAddr) -> String {
    get(admin, "/metrics")
}

/// Return the value of the sample `name{labels}` in `metrics`, a text of
/// `/metrics`.
pub fn value(metrics: &str, name: &str, labels: &str) -> Option<f64> {
    let prefix = format!("{name}{{{labels}}} ");
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .map(|value| value.parse().unwrap())
}

/// Return the value of the sample `name{labels}` of `/metrics`.
pub fn sample(admin: SocketAddr, name: &str, labels: &str) -> Option<f64> {
    value(&metrics(admin), name, labels)
}

/// Return the value of each sample of `metrics`, a text of `/metrics`, by
/// its name and labels.
pub fn samples(metrics: &str) -> BTreeMap<String, f64> {
    metrics
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .map(|line| {
            let (name, value) = line.rsplit_once(' ').unwrap();
            (name.to_string(), value.parse().unwrap())
        })
        .collect()
}

/// Return the steps of the packs of the storage `1` that `/metrics`
/// counts.
pub fn pack_steps(admin: SocketAddr) -> u64 {
    sample(admin, "zoe_pack_steps_total", "storage=\"1\"").map_or(0, |steps| steps as u64)
}

/// Return `n` in ZODB form: `0x`, then the hex digits of its big-endian
/// bytes without the leading zero bytes, at least one byte.
pub fn repr(n: u64) -> String {
    let bytes = n.to_be_bytes();
    let first = bytes.iter().position(|&byte| byte != 0).unwrap_or(7);
    let digits: String = bytes[first..]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("0x{digits}")
}

/// Read an id in ZODB form, and check that it has that form.
pub fn id_of(text: &str) -> u64 {
    let hex = text
        .strip_prefix("0x")
        .unwrap_or_else(|| panic!("not an id in ZODB form: {text:?}"));
    let id = u64::from_str_radix(hex, 16).unwrap();
    assert_eq!(text, repr(id), "not an id in ZODB form");
    id
}

/// Return the JSON object `body` of a reply, after a check of the content
/// type in its head `head`.
pub fn json_of(head: &str, body: &str) -> Json {
    assert!(
        head.lines()
            .any(|line| line.eq_ignore_ascii_case("content-type: application/json")),
        "{head}"
    );
    serde_json::from_str(body).unwrap_or_else(|error| panic!("{error}: {body:?}"))
}
