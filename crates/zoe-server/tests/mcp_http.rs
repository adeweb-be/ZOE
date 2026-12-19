//! Acceptance test of the MCP listener of `zoe serve` (F20, "MCP server,
//! `zoe mcp`").
//!
//! `zoe serve --mcp-listen HOST:PORT` serves the ops tools and the prompts
//! of `zoe mcp` over streamable HTTP, at the path `/mcp`, for each storage
//! of the server, and writes the line `mcp <address>` to stdout. The tools
//! read the stores that the server holds open. Each storage has the
//! resource `zoe://tail/NAME`: the lines of the newest 100 transactions of
//! the feed of the storage (ADR 0062), oldest first. A client that
//! subscribes to it gets `notifications/resources/updated` after the
//! commits, at most one each second.
//!
//! The reference client is the client of rmcp. The test compares each
//! answer over HTTP with the answer of `zoe mcp --path` over stdio, on a
//! copy of the store. With several storages, each tool and each prompt
//! takes the storage name in the argument `storage`.
//!
//! On an address that is not loopback, the listener needs `--tls-cert` and
//! `--tls-client-ca`: without them the start is a usage error. With the
//! TLS options, the listener speaks TLS and refuses a client without a
//! certificate. The test makes its certificates with the `openssl`
//! command, so the repository holds no key. A stop of the server ends the
//! sessions within the shutdown timeout, and the stores close cleanly.
//! The metrics `zoe_mcp_sessions` and `zoe_mcp_calls_total` count the
//! sessions and the calls of each tool.

// rmcp marks `resources/subscribe` as a method of the sessions of
// `initialize`, which the listener serves.
#![allow(deprecated)]

mod common;

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientInfo, ErrorData, GetPromptRequestParams,
    GetPromptResult, JsonObject, Prompt, ProtocolVersion, ReadResourceRequestParams,
    ResourceUpdatedNotificationParam, SubscribeRequestParams, Tool,
};
use rmcp::service::{NotificationContext, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{ClientHandler, RoleClient, ServiceExt};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value as Json, json};
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use zoe_core::{Store, Tid};

use common::mcp::{Session, feed_lines, store};
use common::{
    Server as Serve, assert_exit, commit, fresh_dir, new_oids, record, s, spawn_lock, zoe,
};

/// The longest time that a test waits for an answer or a notification.
const WAIT: Duration = Duration::from_secs(30);

/// The longest time that a commit may take beside the MCP sessions.
const COMMIT_BOUND: Duration = Duration::from_secs(5);

/// The most lines of the resource `tail`.
const TAIL: usize = 100;

/// A client of rmcp that sends each URI of `notifications/resources/updated`
/// to a channel.
#[derive(Clone)]
struct Client {
    updates: UnboundedSender<String>,
}

impl ClientHandler for Client {
    // A subscription needs a session, so the client starts with
    // `initialize`.
    fn get_info(&self) -> ClientInfo {
        ClientInfo::default().with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
    }

    async fn on_resource_updated(
        &self,
        params: ResourceUpdatedNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        let _ = self.updates.send(params.uri);
    }
}

/// A session of the client of rmcp over streamable HTTP.
type Http = RunningService<RoleClient, Client>;

/// A runtime for the client of rmcp. Its threads run the session while the
/// test waits for other things.
fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// Open a session on the MCP listener of `serve`. Return it with the
/// receiver of its notifications.
fn connect(rt: &Runtime, serve: &Serve) -> (Http, UnboundedReceiver<String>) {
    let mcp = serve.mcp.expect("the server writes the line mcp");
    let (updates, received) = unbounded_channel();
    // The transport starts its worker task at once, in the runtime.
    let _runtime = rt.enter();
    let transport = StreamableHttpClientTransport::from_uri(format!("http://{mcp}/mcp"));
    let client = rt
        .block_on(Client { updates }.serve(transport))
        .expect("a session over HTTP");
    (client, received)
}

/// The JSON of `value` after a round trip through the type `T` of rmcp, so
/// that the JSON of stdio and the JSON of the client compare.
fn typed<T: Serialize + DeserializeOwned>(value: &Json) -> Json {
    let value: T =
        serde_json::from_value(value.clone()).unwrap_or_else(|error| panic!("{error}: {value}"));
    serde_json::to_value(value).unwrap()
}

/// The JSON of `value`.
fn json_of<T: Serialize>(value: &T) -> Json {
    serde_json::to_value(value).unwrap()
}

/// Return `value`, a JSON object, as the arguments of a call.
fn object(value: Json) -> JsonObject {
    match value {
        Json::Object(map) => map,
        other => panic!("not an object: {other}"),
    }
}

/// Call `tool` with `arguments` over HTTP. Return the result as JSON.
fn call(rt: &Runtime, client: &Http, tool: &str, arguments: Json) -> Json {
    let params = CallToolRequestParams::new(tool.to_owned()).with_arguments(object(arguments));
    let result: CallToolResult = rt
        .block_on(client.call_tool(params))
        .unwrap_or_else(|error| panic!("{tool}: {error}"));
    json_of(&result)
}

/// Get the prompt `name` with `arguments` over HTTP. Return its result, or
/// `{"error": ...}` with its JSON-RPC error.
fn prompt(rt: &Runtime, client: &Http, name: &str, arguments: Json) -> Json {
    let params = GetPromptRequestParams::new(name).with_arguments(object(arguments));
    match rt.block_on(client.get_prompt(params)) {
        Ok(result) => json_of(&result),
        Err(rmcp::ServiceError::McpError(error)) => json!({"error": json_of(&error)}),
        Err(error) => panic!("{name}: {error}"),
    }
}

/// Call `tool` with `arguments` over stdio. Return the result as the
/// client of rmcp gives it.
fn stdio_call(session: &mut Session, tool: &str, arguments: Json) -> Json {
    let reply = session.request("tools/call", json!({"name": tool, "arguments": arguments}));
    assert!(reply["result"].is_object(), "{tool} {arguments}: {reply}");
    typed::<CallToolResult>(&reply["result"])
}

/// Get the prompt `name` over stdio, as `prompt` gives it over HTTP.
fn stdio_prompt(session: &mut Session, name: &str, arguments: Json) -> Json {
    let reply = session.request("prompts/get", json!({"name": name, "arguments": arguments}));
    match reply.get("result") {
        Some(result) => typed::<GetPromptResult>(result),
        None => json!({"error": typed::<ErrorData>(&reply["error"])}),
    }
}

/// Tell if a result of a tool is an error.
fn failed(result: &Json) -> bool {
    result["isError"].as_bool().unwrap_or(false)
}

/// Read the resource `uri` over HTTP. Return its text, after a check of
/// its URI and its MIME type.
fn read_tail(rt: &Runtime, client: &Http, uri: &str) -> String {
    let result = rt
        .block_on(client.read_resource(ReadResourceRequestParams::new(uri)))
        .unwrap_or_else(|error| panic!("{uri}: {error}"));
    let result = json_of(&result);
    let contents = result["contents"].as_array().unwrap();
    assert_eq!(contents.len(), 1, "{result}");
    assert_eq!(contents[0]["uri"], uri, "{result}");
    assert_eq!(contents[0]["mimeType"], "application/x-ndjson", "{result}");
    contents[0]["text"].as_str().unwrap().to_owned()
}

/// Return the tid of each line of `text`, a text of the resource `tail`.
fn tids_of(text: &str) -> Vec<String> {
    text.lines()
        .map(|line| {
            let message: Json = serde_json::from_str(line).unwrap();
            message["tid"].as_str().unwrap().to_owned()
        })
        .collect()
}

/// Wait for the next URI of `notifications/resources/updated`, at most
/// `wait`.
fn update(rt: &Runtime, updates: &mut UnboundedReceiver<String>, wait: Duration) -> Option<String> {
    rt.block_on(async {
        tokio::time::timeout(wait, updates.recv())
            .await
            .ok()
            .flatten()
    })
}

/// Copy the directory `from` and everything in it to `to`.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// The calls of a test of one store, whose tids are `first` and `second`:
/// each tool, with an oid without a record, a bad id and a bad argument.
fn tool_calls(first: Tid, second: Tid) -> Vec<(&'static str, Json)> {
    let before = Tid(first.0 - 1).repr();
    let (first, second) = (first.repr(), second.repr());
    vec![
        ("object_get", json!({"oid": "0x00"})),
        ("object_get", json!({"oid": "0x01"})),
        ("object_get", json!({"oid": "0x01", "as_of": first})),
        ("object_get", json!({"oid": "0x01", "as_of": before})),
        ("object_get", json!({"oid": "0xff"})),
        ("object_get", json!({"path": "/plone"})),
        ("object_get", json!({"oid": "latest"})),
        ("history", json!({"oid": "0x01"})),
        ("history", json!({"oid": "0xff"})),
        (
            "diff",
            json!({"oid": "0x01", "tid_a": first, "tid_b": second}),
        ),
        ("references", json!({"oid": "0x00"})),
        ("space", json!({})),
        ("space", json!({"largest": 1})),
        ("verify", json!({})),
        ("verify", json!({"classes": ["a.B"]})),
        ("explain_conflict", json!({"tid": first})),
        ("explain_conflict", json!({"tid": second})),
        ("explain_conflict", json!({"tid": "latest"})),
        ("history", json!({"oid": "0x01", "unknown": 1})),
    ]
}

/// The prompts of a test of one store, whose tids are `first` and `second`,
/// with a bad argument.
fn prompt_calls(first: Tid, second: Tid) -> Vec<(&'static str, Json)> {
    vec![
        ("explain_transaction", json!({"tid": first.repr()})),
        ("explain_transaction", json!({"tid": second.repr()})),
        ("why_conflict", json!({"oid": "0x01"})),
        ("summarise_changes", json!({"since": "0x00"})),
        ("summarise_changes", json!({"since": first.repr()})),
        ("why_conflict", json!({"oid": "latest"})),
    ]
}

#[test]
fn over_http_each_tool_and_each_prompt_gives_what_the_stdio_session_gives() {
    let dir = fresh_dir("same");
    let (first, second) = store(&dir.join("store"));
    copy_dir(&dir.join("store"), &dir.join("copy"));
    let serve = Serve::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--mcp-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let rt = runtime();
    let (client, _) = connect(&rt, &serve);
    let mut stdio = Session::path(&dir.join("copy"));

    // The same server, the same instructions, the same tools and prompts.
    // Over HTTP, the server also offers its resources and their
    // subscriptions.
    let info = json_of(&*client.peer_info().expect("the result of initialize"));
    let init = &stdio.initialized;
    for key in ["serverInfo", "instructions"] {
        assert_eq!(info[key], init[key], "{key}");
    }
    for key in ["tools", "prompts"] {
        assert_eq!(
            info["capabilities"][key], init["capabilities"][key],
            "{key}"
        );
    }
    assert_eq!(
        info["capabilities"]["resources"]["subscribe"], true,
        "{info}"
    );

    let tools = rt.block_on(client.list_all_tools()).unwrap();
    let listed = stdio.request("tools/list", json!({}));
    assert_eq!(
        json_of(&tools),
        typed::<Vec<Tool>>(&listed["result"]["tools"])
    );
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_ref()).collect();
    for name in ["pack", "backup"] {
        assert!(!names.contains(&name), "the listener offers {name}");
    }
    let prompts = rt.block_on(client.list_all_prompts()).unwrap();
    let listed = stdio.request("prompts/list", json!({}));
    assert_eq!(
        json_of(&prompts),
        typed::<Vec<Prompt>>(&listed["result"]["prompts"])
    );

    // Each tool and each prompt gives the same result, errors included.
    for (tool, arguments) in tool_calls(first, second) {
        let http = call(&rt, &client, tool, arguments.clone());
        let local = stdio_call(&mut stdio, tool, arguments.clone());
        assert_eq!(http, local, "{tool} {arguments}");
    }
    let verify = call(&rt, &client, "verify", json!({}));
    assert!(!failed(&verify), "{verify}");
    for (name, arguments) in prompt_calls(first, second) {
        let http = prompt(&rt, &client, name, arguments.clone());
        let local = stdio_prompt(&mut stdio, name, arguments.clone());
        assert_eq!(http, local, "{name} {arguments}");
    }

    // The only resource is the tail of the storage.
    let resources = rt.block_on(client.list_all_resources()).unwrap();
    let uris: Vec<&str> = resources.iter().map(|r| r.uri.as_str()).collect();
    assert_eq!(uris, ["zoe://tail/1"]);
}

#[test]
fn a_session_on_a_server_with_two_storages_reads_each_by_its_name() {
    let dir = fresh_dir("two");
    let one = store(&dir.join("one"));
    let two = store(&dir.join("two"));
    assert_ne!(one, two);
    copy_dir(&dir.join("one"), &dir.join("one-copy"));
    copy_dir(&dir.join("two"), &dir.join("two-copy"));
    let serve = Serve::start(
        &[
            "--path",
            s(&dir.join("one")),
            "--storage",
            &format!("two={}", s(&dir.join("two"))),
            "--mcp-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let rt = runtime();
    let (client, _) = connect(&rt, &serve);

    // Each tool and each prompt needs the argument storage.
    let tools = rt.block_on(client.list_all_tools()).unwrap();
    assert!(!tools.is_empty());
    for tool in &tools {
        let schema = json_of(&tool.input_schema);
        assert_eq!(
            schema["properties"]["storage"]["type"], "string",
            "{}: {schema}",
            tool.name
        );
        let required = schema["required"].as_array().cloned().unwrap_or_default();
        assert!(
            required.contains(&json!("storage")),
            "{}: {schema}",
            tool.name
        );
    }
    let prompts = rt.block_on(client.list_all_prompts()).unwrap();
    assert!(!prompts.is_empty());
    for listed in &prompts {
        let arguments = json_of(&listed.arguments);
        let storage = arguments
            .as_array()
            .unwrap()
            .iter()
            .find(|argument| argument["name"] == "storage")
            .unwrap_or_else(|| panic!("{}: no argument storage", listed.name));
        assert_eq!(storage["required"], true, "{}", listed.name);
    }

    // Each storage gives what a stdio session on a copy of its store gives.
    for (name, (first, second), copy) in [("1", one, "one-copy"), ("two", two, "two-copy")] {
        let mut stdio = Session::path(&dir.join(copy));
        for (tool, arguments) in tool_calls(first, second) {
            let mut named = arguments.clone();
            named["storage"] = json!(name);
            let http = call(&rt, &client, tool, named);
            let local = stdio_call(&mut stdio, tool, arguments.clone());
            assert_eq!(http, local, "{name}: {tool} {arguments}");
        }
        for (prompt_name, arguments) in prompt_calls(first, second) {
            let mut named = arguments.clone();
            named["storage"] = json!(name);
            let http = prompt(&rt, &client, prompt_name, named);
            let local = stdio_prompt(&mut stdio, prompt_name, arguments.clone());
            assert_eq!(http, local, "{name}: {prompt_name} {arguments}");
        }
    }

    // A call without a storage, or with an unknown one, is a tool error that
    // names the argument, and the session goes on.
    for arguments in [
        json!({"oid": "0x01"}),
        json!({"oid": "0x01", "storage": "three"}),
    ] {
        let result = call(&rt, &client, "history", arguments.clone());
        assert!(failed(&result), "{arguments}: {result}");
        let text = result["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("storage"), "{text}");
    }
    let missing = prompt(&rt, &client, "why_conflict", json!({"oid": "0x01"}));
    assert_eq!(missing["error"]["code"], -32602, "{missing}");
    let history = call(
        &rt,
        &client,
        "history",
        json!({"oid": "0x01", "storage": "two"}),
    );
    assert!(!failed(&history), "{history}");

    // One tail for each storage.
    let resources = rt.block_on(client.list_all_resources()).unwrap();
    let mut uris: Vec<&str> = resources.iter().map(|r| r.uri.as_str()).collect();
    uris.sort_unstable();
    assert_eq!(uris, ["zoe://tail/1", "zoe://tail/two"]);
    let tail = read_tail(&rt, &client, "zoe://tail/two");
    assert_eq!(tids_of(&tail), [two.0.repr(), two.1.repr()]);
}

#[test]
fn a_subscription_to_the_tail_gets_a_notification_after_a_commit_of_a_zeo_client() {
    let dir = fresh_dir("tail");
    let (first, second) = store(&dir.join("store"));
    let serve = Serve::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--mcp-listen",
            "127.0.0.1:0",
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let rt = runtime();
    let (client, mut updates) = connect(&rt, &serve);
    let uri = "zoe://tail/1";

    // Before a commit, the tail holds the two transactions of the store, as
    // the feed gives them.
    let tail = read_tail(&rt, &client, uri);
    assert_eq!(tids_of(&tail), [first.repr(), second.repr()]);
    assert_eq!(tail, feed_lines(serve.admin.unwrap(), "1", 2).concat());

    rt.block_on(client.subscribe(SubscribeRequestParams::new(uri)))
        .unwrap();
    let mut zeo = serve.client("1");
    let oid = new_oids(&mut zeo, 1)[0];
    let tid = commit(&mut zeo, 1, &[(oid, 0, record(b"one"))]).unwrap();
    let updated = update(&rt, &mut updates, WAIT).expect("a notification after the commit");
    assert_eq!(updated, uri);
    let tail = read_tail(&rt, &client, uri);
    assert_eq!(tids_of(&tail).last(), Some(&Tid(tid).repr()), "{tail}");

    // A burst of commits: at most one notification each second, and the
    // tail then holds the newest 100 transactions, oldest first, as the
    // feed gives them.
    while update(&rt, &mut updates, Duration::from_millis(1500)).is_some() {}
    let started = Instant::now();
    let mut serial = tid;
    for txn in 2..122 {
        serial = commit(&mut zeo, txn, &[(oid, serial, record(b"more"))]).unwrap();
    }
    let mut count = 0;
    while update(&rt, &mut updates, Duration::from_millis(2500)).is_some() {
        count += 1;
    }
    let seconds = started.elapsed().as_secs_f64().ceil() as usize;
    assert!(count >= 1, "no notification after the burst");
    assert!(count <= seconds + 1, "{count} notifications in {seconds} s");
    let tail = read_tail(&rt, &client, uri);
    let tids = tids_of(&tail);
    assert_eq!(tids.len(), TAIL);
    assert_eq!(tids.last(), Some(&Tid(serial).repr()));
    let feed = feed_lines(serve.admin.unwrap(), "1", 2 + 121);
    assert_eq!(tail, feed[feed.len() - TAIL..].concat());

    // A client that unsubscribes gets no more notification.
    rt.block_on(client.unsubscribe(rmcp::model::UnsubscribeRequestParams::new(uri)))
        .unwrap();
    commit(&mut zeo, 200, &[(oid, serial, record(b"last"))]).unwrap();
    assert_eq!(update(&rt, &mut updates, Duration::from_secs(3)), None);
}

#[test]
fn fifty_tool_calls_beside_sixteen_zeo_writers_delay_no_commit_past_the_bound() {
    let dir = fresh_dir("writers");
    store(&dir.join("store"));
    let serve = Serve::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--mcp-listen",
            "127.0.0.1:0",
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let rt = runtime();
    let (client, _) = connect(&rt, &serve);
    let serve = Arc::new(serve);

    let writers: Vec<_> = (0..16)
        .map(|_| {
            let serve = Arc::clone(&serve);
            std::thread::spawn(move || {
                let mut zeo = serve.client("1");
                let oid = new_oids(&mut zeo, 1)[0];
                let mut serial = 0;
                let mut longest = Duration::ZERO;
                for txn in 0..20 {
                    let started = Instant::now();
                    serial = commit(&mut zeo, txn, &[(oid, serial, record(b"w"))]).unwrap();
                    longest = longest.max(started.elapsed());
                }
                longest
            })
        })
        .collect();

    let calls = [
        ("space", json!({})),
        ("history", json!({"oid": "0x01"})),
        ("object_get", json!({"oid": "0x00"})),
        ("references", json!({"oid": "0x00"})),
        ("explain_conflict", json!({"tid": "0x00"})),
    ];
    let results = rt.block_on(async {
        let mut tasks = Vec::new();
        for n in 0..50 {
            let (tool, arguments) = calls[n % calls.len()].clone();
            let peer = client.peer().clone();
            tasks.push(tokio::spawn(async move {
                let params =
                    CallToolRequestParams::new(tool).with_arguments(object(arguments.clone()));
                (tool, arguments, peer.call_tool(params).await)
            }));
        }
        let mut results = Vec::new();
        for task in tasks {
            results.push(task.await.unwrap());
        }
        results
    });
    for (tool, arguments, result) in results {
        let result = result.unwrap_or_else(|error| panic!("{tool}: {error}"));
        // A tid without a transaction is a tool error; the others answer.
        if tool != "explain_conflict" {
            assert!(!failed(&json_of(&result)), "{tool} {arguments}");
        }
    }
    for writer in writers {
        let longest = writer.join().unwrap();
        assert!(
            longest < COMMIT_BOUND,
            "a commit took {longest:?} beside the MCP calls"
        );
    }

    // The metrics count the session and the calls of each tool.
    let metrics = get(serve.admin.unwrap(), "/metrics");
    assert!(
        metrics.lines().any(|line| line == "zoe_mcp_sessions 1"),
        "{metrics}"
    );
    for (tool, _) in calls {
        let sample = format!("zoe_mcp_calls_total{{storage=\"1\",tool=\"{tool}\"}} 10");
        assert!(
            metrics.lines().any(|line| line == sample),
            "{sample}\n{metrics}"
        );
    }
}

/// Send `GET PATH` to the admin port `admin`. Return the body of the reply.
fn get(admin: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect_timeout(&admin, WAIT).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(stream, "GET {path} HTTP/1.1\r\nHost: zoe\r\n\r\n").unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    let (head, body) = reply.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    body.to_owned()
}

#[test]
fn a_non_loopback_address_without_a_client_ca_is_a_usage_error() {
    let certs = certs();
    let dir = fresh_dir("usage");
    let path = dir.join("store");
    let (cert, key) = (certs.join("server.pem"), certs.join("server.key"));
    let read_only_ca = certs.join("read-only-ca.pem");
    let tls = ["--tls-cert", s(&cert), "--tls-key", s(&key)];
    let read_only = ["--tls-read-only-client-ca", s(&read_only_ca)];
    for extra in [&[][..], &tls[..], &[&tls[..], &read_only[..]].concat()[..]] {
        let mut args = vec!["serve", "--path", s(&path), "--mcp-listen", "0.0.0.0:0"];
        args.extend_from_slice(extra);
        let output = zoe(&args, &[]);
        assert_exit(&output, 2, &format!("zoe {args:?}"));
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("--mcp-listen"), "{stderr}");
        assert!(!path.exists(), "a usage error created the store");
    }
    // The twin too.
    let output = zoe(
        &["serve", "--path", s(&path)],
        &[("ZOE_MCP_LISTEN", "0.0.0.0:0")],
    );
    assert_exit(&output, 2, "ZOE_MCP_LISTEN=0.0.0.0:0");
    assert!(!path.exists(), "a usage error created the store");
}

#[test]
fn with_a_client_ca_a_session_without_a_certificate_is_refused() {
    let certs = certs();
    let dir = fresh_dir("tls");
    store(&dir.join("store"));
    for listen in ["127.0.0.1:0", "0.0.0.0:0"] {
        let serve = Serve::start(
            &[
                "--path",
                s(&dir.join("store")),
                "--mcp-listen",
                listen,
                "--tls-cert",
                s(&certs.join("server.pem")),
                "--tls-key",
                s(&certs.join("server.key")),
                "--tls-client-ca",
                s(&certs.join("client-ca.pem")),
                "--tls-read-only-client-ca",
                s(&certs.join("read-only-ca.pem")),
            ],
            &[],
        );
        let port = serve.mcp.expect("the server writes the line mcp").port();
        let mcp = SocketAddr::from(([127, 0, 0, 1], port));

        // No certificate: no answer. Plain HTTP: no answer either.
        let refused = initialize_over_tls(mcp, certs, None);
        assert!(
            !refused
                .as_deref()
                .unwrap_or_default()
                .contains("serverInfo"),
            "{listen}: a client without a certificate got {refused:?}"
        );
        let plain = initialize_in_plain(mcp);
        assert!(
            !plain.as_deref().unwrap_or_default().contains("serverInfo"),
            "{listen}: a plain client got {plain:?}"
        );

        // A certificate of either CA gets the same tools.
        for name in ["writer", "reader"] {
            let answer = initialize_over_tls(mcp, certs, Some(name))
                .unwrap_or_else(|error| panic!("{listen}: {name}: {error}"));
            assert!(answer.contains("serverInfo"), "{listen}: {name}: {answer}");
        }
        drop(serve);
    }
}

#[test]
fn a_stop_of_the_server_ends_the_sessions_within_the_shutdown_timeout() {
    let dir = fresh_dir("stop");
    store(&dir.join("store"));
    let mut serve = Serve::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--mcp-listen",
            "127.0.0.1:0",
            "--shutdown-timeout",
            "5",
        ],
        &[],
    );
    let rt = runtime();
    let (client, _) = connect(&rt, &serve);
    let (other, _) = connect(&rt, &serve);
    // A subscription holds a stream open.
    rt.block_on(client.subscribe(SubscribeRequestParams::new("zoe://tail/1")))
        .unwrap();
    let history = call(&rt, &other, "history", json!({"oid": "0x01"}));
    assert!(!failed(&history), "{history}");

    let (status, took) = serve.terminate(WAIT);
    assert!(status.success(), "{status}");
    assert!(
        took < Duration::from_secs(5),
        "the stop took {took:?} with two MCP sessions"
    );
    // The sessions ended, and no session held the store: it closed cleanly.
    let after =
        CallToolRequestParams::new("history").with_arguments(object(json!({"oid": "0x01"})));
    assert!(rt.block_on(other.call_tool(after)).is_err());
    let _spawn = spawn_lock();
    Store::open_read_only(dir.join("store")).expect("a clean close");
}

/// Send the request `initialize` to the MCP listener at `addr` over TLS,
/// with the client certificate `client` of `certs`, or none. Return what
/// the listener answered, up to the first answer that holds `serverInfo`.
fn initialize_over_tls(addr: SocketAddr, certs: &Path, client: Option<&str>) -> io::Result<String> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(certs.join("server-ca.pem")).unwrap() {
        roots.add(cert.unwrap()).unwrap();
    }
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let config = match client {
        None => builder.with_no_client_auth(),
        Some(name) => {
            let chain = CertificateDer::pem_file_iter(certs.join(format!("{name}.pem")))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            let key = PrivateKeyDer::from_pem_file(certs.join(format!("{name}.key"))).unwrap();
            builder.with_client_auth_cert(chain, key).unwrap()
        }
    };
    let name = ServerName::try_from("127.0.0.1").unwrap();
    let connection = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
    let tcp = TcpStream::connect_timeout(&addr, WAIT)?;
    tcp.set_read_timeout(Some(WAIT))?;
    let mut tls = rustls::StreamOwned::new(connection, tcp);
    exchange(&mut tls, addr)
}

/// Send the request `initialize` to the MCP listener at `addr` in plain
/// HTTP. Return what the listener answered.
fn initialize_in_plain(addr: SocketAddr) -> io::Result<String> {
    let mut tcp = TcpStream::connect_timeout(&addr, WAIT)?;
    tcp.set_read_timeout(Some(Duration::from_secs(5)))?;
    exchange(&mut tcp, addr)
}

/// Write the request `initialize` on `stream`, and read the answer until it
/// holds `serverInfo`, or until the stream ends or fails.
fn exchange(stream: &mut impl ReadWrite, addr: SocketAddr) -> io::Result<String> {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "acceptance", "version": "0"}
        }
    })
    .to_string();
    write!(
        stream,
        "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n\
         Accept: application/json, text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )?;
    stream.flush()?;
    let mut answer = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let read = match stream.read(&mut buffer) {
            Ok(read) => read,
            Err(error) if answer.is_empty() => return Err(error),
            Err(_) => 0,
        };
        answer.extend_from_slice(&buffer[..read]);
        let text = String::from_utf8_lossy(&answer).into_owned();
        if read == 0 || text.contains("serverInfo") {
            return Ok(text);
        }
    }
}

/// A stream that reads and writes.
trait ReadWrite: Read + Write {}

impl<T: Read + Write> ReadWrite for T {}

/// Run `openssl` with `args` in `dir`. Fail the test when it fails.
fn openssl(dir: &Path, args: &[&str]) {
    let mut command = Command::new("openssl");
    command
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = {
        let _spawn = spawn_lock();
        command.output().unwrap()
    };
    assert!(
        output.status.success(),
        "openssl {args:?}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The arguments of a new P-256 key without a password.
const NEW_KEY: &[&str] = &[
    "-newkey",
    "ec",
    "-pkeyopt",
    "ec_paramgen_curve:prime256v1",
    "-nodes",
];

/// Make a self-signed CA certificate `NAME.pem` with its key `NAME.key`.
fn self_signed(dir: &Path, name: &str) {
    let subject = format!("/CN={name}");
    let (key, cert) = (format!("{name}.key"), format!("{name}.pem"));
    let mut args = vec!["req", "-x509", "-days", "2", "-subj", &subject];
    args.extend_from_slice(NEW_KEY);
    args.extend_from_slice(&["-keyout", &key, "-out", &cert]);
    args.extend_from_slice(&[
        "-addext",
        "basicConstraints = critical, CA:TRUE",
        "-addext",
        "keyUsage = critical, keyCertSign, cRLSign, digitalSignature",
    ]);
    openssl(dir, &args);
}

/// Make the certificate `NAME.pem` with the extensions `extensions` and
/// its key `NAME.key`, signed by the key of the CA `ca`.
fn signed(dir: &Path, name: &str, ca: &str, extensions: &str) {
    let subject = format!("/CN={name}");
    let (key, request) = (format!("{name}.key"), format!("{name}.csr"));
    let (ext, cert) = (format!("{name}.ext"), format!("{name}.pem"));
    let (ca_cert, ca_key, serial) = (
        format!("{ca}.pem"),
        format!("{ca}.key"),
        format!("{ca}.srl"),
    );
    let mut args = vec!["req", "-subj", &subject];
    args.extend_from_slice(NEW_KEY);
    args.extend_from_slice(&["-keyout", &key, "-out", &request]);
    openssl(dir, &args);
    std::fs::write(dir.join(&ext), extensions).unwrap();
    openssl(
        dir,
        &[
            "x509",
            "-req",
            "-in",
            &request,
            "-CA",
            &ca_cert,
            "-CAkey",
            &ca_key,
            "-CAserial",
            &serial,
            "-CAcreateserial",
            "-days",
            "2",
            "-extfile",
            &ext,
            "-out",
            &cert,
        ],
    );
}

/// Return the directory of the certificates of the test. The first call
/// makes them.
///
/// - `server-ca` signs `server`, valid for 127.0.0.1.
/// - `client-ca` signs `writer`, a client certificate.
/// - `read-only-ca` signs `reader`, a read-only client certificate.
fn certs() -> &'static Path {
    static CERTS: OnceLock<PathBuf> = OnceLock::new();
    CERTS.get_or_init(|| {
        let dir = fresh_dir("mcp-http-certs");
        for name in ["server-ca", "client-ca", "read-only-ca"] {
            self_signed(&dir, name);
        }
        signed(
            &dir,
            "server",
            "server-ca",
            "basicConstraints = critical, CA:FALSE\n\
             extendedKeyUsage = serverAuth\n\
             subjectAltName = IP:127.0.0.1\n",
        );
        let client = "basicConstraints = critical, CA:FALSE\n\
                      extendedKeyUsage = clientAuth\n";
        signed(&dir, "writer", "client-ca", client);
        signed(&dir, "reader", "read-only-ca", client);
        // Each test of this binary can use the certificates. So the
        // directory stays after the tests.
        dir.keep()
    })
}
