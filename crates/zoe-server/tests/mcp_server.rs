//! Acceptance test of `zoe mcp` against a server (F20, "MCP server,
//! `zoe mcp`").
//!
//! `zoe mcp --server ADDRESS --storage NAME` reads a running server through
//! the server source of Loupe, over the ZEO protocol, and serves the same
//! ops tools and prompts over stdio as `zoe mcp --path`. The test serves a
//! generated store with `zoe serve` and opens a copy of the same store with
//! `zoe mcp --path`. Each tool and each prompt gives the same JSON on both,
//! errors included, except `verify`: it needs the files of a store, so
//! against a server it is a tool error.
//!
//! The session registers read-only and sends no call that writes: the
//! server counts no transaction. A commit of another client shows in the
//! next `history`. A read-only client certificate works. A stop of the
//! server gives a tool error, and a call after the restart answers.
//! `--path` with `--server` is a usage error.
//!
//! With `--admin HOST:PORT`, the admin port of the server, the session also
//! serves the resource `zoe://tail/NAME` of its storage over stdio: the
//! lines of the newest 100 transactions of the feed, oldest first, read
//! from the stream of the feed (ADR 0062). A client that subscribes to it
//! gets `notifications/resources/updated` after a commit. A read gives the
//! message of a port that refuses the feed. On a store folder there is no
//! tail, and `--admin` needs `--server`.
//!
//! The store is the fixture of the zoe-loupe tests, a small site with the
//! shapes of a Plone site, with a deletion and a blob after it. The test
//! makes its certificates with the `openssl` command, so the repository
//! holds no key.

mod common;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use zoe_core::{Oid, Store, Tid};
use zoe_loupe::{parse_oid, parse_tid, tid_repr};

use common::mcp::{Session, feed_lines};
use common::{
    Conn, Fresh, Server as Serve, Value, assert_exit, commit, fresh_dir, record, s, spawn_lock, zoe,
};

/// The fixture of the zoe-loupe tests: the transactions of a small site,
/// which `fixture/generate.py` of zoe-loupe wrote with ZODB.
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../zoe-loupe/tests/fixture/records.txt"
);

/// The record of a `ZODB.blob.Blob`, with an empty state.
const BLOB: &[u8] = b"\x80\x03cZODB.blob\nBlob\nq\x00.\x80\x03N.";

/// One transaction of the fixture.
struct Txn {
    tid: Tid,
    user: Vec<u8>,
    description: Vec<u8>,
    extension: Vec<u8>,
    records: Vec<(Oid, Vec<u8>)>,
}

/// What the test knows of its generated store.
struct Generated {
    /// The tid of each transaction, in commit order.
    tids: Vec<Tid>,
    /// Every oid with a record.
    oids: Vec<Oid>,
    /// The paths of the fixture.
    paths: Vec<String>,
}

fn hex_bytes(field: &str) -> Vec<u8> {
    let hex = field.strip_prefix('x').unwrap();
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

/// Read the transactions and the paths of the fixture.
fn fixture() -> (Vec<Txn>, Vec<String>) {
    let text = std::fs::read_to_string(FIXTURE).unwrap();
    let mut txns: Vec<Txn> = Vec::new();
    let mut paths: Vec<String> = Vec::new();
    for line in text.lines() {
        let fields: Vec<&str> = line.split(' ').collect();
        match fields[..] {
            ["txn", tid, user, description, extension] => txns.push(Txn {
                tid: Tid(u64::from_str_radix(tid, 16).unwrap()),
                user: hex_bytes(user),
                description: hex_bytes(description),
                extension: hex_bytes(extension),
                records: Vec::new(),
            }),
            ["rec", oid, data] => txns
                .last_mut()
                .unwrap()
                .records
                .push((Oid(u64::from_str_radix(oid, 16).unwrap()), hex_bytes(data))),
            ["path", path, ..] => {
                if !paths.iter().any(|p| p == path) {
                    paths.push(path.to_owned());
                }
            }
            _ => panic!("unknown line in records.txt: {line}"),
        }
    }
    (txns, paths)
}

/// Write the fixture to a new store in `dir`, with its tids. Then delete
/// one object and store a blob, each in a transaction of its own, and
/// close the store.
fn generate(dir: &Path) -> Generated {
    let (txns, paths) = fixture();
    let _spawn = spawn_lock();
    let store = Store::open(dir).unwrap();
    let mut tids = Vec::new();
    let mut oids: Vec<Oid> = Vec::new();
    for txn in &txns {
        let mut copy = store
            .tpc_begin_restore(txn.tid, &txn.user, &txn.description, &txn.extension)
            .unwrap();
        for (oid, data) in &txn.records {
            copy.restore(*oid, Some(data.as_slice())).unwrap();
            if !oids.contains(oid) {
                oids.push(*oid);
            }
        }
        copy.vote().unwrap();
        tids.push(copy.finish().unwrap());
    }

    // The deletion: the last object of the fixture.
    let deleted = *oids.last().unwrap();
    let serial = store
        .load_before(deleted, Tid::MAX)
        .unwrap()
        .unwrap()
        .serial;
    let mut txn = store
        .tpc_begin(b"editor", b"delete an object", b"")
        .unwrap();
    txn.delete(deleted, serial).unwrap();
    txn.vote().unwrap();
    tids.push(txn.finish().unwrap());

    // The blob, in an object of its own.
    let blob = store.new_oid().unwrap();
    let mut txn = store.tpc_begin(b"editor", b"add a blob", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(b"the bytes of the blob").unwrap();
    txn.store_blob(blob, Tid(0), BLOB, file).unwrap();
    txn.vote().unwrap();
    tids.push(txn.finish().unwrap());
    oids.push(blob);
    drop(store);

    Generated { tids, oids, paths }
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

/// A generated store in `<dir>/store`, and a copy of it in `<dir>/copy`.
/// Return the directory and what the test knows of the store.
fn generated(name: &str) -> (Fresh, Generated) {
    let dir = fresh_dir(name);
    let generated = generate(&dir.join("store"));
    copy_dir(&dir.join("store"), &dir.join("copy"));
    (dir, generated)
}

/// Start `zoe mcp --server` on the storage `1` of `serve`, without TLS.
fn against(serve: &Serve) -> Session {
    let address = serve.addr.to_string();
    Session::start(&["--server", &address, "--storage", "1"], &[])
}

/// Call `tool` with `arguments`, and return the whole result: its
/// content, its structured content and `isError`.
fn call(session: &mut Session, tool: &str, arguments: Json) -> Json {
    let reply = session.request("tools/call", json!({"name": tool, "arguments": arguments}));
    assert!(reply["result"].is_object(), "{tool} {arguments}: {reply}");
    reply["result"].clone()
}

/// Get the prompt `name` with `arguments`. Return its result, or its
/// JSON-RPC error.
fn prompt(session: &mut Session, name: &str, arguments: Json) -> Json {
    let reply = session.request("prompts/get", json!({"name": name, "arguments": arguments}));
    match reply.get("result") {
        Some(result) => result.clone(),
        None => json!({"error": reply["error"]}),
    }
}

/// Tell if a result of a tool is an error.
fn failed(result: &Json) -> bool {
    result["isError"].as_bool().unwrap_or(false)
}

/// The two sessions of a test: one against the server, one on the copy of
/// its store.
struct Pair {
    server: Session,
    folder: Session,
}

impl Pair {
    /// Call `tool` on both sessions. Check that both give the same result,
    /// and return it.
    fn call(&mut self, tool: &str, arguments: Json) -> Json {
        let server = call(&mut self.server, tool, arguments.clone());
        let folder = call(&mut self.folder, tool, arguments.clone());
        assert_eq!(server, folder, "{tool} {arguments}");
        server
    }

    /// Get the prompt `name` on both sessions. Check that both give the
    /// same result, and return it.
    fn prompt(&mut self, name: &str, arguments: Json) -> Json {
        let server = prompt(&mut self.server, name, arguments.clone());
        let folder = prompt(&mut self.folder, name, arguments.clone());
        assert_eq!(server, folder, "{name} {arguments}");
        server
    }

    /// Send `method` to both sessions. Check that both give the same
    /// result, and return it.
    fn request(&mut self, method: &str) -> Json {
        let server = self.server.request(method, json!({}));
        let folder = self.folder.request(method, json!({}));
        assert_eq!(server["result"], folder["result"], "{method}");
        server["result"].clone()
    }
}

/// Return the value of `key` in the status of the storage of `conn`.
fn status(conn: &mut Conn, key: &str) -> Value {
    let Value::Map(entries) = conn.call("server_status", vec![]).unwrap() else {
        panic!("the status is not a map");
    };
    entries
        .into_iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
        .unwrap_or_else(|| panic!("no {key} in the status"))
}

#[test]
fn each_tool_and_each_prompt_of_a_server_gives_the_json_of_its_folder() {
    let (dir, generated) = generated("same-json");
    let serve = Serve::path(&dir.join("store"));
    let mut pair = Pair {
        server: against(&serve),
        folder: Session::path(&dir.join("copy")),
    };
    let tid = |t: &Tid| tid_repr(*t);
    let oid = |o: &Oid| zoe_loupe::oid_repr(*o);
    let last = generated.tids.last().unwrap();

    // The same tools and the same prompts.
    let tools = pair.request("tools/list");
    let names: Vec<&str> = tools["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    for name in ["object_get", "history", "diff", "references", "space"] {
        assert!(names.contains(&name), "no tool {name} in {names:?}");
    }
    for name in ["pack", "backup"] {
        assert!(!names.contains(&name), "a read-only server offers {name}");
    }
    pair.request("prompts/list");

    // Each object as of the last transaction and as of each tid, the tid
    // before the first transaction too, and an oid without a record.
    let mut views = vec![None, Some(Tid(generated.tids[0].0 - 1))];
    views.extend(generated.tids.iter().copied().map(Some));
    for view in &views {
        for o in generated.oids.iter().chain([&Oid(0xffff)]) {
            let mut arguments = json!({"oid": oid(o)});
            if let Some(t) = view {
                arguments["as_of"] = json!(tid(t));
            }
            pair.call("object_get", arguments);
        }
        for path in &generated.paths {
            let mut arguments = json!({"path": path});
            if let Some(t) = view {
                arguments["as_of"] = json!(tid(t));
            }
            pair.call("object_get", arguments);
        }
    }
    let doc = pair.call("object_get", json!({"path": "/plone/folder/doc"}));
    assert!(!failed(&doc), "{doc}");
    assert_eq!(doc["structuredContent"]["class"], "app.content.Document");

    // Each history and its diffs, each list of references.
    for o in generated.oids.iter().chain([&Oid(0xffff)]) {
        pair.call("references", json!({"oid": oid(o)}));
        let history = pair.call("history", json!({"oid": oid(o)}));
        if failed(&history) {
            continue;
        }
        let tids: Vec<String> = history["structuredContent"]["revisions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|revision| revision["tid"].as_str().unwrap().to_owned())
            .collect();
        let mut pairs: Vec<(String, String)> = tids
            .windows(2)
            .map(|w| (w[1].clone(), w[0].clone()))
            .collect();
        pairs.push((tids.last().unwrap().clone(), tids[0].clone()));
        pairs.push((tid(&generated.tids[0]), tid(last)));
        for (a, b) in pairs {
            pair.call("diff", json!({"oid": oid(o), "tid_a": a, "tid_b": b}));
        }
    }

    // The space over the wire, with its limits.
    let space = pair.call("space", json!({}));
    assert!(!failed(&space), "{space}");
    assert_eq!(
        space["structuredContent"]["blobs"],
        json!({"count": 1, "bytes": 21})
    );
    assert_eq!(space["structuredContent"]["tid"], tid(last));
    pair.call("space", json!({"largest": 3}));

    // Each transaction, a tid without a transaction, and a bad id.
    for t in &generated.tids {
        let explained = pair.call("explain_conflict", json!({"tid": tid(t)}));
        assert!(!failed(&explained), "{explained}");
    }
    let none = pair.call("explain_conflict", json!({"tid": tid(&Tid(last.0 + 1))}));
    assert!(failed(&none), "{none}");
    pair.call("explain_conflict", json!({"tid": "latest"}));

    // The prompts.
    for t in &generated.tids {
        pair.prompt("explain_transaction", json!({"tid": tid(t)}));
        pair.prompt("summarise_changes", json!({"since": tid(t)}));
    }
    pair.prompt("summarise_changes", json!({"since": "0x00"}));
    for o in generated.oids.iter().chain([&Oid(0xffff)]) {
        pair.prompt("why_conflict", json!({"oid": oid(o)}));
    }

    // verify needs the files of a store: against a server it is a tool
    // error that says so, and the session goes on.
    let verify = call(&mut pair.server, "verify", json!({}));
    assert!(failed(&verify), "{verify}");
    let text = verify["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("verify"), "{text}");
    assert!(!failed(&call(&mut pair.folder, "verify", json!({}))));
    assert!(!failed(&call(
        &mut pair.server,
        "history",
        json!({"oid": "0x00"})
    )));

    // The session sent no call that writes: the server counts no
    // transaction, while the session runs and after it ends.
    let mut raw = serve.client("1");
    let counts = |raw: &mut Conn| {
        ["active_txns", "stores", "commits", "aborts"].map(|key| status(raw, key).as_u64())
    };
    assert_eq!(counts(&mut raw), [Some(0); 4]);
    drop(pair);
    let until = Instant::now() + Duration::from_secs(30);
    while status(&mut raw, "connections").as_u64() != Some(1) {
        assert!(Instant::now() < until, "the sessions did not end");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(counts(&mut raw), [Some(0); 4]);
}

#[test]
fn a_commit_of_another_client_shows_in_the_next_history() {
    let (dir, _) = generated("other-client");
    let serve = Serve::path(&dir.join("store"));
    let mut session = against(&serve);
    let doc = call(
        &mut session,
        "object_get",
        json!({"path": "/plone/folder/doc"}),
    );
    let doc = &doc["structuredContent"];
    let oid = doc["oid"].as_str().unwrap();
    let serial = doc["serial"].as_str().unwrap();
    let history = call(&mut session, "history", json!({"oid": oid}));
    assert_eq!(
        history["structuredContent"]["revisions"][0]["tid"], serial,
        "{history}"
    );

    // Another client writes a new revision of the document.
    let mut other = serve.client("1");
    let (o, s) = (parse_oid(oid).unwrap(), parse_tid(serial).unwrap());
    let new = Tid(commit(&mut other, 1, &[(o.0, s.0, record(b"new"))]).unwrap());

    // The next history shows it first, and so does the next object_get.
    let history = call(&mut session, "history", json!({"oid": oid}));
    let revisions = &history["structuredContent"]["revisions"];
    assert_eq!(revisions[0]["tid"], tid_repr(new), "{history}");
    assert_eq!(revisions[0]["user"], "user");
    assert_eq!(revisions[1]["tid"], serial);
    let now = call(&mut session, "object_get", json!({"oid": oid}));
    assert_eq!(now["structuredContent"]["serial"], tid_repr(new));
    let explained = call(
        &mut session,
        "explain_conflict",
        json!({"tid": tid_repr(new)}),
    );
    assert_eq!(
        explained["structuredContent"]["objects"][0]["before"]["tid"], serial,
        "{explained}"
    );
}

#[test]
fn a_stop_of_the_server_gives_a_tool_error_and_a_call_after_the_restart_answers() {
    let (dir, _) = generated("stop");
    let mut serve = Serve::path(&dir.join("store"));
    let mut session = against(&serve);
    let root = call(&mut session, "object_get", json!({"oid": "0x00"}));
    assert!(!failed(&root), "{root}");

    serve.kill();
    let lost = call(&mut session, "object_get", json!({"oid": "0x00"}));
    assert!(failed(&lost), "{lost}");
    let again = call(&mut session, "history", json!({"oid": "0x00"}));
    assert!(failed(&again), "{again}");

    serve.restart();
    let back = call(&mut session, "object_get", json!({"oid": "0x00"}));
    assert_eq!(back, root);
    let history = call(&mut session, "history", json!({"oid": "0x00"}));
    assert!(!failed(&history), "{history}");
}

#[test]
fn path_with_server_is_a_usage_error() {
    let dir = fresh_dir("usage");
    let output = zoe(&["mcp", "--path", s(&dir), "--server", "127.0.0.1:1"], &[]);
    assert_exit(&output, 2, "zoe mcp --path --server");
    assert!(output.stdout.is_empty());
    // One of them is necessary.
    let output = zoe(&["mcp"], &[]);
    assert_exit(&output, 2, "zoe mcp");
    assert!(output.stdout.is_empty());
}

#[test]
fn the_tail_over_stdio_follows_the_feed_of_the_admin_port() {
    let (dir, generated) = generated("tail");
    let serve = Serve::start(
        &[
            "--path",
            s(&dir.join("store")),
            "--admin-listen",
            "127.0.0.1:0",
        ],
        &[],
    );
    let (address, admin) = (serve.addr.to_string(), serve.admin.unwrap());
    let mut session = Session::start(
        &[
            "--server",
            &address,
            "--storage",
            "1",
            "--admin",
            &admin.to_string(),
        ],
        &[],
    );
    let uri = "zoe://tail/1";
    assert_eq!(
        session.initialized["capabilities"]["resources"]["subscribe"], true,
        "{}",
        session.initialized
    );
    let list = session.request("resources/list", json!({}));
    let uris: Vec<&str> = list["result"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|resource| resource["uri"].as_str().unwrap())
        .collect();
    assert_eq!(uris, [uri], "{list}");

    // The tail holds the line of each transaction, as the feed gives it.
    let read = |session: &mut Session| {
        let reply = session.request("resources/read", json!({"uri": uri}));
        let contents = &reply["result"]["contents"];
        assert_eq!(contents[0]["uri"], uri, "{reply}");
        assert_eq!(contents[0]["mimeType"], "application/x-ndjson", "{reply}");
        contents[0]["text"].as_str().unwrap().to_owned()
    };
    let count = generated.tids.len();
    assert!(count < 100);
    assert_eq!(read(&mut session), feed_lines(admin, "1", count).concat());

    // A subscription gets a notification after a commit of a ZEO client,
    // and the next read holds the commit.
    let reply = session.request("resources/subscribe", json!({"uri": uri}));
    assert!(reply["result"].is_object(), "{reply}");
    let mut other = serve.client("1");
    let (o, serial) = {
        let root = session.call("object_get", json!({"oid": "0x00"})).1;
        (
            parse_oid(root["oid"].as_str().unwrap()).unwrap(),
            parse_tid(root["serial"].as_str().unwrap()).unwrap(),
        )
    };
    let tid = Tid(commit(&mut other, 1, &[(o.0, serial.0, record(b"tail"))]).unwrap());
    let params = session.notification("notifications/resources/updated");
    assert_eq!(params["uri"], uri, "{params}");
    let text = read(&mut session);
    let last: Json = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    assert_eq!(last["tid"], tid_repr(tid), "{text}");
    assert_eq!(text, feed_lines(admin, "1", count + 1).concat());

    // On a store folder there is no tail.
    let mut folder = Session::path(&dir.join("copy"));
    assert!(
        folder.initialized["capabilities"]["resources"].is_null(),
        "{}",
        folder.initialized
    );
    let reply = folder.request("resources/read", json!({"uri": uri}));
    assert!(reply["error"].is_object(), "{reply}");
}

#[test]
fn a_read_of_the_tail_gives_the_message_of_a_403_of_the_admin_port() {
    let (dir, _generated) = generated("tail-forbidden");
    let store = dir.join("store");
    let serve = Serve::start(&["--path", s(&store), "--admin-listen", "127.0.0.1:0"], &[]);
    // The port listens on 127.0.0.1. A connect to 0.0.0.0 reaches it, but
    // the port refuses this address in `Host`.
    let admin = format!("0.0.0.0:{}", serve.admin.unwrap().port());
    let address = serve.addr.to_string();
    let mut session = Session::start(&["--server", &address, "--admin", &admin], &[]);
    let reply = session.request("resources/read", json!({"uri": "zoe://tail/1"}));
    let message = reply["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("403 forbidden: the header Host"),
        "{reply}"
    );
}

#[test]
fn admin_needs_a_server() {
    let dir = fresh_dir("admin-usage");
    let output = zoe(&["mcp", "--path", s(&dir), "--admin", "127.0.0.1:1"], &[]);
    assert_exit(&output, 2, "zoe mcp --path --admin");
    assert!(output.stdout.is_empty());
}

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
/// - `client-ca` signs `writer`, a read-write client certificate.
/// - `read-only-ca` signs `reader`, a read-only client certificate.
fn certs() -> &'static Path {
    static CERTS: OnceLock<PathBuf> = OnceLock::new();
    CERTS.get_or_init(|| {
        let dir = fresh_dir("mcp-certs");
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

#[test]
fn a_session_with_a_read_only_client_certificate_works() {
    let certs = certs();
    let (dir, _) = generated("read-only");
    let serve = Serve::start(
        &[
            "--path",
            s(&dir.join("store")),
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
    let address = serve.addr.to_string();
    let mut reader = Session::start(
        &[
            "--server",
            &address,
            "--tls-cert",
            s(&certs.join("reader.pem")),
            "--tls-key",
            s(&certs.join("reader.key")),
            "--tls-ca",
            s(&certs.join("server-ca.pem")),
        ],
        &[],
    );
    let mut folder = Session::path(&dir.join("copy"));
    for (tool, arguments) in [
        ("object_get", json!({"path": "/plone/folder/doc"})),
        ("history", json!({"oid": "0x08"})),
        ("references", json!({"oid": "0x00"})),
        ("space", json!({})),
    ] {
        let got = call(&mut reader, tool, arguments.clone());
        assert!(!failed(&got), "{tool}: {got}");
        assert_eq!(got, call(&mut folder, tool, arguments), "{tool}");
    }
}
