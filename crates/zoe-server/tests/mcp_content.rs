//! Acceptance test of the content tools of the MCP server (F20, G7, ADR
//! 0074).
//!
//! The reference client is the client of rmcp. `zoe serve` runs in the
//! process with two storages, each with the site of
//! `mcp_content/site.rs` and the stub provider, and the MCP listener
//! without a principal: the ops role, whose content tools run as
//! Anonymous.
//!
//! - `tools/list` gives the content tools with the schemas of ADR 0074,
//!   beside the ops tools, as the stores register a catalog. With several
//!   storages, each tool takes `storage`.
//! - `search`, `get_document`, `list_children` and `similar` give the JSON
//!   of ADR 0074: the citation of each row, its passage as a slice of the
//!   live text, the order of a folder from its GopipIndex, the sort on the
//!   path for another folder.
//! - A bad argument is a result with `isError`, and so is a filter on an
//!   index that the catalog lacks: its text names the filter.
//! - `zoe mcp --server` gives the same JSON over stdio. With
//!   `--principal`, the session lists the content tools only: no ops tool
//!   and no prompt. `zoe mcp --path` on a store folder lists no content
//!   tool, also when the store registers a catalog.
//! - `--principal` needs `--server`, its flags need it, and the options of
//!   the principal of the listener need `--mcp-listen` and
//!   `--mcp-principal`.

#[path = "common/catalog.rs"]
mod catalog;
mod common;
#[path = "common/runtime.rs"]
mod runtime;
#[path = "common/security.rs"]
mod security;
#[path = "mcp_content/site.rs"]
mod site;
// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use std::collections::BTreeSet;
use std::net::SocketAddr;

use serde_json::{Value as Json, json};
use zoe_core::Oid;
use zoe_server::serve::{ServeOptions, Server, StorageOptions};

use common::{assert_exit, fresh_dir, s, spawn_lock, zoe};
use site::{Agent, CONTENT, ORDER, entry, keys, paths, prepare, runtime, settle, stub};
use watch::watchdog;

/// The properties and the required properties of each content tool.
const SCHEMAS: [(&str, &[&str], &[&str]); 4] = [
    (
        "search",
        &["as_of", "filters", "k", "mode", "query"],
        &["query"],
    ),
    ("get_document", &["as_of", "path"], &["path"]),
    ("list_children", &["as_of", "k", "path", "start"], &["path"]),
    ("similar", &["as_of", "filters", "k", "path"], &["path"]),
];

/// The keys of a citation.
const CITATION: [&str; 11] = [
    "catalog", "end", "index", "oid", "passage", "path", "rid", "serial", "start", "tid", "uid",
];

/// `arguments` with the storage `storage`.
fn on(storage: &str, mut arguments: Json) -> Json {
    arguments["storage"] = json!(storage);
    arguments
}

/// Check the citation of the row at `path` in `value` against the site and
/// the object that the ops tool `object_get` of `ops` gives.
fn check_citation(ops: &Agent, storage: &str, value: &Json, path: &str, catalog: u64) {
    let citation = &value["citation"];
    assert_eq!(keys(citation), CITATION, "{citation}");
    let e = entry(path);
    assert_eq!(citation["path"], json!(path), "{citation}");
    assert_eq!(citation["uid"], json!(e.uid()), "{citation}");
    assert_eq!(citation["rid"], json!(e.rid()), "{citation}");
    assert_eq!(citation["index"], json!(site::TEXT), "{citation}");
    assert_eq!(
        citation["catalog"],
        json!(Oid(catalog).repr()),
        "{citation}"
    );
    let object = ops.ok("object_get", on(storage, json!({"path": path})));
    assert_eq!(citation["oid"], object["oid"], "{citation}");
    assert_eq!(citation["serial"], object["serial"], "{citation}");
    let start = citation["start"].as_u64().unwrap() as usize;
    let end = citation["end"].as_u64().unwrap() as usize;
    assert!(start < end, "{citation}");
    assert_eq!(
        citation["passage"],
        json!(&e.text[start..end]),
        "{citation}"
    );
}

#[test]
fn the_content_tools_answer_inside_zoe_serve_and_through_zoe_mcp() {
    let _watch = watchdog();
    let dir = fresh_dir("tools");
    let one = prepare(&dir.join("one"));
    let two = prepare(&dir.join("two"));
    let three = dir.join("three");
    prepare(&three);
    let local = SocketAddr::from(([127, 0, 0, 1], 0));
    let options = ServeOptions::with_storages([
        StorageOptions::new("1", dir.join("one")).embedding(stub()),
        StorageOptions::new("2", dir.join("two")).embedding(stub()),
    ])
    .admin_listen(local)
    .mcp_listen(local);
    let server = {
        let _spawn = spawn_lock();
        Server::start(options).unwrap()
    };
    let zeo = server.addr().to_string();
    let rt = runtime();

    // The ops role lists the ops tools and the content tools, each with
    // the argument `storage`.
    let http = Agent::http(&rt, server.mcp_addr().unwrap());
    let tools = http.tools();
    for (name, properties, required) in SCHEMAS {
        let tool = tools
            .iter()
            .find(|t| t.name == name)
            .unwrap_or_else(|| panic!("no tool {name}"));
        let schema = Json::Object((*tool.input_schema).clone());
        let mut expected: Vec<&str> = properties.to_vec();
        expected.push("storage");
        expected.sort_unstable();
        assert_eq!(keys(&schema["properties"]), expected, "{name}: {schema}");
        let mut needed: Vec<&str> = required.to_vec();
        needed.push("storage");
        let got: BTreeSet<&str> = schema["required"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert_eq!(
            got,
            needed.into_iter().collect::<BTreeSet<_>>(),
            "{name}: {schema}"
        );
        assert!(tool.description.is_some(), "{name}");
    }
    let search = tools.iter().find(|t| t.name == "search").unwrap();
    let schema = Json::Object((*search.input_schema).clone());
    assert_eq!(
        schema["properties"]["mode"]["enum"],
        json!(["bm25", "vector", "hybrid"])
    );
    assert_eq!(
        keys(&schema["properties"]["filters"]["properties"]),
        ["Language", "Subject", "path", "portal_type", "review_state"]
    );
    assert!(tools.iter().any(|t| t.name == "object_get"));
    settle(&http, Some("1"));
    settle(&http, Some("2"));

    // `search`.
    let found = http.ok(
        "search",
        on("1", json!({"query": "budget", "mode": "bm25", "k": 2})),
    );
    assert_eq!(keys(&found), ["count", "mode", "results", "tid"], "{found}");
    assert_eq!(found["mode"], json!("bm25"));
    assert_eq!(found["count"], json!(4), "{found}");
    let results = found["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "{found}");
    for result in results {
        assert_eq!(
            keys(result),
            ["citation", "modified", "path", "portal_type", "title"],
            "{result}"
        );
        let path = result["path"].as_str().unwrap();
        let e = entry(path);
        assert_eq!(result["title"], json!(e.title));
        assert_eq!(result["portal_type"], json!(e.kind));
        assert_eq!(result["modified"], Json::Null);
        assert_eq!(result["citation"]["tid"], found["tid"]);
        check_citation(&http, "1", result, path, one.catalog());
        let passage = result["citation"]["passage"].as_str().unwrap();
        assert!(passage.contains("budget"), "{result}");
    }
    let vector = http.ok(
        "search",
        on("2", json!({"query": "budget", "mode": "vector"})),
    );
    assert_eq!(
        keys(&vector),
        ["count", "mode", "pending", "results", "tid"],
        "{vector}"
    );
    assert_eq!(vector["mode"], json!("vector"));
    assert_eq!(vector["pending"], json!(0));
    for result in vector["results"].as_array().unwrap() {
        let path = result["path"].as_str().unwrap();
        check_citation(&http, "2", result, path, two.catalog());
    }
    let hybrid = http.ok("search", on("1", json!({"query": "budget"})));
    assert_eq!(hybrid["mode"], json!("hybrid"), "{hybrid}");
    let open = http.ok(
        "search",
        on(
            "1",
            json!({"query": "budget", "mode": "bm25", "filters": {"portal_type": "Folder"}}),
        ),
    );
    assert_eq!(paths(&open, "results"), ["/site/open-box"], "{open}");

    // `get_document`.
    let document = http.ok("get_document", on("1", json!({"path": "/site/open-note"})));
    assert_eq!(
        keys(&document),
        [
            "citation",
            "description",
            "effective",
            "language",
            "modified",
            "passages",
            "path",
            "portal_type",
            "review_state",
            "subject",
            "tid",
            "title",
            "truncated",
            "uid",
        ],
        "{document}"
    );
    let note = entry("/site/open-note");
    assert_eq!(document["title"], json!("Open note"));
    assert_eq!(document["description"], json!("About Open note"));
    assert_eq!(document["portal_type"], json!("Document"));
    assert_eq!(document["review_state"], json!("published"));
    assert_eq!(document["subject"], json!(["Document", "budget"]));
    assert_eq!(document["language"], json!("en"));
    assert_eq!(document["uid"], json!(note.uid()));
    assert_eq!(document["modified"], Json::Null);
    assert_eq!(document["truncated"], json!(false));
    let passages = document["passages"].as_array().unwrap();
    assert!(passages.len() >= 3, "{document}");
    for passage in passages {
        assert_eq!(keys(passage), ["end", "passage", "start"], "{passage}");
        let start = passage["start"].as_u64().unwrap() as usize;
        let end = passage["end"].as_u64().unwrap() as usize;
        assert_eq!(passage["passage"], json!(&note.text[start..end]));
    }
    check_citation(&http, "1", &document, "/site/open-note", one.catalog());
    assert_eq!(document["citation"]["start"], passages[0]["start"]);
    assert_eq!(
        http.error(
            "get_document",
            on("1", json!({"path": "/site/nothing-here"}))
        ),
        "no document at /site/nothing-here"
    );

    // `list_children`: the order of the GopipIndex for a folder with an
    // order, the sort on the path for the site root, and the pages.
    let listed = http.ok("list_children", on("1", json!({"path": "/site/open-box"})));
    assert_eq!(keys(&listed), ["children", "count", "tid"], "{listed}");
    let ordered: Vec<String> = ORDER
        .iter()
        .filter(|id| **id != "hush-child")
        .map(|id| format!("/site/open-box/{id}"))
        .collect();
    assert_eq!(paths(&listed, "children"), ordered, "{listed}");
    assert_eq!(listed["count"], json!(2));
    for child in listed["children"].as_array().unwrap() {
        assert_eq!(
            keys(child),
            ["modified", "path", "portal_type", "review_state", "title"],
            "{child}"
        );
        let e = entry(child["path"].as_str().unwrap());
        assert_eq!(child["title"], json!(e.title));
        assert_eq!(child["portal_type"], json!(e.kind));
        assert_eq!(child["review_state"], json!(e.state));
    }
    let root = http.ok("list_children", on("1", json!({"path": "/site"})));
    assert_eq!(
        paths(&root, "children"),
        ["/site/open-box", "/site/open-note"],
        "{root}"
    );
    let page = http.ok(
        "list_children",
        on("1", json!({"path": "/site", "start": 1, "k": 1})),
    );
    assert_eq!(paths(&page, "children"), ["/site/open-note"], "{page}");
    assert_eq!(page["count"], json!(2));

    // `similar`.
    let similar = http.ok(
        "similar",
        on("1", json!({"path": "/site/open-note", "k": 50})),
    );
    assert_eq!(
        keys(&similar),
        ["count", "mode", "pending", "results", "tid"],
        "{similar}"
    );
    assert_eq!(similar["mode"], json!("vector"));
    let got = paths(&similar, "results");
    assert!(!got.is_empty(), "{similar}");
    assert!(!got.contains(&"/site/open-note".to_owned()), "{similar}");

    // A bad argument is a tool error.
    let long = "a".repeat(4_097);
    for (tool, arguments) in [
        ("search", json!({})),
        ("search", json!({"query": ""})),
        ("search", json!({"query": long})),
        ("search", json!({"query": "budget", "k": 0})),
        ("search", json!({"query": "budget", "k": 51})),
        ("search", json!({"query": "budget", "k": "ten"})),
        ("search", json!({"query": "budget", "mode": "fuzzy"})),
        ("search", json!({"query": "budget", "as_of": "zz"})),
        (
            "search",
            json!({"query": "budget", "as_of": "0x7fffffffffffffff"}),
        ),
        ("search", json!({"query": "budget", "filters": "Folder"})),
        ("search", json!({"query": "budget", "bogus": 1})),
        ("get_document", json!({})),
        ("get_document", json!({"path": "site/open-note"})),
        ("list_children", json!({"path": "/site", "start": -1})),
        ("list_children", json!({"path": "/site", "k": 0})),
        ("list_children", json!({"path": "/site", "k": 101})),
        ("similar", json!({"path": "/site/open-note", "k": 0})),
    ] {
        http.error(tool, on("1", arguments));
    }
    let text = http.error(
        "search",
        on(
            "1",
            json!({"query": "budget", "filters": {"Language": "en"}}),
        ),
    );
    assert!(text.contains("Language"), "{text}");
    http.error("search", json!({"query": "budget"}));
    http.error("search", on("3", json!({"query": "budget"})));

    // `zoe mcp --server` gives the same JSON over stdio.
    let stdio = Agent::stdio(&rt, &["--server", &zeo, "--storage", "1"]);
    let names = stdio.tool_names();
    for name in CONTENT {
        assert!(names.iter().any(|n| n == name), "{names:?}");
    }
    let schema = stdio
        .tools()
        .into_iter()
        .find(|t| t.name == "search")
        .unwrap()
        .input_schema;
    assert!(
        !schema["properties"]
            .as_object()
            .unwrap()
            .contains_key("storage")
    );
    for (tool, arguments) in [
        ("search", json!({"query": "budget", "mode": "bm25", "k": 2})),
        ("search", json!({"query": "budget", "mode": "vector"})),
        ("get_document", json!({"path": "/site/open-note"})),
        ("list_children", json!({"path": "/site/open-box"})),
        ("similar", json!({"path": "/site/open-note"})),
    ] {
        let over_stdio = stdio.ok(tool, arguments.clone());
        let over_http = http.ok(tool, on("1", arguments.clone()));
        assert_eq!(over_stdio, over_http, "{tool} {arguments}");
    }

    // A session with a principal lists the content tools only.
    let principal = Agent::stdio(
        &rt,
        &[
            "--server",
            &zeo,
            "--storage",
            "2",
            "--principal",
            "Anonymous",
        ],
    );
    assert_eq!(principal.tool_names(), CONTENT);
    let capabilities = principal.info().capabilities;
    assert!(capabilities.prompts.is_none(), "{capabilities:?}");
    assert!(capabilities.resources.is_none(), "{capabilities:?}");
    let error = principal
        .try_call("object_get", json!({"path": "/site/open-note"}))
        .expect_err("an ops tool");
    assert_eq!(error.code.0, -32602, "{error:?}");
    principal.ok("search", json!({"query": "budget"}));

    // A store folder lists no content tool, also with a catalog.
    let folder = Agent::stdio(&rt, &["--path", s(&three)]);
    let names = folder.tool_names();
    assert!(names.iter().any(|n| n == "object_get"), "{names:?}");
    for name in CONTENT {
        assert!(!names.iter().any(|n| n == name), "{names:?}");
    }

    drop((http, stdio, principal, folder));
    server.stop();
}

#[test]
fn the_options_of_the_principal_need_their_context() {
    let dir = fresh_dir("options");
    let store = dir.join("store");
    for (args, what) in [
        (
            vec!["mcp", "--path", s(&store), "--principal", "Anonymous"],
            "--principal with --path",
        ),
        (
            vec!["mcp", "--principal", "Anonymous"],
            "--principal without --server",
        ),
        (
            vec!["mcp", "--server", "127.0.0.1:1", "--principal-inactive"],
            "--principal-inactive without --principal",
        ),
        (
            vec!["mcp", "--server", "127.0.0.1:1", "--principal-history"],
            "--principal-history without --principal",
        ),
        (
            vec!["mcp", "--server", "127.0.0.1:1", "--principal", ""],
            "an empty principal",
        ),
        (
            vec!["mcp", "--server", "127.0.0.1:1", "--principal", "a,,b"],
            "an empty token",
        ),
        (
            vec!["serve", "--path", s(&store), "--mcp-principal", "Anonymous"],
            "--mcp-principal without --mcp-listen",
        ),
        (
            vec![
                "serve",
                "--path",
                s(&store),
                "--mcp-listen",
                "127.0.0.1:0",
                "--mcp-principal-inactive",
            ],
            "--mcp-principal-inactive without --mcp-principal",
        ),
        (
            vec![
                "serve",
                "--path",
                s(&store),
                "--mcp-listen",
                "127.0.0.1:0",
                "--mcp-principal-history",
            ],
            "--mcp-principal-history without --mcp-principal",
        ),
    ] {
        let output = zoe(&args, &[]);
        assert_exit(&output, 2, what);
    }
    assert!(!store.exists(), "a usage error opens no store");
}
