//! Tests of the content tools of the MCP listener, a prototype: `search`
//! as a principal, the answer cache and its checks, through `zoe serve`
//! and the client of rmcp.
//!
//! The store holds three documents under `/site`: `public` (the token
//! `Anonymous`), `private` (the tokens `Manager` and `user:editor`) and
//! `expired` (`Anonymous`, with an expiry in the past). Each text holds the
//! word `budget`, and only the restricted texts hold `secret` or `old`.

use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::time::{Duration, Instant};

use rmcp::model::{CallToolRequestParams, CallToolResult, ClientConfig, ProtocolVersion};
use rmcp::service::RunningService;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{ClientHandler, RoleClient, ServiceExt};
use rmpv::Value as Mp;
use serde_json::{Value, json};
use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::text::{CatalogSettings, IndexSettings};
use zoe_catalog::value::Val;
use zoe_core::{Oid, Store, Tid};
use zoe_mcp::Principal;
use zoe_wire::p64;

use super::{ServeOptions, Server};
use crate::protocol::testing::{Client, bytes, fresh_dir};

const WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Default)]
struct Agent;

impl ClientHandler for Agent {
    fn get_info(&self) -> ClientConfig {
        ClientConfig::default().with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
    }
}

type Session = RunningService<RoleClient, Agent>;

/// The text of a pickle.
fn text(s: &str) -> Vec<u8> {
    let mut out = vec![b'X'];
    out.extend((s.len() as u32).to_le_bytes());
    out.extend(s.as_bytes());
    out
}

/// A persistent reference to `oid`.
fn reference(oid: u64) -> Vec<u8> {
    [&b"C\x08"[..], &oid.to_be_bytes(), b"cm\nC\n\x86Q"].concat()
}

/// A record of the class `m.name` whose state is a dict of `items`.
fn record(module: &str, name: &str, items: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut out = b"\x80\x03c".to_vec();
    out.extend(format!("{module}\n{name}\n.").as_bytes());
    out.extend(b"\x80\x03}");
    for (key, value) in items {
        out.extend(text(key));
        out.extend(value);
        out.push(b's');
    }
    out.push(b'.');
    out
}

fn document(title: &str) -> Vec<u8> {
    record("m", "Doc", &[("title", text(title))])
}

/// The tokens of a row as a KeywordIndex keeps them.
fn tokens(items: &[&str]) -> Val {
    Val::Tuple(
        items
            .iter()
            .map(|t| Val::Str((*t).into()))
            .collect::<Vec<_>>()
            .into(),
    )
}

/// The values of the row of `name`.
fn row(name: &str, title: &str, allowed: &[&str], until: Option<i64>) -> Vec<(&'static str, Val)> {
    let until = until.map_or(Val::None, Val::Int);
    vec![
        ("allowedRolesAndUsers", tokens(allowed)),
        ("effectiveRange", Val::Tuple(vec![Val::None, until].into())),
        ("portal_type", Val::Str("Document".into())),
        ("UID", Val::Str(format!("uid-{name}").into())),
        ("Title", Val::Str(title.into())),
        ("modified", Val::None),
    ]
}

/// Write the store: the objects, the catalog, its registration and the
/// texts. Return the model of the catalog and the oids it wrote.
fn prepare(path: &Path) -> (CatalogModel, HashSet<u64>) {
    let store = Store::open(path).unwrap();
    let root = [
        &b"\x80\x03cpersistent.mapping\nPersistentMapping\n.\x80\x03}"[..],
        &text("data"),
        b"}",
        &text("Application"),
        &reference(1),
        b"ss.",
    ]
    .concat();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(Oid(0), Tid(0), &root).unwrap();
    txn.store(
        Oid(1),
        Tid(0),
        &record("m", "App", &[("site", reference(2))]),
    )
    .unwrap();
    let site = record(
        "m",
        "Site",
        &[
            ("public", reference(3)),
            ("private", reference(4)),
            ("expired", reference(5)),
        ],
    );
    txn.store(Oid(2), Tid(0), &site).unwrap();
    for (oid, title) in [(3, "Public"), (4, "Private"), (5, "Expired")] {
        txn.store(Oid(oid), Tid(0), &document(title)).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
    let mut model = CatalogModel::new(
        100,
        &[
            ("allowedRolesAndUsers", IndexKind::Keyword),
            ("path", IndexKind::Path),
            (
                "effectiveRange",
                IndexKind::DateRange("effective", "expires"),
            ),
            ("portal_type", IndexKind::Field),
            ("UID", IndexKind::Uuid),
        ],
        &["Title", "portal_type", "UID", "modified"],
    );
    model.catalog(
        1,
        "/site/public",
        &row("public", "Public", &["Anonymous"], None),
    );
    let private = ["Manager", "user:editor"];
    model.catalog(
        2,
        "/site/private",
        &row("private", "Private", &private, None),
    );
    let expired = row("expired", "Expired", &["Anonymous"], Some(1_000));
    model.catalog(3, "/site/expired", &expired);
    let records = model.records();
    let written = records.iter().map(|(oid, _)| *oid).collect();
    testing::commit(&store, &records, &[model.key()], &[]).unwrap();
    let mut settings = CatalogSettings::default();
    settings
        .indexes
        .insert("SearchableText".into(), IndexSettings::enhanced(&["en"]));
    let texts = [
        (1, "The public budget of the year."),
        (2, "The secret budget holds a password."),
        (3, "The old budget of a past year."),
    ];
    let ops: Vec<TextOp<'_>> = texts
        .iter()
        .map(|(rid, text)| TextOp::Set {
            index: "SearchableText",
            rid: *rid,
            language: "en",
            text,
        })
        .collect();
    testing::commit_text(&store, model.oid(), &ops, Some(&settings), false).unwrap();
    (model, written)
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn start(path: &Path, principal: Option<Principal>) -> Server {
    let mut options =
        ServeOptions::new(path).mcp_listen(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
    if let Some(principal) = principal {
        options = options.mcp_principal(principal);
    }
    Server::start(options).unwrap()
}

fn connect(rt: &tokio::runtime::Runtime, server: &Server) -> Session {
    let mcp = server.mcp_addr().unwrap();
    let _enter = rt.enter();
    let transport = StreamableHttpClientTransport::from_uri(format!("http://{mcp}/mcp"));
    rt.block_on(Agent.serve(transport)).unwrap()
}

/// Call `tool` with `arguments`. Return the structured content, or
/// `{"error": text}` for a result with `isError`.
fn call(rt: &tokio::runtime::Runtime, session: &Session, tool: &str, arguments: Value) -> Value {
    let Value::Object(arguments) = arguments else {
        unreachable!()
    };
    let params = CallToolRequestParams::new(tool.to_owned()).with_arguments(arguments);
    let result: CallToolResult = rt.block_on(session.call_tool(params)).unwrap();
    let result = serde_json::to_value(result).unwrap();
    if result["isError"] == json!(true) {
        return json!({"error": result["content"][0]["text"]});
    }
    result["structuredContent"].clone()
}

/// Search `query` until the text index answers with a result.
fn search(rt: &tokio::runtime::Runtime, session: &Session, query: &str) -> Value {
    let start = Instant::now();
    loop {
        let found = call(rt, session, "search", json!({"query": query}));
        if found["results"].as_array().is_some_and(|r| !r.is_empty()) || start.elapsed() > WAIT {
            return found;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn paths(found: &Value) -> Vec<String> {
    found["results"]
        .as_array()
        .unwrap_or_else(|| panic!("{found}"))
        .iter()
        .map(|r| r["path"].as_str().unwrap().to_owned())
        .collect()
}

/// Commit `records` through a ZEO client, each over its current serial.
fn commit(server: &Server, records: &[(u64, Vec<u8>)], known: &HashSet<u64>) -> Tid {
    let mut client = Client::connect(server.addr());
    let txn = Mp::from(1);
    client.begin(&txn);
    for (oid, data) in records {
        let serial = if known.contains(oid) {
            let loaded = client.call("loadBefore", vec![p64(*oid), p64(u64::MAX)]);
            Mp::Binary(bytes(&loaded.as_array().unwrap()[1]).to_vec())
        } else {
            p64(0)
        };
        let store = vec![p64(*oid), serial, Mp::Binary(data.clone()), txn.clone()];
        client.send_async("storea", store);
    }
    client.call("vote", vec![txn.clone()]);
    let tid = client.call("tpc_finish", vec![txn]);
    Tid(u64::from_be_bytes(bytes(&tid).try_into().unwrap()))
}

#[test]
fn an_anonymous_principal_never_receives_a_restricted_passage() {
    let dir = fresh_dir("mcp-content-anonymous");
    let (mut model, mut known) = prepare(&dir);
    let server = start(&dir, Some(Principal::anonymous()));
    let rt = runtime();
    let session = connect(&rt, &server);

    // The session lists the content tools only, and refuses an ops tool.
    let tools = rt.block_on(session.list_all_tools()).unwrap();
    let mut names: Vec<_> = tools.iter().map(|t| t.name.to_string()).collect();
    names.sort();
    assert_eq!(names, ["answer_lookup", "answer_store", "search"]);
    let params = CallToolRequestParams::new("object_get")
        .with_arguments(json!({"oid": "0x03"}).as_object().unwrap().clone());
    assert!(rt.block_on(session.call_tool(params)).is_err());

    // The security clause runs before the text clause ranks.
    let found = search(&rt, &session, "budget secret old password");
    assert_eq!(paths(&found), ["/site/public"], "{found}");
    assert_eq!(found["count"], 1, "{found}");
    let text = found.to_string();
    for word in ["secret", "password", "private", "expired", "old"] {
        assert!(!text.contains(word), "{word} in {text}");
    }
    let citation = found["results"][0]["citation"].clone();
    assert_eq!(citation["oid"], "0x03", "{citation}");
    assert_eq!(citation["passage"], "The public budget of the year.");
    assert_eq!(found["results"][0]["title"], "Public");

    // A filter adds a clause; a filter on the security index is refused.
    let none = call(
        &rt,
        &session,
        "search",
        json!({"query": "budget", "filters": {"portal_type": "Folder"}}),
    );
    assert_eq!(none["results"], json!([]), "{none}");
    let refused = call(
        &rt,
        &session,
        "search",
        json!({"query": "budget", "filters": {"allowedRolesAndUsers": "Manager"}}),
    );
    assert!(refused["error"].is_string(), "{refused}");

    // An answer with a citation of search, then a hit on a near question.
    let store = |citation: &Value| {
        call(
            &rt,
            &session,
            "answer_store",
            json!({"question": "What is the budget of the year?",
                   "answer": "The public budget.", "citations": [citation]}),
        )
    };
    assert_eq!(store(&citation)["stored"], true);
    let question = json!({"question": "what is the budget of the year"});
    let hit = call(&rt, &session, "answer_lookup", question.clone());
    assert_eq!(hit["hit"], true, "{hit}");
    assert_eq!(hit["answer"], "The public budget.");
    // The cost of a call over HTTP on the loopback, for the finding.
    let start = Instant::now();
    for _ in 0..200 {
        call(&rt, &session, "answer_lookup", question.clone());
    }
    let lookup = start.elapsed() / 200;
    let start = Instant::now();
    for _ in 0..200 {
        call(&rt, &session, "search", json!({"query": "budget"}));
    }
    eprintln!(
        "answer_lookup {lookup:?} search {:?} a call",
        start.elapsed() / 200
    );
    let miss = call(
        &rt,
        &session,
        "answer_lookup",
        json!({"question": "who wrote the report"}),
    );
    assert_eq!(miss["hit"], false, "{miss}");

    // A citation of a row that the principal may not see is refused, and
    // so is a visible path with the rid of a hidden row. Each refusal has
    // the same text.
    let mut hidden = citation.clone();
    hidden["path"] = json!("/site/private");
    hidden["uid"] = json!("uid-private");
    hidden["oid"] = json!("0x04");
    hidden["rid"] = json!(2);
    let mut borrowed = citation.clone();
    borrowed["rid"] = json!(2);
    let mut moved = citation.clone();
    moved["oid"] = json!("0x05");
    let refusals: Vec<Value> = [hidden, borrowed, moved]
        .iter()
        .map(|forged| store(forged)["error"].clone())
        .collect();
    assert!(
        refusals[0]
            .as_str()
            .is_some_and(|t| t.starts_with("citation 0 does not hold"))
    );
    assert!(refusals.iter().all(|r| *r == refusals[0]), "{refusals:?}");

    // A commit of the cited object: no hit after it.
    let serial = u64::from_str_radix(
        citation["serial"]
            .as_str()
            .unwrap()
            .trim_start_matches("0x"),
        16,
    )
    .unwrap();
    let after = commit(
        &server,
        &[(3, document("Public, again"))],
        &HashSet::from([3]),
    );
    assert!(after.0 > serial);
    let start = Instant::now();
    let gone = loop {
        let gone = call(&rt, &session, "answer_lookup", question.clone());
        if gone["hit"] == false || start.elapsed() > WAIT {
            break gone;
        }
    };
    assert_eq!(gone["hit"], false, "{gone}");

    // A new answer, then a change of the security of the cited row only:
    // no record of the cited object changes, and still no hit after it.
    let found = search(&rt, &session, "budget");
    let citation = found["results"][0]["citation"].clone();
    assert_eq!(store(&citation)["stored"], true);
    assert_eq!(
        call(&rt, &session, "answer_lookup", question.clone())["hit"],
        true
    );
    model.catalog(
        1,
        "/site/public",
        &row("public", "Public", &["Manager"], None),
    );
    let records = model.records();
    commit(&server, &records, &known);
    known.extend(records.iter().map(|(oid, _)| *oid));
    let start = Instant::now();
    let hidden = loop {
        let hidden = call(&rt, &session, "answer_lookup", question.clone());
        if hidden["hit"] == false || start.elapsed() > WAIT {
            break hidden;
        }
    };
    assert_eq!(hidden["hit"], false, "{hidden}");
    let none = call(&rt, &session, "search", json!({"query": "budget"}));
    assert_eq!(none["results"], json!([]), "{none}");
    // A search as of a tid before the change takes the rights of now.
    let before = json!({"query": "budget", "as_of": citation["tid"]});
    let none = call(&rt, &session, "search", before);
    assert_eq!(none["results"], json!([]), "{none}");
    assert_eq!(none["count"], Value::Null, "{none}");

    drop(session);
    server.stop();
}

#[test]
fn a_principal_sees_its_rows_and_the_ops_role_searches_as_anonymous() {
    let dir = fresh_dir("mcp-content-editor");
    prepare(&dir);
    let editor = Principal::parse("Anonymous,Authenticated,Member,user:editor", false).unwrap();
    let server = start(&dir, Some(editor));
    let rt = runtime();
    let session = connect(&rt, &server);
    let found = search(&rt, &session, "budget");
    let mut got = paths(&found);
    got.sort();
    assert_eq!(got, ["/site/private", "/site/public"], "{found}");
    drop(session);
    server.stop();

    let server = start(&dir, Some(Principal::parse("Anonymous", true).unwrap()));
    let session = connect(&rt, &server);
    let mut got = paths(&search(&rt, &session, "budget"));
    got.sort();
    assert_eq!(got, ["/site/expired", "/site/public"]);
    drop(session);
    server.stop();

    // The ops role: the ops tools, and search as Anonymous, with no cache.
    let server = start(&dir, None);
    let session = connect(&rt, &server);
    let tools = rt.block_on(session.list_all_tools()).unwrap();
    let names: Vec<_> = tools.iter().map(|t| t.name.to_string()).collect();
    assert!(names.contains(&"object_get".to_owned()), "{names:?}");
    assert!(names.contains(&"search".to_owned()), "{names:?}");
    assert!(!names.contains(&"answer_store".to_owned()), "{names:?}");
    assert_eq!(paths(&search(&rt, &session, "budget")), ["/site/public"]);
    drop(session);
    server.stop();
}
