//! The site of the tests of the content tools, and the clients of rmcp.
//!
//! The store holds the objects of a small site under `/site`, reachable
//! from `root["Application"]` as Loupe resolves a path, and a catalog of
//! `zoe_catalog::testing` over them. The catalog holds a `ZoeSecurityIndex`
//! on `allowedRolesAndUsers`, whose inputs the site writes as
//! `zoe.plone.security` writes them, a DateRangeIndex on `effectiveRange`,
//! the indexes of the filters but `Language`, a GopipIndex, a text of each
//! entry in `SearchableText` and the policy of the vectors of the stub
//! provider.
//!
//! The entries:
//!
//! - published: `open-note`, `open-box` and its children `alpha-child`
//!   and `open-child`;
//! - private: `hush-note`, and `hush-child` in `open-box`;
//! - a local role: `lent-box` gives the role Reader to `member`, and
//!   `lent-note` inherits it;
//! - a block: `walled-note` in `lent-box` blocks the local roles;
//! - opaque: `murky-note` has the value of the indexer, not its inputs;
//! - inactive: `stale-note` is published, but expired.
//!
//! The order of `open-box` is `open-child`, `hush-child`, `alpha-child`.
//! The path, the title and the text of each restricted entry hold its
//! marker word (`hush`, `lent`, `walled`, `murky`, `stale`), and no visible
//! entry holds one. Each text holds the word `budget`.

// Each test binary uses a part of the helpers.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::os::fd::OwnedFd;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientConfig, ErrorData, ProtocolVersion,
    ServerPeerInfo, Tool,
};
use rmcp::service::{RunningService, ServiceError};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{ClientHandler, RoleClient, ServiceExt};
use serde_json::{Value as Json, json};
use tokio::runtime::Runtime;
use zoe_catalog::testing::{
    self, CatalogModel, IndexKind, TextOp, annotations_record, order_record, positions_record,
};
use zoe_catalog::value::Val;
use zoe_core::{Oid, Tid};
use zoe_pickle::testing::text;
use zoe_vectors::provider::cosine;
use zoe_vectors::stub::Stub;

use crate::catalog::{self, POLICY, set_policy, settings};
use crate::common::{Conn, ZOE, admin, clear_zoe_env, open_store, spawn_lock};
use crate::security::{
    self, COLUMNS, INDEXES, LENT_TOKENS, PRIVATE, PRIVATE_TOKENS, Perm, record, reference, s,
    store_application, strs, tuple,
};

pub use crate::catalog::stub;
pub use crate::runtime::object;
pub use crate::security::TEXT;

/// The longest time that a test waits for the server.
pub const WAIT: Duration = Duration::from_secs(60);

/// The tokens of a member of the site.
pub const MEMBER: &str = "Anonymous,Authenticated,Member,user:member";

/// The words that only the restricted entries hold.
pub const MARKERS: [&str; 5] = ["hush", "lent", "walled", "murky", "stale"];

/// The value of the indexer of the opaque entry.
const OPAQUE: &[&str] = &["Reader", "user:opaque-murky-note"];

/// The tokens of the GopipIndex.
pub const GOPIP: &str = "getObjPositionInParent";

/// An object of the site.
pub struct Entry {
    /// The path.
    pub path: &'static str,
    /// The title.
    pub title: &'static str,
    /// The portal type.
    pub kind: &'static str,
    /// The review state.
    pub state: &'static str,
    /// The tokens that the indexer of CMFPlone gives it.
    pub tokens: &'static [&'static str],
    /// True when its date of expiry is in the past.
    pub expired: bool,
    /// The text of `SearchableText`.
    pub text: &'static str,
    perm: Perm,
    local: &'static [(&'static str, &'static [&'static str])],
    block: bool,
    opaque: bool,
}

impl Entry {
    /// The id: the last segment of the path.
    pub fn id(&self) -> &'static str {
        self.path.rsplit('/').next().unwrap_or_default()
    }

    /// The UID.
    pub fn uid(&self) -> String {
        format!("uid-{}", self.id())
    }

    /// The rid: its place in `ENTRIES`, from 1.
    pub fn rid(&self) -> i32 {
        let at = ENTRIES.iter().position(|e| e.path == self.path).unwrap();
        i32::try_from(at).unwrap() + 1
    }

    /// The oid of its object.
    pub fn oid(&self) -> u64 {
        10 + u64::try_from(self.rid()).unwrap()
    }

    /// Tell if a principal with `tokens` sees it, with or without the
    /// inactive content.
    pub fn seen_by(&self, tokens: &str, inactive: bool) -> bool {
        (inactive || !self.expired) && tokens.split(',').any(|t| self.tokens.contains(&t))
    }

    /// The path of its parent.
    pub fn parent(&self) -> &'static str {
        self.path.rsplit_once('/').map_or("", |(parent, _)| parent)
    }
}

/// The entries of the catalog, in the order of their paths.
pub const ENTRIES: &[Entry] = &[
    Entry {
        path: "/site/hush-note",
        title: "Hush note",
        kind: "Document",
        state: "private",
        tokens: PRIVATE_TOKENS,
        expired: false,
        text: "The hush note holds the secret budget and a hush plan.",
        perm: Perm::Tuple(PRIVATE),
        local: &[],
        block: false,
        opaque: false,
    },
    Entry {
        path: "/site/lent-box",
        title: "Lent box",
        kind: "Folder",
        state: "private",
        tokens: LENT_TOKENS,
        expired: false,
        text: "The lent box keeps the shared budget of the lent notes.",
        perm: Perm::Tuple(PRIVATE),
        local: &[("member", &["Reader"])],
        block: false,
        opaque: false,
    },
    Entry {
        path: "/site/lent-box/lent-note",
        title: "Lent note",
        kind: "Document",
        state: "private",
        tokens: LENT_TOKENS,
        expired: false,
        text: "The lent note tells the shared budget to a member.",
        perm: Perm::Missing,
        local: &[],
        block: false,
        opaque: false,
    },
    Entry {
        path: "/site/lent-box/walled-note",
        title: "Walled note",
        kind: "Document",
        state: "private",
        tokens: PRIVATE_TOKENS,
        expired: false,
        text: "The walled note keeps a walled budget away.",
        perm: Perm::Missing,
        local: &[],
        block: true,
        opaque: false,
    },
    Entry {
        path: "/site/murky-note",
        title: "Murky note",
        kind: "Document",
        state: "private",
        tokens: OPAQUE,
        expired: false,
        text: "The murky note holds a murky budget.",
        perm: Perm::Missing,
        local: &[],
        block: false,
        opaque: true,
    },
    Entry {
        path: "/site/open-box",
        title: "Open box",
        kind: "Folder",
        state: "published",
        tokens: &["Anonymous"],
        expired: false,
        text: "The open box holds the open child and more budget.",
        perm: Perm::Anonymous,
        local: &[],
        block: false,
        opaque: false,
    },
    Entry {
        path: "/site/open-box/alpha-child",
        title: "Alpha child",
        kind: "Document",
        state: "published",
        tokens: &["Anonymous"],
        expired: false,
        text: "The alpha child tells a short budget.",
        perm: Perm::Missing,
        local: &[],
        block: false,
        opaque: false,
    },
    Entry {
        path: "/site/open-box/hush-child",
        title: "Hush child",
        kind: "Document",
        state: "private",
        tokens: PRIVATE_TOKENS,
        expired: false,
        text: "The hush child holds a hush budget.",
        perm: Perm::Tuple(PRIVATE),
        local: &[],
        block: false,
        opaque: false,
    },
    Entry {
        path: "/site/open-box/open-child",
        title: "Open child",
        kind: "Document",
        state: "published",
        tokens: &["Anonymous"],
        expired: false,
        text: "The open child tells a small budget.",
        perm: Perm::Missing,
        local: &[],
        block: false,
        opaque: false,
    },
    Entry {
        path: "/site/open-note",
        title: "Open note",
        kind: "Document",
        state: "published",
        tokens: &["Anonymous"],
        expired: false,
        text: "The open note tells the budget of the year in plain words. Its second \
               part names the roads and the parks of the town. Its third part closes \
               the note with the budget again.",
        perm: Perm::Anonymous,
        local: &[],
        block: false,
        opaque: false,
    },
    Entry {
        path: "/site/stale-note",
        title: "Stale note",
        kind: "Document",
        state: "published",
        tokens: &["Anonymous"],
        expired: true,
        text: "The stale note tells an old budget of a stale year.",
        perm: Perm::Anonymous,
        local: &[],
        block: false,
        opaque: false,
    },
];

/// The entry at `path`.
pub fn entry(path: &str) -> &'static Entry {
    ENTRIES
        .iter()
        .find(|e| e.path == path)
        .unwrap_or_else(|| panic!("no entry {path}"))
}

/// The paths of the entries that a principal with `tokens` sees, among
/// those that `keep` keeps.
pub fn visible(tokens: &str, inactive: bool, keep: impl Fn(&Entry) -> bool) -> Vec<&'static str> {
    ENTRIES
        .iter()
        .filter(|e| e.seen_by(tokens, inactive) && keep(e))
        .map(|e| e.path)
        .collect()
}

/// The order of `open-box`, as its `PersistentList` holds it.
pub const ORDER: [&str; 3] = ["open-child", "hush-child", "alpha-child"];

/// The oids of the annotations, the order and the positions of
/// `open-box`.
const ANNOTATIONS: (u64, u64, u64) = (50, 51, 52);

/// The record of the object at `path`: a title, and a reference to each
/// child. `open-box` also refers to its annotations.
fn content(path: &str, title: &str) -> Vec<u8> {
    let mut items = vec![("title", text(title))];
    for child in ENTRIES.iter().filter(|e| e.parent() == path) {
        items.push((child.id(), reference(child.oid())));
    }
    if path == "/site/open-box" {
        items.push(("__annotations__", reference(ANNOTATIONS.0)));
    }
    record("m", "Item", &items)
}

/// The inputs of `entry` in the `ZoeSecurityIndex`, with the permission
/// `perm`: its node and the chain of its containers up to one that the
/// catalog holds, or the value of the indexer for an opaque entry.
fn inputs(entry: &Entry, perm: Perm) -> Val {
    if entry.opaque {
        return security::opaque_inputs(entry.tokens);
    }
    let node = security::node(perm, entry.local, entry.block);
    security::inputs(node, entry.parent(), |path| {
        ENTRIES.iter().any(|e| e.path == path)
    })
}

/// The values of the catalog of `entry`, with the inputs `security`.
fn values(entry: &Entry, security: Val) -> Vec<(&'static str, Val)> {
    let until = if entry.expired {
        Val::Int(1_000)
    } else {
        Val::None
    };
    vec![
        ("allowedRolesAndUsers", security),
        ("effectiveRange", tuple(vec![Val::None, until])),
        ("getId", s(entry.id())),
        ("portal_type", s(entry.kind)),
        ("review_state", s(entry.state)),
        ("UID", s(&entry.uid())),
        ("Subject", strs(&["budget", entry.kind])),
        ("Title", s(entry.title)),
        ("Description", s(&format!("About {}", entry.title))),
        ("modified", Val::None),
        ("effective", Val::None),
        ("Language", s("en")),
    ]
}

/// The catalog of the site.
pub struct Site {
    /// The model of the catalog.
    pub model: CatalogModel,
}

impl Site {
    /// The oid of the `Catalog` object.
    pub fn catalog(&self) -> u64 {
        self.model.oid()
    }

    /// The records of the catalog after `entry` gets the security of a
    /// private object, as a retraction writes it.
    pub fn retract(&mut self, entry: &Entry) -> Vec<(u64, Vec<u8>)> {
        let security = inputs(entry, Perm::Tuple(PRIVATE));
        self.model
            .catalog(entry.rid(), entry.path, &values(entry, security));
        self.model.records()
    }
}

/// Make the site in the store of `path`: the objects, the catalog, its
/// registration, the texts with the settings of the text index, and the
/// policy of the vectors.
pub fn prepare(path: &Path) -> Site {
    let store = open_store(path);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    store_application(&mut txn, 2);
    txn.store(Oid(2), Tid(0), &content("/site", "Site"))
        .unwrap();
    for entry in ENTRIES {
        txn.store(Oid(entry.oid()), Tid(0), &content(entry.path, entry.title))
            .unwrap();
    }
    let (annotations, order, positions) = ANNOTATIONS;
    let places: Vec<(&str, i64)> = (0..).zip(ORDER).map(|(n, id)| (id, n)).collect();
    txn.store(
        Oid(annotations),
        Tid(0),
        &annotations_record(order, positions),
    )
    .unwrap();
    txn.store(Oid(order), Tid(0), &order_record(&ORDER))
        .unwrap();
    txn.store(Oid(positions), Tid(0), &positions_record(&places))
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();

    let mut indexes = INDEXES.to_vec();
    indexes.push((
        GOPIP,
        IndexKind::Other("plone.folder.nogopip", "GopipIndex"),
    ));
    let mut model = CatalogModel::new(1_000, &indexes, &COLUMNS);
    for entry in ENTRIES {
        model.catalog(
            entry.rid(),
            entry.path,
            &values(entry, inputs(entry, entry.perm)),
        );
    }
    testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
    let catalog = model.oid();
    let ops: Vec<TextOp<'_>> = ENTRIES
        .iter()
        .map(|e| TextOp::Set {
            index: TEXT,
            rid: e.rid(),
            language: "en",
            text: e.text,
        })
        .collect();
    testing::commit_text(&store, catalog, &ops, Some(&settings(TEXT)), false).unwrap();
    set_policy(&store, catalog, POLICY);
    Site { model }
}

/// Connect to the ZEO port `addr` and register with the storage `1`, with
/// the extension `kv`.
pub fn writer(addr: SocketAddr) -> Conn {
    Conn::open_with(addr, "1", false, &["kv"])
}

/// Commit `records` and the durable keys `keys` of the namespace of each
/// through `conn`, in one transaction. Return the tid.
pub fn commit(
    conn: &mut Conn,
    records: &[(u64, Vec<u8>)],
    keys: &[(&str, Vec<u8>, Vec<u8>)],
) -> Tid {
    let calls = keys
        .iter()
        .map(|(namespace, key, value)| catalog::kv_set(namespace, key, value))
        .collect();
    Tid(catalog::commit_over_current(conn, records, calls))
}

/// The client of rmcp of the tests.
#[derive(Clone, Default)]
pub struct Handler;

impl ClientHandler for Handler {
    fn get_info(&self) -> ClientConfig {
        ClientConfig::default().with_protocol_version(ProtocolVersion::LATEST_WITH_INITIALIZE)
    }
}

/// A session of the client of rmcp: over streamable HTTP with the listener
/// of `zoe serve`, or over the stdio of a `zoe mcp` process.
pub struct Agent {
    rt: Arc<Runtime>,
    service: Option<RunningService<RoleClient, Handler>>,
    child: Option<Child>,
}

/// A runtime for the client of rmcp.
pub fn runtime() -> Arc<Runtime> {
    Arc::new(crate::runtime::runtime())
}

impl Agent {
    /// Open a session on the MCP listener `mcp`.
    pub fn http(rt: &Arc<Runtime>, mcp: SocketAddr) -> Agent {
        let _runtime = rt.enter();
        let transport = StreamableHttpClientTransport::from_uri(format!("http://{mcp}/mcp"));
        let service = rt
            .block_on(Handler.serve(transport))
            .expect("a session over HTTP");
        Agent {
            rt: Arc::clone(rt),
            service: Some(service),
            child: None,
        }
    }

    /// Start `zoe mcp` with `args`, and open a session on its stdio. No
    /// `ZOE_*` variable reaches it.
    pub fn stdio(rt: &Arc<Runtime>, args: &[&str]) -> Agent {
        let mut command = Command::new(ZOE);
        clear_zoe_env(&mut command)
            .arg("mcp")
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        // The reply to `initialize` comes after `exec`, so the mutex of the
        // spawns stays held until the session starts.
        let _spawn = spawn_lock();
        let mut child = command.spawn().unwrap();
        let stdin = OwnedFd::from(child.stdin.take().unwrap());
        let stdout = OwnedFd::from(child.stdout.take().unwrap());
        let _runtime = rt.enter();
        let read = tokio::net::unix::pipe::Receiver::from_owned_fd(stdout).unwrap();
        let write = tokio::net::unix::pipe::Sender::from_owned_fd(stdin).unwrap();
        let service = rt
            .block_on(Handler.serve((read, write)))
            .unwrap_or_else(|error| panic!("zoe mcp {args:?}: {error}"));
        Agent {
            rt: Arc::clone(rt),
            service: Some(service),
            child: Some(child),
        }
    }

    fn service(&self) -> &RunningService<RoleClient, Handler> {
        self.service.as_ref().expect("an open session")
    }

    /// The result of `initialize`.
    pub fn info(&self) -> ServerPeerInfo {
        (*self
            .service()
            .peer_info()
            .expect("the result of initialize"))
        .clone()
    }

    /// The tools of the session.
    pub fn tools(&self) -> Vec<Tool> {
        self.rt.block_on(self.service().list_all_tools()).unwrap()
    }

    /// The names of the tools of the session, sorted.
    pub fn tool_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.tools().iter().map(|t| t.name.to_string()).collect();
        names.sort();
        names
    }

    /// Call `tool` with `arguments`. Return the result, or the JSON-RPC
    /// error.
    pub fn try_call(&self, tool: &str, arguments: Json) -> Result<CallToolResult, ErrorData> {
        let params = CallToolRequestParams::new(tool.to_owned()).with_arguments(object(arguments));
        match self.rt.block_on(self.service().call_tool(params)) {
            Ok(result) => Ok(result),
            Err(ServiceError::McpError(error)) => Err(error),
            Err(error) => panic!("{tool}: {error}"),
        }
    }

    /// Call `tool` with `arguments`. Return true and the text of the error
    /// for a tool error, else false and the structured content.
    pub fn call(&self, tool: &str, arguments: Json) -> (bool, Json) {
        let result = self
            .try_call(tool, arguments.clone())
            .unwrap_or_else(|error| panic!("{tool} {arguments}: {error:?}"));
        if result.is_error == Some(true) {
            let text = serde_json::to_value(&result).unwrap()["content"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            return (true, Json::String(text));
        }
        let value = result
            .structured_content
            .unwrap_or_else(|| panic!("{tool} {arguments}: no structured content"));
        (false, value)
    }

    /// Call `tool` with `arguments`, which must answer. Return its result.
    pub fn ok(&self, tool: &str, arguments: Json) -> Json {
        let (failed, value) = self.call(tool, arguments.clone());
        assert!(!failed, "{tool} {arguments}: {value}");
        value
    }

    /// Call `tool` with `arguments`, which must fail with a tool error.
    /// Return the text of the error.
    pub fn error(&self, tool: &str, arguments: Json) -> String {
        let (failed, value) = self.call(tool, arguments.clone());
        assert!(failed, "{tool} {arguments}: {value}");
        value.as_str().unwrap().to_owned()
    }
}

impl Drop for Agent {
    fn drop(&mut self) {
        if let Some(service) = self.service.take() {
            let _ = self.rt.block_on(service.cancel());
        }
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Wait until `agent` answers a search with `pending` 0: the catalog
/// mirror is ready and the follower put the vector of each text. Return the
/// last published tid of that answer.
pub fn settle(agent: &Agent, storage: Option<&str>) -> String {
    let deadline = Instant::now() + WAIT;
    let mut arguments = json!({"query": "budget", "mode": "vector", "k": 50});
    if let Some(storage) = storage {
        arguments["storage"] = json!(storage);
    }
    loop {
        let (failed, value) = agent.call("search", arguments.clone());
        if !failed && value["pending"] == json!(0) {
            return value["tid"].as_str().unwrap().to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "the site did not settle: {value}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The paths of the results of a search, of `similar` or of the children
/// of `list_children`.
pub fn paths(value: &Json, key: &str) -> Vec<String> {
    value[key]
        .as_array()
        .unwrap_or_else(|| panic!("no {key}: {value}"))
        .iter()
        .map(|item| item["path"].as_str().unwrap().to_owned())
        .collect()
}

/// The keys of the JSON object `value`, sorted.
pub fn keys(value: &Json) -> Vec<String> {
    let mut keys: Vec<String> = value
        .as_object()
        .unwrap_or_else(|| panic!("not an object: {value}"))
        .keys()
        .cloned()
        .collect();
    keys.sort();
    keys
}

/// Tell if `value` holds the key `key` at any depth.
pub fn holds_key(value: &Json, key: &str) -> bool {
    match value {
        Json::Object(map) => map.iter().any(|(k, v)| k == key || holds_key(v, key)),
        Json::Array(items) => items.iter().any(|v| holds_key(v, key)),
        _ => false,
    }
}

/// The value of the sample `name{labels}` of the metrics of the admin port
/// `admin`, or 0 when it has none.
pub fn sample(admin: SocketAddr, name: &str, labels: &str) -> u64 {
    admin::sample(admin, name, labels).map_or(0, |value| value as u64)
}

/// The content tools, sorted.
pub const CONTENT: [&str; 4] = ["get_document", "list_children", "search", "similar"];

/// A path with no row.
pub const MISSING: &str = "/site/nothing-here";

/// The questions of the answer cache. A test takes those whose vectors of
/// the stub are far apart.
const CANDIDATES: [&str; 8] = [
    "What does the open note say about the budget?",
    "Which child of the open box is short?",
    "How many parks and roads does the town have?",
    "Where are the notes of the year kept?",
    "Who keeps the plain words of the third part?",
    "When does the small budget close?",
    "Why is the alpha child published?",
    "Which folder holds more budget?",
];

/// The highest cosine of the stub between two questions that the test
/// takes as far apart: well below the threshold of a hit.
const APART: f32 = 0.6;

/// The vector of `text` that the stub of the site gives.
pub fn vector(text: &str) -> Vec<f32> {
    Stub::new(8).vector(text).expect("a question with words")
}

/// `N` questions of `CANDIDATES` whose vectors are far apart.
pub fn questions<const N: usize>() -> [&'static str; N] {
    let mut chosen: Vec<&'static str> = Vec::new();
    for candidate in CANDIDATES {
        let v = vector(candidate);
        if chosen.iter().all(|q| cosine(&vector(q), &v) < APART) {
            chosen.push(candidate);
        }
    }
    assert!(chosen.len() >= N, "only {} questions apart", chosen.len());
    chosen.truncate(N);
    chosen.try_into().unwrap()
}

/// The citation of the row at `path`, from `get_document`.
pub fn cite(agent: &Agent, path: &str) -> Json {
    agent.ok("get_document", json!({"path": path}))["citation"].clone()
}

/// The key of an operation of the indexing queue.
pub fn queue_key(n: u32) -> Vec<u8> {
    let mut key = 1_700_000_000_000_000u64.to_be_bytes().to_vec();
    key.extend([7; 8]);
    key.extend(n.to_be_bytes());
    key
}

/// The value of an operation of the indexing queue on `path`.
pub fn operation(path: &str) -> Vec<u8> {
    json!({"idxs": [], "metadata": false, "op": "reindex", "path": path})
        .to_string()
        .into_bytes()
}
