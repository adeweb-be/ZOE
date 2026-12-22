//! The content tools: `search`, `get_document`, `list_children` and
//! `similar` (ADR 0074, sections 4 to 10).
//!
//! The tools run as a principal. Each plan that a tool sends starts with
//! the clauses of the principal: its tokens on `allowedRolesAndUsers`, and
//! `effectiveRange` at the time of the call unless it sees inactive
//! content. The filters come next, then the text clause and the vector
//! clause. The mirror runs the clauses of the principal and the filters
//! first, so the ranking sees only the rows that the principal may see. A
//! tool reads a path, a title, a column or a text only of a row of such a
//! reply, and resolves only the path of such a row.
//!
//! A tid before the last published tid needs the history flag. Each plan
//! at such a tid is followed by the check at the last published tid: a
//! row stays only when the clauses of the principal and a clause on its
//! UID give it back with the same UID, path and rid. A row whose path is
//! at or below the path of an operation of the indexing queue of the
//! catalog goes. `Call::at` reads the queue as of the last published tid
//! of the call. No result holds a score.
//!
//! The tools read the catalog through [`Catalogs`], which `zoe serve`
//! implements on its mirrors and `zoe mcp --server` on a connection. A
//! path leads to an oid through Loupe's resolution of a path on the
//! target of the session. The text of a reply `f` or `e` of the mirror
//! goes to the log, never to the agent. No log line holds a token, a path
//! or a query.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rmcp::model::{JsonObject, Tool, ToolAnnotations};
use rmpv::Value as Mp;
use serde_json::{Map, Value, json};
use zoe_core::{Oid, Tid};
use zoe_vectors::chunk;
use zoe_vectors::policy::{self, Cut, Policy};

use crate::principal::Principal;
use crate::target::Target;

/// The catalog of a store, for the content tools. `zoe serve` implements
/// it on the mirrors of its hub, `zoe mcp --server` on a connection.
///
/// Each call can block: a tool runs it on the blocking pool. An error is a
/// text for the log, never for the agent.
pub trait Catalogs: Send + Sync + 'static {
    /// Return the last published tid of the store.
    fn published(&self) -> Result<Tid, String>;

    /// Answer `plan`, in the form of ADR 0059, section 8, on the catalog
    /// `catalog`, as of the snapshot that ends before `before`. Return the
    /// reply map.
    fn query(&self, catalog: Oid, before: Tid, plan: Mp) -> Result<Mp, String>;

    /// Return the live text of `rid` in the text index `index` of the
    /// catalog `catalog` before `before`, or `None`.
    fn text(
        &self,
        catalog: Oid,
        index: &str,
        rid: i32,
        before: Tid,
    ) -> Result<Option<String>, String>;

    /// Return the value of `key` in the durable namespace `name`.
    fn kv_get(&self, name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, String>;

    /// Return at most `limit` pairs of the durable namespace `name`, in the
    /// byte order of the keys, from `start` (included). A page with large
    /// values holds fewer pairs, so only an empty page is the end.
    fn kv_scan(&self, name: &str, start: Option<&[u8]>, limit: u64) -> Result<Pairs, String>;

    /// Return the generation of the durable namespace `name`: the tid of
    /// the last commit that wrote or deleted a key there, or the zero tid
    /// before the first one.
    fn kv_generation(&self, name: &str) -> Result<Tid, String>;

    /// Embed the question `text` with the query provider of the model
    /// `model` (ADR 0072, `Role::Query`), for the answer cache. Return
    /// `None` when the store has no provider of that model. An error is
    /// the reason, which never holds the text.
    fn embed_question(&self, model: &str, text: &str) -> Option<Result<Vec<f32>, String>> {
        let _ = (model, text);
        None
    }
}

/// The pairs of a scan of a namespace: each key with its value.
pub type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// The names of the content tools.
pub(crate) const SEARCH: &str = "search";
pub(crate) const GET_DOCUMENT: &str = "get_document";
pub(crate) const LIST_CHILDREN: &str = "list_children";
pub(crate) const SIMILAR: &str = "similar";

/// Tell if `name` is a content tool.
pub(crate) fn is_content_tool(name: &str) -> bool {
    matches!(name, SEARCH | GET_DOCUMENT | LIST_CHILDREN | SIMILAR)
}

/// The durable namespace of the registration of the catalogs.
const REGISTRATION: &str = "zoe.catalog";

/// The durable namespaces of the indexing queue of a catalog and of its
/// failed operations, before the oid of the catalog in 16 hex digits.
const QUEUE: &str = "zoe.plone.indexing:";
const FAILED: &str = "zoe.plone.indexing.failed:";

/// The most keys of the indexing queue of a call.
const QUEUE_BOUND: usize = 10_000;

/// The most rows below the operations of the indexing queue that a ranked
/// plan leaves out. Each one takes one msgpack value of the plan, and the
/// server refuses a frame of more than 100,000 values.
const EXCLUDED_BOUND: usize = 10_000;

/// The most reads of the indexing queue of a call, and the pause before the
/// second one. Each later pause is twice the one before it, so a call waits
/// 15 ms at most. A store shows a commit to a scan just before the server
/// publishes its tid, and the pauses cover that time.
pub(crate) const QUEUE_READS: u32 = 5;
const QUEUE_PAUSE: Duration = Duration::from_millis(1);

/// The most pairs of one scan of a namespace.
const SCAN: u64 = 1_000;

/// The indexes that a tool reads.
const SECURITY: &str = "allowedRolesAndUsers";
const EFFECTIVE: &str = "effectiveRange";
pub(crate) const UID: &str = "UID";
const PATH: &str = "path";
const ID: &str = "getId";
const GOPIP: &str = "getObjPositionInParent";
pub(crate) const TEXT: &str = "SearchableText";

/// The key of the order of a folder in its annotations.
const ORDER: &str = "plone.folder.ordered.order";

/// The filters, and the index of each.
const FILTERS: [&str; 5] = ["portal_type", "review_state", "Subject", "Language", "path"];

/// The columns of a result of `search` and `similar`.
const RESULT_COLUMNS: [&str; 4] = ["Title", "portal_type", "modified", "UID"];

/// The columns of `get_document`, and the key of each in the result.
const DOCUMENT_COLUMNS: [(&str, &str); 9] = [
    ("Title", "title"),
    ("Description", "description"),
    ("portal_type", "portal_type"),
    ("review_state", "review_state"),
    ("modified", "modified"),
    ("effective", "effective"),
    ("Subject", "subject"),
    ("Language", "language"),
    ("UID", "uid"),
];

/// The columns of a child of `list_children`.
const CHILD_COLUMNS: [&str; 5] = ["Title", "portal_type", "review_state", "modified", "UID"];

/// The most bytes of a query.
pub(crate) const MAX_QUERY: usize = 4_096;

/// The bounds and the default of `k` of `search` and `similar`.
const RESULTS: (i64, i64, i64) = (1, 50, 10);

/// The bounds and the default of `k` of `list_children`.
const CHILDREN: (i64, i64, i64) = (1, 100, 50);

/// The most passages of `get_document`.
const PASSAGES: usize = 32;

/// The most rows of one listing of a folder.
const MAX_ROWS: i64 = 100_000;

/// The texts of the errors of the tools. Each reason has one text.
const NO_CATALOG: &str = "the store has no registered catalog";
const SEVERAL: &str =
    "the store has several catalogs: give the argument site, the path of the site";
pub(crate) const CATALOG_FAILED: &str = "the catalog did not answer";
const VECTORS_FAILED: &str = "the vector side did not answer";
const NO_POLICY: &str = "the catalog has no policy of vectors: use the mode bm25";
pub(crate) const QUEUE_BEHIND: &str = "the indexing queue is behind";
const AFTER: &str = "as_of is after the last published tid";
const HISTORY: &str = "this principal reads only the last published tid: give no as_of";

/// The reasons of `zoe_mcp_denied_total` that the content tools give.
pub(crate) const DENIED_FILTER: &str = "filter";
pub(crate) const DENIED_NOT_VISIBLE: &str = "not_visible";

/// The answer of a content tool: its JSON or the text of its error, and
/// the reason of a refusal that the metrics count.
pub(crate) struct Answer {
    pub(crate) result: Result<Value, String>,
    pub(crate) denied: Option<&'static str>,
}

/// An error of a tool, with the reason of a refusal.
pub(crate) struct Fault {
    pub(crate) text: String,
    pub(crate) denied: Option<&'static str>,
}

impl From<String> for Fault {
    fn from(text: String) -> Self {
        Fault { text, denied: None }
    }
}

impl From<&str> for Fault {
    fn from(text: &str) -> Self {
        Fault::from(text.to_owned())
    }
}

/// The ranking of `search`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Bm25,
    Vector,
    Hybrid,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Bm25 => "bm25",
            Mode::Vector => "vector",
            Mode::Hybrid => "hybrid",
        }
    }
}

/// Return the content tools as `tools/list` gives them, with the argument
/// `site` when `site` is `Some`: required when it is `Some(true)`.
pub(crate) fn tools(site: Option<bool>) -> Vec<Tool> {
    let filters = json!({
        "type": "object",
        "description": "Clauses that the results must match: portal_type, review_state, \
                        Subject and Language take a string or a list of strings, any of \
                        them; path takes a path of the catalog, its subtree.",
        "properties": {
            "portal_type": {"type": ["string", "array"], "items": {"type": "string"}},
            "review_state": {"type": ["string", "array"], "items": {"type": "string"}},
            "Subject": {"type": ["string", "array"], "items": {"type": "string"}},
            "Language": {"type": ["string", "array"], "items": {"type": "string"}},
            "path": {"type": "string"}
        },
        "additionalProperties": false
    });
    let as_of = json!({
        "type": "string",
        "description": "A tid in ZODB form, at or before the last published tid, which is \
                        the default. A tid before it needs the history flag of the principal."
    });
    let path = json!({
        "type": "string",
        "description": "A path of the catalog, for example /plone/folder/page."
    });
    let k = |most: i64, default: i64, what: &str| {
        json!({
            "type": "integer",
            "minimum": 1,
            "maximum": most,
            "description": format!("The most {what}: 1 to {most}, {default} by default.")
        })
    };
    let mut tools = vec![
        tool(
            SEARCH,
            "Search the content of the site as the principal of the session. Only the rows \
             that the principal may see take part in the ranking. Each result has the path, \
             the title, the portal type, the modified date and a citation: the path, the \
             UID, the oid and its serial, the tid, the catalog, the text index, the rid and \
             a passage with its offsets in the live text. The result gives the count of the \
             matches, and no score.",
            json!({
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "The words to search: 1 to 4,096 bytes."
                    },
                    "mode": {
                        "type": "string",
                        "enum": ["bm25", "vector", "hybrid"],
                        "description": "The ranking: the text index, the vectors, or both. \
                                        The default is hybrid on a catalog with a policy of \
                                        vectors, else bm25."
                    },
                    "filters": filters,
                    "as_of": as_of,
                    "k": k(RESULTS.1, RESULTS.2, "results")
                },
                "required": ["query"],
                "additionalProperties": false
            }),
        ),
        tool(
            GET_DOCUMENT,
            "Get the catalog row at a path, as the principal of the session: its title, \
             description, portal type, review state, dates, subject, language and UID, the \
             first 32 passages of its live text, and the citation of the row. It never gives \
             the decoded state of the object.",
            json!({
                "type": "object",
                "properties": {"path": path, "as_of": as_of},
                "required": ["path"],
                "additionalProperties": false
            }),
        ),
        tool(
            LIST_CHILDREN,
            "List the catalog rows just below a path that the principal of the session may \
             see, in the order of the folder, else by path: the path, the title, the portal \
             type, the review state and the modified date of each, and their count.",
            json!({
                "type": "object",
                "properties": {
                    "path": path,
                    "as_of": as_of,
                    "start": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "The place of the first child to give, from 0."
                    },
                    "k": k(CHILDREN.1, CHILDREN.2, "children")
                },
                "required": ["path"],
                "additionalProperties": false
            }),
        ),
        tool(
            SIMILAR,
            "Find the rows whose texts are near the text of the row at a path, by their \
             vectors, as the principal of the session. The result is that of search in the \
             mode vector, without the row of the path.",
            json!({
                "type": "object",
                "properties": {
                    "path": path,
                    "k": k(RESULTS.1, RESULTS.2, "results"),
                    "filters": filters,
                    "as_of": as_of
                },
                "required": ["path"],
                "additionalProperties": false
            }),
        ),
    ];
    if let Some(required) = site {
        for tool in &mut tools {
            let mut schema = (*tool.input_schema).clone();
            if let Some(Value::Object(properties)) = schema.get_mut("properties") {
                properties.insert(
                    "site".to_owned(),
                    json!({
                        "type": "string",
                        "description": "The path of the site, for a store with several \
                                        catalogs, for example /plone."
                    }),
                );
            }
            if required && let Some(Value::Array(needed)) = schema.get_mut("required") {
                needed.push(json!("site"));
            }
            tool.input_schema = Arc::new(schema);
        }
    }
    tools
}

/// Return a read-only tool.
pub(crate) fn tool(name: &'static str, description: &'static str, schema: Value) -> Tool {
    let Value::Object(schema) = schema else {
        unreachable!("a schema is an object")
    };
    let mut tool = Tool::new(name, description, Arc::new(schema));
    tool.annotations = Some(ToolAnnotations::new().read_only(true).open_world(false));
    tool
}

/// Return the registered catalogs of a store, at most `limit`, or the
/// text of an error.
pub(crate) fn registered(catalogs: &dyn Catalogs, limit: u64) -> Result<Vec<Oid>, String> {
    let keys = catalogs.kv_scan(REGISTRATION, None, limit)?;
    Ok(keys
        .iter()
        .filter_map(|(key, _)| <[u8; 8]>::try_from(key.as_slice()).ok())
        .map(|key| Oid(u64::from_be_bytes(key)))
        .collect())
}

/// A call of a content tool: the catalog, the target and the principal of
/// the session.
pub(crate) struct Call<'a> {
    pub(crate) catalogs: &'a dyn Catalogs,
    pub(crate) target: &'a Target,
    pub(crate) principal: &'a Principal,
    pub(crate) tool: &'a str,
}

/// The tids and the catalog of a call, and the paths of the indexing
/// queue of the catalog.
pub(crate) struct At {
    pub(crate) catalog: Oid,
    /// The last published tid at the call.
    pub(crate) latest: Tid,
    /// The tid of the call.
    pub(crate) tid: Tid,
    pub(crate) queue: Vec<String>,
}

impl At {
    /// Tell if the call reads a tid before the last published tid.
    fn older(&self) -> bool {
        self.tid < self.latest
    }

    /// Tell if `path` is at or below the path of an operation of the
    /// indexing queue.
    pub(crate) fn queued(&self, path: &str) -> bool {
        self.queue.iter().any(|q| {
            let q = q.trim_end_matches('/');
            path == q
                || path
                    .strip_prefix(q)
                    .is_some_and(|rest| rest.starts_with('/'))
        })
    }
}

/// A plan of a tool, before its columns.
pub(crate) struct Plan {
    clauses: Vec<Mp>,
    /// The order clause: the GopipIndex, the oid of the order and the path
    /// of the folder.
    order: Option<(Oid, String)>,
    b_start: i64,
    pub(crate) b_size: Option<i64>,
    pub(crate) rn: i64,
}

impl Plan {
    /// The plan of `clauses`, with no sort, the first `rows` rows.
    pub(crate) fn first(clauses: Vec<Mp>, rows: i64) -> Self {
        Plan {
            clauses,
            order: None,
            b_start: 0,
            b_size: Some(rows),
            rn: rows,
        }
    }

    /// The msgpack value of the plan with the columns `cols`.
    fn value(&self, cols: Option<&[&str]>) -> Mp {
        let sort = match &self.order {
            Some(_) => Mp::Array(vec![Mp::Array(vec![s(GOPIP), Mp::Boolean(false)])]),
            None => Mp::Array(vec![]),
        };
        let mut items = vec![
            ("c", Mp::Array(self.clauses.clone())),
            ("s", sort),
            ("l", Mp::Nil),
            ("bs", Mp::from(self.b_start)),
            ("bz", self.b_size.map_or(Mp::Nil, Mp::from)),
            ("cols", cols.map_or(Mp::Nil, strs)),
            ("rn", Mp::from(self.rn)),
        ];
        if let Some((oid, path)) = &self.order {
            items.push((
                "o",
                map(vec![
                    ("i", s(GOPIP)),
                    ("oid", Mp::Binary(oid.0.to_be_bytes().to_vec())),
                    ("p", s(path)),
                ]),
            ));
        }
        map(items)
    }
}

/// A reply of the mirror.
pub(crate) struct Reply {
    rids: Vec<i32>,
    actual: Option<u64>,
    paths: Vec<Option<String>>,
    rows: Vec<Option<Vec<Mp>>>,
    passages: Vec<Vec<Mp>>,
    pending: Option<u64>,
    degraded: Option<String>,
}

/// A row of a reply: its rid, its path, its place in the reply and its
/// cells, `None` for a cell that the reply does not give.
#[derive(Clone)]
pub(crate) struct Row {
    pub(crate) rid: i32,
    pub(crate) path: String,
    slot: usize,
    cells: Vec<Option<Mp>>,
}

impl Row {
    /// The JSON of the cell `i`.
    fn cell(&self, i: usize) -> Value {
        self.cells
            .get(i)
            .and_then(Option::as_ref)
            .map_or(Value::Null, cell)
    }

    /// The text of the cell `i`, when it is a str.
    pub(crate) fn text(&self, i: usize) -> Option<String> {
        match self.cells.get(i) {
            Some(Some(Mp::String(text))) => text.as_str().map(str::to_owned),
            _ => None,
        }
    }
}

/// A passage: its offsets in the live text and its text.
struct Passage {
    index: String,
    start: usize,
    end: usize,
    text: String,
}

impl Call<'_> {
    /// Run the tool with `arguments`.
    pub(crate) fn run(&self, arguments: &JsonObject) -> Answer {
        let result = match self.tool {
            SEARCH => self.search(arguments),
            GET_DOCUMENT => self.get_document(arguments),
            LIST_CHILDREN => self.list_children(arguments),
            SIMILAR => self.similar(arguments),
            other => Err(Fault::from(format!("unknown content tool {other}"))),
        };
        match result {
            Ok((value, denied)) => Answer {
                result: Ok(value),
                denied,
            },
            Err(fault) => Answer {
                result: Err(fault.text),
                denied: fault.denied,
            },
        }
    }

    /// Log `why`, the text of a failure of the catalog, and return the
    /// error of the agent.
    pub(crate) fn failed(&self, reason: &str, why: &str, text: &str) -> Fault {
        tracing::warn!(
            tool = self.tool,
            reason,
            "MCP: the catalog did not answer: {why}"
        );
        Fault::from(text)
    }

    /// The tool `search`.
    fn search(&self, arguments: &JsonObject) -> Result<(Value, Option<&'static str>), Fault> {
        let args = Args::new(
            arguments,
            &["query", "mode", "filters", "as_of", "k", "site"],
        )?;
        let query = args
            .string("query")?
            .ok_or("give query, the words to search")?;
        if query.is_empty() || query.len() > MAX_QUERY {
            return Err(Fault::from(format!("query holds 1 to {MAX_QUERY} bytes")));
        }
        let words = words(&query);
        if words.is_empty() {
            return Err(Fault::from("the query holds no word"));
        }
        let mode = match args.string("mode")?.as_deref() {
            None => None,
            Some("bm25") => Some(Mode::Bm25),
            Some("vector") => Some(Mode::Vector),
            Some("hybrid") => Some(Mode::Hybrid),
            Some(_) => return Err(Fault::from("mode is bm25, vector or hybrid")),
        };
        let k = args.integer("k", RESULTS)?;
        let filters = args.filters()?;
        let at = self.at(&args)?;
        let policy = self.policy(at.catalog)?;
        let mode = mode.unwrap_or(if policy.is_some() {
            Mode::Hybrid
        } else {
            Mode::Bm25
        });
        if mode != Mode::Bm25 && policy.is_none() {
            return Err(Fault::from(NO_POLICY));
        }
        let index = text_index(policy.as_ref());
        let mut scope = self.principal_clauses();
        scope.extend(filters.iter().map(|(_, clause)| clause.clone()));
        let mut ranking = Vec::new();
        if mode != Mode::Vector {
            ranking.push(text_clause(&index, &words));
        }
        if mode != Mode::Bm25 {
            ranking.push(vector_clause(Some(&query), None, mode));
        }
        let names: Vec<&str> = filters.iter().map(|(name, _)| name.as_str()).collect();
        let ranked = Ranked {
            at: &at,
            scope,
            ranking,
            mode,
            k,
            filters: &names,
            policy: policy.as_ref(),
            index: &index,
            words: &words,
            seed: None,
        };
        Ok((self.ranked(&ranked)?, None))
    }

    /// The tool `similar`.
    fn similar(&self, arguments: &JsonObject) -> Result<(Value, Option<&'static str>), Fault> {
        let args = Args::new(arguments, &["path", "k", "filters", "as_of", "site"])?;
        let path = args.path("path")?;
        let k = args.integer("k", RESULTS)?;
        let filters = args.filters()?;
        let at = self.at(&args)?;
        let policy = self.policy(at.catalog)?;
        if policy.is_none() {
            return Err(Fault::from(NO_POLICY));
        }
        let Some(seed) = self.document(&at, &path, &[UID])? else {
            return Err(self.missing(&at, &path));
        };
        let index = text_index(policy.as_ref());
        let mut scope = self.principal_clauses();
        scope.extend(filters.iter().map(|(_, clause)| clause.clone()));
        let names: Vec<&str> = filters.iter().map(|(name, _)| name.as_str()).collect();
        let ranked = Ranked {
            at: &at,
            scope,
            ranking: vec![vector_clause(None, Some(seed.rid), Mode::Vector)],
            mode: Mode::Vector,
            k,
            filters: &names,
            policy: policy.as_ref(),
            index: &index,
            words: &[],
            seed: Some(seed.rid),
        };
        Ok((self.ranked(&ranked)?, None))
    }

    /// Answer a ranked plan of `search` or `similar`. In the modes `vector`
    /// and `hybrid`, a row takes its first passage of the reply. A row
    /// without one there takes `best_passage`, as each row in the mode
    /// `bm25` does.
    fn ranked(&self, ranked: &Ranked<'_>) -> Result<Value, Fault> {
        let at = ranked.at;
        let k = usize::try_from(ranked.k).unwrap_or(0);
        // The check at the last tid can drop rows, so a call as of an older
        // tid asks for twice its page.
        let rows = if at.older() { 2 * ranked.k } else { ranked.k };
        let mut clauses = self.unqueued(ranked)?;
        clauses.extend(ranked.ranking.iter().cloned());
        let plan = Plan::first(clauses, rows);
        let (reply, rows) = self.rows(at, &plan, &RESULT_COLUMNS, ranked.filters)?;
        let mut mode = ranked.mode;
        let mut degraded = None;
        if mode == Mode::Hybrid
            && let Some(reason) = &reply.degraded
        {
            mode = Mode::Bm25;
            degraded = Some(reason.clone());
        }
        let rows: Vec<Row> = rows
            .into_iter()
            .filter(|row| Some(row.rid) != ranked.seed)
            .collect();
        let mut rows = self.keep(at, rows, Some(3))?;
        rows.truncate(k);
        let count = if at.older() {
            Value::Null
        } else {
            reply.actual.map_or(Value::Null, Value::from)
        };
        let mut results = Vec::with_capacity(rows.len());
        for row in &rows {
            let passage = match reply.passages.get(row.slot).and_then(|p| p.first()) {
                Some(found) if mode != Mode::Bm25 => passage_of(found),
                _ => None,
            };
            let passage = match passage {
                Some(passage) => Some(passage),
                None => self.best_passage(at, ranked, row)?,
            };
            results.push(json!({
                "path": row.path,
                "title": row.cell(0),
                "portal_type": row.cell(1),
                "modified": row.cell(2),
                "citation": self.citation(at, row, row.text(3), ranked.index, passage.as_ref()),
            }));
        }
        let mut out = Map::new();
        out.insert("tid".to_owned(), json!(at.tid.repr()));
        out.insert("mode".to_owned(), json!(mode.name()));
        out.insert("count".to_owned(), count);
        if mode != Mode::Bm25 && !at.older() {
            out.insert(
                "pending".to_owned(),
                reply.pending.map_or(Value::Null, Value::from),
            );
        }
        if let Some(reason) = degraded {
            out.insert("degraded".to_owned(), json!(reason));
        }
        out.insert("results".to_owned(), Value::Array(results));
        Ok(Value::Object(out))
    }

    /// Return the clauses of the scope of `ranked` and, when a row of the
    /// scope waits in the indexing queue, a clause that leaves these rows
    /// out. So the ranking, the counts and the page of the reply do not
    /// depend on a queued row.
    ///
    /// The clause names the rows by their UID. A queued row without a UID,
    /// or more than `EXCLUDED_BOUND` queued rows, fail the call with the
    /// error of a queue that is behind.
    fn unqueued(&self, ranked: &Ranked<'_>) -> Result<Vec<Mp>, Fault> {
        let at = ranked.at;
        let mut clauses = ranked.scope.clone();
        if at.queue.is_empty() {
            return Ok(clauses);
        }
        let paths: BTreeSet<&str> = at.queue.iter().map(String::as_str).collect();
        let paths: Vec<&str> = paths.into_iter().collect();
        clauses.push(path_clause(&paths, -1));
        // One row more than the bound tells that the bound is passed.
        let most = i64::try_from(EXCLUDED_BOUND + 1).unwrap_or(i64::MAX);
        let plan = Plan::first(clauses.clone(), most);
        clauses.pop();
        let (reply, rows) = self.rows(at, &plan, &[UID], ranked.filters)?;
        if reply.rids.len() > EXCLUDED_BOUND {
            return Err(Fault::from(QUEUE_BEHIND));
        }
        let uids: Vec<String> = rows
            .iter()
            .filter(|row| at.queued(&row.path))
            .map(|row| row.text(0))
            .collect::<Option<_>>()
            .ok_or(QUEUE_BEHIND)?;
        if !uids.is_empty() {
            clauses.push(except_clause(UID, &uids));
        }
        Ok(clauses)
    }

    /// The passage of the live text of `row` that holds the most distinct
    /// words of the query, the first one on a tie.
    fn best_passage(
        &self,
        at: &At,
        ranked: &Ranked<'_>,
        row: &Row,
    ) -> Result<Option<Passage>, Fault> {
        let passages = self.passages(at, ranked.policy, ranked.index, row, row.text(1))?;
        let words: BTreeSet<&str> = ranked.words.iter().map(String::as_str).collect();
        let mut best: Option<(usize, Passage)> = None;
        for passage in passages {
            let held = words_held(&passage.text, &words);
            if best.as_ref().is_none_or(|(most, _)| held > *most) {
                best = Some((held, passage));
            }
        }
        Ok(best.map(|(_, passage)| passage))
    }

    /// The passages of the live text of `row` in `index` at the tid of the
    /// call, with the cut of `policy` for `portal_type`.
    fn passages(
        &self,
        at: &At,
        policy: Option<&Policy>,
        index: &str,
        row: &Row,
        portal_type: Option<String>,
    ) -> Result<Vec<Passage>, Fault> {
        let cut = match policy {
            Some(policy) => chunk::cut_of(policy, portal_type.as_deref()),
            None => Some(Cut {
                size: policy::SIZE,
                overlap: policy::OVERLAP,
            }),
        };
        let Some(cut) = cut else {
            return Ok(Vec::new());
        };
        let text = self
            .catalogs
            .text(at.catalog, index, row.rid, next(at.tid))
            .map_err(|why| self.failed("text", &why, CATALOG_FAILED))?;
        let Some(text) = text else {
            return Ok(Vec::new());
        };
        Ok(chunk::passages(&text, cut.size, cut.overlap)
            .into_iter()
            .map(|range| Passage {
                index: index.to_owned(),
                start: range.start,
                end: range.end,
                text: text[range].to_owned(),
            })
            .collect())
    }

    /// The citation of `row` at the tid of the call, with its UID `uid`
    /// and its passage.
    fn citation(
        &self,
        at: &At,
        row: &Row,
        uid: Option<String>,
        index: &str,
        passage: Option<&Passage>,
    ) -> Value {
        let object = self
            .target
            .read(|source| source.as_of(at.tid).resolve(&row.path))
            .ok();
        json!({
            "path": row.path,
            "uid": uid,
            "oid": object.as_ref().map(|o| o.oid.repr()),
            "serial": object.as_ref().map(|o| o.serial.repr()),
            "tid": at.tid.repr(),
            "catalog": at.catalog.repr(),
            "index": passage.map_or(index, |p| p.index.as_str()),
            "rid": row.rid,
            "start": passage.map(|p| p.start),
            "end": passage.map(|p| p.end),
            "passage": passage.map(|p| p.text.as_str()),
        })
    }

    /// The tool `get_document`.
    fn get_document(&self, arguments: &JsonObject) -> Result<(Value, Option<&'static str>), Fault> {
        let args = Args::new(arguments, &["path", "as_of", "site"])?;
        let path = args.path("path")?;
        let at = self.at(&args)?;
        let columns: Vec<&str> = DOCUMENT_COLUMNS.iter().map(|(column, _)| *column).collect();
        let Some(row) = self.document(&at, &path, &columns)? else {
            return Err(self.missing(&at, &path));
        };
        let policy = self.policy(at.catalog)?;
        let index = text_index(policy.as_ref());
        let mut passages = self.passages(&at, policy.as_ref(), &index, &row, row.text(2))?;
        let truncated = passages.len() > PASSAGES;
        passages.truncate(PASSAGES);
        let mut out = Map::new();
        out.insert("tid".to_owned(), json!(at.tid.repr()));
        out.insert("path".to_owned(), json!(row.path));
        for (i, (_, key)) in DOCUMENT_COLUMNS.iter().enumerate() {
            out.insert((*key).to_owned(), row.cell(i));
        }
        out.insert(
            "passages".to_owned(),
            passages
                .iter()
                .map(|p| json!({"start": p.start, "end": p.end, "passage": p.text}))
                .collect(),
        );
        out.insert("truncated".to_owned(), json!(truncated));
        out.insert(
            "citation".to_owned(),
            self.citation(&at, &row, row.text(8), &index, passages.first()),
        );
        Ok((Value::Object(out), None))
    }

    /// The tool `list_children`.
    fn list_children(
        &self,
        arguments: &JsonObject,
    ) -> Result<(Value, Option<&'static str>), Fault> {
        let args = Args::new(arguments, &["path", "as_of", "start", "k", "site"])?;
        let path = args.path("path")?;
        let start = args.integer("start", (0, i64::MAX, 0))?;
        let k = args.integer("k", CHILDREN)?;
        let at = self.at(&args)?;
        let folder = path.trim_end_matches('/');
        let folder = if folder.is_empty() { "/" } else { folder };
        let mut clauses = self.principal_clauses();
        clauses.push(path_clause(&[folder], 1));
        let listing = |order: Option<(Oid, String)>| Plan {
            order,
            b_size: None,
            rn: MAX_ROWS,
            ..Plan::first(clauses.clone(), 0)
        };
        // A folder whose order the mirror does not read sorts on the path.
        let ordered = match self.order(&at, folder)? {
            Some(order) => self
                .rows(&at, &listing(Some(order)), &CHILD_COLUMNS, &[])
                .ok(),
            None => None,
        };
        let sorted = ordered.is_none();
        let (_, rows) = match ordered {
            Some(found) => found,
            None => self.rows(&at, &listing(None), &CHILD_COLUMNS, &[])?,
        };
        let mut rows: Vec<Row> = rows
            .into_iter()
            .filter(|row| parent_of(&row.path) == folder)
            .collect();
        if sorted {
            rows.sort_by(|a, b| a.path.cmp(&b.path));
        }
        let rows = self.keep(&at, rows, Some(4))?;
        let count = if at.older() {
            Value::Null
        } else {
            json!(rows.len())
        };
        let start = usize::try_from(start).unwrap_or(usize::MAX);
        let k = usize::try_from(k).unwrap_or(0);
        let children: Vec<Value> = rows
            .iter()
            .skip(start)
            .take(k)
            .map(|row| {
                json!({
                    "path": row.path,
                    "title": row.cell(0),
                    "portal_type": row.cell(1),
                    "review_state": row.cell(2),
                    "modified": row.cell(3),
                })
            })
            .collect();
        Ok((
            json!({"tid": at.tid.repr(), "count": count, "children": children}),
            None,
        ))
    }

    /// Return the oid of the order of `folder` and its path, when the
    /// folder is a row that the principal sees and has the order of
    /// plone.folder.
    fn order(&self, at: &At, folder: &str) -> Result<Option<(Oid, String)>, Fault> {
        if self.document(at, folder, &[UID])?.is_none() {
            return Ok(None);
        }
        let found = self.target.read(|source| {
            let view = source.as_of(at.tid);
            let object = view.resolve(folder)?;
            let ordering = object.state.get("_ordering").and_then(Value::as_str);
            if ordering.is_some_and(|o| !o.is_empty() && o != "default") {
                return Ok(None);
            }
            let order = view.resolve(&format!("{folder}/__annotations__/{ORDER}"))?;
            Ok::<_, zoe_loupe::Error>(Some(order.oid))
        });
        Ok(found.ok().flatten().map(|oid| (oid, folder.to_owned())))
    }

    /// Return the row at `path` that the principal sees at the tid of the
    /// call, with the columns `columns`, or `None`. Without `UID` in
    /// `columns`, a call as of an older tid gives no row.
    fn document(&self, at: &At, path: &str, columns: &[&str]) -> Result<Option<Row>, Fault> {
        let Some((parent, id)) = split(path) else {
            return Ok(None);
        };
        let mut clauses = self.principal_clauses();
        clauses.push(path_clause(&[parent], 1));
        clauses.push(keys_clause(ID, &[id]));
        let plan = Plan::first(clauses, 2);
        let (_, rows) = self.rows(at, &plan, columns, &[])?;
        let rows: Vec<Row> = rows.into_iter().filter(|row| row.path == path).collect();
        let uid = columns.iter().position(|c| *c == UID);
        let rows = self.keep(at, rows, uid)?;
        Ok(rows.into_iter().next())
    }

    /// Return the error of a path without a row that the principal sees.
    /// When a row is there, count the refusal.
    fn missing(&self, at: &At, path: &str) -> Fault {
        let text = format!("no document at {path}");
        let exists = split(path).is_some_and(|(parent, id)| {
            let plan = Plan {
                b_size: None,
                rn: 0,
                ..Plan::first(vec![path_clause(&[parent], 1), keys_clause(ID, &[id])], 0)
            };
            self.ask(at, &plan.value(None), &[], false)
                .is_ok_and(|reply| !reply.rids.is_empty())
        });
        Fault {
            text,
            denied: exists.then_some(DENIED_NOT_VISIBLE),
        }
    }

    /// Drop the rows of `rows` whose path is in the indexing queue and, for
    /// a call as of an older tid, the rows that the check at the last tid
    /// does not give back. `uid` is the place of the UID in the cells.
    fn keep(&self, at: &At, mut rows: Vec<Row>, uid: Option<usize>) -> Result<Vec<Row>, Fault> {
        rows.retain(|row| !at.queued(&row.path));
        if !at.older() || rows.is_empty() {
            return Ok(rows);
        }
        let uids: Vec<Option<String>> = rows
            .iter()
            .map(|row| uid.and_then(|i| row.text(i)))
            .collect();
        let wanted: Vec<&str> = uids.iter().flatten().map(String::as_str).collect();
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        let mut clauses = self.principal_clauses();
        clauses.push(keys_clause(UID, &wanted));
        let rn = i64::try_from(wanted.len()).unwrap_or(i64::MAX);
        let plan = Plan {
            b_size: None,
            ..Plan::first(clauses, rn)
        };
        let now = At {
            catalog: at.catalog,
            latest: at.latest,
            tid: at.latest,
            queue: Vec::new(),
        };
        let (_, back) = self.rows(&now, &plan, &[UID], &[])?;
        let back: HashSet<(String, String, i32)> = back
            .into_iter()
            .filter_map(|row| row.text(0).map(|uid| (uid, row.path, row.rid)))
            .collect();
        Ok(rows
            .into_iter()
            .zip(uids)
            .filter_map(|(row, uid)| {
                let uid = uid?;
                back.contains(&(uid, row.path.clone(), row.rid))
                    .then_some(row)
            })
            .collect())
    }

    /// Run `plan` with the columns `cols` at the tid of `at`. Return the
    /// reply and its rows. When a row of the reply is nil, ask for each
    /// column alone, so that a missing column or a cell of another type
    /// leaves only its own cell empty.
    pub(crate) fn rows(
        &self,
        at: &At,
        plan: &Plan,
        cols: &[&str],
        filters: &[&str],
    ) -> Result<(Reply, Vec<Row>), Fault> {
        let reply = self.ask(at, &plan.value(Some(cols)), filters, has_vector(plan))?;
        let mut rows = Vec::with_capacity(reply.paths.len());
        let mut whole = true;
        for (slot, rid) in reply.rids.iter().enumerate() {
            let Some(Some(path)) = reply.paths.get(slot) else {
                continue;
            };
            let cells = match reply.rows.get(slot) {
                Some(Some(cells)) => cells.iter().cloned().map(Some).collect(),
                _ => {
                    whole = cols.is_empty();
                    vec![None; cols.len()]
                }
            };
            rows.push(Row {
                rid: *rid,
                path: path.clone(),
                slot,
                cells,
            });
        }
        if !whole {
            for (i, col) in cols.iter().enumerate() {
                let one = self.ask(at, &plan.value(Some(&[col])), filters, has_vector(plan))?;
                for row in &mut rows {
                    if row.cells[i].is_some() {
                        continue;
                    }
                    let found = one.rids.iter().position(|rid| *rid == row.rid);
                    if let Some(Some(cells)) = found.and_then(|slot| one.rows.get(slot)) {
                        row.cells[i] = cells.first().cloned();
                    }
                }
            }
        }
        Ok((reply, rows))
    }

    /// Send the plan `plan` at the tid of `at`. A reply `f` or `e` is an
    /// error: its text goes to the log. A reply `f` on the index of a
    /// filter of `filters` names the filter.
    fn ask(&self, at: &At, plan: &Mp, filters: &[&str], vector: bool) -> Result<Reply, Fault> {
        let reply = self
            .catalogs
            .query(at.catalog, next(at.tid), plan.clone())
            .map_err(|why| self.failed("call", &why, CATALOG_FAILED))?;
        let why = get(&reply, "why").and_then(Mp::as_str).unwrap_or("");
        if let Some(reason) = get(&reply, "f") {
            let reason = reason.as_str().unwrap_or("");
            // Each filter reads the index of its own name.
            for filter in filters {
                if why == format!("the catalog has no index {filter}")
                    || why.starts_with(&format!("the index {filter}:"))
                    || why.starts_with(&format!("the index {filter} "))
                {
                    let text = format!("the catalog has no index for the filter {filter}");
                    return Err(self.failed(reason, why, &text));
                }
            }
            return Err(self.failed(reason, why, CATALOG_FAILED));
        }
        if let Some(error) = get(&reply, "e") {
            let error = error.as_str().unwrap_or("");
            let text = if vector && matches!(error, "no_vector" | "unavailable" | "lag") {
                VECTORS_FAILED
            } else {
                CATALOG_FAILED
            };
            return Err(self.failed(error, why, text));
        }
        Ok(Reply::of(&reply))
    }

    /// The clauses of the principal: its tokens on `allowedRolesAndUsers`,
    /// and `effectiveRange` now unless it sees inactive content.
    pub(crate) fn principal_clauses(&self) -> Vec<Mp> {
        let tokens: Vec<&str> = self.principal.tokens().iter().map(String::as_str).collect();
        let mut clauses = vec![keys_clause(SECURITY, &tokens)];
        if !self.principal.sees_inactive() {
            clauses.push(map(vec![
                ("k", s("d")),
                ("i", s(EFFECTIVE)),
                ("t", Mp::from(now_minutes())),
            ]));
        }
        clauses
    }

    /// Return the tids and the catalog of a call with `args`, and the
    /// indexing queue of the catalog. Each tool that reads a row for the
    /// principal takes them from here.
    ///
    /// The queue is the one of the last published tid `latest`, the tid at
    /// which the call reads the rights. The order of the reads gives that:
    /// `latest`, then the scan of both namespaces, then the generation of
    /// both.
    ///
    /// - A read sees each commit up to `latest`, because the server
    ///   publishes a tid after its commit is visible. A commit is visible
    ///   whole, and after the commits before it.
    /// - Each commit that writes or deletes a key of a namespace writes its
    ///   tid in the generation of the namespace. A namespace without a
    ///   generation has the zero tid: no commit wrote it.
    /// - So a generation at or below `latest`, read after the scan, tells
    ///   that no commit after `latest` changed the namespace before the end
    ///   of its scan. Both scans then give the state at `latest`, also when
    ///   a scan reads several slices.
    ///
    /// The indexer writes the new rights and deletes the key in one commit.
    /// At `latest`, either the row has the new rights or the queue holds its
    /// key. A key that moves between the two namespaces is in one of them.
    ///
    /// A generation above `latest` tells that a scan can miss a key. The
    /// call then reads again, from the tid. After `QUEUE_READS` reads it
    /// fails with the error of a queue that is behind.
    pub(crate) fn at(&self, args: &Args<'_>) -> Result<At, Fault> {
        let mut tids = self.tids(args)?;
        let catalog = self.catalog(args.string("site")?, tids.0)?;
        let mut pause = QUEUE_PAUSE;
        for read in 0..QUEUE_READS {
            if read > 0 {
                thread::sleep(pause);
                pause *= 2;
                tids = self.tids(args)?;
            }
            let (latest, tid) = tids;
            let queue = self.queue(catalog)?;
            if self.queue_generation(catalog)? <= latest {
                return Ok(At {
                    catalog,
                    latest,
                    tid,
                    queue,
                });
            }
        }
        Err(Fault::from(QUEUE_BEHIND))
    }

    /// Return the last published tid and the tid of a call with `args`:
    /// `as_of`, or the last published tid.
    fn tids(&self, args: &Args<'_>) -> Result<(Tid, Tid), Fault> {
        let latest = self
            .catalogs
            .published()
            .map_err(|why| self.failed("call", &why, CATALOG_FAILED))?;
        let Some(text) = args.string("as_of")? else {
            return Ok((latest, latest));
        };
        let tid = Tid::parse(&text).ok_or("as_of is a tid in ZODB form, such as 0x03")?;
        if tid > latest {
            return Err(Fault::from(AFTER));
        }
        if tid < latest && !self.principal.reads_history() {
            return Err(Fault::from(HISTORY));
        }
        Ok((latest, tid))
    }

    /// Return the catalog of the call: the one registered catalog, or the
    /// catalog of the site `site`.
    fn catalog(&self, site: Option<String>, latest: Tid) -> Result<Oid, Fault> {
        let catalogs = registered(self.catalogs, SCAN)
            .map_err(|why| self.failed("call", &why, CATALOG_FAILED))?;
        match (site, catalogs.as_slice()) {
            (_, []) => Err(Fault::from(NO_CATALOG)),
            (None, [one]) => Ok(*one),
            (None, _) => Err(Fault::from(SEVERAL)),
            (Some(site), _) => {
                let site = site.trim_end_matches('/');
                let found = self
                    .target
                    .read(|source| {
                        source
                            .as_of(latest)
                            .resolve(&format!("{site}/portal_catalog/_catalog"))
                    })
                    .ok()
                    .map(|object| object.oid)
                    .filter(|oid| catalogs.contains(oid));
                found
                    .ok_or_else(|| Fault::from(format!("no registered catalog at the site {site}")))
            }
        }
    }

    /// Return the paths of the operations of the indexing queue of
    /// `catalog` and of its failed operations. More than 10,000 keys fail
    /// the call.
    fn queue(&self, catalog: Oid) -> Result<Vec<String>, Fault> {
        let mut paths = Vec::new();
        let mut keys = 0;
        for name in queue_names(catalog) {
            let mut start: Option<Vec<u8>> = None;
            loop {
                let page = self
                    .catalogs
                    .kv_scan(&name, start.as_deref(), SCAN)
                    .map_err(|why| self.failed("queue", &why, CATALOG_FAILED))?;
                // A page can end before `SCAN` pairs with more keys after it.
                let Some((last, _)) = page.last() else {
                    break;
                };
                let mut after = last.clone();
                after.push(0);
                start = Some(after);
                keys += page.len();
                if keys > QUEUE_BOUND {
                    return Err(Fault::from(QUEUE_BEHIND));
                }
                paths.extend(page.iter().filter_map(|(_, value)| operation_path(value)));
            }
        }
        Ok(paths)
    }

    /// Return the later generation of the two namespaces of the indexing
    /// queue of `catalog`.
    fn queue_generation(&self, catalog: Oid) -> Result<Tid, Fault> {
        let mut last = Tid::ZERO;
        for name in queue_names(catalog) {
            let generation = self
                .catalogs
                .kv_generation(&name)
                .map_err(|why| self.failed("queue", &why, CATALOG_FAILED))?;
            last = last.max(generation);
        }
        Ok(last)
    }

    /// Return the policy of the vectors of `catalog`, or `None`.
    pub(crate) fn policy(&self, catalog: Oid) -> Result<Option<Policy>, Fault> {
        let value = self
            .catalogs
            .kv_get(policy::NAMESPACE, &catalog.0.to_be_bytes())
            .map_err(|why| self.failed("policy", &why, CATALOG_FAILED))?;
        match value {
            None => Ok(None),
            Some(bytes) => Policy::parse(&bytes)
                .map(Some)
                .map_err(|why| self.failed("policy", &why, CATALOG_FAILED)),
        }
    }
}

/// A ranked plan of `search` or `similar`, and what its results need.
struct Ranked<'a> {
    at: &'a At,
    /// The clauses of the principal and of the filters.
    scope: Vec<Mp>,
    /// The text clause and the vector clause.
    ranking: Vec<Mp>,
    mode: Mode,
    k: i64,
    filters: &'a [&'a str],
    policy: Option<&'a Policy>,
    index: &'a str,
    words: &'a [String],
    seed: Option<i32>,
}

impl Reply {
    /// Read the reply map `reply` of a plan.
    fn of(reply: &Mp) -> Self {
        let rids = match get(reply, "r") {
            Some(Mp::Binary(bytes)) => bytes
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_be_bytes(*c))
                .collect(),
            _ => Vec::new(),
        };
        let paths = get(reply, "paths")
            .and_then(Mp::as_array)
            .map(|items| {
                items
                    .iter()
                    .map(|p| p.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        let rows = get(reply, "rows")
            .and_then(Mp::as_array)
            .map(|items| items.iter().map(|r| r.as_array().cloned()).collect())
            .unwrap_or_default();
        let passages = get(reply, "ps")
            .and_then(Mp::as_array)
            .map(|items| {
                items
                    .iter()
                    .map(|p| p.as_array().cloned().unwrap_or_default())
                    .collect()
            })
            .unwrap_or_default();
        Reply {
            rids,
            actual: get(reply, "a").and_then(Mp::as_u64),
            paths,
            rows,
            passages,
            pending: get(reply, "pd").and_then(Mp::as_u64),
            degraded: get(reply, "vx").and_then(Mp::as_str).map(str::to_owned),
        }
    }
}

/// The passage of an item of `ps`: `[index, number, start, end, score,
/// text]`. The score stays out.
fn passage_of(item: &Mp) -> Option<Passage> {
    let items = item.as_array()?;
    let [index, _, start, end, _, text] = items.as_slice() else {
        return None;
    };
    Some(Passage {
        index: index.as_str()?.to_owned(),
        start: usize::try_from(start.as_u64()?).ok()?,
        end: usize::try_from(end.as_u64()?).ok()?,
        text: text.as_str()?.to_owned(),
    })
}

/// Tell if `plan` holds a vector clause.
fn has_vector(plan: &Plan) -> bool {
    plan.clauses
        .iter()
        .any(|clause| get(clause, "k").and_then(Mp::as_str) == Some("e"))
}

/// The arguments of a call.
pub(crate) struct Args<'a> {
    arguments: &'a JsonObject,
}

impl<'a> Args<'a> {
    /// The arguments `arguments` of a tool whose arguments are `known`.
    /// Another argument is an error.
    pub(crate) fn new(arguments: &'a JsonObject, known: &[&str]) -> Result<Self, Fault> {
        if let Some(other) = arguments.keys().find(|key| !known.contains(&key.as_str())) {
            return Err(Fault::from(format!(
                "unknown argument {other}; the arguments are {}",
                known.join(", ")
            )));
        }
        Ok(Self { arguments })
    }

    /// The string `key`, or `None`.
    pub(crate) fn string(&self, key: &str) -> Result<Option<String>, Fault> {
        match self.arguments.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(text)) => Ok(Some(text.clone())),
            Some(_) => Err(Fault::from(format!("{key} is a string"))),
        }
    }

    /// The path `key`: a text that starts with `/`.
    fn path(&self, key: &str) -> Result<String, Fault> {
        match self.string(key)? {
            Some(path) if path.starts_with('/') => Ok(path),
            Some(_) => Err(Fault::from(format!(
                "{key} is a path of the catalog: it starts with /"
            ))),
            None => Err(Fault::from(format!("give {key}, a path of the catalog"))),
        }
    }

    /// The integer `key`, from `bounds.0` to `bounds.1`, `bounds.2` by
    /// default.
    fn integer(&self, key: &str, bounds: (i64, i64, i64)) -> Result<i64, Fault> {
        let (least, most, default) = bounds;
        let out_of_bounds = || {
            if most == i64::MAX {
                Fault::from(format!("{key} is an integer, {least} or more"))
            } else {
                Fault::from(format!("{key} is an integer from {least} to {most}"))
            }
        };
        match self.arguments.get(key) {
            None | Some(Value::Null) => Ok(default),
            Some(Value::Number(n)) => match n.as_i64() {
                Some(v) if (least..=most).contains(&v) => Ok(v),
                _ => Err(out_of_bounds()),
            },
            Some(_) => Err(out_of_bounds()),
        }
    }

    /// The clauses of the filters, each with the name of its filter. A
    /// filter outside the list is a refusal that the metrics count.
    fn filters(&self) -> Result<Vec<(String, Mp)>, Fault> {
        let filters = match self.arguments.get("filters") {
            None | Some(Value::Null) => return Ok(Vec::new()),
            Some(Value::Object(filters)) => filters,
            Some(_) => return Err(Fault::from("filters is an object")),
        };
        let mut clauses = Vec::with_capacity(filters.len());
        for (name, value) in filters {
            if !FILTERS.contains(&name.as_str()) {
                return Err(Fault {
                    text: format!(
                        "unknown filter {name}; the filters are {}",
                        FILTERS.join(", ")
                    ),
                    denied: Some(DENIED_FILTER),
                });
            }
            if name == PATH {
                let Value::String(path) = value else {
                    return Err(Fault::from("the filter path is a path of the catalog"));
                };
                if !path.starts_with('/') {
                    return Err(Fault::from("the filter path starts with /"));
                }
                clauses.push((name.clone(), path_clause(&[path.as_str()], -1)));
                continue;
            }
            let values: Vec<&str> = match value {
                Value::String(one) => vec![one.as_str()],
                Value::Array(items) => items
                    .iter()
                    .map(Value::as_str)
                    .collect::<Option<_>>()
                    .ok_or_else(|| Fault::from(format!("the filter {name} holds strings")))?,
                _ => {
                    return Err(Fault::from(format!(
                        "the filter {name} is a string or a list of strings"
                    )));
                }
            };
            clauses.push((name.clone(), keys_clause(name, &values)));
        }
        Ok(clauses)
    }
}

/// The text index of the passages and of the text clause: the first index
/// of the policy, else `SearchableText`.
fn text_index(policy: Option<&Policy>) -> String {
    policy
        .and_then(|p| p.indexes.first().cloned())
        .unwrap_or_else(|| TEXT.to_owned())
}

/// The namespaces of the indexing queue of `catalog` and of its failed
/// operations.
fn queue_names(catalog: Oid) -> [String; 2] {
    [QUEUE, FAILED].map(|prefix| format!("{prefix}{:016x}", catalog.0))
}

/// The path of an operation of the indexing queue: the JSON value of
/// `zoe.plone.indexing`. A value without a path names no row.
fn operation_path(value: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(value).ok()?;
    value.get("path")?.as_str().map(str::to_owned)
}

/// The parent and the id of `path`, or `None` for the root.
fn split(path: &str) -> Option<(&str, &str)> {
    let path = path.trim_end_matches('/');
    let (parent, id) = path.rsplit_once('/')?;
    if id.is_empty() {
        return None;
    }
    Some((if parent.is_empty() { "/" } else { parent }, id))
}

/// The parent of `path`.
fn parent_of(path: &str) -> &str {
    split(path).map_or("/", |(parent, _)| parent)
}

/// The tid after `tid`: the exclusive tid of a read as of `tid`.
pub(crate) fn next(tid: Tid) -> Tid {
    Tid(tid.0.saturating_add(1))
}

/// The minutes since the epoch, as a DateRangeIndex keeps a date.
fn now_minutes() -> i64 {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    i64::try_from(secs / 60).unwrap_or(i64::MAX)
}

/// The words of a query: the runs of letters and digits, in lower case,
/// each once, in their order.
fn words(query: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .filter(|w| seen.insert(w.clone()))
        .collect()
}

/// The count of the distinct words of `words` that `text` holds, compared
/// in lower case.
fn words_held(text: &str, words: &BTreeSet<&str>) -> usize {
    let held: HashSet<String> = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect();
    words.iter().filter(|w| held.contains(**w)).count()
}

/// The clause `v` of the values `values` on `index`, any of them.
pub(crate) fn keys_clause(index: &str, values: &[&str]) -> Mp {
    map(vec![
        ("k", s("v")),
        ("i", s(index)),
        ("q", strs(values)),
        ("and", Mp::Boolean(false)),
        ("r", Mp::Nil),
        ("not", Mp::Array(vec![])),
    ])
}

/// The clause `v` of every row but those with a value of `values` on
/// `index`. It keeps a row without a value when a row of the catalog has a
/// value of `values`. Else it gives only the rows with a value, as
/// ZCatalog does. So take `values` from rows of the same tid.
fn except_clause(index: &str, values: &[String]) -> Mp {
    map(vec![
        ("k", s("v")),
        ("i", s(index)),
        ("q", Mp::Array(vec![])),
        ("and", Mp::Boolean(false)),
        ("r", Mp::Nil),
        ("not", strs(values)),
    ])
}

/// The clause `p` of `paths` on `path`, any of them, at the depth `depth`.
fn path_clause(paths: &[&str], depth: i64) -> Mp {
    let paths = paths.iter().map(|path| Mp::Array(vec![s(path), Mp::Nil]));
    map(vec![
        ("k", s("p")),
        ("i", s(PATH)),
        ("q", Mp::Array(paths.collect())),
        ("lv", Mp::from(0)),
        ("and", Mp::Boolean(false)),
        ("d", Mp::from(depth)),
        ("nt", Mp::Boolean(false)),
        ("ns", Mp::from(0)),
        ("ip", Mp::Array(vec![])),
    ])
}

/// The text clause of `words` on `index`: the atom of its one word, or the
/// union of the atoms of its words.
fn text_clause(index: &str, words: &[String]) -> Mp {
    let atom = |w: &String| map(vec![("n", s("atom")), ("w", strs([w]))]);
    let node = match words {
        [one] => atom(one),
        _ => map(vec![
            ("n", s("or")),
            ("items", Mp::Array(words.iter().map(atom).collect())),
        ]),
    };
    map(vec![
        ("k", s("t")),
        ("i", s(index)),
        ("q", node),
        ("lg", Mp::Nil),
        ("cl", Mp::Array(vec![])),
        ("st", Mp::Array(vec![])),
        ("set", Mp::Nil),
    ])
}

/// The vector clause of the query text `query` or of the seed rid `seed`,
/// in the mode `mode`, with one passage of each rid.
fn vector_clause(query: Option<&str>, seed: Option<i32>, mode: Mode) -> Mp {
    map(vec![
        ("k", s("e")),
        ("i", Mp::Nil),
        ("q", query.map_or(Mp::Nil, s)),
        ("seed", seed.map_or(Mp::Nil, Mp::from)),
        ("m", s(mode.name())),
        ("n", Mp::Nil),
        ("ps", Mp::from(1)),
        ("c", Mp::Nil),
        ("st", Mp::Nil),
    ])
}

/// The JSON of a cell: a `DateTime` in ISO 8601 form in UTC, the text of a
/// `Message`, null for `Missing.Value`.
fn cell(value: &Mp) -> Value {
    match value {
        Mp::Nil => Value::Null,
        Mp::Boolean(b) => json!(b),
        Mp::Integer(n) => n
            .as_i64()
            .map(Value::from)
            .or_else(|| n.as_u64().map(Value::from))
            .unwrap_or(Value::Null),
        Mp::F32(f) => json!(f),
        Mp::F64(f) => json!(f),
        Mp::String(text) => text.as_str().map_or(Value::Null, |t| json!(t)),
        Mp::Array(items) => Value::Array(items.iter().map(cell).collect()),
        Mp::Map(items) => Value::Object(
            items
                .iter()
                .filter_map(|(k, v)| Some((k.as_str()?.to_owned(), cell(v))))
                .collect(),
        ),
        Mp::Ext(2, data) if data.len() >= 8 => {
            let micros = i64::from_be_bytes(data[..8].try_into().unwrap_or([0; 8]));
            json!(iso(micros))
        }
        Mp::Ext(3, data) => match rmpv::decode::read_value(&mut data.as_slice()) {
            Ok(Mp::Array(args)) => args.first().map_or(Value::Null, cell),
            _ => Value::Null,
        },
        _ => Value::Null,
    }
}

/// The ISO 8601 form of `micros` after the epoch, in UTC.
fn iso(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // The civil date of a count of days (H. Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rest / 3_600,
        rest % 3_600 / 60,
        rest % 60
    )
}

/// The value of `key` in the map `value`.
fn get<'a>(value: &'a Mp, key: &str) -> Option<&'a Mp> {
    value
        .as_map()?
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

fn s(text: &str) -> Mp {
    Mp::from(text)
}

fn strs<T: AsRef<str>>(items: impl IntoIterator<Item = T>) -> Mp {
    Mp::Array(items.into_iter().map(|t| s(t.as_ref())).collect())
}

fn map(items: Vec<(&str, Mp)>) -> Mp {
    Mp::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{CATALOG, Doc, FAILED, PAGE, PAGE_UID, Site, WAITING};

    /// Call the tool `tool` with `arguments` on `site` as `principal`.
    fn call(site: &Site, principal: &Principal, tool: &str, arguments: Value) -> Answer {
        let Value::Object(arguments) = arguments else {
            unreachable!("the arguments are an object")
        };
        let target = site.target();
        let call = Call {
            catalogs: site,
            target: &target,
            principal,
            tool,
        };
        call.run(&arguments)
    }

    /// The paths of the rows that `search` and `list_children` give on
    /// `site`, and the path or the error of `get_document`. `before` sets
    /// the site before each call.
    fn paths(site: &Site, before: impl Fn(&Site)) -> [Vec<String>; 3] {
        let who = Principal::anonymous();
        let listed = |tool: &str, arguments: Value, key: &str| {
            before(site);
            let found = call(site, &who, tool, arguments).result.unwrap();
            let rows = found[key].as_array().unwrap().iter();
            rows.map(|row| row["path"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        let searched = listed(SEARCH, json!({"query": "budget"}), "results");
        let children = listed(LIST_CHILDREN, json!({"path": "/"}), "children");
        before(site);
        let document = match call(site, &who, GET_DOCUMENT, json!({"path": PAGE})).result {
            Ok(found) => found["path"].as_str().unwrap().to_owned(),
            Err(text) => text,
        };
        [searched, children, vec![document]]
    }

    /// Give the row to the principal, and put the operation of its document
    /// in the namespace `name`.
    fn put(site: &Site, name: usize) {
        let mut state = site.state();
        state.restore();
        state.put(name);
        state.publish();
    }

    /// What `paths` gives when no tool gives the row of the document.
    fn no_row() -> [Vec<String>; 3] {
        [vec![], vec![], vec![format!("no document at {PAGE}")]]
    }

    #[test]
    fn a_row_whose_rights_go_during_the_scans_is_in_no_result() {
        let site = Site::new("rights-go");
        let row = || vec![PAGE.to_owned()];
        assert_eq!(paths(&site, |_| {}), [row(), row(), row()]);
        // The queue names the row: no tool gives it.
        put(&site, WAITING);
        assert_eq!(paths(&site, |_| {}), no_row());
        // The indexer commits after the call read the last published tid
        // and before its first scan.
        let given = paths(&Site::new("rights-go-commit"), |site| {
            put(site, WAITING);
            site.before_scans(|state, scan| {
                if scan == 0 {
                    state.index();
                    state.publish();
                }
            });
        });
        assert_eq!(given, no_row());
    }

    #[test]
    fn an_operation_that_moves_between_the_two_scans_hides_its_row() {
        let given = paths(&Site::new("moves"), |site| {
            put(site, FAILED);
            // The scan of the queue gave no key. The key goes there before
            // the scan of the failed operations.
            site.before_scans(|state, scan| {
                if scan == 1 {
                    state.queue_again();
                    state.publish();
                }
            });
        });
        assert_eq!(given, no_row());
    }

    #[test]
    fn an_operation_after_a_page_that_ends_early_hides_its_row() {
        for name in [WAITING, FAILED] {
            let given = paths(&Site::new(&format!("pages-{name}")), |site| {
                put(site, name);
                let mut state = site.state();
                state.put_before(name);
                state.publish();
            });
            assert_eq!(given, no_row(), "the namespace {name}");
        }
    }

    #[test]
    fn a_call_waits_for_the_publication_of_a_commit_that_it_sees() {
        let site = Site::new("publication");
        put(&site, WAITING);
        // The scans see the commit of the indexer at once. The server
        // publishes it during the third read of the queue.
        site.before_scans(|state, scan| match scan {
            0 => state.index(),
            4 => state.publish(),
            _ => {}
        });
        let who = Principal::anonymous();
        let found = call(&site, &who, SEARCH, json!({"query": "budget"}));
        let found = found.result.unwrap();
        assert_eq!(found["results"], json!([]));
        let state = site.state();
        assert_eq!(found["tid"], json!(state.last.repr()));
        assert_eq!(state.scans, 8);
    }

    #[test]
    fn a_queue_that_changes_during_each_read_fails_the_call() {
        let site = Site::new("busy");
        site.before_scans(|state, _| {
            state.put_other();
            state.publish();
        });
        let who = Principal::anonymous();
        let found = call(&site, &who, SEARCH, json!({"query": "budget"}));
        assert_eq!(found.result, Err(QUEUE_BEHIND.to_owned()));
        assert_eq!(found.denied, None);
        assert_eq!(site.state().scans, 2 * QUEUE_READS as usize);
    }

    #[test]
    fn a_call_as_of_an_older_tid_reads_the_queue_of_the_last_published_tid() {
        let site = Site::new("as-of");
        let who = Principal::parse("Anonymous", false, true).unwrap();
        let older = json!({"query": "budget", "as_of": site.serial.repr()});
        // A commit after the older tid wrote the queue. The queue does not
        // change during the call, so the call reads it once.
        {
            let mut state = site.state();
            state.put_other();
            state.publish();
        }
        let found = call(&site, &who, SEARCH, older.clone()).result.unwrap();
        assert_eq!(found["results"][0]["path"], json!(PAGE));
        assert_eq!(found["results"][0]["citation"]["uid"], json!(PAGE_UID));
        assert_eq!(
            found["results"][0]["citation"]["catalog"],
            json!(CATALOG.repr())
        );
        assert_eq!(site.state().scans, 2);
        // The rights go during the scans. The check at the last published
        // tid drops the row of the older tid.
        put(&site, WAITING);
        site.before_scans(|state, scan| {
            if scan == 0 {
                state.index();
                state.publish();
            }
        });
        let found = call(&site, &who, SEARCH, older).result.unwrap();
        assert_eq!(found["results"], json!([]));
    }

    /// A row at `path` with the rid `rid`. Its UID is its path.
    fn doc(path: &str, rid: i32, embedded: bool) -> Doc {
        Doc {
            path: path.to_owned(),
            uid: Some(path.to_owned()),
            rid,
            embedded,
        }
    }

    /// A site with a policy of the vectors and the rows `/box`,
    /// `/box/draft`, the document and `/memo`, in the order of each
    /// ranking. Only `/box/draft` has no vector.
    fn library(name: &str) -> Site {
        let site = Site::new(name);
        let mut state = site.state();
        state.policy = true;
        state.docs.insert(0, doc("/box", 1, true));
        state.docs.insert(1, doc("/box/draft", 2, false));
        state.docs.push(doc("/memo", 3, true));
        drop(state);
        site
    }

    /// Commit the operation of `path` in the queue of `site`.
    fn put_path(site: &Site, path: &str) {
        let mut state = site.state();
        state.put_path(path);
        state.publish();
    }

    /// The calls of the ranked tools: `search` in each mode, and `similar`
    /// to the document. Each one takes the arguments of `more` too.
    fn ranked_calls(more: &Value) -> Vec<(&'static str, Value)> {
        let mut calls = vec![(SIMILAR, json!({"path": PAGE}))];
        for mode in ["bm25", "vector", "hybrid"] {
            calls.push((SEARCH, json!({"query": "budget", "mode": mode})));
        }
        for (_, arguments) in &mut calls {
            let more = more.as_object().unwrap().clone();
            arguments.as_object_mut().unwrap().extend(more);
        }
        calls
    }

    /// The results of the ranked tools on `site` with the arguments of
    /// `more`, in the order of `ranked_calls`.
    fn ranked(site: &Site, more: &Value) -> Vec<Result<Value, String>> {
        let who = Principal::anonymous();
        ranked_calls(more)
            .into_iter()
            .map(|(tool, arguments)| call(site, &who, tool, arguments).result)
            .collect()
    }

    /// The `count`, the `pending` and the paths of each result of `ranked`.
    fn seen(site: &Site, more: &Value) -> Vec<(Value, Value, Vec<String>)> {
        ranked(site, more)
            .into_iter()
            .map(|found| {
                let found = found.unwrap();
                let results = found["results"].as_array().unwrap();
                let paths = results
                    .iter()
                    .map(|r| r["path"].as_str().unwrap().to_owned());
                (
                    found["count"].clone(),
                    found["pending"].clone(),
                    paths.collect(),
                )
            })
            .collect()
    }

    /// What `seen` gives for `similar`, `bm25`, `vector` and `hybrid`: the
    /// `count`, the `pending` and the paths. The mode `bm25` has no
    /// `pending`.
    fn expected(rows: [(u64, u64, &[&str]); 4]) -> Vec<(Value, Value, Vec<String>)> {
        rows.into_iter()
            .enumerate()
            .map(|(i, (count, pending, paths))| {
                let pending = if i == 1 { Value::Null } else { json!(pending) };
                let paths = paths.iter().map(|p| (*p).to_owned()).collect();
                (json!(count), pending, paths)
            })
            .collect()
    }

    #[test]
    fn a_queued_row_is_in_no_count_and_in_no_pending() {
        let site = library("queued-counts");
        let all = json!({});
        let one = json!({"filters": {"path": "/box/draft"}});
        let every: &[&str] = &["/box", "/box/draft", PAGE, "/memo"];
        let vectors: &[&str] = &["/box", PAGE, "/memo"];
        let near: &[&str] = &["/box", "/memo"];
        let draft: &[&str] = &["/box/draft"];
        assert_eq!(
            seen(&site, &all),
            expected([(2, 1, near), (4, 0, every), (3, 1, vectors), (4, 1, every)])
        );
        assert_eq!(
            seen(&site, &one),
            expected([(0, 1, &[]), (1, 0, draft), (0, 1, &[]), (1, 1, draft)])
        );
        put_path(&site, "/box/draft");
        assert_eq!(
            seen(&site, &all),
            expected([
                (2, 0, near),
                (3, 0, vectors),
                (3, 0, vectors),
                (3, 0, vectors)
            ])
        );
        assert_eq!(seen(&site, &one), expected([(0, 0, &[]); 4]));
    }

    #[test]
    fn a_queued_row_takes_no_place_of_a_page() {
        let site = library("queued-page");
        let first = json!({"k": 1});
        let folder: &[&str] = &["/box"];
        assert_eq!(
            seen(&site, &first),
            expected([
                (2, 1, folder),
                (4, 0, folder),
                (3, 1, folder),
                (4, 1, folder)
            ])
        );
        // The operation of the folder hides the row below it too.
        put_path(&site, "/box");
        let page: &[&str] = &[PAGE];
        assert_eq!(
            seen(&site, &first),
            expected([(1, 0, &["/memo"]), (2, 0, page), (2, 0, page), (2, 0, page)])
        );
    }

    #[test]
    fn a_queue_with_no_row_of_the_call_changes_no_reply() {
        let site = library("queue-apart");
        for (path, more) in [
            ("/other", json!({})),
            ("/box", json!({"filters": {"path": "/memo"}})),
        ] {
            put_path(&site, path);
            let with = ranked(&site, &more);
            site.state().restore();
            assert!(with.iter().all(Result::is_ok), "{path}: {with:?}");
            assert_eq!(with, ranked(&site, &more), "{path}");
        }
    }

    #[test]
    fn a_queued_row_without_a_uid_fails_the_call() {
        let site = library("no-uid");
        site.state().docs[0].uid = None;
        // A row without a UID stays while another row waits in the queue.
        put_path(&site, "/box/draft");
        for (_, _, paths) in seen(&site, &json!({})) {
            assert_eq!(paths[0], "/box");
        }
        put_path(&site, "/box");
        for found in ranked(&site, &json!({})) {
            assert_eq!(found, Err(QUEUE_BEHIND.to_owned()));
        }
    }

    #[test]
    fn more_queued_rows_than_a_plan_leaves_out_fail_the_call() {
        let site = library("many-rows");
        let below = i32::try_from(EXCLUDED_BOUND).unwrap() - 2;
        let more = (0..below).map(|n| doc(&format!("/box/{n}"), 10 + n, true));
        site.state().docs.extend(more);
        put_path(&site, "/box");
        // The folder, its draft and the rows of `more` are the bound.
        for (_, pending, paths) in seen(&site, &json!({})) {
            assert!(pending.is_null() || pending == json!(0), "{pending}");
            assert_eq!(paths.last().unwrap(), "/memo");
        }
        site.state().docs.push(doc("/box/last", 4, true));
        for found in ranked(&site, &json!({})) {
            assert_eq!(found, Err(QUEUE_BEHIND.to_owned()));
        }
    }

    #[test]
    fn a_date_reads_in_utc() {
        assert_eq!(iso(0), "1970-01-01T00:00:00Z");
        assert_eq!(
            iso(951_782_400_000_000 + 61_000_000),
            "2000-02-29T00:01:01Z"
        );
        assert_eq!(iso(-1_000_000), "1969-12-31T23:59:59Z");
    }

    #[test]
    fn the_words_of_a_query_are_in_lower_case_and_once() {
        assert_eq!(
            words("Budget, budget; Été 2024!"),
            ["budget", "été", "2024"]
        );
        assert!(words(" ,; ").is_empty());
    }

    #[test]
    fn a_path_is_at_or_below_an_operation_of_the_queue() {
        let at = At {
            catalog: Oid(1),
            latest: Tid(2),
            tid: Tid(2),
            queue: vec!["/site/box".to_owned()],
        };
        assert!(at.queued("/site/box"));
        assert!(at.queued("/site/box/note"));
        assert!(!at.queued("/site/boxes"));
        assert!(!at.queued("/site"));
    }

    #[test]
    fn a_path_splits_into_its_parent_and_its_id() {
        assert_eq!(split("/site/box/note"), Some(("/site/box", "note")));
        assert_eq!(split("/site"), Some(("/", "site")));
        assert_eq!(split("/"), None);
        assert_eq!(parent_of("/site/box"), "/site");
    }

    #[test]
    fn a_filter_outside_the_list_is_a_refusal() {
        let arguments = json!({"filters": {"allowedRolesAndUsers": ["Manager"]}});
        let Value::Object(arguments) = arguments else {
            unreachable!()
        };
        let args = Args::new(&arguments, &["filters"]).ok().unwrap();
        let fault = args.filters().err().unwrap();
        assert_eq!(fault.denied, Some(DENIED_FILTER));
        let arguments = json!({"filters": {"portal_type": ["Page", "News"], "path": "/site"}});
        let Value::Object(arguments) = arguments else {
            unreachable!()
        };
        let args = Args::new(&arguments, &["filters"]).ok().unwrap();
        assert_eq!(args.filters().ok().unwrap().len(), 2);
    }

    #[test]
    fn a_cell_reads_as_json() {
        let mut micros = 951_782_400_000_000i64.to_be_bytes().to_vec();
        micros.extend(b"\x00UTC");
        assert_eq!(cell(&Mp::Ext(2, micros)), json!("2000-02-29T00:00:00Z"));
        assert_eq!(cell(&Mp::Ext(1, vec![])), Value::Null);
        let mut message = Vec::new();
        rmpv::encode::write_value(&mut message, &strs(["Hello", "domain"])).unwrap();
        assert_eq!(cell(&Mp::Ext(3, message)), json!("Hello"));
        assert_eq!(cell(&strs(["a", "b"])), json!(["a", "b"]));
    }

    #[test]
    fn each_content_tool_has_its_schema() {
        let listed = tools(None);
        let names: Vec<&str> = listed.iter().map(|t| t.name.as_ref()).collect();
        assert_eq!(names, [SEARCH, GET_DOCUMENT, LIST_CHILDREN, SIMILAR]);
        for tool in &listed {
            assert!(
                !tool.input_schema["properties"]
                    .as_object()
                    .unwrap()
                    .contains_key("site")
            );
        }
        for tool in &tools(Some(true)) {
            let required = tool.input_schema["required"].as_array().unwrap();
            assert!(required.contains(&json!("site")), "{}", tool.name);
        }
    }
}
