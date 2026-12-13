//! The content tools of a session: `search`, `answer_lookup` and
//! `answer_store`. A prototype: it serves the text side of `search` only.
//!
//! The tools run as a principal: a set of tokens of `allowedRolesAndUsers`
//! that the operator gives. Each plan that a tool sends holds the security
//! clause of the principal, and the clause of `effectiveRange` unless the
//! principal sees inactive content. The mirror runs these clauses before
//! the text clause, so the text index ranks only the rows that the
//! principal may see. A tool reads a text, a path or a title only of a row
//! of such a reply.
//!
//! The tools read the catalog through [`Catalog`], which the process that
//! holds the mirrors implements. A path leads to an oid through Loupe's
//! resolution of a path, on the target of the session.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use rmcp::model::JsonObject;
use rmpv::Value as Mp;
use serde_json::{Map, Value, json};
use zoe_core::{Oid, Tid};
use zoe_loupe::{oid_repr, parse_oid, parse_tid, tid_repr};

use crate::answers::{Answers, Cited};
use crate::target::Target;

/// The text index of the passages.
pub const TEXT_INDEX: &str = "SearchableText";

/// The index of the tokens of a principal.
const SECURITY: &str = "allowedRolesAndUsers";

/// The index of the dates of effect and of expiry.
const EFFECTIVE: &str = "effectiveRange";

/// The index of the UIDs, which finds a cited row again.
const UID: &str = "UID";

/// The columns of a result, in the order of the schema of the catalog.
const COLUMNS: [&str; 4] = ["Title", "portal_type", "UID", "modified"];

/// The most results of a search.
const MAX_K: usize = 50;

/// The results of a search without `k`.
const DEFAULT_K: usize = 10;

/// The most characters of a passage.
const PASSAGE: usize = 1_000;

/// The most citations of an answer.
const MAX_CITATIONS: usize = 32;

/// The most bytes of an answer and of a question.
const MAX_ANSWER: usize = 64 * 1024;
const MAX_QUESTION: usize = 4 * 1024;

/// The filters that `search` takes, and the index of each.
const FILTERS: [&str; 5] = ["portal_type", "path", "review_state", "Subject", "Language"];

/// The principal of the content tools: the tokens of `allowedRolesAndUsers`
/// that it holds, sorted and each once, and whether it sees inactive
/// content.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Principal {
    tokens: Vec<String>,
    inactive: bool,
}

impl Principal {
    /// The anonymous user of Plone: the token `Anonymous`, and no inactive
    /// content.
    pub fn anonymous() -> Self {
        Self {
            tokens: vec!["Anonymous".to_owned()],
            inactive: false,
        }
    }

    /// Return the principal of the tokens of `text`, separated by commas.
    /// With `inactive`, it sees inactive content. Fail on an empty list,
    /// an empty token, a token of more than 256 bytes and a control
    /// character.
    pub fn parse(text: &str, inactive: bool) -> Result<Self, String> {
        let mut tokens = BTreeSet::new();
        for token in text.split(',').map(str::trim) {
            if token.is_empty() {
                return Err("a principal has an empty token".to_owned());
            }
            if token.len() > 256 || token.chars().any(char::is_control) {
                return Err(format!("a token of a principal is not valid: {token:?}"));
            }
            tokens.insert(token.to_owned());
        }
        Ok(Self {
            tokens: tokens.into_iter().collect(),
            inactive,
        })
    }

    /// The tokens, sorted.
    pub fn tokens(&self) -> &[String] {
        &self.tokens
    }

    /// Tell if the principal sees inactive content.
    pub fn sees_inactive(&self) -> bool {
        self.inactive
    }
}

/// The catalog of a store, for the content tools. The process that holds
/// the mirrors implements it.
pub trait Catalog: Send + Sync + 'static {
    /// Return the last published tid.
    fn published(&self) -> Tid;

    /// Tell if the store has a registered catalog whose mirrors run. It
    /// reads no store.
    fn registered(&self) -> bool;

    /// Return the oid of the `Catalog` object of the content tools: the
    /// one registered catalog of the store, or `None`.
    fn catalog(&self) -> Result<Option<Oid>, String>;

    /// Answer `plan`, in the form of ADR 0059, section 8, on the catalog
    /// `catalog` as of the snapshot that ends before `before`. Return the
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
}

/// The content of a storage: its catalog, and the answer cache of the
/// sessions with a principal.
#[derive(Clone)]
pub(crate) struct Content {
    pub(crate) catalog: Arc<dyn Catalog>,
    pub(crate) answers: Option<Arc<Answers>>,
}

/// The names of the content tools.
pub(crate) const SEARCH: &str = "search";
pub(crate) const LOOKUP: &str = "answer_lookup";
pub(crate) const STORE: &str = "answer_store";

/// Tell if `name` is a content tool.
pub(crate) fn is_content_tool(name: &str) -> bool {
    matches!(name, SEARCH | LOOKUP | STORE)
}

/// Return the content tools as `tools/list` gives them: `search`, and the
/// two tools of the answer cache when `answers` is true.
pub(crate) fn tools(answers: bool) -> Vec<rmcp::model::Tool> {
    let mut tools = vec![rmcp::model::Tool::new(
        SEARCH,
        "Search the content of the site as the principal of the session. Each result has \
         the path, the title, the portal type and a citation: the path, the UID, the oid \
         and its serial, the tid of the search, the rid and a passage with its offsets in \
         the live text. Only rows that the principal may see take part in the ranking.",
        schema(json!({
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "The words to search."},
                "mode": {"type": "string", "enum": ["bm25", "vector", "hybrid"],
                         "description": "The ranking. Only bm25 is built."},
                "filters": {"type": "object", "description":
                    "Clauses on portal_type, path (a subtree), review_state, Subject, Language.",
                    "additionalProperties": false,
                    "properties": {
                        "portal_type": {"type": ["string", "array"]},
                        "path": {"type": "string"},
                        "review_state": {"type": ["string", "array"]},
                        "Subject": {"type": ["string", "array"]},
                        "Language": {"type": ["string", "array"]}
                    }},
                "as_of": {"type": "string", "description": "A tid in ZODB form."},
                "k": {"type": "integer", "minimum": 1, "maximum": MAX_K}
            },
            "required": ["query"],
            "additionalProperties": false
        })),
    )];
    if answers {
        let citation = json!({
            "type": "object",
            "properties": {
                "path": {"type": "string"}, "uid": {"type": "string"},
                "oid": {"type": "string"}, "serial": {"type": "string"},
                "rid": {"type": "integer"}, "start": {"type": "integer"},
                "end": {"type": "integer"}
            },
            "required": ["path", "uid", "oid", "serial", "rid", "start", "end"]
        });
        tools.push(rmcp::model::Tool::new(
            LOOKUP,
            "Find a cached answer to a question near this one, for the tokens of the \
             principal of the session. A hit gives the answer, its tid and its citations; \
             each cited object has the cited serial, and the principal sees each cited row, \
             at the last published tid.",
            schema(json!({
                "type": "object",
                "properties": {"question": {"type": "string"}},
                "required": ["question"],
                "additionalProperties": false
            })),
        ));
        tools.push(rmcp::model::Tool::new(
            STORE,
            "Keep an answer to a question, with the citations of search that it rests on, \
             for the principals with the tokens of this session. Each citation must hold at \
             the last published tid.",
            schema(json!({
                "type": "object",
                "properties": {
                    "question": {"type": "string"},
                    "answer": {"type": "string"},
                    "citations": {"type": "array", "items": citation,
                                  "minItems": 1, "maxItems": MAX_CITATIONS}
                },
                "required": ["question", "answer", "citations"],
                "additionalProperties": false
            })),
        ));
    }
    tools
}

/// Return the JSON object of `value`.
fn schema(value: Value) -> Arc<JsonObject> {
    match value {
        Value::Object(map) => Arc::new(map),
        _ => unreachable!("a schema is an object"),
    }
}

/// What a content tool reads: the catalog, the target, the principal and
/// the answer cache.
pub(crate) struct Call<'a> {
    pub(crate) content: &'a Content,
    pub(crate) target: &'a Target,
    pub(crate) principal: &'a Principal,
}

impl Call<'_> {
    /// Run the content tool `name` with `arguments`.
    pub(crate) fn run(&self, name: &str, arguments: &JsonObject) -> Result<Value, String> {
        match name {
            SEARCH => self.search(arguments),
            LOOKUP => self.lookup(arguments),
            STORE => self.store(arguments),
            other => Err(format!("unknown content tool {other}")),
        }
    }

    /// Return the oid of the catalog of the content tools.
    fn catalog(&self) -> Result<Oid, String> {
        self.content
            .catalog
            .catalog()?
            .ok_or_else(|| "the store has no registered catalog".to_owned())
    }

    /// The tool `search`.
    fn search(&self, args: &JsonObject) -> Result<Value, String> {
        let query = string(args, "query")?.ok_or("give query")?;
        match string(args, "mode")?.as_deref() {
            None | Some("bm25") => {}
            Some("vector" | "hybrid") => {
                return Err("the vector clause of catalog_query is not built".to_owned());
            }
            Some(other) => return Err(format!("unknown mode {other}")),
        }
        let k = match args.get("k") {
            None => DEFAULT_K,
            Some(Value::Number(n)) => match n.as_u64() {
                Some(k @ 1..) if (k as usize) <= MAX_K => k as usize,
                _ => return Err(format!("k is from 1 to {MAX_K}")),
            },
            Some(_) => return Err("k is an integer".to_owned()),
        };
        let words = words(&query);
        if words.is_empty() {
            return Err("the query holds no word".to_owned());
        }
        let published = self.content.catalog.published();
        let tid = match string(args, "as_of")? {
            Some(text) => {
                let tid = parse_tid(&text).map_err(|e| e.to_string())?;
                if tid > published {
                    return Err(format!("as_of {text} is after the last published tid"));
                }
                tid
            }
            None => published,
        };
        let catalog = self.catalog()?;
        let mut clauses = self.security();
        clauses.extend(filters(args)?);
        clauses.push(text_clause(&words));
        let plan = plan(clauses, k);
        let reply = self.content.catalog.query(catalog, next(tid), plan)?;
        let hits = Hits::of(&reply)?;
        // A search as of an older tid also needs the rights of now: a row
        // that the principal no longer sees leaves the result.
        let now = if tid < published {
            let uids: Vec<String> = hits.rows.iter().filter_map(|row| row.uid.clone()).collect();
            Some(self.visible(catalog, published, &uids)?)
        } else {
            None
        };
        let mut results = Vec::new();
        for row in &hits.rows {
            if let Some(now) = &now
                && !row
                    .uid
                    .as_ref()
                    .is_some_and(|uid| now.contains(&(uid.clone(), row.path.clone(), row.rid)))
            {
                continue;
            }
            results.push(self.result(catalog, tid, row)?);
        }
        // The count of an older tid holds rows that the principal no
        // longer sees, so the result gives none.
        let count = now.is_none().then_some(hits.count);
        Ok(json!({
            "tid": tid_repr(tid),
            "mode": "bm25",
            "count": count,
            "results": results,
        }))
    }

    /// Return the result of the row `row` of a search at `tid`, with its
    /// citation.
    fn result(&self, catalog: Oid, tid: Tid, row: &Row) -> Result<Value, String> {
        let text = self
            .content
            .catalog
            .text(catalog, TEXT_INDEX, row.rid, next(tid))?
            .unwrap_or_default();
        let end = text
            .char_indices()
            .nth(PASSAGE)
            .map_or(text.len(), |(at, _)| at);
        let object = self
            .target
            .read(|source| source.as_of(tid).resolve(&row.path))
            .ok();
        Ok(json!({
            "path": row.path,
            "title": row.title,
            "portal_type": row.portal_type,
            "modified": row.modified,
            "score": row.score,
            "citation": {
                "path": row.path,
                "uid": row.uid,
                "oid": object.as_ref().map(|o| oid_repr(o.oid)),
                "serial": object.as_ref().map(|o| tid_repr(o.serial)),
                "tid": tid_repr(tid),
                "catalog": oid_repr(catalog),
                "index": TEXT_INDEX,
                "rid": row.rid,
                "start": 0,
                "end": end,
                "passage": &text[..end],
            },
        }))
    }

    /// The security clause of the principal, and the clause of
    /// `effectiveRange` unless it sees inactive content.
    fn security(&self) -> Vec<Mp> {
        let mut clauses = vec![map(vec![
            ("k", s("v")),
            ("i", s(SECURITY)),
            ("q", strs(self.principal.tokens())),
            ("and", Mp::Boolean(false)),
            ("r", Mp::Nil),
            ("not", Mp::Array(vec![])),
        ])];
        if !self.principal.sees_inactive() {
            clauses.push(map(vec![
                ("k", s("d")),
                ("i", s(EFFECTIVE)),
                ("t", Mp::from(now_minutes())),
            ]));
        }
        clauses
    }

    /// Return the UID, the path and the rid of each row of `uids` that the
    /// principal sees at `tid`.
    fn visible(
        &self,
        catalog: Oid,
        tid: Tid,
        uids: &[String],
    ) -> Result<BTreeSet<(String, String, i32)>, String> {
        if uids.is_empty() {
            return Ok(BTreeSet::new());
        }
        let mut clauses = self.security();
        clauses.push(map(vec![
            ("k", s("v")),
            ("i", s(UID)),
            ("q", strs(uids)),
            ("and", Mp::Boolean(false)),
            ("r", Mp::Nil),
            ("not", Mp::Array(vec![])),
        ]));
        let reply = self
            .content
            .catalog
            .query(catalog, next(tid), plan(clauses, uids.len()))?;
        let hits = Hits::of(&reply)?;
        Ok(hits
            .rows
            .into_iter()
            .filter_map(|row| row.uid.map(|uid| (uid, row.path, row.rid)))
            .collect())
    }

    /// Check the citations of `cited` at the last published tid: the
    /// principal sees each cited row with its UID, its path and its rid,
    /// each oid has the cited serial, and each passage is the same slice
    /// of the live text. Return the tid, or the number of the first
    /// citation that does not hold. The check of the rows comes first, so
    /// no read of a row that the principal does not see takes place.
    fn check(&self, cited: &[Cited]) -> Result<Tid, usize> {
        let tid = self.content.catalog.published();
        let catalog = self.catalog().map_err(|_| 0usize)?;
        let uids: Vec<String> = cited.iter().map(|c| c.uid.clone()).collect();
        let visible = self.visible(catalog, tid, &uids).map_err(|_| 0usize)?;
        for (n, c) in cited.iter().enumerate() {
            if !visible.contains(&(c.uid.clone(), c.path.clone(), c.rid)) {
                return Err(n);
            }
        }
        for (n, c) in cited.iter().enumerate() {
            let serial = self
                .target
                .read(|source| source.load_before(c.oid, next(tid)))
                .ok()
                .flatten()
                .map(|(_, serial)| serial);
            if serial != Some(c.serial) {
                return Err(n);
            }
            let text = self
                .content
                .catalog
                .text(catalog, TEXT_INDEX, c.rid, next(tid))
                .ok()
                .flatten()
                .unwrap_or_default();
            if text.get(c.start..c.end) != Some(c.text.as_str()) {
                return Err(n);
            }
        }
        Ok(tid)
    }

    /// The tool `answer_lookup`.
    fn lookup(&self, args: &JsonObject) -> Result<Value, String> {
        let answers = self.answers()?;
        let question = question(args)?;
        let Some(found) = answers.lookup(self.principal, &question) else {
            answers.counts.miss();
            return Ok(json!({"hit": false}));
        };
        match self.check(&found.citations) {
            Ok(tid) => {
                answers.counts.hit();
                Ok(json!({
                    "hit": true,
                    "answer": found.answer,
                    "question": found.question,
                    "similarity": found.similarity,
                    "stored_at": tid_repr(found.tid),
                    "tid": tid_repr(tid),
                    "citations": found.citations.iter().map(Cited::json).collect::<Vec<_>>(),
                }))
            }
            // A stale entry is a miss for the agent: the reply does not
            // tell which citation no longer holds.
            Err(_) => {
                answers.counts.stale();
                answers.remove(found.id);
                Ok(json!({"hit": false}))
            }
        }
    }

    /// The tool `answer_store`.
    fn store(&self, args: &JsonObject) -> Result<Value, String> {
        let answers = self.answers()?;
        let question = question(args)?;
        let answer = string(args, "answer")?.ok_or("give answer")?;
        if answer.len() > MAX_ANSWER {
            return Err(format!("an answer holds at most {MAX_ANSWER} bytes"));
        }
        let Some(Value::Array(items)) = args.get("citations") else {
            return Err("give citations, an array".to_owned());
        };
        if items.is_empty() || items.len() > MAX_CITATIONS {
            return Err(format!("an answer has 1 to {MAX_CITATIONS} citations"));
        }
        let catalog = self.catalog()?;
        let tid = self.content.catalog.published();
        let mut cited = Vec::new();
        for item in items {
            let Value::Object(item) = item else {
                return Err("a citation is an object".to_owned());
            };
            let oid = parse_oid(&string(item, "oid")?.ok_or("a citation has an oid")?)
                .map_err(|e| e.to_string())?;
            let serial = parse_tid(&string(item, "serial")?.ok_or("a citation has a serial")?)
                .map_err(|e| e.to_string())?;
            let rid = i32::try_from(integer(item, "rid")?).map_err(|_| "rid is an i32")?;
            cited.push(Cited {
                path: string(item, "path")?.ok_or("a citation has a path")?,
                uid: string(item, "uid")?.ok_or("a citation has a uid")?,
                oid,
                serial,
                rid,
                start: usize::try_from(integer(item, "start")?).map_err(|_| "a bad start")?,
                end: usize::try_from(integer(item, "end")?).map_err(|_| "a bad end")?,
                text: String::new(),
            });
        }
        // Each refusal has one text, whatever the cause, so a refusal
        // tells nothing of a row or an object that the principal does not
        // see.
        let refuse = |n: usize| {
            answers.counts.refused();
            format!("citation {n} does not hold at {}", tid_repr(tid))
        };
        let uids: Vec<String> = cited.iter().map(|c| c.uid.clone()).collect();
        let visible = self.visible(catalog, tid, &uids)?;
        for (n, c) in cited.iter().enumerate() {
            if !visible.contains(&(c.uid.clone(), c.path.clone(), c.rid)) {
                return Err(refuse(n));
            }
        }
        // Only now, for rows that the principal sees: the path leads to
        // the cited oid, and the offsets give the passage.
        for (n, c) in cited.iter_mut().enumerate() {
            let object = self
                .target
                .read(|source| source.as_of(tid).resolve(&c.path))
                .map_err(|_| refuse(n))?;
            if object.oid != c.oid {
                return Err(refuse(n));
            }
            let text = self
                .content
                .catalog
                .text(catalog, TEXT_INDEX, c.rid, next(tid))?
                .unwrap_or_default();
            let passage = text
                .get(c.start..c.end)
                .filter(|_| c.start < c.end)
                .ok_or_else(|| refuse(n))?;
            c.text = passage.to_owned();
        }
        let tid = self.check(&cited).map_err(refuse)?;
        answers.store(self.principal, &question, answer, tid, cited);
        Ok(json!({"stored": true, "tid": tid_repr(tid)}))
    }

    /// Return the answer cache, or the error of a session without one.
    fn answers(&self) -> Result<&Answers, String> {
        self.content
            .answers
            .as_deref()
            .ok_or_else(|| "this session has no answer cache".to_owned())
    }
}

/// Return the question of `args`.
fn question(args: &JsonObject) -> Result<String, String> {
    let question = string(args, "question")?.ok_or("give question")?;
    if question.trim().is_empty() || question.len() > MAX_QUESTION {
        return Err(format!("a question holds 1 to {MAX_QUESTION} bytes"));
    }
    Ok(question)
}

/// The tid after `tid`: the exclusive tid of a read as of `tid`.
fn next(tid: Tid) -> Tid {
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
/// at most 32.
fn words(query: &str) -> Vec<String> {
    query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .take(32)
        .collect()
}

/// The text clause of `words`: an atom, or the union of the atoms.
fn text_clause(words: &[String]) -> Mp {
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
        ("i", s(TEXT_INDEX)),
        ("q", node),
        ("lg", Mp::Nil),
        ("cl", Mp::Array(vec![])),
        ("st", Mp::Array(vec![])),
        ("set", Mp::Nil),
    ])
}

/// The clauses of the filters of `args`.
fn filters(args: &JsonObject) -> Result<Vec<Mp>, String> {
    let Some(filters) = args.get("filters") else {
        return Ok(vec![]);
    };
    let Value::Object(filters) = filters else {
        return Err("filters is an object".to_owned());
    };
    let mut clauses = Vec::new();
    for (key, value) in filters {
        if !FILTERS.contains(&key.as_str()) {
            return Err(format!("unknown filter {key}; the filters are {FILTERS:?}"));
        }
        if key == "path" {
            let Value::String(path) = value else {
                return Err("the filter path is a string".to_owned());
            };
            clauses.push(map(vec![
                ("k", s("p")),
                ("i", s("path")),
                ("q", Mp::Array(vec![Mp::Array(vec![s(path), Mp::Nil])])),
                ("d", Mp::from(-1)),
                ("and", Mp::Boolean(false)),
            ]));
            continue;
        }
        let values: Vec<String> = match value {
            Value::String(one) => vec![one.clone()],
            Value::Array(items) => items
                .iter()
                .map(|item| item.as_str().map(str::to_owned))
                .collect::<Option<_>>()
                .ok_or_else(|| format!("the filter {key} holds strings"))?,
            _ => return Err(format!("the filter {key} is a string or an array")),
        };
        clauses.push(map(vec![
            ("k", s("v")),
            ("i", s(key)),
            ("q", strs(&values)),
            ("and", Mp::Boolean(false)),
            ("r", Mp::Nil),
            ("not", Mp::Array(vec![])),
        ]));
    }
    Ok(clauses)
}

/// A plan of `clauses`, with no sort, the first `k` rows and the columns.
fn plan(clauses: Vec<Mp>, k: usize) -> Mp {
    map(vec![
        ("c", Mp::Array(clauses)),
        ("s", Mp::Array(vec![])),
        ("l", Mp::Nil),
        ("bs", Mp::from(0)),
        ("bz", Mp::from(k)),
        ("cols", strs(COLUMNS)),
        ("rn", Mp::from(k)),
    ])
}

/// A row of a reply.
struct Row {
    rid: i32,
    score: Option<i32>,
    path: String,
    title: Value,
    portal_type: Value,
    uid: Option<String>,
    modified: Value,
}

/// The rows of a reply, and the count of all its hits.
struct Hits {
    count: i64,
    rows: Vec<Row>,
}

impl Hits {
    /// Read the reply `reply`. A reply with a reason is an error.
    fn of(reply: &Mp) -> Result<Self, String> {
        for key in ["f", "e"] {
            if let Some(reason) = get(reply, key) {
                let why = get(reply, "why").and_then(Mp::as_str).unwrap_or("");
                return Err(format!(
                    "the catalog did not answer: {} {why}",
                    reason.as_str().unwrap_or("")
                ));
            }
        }
        let rids = ints(get(reply, "r"));
        let scores = ints(get(reply, "sc"));
        let count = get(reply, "a").and_then(Mp::as_i64).unwrap_or(0);
        let paths = get(reply, "paths").and_then(Mp::as_array);
        let rows = get(reply, "rows").and_then(Mp::as_array);
        let mut out = Vec::new();
        for (n, rid) in rids.into_iter().enumerate() {
            let Some(path) = paths
                .and_then(|p| p.get(n))
                .and_then(Mp::as_str)
                .map(str::to_owned)
            else {
                break;
            };
            let cells = rows.and_then(|r| r.get(n)).and_then(Mp::as_array);
            let cell = |i: usize| cells.and_then(|c| c.get(i)).map_or(Value::Null, cell);
            out.push(Row {
                rid,
                score: scores.get(n).copied(),
                path,
                title: cell(0),
                portal_type: cell(1),
                uid: cell(2).as_str().map(str::to_owned),
                modified: cell(3),
            });
        }
        Ok(Self { count, rows: out })
    }
}

/// The JSON of a cell: a `DateTime` in ISO 8601 form, in UTC.
fn cell(value: &Mp) -> Value {
    match value {
        Mp::String(text) => text.as_str().map_or(Value::Null, |t| json!(t)),
        Mp::Integer(n) => n.as_i64().map_or(Value::Null, |n| json!(n)),
        Mp::F64(f) => json!(f),
        Mp::F32(f) => json!(f),
        Mp::Boolean(b) => json!(b),
        Mp::Ext(2, data) if data.len() >= 8 => {
            let micros = i64::from_be_bytes(data[..8].try_into().unwrap_or([0; 8]));
            json!(iso(micros))
        }
        Mp::Array(items) => Value::Array(items.iter().map(cell).collect()),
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

/// The signed 32-bit big-endian ints of a bin.
fn ints(value: Option<&Mp>) -> Vec<i32> {
    match value {
        Some(Mp::Binary(bytes)) => bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| i32::from_be_bytes(*c))
            .collect(),
        _ => vec![],
    }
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

/// The string `key` of `args`, or `None`.
fn string(args: &Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(format!("{key} is a string")),
    }
}

/// The integer `key` of `args`.
fn integer(args: &Map<String, Value>, key: &str) -> Result<i64, String> {
    args.get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| format!("{key} is an integer"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_principal_keeps_its_tokens_sorted_and_once() {
        let p = Principal::parse("user:a, Member,Anonymous,Member", false).unwrap();
        assert_eq!(p.tokens(), ["Anonymous", "Member", "user:a"]);
        assert!(Principal::parse("a,,b", false).is_err());
        assert!(Principal::parse("a\nb", false).is_err());
    }

    #[test]
    fn a_date_reads_in_utc() {
        assert_eq!(iso(0), "1970-01-01T00:00:00Z");
        assert_eq!(
            iso(951_782_400_000_000 + 61_000_000),
            "2000-02-29T00:01:01Z"
        );
    }
}
