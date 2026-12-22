//! The answer cache (ADR 0074, sections 11 and 12): the tools
//! `answer_lookup` and `answer_store`, and the follower that drops the
//! entries whose cited objects a commit wrote.
//!
//! A cache lives in the memory of `zoe serve`, one for each storage of a
//! listener with a principal. A restart empties it. An entry holds the
//! principal, the catalog, the model of the embedding, the embedding of the
//! question, the question, the answer, the tid at which its citations held,
//! and its citations with their passage texts. Without a provider of the
//! model, the words of the question take the place of its embedding. The
//! bytes of the entries stay within the bound: past it, the entries used
//! least recently go.
//!
//! A lookup takes the nearest entry of the same principal, catalog and
//! model whose cosine reaches `THRESHOLD`, and checks it at the last
//! published tid L: the principal sees each cited row with its UID, path
//! and rid (one plan); each cited oid has the cited serial; each cited
//! passage is the same slice of the live text. The check of the rows comes
//! first, so a lookup reads no object and no text of a row that the
//! principal does not see. A check that fails removes the entry. A check
//! that cannot run, or a cited path in the indexing queue, gives a miss and
//! keeps the entry.
//!
//! A store checks each citation at L before it keeps the entry: the
//! catalog of the session, an index of the policy, the row as the
//! principal sees it, the oid at the path, the serial, and offsets that
//! give a passage of the cut, whose text the entry keeps. A refusal has one
//! text whatever its cause. A store keeps the nearest entry of the same key
//! when that entry still holds, and replaces it only when its checks fail.
//!
//! The follower reads the oids of the commits since its last read when
//! the cache holds an entry, and drops each entry that cites one of them.
//! It also drops the entries of a catalog whose first model changed. It
//! keeps dead entries out of the bound. The checks of a lookup give the
//! rule, so a lag of the follower never gives a stale hit.
//!
//! No log line and no metric label holds a token, a path, a question or an
//! answer.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rmcp::model::{JsonObject, Tool, ToolAnnotations};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use zoe_core::{Oid, Tid, ZoeError};
use zoe_vectors::chunk;
use zoe_vectors::policy::{self, Cut, Policy};
use zoe_vectors::provider::{cosine, normalise};

use crate::Observer;
use crate::content::{
    Answer, Args, At, CATALOG_FAILED, Call, Catalogs, Fault, MAX_QUERY, Plan, QUEUE_BEHIND, TEXT,
    UID, keys_clause, next,
};
use crate::gate::{Gate, Refused};
use crate::principal::Principal;
use crate::target::Target;

/// The lowest cosine of the question of a lookup and the question of an
/// entry for a hit.
pub const THRESHOLD: f32 = 0.91;

/// The names of the tools of the cache.
pub(crate) const LOOKUP: &str = "answer_lookup";
pub(crate) const STORE: &str = "answer_store";

/// Tell if `name` is a tool of the cache.
pub(crate) fn is_answer_tool(name: &str) -> bool {
    matches!(name, LOOKUP | STORE)
}

/// The outcomes of `zoe_mcp_answers_total`.
const HIT: &str = "hit";
const MISS: &str = "miss";
const STALE: &str = "stale";
const UNAVAILABLE: &str = "unavailable";
const STORED: &str = "stored";
const KEPT: &str = "kept";
const REFUSED: &str = "refused";

/// The reason of `zoe_mcp_denied_total` of a citation that a store refuses.
const DENIED_CITATION: &str = "citation";

/// The most bytes of an answer.
const MAX_ANSWER: usize = 64 * 1024;

/// The most citations of an answer.
const MAX_CITATIONS: usize = 32;

/// The most bytes of an entry.
const MAX_ENTRY: usize = 256 * 1024;

/// The most transactions of one read of the follower.
const WRITTEN: usize = 10_000;

/// The bytes that an entry and a citation count besides their texts.
const ENTRY_BYTES: usize = 256;
const CITATION_BYTES: usize = 96;

/// The index of the portal type in the columns of the check of the rows.
const PORTAL_TYPE: &str = "portal_type";

/// The texts of the errors of the tools.
const PROVIDER_FAILED: &str = "the embedding provider did not answer";
const TOO_LARGE: &str = "the answer and its citations hold more than 256 KiB";

/// Return the tools of the cache as `tools/list` gives them, with the
/// argument `site` when `site` is `Some`: required when it is `Some(true)`.
pub(crate) fn tools(site: Option<bool>) -> Vec<Tool> {
    let question = json!({
        "type": "string",
        "description": "The question of the agent: 1 to 4,096 bytes."
    });
    let mut lookup = Tool::new(
        LOOKUP,
        "Look up an answer that an agent of this server stored to a question near this one. \
         A hit gives the answer, the stored question, the similarity, the tid of the store, \
         the last published tid and the citations, each checked at that tid: the principal \
         still sees each cited row, each cited object is unchanged, and each cited passage is \
         the same. Any other outcome gives hit false.",
        Arc::new(schema(json!({
            "type": "object",
            "properties": {"question": question},
            "required": ["question"],
            "additionalProperties": false
        }))),
    );
    lookup.annotations = Some(ToolAnnotations::new().read_only(true).open_world(false));
    let mut store = Tool::new(
        STORE,
        "Store an answer to a question with its citations, for later lookups by the agents of \
         this server. Each citation is a citation of search or get_document; the server checks \
         each one at the last published tid and keeps the passage text that it reads. When an \
         entry for a near question still holds, the server keeps it and gives stored false. The \
         cache lives in the memory of the server: nothing goes to the store.",
        Arc::new(schema(json!({
            "type": "object",
            "properties": {
                "question": question,
                "answer": {
                    "type": "string",
                    "description": "The answer: at most 65,536 bytes."
                },
                "citations": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": MAX_CITATIONS,
                    "description": "1 to 32 citations of search or get_document, as they gave them.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "path": {"type": "string"},
                            "uid": {"type": "string"},
                            "oid": {"type": "string"},
                            "serial": {"type": "string"},
                            "tid": {"type": "string"},
                            "catalog": {"type": "string"},
                            "index": {"type": "string"},
                            "rid": {"type": "integer"},
                            "start": {"type": "integer"},
                            "end": {"type": "integer"},
                            "passage": {"type": "string"}
                        },
                        "required": [
                            "path", "uid", "oid", "serial", "catalog", "index", "rid", "start", "end"
                        ]
                    }
                }
            },
            "required": ["question", "answer", "citations"],
            "additionalProperties": false
        }))),
    );
    store.annotations = Some(
        ToolAnnotations::new()
            .read_only(false)
            .destructive(false)
            .open_world(false),
    );
    let mut tools = vec![lookup, store];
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

/// Return the JSON object `value`.
fn schema(value: Value) -> JsonObject {
    match value {
        Value::Object(object) => object,
        _ => unreachable!("a schema is an object"),
    }
}

/// What a lookup compares: the principal, the catalog and the model of
/// the embedding, or none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Key {
    pub(crate) principal: Principal,
    pub(crate) catalog: Oid,
    pub(crate) model: Option<String>,
}

/// The question of an entry or of a lookup: its embedding, or its words
/// without a provider.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Probe {
    /// The unit vector of the question.
    Vector(Vec<f32>),
    /// The words of the question in lower case, in their order, repeats
    /// kept, joined by one space.
    Words(String),
}

impl Probe {
    /// The similarity of two questions: their cosine, or 1 for the same
    /// words. `None` when they do not compare.
    fn similarity(&self, other: &Probe) -> Option<f32> {
        match (self, other) {
            (Probe::Vector(a), Probe::Vector(b)) if a.len() == b.len() => Some(cosine(a, b)),
            (Probe::Words(a), Probe::Words(b)) if a == b => Some(1.0),
            _ => None,
        }
    }

    /// The bytes of the probe.
    fn bytes(&self) -> usize {
        match self {
            Probe::Vector(v) => 4 * v.len(),
            Probe::Words(words) => words.len(),
        }
    }
}

/// Return the words of `question` in lower case, in their order, repeats
/// kept, joined by one space.
fn words_of(question: &str) -> String {
    let words: Vec<String> = question
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect();
    words.join(" ")
}

/// A citation of an entry: the row, the record and the passage.
#[derive(Clone, Debug)]
pub(crate) struct Cited {
    pub(crate) path: String,
    pub(crate) uid: String,
    pub(crate) oid: Oid,
    pub(crate) serial: Tid,
    pub(crate) catalog: Oid,
    pub(crate) index: String,
    pub(crate) rid: i32,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) passage: String,
}

impl Cited {
    /// Read a citation of `search` or `get_document`. Its `tid` and
    /// `passage` do not count: the store reads the passage itself.
    fn parse(item: &Value) -> Option<Cited> {
        let text = |key: &str| item.get(key)?.as_str();
        let size = |key: &str| usize::try_from(item.get(key)?.as_u64()?).ok();
        Some(Cited {
            path: text("path")?.to_owned(),
            uid: text("uid")?.to_owned(),
            oid: Oid::parse(text("oid")?)?,
            serial: Tid::parse(text("serial")?)?,
            catalog: Oid::parse(text("catalog")?)?,
            index: text("index")?.to_owned(),
            rid: i32::try_from(item.get("rid")?.as_i64()?).ok()?,
            start: size("start")?,
            end: size("end")?,
            passage: String::new(),
        })
    }

    /// The JSON of the citation, checked at `tid`.
    fn json(&self, tid: Tid) -> Value {
        json!({
            "path": self.path,
            "uid": self.uid,
            "oid": self.oid.repr(),
            "serial": self.serial.repr(),
            "tid": tid.repr(),
            "catalog": self.catalog.repr(),
            "index": self.index,
            "rid": self.rid,
            "start": self.start,
            "end": self.end,
            "passage": self.passage,
        })
    }
}

/// An entry of the cache.
#[derive(Debug)]
pub(crate) struct Entry {
    pub(crate) key: Key,
    pub(crate) probe: Probe,
    pub(crate) question: String,
    pub(crate) answer: String,
    /// The tid at which the citations held: the last published tid of the
    /// store.
    pub(crate) tid: Tid,
    pub(crate) citations: Vec<Cited>,
}

impl Entry {
    /// The bytes that the entry counts in the bound.
    pub(crate) fn bytes(&self) -> usize {
        let key = self.key.model.as_ref().map_or(0, String::len)
            + self
                .key
                .principal
                .tokens()
                .iter()
                .map(String::len)
                .sum::<usize>();
        let citations: usize = self
            .citations
            .iter()
            .map(|c| CITATION_BYTES + c.path.len() + c.uid.len() + c.index.len() + c.passage.len())
            .sum();
        ENTRY_BYTES + key + self.probe.bytes() + self.question.len() + self.answer.len() + citations
    }

    /// Tell if a citation of the entry names an oid of `oids`, which are
    /// in ascending order.
    fn cites(&self, oids: &[Oid]) -> bool {
        self.citations
            .iter()
            .any(|c| oids.binary_search(&c.oid).is_ok())
    }
}

/// The nearest entry of a key: its id, the entry and the similarity.
pub(crate) struct Found {
    pub(crate) id: u64,
    pub(crate) entry: Arc<Entry>,
    pub(crate) similarity: f32,
}

/// The answer cache of one storage.
pub(crate) struct Answers {
    /// The storage name, for the metrics.
    storage: String,
    /// The most bytes of the entries.
    bound: usize,
    observer: Option<Arc<dyn Observer>>,
    state: Mutex<State>,
}

/// The entries of a cache.
#[derive(Default)]
struct State {
    /// Each entry by its id, with the stamp of its last use.
    slots: HashMap<u64, (Arc<Entry>, u64)>,
    /// The id of each entry by the stamp of its last use, oldest first.
    order: BTreeMap<u64, u64>,
    /// The bytes of the entries.
    bytes: usize,
    /// The next id and stamp.
    next: u64,
}

impl State {
    /// Return a new id or stamp.
    fn tick(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    /// Remove the entry `id`. Return true when it was there.
    fn remove(&mut self, id: u64) -> bool {
        let Some((entry, used)) = self.slots.remove(&id) else {
            return false;
        };
        self.order.remove(&used);
        self.bytes -= entry.bytes();
        true
    }

    /// Remove each entry that `gone` gives. Return their count.
    fn remove_where(&mut self, gone: impl Fn(&Entry) -> bool) -> usize {
        let ids: Vec<u64> = self
            .slots
            .iter()
            .filter(|(_, (entry, _))| gone(entry))
            .map(|(id, _)| *id)
            .collect();
        for id in &ids {
            self.remove(*id);
        }
        ids.len()
    }
}

impl Answers {
    /// Return an empty cache of the storage `storage`, whose entries hold
    /// at most `bound` bytes.
    pub(crate) fn new(storage: String, bound: usize, observer: Option<Arc<dyn Observer>>) -> Self {
        Self {
            storage,
            bound,
            observer,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Count the outcome `outcome` of a call.
    fn count(&self, outcome: &str) {
        if let Some(observer) = &self.observer {
            observer.answered(&self.storage, outcome);
        }
    }

    /// Give the entries and the bytes of `state` to the gauges, and count
    /// `dropped` entries that the follower or the bound dropped.
    fn report(&self, state: &State, dropped: usize) {
        if let Some(observer) = &self.observer {
            if dropped > 0 {
                observer.answers_dropped(&self.storage, dropped as u64);
            }
            observer.answers_held(&self.storage, state.slots.len() as u64, state.bytes as u64);
        }
    }

    /// Tell if the cache holds no entry.
    pub(crate) fn is_empty(&self) -> bool {
        self.state().slots.is_empty()
    }

    /// Return the entry of `key` whose question is the nearest to `probe`,
    /// when its similarity reaches `THRESHOLD`. On a tie, the entry used
    /// most recently.
    pub(crate) fn nearest(&self, key: &Key, probe: &Probe) -> Option<Found> {
        let state = self.state();
        let mut best: Option<(f32, u64, u64)> = None;
        for (id, (entry, used)) in &state.slots {
            if entry.key != *key {
                continue;
            }
            let Some(similarity) = probe.similarity(&entry.probe) else {
                continue;
            };
            if similarity < THRESHOLD {
                continue;
            }
            let better = best.is_none_or(|(most, _, last)| {
                similarity > most || (similarity == most && *used > last)
            });
            if better {
                best = Some((similarity, *id, *used));
            }
        }
        let (similarity, id, _) = best?;
        Some(Found {
            id,
            entry: Arc::clone(&state.slots[&id].0),
            similarity,
        })
    }

    /// Mark the entry `id` as the entry used most recently.
    pub(crate) fn touch(&self, id: u64) {
        let mut state = self.state();
        let stamp = state.tick();
        let Some((_, used)) = state.slots.get_mut(&id) else {
            return;
        };
        let old = std::mem::replace(used, stamp);
        state.order.remove(&old);
        state.order.insert(stamp, id);
    }

    /// Remove the entry `id`, whose check failed.
    pub(crate) fn remove(&self, id: u64) {
        let mut state = self.state();
        if state.remove(id) {
            self.report(&state, 0);
        }
    }

    /// Add `entry` in the place of the entry `replace`, then drop the
    /// entries used least recently while the bytes pass the bound.
    pub(crate) fn insert(&self, entry: Entry, replace: Option<u64>) {
        let mut state = self.state();
        if let Some(id) = replace {
            state.remove(id);
        }
        let id = state.tick();
        let stamp = state.tick();
        state.bytes += entry.bytes();
        state.slots.insert(id, (Arc::new(entry), stamp));
        state.order.insert(stamp, id);
        let mut dropped = 0;
        while state.bytes > self.bound {
            let Some((_, &oldest)) = state.order.first_key_value() else {
                break;
            };
            state.remove(oldest);
            dropped += 1;
        }
        self.report(&state, dropped);
    }

    /// Drop each entry that cites an oid of `oids`, in ascending order,
    /// that a commit up to `to` wrote. An entry stored at `to` or later
    /// held at its tid, so it stays.
    pub(crate) fn drop_citing(&self, oids: &[Oid], to: Tid) {
        if oids.is_empty() {
            return;
        }
        let mut state = self.state();
        let dropped = state.remove_where(|entry| entry.tid < to && entry.cites(oids));
        if dropped > 0 {
            self.report(&state, dropped);
        }
    }

    /// Drop each entry of the catalog `catalog` whose model is not `model`.
    pub(crate) fn drop_models(&self, catalog: Oid, model: Option<&str>) {
        self.drop_where(|entry| {
            entry.key.catalog == catalog && entry.key.model.as_deref() != model
        });
    }

    /// Drop each entry of the catalog `catalog`.
    pub(crate) fn drop_catalog(&self, catalog: Oid) {
        self.drop_where(|entry| entry.key.catalog == catalog);
    }

    /// Drop each entry that `gone` gives.
    fn drop_where(&self, gone: impl Fn(&Entry) -> bool) {
        let mut state = self.state();
        let dropped = state.remove_where(gone);
        if dropped > 0 {
            self.report(&state, dropped);
        }
    }

    /// Drop every entry.
    pub(crate) fn clear(&self) {
        let mut state = self.state();
        let dropped = state.remove_where(|_| true);
        self.report(&state, dropped);
    }

    /// Return the catalogs of the entries.
    pub(crate) fn catalogs(&self) -> BTreeSet<Oid> {
        self.state()
            .slots
            .values()
            .map(|(entry, _)| entry.key.catalog)
            .collect()
    }
}

/// The result of the checks of an entry.
#[derive(Debug, PartialEq, Eq)]
enum Holds {
    /// Each check passes.
    Yes,
    /// A check fails.
    No,
    /// A check cannot run, or a cited path is in the indexing queue.
    Unknown,
}

/// The result of a tool of the cache and its outcome.
type Done = (Result<Value, Fault>, Option<&'static str>);

/// A call of a tool of the cache: the call of the content tools and the
/// cache of the storage.
pub(crate) struct Ask<'a> {
    pub(crate) call: Call<'a>,
    pub(crate) cache: &'a Answers,
}

impl Ask<'_> {
    /// Run the tool with `arguments`, and count its outcome.
    pub(crate) fn run(&self, arguments: &JsonObject) -> Answer {
        let (result, outcome) = match self.call.tool {
            LOOKUP => self.lookup(arguments),
            STORE => self.store(arguments),
            other => (Err(Fault::from(format!("unknown tool {other}"))), None),
        };
        if let Some(outcome) = outcome {
            self.cache.count(outcome);
        }
        match result {
            Ok(value) => Answer {
                result: Ok(value),
                denied: None,
            },
            Err(fault) => Answer {
                result: Err(fault.text),
                denied: fault.denied,
            },
        }
    }

    /// The tool `answer_lookup`.
    fn lookup(&self, arguments: &JsonObject) -> Done {
        let missed = |outcome| (Ok(json!({"hit": false})), Some(outcome));
        let (args, question) = match parse_question(arguments, &["question", "site"]) {
            Ok(found) => found,
            Err(fault) => return (Err(fault), None),
        };
        let at = match self.call.at(&args) {
            Ok(at) => at,
            Err(fault) if cannot_run(&fault) => return missed(UNAVAILABLE),
            Err(fault) => return (Err(fault), None),
        };
        let Ok(policy) = self.call.policy(at.catalog) else {
            return missed(UNAVAILABLE);
        };
        let key = self.key(at.catalog, policy.as_ref());
        let Ok(probe) = self.probe(key.model.as_deref(), &question) else {
            return missed(UNAVAILABLE);
        };
        let Some(found) = self.cache.nearest(&key, &probe) else {
            return missed(MISS);
        };
        match self.holds(&at, &found.entry) {
            Holds::Yes => {
                self.cache.touch(found.id);
                (Ok(hit(&at, &found)), Some(HIT))
            }
            Holds::No => {
                self.cache.remove(found.id);
                missed(STALE)
            }
            Holds::Unknown => missed(UNAVAILABLE),
        }
    }

    /// The tool `answer_store`.
    fn store(&self, arguments: &JsonObject) -> Done {
        match self.stored(arguments) {
            Ok((value, outcome)) => (Ok(value), Some(outcome)),
            Err(fault) => {
                let outcome = fault.denied.map(|_| REFUSED);
                (Err(fault), outcome)
            }
        }
    }

    /// Check the citations of `arguments` and keep the entry. Return the
    /// result and its outcome.
    fn stored(&self, arguments: &JsonObject) -> Result<(Value, &'static str), Fault> {
        let known = ["question", "answer", "citations", "site"];
        let (args, question) = parse_question(arguments, &known)?;
        let answer = args.string("answer")?.ok_or("give answer, the text")?;
        if answer.len() > MAX_ANSWER {
            return Err(Fault::from("answer holds at most 65,536 bytes"));
        }
        let items = match arguments.get("citations") {
            Some(Value::Array(items)) if (1..=MAX_CITATIONS).contains(&items.len()) => items,
            _ => {
                return Err(Fault::from(
                    "citations is a list of 1 to 32 citations of search or get_document",
                ));
            }
        };
        let at = self.call.at(&args)?;
        let policy = self.call.policy(at.catalog)?;
        let refused = |n: usize| Fault {
            text: format!("citation {n} does not hold at {}", at.latest.repr()),
            denied: Some(DENIED_CITATION),
        };
        let mut cited = Vec::with_capacity(items.len());
        for (n, item) in (1..).zip(items) {
            match Cited::parse(item) {
                Some(c) if c.catalog == at.catalog && has_index(policy.as_ref(), &c.index) => {
                    cited.push(c);
                }
                _ => return Err(refused(n)),
            }
        }
        if let Some(n) = cited.iter().position(|c| at.queued(&c.path)) {
            return Err(refused(n + 1));
        }
        // Check 1 first: no object and no text of a row that the principal
        // does not see is read.
        let seen = self.seen(&at, &cited)?;
        if let Some(n) = seen.iter().position(Option::is_none) {
            return Err(refused(n + 1));
        }
        for ((n, c), portal_type) in (1..).zip(&mut cited).zip(seen) {
            let object = self
                .call
                .target
                .read(|source| source.as_of(at.latest).resolve(&c.path));
            match object {
                Ok(object) if object.oid == c.oid && object.serial == c.serial => {}
                _ => return Err(refused(n)),
            }
            let Some(cut) = cut_of(policy.as_ref(), portal_type.flatten().as_deref()) else {
                return Err(refused(n));
            };
            let Some(text) = self.text(&at, c)? else {
                return Err(refused(n));
            };
            let passages = chunk::passages(&text, cut.size, cut.overlap);
            if !passages.contains(&(c.start..c.end)) {
                return Err(refused(n));
            }
            c.passage = text[c.start..c.end].to_owned();
        }
        let key = self.key(at.catalog, policy.as_ref());
        let probe = self
            .probe(key.model.as_deref(), &question)
            .map_err(|()| Fault::from(PROVIDER_FAILED))?;
        let entry = Entry {
            key,
            probe,
            question,
            answer,
            tid: at.latest,
            citations: cited,
        };
        if entry.bytes() > MAX_ENTRY {
            return Err(Fault::from(TOO_LARGE));
        }
        let replace = match self.cache.nearest(&entry.key, &entry.probe) {
            None => None,
            Some(found) => match self.holds(&at, &found.entry) {
                Holds::No => Some(found.id),
                Holds::Yes | Holds::Unknown => return Ok((json!({"stored": false}), KEPT)),
            },
        };
        self.cache.insert(entry, replace);
        Ok((json!({"stored": true, "tid": at.latest.repr()}), STORED))
    }

    /// The key of an entry of the catalog `catalog` with the policy
    /// `policy`: the principal of the session, the catalog and the first
    /// model of the policy.
    fn key(&self, catalog: Oid, policy: Option<&Policy>) -> Key {
        Key {
            principal: self.call.principal.clone(),
            catalog,
            model: policy.and_then(|p| p.models.first().cloned()),
        }
    }

    /// The probe of `question`: its embedding by the query provider of
    /// `model`, or its words without a provider. A provider that fails is
    /// an error, and goes to the log without the question.
    fn probe(&self, model: Option<&str>, question: &str) -> Result<Probe, ()> {
        let embedded = model.and_then(|model| self.call.catalogs.embed_question(model, question));
        match embedded {
            None => Ok(Probe::Words(words_of(question))),
            Some(Ok(mut vector)) => match normalise(&mut vector) {
                Ok(()) => Ok(Probe::Vector(vector)),
                Err(why) => {
                    tracing::warn!(tool = self.call.tool, "MCP: a question vector: {why}");
                    Err(())
                }
            },
            Some(Err(why)) => {
                tracing::warn!(
                    tool = self.call.tool,
                    "MCP: the embedding provider did not answer: {why}"
                );
                Err(())
            }
        }
    }

    /// Check `entry` at the last published tid of `at`.
    fn holds(&self, at: &At, entry: &Entry) -> Holds {
        // The key holds the first model of the policy at that tid, so the
        // check of the model passed when the entry is found.
        if entry.citations.iter().any(|c| at.queued(&c.path)) {
            return Holds::Unknown;
        }
        match self.seen(at, &entry.citations) {
            Ok(seen) if seen.iter().all(Option::is_some) => {}
            Ok(_) => return Holds::No,
            Err(_) => return Holds::Unknown,
        }
        for c in &entry.citations {
            let record = self
                .call
                .target
                .read(|source| source.load_before(c.oid, next(at.latest)));
            match record {
                Ok(Some((_, serial))) if serial == c.serial => {}
                Ok(_) | Err(zoe_loupe::Error::Store(ZoeError::NotFound { .. })) => {
                    return Holds::No;
                }
                Err(_) => return Holds::Unknown,
            }
        }
        for c in &entry.citations {
            match self.text(at, c) {
                Ok(Some(text)) if text.get(c.start..c.end) == Some(c.passage.as_str()) => {}
                Ok(_) => return Holds::No,
                Err(_) => return Holds::Unknown,
            }
        }
        Holds::Yes
    }

    /// Check 1 at the last published tid of `at`: one plan with the clauses
    /// of the principal and a clause on the cited UIDs. Return for each
    /// citation the portal type of its row, `Some(None)` for a row without
    /// one, or `None` when the principal does not see a row with the cited
    /// UID, path and rid.
    fn seen(&self, at: &At, cited: &[Cited]) -> Result<Vec<Option<Option<String>>>, Fault> {
        let uids: BTreeSet<&str> = cited.iter().map(|c| c.uid.as_str()).collect();
        let uids: Vec<&str> = uids.into_iter().collect();
        let mut clauses = self.call.principal_clauses();
        clauses.push(keys_clause(UID, &uids));
        let mut plan = Plan::first(clauses, i64::try_from(uids.len()).unwrap_or(i64::MAX));
        plan.b_size = None;
        let now = At {
            catalog: at.catalog,
            latest: at.latest,
            tid: at.latest,
            queue: Vec::new(),
        };
        let (_, rows) = self.call.rows(&now, &plan, &[UID, PORTAL_TYPE], &[])?;
        Ok(cited
            .iter()
            .map(|c| {
                rows.iter()
                    .find(|row| {
                        row.rid == c.rid
                            && row.path == c.path
                            && row.text(0).as_deref() == Some(c.uid.as_str())
                    })
                    .map(|row| row.text(1))
            })
            .collect())
    }

    /// The live text of the row of `c` at the last published tid of `at`,
    /// or `None`.
    fn text(&self, at: &At, c: &Cited) -> Result<Option<String>, Fault> {
        self.call
            .catalogs
            .text(at.catalog, &c.index, c.rid, next(at.latest))
            .map_err(|why| self.call.failed("text", &why, CATALOG_FAILED))
    }
}

/// Read the arguments `known` of a tool of the cache and its question:
/// 1 to 4,096 bytes with a word at least.
fn parse_question<'a>(
    arguments: &'a JsonObject,
    known: &[&str],
) -> Result<(Args<'a>, String), Fault> {
    let args = Args::new(arguments, known)?;
    let question = args
        .string("question")?
        .ok_or("give question, the question of the agent")?;
    if question.is_empty() || question.len() > MAX_QUERY {
        return Err(Fault::from(format!(
            "question holds 1 to {MAX_QUERY} bytes"
        )));
    }
    if words_of(&question).is_empty() {
        return Err(Fault::from("the question holds no word"));
    }
    Ok((args, question))
}

/// Tell if a check could not run because of `fault`: the catalog did not
/// answer, or its indexing queue is behind.
fn cannot_run(fault: &Fault) -> bool {
    fault.text == CATALOG_FAILED || fault.text == QUEUE_BEHIND
}

/// Tell if `index` is an index of `policy`, or `SearchableText` without a
/// policy.
fn has_index(policy: Option<&Policy>, index: &str) -> bool {
    match policy {
        Some(policy) => policy.indexes.iter().any(|i| i == index),
        None => index == TEXT,
    }
}

/// The cut of the passages of a row of `portal_type`: that of the policy,
/// none for a type whose policy is null, or 1,000 and 200 without a policy.
fn cut_of(policy: Option<&Policy>, portal_type: Option<&str>) -> Option<Cut> {
    match policy {
        Some(policy) => chunk::cut_of(policy, portal_type),
        None => Some(Cut {
            size: policy::SIZE,
            overlap: policy::OVERLAP,
        }),
    }
}

/// The result of a hit of `found` at the last published tid of `at`.
fn hit(at: &At, found: &Found) -> Value {
    let entry = &found.entry;
    let similarity = (f64::from(found.similarity) * 1e6).round() / 1e6;
    json!({
        "hit": true,
        "answer": entry.answer,
        "question": entry.question,
        "similarity": similarity,
        "stored_at": entry.tid.repr(),
        "tid": at.latest.repr(),
        "citations": entry.citations.iter().map(|c| c.json(at.latest)).collect::<Vec<_>>(),
    })
}

/// The follower of a cache: it follows the commits of the storage and
/// drops the entries that they make dead.
#[derive(Clone)]
pub(crate) struct Follower {
    pub(crate) cache: Arc<Answers>,
    pub(crate) target: Arc<Target>,
    pub(crate) catalogs: Arc<dyn Catalogs>,
    pub(crate) gate: Arc<Gate>,
}

impl Follower {
    /// Follow the last published tid of `changes` until `stop`, or until
    /// the gate stops. At each change, when the cache holds an entry, read
    /// through the gate the oids of the commits since the last read, and
    /// drop the entries that cite one of them. After a panic of that read,
    /// drop every entry.
    pub(crate) async fn run(self, mut changes: watch::Receiver<Tid>, stop: CancellationToken) {
        let mut last = *changes.borrow_and_update();
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                changed = changes.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
            let now = *changes.borrow_and_update();
            if now <= last {
                continue;
            }
            if self.cache.is_empty() {
                last = now;
                continue;
            }
            let follower = self.clone();
            match self.gate.run(move || follower.step(last, now)).await {
                Ok(()) => {}
                Err(Refused::Stopped) => return,
                Err(Refused::Panicked(why)) => {
                    tracing::warn!("MCP: the follower of the answer cache failed: {why}");
                    self.cache.clear();
                }
            }
            last = now;
        }
    }

    /// Drop the entries that cite an oid that a commit after `from` and up
    /// to `to` wrote: all of them past `WRITTEN` transactions or after a
    /// failed read. Then drop the entries of each catalog whose first model
    /// changed.
    fn step(&self, from: Tid, to: Tid) {
        let written = self.target.with_store(|store| {
            store
                .written_oids(next(from), to, WRITTEN)
                .map_err(zoe_loupe::Error::from)
        });
        match written {
            Some(Ok(Some(oids))) => self.cache.drop_citing(&oids, to),
            _ => self.cache.clear(),
        }
        for catalog in self.cache.catalogs() {
            let value = self
                .catalogs
                .kv_get(policy::NAMESPACE, &catalog.0.to_be_bytes());
            let model = match value {
                Ok(None) => None,
                Ok(Some(bytes)) => match Policy::parse(&bytes) {
                    Ok(policy) => policy.models.first().cloned(),
                    // A policy that does not parse has no model.
                    Err(_) => None,
                },
                Err(_) => {
                    // A failed read drops the entries of the catalog.
                    self.cache.drop_catalog(catalog);
                    continue;
                }
            };
            self.cache.drop_models(catalog, model.as_deref());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{CATALOG, PAGE, PAGE_OID, PAGE_RID, PAGE_TEXT, PAGE_UID, Site, WAITING};

    /// The question of the tests on a site.
    const QUESTION: &str = "What is the budget?";

    /// The citation of the document of `site`.
    fn citation(site: &Site) -> Cited {
        Cited {
            path: PAGE.to_owned(),
            uid: PAGE_UID.to_owned(),
            oid: PAGE_OID,
            serial: site.serial,
            catalog: CATALOG,
            index: TEXT.to_owned(),
            rid: PAGE_RID,
            start: 0,
            end: PAGE_TEXT.len(),
            passage: PAGE_TEXT.to_owned(),
        }
    }

    /// Call the tool `tool` of the cache `cache` with `arguments` on
    /// `site`, as Anonymous.
    fn ask(site: &Site, cache: &Answers, tool: &str, arguments: Value) -> Result<Value, String> {
        let target = site.target();
        let principal = anonymous();
        let ask = Ask {
            call: Call {
                catalogs: site,
                target: &target,
                principal: &principal,
                tool,
            },
            cache,
        };
        ask.run(&schema(arguments)).result
    }

    /// Store the answer of the question with the citation of `site`.
    fn store(site: &Site, cache: &Answers) -> Result<Value, String> {
        let citations = [citation(site).json(site.serial)];
        let arguments = json!({
            "question": QUESTION, "answer": "an answer", "citations": citations
        });
        ask(site, cache, STORE, arguments)
    }

    /// Put the operation of the document in the queue. The indexer commits
    /// after the next call read the last published tid and before its
    /// first scan.
    fn index_during_the_scans(site: &Site) {
        let mut state = site.state();
        state.put(WAITING);
        state.publish();
        drop(state);
        site.before_scans(|state, scan| {
            if scan == 0 {
                state.index();
                state.publish();
            }
        });
    }

    #[test]
    fn a_lookup_gives_no_answer_when_the_rights_go_during_its_scans() {
        let site = Site::new("lookup");
        let cache = Answers::new("1".to_owned(), usize::MAX, None);
        assert_eq!(store(&site, &cache).unwrap()["stored"], json!(true));
        let question = json!({"question": QUESTION});
        let found = ask(&site, &cache, LOOKUP, question.clone()).unwrap();
        assert_eq!(found["answer"], json!("an answer"));
        index_during_the_scans(&site);
        let found = ask(&site, &cache, LOOKUP, question);
        assert_eq!(found, Ok(json!({"hit": false})));
        // The principal does not see the cited row, so the entry goes.
        assert!(cache.is_empty());
    }

    #[test]
    fn a_store_refuses_a_citation_whose_rights_go_during_its_scans() {
        let site = Site::new("store");
        let cache = Answers::new("1".to_owned(), usize::MAX, None);
        index_during_the_scans(&site);
        let refused = store(&site, &cache).unwrap_err();
        assert!(refused.starts_with("citation 1 does not hold"), "{refused}");
        assert!(cache.is_empty());
    }

    #[test]
    fn a_queue_that_changes_during_each_read_keeps_the_entry_of_a_lookup() {
        let site = Site::new("lookup-busy");
        let cache = Answers::new("1".to_owned(), usize::MAX, None);
        store(&site, &cache).unwrap();
        site.before_scans(|state, _| {
            state.put_other();
            state.publish();
        });
        let found = ask(&site, &cache, LOOKUP, json!({"question": QUESTION}));
        assert_eq!(found, Ok(json!({"hit": false})));
        assert!(!cache.is_empty());
        assert_eq!(store(&site, &cache), Err(QUEUE_BEHIND.to_owned()));
    }

    /// An entry of `principal` on the catalog 7 and the model `m`, with
    /// the probe `probe` and one citation of the oid `oid`, stored at
    /// `tid`.
    fn entry(principal: &Principal, probe: Probe, oid: u64, tid: u64) -> Entry {
        Entry {
            key: key(principal),
            probe,
            question: "a question".to_owned(),
            answer: "an answer".to_owned(),
            tid: Tid(tid),
            citations: vec![Cited {
                path: "/site/page".to_owned(),
                uid: "uid-page".to_owned(),
                oid: Oid(oid),
                serial: Tid(1),
                catalog: Oid(7),
                index: TEXT.to_owned(),
                rid: 1,
                start: 0,
                end: 4,
                passage: "text".to_owned(),
            }],
        }
    }

    fn key(principal: &Principal) -> Key {
        Key {
            principal: principal.clone(),
            catalog: Oid(7),
            model: Some("m".to_owned()),
        }
    }

    /// The unit vector of `v`.
    fn unit(v: &[f32]) -> Probe {
        let mut v = v.to_vec();
        normalise(&mut v).unwrap();
        Probe::Vector(v)
    }

    fn anonymous() -> Principal {
        Principal::anonymous()
    }

    #[test]
    fn a_lookup_takes_the_nearest_entry() {
        let cache = Answers::new("1".to_owned(), usize::MAX, None);
        let who = anonymous();
        cache.insert(entry(&who, unit(&[1.0, 0.0, 0.0]), 1, 1), None);
        cache.insert(entry(&who, unit(&[1.0, 0.3, 0.0]), 2, 1), None);
        cache.insert(entry(&who, unit(&[0.0, 1.0, 0.0]), 3, 1), None);
        let found = cache.nearest(&key(&who), &unit(&[1.0, 0.25, 0.0])).unwrap();
        assert_eq!(found.entry.citations[0].oid, Oid(2));
        let found = cache.nearest(&key(&who), &unit(&[1.0, 0.0, 0.0])).unwrap();
        assert_eq!(found.entry.citations[0].oid, Oid(1));
        assert!((found.similarity - 1.0).abs() < 1e-6);
    }

    #[test]
    fn a_question_below_the_threshold_misses() {
        let cache = Answers::new("1".to_owned(), usize::MAX, None);
        let who = anonymous();
        cache.insert(entry(&who, unit(&[1.0, 0.0]), 1, 1), None);
        // The cosine of (1, 0) and (1, 0.5) is 0.894, below the threshold.
        assert!(cache.nearest(&key(&who), &unit(&[1.0, 0.5])).is_none());
        // The cosine of (1, 0) and (1, 0.4) is 0.928.
        assert!(cache.nearest(&key(&who), &unit(&[1.0, 0.4])).is_some());
        // A vector of another dimension does not compare.
        assert!(cache.nearest(&key(&who), &unit(&[1.0, 0.0, 0.0])).is_none());
    }

    #[test]
    fn a_lookup_needs_the_same_token_set_catalog_and_model() {
        let cache = Answers::new("1".to_owned(), usize::MAX, None);
        let member = Principal::parse("Member, Anonymous", false, false).unwrap();
        cache.insert(entry(&member, unit(&[1.0, 0.0]), 1, 1), None);
        let probe = unit(&[1.0, 0.0]);
        // The same tokens in another order and with spaces: the same set.
        let same = Principal::parse("Anonymous,Member", false, false).unwrap();
        assert!(cache.nearest(&key(&same), &probe).is_some());
        for other in [
            anonymous(),
            Principal::parse("Anonymous,Member,Reader", false, false).unwrap(),
            Principal::parse("Anonymous,Member", true, false).unwrap(),
            Principal::parse("Anonymous,Member", false, true).unwrap(),
        ] {
            assert!(cache.nearest(&key(&other), &probe).is_none(), "{other:?}");
        }
        let mut other_catalog = key(&member);
        other_catalog.catalog = Oid(8);
        assert!(cache.nearest(&other_catalog, &probe).is_none());
        let mut other_model = key(&member);
        other_model.model = Some("n".to_owned());
        assert!(cache.nearest(&other_model, &probe).is_none());
    }

    #[test]
    fn without_a_provider_a_lookup_needs_the_same_words() {
        let cache = Answers::new("1".to_owned(), usize::MAX, None);
        let who = anonymous();
        let words = Probe::Words(words_of("What is the Budget, the budget?"));
        assert_eq!(
            words,
            Probe::Words("what is the budget the budget".to_owned())
        );
        cache.insert(entry(&who, words, 1, 1), None);
        let same = Probe::Words(words_of("what IS the budget; the budget"));
        assert_eq!(cache.nearest(&key(&who), &same).unwrap().similarity, 1.0);
        for other in ["the budget is what the budget", "what is the budget"] {
            let probe = Probe::Words(words_of(other));
            assert!(cache.nearest(&key(&who), &probe).is_none(), "{other}");
        }
        // Words do not compare with a vector.
        assert!(cache.nearest(&key(&who), &unit(&[1.0])).is_none());
    }

    #[test]
    fn the_bound_drops_the_entry_used_least_recently() {
        let who = anonymous();
        let size = entry(&who, unit(&[1.0, 0.0]), 1, 1).bytes();
        let cache = Answers::new("1".to_owned(), 2 * size, None);
        cache.insert(entry(&who, unit(&[1.0, 0.0]), 1, 1), None);
        cache.insert(entry(&who, unit(&[0.0, 1.0]), 2, 1), None);
        let first = cache.nearest(&key(&who), &unit(&[1.0, 0.0])).unwrap();
        cache.touch(first.id);
        cache.insert(entry(&who, unit(&[-1.0, 0.0]), 3, 1), None);
        assert!(cache.nearest(&key(&who), &unit(&[0.0, 1.0])).is_none());
        assert!(cache.nearest(&key(&who), &unit(&[1.0, 0.0])).is_some());
        assert!(cache.nearest(&key(&who), &unit(&[-1.0, 0.0])).is_some());
        assert_eq!(cache.state().bytes, 2 * size);
        // An entry larger than the bound does not stay.
        let small = Answers::new("1".to_owned(), size - 1, None);
        small.insert(entry(&who, unit(&[1.0, 0.0]), 1, 1), None);
        assert!(small.is_empty());
        assert_eq!(small.state().bytes, 0);
    }

    #[test]
    fn the_follower_drops_the_entries_that_cite_a_written_oid() {
        let cache = Answers::new("1".to_owned(), usize::MAX, None);
        let who = anonymous();
        cache.insert(entry(&who, unit(&[1.0, 0.0]), 1, 5), None);
        cache.insert(entry(&who, unit(&[0.0, 1.0]), 2, 5), None);
        cache.insert(entry(&who, unit(&[-1.0, 0.0]), 3, 9), None);
        // The entry of oid 3 was stored at the end of the range, so it
        // held after the commits of the range.
        cache.drop_citing(&[Oid(1), Oid(3), Oid(4)], Tid(9));
        assert!(cache.nearest(&key(&who), &unit(&[1.0, 0.0])).is_none());
        assert!(cache.nearest(&key(&who), &unit(&[0.0, 1.0])).is_some());
        assert!(cache.nearest(&key(&who), &unit(&[-1.0, 0.0])).is_some());
        cache.drop_models(Oid(7), Some("m"));
        assert_eq!(cache.state().slots.len(), 2);
        cache.drop_models(Oid(7), Some("n"));
        assert!(cache.is_empty());
    }

    #[test]
    fn a_citation_reads_from_the_json_of_a_tool() {
        let item = json!({
            "path": "/site/page", "uid": "uid-page", "oid": "0x0b", "serial": "0x03",
            "tid": "0x04", "catalog": "0x03e8", "index": "SearchableText", "rid": 2,
            "start": 0, "end": 12, "passage": "not read"
        });
        let cited = Cited::parse(&item).unwrap();
        assert_eq!((cited.oid, cited.serial, cited.rid), (Oid(11), Tid(3), 2));
        assert_eq!(cited.passage, "");
        for missing in ["uid", "oid", "rid", "start"] {
            let mut item = item.clone();
            item[missing] = Value::Null;
            assert!(Cited::parse(&item).is_none(), "{missing}");
        }
    }

    #[test]
    fn the_tools_of_the_cache_have_their_schemas() {
        let listed = tools(None);
        let names: Vec<&str> = listed.iter().map(|t| t.name.as_ref()).collect();
        assert_eq!(names, [LOOKUP, STORE]);
        for tool in &tools(Some(true)) {
            let required = tool.input_schema["required"].as_array().unwrap();
            assert!(required.contains(&json!("site")), "{}", tool.name);
        }
    }
}
