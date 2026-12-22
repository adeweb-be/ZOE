//! A site for the unit tests of the content tools and of the answer cache:
//! a store with one document, and a catalog with its row and its indexing
//! queue. A test runs commits of the indexer between the reads of a call,
//! and adds rows and a policy of the vectors to the catalog.

use std::collections::{BTreeMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use rmpv::Value as Mp;
use serde_json::json;
use zoe_core::{Oid, Store, Tid};
use zoe_pickle::testing::{record, reference, text};

use crate::content::{Catalogs, Pairs};
use crate::target::Target;

/// The document of the site: its path, its UID, its oid, its rid and its
/// live text.
pub(crate) const PAGE: &str = "/page";
pub(crate) const PAGE_UID: &str = "uid-page";
pub(crate) const PAGE_OID: Oid = Oid(2);
pub(crate) const PAGE_RID: i32 = 7;
pub(crate) const PAGE_TEXT: &str = "the budget of the site";

/// The catalog of the site.
pub(crate) const CATALOG: Oid = Oid(1_000);

/// The namespaces of the indexing queue, in the order in which a call scans
/// them: the queue, then the failed operations.
pub(crate) const WAITING: usize = 0;
pub(crate) const FAILED: usize = 1;

/// The key of the operation of the document in the indexing queue.
const KEY: &[u8] = b"key";

/// A row of the catalog. Its text is `PAGE_TEXT`, which matches each text
/// clause.
pub(crate) struct Doc {
    pub(crate) path: String,
    pub(crate) uid: Option<String>,
    pub(crate) rid: i32,
    /// True when the text of the row has its vector.
    pub(crate) embedded: bool,
}

impl Doc {
    /// The value of the row in the index `index`, or `None`.
    fn value(&self, index: &str) -> Option<&str> {
        match index {
            "UID" => self.uid.as_deref(),
            "getId" => self.path.rsplit('/').next(),
            _ => None,
        }
    }

    /// Tell if the row is at the depth `depth` below `top`: 1 for its
    /// children, -1 for the row itself and each row below it.
    fn is_below(&self, top: &str, depth: i64) -> bool {
        match self.path.strip_prefix(top.trim_end_matches('/')) {
            Some("") => depth == -1,
            Some(rest) => {
                rest.starts_with('/')
                    && (depth == -1 || !rest.trim_start_matches('/').contains('/'))
            }
            None => false,
        }
    }
}

/// The catalog and its indexing queue as they are now.
pub(crate) struct State {
    /// The rows of the catalog, in the order of each ranking.
    pub(crate) docs: Vec<Doc>,
    /// True when the catalog has a policy of the vectors.
    pub(crate) policy: bool,
    /// The last published tid.
    published: Tid,
    /// The tid of the last commit that a scan sees.
    pub(crate) last: Tid,
    /// The operations of each namespace: the path of each key.
    queues: [BTreeMap<Vec<u8>, String>; 2],
    generations: [Tid; 2],
    /// The commit that took the row from every principal.
    withdrawn: Option<Tid>,
    /// The scans of the two namespaces that the calls made. The pages of
    /// one namespace are one scan.
    pub(crate) scans: usize,
    /// The most pairs of a page.
    page: usize,
}

impl State {
    /// Publish the last commit. A scan sees a commit before that.
    pub(crate) fn publish(&mut self) {
        self.published = self.last;
    }

    /// Commit a change of the namespaces `written`.
    fn commit(&mut self, written: &[usize]) {
        self.last = Tid(self.last.0 + 1);
        for name in written {
            self.generations[*name] = self.last;
        }
    }

    /// Commit the operation of the document in the namespace `name`.
    pub(crate) fn put(&mut self, name: usize) {
        self.queues[name].insert(KEY.to_vec(), PAGE.to_owned());
        self.commit(&[name]);
    }

    /// Give the row to every principal again, with an empty queue.
    pub(crate) fn restore(&mut self) {
        self.queues = Default::default();
        self.withdrawn = None;
    }

    /// Commit the transaction of the indexer: it takes the row from every
    /// principal and deletes the operation from the queue.
    pub(crate) fn index(&mut self) {
        self.queues[WAITING].remove(KEY);
        self.commit(&[WAITING]);
        self.withdrawn = Some(self.last);
    }

    /// Commit a move of the operation from the failed operations to the
    /// queue.
    pub(crate) fn queue_again(&mut self) {
        self.queues[FAILED].remove(KEY);
        self.queues[WAITING].insert(KEY.to_vec(), PAGE.to_owned());
        self.commit(&[WAITING, FAILED]);
    }

    /// Commit an operation of another path in the namespace `name`, with a
    /// key before that of the document. From then on, each page ends after
    /// one pair, as a page with large values ends early.
    pub(crate) fn put_before(&mut self, name: usize) {
        self.queues[name].insert(b"before".to_vec(), "/other".to_owned());
        self.page = 1;
        self.commit(&[name]);
    }

    /// Commit an operation of another path.
    pub(crate) fn put_other(&mut self) {
        self.put_path("/other");
    }

    /// Commit an operation of the path `path`.
    pub(crate) fn put_path(&mut self, path: &str) {
        let key = self.last.0.to_be_bytes().to_vec();
        self.queues[WAITING].insert(key, path.to_owned());
        self.commit(&[WAITING]);
    }
}

/// What runs before the answer of a scan: it gets the state and the count
/// of the scans before this one.
type Step = Box<dyn FnMut(&mut State, usize) + Send>;

/// The catalog of the site, as a double of `Catalogs`.
pub(crate) struct Site {
    state: Mutex<State>,
    step: Mutex<Step>,
    store: Arc<Store>,
    /// The tid of the store: the serial of the document.
    pub(crate) serial: Tid,
}

impl Site {
    /// A site in a new folder of the name `name`. The queue is empty and
    /// the principal sees the row.
    pub(crate) fn new(name: &str) -> Self {
        let dir: PathBuf =
            std::env::temp_dir().join(format!("zoe-mcp-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let field = |name: &str, oid: u64| {
            [&b"}"[..], &text(name), &reference(oid, "m", "C"), b"s"].concat()
        };
        let root = [&b"}"[..], &text("data"), &field("Application", 1), b"s"].concat();
        let store = Store::open(&dir).unwrap();
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for (oid, data) in [
            record("persistent.mapping", "PersistentMapping", &root),
            record("m", "App", &field("page", PAGE_OID.0)),
            record("m", "Doc", b"}"),
        ]
        .iter()
        .enumerate()
        {
            txn.store(Oid(oid as u64), Tid(0), data).unwrap();
        }
        txn.vote().unwrap();
        let serial = txn.finish().unwrap();
        Self {
            state: Mutex::new(State {
                docs: vec![Doc {
                    path: PAGE.to_owned(),
                    uid: Some(PAGE_UID.to_owned()),
                    rid: PAGE_RID,
                    embedded: true,
                }],
                policy: false,
                published: serial,
                last: serial,
                queues: Default::default(),
                generations: [Tid::ZERO; 2],
                withdrawn: None,
                scans: 0,
                page: usize::MAX,
            }),
            step: Mutex::new(Box::new(|_, _| {})),
            store: Arc::new(store),
            serial,
        }
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Run `step` before the answer of each later scan of the queue. The
    /// count of the scans starts again from 0.
    pub(crate) fn before_scans(&self, step: impl FnMut(&mut State, usize) + Send + 'static) {
        self.state().scans = 0;
        *self.step.lock().unwrap() = Box::new(step);
    }

    /// The target of the tools: the store of the site.
    pub(crate) fn target(&self) -> Target {
        Target::Open(Arc::downgrade(&self.store))
    }
}

/// The place of the namespace `name` in the state, or `None` for a
/// namespace outside the indexing queue.
fn place(name: &str) -> Option<usize> {
    let oid = format!("{:016x}", CATALOG.0);
    match name.strip_suffix(&oid)? {
        "zoe.plone.indexing:" => Some(WAITING),
        "zoe.plone.indexing.failed:" => Some(FAILED),
        _ => None,
    }
}

/// The value of `key` in the map `value`.
fn get<'a>(value: &'a Mp, key: &str) -> Option<&'a Mp> {
    let found = value
        .as_map()?
        .iter()
        .find(|(k, _)| k.as_str() == Some(key));
    found.map(|(_, v)| v)
}

/// The str of `key` in the map `value`.
fn str_of<'a>(value: &'a Mp, key: &str) -> Option<&'a str> {
    get(value, key).and_then(Mp::as_str)
}

/// The strs of the list `key` in the map `value`.
fn strs_of<'a>(value: &'a Mp, key: &str) -> Vec<&'a str> {
    let items = get(value, key).and_then(Mp::as_array);
    items.into_iter().flatten().filter_map(Mp::as_str).collect()
}

/// Keep the rows of `rows` that the clause of keys `clause` gives, as the
/// mirror does on a catalog with the rows `docs`. A clause with `not`
/// alone keeps a row without a value, when a row of the catalog has a
/// value of `not`.
fn keep_values(rows: &mut Vec<&Doc>, docs: &[Doc], clause: &Mp, index: &str) {
    let keys = strs_of(clause, "q");
    let not: HashSet<&str> = strs_of(clause, "not").into_iter().collect();
    let excluded = |doc: &Doc| doc.value(index).is_some_and(|value| not.contains(value));
    if keys.is_empty() && !not.is_empty() {
        let some = docs.iter().any(excluded);
        rows.retain(|doc| !excluded(doc) && (some || doc.value(index).is_some()));
    } else {
        rows.retain(|doc| {
            let value = doc.value(index);
            value.is_some_and(|value| keys.contains(&value)) && !excluded(doc)
        });
    }
}

/// Keep the rows of `rows` that the clause `clause` on the path gives.
fn keep_paths(rows: &mut Vec<&Doc>, clause: &Mp) {
    let depth = get(clause, "d").and_then(Mp::as_i64).unwrap();
    let items = get(clause, "q").and_then(Mp::as_array).unwrap();
    let tops: Vec<&str> = items.iter().filter_map(|item| item[0].as_str()).collect();
    rows.retain(|doc| tops.iter().any(|top| doc.is_below(top, depth)));
}

impl Catalogs for Site {
    fn published(&self) -> Result<Tid, String> {
        Ok(self.state().published)
    }

    /// Give the rows of the clauses on the UID, on the id and on the path,
    /// in the order of the catalog. A plan with the clause of the principal
    /// gives no row from the commit that withdrew it. A vector clause gives
    /// the count of the rows without a vector, and no such row in the mode
    /// `vector`.
    fn query(&self, catalog: Oid, before: Tid, plan: Mp) -> Result<Mp, String> {
        assert_eq!(catalog, CATALOG);
        let clauses = get(&plan, "c").and_then(Mp::as_array).unwrap();
        let state = self.state();
        let mut rows: Vec<&Doc> = state.docs.iter().collect();
        for clause in clauses {
            match (str_of(clause, "k"), str_of(clause, "i")) {
                (Some("v"), Some("allowedRolesAndUsers")) => {
                    if state.withdrawn.is_some_and(|tid| tid < before) {
                        rows.clear();
                    }
                }
                (Some("v"), Some(index)) => keep_values(&mut rows, &state.docs, clause, index),
                (Some("p"), _) => keep_paths(&mut rows, clause),
                _ => {}
            }
        }
        let vector = clauses.iter().find(|c| str_of(c, "k") == Some("e"));
        let pending = vector.map_or(Mp::Nil, |clause| {
            let seed = get(clause, "seed").and_then(Mp::as_i64);
            rows.retain(|doc| seed != Some(i64::from(doc.rid)));
            let pending = rows.iter().filter(|doc| !doc.embedded).count();
            if str_of(clause, "m") == Some("vector") {
                rows.retain(|doc| doc.embedded);
            }
            Mp::from(pending)
        });
        let actual = rows.len();
        if let Some(size) = get(&plan, "bz").and_then(Mp::as_u64) {
            rows.truncate(size as usize);
        }
        let cell = |doc: &Doc, column: &Mp| match column.as_str() {
            Some("UID") => doc.uid.as_deref().map_or(Mp::Nil, Mp::from),
            Some("Title") => Mp::from("The page"),
            Some("portal_type") => Mp::from("Page"),
            _ => Mp::Nil,
        };
        let columns = get(&plan, "cols").and_then(Mp::as_array);
        let columns: Vec<&Mp> = columns.into_iter().flatten().collect();
        let cells = |doc: &&Doc| Mp::Array(columns.iter().map(|c| cell(doc, c)).collect());
        let bytes = rows.iter().flat_map(|doc| doc.rid.to_be_bytes()).collect();
        let paths = rows.iter().map(|doc| Mp::from(doc.path.as_str())).collect();
        Ok(Mp::Map(vec![
            (Mp::from("r"), Mp::Binary(bytes)),
            (Mp::from("a"), Mp::from(actual)),
            (Mp::from("pd"), pending),
            (Mp::from("paths"), Mp::Array(paths)),
            (
                Mp::from("rows"),
                Mp::Array(rows.iter().map(cells).collect()),
            ),
        ]))
    }

    fn text(&self, _: Oid, _: &str, rid: i32, _: Tid) -> Result<Option<String>, String> {
        let held = self.state().docs.iter().any(|doc| doc.rid == rid);
        Ok(held.then(|| PAGE_TEXT.to_owned()))
    }

    /// Give the policy of the vectors, when the catalog has one.
    fn kv_get(&self, _: &str, _: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let policy = self.state().policy;
        Ok(policy.then(|| json!({"models": ["m"]}).to_string().into_bytes()))
    }

    fn kv_scan(&self, name: &str, start: Option<&[u8]>, limit: u64) -> Result<Pairs, String> {
        let Some(place) = place(name) else {
            return Ok(vec![(CATALOG.0.to_be_bytes().to_vec(), Vec::new())]);
        };
        let mut state = self.state();
        if start.is_none() {
            let scan = state.scans;
            state.scans += 1;
            (self.step.lock().unwrap())(&mut state, scan);
        }
        Ok(state.queues[place]
            .iter()
            .filter(|(key, _)| start.is_none_or(|start| key.as_slice() >= start))
            .take(state.page.min(limit as usize))
            .map(|(key, path)| (key.clone(), json!({"path": path}).to_string().into_bytes()))
            .collect())
    }

    fn kv_generation(&self, name: &str) -> Result<Tid, String> {
        let place = place(name).ok_or("another namespace")?;
        Ok(self.state().generations[place])
    }
}
