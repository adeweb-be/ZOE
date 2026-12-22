//! A site for the unit tests of the content tools and of the answer cache:
//! a store with one document, and a catalog with its row and its indexing
//! queue. A test runs commits of the indexer between the reads of a call.

use std::collections::BTreeMap;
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

/// The catalog and its indexing queue as they are now.
pub(crate) struct State {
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
        let key = self.last.0.to_be_bytes().to_vec();
        self.queues[WAITING].insert(key, "/other".to_owned());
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

impl Catalogs for Site {
    fn published(&self) -> Result<Tid, String> {
        Ok(self.state().published)
    }

    /// Give the row of the document. A plan with the clause of the
    /// principal gives no row from the commit that withdrew it.
    fn query(&self, catalog: Oid, before: Tid, plan: Mp) -> Result<Mp, String> {
        assert_eq!(catalog, CATALOG);
        let clauses = get(&plan, "c").and_then(Mp::as_array).unwrap();
        let secured = clauses
            .iter()
            .any(|c| get(c, "i").and_then(Mp::as_str) == Some("allowedRolesAndUsers"));
        let withdrawn = self.state().withdrawn;
        let rids = if secured && withdrawn.is_some_and(|tid| tid < before) {
            Vec::new()
        } else {
            vec![PAGE_RID]
        };
        let cell = |column: &Mp| match column.as_str() {
            Some("UID") => Mp::from(PAGE_UID),
            Some("Title") => Mp::from("The page"),
            Some("portal_type") => Mp::from("Page"),
            _ => Mp::Nil,
        };
        let columns = get(&plan, "cols").and_then(Mp::as_array);
        let row = Mp::Array(columns.into_iter().flatten().map(cell).collect());
        let each = |value: Mp| Mp::Array(rids.iter().map(|_| value.clone()).collect());
        let bytes = rids.iter().flat_map(|rid| rid.to_be_bytes()).collect();
        Ok(Mp::Map(vec![
            (Mp::from("r"), Mp::Binary(bytes)),
            (Mp::from("a"), Mp::from(rids.len())),
            (Mp::from("paths"), each(Mp::from(PAGE))),
            (Mp::from("rows"), each(row)),
        ]))
    }

    fn text(&self, _: Oid, _: &str, rid: i32, _: Tid) -> Result<Option<String>, String> {
        Ok((rid == PAGE_RID).then(|| PAGE_TEXT.to_owned()))
    }

    /// No catalog has a policy of the vectors.
    fn kv_get(&self, _: &str, _: &[u8]) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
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
