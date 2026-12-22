//! The catalog of a storage over the protocol: the plans of
//! `catalog_query`, the replies, the commits of a writer and the start of
//! a server in the test process.

// Each test binary uses a part of the helpers.
#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};

use rmpv::Value;
use zoe_catalog::testing::{CatalogModel, IndexKind};
use zoe_catalog::text::{CatalogSettings, IndexSettings, TextConfig};
use zoe_catalog::value::Val;
use zoe_catalog::{Config, Hooks, Mirrors, Opener, Reads, Wire};
use zoe_core::{Flavour, Store};
use zoe_server::serve::{ServeOptions, Server, StorageOptions};
use zoe_vectors::Settings;
use zoe_vectors::follower::{self, Model};
use zoe_vectors::index::HolderConfig;

use crate::common::{Conn, Fault, begin, finish, load, p64, spawn_lock, stage};

/// The extensions that a client of `catalog_query` declares.
pub const QUERY: &[&str] = &["kv", "catalog_query"];

/// The extensions that a client of `catalog_query` and of `text_query`
/// declares.
pub const QUERY_AND_TEXT: &[&str] = &["kv", "catalog_query", "text"];

/// The types of the entries.
pub const TYPES: [&str; 3] = ["Document", "Folder", "News Item"];

/// The security index.
pub const SECURITY: &str = "allowedRolesAndUsers";

/// The class of the exception `Unsupported`.
pub const UNSUPPORTED: &str = "ZODB.POSException.Unsupported";

/// The policy of the vectors: the model of the stub provider, and passages
/// of 60 characters, 10 shared.
pub const POLICY: &str = r#"{"models": ["stub-8"], "size": 60, "overlap": 10}"#;

/// Return the msgpack string `text`.
pub fn s(text: &str) -> Value {
    Value::from(text)
}

/// Return the msgpack map of `items`.
pub fn map(items: Vec<(&str, Value)>) -> Value {
    Value::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

/// Return the msgpack array of `words`.
pub fn strs(words: &[&str]) -> Value {
    Value::Array(words.iter().map(|w| s(w)).collect())
}

/// Return the plan clause of the keys `values` on `index`.
pub fn keys(index: &str, values: &[&str]) -> Value {
    map(vec![
        ("k", s("v")),
        ("i", s(index)),
        ("q", strs(values)),
        ("and", Value::Boolean(false)),
        ("r", Value::Nil),
        ("not", Value::Array(vec![])),
    ])
}

/// Return the plan clause `portal_type == kind`.
pub fn of_type(kind: &str) -> Value {
    keys("portal_type", &[kind])
}

/// Return the node of a text query for the words `words`.
pub fn atom(words: &[&str]) -> Value {
    map(vec![("n", s("atom")), ("w", strs(words))])
}

/// Return the text clause of `text_query` on `index` with the node `q`.
pub fn text_query_clause(index: &str, q: Value) -> Value {
    map(vec![
        ("i", s(index)),
        ("q", q),
        ("lg", Value::Nil),
        ("cl", Value::Array(vec![])),
        ("st", Value::Array(vec![])),
        ("set", Value::Nil),
    ])
}

/// Return the text clause of a plan on `index` with the node `q`: the
/// clause of `text_query` with `"k": "t"`.
pub fn text_clause(index: &str, q: Value) -> Value {
    let Value::Map(mut items) = text_query_clause(index, q) else {
        unreachable!()
    };
    items.insert(0, (s("k"), s("t")));
    Value::Map(items)
}

/// Return a plan with `clauses`, the sort on the index `sort`, the batch
/// size `bz`, and the columns `cols` for `rn` rows.
pub fn sorted_plan(
    clauses: Vec<Value>,
    sort: Option<&str>,
    bz: Option<i64>,
    cols: Option<&[&str]>,
    rn: i64,
) -> Value {
    let sort = sort.map_or(vec![], |index| {
        vec![Value::Array(vec![s(index), Value::Boolean(false)])]
    });
    map(vec![
        ("c", Value::Array(clauses)),
        ("s", Value::Array(sort)),
        ("l", Value::Nil),
        ("bs", Value::from(0)),
        ("bz", bz.map_or(Value::Nil, Value::from)),
        ("cols", cols.map_or(Value::Nil, strs)),
        ("rn", Value::from(rn)),
    ])
}

/// Return a plan with `clauses`, no sort, and the columns `cols` for `rn`
/// rows.
pub fn plan(clauses: Vec<Value>, cols: Option<&[&str]>, rn: i64) -> Value {
    sorted_plan(clauses, None, None, cols, rn)
}

/// Return the plan of one clause, without sort and without rows.
pub fn plan_of(clause: Value) -> Value {
    plan(vec![clause], None, 0)
}

/// Return the value of `key` in the map `reply`.
pub fn get<'a>(reply: &'a Value, key: &str) -> Option<&'a Value> {
    reply
        .as_map()
        .expect("a reply is a map")
        .iter()
        .find(|(k, _)| k.as_str() == Some(key))
        .map(|(_, v)| v)
}

/// Return the numbers of `value`, which holds 4 bytes for each.
pub fn ints(value: Option<&Value>) -> Vec<i32> {
    match value {
        Some(Value::Binary(bytes)) => bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| i32::from_be_bytes(*c))
            .collect(),
        other => panic!("not ints: {other:?}"),
    }
}

/// Return the rids of `reply`, which must have some.
pub fn rids_of(reply: &Value) -> Vec<i32> {
    let rids = get(reply, "r");
    assert!(rids.is_some(), "no rids: {reply:?}");
    ints(rids)
}

/// Return the rids of a native reply, or the reason of a fallback.
pub fn answer(reply: &Value) -> Result<Vec<i32>, String> {
    if let Some(reason) = get(reply, "f") {
        return Err(reason.as_str().unwrap().to_owned());
    }
    Ok(rids_of(reply))
}

/// Return the rids of a native reply, or the reason of a fallback or of a
/// text index that does not answer.
pub fn answer_or_error(reply: &Value) -> Result<Vec<i32>, String> {
    for key in ["f", "e"] {
        if let Some(reason) = get(reply, key) {
            return Err(reason.as_str().unwrap_or("?").to_owned());
        }
    }
    Ok(rids_of(reply))
}

/// Return the rids of the type `kind` in `types`, in ascending order.
pub fn rids_of_type(types: &HashMap<i32, &'static str>, kind: &str) -> Vec<i32> {
    let mut rids: Vec<i32> = types
        .iter()
        .filter(|(_, t)| **t == kind)
        .map(|(r, _)| *r)
        .collect();
    rids.sort_unstable();
    rids
}

/// Call `catalog_query` with a nil overlay.
pub fn query(conn: &mut Conn, catalog: u64, tid: u64, plan: &Value) -> Result<Value, Fault> {
    conn.call(
        "catalog_query",
        vec![p64(catalog), p64(tid), plan.clone(), Value::Nil],
    )
}

/// Return the call `text_set` of the text `text` of `rid` in `index`, read
/// before `before`.
pub fn text_set(
    catalog: u64,
    index: &str,
    rid: i32,
    text: &str,
    before: u64,
) -> (&'static str, Vec<Value>) {
    (
        "text_set",
        vec![
            p64(catalog),
            s(index),
            Value::from(rid),
            s("en"),
            s(text),
            p64(before),
        ],
    )
}

/// Commit `records` through `conn`, then the calls `calls`, each a method
/// and its arguments, in one transaction. `serials` gives the serial of
/// each oid, and takes the tid of the commit. Return the tid.
pub fn commit(
    conn: &mut Conn,
    serials: &mut HashMap<u64, u64>,
    records: &[(u64, Vec<u8>)],
    calls: Vec<(&str, Vec<Value>)>,
) -> u64 {
    begin(conn, 1);
    for (oid, data) in records {
        let serial = serials.get(oid).copied().unwrap_or(0);
        stage(conn, 1, *oid, serial, data.clone());
    }
    for (method, args) in calls {
        conn.send_async(method, args);
    }
    let tid = finish(conn, 1).unwrap();
    for (oid, _) in records {
        serials.insert(*oid, tid);
    }
    tid
}

/// Commit `records` over the current serial of each oid through `conn`,
/// then the calls `calls`, in one transaction. Return the tid.
pub fn commit_over_current(
    conn: &mut Conn,
    records: &[(u64, Vec<u8>)],
    calls: Vec<(&str, Vec<Value>)>,
) -> u64 {
    let mut serials = HashMap::new();
    for (oid, _) in records {
        let serial = load(conn, *oid).map_or(0, |(_, serial)| serial);
        serials.insert(*oid, serial);
    }
    commit(conn, &mut serials, records, calls)
}

/// Return the call `text_unindex` of `rid` in `index`, read before
/// `before`.
pub fn text_unindex(
    catalog: u64,
    index: &str,
    rid: i32,
    before: u64,
) -> (&'static str, Vec<Value>) {
    let args = vec![p64(catalog), s(index), Value::from(rid), p64(before)];
    ("text_unindex", args)
}

/// Return the call `kv_set` that writes `value` under `key` in the durable
/// namespace `namespace`.
pub fn kv_set(namespace: &str, key: &[u8], value: &[u8]) -> (&'static str, Vec<Value>) {
    (
        "kv_set",
        vec![
            s("durable"),
            s(namespace),
            Value::Binary(key.to_vec()),
            Value::Binary(value.to_vec()),
            Value::Nil,
        ],
    )
}

/// Return the call `kv_delete` of `key` in the durable namespace
/// `namespace`.
pub fn kv_delete(namespace: &str, key: &[u8]) -> (&'static str, Vec<Value>) {
    let args = vec![s("durable"), s(namespace), Value::Binary(key.to_vec())];
    ("kv_delete", args)
}

/// Return the settings of the text index `index`, in English.
pub fn settings(index: &str) -> CatalogSettings {
    let mut out = CatalogSettings::default();
    out.indexes
        .insert(index.into(), IndexSettings::enhanced(&["en"]));
    out
}

/// Commit the policy `policy` of the vectors of `catalog`. Return the tid.
pub fn set_policy(store: &Store, catalog: u64, policy: &str) -> u64 {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        zoe_vectors::policy::NAMESPACE,
        &catalog.to_be_bytes(),
        policy.as_bytes(),
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap().0
}

/// Return the keys of the stub provider.
pub fn stub() -> Settings {
    let mut settings = Settings::default();
    settings.set("embed-provider", "stub").unwrap();
    settings.set("embed-dimension", "8").unwrap();
    settings
}

/// Return the options of a server of the store in `path`, with an admin
/// port.
pub fn options(path: &Path) -> ServeOptions {
    ServeOptions::new(path).admin_listen(SocketAddr::from(([127, 0, 0, 1], 0)))
}

/// Start the server of `options` in the process. The start opens the
/// store, so it holds the mutex of the spawns, as `open_store` does.
pub fn start(options: ServeOptions) -> Server {
    let _spawn = spawn_lock();
    Server::start(options).unwrap()
}

/// Start the server of the storage `storage` in the process, with an admin
/// port.
pub fn start_storage(storage: StorageOptions) -> Server {
    let local = SocketAddr::from(([127, 0, 0, 1], 0));
    start(ServeOptions::with_storages([storage]).admin_listen(local))
}

/// Start the mirrors of `store` in the process, with `config`.
pub fn mirrors(store: &Arc<Store>, config: Config) -> Mirrors {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
    Mirrors::start(open, store.last_transaction().0, config)
}

/// Return the text indexes of the mirrors, in `dir`.
pub fn text_config(dir: &Path) -> TextConfig {
    TextConfig {
        dir: Some(dir.to_owned()),
        read_only: false,
    }
}

/// Start the mirrors of `store` in the process, with the text index, the
/// index holder and the follower with the stub provider, as `zoe serve`
/// starts them, and with `hooks`.
pub fn mirrors_with_vectors(store: &Arc<Store>, dir: &Path, hooks: Hooks) -> Mirrors {
    let embedder = Arc::new(stub().open().unwrap().unwrap());
    let config = Config {
        text: text_config(dir),
        vectors: Some(HolderConfig {
            dir: Some(dir.to_owned()),
            ..HolderConfig::default()
        }),
        follower: Some(follower::Config {
            models: vec![Model::of(&embedder)],
            ..follower::Config::default()
        }),
        hooks,
        ..Config::default()
    };
    mirrors(store, config)
}

/// Return the msgpack value of the wire value `wire`.
pub fn value_of(wire: Wire) -> Value {
    match wire {
        Wire::Nil => Value::Nil,
        Wire::Bool(b) => Value::Boolean(b),
        Wire::Int(i) => Value::from(i),
        Wire::Float(f) => Value::F64(f),
        Wire::Str(s) => Value::from(s),
        Wire::Bin(b) => Value::Binary(b),
        Wire::Array(items) => Value::Array(items.into_iter().map(value_of).collect()),
        Wire::Map(items) => Value::Map(
            items
                .into_iter()
                .map(|(k, v)| (value_of(k), value_of(v)))
                .collect(),
        ),
        Wire::Ext(kind, data) => Value::Ext(kind, data),
    }
}

/// Return the wire value of the msgpack value `value`.
pub fn wire_of(value: &Value) -> Wire {
    match value {
        Value::Nil => Wire::Nil,
        Value::Boolean(b) => Wire::Bool(*b),
        Value::Integer(n) => Wire::Int(n.as_i64().unwrap()),
        Value::F64(f) => Wire::Float(*f),
        Value::F32(f) => Wire::Float(f64::from(*f)),
        Value::String(s) => Wire::Str(s.as_str().unwrap().to_owned()),
        Value::Binary(b) => Wire::Bin(b.clone()),
        Value::Array(items) => Wire::Array(items.iter().map(wire_of).collect()),
        Value::Map(items) => Wire::Map(
            items
                .iter()
                .map(|(k, v)| (wire_of(k), wire_of(v)))
                .collect(),
        ),
        Value::Ext(kind, data) => Wire::Ext(*kind, data.clone()),
    }
}

/// A hook that holds the apply of the mirror while it is on.
#[derive(Clone, Default)]
pub struct Hold(Arc<(Mutex<bool>, Condvar)>);

impl Hold {
    /// Hold the apply, or let it go on.
    pub fn set(&self, on: bool) {
        *self.0.0.lock().unwrap() = on;
        self.0.1.notify_all();
    }

    /// Wait until the hook is off.
    pub fn wait(&self) {
        let mut held = self.0.0.lock().unwrap();
        while *held {
            held = self.0.1.wait(held).unwrap();
        }
    }
}

/// The text of `rid` in its version `version`: three sentences.
pub fn text_of(rid: i32, version: u32) -> String {
    format!(
        "Item {rid} in version {version} holds a first line of words. It holds a second \
         line of words too. The third line ends the text of item {rid}."
    )
}

/// The words of the texts of a test that no report may hold.
pub const WORDS: [&str; 6] = [
    "zelkova", "quillon", "marram", "tussock", "ferrule", "gambrel",
];

/// The type of `rid`: Document for an even rid, Folder for an odd one.
pub fn kind(rid: i32) -> &'static str {
    if rid % 2 == 0 { "Document" } else { "Folder" }
}

/// The policy of the model `model`: passages of 60 characters, 10 shared.
pub fn policy(model: &str) -> String {
    format!(r#"{{"models": ["{model}"], "size": 60, "overlap": 10}}"#)
}

/// An empty catalog with the indexes `portal_type` and `is_folderish` and
/// the column `getId`. Its records start at the oid `first_oid`.
pub fn model(first_oid: u64) -> CatalogModel {
    CatalogModel::new(
        first_oid,
        &[
            ("portal_type", IndexKind::Field),
            ("is_folderish", IndexKind::Boolean),
        ],
        &["getId"],
    )
}

/// Catalog the entry `i`, of the type `kind`, in a catalog of `model`. Its
/// rid is `1000 + 2 * i`, and an even entry is a folder.
pub fn add_item(model: &mut CatalogModel, i: i32, kind: &str) {
    model.catalog(
        1000 + 2 * i,
        &format!("/site/item-{i}"),
        &[
            ("portal_type", Val::Str(kind.into())),
            ("is_folderish", Val::Bool(i % 2 == 0)),
            ("getId", Val::Str(format!("item-{i}").into())),
        ],
    );
}
