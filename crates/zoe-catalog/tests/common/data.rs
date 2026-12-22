//! The files of `tests/data/`, their records and their plans, and the check
//! of an answer of ZCatalog.

use std::sync::Arc;

use serde_json::Value as Json;
use zoe_catalog::{Config, Mirrors, Plan, Reason, Reply, Wire, decode_plan};
use zoe_core::Store;

use super::mirrors::{commit, mirrors, ready_at, store};

/// The file `name` of `tests/data/`.
pub fn data(name: &str) -> Json {
    let path = format!("{}/tests/data/{name}", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(path).expect("the test data");
    serde_json::from_str(&text).expect("JSON")
}

/// The bytes of a text in hex.
pub fn hex(text: &str) -> Vec<u8> {
    (0..text.len() / 2)
        .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16).expect("hex"))
        .collect()
}

/// The records of a JSON object: the oid in hex gives the record in hex.
pub fn records(json: &Json) -> Vec<(u64, Vec<u8>)> {
    json.as_object()
        .expect("records")
        .iter()
        .map(|(oid, data)| {
            (
                u64::from_str_radix(oid, 16).expect("an oid"),
                hex(data.as_str().expect("hex")),
            )
        })
        .collect()
}

/// A JSON value of a plan as the client sends it.
pub fn wire(json: &Json) -> Wire {
    match json {
        Json::Null => Wire::Nil,
        Json::Bool(b) => Wire::Bool(*b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Wire::Int(i),
            None => Wire::Float(n.as_f64().expect("a number")),
        },
        Json::String(s) => Wire::Str(s.clone()),
        Json::Array(items) => Wire::Array(items.iter().map(wire).collect()),
        Json::Object(map) => Wire::Map(
            map.iter()
                .map(|(k, v)| (Wire::Str(k.clone()), wire(v)))
                .collect(),
        ),
    }
}

/// The plan of a JSON value.
pub fn plan(json: &Json) -> Plan {
    decode_plan(&wire(json)).expect("a plan")
}

/// The rids of a JSON array.
pub fn rids(json: &Json) -> Vec<i32> {
    json.as_array()
        .expect("rids")
        .iter()
        .map(|r| r.as_i64().expect("a rid") as i32)
        .collect()
}

/// The oid of the catalog of a data file.
pub fn catalog_of(data: &Json) -> u64 {
    u64::from_str_radix(data["catalog"].as_str().unwrap(), 16).unwrap()
}

/// A store with the base of the data file `name`, its mirrors, the catalog,
/// the tid of the base and the data.
pub fn data_store(name: &str, config: Config) -> (Arc<Store>, Mirrors, u64, u64, Json) {
    let data = data(name);
    let store = store();
    let catalog = catalog_of(&data);
    let tid = commit(
        &store,
        None,
        &records(&data["base"]),
        &[catalog.to_be_bytes()],
    );
    let mirrors = mirrors(&store, config);
    assert!(ready_at(&mirrors, catalog, tid));
    (store, mirrors, catalog, tid, data)
}

/// Checks a reply against an answer of the test data.
pub fn same_reply(reply: &Reply, expected: &Json, what: &str) {
    assert_eq!(reply.rids, rids(&expected["r"]), "{what}: the rids");
    assert_eq!(Some(reply.len), expected["n"].as_i64(), "{what}: len()");
    assert_eq!(
        Some(reply.actual),
        expected["a"].as_i64(),
        "{what}: actual_result_count"
    );
}

/// Checks a reply, or a refusal, against an answer of the test data.
pub fn same_answer(got: &Result<Reply, Reason>, expected: &Json, what: &str) {
    if let Some(reason) = expected["f"].as_str() {
        assert_eq!(
            got.as_ref().map_err(|r| r.name()).err(),
            Some(reason),
            "{what}: the refusal"
        );
        return;
    }
    let reply = got
        .as_ref()
        .unwrap_or_else(|r| panic!("{what}: refused with {}", r.name()));
    same_reply(reply, expected, what);
}

/// Checks each plan of the data at `tid` against its answer number `at`.
pub fn check_answers(
    mirrors: &Mirrors,
    catalog: u64,
    tid: u64,
    data: &Json,
    at: usize,
    what: &str,
) {
    for (name, plan_json) in data["plans"].as_object().unwrap() {
        let got = mirrors
            .query(catalog, tid + 1, &plan(plan_json))
            .map_err(|f| f.reason);
        same_answer(
            &got,
            &data["answers"][name][at],
            &format!("{name} at {at}, {what}"),
        );
    }
}
