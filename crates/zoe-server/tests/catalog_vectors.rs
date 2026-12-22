//! Acceptance test of the vector clause of `catalog_query` through `zoe
//! serve` (ADR 0073, section 6).
//!
//! A store holds a catalog of `zoe_catalog::testing` with a security index,
//! a text of each rid in `SearchableText`, the settings of the text index
//! in `zoe.text` and the policy of the vectors in `zoe.vectors`. The server
//! runs in the process with the stub provider; its follower puts the
//! vectors of each text.
//!
//! - Each plan with a vector clause, in each mode, gets the same reply
//!   through a raw client of the protocol and through `zoe-client`, and
//!   the mirrors of the process give that reply on the same store.
//! - A vector clause of a bad form gives the reason `plan`.
//! - On an encrypted store, a well-formed vector clause raises
//!   `Unsupported`.
//!
//! The extension module runs the native client of `zoe.zeo.ClientStorage`
//! against `zoe serve` in `python/zoedb/tests/test_zoe_catalog_vectors.py`.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use zoe_catalog::testing::{self, CatalogModel, IndexKind, TextOp};
use zoe_catalog::value::Val;
use zoe_catalog::{Hooks, Mirrors};
use zoe_client::{Client, Error};
use zoe_core::crypt::WrappingKey;
use zoe_core::{Oid, Store, Tid};
use zoe_server::serve::{Server, StorageOptions};

#[path = "common/catalog.rs"]
mod catalog;
mod common;
#[path = "common/native.rs"]
mod native;

// The watch of the tests of `zoe-vectors`: a test past its bound ends the
// process with the names of its threads.
#[path = "../../zoe-vectors/tests/watch/mod.rs"]
mod watch;

use catalog::{
    POLICY, QUERY_AND_TEXT, SECURITY, UNSUPPORTED, atom, get, keys, kind, map,
    mirrors_with_vectors, rids_of, s, set_policy, sorted_plan, start_storage, stub, value_of,
    wire_of,
};
use common::keys::{key, open_encrypted};
use common::{Conn, Value, fresh_dir, open_store, p64, u64_of};
use watch::watchdog;

/// The longest wait of a test for the server.
const WAIT: Duration = Duration::from_secs(60);

const INDEX: &str = "SearchableText";
const RIDS: std::ops::Range<i32> = 1000..1012;

fn allowed(rid: i32) -> bool {
    rid % 3 != 0
}

/// The text of `rid`: three sentences, with words of the queries in some.
fn text(rid: i32) -> String {
    let words = match rid % 4 {
        0 => "kalo mite",
        1 => "kalo",
        2 => "mite ruso",
        _ => "tavo pelo",
    };
    format!(
        "Item {rid} opens with plain words. Then it holds {words} in its middle \
         line. The last line of item {rid} closes the text."
    )
}

fn security() -> Value {
    keys(SECURITY, &["Anonymous"])
}

fn text_clause(word: &str) -> Value {
    catalog::text_clause(INDEX, atom(&[word]))
}

/// A vector clause with the keys `items` over `k`.
fn vector(items: Vec<(&str, Value)>) -> Value {
    let mut all = vec![("k", s("e"))];
    all.extend(items);
    map(all)
}

/// A plan with `clauses`, the sort `sort`, the batch size `bz` and the
/// columns `getId` of the first `rn` rids.
fn plan(clauses: Vec<Value>, sort: Option<&str>, bz: Option<i64>, rn: i64) -> Value {
    sorted_plan(clauses, sort, bz, Some(&["getId"]), rn)
}

/// The plans that each path answers, in each mode.
fn plans() -> Vec<Value> {
    vec![
        plan(
            vec![
                security(),
                vector(vec![
                    ("m", s("vector")),
                    ("q", s("kalo mite")),
                    ("ps", Value::from(2)),
                ]),
            ],
            None,
            None,
            4,
        ),
        plan(
            vec![
                security(),
                text_clause("kalo"),
                vector(vec![
                    ("m", s("hybrid")),
                    ("q", s("kalo")),
                    ("n", Value::from(5)),
                    ("ps", Value::from(3)),
                    ("c", Value::from(10)),
                ]),
            ],
            None,
            Some(4),
            10,
        ),
        plan(
            vec![
                security(),
                text_clause("mite"),
                vector(vec![("m", s("bm25")), ("ps", Value::from(2))]),
            ],
            None,
            None,
            10,
        ),
        plan(
            vec![
                keys("portal_type", &["Document"]),
                vector(vec![
                    ("m", s("vector")),
                    ("seed", Value::from(1001)),
                    ("ps", Value::from(1)),
                ]),
            ],
            None,
            None,
            10,
        ),
        plan(
            vec![
                security(),
                vector(vec![("m", s("vector")), ("q", s("ruso"))]),
            ],
            Some("portal_type"),
            None,
            3,
        ),
    ]
}

/// The plans whose vector clause has a bad form.
fn bad_plans() -> Vec<Value> {
    let q = || ("q", s("kalo"));
    vec![
        plan(
            vec![
                vector(vec![("m", s("vector")), q()]),
                vector(vec![("m", s("vector")), q()]),
            ],
            None,
            None,
            0,
        ),
        plan(
            vec![text_clause("kalo"), vector(vec![("m", s("vector")), q()])],
            None,
            None,
            0,
        ),
        plan(vec![vector(vec![("m", s("hybrid")), q()])], None, None, 0),
        plan(
            vec![vector(vec![("m", s("vector")), q(), ("n", Value::from(0))])],
            None,
            None,
            0,
        ),
        plan(
            vec![vector(vec![
                ("m", s("vector")),
                q(),
                ("seed", Value::from(1000)),
            ])],
            None,
            None,
            0,
        ),
    ]
}

/// Make the store in `path`: the catalog, its texts, the settings of its
/// text index and its policy. Return the oid of the catalog.
fn prepare(path: &Path, key: Option<&WrappingKey>) -> u64 {
    let store = match key {
        None => open_store(path),
        Some(key) => open_encrypted(path, key),
    };
    let mut model = CatalogModel::new(
        10,
        &[
            ("portal_type", IndexKind::Field),
            (SECURITY, IndexKind::Keyword),
        ],
        &["getId"],
    );
    for rid in RIDS {
        let role = if allowed(rid) { "Anonymous" } else { "Reader" };
        model.catalog(
            rid,
            &format!("/site/item-{rid}"),
            &[
                ("portal_type", Val::Str(kind(rid).into())),
                (SECURITY, Val::List(vec![Val::Str(role.into())].into())),
                ("getId", Val::Str(format!("item-{rid}").into())),
            ],
        );
    }
    testing::commit(&store, &model.records(), &[model.key()], &[]).unwrap();
    let catalog = model.oid();
    let texts: Vec<(i32, String)> = RIDS.map(|rid| (rid, text(rid))).collect();
    let ops: Vec<TextOp<'_>> = texts
        .iter()
        .map(|(rid, text)| TextOp::Set {
            index: INDEX,
            rid: *rid,
            language: "en",
            text,
        })
        .collect();
    let settings = catalog::settings(INDEX);
    testing::commit_text(&store, catalog, &ops, Some(&settings), false).unwrap();
    set_policy(&store, catalog, POLICY);
    catalog
}

/// Start the server of the store in `path` with the stub provider.
fn start(path: &Path, key: Option<&WrappingKey>) -> Server {
    let mut storage = StorageOptions::new("1", path).embedding(stub());
    if let Some(key) = key {
        storage = storage.encryption_key(key.clone());
    }
    start_storage(storage)
}

fn client(addr: SocketAddr) -> Conn {
    Conn::open_with(addr, "1", false, QUERY_AND_TEXT)
}

/// Open a client of `zoe-client` on the storage `1` of `addr`.
async fn native(addr: SocketAddr) -> Client {
    native::open(addr, QUERY_AND_TEXT, false).await
}

/// Tell if `reply` answers the first plan of `plans` with each allowed rid
/// and no pending text: the follower put each vector.
fn settled(reply: &Value) -> bool {
    get(reply, "f").is_none()
        && get(reply, "e").is_none()
        && get(reply, "pd").and_then(Value::as_u64) == Some(0)
        && rids_of(reply).len() == RIDS.filter(|r| allowed(*r)).count()
}

/// Start the mirrors of `store` in the process, with the text index, the
/// index holder and the follower with the stub provider, as `zoe serve`
/// starts them.
fn in_process(store: &Arc<Store>, dir: &Path) -> Mirrors {
    mirrors_with_vectors(store, dir, Hooks::default())
}

/// The value of `catalog_query` through `conn` until `done` holds for it,
/// at most `WAIT`.
fn query_until(
    conn: &mut Conn,
    catalog: u64,
    tid: u64,
    plan: &Value,
    done: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = Instant::now() + WAIT;
    loop {
        let reply = conn
            .call(
                "catalog_query",
                vec![p64(catalog), p64(tid), plan.clone(), Value::Nil],
            )
            .unwrap();
        if done(&reply) || Instant::now() > deadline {
            return reply;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn zoe_serve_and_zoe_client_give_the_replies_of_the_process() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-catalog-same");
    let path = dir.join("store");
    let catalog = prepare(&path, None);
    let server = start(&path, None);
    let mut conn = client(server.addr());
    let tid = u64_of(&conn.call("lastTransaction", vec![]).unwrap()) + 1;
    let plans = plans();
    let first = query_until(&mut conn, catalog, tid, &plans[0], settled);
    assert!(settled(&first), "the follower put each vector: {first:?}");

    let mut served = Vec::new();
    for plan in &plans {
        let reply = query_until(&mut conn, catalog, tid, plan, |r| {
            get(r, "f").is_none() && get(r, "e").is_none()
        });
        assert!(get(&reply, "r").is_some(), "{reply:?}");
        for rid in rids_of(&reply) {
            if get(plan, "c").unwrap().as_array().unwrap()[0] == security() {
                assert!(allowed(rid), "a refused rid {rid} in {reply:?}");
            }
        }
        served.push(reply);
    }
    // The keys of each mode.
    let vector_reply = &served[0];
    assert!(get(vector_reply, "sc").is_some());
    assert!(get(vector_reply, "ps").is_some());
    assert_eq!(get(vector_reply, "vx"), None);
    let hybrid_reply = &served[1];
    assert_eq!(rids_of(hybrid_reply).len(), 4, "the batch of 4");
    assert_eq!(get(hybrid_reply, "pd").and_then(Value::as_u64), Some(0));
    let bm25_reply = &served[2];
    assert_eq!(get(bm25_reply, "pd"), None);
    let seed_reply = &served[3];
    let seeded = rids_of(seed_reply);
    assert!(!seeded.is_empty());
    assert!(!seeded.contains(&1001), "the seed is never a hit");
    assert!(seeded.iter().all(|r| kind(*r) == "Document"));
    let sorted = &served[4];
    assert_eq!(get(sorted, "sc"), None, "no score with a sort");
    assert_eq!(get(sorted, "ps"), None, "no passages without ps");

    // A clause of a bad form gives the reason `plan`.
    for plan in bad_plans() {
        let reply = conn
            .call(
                "catalog_query",
                vec![p64(catalog), p64(tid), plan.clone(), Value::Nil],
            )
            .unwrap();
        assert_eq!(
            get(&reply, "f").and_then(Value::as_str),
            Some("plan"),
            "{plan:?}"
        );
    }

    // `zoe-client` gets the same replies.
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let native = native(server.addr()).await;
        for (plan, reply) in plans.iter().zip(&served) {
            let got = native
                .catalog_query(Oid(catalog), Tid(tid), plan.clone(), Value::Nil)
                .await
                .unwrap();
            assert_eq!(&got, reply, "zoe-client: {plan:?}");
        }
        for plan in bad_plans() {
            let got = native
                .catalog_query(Oid(catalog), Tid(tid), plan, Value::Nil)
                .await
                .unwrap();
            assert_eq!(get(&got, "f").and_then(Value::as_str), Some("plan"));
        }
        native.close().await;
    });
    drop(conn);
    server.stop();

    // The mirrors of the process give the same replies on the same store.
    let store = Arc::new(open_store(&path));
    let mirrors = in_process(&store, &path);
    let deadline = Instant::now() + WAIT;
    let local = |plan: &Value| {
        let answer = mirrors.query_wire(catalog, tid, &wire_of(plan)).unwrap();
        value_of(zoe_catalog::encode_reply(tid, &answer))
    };
    while !settled(&local(&plans[0])) {
        assert!(
            Instant::now() < deadline,
            "the mirrors of the process settle"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    for (plan, reply) in plans.iter().zip(&served) {
        assert_eq!(&local(plan), reply, "in the process: {plan:?}");
    }
    for plan in bad_plans() {
        let reply = local(&plan);
        assert_eq!(get(&reply, "f").and_then(Value::as_str), Some("plan"));
    }
    mirrors.stop();
}

#[test]
fn a_vector_clause_on_an_encrypted_store_raises_unsupported() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-catalog-encrypted");
    let path = dir.join("store");
    let key = key();
    let catalog = prepare(&path, Some(&key));
    let server = start(&path, Some(&key));
    let mut conn = client(server.addr());
    let tid = u64_of(&conn.call("lastTransaction", vec![]).unwrap()) + 1;
    let plans = plans();
    // The modes `vector` and `hybrid`, and the seed.
    let refused = [&plans[0], &plans[1], &plans[3]];
    for plan in refused {
        let fault = conn
            .call(
                "catalog_query",
                vec![p64(catalog), p64(tid), plan.clone(), Value::Nil],
            )
            .unwrap_err();
        assert_eq!(fault.class, UNSUPPORTED, "{fault:?}");
    }
    // A clause of a bad form still gives the reason `plan`.
    let reply = conn
        .call(
            "catalog_query",
            vec![p64(catalog), p64(tid), bad_plans()[0].clone(), Value::Nil],
        )
        .unwrap();
    assert_eq!(get(&reply, "f").and_then(Value::as_str), Some("plan"));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let native = native(server.addr()).await;
        for plan in refused {
            match native
                .catalog_query(Oid(catalog), Tid(tid), plan.clone(), Value::Nil)
                .await
            {
                Err(Error::Server { class, .. }) => assert_eq!(class, UNSUPPORTED),
                other => panic!("not Unsupported: {other:?}"),
            }
        }
        native.close().await;
    });
    drop(conn);
    server.stop();
}
