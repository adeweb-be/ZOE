//! The clauses of a text query, the deltas, and the mirrors of a store with
//! its text indexes.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use zoe_catalog::testing::TextOp;
use zoe_catalog::text::TextConfig;
use zoe_catalog::{Config, Hooks, Mirrors, Wire};
use zoe_core::Store;

use super::mirrors::mirrors;

/// The bound of each wait for a text index.
pub const WAIT: Duration = Duration::from_secs(30);

/// The bound of each wait in a test with more work for the threads: many
/// states, retries or vectors.
pub const LONG_WAIT: Duration = Duration::from_secs(60);

/// The oid of a catalog object that has no record.
pub const CATALOG: u64 = 0x100;

/// The str `v` on the wire.
pub fn s(v: &str) -> Wire {
    Wire::Str(v.into())
}

/// A map with str keys on the wire.
pub fn map(items: Vec<(&str, Wire)>) -> Wire {
    Wire::Map(items.into_iter().map(|(k, v)| (s(k), v)).collect())
}

/// An array of strs on the wire.
pub fn strs(words: &[&str]) -> Wire {
    Wire::Array(words.iter().map(|w| s(w)).collect())
}

/// The node of a text query for the words `words`.
pub fn atom(words: &[&str]) -> Wire {
    map(vec![("n", s("atom")), ("w", strs(words))])
}

/// The node of a text query for the documents of any node of `items`.
pub fn or(items: Vec<Wire>) -> Wire {
    map(vec![("n", s("or")), ("items", Wire::Array(items))])
}

/// The text clause of `text_query` on `index` with `q`.
pub fn clause_of(index: &str, q: Wire) -> Wire {
    clause_with(index, q, vec![], vec![], Wire::Nil)
}

/// The text clause of `text_query` on `index` with `q`, the indexes `cl`
/// that a transaction cleared, its staged texts `st` and the settings
/// `set`.
pub fn clause_with(index: &str, q: Wire, cl: Vec<&str>, st: Vec<Wire>, set: Wire) -> Wire {
    map(vec![
        ("i", s(index)),
        ("q", q),
        ("lg", Wire::Nil),
        ("cl", strs(&cl)),
        ("st", Wire::Array(st)),
        ("set", set),
    ])
}

/// The clause of a plan of `catalog_query`: the clause with `"k": "t"`.
pub fn plan_clause(index: &str, q: Wire) -> Wire {
    let Wire::Map(mut items) = clause_of(index, q) else {
        unreachable!()
    };
    items.insert(0, (s("k"), s("t")));
    Wire::Map(items)
}

/// The clause of a plan of `catalog_query` on the FieldIndex or the
/// KeywordIndex `index` with the keys `keys`.
pub fn field_clause(index: &str, keys: Vec<Wire>) -> Wire {
    map(vec![
        ("k", s("v")),
        ("i", s(index)),
        ("q", Wire::Array(keys)),
        ("and", Wire::Bool(false)),
        ("r", Wire::Nil),
        ("not", Wire::Array(vec![])),
    ])
}

/// The delta that gives `rid` the English text `text`.
pub fn set<'a>(index: &'a str, rid: i32, text: &'a str) -> TextOp<'a> {
    TextOp::Set {
        index,
        rid,
        language: "en",
        text,
    }
}

/// Starts the mirrors of `store`, with its text indexes in `dir`.
pub fn start(
    store: &Arc<Store>,
    dir: &Path,
    read_only: bool,
    wait: Duration,
    hooks: Hooks,
) -> Mirrors {
    let config = Config {
        wait,
        hooks,
        text: TextConfig {
            dir: Some(dir.to_owned()),
            read_only,
        },
        ..Config::default()
    };
    mirrors(store, config)
}

/// Starts the mirrors as `start` does, with no hook. A query waits for its
/// text index during `WAIT` at most.
pub fn start_plain(store: &Arc<Store>, dir: &Path) -> Mirrors {
    start(store, dir, false, WAIT, Hooks::default())
}

/// Waits until the text index of `catalog` holds the deltas up to `tid`,
/// during `wait` at most.
pub fn ready_at(mirrors: &Mirrors, catalog: u64, tid: u64, wait: Duration) {
    let texts = mirrors.texts().expect("the text indexes");
    assert!(
        texts.wait_for(catalog, wait, |c| c
            .is_some_and(|c| c.ready && c.tid >= tid)),
        "the index of {catalog:#x} reaches {tid:#x}: {:?}, {:?}",
        texts.state(catalog),
        texts.counts()
    );
}

/// A hook that counts the builds of the text indexes, and its count.
pub fn counted() -> (Hooks, Arc<AtomicUsize>) {
    let builds = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&builds);
    let hooks = Hooks {
        before_text_build: Some(Arc::new(move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
        })),
        ..Hooks::default()
    };
    (hooks, builds)
}
