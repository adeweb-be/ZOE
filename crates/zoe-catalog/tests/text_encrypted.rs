//! An encrypted store has no text index (ADR 0065, section 10): the
//! mirrors start no text index and make no `text/`, `text_query` and
//! `text_info` give `Unsupported`, and a rebuild writes nothing. The texts
//! stay in the store as sealed deltas.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use zoe_catalog::testing::{self, TextOp};
use zoe_catalog::text::{CallError, CatalogSettings, IndexSettings, TextConfig, engine, rebuild};
use zoe_catalog::{Config, Mirrors, Opener, Reads, Wire};
use zoe_core::crypt::WrappingKey;
use zoe_core::testing::fresh_dir;
use zoe_core::{Options, Store};

const CATALOG: u64 = 0x100;
const WAIT: Duration = Duration::from_secs(30);

fn start(store: &Arc<Store>, dir: &Path) -> Mirrors {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
    let config = Config {
        wait: WAIT,
        text: TextConfig {
            dir: Some(dir.to_owned()),
            read_only: false,
        },
        ..Config::default()
    };
    Mirrors::start(open, store.last_transaction().0, config)
}

fn s(v: &str) -> Wire {
    Wire::Str(v.into())
}

/// The text clause on `Title` for the word `word`, without the key `k`.
fn word(word: &str) -> Wire {
    let atom = Wire::Map(vec![
        (s("n"), s("atom")),
        (s("w"), Wire::Array(vec![s(word)])),
    ]);
    Wire::Map(vec![
        (s("i"), s("Title")),
        (s("q"), atom),
        (s("lg"), Wire::Nil),
        (s("cl"), Wire::Array(vec![])),
        (s("st"), Wire::Array(vec![])),
        (s("set"), Wire::Nil),
    ])
}

fn unsupported<T: std::fmt::Debug>(answer: Result<T, CallError>) -> String {
    match answer {
        Err(CallError::Unsupported(why)) => why,
        other => panic!("not Unsupported: {other:?}"),
    }
}

#[test]
fn an_encrypted_store_starts_no_text_index_and_refuses_text_queries() {
    let dir = fresh_dir("text-encrypted");
    let key = WrappingKey::parse("ab".repeat(32).as_bytes()).unwrap();
    let options = Options {
        encryption_key: Some(key),
        ..Options::default()
    };
    let store = Arc::new(Store::open_with(dir.path(), options).unwrap());
    assert!(store.is_encrypted());
    let mut settings = CatalogSettings::default();
    settings
        .indexes
        .insert("Title".into(), IndexSettings::enhanced(&["en"]));
    // The core takes a text delta of an encrypted store: a sealed frame.
    let ops = [TextOp::Set {
        index: "Title",
        rid: 1,
        language: "en",
        text: "kalo",
    }];
    testing::commit_text(&store, CATALOG, &ops, Some(&settings), true).unwrap();

    let mirrors = start(&store, dir.path());
    assert!(mirrors.texts().is_none());
    let tid = store.last_transaction().0 + 1;
    let why = unsupported(engine::text_query(
        mirrors.texts(),
        &store,
        CATALOG,
        tid,
        &word("kalo"),
        &Wire::Nil,
    ));
    assert!(why.contains("encrypted"), "{why}");
    unsupported(engine::text_info(
        mirrors.texts(),
        &store,
        CATALOG,
        "Title",
        tid,
        Some(1),
    ));
    let why = rebuild::catalogs(&store, None).unwrap_err();
    assert!(why.contains("encrypted"), "{why}");
    let why = rebuild::rebuild(&store, dir.path(), CATALOG, &settings, &|_| {}).unwrap_err();
    assert!(why.contains("encrypted"), "{why}");
    mirrors.stop();
    assert!(!dir.path().join("text").exists());
}
