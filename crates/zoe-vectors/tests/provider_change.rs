//! Acceptance test of a change of the provider behind a model id that stops
//! before the end of its pass (ADR 0072, amendment "the marks of a pass").
//!
//! - After a pass of the provider B that stopped, a pass of the provider A
//!   gives every text a vector of A.
//! - A first pass that stopped tells its provider: the same provider goes
//!   on, and another one embeds every text again.
//! - The marks tell the providers also when the consumer of the old
//!   provider goes during the pass.
//! - A text that the new provider refuses keeps no vector of the old one.
//! - A pass of the new provider takes no vector from an earlier delta of a
//!   text: not after a change of the cut, and not for a text that the
//!   provider refused before.
//! - After a crash at any moment of a pass, a pass of either provider gives
//!   every text a vector of that provider, and no mark stays.
//! - An index that opens in the middle of a pass reads the vectors of the
//!   store, and loads after the pass, also with two dimensions.
//! - An index that two dimensions made unavailable loads after the pass.
//! - An index does not open on the file of the old provider when the process
//!   ended before the holder took a put of the new one. A rebuild of the
//!   index with no holder writes the same file as the holder.
//! - A new fork opens on the file of its base with no load from the store,
//!   when the file has the provider that the rows of the base name, and a put
//!   of another provider drops the index. It takes no file of another
//!   provider, no file during a pass of the base, and no file below a base
//!   of another provider.
//! - The first pass of a fork embeds every text again when a row of a base
//!   names another provider, and writes to the fork alone. With the provider
//!   of the base, it embeds only the texts that the fork changed.
//!
//! Each text is one passage, except where a test gives another cut. Each
//! vector has one component of 1, at the axis of its provider, so a vector
//! tells its provider.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use roaring::RoaringBitmap;
use zoe_core::testing::fresh_dir;
use zoe_core::vfs::MemVfs;
use zoe_core::{Flavour, Oid, Passage, Store, Tid, VectorEncoding};
use zoe_vectors::builtin::{Settings, file};
use zoe_vectors::follower::{Config, Engine, MARKS, Model, Name};
use zoe_vectors::index::{
    Answer, Hints, Holder, HolderConfig, IndexCounts, Opener, Prefilter, Put, Query, StoreRef,
    Want, key,
};
use zoe_vectors::policy::Policy;
use zoe_vectors::rebuild::{self, Catalog};
use zoe_vectors::{EmbedError, Outcome, Provider, Refusal, Role, Stop};

mod watch;

use watch::watchdog;

const CATALOG: u64 = 0x100;
const INDEX: &str = "SearchableText";
const MODEL: &str = "model-a";
const POLICY: &str = r#"{"models": ["model-a"]}"#;
const WAIT: Duration = Duration::from_secs(120);

/// The texts that one chunk of a pass reads.
const CHUNK: i32 = 256;

/// A provider of the model `MODEL`: each vector has a component of 1 at
/// `axis`.
struct Axis {
    axis: usize,
    dimension: usize,
    /// The texts of one call.
    batch: usize,
    /// The provider refuses the texts that hold this word.
    refuses: Option<&'static str>,
    /// The calls that still work.
    calls: AtomicUsize,
    /// The texts that got a vector.
    embedded: AtomicUsize,
}

impl Axis {
    fn new(axis: usize, dimension: usize, batch: usize) -> Axis {
        Axis {
            axis,
            dimension,
            batch,
            refuses: None,
            calls: AtomicUsize::new(usize::MAX),
            embedded: AtomicUsize::new(0),
        }
    }

    /// Fail each call after `calls` more calls.
    fn stop_after(self, calls: usize) -> Axis {
        self.calls.store(calls, Ordering::SeqCst);
        self
    }

    fn refuse(mut self, word: &'static str) -> Axis {
        self.refuses = Some(word);
        self
    }

    fn vector(&self) -> Vec<f32> {
        let mut vector = vec![0.0; self.dimension];
        vector[self.axis] = 1.0;
        vector
    }

    fn embedded(&self) -> usize {
        self.embedded.load(Ordering::SeqCst)
    }

    /// The provider as the follower takes it. Its identity is its axis.
    fn model_of(self: &Arc<Axis>) -> Model {
        Model {
            provider: Arc::clone(self) as Arc<dyn Provider>,
            identity: format!(r#"{{"axis":{}}}"#, self.axis),
            read_identity: None,
        }
    }
}

impl Provider for Axis {
    fn model(&self) -> &str {
        MODEL
    }

    fn dimension(&self) -> Option<usize> {
        Some(self.dimension)
    }

    fn max_batch(&self) -> usize {
        self.batch
    }

    fn embed(&self, _: Role, texts: &[&str], _: &Stop) -> Result<Vec<Outcome>, EmbedError> {
        let left = self
            .calls
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |c| c.checked_sub(1));
        if left.is_err() {
            return Err(EmbedError::Unavailable("the test stops the pass".into()));
        }
        Ok(texts
            .iter()
            .map(|text| {
                if self.refuses.is_some_and(|word| text.contains(word)) {
                    return Err(Refusal {
                        reason: "the test refuses the text".into(),
                    });
                }
                self.embedded.fetch_add(1, Ordering::SeqCst);
                Ok(self.vector())
            })
            .collect())
    }
}

/// The text of `rid`.
fn text(rid: i32) -> String {
    format!("the text number{rid}")
}

/// Commit the registration and the policy of the catalog, and the texts of
/// the rids 1 to `rids`.
fn fill(store: &Store, rids: i32) {
    let before = Tid(store.last_transaction().0 + 1);
    let key = CATALOG.to_be_bytes();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for (name, value) in [("zoe.catalog", ""), ("zoe.vectors", POLICY)] {
        txn.kv_set(Flavour::Durable, name, &key, value.as_bytes(), None)
            .unwrap();
    }
    for rid in 1..=rids {
        txn.text_set(Oid(CATALOG), INDEX, rid, "en", &text(rid), before)
            .unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// A policy that cuts `EDITED` into two passages.
const SHORT: &str = r#"{"models": ["model-a"], "size": 30, "overlap": 0}"#;

/// A text of one sentence, and the text of an edit that adds one.
const FIRST: &str = "The first sentence stays.";
const EDITED: &str = "The first sentence stays. The second one is new.";

/// Commit the policy `policy` of the catalog.
fn set_policy(store: &Store, policy: &str) {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.kv_set(
        Flavour::Durable,
        "zoe.vectors",
        &CATALOG.to_be_bytes(),
        policy.as_bytes(),
        None,
    )
    .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// Commit the text `text` of the rid 1.
fn set_text(store: &Store, text: &str) {
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.text_set(Oid(CATALOG), INDEX, 1, "en", text, before)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// The passages of the live text of the rid 1, each with the axis of its
/// vector.
fn passages(store: &Store) -> Vec<(String, usize)> {
    let before = Tid(store.last_transaction().0 + 1);
    let (tid, live) = store
        .text_delta_before(Oid(CATALOG), INDEX, 1, before)
        .unwrap()
        .unwrap();
    let rows = store.vectors(Oid(CATALOG), INDEX, 1, tid, MODEL).unwrap();
    rows.iter()
        .map(|row| {
            let vector = row.components.to_f32();
            (
                live.text[row.start as usize..row.end as usize].to_owned(),
                vector.iter().position(|x| *x == 1.0).unwrap(),
            )
        })
        .collect()
}

/// The two passages of `EDITED` in the policy `SHORT`, with vectors of the
/// provider `axis`.
fn both(axis: usize) -> Vec<(String, usize)> {
    vec![
        (FIRST.to_owned(), axis),
        ("The second one is new.".to_owned(), axis),
    ]
}

/// The follower of a process that starts with `provider`. It hands its puts
/// to `holder`.
fn follower(provider: &Arc<Axis>, holder: Option<&Arc<Holder>>) -> Engine {
    let handed = holder.map(|holder| {
        let holder = Arc::downgrade(holder);
        Arc::new(move |put: &Put| {
            if let Some(holder) = holder.upgrade() {
                holder.handed(put.clone());
            }
        }) as zoe_vectors::follower::Handed
    });
    let config = Config {
        models: vec![provider.model_of()],
        handed,
        log: Some(Arc::new(|_, _| {})),
        ..Config::default()
    };
    Engine::new(config, Arc::default())
}

/// Start a follower with `provider`, and run one round of it.
fn run(store: &Store, provider: &Arc<Axis>) {
    follower(provider, None).round(store, store.last_transaction());
}

/// The providers of the live texts of the rids 1 to `rids`: the axis of
/// the vector of each text, `None` for a text with no vector.
fn axes(store: &Store, rids: i32) -> Vec<Option<usize>> {
    let before = Tid(store.last_transaction().0 + 1);
    (1..=rids)
        .map(|rid| {
            let (tid, _) = store
                .text_delta_before(Oid(CATALOG), INDEX, rid, before)
                .unwrap()
                .unwrap();
            let rows = store.vectors(Oid(CATALOG), INDEX, rid, tid, MODEL).unwrap();
            assert!(rows.len() <= 1, "rid {rid}: one passage");
            let vector = rows.first()?.components.to_f32();
            Some(vector.iter().position(|x| *x == 1.0).unwrap())
        })
        .collect()
}

/// The count of the texts whose vector comes from `axis`.
fn count(found: &[Option<usize>], axis: usize) -> usize {
    found.iter().filter(|a| **a == Some(axis)).count()
}

/// Check that the pass of `provider` ended: its consumer is the only row
/// of the follower.
fn ended(store: &Store, provider: &Arc<Axis>, what: &str) {
    let rows = store.outbox_consumers().unwrap();
    assert_eq!(rows.len(), 1, "{what}: {rows:?}");
    assert_eq!(rows[0].topic, "", "{what}: a mark stays");
    let name = Name::parse(&rows[0].name).unwrap();
    assert_eq!(name.provider, provider.model_of().fingerprint(), "{what}");
}

/// The count of the marks of the store.
fn marks(store: &Store) -> usize {
    let rows = store.outbox_consumers().unwrap();
    rows.iter().filter(|c| c.topic == MARKS).count()
}

#[test]
fn a_pass_of_another_provider_that_stops_leaves_no_vector_after_the_next_pass() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let rids = CHUNK + 44;
    fill(&store, rids);
    let a = Arc::new(Axis::new(0, 4, 256));
    run(&store, &a);
    assert_eq!(count(&axes(&store, rids), 0), rids as usize);
    ended(&store, &a, "the first pass of A");

    // The pass of B stops after one chunk.
    let b = Arc::new(Axis::new(1, 4, 256).stop_after(1));
    run(&store, &b);
    let found = axes(&store, rids);
    assert_eq!((count(&found, 1), count(&found, 0)), (CHUNK as usize, 44));
    assert_eq!(marks(&store), 2, "a mark for each provider");

    let again = Arc::new(Axis::new(0, 4, 256));
    run(&store, &again);
    assert_eq!(count(&axes(&store, rids), 0), rids as usize);
    ended(&store, &again, "A again");
    // The next start with A steps from its consumer.
    run(&store, &again);
    assert_eq!(again.embedded(), rids as usize);
}

#[test]
fn a_first_pass_that_stopped_tells_its_provider() {
    let rids = CHUNK + 44;
    for axis in [0, 1] {
        let store = Store::open_vfs(MemVfs::new()).unwrap();
        fill(&store, rids);
        run(&store, &Arc::new(Axis::new(0, 4, 256).stop_after(1)));
        assert_eq!(count(&axes(&store, rids), 0), CHUNK as usize);

        let next = Arc::new(Axis::new(axis, 4, 256));
        run(&store, &next);
        assert_eq!(count(&axes(&store, rids), axis), rids as usize);
        ended(&store, &next, "the next pass");
        let texts = if axis == 0 { 44 } else { rids as usize };
        assert_eq!(next.embedded(), texts, "the provider {axis}");
    }
}

#[test]
fn the_marks_tell_the_providers_when_the_old_consumer_goes_during_the_pass() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let rids = CHUNK + 44;
    fill(&store, rids);
    let a = Arc::new(Axis::new(0, 4, 256));
    run(&store, &a);
    let old = store.outbox_consumers().unwrap()[0].name.clone();
    run(&store, &Arc::new(Axis::new(1, 4, 256).stop_after(1)));
    assert!(store.feed_unsubscribe(&old).unwrap());

    let b = Arc::new(Axis::new(1, 4, 256));
    run(&store, &b);
    assert_eq!(count(&axes(&store, rids), 1), rids as usize);
    ended(&store, &b, "the pass of B");
}

#[test]
fn a_text_that_the_new_provider_refuses_keeps_no_vector_of_the_old_one() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    fill(&store, 3);
    run(&store, &Arc::new(Axis::new(0, 4, 256)));
    let b = Arc::new(Axis::new(1, 4, 256).refuse("number2"));
    run(&store, &b);
    assert_eq!(axes(&store, 3), [Some(1), None, Some(1)]);
    ended(&store, &b, "the pass of B");
}

#[test]
fn a_pass_after_a_change_of_the_cut_takes_no_vector_of_an_earlier_delta() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    fill(&store, 0);
    let a = Arc::new(Axis::new(0, 4, 256));
    set_text(&store, FIRST);
    run(&store, &a);
    set_text(&store, EDITED);
    run(&store, &a);
    // The pass of B embeds the edited text again. The delta before it keeps
    // the vector of A for the first sentence.
    let b = Arc::new(Axis::new(1, 4, 256));
    run(&store, &b);
    ended(&store, &b, "the pass of B");
    assert_eq!(passages(&store), [(EDITED.to_owned(), 1)]);

    set_policy(&store, SHORT);
    run(&store, &b);
    ended(&store, &b, "the pass of the new cut");
    assert_eq!(passages(&store), both(1));
}

#[test]
fn a_pass_takes_no_vector_of_an_earlier_delta_for_a_text_that_was_refused() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    fill(&store, 0);
    set_policy(&store, SHORT);
    let a = Arc::new(Axis::new(0, 4, 256));
    set_text(&store, FIRST);
    run(&store, &a);
    set_text(&store, EDITED);
    run(&store, &a);
    assert_eq!(passages(&store), both(0));
    let refuses = Arc::new(Axis::new(1, 4, 256).refuse("second"));
    run(&store, &refuses);
    ended(&store, &refuses, "the pass of B");
    assert_eq!(passages(&store), []);

    // The next pass of B, which takes the text now.
    let name = store.outbox_consumers().unwrap()[0].name.clone();
    assert!(store.feed_unsubscribe(&name).unwrap());
    let b = Arc::new(Axis::new(1, 4, 256));
    run(&store, &b);
    ended(&store, &b, "the next pass of B");
    assert_eq!(passages(&store), both(1));
}

#[test]
fn a_crash_at_any_moment_of_a_pass_mixes_no_provider_after_the_next_pass() {
    let built = MemVfs::new();
    {
        let store = Store::open_vfs(built.clone()).unwrap();
        fill(&store, 3);
        run(&store, &Arc::new(Axis::new(0, 4, 1)));
    }
    // A whole pass of B, with a call and a put for each text.
    let vfs = built.durable_copy();
    {
        let store = Store::open_vfs(vfs.clone()).unwrap();
        run(&store, &Arc::new(Axis::new(1, 4, 1)));
        assert_eq!(axes(&store, 3), [Some(1); 3]);
    }
    let images = vfs.crash_images();
    // The images of one moment stand side by side: a step over them keeps
    // the images of every part of the pass.
    let every = images.len() / 400 + 1;
    let mut stopped = 0;
    for image in images.iter().step_by(every) {
        for axis in [0, 1] {
            let store = Store::open_vfs(image.vfs())
                .unwrap_or_else(|e| panic!("{image:?} does not open: {e}"));
            stopped += usize::from(marks(&store) > 0);
            let next = Arc::new(Axis::new(axis, 4, 256));
            run(&store, &next);
            let what = format!("{image:?}, the provider {axis}");
            assert_eq!(axes(&store, 3), [Some(axis); 3], "{what}");
            ended(&store, &next, &what);
        }
    }
    assert!(stopped > 0, "no image in the middle of the pass");
}

/// The settings of a holder on the store directory `dir`.
fn config(dir: &Path) -> HolderConfig {
    HolderConfig {
        dir: Some(dir.to_owned()),
        wait: WAIT,
        ..HolderConfig::default()
    }
}

/// Start a holder on `store`, as the start of a process does.
fn start(store: &Arc<Store>, dir: &Path) -> Arc<Holder> {
    let weak = Arc::downgrade(store);
    let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn StoreRef>));
    Arc::new(Holder::start(open, store.last_transaction().0, config(dir)))
}

/// Wait until the index of `holder` passes `test`.
fn wait_for(holder: &Holder, what: &str, test: impl Fn(&IndexCounts) -> bool) {
    assert!(
        holder.wait_for(WAIT, |counts| counts.iter().any(&test)),
        "{what}: {:?}",
        holder.counts()
    );
}

/// Search every text with the query vector of `provider`.
fn search(store: &Store, holder: &Holder, provider: &Axis) -> Answer {
    search_in(store, holder, provider, Prefilter::All)
}

/// Search the texts of `prefilter` with the query vector of `provider`.
fn search_in(store: &Store, holder: &Holder, provider: &Axis, prefilter: Prefilter<'_>) -> Answer {
    holder
        .search(&Query {
            catalog: CATALOG,
            index: None,
            model: None,
            vector: &provider.vector(),
            want: Want {
                k: 100,
                passages: 1,
            },
            prefilter,
            hints: Hints::default(),
            before: store.last_transaction().0 + 1,
        })
        .unwrap()
}

/// Check that a search with a query vector of `provider` gives `texts`
/// texts, each with a vector of `provider`.
fn finds(store: &Store, holder: &Holder, provider: &Axis, texts: usize, what: &str) {
    let answer = search(store, holder, provider);
    assert_eq!(answer.hits.len(), texts, "{what}");
    for hit in &answer.hits {
        assert!(hit.score > 0.99, "{what}: {hit:?}");
    }
}

/// The texts of the tests of the holder, in calls of 4 texts.
const TEXTS: i32 = 12;

/// A store in `dir` with `TEXTS` texts, the vectors of the provider `a`,
/// and a pass of `b` that stopped before its end, each with a holder that
/// stopped.
fn stopped_pass(dir: &Path, a: &Arc<Axis>, b: &Arc<Axis>) -> Arc<Store> {
    let store = Arc::new(Store::open(dir).unwrap());
    fill(&store, TEXTS);
    let all = TEXTS as usize;
    let holder = start(&store, dir);
    follower(a, Some(&holder)).round(&store, store.last_transaction());
    wait_for(&holder, "the first pass", |c| {
        c.state == "ready" && c.rids == all
    });
    finds(&store, &holder, a, all, "the first pass");
    holder.stop();

    let holder = start(&store, dir);
    follower(b, Some(&holder)).round(&store, store.last_transaction());
    wait_for(&holder, "the pass of B stopped", |c| c.state == "dropped");
    holder.stop();
    let found = axes(&store, TEXTS);
    assert!(count(&found, a.axis) > 0 && count(&found, b.axis) > 0);
    store
}

#[test]
fn an_index_that_opens_in_the_middle_of_a_pass_of_two_dimensions_is_ready_after_it() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-two-dimensions");
    let a = Arc::new(Axis::new(0, 4, 4));
    let stops = Arc::new(Axis::new(1, 8, 4).stop_after(1));
    let store = stopped_pass(dir.path(), &a, &stops);

    // The next start with B: the queries read the vectors of B that the
    // store holds, then the pass ends and the index loads.
    let holder = start(&store, dir.path());
    let b = Arc::new(Axis::new(1, 8, 4));
    wait_for(&holder, "the open", |c| c.state == "dropped");
    finds(&store, &holder, &b, 4, "in the middle of the pass");
    follower(&b, Some(&holder)).round(&store, store.last_transaction());
    ended(&store, &b, "the pass of B");
    let all = TEXTS as usize;
    wait_for(&holder, "after the pass", |c| {
        c.state == "ready" && c.rids == all
    });
    finds(&store, &holder, &b, all, "after the pass");
    holder.stop();
}

#[test]
fn an_index_that_opens_after_a_return_to_the_old_provider_holds_its_vectors_alone() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-return");
    let a = Arc::new(Axis::new(0, 4, 4));
    let stops = Arc::new(Axis::new(1, 4, 4).stop_after(1));
    let store = stopped_pass(dir.path(), &a, &stops);

    let holder = start(&store, dir.path());
    follower(&a, Some(&holder)).round(&store, store.last_transaction());
    ended(&store, &a, "the pass of A");
    let all = TEXTS as usize;
    wait_for(&holder, "after the pass", |c| {
        c.state == "ready" && c.rids == all
    });
    finds(&store, &holder, &a, all, "after the pass");
    holder.stop();
}

#[test]
fn an_index_that_two_dimensions_made_unavailable_loads_after_the_pass() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-unavailable");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    fill(&store, TEXTS);
    run(&store, &Arc::new(Axis::new(0, 4, 4)));
    // The vector of one text has another dimension, and no mark tells it.
    let b = Arc::new(Axis::new(1, 8, 4));
    store
        .vector_put(
            Oid(CATALOG),
            INDEX,
            TEXTS,
            store.last_transaction(),
            MODEL,
            &[Passage {
                start: 0,
                end: text(TEXTS).len() as u32,
                vector: &b.vector(),
            }],
            VectorEncoding::Float16,
        )
        .unwrap();
    let holder = start(&store, dir.path());
    wait_for(&holder, "the open", |c| c.state == "unavailable");

    follower(&b, Some(&holder)).round(&store, store.last_transaction());
    let all = TEXTS as usize;
    wait_for(&holder, "after the pass", |c| {
        c.state == "ready" && c.rids == all
    });
    finds(&store, &holder, &b, all, "after the pass");
    holder.stop();
}

#[test]
fn an_index_does_not_open_on_the_file_of_the_old_provider_after_the_pass_of_the_new_one() {
    let _watch = watchdog();
    let dir = fresh_dir("vectors-old-file");
    let store = Arc::new(Store::open(dir.path()).unwrap());
    fill(&store, TEXTS);
    let all = TEXTS as usize;
    let ready = |c: &IndexCounts| c.state == "ready" && c.rids == all;
    let a = Arc::new(Axis::new(0, 4, 4));
    run(&store, &a);
    let holder = start(&store, dir.path());
    wait_for(&holder, "the open with A", ready);
    finds(&store, &holder, &a, all, "the open with A");
    holder.stop();
    let path = file::path(dir.path(), CATALOG, INDEX, MODEL);
    assert!(path.exists(), "the clean close writes the file");

    // The pass of B ends, and no holder takes its puts.
    let b = Arc::new(Axis::new(1, 4, 4));
    run(&store, &b);
    ended(&store, &b, "the pass of B");
    let holder = start(&store, dir.path());
    wait_for(&holder, "the open with B", ready);
    finds(&store, &holder, &b, all, "the open with B");
    holder.stop();

    // The next open takes the file of a rebuild, as it takes that of the
    // holder: the two are equal.
    let written = std::fs::read(&path).unwrap();
    let catalog = Catalog {
        catalog: CATALOG,
        policy: Policy::parse(POLICY.as_bytes()).unwrap(),
    };
    let last = store.last_transaction();
    rebuild::index_builtin(&store, &config(dir.path()), &catalog, last).unwrap();
    assert!(std::fs::read(&path).unwrap() == written, "another file");
}

/// Write the file of the index of `store` in `dir` again from the store,
/// with a graph. A holder with the settings of `config` builds no graph for
/// so few rows. So the graph of an index tells that it opened on this file.
fn write_file_with_graph(store: &Store, dir: &Path) {
    let catalog = Catalog {
        catalog: CATALOG,
        policy: Policy::parse(POLICY.as_bytes()).unwrap(),
    };
    let config = HolderConfig {
        settings: Settings {
            graph_rows: 0,
            ..Settings::default()
        },
        ..config(dir)
    };
    let done = rebuild::index_builtin(store, &config, &catalog, store.last_transaction()).unwrap();
    assert_eq!(done[0].graph, Some(true));
}

/// A closed store in `dir` with `TEXTS` texts, the vectors of `a`, and a file
/// of its index with a graph.
fn base_with_file(dir: &Path, a: &Arc<Axis>) {
    let store = Store::open(dir).unwrap();
    fill(&store, TEXTS);
    run(&store, a);
    ended(&store, a, "the pass of the base");
    write_file_with_graph(&store, dir);
}

/// Make a fork of the closed store `base` in `dir`, and open it.
fn fork(base: &Path, dir: &Path) -> Arc<Store> {
    Store::create_fork(base, dir, None, None).unwrap();
    Arc::new(Store::open(dir).unwrap())
}

/// The count of the texts whose vector is of `provider`, by an exact search
/// of every text. A prefilter of few rows never walks the graph.
fn count_of(store: &Store, holder: &Holder, provider: &Axis) -> usize {
    let every: RoaringBitmap = (1..=TEXTS).map(key).collect();
    let answer = search_in(store, holder, provider, Prefilter::Rids(&every));
    answer.hits.iter().filter(|hit| hit.score > 0.99).count()
}

#[test]
fn a_new_fork_opens_on_the_file_of_its_base_and_a_put_of_another_provider_drops_it() {
    let _watch = watchdog();
    let root = fresh_dir("vectors-fork-file");
    let (base, dir) = (root.path().join("base"), root.path().join("fork"));
    let all = TEXTS as usize;
    let a = Arc::new(Axis::new(0, 4, 4));
    base_with_file(&base, &a);

    let store = fork(&base, &dir);
    let holder = start(&store, &dir);
    wait_for(&holder, "the open of the fork", |c| {
        c.state == "ready" && c.rids == all && c.graph_rows == all
    });
    assert_eq!(count_of(&store, &holder, &a), all, "the open of the fork");
    assert!(store.outbox_consumers().unwrap().is_empty());
    holder.stop();
    drop(holder);

    // The follower of the fork puts a vector of B. The index drops the file
    // of A, and loads from the store after the pass.
    set_text(&store, "another text");
    let holder = start(&store, &dir);
    wait_for(&holder, "the next open of the fork", |c| {
        c.state == "ready" && c.rids == all - 1 && c.graph_rows == all
    });
    let b = Arc::new(Axis::new(1, 4, 4));
    follower(&b, Some(&holder)).round(&store, store.last_transaction());
    ended(&store, &b, "the pass of B in the fork");
    wait_for(&holder, "after the pass of B", |c| {
        c.state == "ready" && c.rids == all && c.graph_rows == 0
    });
    finds(&store, &holder, &b, all, "after the pass of B");
    holder.stop();
}

#[test]
fn a_new_fork_takes_no_file_of_another_provider_than_the_rows_of_its_base_name() {
    let _watch = watchdog();
    let all = TEXTS as usize;
    // The pass of B in the base ends, or it stops after 4 texts.
    for (name, calls, of_b) in [("ended", usize::MAX, all), ("stopped", 1, 4)] {
        let root = fresh_dir(&format!("vectors-fork-other-{name}"));
        let (base, dir) = (root.path().join("base"), root.path().join("fork"));
        let a = Arc::new(Axis::new(0, 4, 4));
        base_with_file(&base, &a);
        let b = Arc::new(Axis::new(1, 4, 4).stop_after(calls));
        run(&Store::open(&base).unwrap(), &b);
        assert!(file::path(&base, CATALOG, INDEX, MODEL).exists());

        let store = fork(&base, &dir);
        let holder = start(&store, &dir);
        wait_for(&holder, name, |c| c.state == "ready" && c.rids == all);
        assert!(holder.counts().iter().all(|c| c.graph_rows == 0), "{name}");
        assert_eq!(count_of(&store, &holder, &b), of_b, "{name}");
        holder.stop();
    }
}

#[test]
fn a_fork_takes_no_file_below_a_base_of_another_provider() {
    let _watch = watchdog();
    let root = fresh_dir("vectors-fork-below");
    let [base, one, two] = ["base", "one", "two"].map(|name| root.path().join(name));
    let all = TEXTS as usize;
    let a = Arc::new(Axis::new(0, 4, 4));
    base_with_file(&base, &a);
    let b = Arc::new(Axis::new(1, 4, 4));
    {
        // The fork between them holds a vector of B for every text.
        let store = fork(&base, &one);
        run(&store, &a);
        run(&store, &b);
        ended(&store, &b, "the pass of B in the first fork");
        assert_eq!(count(&axes(&store, TEXTS), 1), all);
    }
    let store = fork(&one, &two);
    let holder = start(&store, &two);
    wait_for(&holder, "the open", |c| c.state == "ready" && c.rids == all);
    assert!(holder.counts().iter().all(|c| c.graph_rows == 0));
    finds(&store, &holder, &b, all, "the open");
    holder.stop();
}

/// A closed store in `dir` with `TEXTS` texts, the vectors of `a`, and then a
/// pass of `b`, if given.
fn base_of(dir: &Path, a: &Arc<Axis>, b: Option<&Arc<Axis>>) {
    let store = Store::open(dir).unwrap();
    fill(&store, TEXTS);
    run(&store, a);
    ended(&store, a, "the pass of A in the base");
    if let Some(b) = b {
        run(&store, b);
    }
}

#[test]
fn a_fork_with_another_provider_than_its_base_embeds_every_text_again() {
    let _watch = watchdog();
    let root = fresh_dir("vectors-fork-provider");
    let [base, one, two, three] =
        ["base", "one", "two", "three"].map(|name| root.path().join(name));
    let all = TEXTS as usize;
    base_of(&base, &Arc::new(Axis::new(0, 4, 4)), None);

    let store = fork(&base, &one);
    let b = Arc::new(Axis::new(1, 4, 4));
    run(&store, &b);
    ended(&store, &b, "the pass of B in the fork");
    assert_eq!(b.embedded(), all);
    let holder = start(&store, &one);
    wait_for(&holder, "the open", |c| c.state == "ready" && c.rids == all);
    finds(&store, &holder, &b, all, "the open");
    holder.stop();
    drop(holder);
    // The next round steps from the consumer of the fork.
    run(&store, &b);
    assert_eq!(b.embedded(), all);
    drop(store);

    // The rows of each base count: the nearest one here has none.
    drop(fork(&base, &two));
    let store = fork(&two, &three);
    run(&store, &b);
    ended(&store, &b, "the pass of B in the fork of a fork");
    assert_eq!(count(&axes(&store, TEXTS), 1), all);
    drop(store);

    let store = Store::open(&base).unwrap();
    assert_eq!(count(&axes(&store, TEXTS), 0), all, "the base");
}

#[test]
fn a_fork_with_the_provider_of_its_base_embeds_only_the_texts_that_it_changed() {
    let root = fresh_dir("vectors-fork-same");
    let (base, dir) = (root.path().join("base"), root.path().join("fork"));
    base_of(&base, &Arc::new(Axis::new(0, 4, 4)), None);

    let store = fork(&base, &dir);
    set_text(&store, "another text");
    let a = Arc::new(Axis::new(0, 4, 4));
    run(&store, &a);
    ended(&store, &a, "the pass of A in the fork");
    assert_eq!(a.embedded(), 1);
    assert_eq!(count(&axes(&store, TEXTS), 0), TEXTS as usize);
}

#[test]
fn a_fork_made_in_the_middle_of_a_pass_of_its_base_embeds_every_text_again() {
    let all = TEXTS as usize;
    for axis in [0, 1] {
        let root = fresh_dir(&format!("vectors-fork-middle-{axis}"));
        let (base, dir) = (root.path().join("base"), root.path().join("fork"));
        let stops = Arc::new(Axis::new(1, 4, 4).stop_after(1));
        base_of(&base, &Arc::new(Axis::new(0, 4, 4)), Some(&stops));

        let store = fork(&base, &dir);
        assert_eq!(count(&axes(&store, TEXTS), 1), 4);
        let next = Arc::new(Axis::new(axis, 4, 4));
        run(&store, &next);
        ended(&store, &next, "the pass of the fork");
        assert_eq!(next.embedded(), all, "the provider {axis}");
        assert_eq!(count(&axes(&store, TEXTS), axis), all);
    }
}
