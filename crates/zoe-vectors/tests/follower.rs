//! The steps of the follower of the vectors, round by round, on a store in
//! memory (ADR 0071, section 6; ADR 0072, section 11, and its open point
//! 5).
//!
//! - After an edit of the head of a text, the provider embeds only the
//!   passages that changed: the follower copies the vector of each other
//!   passage from the previous delta of the key.
//! - The follower puts a text after the call that gives its last passage.
//! - A failed step acknowledges nothing, logs one line at its first
//!   failure and one INFO line at the first success after it, and waits
//!   1 s, doubled at each failed step. A new tid does not end the wait.
//! - The wait of a model goes with the last policy that lists it, and a
//!   policy that comes back starts with no wait. The end of a wait wakes
//!   the follower for one round, also when no lane runs in that round.
//! - A change of the model behind a model id starts a pass that embeds
//!   every text again.
//! - A follower that must look again at each text embeds only the texts
//!   without a vector.
//! - An identity that reads the files of a model names the consumer only
//!   after its read. A failed read waits as a failed step.
//! - A text that the provider refuses stays pending, and the step goes on.
//! - An invalid policy logs one WARN line and puts nothing.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use zoe_core::vfs::MemVfs;
use zoe_core::{Flavour, Oid, Store, Tid, VectorEncoding};
use zoe_vectors::chunk::passages;
use zoe_vectors::follower::{self, Config, Engine, Level, Model, ModelCounts, Name};
use zoe_vectors::stub::Stub;
use zoe_vectors::{EmbedError, Outcome, Provider, Role, Settings, Stop};

const CATALOG: u64 = 7;
const INDEX: &str = "SearchableText";
const MODEL: &str = "stub-8";

/// A stub that records its calls in `events`, takes at most `batch` texts
/// in a call, and fails while `fail` holds an error.
struct Recording {
    stub: Stub,
    batch: usize,
    fail: Mutex<Option<EmbedError>>,
    events: Arc<Mutex<Vec<String>>>,
    texts: Mutex<Vec<String>>,
}

impl Recording {
    fn new(batch: usize, events: &Arc<Mutex<Vec<String>>>) -> Arc<Recording> {
        Arc::new(Recording {
            stub: Stub::new(8),
            batch,
            fail: Mutex::new(None),
            events: Arc::clone(events),
            texts: Mutex::new(Vec::new()),
        })
    }

    fn fail(&self, error: Option<EmbedError>) {
        *self.fail.lock().unwrap() = error;
    }

    /// The texts that the calls embedded.
    fn embedded(&self) -> Vec<String> {
        self.texts.lock().unwrap().clone()
    }

    fn calls(&self) -> usize {
        let events = self.events.lock().unwrap();
        events.iter().filter(|e| e.starts_with("call")).count()
    }
}

impl Provider for Recording {
    fn model(&self) -> &str {
        self.stub.model()
    }

    fn dimension(&self) -> Option<usize> {
        self.stub.dimension()
    }

    fn max_batch(&self) -> usize {
        self.batch
    }

    fn embed(&self, role: Role, texts: &[&str], stop: &Stop) -> Result<Vec<Outcome>, EmbedError> {
        if let Some(error) = self.fail.lock().unwrap().clone() {
            self.events.lock().unwrap().push("call failed".into());
            return Err(error);
        }
        self.events.lock().unwrap().push("call".into());
        let mut seen = self.texts.lock().unwrap();
        seen.extend(texts.iter().map(|t| (*t).to_owned()));
        self.stub.embed(role, texts, stop)
    }
}

/// The lines of a follower.
type Lines = Arc<Mutex<Vec<(Level, String)>>>;

/// A follower of `provider` with the identity `identity`, its log lines,
/// and its puts in `events`.
fn engine(
    provider: &Arc<Recording>,
    identity: &str,
    events: &Arc<Mutex<Vec<String>>>,
    retry: Duration,
) -> (Engine, Lines) {
    let lines: Lines = Arc::default();
    let log = Arc::clone(&lines);
    let puts = Arc::clone(events);
    let config = Config {
        models: vec![Model {
            provider: Arc::clone(provider) as Arc<dyn Provider>,
            identity: identity.to_owned(),
            read_identity: None,
        }],
        handed: Some(Arc::new(move |put| {
            puts.lock().unwrap().push(format!("put {}", put.rid));
        })),
        log: Some(Arc::new(move |level, text| {
            log.lock().unwrap().push((level, text.to_owned()));
        })),
        retry,
        retry_most: retry * 8,
        ..Config::default()
    };
    (Engine::new(config, Arc::default()), lines)
}

/// One write of a transaction.
enum Write<'a> {
    /// The policy of the catalog, and its registration.
    Policy(&'a str),
    /// The text of a rid.
    Text(i32, &'a str),
}

/// Commit `writes` in one transaction. Return its tid.
fn commit(store: &Store, writes: &[Write<'_>]) -> Tid {
    let before = Tid(store.last_transaction().0 + 1);
    let key = CATALOG.to_be_bytes();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for write in writes {
        match *write {
            Write::Policy(policy) => {
                txn.kv_set(Flavour::Durable, "zoe.catalog", &key, b"", None)
                    .unwrap();
                txn.kv_set(
                    Flavour::Durable,
                    "zoe.vectors",
                    &key,
                    policy.as_bytes(),
                    None,
                )
                .unwrap();
            }
            Write::Text(rid, text) => txn
                .text_set(Oid(CATALOG), INDEX, rid, "en", text, before)
                .unwrap(),
        }
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Write the policy of `catalog` and its registration, or remove the
/// policy for `None`.
fn set_policy(store: &Store, catalog: u64, policy: Option<&str>) {
    let key = catalog.to_be_bytes();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    match policy {
        Some(policy) => {
            txn.kv_set(Flavour::Durable, "zoe.catalog", &key, b"", None)
                .unwrap();
            txn.kv_set(
                Flavour::Durable,
                "zoe.vectors",
                &key,
                policy.as_bytes(),
                None,
            )
            .unwrap();
        }
        None => txn
            .kv_delete(Flavour::Durable, "zoe.vectors", &key)
            .unwrap(),
    }
    txn.vote().unwrap();
    txn.finish().unwrap();
}

/// Run a round of `engine` up to the last tid of `store`.
fn round(engine: &mut Engine, store: &Store) {
    engine.round(store, store.last_transaction());
}

/// The counts of the one lane of the follower.
fn lane(engine: &Engine, store: &Store) -> ModelCounts {
    let counts = engine.counts(store);
    assert_eq!(counts.catalogs.len(), 1, "{counts:?}");
    assert_eq!(counts.catalogs[0].models.len(), 1, "{counts:?}");
    counts.catalogs[0].models[0].clone()
}

/// The texts of the passages of `text` with the cut `size`, no overlap.
fn cut(text: &str, size: u64) -> Vec<String> {
    passages(text, size, 0)
        .into_iter()
        .map(|p| text[p].to_owned())
        .collect()
}

/// The text of the delta of `rid` at `tid` that each row of its vectors
/// covers, with the components of the row.
fn rows(store: &Store, rid: i32, tid: Tid, text: &str) -> Vec<(String, Vec<f32>)> {
    store
        .vectors(Oid(CATALOG), INDEX, rid, tid, MODEL)
        .unwrap()
        .into_iter()
        .map(|v| {
            let span = v.start as usize..v.end as usize;
            (text[span].to_owned(), v.components.to_f32())
        })
        .collect()
}

#[test]
fn an_edit_of_the_head_of_a_text_embeds_only_the_passages_that_changed() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    let (mut engine, _) = engine(&provider, "", &events, Duration::from_secs(1));

    let words = [
        "alpha", "bravo", "delta", "gamma", "kappa", "lambda", "sigma", "omega", "theta", "zeta",
        "rho", "tau",
    ];
    let lines: Vec<String> = (0..14)
        .map(|i| {
            format!(
                "Line {i} holds {} and {} words.",
                words[i % 12],
                words[i * 5 % 12]
            )
        })
        .collect();
    let old = lines.join(" ");
    let new = ["A changed head line.".to_owned()]
        .into_iter()
        .chain(lines[1..].iter().cloned())
        .collect::<Vec<_>>()
        .join(" ");
    let t1 = commit(
        &store,
        &[
            Write::Policy(r#"{"models": ["stub-8"], "size": 80, "overlap": 0}"#),
            Write::Text(1, &old),
        ],
    );
    round(&mut engine, &store);
    let first = cut(&old, 80);
    assert_eq!(provider.embedded(), first);
    assert_eq!(rows(&store, 1, t1, &old).len(), first.len());

    let t2 = commit(&store, &[Write::Text(1, &new)]);
    round(&mut engine, &store);
    let second = cut(&new, 80);
    let changed: Vec<String> = second
        .iter()
        .filter(|p| !first.contains(p))
        .cloned()
        .collect();
    assert_eq!(changed.len(), 1, "the edit changes the first passage only");
    assert_eq!(provider.embedded()[first.len()..], changed[..]);

    // Each copied vector is the vector of the same passage in the old delta.
    let before = rows(&store, 1, t1, &old);
    let after = rows(&store, 1, t2, &new);
    assert_eq!(
        after.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
        second
    );
    for (passage, vector) in &after {
        if let Some((_, old)) = before.iter().find(|(p, _)| p == passage) {
            assert_eq!(vector, old);
        }
    }
    let counts = lane(&engine, &store);
    assert_eq!(counts.embedded, (first.len() + changed.len()) as u64);
    assert_eq!(counts.copied, (second.len() - changed.len()) as u64);
    assert_eq!(counts.put, 2);
    assert_eq!(counts.lag_tids, 0);
    assert_eq!(counts.position, Some(t2.0));
}

#[test]
fn a_text_goes_after_the_call_that_gives_its_last_passage() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(2, &events);
    let (mut engine, _) = engine(&provider, "", &events, Duration::from_secs(1));
    commit(
        &store,
        &[Write::Policy(
            r#"{"models": ["stub-8"], "size": 10, "overlap": 0}"#,
        )],
    );
    round(&mut engine, &store);
    events.lock().unwrap().clear();

    // Three texts of three passages each, in three commits.
    commit(
        &store,
        &[Write::Text(1, "abcd efgh. ijkl mnop. qrst uvwx.")],
    );
    commit(
        &store,
        &[Write::Text(2, "bcde fghi. jklm nopq. rstu vwxy.")],
    );
    commit(
        &store,
        &[Write::Text(3, "cdef ghij. klmn opqr. stuv wxyz.")],
    );
    round(&mut engine, &store);
    assert_eq!(
        *events.lock().unwrap(),
        [
            "call", "call", "put 1", "call", "put 2", "call", "call", "put 3"
        ]
    );
}

#[test]
fn a_failed_step_acknowledges_nothing_logs_twice_and_waits() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    let retry = Duration::from_millis(200);
    let (mut engine, lines) = engine(&provider, "", &events, retry);
    commit(
        &store,
        &[
            Write::Policy(r#"{"models": ["stub-8"]}"#),
            Write::Text(1, "one text"),
        ],
    );
    round(&mut engine, &store);
    let t2 = commit(&store, &[Write::Text(1, "the next text")]);
    provider.fail(Some(EmbedError::Unavailable("no answer".into())));

    // The first failed step logs one WARN line.
    let start = Instant::now();
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 2);
    let wake = engine.next_wake().unwrap();
    assert!(wake >= start + retry && wake <= Instant::now() + retry);
    let counts = lane(&engine, &store);
    assert_eq!(counts.state, "failing");
    assert!(counts.position < Some(t2.0));
    assert_eq!(counts.lag_tids, 1);

    // A new tid does not end the wait.
    commit(&store, &[Write::Text(2, "another text")]);
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 2);

    // The second failed step logs nothing, and waits twice as long.
    std::thread::sleep(wake.saturating_duration_since(Instant::now()));
    let start = Instant::now();
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 3);
    let wake = engine.next_wake().unwrap();
    assert!(wake >= start + retry * 2 && wake <= Instant::now() + retry * 2);

    // The first step that works logs one INFO line, and acknowledges.
    provider.fail(None);
    std::thread::sleep(wake.saturating_duration_since(Instant::now()));
    round(&mut engine, &store);
    let counts = lane(&engine, &store);
    assert_eq!(counts.state, "following");
    assert_eq!(counts.lag_tids, 0);
    assert_eq!(counts.position, Some(store.last_transaction().0));
    assert!(engine.next_wake().is_none());

    let lines = lines.lock().unwrap();
    let steps: Vec<&(Level, String)> = lines
        .iter()
        .filter(|(_, l)| !l.contains(" pass "))
        .collect();
    assert_eq!(steps.len(), 2, "{lines:?}");
    assert_eq!(steps[0].0, Level::Warn);
    assert!(steps[0].1.contains(MODEL) && steps[0].1.contains("no answer"));
    assert_eq!(steps[1].0, Level::Info);
    assert!(
        steps[1].1.contains("after 2 failed steps"),
        "{}",
        steps[1].1
    );
}

#[test]
fn the_wait_of_a_model_goes_with_its_policy() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    let retry = Duration::from_millis(1);
    let (mut engine, _) = engine(&provider, "", &events, retry);
    provider.fail(Some(EmbedError::Unavailable("no answer".into())));
    commit(
        &store,
        &[
            Write::Policy(r#"{"models": ["stub-8"]}"#),
            Write::Text(1, "one text"),
        ],
    );
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 1);
    let wake = engine.next_wake().unwrap();

    set_policy(&store, CATALOG, None);
    std::thread::sleep(wake.saturating_duration_since(Instant::now()));
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 1);
    assert_eq!(engine.next_wake(), None);
}

#[test]
fn a_model_keeps_its_wait_while_one_catalog_uses_it() {
    const OTHER: u64 = CATALOG + 1;
    const POLICY: &str = r#"{"models": ["stub-8"]}"#;
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    // No wait of this test ends.
    let retry = Duration::from_secs(3_600);
    let (mut engine, _) = engine(&provider, "", &events, retry);
    provider.fail(Some(EmbedError::Unavailable("no answer".into())));
    set_policy(&store, OTHER, Some(POLICY));
    commit(&store, &[Write::Policy(POLICY), Write::Text(1, "one text")]);
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 1);
    let wake = engine.next_wake().unwrap();

    // The other catalog still uses the model: the wait stays.
    set_policy(&store, CATALOG, None);
    round(&mut engine, &store);
    assert_eq!(engine.next_wake(), Some(wake));
    set_policy(&store, CATALOG, Some(POLICY));
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 1);
    assert_eq!(engine.next_wake(), Some(wake));

    // The model goes from the last policy that lists it: the wait goes.
    set_policy(&store, OTHER, None);
    set_policy(&store, CATALOG, Some(r#"{"models": ["stub-16"]}"#));
    round(&mut engine, &store);
    assert_eq!(engine.next_wake(), None);

    // The policy comes back before the end of the old wait: the next round
    // calls the provider, and a failure waits as a first one.
    set_policy(&store, CATALOG, Some(POLICY));
    let start = Instant::now();
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 2);
    let wake = engine.next_wake().unwrap();
    assert!(wake >= start + retry && wake <= Instant::now() + retry);
}

#[test]
fn a_wait_that_ended_wakes_no_round_when_the_provider_gets_no_call() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    let retry = Duration::from_millis(1);
    let (mut engine, _) = engine(&provider, "", &events, retry);
    provider.fail(Some(EmbedError::Unavailable("no answer".into())));
    commit(
        &store,
        &[
            Write::Policy(r#"{"models": ["stub-8"]}"#),
            Write::Text(1, "one text"),
        ],
    );
    round(&mut engine, &store);
    let wake = engine.next_wake().unwrap();

    // The policy names types and the catalog has no mirror: the lane stays,
    // and its step stops before a call of the provider.
    set_policy(
        &store,
        CATALOG,
        Some(r#"{"models": ["stub-8"], "types": {"File": null}}"#),
    );
    std::thread::sleep(wake.saturating_duration_since(Instant::now()));
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 1);
    assert_eq!(lane(&engine, &store).state, "failing");
    assert_eq!(engine.next_wake(), None);
}

#[test]
fn a_provider_that_is_not_valid_logs_an_error() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    let (mut engine, lines) = engine(&provider, "", &events, Duration::from_secs(1));
    provider.fail(Some(EmbedError::Invalid("a dimension of 3".into())));
    commit(
        &store,
        &[
            Write::Policy(r#"{"models": ["stub-8"]}"#),
            Write::Text(1, "one text"),
        ],
    );
    round(&mut engine, &store);
    let lines = lines.lock().unwrap();
    let errors: Vec<&(Level, String)> = lines.iter().filter(|(l, _)| *l == Level::Error).collect();
    assert_eq!(errors.len(), 1, "{lines:?}");
    assert!(errors[0].1.contains("a dimension of 3"));
    assert!(
        store
            .vectors(Oid(CATALOG), INDEX, 1, store.last_transaction(), MODEL)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_change_of_the_model_behind_its_id_starts_a_pass() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    commit(
        &store,
        &[
            Write::Policy(r#"{"models": ["stub-8"]}"#),
            Write::Text(1, "one text"),
            Write::Text(2, "two texts"),
        ],
    );
    let consumers = |store: &Store| -> Vec<Name> {
        store
            .outbox_consumers()
            .unwrap()
            .into_iter()
            .filter_map(|c| Name::parse(&c.name))
            .collect()
    };

    let (mut a, _) = engine(
        &provider,
        r#"{"request-model":"a"}"#,
        &events,
        Duration::from_secs(1),
    );
    round(&mut a, &store);
    assert_eq!(provider.embedded().len(), 2);
    let first = consumers(&store);
    assert_eq!(first.len(), 1);

    // The same identity at the next start finds its consumer: no pass.
    let (mut again, _) = engine(
        &provider,
        r#"{"request-model":"a"}"#,
        &events,
        Duration::from_secs(1),
    );
    round(&mut again, &store);
    assert_eq!(provider.embedded().len(), 2);

    // Another model behind the same id: a pass embeds every text again,
    // and its subscribe unsubscribes the consumer of the other model.
    let (mut b, lines) = engine(
        &provider,
        r#"{"request-model":"b"}"#,
        &events,
        Duration::from_secs(1),
    );
    round(&mut b, &store);
    assert_eq!(provider.embedded().len(), 4);
    let second = consumers(&store);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].model, first[0].model);
    assert_eq!(second[0].policy, first[0].policy);
    assert_ne!(second[0].provider, first[0].provider);
    let lines = lines.lock().unwrap();
    assert!(
        lines
            .iter()
            .any(|(l, t)| *l == Level::Warn && t.contains("starts a pass"))
    );
    assert!(
        lines
            .iter()
            .any(|(l, t)| *l == Level::Warn && t.contains("2 texts put"))
    );
}

#[test]
fn a_look_again_embeds_only_the_texts_without_a_vector() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    let policy = Write::Policy(r#"{"models": ["stub-8"]}"#);
    let texts = [(1, "one text"), (2, "two texts"), (3, "three texts")];
    let writes = texts.map(|(rid, text)| Write::Text(rid, text));
    let tid = commit(&store, &writes);
    commit(&store, &[policy]);
    let start = || {
        let wait = Duration::from_secs(1);
        engine(&provider, r#"{"request-model":"a"}"#, &events, wait).0
    };
    round(&mut start(), &store);
    assert_eq!(provider.embedded().len(), 3);
    // The follower steps from its position, so it does not see that a text
    // has no vector.
    store
        .vector_put(
            Oid(CATALOG),
            INDEX,
            2,
            tid,
            MODEL,
            &[],
            VectorEncoding::Float32,
        )
        .unwrap();
    round(&mut start(), &store);
    assert_eq!(provider.embedded().len(), 3);

    follower::look_again(&store).unwrap();
    let consumers = store.outbox_consumers().unwrap();
    assert_eq!(consumers.len(), 2, "a consumer and a mark: {consumers:?}");
    // An index still finds the one provider of its vectors.
    assert!(follower::provider(&consumers, CATALOG, MODEL).is_some());
    let mut engine = start();
    round(&mut engine, &store);
    assert_eq!(provider.embedded()[3..], ["two texts"]);
    for (rid, text) in texts {
        assert_eq!(rows(&store, rid, tid, text).len(), 1, "{text}");
    }
    // The pass is over: the consumer stands alone.
    assert_eq!(store.outbox_consumers().unwrap().len(), 1);
    round(&mut engine, &store);
    assert_eq!(provider.embedded().len(), 4);
}

#[test]
fn an_identity_from_the_files_of_a_model_names_the_consumer_after_its_read() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    commit(
        &store,
        &[
            Write::Policy(r#"{"models": ["stub-8"]}"#),
            Write::Text(1, "one text"),
        ],
    );
    // The first read fails, the next ones give the identity.
    let reads = Arc::new(Mutex::new(0));
    let counted = Arc::clone(&reads);
    let lines: Lines = Arc::default();
    let log = Arc::clone(&lines);
    let retry = Duration::from_millis(50);
    let config = Config {
        models: vec![Model {
            provider: Arc::clone(&provider) as Arc<dyn Provider>,
            identity: "{}".to_owned(),
            read_identity: Some(Arc::new(move || {
                let mut reads = counted.lock().unwrap();
                *reads += 1;
                if *reads == 1 {
                    Err("model.onnx: not found".to_owned())
                } else {
                    Ok(r#"{"model-sha256":"aa"}"#.to_owned())
                }
            })),
        }],
        log: Some(Arc::new(move |level, text| {
            log.lock().unwrap().push((level, text.to_owned()));
        })),
        retry,
        retry_most: retry * 8,
        ..Config::default()
    };
    let mut engine = Engine::new(config, Arc::default());

    // A failed read writes one line, embeds nothing and waits.
    round(&mut engine, &store);
    round(&mut engine, &store);
    assert_eq!(*reads.lock().unwrap(), 1);
    assert!(provider.embedded().is_empty());
    assert!(store.outbox_consumers().unwrap().is_empty());
    {
        let lines = lines.lock().unwrap();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert_eq!(lines[0].0, Level::Warn);
        assert!(lines[0].1.contains("do not read"), "{lines:?}");
    }

    // After the wait, the read gives the identity, and its fingerprint
    // names the consumer of the pass.
    let deadline = Instant::now() + Duration::from_secs(10);
    while provider.embedded().is_empty() && Instant::now() < deadline {
        std::thread::sleep(retry);
        round(&mut engine, &store);
    }
    assert_eq!(*reads.lock().unwrap(), 2);
    assert_eq!(provider.embedded().len(), 1);
    let read = Model {
        provider: Arc::clone(&provider) as Arc<dyn Provider>,
        identity: r#"{"model-sha256":"aa"}"#.to_owned(),
        read_identity: None,
    };
    let names: Vec<Name> = store
        .outbox_consumers()
        .unwrap()
        .into_iter()
        .filter_map(|c| Name::parse(&c.name))
        .collect();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].provider, read.fingerprint());
}

#[test]
fn a_read_of_an_identity_that_works_ends_its_wait_with_no_policy() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let provider = Recording::new(256, &Arc::default());
    // The first read fails, the next one gives the identity.
    let reads = Arc::new(Mutex::new(0));
    let counted = Arc::clone(&reads);
    let retry = Duration::from_millis(1);
    let config = Config {
        models: vec![Model {
            provider: provider as Arc<dyn Provider>,
            identity: "{}".to_owned(),
            read_identity: Some(Arc::new(move || {
                let mut reads = counted.lock().unwrap();
                *reads += 1;
                if *reads == 1 {
                    Err("model.onnx: not found".to_owned())
                } else {
                    Ok(r#"{"model-sha256":"aa"}"#.to_owned())
                }
            })),
        }],
        log: Some(Arc::new(|_, _| {})),
        retry,
        retry_most: retry * 8,
        ..Config::default()
    };
    let mut engine = Engine::new(config, Arc::default());
    round(&mut engine, &store);
    let wake = engine.next_wake().unwrap();
    std::thread::sleep(wake.saturating_duration_since(Instant::now()));
    round(&mut engine, &store);
    assert_eq!(*reads.lock().unwrap(), 2);
    assert_eq!(engine.next_wake(), None);
}

#[test]
fn the_identity_of_an_endpoint_holds_the_keys_that_change_a_vector() {
    let identity = |pairs: &[(&str, &str)]| {
        let mut settings = Settings::default();
        for (key, value) in pairs {
            settings.set(key, value).unwrap();
        }
        settings.identity()
    };
    let base = [
        ("embed-provider", "endpoint"),
        ("embed-model", "m"),
        ("embed-endpoint", "http://127.0.0.1:9/v1/embeddings"),
    ];
    let with = |extra: (&'static str, &'static str)| {
        let mut pairs = base.to_vec();
        pairs.push(extra);
        identity(&pairs)
    };
    let plain = identity(&base);
    assert_ne!(plain, with(("embed-request-model", "other")));
    assert_ne!(plain, with(("embed-passage-prefix", "passage: ")));
    assert_eq!(plain, with(("embed-request-model", "m")));
    assert_eq!(plain, with(("embed-query-prefix", "query: ")));
    assert_eq!(
        plain,
        with(("embed-endpoint", "http://127.0.0.1:10/v1/embeddings"))
    );
    assert_eq!(plain, with(("embed-batch", "8")));
}

#[test]
fn a_refused_text_stays_pending_and_the_step_goes_on() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    let (mut engine, lines) = engine(&provider, "", &events, Duration::from_secs(1));
    commit(&store, &[Write::Policy(r#"{"models": ["stub-8"]}"#)]);
    round(&mut engine, &store);
    // The stub refuses a text with no word.
    let t2 = commit(
        &store,
        &[Write::Text(1, "one text"), Write::Text(2, "... !!! ???")],
    );
    round(&mut engine, &store);

    assert_eq!(
        store
            .vectors(Oid(CATALOG), INDEX, 1, t2, MODEL)
            .unwrap()
            .len(),
        1
    );
    assert!(
        store
            .vectors(Oid(CATALOG), INDEX, 2, t2, MODEL)
            .unwrap()
            .is_empty()
    );
    let counts = lane(&engine, &store);
    assert_eq!((counts.put, counts.refused), (1, 1));
    assert_eq!(counts.position, Some(t2.0));
    let lines = lines.lock().unwrap();
    let refused: Vec<&(Level, String)> = lines
        .iter()
        .filter(|(_, t)| t.contains("refuses"))
        .collect();
    assert_eq!(refused.len(), 1, "{lines:?}");
    assert_eq!(refused[0].0, Level::Warn);
    assert!(refused[0].1.contains("rid 2") && !refused[0].1.contains("!!!"));
}

#[test]
fn an_invalid_policy_logs_one_line_and_puts_nothing() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let events = Arc::default();
    let provider = Recording::new(256, &events);
    let (mut engine, lines) = engine(&provider, "", &events, Duration::from_secs(1));
    commit(
        &store,
        &[
            Write::Policy(r#"{"models": ["stub-8"], "size": 0}"#),
            Write::Text(1, "one text"),
        ],
    );
    round(&mut engine, &store);
    commit(&store, &[Write::Text(2, "two texts")]);
    round(&mut engine, &store);
    assert_eq!(provider.calls(), 0);
    assert!(store.outbox_consumers().unwrap().is_empty());
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0].0, Level::Warn);
    assert!(lines[0].1.contains("invalid"));
    let counts = engine.counts(&store);
    assert!(counts.catalogs[0].invalid.is_some());
}
