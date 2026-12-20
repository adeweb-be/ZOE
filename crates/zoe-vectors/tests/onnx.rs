//! The local ONNX provider (ADR 0072, section 4), in a build with the
//! feature `onnx`, against the tiny model of `tests/data/onnx_model.py`
//! and the vectors that the script computes in float64.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use serde_json::Value;
use zoe_vectors::{EmbedError, Embedder, Kind, Provider, Refused, Role, Settings, Stop};

/// The lowest cosine between a vector of the provider and its known
/// answer (ADR 0072, section 13).
const TOLERANCE: f64 = 0.99999;

fn data() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data")
}

fn model_dir() -> PathBuf {
    data().join("onnx_model")
}

fn answer() -> Value {
    let text = fs::read_to_string(data().join("onnx_model.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

fn vector(value: &Value) -> Vec<f32> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_f64().unwrap() as f32)
        .collect()
}

fn cosine(a: &[f32], b: &[f32]) -> f64 {
    assert_eq!(a.len(), b.len());
    let dot: f64 = a
        .iter()
        .zip(b)
        .map(|(x, y)| f64::from(*x) * f64::from(*y))
        .sum();
    let norm = |v: &[f32]| v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>().sqrt();
    dot / (norm(a) * norm(b))
}

/// The keys of an ONNX provider of the model directory `dir`, with `more`.
fn settings_in(dir: &Path, more: &[(&str, &str)]) -> Settings {
    let mut settings = Settings::default();
    let dir = dir.to_str().unwrap();
    let base = [
        ("embed-provider", "onnx"),
        ("embed-model", "tiny"),
        ("embed-model-dir", dir),
    ];
    for (key, text) in base.iter().chain(more) {
        settings.set(key, text).unwrap();
    }
    settings
}

fn open_in(dir: &Path, more: &[(&str, &str)]) -> Embedder {
    settings_in(dir, more).open().unwrap().unwrap()
}

fn open(more: &[(&str, &str)]) -> Embedder {
    open_in(&model_dir(), more)
}

fn embed(embedder: &Embedder, role: Role, texts: &[&str]) -> Vec<Vec<f32>> {
    embedder
        .embed(role, texts, &Stop::never())
        .unwrap()
        .into_iter()
        .map(|outcome| outcome.unwrap())
        .collect()
}

/// A copy of the tiny model in a new directory, for a test that changes
/// a file of it.
fn copy_of_model(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("zoe-onnx-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("1_Pooling")).unwrap();
    for file in [
        "model.onnx",
        "tokenizer.json",
        "config.json",
        "1_Pooling/config.json",
    ] {
        fs::copy(model_dir().join(file), dir.join(file)).unwrap();
    }
    dir
}

/// Change the JSON of the file `name` of the model directory `dir`.
fn edit_json(dir: &Path, name: &str, change: impl FnOnce(&mut Value)) {
    let path = dir.join(name);
    let mut value: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    change(&mut value);
    fs::write(&path, serde_json::to_string(&value).unwrap()).unwrap();
}

#[test]
fn the_provider_gives_the_vectors_of_the_script() {
    let answer = answer();
    let dimension = answer["dimension"].as_u64().unwrap() as usize;
    assert_eq!(answer["pooling"], "mean");
    for (pooling, keys) in [("mean", vec![]), ("cls", vec![("embed-pooling", "cls")])] {
        let embedder = open(&keys);
        assert_eq!(embedder.kind(), Kind::Onnx);
        assert_eq!(embedder.model(), "tiny");
        assert!(!embedder.warns());
        assert!(
            embedder.start_line().contains("onnx"),
            "{}",
            embedder.start_line()
        );
        assert!(
            embedder.start_line().contains("tiny"),
            "{}",
            embedder.start_line()
        );
        assert!(
            embedder
                .start_line()
                .contains(&format!("pooling {pooling}")),
            "{}",
            embedder.start_line()
        );
        // The open loads nothing, so the dimension comes with the first
        // answer.
        assert_eq!(embedder.dimension(), None);
        for case in answer["texts"].as_array().unwrap() {
            if !case["prefix"].as_str().unwrap().is_empty() {
                continue;
            }
            let text = case["text"].as_str().unwrap();
            let got = embed(&embedder, Role::Passage, &[text]).remove(0);
            assert_eq!(got.len(), dimension);
            let cos = cosine(&got, &vector(&case[pooling]));
            assert!(cos >= TOLERANCE, "{pooling} {text:?}: cosine {cos}");
            // The same text gives the same vector.
            assert_eq!(embed(&embedder, Role::Passage, &[text]).remove(0), got);
        }
        assert_eq!(embedder.dimension(), Some(dimension));
    }
}

#[test]
fn the_prefix_of_a_role_goes_before_its_text() {
    let answer = answer();
    let embedder = open(&[("embed-query-prefix", "query: ")]);
    let mut checked = 0;
    for case in answer["texts"].as_array().unwrap() {
        let prefix = case["prefix"].as_str().unwrap();
        if prefix.is_empty() {
            continue;
        }
        assert_eq!(prefix, "query: ");
        let text = case["text"].as_str().unwrap();
        let query = embed(&embedder, Role::Query, &[text]).remove(0);
        let cos = cosine(&query, &vector(&case["mean"]));
        assert!(cos >= TOLERANCE, "{text:?}: cosine {cos}");
        // A passage gets no prefix here.
        let passage = embed(&embedder, Role::Passage, &[text]).remove(0);
        assert!(cosine(&passage, &vector(&case["mean"])) < TOLERANCE);
        checked += 1;
    }
    assert_eq!(checked, 1);
}

#[test]
fn the_tokenizer_cuts_a_text_at_embed_max_tokens() {
    let cut = &answer()["cut"];
    let max = cut["max_tokens"].as_u64().unwrap().to_string();
    let text = cut["text"].as_str().unwrap();
    assert!(cut["ids"].as_array().unwrap().len() <= 8);
    let embedder = open(&[("embed-max-tokens", &max)]);
    let got = embed(&embedder, Role::Passage, &[text]).remove(0);
    let cos = cosine(&got, &vector(&cut["mean"]));
    assert!(cos >= TOLERANCE, "cosine {cos}");
    // Without the cut, the text gives another vector.
    let whole = embed(&open(&[]), Role::Passage, &[text]).remove(0);
    assert!(cosine(&whole, &vector(&cut["mean"])) < TOLERANCE);
}

#[test]
fn a_batch_gives_the_vectors_of_the_texts_one_by_one() {
    let answer = answer();
    let cases: Vec<&Value> = answer["texts"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["prefix"].as_str().unwrap().is_empty())
        .collect();
    let texts: Vec<&str> = cases
        .iter()
        .map(|case| case["text"].as_str().unwrap())
        .collect();
    let alone = open(&[("embed-threads", "1")]);
    let singles: Vec<Vec<f32>> = texts
        .iter()
        .map(|text| embed(&alone, Role::Passage, &[text]).remove(0))
        .collect();
    for (batch, threads) in [("1", "1"), ("3", "1"), ("1", "4"), ("3", "2"), ("16", "4")] {
        let embedder = open(&[("embed-batch", batch), ("embed-threads", threads)]);
        let expected: usize = batch.parse::<usize>().unwrap() * threads.parse::<usize>().unwrap();
        assert_eq!(embedder.max_batch(), expected);
        let vectors = embed(&embedder, Role::Passage, &texts);
        assert_eq!(vectors.len(), texts.len());
        for ((got, single), case) in vectors.iter().zip(&singles).zip(&cases) {
            let text = case["text"].as_str().unwrap();
            let cos = cosine(got, single);
            assert!(
                cos >= TOLERANCE,
                "batch {batch} threads {threads} {text:?}: {cos}"
            );
            let cos = cosine(got, &vector(&case["mean"]));
            assert!(
                cos >= TOLERANCE,
                "batch {batch} threads {threads} {text:?}: {cos}"
            );
        }
    }
}

#[test]
fn a_missing_or_unreadable_model_directory_is_an_error_that_names_the_key() {
    let named = |result: Result<Option<Embedder>, Refused>| match result {
        Err(Refused::Open(text)) => {
            assert!(text.starts_with("embed-model-dir"), "{text}");
        }
        other => panic!("{other:?}"),
    };
    named(settings_in(&data().join("no-such-directory"), &[]).open());
    // A file in the place of the directory.
    named(settings_in(&data().join("onnx_model.json"), &[]).open());
    // A directory without the graph, then with a directory in the place
    // of the tokenizer.
    let dir = copy_of_model("missing");
    fs::remove_file(dir.join("model.onnx")).unwrap();
    named(settings_in(&dir, &[]).open());
    fs::copy(model_dir().join("model.onnx"), dir.join("model.onnx")).unwrap();
    fs::remove_file(dir.join("tokenizer.json")).unwrap();
    fs::create_dir(dir.join("tokenizer.json")).unwrap();
    named(settings_in(&dir, &[]).open());
    fs::remove_dir(dir.join("tokenizer.json")).unwrap();
    fs::copy(
        model_dir().join("tokenizer.json"),
        dir.join("tokenizer.json"),
    )
    .unwrap();
    assert!(settings_in(&dir, &[]).open().is_ok());
    // A directory that this process cannot read. A process that reads
    // every file anyway skips this case.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o000)).unwrap();
        let readable = fs::read_dir(&dir).is_ok();
        let result = settings_in(&dir, &[]).open();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        if !readable {
            named(result);
        }
    }
    fs::remove_dir_all(&dir).unwrap();
    // Without the key, the check names it, and reads no file.
    let mut settings = Settings::default();
    settings.set("embed-provider", "onnx").unwrap();
    settings.set("embed-model", "tiny").unwrap();
    match settings.check() {
        Err(Refused::Key(text)) => assert!(text.starts_with("embed-model-dir"), "{text}"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn embed_max_tokens_is_at_most_the_positions_of_the_model() {
    let dir = copy_of_model("positions");
    edit_json(&dir, "config.json", |config| {
        config["model_type"] = "bert".into();
        config["max_position_embeddings"] = 10.into();
    });
    match settings_in(&dir, &[]).open() {
        Err(Refused::Key(text)) => assert!(text.starts_with("embed-max-tokens"), "{text}"),
        other => panic!("{other:?}"),
    }
    assert!(
        settings_in(&dir, &[("embed-max-tokens", "11")])
            .open()
            .is_err()
    );
    let embedder = open_in(&dir, &[("embed-max-tokens", "10")]);
    assert_eq!(embed(&embedder, Role::Passage, &["the year"]).len(), 1);
    // A model of the XLM-R kind has two positions fewer than its config
    // gives.
    edit_json(&dir, "config.json", |config| {
        config["model_type"] = "xlm-roberta".into();
        config["max_position_embeddings"] = 12.into();
    });
    assert!(
        settings_in(&dir, &[("embed-max-tokens", "10")])
            .open()
            .is_ok()
    );
    assert!(
        settings_in(&dir, &[("embed-max-tokens", "11")])
            .open()
            .is_err()
    );
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_text_that_the_tokenizer_does_not_take_is_refused() {
    // Without its unknown token, the tokenizer fails on a word out of its
    // vocabulary.
    let dir = copy_of_model("tokenizer");
    edit_json(&dir, "tokenizer.json", |tokenizer| {
        tokenizer["model"]["unk_token"] = "<none>".into();
    });
    let embedder = open_in(&dir, &[("embed-batch", "2")]);
    let outcomes = embedder
        .embed(
            Role::Passage,
            &["the water report", "the zebra report", "the year"],
            &Stop::never(),
        )
        .unwrap();
    assert!(outcomes[0].is_ok() && outcomes[2].is_ok(), "{outcomes:?}");
    let refusal = outcomes[1].as_ref().unwrap_err();
    assert!(!refusal.reason.contains("zebra"), "{}", refusal.reason);
    // Each text refused: the probe gets a vector, so the refusals stand.
    let outcomes = embedder
        .embed(Role::Passage, &["zebra", "quokka"], &Stop::never())
        .unwrap();
    assert!(outcomes.iter().all(Result::is_err), "{outcomes:?}");
    // The probe refused too: the provider is not valid.
    let embedder = open_in(&dir, &[("embed-passage-prefix", "zebra ")]);
    match embedder.embed(Role::Passage, &["the year"], &Stop::never()) {
        Err(EmbedError::Invalid(reason)) => assert!(reason.contains("probe"), "{reason}"),
        other => panic!("{other:?}"),
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_text_whose_run_fails_is_refused_and_its_group_runs_again() {
    // A token id out of the range of the embeddings of the graph fails the
    // run of each group that holds it.
    let dir = copy_of_model("run");
    edit_json(&dir, "tokenizer.json", |tokenizer| {
        tokenizer["model"]["vocab"]["far"] = 9_999.into();
    });
    let texts = ["the water report", "far water", "the year"];
    let embedder = open_in(&dir, &[("embed-batch", "3"), ("embed-threads", "1")]);
    let outcomes = embedder
        .embed(Role::Passage, &texts, &Stop::never())
        .unwrap();
    assert!(outcomes[1].is_err(), "{outcomes:?}");
    let reference = open(&[]);
    for i in [0, 2] {
        let single = embed(&reference, Role::Passage, &[texts[i]]).remove(0);
        let got = outcomes[i].as_ref().unwrap();
        assert!(cosine(got, &single) >= TOLERANCE, "{}", texts[i]);
    }
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_stopped_call_gives_stopped() {
    let embedder = open(&[]);
    let stop = Stop::never().and_at(Instant::now());
    assert_eq!(
        embedder.embed(Role::Passage, &["the year"], &stop),
        Err(EmbedError::Stopped)
    );
}

#[test]
fn no_byte_leaves_the_process() {
    let embedder = open(&[("embed-threads", "2"), ("embed-batch", "2")]);
    assert!(!embedder.is_remote());
    let texts = ["the water report", "a new school", "the year"];
    embed(&embedder, Role::Passage, &texts);
    embed(&embedder, Role::Query, &["water"]);
    // zoe_vectors_remote_bytes_total stays 0.
    assert_eq!(embedder.counters().sent_bytes(), 0);
    assert_eq!(embedder.counters().latency(Role::Passage).count, 1);
    assert_eq!(embedder.counters().latency(Role::Query).count, 1);
}

/// The variable that makes the test of the threads run its child part.
#[cfg(target_os = "linux")]
const CHILD: &str = "ZOE_VECTORS_ONNX_THREADS_CHILD";

/// The threads of a call end with the call, and the open starts none. The
/// test counts the threads of a child process that runs only this test, so
/// the threads of the other tests do not count.
#[cfg(target_os = "linux")]
#[test]
fn no_thread_outlives_a_call() {
    use std::time::Duration;

    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "no_thread_outlives_a_call",
                "--test-threads=1",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success(), "the child failed: {status}");
        return;
    }
    let threads = || fs::read_dir("/proc/self/task").unwrap().count();
    // The kernel lists a thread for a short time after its join. Wait for
    // the count to fall back, with a bound: a thread that stays fails.
    let settled = |before: usize| {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let count = threads();
            if count <= before || Instant::now() >= deadline {
                return count;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let before = threads();
    let embedder = open(&[("embed-threads", "4"), ("embed-batch", "1")]);
    assert_eq!(threads(), before, "the open started a thread");
    let texts = [
        "the water report",
        "a new school",
        "the year",
        "rules and permits",
        "the budget decision",
        "public work",
        "the old office",
        "help with the meeting",
    ];
    assert_eq!(embed(&embedder, Role::Passage, &texts).len(), texts.len());
    assert_eq!(settled(before), before, "a thread outlived the call");
    // A query of one text runs on the calling thread.
    embed(&embedder, Role::Query, &["water"]);
    assert_eq!(threads(), before, "a query started a thread");
}
