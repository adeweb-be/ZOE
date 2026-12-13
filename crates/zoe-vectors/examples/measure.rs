//! The measures of the spike of the embedding providers.
//!
//! ```text
//! measure onnx DIR RUNTIME TEXTS [--threads N] [--batch B] [--count C] [--prefix-query P] [--prefix-passage P] [--pooling mean|cls] [--set b5|plain]
//! measure endpoint URL TEXTS [--model NAME] [--batch B] [--count C] [--set b5|plain]
//! measure tokens DIR TEXTS
//! measure check DIR [--prefix-query P]
//! measure reuse TEXTS [--head H] [--delta D]
//! measure contended DIR RUNTIME TEXTS [--threads N] [--batch B] [--count C] [--set b5|plain]
//! measure quant DIR TEXTS [--count C] [--queries Q] [--set b5|plain] [--prefix-query P] [--prefix-passage P]
//! measure agree URL DIR TEXTS [--model NAME] [--count C] [--set b5|plain]
//! measure threads DIR RUNTIME
//! ```
//!
//! The URL `test` starts the test server of the endpoint in the process.
//! A model directory holds `model.onnx` and `tokenizer.json`. The build
//! needs a feature of a runtime: `onnx-tract`, `onnx-rten` or `onnx-ort`.
//!
//! TEXTS is a file of JSON lines with `type` and `text`, as
//! `spike/corpus_texts.py` writes it. The set `b5` takes the passages of
//! the Documents of the file, cut as the follower cuts them (1,000
//! characters, overlap 200). The set `plain` takes passages of the same
//! length made of common words of four languages, from a fixed seed.
//! Every text is synthetic.

use std::env;
use std::fs;
use std::time::{Duration, Instant};

use zoe_vectors::chunk::{Chunking, passages};
use zoe_vectors::endpoint::{Endpoint, EndpointConfig};
use zoe_vectors::provider::{Provider, Role};
use zoe_vectors::testing::TestServer;

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

fn texts_of(path: &str) -> Vec<String> {
    fs::read_to_string(path)
        .expect("the texts file")
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|v| v["type"] == "Document")
        .filter_map(|v| v["text"].as_str().map(String::from))
        .collect()
}

/// Common words of four languages, with no name of a person, a place or
/// a company.
const WORDS: &[&str] = &[
    "the",
    "of",
    "and",
    "to",
    "in",
    "for",
    "with",
    "on",
    "service",
    "report",
    "meeting",
    "public",
    "rules",
    "school",
    "water",
    "street",
    "permit",
    "request",
    "office",
    "time",
    "year",
    "new",
    "information",
    "council",
    "decision",
    "budget",
    "work",
    "children",
    "help",
    "open",
    "le",
    "la",
    "les",
    "de",
    "des",
    "et",
    "pour",
    "avec",
    "dans",
    "une",
    "un",
    "service",
    "rapport",
    "réunion",
    "règles",
    "école",
    "eau",
    "rue",
    "demande",
    "bureau",
    "année",
    "nouvelle",
    "décision",
    "budget",
    "travaux",
    "enfants",
    "aide",
    "ouvert",
    "der",
    "die",
    "das",
    "und",
    "mit",
    "für",
    "von",
    "Bericht",
    "Sitzung",
    "Regeln",
    "Schule",
    "Wasser",
    "Straße",
    "Antrag",
    "Jahr",
    "neue",
    "Entscheidung",
    "Arbeit",
    "Kinder",
    "Hilfe",
    "het",
    "een",
    "van",
    "en",
    "voor",
    "met",
    "verslag",
    "vergadering",
    "regels",
    "school",
    "water",
    "straat",
    "aanvraag",
    "jaar",
    "nieuwe",
    "besluit",
    "werk",
    "kinderen",
    "hulp",
    "open",
];

fn plain_passages(count: usize) -> Vec<String> {
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    (0..count)
        .map(|_| {
            let mut text = String::new();
            while text.chars().count() < 950 {
                let words = 6 + (next() % 12) as usize;
                for w in 0..words {
                    let word = WORDS[(next() % WORDS.len() as u64) as usize];
                    if w > 0 {
                        text.push(' ');
                    }
                    text.push_str(word);
                }
                text.push_str(". ");
            }
            text.trim_end().to_string()
        })
        .collect()
}

fn b5_passages(path: &str, count: usize) -> Vec<String> {
    let mut out = Vec::new();
    for text in texts_of(path) {
        for span in passages(&text, Chunking::default()) {
            out.push(text[span.start..span.end].to_string());
            if out.len() == count {
                return out;
            }
        }
    }
    out
}

fn queries(passages: &[String], count: usize) -> Vec<String> {
    passages
        .iter()
        .cycle()
        .take(count)
        .enumerate()
        .map(|(i, p)| {
            p.split_whitespace()
                .skip(3 + i % 7)
                .take(3 + i % 4)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// Round `x` to the nearest float16 and back, as a store in float16 does.
/// The values of a unit vector are normal float16 values or zeros.
#[allow(dead_code)]
fn f16_round(x: f32) -> f32 {
    if x == 0.0 || !x.is_finite() {
        return x;
    }
    let exponent = x.abs().log2().floor();
    // 10 bits of mantissa; below 2^-14 the step stays 2^-24.
    let step = 2f32.powf((exponent - 10.0).max(-24.0));
    (x / step).round() * step
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn percentile(sorted: &[Duration], p: f64) -> f64 {
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    ms(sorted[i])
}

/// The time of each call of `one`, sorted.
fn latencies(provider: &dyn Provider, texts: &[String], role: Role) -> Vec<Duration> {
    let mut times: Vec<Duration> = texts
        .iter()
        .map(|t| {
            let start = Instant::now();
            provider.embed(role, &[t.as_str()]).expect("an embedding");
            start.elapsed()
        })
        .collect();
    times.sort();
    times
}

/// Passages a second over `texts`, in calls of the largest batch of the
/// provider.
fn throughput(provider: &dyn Provider, texts: &[String]) -> (f64, Duration) {
    let refs: Vec<&str> = texts.iter().map(String::as_str).collect();
    let start = Instant::now();
    let mut slowest = Duration::ZERO;
    for chunk in refs.chunks(provider.max_batch()) {
        let call = Instant::now();
        let outcomes = provider.embed(Role::Passage, chunk).expect("an embedding");
        assert!(outcomes.iter().all(|o| o.is_ok()));
        slowest = slowest.max(call.elapsed());
    }
    (texts.len() as f64 / start.elapsed().as_secs_f64(), slowest)
}

fn report(name: &str, provider: &dyn Provider, set: &[String], count_queries: usize) {
    let warm = Instant::now();
    provider
        .embed(Role::Query, &["warm up"])
        .expect("the first call");
    println!("{name}: first call {:.0} ms", ms(warm.elapsed()));
    let qs = queries(set, count_queries);
    let q = latencies(provider, &qs, Role::Query);
    println!(
        "{name}: query, one text: p50 {:.1} ms, p99 {:.1} ms, max {:.1} ms ({} calls)",
        percentile(&q, 0.5),
        percentile(&q, 0.99),
        ms(*q.last().unwrap()),
        q.len()
    );
    let one = latencies(provider, &set[..set.len().min(10)], Role::Passage);
    println!(
        "{name}: one passage alone: p50 {:.1} ms, max {:.1} ms",
        percentile(&one, 0.5),
        ms(*one.last().unwrap())
    );
    let (rate, slowest) = throughput(provider, set);
    println!(
        "{name}: {} passages in calls of {}: {:.1} passages/s, slowest call {:.0} ms",
        set.len(),
        provider.max_batch(),
        rate,
        ms(slowest)
    );
}

fn set_of(args: &[String], texts: &str, count: usize) -> Vec<String> {
    match arg(args, "--set").as_deref().unwrap_or("b5") {
        "plain" => plain_passages(count),
        _ => b5_passages(texts, count),
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let count: usize = arg(&args, "--count").map_or(64, |v| v.parse().unwrap());
    let batch: usize = arg(&args, "--batch").map_or(8, |v| v.parse().unwrap());
    let queries_count: usize = arg(&args, "--queries").map_or(50, |v| v.parse().unwrap());
    match args.get(1).map(String::as_str) {
        #[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
        Some("onnx") => {
            use zoe_vectors::onnx::{Onnx, OnnxConfig, Pooling, Runtime};
            let dir = &args[2];
            let runtime = match args[3].as_str() {
                "tract" => Runtime::Tract,
                "rten" => Runtime::Rten,
                _ => Runtime::Ort,
            };
            let set = set_of(&args, &args[4], count);
            let mut config = OnnxConfig::new("model", dir, runtime);
            config.threads = arg(&args, "--threads").map_or(4, |v| v.parse().unwrap());
            config.batch = batch;
            config.query_prefix = arg(&args, "--prefix-query").unwrap_or_default();
            config.passage_prefix = arg(&args, "--prefix-passage").unwrap_or_default();
            config.pooling = match arg(&args, "--pooling").as_deref() {
                Some("cls") => Some(Pooling::Cls),
                Some("mean") => Some(Pooling::Mean),
                _ => None,
            };
            let onnx = Onnx::new(config.clone()).expect("the model directory");
            let name = format!(
                "onnx {:?} threads {} batch {}",
                runtime, config.threads, config.batch
            );
            report(&name, &onnx, &set, queries_count);
            println!(
                "{name}: dimension {:?}, runs {}",
                onnx.dimension(),
                onnx.runs()
            );
        }
        #[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
        Some("tokens") => {
            let tokenizer = tokenizers::Tokenizer::from_file(format!("{}/tokenizer.json", args[2]))
                .expect("tokenizer.json");
            for set_name in ["b5", "plain"] {
                let set = match set_name {
                    "plain" => plain_passages(count),
                    _ => b5_passages(&args[3], count),
                };
                let mut lengths: Vec<usize> = set
                    .iter()
                    .map(|p| tokenizer.encode(p.as_str(), true).unwrap().get_ids().len())
                    .collect();
                lengths.sort();
                let chars: usize = set.iter().map(|p| p.chars().count()).sum();
                println!(
                    "{set_name}: {} passages, {:.0} characters each, tokens p50 {} p90 {} max {}, over 512: {}",
                    set.len(),
                    chars as f64 / set.len() as f64,
                    lengths[lengths.len() / 2],
                    lengths[lengths.len() * 9 / 10],
                    lengths[lengths.len() - 1],
                    lengths.iter().filter(|&&l| l > 512).count()
                );
            }
        }
        #[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
        Some("check") => {
            // The runtimes of the build on the same texts, and the cosines
            // of a few sentences that mean the same in two languages.
            use zoe_vectors::onnx::{Onnx, OnnxConfig, Runtime};
            use zoe_vectors::stub::cosine;
            let dir = &args[2];
            let sentences = [
                "query: the school opens again in the new year",
                "query: l'école ouvre de nouveau pendant la nouvelle année",
                "query: die Schule öffnet wieder im neuen Jahr",
                "query: a request for a water permit on the street",
                "query: une demande de permis pour l'eau dans la rue",
            ];
            let prefix = arg(&args, "--prefix-query").is_some();
            let texts: Vec<&str> = sentences
                .iter()
                .map(|s| if prefix { *s } else { &s[7..] })
                .collect();
            let runtimes = [
                #[cfg(feature = "onnx-tract")]
                Runtime::Tract,
                #[cfg(feature = "onnx-rten")]
                Runtime::Rten,
                #[cfg(feature = "onnx-ort")]
                Runtime::Ort,
            ];
            let mut all = Vec::new();
            for runtime in runtimes {
                let onnx = Onnx::new(OnnxConfig::new("model", dir, runtime)).unwrap();
                let vectors: Vec<Vec<f32>> = onnx
                    .embed(Role::Passage, &texts)
                    .unwrap()
                    .into_iter()
                    .map(|o| o.unwrap())
                    .collect();
                // One text alone gives the vector of the batch.
                let alone = onnx
                    .embed(Role::Passage, &texts[..1])
                    .unwrap()
                    .remove(0)
                    .unwrap();
                println!(
                    "{runtime:?}: alone against batch {:.6}",
                    cosine(&alone, &vectors[0])
                );
                all.push((runtime, vectors));
            }
            for (runtime, vectors) in &all[1..] {
                let worst = vectors
                    .iter()
                    .zip(&all[0].1)
                    .map(|(a, b)| cosine(a, b))
                    .fold(1.0f32, f32::min);
                println!(
                    "{runtime:?} against {:?}: lowest cosine {worst:.6}",
                    all[0].0
                );
            }
            let v = &all[0].1;
            for (i, a) in v.iter().enumerate() {
                let row: Vec<String> = v.iter().map(|b| format!("{:.3}", cosine(a, b))).collect();
                println!("{i}: {}", row.join(" "));
            }
        }
        Some("reuse") => {
            // An edit of B5 gives a Document a new title and description.
            // Model it: the first SHIFT characters of each text become
            // another string, DELTA characters longer. Count the passages
            // of the new text whose bytes are a passage of the old text.
            let delta: isize = arg(&args, "--delta").map_or(7, |v| v.parse().unwrap());
            let head: usize = arg(&args, "--head").map_or(150, |v| v.parse().unwrap());
            let (mut old_total, mut new_total, mut same) = (0usize, 0usize, 0usize);
            let mut fresh_per_text = Vec::new();
            for text in texts_of(&args[2]) {
                let cut = text
                    .char_indices()
                    .map(|(i, _)| i)
                    .find(|&i| i >= head)
                    .unwrap_or(text.len());
                let replacement: String = "edited words of a new title "
                    .chars()
                    .cycle()
                    .take((cut as isize + delta).max(1) as usize)
                    .collect();
                let edited = format!("{replacement}{}", &text[cut..]);
                let old: std::collections::HashSet<&str> = passages(&text, Chunking::default())
                    .iter()
                    .map(|s| &text[s.start..s.end])
                    .collect();
                let new = passages(&edited, Chunking::default());
                let fresh = new
                    .iter()
                    .filter(|s| !old.contains(&edited[s.start..s.end]))
                    .count();
                old_total += old.len();
                new_total += new.len();
                same += new.len() - fresh;
                fresh_per_text.push(fresh);
            }
            fresh_per_text.sort();
            println!(
                "head {head} delta {delta}: {} texts, {old_total} old and {new_total} new passages, {same} new passages equal to an old one; new passages to embed per text: mean {:.2}, p50 {}, max {}",
                fresh_per_text.len(),
                (new_total - same) as f64 / fresh_per_text.len() as f64,
                fresh_per_text[fresh_per_text.len() / 2],
                fresh_per_text[fresh_per_text.len() - 1]
            );
        }
        #[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
        Some("contended") => {
            // The queries while the follower embeds passages beside them.
            use std::sync::Arc;
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
            use zoe_vectors::onnx::{Onnx, OnnxConfig, Runtime};
            let runtime = match args[3].as_str() {
                "tract" => Runtime::Tract,
                "rten" => Runtime::Rten,
                _ => Runtime::Ort,
            };
            let set = set_of(&args, &args[4], count);
            let mut config = OnnxConfig::new("model", &args[2], runtime);
            config.threads = arg(&args, "--threads").map_or(4, |v| v.parse().unwrap());
            config.batch = batch;
            let onnx = Arc::new(Onnx::new(config).unwrap());
            onnx.embed(Role::Query, &["warm up"]).unwrap();
            let qs = queries(&set, queries_count);
            let quiet = latencies(onnx.as_ref(), &qs, Role::Query);
            let stop = Arc::new(AtomicBool::new(false));
            let done = Arc::new(AtomicUsize::new(0));
            let follower = {
                let (onnx, stop, done, set) =
                    (onnx.clone(), stop.clone(), done.clone(), set.clone());
                std::thread::spawn(move || {
                    let refs: Vec<&str> = set.iter().map(String::as_str).collect();
                    while !stop.load(Ordering::Relaxed) {
                        for chunk in refs.chunks(onnx.max_batch()) {
                            onnx.embed(Role::Passage, chunk).unwrap();
                            done.fetch_add(chunk.len(), Ordering::Relaxed);
                        }
                    }
                })
            };
            std::thread::sleep(Duration::from_millis(500));
            let start = Instant::now();
            let before = done.load(Ordering::Relaxed);
            let busy = latencies(onnx.as_ref(), &qs, Role::Query);
            let rate =
                (done.load(Ordering::Relaxed) - before) as f64 / start.elapsed().as_secs_f64();
            stop.store(true, Ordering::Relaxed);
            follower.join().unwrap();
            println!(
                "queries alone: p50 {:.1} ms, p99 {:.1} ms; beside the follower: p50 {:.1} ms, p99 {:.1} ms; follower {:.1} passages/s meanwhile",
                percentile(&quiet, 0.5),
                percentile(&quiet, 0.99),
                percentile(&busy, 0.5),
                percentile(&busy, 0.99),
                rate
            );
        }
        #[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
        Some("quant") => {
            // The encodings of ADR 0071 against float32: the cosine of each
            // query with each passage, and the top 10 of each query.
            use zoe_vectors::onnx::{Onnx, OnnxConfig, Runtime};
            use zoe_vectors::stub::cosine;
            let set = set_of(&args, &args[3], count);
            let mut config = OnnxConfig::new("model", &args[2], Runtime::Tract);
            config.threads = 6;
            config.batch = 4;
            config.query_prefix = arg(&args, "--prefix-query").unwrap_or_default();
            config.passage_prefix = arg(&args, "--prefix-passage").unwrap_or_default();
            let onnx = Onnx::new(config).unwrap();
            let embed = |texts: &[String], role| -> Vec<Vec<f32>> {
                let refs: Vec<&str> = texts.iter().map(String::as_str).collect();
                refs.chunks(48)
                    .flat_map(|c| onnx.embed(role, c).unwrap())
                    .map(|o| o.unwrap())
                    .collect()
            };
            let docs = embed(&set, Role::Passage);
            let qs = embed(&queries(&set, queries_count), Role::Query);
            let half = |v: &[f32]| -> Vec<f32> { v.iter().map(|&x| f16_round(x)).collect() };
            let int8 = |v: &[f32]| -> Vec<f32> {
                let scale = v.iter().fold(0f32, |m, x| m.max(x.abs())) / 127.0;
                v.iter()
                    .map(|&x| (x / scale).round().clamp(-127.0, 127.0) * scale)
                    .collect()
            };
            for (name, f) in [("f16", &half as &dyn Fn(&[f32]) -> Vec<f32>), ("i8", &int8)] {
                let coded: Vec<Vec<f32>> = docs.iter().map(|d| f(d)).collect();
                let (mut worst, mut overlap, mut first) = (0f32, 0usize, 0usize);
                for q in &qs {
                    let exact: Vec<f32> = docs.iter().map(|d| cosine(q, d)).collect();
                    let approx: Vec<f32> = coded.iter().map(|d| cosine(q, d)).collect();
                    for (a, b) in exact.iter().zip(&approx) {
                        worst = worst.max((a - b).abs());
                    }
                    let top = |s: &[f32]| -> Vec<usize> {
                        let mut i: Vec<usize> = (0..s.len()).collect();
                        i.sort_by(|a, b| s[*b].total_cmp(&s[*a]));
                        i.truncate(10);
                        i
                    };
                    let (t1, t2) = (top(&exact), top(&approx));
                    overlap += t1.iter().filter(|i| t2.contains(i)).count();
                    first += usize::from(t1[0] == t2[0]);
                }
                println!(
                    "{name}: {} queries x {} passages: largest error of a cosine {worst:.5}, top 10 shared {:.2} %, same first {} of {}",
                    qs.len(),
                    docs.len(),
                    100.0 * overlap as f64 / (10 * qs.len()) as f64,
                    first,
                    qs.len()
                );
            }
        }
        #[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
        Some("agree") => {
            // The endpoint and the ONNX provider on the same passages.
            use zoe_vectors::onnx::{Onnx, OnnxConfig, Runtime};
            use zoe_vectors::stub::cosine;
            let set = set_of(&args, &args[4], count);
            let refs: Vec<&str> = set.iter().map(String::as_str).collect();
            let mut config = EndpointConfig::new("model", &args[2]);
            config.request_model = arg(&args, "--model");
            let endpoint = Endpoint::new(config).unwrap();
            let onnx = Onnx::new(OnnxConfig::new("model", &args[3], Runtime::Tract)).unwrap();
            let a = endpoint.embed(Role::Passage, &refs).unwrap();
            let b = onnx.embed(Role::Passage, &refs).unwrap();
            let cosines: Vec<f32> = a
                .iter()
                .zip(&b)
                .map(|(x, y)| cosine(x.as_ref().unwrap(), y.as_ref().unwrap()))
                .collect();
            println!(
                "{} passages: lowest cosine {:.5}, mean {:.5}",
                cosines.len(),
                cosines.iter().copied().fold(1.0f32, f32::min),
                cosines.iter().sum::<f32>() / cosines.len() as f32
            );
        }
        #[cfg(any(feature = "onnx-tract", feature = "onnx-rten", feature = "onnx-ort"))]
        Some("threads") => {
            // The threads of the process: after the open of the provider,
            // after its first call, and during a call.
            use zoe_vectors::onnx::{Onnx, OnnxConfig, Runtime};
            let count_threads = || -> usize {
                let out = std::process::Command::new("ps")
                    .args(["-M", "-p", &std::process::id().to_string()])
                    .output()
                    .unwrap();
                String::from_utf8_lossy(&out.stdout)
                    .lines()
                    .count()
                    .saturating_sub(1)
            };
            let runtime = match args[3].as_str() {
                "tract" => Runtime::Tract,
                "rten" => Runtime::Rten,
                _ => Runtime::Ort,
            };
            println!("{runtime:?}: at the start {}", count_threads());
            let mut config = OnnxConfig::new("model", &args[2], runtime);
            config.threads = 4;
            let onnx = std::sync::Arc::new(Onnx::new(config).unwrap());
            println!("{runtime:?}: after the open {}", count_threads());
            onnx.embed(Role::Passage, &["one text"]).unwrap();
            println!("{runtime:?}: after the first call {}", count_threads());
            let set = plain_passages(64);
            let busy = {
                let onnx = onnx.clone();
                std::thread::spawn(move || {
                    let refs: Vec<&str> = set.iter().map(String::as_str).collect();
                    onnx.embed(Role::Passage, &refs).unwrap();
                })
            };
            std::thread::sleep(Duration::from_millis(300));
            println!(
                "{runtime:?}: during a call of 64 passages {} (the caller thread included)",
                count_threads()
            );
            busy.join().unwrap();
            println!("{runtime:?}: after it {}", count_threads());
        }
        Some("endpoint") => {
            let server;
            let url = if args[2] == "test" {
                server = TestServer::start(384);
                server.url()
            } else {
                args[2].clone()
            };
            let set = set_of(&args, &args[3], count);
            let mut config = EndpointConfig::new("model", &url);
            config.request_model = arg(&args, "--model");
            config.batch = batch;
            let endpoint = Endpoint::new(config).expect("the endpoint");
            println!("{}", endpoint.start_line());
            report(
                &format!("endpoint batch {batch}"),
                &endpoint,
                &set,
                queries_count,
            );
            println!("requests {}", endpoint.requests());
        }
        _ => eprintln!("measure onnx|tokens|endpoint ..."),
    }
}
