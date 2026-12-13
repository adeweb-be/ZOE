//! The stand-in labelled set: its passages, their vectors with the model
//! of the runs, and the quality of `bm25`, `vector` and `hybrid`.
//!
//! ```text
//! standin embed SET MODEL_DIR OUT [--threads N]
//! standin quality SET OUT [--text-dir DIR] [--depth D] [--c C]
//! ```
//!
//! SET holds `corpus.jsonl`, `queries.jsonl` and `qrels/test.tsv` in the
//! form of BEIR. The rid of a document is its place in the corpus. The
//! text of a document is its title, a line feed and its text, as the
//! `SearchableText` of a page holds the title before the body. `embed`
//! cuts each text into passages (1,000 characters, overlap 200), embeds
//! them and the queries with the ONNX provider (pooling `cls`, no
//! prefix), and writes them into OUT. `quality` reads them, runs the text
//! index of ZOE (the enhanced mode, English) for `bm25`, the exact search
//! and the graph of `builtin` for `vector`, and the fusion for `hybrid`,
//! then gives nDCG at 10 and the recall at 100 of each.
//!
//! The set stays outside the repository.

#[path = "support/set.rs"]
mod set;

use std::env;
use std::fs;
use std::io::Write;
use std::time::Instant;

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

fn main() {
    let args: Vec<String> = env::args().collect();
    match args.get(1).map(String::as_str) {
        #[cfg(feature = "onnx-tract")]
        Some("embed") => embed(&args),
        Some("quality") => set::quality(&args),
        _ => eprintln!("standin embed|quality ..."),
    }
}

#[cfg(feature = "onnx-tract")]
fn embed(args: &[String]) {
    use zoe_vectors::chunk::{Chunking, passages};
    use zoe_vectors::onnx::{Onnx, OnnxConfig, Pooling, Runtime};
    use zoe_vectors::provider::{Provider, Role};

    let set = set::Set::read(&args[2]);
    let out = std::path::Path::new(&args[4]);
    fs::create_dir_all(out).unwrap();
    let mut config = OnnxConfig::new("model", &args[3], Runtime::Tract);
    config.threads = arg(args, "--threads").map_or(6, |v| v.parse().unwrap());
    config.batch = 1;
    config.pooling = Some(Pooling::Cls);
    let onnx = Onnx::new(config).expect("the model directory");

    let mut spans = Vec::new();
    for (d, doc) in set.docs.iter().enumerate() {
        for (n, s) in passages(&doc.text, Chunking::default())
            .into_iter()
            .enumerate()
        {
            spans.push((d, n, s.start, s.end));
        }
    }
    eprintln!(
        "{} documents, {} passages, {} queries",
        set.docs.len(),
        spans.len(),
        set.queries.len()
    );
    let mut meta = fs::File::create(out.join("passages.tsv")).unwrap();
    for (d, n, s, e) in &spans {
        writeln!(meta, "{d}\t{n}\t{s}\t{e}").unwrap();
    }
    let started = Instant::now();
    let queries: Vec<&str> = set.queries.iter().map(|q| q.text.as_str()).collect();
    let mut qbin = Vec::new();
    for chunk in queries.chunks(64) {
        for v in onnx.embed(Role::Query, chunk).expect("query vectors") {
            for x in v.expect("a vector") {
                qbin.extend_from_slice(&x.to_le_bytes());
            }
        }
    }
    fs::write(out.join("queries.f32"), &qbin).unwrap();
    eprintln!("queries: {:.1} s", started.elapsed().as_secs_f64());
    let started = Instant::now();
    let mut pbin = fs::File::create(out.join("passages.f32")).unwrap();
    let mut done = 0;
    for chunk in spans.chunks(96) {
        let texts: Vec<&str> = chunk
            .iter()
            .map(|(d, _, s, e)| &set.docs[*d].text[*s..*e])
            .collect();
        for v in onnx.embed(Role::Passage, &texts).expect("passage vectors") {
            let v = v.expect("a vector");
            let mut buf = Vec::with_capacity(v.len() * 4);
            for x in v {
                buf.extend_from_slice(&x.to_le_bytes());
            }
            pbin.write_all(&buf).unwrap();
        }
        done += chunk.len();
        if done % 1920 < 96 {
            let s = started.elapsed().as_secs_f64();
            eprintln!("{done} passages, {s:.0} s, {:.1} a second", done as f64 / s);
        }
    }
    let s = started.elapsed().as_secs_f64();
    eprintln!("passages: {s:.1} s, {:.1} a second", spans.len() as f64 / s);
}
