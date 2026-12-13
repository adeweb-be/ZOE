//! A labelled set in the form of BEIR, and the quality of the three modes.

#![allow(dead_code)]

use std::collections::HashMap;
use std::fs;

/// One document: its id in the set and its text.
pub struct Doc {
    pub id: String,
    pub text: String,
}

/// One query: its id and its text.
pub struct Query {
    pub id: String,
    pub text: String,
}

/// The set: the documents, the test queries, and the relevant documents
/// of each query, by the place of the document.
pub struct Set {
    pub docs: Vec<Doc>,
    pub queries: Vec<Query>,
    pub relevant: Vec<HashMap<usize, u32>>,
}

impl Set {
    pub fn read(dir: &str) -> Set {
        let mut docs = Vec::new();
        for line in fs::read_to_string(format!("{dir}/corpus.jsonl"))
            .expect("corpus.jsonl")
            .lines()
        {
            let v: serde_json::Value = serde_json::from_str(line).expect("a JSON line");
            let title = v["title"].as_str().unwrap_or("");
            let text = v["text"].as_str().unwrap_or("");
            docs.push(Doc {
                id: v["_id"].as_str().expect("an id").to_owned(),
                text: if title.is_empty() {
                    text.to_owned()
                } else {
                    format!("{title}\n{text}")
                },
            });
        }
        let place: HashMap<&str, usize> = docs
            .iter()
            .enumerate()
            .map(|(i, d)| (d.id.as_str(), i))
            .collect();
        let mut judged: HashMap<String, HashMap<usize, u32>> = HashMap::new();
        for line in fs::read_to_string(format!("{dir}/qrels/test.tsv"))
            .expect("qrels/test.tsv")
            .lines()
            .skip(1)
        {
            let f: Vec<&str> = line.split('\t').collect();
            let grade: u32 = f[2].trim().parse().unwrap();
            if grade == 0 {
                continue;
            }
            if let Some(&d) = place.get(f[1]) {
                judged.entry(f[0].to_owned()).or_default().insert(d, grade);
            }
        }
        let mut queries = Vec::new();
        let mut relevant = Vec::new();
        for line in fs::read_to_string(format!("{dir}/queries.jsonl"))
            .expect("queries.jsonl")
            .lines()
        {
            let v: serde_json::Value = serde_json::from_str(line).expect("a JSON line");
            let id = v["_id"].as_str().expect("an id").to_owned();
            if let Some(r) = judged.remove(&id) {
                queries.push(Query {
                    id,
                    text: v["text"].as_str().unwrap_or("").to_owned(),
                });
                relevant.push(r);
            }
        }
        Set {
            docs,
            queries,
            relevant,
        }
    }
}

/// nDCG at `k` of `ranked` (places of documents, best first).
pub fn ndcg(ranked: &[usize], relevant: &HashMap<usize, u32>, k: usize) -> f64 {
    let gain = |g: u32| 2f64.powi(g as i32) - 1.0;
    let dcg: f64 = ranked
        .iter()
        .take(k)
        .enumerate()
        .map(|(i, d)| {
            relevant
                .get(d)
                .map_or(0.0, |g| gain(*g) / ((i + 2) as f64).log2())
        })
        .sum();
    let mut ideal: Vec<u32> = relevant.values().copied().collect();
    ideal.sort_unstable_by(|a, b| b.cmp(a));
    let idcg: f64 = ideal
        .iter()
        .take(k)
        .enumerate()
        .map(|(i, g)| gain(*g) / ((i + 2) as f64).log2())
        .sum();
    if idcg == 0.0 { 0.0 } else { dcg / idcg }
}

/// The share of the relevant documents in the first `k` of `ranked`.
pub fn recall(ranked: &[usize], relevant: &HashMap<usize, u32>, k: usize) -> f64 {
    if relevant.is_empty() {
        return 0.0;
    }
    let found = ranked
        .iter()
        .take(k)
        .filter(|d| relevant.contains_key(d))
        .count();
    found as f64 / relevant.len() as f64
}

/// The vectors of a file of little-endian f32 values, `dim` by row.
pub fn vectors(path: &str, dim: usize) -> Vec<f32> {
    let bytes = fs::read(path).expect("a file of vectors");
    assert_eq!(bytes.len() % (dim * 4), 0);
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes(*b))
        .collect()
}

/// The passages of `passages.tsv`: the document, the number, the start and
/// the end of each.
pub fn passages(path: &str) -> Vec<(usize, u32, usize, usize)> {
    fs::read_to_string(path)
        .expect("passages.tsv")
        .lines()
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            (
                f[0].parse().unwrap(),
                f[1].parse().unwrap(),
                f[2].parse().unwrap(),
                f[3].parse().unwrap(),
            )
        })
        .collect()
}

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
}

/// The words of a query, in lower case: the runs of letters and digits.
pub fn words(text: &str) -> Vec<String> {
    let mut out: Vec<String> = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect();
    out.dedup();
    out
}

mod bm25 {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use zoe_catalog::plan::Wire;
    use zoe_catalog::testing::{self, TextOp};
    use zoe_catalog::text::{
        CatalogSettings, IndexSettings, Query, TextConfig, Want, clause, engine,
    };
    use zoe_catalog::{Config, Mirrors, Opener, Reads};
    use zoe_core::Store;

    pub const CATALOG: u64 = 0x10;

    /// A store with the documents as the `SearchableText` of a catalog,
    /// and its text index in the enhanced mode, English.
    pub struct Site {
        pub mirrors: Mirrors,
        pub store: Arc<Store>,
    }

    impl Drop for Site {
        fn drop(&mut self) {
            self.mirrors.stop();
        }
    }

    impl Site {
        pub fn load(dir: &std::path::Path, docs: &[super::Doc]) -> Site {
            let _ = std::fs::remove_dir_all(dir);
            std::fs::create_dir_all(dir).unwrap();
            let store = Arc::new(Store::open(dir).unwrap());
            let mut settings = CatalogSettings::default();
            settings
                .indexes
                .insert("SearchableText".into(), IndexSettings::enhanced(&["en"]));
            testing::commit_text(&store, CATALOG, &[], Some(&settings), true).unwrap();
            let started = Instant::now();
            let mut last = 0;
            for (i, chunk) in docs.chunks(500).enumerate() {
                let ops: Vec<TextOp<'_>> = chunk
                    .iter()
                    .enumerate()
                    .map(|(j, d)| TextOp::Set {
                        index: "SearchableText",
                        rid: (i * 500 + j) as i32,
                        language: "en",
                        text: &d.text,
                    })
                    .collect();
                last = testing::commit_text(&store, CATALOG, &ops, None, false).unwrap();
            }
            let weak = Arc::downgrade(&store);
            let open: Opener = Arc::new(move || weak.upgrade().map(|s| s as Arc<dyn Reads>));
            let config = Config {
                wait: Duration::from_secs(5),
                text: TextConfig {
                    dir: Some(dir.to_owned()),
                    read_only: false,
                },
                ..Config::default()
            };
            let mirrors = Mirrors::start(open, store.last_transaction().0, config);
            let texts = mirrors.texts().expect("the text indexes");
            assert!(
                texts.wait_for(CATALOG, Duration::from_secs(600), |c| c
                    .is_some_and(|c| c.ready && c.tid >= last)),
                "the text index is ready"
            );
            eprintln!(
                "bm25: {} documents loaded and indexed in {:.1} s",
                docs.len(),
                started.elapsed().as_secs_f64()
            );
            Site { mirrors, store }
        }

        /// The first `k` rids for `words`, joined by `op` (`or` or `and`),
        /// best first, and the time of the query.
        pub fn search(&self, words: &[String], op: &str, k: usize) -> (Vec<usize>, f64) {
            let s = |v: &str| Wire::Str(v.to_owned());
            let atoms: Vec<Wire> = words
                .iter()
                .map(|w| Wire::Map(vec![(s("n"), s("atom")), (s("w"), Wire::Array(vec![s(w)]))]))
                .collect();
            let mut node = vec![(s("n"), s(op)), (s("items"), Wire::Array(atoms))];
            if op == "and" {
                node.push((s("nots"), Wire::Array(vec![])));
            }
            let wire = Wire::Map(vec![
                (s("i"), s("SearchableText")),
                (s("q"), Wire::Map(node)),
                (s("lg"), Wire::Nil),
                (s("cl"), Wire::Array(vec![])),
                (s("st"), Wire::Array(vec![])),
                (s("set"), Wire::Nil),
            ]);
            let parsed = clause::decode_clause(&wire, false).expect("a clause");
            let started = Instant::now();
            let answer = engine::run(
                self.mirrors.texts(),
                &self.store,
                &Query {
                    catalog: CATALOG,
                    tid: self.store.last_transaction().0 + 1,
                    clause: &parsed,
                    filter: None,
                    want: Want::Top(Some(k)),
                    forced: None,
                },
            );
            let ms = started.elapsed().as_secs_f64() * 1e3;
            match answer {
                Ok(a) => (a.found.hits.iter().map(|h| h.1 as usize).collect(), ms),
                Err(_) => (Vec::new(), ms),
            }
        }
    }
}

/// The quality of `bm25`, `vector` and `hybrid` on the set.
pub fn quality(args: &[String]) {
    use zoe_vectors::builtin::{Builtin, Settings, Way};
    use zoe_vectors::fusion::{Rrf, fuse};
    use zoe_vectors::index::{Prefilter, Text, VectorIndex, Want};

    let set = Set::read(&args[2]);
    let out = &args[3];
    let dim = 384;
    let passages = passages(&format!("{out}/passages.tsv"));
    let pv = vectors(&format!("{out}/passages.f32"), dim);
    let qv = vectors(&format!("{out}/queries.f32"), dim);
    assert_eq!(pv.len() / dim, passages.len());
    let text_dir = arg(args, "--text-dir").unwrap_or_else(|| format!("{out}/text-store"));
    let site = bm25::Site::load(std::path::Path::new(&text_dir), &set.docs);

    // The vectors of each document, as the index takes them.
    let mut texts: Vec<Text> = (0..set.docs.len())
        .map(|d| Text {
            rid: d as i32,
            tid: 1,
            vectors: Vec::new(),
        })
        .collect();
    for (i, (d, _, _, _)) in passages.iter().enumerate() {
        texts[*d].vectors.push(pv[i * dim..(i + 1) * dim].to_vec());
    }
    // The same vectors after a round trip through float16 and through int8
    // with a scale, as the store keeps them with these encodings.
    let stored = |f: fn(&[f32]) -> Vec<f32>| {
        let index = Builtin::new(Settings::new(dim));
        let mut copy = texts.iter().map(|t| Text {
            rid: t.rid,
            tid: t.tid,
            vectors: t.vectors.iter().map(|v| f(v)).collect(),
        });
        index.rebuild(&mut copy, 1).unwrap();
        index
    };
    let f16 = stored(|v| v.iter().map(|x| half(*x)).collect());
    let i8 = stored(|v| {
        let s = v.iter().fold(0f32, |m, x| m.max(x.abs()));
        v.iter()
            .map(|x| {
                let q = if s > 0.0 {
                    (x * 127.0 / s).round()
                } else {
                    0.0
                };
                q * s / 127.0
            })
            .collect()
    });
    let index = Builtin::new(Settings::new(dim));
    index.rebuild(&mut texts.into_iter(), 1).unwrap();
    let depth = arg(args, "--depth").map_or(100, |v| v.parse().unwrap());
    let c: f64 = arg(args, "--c").map_or(60.0, |v| v.parse().unwrap());

    let modes = [
        "bm25-or",
        "bm25-and",
        "vector-exact",
        "vector-graph",
        "hybrid-or",
        "hybrid-and",
        "hybrid-or-d20",
        "hybrid-or-c10",
        "hybrid-and-d20",
        "hybrid-andor",
        "vector-f16",
        "vector-i8",
    ];
    let mut sums = vec![(0.0, 0.0); modes.len()];
    let mut per: Vec<Vec<f64>> = vec![Vec::new(); modes.len()];
    let mut bm25_ms = Vec::new();
    let mut empty_and = 0;
    for (qi, q) in set.queries.iter().enumerate() {
        let w = words(&q.text);
        let (or, ms) = site.search(&w, "or", depth.max(100));
        bm25_ms.push(ms);
        let (and, _) = site.search(&w, "and", depth.max(100));
        if and.is_empty() {
            empty_and += 1;
        }
        // The hits of AND first, then the other hits of OR.
        let mut andor = and.clone();
        andor.extend(or.iter().filter(|d| !and.contains(d)));
        let v = &qv[qi * dim..(qi + 1) * dim];
        let want = Want {
            k: depth.max(100),
            passages: 1,
        };
        let mut visits = 0;
        let exact: Vec<usize> = index
            .search_with(v, want, Prefilter::All, Some(Way::Exact), &mut visits)
            .unwrap()
            .0
            .iter()
            .map(|h| h.rid as usize)
            .collect();
        let graph: Vec<usize> = index
            .search_with(v, want, Prefilter::All, Some(Way::Graph), &mut visits)
            .unwrap()
            .0
            .iter()
            .map(|h| h.rid as usize)
            .collect();
        let exact_of = |index: &Builtin| -> Vec<usize> {
            let mut visits = 0;
            index
                .search_with(v, want, Prefilter::All, Some(Way::Exact), &mut visits)
                .unwrap()
                .0
                .iter()
                .map(|h| h.rid as usize)
                .collect()
        };
        let as_i32 = |l: &[usize]| l.iter().map(|d| *d as i32).collect::<Vec<i32>>();
        let hybrid = |a: &[usize], rrf: Rrf| -> Vec<usize> {
            fuse(&[&as_i32(a), &as_i32(&exact)], rrf)
                .into_iter()
                .map(|f| f.0 as usize)
                .collect()
        };
        let lists = [
            or.clone(),
            and.clone(),
            exact.clone(),
            graph,
            hybrid(&or, Rrf { c, depth }),
            hybrid(&and, Rrf { c, depth }),
            hybrid(&or, Rrf { c, depth: 20 }),
            hybrid(&or, Rrf { c: 10.0, depth }),
            hybrid(&and, Rrf { c, depth: 20 }),
            hybrid(&andor, Rrf { c, depth }),
            exact_of(&f16),
            exact_of(&i8),
        ];
        for (m, l) in lists.iter().enumerate() {
            per[m].push(ndcg(l, &set.relevant[qi], 10));
            sums[m].0 += ndcg(l, &set.relevant[qi], 10);
            sums[m].1 += recall(l, &set.relevant[qi], 100);
        }
    }
    let n = set.queries.len() as f64;
    println!(
        "queries {}, documents {}, passages {}",
        set.queries.len(),
        set.docs.len(),
        passages.len()
    );
    println!("queries with no hit for the words joined by AND: {empty_and}");
    for (m, name) in modes.iter().enumerate() {
        println!(
            "{name:16} nDCG@10 {:.4}  recall@100 {:.4}",
            sums[m].0 / n,
            sums[m].1 / n
        );
    }
    // A paired bootstrap of the difference of nDCG at 10 over the
    // queries: its mean and its 95 % interval.
    let pairs = [
        (5, 2),
        (5, 0),
        (5, 1),
        (4, 2),
        (4, 0),
        (2, 0),
        (9, 2),
        (10, 2),
        (11, 2),
    ];
    for (a, b) in pairs {
        let d: Vec<f64> = per[a].iter().zip(&per[b]).map(|(x, y)| x - y).collect();
        let mean = d.iter().sum::<f64>() / n;
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let mut means = Vec::with_capacity(2_000);
        for _ in 0..2_000 {
            let mut s = 0.0;
            for _ in 0..d.len() {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                s += d[(x % d.len() as u64) as usize];
            }
            means.push(s / n);
        }
        means.sort_by(f64::total_cmp);
        let wins = d.iter().filter(|v| **v > 0.0).count();
        let losses = d.iter().filter(|v| **v < 0.0).count();
        println!(
            "{} - {}: {mean:+.4} (95 % {:+.4} to {:+.4}), better on {wins}, worse on {losses}",
            modes[a], modes[b], means[50], means[1_949]
        );
    }
    bm25_ms.sort_by(f64::total_cmp);
    println!(
        "bm25-or query: p50 {:.2} ms, p99 {:.2} ms",
        bm25_ms[bm25_ms.len() / 2],
        bm25_ms[bm25_ms.len() * 99 / 100]
    );
}

/// `x` after a round trip through IEEE 754 binary16, rounded to the
/// nearest value (ties away from zero). The values of a unit vector stay
/// far below the largest binary16 value.
fn half(x: f32) -> f32 {
    let a = x.abs();
    let q = if a < 6.103_515_6e-5 {
        // The subnormals of binary16: a step of 2^-24.
        (a * 16_777_216.0).round() / 16_777_216.0
    } else {
        // Keep 10 bits of the 23 bits of the mantissa.
        f32::from_bits((a.to_bits() + 0x1000) & !0x1fff)
    };
    q.copysign(x)
}
