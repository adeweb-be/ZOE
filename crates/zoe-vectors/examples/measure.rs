//! The measures of the spike of the passages.
//!
//! `measure count CORPUS` cuts each text of CORPUS into passages and prints
//! the counts, with no store. `measure size CORPUS DIR DIM...` loads the
//! texts as text deltas into a new store in DIR for each dimension, runs
//! the follower with a stub provider over them, and prints the rows and
//! the bytes of `vectors`. `measure edit CORPUS DIR DIM WRITERS EDITS`
//! loads the texts, runs the follower, then commits edits from WRITERS
//! threads, first without the follower and then with it, and prints the
//! time of the commits, the time of the puts and the time of the reads as
//! of an old tid.
//!
//! CORPUS holds one JSON object per line: `rid`, `type` and `text`, as
//! `spike/corpus_texts.py` writes it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use zoe_core::{Oid, Options, Store, Tid};
use zoe_vectors::chunk::{Chunking, passages};
use zoe_vectors::follow::Follower;
use zoe_vectors::policy::Policy;
use zoe_vectors::provider::{Provider, Stub};

const INDEX: &str = "SearchableText";
const CATALOG: Oid = Oid(0x10);
/// The records of one edit, and the bytes of each: about the 78 KB of one
/// save of B5 `edit` on `zoe serve`.
const EDIT_RECORDS: usize = 30;
const RECORD_BYTES: usize = 2_600;

struct Entry {
    rid: i32,
    kind: String,
    text: String,
}

fn load(path: &Path) -> Vec<Entry> {
    let data = std::fs::read_to_string(path).expect("reads the corpus");
    data.lines()
        .map(|line| {
            let value: serde_json::Value = serde_json::from_str(line).expect("a JSON line");
            Entry {
                rid: value["rid"].as_i64().expect("rid") as i32,
                kind: value["type"].as_str().expect("type").to_owned(),
                text: value["text"].as_str().expect("text").to_owned(),
            }
        })
        .collect()
}

fn pct(values: &mut [Duration], p: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort();
    let at = ((values.len() as f64 - 1.0) * p).round() as usize;
    values[at].as_secs_f64() * 1e3
}

fn summary(label: &str, values: &mut [Duration]) {
    let total: Duration = values.iter().sum();
    println!(
        "{label}: n {} p50 {:.3} ms p90 {:.3} ms p99 {:.3} ms max {:.3} ms total {:.1} ms",
        values.len(),
        pct(values, 0.5),
        pct(values, 0.9),
        pct(values, 0.99),
        pct(values, 1.0),
        total.as_secs_f64() * 1e3
    );
}

/// Open a store in `dir`. With `NO_LOG` set in the environment, the
/// store writes each commit batch straight into redb, with no log.
fn open(dir: &Path) -> Store {
    let mut options = Options {
        pack_gc: false,
        ..Options::default()
    };
    options.write_log.enabled = std::env::var_os("NO_LOG").is_none();
    Store::open_with(dir, options).expect("opens")
}

/// Commit the texts of `corpus` as text deltas, 100 for each commit.
fn load_texts(store: &Store, corpus: &[Entry]) -> Tid {
    let mut last = Tid::ZERO;
    for chunk in corpus.chunks(100) {
        let before = Tid(store.last_transaction().0 + 1);
        let mut txn = store.tpc_begin(b"", b"load", b"").expect("begins");
        for entry in chunk {
            txn.text_set(CATALOG, INDEX, entry.rid, "", &entry.text, before)
                .expect("stages");
        }
        txn.vote().expect("votes");
        last = txn.finish().expect("finishes");
    }
    last
}

fn file_size(dir: &Path) -> u64 {
    std::fs::metadata(dir.join("zoe.redb")).map_or(0, |m| m.len())
}

/// Return the rows of `vectors` and the bytes of their keys and frames.
fn table_bytes(store: &Store, model: &str, width: usize) -> (u64, u64) {
    let mut rows = 0;
    let mut bytes = 0;
    store
        .vectors_as_of(CATALOG, INDEX, model, Tid::MAX, |_, _, found| {
            rows += found.len() as u64;
            for row in found {
                // The key: the delta key of 8 + 1 + 14 + 4 + 8 bytes, the
                // model, the number; the frame: the header and the payload.
                let key = 8 + 1 + INDEX.len() + 4 + 8 + 1 + model.len() + 4;
                let scale = if width == 1 { 4 } else { 0 };
                let frame = 32 + 11 + scale + width * row.passage.vector.len();
                bytes += (key + frame) as u64;
            }
        })
        .expect("reads");
    (rows, bytes)
}

fn count(corpus: &[Entry]) {
    let chunking = Chunking::default();
    let mut by_kind: HashMap<&str, (u64, u64, u64)> = HashMap::new();
    let mut per_doc: Vec<u64> = Vec::new();
    for entry in corpus {
        let n = passages(&entry.text, chunking).len() as u64;
        let slot = by_kind.entry(entry.kind.as_str()).or_default();
        slot.0 += 1;
        slot.1 += n;
        slot.2 += entry.text.len() as u64;
        per_doc.push(n);
    }
    let mut kinds: Vec<_> = by_kind.into_iter().collect();
    kinds.sort();
    let total: u64 = per_doc.iter().sum();
    for (kind, (docs, n, bytes)) in kinds {
        println!("{kind}: texts {docs} passages {n} text bytes {bytes}");
    }
    per_doc.sort_unstable();
    println!(
        "texts {} passages {} per text p50 {} max {}",
        corpus.len(),
        total,
        per_doc[per_doc.len() / 2],
        per_doc[per_doc.len() - 1]
    );
}

fn size(corpus: &[Entry], dir: &Path, dims: &[(usize, u8)]) {
    let kinds: HashMap<i32, String> = corpus.iter().map(|e| (e.rid, e.kind.clone())).collect();
    let type_of = move |rid: i32| kinds.get(&rid).cloned();
    for &(dim, encoding) in dims {
        let width = [0, 4, 2, 1][usize::from(encoding)];
        let path = dir.join(format!("size-{dim}-{encoding}"));
        let _ = std::fs::remove_dir_all(&path);
        let store = open(&path);
        load_texts(&store, corpus);
        drop(store);
        let before = file_size(&path);
        let store = open(&path);
        let stub = Stub::new(dim);
        let started = Instant::now();
        let mut follower =
            Follower::start(&store, CATALOG, Policy::new(stub.model()), &stub, &type_of)
                .expect("starts")
                .with_encoding(encoding);
        let mut step = follower.step(store.last_transaction()).expect("steps");
        let elapsed = started.elapsed();
        store.sync().expect("syncs");
        let (rows, bytes) = table_bytes(&store, stub.model(), width);
        for table in ["vectors", "text_deltas"] {
            if let Some([leaf, branch, stored, meta, frag]) =
                store.table_stats(table).expect("stats")
            {
                let pages = (leaf + branch) * 4096;
                println!(
                    "  {table}: leaf pages {leaf} branch pages {branch} = {pages} bytes; stored {stored} metadata {meta} fragmented {frag}: {:.0} bytes per passage",
                    (stored + meta + frag) as f64 / rows as f64
                );
            }
        }
        drop(follower);
        drop(store);
        let after = file_size(&path);
        println!(
            "dim {dim} encoding {encoding}: texts {} passages {} rows {rows} row bytes {bytes} ({:.0} per passage) file {before} -> {after} (+{}, {:.0} per passage) follower {:.0} ms (embed {:.0} ms, puts {:.0} ms)",
            step.texts,
            step.passages,
            bytes as f64 / rows as f64,
            after - before,
            (after - before) as f64 / rows as f64,
            elapsed.as_secs_f64() * 1e3,
            step.embed.as_secs_f64() * 1e3,
            step.put.as_secs_f64() * 1e3,
        );
        summary(
            &format!("dim {dim} encoding {encoding} put of one text"),
            &mut step.puts,
        );
        let _ = std::fs::remove_dir_all(&path);
    }
}

/// The state of one writer: its oids with their serials, and its rids.
struct Writer {
    oids: Vec<(Oid, Tid)>,
    rids: Vec<usize>,
    next: usize,
}

/// Commit one edit: the records of a save and the new text of one entry.
fn edit(store: &Store, writer: &mut Writer, corpus: &[Entry], round: usize) -> Duration {
    let entry = &corpus[writer.rids[writer.next % writer.rids.len()]];
    writer.next += 1;
    let text = format!("{} edited {round}", entry.text);
    let pickle = vec![(round % 251) as u8 + 1; RECORD_BYTES];
    let started = Instant::now();
    let before = Tid(store.last_transaction().0 + 1);
    let mut txn = store.tpc_begin(b"editor", b"edit", b"").expect("begins");
    for (oid, serial) in &writer.oids {
        txn.store(*oid, *serial, &pickle).expect("stores");
    }
    txn.text_set(CATALOG, INDEX, entry.rid, "", &text, before)
        .expect("stages");
    txn.vote().expect("votes");
    let tid = txn.finish().expect("finishes");
    let elapsed = started.elapsed();
    for slot in &mut writer.oids {
        slot.1 = tid;
    }
    elapsed
}

fn writers(store: &Store, corpus: &[Entry], count: usize) -> Vec<Writer> {
    let documents: Vec<usize> = (0..corpus.len())
        .filter(|&i| corpus[i].kind == "Document" || corpus[i].kind == "News Item")
        .collect();
    (0..count)
        .map(|w| Writer {
            oids: (0..EDIT_RECORDS)
                .map(|_| (store.new_oid().expect("an oid"), Tid::ZERO))
                .collect(),
            rids: documents.iter().copied().skip(w).step_by(count).collect(),
            next: 0,
        })
        .collect()
}

/// Run `edits` edits on each writer at once. With `follow`, run the
/// follower beside them until it holds the last commit. Return the time of
/// each commit and the puts of the follower.
fn run(
    store: &Store,
    corpus: &[Entry],
    writers: &mut [Writer],
    edits: usize,
    follower: Option<&mut Follower<'_>>,
    round0: usize,
) -> (Vec<Duration>, Vec<Duration>, u64, Duration) {
    let times = Mutex::new(Vec::new());
    let done = AtomicBool::new(false);
    let mut puts = Vec::new();
    let mut passages = 0;
    let started = Instant::now();
    let mut elapsed = Duration::ZERO;
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (w, writer) in writers.iter_mut().enumerate() {
            let times = &times;
            handles.push(scope.spawn(move || {
                let mut own = Vec::with_capacity(edits);
                for i in 0..edits {
                    own.push(edit(store, writer, corpus, round0 + w * edits + i));
                }
                times.lock().expect("lock").extend(own);
            }));
        }
        let follow = scope.spawn(|| {
            let Some(follower) = follower else {
                return;
            };
            loop {
                let finished = done.load(Ordering::Acquire);
                let last = store.last_transaction();
                if last > follower.position() {
                    let step = follower.step(last).expect("steps");
                    puts.extend(step.puts);
                    passages += step.passages;
                } else if finished {
                    break;
                } else {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        });
        for handle in handles {
            handle.join().expect("a writer");
        }
        elapsed = started.elapsed();
        done.store(true, Ordering::Release);
        follow.join().expect("the follower");
    });
    (times.into_inner().expect("lock"), puts, passages, elapsed)
}

fn edit_measure(corpus: &[Entry], dir: &Path, dim: usize, count: usize, edits: usize) {
    let kinds: HashMap<i32, String> = corpus.iter().map(|e| (e.rid, e.kind.clone())).collect();
    let type_of = move |rid: i32| kinds.get(&rid).cloned();
    let path = dir.join(format!("edit-{dim}"));
    let _ = std::fs::remove_dir_all(&path);
    let store = Arc::new(open(&path));
    let loaded = load_texts(&store, corpus);
    let stub = Stub::new(dim);
    let mut follower = Follower::start(&store, CATALOG, Policy::new(stub.model()), &stub, &type_of)
        .expect("starts");
    follower.step(store.last_transaction()).expect("steps");
    let mut writers = writers(&store, corpus, count);
    for repeat in 0..2 {
        let (mut off, _, _, off_time) = run(&store, corpus, &mut writers, edits, None, 0);
        summary(
            &format!("[{repeat}] dim {dim} writers {count} commits, no follower"),
            &mut off,
        );
        println!(
            "  {:.1} commits/s",
            off.len() as f64 / off_time.as_secs_f64()
        );
        follower.step(store.last_transaction()).expect("steps");
        let (mut on, mut puts, passages, on_time) = run(
            &store,
            corpus,
            &mut writers,
            edits,
            Some(&mut follower),
            1_000_000,
        );
        summary(
            &format!("[{repeat}] dim {dim} writers {count} commits, follower"),
            &mut on,
        );
        println!(
            "  {:.1} commits/s, {} puts of {passages} passages",
            on.len() as f64 / on_time.as_secs_f64(),
            puts.len()
        );
        summary(
            &format!("[{repeat}] dim {dim} put of one edited text"),
            &mut puts,
        );
    }
    // The reads as of a tid: the text of the load, and the newest text.
    let edited: Vec<i32> = writers
        .iter()
        .flat_map(|w| {
            w.rids
                .iter()
                .take(w.next.min(w.rids.len()))
                .map(|&i| corpus[i].rid)
        })
        .take(300)
        .collect();
    let now = Tid(store.last_transaction().0 + 1);
    let then = Tid(loaded.0 + 1);
    for (label, at) in [("now", now), ("old", then)] {
        let mut times = Vec::new();
        let mut rows = 0;
        for &rid in &edited {
            let started = Instant::now();
            if let Some((tid, _)) = store.text_live(CATALOG, INDEX, rid, at).expect("reads") {
                rows += store
                    .vectors_of(CATALOG, INDEX, rid, tid, stub.model())
                    .expect("reads")
                    .len();
            }
            times.push(started.elapsed());
        }
        summary(&format!("read of one document as of {label}"), &mut times);
        println!("  rows {rows}");
        for _ in 0..3 {
            let started = Instant::now();
            let counts = store
                .vectors_as_of(CATALOG, INDEX, stub.model(), at, |_, _, _| {})
                .expect("reads");
            println!(
                "scan of the index as of {label}: {:.1} ms, {counts:?}",
                started.elapsed().as_secs_f64() * 1e3
            );
        }
    }
    drop(follower);
    drop(store);
    let _ = std::fs::remove_dir_all(&path);
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let corpus = load(Path::new(&args[2]));
    match args[1].as_str() {
        "count" => count(&corpus),
        "size" => {
            let dims: Vec<(usize, u8)> = args[4..]
                .iter()
                .map(|d| match d.strip_suffix('h') {
                    Some(d) => (d.parse().expect("a dim"), 2),
                    None => match d.strip_suffix('b') {
                        Some(d) => (d.parse().expect("a dim"), 3),
                        None => (d.parse().expect("a dim"), 1),
                    },
                })
                .collect();
            size(&corpus, &PathBuf::from(&args[3]), &dims);
        }
        "edit" => edit_measure(
            &corpus,
            &PathBuf::from(&args[3]),
            args[4].parse().expect("a dim"),
            args[5].parse().expect("writers"),
            args[6].parse().expect("edits"),
        ),
        other => panic!("unknown mode {other}"),
    }
}
