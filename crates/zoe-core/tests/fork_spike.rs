//! The probes of the forks spike. They check the prototype of the overlay
//! store and measure the cost of a fork.

mod support;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use zoe_core::vfs::MemVfs;
use zoe_core::{Flavour, Oid, Options, Store, Tid, ZoeError};

use support::fresh_dir;

/// A pickle of class `m.C` whose state refers to the oids of `refs`.
fn record(tag: u8, refs: &[Oid]) -> Vec<u8> {
    let mut p = b"\x80\x03cm\nC\nq\x00.\x80\x03}".to_vec();
    p.push(b'(');
    p.extend_from_slice(b"K\x00K");
    p.push(tag);
    for (i, oid) in refs.iter().enumerate() {
        p.extend_from_slice(b"K");
        p.push(u8::try_from(i + 1).unwrap());
        p.extend_from_slice(b"C\x08");
        p.extend_from_slice(&oid.0.to_be_bytes());
        p.extend_from_slice(b"h\x00\x86Q");
    }
    p.push(b'u');
    p.push(b'.');
    p
}

fn serial(store: &Store, oid: Oid) -> Tid {
    store.load(oid).map_or(Tid::ZERO, |(_, serial)| serial)
}

/// Commit the records `writes` on `store`, with the current serials.
fn commit(store: &Store, writes: &[(Oid, Vec<u8>)]) -> Tid {
    let mut txn = store.tpc_begin(b"someone", b"fork probe", b"").unwrap();
    for (oid, data) in writes {
        txn.store(*oid, serial(store, *oid), data).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Commit a blob of `bytes` for `oid`.
fn commit_blob(store: &Store, oid: Oid, bytes: &[u8]) -> Tid {
    let mut txn = store.tpc_begin(b"", b"blob", b"").unwrap();
    let mut file = store.new_blob_file().unwrap();
    file.write_all(bytes).unwrap();
    txn.store_blob(oid, serial(store, oid), &record(9, &[]), file)
        .unwrap();
    txn.vote().unwrap();
    txn.finish().unwrap()
}

type KvWrite<'a> = (Flavour, &'a str, &'a [u8], Option<&'a [u8]>);

fn kv_commit(store: &Store, writes: &[KvWrite<'_>]) -> Tid {
    let mut txn = store.tpc_begin(b"", b"kv", b"").unwrap();
    for &(flavour, name, key, value) in writes {
        match value {
            Some(value) => {
                let ttl = (flavour == Flavour::Ephemeral).then(|| Duration::from_secs(600));
                txn.kv_set(flavour, name, key, value, ttl).unwrap();
            }
            None => txn.kv_delete(flavour, name, key).unwrap(),
        }
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// The BLAKE3 hash of every file under `dir`, by path.
fn hashes(dir: &Path) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut stack = vec![dir.to_owned()];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                let key = path.strip_prefix(dir).unwrap().display().to_string();
                out.insert(key, blake3::hash(&bytes).to_hex().to_string());
            }
        }
    }
    out
}

/// What a reader sees of the store: each object as of `tid`, the
/// transaction rows up to `tid`, the history of each object.
#[derive(Debug, PartialEq, Eq)]
struct View {
    objects: BTreeMap<u64, (Vec<u8>, Tid)>,
    txns: Vec<(Tid, Vec<u8>)>,
    history: BTreeMap<u64, Vec<Tid>>,
    undo: Vec<Tid>,
    count: Option<u64>,
}

fn view(store: &Store, oids: &[Oid], tid: Tid) -> View {
    let bound = Tid(tid.0 + 1);
    let mut objects = BTreeMap::new();
    let mut history = BTreeMap::new();
    for &oid in oids {
        if let Ok(Some(r)) = store.load_before(oid, bound) {
            objects.insert(oid.0, (r.data, r.serial));
        }
        if let Ok(h) = store.history(oid, 100) {
            let h: Vec<Tid> = h.into_iter().map(|e| e.tid).filter(|&t| t <= tid).collect();
            if !h.is_empty() {
                history.insert(oid.0, h);
            }
        }
    }
    let txns = store
        .iterator(None, Some(tid))
        .unwrap()
        .map(|t| {
            let t = t.unwrap();
            (t.tid, t.description.clone())
        })
        .collect();
    let undo = store
        .undo_log(bound, 100)
        .unwrap()
        .into_iter()
        .map(|t| t.tid)
        .collect();
    View {
        objects,
        txns,
        history,
        undo,
        count: store.object_count(),
    }
}

#[test]
fn a_fork_reads_the_base_as_of_the_fork_tid_and_never_writes_it() {
    let root = fresh_dir("reads");
    let base_dir = root.path().join("base");
    let oids: Vec<Oid> = (0..6).map(Oid).collect();
    let (t1, t2, view_t1, view_t2, blob_tid);
    {
        let base = Store::open(&base_dir).unwrap();
        t1 = commit(
            &base,
            &[
                (Oid(0), record(1, &[Oid(1), Oid(2)])),
                (Oid(1), record(1, &[])),
                (Oid(2), record(1, &[])),
            ],
        );
        t2 = commit(&base, &[(Oid(1), record(2, &[])), (Oid(3), record(2, &[]))]);
        blob_tid = commit_blob(&base, Oid(4), b"the blob of the base");
        kv_commit(&base, &[(Flavour::Durable, "reg", b"a", Some(b"1"))]);
        view_t1 = view(&base, &oids, t1);
        view_t2 = view(&base, &oids, base.last_transaction());
    }
    let before = hashes(&base_dir);

    // A fork at the last tid and a fork at an old tid.
    let last_fork = root.path().join("fork-last");
    let old_fork = root.path().join("fork-old");
    let at = Store::create_fork(&base_dir, &last_fork, None, None).unwrap();
    let at_old = Store::create_fork(&base_dir, &old_fork, Some(t1), None).unwrap();
    assert_eq!(at_old, t1);
    assert!(at > t2);

    {
        // Two forks read one base at once, in one process.
        let fork = Store::open(&last_fork).unwrap();
        let old = Store::open(&old_fork).unwrap();
        assert_eq!(view(&fork, &oids, at), view_t2);
        // The count of the old fork is the count of the base at t1.
        let old_view = view(&old, &oids, t1);
        assert_eq!(old_view.count, Some(3));
        assert_eq!(
            View {
                count: view_t1.count,
                ..old_view
            },
            view_t1
        );
        // No writer opens the base while a fork reads it.
        assert!(matches!(Store::open(&base_dir), Err(ZoeError::Locked)));
        assert!(matches!(
            Store::open_read_only(&base_dir),
            Err(ZoeError::Locked)
        ));

        // A blob of the base reads through the fork.
        let mut text = String::new();
        fork.open_blob(Oid(4), blob_tid)
            .unwrap()
            .read_to_string(&mut text)
            .unwrap();
        assert_eq!(text, "the blob of the base");
        assert!(
            fork.blob_path(Oid(4), blob_tid)
                .unwrap()
                .starts_with(&base_dir)
        );

        // A commit on the fork has a tid after the fork tid, reads back,
        // and leaves the base as it was.
        let new = fork.new_oid().unwrap();
        assert!(new.0 >= 5, "{new:?}");
        let tf = commit(&fork, &[(Oid(1), record(7, &[])), (new, record(7, &[]))]);
        assert!(tf > at);
        assert_eq!(fork.load(Oid(1)).unwrap().0, record(7, &[]));
        assert_eq!(fork.load(Oid(1)).unwrap().1, tf);
        assert_eq!(
            fork.load_before(Oid(1), tf).unwrap().unwrap().serial,
            view_t2.objects[&1].1
        );
        // The count of the fork counts the new object only.
        assert_eq!(fork.object_count(), Some(view_t2.count.unwrap() + 1));
        let tb = commit_blob(&fork, Oid(4), b"the blob of the fork");
        let mut text = String::new();
        fork.open_blob(Oid(4), tb)
            .unwrap()
            .read_to_string(&mut text)
            .unwrap();
        assert_eq!(text, "the blob of the fork");
        assert!(fork.blob_path(Oid(4), tb).unwrap().starts_with(&last_fork));
        // The history and the undo log go through the fork tid.
        let history: Vec<Tid> = fork
            .history(Oid(1), 10)
            .unwrap()
            .iter()
            .map(|e| e.tid)
            .collect();
        assert_eq!(history[0], tf);
        assert_eq!(&history[1..], &view_t2.history[&1][..]);
        // An undo of a transaction of the base lands in the fork.
        let mut txn = fork.tpc_begin(b"", b"undo", b"").unwrap();
        txn.undo(t2).ok();
        drop(txn);
        // The old fork writes too, with its own tids.
        let to = commit(&old, &[(Oid(3), record(8, &[]))]);
        assert!(to > t1);
        assert_eq!(old.load(Oid(3)).unwrap().0, record(8, &[]));
        // A fork of a fork reads through both.
        drop(old);
    }
    let fork2 = root.path().join("fork-of-fork");
    let at2 = Store::create_fork(&last_fork, &fork2, None, None).unwrap();
    {
        let ff = Store::open(&fork2).unwrap();
        assert_eq!(ff.load(Oid(1)).unwrap().0, record(7, &[]));
        assert_eq!(ff.load(Oid(2)).unwrap().0, record(1, &[]));
        let tff = commit(&ff, &[(Oid(2), record(5, &[]))]);
        assert!(tff > at2);
        let mut text = String::new();
        ff.open_blob(Oid(4), blob_tid)
            .unwrap()
            .read_to_string(&mut text)
            .unwrap();
        assert_eq!(text, "the blob of the base");
        // The durable namespace of the base reads through two levels.
        assert_eq!(
            ff.kv_get(Flavour::Durable, "reg", b"a").unwrap(),
            Some(b"1".to_vec())
        );
    }
    assert_eq!(hashes(&base_dir), before, "the base changed");
    // The base opens for writes again once no fork holds it.
    drop(Store::open(&base_dir).unwrap());
}

#[test]
fn the_namespaces_and_sequences_of_a_fork() {
    let root = fresh_dir("kv");
    let base_dir = root.path().join("base");
    let (t1, base_seq);
    {
        let base = Store::open(&base_dir).unwrap();
        commit(&base, &[(Oid(0), record(1, &[]))]);
        t1 = kv_commit(
            &base,
            &[
                (Flavour::Durable, "reg", b"a", Some(b"1")),
                (Flavour::Durable, "reg", b"b", Some(b"2")),
                (Flavour::Durable, "queue", b"k1", Some(b"op")),
                (Flavour::Ephemeral, "locks", b"l1", Some(b"held")),
            ],
        );
        // The queue changes after t1.
        kv_commit(&base, &[(Flavour::Durable, "queue", b"k2", Some(b"op"))]);
        let seq = base.sequence("uid");
        base_seq = (0..150).map(|_| seq.next().unwrap()).max().unwrap();
    }
    let before = hashes(&base_dir);
    let last = root.path().join("last");
    let old = root.path().join("old");
    Store::create_fork(&base_dir, &last, None, None).unwrap();
    Store::create_fork(&base_dir, &old, Some(t1), None).unwrap();
    {
        let fork = Store::open(&last).unwrap();
        let get = |f, n, k: &[u8]| fork.kv_get(f, n, k).unwrap();
        assert_eq!(get(Flavour::Durable, "reg", b"a"), Some(b"1".to_vec()));
        assert_eq!(
            get(Flavour::Ephemeral, "locks", b"l1"),
            Some(b"held".to_vec())
        );
        // The first write of a namespace copies it; a delete of a key of
        // the base hides the key in the fork.
        kv_commit(
            &fork,
            &[
                (Flavour::Durable, "reg", b"a", None),
                (Flavour::Durable, "reg", b"c", Some(b"3")),
                (Flavour::Ephemeral, "locks", b"l1", None),
            ],
        );
        assert_eq!(get(Flavour::Durable, "reg", b"a"), None);
        assert_eq!(get(Flavour::Durable, "reg", b"b"), Some(b"2".to_vec()));
        assert_eq!(get(Flavour::Durable, "reg", b"c"), Some(b"3".to_vec()));
        assert_eq!(get(Flavour::Ephemeral, "locks", b"l1"), None);
        let keys: Vec<Vec<u8>> = fork
            .kv_scan(Flavour::Durable, "reg", None, None, 100)
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(keys, vec![b"b".to_vec(), b"c".to_vec()]);
        assert!(
            fork.kv_scan(Flavour::Ephemeral, "locks", None, None, 100)
                .unwrap()
                .is_empty()
        );
        // A sequence of the fork gives no value that the base gave.
        let next = fork.sequence("uid").next().unwrap();
        assert!(next > base_seq, "{next} {base_seq}");
    }
    {
        // At an old tid, a namespace that the base changed after the fork
        // tid fails; one that it did not change reads.
        let fork = Store::open(&old).unwrap();
        assert_eq!(
            fork.kv_get(Flavour::Durable, "reg", b"b").unwrap(),
            Some(b"2".to_vec())
        );
        let err = fork.kv_get(Flavour::Durable, "queue", b"k1").unwrap_err();
        assert!(err.to_string().contains("after the fork tid"), "{err}");
    }
    assert_eq!(hashes(&base_dir), before, "the base changed");
}

#[test]
fn a_fork_refuses_a_base_that_changed() {
    let root = fresh_dir("moved");
    let base_dir = root.path().join("base");
    let t1;
    {
        let base = Store::open(&base_dir).unwrap();
        t1 = commit(&base, &[(Oid(0), record(1, &[]))]);
        commit(&base, &[(Oid(1), record(1, &[]))]);
    }
    let fork = root.path().join("fork");
    Store::create_fork(&base_dir, &fork, Some(t1), None).unwrap();
    // The base moves on: the fork still opens and does not see it.
    {
        let base = Store::open(&base_dir).unwrap();
        commit(&base, &[(Oid(0), record(2, &[]))]);
    }
    {
        let f = Store::open(&fork).unwrap();
        assert_eq!(f.load(Oid(0)).unwrap().0, record(1, &[]));
        assert!(f.load(Oid(1)).is_err());
        // A writer holds the base: the fork does not open.
    }
    {
        let _writer = Store::open(&base_dir).unwrap();
        assert!(matches!(Store::open(&fork), Err(ZoeError::Locked)));
    }
    // A pack of the base past the fork tid.
    {
        let base = Store::open(&base_dir).unwrap();
        base.pack(base.last_transaction()).unwrap();
    }
    let err = Store::open(&fork).err().unwrap();
    assert!(err.to_string().contains("packed"), "{err}");
    // Another store at the path of the base.
    std::fs::remove_dir_all(&base_dir).unwrap();
    {
        let other = Store::open(&base_dir).unwrap();
        commit(&other, &[(Oid(0), record(1, &[]))]);
    }
    let err = Store::open(&fork).err().unwrap();
    assert!(err.to_string().contains("not the base"), "{err}");
}

#[test]
fn an_undo_in_a_fork_reaches_a_transaction_of_the_base() {
    let root = fresh_dir("undo");
    let base_dir = root.path().join("base");
    let t2;
    {
        let base = Store::open(&base_dir).unwrap();
        commit(&base, &[(Oid(0), record(1, &[]))]);
        t2 = commit(&base, &[(Oid(0), record(2, &[]))]);
    }
    let before = hashes(&base_dir);
    let dir = root.path().join("fork");
    Store::create_fork(&base_dir, &dir, None, None).unwrap();
    {
        let fork = Store::open(&dir).unwrap();
        let log: Vec<Tid> = fork
            .undo_log(Tid::MAX, 10)
            .unwrap()
            .into_iter()
            .map(|t| t.tid)
            .collect();
        assert_eq!(log.len(), 2);
        assert_eq!(log[0], t2);
        let mut txn = fork.tpc_begin(b"", b"undo", b"").unwrap();
        txn.undo(t2).unwrap();
        txn.vote().unwrap();
        let tu = txn.finish().unwrap();
        assert!(tu > t2);
        assert_eq!(fork.load(Oid(0)).unwrap().0, record(1, &[]));
    }
    assert_eq!(hashes(&base_dir), before);
}

#[test]
fn a_fork_deletes_an_object_of_the_base_and_refuses_a_pack() {
    let root = fresh_dir("delete");
    let base_dir = root.path().join("base");
    let t1;
    {
        let base = Store::open(&base_dir).unwrap();
        t1 = commit(
            &base,
            &[(Oid(0), record(1, &[Oid(1)])), (Oid(1), record(1, &[]))],
        );
    }
    let before = hashes(&base_dir);
    let dir = root.path().join("fork");
    Store::create_fork(&base_dir, &dir, None, None).unwrap();
    {
        let fork = Store::open(&dir).unwrap();
        let mut txn = fork.tpc_begin(b"", b"delete", b"").unwrap();
        txn.delete(Oid(1), t1).unwrap();
        txn.vote().unwrap();
        txn.finish().unwrap();
        assert!(fork.load(Oid(1)).is_err());
        assert_eq!(fork.object_count().unwrap(), 2);
        let err = fork.pack(fork.last_transaction()).err().unwrap();
        assert!(err.to_string().contains("does not pack a fork"), "{err}");
    }
    assert_eq!(hashes(&base_dir), before);
    let base = Store::open(&base_dir).unwrap();
    assert_eq!(base.load(Oid(1)).unwrap().0, record(1, &[]));
}

#[test]
fn an_in_memory_fork_of_an_open_store() {
    let root = fresh_dir("memory");
    let base = Store::open(root.path().join("base")).unwrap();
    commit(&base, &[(Oid(0), record(1, &[])), (Oid(1), record(1, &[]))]);
    let path = root.path().join("base");
    let f1 = base
        .fork_in(MemVfs::new(), memory_options(), &path)
        .unwrap();
    commit(&f1, &[(Oid(1), record(2, &[]))]);
    let f2 = f1.fork_in(MemVfs::new(), memory_options(), &path).unwrap();
    commit(&f2, &[(Oid(1), record(3, &[]))]);
    assert_eq!(base.load(Oid(1)).unwrap().0, record(1, &[]));
    assert_eq!(f1.load(Oid(1)).unwrap().0, record(2, &[]));
    assert_eq!(f2.load(Oid(1)).unwrap().0, record(3, &[]));
    drop(f2);
    drop(f1);
    commit(&base, &[(Oid(1), record(4, &[]))]);
}

/// The options of a fork in memory: no log, a small page cache.
fn memory_options() -> Options {
    let mut options = Options::default();
    options.write_log.enabled = false;
    options.cache_size = Some(1 << 20);
    options
}

fn rss_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find(|l| l.starts_with("VmRSS:"))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

/// The cost of making and discarding a fork. Run with `--ignored
/// --nocapture`, in release.
#[test]
#[ignore]
fn measure_the_cost_of_a_fork() {
    fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                out.extend(walk(&path));
            } else {
                out.push(path);
            }
        }
        out
    }
    let root = fresh_dir("cost");
    let base_dir = root.path().join("base");
    let objects: u64 = std::env::var("FORK_PROBE_OBJECTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000);
    {
        let base = Store::open(&base_dir).unwrap();
        let mut oid = 0;
        while oid < objects {
            let batch: Vec<(Oid, Vec<u8>)> = (oid..(oid + 1000).min(objects))
                .map(|o| (Oid(o), record(1, &[])))
                .collect();
            commit(&base, &batch);
            oid += 1000;
        }
        kv_commit(&base, &[(Flavour::Durable, "reg", b"a", Some(b"1"))]);
    }
    let rounds: u32 = std::env::var("FORK_PROBE_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    // On disk: make, open, one commit, close, remove.
    let start = Instant::now();
    let mut make = Duration::ZERO;
    let mut open = Duration::ZERO;
    let mut write = Duration::ZERO;
    let mut close = Duration::ZERO;
    for i in 0..rounds {
        let dir = root.path().join(format!("f{i}"));
        let t = Instant::now();
        Store::create_fork(&base_dir, &dir, None, None).unwrap();
        make += t.elapsed();
        let t = Instant::now();
        let fork = Store::open(&dir).unwrap();
        open += t.elapsed();
        let t = Instant::now();
        commit(&fork, &[(Oid(1), record(2, &[]))]);
        write += t.elapsed();
        if i == 0 {
            let size: u64 = walk(&dir).iter().map(|p| p.metadata().unwrap().len()).sum();
            println!(
                "a fork folder after one commit: {size} bytes in {} files",
                walk(&dir).len()
            );
        }
        let t = Instant::now();
        drop(fork);
        std::fs::remove_dir_all(&dir).unwrap();
        close += t.elapsed();
    }
    let total = start.elapsed();
    println!(
        "on disk, {objects} objects: {rounds} forks in {total:?}: {:.0} forks/s; make {:?}, open {:?}, commit {:?}, close+remove {:?} each",
        f64::from(rounds) / total.as_secs_f64(),
        make / rounds,
        open / rounds,
        write / rounds,
        close / rounds
    );
    // On disk, with the log off.
    let start = Instant::now();
    for i in 0..rounds {
        let dir = root.path().join(format!("g{i}"));
        Store::create_fork(&base_dir, &dir, None, None).unwrap();
        let mut options = Options::default();
        options.write_log.enabled = false;
        let fork = Store::open_with(&dir, options).unwrap();
        commit(&fork, &[(Oid(1), record(2, &[]))]);
        drop(fork);
        std::fs::remove_dir_all(&dir).unwrap();
    }
    let total = start.elapsed();
    println!(
        "on disk, log off: {:.0} forks/s, {:?} each",
        f64::from(rounds) / total.as_secs_f64(),
        total / rounds
    );
    // In memory, over the open base, stacked three deep per round.
    let base = Store::open(&base_dir).unwrap();
    let rss0 = rss_kib();
    let start = Instant::now();
    let rounds_mem = 1000;
    let mut peak = 0;
    for _ in 0..rounds_mem {
        let f1 = base
            .fork_in(MemVfs::new(), memory_options(), &base_dir)
            .unwrap();
        commit(&f1, &[(Oid(1), record(2, &[]))]);
        peak = peak.max(rss_kib());
        drop(f1);
    }
    let total = start.elapsed();
    println!(
        "in memory: {rounds_mem} forks in {total:?}: {:.0} forks/s, {:?} each; RSS {} KiB before, {} KiB after, peak {} KiB",
        f64::from(rounds_mem) / total.as_secs_f64(),
        total / rounds_mem,
        rss0,
        rss_kib(),
        peak
    );
    let start = Instant::now();
    let mut held = Vec::new();
    for _ in 0..100 {
        let f = base
            .fork_in(MemVfs::new(), memory_options(), &base_dir)
            .unwrap();
        commit(&f, &[(Oid(1), record(2, &[]))]);
        held.push(f);
    }
    println!(
        "in memory: 100 forks held at once: {:?}, RSS {} KiB (from {} KiB)",
        start.elapsed(),
        rss_kib(),
        rss0
    );
    drop(held);
    // Stack depth: a fork of a fork, 8 levels, then a read of an object of
    // the base through all of them.
    let mut stack: Vec<Store> = Vec::new();
    let t = Instant::now();
    for level in 0..8u8 {
        let next = match stack.last() {
            Some(top) => top.fork_in(MemVfs::new(), memory_options(), &base_dir),
            None => base.fork_in(MemVfs::new(), memory_options(), &base_dir),
        }
        .unwrap();
        commit(&next, &[(Oid(2), record(level, &[]))]);
        stack.push(next);
    }
    let made = t.elapsed();
    let top = stack.last().unwrap();
    let t = Instant::now();
    for _ in 0..10_000 {
        top.load(Oid(3)).unwrap();
    }
    let deep = t.elapsed() / 10_000;
    let t = Instant::now();
    for _ in 0..10_000 {
        base.load(Oid(3)).unwrap();
    }
    let flat = t.elapsed() / 10_000;
    println!(
        "8 stacked forks made in {made:?}; a load of a base object through 8 levels {deep:?}, on the base {flat:?}"
    );
}
