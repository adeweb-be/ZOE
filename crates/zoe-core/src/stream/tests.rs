//! The tests of the stream. A model of a reader applies each part. A
//! reader that followed the store must hold what a new copy holds.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::*;
use crate::testing::HeldClock;
use crate::vectors::Passage;
use crate::vfs::MemVfs;
use crate::{Options, Subscribed, SystemClock, VectorEncoding};

/// The bytes of one step. A test with small transactions gets several of
/// them in a step.
const STEP: usize = 1 << 12;

/// A pickle that sends its batch into the tables, not into the log.
const LARGE: usize = 80 << 10;

/// The record of an empty root object. A pack decodes it.
const ROOT: &[u8] = b"\x80\x03cm\nC\nq\x00.\x80\x03}.";

/// What a reader of a stream holds.
#[derive(Debug, Default, PartialEq)]
struct Model {
    commits: BTreeMap<Tid, Vec<Item>>,
    sequences: BTreeMap<String, u64>,
    ephemeral: BTreeMap<(String, Vec<u8>), (u64, Vec<u8>)>,
    durable: BTreeMap<(String, Vec<u8>), Vec<u8>>,
    messages: BTreeMap<(String, Tid, u32), Vec<u8>>,
    consumers: BTreeMap<(String, String), Tid>,
    marks: BTreeMap<(Oid, Tid, String), Tid>,
    kept: BTreeMap<(Oid, Tid), Vec<u8>>,
    derived: BTreeMap<String, Item>,
    watermark: Option<Tid>,
}

impl Model {
    fn item(&mut self, item: Item) {
        match item {
            Item::Record { .. } | Item::Text(_) => panic!("{item:?} outside a commit"),
            Item::Ephemeral {
                name,
                key,
                expiry,
                value,
            } => {
                self.ephemeral.insert((name, key), (expiry, value));
            }
            Item::Durable(row) => {
                self.durable.insert((row.name, row.key), row.payload);
            }
            Item::Removed { flavour, name, key } => match flavour {
                Flavour::Ephemeral => drop(self.ephemeral.remove(&(name, key))),
                Flavour::Durable => drop(self.durable.remove(&(name, key))),
            },
            Item::Message {
                topic,
                tid,
                index,
                payload,
            } => {
                self.messages.insert((topic, tid, index), payload);
            }
            Item::Mark(mark) => {
                self.marks
                    .insert((mark.oid, mark.tid, mark.owner), mark.set);
            }
            Item::Unmark { oid, tid, owner } => {
                self.marks.remove(&(oid, tid, owner));
            }
            Item::Consumer {
                topic,
                name,
                position,
                ..
            } => {
                self.consumers.insert((topic, name), position);
            }
            Item::Kept { oid, tid, data, .. } => {
                self.kept.insert((oid, tid), data);
            }
            Item::Vectors { rid, tid, .. } => {
                self.derived.insert(format!("vectors {rid} {tid:?}"), item);
            }
            Item::Derivation { oid, tid, .. } => {
                self.derived
                    .insert(format!("derivation {oid:?} {tid:?}"), item);
            }
            Item::Watermark(tid) => self.watermark = Some(tid),
        }
    }

    fn apply(&mut self, part: Streamed) {
        match part {
            Streamed::Commit(commit) => {
                assert!(
                    self.commits
                        .last_key_value()
                        .is_none_or(|(&last, _)| last < commit.tid),
                    "the commits come in tid order, each once"
                );
                let (history, state) = commit
                    .items
                    .into_iter()
                    .partition(|item| matches!(item, Item::Record { .. } | Item::Text(_)));
                self.commits.insert(commit.tid, history);
                let state: Vec<Item> = state;
                state.into_iter().for_each(|item| self.item(item));
            }
            Streamed::Sequence { name, end } => {
                let last = self.sequences.entry(name).or_default();
                *last = end.max(*last);
            }
            Streamed::Rows(rows) => {
                if rows.replace {
                    let kept = |name: &str| rows.name.as_ref().is_some_and(|only| only != name);
                    match rows.of {
                        RowsOf::Ephemeral => self.ephemeral.retain(|(name, _), _| kept(name)),
                        RowsOf::Durable => self.durable.retain(|(name, _), _| kept(name)),
                        RowsOf::Outbox => self.messages.clear(),
                        RowsOf::Consumers => self.consumers.clear(),
                        RowsOf::Marks => self.marks.clear(),
                        RowsOf::Kept => self.kept.clear(),
                        RowsOf::Vectors | RowsOf::Derivations | RowsOf::Watermark => {}
                    }
                }
                rows.items.into_iter().for_each(|item| self.item(item));
            }
            Streamed::Packed { .. } => {}
        }
    }
}

/// Return a new store. Its time stands still, so no pause comes before a
/// large pickle.
fn store() -> Store {
    Store::open_full(MemVfs::new(), HeldClock::default(), Options::default()).unwrap()
}

fn open(store: &Store, after: Tid) -> Stream {
    store.stream(after, Arc::new(|| {})).unwrap()
}

/// Give each part that waits to `model`, and return the parts.
fn drain(store: &Store, stream: &mut Stream, model: &mut Model) -> Vec<Streamed> {
    let mut all = Vec::new();
    loop {
        let live = stream.is_live();
        let parts = store.stream_next(stream, STEP).unwrap().expect("no pack");
        if live && stream.is_live() && parts.is_empty() {
            return all;
        }
        for part in parts {
            model.apply(part.clone());
            all.push(part);
        }
    }
}

/// Check that `model` holds what a new copy of `store` holds.
fn check(store: &Store, model: &Model) {
    let mut copy = Model::default();
    drain(store, &mut open(store, Tid::ZERO), &mut copy);
    assert_eq!(*model, copy);
}

/// Commit a transaction that `write` fills.
fn commit(store: &Store, write: impl FnOnce(&mut crate::Txn<&Store>)) -> Tid {
    let mut txn = store.tpc_begin(b"user", b"a commit", b"").unwrap();
    write(&mut txn);
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Commit the pickle `data` over the current record of `oid`, with the row
/// `key` of the durable namespace `name`.
fn commit_with_row(store: &Store, oid: Oid, data: &[u8], name: &str, key: &[u8]) -> Tid {
    let serial = store.load(oid).map_or(Tid::ZERO, |(_, tid)| tid);
    commit(store, |txn| {
        txn.store(oid, serial, data).unwrap();
        txn.kv_set(Flavour::Durable, name, key, data, None).unwrap();
    })
}

/// Write each kind of row once.
fn write_everything(store: &Store) -> Tid {
    store.sequence("intids").next().unwrap();
    let first = commit_with_row(store, Oid(0), b"a root", "registry", b"a");
    let tid = commit(store, |txn| {
        txn.store(Oid(0), first, b"a second root").unwrap();
        txn.store(Oid(2), Tid::ZERO, b"another").unwrap();
        let ttl = Some(Duration::from_secs(60));
        txn.kv_set(Flavour::Ephemeral, "sessions", b"s", b"v", ttl)
            .unwrap();
        txn.kv_delete(Flavour::Durable, "registry", b"a").unwrap();
        txn.kv_set(Flavour::Durable, "registry", b"b", b"2", None)
            .unwrap();
        txn.outbox_put("mail", b"a message").unwrap();
        txn.outbox_put("mail", b"a second message").unwrap();
        txn.text_set(Oid(0), "text", 7, "en", "some words", Tid::MAX)
            .unwrap();
        txn.text_clear(Oid(0), "other").unwrap();
        txn.keep(Oid(0), Some(first), "history").unwrap();
    });
    let passage = Passage {
        start: 0,
        end: 4,
        vector: &[1.0, 2.0],
    };
    let encoding = VectorEncoding::Float32;
    store
        .vector_put(Oid(0), "text", 7, tid, "model", &[passage], encoding)
        .unwrap();
    store
        .derivation_put(Oid(2), tid, "thumbnail", "small", b"bytes", None)
        .unwrap();
    let subscribed: Subscribed = store.outbox_subscribe("mail", "sender").unwrap();
    assert!(!subscribed.revived);
    tid
}

#[test]
fn a_copy_gives_each_kind_of_row() {
    let store = store();
    let tid = write_everything(&store);
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    assert!(!stream.is_live());
    drain(&store, &mut stream, &mut model);
    assert!(stream.is_live() && !stream.holds_snapshot());
    assert_eq!(stream.position(), tid);

    assert_eq!(model.commits.len(), 2);
    assert_eq!(model.commits[&tid].len(), 4, "{:?}", model.commits[&tid]);
    assert_eq!(model.sequences["intids"], 101);
    assert_eq!(model.ephemeral.len(), 1);
    // The row and the generation row.
    assert_eq!(model.durable.len(), 2);
    assert_eq!(model.messages.len(), 2);
    assert_eq!(model.consumers.len(), 1);
    assert_eq!(model.marks.len(), 1);
    assert_eq!(model.derived.len(), 2);
    assert_eq!(model.watermark, Some(Tid::ZERO));
}

#[test]
fn an_empty_store_gives_an_empty_state() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    drain(&store, &mut stream, &mut model);
    assert!(model.commits.is_empty() && model.watermark.is_some());
    // The same stream then gives each write from the log.
    write_everything(&store);
    let parts = drain(&store, &mut stream, &mut model);
    let state =
        |part: &Streamed| matches!(part, Streamed::Rows(rows) if rows.of == RowsOf::Watermark);
    assert!(!parts.iter().any(state), "no state again: {parts:?}");
    check(&store, &model);
}

#[test]
fn a_direct_batch_gives_the_namespaces_that_it_wrote_again() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    commit_with_row(&store, Oid(1), b"small", "other", b"o");
    drain(&store, &mut stream, &mut model);
    store.fold().unwrap();
    commit(&store, |txn| {
        txn.store(Oid(3), Tid::ZERO, &vec![7; LARGE]).unwrap();
        txn.kv_set(Flavour::Durable, "registry", b"k", b"v", None)
            .unwrap();
        txn.outbox_put("mail", b"a message").unwrap();
    });
    let parts = drain(&store, &mut stream, &mut model);
    let mut names: Vec<(RowsOf, Option<&str>, bool)> = parts
        .iter()
        .filter_map(|part| match part {
            Streamed::Rows(rows) => Some((rows.of, rows.name.as_deref(), rows.replace)),
            _ => None,
        })
        .collect();
    // The rows of a namespace can come in more than one part. The first one
    // replaces the rows of the reader, and the next ones add to it.
    names.dedup_by(|next, first| (next.0, next.1) == (first.0, first.1) && !next.2);
    assert_eq!(
        names,
        [
            (RowsOf::Durable, Some("registry"), true),
            (RowsOf::Outbox, None, false),
            (RowsOf::Watermark, None, true),
        ]
    );
    check(&store, &model);
}

/// The commits that a stream gives from the tables come in more than one
/// step and in more than one round. The state after them holds what each of
/// them wrote.
#[test]
fn the_state_after_many_rounds_holds_what_each_commit_wrote() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    commit_with_row(&store, Oid(1), b"first", "other", b"o");
    drain(&store, &mut stream, &mut model);
    for n in 0..60u8 {
        commit(&store, |txn| {
            txn.store(Oid(10 + u64::from(n)), Tid::ZERO, &[n; 1000])
                .unwrap();
            txn.kv_set(Flavour::Durable, &format!("n{}", n % 12), &[n], b"v", None)
                .unwrap();
            txn.outbox_put("mail", &[n]).unwrap();
        });
        if n % 20 == 0 {
            store.fold().unwrap();
        }
    }
    store.fold().unwrap();
    drain(&store, &mut stream, &mut model);
    assert_eq!(model.messages.len(), 60);
    check(&store, &model);
}

#[test]
fn a_commit_of_many_namespaces_gives_no_state_again_in_the_live_part() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    commit_with_row(&store, Oid(1), b"first", "other", b"o");
    drain(&store, &mut stream, &mut model);
    let wide = |value: &[u8]| {
        commit(&store, |txn| {
            for n in 0..40u8 {
                txn.kv_set(Flavour::Durable, &format!("n{n}"), b"k", value, None)
                    .unwrap();
            }
        })
    };
    wide(b"1");
    let parts = drain(&store, &mut stream, &mut model);
    assert!(
        parts.iter().all(|part| matches!(part, Streamed::Commit(_))),
        "{parts:?}"
    );
    check(&store, &model);
    // From the tables, the whole state follows such a commit.
    wide(b"2");
    store.fold().unwrap();
    drain(&store, &mut stream, &mut model);
    check(&store, &model);
}

#[test]
fn a_stream_slower_than_the_fold_goes_back_to_the_tables() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    drain(&store, &mut stream, &mut model);
    let first = write_everything(&store);
    store.fold().unwrap();
    commit(&store, |txn| {
        txn.release(Oid(0), first, "history").unwrap();
        txn.kv_delete(Flavour::Ephemeral, "sessions", b"s").unwrap();
    });
    commit_with_row(&store, Oid(2), b"again", "registry", b"c");
    store.fold().unwrap();
    commit_with_row(&store, Oid(2), b"in the log", "registry", b"d");
    drain(&store, &mut stream, &mut model);
    check(&store, &model);
}

#[test]
fn the_state_is_as_of_the_last_transaction_before_it() {
    // Each commit writes its number into a record and into a namespace. The
    // commits go on between the steps of the copy.
    let store = store();
    let mut number = 0u32;
    let mut next = |store: &Store, size: usize| {
        number += 1;
        let mut data = number.to_be_bytes().to_vec();
        data.resize(size, 0);
        commit_with_row(store, Oid(1), &data, "numbers", b"n");
        store.sequence("numbers").next().unwrap();
    };
    for _ in 0..40 {
        next(&store, 1 << 10);
    }
    let mut stream = open(&store, Tid::ZERO);
    let mut model = Model::default();
    let mut states = 0;
    for step in 0..400 {
        let live = stream.is_live();
        let parts = store.stream_next(&mut stream, STEP).unwrap().unwrap();
        for part in parts {
            let state = matches!(&part, Streamed::Rows(rows) if rows.of == RowsOf::Watermark);
            if let Streamed::Rows(rows) = &part {
                assert_eq!(rows.tid, *model.commits.last_key_value().unwrap().0);
            }
            model.apply(part);
            if state {
                states += 1;
                let (_, items) = model.commits.last_key_value().unwrap();
                let Item::Record { data, .. } = &items[0] else {
                    panic!("a record: {items:?}");
                };
                let row = &model.durable[&("numbers".to_owned(), b"n".to_vec())];
                assert_eq!(Some(row), data.as_ref());
            }
        }
        if step < 60 {
            // A large batch after a fold does not go through the log.
            if step % 7 == 0 {
                store.fold().unwrap();
                next(&store, LARGE);
            } else {
                next(&store, 100);
            }
        } else if live && stream.is_live() && stream.position() == store.last_transaction() {
            break;
        }
    }
    assert!(states > 1, "a direct batch gives a state again");
    check(&store, &model);
}

#[test]
fn a_pack_after_the_position_needs_a_new_copy() {
    let store = store();
    let first = commit_with_row(&store, Oid(0), ROOT, "registry", b"a");
    let last = commit_with_row(&store, Oid(0), ROOT, "registry", b"a");
    assert!(store.stream_goes_on(first).unwrap());
    store.pack(last).unwrap();
    assert!(!store.stream_goes_on(first).unwrap());
    assert!(store.stream_goes_on(last).unwrap());
    assert!(!store.stream_goes_on(Tid(last.0 + 1)).unwrap());
    let next = store.stream_next(&mut open(&store, first), STEP).unwrap();
    assert!(next.is_none(), "{next:?}");
}

#[test]
fn a_live_stream_tells_of_a_pack() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    commit_with_row(&store, Oid(0), ROOT, "registry", b"a");
    let last = commit_with_row(&store, Oid(0), ROOT, "registry", b"a");
    drain(&store, &mut stream, &mut model);
    store.pack(last).unwrap();
    let parts = drain(&store, &mut stream, &mut model);
    let packed = Streamed::Packed {
        tid: last,
        garbage: true,
    };
    assert_eq!(parts, [packed]);
}

/// A commit during a pack can link an object that nothing linked at the tid
/// of the pack. So a standby packs after this commit.
#[test]
fn a_stream_tells_of_a_pack_after_the_commits_that_ran_during_it() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    commit_with_row(&store, Oid(0), ROOT, "registry", b"a");
    let last = commit_with_row(&store, Oid(0), ROOT, "registry", b"a");
    drain(&store, &mut stream, &mut model);
    let mut during = 0;
    store
        .pack_in_batches(last, 1, || {
            if during < 3 {
                during += 1;
                commit(&store, |txn| {
                    txn.store(Oid(during), Tid::ZERO, &[0; STEP]).unwrap();
                });
            }
        })
        .unwrap();
    assert!(during > 0);
    let parts = drain(&store, &mut stream, &mut model);
    let packed = Streamed::Packed {
        tid: last,
        garbage: true,
    };
    let commits = parts
        .iter()
        .filter(|part| matches!(part, Streamed::Commit(_)));
    assert_eq!(commits.count() as u64, during);
    assert_eq!(parts.last(), Some(&packed), "{parts:?}");
    assert_eq!(parts.iter().filter(|part| **part == packed).count(), 1);
}

#[test]
fn a_stream_announces_the_transactions_that_are_not_whole() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    stream.announce();
    write_everything(&store);
    let start = |part: &Streamed| {
        matches!(part, Streamed::Rows(rows)
            if rows.of == RowsOf::Watermark && rows.items.is_empty())
    };
    let parts = drain(&store, &mut stream, &mut model);
    assert!(!parts.iter().any(start), "a stream starts with a catch-up");
    // The large pickle goes into the tables, and the other ones into the log.
    let mut parts = Vec::new();
    for data in [&b"small"[..], &[7; LARGE], b"small again"] {
        store.fold().unwrap();
        commit_with_row(&store, Oid(1), data, "registry", b"k");
        parts.extend(drain(&store, &mut stream, &mut model));
    }
    // Each transaction before the start and after the end of the state has
    // its row of the namespace.
    let mut announced = false;
    let mut starts = 0;
    for part in &parts {
        match part {
            Streamed::Commit(commit) => {
                let row = |item: &Item| matches!(item, Item::Durable(row) if row.key == b"k");
                assert_ne!(commit.items.iter().any(row), announced, "{parts:?}");
            }
            part if start(part) => {
                assert!(!announced);
                announced = true;
                starts += 1;
            }
            Streamed::Rows(rows) if rows.of == RowsOf::Watermark => announced = false,
            _ => {}
        }
    }
    assert_eq!((starts, announced), (1, false), "{parts:?}");
    check(&store, &model);
}

#[test]
fn a_stream_that_loses_notes_gives_the_whole_state_again() {
    let store = store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    write_everything(&store);
    drain(&store, &mut stream, &mut model);
    for n in 0..2_000 {
        store.sequence(&format!("s{n}")).next().unwrap();
    }
    let parts = drain(&store, &mut stream, &mut model);
    assert!(parts.iter().any(|part| matches!(
        part,
        Streamed::Rows(rows) if rows.of == RowsOf::Kept
    )));
    check(&store, &model);
}

#[test]
fn each_write_wakes_the_reader() {
    let store = store();
    let woken = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&woken);
    let wake = Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
    });
    let stream = store.stream(Tid::ZERO, wake).unwrap();
    commit_with_row(&store, Oid(0), b"a root", "registry", b"a");
    assert_eq!(woken.swap(0, Ordering::SeqCst), 1);
    store.sequence("intids").next().unwrap();
    assert_eq!(woken.swap(0, Ordering::SeqCst), 1);
    store.outbox_subscribe("mail", "sender").unwrap();
    assert_eq!(woken.swap(0, Ordering::SeqCst), 1);
    drop(stream);
    store.outbox_unsubscribe("mail", "sender").unwrap();
    assert_eq!(woken.load(Ordering::SeqCst), 0);
}

/// Open a new store that waits for a standby.
fn waiting_store() -> Store {
    let options = Options {
        await_standby: true,
        ..Options::default()
    };
    Store::open_full(MemVfs::new(), SystemClock, options).unwrap()
}

#[test]
fn a_standby_catches_up_while_commits_wait_for_it() {
    let store = waiting_store();
    write_everything(&store);
    let held = commit_with_row(&store, Oid(3), b"held", "registry", b"c");
    store.confirm(held);
    // Two commits wait. One of them would be a direct batch in a store that
    // waits for nothing.
    commit(&store, |txn| {
        txn.store(Oid(4), Tid::ZERO, &vec![7; LARGE]).unwrap();
        txn.kv_set(Flavour::Durable, "registry", b"c", b"new", None)
            .unwrap();
    });
    let last = commit_with_row(&store, Oid(5), b"last", "registry", b"d");
    assert_eq!(store.last_transaction(), held);

    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    let parts = drain(&store, &mut stream, &mut model);
    assert_eq!(stream.position(), last);
    let state = parts.iter().position(|part| {
        matches!(part, Streamed::Rows(rows) if rows.of == RowsOf::Watermark && rows.tid == held)
    });
    let after = &parts[state.expect("a state as of the confirmed tid")..];
    let whole = after.iter().filter_map(|part| match part {
        Streamed::Commit(commit) => Some(commit.items.len()),
        _ => None,
    });
    // Each commit that waits comes whole, with the row and the generation
    // of its namespace.
    assert_eq!(whole.collect::<Vec<_>>(), [3, 3]);
    assert_eq!(store.last_transaction(), held);

    store.confirm(last);
    assert_eq!(store.last_transaction(), last);
    check(&store, &model);
}

#[test]
fn a_reader_that_is_not_the_standby_gets_confirmed_commits_only() {
    let store = waiting_store();
    let held = write_everything(&store);
    store.confirm(held);
    let last = commit_with_row(&store, Oid(3), b"waits", "registry", b"c");

    let woken = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&woken);
    let wake = Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
    });
    let mut model = Model::default();
    let mut stream = store.stream(Tid::ZERO, wake).unwrap();
    stream.confirmed_only();
    drain(&store, &mut stream, &mut model);
    assert_eq!(stream.position(), held);
    assert!(!model.commits.contains_key(&last));
    let key = ("registry".to_owned(), b"c".to_vec());
    assert!(!model.durable.contains_key(&key));
    // A commit in the live part waits too.
    let next = commit_with_row(&store, Oid(6), b"waits too", "registry", b"c");
    drain(&store, &mut stream, &mut model);
    assert_eq!(stream.position(), held);

    woken.store(0, Ordering::SeqCst);
    store.confirm(last);
    assert_eq!(woken.load(Ordering::SeqCst), 1, "a confirmation wakes it");
    drain(&store, &mut stream, &mut model);
    assert_eq!(stream.position(), last);
    store.confirm(next);
    drain(&store, &mut stream, &mut model);
    check(&store, &model);
}

#[test]
fn a_reader_that_holds_a_waiting_commit_gets_no_older_state() {
    let store = waiting_store();
    let held = commit_with_row(&store, Oid(1), b"held", "registry", b"a");
    store.confirm(held);
    let last = commit_with_row(&store, Oid(1), b"waits", "registry", b"a");
    // The reader wrote the commit, and its confirmation did not come.
    let mut stream = open(&store, last);
    assert_eq!(store.stream_next(&mut stream, STEP).unwrap(), Some(vec![]));
    assert!(!stream.is_live());
    store.confirm(last);
    let mut model = Model::default();
    drain(&store, &mut stream, &mut model);
    let key = ("registry".to_owned(), b"a".to_vec());
    assert_eq!(model.durable[&key], b"waits");
}

#[test]
fn a_stream_that_loses_notes_waits_until_the_fold_can_take_its_commits() {
    let store = waiting_store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    stream.announce();
    drain(&store, &mut stream, &mut model);
    let last = commit_with_row(&store, Oid(1), b"waits", "registry", b"a");
    drain(&store, &mut stream, &mut model);
    assert_eq!(stream.position(), last);
    for n in 0..2_000 {
        store.sequence(&format!("s{n}")).next().unwrap();
    }
    // The tables do not hold the commit yet, so no state comes. The stream
    // does not announce one either: the standby would confirm nothing.
    loop {
        let parts = store.stream_next(&mut stream, STEP).unwrap().unwrap();
        if parts.is_empty() {
            break;
        }
        let state = |part: &Streamed| matches!(part, Streamed::Rows(_));
        assert!(!parts.iter().any(state), "{parts:?}");
        parts.into_iter().for_each(|part| model.apply(part));
    }
    assert!(stream.is_live(), "the standby can still confirm the commit");
    store.confirm(last);
    let parts = store.stream_next(&mut stream, STEP).unwrap().unwrap();
    assert!(!stream.is_live());
    let start = parts.iter().find_map(|part| match part {
        Streamed::Rows(rows) => Some(rows),
        _ => None,
    });
    let start = start.expect("the start of the catch-up");
    assert_eq!((&start.of, start.tid), (&RowsOf::Watermark, last));
    assert!(start.items.is_empty());
    parts.into_iter().for_each(|part| model.apply(part));
    drain(&store, &mut stream, &mut model);
    check(&store, &model);
}

#[test]
fn a_stream_goes_on_when_the_store_goes_alone() {
    let store = waiting_store();
    let mut model = Model::default();
    let mut stream = open(&store, Tid::ZERO);
    stream.confirmed_only();
    drain(&store, &mut stream, &mut model);
    let last = commit_with_row(&store, Oid(1), b"waits", "registry", b"a");
    drain(&store, &mut stream, &mut model);
    assert_eq!(stream.position(), Tid::ZERO);
    store.set_solo(Some(Tid::ZERO)).unwrap();
    store.go_alone().unwrap();
    drain(&store, &mut stream, &mut model);
    assert_eq!(stream.position(), last);
    check(&store, &model);
}
