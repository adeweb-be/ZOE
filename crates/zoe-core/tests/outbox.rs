//! Acceptance test of the transactional outbox (ADR 0064, sections 1 to 5
//! and 11).
//!
//! - The staged messages of a committed transaction read in commit order
//!   from a position, through the log and through direct batches.
//! - An abort, a failed vote and a drop write no message.
//! - An acknowledgement moves the position, never back, and survives a
//!   reopen.
//! - A message that every consumer passed goes, and one that a consumer
//!   did not pass stays through a pack.
//! - The bound of a dead consumer acts as the ADR says.
//! - A named consumer of the feed holds the transaction rows at and after
//!   its position through a pack.
//! - A fork starts with no message and no consumer, never reads the
//!   outbox of its base, and keeps its own messages and consumers in
//!   frames that its fold, its check and its scrub take.
//! - A fork gives the consumers of each of its bases in a call of its own.
//! - The crash simulation at each point of a commit and of an
//!   acknowledgement: no message of an acknowledged commit is lost, and
//!   none of an aborted commit appears.
//! - A transaction stages at most 1,000 messages and 1 MiB of payloads,
//!   and a read gives whole transactions only, from the tables and from
//!   the backlog of the log (the amendment of ADR 0064).

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use zoe_core::testing::{ManualClock, commit, fresh_dir, new_oid};
use zoe_core::vfs::MemVfs;
use zoe_core::{
    ConsumerState, Message, Options, READ_LIMIT, SWEEP_LIMIT, Scrubbed, Store, SystemClock, Tid,
    WriteLog, ZoeError,
};

const PICKLE: &[u8] =
    b"\x80\x03cpersistent.mapping\nPersistentMapping\nq\x00.\x80\x03}q\x01X\x04\x00\x00\x00dataq\x02}q\x03s.";

/// A write-ahead log that keeps its commits until the close.
fn held() -> WriteLog {
    WriteLog {
        fold_bytes: 1 << 40,
        fold_age: Duration::from_secs(3600),
        backlog_bytes: 1 << 41,
        ..WriteLog::default()
    }
}

/// No write-ahead log: each commit batch is a direct batch.
fn direct() -> WriteLog {
    WriteLog {
        enabled: false,
        ..WriteLog::default()
    }
}

/// The two paths of a commit batch: the log, which keeps the commits in
/// its backlog, and the direct batches.
fn paths() -> [(&'static str, WriteLog); 2] {
    [("the log", held()), ("direct batches", direct())]
}

fn options(write_log: WriteLog) -> Options {
    Options {
        write_log,
        ..Options::default()
    }
}

fn open(vfs: &MemVfs, write_log: WriteLog) -> Store {
    Store::open_full(vfs.clone(), SystemClock, options(write_log)).unwrap()
}

/// Commit one transaction that stages `messages`, in this order, and
/// return its tid.
fn send(store: &Store, messages: &[(&str, &[u8])]) -> Tid {
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for (topic, payload) in messages {
        txn.outbox_put(topic, payload).unwrap();
    }
    txn.vote().unwrap();
    txn.finish().unwrap()
}

/// Return each message as `(tid, index, payload)`.
fn triples(messages: Vec<Message>) -> Vec<(Tid, u32, Vec<u8>)> {
    messages
        .into_iter()
        .map(|message| (message.tid, message.index, message.payload))
        .collect()
}

/// Return every message of `topic` that the store holds, from the start.
fn all(store: &Store, topic: &str, consumer: &str) -> Vec<(Tid, u32, Vec<u8>)> {
    let mut found = Vec::new();
    let mut after = Tid::ZERO;
    loop {
        let read = store
            .outbox_read(topic, consumer, Some(after), 1_000)
            .unwrap();
        let Some(last) = read.last() else {
            return found;
        };
        // Each transaction of these tests fits in one read, so the next
        // read starts after the tid of the last message.
        after = last.tid;
        found.extend(triples(read));
    }
}

#[test]
fn staged_messages_of_a_committed_transaction_read_in_commit_order_from_a_position() {
    for (path, write_log) in paths() {
        let store = Store::open_full(
            MemVfs::new(),
            SystemClock,
            Options {
                // The second payload of each transaction spills.
                staging_memory: 64,
                write_log,
                ..Options::default()
            },
        )
        .unwrap();
        assert!(!store.has_outbox().unwrap(), "{path}");
        let start = store.outbox_subscribe("events", "a").unwrap();
        assert!(!start.revived);
        assert_eq!(start.position, store.last_transaction(), "{path}");
        let big = vec![7u8; 100];
        let first = send(
            &store,
            &[
                ("events", b"one"),
                ("other", b"x"),
                ("events", &big),
                ("events", b""),
            ],
        );
        // A transaction of messages only commits with a row of no record.
        let txn = store.iterator(Some(first), Some(first)).unwrap().next();
        let txn = txn.unwrap().unwrap();
        assert_eq!(txn.tid, first);
        assert!(txn.records.is_empty(), "{path}");
        // A transaction with records and messages.
        let oid = new_oid(&store);
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, PICKLE).unwrap();
        txn.outbox_put("events", b"three").unwrap();
        txn.vote().unwrap();
        let second = txn.finish().unwrap();
        assert!(store.has_outbox().unwrap(), "{path}");

        let expected = vec![
            (first, 0, b"one".to_vec()),
            (first, 2, big.clone()),
            (first, 3, Vec::new()),
            (second, 0, b"three".to_vec()),
        ];
        let read = store.outbox_read("events", "a", None, 1_000).unwrap();
        assert_eq!(triples(read), expected, "{path}");
        // From another position, with a limit.
        let read = store
            .outbox_read("events", "a", Some(first), 1_000)
            .unwrap();
        assert_eq!(triples(read), expected[3..], "{path}");
        // A read gives whole transactions: the first one comes whole, also
        // past the limit.
        let read = store.outbox_read("events", "a", None, 2).unwrap();
        assert_eq!(triples(read), expected[..3], "{path}");
        // A read does not move the position.
        let read = store.outbox_read("events", "a", None, 1_000).unwrap();
        assert_eq!(read.len(), 4, "{path}");
        // Another topic reads its own messages only.
        store.outbox_subscribe("other", "b").unwrap();
        let read = store
            .outbox_read("other", "b", Some(Tid::ZERO), 1_000)
            .unwrap();
        assert_eq!(triples(read), vec![(first, 1, b"x".to_vec())], "{path}");
        // A read with a limit of 0 is a bad argument.
        assert!(matches!(
            store.outbox_read("events", "a", None, 0),
            Err(ZoeError::InvalidOutbox(_))
        ));
    }
}

#[test]
fn a_fork_starts_with_no_message_and_no_consumer_and_never_reads_the_base() {
    for (path, write_log) in paths() {
        let base = open(&MemVfs::new(), write_log.clone());
        base.outbox_subscribe("jobs", "mailer").unwrap();
        base.feed_subscribe("indexer", None).unwrap();
        let of_base = send(&base, &[("jobs", b"of the base")]);
        let vfs = MemVfs::new();
        let fork = base
            .fork_in(vfs.clone(), SystemClock, options(write_log.clone()))
            .unwrap();
        // The overlay holds no message and no consumer of the base.
        assert!(!fork.has_outbox().unwrap(), "{path}");
        assert!(fork.outbox_consumers().unwrap().is_empty(), "{path}");
        assert!(
            matches!(
                fork.outbox_read("jobs", "mailer", None, 1_000),
                Err(ZoeError::UnknownConsumer { .. })
            ),
            "{path}"
        );
        assert!(
            matches!(
                fork.feed_position("indexer"),
                Err(ZoeError::UnknownConsumer { .. })
            ),
            "{path}"
        );
        // A consumer of the fork subscribes on the fork. It reads no
        // message of the base, also from the start.
        fork.outbox_subscribe("jobs", "mailer").unwrap();
        assert!(all(&fork, "jobs", "mailer").is_empty(), "{path}");
        let of_fork = send(&fork, &[("jobs", b"of the fork")]);
        let later = send(&base, &[("jobs", b"after the fork")]);
        assert_eq!(
            all(&fork, "jobs", "mailer"),
            vec![(of_fork, 0, b"of the fork".to_vec())],
            "{path}"
        );
        assert_eq!(
            all(&base, "jobs", "mailer"),
            vec![
                (of_base, 0, b"of the base".to_vec()),
                (later, 0, b"after the fork".to_vec()),
            ],
            "{path}"
        );
        fork.outbox_acknowledge("jobs", "mailer", of_fork).unwrap();
        // The frames of the fork carry the branch id of the overlay: the
        // fold, the check and the scrub of the fork take them.
        fork.fold().unwrap();
        let check = fork.verify_outbox().unwrap();
        assert!(check.findings.is_empty(), "{path}: {:?}", check.findings);
        assert_eq!(check.topics.get("jobs"), Some(&1), "{path}");
        match fork.scrub(&mut |_| ControlFlow::Continue(())) {
            Scrubbed::Done(report) => {
                assert!(report.faults.is_empty(), "{path}: {:?}", report.faults);
            }
            Scrubbed::Stopped(_) => panic!("nothing stopped the walk"),
        }
        drop(fork);
        let fork = base.fork_in(vfs, SystemClock, options(write_log)).unwrap();
        assert_eq!(
            fork.outbox_position("jobs", "mailer").unwrap(),
            of_fork,
            "{path}"
        );
        // The consumer of the fork passed its message, so the sweep step of
        // the fork removes it. The messages of the base stay.
        assert_eq!(fork.sweep(SWEEP_LIMIT).unwrap().messages, 1, "{path}");
        assert!(all(&fork, "jobs", "mailer").is_empty(), "{path}");
        assert_eq!(all(&base, "jobs", "mailer").len(), 2, "{path}");
    }
}

#[test]
fn a_fork_gives_the_consumers_of_each_base_apart_from_its_own() {
    // The bases are in memory, so they have consumers and no folder.
    let base = open(&MemVfs::new(), held());
    base.outbox_subscribe("jobs", "mailer").unwrap();
    send(&base, &[("jobs", b"of the base")]);
    assert!(base.fork_base_consumers().unwrap().is_empty());
    let one = base
        .fork_in(MemVfs::new(), SystemClock, options(held()))
        .unwrap();
    one.feed_subscribe("indexer", None).unwrap();
    let two = one
        .fork_in(MemVfs::new(), SystemClock, options(direct()))
        .unwrap();
    // The base goes on after the fork.
    base.feed_subscribe("later", None).unwrap();
    let of_base = base.outbox_consumers().unwrap();
    assert_eq!(of_base.len(), 2);
    assert!(of_base.iter().any(|c| c.name == "mailer" && c.behind == 1));
    let of_one = one.outbox_consumers().unwrap();
    assert_eq!(of_one.len(), 1);
    assert_eq!(two.fork_base_consumers().unwrap(), [of_one, of_base]);
    assert!(two.fork_bases().is_empty());
    assert!(two.outbox_consumers().unwrap().is_empty());

    // Each base in a folder has its place in `fork_bases`.
    let root = fresh_dir("fork-base-consumers");
    let dirs = ["base", "one", "two"].map(|name| root.join(name));
    let names = ["of-base", "of-one"];
    {
        let base = Store::open(&dirs[0]).unwrap();
        commit(&base, new_oid(&base), Tid::ZERO, PICKLE);
        base.feed_subscribe(names[0], None).unwrap();
    }
    Store::create_fork(&dirs[0], &dirs[1], None, None).unwrap();
    {
        let one = Store::open(&dirs[1]).unwrap();
        one.feed_subscribe(names[1], None).unwrap();
    }
    Store::create_fork(&dirs[1], &dirs[2], None, None).unwrap();
    let two = Store::open(&dirs[2]).unwrap();
    let found: Vec<_> = two
        .fork_bases()
        .into_iter()
        .zip(two.fork_base_consumers().unwrap())
        .map(|((folder, _), rows)| {
            let names: Vec<String> = rows.into_iter().map(|c| c.name).collect();
            (folder.file_name().unwrap().to_owned(), names)
        })
        .collect();
    assert_eq!(
        found,
        [
            ("one".into(), vec![names[1].to_owned()]),
            ("base".into(), vec![names[0].to_owned()]),
        ]
    );
}

#[test]
fn messages_read_back_after_a_reopen_and_after_the_fold() {
    for (path, write_log) in paths() {
        let vfs = MemVfs::new();
        let (first, second) = {
            let store = open(&vfs, write_log.clone());
            store.outbox_subscribe("events", "a").unwrap();
            let first = send(&store, &[("events", b"one"), ("events", b"two")]);
            let second = send(&store, &[("events", b"three")]);
            (first, second)
        };
        let store = open(&vfs, write_log);
        let read = store.outbox_read("events", "a", None, 1_000).unwrap();
        assert_eq!(
            triples(read),
            vec![
                (first, 0, b"one".to_vec()),
                (first, 1, b"two".to_vec()),
                (second, 0, b"three".to_vec()),
            ],
            "{path}"
        );
        let check = store.verify_outbox().unwrap();
        assert!(check.findings.is_empty(), "{path}: {:?}", check.findings);
        assert_eq!(check.topics.get("events"), Some(&3), "{path}");
    }
}

#[test]
fn a_read_stops_at_its_limits() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    store.outbox_subscribe("big", "a").unwrap();
    let payload = vec![1u8; 600 << 10];
    let tid = send(&store, &[("big", &payload)]);
    send(&store, &[("big", &payload)]);
    send(&store, &[("big", &payload)]);
    // The second transaction would bring the payloads past 1 MiB: the
    // read stops before it.
    let read = store.outbox_read("big", "a", None, 1_000).unwrap();
    assert_eq!(read.len(), 1);
    assert!(read.iter().all(|message| message.tid == tid));
    // The most messages of one read is 1,000.
    store.outbox_subscribe("small", "a").unwrap();
    let many: Vec<(&str, &[u8])> = (0..600).map(|_| ("small", &b"m"[..])).collect();
    send(&store, &many);
    send(&store, &many);
    let read = store.outbox_read("small", "a", None, 5_000).unwrap();
    assert_eq!(read.len(), 600);
}

/// Return `count` payloads of 4 bytes each, from `first` on.
fn numbered(first: u32, count: u32) -> Vec<Vec<u8>> {
    (first..first + count)
        .map(|n| n.to_be_bytes().to_vec())
        .collect()
}

/// Commit one transaction with each payload of `payloads` on `topic`, in
/// this order. Return its tid and its messages as triples.
fn send_all(store: &Store, topic: &str, payloads: &[Vec<u8>]) -> (Tid, Vec<(Tid, u32, Vec<u8>)>) {
    let messages: Vec<(&str, &[u8])> = payloads
        .iter()
        .map(|payload| (topic, payload.as_slice()))
        .collect();
    let tid = send(store, &messages);
    let triples = payloads
        .iter()
        .enumerate()
        .map(|(index, payload)| (tid, index as u32, payload.clone()))
        .collect();
    (tid, triples)
}

#[test]
fn a_transaction_stages_at_most_1000_messages_and_1_mib_of_payloads() {
    for (path, write_log) in paths() {
        let store = open(&MemVfs::new(), write_log);
        store.outbox_subscribe("events", "a").unwrap();
        // A transaction with 1,000 messages commits. The 1,001st message is
        // refused, also on another topic, and stages nothing.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for payload in numbered(0, 1_000) {
            txn.outbox_put("events", &payload).unwrap();
        }
        for topic in ["events", "other"] {
            assert!(
                matches!(
                    txn.outbox_put(topic, b"one more"),
                    Err(ZoeError::OutboxTooLarge { .. })
                ),
                "{path}"
            );
        }
        txn.vote().unwrap();
        let many = txn.finish().unwrap();
        let read = store.outbox_read("events", "a", None, READ_LIMIT).unwrap();
        assert_eq!(read.len(), 1_000, "{path}");
        assert!(read.iter().all(|message| message.tid == many), "{path}");
        assert_eq!(read[999].payload, 999u32.to_be_bytes(), "{path}");
        store.outbox_acknowledge("events", "a", many).unwrap();

        // A message that brings the payloads of the transaction past 1 MiB
        // is refused, also on another topic, and stages nothing. Payloads
        // of 1 MiB in all commit.
        let big = vec![7u8; (1 << 20) - 10];
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.outbox_put("events", &big).unwrap();
        for topic in ["events", "other"] {
            assert!(
                matches!(
                    txn.outbox_put(topic, &[1; 11]),
                    Err(ZoeError::OutboxTooLarge { .. })
                ),
                "{path}"
            );
        }
        txn.outbox_put("events", &[1; 10]).unwrap();
        // An empty payload adds no bytes.
        txn.outbox_put("events", b"").unwrap();
        txn.vote().unwrap();
        let full = txn.finish().unwrap();
        let read = store.outbox_read("events", "a", None, READ_LIMIT).unwrap();
        assert_eq!(
            triples(read),
            vec![
                (full, 0, big),
                (full, 1, vec![1; 10]),
                (full, 2, Vec::new())
            ],
            "{path}"
        );

        // An aborted transaction does not count toward the next one.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        for payload in numbered(0, 1_000) {
            txn.outbox_put("events", &payload).unwrap();
        }
        txn.abort();
        let (_, sent) = send_all(&store, "events", &numbered(0, 1_000));
        store.outbox_acknowledge("events", "a", full).unwrap();
        let read = store.outbox_read("events", "a", None, READ_LIMIT).unwrap();
        assert_eq!(triples(read), sent, "{path}");
    }
}

#[test]
fn a_read_with_a_limit_of_10_gives_a_transaction_of_25_messages_whole() {
    for (path, write_log) in paths() {
        let store = open(&MemVfs::new(), write_log);
        store.outbox_subscribe("events", "a").unwrap();
        let (_, three) = send_all(&store, "events", &numbered(0, 3));
        let (_, many) = send_all(&store, "events", &numbered(100, 25));
        let (_, two) = send_all(&store, "events", &numbered(200, 2));

        // From a position before the transaction of 25 messages, a read
        // with a limit of 10 gives the 25 in one read: the first
        // transaction of a read comes whole.
        let after = Some(three[2].0);
        let read = store.outbox_read("events", "a", after, 10).unwrap();
        assert_eq!(triples(read), many, "{path}");
        // A read with a limit of 1 too.
        let read = store.outbox_read("events", "a", after, 1).unwrap();
        assert_eq!(triples(read), many, "{path}");
        // A read never ends inside a transaction: the 25 messages would
        // take it past its limit of 10, so it gives the 3 before them.
        let read = store.outbox_read("events", "a", None, 10).unwrap();
        assert_eq!(triples(read), three, "{path}");
        // A read adds the next transaction while the count stays at or
        // below its limit.
        let read = store.outbox_read("events", "a", None, 30).unwrap();
        let all: Vec<_> = [three.clone(), many.clone(), two].concat();
        assert_eq!(triples(read), all, "{path}");
        let read = store.outbox_read("events", "a", None, 29).unwrap();
        assert_eq!(triples(read), [three, many].concat(), "{path}");
    }
}

#[test]
fn a_consumer_reads_whole_transactions_of_600_messages_and_gets_every_message_once_in_commit_order()
{
    for (path, write_log) in paths() {
        let store = open(&MemVfs::new(), write_log);
        store.outbox_subscribe("events", "a").unwrap();
        let mut sent = Vec::new();
        for round in 0..5 {
            // The fold writes the first two transactions into the tables.
            // On the log path, the others stay in the backlog.
            if round == 2 {
                store.fold().unwrap();
            }
            let (_, messages) = send_all(&store, "events", &numbered(round * 600, 600));
            sent.extend(messages);
        }
        let mut got = Vec::new();
        loop {
            let read = store.outbox_read("events", "a", None, READ_LIMIT).unwrap();
            let Some(last) = read.last().map(|message| message.tid) else {
                break;
            };
            // Two transactions pass the limit of 1,000, so each read gives
            // one whole transaction.
            assert_eq!(read.len(), 600, "{path}");
            assert!(read.iter().all(|message| message.tid == last), "{path}");
            got.extend(triples(read));
            store.outbox_acknowledge("events", "a", last).unwrap();
        }
        assert_eq!(got, sent, "{path}");
    }
}

#[test]
fn a_read_adds_whole_transactions_from_the_tables_and_the_backlog_up_to_its_bounds() {
    for (path, write_log) in paths() {
        let store = open(&MemVfs::new(), write_log);
        store.outbox_subscribe("events", "a").unwrap();
        let mut sent = Vec::new();
        for round in 0..4 {
            if round == 2 {
                store.fold().unwrap();
            }
            sent.push(send_all(&store, "events", &numbered(round * 300, 300)).1);
        }
        // Three transactions of 300 messages stay at or below 1,000. On the
        // log path, the first two come from the tables and the third from
        // the backlog.
        let read = store.outbox_read("events", "a", None, READ_LIMIT).unwrap();
        assert_eq!(triples(read), sent[..3].concat(), "{path}");
        // A count equal to the limit passes.
        let read = store.outbox_read("events", "a", None, 600).unwrap();
        assert_eq!(triples(read), sent[..2].concat(), "{path}");
        let read = store.outbox_read("events", "a", None, 599).unwrap();
        assert_eq!(triples(read), sent[0], "{path}");

        // Payloads of 1 MiB in all pass, and a read stops before the
        // transaction that takes them past 1 MiB.
        store.outbox_subscribe("bytes", "a").unwrap();
        let half = vec![vec![5u8; 1 << 19]];
        let mut halves = Vec::new();
        for round in 0..3 {
            if round == 1 {
                store.fold().unwrap();
            }
            halves.push(send_all(&store, "bytes", &half).1);
        }
        let read = store.outbox_read("bytes", "a", None, READ_LIMIT).unwrap();
        assert_eq!(triples(read), halves[..2].concat(), "{path}");
    }
}

#[test]
fn a_read_gives_only_the_messages_of_published_commits() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let start = store.outbox_subscribe("events", "a").unwrap().position;
    let first = send(&store, &[("events", b"one")]);
    // A skin that publishes the commits later gives the store its last
    // published tid.
    store.set_published(Arc::new(move || start));
    assert!(
        store
            .outbox_read("events", "a", None, 1_000)
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        store.outbox_acknowledge("events", "a", first),
        Err(ZoeError::InvalidOutbox(_))
    ));
    assert_eq!(store.outbox_position("events", "a").unwrap(), start);
    // A new consumer starts at the last published tid.
    assert_eq!(
        store.outbox_subscribe("events", "b").unwrap().position,
        start
    );
    store.set_published(Arc::new(move || first));
    assert_eq!(
        triples(store.outbox_read("events", "b", None, 1_000).unwrap()),
        vec![(first, 0, b"one".to_vec())]
    );
}

#[test]
fn an_abort_a_failed_vote_and_a_drop_write_no_message() {
    for (path, write_log) in paths() {
        let vfs = MemVfs::new();
        let store = open(&vfs, write_log.clone());
        store.outbox_subscribe("events", "a").unwrap();
        // An abort.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.outbox_put("events", b"aborted").unwrap();
        txn.abort();
        // A drop.
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.outbox_put("events", b"dropped").unwrap();
        drop(txn);
        // A vote that fails on a conflict.
        let oid = new_oid(&store);
        commit(&store, oid, Tid::ZERO, PICKLE);
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(oid, Tid::ZERO, PICKLE).unwrap();
        txn.outbox_put("events", b"conflict").unwrap();
        assert!(matches!(txn.vote(), Err(ZoeError::Conflict { .. })));
        txn.abort();
        let kept = send(&store, &[("events", b"kept")]);
        let expected = vec![(kept, 0, b"kept".to_vec())];
        assert_eq!(all(&store, "events", "a"), expected, "{path}");
        drop(store);
        let store = open(&vfs, write_log);
        assert_eq!(all(&store, "events", "a"), expected, "{path}");
    }
}

#[test]
fn a_bad_message_is_refused_and_stages_nothing() {
    let store = Store::open_full(
        MemVfs::new(),
        SystemClock,
        Options {
            max_record_size: Some(100),
            max_transaction_size: Some(150),
            ..Options::default()
        },
    )
    .unwrap();
    store.outbox_subscribe("events", "a").unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    let long = "t".repeat(256);
    for topic in ["", long.as_str()] {
        assert!(matches!(
            txn.outbox_put(topic, b"m"),
            Err(ZoeError::InvalidOutbox(_))
        ));
    }
    // The topic and the payload count toward `max-record-size`.
    assert!(matches!(
        txn.outbox_put("events", &[0; 95]),
        Err(ZoeError::OutboxTooLarge { .. })
    ));
    txn.outbox_put("events", &[0; 90]).unwrap();
    // The payloads count toward `max-transaction-size`.
    assert!(matches!(
        txn.outbox_put("events", &[0; 70]),
        Err(ZoeError::OutboxTooLarge { .. })
    ));
    txn.outbox_put("events", &[0; 50]).unwrap();
    txn.vote().unwrap();
    // After the vote, a message is out of order.
    assert!(matches!(
        txn.outbox_put("events", b"m"),
        Err(ZoeError::Protocol(_))
    ));
    let tid = txn.finish().unwrap();
    let read = store.outbox_read("events", "a", None, 1_000).unwrap();
    assert_eq!(
        read.iter().map(|m| (m.tid, m.index)).collect::<Vec<_>>(),
        vec![(tid, 0), (tid, 1)]
    );

    // A payload of more than 1 MiB.
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    assert!(matches!(
        txn.outbox_put("events", &vec![0; (1 << 20) + 1]),
        Err(ZoeError::InvalidOutbox(_))
    ));
    txn.outbox_put("events", &vec![0; 1 << 20]).unwrap();
    txn.abort();
    // A restore transaction refuses a message.
    let tid = Tid(store.last_transaction().0 + 1_000);
    let mut txn = store.tpc_begin_restore(tid, b"", b"", b"").unwrap();
    assert!(matches!(
        txn.outbox_put("events", b"m"),
        Err(ZoeError::Protocol(_))
    ));
    txn.abort();
    // A bad name of a consumer.
    for name in ["", long.as_str()] {
        assert!(matches!(
            store.outbox_subscribe("events", name),
            Err(ZoeError::InvalidOutbox(_))
        ));
    }
    assert!(matches!(
        store.outbox_subscribe("", "a"),
        Err(ZoeError::InvalidOutbox(_))
    ));
}

#[test]
fn an_acknowledgement_moves_the_position_and_survives_a_reopen() {
    for (path, write_log) in paths() {
        let vfs = MemVfs::new();
        let (start, first, second) = {
            let store = open(&vfs, write_log.clone());
            let start = store.outbox_subscribe("events", "a").unwrap().position;
            // A subscribe of a live consumer changes nothing.
            let again = store.outbox_subscribe("events", "a").unwrap();
            assert_eq!((again.position, again.revived), (start, false));
            let first = send(&store, &[("events", b"one")]);
            let second = send(&store, &[("events", b"two")]);
            assert_eq!(
                store.outbox_acknowledge("events", "a", first).unwrap(),
                first
            );
            assert_eq!(store.outbox_position("events", "a").unwrap(), first);
            let read = store.outbox_read("events", "a", None, 1_000).unwrap();
            assert_eq!(triples(read), vec![(second, 0, b"two".to_vec())]);
            // The position never goes back.
            assert_eq!(
                store.outbox_acknowledge("events", "a", start).unwrap(),
                first
            );
            // A tid after the last published tid moves nothing.
            assert!(matches!(
                store.outbox_acknowledge("events", "a", Tid(second.0 + 1)),
                Err(ZoeError::InvalidOutbox(_))
            ));
            (start, first, second)
        };
        let store = open(&vfs, write_log.clone());
        assert_eq!(
            store.outbox_position("events", "a").unwrap(),
            first,
            "{path}"
        );
        assert!(start < first);
        let read = store.outbox_read("events", "a", None, 1_000).unwrap();
        assert_eq!(triples(read), vec![(second, 0, b"two".to_vec())], "{path}");
        let consumers = store.outbox_consumers().unwrap();
        assert_eq!(consumers.len(), 1);
        let consumer = &consumers[0];
        assert_eq!(
            (consumer.topic.as_str(), consumer.name.as_str()),
            ("events", "a")
        );
        assert_eq!(consumer.position, first);
        assert_eq!(consumer.state, ConsumerState::Live);
        assert_eq!((consumer.behind, consumer.oldest), (1, Some(second)));
        // An unsubscribe removes the consumer.
        store.outbox_unsubscribe("events", "a").unwrap();
        assert!(matches!(
            store.outbox_read("events", "a", None, 1_000),
            Err(ZoeError::UnknownConsumer { .. })
        ));
        assert!(matches!(
            store.outbox_acknowledge("events", "a", second),
            Err(ZoeError::UnknownConsumer { .. })
        ));
        drop(store);
        let store = open(&vfs, write_log);
        assert!(store.outbox_consumers().unwrap().is_empty(), "{path}");
    }
}

#[test]
fn a_read_only_store_reads_the_messages_and_refuses_the_writes() {
    let dir = zoe_core::testing::fresh_dir("outbox-read-only");
    let first = {
        let store = Store::open(dir.path()).unwrap();
        store.outbox_subscribe("events", "a").unwrap();
        send(&store, &[("events", b"one")])
    };
    let store = Store::open_read_only(dir.path()).unwrap();
    let read = store.outbox_read("events", "a", None, 1_000).unwrap();
    assert_eq!(triples(read), vec![(first, 0, b"one".to_vec())]);
    assert!(matches!(
        store.outbox_subscribe("events", "b"),
        Err(ZoeError::ReadOnly)
    ));
    assert!(matches!(
        store.outbox_acknowledge("events", "a", first),
        Err(ZoeError::ReadOnly)
    ));
    assert!(matches!(
        store.outbox_unsubscribe("events", "a"),
        Err(ZoeError::ReadOnly)
    ));
    // `tpc_begin` refuses a read-only store, and a transaction that
    // `Txn::begin` began fails at the vote.
    assert!(matches!(
        store.tpc_begin(b"", b"", b""),
        Err(ZoeError::ReadOnly)
    ));
    let mut txn = zoe_core::Txn::begin(&store, b"", b"", b"");
    txn.outbox_put("events", b"m").unwrap();
    assert!(matches!(txn.vote(), Err(ZoeError::ReadOnly)));
}

#[test]
fn a_message_that_every_consumer_passed_goes_and_one_that_a_consumer_did_not_pass_stays_through_a_pack()
 {
    for (path, write_log) in paths() {
        let vfs = MemVfs::new();
        let store = open(&vfs, write_log.clone());
        store.outbox_subscribe("events", "a").unwrap();
        store.outbox_subscribe("events", "b").unwrap();
        let oid = new_oid(&store);
        let mut serial = commit(&store, oid, Tid::ZERO, PICKLE);
        let first = send(&store, &[("events", b"one"), ("nobody", b"lost")]);
        let second = send(&store, &[("events", b"two")]);
        serial = commit(&store, oid, serial, PICKLE);
        // A topic without a live consumer keeps no message.
        store.fold().unwrap();
        store.sweep(SWEEP_LIMIT).unwrap();
        assert_eq!(
            store.verify_outbox().unwrap().topics.get("nobody"),
            None,
            "{path}"
        );
        store.outbox_acknowledge("events", "a", second).unwrap();
        store.outbox_acknowledge("events", "b", first).unwrap();
        let swept = store.sweep(SWEEP_LIMIT).unwrap();
        assert_eq!(swept.messages, 1, "{path}");
        assert_eq!(
            all(&store, "events", "a"),
            vec![(second, 0, b"two".to_vec())],
            "{path}"
        );
        // A pack never reads the outbox: the message that b did not pass
        // stays.
        store.pack(serial).unwrap();
        store.sweep(SWEEP_LIMIT).unwrap();
        let read = store.outbox_read("events", "b", None, 1_000).unwrap();
        assert_eq!(triples(read), vec![(second, 0, b"two".to_vec())], "{path}");
        store.outbox_acknowledge("events", "b", second).unwrap();
        store.sweep(SWEEP_LIMIT).unwrap();
        assert!(all(&store, "events", "a").is_empty(), "{path}");
        let check = store.verify_outbox().unwrap();
        assert!(check.findings.is_empty(), "{path}: {:?}", check.findings);
        assert!(check.topics.is_empty(), "{path}: {:?}", check.topics);
    }
}

#[test]
fn a_sweep_step_removes_at_most_1000_messages() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    let many: Vec<(&str, &[u8])> = (0..750).map(|_| ("nobody", &b"m"[..])).collect();
    send(&store, &many);
    send(&store, &many);
    store.fold().unwrap();
    assert_eq!(store.sweep(SWEEP_LIMIT).unwrap().messages, 1_000);
    assert_eq!(store.sweep(SWEEP_LIMIT).unwrap().messages, 500);
    assert_eq!(store.sweep(SWEEP_LIMIT).unwrap().messages, 0);
    assert!(store.verify_outbox().unwrap().topics.is_empty());
}

#[test]
fn the_bound_of_a_dead_consumer_acts_as_the_adr_says() {
    let hour = Duration::from_secs(3_600);
    let clock = ManualClock::new();
    let store = Store::open_full(
        MemVfs::new(),
        clock.clone(),
        Options {
            outbox_max_age: hour,
            ..Options::default()
        },
    )
    .unwrap();
    store.outbox_subscribe("events", "dead").unwrap();
    store.outbox_subscribe("events", "alive").unwrap();
    store.outbox_subscribe("quiet", "idle").unwrap();
    store.feed_subscribe("feed", None).unwrap();
    let old = send(&store, &[("events", b"old")]);
    store.outbox_acknowledge("events", "alive", old).unwrap();
    store.feed_acknowledge("feed", old).unwrap();
    // Within the bound, no consumer goes.
    clock.advance(hour / 2);
    assert!(store.sweep(SWEEP_LIMIT).unwrap().dropped.is_empty());
    clock.advance(hour);
    let new = send(&store, &[("events", b"new")]);
    let swept = store.sweep(SWEEP_LIMIT).unwrap();
    // The oldest message after the position of `dead` is older than the
    // bound. `alive` passed it, `idle` has no message, and the oldest
    // transaction after the position of the feed consumer is new.
    assert_eq!(
        swept.dropped,
        vec![("events".to_owned(), "dead".to_owned())]
    );
    assert!(matches!(
        store.outbox_read("events", "dead", None, 1_000),
        Err(ZoeError::ConsumerDropped { ref topic, ref consumer })
            if topic == "events" && consumer == "dead"
    ));
    assert!(matches!(
        store.outbox_acknowledge("events", "dead", new),
        Err(ZoeError::ConsumerDropped { .. })
    ));
    let states: BTreeMap<String, ConsumerState> = store
        .outbox_consumers()
        .unwrap()
        .into_iter()
        .map(|consumer| (consumer.name, consumer.state))
        .collect();
    assert_eq!(states["dead"], ConsumerState::Dropped);
    assert_eq!(states["alive"], ConsumerState::Live);
    assert_eq!(states["idle"], ConsumerState::Live);
    assert_eq!(states["feed"], ConsumerState::Live);
    // The message that only the dropped consumer held goes.
    store.fold().unwrap();
    store.sweep(SWEEP_LIMIT).unwrap();
    assert_eq!(
        all(&store, "events", "alive"),
        vec![(new, 0, b"new".to_vec())]
    );
    // A subscribe makes it live again at the last published tid.
    let revived = store.outbox_subscribe("events", "dead").unwrap();
    assert!(revived.revived);
    assert_eq!(revived.position, store.last_transaction());
    assert!(
        store
            .outbox_read("events", "dead", None, 1_000)
            .unwrap()
            .is_empty()
    );

    // A consumer of the feed goes when the oldest transaction after its
    // position is older than the bound.
    clock.advance(hour * 2);
    send(&store, &[("events", b"later")]);
    let swept = store.sweep(SWEEP_LIMIT).unwrap();
    assert!(
        swept.dropped.contains(&(String::new(), "feed".to_owned())),
        "{:?}",
        swept.dropped
    );
    assert!(matches!(
        store.feed_position("feed"),
        Err(ZoeError::ConsumerDropped { .. })
    ));
}

#[test]
fn a_named_consumer_of_the_feed_holds_the_transaction_rows_through_a_pack() {
    for (path, write_log) in paths() {
        let vfs = MemVfs::new();
        let store = open(&vfs, write_log.clone());
        let oid = new_oid(&store);
        let first = commit(&store, oid, Tid::ZERO, PICKLE);
        let start = store.feed_subscribe("indexer", Some(first)).unwrap();
        assert_eq!(start.position, first);
        let second = commit(&store, oid, first, PICKLE);
        // A transaction with no record.
        let empty = send(&store, &[("events", b"m")]);
        let last = commit(&store, oid, second, PICKLE);
        let tids = |store: &Store| -> Vec<Tid> {
            store
                .iterator(None, None)
                .unwrap()
                .map(|txn| txn.unwrap().tid)
                .collect()
        };
        store.pack(last).unwrap();
        // The rows at and after the position stay, also those that keep no
        // record.
        assert_eq!(tids(&store), vec![first, second, empty, last], "{path}");
        assert_eq!(store.feed_position("indexer").unwrap(), first);
        store.feed_acknowledge("indexer", empty).unwrap();
        store.pack(last).unwrap();
        assert_eq!(tids(&store), vec![empty, last], "{path}");
        // Without a live consumer of the feed, the pack removes them.
        store.feed_unsubscribe("indexer").unwrap();
        store.pack(last).unwrap();
        assert_eq!(tids(&store), vec![last], "{path}");
        assert!(matches!(
            store.feed_position("indexer"),
            Err(ZoeError::UnknownConsumer { .. })
        ));
    }
}

#[test]
fn an_undo_stages_no_message_of_the_undone_transaction() {
    let store = Store::open_vfs(MemVfs::new()).unwrap();
    store.outbox_subscribe("events", "a").unwrap();
    let oid = new_oid(&store);
    let first = commit(&store, oid, Tid::ZERO, PICKLE);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.store(oid, first, b"\x80\x03K\x01.").unwrap();
    txn.outbox_put("events", b"edit").unwrap();
    txn.vote().unwrap();
    let edit = txn.finish().unwrap();
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    txn.undo(edit).unwrap();
    txn.outbox_put("events", b"undo").unwrap();
    txn.vote().unwrap();
    let undo = txn.finish().unwrap();
    assert_eq!(
        all(&store, "events", "a"),
        vec![(edit, 0, b"edit".to_vec()), (undo, 0, b"undo".to_vec())]
    );
}

/// The messages of `store` by tid, each with its indexes.
fn by_tid(store: &Store) -> BTreeMap<Tid, Vec<(u32, Vec<u8>)>> {
    let mut found: BTreeMap<Tid, Vec<(u32, Vec<u8>)>> = BTreeMap::new();
    for (tid, index, payload) in all(store, "events", "a") {
        found.entry(tid).or_default().push((index, payload));
    }
    found
}

#[test]
fn the_crash_simulation_at_each_point_of_a_commit_and_of_an_acknowledgement() {
    for (path, write_log) in paths() {
        let vfs = MemVfs::new();
        {
            let store = open(&vfs, write_log.clone());
            store.outbox_subscribe("events", "a").unwrap();
        }
        let vfs = vfs.durable_copy();
        let (first, second, third) = {
            let store = open(&vfs, write_log.clone());
            vfs.mark("opened");
            let first = send(&store, &[("events", b"1a"), ("events", b"1b")]);
            vfs.mark("first");
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.outbox_put("events", b"aborted").unwrap();
            txn.abort();
            let oid = new_oid(&store);
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            txn.store(oid, Tid::ZERO, PICKLE).unwrap();
            txn.outbox_put("events", b"2").unwrap();
            txn.vote().unwrap();
            let second = txn.finish().unwrap();
            vfs.mark("second");
            store.outbox_acknowledge("events", "a", first).unwrap();
            vfs.mark("acknowledged");
            let third = send(&store, &[("events", b"3")]);
            vfs.mark("third");
            store.fold().unwrap();
            store.sweep(SWEEP_LIMIT).unwrap();
            vfs.mark("swept");
            (first, second, third)
        };
        let whole: BTreeMap<Tid, Vec<(u32, Vec<u8>)>> = [
            (first, vec![(0, b"1a".to_vec()), (1, b"1b".to_vec())]),
            (second, vec![(0, b"2".to_vec())]),
            (third, vec![(0, b"3".to_vec())]),
        ]
        .into_iter()
        .collect();
        let images = vfs.crash_images();
        assert!(images.len() > 1);
        for image in &images {
            if !image.is_after("opened") {
                continue;
            }
            let store = Store::open_full(image.vfs(), SystemClock, options(write_log.clone()))
                .unwrap_or_else(|e| panic!("{path}, {image:?} does not open: {e}"));
            let found = by_tid(&store);
            // Each commit is whole or absent, and the aborted one never
            // shows.
            for (tid, messages) in &found {
                assert_eq!(
                    whole.get(tid),
                    Some(messages),
                    "{path}, {image:?}: {found:?}"
                );
            }
            let position = store.outbox_position("events", "a").unwrap();
            if image.is_after("acknowledged") {
                assert_eq!(position, first, "{path}, {image:?}");
            }
            // No message of an acknowledged commit is lost: the commits
            // after the position stay until a sweep.
            for (mark, tid) in [("first", first), ("second", second), ("third", third)] {
                if image.is_after(mark) && tid > position {
                    assert!(found.contains_key(&tid), "{path}, {image:?}: {mark}");
                }
            }
            if image.is_after("first") && !image.is_after("acknowledged") {
                assert!(found.contains_key(&first), "{path}, {image:?}");
            }
            let check = store.verify_outbox().unwrap();
            assert!(
                check.findings.is_empty(),
                "{path}, {image:?}: {:?}",
                check.findings
            );
        }
    }
}
