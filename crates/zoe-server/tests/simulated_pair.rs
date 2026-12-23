//! Acceptance tests: a pair of servers that change their roles under the
//! deterministic simulator (ADR 0075, sections 2 to 7), first with a person
//! who promotes a server, then with an election.
//!
//! Each seed runs two servers, each with its own disk and its own clock, on
//! one simulated network. Clients commit records, large records, blobs,
//! keys with and without an expiry, messages of the outbox and values of a
//! sequence. A consumer reads the messages. Meanwhile the seed kills
//! servers or takes their power, during a copy, a long catch-up, the live
//! stream, a pack and a new copy. It also cuts the link, makes it slow,
//! makes a disk slow, moves the clocks, and packs the leader with or without
//! garbage collection.
//!
//! Two more clients unlink objects and link them again later: one by an undo
//! of its transaction, also on the next leader, and one by a new revision
//! while a pack runs. Some seeds pack beside a change of the leader. The
//! leader is lost once its pack removed an unlinked object, or a person
//! promotes the standby while the leader or the standby packs.
//!
//! A person of the seed also promotes a server, with and without the word
//! that the leader is stopped, and at the wrong moment: while the other
//! server starts, stops or takes the lead too. A server stops or the link
//! ends in the middle of the change, and the link ends in one direction
//! only. Then the faults end, and the run waits until one server leads, and
//! the other one is whole, live and up to date.
//!
//! `PairReport::faults` holds each break of these rules:
//!
//! - the transactions of a standby are always a prefix of those of the
//!   leader. An old leader can hold more, but no commit that a client saw,
//!   unless a person gave it up;
//! - a store that says that it is whole holds what its transactions wrote;
//! - the leader at the end holds each commit that a client saw acknowledged.
//!   A commit that a server acknowledged alone can be missing, when a person
//!   said that this server is stopped. Then the server stops with a word,
//!   and its directory holds the commit;
//! - no two servers serve clients at once, or acknowledge commits in one
//!   term;
//! - no client reads an older state than one that a client saw, also across
//!   a change of the leader;
//! - both stores are equal once the faults end. Before the last pack makes
//!   them equal, each one holds every object that its root reaches.
//!
//! A pair that does not get live again fails the run, with the state of both
//! servers.
//!
//! **With an election**, the servers have a Lease in the place of the person
//! (ADR 0075, section 6). The seed also holds a server back for a time, with a
//! clock that jumps or that stands still, takes the API server of the Lease
//! away from one server or from both, makes it slow, so that a write lands
//! late, and deletes the Lease. The rules above hold, with these changes:
//!
//! - the leader at the end holds each acknowledged commit, with no exception.
//!   No seed takes the disk of a leader that ran alone;
//! - a leader that another server replaced can serve clients for some seconds.
//!   So a client can read an old state from it, but no server gives an older
//!   state than one that a client saw in its term or before;
//! - a pair in which only the Lease fails keeps its leader and its clients;
//! - once the faults end, one server leads, and the Lease names it and the
//!   other one, which is in sync. No person helps: a server that stops with a
//!   word fails the run.
//!
//! `ZOE_SIM_SEEDS` sets the number of seeds (50 by default). `ZOE_SIM_SEED`
//! runs one seed. A failing seed prints `ZOE_SIM_SEED=<seed>` and
//! reproduces.

use std::collections::BTreeMap;

use zoe_server::sim::pair::{Pair, PairReport};

mod common;

use common::simulated;

/// The seeds that a pull request runs.
const SEEDS: u64 = 50;

/// The number of failing seeds that ends the test. One run of the test shows
/// them all, because each one can be another fault.
const MOST: usize = 12;

/// The seeds that run twice.
const TWICE: u64 = 4;

/// What happens at least once in `SEEDS` seeds.
const EVENTS: [&str; 32] = [
    "n1 stops in Copies",
    "n1 stops in CatchesUp",
    "n1 stops in Live",
    "n1 stops in Packs",
    "n1 stops in CopiesAgain",
    "n1 is killed",
    "n1 loses its power",
    "n0 stops in Leads",
    "n0 stops in Packs",
    "n0 is killed",
    "n0 loses its power",
    "a cut",
    "a silent cut",
    "a slow link",
    "a slow disk",
    "a jump of a clock",
    "a pack",
    "a new copy",
    "a promotion",
    "a promotion with a stopped leader",
    "a refused promotion",
    "two commands at once",
    "a command to each server",
    "a cut in one direction",
    "a lead by a hello of the peer",
    "a server stops with a word",
    "a directory that a person moved away",
    "a promotion refused in a pack of the leader",
    "a promotion refused in a pack of the standby",
    "an undo on a new leader",
    "an undo of what the old leader removed",
    "a link during a pack",
];

/// What happens at least once in `SEEDS` seeds with an election.
const ELECTION_EVENTS: [&str; 24] = [
    "n0 stops in Leads",
    "n1 stops in Leads",
    "n1 stops in Live",
    "n0 stops in Closed",
    "n0 is killed",
    "n0 loses its power",
    "a pause of a leader",
    "a pause of a standby",
    "a clock that stands still",
    "a jump of a clock",
    "a cut",
    "a pack",
    "no API server",
    "no API server for one server",
    "a slow API server",
    "a deleted Lease",
    "a commit without the API server",
    "a write of the Lease without an answer",
    "a write of the Lease that lands late",
    "a standby takes the lead alone",
    "a leader closes its clients",
    "a leader takes clients again",
    "a fault just after the Lease names a new leader",
    "an undo on a new leader",
];

/// Run the pair of `seed` that `pair` gives, and name the seed first, so that
/// a failure inside the run shows it.
fn run(pair: fn(u64) -> Pair, seed: u64) -> PairReport {
    println!("ZOE_SIM_SEED={seed}");
    pair(seed).run()
}

/// Run the pair of `seed`, and check the rules.
fn checked(pair: fn(u64) -> Pair, seed: u64) -> PairReport {
    let report = run(pair, seed);
    let end = report.trace.len().saturating_sub(40);
    assert!(
        report.faults.is_empty(),
        "ZOE_SIM_SEED={seed}: {:#?}\nafter {:?}, the trace ends with\n{}",
        &report.faults[..report.faults.len().min(20)],
        report.events,
        report.trace[end..].join("\n")
    );
    assert!(report.acknowledged > 0, "ZOE_SIM_SEED={seed}: no commit");
    // Both stores at the end of each round, at the least.
    assert!(report.checked >= 4, "ZOE_SIM_SEED={seed}: no check");
    report
}

/// Run each seed, and check that each one of `expected` happens in `SEEDS`
/// seeds.
fn check_the_seeds(pair: fn(u64) -> Pair, expected: &[&str]) {
    let seeds = simulated::seeds(SEEDS);
    let mut events = BTreeMap::new();
    let mut failed = Vec::new();
    for &seed in &seeds {
        match std::panic::catch_unwind(|| checked(pair, seed)) {
            Ok(report) => {
                for (event, count) in report.events {
                    *events.entry(event).or_insert(0) += count;
                }
            }
            // The output of the test has the whole text of the panic.
            Err(_) => failed.push(seed),
        }
        // A run that failed keeps its memory until the end of the test.
        if failed.len() == MOST {
            break;
        }
    }
    assert!(failed.is_empty(), "the seeds {failed:?} fail");
    println!("{} seeds: {events:?}", seeds.len());
    if seeds.len() as u64 >= SEEDS {
        for &event in expected {
            assert!(events.contains_key(event), "no {event:?} in {events:?}");
        }
    }
}

#[test]
fn the_standby_is_a_prefix_of_its_leader_and_equal_once_the_faults_end() {
    check_the_seeds(Pair::new, &EVENTS);
}

#[test]
fn a_pair_with_an_election_comes_back_without_a_person() {
    check_the_seeds(Pair::elected, &ELECTION_EVENTS);
}

/// Run some seeds twice, and compare the traces.
fn check_the_traces(pair: fn(u64) -> Pair) {
    let mut traces = Vec::new();
    for seed in simulated::seeds(TWICE).into_iter().take(TWICE as usize) {
        let kept = || {
            println!("ZOE_SIM_SEED={seed}");
            pair(seed).keep_choices().run()
        };
        let (first, second) = (kept(), kept());
        let differ = first
            .trace
            .iter()
            .zip(&second.trace)
            .position(|(first, second)| first != second);
        if let Some(at) = differ {
            panic!(
                "ZOE_SIM_SEED={seed}: the line {at} is {:?}, then {:?}\n{}",
                first.trace[at],
                second.trace[at],
                first.difference(&second)
            );
        }
        let lengths = [first.trace.len(), second.trace.len()];
        assert_eq!(
            lengths[0],
            lengths[1],
            "ZOE_SIM_SEED={seed}\n{}",
            first.difference(&second)
        );
        assert_eq!(first.events, second.events, "ZOE_SIM_SEED={seed}");
        traces.push(first.trace);
    }
    traces.dedup();
    let one = std::env::var("ZOE_SIM_SEED").is_ok();
    assert!(one || traces.len() > 1, "each seed gives the same run");
}

#[test]
fn a_seed_gives_the_same_trace_again() {
    check_the_traces(Pair::new);
}

#[test]
fn a_seed_with_an_election_gives_the_same_trace_again() {
    check_the_traces(Pair::elected);
}
