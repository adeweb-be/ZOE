//! Acceptance test of the pack watermark that a copy raises (F11).
//!
//! `Store::restore_pack_watermark` raises the watermark of a store to the
//! last pack of the source of a copy.
//!
//! - A pack that started before the raise never lowers the watermark: not
//!   with a first batch of text deltas, not with one of records, and not
//!   when it removes nothing.
//! - A revert never sets the watermark below the raised tid, when the
//!   raise runs during the pack and when it runs after the pack.
//!
//! `Store::pack_after_caps` holds each pack between its start and its first
//! batch.

use std::time::Duration;

use zoe_core::testing::{commit_txn, new_oid, open_with_clock};
use zoe_core::{Options, Store, Tid, ZoeError};

const DAY: Duration = Duration::from_secs(86_400);

/// What a pack removes at the tid of the second transaction.
#[derive(Clone, Copy, Debug, PartialEq)]
enum First {
    /// A text delta and no record.
    Deltas,
    /// A record and no text delta.
    Records,
    /// Nothing.
    Nothing,
}

fn options(days: u64) -> Options {
    Options {
        pack_gc: false,
        pack_retention: days,
        ..Options::default()
    }
}

/// Commit six transactions and return their tids. Each one creates an
/// object. With `First::Records`, each one also changes the object
/// `shared`. With `First::Deltas`, each one also changes one text.
fn history(store: &Store, first: First) -> [Tid; 6] {
    let shared = new_oid(store);
    let mut serial = Tid::ZERO;
    [1, 2, 3, 4, 5, 6].map(|n| {
        let created = new_oid(store);
        let before = Tid(store.last_transaction().0 + 1);
        let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
        txn.store(created, Tid::ZERO, b"created").unwrap();
        match first {
            First::Deltas => txn
                .text_set(
                    shared,
                    "SearchableText",
                    1,
                    "en",
                    &format!("text {n}"),
                    before,
                )
                .unwrap(),
            First::Records => txn.store(shared, serial, b"changed").unwrap(),
            First::Nothing => {}
        }
        serial = commit_txn(txn);
        serial
    })
}

/// Check that `store` refuses the undo of each of `packed` as packed, and
/// that its undo log gives `left`, the newest first.
fn check_undo(store: &Store, packed: &[Tid], left: &[Tid], what: &str) {
    for &tid in packed {
        let mut txn = store.tpc_begin(b"", b"undo", b"").unwrap();
        let error = txn.undo(tid).unwrap_err();
        assert!(
            matches!(error, ZoeError::Undo { oid: None, .. }),
            "{what}: {error:?}"
        );
    }
    let log = store.undo_log(Tid::MAX, 10).unwrap();
    let tids: Vec<Tid> = log.iter().map(|row| row.tid).collect();
    assert_eq!(tids, left, "{what}");
}

/// The watermark in the header of each window of `store`, with the pack
/// tid of the window.
fn headers(store: &Store) -> Vec<(Tid, Tid)> {
    store
        .pack_windows()
        .unwrap()
        .iter()
        .map(|window| (window.pack, window.header.unwrap().watermark))
        .collect()
}

fn assert_no_revert(store: &Store, what: &str) {
    let error = store.pack_revert().unwrap_err();
    assert!(
        matches!(error, ZoeError::Undo { oid: None, .. }),
        "{what}: {error:?}"
    );
}

#[test]
fn a_pack_keeps_the_watermark_that_a_copy_raised_past_its_tid() {
    for first in [First::Deltas, First::Records, First::Nothing] {
        for days in [0, 1] {
            let what = format!("{first:?}, {days} days");
            let (store, _clock) = open_with_clock(options(days));
            let [t1, t2, t3, t4, t5, t6] = history(&store, first);

            let report = store
                .pack_after_caps(t2, || store.restore_pack_watermark(t4).unwrap())
                .unwrap();

            // The pack removes what the first transaction left.
            let deltas = u64::from(first == First::Deltas);
            let records = u64::from(first == First::Records);
            assert_eq!(
                (report.text_deltas, report.records),
                (deltas, records),
                "{what}"
            );
            assert_eq!(store.pack_watermark().unwrap(), t4, "{what}");
            check_undo(&store, &[t1, t2, t3, t4], &[t6, t5], &what);
            // The watermark is past the pack, so no revert gives it back.
            assert_no_revert(&store, &what);
            assert_eq!(store.pack_watermark().unwrap(), t4, "{what}");
        }
    }
}

#[test]
fn a_revert_gives_the_watermark_that_a_copy_raised_during_the_pack() {
    let (store, _clock) = open_with_clock(options(1));
    let [t1, t2, t3, t4, t5, t6] = history(&store, First::Records);

    let report = store
        .pack_after_caps(t3, || store.restore_pack_watermark(t2).unwrap())
        .unwrap();
    assert_eq!(report.window, Some(t3), "{report:?}");
    assert_eq!(report.records, 2, "{report:?}");
    assert_eq!(store.pack_watermark().unwrap(), t3);
    assert_eq!(headers(&store), [(t3, t2)]);

    assert_eq!(store.pack_revert().unwrap().records, 2);
    assert_eq!(store.pack_watermark().unwrap(), t2);
    check_undo(&store, &[t1, t2], &[t6, t5, t4, t3], "after the revert");
}

#[test]
fn a_revert_gives_the_watermark_that_a_copy_raised_after_the_pack() {
    let (store, clock) = open_with_clock(options(1));
    let [t1, t2, t3, t4, t5, t6] = history(&store, First::Records);
    store.pack(t1).unwrap();
    store.pack(t4).unwrap();
    assert_eq!(headers(&store), [(t1, Tid::ZERO), (t4, t1)]);

    // The raise is before the last pack: only the header of the window
    // that a revert would take below it changes.
    store.restore_pack_watermark(t3).unwrap();
    assert_eq!(store.pack_watermark().unwrap(), t4);
    assert_eq!(headers(&store), [(t1, Tid::ZERO), (t4, t3)]);
    // A lower raise changes nothing.
    store.restore_pack_watermark(t2).unwrap();
    assert_eq!(headers(&store), [(t1, Tid::ZERO), (t4, t3)]);

    assert_eq!(store.pack_revert().unwrap().pack, t4);
    assert_eq!(store.pack_watermark().unwrap(), t3);
    check_undo(&store, &[t1, t2, t3], &[t6, t5, t4], "after the revert");

    // The older window is not at the watermark, so it closes at its time.
    assert_no_revert(&store, "the older window");
    clock.advance(DAY);
    assert_eq!(store.close_windows().unwrap().windows, [t1]);
    assert_eq!(store.pack_watermark().unwrap(), t3);
}

#[test]
fn a_revert_without_a_raise_gives_the_watermark_before_the_pack() {
    let (store, _clock) = open_with_clock(options(1));
    let [t1, t2, ..] = history(&store, First::Records);
    store.pack(t1).unwrap();
    store.pack(t2).unwrap();
    assert_eq!(headers(&store), [(t1, Tid::ZERO), (t2, t1)]);
    store.pack_revert().unwrap();
    assert_eq!(store.pack_watermark().unwrap(), t1);
    store.pack_revert().unwrap();
    assert_eq!(store.pack_watermark().unwrap(), Tid::ZERO);
}
