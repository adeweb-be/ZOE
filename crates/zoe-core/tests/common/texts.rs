//! The text deltas and the vectors of a text.

use zoe_core::testing::commit_txn;
use zoe_core::{LiveText, LiveVectors, Oid, Store, Tid};

use super::pickles::refs_record;

/// The catalog of [`set`], [`unindex`], [`clear`] and [`text`].
pub const CATALOG: Oid = Oid(42);
/// The index of [`set`], [`unindex`], [`clear`] and [`text`].
pub const INDEX: &str = "SearchableText";
/// A second index.
pub const TITLE: &str = "Title";
/// The model of the vectors.
pub const MODEL: &str = "model-a";

/// One write of a transaction.
#[derive(Clone, Copy)]
pub enum Write<'a> {
    /// A record of the oid, with references to the oids.
    Record(Oid, &'a [Oid]),
    /// A text delta: the catalog, the index, the rid and the text.
    Text(Oid, &'a str, i32, &'a str),
    /// An unindex: the catalog, the index and the rid.
    Unindex(Oid, &'a str, i32),
    /// A clear delta: the catalog and the index.
    Clear(Oid, &'a str),
}

/// Commit `writes` in one transaction. Return the tid.
pub fn commit(store: &Store, writes: &[Write<'_>]) -> Tid {
    let before = snapshot(store);
    let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
    for write in writes {
        match *write {
            Write::Record(oid, refs) => {
                let serial = store.load(oid).map_or(Tid::ZERO, |(_, serial)| serial);
                txn.store(oid, serial, &refs_record(refs)).unwrap();
            }
            Write::Text(catalog, index, rid, text) => txn
                .text_set(catalog, index, rid, "en", text, before)
                .unwrap(),
            Write::Unindex(catalog, index, rid) => {
                txn.text_unindex(catalog, index, rid, before).unwrap()
            }
            Write::Clear(catalog, index) => txn.text_clear(catalog, index).unwrap(),
        }
    }
    commit_txn(txn)
}

/// Commit the text `value` of `rid` in `INDEX`. Return the tid.
pub fn set(store: &Store, rid: i32, value: &str) -> Tid {
    commit(store, &[Write::Text(CATALOG, INDEX, rid, value)])
}

/// Commit an unindex of `rid` in `INDEX`. Return the tid.
pub fn unindex(store: &Store, rid: i32) -> Tid {
    commit(store, &[Write::Unindex(CATALOG, INDEX, rid)])
}

/// Commit a clear delta of `INDEX`. Return the tid.
pub fn clear(store: &Store) -> Tid {
    commit(store, &[Write::Clear(CATALOG, INDEX)])
}

/// Return the snapshot of a transaction that begins now: the tid after the
/// last tid.
pub fn snapshot(store: &Store) -> Tid {
    Tid(store.last_transaction().0 + 1)
}

/// The live text `text` in the language `en`.
pub fn live(text: &str) -> Option<LiveText> {
    live_in("en", text)
}

/// The live text `text` in the language `language`.
pub fn live_in(language: &str, text: &str) -> Option<LiveText> {
    Some(LiveText {
        language: language.to_owned(),
        text: text.to_owned(),
    })
}

/// Return the live text of `rid` in `INDEX` now.
pub fn text(store: &Store, rid: i32) -> Option<LiveText> {
    text_before(store, rid, Tid::MAX)
}

/// Return the live text of `rid` in `INDEX` before `tid`.
pub fn text_before(store: &Store, rid: i32, tid: Tid) -> Option<LiveText> {
    store.text_before(CATALOG, INDEX, rid, tid).unwrap()
}

/// Return what `vectors_as_of` gives for `model` in `index` of `catalog`
/// before `before`: the rid, the tid and the number of vectors of each
/// live text.
pub fn live_vectors(
    store: &Store,
    catalog: Oid,
    index: &str,
    model: &str,
    before: Tid,
) -> Vec<(i32, Tid, usize)> {
    let mut out = Vec::new();
    store
        .vectors_as_of(catalog, index, model, before, |live: LiveVectors| {
            out.push((live.rid, live.tid, live.vectors.len()))
        })
        .unwrap();
    out
}
