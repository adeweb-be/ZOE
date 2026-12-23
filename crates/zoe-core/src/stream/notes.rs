//! The notes of the writes that a stream cannot find by itself: the
//! writes outside the commits, and what each commit wrote beside its
//! history.
//!
//! The store takes a note only while a stream is open. Each list has a
//! bound. A stream that reads too slowly loses the oldest notes: then it
//! gives the whole state again, or it leaves the derived rows out.

use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::kv::Flavour;
use crate::types::{Oid, Tid};

/// The most notes of the state that the store keeps for its streams. A
/// stream that loses one gives the whole state again, so the bound leaves
/// room for some seconds of small commits.
const STATE_NOTES: usize = if cfg!(test) { 1 << 10 } else { 1 << 16 };

/// The most notes of derived rows that the store keeps for its streams.
const DERIVED_NOTES: usize = 1 << 14;

/// The most namespaces that the note of one commit names.
const NAMES: usize = 16;

/// The function that wakes the reader of a stream.
pub(super) type Wake = Arc<dyn Fn() + Send + Sync>;

/// The state that a commit wrote beside its records and its deltas.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Touched {
    /// The namespaces.
    pub(crate) names: BTreeSet<(Flavour, Vec<u8>)>,
    /// True when the commit wrote a message of the outbox.
    pub(crate) messages: bool,
    /// True when the commit wrote or removed a mark.
    pub(crate) marks: bool,
    /// True when the commit wrote more namespaces than a note names.
    pub(crate) many: bool,
}

impl Touched {
    /// Add the namespace `name` of `flavour`.
    pub(crate) fn namespace(&mut self, flavour: Flavour, name: &[u8]) {
        if self.names.len() < NAMES {
            self.names.insert((flavour, name.to_vec()));
        } else if !self.names.contains(&(flavour, name.to_vec())) {
            self.many = true;
        }
    }

    /// Tell if the commit wrote records and deltas only.
    fn is_empty(&self) -> bool {
        self.names.is_empty() && !self.messages && !self.marks
    }
}

/// A write that changed the state of the store.
#[derive(Clone, Debug)]
pub(crate) enum Note {
    /// A sequence has a new end.
    Sequence { name: String, end: u64 },
    /// A commit wrote state beside its history.
    Commit(Tid, Touched),
    /// A consumer of the outbox or of the feed changed.
    Consumers,
    /// A pack at `tid` ended, when the last tid of the store was `last`.
    Packed { tid: Tid, garbage: bool, last: Tid },
}

/// The key of derived rows: a stream reads the rows when it gives them.
#[derive(Clone, Debug)]
pub(crate) enum Derived {
    /// The vectors of a text delta for one model, or for each model.
    Vectors {
        catalog: Oid,
        index: String,
        rid: i32,
        tid: Tid,
        model: Option<String>,
    },
    /// One derivation of a record.
    Derivation {
        oid: Oid,
        tid: Tid,
        kind: String,
        name: String,
    },
}

impl Derived {
    /// Return the tid of the transaction that the rows belong to.
    pub(super) fn tid(&self) -> Tid {
        match self {
            Self::Vectors { tid, .. } | Self::Derivation { tid, .. } => *tid,
        }
    }
}

/// The last items of a list, each with its number.
struct Ring<T> {
    /// The number of the first item that the ring holds.
    first: u64,
    items: VecDeque<T>,
    most: usize,
}

impl<T: Clone> Ring<T> {
    fn new(most: usize) -> Self {
        Self {
            first: 0,
            items: VecDeque::new(),
            most,
        }
    }

    fn end(&self) -> u64 {
        self.first + self.items.len() as u64
    }

    fn push(&mut self, item: T) {
        if self.items.len() == self.most {
            self.items.pop_front();
            self.first += 1;
        }
        self.items.push_back(item);
    }

    /// Return the items from the number `from`, and true when the ring
    /// lost items from there. Move `from` to the end.
    fn take(&self, from: &mut u64) -> (Vec<T>, bool) {
        let lost = *from < self.first;
        let skip = from.saturating_sub(self.first) as usize;
        *from = self.end();
        (self.items.iter().skip(skip).cloned().collect(), lost)
    }

    /// Remove each item, and keep the numbers.
    fn clear(&mut self) {
        self.first = self.end();
        self.items = VecDeque::new();
    }
}

/// The reader of one stream.
struct Woken {
    number: u64,
    wake: Wake,
    /// True when a confirmation of a standby wakes the reader too.
    confirmed: bool,
}

struct Kept {
    state: Ring<Note>,
    derived: Ring<Derived>,
    readers: Vec<Woken>,
    next: u64,
}

/// The notes of an open store. The mutex is held with no other lock taken
/// under it.
pub(crate) struct Notes {
    /// The number of open streams. A store without a stream takes no lock
    /// here.
    streams: AtomicUsize,
    kept: Mutex<Kept>,
}

impl Default for Notes {
    fn default() -> Self {
        Self {
            streams: AtomicUsize::new(0),
            kept: Mutex::new(Kept {
                state: Ring::new(STATE_NOTES),
                derived: Ring::new(DERIVED_NOTES),
                readers: Vec::new(),
                next: 0,
            }),
        }
    }
}

impl Notes {
    /// Tell if a stream is open.
    pub(crate) fn read(&self) -> bool {
        self.streams.load(Ordering::SeqCst) > 0
    }

    /// Note a write of the state, after its backend write. The caller then
    /// calls `wake`.
    pub(crate) fn state(&self, note: Note) {
        if !self.read() {
            return;
        }
        if matches!(&note, Note::Commit(_, touched) if touched.is_empty()) {
            return;
        }
        crate::lock(&self.kept).state.push(note);
    }

    /// Note a write of the derived rows that `derived` names, after its
    /// backend write, and wake the readers.
    pub(crate) fn derived(&self, derived: impl FnOnce() -> Derived) {
        if self.read() {
            crate::lock(&self.kept).derived.push(derived());
            self.wake();
        }
    }

    /// Wake the reader of each stream. The caller holds no lock of the
    /// store that a reader takes.
    pub(crate) fn wake(&self) {
        self.wake_each(|_| true);
    }

    /// Wake the readers that wait for a confirmation of the standby, after
    /// the store took it (`Reader::wait_confirmed`).
    pub(crate) fn confirmed(&self) {
        self.wake_each(|reader| reader.confirmed);
    }

    /// Wake each reader that `which` takes.
    fn wake_each(&self, which: impl Fn(&Woken) -> bool) {
        if !self.read() {
            return;
        }
        let readers: Vec<Wake> = crate::lock(&self.kept)
            .readers
            .iter()
            .filter(|reader| which(reader))
            .map(|reader| Arc::clone(&reader.wake))
            .collect();
        for wake in readers {
            wake();
        }
    }
}

/// The place of one stream in the notes. Its drop ends the notes for the
/// stream.
pub(super) struct Reader {
    notes: Arc<Notes>,
    number: u64,
    state: u64,
    derived: u64,
}

impl Reader {
    /// Open the notes for a stream whose reader `wake` wakes. Each write
    /// whose backend write ends after this call gives a note.
    pub(super) fn open(notes: Arc<Notes>, wake: Wake) -> Self {
        let mut kept = crate::lock(&notes.kept);
        let number = kept.next;
        kept.next += 1;
        kept.readers.push(Woken {
            number,
            wake,
            confirmed: false,
        });
        let (state, derived) = (kept.state.end(), kept.derived.end());
        notes.streams.fetch_add(1, Ordering::SeqCst);
        drop(kept);
        Self {
            notes,
            number,
            state,
            derived,
        }
    }

    /// Choose if a confirmation of the standby wakes the reader. The caller
    /// reads the confirmed tid after this call, so it misses none.
    pub(super) fn wait_confirmed(&self, waits: bool) {
        let mut kept = crate::lock(&self.notes.kept);
        let own = kept.readers.iter_mut();
        for reader in own.filter(|reader| reader.number == self.number) {
            reader.confirmed = waits;
        }
    }

    /// Take the notes of the state, and tell if some are lost.
    pub(super) fn state(&mut self) -> (Vec<Note>, bool) {
        crate::lock(&self.notes.kept).state.take(&mut self.state)
    }

    /// Take the notes of the derived rows. The lost ones have no trace:
    /// their writers make the rows again.
    pub(super) fn derived(&mut self) -> Vec<Derived> {
        crate::lock(&self.notes.kept)
            .derived
            .take(&mut self.derived)
            .0
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        let mut kept = crate::lock(&self.notes.kept);
        kept.readers.retain(|reader| reader.number != self.number);
        if self.notes.streams.fetch_sub(1, Ordering::SeqCst) == 1 {
            kept.state.clear();
            kept.derived.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ring_tells_when_it_lost_items() {
        let mut ring = Ring::new(2);
        let mut from = ring.end();
        ring.push(1);
        assert_eq!(ring.take(&mut from), (vec![1], false));
        assert_eq!(ring.take(&mut from), (vec![], false));
        for item in 2..=4 {
            ring.push(item);
        }
        assert_eq!(ring.take(&mut from), (vec![3, 4], true));
        ring.clear();
        assert_eq!(ring.take(&mut from), (vec![], false));
    }

    #[test]
    fn a_store_without_a_stream_keeps_no_note() {
        let notes = Arc::new(Notes::default());
        notes.state(Note::Consumers);
        let mut reader = Reader::open(Arc::clone(&notes), Arc::new(|| {}));
        assert!(reader.state().0.is_empty());
        notes.state(Note::Consumers);
        notes.state(Note::Commit(Tid(1), Touched::default()));
        assert_eq!(reader.state().0.len(), 1, "an empty note is not kept");
        drop(reader);
        assert!(!notes.read());
    }

    #[test]
    fn the_note_of_a_commit_names_a_few_namespaces() {
        let mut touched = Touched::default();
        for n in 0..NAMES as u8 {
            touched.namespace(Flavour::Durable, &[n]);
        }
        touched.namespace(Flavour::Durable, &[0]);
        assert!(!touched.many);
        touched.namespace(Flavour::Ephemeral, &[0]);
        assert!(touched.many);
        assert_eq!(touched.names.len(), NAMES);
    }
}
