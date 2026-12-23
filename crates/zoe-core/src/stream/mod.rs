//! The stream of a store: its transactions after a tid, then the state
//! that has no history, then each new commit (ADR 0075, section 2).
//!
//! One stream gives three parts with one code path:
//!
//! 1. **The transactions** after its position, from the tables. The part
//!    reads in rounds, each up to the last tid of its start, until a round
//!    is short. No snapshot stays open during a round.
//! 2. **The state**, as of one tid T: the sequences, the namespaces, the
//!    outbox, the consumers, the marks, the kept revisions and the pack
//!    watermark. The stream folds the log, then opens one snapshot of the
//!    tables. The fold takes no commit that waits for the confirmation of a
//!    standby, so such a commit is after T, and the live part gives it
//!    whole. So a standby can catch up while commits wait for it. Each
//!    commit writes its state and the last tid in one backend write, so the
//!    snapshot holds the state of its last tid T and of no other tid. The
//!    stream first gives the transactions up to T, then the state. The
//!    snapshot stays open for this short part only, because an open
//!    snapshot makes the database file grow.
//! 3. **The live part**: each commit from the unfolded table of the log,
//!    which holds each write of it. The stream goes back to the first two
//!    parts when that table does not hold the next commit any more: a
//!    direct batch, or a reader that is slower than the fold. Then the
//!    state is only what those commits wrote, as the notes tell
//!    (`notes`), or the whole state when notes are lost. The part ends
//!    only when each commit that it gave is confirmed.
//!
//! A pack removes rows without a transaction, so the live part tells of each
//! pack after its end (`Streamed::Packed`), and after a state of the last pack
//! when the stream did not tell of it. Its place is after the last commit
//! that the store held then, also one that waits for its confirmation: the
//! pack kept what that commit links, and the watermark of the state comes
//! before that commit.
//!
//! A standby applies the stream (`apply`).
//!
//! The caller lets no pack run while `Stream::is_live` is false: a pack
//! removes records that the stream did not give yet. The live part needs
//! no such care.
//!
//! The stream gives content, never a stored frame, so a reader can hold
//! another key. It gives no removal of a pack or of a sweep. After a sweep
//! step that removed messages, it gives the consumers again. Their tid
//! tells a standby which messages it can remove.

mod apply;
mod notes;
mod state;

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use crate::backend::BlobRecord;
use crate::error::{Result, ZoeError};
use crate::kv::{DurableRow, Flavour};
use crate::mark::Mark;
use crate::outbox::ConsumerState;
use crate::read::{Transactions, TxnInfo};
use crate::store::Store;
use crate::text::TextDelta;
use crate::types::{Oid, Tid};

#[cfg(feature = "testing")]
pub(crate) use apply::BOUNDS;
pub use apply::{Apply, Packs};
pub(crate) use notes::{Derived, Note, Notes, Touched};
use notes::{Reader, Wake};
use state::{Section, State};
pub(crate) use state::{message, namespace_row};

/// The most rounds of the transactions before the state. A store that
/// commits faster than its reader reads gets a long last round.
const ROUNDS: u32 = 8;

/// The bytes that `Item::size` counts for the fixed part of an item.
const ITEM_FIXED: usize = 64;

/// One write of a store, as content.
#[derive(Clone, Debug, PartialEq)]
pub enum Item {
    /// The record of `oid` of the transaction, or its deletion for no
    /// data. A record of a blob has the size and the hash of the blob.
    Record {
        /// The oid of the record.
        oid: Oid,
        /// The pickle, or `None` for a deletion.
        data: Option<Vec<u8>>,
        /// The size and the hash of the blob.
        blob: Option<BlobRecord>,
    },
    /// A row of an ephemeral namespace.
    Ephemeral {
        /// The name of the namespace.
        name: String,
        /// The key.
        key: Vec<u8>,
        /// The time when the row expires, in milliseconds since the Unix
        /// epoch.
        expiry: u64,
        /// The value.
        value: Vec<u8>,
    },
    /// A row of a durable namespace. The empty key is its generation row.
    Durable(DurableRow),
    /// The removal of a row of a namespace.
    Removed {
        /// The flavour of the namespace.
        flavour: Flavour,
        /// The name of the namespace.
        name: String,
        /// The key.
        key: Vec<u8>,
    },
    /// A text delta or a clear delta of the transaction.
    Text(TextDelta),
    /// A message of the outbox.
    Message {
        /// The topic.
        topic: String,
        /// The tid of the commit of the message.
        tid: Tid,
        /// The index of the message among the messages of its transaction.
        index: u32,
        /// The payload.
        payload: Vec<u8>,
    },
    /// A mark.
    Mark(Mark),
    /// The removal of a mark.
    Unmark {
        /// The oid of the revision.
        oid: Oid,
        /// The tid of the revision.
        tid: Tid,
        /// The owner of the mark.
        owner: String,
    },
    /// A consumer of a topic, or of the feed for the empty topic.
    Consumer {
        /// The topic.
        topic: String,
        /// The name of the consumer.
        name: String,
        /// The position. It is never after the position of the stream.
        position: Tid,
        /// The state.
        state: ConsumerState,
    },
    /// A revision that a pack kept for its marks.
    Kept {
        /// The oid of the revision.
        oid: Oid,
        /// The tid of the revision.
        tid: Tid,
        /// The tid of the pack that kept it.
        pack: Tid,
        /// The pickle.
        data: Vec<u8>,
        /// The size and the hash of the blob.
        blob: Option<BlobRecord>,
    },
    /// The vectors of a text delta for one model, in the order of their
    /// numbers.
    Vectors {
        /// The oid of the catalog.
        catalog: Oid,
        /// The index id.
        index: String,
        /// The rid.
        rid: i32,
        /// The tid of the delta.
        tid: Tid,
        /// The model id.
        model: String,
        /// The payload of each row, as the store holds it.
        payloads: Vec<Vec<u8>>,
    },
    /// A derivation of a record.
    Derivation {
        /// The oid of the record.
        oid: Oid,
        /// The tid of the record.
        tid: Tid,
        /// The kind.
        kind: String,
        /// The name.
        name: String,
        /// The value.
        value: Vec<u8>,
    },
    /// The pack watermark.
    Watermark(Tid),
}

impl Item {
    /// Return about how many bytes the item holds.
    pub fn size(&self) -> usize {
        let bytes = match self {
            Self::Record { data, .. } => data.as_ref().map_or(0, Vec::len),
            Self::Ephemeral {
                name, key, value, ..
            } => name.len() + key.len() + value.len(),
            Self::Durable(row) => row.name.len() + row.key.len() + row.payload.len(),
            Self::Removed { name, key, .. } => name.len() + key.len(),
            Self::Text(delta) => {
                let text = delta.text.as_ref().map_or(0, |live| live.text.len());
                delta.index.len() + text
            }
            Self::Message { topic, payload, .. } => topic.len() + payload.len(),
            Self::Mark(mark) => mark.owner.len(),
            Self::Unmark { owner, .. } => owner.len(),
            Self::Consumer { topic, name, .. } => topic.len() + name.len(),
            Self::Kept { data, .. } => data.len(),
            Self::Vectors {
                index,
                model,
                payloads,
                ..
            } => index.len() + model.len() + payloads.iter().map(Vec::len).sum::<usize>(),
            Self::Derivation {
                kind, name, value, ..
            } => kind.len() + name.len() + value.len(),
            Self::Watermark(_) => 0,
        };
        ITEM_FIXED + bytes
    }
}

/// One committed transaction of a stream: its row and its writes.
#[derive(Clone, Debug, PartialEq)]
pub struct Commit {
    /// The tid.
    pub tid: Tid,
    /// The user name.
    pub user: Vec<u8>,
    /// The description.
    pub description: Vec<u8>,
    /// The pickled extension data.
    pub extension: Vec<u8>,
    /// The writes. A commit of the live part has each of them. A commit
    /// that comes from the tables has its records and its deltas, and the
    /// state that follows holds the rest.
    pub items: Vec<Item>,
}

/// What rows of a stream belong to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RowsOf {
    /// The rows of the ephemeral namespaces.
    Ephemeral,
    /// The rows of the durable namespaces.
    Durable,
    /// The messages of the outbox.
    Outbox,
    /// The consumers of the outbox and of the feed.
    Consumers,
    /// The marks.
    Marks,
    /// The kept revisions.
    Kept,
    /// The vectors.
    Vectors,
    /// The derivations.
    Derivations,
    /// The pack watermark. This row ends a state. Rows without an item
    /// start a catch-up in the live part (`Stream::announce`).
    Watermark,
}

/// Rows outside a transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct Rows {
    /// What the rows belong to.
    pub of: RowsOf,
    /// The namespace, when the rows are those of one namespace only.
    pub name: Option<String>,
    /// True when the rows replace every row of `of`, or of the namespace
    /// `name`. The next `Rows` of the same `of` and `name` add to them.
    pub replace: bool,
    /// The tid that the rows are as of. The rows `Consumers` come whole, and
    /// hold each subscription with a position before this tid.
    pub tid: Tid,
    /// The rows.
    pub items: Vec<Item>,
}

/// One part of a stream.
#[derive(Clone, Debug, PartialEq)]
pub enum Streamed {
    /// A whole transaction.
    Commit(Commit),
    /// The new end of a sequence.
    Sequence {
        /// The name.
        name: String,
        /// The end: each value that the store gave is below it.
        end: u64,
    },
    /// Rows outside a transaction.
    Rows(Rows),
    /// A pack ended, now or before the state of the stream.
    Packed {
        /// The tid of the pack.
        tid: Tid,
        /// True when the pack collected garbage.
        garbage: bool,
    },
}

/// The transactions of a stream that come from the tables.
struct Tables {
    /// The position at the start of the part.
    from: Tid,
    /// The transactions of this round.
    round: Option<Transactions>,
    /// The last tid of this round.
    until: Tid,
    /// The bytes that this round gave.
    given: usize,
    /// The rounds that started.
    rounds: u32,
    /// The state that follows the last round.
    state: Option<State>,
    /// True when the whole state follows. Otherwise the state is what the
    /// commits of the part wrote.
    whole: bool,
}

impl Tables {
    /// Return the part after `from`, before its first round.
    fn new(from: Tid, whole: bool) -> Self {
        Self {
            from,
            round: None,
            until: Tid::ZERO,
            given: 0,
            rounds: 0,
            state: None,
            whole,
        }
    }
}

/// The part that a stream gives now.
enum Part {
    Tables(Box<Tables>),
    State(Box<State>),
    Live,
}

/// The notes that a stream took and did not use yet.
#[derive(Default)]
struct Pending {
    sequences: BTreeMap<String, u64>,
    /// What each commit wrote whose state the stream did not give yet. The
    /// live part gives it with the commit. The tables part gives it with
    /// the state after the commits.
    touched: BTreeMap<Tid, Touched>,
    consumers: bool,
    /// True when notes are lost. The whole state then follows.
    lost: bool,
    /// The packs that ended: the tid, true for a pack that collected
    /// garbage, and the last tid of the store at the end of the pack.
    packed: VecDeque<(Tid, bool, Tid)>,
    /// The derived rows of the last commit that came from the tables.
    own: VecDeque<Derived>,
    /// The derived rows that the notes name.
    noted: VecDeque<Derived>,
}

/// A stream of a store (`Store::stream`). It holds no reference to the
/// store outside the state, so a caller that waits does not keep the store
/// open. While the stream gives a state, it holds a snapshot of the tables.
pub struct Stream {
    reader: Reader,
    position: Tid,
    part: Part,
    pending: Pending,
    /// True to give only what a standby confirmed.
    confirmed: bool,
    /// True to give the start of a catch-up in the live part.
    announces: bool,
    /// The tid of the last pack that the reader knows from this stream, or
    /// `Tid::ZERO`.
    told: Tid,
}

impl Stream {
    /// Return the tid of the last transaction that the stream gave.
    pub fn position(&self) -> Tid {
        self.position
    }

    /// Tell if the stream gave the transactions and the state, so that only
    /// new commits follow. While it is false, no pack may run.
    pub fn is_live(&self) -> bool {
        matches!(self.part, Part::Live)
    }

    /// Give a commit that waits for the confirmation of a standby only after
    /// that confirmation. Each reader but the standby itself needs it: a
    /// backup must not hold a commit that a failover can lose (ADR 0075,
    /// section 3).
    pub fn confirmed_only(&mut self) {
        self.confirmed = true;
        self.reader.wait_confirmed(true);
    }

    /// Give rows `Watermark` without an item each time that the live part
    /// goes back to the tables, before the transactions that come from
    /// there. These transactions are not whole before the end of the state
    /// that follows them, and a standby must know it before it confirms
    /// them.
    pub fn announce(&mut self) {
        self.announces = true;
    }

    /// Tell if the stream gives a state now. It then holds a snapshot of
    /// the tables until the end of the state.
    pub fn holds_snapshot(&self) -> bool {
        match &self.part {
            Part::Tables(tables) => tables.state.is_some(),
            Part::State(_) => true,
            Part::Live => false,
        }
    }

    /// Take the notes of the state.
    fn take_notes(&mut self) {
        let (notes, lost) = self.reader.state();
        self.pending.lost |= lost;
        for note in notes {
            match note {
                Note::Sequence { name, end } => {
                    let last = self.pending.sequences.entry(name).or_default();
                    *last = end.max(*last);
                }
                Note::Commit(tid, touched) => {
                    self.pending.touched.insert(tid, touched);
                }
                Note::Consumers => self.pending.consumers = true,
                Note::Packed { tid, garbage, last } => {
                    self.pending.packed.push_back((tid, garbage, last));
                }
            }
        }
    }

    /// Give the new end of each sequence of the notes.
    fn sequences(&mut self, out: &mut Out) {
        for (name, end) in std::mem::take(&mut self.pending.sequences) {
            out.push(ITEM_FIXED + name.len(), Streamed::Sequence { name, end });
        }
    }

    /// Give `commit`, and move the position to it.
    fn commit(&mut self, commit: Commit, out: &mut Out) -> usize {
        self.position = commit.tid;
        let size = ITEM_FIXED + commit.items.iter().map(Item::size).sum::<usize>();
        out.push(size, Streamed::Commit(commit));
        size
    }
}

/// The parts that one step of a stream gives, with their bytes.
struct Out {
    parts: Vec<Streamed>,
    size: usize,
    most: usize,
}

impl Out {
    fn push(&mut self, size: usize, part: Streamed) {
        self.size += size;
        self.parts.push(part);
    }

    fn full(&self) -> bool {
        self.size >= self.most
    }

    fn rows(&mut self, rows: Rows) {
        let size = rows.items.iter().map(Item::size).sum();
        self.push(size, Streamed::Rows(rows));
    }

    /// Give the derived row `item` of `of`, at `tid`.
    fn derived(&mut self, of: RowsOf, tid: Tid, item: Item) {
        let rows = Rows {
            of,
            name: None,
            replace: false,
            tid,
            items: vec![item],
        };
        self.push(rows.items[0].size(), Streamed::Rows(rows));
    }
}

impl Store {
    /// Open a stream of the store after `after`, the last tid that the
    /// reader holds, or `Tid::ZERO` for the whole store. `wake` runs after
    /// each commit and each other write that the stream gives, on the
    /// thread of the write. It must not block and must not call the store.
    ///
    /// The caller checks that the store holds the transaction `after`
    /// (`stream_goes_on`). When the reader is the standby of the store, the
    /// caller also gives `after` to `confirm`: the stream waits until the
    /// transactions that its reader holds are confirmed. A fork fails with
    /// `Unsupported`: its history is in its base too.
    pub fn stream(&self, after: Tid, wake: Arc<dyn Fn() + Send + Sync>) -> Result<Stream> {
        if self.fork_info().is_some() {
            return Err(ZoeError::Unsupported("a fork gives no stream"));
        }
        let wake: Wake = wake;
        Ok(Stream {
            reader: Reader::open(Arc::clone(&self.notes), wake),
            position: after,
            part: Part::Tables(Box::new(Tables::new(after, true))),
            pending: Pending::default(),
            confirmed: false,
            announces: false,
            told: Tid::ZERO,
        })
    }

    /// Tell if a reader whose last tid is `after` can go on from there: the
    /// store holds that transaction, and no pack was after it. Otherwise
    /// the reader needs a new copy.
    pub fn stream_goes_on(&self, after: Tid) -> Result<bool> {
        Ok(self.backend.pack_watermark()? <= after
            && self.backend.iter_txns(after, after).next().is_some())
    }

    /// Return the next parts of `stream`, about `most` bytes of them, and
    /// at least one whole transaction when there is one.
    ///
    /// An empty list tells that nothing waits, or that the stream waits for
    /// the confirmation of a transaction that its reader holds: `wake` tells
    /// when to call again. A live stream that goes back to the tables can
    /// give an empty list too, and it is no longer live: call again at once.
    /// `None` tells that a pack removed transactions after the position, so
    /// the reader needs a new copy.
    ///
    /// The call reads the tables and can wait for the fold. No commit waits
    /// for it.
    pub fn stream_next(&self, stream: &mut Stream, most: usize) -> Result<Option<Vec<Streamed>>> {
        let mut out = Out {
            parts: Vec::new(),
            size: 0,
            most: most.max(1),
        };
        loop {
            match std::mem::replace(&mut stream.part, Part::Live) {
                Part::Tables(tables) => {
                    if self.waits_to_fold(stream) {
                        stream.part = Part::Tables(tables);
                        return Ok(Some(out.parts));
                    }
                    if !self.tables_part(stream, tables, &mut out)? {
                        return Ok(None);
                    }
                }
                Part::State(mut state) => {
                    if state.next(&mut out)? {
                        stream.part = Part::State(state);
                    }
                }
                // The caller stops the packs before the next part reads the
                // tables.
                Part::Live => {
                    self.live_part(stream, &mut out)?;
                    return Ok(Some(out.parts));
                }
            }
            if out.full() || stream.is_live() {
                return Ok(Some(out.parts));
            }
        }
    }

    /// Give transactions from the tables, and set the next part. Return
    /// false when a pack removed transactions after the position.
    fn tables_part(
        &self,
        stream: &mut Stream,
        mut tables: Box<Tables>,
        out: &mut Out,
    ) -> Result<bool> {
        if tables.rounds == 0
            && stream.position != Tid::ZERO
            && self.backend.pack_watermark()? > stream.position
        {
            stream.part = Part::Tables(tables);
            return Ok(false);
        }
        loop {
            let Some(round) = tables.round.as_mut() else {
                // A sequence goes before the commits that use its values:
                // the notes come after the last tid of the round.
                tables.until = match &tables.state {
                    Some(state) => state.tid(),
                    None => self.last_transaction(),
                };
                stream.take_notes();
                stream.sequences(out);
                let from = Tid(stream.position.0.saturating_add(1));
                tables.round = Some(self.iterator(Some(from), Some(tables.until))?);
                tables.rounds += 1;
                tables.given = 0;
                continue;
            };
            while !out.full() {
                if let Some(derived) = stream.pending.own.pop_front() {
                    self.derived_rows(derived, out)?;
                    continue;
                }
                let Some(txn) = round.next().transpose()? else {
                    break;
                };
                let commit = self.commit_of(txn, &mut stream.pending.own)?;
                tables.given += stream.commit(commit, out);
            }
            if out.full() {
                stream.part = Part::Tables(tables);
                return Ok(true);
            }
            // The round ended.
            tables.round = None;
            stream.position = stream.position.max(tables.until);
            if let Some(state) = tables.state.take() {
                stream.part = Part::State(Box::new(state));
                return Ok(true);
            }
            if tables.given <= out.most || tables.rounds >= ROUNDS {
                tables.state = Some(self.state_of(stream, tables.from, tables.whole)?);
            }
        }
    }

    /// Fold the log, and open the state that follows the transactions of
    /// `stream`: the whole state, or what the commits after `from` wrote.
    fn state_of(&self, stream: &mut Stream, from: Tid, mut whole: bool) -> Result<State> {
        loop {
            // The fold puts each commit into the tables that ended before
            // it. So the snapshot holds the commits of the notes that are
            // lost here.
            stream.take_notes();
            if std::mem::take(&mut stream.pending.lost) {
                // The note of a pack can be among them.
                (whole, stream.told) = (true, Tid::ZERO);
            }
            self.fold()?;
            let (tables, published) = {
                let _outbox = self.lock_outbox();
                let published = self.published();
                (self.backend.frozen()?, published)
            };
            // An older state takes writes from the reader (`waits_to_fold`).
            debug_assert!(tables.last_tid() >= stream.position);
            // A batch notes its state under the sequencer after its write.
            // So the notes hold each commit of the snapshot from here.
            drop(self.lock_sequencer());
            stream.take_notes();
            if stream.pending.lost {
                continue;
            }
            self.pack_after_state(stream, from)?;
            // The commits after the snapshot keep their notes: the live part
            // can come too late for them.
            let after = stream
                .pending
                .touched
                .split_off(&Tid(tables.last_tid().0.saturating_add(1)));
            let written = std::mem::replace(&mut stream.pending.touched, after);
            let sections = if whole || written.values().any(|touched| touched.many) {
                Section::whole()
            } else {
                Section::touched(written.into_values(), from)
            };
            return Ok(State::new(tables, published, sections));
        }
    }

    /// Tell the reader of `stream` in the live part of the last pack that
    /// ended, when the stream did not: the state has its watermark, and the
    /// reader can have missed the pack. A commit that waits for its
    /// confirmation is after the state, and the pack kept what it links. So
    /// the reader packs after each commit that the store holds now. A pack
    /// that did not end tells of itself at its end. A copy, which starts at
    /// `Tid::ZERO`, holds what a pack left that
    /// ended before it.
    fn pack_after_state(&self, stream: &mut Stream, from: Tid) -> Result<()> {
        let tid = self.backend.pack_watermark()?;
        if from == Tid::ZERO && self.packing.ended() >= tid {
            stream.told = tid;
            return Ok(());
        }
        let waits = |&(packed, ..): &(Tid, bool, Tid)| packed >= tid;
        let told = stream.told >= tid || stream.pending.packed.iter().any(waits);
        if !told && self.packing.unended() != Some(tid) {
            // No row tells if that pack collected garbage. The two servers
            // have the same options.
            let packed = (tid, self.pack_gc, self.last_committed());
            stream.pending.packed.push_back(packed);
        }
        Ok(())
    }

    /// Return the transaction `txn` of the tables with its blob records and
    /// its deltas. Add the keys of its derived rows to `derived`.
    fn commit_of(&self, txn: TxnInfo, derived: &mut VecDeque<Derived>) -> Result<Commit> {
        let tid = txn.tid;
        let blobs = self.has_blobs()?;
        let derivations = self.has_derivations()?;
        let mut items = Vec::with_capacity(txn.records.len());
        for record in txn.records {
            let blob = match blobs && record.data.is_some() {
                true => self.backend.load_blob(record.oid, tid)?,
                false => None,
            };
            if derivations {
                self.derivations_at(record.oid, tid, derived)?;
            }
            items.push(Item::Record {
                oid: record.oid,
                data: record.data,
                blob,
            });
        }
        let vectors = self.has_vectors()?;
        for delta in self.text_deltas_at(tid)? {
            if vectors && let (Some(rid), Some(_)) = (delta.rid, &delta.text) {
                derived.push_back(Derived::Vectors {
                    catalog: delta.catalog,
                    index: delta.index.clone(),
                    rid,
                    tid,
                    model: None,
                });
            }
            items.push(Item::Text(delta));
        }
        Ok(Commit {
            tid,
            user: txn.user,
            description: txn.description,
            extension: txn.extension,
            items,
        })
    }

    /// Give the rows of `derived` that the store holds now.
    fn derived_rows(&self, derived: Derived, out: &mut Out) -> Result<()> {
        match derived {
            Derived::Vectors {
                catalog,
                index,
                rid,
                tid,
                model,
            } => {
                for vectors in self.delta_vectors(catalog, &index, rid, tid)? {
                    if model.as_ref().is_some_and(|model| *model != vectors.model) {
                        continue;
                    }
                    let item = Item::Vectors {
                        catalog,
                        index: index.clone(),
                        rid,
                        tid,
                        model: vectors.model,
                        payloads: vectors.rows.into_iter().map(|row| row.payload).collect(),
                    };
                    out.derived(RowsOf::Vectors, tid, item);
                }
            }
            Derived::Derivation {
                oid,
                tid,
                kind,
                name,
            } => {
                if let Some(value) = self.derivation_get(oid, tid, &kind, &name)? {
                    let item = Item::Derivation {
                        oid,
                        tid,
                        kind,
                        name,
                        value,
                    };
                    out.derived(RowsOf::Derivations, tid, item);
                }
            }
        }
        Ok(())
    }

    /// Tell if the reader holds a commit that waits for the confirmation of
    /// a standby. The fold cannot take that commit yet, and a state from the
    /// tables would be older than the reader. The confirmation wakes the
    /// reader.
    fn waits_to_fold(&self, stream: &Stream) -> bool {
        if self.backend.confirmed() >= stream.position {
            return false;
        }
        stream.reader.wait_confirmed(true);
        self.backend.confirmed() < stream.position
    }

    /// Give the new commits and the other new writes. Set the next part
    /// when the table of the log does not hold the next commit.
    fn live_part(&self, stream: &mut Stream, out: &mut Out) -> Result<()> {
        // A sequence goes before the commits that use its values. So the
        // notes come after this tid, and the commits after it wait.
        let last = if stream.confirmed {
            self.last_transaction()
        } else {
            self.last_committed()
        };
        stream.take_notes();
        stream.sequences(out);
        let commits = if stream.pending.lost {
            None
        } else if stream.position >= last {
            Some(Vec::new())
        } else {
            self.backend
                .logged_commits(stream.position, last, out.most as u64)?
        };
        let Some(commits) = commits else {
            // The live part ends after the confirmation of its commits: a
            // standby confirms nothing between it and the end of the next
            // state.
            if self.waits_to_fold(stream) {
                return Ok(());
            }
            if stream.announces {
                let start = Rows {
                    of: RowsOf::Watermark,
                    name: None,
                    replace: false,
                    tid: stream.position,
                    items: Vec::new(),
                };
                out.push(ITEM_FIXED, Streamed::Rows(start));
            }
            stream.part = Part::Tables(Box::new(Tables::new(stream.position, false)));
            return Ok(());
        };
        for commit in commits {
            stream.commit(commit, out);
        }
        let given = stream.position;
        stream.pending.touched.retain(|&tid, _| tid > given);
        if stream.pending.consumers {
            stream.pending.consumers = false;
            let _outbox = self.lock_outbox();
            let most = stream.position.min(self.published());
            out.rows(state::consumers(&**self.backend, most)?);
        }
        let position = stream.position;
        // A commit during the pack can link an object that nothing linked at
        // its tid, and the pack then keeps the object. A reader that packs
        // needs each of these commits first.
        while let Some(&(tid, garbage, last)) = stream.pending.packed.front()
            && last <= position
        {
            stream.pending.packed.pop_front();
            stream.told = stream.told.max(tid);
            out.push(ITEM_FIXED, Streamed::Packed { tid, garbage });
        }
        let noted = &mut stream.pending.noted;
        if noted.is_empty() {
            noted.extend(stream.reader.derived());
        }
        // The rows of a delta go after the transaction of the delta.
        while !out.full() && noted.front().is_some_and(|front| front.tid() <= position) {
            if let Some(derived) = noted.pop_front() {
                self.derived_rows(derived, out)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
