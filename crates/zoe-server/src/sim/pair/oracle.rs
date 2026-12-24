//! What the clients of a run saw, and the checks of the stores against it.
//!
//! Each try of a transaction has a label, which is its description. The try
//! writes a record of its own, so its transaction row stays through each
//! pack. `Seen` notes what the try writes before its vote, and how it ended.
//!
//! A `Snapshot` is what a store holds at a moment. At the end of the run,
//! the transactions of the leader are the history, and each snapshot is
//! checked against it:
//!
//! - its transactions are a prefix of the history. The store of a server
//!   that led can hold more after that prefix: commits that no client saw,
//!   or commits that a person gave up;
//! - a store that says that it is whole holds what the writes of its own
//!   transactions leave: the records, the blobs, the keys, the messages that
//!   no consumer passed, and an end of the sequence after each value that a
//!   transaction used;
//! - a leader holds each commit that it acknowledged in its lead.
//!
//! The transactions of a `client::Linker` have no label, because a pack can
//! remove their rows. `lacks` checks what they leave.
//!
//! No two servers acknowledge commits in one term. With an election, no
//! person gives up a commit, so the history has each acknowledged commit.
//!
//! **A commit that a person gave up.** A leader that acknowledges alone has
//! the row `solo`. When a person says that such a server is stopped, and
//! promotes the other one, the commits of the first one can be missing from
//! the history. They must be in the directory that the first server keeps
//! when it stops with a word. No other acknowledged commit may be missing.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use zoe_core::vfs::MemVfs;
use zoe_core::{Flavour, Oid, Standby, Store, Tid, ZoeError};

use super::super::read_blob;
use super::client::{self, BLOBS, CONSUMER, DURABLE, EPHEMERAL, LARGE, SEQUENCE, TOPIC};
use super::name;
use crate::serve::DEFAULT_REPLICATION_TIMEOUT;
use crate::sim::common::OIDS;

/// What a try of a transaction writes.
#[derive(Clone, Debug, Default)]
pub(super) struct Writes {
    /// The oid and the pickle of each record that others write too.
    pub(super) records: Vec<(u64, Vec<u8>)>,
    pub(super) blobs: Vec<(u64, Vec<u8>)>,
    /// The key and the value of each durable key. A delete has no value.
    pub(super) durable: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// The key and the value of each key that expires.
    pub(super) ephemeral: Vec<(Vec<u8>, Vec<u8>)>,
    pub(super) message: Option<Vec<u8>>,
    /// The value of the sequence that the transaction used.
    pub(super) value: Option<u64>,
}

/// The transactions of a store with a label, in the order of their tids.
pub(super) type History = Vec<(u64, String)>;

/// A server and the term in which it leads.
pub(super) type Leads = (usize, u64);

/// A commit that a client saw acknowledged.
#[derive(Clone, Copy, Debug)]
pub(super) struct Acked {
    tid: u64,
    by: Leads,
}

/// The first subscribe of the consumer.
#[derive(Clone, Copy, Debug)]
pub(super) struct Subscribed {
    position: u64,
    term: u64,
    at: Duration,
}

/// What the clients of a run saw.
#[derive(Debug, Default)]
pub(super) struct Seen {
    /// What each try that came to its vote writes, by its label.
    pub(super) written: BTreeMap<String, Writes>,
    /// Each acknowledged commit, by its label.
    pub(super) acked: BTreeMap<String, Acked>,
    /// The server that led in each term.
    pub(super) terms: BTreeMap<u64, usize>,
    /// The servers whose commits a person gave up, each with the first term
    /// of the other server after them. Both can have led in that term.
    given_up: Vec<Leads>,
    /// The labels in the directories that a person moved away.
    kept: BTreeSet<String>,
    /// The tries whose finish got no reply.
    pub(super) unknown: BTreeSet<String>,
    /// The pair has an election.
    pub(super) elects: bool,
    /// The newest tid that a client saw acknowledged in each term, since the
    /// last time that a person gave up commits.
    pub(super) newest: BTreeMap<u64, u64>,
    /// The newest serial of each oid that a client saw in each term, since
    /// then.
    serials: BTreeMap<u64, BTreeMap<u64, u64>>,
    /// The values that the sequence gave.
    values: BTreeSet<u64>,
    /// The time when a server first led in each term.
    pub(super) led: BTreeMap<u64, Duration>,
    /// The first subscribe of the consumer, and the last position that the
    /// server confirmed.
    pub(super) subscribed: Option<Subscribed>,
    pub(super) position: u64,
    /// The payload of each message that the consumer got, by its tid.
    pub(super) messages: BTreeMap<u64, Vec<u8>>,
    /// What went wrong for a client.
    pub(super) faults: Vec<String>,
}

impl Seen {
    /// Note the commit `label`, which the server and the term of `by`
    /// acknowledged with `tid`.
    pub(super) fn acknowledge(&mut self, label: &str, tid: u64, by: Leads) {
        self.acked.insert(label.to_owned(), Acked { tid, by });
        self.saw(tid, by);
    }

    /// Note that a client saw the server and the term of `by` acknowledge a
    /// commit with `tid`.
    pub(super) fn saw(&mut self, tid: u64, by: Leads) {
        self.leads(by);
        if self.counts(by) {
            let newest = self.newest.entry(by.1).or_default();
            *newest = tid.max(*newest);
        }
    }

    /// Note that a client saw the serial `serial` of `oid` on the server of
    /// `by`.
    pub(super) fn reads(&mut self, oid: u64, serial: u64, by: Leads) {
        if self.counts(by) {
            let serials = self.serials.entry(oid).or_default();
            let newest = serials.entry(by.1).or_default();
            *newest = serial.max(*newest);
        }
    }

    /// Return the newest tid of `newest`, which has one for each term, that
    /// the server of `by` must hold.
    ///
    /// A person promotes a server only after the other one stopped, so each
    /// term counts. With an election, a leader that lost its lead can serve
    /// clients until it closes them. It lacks the commits of a later term. But
    /// each server holds what a client saw in the terms before its own.
    pub(super) fn floor(&self, newest: &BTreeMap<u64, u64>, by: Leads) -> u64 {
        let last = if self.elects { by.1 } else { u64::MAX };
        newest
            .range(..=last)
            .map(|(_, &tid)| tid)
            .max()
            .unwrap_or(0)
    }

    /// Return the newest serial of `oid` that the server of `by` must hold.
    pub(super) fn known(&self, oid: u64, by: Leads) -> u64 {
        let serials = self.serials.get(&oid);
        serials.map_or(0, |serials| self.floor(serials, by))
    }

    /// Note that the server of `by` leads in its term. A term has one
    /// server.
    pub(super) fn leads(&mut self, by: Leads) {
        let (node, term) = by;
        let first = *self.terms.entry(term).or_insert(node);
        if first != node {
            self.faults.push(format!(
                "{} and {} both lead in the term {term}",
                name(first),
                name(node)
            ));
        }
    }

    /// Note that a person gave up the commits that the server `node`
    /// acknowledged alone, before the other server led in `term`. What the
    /// clients saw before counts no more.
    pub(super) fn give_up(&mut self, node: usize, term: u64) {
        self.given_up.push((node, term));
        self.newest.clear();
        self.serials.clear();
        self.values.clear();
    }

    /// Return the number of times that a person gave up commits.
    pub(super) fn times(&self) -> usize {
        self.given_up.len()
    }

    /// Tell if what the server of `by` gives in its term is not older than
    /// the last commits that a person gave up. The server whose commits went
    /// can have led in the same term.
    pub(super) fn counts(&self, by: Leads) -> bool {
        let last = self.given_up.last();
        last.is_none_or(|(of, term)| by.1 > *term || (by.1 == *term && by.0 != *of))
    }

    /// Note the directory of a server that a person moved away. It holds
    /// the transactions `rows`.
    pub(super) fn keeps(&mut self, rows: &History) {
        self.kept
            .extend(rows.iter().map(|(_, label)| label.clone()));
    }

    /// Tell if a person gave up the commit `acked`.
    fn is_given_up(&self, acked: &Acked) -> bool {
        let (node, term) = acked.by;
        let mut given_up = self.given_up.iter();
        given_up.any(|(of, before)| *of == node && term <= *before)
    }

    /// Note the position `position` that the leader of `term` gave to a
    /// subscribe of the consumer at `now`. Return the position before it.
    ///
    /// The first subscribe needs no confirmation of the standby (ADR 0075,
    /// section 3). So the leader of another term does not know the consumer
    /// when it led before that subscribe, or less than
    /// `DEFAULT_REPLICATION_TIMEOUT` after it. The consumer then starts again
    /// there. A standby that is away for longer does not lead, and a consumer
    /// that got a message is known.
    pub(super) fn subscribes(&mut self, position: u64, term: u64, now: Duration) -> u64 {
        let this = Subscribed {
            position,
            term,
            at: now,
        };
        let first = *self.subscribed.get_or_insert(this);
        let missed = term != first.term
            && position > first.position
            && self.led.get(&term).copied().unwrap_or(now) < first.at + DEFAULT_REPLICATION_TIMEOUT
            && self.messages.range(first.position + 1..).next().is_none();
        if missed {
            self.subscribed = Some(this);
        }
        std::mem::replace(&mut self.position, position)
    }

    /// Note the value `value` that the sequence of the server of `by` gave.
    pub(super) fn value(&mut self, value: u64, by: Leads) {
        if self.counts(by) && !self.values.insert(value) {
            self.faults
                .push(format!("the sequence gave the value {value} twice"));
        }
    }

    /// Check `history`, the transactions of the leader at the end of the
    /// run, against what the clients saw. Return each fault.
    pub(super) fn check(&self, history: &History) -> Vec<String> {
        let mut faults = Vec::new();
        let tids: BTreeMap<&str, u64> = history.iter().map(|(tid, l)| (l.as_str(), *tid)).collect();
        for (label, acked) in &self.acked {
            let (node, term) = acked.by;
            let lost = match tids.get(label.as_str()) {
                Some(held) if *held == acked.tid => continue,
                Some(held) => format!("has the tid {held:x}, not {:x}", acked.tid),
                None if !self.is_given_up(acked) => "is lost".to_owned(),
                None if self.kept.contains(label) => continue,
                None => "is lost: a person gave it up, and no directory keeps it".to_owned(),
            };
            faults.push(format!(
                "the commit {label}, which {} acknowledged in the term {term}, {lost}",
                name(node)
            ));
        }
        for (tid, label) in history {
            if !self.acked.contains_key(label) && !self.unknown.contains(label) {
                faults.push(format!("the store holds {label} at {tid:x}, which failed"));
            }
        }
        if let Some(Subscribed { position: from, .. }) = self.subscribed {
            for (tid, label) in history {
                let sent = self.written.get(label).and_then(|w| w.message.as_ref());
                let passed = *tid > from && *tid <= self.position;
                if passed && sent.is_some() && self.messages.get(tid) != sent {
                    faults.push(format!("the consumer did not get the message of {label}"));
                }
            }
        }
        faults
    }

    /// Check `snapshot` against `history`. Return each fault.
    pub(super) fn check_snapshot(&self, snapshot: &Snapshot, history: &History) -> Vec<String> {
        let name = &snapshot.name;
        let mut faults = Vec::new();
        let rows = snapshot.rows.iter().zip(history);
        let at = rows.take_while(|(a, b)| a == b).count();
        let (tail, next) = (&snapshot.rows[at..], history.get(at));
        let breaks = if tail.is_empty() {
            next.is_some_and(|(tid, _)| *tid <= snapshot.last)
        } else {
            snapshot.follows || tail.iter().any(|(_, label)| self.stays(label, history))
        };
        if breaks {
            faults.push(format!(
                "{name}: the {} transactions up to {:x} are no prefix of the {} of the leader: \
                 at {at}, {:x?} and not {next:x?}",
                snapshot.rows.len(),
                snapshot.last,
                history.len(),
                tail.first()
            ));
            return faults;
        }
        if snapshot.acked > snapshot.last {
            faults.push(format!(
                "{name}: the last tid is {:x}, and a client saw the commit {:x} acknowledged",
                snapshot.last, snapshot.acked
            ));
        }
        if let Some(content) = &snapshot.content {
            let differences = self.expected(&snapshot.rows).differences(content);
            faults.extend(
                differences
                    .into_iter()
                    .map(|text| format!("{name}: {text}")),
            );
        }
        faults
    }

    /// Tell if no store may hold the commit `label` after its last common
    /// commit with `history`: the history holds it, or a client saw it and
    /// no person gave it up.
    fn stays(&self, label: &str, history: &History) -> bool {
        let acked = self.acked.get(label);
        acked.is_some_and(|acked| !self.is_given_up(acked))
            || history.iter().any(|(_, held)| held == label)
    }

    /// Return what the transactions of `history` leave in a store.
    fn expected(&self, history: &[(u64, String)]) -> Content {
        let mut content = Content::default();
        for (tid, label) in history {
            let Some(writes) = self.written.get(label) else {
                continue;
            };
            for (oid, data) in &writes.records {
                content.records.insert(*oid, (*tid, data.clone()));
            }
            for (oid, bytes) in &writes.blobs {
                content.blobs.insert(*oid, (*tid, bytes.clone()));
            }
            for (key, value) in &writes.durable {
                match value {
                    Some(value) => content.durable.insert(key.clone(), value.clone()),
                    None => content.durable.remove(key),
                };
            }
            for (key, value) in &writes.ephemeral {
                content.ephemeral.insert(key.clone(), value.clone());
            }
            if let Some(message) = &writes.message {
                content.messages.insert(*tid, message.clone());
            }
            if let Some(value) = writes.value {
                content.sequence = content.sequence.max(value + 1);
            }
        }
        content
    }
}

/// What the workload leaves in a store.
#[derive(Clone, Debug, Default)]
struct Content {
    /// The tid and the pickle of the last record of each oid.
    records: BTreeMap<u64, (u64, Vec<u8>)>,
    blobs: BTreeMap<u64, (u64, Vec<u8>)>,
    durable: BTreeMap<Vec<u8>, Vec<u8>>,
    ephemeral: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The messages after the position of the consumer, by their tids.
    messages: BTreeMap<u64, Vec<u8>>,
    /// The position of the consumer, when the store has it.
    position: Option<u64>,
    /// The first value that the sequence did not reserve.
    sequence: u64,
}

impl Content {
    /// Return what `store` holds.
    fn read(store: &Store) -> Result<Self, ZoeError> {
        let mut content = Self::default();
        for oid in (1..=OIDS).chain([LARGE]).chain(BLOBS) {
            let (data, tid) = match store.load(Oid(oid)) {
                Ok(loaded) => loaded,
                Err(ZoeError::NotFound { .. }) => continue,
                Err(error) => return Err(error),
            };
            if BLOBS.contains(&oid) {
                // A blob that does not read is an empty one, which differs
                // from each blob of the workload.
                let bytes = read_blob(store, Oid(oid), tid).unwrap_or_default();
                content.blobs.insert(oid, (tid.0, bytes));
            } else {
                content.records.insert(oid, (tid.0, data.to_vec()));
            }
        }
        let keys = |flavour, name| store.kv_scan(flavour, name, None, None, usize::MAX);
        content.durable = keys(Flavour::Durable, DURABLE)?.into_iter().collect();
        content.ephemeral = keys(Flavour::Ephemeral, EPHEMERAL)?.into_iter().collect();
        content.sequence = store.sequence_end(SEQUENCE)?.unwrap_or(0);
        let consumers = store.outbox_consumers()?;
        if let Some(consumer) = consumers.iter().find(|consumer| consumer.name == CONSUMER) {
            content.position = Some(consumer.position.0);
            let unread = store.outbox_read(TOPIC, CONSUMER, None, usize::MAX)?;
            content.messages = unread.into_iter().map(|m| (m.tid.0, m.payload)).collect();
        }
        Ok(content)
    }

    /// Return each way in which `held`, the content of a store, is not
    /// this content.
    fn differences(mut self, held: &Content) -> Vec<String> {
        let mut found = Vec::new();
        differ("the record", &self.records, &held.records, &mut found);
        differ("the blob", &self.blobs, &held.blobs, &mut found);
        differ("the durable key", &self.durable, &held.durable, &mut found);
        // A key can be expired.
        self.ephemeral
            .retain(|key, _| held.ephemeral.contains_key(key));
        differ("the key", &self.ephemeral, &held.ephemeral, &mut found);
        if let Some(position) = held.position {
            self.messages.retain(|tid, _| *tid > position);
            differ("the message", &self.messages, &held.messages, &mut found);
        }
        if held.sequence < self.sequence {
            found.push(format!(
                "the sequence ends at {}, and a transaction used {}",
                held.sequence,
                self.sequence - 1
            ));
        }
        found
    }
}

/// Add to `found` each key that `expected` and `held` do not hold alike.
fn differ<K: Ord + std::fmt::Debug, V: PartialEq>(
    what: &str,
    expected: &BTreeMap<K, V>,
    held: &BTreeMap<K, V>,
    found: &mut Vec<String>,
) {
    let keys: BTreeSet<&K> = expected.keys().chain(held.keys()).collect();
    for key in keys {
        let how = match (expected.get(key), held.get(key)) {
            (Some(a), Some(b)) if a == b => continue,
            (Some(_), Some(_)) => "is another one",
            (Some(_), None) => "is missing",
            (None, _) => "should not be there",
        };
        found.push(format!("{what} {key:x?} {how}"));
    }
}

/// What a store holds at a moment of a run.
pub(super) struct Snapshot {
    /// The server and the moment, for a fault.
    name: String,
    last: u64,
    pub(super) rows: History,
    /// What the store holds. A store that is not whole has none.
    content: Option<Content>,
    /// The store is the one of a standby.
    follows: bool,
    /// The store has the row `solo`: it can hold commits that clients saw
    /// and that no standby confirmed.
    pub(super) alone: bool,
    /// The newest commit that a client saw the leader acknowledge, or 0.
    acked: u64,
}

impl Snapshot {
    /// Read `store`. `acked` is the newest tid that the store must hold, or
    /// 0.
    pub(super) fn read(name: String, store: &Store, acked: u64) -> Result<Self, ZoeError> {
        let mut rows = History::new();
        for transaction in store.iterator(None, None)? {
            let transaction = transaction?;
            let label = String::from_utf8_lossy(&transaction.description).into_owned();
            // The transactions before the clients and those of a linker have
            // no label.
            if !label.is_empty() {
                rows.push((transaction.tid.0, label));
            }
        }
        let standby = store.standby();
        let whole = standby != Some(Standby::Copying);
        Ok(Self {
            name,
            last: store.last_transaction().0,
            rows,
            content: whole.then(|| Content::read(store)).transpose()?,
            follows: standby.is_some(),
            alone: store.solo().is_some(),
            acked,
        })
    }
}

/// Return each row that `leader` and `standby` do not hold alike. A message
/// that each consumer passed counts for nothing: each server removes it in
/// a sweep of its own. `disks` hold the files of the two stores.
pub(super) fn compare(leader: &Store, standby: &Store) -> Result<Vec<String>, ZoeError> {
    use zoe_core::testing::{contents, differences, message_key};
    for store in [leader, standby] {
        while store
            .sweep(zoe_core::SWEEP_LIMIT)?
            .full(zoe_core::SWEEP_LIMIT)
        {}
    }
    let consumers = leader.outbox_consumers()?;
    let passed = consumers.iter().map(|consumer| consumer.position).min();
    // The key of a message sorts by its tid after its topic.
    let passed = passed.unwrap_or(Tid(u64::MAX));
    let read = message_key(TOPIC, Tid::ZERO, 0)..=message_key(TOPIC, passed, u32::MAX);
    let mut found = differences(&contents(leader)?, &contents(standby)?);
    found.retain(|row| row.of != "outbox" || !read.contains(&row.key));
    Ok(found.iter().map(|row| format!("{row:?}")).collect())
}

/// Return each object that `store` does not hold and that its root reaches,
/// with the object that names it. The root of the run names oids that no
/// transaction wrote, so an object that only the root names can be missing.
pub(super) fn lacks(store: &Store) -> Result<Vec<String>, ZoeError> {
    const ROOT: u64 = 0;
    let mut found = Vec::new();
    let mut known = BTreeSet::from([ROOT]);
    let mut next = vec![(ROOT, ROOT)];
    while let Some((oid, by)) = next.pop() {
        let data = match store.load(Oid(oid)) {
            Ok((data, _)) => data,
            Err(ZoeError::NotFound { .. }) if by == ROOT && oid != ROOT => continue,
            Err(ZoeError::NotFound { .. }) => {
                found.push(format!("the object {oid}, which {by} names"));
                continue;
            }
            Err(error) => return Err(error),
        };
        for named in client::named(&data) {
            if known.insert(named) {
                next.push((named, oid));
            }
        }
    }
    Ok(found)
}

/// Return the findings on `store`, whose files are on `disk`. The root of
/// the run names oids that no transaction wrote, so its references do not
/// count.
pub(super) fn findings(store: &Store, disk: &MemVfs) -> Vec<String> {
    super::super::findings(store, disk, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two commits of the oid 1, and what a client saw of them.
    fn seen() -> (Seen, History) {
        let mut seen = Seen::default();
        for (label, tid, value) in [("a", 10, 1), ("b", 20, 2)] {
            let writes = Writes {
                records: vec![(1, label.into())],
                value: Some(value),
                message: Some(label.into()),
                ..Writes::default()
            };
            seen.written.insert(label.to_owned(), writes);
            seen.acknowledge(label, tid, (0, 1));
        }
        (seen, vec![(10, "a".to_owned()), (20, "b".to_owned())])
    }

    fn snapshot(rows: &[(u64, &str)], record: (u64, &str), sequence: u64) -> Snapshot {
        Snapshot {
            name: "n1".to_owned(),
            last: rows.last().map_or(0, |row| row.0),
            rows: rows.iter().map(|(t, l)| (*t, (*l).to_owned())).collect(),
            content: Some(Content {
                records: BTreeMap::from([(1, (record.0, record.1.into()))]),
                sequence,
                ..Content::default()
            }),
            follows: true,
            alone: false,
            acked: 0,
        }
    }

    #[test]
    fn a_prefix_with_its_content_has_no_fault() {
        let (seen, history) = seen();
        assert_eq!(seen.check(&history), Vec::<String>::new());
        for whole in [
            snapshot(&[(10, "a")], (10, "a"), 2),
            snapshot(&[(10, "a"), (20, "b")], (20, "b"), 100),
        ] {
            assert_eq!(seen.check_snapshot(&whole, &history), Vec::<String>::new());
        }
    }

    #[test]
    fn each_break_is_a_fault() {
        let (seen, history) = seen();
        let mut late = snapshot(&[(10, "a")], (10, "a"), 100);
        late.acked = 20;
        for broken in [
            // A transaction is missing, or comes from nowhere.
            snapshot(&[(20, "b")], (20, "b"), 100),
            snapshot(&[(10, "a"), (15, "c")], (10, "a"), 100),
            // The content is older or newer than the last tid.
            snapshot(&[(10, "a"), (20, "b")], (10, "a"), 100),
            snapshot(&[(10, "a")], (20, "b"), 100),
            // The sequence can give a value again.
            snapshot(&[(10, "a"), (20, "b")], (20, "b"), 2),
            late,
        ] {
            assert_eq!(seen.check_snapshot(&broken, &history).len(), 1);
        }
    }

    #[test]
    fn a_lost_commit_and_a_lost_message_are_faults() {
        let (mut seen, mut history) = seen();
        seen.subscribes(10, 1, Duration::ZERO);
        seen.position = 20;
        assert_eq!(seen.check(&history).len(), 1);
        seen.messages.insert(20, b"b".to_vec());
        assert_eq!(seen.check(&history), Vec::<String>::new());
        history.pop();
        assert_eq!(seen.check(&history).len(), 1);
        seen.acked.remove("a");
        assert_eq!(seen.check(&history).len(), 2);
        seen.value(7, (0, 1));
        seen.value(7, (0, 1));
        assert_eq!(seen.faults.len(), 1);
    }

    #[test]
    fn a_word_gives_up_the_commits_of_a_server_in_the_term_of_both() {
        let (mut seen, mut history) = seen();
        let by = seen.acked["b"].by;
        seen.give_up(by.0, by.1);
        history.pop();
        let lost = "a person gave it up, and no directory keeps it";
        assert!(seen.check(&history)[0].contains(lost));
        assert!(!seen.counts(by));
        assert!(seen.counts((1 - by.0, by.1)));
        // The commits of the other server in that term count.
        seen.given_up = vec![(1 - by.0, by.1)];
        assert!(!seen.check(&history)[0].contains(lost));
    }

    #[test]
    fn a_consumer_starts_again_only_on_a_leader_that_missed_its_subscribe() {
        let second = Duration::from_secs(1);
        // The second term starts at `led`. The consumer subscribed at 10 in
        // the first one after 20 seconds, got `message`, and is at 30 in the
        // term `term`.
        let from = |led: u32, message: Option<u64>, term: u64| {
            let mut seen = Seen::default();
            seen.led.extend([(1, second), (2, led * second)]);
            assert_eq!(seen.subscribes(10, 1, 20 * second), 0);
            seen.messages.extend(message.map(|tid| (tid, Vec::new())));
            assert_eq!(seen.subscribes(30, term, 40 * second), 10);
            seen.subscribed.unwrap().position
        };
        // The first leader was replaced before, or soon after.
        assert_eq!(from(10, None, 2), 30);
        assert_eq!(from(24, None, 2), 30);
        // Its standby had the time to get the consumer.
        assert_eq!(from(25, None, 2), 10);
        // The consumer got a message.
        assert_eq!(from(10, Some(20), 2), 10);
        // The same leader knows it.
        assert_eq!(from(10, None, 1), 10);
    }

    #[test]
    fn a_leader_can_hold_a_tail_that_no_client_saw() {
        let (mut seen, mut history) = seen();
        history.pop();
        let mut leader = snapshot(&[(10, "a"), (20, "b")], (20, "b"), 100);
        leader.follows = false;
        // A client saw the commit.
        assert_eq!(seen.check_snapshot(&leader, &history).len(), 1);
        seen.acked.remove("b");
        assert_eq!(seen.check_snapshot(&leader, &history), Vec::<String>::new());
        // A standby has no tail.
        leader.follows = true;
        assert_eq!(seen.check_snapshot(&leader, &history).len(), 1);
    }

    #[test]
    fn a_commit_that_a_person_gave_up_is_in_a_directory() {
        let (mut seen, mut history) = seen();
        history.pop();
        assert_eq!(seen.check(&history).len(), 1);
        // The other server, or a term from the promotion on, excuses nothing.
        seen.give_up(1, 2);
        seen.give_up(0, 1);
        assert_eq!(seen.check(&history).len(), 1);
        seen.give_up(0, 2);
        assert_eq!(seen.check(&history).len(), 1);
        seen.keeps(&vec![(10, "a".to_owned()), (20, "b".to_owned())]);
        assert_eq!(seen.check(&history), Vec::<String>::new());
        let newest = |seen: &Seen| seen.floor(&seen.newest, (1, 2));
        assert_eq!(newest(&seen), 0);
        // A late reply of the old leader does not count.
        seen.acknowledge("c", 30, (0, 1));
        assert_eq!(newest(&seen), 0);
        seen.acknowledge("d", 15, (1, 2));
        assert_eq!(newest(&seen), 15);
    }

    #[test]
    fn a_server_holds_what_a_client_saw_up_to_its_term() {
        let (mut seen, _) = seen();
        seen.acknowledge("c", 30, (1, 2));
        seen.reads(1, 20, (0, 1));
        seen.reads(1, 30, (1, 2));
        let held = |seen: &Seen, by| (seen.floor(&seen.newest, by), seen.known(1, by));
        // Without an election, no server serves clients after another one.
        assert_eq!(held(&seen, (0, 1)), (30, 30));
        seen.elects = true;
        assert_eq!(held(&seen, (0, 1)), (20, 20));
        assert_eq!(held(&seen, (1, 2)), (30, 30));
        assert_eq!(held(&seen, (0, 3)), (30, 30));
        assert_eq!(seen.known(2, (0, 3)), 0);
    }

    #[test]
    fn a_store_lacks_an_object_that_its_root_reaches() {
        let options = zoe_core::Options::default();
        let store = Store::open_full(MemVfs::new(), zoe_core::SystemClock, options).unwrap();
        let commit = |records: &[(u64, Vec<u8>)]| {
            let mut txn = store.tpc_begin(b"", b"", b"").unwrap();
            for (oid, data) in records {
                txn.store(Oid(*oid), Tid::ZERO, data).unwrap();
            }
            txn.vote().unwrap();
            txn.finish().unwrap();
        };
        // No transaction writes the object 3, which only the root names.
        let names = |oids: &[u64]| client::names(oids.iter().copied());
        commit(&[(0, names(&[1, 2, 3])), (1, names(&[])), (2, names(&[4]))]);
        assert_eq!(lacks(&store).unwrap(), ["the object 4, which 2 names"]);
        commit(&[(4, names(&[2]))]);
        assert_eq!(lacks(&store).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn two_servers_in_one_term_are_a_fault() {
        let (mut seen, _) = seen();
        seen.leads((1, 2));
        seen.leads((1, 2));
        assert_eq!(seen.faults.len(), 0);
        seen.acknowledge("c", 30, (0, 2));
        assert_eq!(seen.faults.len(), 1);
    }
}
