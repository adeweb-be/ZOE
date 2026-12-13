//! The answer cache: answers that agents wrote, each with the tid at which
//! its citations held, kept in memory for the principals with the same
//! tokens. A prototype.
//!
//! An entry is found by the embedding of its question: the nearest entry of
//! the same principal whose cosine passes the threshold. The prototype
//! embeds with a stub: a hash of the words into a unit vector.
//!
//! The cache holds no rule of truth. A hit gives an entry only after the
//! caller checks each citation at the last published tid. The feed only
//! drops the entries that cite an oid of a commit, so that dead entries do
//! not fill the bound.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use serde_json::{Value, json};
use zoe_core::{Oid, Tid};
use zoe_loupe::{oid_repr, tid_repr};

use crate::content::Principal;

/// The components of the stub embedding.
const DIMENSION: usize = 256;

/// The lowest cosine of a hit.
pub const THRESHOLD: f32 = 0.9;

/// The most bytes of the entries of a cache.
pub const BOUND: usize = 64 * 1024 * 1024;

/// A citation of an answer: a row and its path, the object and its serial,
/// and a passage of its live text.
#[derive(Clone, Debug)]
pub(crate) struct Cited {
    pub(crate) path: String,
    pub(crate) uid: String,
    pub(crate) oid: Oid,
    pub(crate) serial: Tid,
    pub(crate) rid: i32,
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) text: String,
}

impl Cited {
    /// The JSON of the citation.
    pub(crate) fn json(&self) -> Value {
        json!({
            "path": self.path, "uid": self.uid, "oid": oid_repr(self.oid),
            "serial": tid_repr(self.serial), "rid": self.rid, "start": self.start,
            "end": self.end, "passage": self.text,
        })
    }

    fn bytes(&self) -> usize {
        self.path.len() + self.uid.len() + self.text.len() + 48
    }
}

/// An entry that a lookup found.
pub(crate) struct Found {
    pub(crate) id: u64,
    pub(crate) question: String,
    pub(crate) answer: String,
    pub(crate) tid: Tid,
    pub(crate) similarity: f32,
    pub(crate) citations: Vec<Cited>,
}

struct Entry {
    principal: Principal,
    vector: Vec<f32>,
    question: String,
    answer: String,
    tid: Tid,
    citations: Vec<Cited>,
    bytes: usize,
    used: u64,
}

#[derive(Default)]
struct Inner {
    entries: HashMap<u64, Entry>,
    by_oid: HashMap<Oid, HashSet<u64>>,
    next: u64,
    clock: u64,
    bytes: usize,
}

impl Inner {
    fn remove(&mut self, id: u64) -> bool {
        let Some(entry) = self.entries.remove(&id) else {
            return false;
        };
        self.bytes -= entry.bytes;
        for cited in &entry.citations {
            if let Some(ids) = self.by_oid.get_mut(&cited.oid) {
                ids.remove(&id);
                if ids.is_empty() {
                    self.by_oid.remove(&cited.oid);
                }
            }
        }
        true
    }
}

/// The counts of a cache.
#[derive(Default)]
pub struct Counts {
    hits: AtomicU64,
    misses: AtomicU64,
    stale: AtomicU64,
    stored: AtomicU64,
    refused: AtomicU64,
    dropped: AtomicU64,
}

impl Counts {
    pub(crate) fn hit(&self) {
        self.hits.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn miss(&self) {
        self.misses.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn stale(&self) {
        self.stale.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn refused(&self) {
        self.refused.fetch_add(1, Ordering::Relaxed);
    }

    /// Return the hits, the misses, the stale entries, the stored answers,
    /// the refused stores and the entries that the feed dropped.
    pub fn snapshot(&self) -> [u64; 6] {
        [
            &self.hits,
            &self.misses,
            &self.stale,
            &self.stored,
            &self.refused,
            &self.dropped,
        ]
        .map(|c| c.load(Ordering::Relaxed))
    }
}

/// The answer cache of one storage.
pub struct Answers {
    inner: Mutex<Inner>,
    bound: usize,
    /// The counts of the cache.
    pub counts: Counts,
}

impl Default for Answers {
    fn default() -> Self {
        Self::new(BOUND)
    }
}

impl Answers {
    /// An empty cache of at most `bound` bytes.
    pub fn new(bound: usize) -> Self {
        Self {
            inner: Mutex::default(),
            bound,
            counts: Counts::default(),
        }
    }

    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Return the nearest entry of `principal` to `question` whose cosine
    /// passes the threshold.
    pub(crate) fn lookup(&self, principal: &Principal, question: &str) -> Option<Found> {
        let vector = embed(question);
        let mut inner = self.inner();
        let (id, similarity) = nearest(&inner, principal, &vector)?;
        inner.clock += 1;
        let clock = inner.clock;
        let entry = inner.entries.get_mut(&id)?;
        entry.used = clock;
        Some(Found {
            id,
            question: entry.question.clone(),
            answer: entry.answer.clone(),
            tid: entry.tid,
            similarity,
            citations: entry.citations.clone(),
        })
    }

    /// Keep `answer` to `question` for `principal`, with its citations that
    /// held at `tid`. It replaces the nearest entry above the threshold.
    /// Drop the entries used least recently past the bound.
    pub(crate) fn store(
        &self,
        principal: &Principal,
        question: &str,
        answer: String,
        tid: Tid,
        citations: Vec<Cited>,
    ) {
        let vector = embed(question);
        let bytes = question.len()
            + answer.len()
            + vector.len() * 4
            + citations.iter().map(Cited::bytes).sum::<usize>()
            + 128;
        let mut inner = self.inner();
        if let Some((old, _)) = nearest(&inner, principal, &vector) {
            inner.remove(old);
        }
        inner.next += 1;
        inner.clock += 1;
        let (id, used) = (inner.next, inner.clock);
        for cited in &citations {
            inner.by_oid.entry(cited.oid).or_default().insert(id);
        }
        inner.bytes += bytes;
        inner.entries.insert(
            id,
            Entry {
                principal: principal.clone(),
                vector,
                question: question.to_owned(),
                answer,
                tid,
                citations,
                bytes,
                used,
            },
        );
        while inner.bytes > self.bound {
            let Some(oldest) = inner
                .entries
                .iter()
                .min_by_key(|(_, e)| e.used)
                .map(|(k, _)| *k)
            else {
                break;
            };
            inner.remove(oldest);
        }
        self.counts.stored.fetch_add(1, Ordering::Relaxed);
    }

    /// Remove the entry `id`.
    pub(crate) fn remove(&self, id: u64) {
        self.inner().remove(id);
    }

    /// Remove each entry that cites an oid of `oids`. Return their count.
    pub fn drop_oids(&self, oids: &[Oid]) -> usize {
        let mut inner = self.inner();
        let ids: HashSet<u64> = oids
            .iter()
            .filter_map(|oid| inner.by_oid.get(oid))
            .flatten()
            .copied()
            .collect();
        let dropped = ids.into_iter().filter(|id| inner.remove(*id)).count();
        self.counts
            .dropped
            .fetch_add(dropped as u64, Ordering::Relaxed);
        dropped
    }

    /// Remove every entry.
    pub fn clear(&self) {
        let mut inner = self.inner();
        let dropped = inner.entries.len() as u64;
        *inner = Inner::default();
        self.counts.dropped.fetch_add(dropped, Ordering::Relaxed);
    }

    /// The entries and their bytes.
    pub fn size(&self) -> (usize, usize) {
        let inner = self.inner();
        (inner.entries.len(), inner.bytes)
    }
}

/// The id and the cosine of the nearest entry of `principal` to `vector`
/// above the threshold.
fn nearest(inner: &Inner, principal: &Principal, vector: &[f32]) -> Option<(u64, f32)> {
    inner
        .entries
        .iter()
        .filter(|(_, e)| e.principal == *principal)
        .map(|(id, e)| (*id, dot(&e.vector, vector)))
        .filter(|(_, cosine)| *cosine >= THRESHOLD)
        .max_by(|a, b| a.1.total_cmp(&b.1))
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// The stub embedding of `text`: each word in lower case, hashed with
/// FNV-1a into one of `DIMENSION` components, then the unit vector.
fn embed(text: &str) -> Vec<f32> {
    let mut vector = vec![0.0f32; DIMENSION];
    for word in text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
    {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in word.to_lowercase().bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
        }
        vector[(hash % DIMENSION as u64) as usize] += 1.0;
    }
    let norm = dot(&vector, &vector).sqrt();
    if norm > 0.0 {
        vector.iter_mut().for_each(|x| *x /= norm);
    }
    vector
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cited(oid: u64) -> Cited {
        Cited {
            path: "/site/a".into(),
            uid: "u".into(),
            oid: Oid(oid),
            serial: Tid(1),
            rid: 1,
            start: 0,
            end: 1,
            text: "a".into(),
        }
    }

    #[test]
    fn a_hit_needs_the_same_tokens() {
        let answers = Answers::default();
        let anonymous = Principal::anonymous();
        let editor = Principal::parse("Anonymous,Member,user:editor", false).unwrap();
        answers.store(
            &editor,
            "What is the budget?",
            "x".into(),
            Tid(5),
            vec![cited(3)],
        );
        assert!(answers.lookup(&anonymous, "What is the budget?").is_none());
        assert!(answers.lookup(&editor, "what is the budget").is_some());
        let inactive = Principal::parse("Anonymous,Member,user:editor", true).unwrap();
        assert!(answers.lookup(&inactive, "what is the budget").is_none());
    }

    #[test]
    fn the_feed_drops_the_entries_of_an_oid() {
        let answers = Answers::default();
        let p = Principal::anonymous();
        answers.store(&p, "one question", "x".into(), Tid(5), vec![cited(3)]);
        answers.store(&p, "another thing", "y".into(), Tid(5), vec![cited(4)]);
        assert_eq!(answers.drop_oids(&[Oid(3)]), 1);
        assert!(answers.lookup(&p, "one question").is_none());
        assert!(answers.lookup(&p, "another thing").is_some());
    }

    #[test]
    fn the_bound_drops_the_entry_used_least_recently() {
        let answers = Answers::new(4_000);
        let p = Principal::anonymous();
        answers.store(&p, "first", "x".repeat(400), Tid(1), vec![cited(1)]);
        answers.store(&p, "second", "x".repeat(400), Tid(1), vec![cited(2)]);
        assert!(answers.lookup(&p, "first").is_some());
        answers.store(&p, "third", "x".repeat(400), Tid(1), vec![cited(3)]);
        assert!(answers.lookup(&p, "second").is_none());
        assert!(answers.lookup(&p, "first").is_some());
        assert!(answers.size().1 <= 4_000);
    }
}
