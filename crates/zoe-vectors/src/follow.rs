//! The follower of the vectors: it embeds the live texts of the deltas
//! that the commits after its position changed, and puts their vectors.
//!
//! The follower runs in the process that holds the lock of the store. Its
//! position is a named consumer of the feed, `zoe.vectors/<model>`, a row
//! of `outbox_consumers`. A step goes from the position to a published tid
//! L: it reads the keys of the deltas after the position (`text_changed`),
//! reads the live text of each key at L, cuts it, embeds the passages and
//! puts them under the tid of the live delta. Then it moves its position
//! to L. A text that a later delta replaced before L gets no vector. A put
//! whose delta a pack removed meanwhile fails with `NoDelta`: a miss.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use zoe_core::{Oid, PassageVector, Result, Store, Tid, ZoeError};

use crate::chunk::passages;
use crate::policy::Policy;
use crate::provider::Provider;

/// What one step did.
#[derive(Clone, Debug, Default)]
pub struct Step {
    /// The keys of the deltas that the step read.
    pub keys: u64,
    /// The texts that the step embedded and put.
    pub texts: u64,
    /// The passages that the step put.
    pub passages: u64,
    /// The keys whose live text has vectors already, or has none.
    pub skipped: u64,
    /// The puts that failed with `NoDelta`.
    pub misses: u64,
    /// The time of the provider.
    pub embed: Duration,
    /// The time of the puts.
    pub put: Duration,
    /// The time of the reads of the keys and of the texts.
    pub read: Duration,
    /// The time of each put.
    pub puts: Vec<Duration>,
}

/// The follower of one catalog and one model.
pub struct Follower<'a> {
    store: &'a Store,
    catalog: Oid,
    policy: Policy,
    provider: &'a dyn Provider,
    type_of: &'a (dyn Fn(i32) -> Option<String> + Sync),
    consumer: String,
    position: Tid,
    encoding: u8,
}

impl<'a> Follower<'a> {
    /// Start the follower of `catalog` with `policy` and `provider`. The
    /// first start subscribes its consumer at the tid 0, so its first step
    /// embeds every live text. A later start takes the stored position.
    /// `type_of` gives the `portal_type` of a rid.
    pub fn start(
        store: &'a Store,
        catalog: Oid,
        policy: Policy,
        provider: &'a dyn Provider,
        type_of: &'a (dyn Fn(i32) -> Option<String> + Sync),
    ) -> Result<Self> {
        let consumer = format!("zoe.vectors/{}", provider.model());
        let subscribed = store.feed_subscribe(&consumer, Some(Tid::ZERO))?;
        Ok(Self {
            store,
            catalog,
            policy,
            provider,
            type_of,
            consumer,
            position: subscribed.position,
            encoding: 1,
        })
    }

    /// Put the vectors in `encoding`: 1 float32, 2 float16, 3 int8.
    pub fn with_encoding(mut self, encoding: u8) -> Self {
        self.encoding = encoding;
        self
    }

    /// Return the position of the follower.
    pub fn position(&self) -> Tid {
        self.position
    }

    /// Go from the position to `last`, a published tid.
    pub fn step(&mut self, last: Tid) -> Result<Step> {
        let mut step = Step::default();
        if last <= self.position {
            return Ok(step);
        }
        let read = Instant::now();
        let mut seen = HashSet::new();
        let mut keys = Vec::new();
        self.store
            .text_changed_each(self.position, last, |change| {
                step.keys += 1;
                if let Some(rid) = change.rid
                    && change.catalog == self.catalog
                    && self.policy.takes(&change.index)
                    && seen.insert((change.index.clone(), rid))
                {
                    keys.push((change.index, rid));
                }
                true
            })?;
        step.read += read.elapsed();
        let at = Tid(last.0.saturating_add(1));
        for (index, rid) in keys {
            let read = Instant::now();
            let portal_type = (self.type_of)(rid);
            let Some(chunking) = self.policy.chunking(portal_type.as_deref()) else {
                step.skipped += 1;
                continue;
            };
            let Some((tid, text)) = self.store.text_live(self.catalog, &index, rid, at)? else {
                step.skipped += 1;
                continue;
            };
            let model = self.provider.model();
            if !self
                .store
                .vectors_of(self.catalog, &index, rid, tid, model)?
                .is_empty()
            {
                step.skipped += 1;
                continue;
            }
            step.read += read.elapsed();
            let spans = passages(&text, chunking);
            if spans.is_empty() {
                step.skipped += 1;
                continue;
            }
            let embed = Instant::now();
            let slices: Vec<&str> = spans.iter().map(|s| &text[s.start..s.end]).collect();
            let vectors = self.provider.embed(&slices);
            step.embed += embed.elapsed();
            let put = Instant::now();
            let rows: Vec<PassageVector> = spans
                .iter()
                .zip(vectors)
                .map(|(span, vector)| PassageVector {
                    start: span.start as u32,
                    end: span.end as u32,
                    vector,
                })
                .collect();
            match self.store.vector_put_encoded(
                self.catalog,
                &index,
                rid,
                tid,
                model,
                &rows,
                self.encoding,
            ) {
                Ok(()) => {
                    step.texts += 1;
                    step.passages += rows.len() as u64;
                }
                Err(ZoeError::NoDelta) => step.misses += 1,
                Err(e) => return Err(e),
            }
            step.put += put.elapsed();
            step.puts.push(put.elapsed());
        }
        self.store.feed_acknowledge(&self.consumer, last)?;
        self.position = last;
        Ok(step)
    }
}
