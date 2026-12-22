//! The client of the Qdrant of a store and the index of one catalog, text
//! index and model in a collection (ADR 0073, section 5).
//!
//! **The collection** of an index is `<prefix>-<oid>-<hash>`: the prefix of
//! the store, the oid of the catalog as 16 hexadecimal digits, and the
//! xxh3-64 hash of the text index and the model, the name of the file of
//! `builtin`. Its metadata holds the head of the index: the tid, the target
//! of the step that runs, the fingerprint of the policy and of the provider
//! of its vectors, the model and the dimension. The distance is the dot
//! product, the graph has 16 links and 100 candidates at the build, and a
//! search asks for 64 candidates. A collection exists from the first upsert
//! of an index; an index with no text has none.
//!
//! **A point** is one passage. Its id is the key of the rid in the high 32
//! bits and the number of the passage in the low 32 bits. Its payload holds
//! the rid (an integer field with an index), the tid of its delta, the
//! number of the passage and its byte offsets, and the labels of the rid at
//! the target of the step that wrote it: its `portal_type` and its tokens
//! of `allowedRolesAndUsers` (keyword fields with an index), each a list,
//! empty when the host does not give it.
//!
//! **A search** groups the points by rid, and takes one of three ways:
//!
//! - a prefilter of at most 4,096 rids goes to Qdrant as a filter on the
//!   rid (`rids`);
//! - else the hints go to Qdrant as a filter: a point with one of the
//!   tokens, or with no token, and with one of the types, or with no type.
//!   The search asks for 4 times k rids, and checks each against the
//!   prefilter. When fewer than k pass and Qdrant gave a full page, it asks
//!   again with 4 times as many, at most 3 times (`tokens`);
//! - when the third time still comes back short, the prefilter goes to
//!   Qdrant in parts of 4,096 rids, and the hits of the parts merge
//!   (`parts`).
//!
//! A hit outside the prefilter never comes back. A point with no label
//! passes the filter of the hints, so a label that the host does not give
//! costs time, never a hit.
//!
//! **The calls** run on the runtime of the client, and the calling thread
//! waits for their end. A runtime that stopped, and a Qdrant that does not
//! answer, give `IndexError::Unavailable`.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};

use qdrant_client::qdrant::{
    Condition, CreateCollectionBuilder, CreateFieldIndexCollectionBuilder, DeletePointsBuilder,
    Distance, FieldType, Filter, HnswConfigDiffBuilder, PayloadIncludeSelector, PointId,
    PointStruct, PointsIdsList, QueryPointGroupsBuilder, ScrollPointsBuilder, SearchParamsBuilder,
    SetPayloadPointsBuilder, UpdateCollectionBuilder, UpsertPointsBuilder, Value,
    VectorParamsBuilder, group_id, point_id, with_payload_selector::SelectorOptions,
};
use qdrant_client::{Payload, QdrantError};
use tokio::runtime::Handle;
use zoe_vectors::builtin::{Way, file};
use zoe_vectors::index::{
    External, Externals, Head, Hints, Hit, IndexError, IndexId, Labels, LabelsOf, PassageHit,
    Prefilter, Text, VectorIndex, Want, key, order,
};

/// The most rids of a filter on the rid. A larger prefilter goes in parts
/// of this size.
const RIDS: usize = 4_096;

/// The first over-fetch, as a multiple of k, and the growth of each round.
const OVER: usize = 4;

/// The rounds of the over-fetch before the parts.
const ROUNDS: usize = 3;

/// The candidates of a search.
const EF: u64 = 64;

/// The links of the graph.
const LINKS: u64 = 16;

/// The candidates of the build of the graph.
const EF_BUILD: u64 = 100;

/// The points of one upsert.
const POINTS: usize = 1_024;

/// The points of one page of a scroll.
const PAGE: u32 = 10_000;

/// The texts of one upsert of a rebuild.
const TEXTS: usize = 256;

/// The keys of the metadata of a collection.
const TID: &str = "zoe_tid";
const TARGET: &str = "zoe_target";
const FINGERPRINT: &str = "zoe_fingerprint";
const MODEL: &str = "zoe_model";
const DIMENSION: &str = "zoe_dimension";

fn unavailable(e: impl std::fmt::Display) -> IndexError {
    IndexError::Unavailable(format!("qdrant: {e}"))
}

/// The client of the Qdrant of one store: its connection, the runtime of
/// its calls and the prefix of its collections.
#[derive(Clone)]
pub struct Client {
    client: qdrant_client::Qdrant,
    handle: Handle,
    prefix: String,
}

impl Client {
    /// The client of the Qdrant at `url`, with the API key `api_key` when
    /// it is given, for the collections of `prefix`. The calls run on the
    /// runtime of `handle`. It sends nothing before its first call.
    pub fn new(
        url: &str,
        api_key: Option<String>,
        prefix: &str,
        handle: Handle,
    ) -> Result<Client, String> {
        let client = qdrant_client::Qdrant::from_url(url)
            .api_key(api_key)
            .skip_compatibility_check()
            .build()
            .map_err(|e| format!("qdrant-url: {url}: {e}"))?;
        Ok(Client {
            client,
            handle,
            prefix: prefix.to_owned(),
        })
    }

    /// The way to make the index of each catalog, text index and model of
    /// the store, in its collection.
    pub fn externals(&self) -> Externals {
        let client = self.clone();
        Arc::new(move |id, labels| {
            Arc::new(Qdrant::new(client.clone(), id, labels)) as Arc<dyn External>
        })
    }

    /// The name of the collection of the index `id`.
    pub fn collection(&self, id: &IndexId) -> String {
        format!(
            "{}-{:016x}-{}",
            self.prefix,
            id.catalog,
            file::name(&id.index, &id.model)
        )
    }

    /// Run the call that `make` gives on the runtime of the client, and
    /// wait for its end. The calling thread is not a worker of that
    /// runtime: the thread of the holder, or a thread of its blocking pool.
    fn run<T, F>(&self, make: impl FnOnce(qdrant_client::Qdrant) -> F) -> Result<T, IndexError>
    where
        F: Future<Output = Result<T, QdrantError>> + Send + 'static,
        T: Send + 'static,
    {
        let call = make(self.client.clone());
        let (sender, receiver) = mpsc::sync_channel(1);
        // A runtime that stopped drops the task, and so the sender.
        self.handle.spawn(async move {
            let _ = sender.send(call.await);
        });
        receiver
            .recv()
            .map_err(|_| unavailable("the runtime of the client stopped"))?
            .map_err(unavailable)
    }
}

/// What an index keeps of its collection.
#[derive(Debug, Default)]
struct State {
    /// The tid and the fingerprint of the index.
    head: Option<(u64, u64)>,
    /// The dimension of the vectors, while the collection exists.
    dimension: Option<usize>,
    /// The tid at which the labels of the next upserts are read.
    labels_at: u64,
    /// For each rid: the tid of its delta and the count of its passages.
    held: BTreeMap<i32, (u64, u32)>,
}

/// The index of one catalog, text index and model in its collection.
pub struct Qdrant {
    client: Client,
    collection: String,
    catalog: u64,
    model: String,
    labels: LabelsOf,
    state: Mutex<State>,
}

/// The id of the point of the passage `n` of `rid`.
fn point(rid: i32, n: u32) -> u64 {
    (u64::from(key(rid)) << 32) | u64::from(n)
}

/// The integer of the payload `payload` at `field`.
fn int(payload: &HashMap<String, Value>, field: &str) -> Option<i64> {
    payload.get(field).and_then(Value::as_integer)
}

/// A filter on the rids of `rids`.
fn rid_filter(rids: impl Iterator<Item = i32>) -> Filter {
    let rids: Vec<i64> = rids.map(i64::from).collect();
    Filter::must([Condition::matches("rid", rids)])
}

/// The filter of the hints: a point with one of the tokens or with no
/// token, and with one of the types or with no type. `None` with no hint.
fn hints_filter(hints: &Hints<'_>) -> Option<Filter> {
    let mut must = Vec::new();
    for (field, values) in [("tokens", hints.tokens), ("portal_type", hints.types)] {
        if let Some(values) = values {
            must.push(Condition::from(Filter::should([
                Condition::matches(field, values.to_vec()),
                Condition::is_empty(field),
            ])));
        }
    }
    (!must.is_empty()).then(|| Filter::must(must))
}

/// The labels of a rid as the values of its payload: two lists.
fn label_values(labels: &Labels) -> [(&'static str, Value); 2] {
    let list = |values: Option<Vec<String>>| Value::from(values.unwrap_or_default());
    [
        (
            "portal_type",
            list(labels.portal_type.clone().map(|t| vec![t])),
        ),
        ("tokens", list(labels.tokens.clone())),
    ]
}

impl Qdrant {
    /// The index `id` in its collection of `client`, with the labels of
    /// its rows from `labels`.
    pub fn new(client: Client, id: &IndexId, labels: LabelsOf) -> Qdrant {
        Qdrant {
            collection: client.collection(id),
            client,
            catalog: id.catalog,
            model: id.model.clone(),
            labels,
            state: Mutex::new(State::default()),
        }
    }

    /// The name of the collection.
    pub fn collection(&self) -> &str {
        &self.collection
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Write `values` in the metadata of the collection.
    fn write_metadata(&self, values: &[(&str, String)]) -> Result<(), IndexError> {
        let metadata: HashMap<String, serde_json::Value> = values
            .iter()
            .map(|(k, v)| ((*k).to_owned(), serde_json::Value::from(v.clone())))
            .collect();
        let collection = self.collection.clone();
        self.client.run(move |c| async move {
            c.update_collection(UpdateCollectionBuilder::new(collection).metadata(metadata))
                .await
                .map(|_| ())
        })
    }

    /// Make the collection for vectors of `dimension` components, when it
    /// does not exist.
    fn ensure(&self, dimension: usize) -> Result<(), IndexError> {
        match self.lock().dimension {
            Some(d) if d == dimension => return Ok(()),
            Some(d) => {
                return Err(IndexError::Invalid(format!(
                    "a vector of {dimension} components, not {d}"
                )));
            }
            None => {}
        }
        let collection = self.collection.clone();
        let metadata: HashMap<String, serde_json::Value> = [
            (MODEL.to_owned(), self.model.clone().into()),
            (DIMENSION.to_owned(), dimension.to_string().into()),
        ]
        .into_iter()
        .collect();
        self.client.run(move |c| async move {
            if c.collection_exists(collection.clone()).await? {
                c.delete_collection(collection.clone()).await?;
            }
            c.create_collection(
                CreateCollectionBuilder::new(collection.clone())
                    .vectors_config(VectorParamsBuilder::new(dimension as u64, Distance::Dot))
                    .hnsw_config(
                        HnswConfigDiffBuilder::default()
                            .m(LINKS)
                            .ef_construct(EF_BUILD),
                    )
                    .metadata(metadata),
            )
            .await?;
            for (field, kind) in [
                ("rid", FieldType::Integer),
                ("portal_type", FieldType::Keyword),
                ("tokens", FieldType::Keyword),
            ] {
                c.create_field_index(
                    CreateFieldIndexCollectionBuilder::new(collection.clone(), field, kind)
                        .wait(true),
                )
                .await?;
            }
            Ok(())
        })?;
        self.lock().dimension = Some(dimension);
        Ok(())
    }

    /// Delete the points of `ids`.
    fn delete_points(&self, ids: Vec<PointId>) -> Result<(), IndexError> {
        for part in ids.chunks(POINTS) {
            let collection = self.collection.clone();
            let ids = PointsIdsList { ids: part.to_vec() };
            self.client.run(move |c| async move {
                c.delete_points(DeletePointsBuilder::new(collection).points(ids).wait(true))
                    .await
                    .map(|_| ())
            })?;
        }
        Ok(())
    }

    /// The best `limit` rids for `vector` inside `filter`, each with at
    /// most `passages` passages.
    fn groups(
        &self,
        vector: &[f32],
        limit: usize,
        passages: usize,
        filter: Option<Filter>,
    ) -> Result<Vec<Hit>, IndexError> {
        let mut request = QueryPointGroupsBuilder::new(self.collection.clone(), "rid")
            .query(vector.to_vec())
            .limit(limit as u64)
            .group_size(passages.max(1) as u64)
            .with_payload(vec!["tid", "n", "start", "end"])
            .params(SearchParamsBuilder::default().hnsw_ef(EF));
        if let Some(filter) = filter {
            request = request.filter(filter);
        }
        let groups = self
            .client
            .run(move |c| async move { c.query_groups(request).await })?
            .result
            .map(|r| r.groups)
            .unwrap_or_default();
        let mut hits = Vec::with_capacity(groups.len());
        for group in groups {
            let rid = match group.id.and_then(|id| id.kind) {
                Some(group_id::Kind::IntegerValue(rid)) => rid as i32,
                Some(group_id::Kind::UnsignedValue(rid)) => rid as i32,
                _ => continue,
            };
            let mut tid = 0;
            let mut found = Vec::with_capacity(group.hits.len());
            for hit in &group.hits {
                tid = int(&hit.payload, "tid").map_or(tid, |t| t as u64);
                let n = match hit.id.as_ref().and_then(|id| id.point_id_options.as_ref()) {
                    Some(point_id::PointIdOptions::Num(id)) => (id & 0xffff_ffff) as u32,
                    _ => int(&hit.payload, "n").unwrap_or(0) as u32,
                };
                found.push(PassageHit {
                    n,
                    start: int(&hit.payload, "start").unwrap_or(0) as u32,
                    end: int(&hit.payload, "end").unwrap_or(0) as u32,
                    score: hit.score,
                });
            }
            found.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.n.cmp(&b.n)));
            let Some(score) = found.first().map(|p| p.score) else {
                continue;
            };
            found.truncate(passages);
            hits.push(Hit {
                rid,
                tid,
                score,
                passages: found,
            });
        }
        Ok(hits)
    }
}

impl VectorIndex for Qdrant {
    fn backend(&self) -> &'static str {
        "qdrant"
    }

    fn state(&self) -> Option<(u64, u64)> {
        self.lock().head
    }

    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError> {
        let Some(dimension) = texts.iter().flat_map(|t| &t.vectors).map(Vec::len).next() else {
            let rids: Vec<i32> = texts.iter().map(|t| t.rid).collect();
            return self.delete(&rids);
        };
        if let Some(v) = texts
            .iter()
            .flat_map(|t| &t.vectors)
            .find(|v| v.len() != dimension)
        {
            return Err(IndexError::Invalid(format!(
                "a vector of {} components, not {dimension}",
                v.len()
            )));
        }
        self.ensure(dimension)?;
        let (at, held) = {
            let state = self.lock();
            let held: Vec<Option<u32>> = texts
                .iter()
                .map(|t| state.held.get(&t.rid).map(|h| h.1))
                .collect();
            (state.labels_at, held)
        };
        let mut points = Vec::new();
        let mut stale: Vec<PointId> = Vec::new();
        for (text, held) in texts.iter().zip(held) {
            let count = text.vectors.len() as u32;
            stale.extend((count..held.unwrap_or(0)).map(|n| PointId::from(point(text.rid, n))));
            let labels = (self.labels)(self.catalog, text.rid, at);
            let values = label_values(&labels);
            for ((n, vector), (start, end)) in (0u32..).zip(&text.vectors).zip(&text.spans) {
                let mut payload = Payload::new();
                payload.insert("rid", i64::from(text.rid));
                payload.insert("tid", text.tid as i64);
                payload.insert("n", i64::from(n));
                payload.insert("start", i64::from(*start));
                payload.insert("end", i64::from(*end));
                for (field, value) in &values {
                    payload.insert(*field, value.clone());
                }
                points.push(PointStruct::new(
                    point(text.rid, n),
                    vector.clone(),
                    payload,
                ));
            }
        }
        for part in points.chunks(POINTS) {
            let collection = self.collection.clone();
            let part = part.to_vec();
            self.client.run(move |c| async move {
                c.upsert_points(UpsertPointsBuilder::new(collection, part).wait(true))
                    .await
                    .map(|_| ())
            })?;
        }
        self.delete_points(stale)?;
        let mut state = self.lock();
        for text in texts {
            if text.vectors.is_empty() {
                state.held.remove(&text.rid);
            } else {
                state
                    .held
                    .insert(text.rid, (text.tid, text.vectors.len() as u32));
            }
        }
        Ok(())
    }

    fn delete(&self, rids: &[i32]) -> Result<(), IndexError> {
        let held: Vec<i32> = {
            let state = self.lock();
            rids.iter()
                .copied()
                .filter(|r| state.held.contains_key(r))
                .collect()
        };
        for part in held.chunks(RIDS) {
            let collection = self.collection.clone();
            let filter = rid_filter(part.iter().copied());
            self.client.run(move |c| async move {
                c.delete_points(
                    DeletePointsBuilder::new(collection)
                        .points(filter)
                        .wait(true),
                )
                .await
                .map(|_| ())
            })?;
            let mut state = self.lock();
            for rid in part {
                state.held.remove(rid);
            }
        }
        Ok(())
    }

    fn advance(&self, tid: u64, fingerprint: u64) -> Result<(), IndexError> {
        let dimension = self.lock().dimension;
        if let Some(dimension) = dimension {
            self.write_metadata(&[
                (TID, tid.to_string()),
                (TARGET, tid.to_string()),
                (FINGERPRINT, fingerprint.to_string()),
                (MODEL, self.model.clone()),
                (DIMENSION, dimension.to_string()),
            ])?;
        }
        let mut state = self.lock();
        state.head = Some((tid, fingerprint));
        state.labels_at = state.labels_at.max(tid);
        Ok(())
    }

    fn search(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        hints: &Hints<'_>,
    ) -> Result<Vec<Hit>, IndexError> {
        self.search_way(vector, want, prefilter, hints)
            .map(|(hits, _)| hits)
    }

    fn rebuild(
        &self,
        texts: &mut dyn Iterator<Item = Text>,
        tid: u64,
        fingerprint: u64,
    ) -> Result<(), IndexError> {
        let collection = self.collection.clone();
        self.client.run(move |c| async move {
            if c.collection_exists(collection.clone()).await? {
                c.delete_collection(collection).await?;
            }
            Ok(())
        })?;
        *self.lock() = State {
            labels_at: tid,
            ..State::default()
        };
        let mut batch = Vec::with_capacity(TEXTS);
        for text in texts {
            batch.push(text);
            if batch.len() >= TEXTS {
                self.upsert(&batch)?;
                batch.clear();
            }
        }
        self.upsert(&batch)?;
        self.advance(tid, fingerprint)
    }

    fn len(&self) -> usize {
        self.lock().held.len()
    }
}

impl External for Qdrant {
    fn open(&self) -> Result<Option<Head>, IndexError> {
        *self.lock() = State::default();
        let collection = self.collection.clone();
        let info = self.client.run(move |c| async move {
            if !c.collection_exists(collection.clone()).await? {
                return Ok(None);
            }
            c.collection_info(collection).await.map(|i| i.result)
        })?;
        let Some(info) = info else {
            return Ok(None);
        };
        let metadata = info.config.map(|c| c.metadata).unwrap_or_default();
        let text = |field: &str| metadata.get(field).and_then(Value::as_str).cloned();
        let number = |field: &str| text(field).and_then(|t| t.parse::<u64>().ok());
        let dimension = number(DIMENSION).map(|d| d as usize);
        self.lock().dimension = dimension;
        let (Some(tid), Some(target), Some(fingerprint), Some(model), Some(dimension)) = (
            number(TID),
            number(TARGET),
            number(FINGERPRINT),
            text(MODEL),
            dimension,
        ) else {
            return Ok(None);
        };
        let mut held: BTreeMap<i32, (u64, u32)> = BTreeMap::new();
        let mut offset: Option<PointId> = None;
        loop {
            let mut request = ScrollPointsBuilder::new(self.collection.clone())
                .limit(PAGE)
                .with_payload(SelectorOptions::Include(PayloadIncludeSelector::from(
                    vec!["rid".to_owned(), "tid".to_owned(), "n".to_owned()],
                )))
                .with_vectors(false);
            if let Some(offset) = offset.take() {
                request = request.offset(offset);
            }
            let page = self
                .client
                .run(move |c| async move { c.scroll(request).await })?;
            for found in &page.result {
                let (Some(rid), Some(tid), Some(n)) = (
                    int(&found.payload, "rid"),
                    int(&found.payload, "tid"),
                    int(&found.payload, "n"),
                ) else {
                    continue;
                };
                let entry = held.entry(rid as i32).or_insert((tid as u64, 0));
                entry.0 = tid as u64;
                entry.1 = entry.1.max(n as u32 + 1);
            }
            match page.next_page_offset {
                Some(next) => offset = Some(next),
                None => break,
            }
        }
        let mut state = self.lock();
        state.head = Some((tid, fingerprint));
        state.labels_at = target;
        state.held = held;
        Ok(Some(Head {
            tid,
            target,
            fingerprint,
            model,
            dimension,
        }))
    }

    fn stepping(&self, target: u64) -> Result<(), IndexError> {
        let exists = self.lock().dimension.is_some();
        if exists {
            self.write_metadata(&[(TARGET, target.to_string())])?;
        }
        self.lock().labels_at = target;
        Ok(())
    }

    fn relabel(&self, rids: &[i32]) -> Result<(), IndexError> {
        let (at, held): (u64, Vec<i32>) = {
            let state = self.lock();
            let held = rids
                .iter()
                .copied()
                .filter(|r| state.held.contains_key(r))
                .collect();
            (state.labels_at, held)
        };
        let mut by_labels: HashMap<Labels, Vec<i32>> = HashMap::new();
        for rid in held {
            by_labels
                .entry((self.labels)(self.catalog, rid, at))
                .or_default()
                .push(rid);
        }
        for (labels, rids) in by_labels {
            let payload: HashMap<String, Value> = label_values(&labels)
                .into_iter()
                .map(|(field, value)| (field.to_owned(), value))
                .collect();
            for part in rids.chunks(RIDS) {
                let collection = self.collection.clone();
                let filter = rid_filter(part.iter().copied());
                let payload = payload.clone();
                self.client.run(move |c| async move {
                    c.set_payload(
                        SetPayloadPointsBuilder::new(collection, payload)
                            .points_selector(filter)
                            .wait(true),
                    )
                    .await
                    .map(|_| ())
                })?;
            }
        }
        Ok(())
    }

    fn search_way(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        hints: &Hints<'_>,
    ) -> Result<(Vec<Hit>, Way), IndexError> {
        let dimension = self.lock().dimension;
        if let Some(d) = dimension
            && vector.len() != d
        {
            return Err(IndexError::Invalid(format!(
                "a query of {} components, not {d}",
                vector.len()
            )));
        }
        let small = matches!(prefilter, Prefilter::Rids(keys) if keys.len() as usize <= RIDS);
        let way = if small { Way::Rids } else { Way::Tokens };
        if want.k == 0 || prefilter.is_empty() || dimension.is_none() {
            return Ok((Vec::new(), way));
        }
        let (mut hits, way) = match prefilter {
            Prefilter::Rids(keys) if small => {
                let filter = rid_filter(keys.iter().map(zoe_vectors::index::rid));
                let hits = self.groups(vector, want.k, want.passages, Some(filter))?;
                (hits, Way::Rids)
            }
            _ => {
                let filter = hints_filter(hints);
                let mut limit = want.k.saturating_mul(OVER);
                let mut kept = Vec::new();
                let mut short = true;
                for _ in 0..ROUNDS {
                    let got = self.groups(vector, limit, want.passages, filter.clone())?;
                    let full = got.len() >= limit;
                    kept = got
                        .into_iter()
                        .filter(|h| prefilter.allows(h.rid))
                        .collect();
                    if kept.len() >= want.k || !full {
                        short = false;
                        break;
                    }
                    limit = limit.saturating_mul(OVER);
                }
                match prefilter {
                    Prefilter::Rids(keys) if short => {
                        let keys: Vec<u32> = keys.iter().collect();
                        let mut all = Vec::new();
                        for part in keys.chunks(RIDS) {
                            let filter =
                                rid_filter(part.iter().map(|k| zoe_vectors::index::rid(*k)));
                            all.extend(self.groups(vector, want.k, want.passages, Some(filter))?);
                        }
                        (all, Way::Parts)
                    }
                    _ => (kept, Way::Tokens),
                }
            }
        };
        // The check: a hit outside the prefilter never comes back.
        hits.retain(|h| prefilter.allows(h.rid));
        order(&mut hits);
        hits.truncate(want.k);
        Ok((hits, way))
    }

    fn rids(&self) -> Vec<i32> {
        self.lock().held.keys().copied().collect()
    }

    fn tid_of(&self, rid: i32) -> Option<u64> {
        self.lock().held.get(&rid).map(|h| h.0)
    }
}
