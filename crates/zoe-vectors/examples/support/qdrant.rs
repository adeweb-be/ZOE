//! The backend `qdrant` of the prototype: one collection for each catalog
//! and model, over gRPC.
//!
//! A point is one passage. Its id is the rid in the high 32 bits and the
//! number of the passage in the low 32 bits. Its payload holds the rid, the
//! tid of its text delta, the number, and the tokens of the security of the
//! row for a pre-filter. The metadata of the collection holds the tid of
//! the index.
//!
//! A search groups the passages by rid. The prefilter goes to Qdrant in
//! one of three ways:
//!
//! - the rids themselves, when they are few (`rid_list_max`): Qdrant then
//!   filters before it ranks;
//! - else the tokens of the security clause, when the caller gives them,
//!   then the check of each hit against the prefilter;
//! - else no filter, then the check of each hit.
//!
//! A check that leaves fewer than k rids asks again with four times as many
//! rids, until Qdrant gives fewer than it was asked for. Then no refused
//! rid takes the place of an allowed one. A last round past `rounds` sends
//! the rids of the prefilter in parts of `rid_list_max`.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use qdrant_client::Qdrant;
use qdrant_client::qdrant::{
    Condition, CreateCollectionBuilder, CreateFieldIndexCollectionBuilder, DeletePointsBuilder,
    Distance, FieldType, Filter, HnswConfigDiffBuilder, PointStruct, QueryPointGroupsBuilder,
    SearchParamsBuilder, UpdateCollectionBuilder, UpsertPointsBuilder, VectorParamsBuilder,
    group_id, point_id, value,
};
use roaring::RoaringBitmap;
use zoe_vectors::index::{
    Hit, IndexError, PassageHit, Prefilter, Text, VectorIndex, Want, key, order, rid,
};

/// How a search sent its prefilter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum QWay {
    /// No prefilter.
    None,
    /// The rids of the prefilter, in one request.
    Rids,
    /// The tokens, then the check.
    Tokens,
    /// No filter, then the check.
    Check,
    /// The rids in parts, after the rounds of the check.
    Parts,
}

/// The counts of the searches.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub requests: u64,
    pub rounds_over_one: u64,
    pub parts: u64,
}

/// The backend.
pub struct QdrantIndex {
    rt: tokio::runtime::Runtime,
    client: Qdrant,
    collection: String,
    dim: usize,
    tid: Mutex<Option<u64>>,
    /// The tokens of each rid, for the payload.
    pub tokens: Mutex<HashMap<i32, Vec<String>>>,
    /// The most rids that a request carries.
    pub rid_list_max: u64,
    /// The first over-fetch: the rids asked for, as a multiple of k.
    pub overfetch: usize,
    /// The rounds of the check before the parts.
    pub rounds: usize,
    /// The `hnsw_ef` of a search.
    pub ef: u64,
    /// The tokens of the security clause of the next searches.
    pub query_tokens: Mutex<Option<Vec<String>>>,
    pub stats: Mutex<Stats>,
    pub last_way: Mutex<Option<QWay>>,
}

fn unavailable(e: impl std::fmt::Display) -> IndexError {
    IndexError::Unavailable(e.to_string())
}

fn point_id_of(rid: i32, n: u32) -> u64 {
    (u64::from(key(rid)) << 32) | u64::from(n)
}

impl QdrantIndex {
    /// Connect to `url` and make the collection `collection` anew.
    pub fn create(url: &str, collection: &str, dim: usize) -> Result<Self, IndexError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(unavailable)?;
        let client = Qdrant::from_url(url).build().map_err(unavailable)?;
        let me = Self {
            rt,
            client,
            collection: collection.to_owned(),
            dim,
            tid: Mutex::new(None),
            tokens: Mutex::new(HashMap::new()),
            rid_list_max: 50_000,
            overfetch: 4,
            rounds: 3,
            ef: 64,
            query_tokens: Mutex::new(None),
            stats: Mutex::new(Stats::default()),
            last_way: Mutex::new(None),
        };
        me.rt.block_on(async {
            if me
                .client
                .collection_exists(collection)
                .await
                .map_err(unavailable)?
            {
                me.client
                    .delete_collection(collection)
                    .await
                    .map_err(unavailable)?;
            }
            me.client
                .create_collection(
                    CreateCollectionBuilder::new(collection)
                        .vectors_config(VectorParamsBuilder::new(dim as u64, Distance::Dot))
                        .hnsw_config(HnswConfigDiffBuilder::default().m(16).ef_construct(100)),
                )
                .await
                .map_err(unavailable)?;
            for (field, kind) in [("rid", FieldType::Integer), ("tokens", FieldType::Keyword)] {
                me.client
                    .create_field_index(
                        CreateFieldIndexCollectionBuilder::new(collection, field, kind).wait(true),
                    )
                    .await
                    .map_err(unavailable)?;
            }
            Ok::<(), IndexError>(())
        })?;
        Ok(me)
    }

    /// Wait until Qdrant indexed every vector of the collection. Return the
    /// seconds of the wait.
    pub fn wait_indexed(&self) -> f64 {
        let started = Instant::now();
        self.rt.block_on(async {
            loop {
                let info = self
                    .client
                    .collection_info(&self.collection)
                    .await
                    .expect("the collection")
                    .result
                    .expect("its info");
                let points = info.points_count.unwrap_or(0);
                let indexed = info.indexed_vectors_count.unwrap_or(0);
                // 1 is green: no optimisation runs.
                if info.status == 1 && indexed >= points {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        });
        started.elapsed().as_secs_f64()
    }

    fn rid_filter(rids: impl Iterator<Item = u32>) -> Filter {
        let ints: Vec<i64> = rids.map(|k| i64::from(rid(k))).collect();
        Filter::must([Condition::matches("rid", ints)])
    }

    async fn groups(
        &self,
        vector: &[f32],
        limit: usize,
        passages: usize,
        filter: Option<Filter>,
    ) -> Result<Vec<Hit>, IndexError> {
        let mut q = QueryPointGroupsBuilder::new(&self.collection, "rid")
            .query(vector.to_vec())
            .limit(limit as u64)
            .group_size(passages.max(1) as u64)
            .with_payload(true)
            .params(SearchParamsBuilder::default().hnsw_ef(self.ef));
        if let Some(f) = filter {
            q = q.filter(f);
        }
        self.stats.lock().unwrap().requests += 1;
        let groups = self
            .client
            .query_groups(q)
            .await
            .map_err(unavailable)?
            .result
            .map(|r| r.groups)
            .unwrap_or_default();
        let mut hits = Vec::with_capacity(groups.len());
        for g in groups {
            let rid = match g.id.and_then(|i| i.kind) {
                Some(group_id::Kind::IntegerValue(v)) => v as i32,
                Some(group_id::Kind::UnsignedValue(v)) => v as i32,
                _ => return Err(IndexError::Invalid("a group without a rid".into())),
            };
            let mut tid = 0;
            let mut ps = Vec::new();
            for h in &g.hits {
                if let Some(value::Kind::IntegerValue(t)) =
                    h.payload.get("tid").and_then(|v| v.kind.clone())
                {
                    tid = t as u64;
                }
                let n = match h.id.as_ref().and_then(|i| i.point_id_options.clone()) {
                    Some(point_id::PointIdOptions::Num(id)) => (id & 0xffff_ffff) as u32,
                    _ => 0,
                };
                ps.push(PassageHit { n, score: h.score });
            }
            ps.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.n.cmp(&b.n)));
            let Some(best) = ps.first().map(|p| p.score) else {
                continue;
            };
            hits.push(Hit {
                rid,
                tid,
                score: best,
                passages: ps,
            });
        }
        Ok(hits)
    }

    /// Search with the way `way`, or the way that the prefilter picks.
    pub fn search_way(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
        forced: Option<QWay>,
    ) -> Result<(Vec<Hit>, QWay), IndexError> {
        let tokens = self.query_tokens.lock().unwrap().clone();
        let way = forced.unwrap_or(match prefilter {
            Prefilter::All => QWay::None,
            Prefilter::Rids(r) if r.len() <= self.rid_list_max => QWay::Rids,
            Prefilter::Rids(_) if tokens.is_some() => QWay::Tokens,
            Prefilter::Rids(_) => QWay::Check,
        });
        let k = want.k;
        let result = self.rt.block_on(async {
            match (way, prefilter) {
                (QWay::None, _) | (_, Prefilter::All) => {
                    self.groups(vector, k, want.passages, None).await
                }
                (QWay::Rids, Prefilter::Rids(r)) => {
                    self.groups(vector, k, want.passages, Some(Self::rid_filter(r.iter())))
                        .await
                }
                (QWay::Parts, Prefilter::Rids(r)) => self.parts(vector, want, r).await,
                (QWay::Tokens | QWay::Check, Prefilter::Rids(r)) => {
                    let filter = match way {
                        QWay::Tokens => tokens
                            .as_ref()
                            .map(|t| Filter::must([Condition::matches("tokens", t.clone())])),
                        _ => None,
                    };
                    let mut limit = k * self.overfetch;
                    for round in 0..self.rounds {
                        let got = self
                            .groups(vector, limit, want.passages, filter.clone())
                            .await?;
                        let exhausted = got.len() < limit;
                        let kept: Vec<Hit> =
                            got.into_iter().filter(|h| r.contains(key(h.rid))).collect();
                        if kept.len() >= k || exhausted {
                            if round > 0 {
                                self.stats.lock().unwrap().rounds_over_one += 1;
                            }
                            return Ok(kept);
                        }
                        limit *= 4;
                    }
                    self.stats.lock().unwrap().parts += 1;
                    self.parts(vector, want, r).await
                }
            }
        });
        let mut hits = result?;
        order(&mut hits);
        hits.truncate(k);
        *self.last_way.lock().unwrap() = Some(way);
        Ok((hits, way))
    }

    async fn parts(
        &self,
        vector: &[f32],
        want: Want,
        rids: &RoaringBitmap,
    ) -> Result<Vec<Hit>, IndexError> {
        let mut all = Vec::new();
        let keys: Vec<u32> = rids.iter().collect();
        for part in keys.chunks(self.rid_list_max as usize) {
            let f = Self::rid_filter(part.iter().copied());
            all.extend(self.groups(vector, want.k, want.passages, Some(f)).await?);
        }
        Ok(all)
    }
}

impl VectorIndex for QdrantIndex {
    fn backend(&self) -> &'static str {
        "qdrant"
    }

    fn tid(&self) -> Option<u64> {
        *self.tid.lock().unwrap()
    }

    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError> {
        let rids: Vec<i32> = texts.iter().map(|t| t.rid).collect();
        self.delete(&rids)?;
        self.put(texts)
    }

    fn delete(&self, rids: &[i32]) -> Result<(), IndexError> {
        self.remove(rids)
    }

    fn advance(&self, tid: u64) -> Result<(), IndexError> {
        self.mark(tid)
    }

    fn search(
        &self,
        vector: &[f32],
        want: Want,
        prefilter: Prefilter<'_>,
    ) -> Result<Vec<Hit>, IndexError> {
        self.search_way(vector, want, prefilter, None).map(|r| r.0)
    }

    fn rebuild(&self, texts: &mut dyn Iterator<Item = Text>, tid: u64) -> Result<(), IndexError> {
        let mut batch = Vec::new();
        for t in texts {
            batch.push(t);
            if batch.len() >= 2_000 {
                self.put(&batch)?;
                batch.clear();
            }
        }
        self.put(&batch)?;
        self.mark(tid)
    }

    fn len(&self) -> usize {
        self.rt
            .block_on(self.client.collection_info(&self.collection))
            .ok()
            .and_then(|i| i.result)
            .and_then(|i| i.points_count)
            .unwrap_or(0) as usize
    }
}

impl QdrantIndex {
    /// Upsert the points of `texts`, with no delete.
    pub fn put(&self, texts: &[Text]) -> Result<(), IndexError> {
        let tokens = self.tokens.lock().unwrap();
        let mut points = Vec::new();
        for t in texts {
            for (n, v) in t.vectors.iter().enumerate() {
                if v.len() != self.dim {
                    return Err(IndexError::Invalid("a vector of another dimension".into()));
                }
                let mut payload = qdrant_client::Payload::new();
                payload.insert("rid", i64::from(t.rid));
                payload.insert("tid", t.tid as i64);
                payload.insert("n", n as i64);
                if let Some(ts) = tokens.get(&t.rid) {
                    payload.insert(
                        "tokens",
                        qdrant_client::qdrant::Value::from(
                            ts.iter()
                                .map(|s| qdrant_client::qdrant::Value::from(s.clone()))
                                .collect::<Vec<_>>(),
                        ),
                    );
                }
                points.push(PointStruct::new(
                    point_id_of(t.rid, n as u32),
                    v.clone(),
                    payload,
                ));
            }
        }
        drop(tokens);
        self.rt.block_on(async {
            for chunk in points.chunks(1_024) {
                self.client
                    .upsert_points(
                        UpsertPointsBuilder::new(&self.collection, chunk.to_vec()).wait(true),
                    )
                    .await
                    .map_err(unavailable)?;
            }
            Ok(())
        })
    }

    fn remove(&self, rids: &[i32]) -> Result<(), IndexError> {
        if rids.is_empty() {
            return Ok(());
        }
        self.rt.block_on(async {
            for part in rids.chunks(10_000) {
                let ints: Vec<i64> = part.iter().map(|r| i64::from(*r)).collect();
                self.client
                    .delete_points(
                        DeletePointsBuilder::new(&self.collection)
                            .points(Filter::must([Condition::matches("rid", ints)]))
                            .wait(true),
                    )
                    .await
                    .map_err(unavailable)?;
            }
            Ok(())
        })
    }

    fn mark(&self, tid: u64) -> Result<(), IndexError> {
        self.rt.block_on(async {
            let mut meta = HashMap::new();
            meta.insert("zoe_tid".to_owned(), serde_json::json!(tid.to_string()));
            self.client
                .update_collection(UpdateCollectionBuilder::new(&self.collection).metadata(meta))
                .await
                .map_err(unavailable)
        })?;
        *self.tid.lock().unwrap() = Some(tid);
        Ok(())
    }
}
