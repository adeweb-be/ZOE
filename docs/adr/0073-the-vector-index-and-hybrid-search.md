# 0073. The vector index and hybrid search: the trait `VectorIndex`, the backends `builtin` and `qdrant`, the vector clause of `catalog_query`, the fusion by reciprocal rank, and `@search`

Status: accepted. The human took the recommendation of each open point on #850, and the move of the Qdrant backend to `zoe-server`. Card ZOE-392, a spike (finding: `docs/spikes/vector-index-and-hybrid-search.md`; prototype: branch `spike/ZOE-392` at `5db44ee`). This record gives the trait of a vector index, the backend `builtin` and the backend `qdrant`, the search as of a tid, the index holder and its cap of pack, the vector clause of a plan of `catalog_query` and the passages of its reply, the fusion of the text clause and the vector clause, `@search` with `mode` and `return`, and the measures of G2 and G3 (F21 and F20; "Retrieval, `zoe-vectors`", items 3 and 4, and its table of backends; "Testing of retrieval"). It records the decisions Q1 (b), Q6 (a), Q8 (a), Q9 (a), Q10 (a), Q12 (a) and Q13 (a) of the plan of phase 8 (#850). It changes the wire protocol: a clause of the plan and keys of the reply of `catalog_query` (an amendment of ADR 0059, section 8: section 6 below). It adds a public Python API: the parameters `mode` and `return` of `@search`, the keys of its response, and the keys of a backend. It builds on ADR 0071 and ADR 0072, both accepted, and gives ADR 0074 (accepted) the vector clause and the seed that its content tools need. The section "Open points" lists what the human decided at the acceptance.

## Context

F21 asks for a "VectorIndex trait with builtin (stored in the DB) and Qdrant backends, hybrid search with reciprocal rank fusion", and accepts "builtin and qdrant agree on top-k within tolerance; hybrid beats BM25 on the labelled query set; as-of correctness under write load". F20 asks for "the roles bitmap applied before ranking". "Retrieval", item 3, names the trait (`upsert`, `delete`, `search(vector, k, prefilter)`, `rebuild`) and two backends: `builtin`, "brute-force SIMD search under a configurable size, an HNSW graph above it, the graph cached beside the store and rebuilt from the vectors when missing", and `qdrant`, "a Qdrant collection per catalog over gRPC; payload carries rid, portal type and roles for pre-filtering; the as-of bitmap is applied after an over-fetch". Item 4 fuses BM25 and the vectors by reciprocal rank "behind the same `catalog_query` extension, the `@search` restapi extension (`mode=bm25|vector|hybrid`, `return=passages`) and the MCP `search` tool", and says "Security filtering happens before ranking in every mode".

The human decided:

- Q1 (b): the store keeps the vectors in the key space `vectors` for every backend (ADR 0071). A backend is an index over them: its loss costs a rebuild from the store, with no call of a provider.
- Q6 (a): retrieval runs in the process that holds the store. Qdrant runs through `zoe serve` only, over gRPC; `zoe.Storage` serves `builtin`. ADR 0035 does not change.
- Q8 (a): an encrypted store has no vector index.
- Q9 (a): a public labelled set with an open licence stands in for the labelled query set of a site.
- Q10 (a): Qdrant runs as a service of the Dagger function `test` and as a process of devenv.
- Q12 (a): a vector clause in the plan of `catalog_query`, and passages in its reply; no new extension.
- Q13 (a): `@search` takes `mode` and `return`; no new Python module.

What exists:

- The plan and the reply of `catalog_query` (ADR 0059, section 8), and the text clause (ADR 0060, section 12): the other clauses of the plan run first, and their rows are the filter of the text clause; the smaller side drives the filter; the reply gives `sc`, an integer score of each rid; a failure of the clause gives the error form `{"tid", "e", "why"}`; a plan with a key or a kind of clause that the server does not know gives the fallback `f: plan`. A test storage serves no `catalog_query` (ADR 0059, section 9): the client gives `unsupported`.
- The text overlay (ADR 0060, section 13): the documents that changed between the tid of the index and the snapshot leave the result of the index, and their texts at the snapshot answer for them. A snapshot before a clear delta that the index holds fails with `cleared`. The cap of pack of a text index (ADR 0060, section 4): pack rules 2 and 4 remove a clear delta and an unindex that is the newest delta of its key. A fork reads the text index of its base (ADR 0060, section 10).
- The security index (ADR 0061). `searchResults` of CMFPlone adds `allowedRolesAndUsers` and `effectiveRange` to each query, so the plan of every search of Plone holds the security clause.
- ADR 0071 (accepted): a passage is two byte offsets into the text of a text delta; a vector is a row of `vectors`, keyed by the key of its delta, the model and the number of the passage; `Store::vectors` reads the vectors of one delta and `Store::vectors_as_of` those of a whole index as of a tid; the follower of the vectors puts them, keeps its position as a named consumer of the feed for each catalog, model and fingerprint of the policy, and runs a pass after a change of the fingerprint; a text is pending when it is live, of a type whose policy is not `null`, has at least one passage, and has no vector of the model (section 5). It leaves to this record whether a vector index outside the store holds a cap of pack.
- ADR 0072 (accepted): the provider of the first model of the policy embeds the text of a query, with a deadline of 5 s, no retry, and the reason "busy" past `embed-concurrency`. It leaves to this record what a query does with the reason.
- ADR 0074 (accepted): the content tools of `zoe mcp`. They need the vector clause, its passages and a seed for `similar` (its section 9). They cut the passages of the mode `bm25` and of `get_document` themselves from `text_info`, and give no score to a principal, as the scores of BM25 use the statistics of the whole text index.

## Decision

### 1. The trait

`zoe-vectors` gives the trait and its types. The trait is synchronous: `zoe-vectors` links no tokio.

```rust
/// The key of a rid: the rid with its sign bit flipped, so keys sort as
/// rids sort, as in the keys of `text_deltas` and `vectors`.
pub fn key(rid: i32) -> u32;

/// The rows that a search can give: every row, or the keys of a bitmap.
pub enum Prefilter<'a> { All, Rids(&'a RoaringBitmap) }
/// What a backend can filter on before its check: the tokens of the
/// security clause and the values of a `portal_type` clause of the plan.
pub struct Hints<'a> { pub tokens: Option<&'a [String]>, pub types: Option<&'a [String]> }

pub struct Want { pub k: usize, pub passages: usize }
/// A passage of a hit: its number, its byte offsets and its score.
pub struct PassageHit { pub n: u32, pub start: u32, pub end: u32, pub score: f32 }
/// A rid, the tid of the delta of its vectors, its score and its best passages.
pub struct Hit { pub rid: i32, pub tid: u64, pub score: f32, pub passages: Vec<PassageHit> }
/// The live text of one rid: the tid of its delta, and for each passage in
/// order its byte offsets and its vector.
pub struct Text { pub rid: i32, pub tid: u64, pub spans: Vec<(u32, u32)>, pub vectors: Vec<Vec<f32>> }
pub enum IndexError { Unavailable(String), Invalid(String) }

pub trait VectorIndex: Send + Sync {
    fn backend(&self) -> &'static str;
    /// The tid up to which the index holds the live texts, and the
    /// fingerprint of the policy of its vectors. `None` before the first load.
    fn state(&self) -> Option<(u64, u64)>;
    /// Replace every vector of each rid.
    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError>;
    fn delete(&self, rids: &[i32]) -> Result<(), IndexError>;
    /// Record that the index holds every live text up to `tid`.
    fn advance(&self, tid: u64, fingerprint: u64) -> Result<(), IndexError>;
    /// The best `want.k` rids inside `prefilter`, each with its best
    /// `want.passages` passages.
    fn search(&self, vector: &[f32], want: Want, prefilter: Prefilter<'_>, hints: &Hints<'_>)
        -> Result<Vec<Hit>, IndexError>;
    /// Replace the whole index with `texts`, the live texts at `tid`.
    fn rebuild(&self, texts: &mut dyn Iterator<Item = Text>, tid: u64, fingerprint: u64)
        -> Result<(), IndexError>;
    fn len(&self) -> usize;
}
```

- One index serves one catalog, one text index of its policy and one model. The index holder of the store (section 3) keeps one for each model of the policy (ADR 0071, section 2), so the switch to a new first model needs no build at the switch, when the memory allows it (section 4).
- The score of a passage is the dot product of the query vector and the vector of the passage. The holder makes each vector unit length before an upsert, and the query vector before a search, so the score is the cosine. The score of a rid is the score of its best passage. A search gives its hits by score, then by rid descending.
- A search gives only rids of its prefilter. This is a rule of each backend. The vector clause drops each hit outside the rows of the plan too (section 6), so a backend that breaks the rule gives a short page, never a refused row.
- `Prefilter::All` serves the tests and the tools. A query of `catalog_query` always gives the rows of its plan at its snapshot, also for a plan with no other clause: its prefilter is every row of the version of the query, so a hit never names a rid that the snapshot does not hold.
- `Unavailable` is a backend that does not answer or an index that loads. `Invalid` is a vector of another dimension.
- `builtin` and the holder live in `zoe-vectors` (`src/index/` and `src/builtin/`). `qdrant` lives in `zoe-server` (`src/qdrant/`), and qdrant-client is an optional dependency of its feature `serve`. qdrant-client needs tokio and tonic, and the root `CLAUDE.md` names the crates that may use tokio: `zoe-server` is one, `zoe-vectors` is not. A search of `qdrant` runs on a thread of the read pool and waits on the gRPC call through a handle of the runtime of the server. The extension module turns `serve` off, so it links no qdrant-client and no tonic (`cargo tree -p zoe-py -e normal`), and ADR 0035 holds.

### 2. The search as of a tid

A query has the exclusive tid T, as `loadBefore`: its snapshot S is the last commit before T. The index holds the live texts at its tid I. While a step runs (section 3), the index holds some texts at the target L of the step and the others at I; with no step, L is I. The holder answers the vector side of the query in five steps:

1. An index with no tid (its first load runs, section 4) makes the query wait for it, at most `catalog-wait`, then fail with `unavailable`. The build of a graph never makes a query wait: the exact search answers until the graph swaps in.
2. A snapshot at or before `pack_watermark` fails with `packed`: pack removed deltas that would give its texts. A snapshot before a clear delta that the index holds fails with `cleared`, as the text clause does (ADR 0060, section 13).
3. **The replaced rids** are the rids of the text index with a text delta after the lower of I and S and up to the higher of L and S, from `Store::text_changed`. A clear delta in that range replaces every rid. These are the rids whose text in the index can differ from the live text at the snapshot, with the index behind, ahead, or in a step. More than 10,000 replaced rids inside the prefilter fail the query with `lag`.
4. The index searches the prefilter less the replaced rids. For each replaced rid of the prefilter, the holder reads its live text at the snapshot and the vectors of that delta (ADR 0071, section 5), and scores each passage. A rid with no live text gives no hit.
5. The hits of step 4 merge by score, then by rid descending, and the first k stay.

The holder keeps I and L behind a read-write lock. A query holds the read side from step 3 to the end of the search of the index. A step takes the write side to set its target, so it waits for the queries that read the older pair. So each change of the index that a query can see is inside the range of that query, whatever the order of the changes of a step (a delete and a put in Qdrant are two calls).

So the vector side gives the hits of the live texts at the snapshot, whatever the tid of the index, as the text overlay does for the text clause.

**Pending.** A text is pending as ADR 0071, section 5, says: live, of a `portal_type` whose policy is not `null`, with at least one passage, and with no vector of the model. The holder keeps the pending keys: the keys of the rids whose live text at I is pending, by the policy and the `portal_type` of the row of the mirror at I. The pending count of a query is the count of the pending keys in the prefilter less the replaced rids, plus the replaced rids of the prefilter whose live text at the snapshot is pending, by the `portal_type` of the row at the snapshot. The reply gives it (`pd`, section 6). A follower that is behind is no failure: its texts are pending, and the count says how many.

**A transaction.** The rids of the staged texts of a text clause (`st`), and every rid of a text index in `cl`, leave the vector side, and count as pending by the same rule: their texts have no vectors yet. A plan with a vector clause and no text clause sends them in the vector clause (`st`, as in the text clause).

### 3. The index holder, its steps and its cap of pack

The index holder of a store keeps the vector indexes of its catalogs. It runs in the process that holds the lock of the store, in both modes (Q6), as the text index and the follower of the vectors do, in a thread of its own. Only that thread changes an index. It starts with a store that holds a policy in `zoe.vectors`, never at import.

- **The steps.** Every 500 ms, or after 10,000 deltas, the holder steps each index from I to L, the last published tid, as the text index steps (ADR 0060, section 10). It sets L as the target (section 2). Then, for each rid with a delta of the text index after I and up to L, it reads the live text at L and its vectors: vectors give an upsert; no live text gives a delete; a live text with no vector gives a delete, and a pending key when the text is pending. A clear delta in the range deletes every rid first. Then the index advances to L. So the index follows the commits, not the follower of the vectors: a follower that stops does not stop the index, and its texts are pending.
- **The hand-over.** The follower of the vectors pushes each put on a queue of the holder: the catalog, the text index, the rid, the tid of the delta and the model. After each step, the holder thread takes the queue, reads the policies again, and drains the puts. A put of the live delta of a pending key gives an upsert from the vectors of that delta, and the key goes. Another put changes nothing: a later step reads its delta, or a later delta replaced it. The same thread steps and drains, so a put that comes during a step waits in the queue, and is not lost. An index that stopped at its tid takes no put. Before it steps again, it reads the vectors of its pending keys from the store, and it loads again from the store when it missed a put of another fingerprint.
- **The fingerprint.** An index records the fingerprint of the policy (ADR 0071, section 2) with which it took its vectors. After a commit that changes the fingerprint, the follower of the vectors runs a pass, whose puts replace the vectors of each text whole. While the fingerprint of the index is not that of the policy, the drain takes each put of a live delta as an upsert, not only those of the pending keys. When the consumer of the new fingerprint has its row (the pass ended), the index takes the new fingerprint after a drain. The holder thread reads the consumers before that drain, and the follower subscribes its consumer after its last put, so the index holds each put of the pass by then. An index keeps the offsets of the passages that it holds (section 4), so a passage that it gives always slices the live text with the cut of its own vector.
- **The open.** At its open, the holder loads each index (sections 4 and 5), then reads the vectors of the live delta of each pending key, so a put that a crash kept from the hand-over is not lost. A rid whose live text has vectors that the index does not hold is a pending key too: its put came after the load read the vectors, or a crash kept it from a backend outside the process.
- **The cap of pack.** The holder caps pack at the tid of each index while that index steps, as a text index does (ADR 0060, section 4). Pack rules 2 and 4 remove a clear delta and an unindex that is the newest delta of its key: without the cap, a step after such a pack would keep the vectors of a dead text. This answers the question of ADR 0071, section 6. Because the index follows the commits and not the follower of the vectors, a provider that stops does not hold pack. An index that cannot step (Qdrant does not answer, an index past its memory) drops its cap; when it steps again with its tid at or before the pack watermark, the holder rebuilds it from the store.
- **The rebuild** reads `Store::vectors_as_of` at a tid and calls `rebuild`: no provider, no Plone. The open of a missing or stale index, a pack past the tid of an index, and `zoe catalog rebuild-vectors --index-only` (ZOE-404) use it; so a switch of backend is a rebuild with no call of a provider. Without `--index-only`, the command embeds the texts again (ADR 0071), and removes the files of `vectors/` of the catalogs that it embeds, so the next open rebuilds them.

### 4. The backend `builtin`

- **What it holds.** The vectors of the index as float32 in one matrix; for each row, the rid, the number of the passage and its byte offsets; the tid of the delta of each rid; a map from each key to its rows; the graph; the pending keys; the tid and the fingerprint.
- **The exact search** computes the dot product of the query and each row, with NEON on aarch64, with AVX2 and FMA on x86-64 when the processor has them (checked once at run time), and with a portable loop of 16 sums otherwise. Below `vector-graph-rows` rows, 20,000 by default, the index has no graph and every search is exact: about 0.5 ms at 384 components on the machine of the spike. `vector-graph-rows 0` gives every index a graph, and every search a walk of it: the tests of G2 in CI use it (section 9).
- **The graph** is HNSW: 16 links in the upper levels, 32 in level 0, 100 candidates at the build, and the level of a node from a hash of its row, so a build with the same rows on one thread gives the same graph. The build runs on `threads` threads with one lock for each node, then freezes level 0 into one flat array. A search walks it with at least 128 candidates, or 2k when that is more, and doubles them while it finds fewer than k rids, up to 4,096. When it still finds fewer than k rids, it ends with the exact search over the prefilter, so a search gives k rids whenever the prefilter holds k rids with vectors. Then it scores the passages of each rid exactly. These are fixed values, not settings.
- **A filtered search** takes one of two ways, chosen by the rows that it would score (the rids of the prefilter times the mean rows of a rid), as the smaller side drives the text clause:
  - under `vector-graph-rows`, the exact search over the rows of the rids of the prefilter;
  - else the walk of the graph that goes through every node and keeps only the nodes of the prefilter. A refused node is a step of the walk, never a hit.

  On 1,000,000 passages, a prefilter of 1 % takes 0.8 to 2.6 ms by the first way and 31 to 33 ms by the second, with 128 candidates; one of 30 % takes 40 to 45 ms by the first and 1.8 to 1.9 ms by the second (finding, section 8). The switch was measured at these two shares only: from them, the two ways cost about the same near 20,000 rows at 100,000 passages, and the first way stays the faster up to about 50,000 rows at 1,000,000 passages (an estimate, not a measure).
- **The load.** At the open, an index loads its matrix from its file, or from `Store::vectors_as_of` at the last tid when the file does not serve (below). Then it has a tid, and the exact search answers. When the file holds no graph that serves, the graph builds in the background and swaps in at one step; meanwhile the queries take the exact search, so they give the exact answer.
- **The changes.** The graph never changes after its build. An upsert appends the rows of the rid to a tail, which a search scans exactly, and marks the old rows dead; a delete marks them dead. When the tail passes `vector-graph-rows` rows and a tenth of the rows of the graph, the holder builds a new graph over the live rows, in the background, and swaps it in at one step. When the dead rows pass a quarter of the matrix, that build also copies the live rows into a new matrix. Every build of a graph, the first one included, takes the one-build lock of the process (ADR 0059, section 2), with the builds of the mirrors and of the text indexes.
- **The directory.** The index of each catalog, text index and model lives in `vectors/<oid>/` of the store directory, `<oid>` as 16 lowercase hexadecimal digits, in one file named by the xxh3-64 hash of the text index and the model: the matrix with its rows, the graph, the pending keys, the tid and the fingerprint, with an xxh3-64 checksum of each block. It is a cache outside N13, as `text/` is (ADR 0060, section 10). At the open, a missing file, a file whose matrix fails its checksum, a file of another dimension or of another fingerprint than the policy, and a tid at or before the pack watermark or after the last tid of the store, load the matrix from the store; a file whose graph alone fails its checksum, or has other fixed values, keeps its matrix and builds its graph. Else the open reads the file and steps from its tid. The holder writes the file after each build and at a clean close, never at each step. Only the process that holds the lock of the store writes `vectors/`. A read-only open reads a file that serves, and loads in memory otherwise, with no write. A backup holds no `vectors/`. An encrypted store has no index and no `vectors/` (Q8).
- **A fork** with no index of its own reads the file of its base, read-only, when its tid is at or before the fork tid, as a fork reads the text index of its base (ADR 0060, section 10): section 2 answers the rids that changed after that tid, in the base and in the fork, up to `lag`. Else, and at the first commit of the fork that writes a text of the catalog, the fork builds an index of its own in `vectors/` of its folder, from the vectors of its view, in the background; its queries read the index of the base meanwhile, or wait as in section 2, step 1. No write of a fork reaches `vectors/` of its base.
- **The memory** (N6). The indexes of a store hold at most `vector-memory` bytes, 2 GiB by default, a term of the bound of N6 for each store with a policy. An index counts its matrix (4 bytes for each component of each row), its graph (about 141 bytes for each row) and its tail, and, during a build in the background, its new graph and its new matrix until the swap. So 1,000,000 passages take 1.7 GB at 384 components and 3.2 GB at 768: the default holds about 1,200,000 passages at 384 components and 600,000 at 768 (open point 6).
  - The holder loads the indexes in the order of the models of the policy, the model that answers the queries first. A load or a build that would pass the bound does not start, and logs one WARN line that gives the bytes that it needs; the queries of that index fail with `unavailable`. So with two models, the index of the new model, second in the list, is the one that does not load. When the operator puts the new model first (ADR 0071, section 6), the holder drops the index of the old model and loads that of the new one, and the queries wait for it as in section 2, step 1. A bound that holds both indexes avoids that wait.
  - An index of more than half of `vector-memory` cannot copy its matrix in the background: its dead rows go at the next open, which loads the live rows only.
  - An upsert that would pass the bound is not applied: the index stops at its tid, logs one WARN line and drops its cap of pack, and its queries take the texts after its tid from the store (section 2), up to `lag`. A larger bound at the next open lets it step again.

### 5. The backend `qdrant`

- **Where.** `zoe serve` only (Q6). `<zoe>`, `zoe://` and `zoe.Storage` refuse `vector-backend qdrant` at the open with a usage error that names `zoe serve`.
- **The collection.** One collection for each catalog, text index and model, named `<prefix>-<oid>-<hash>`: `qdrant-prefix`; the oid of the catalog as 16 hexadecimal digits; the xxh3-64 hash of the text index and the model as 16 hexadecimal digits. The oid of a catalog repeats from store to store, so `qdrant-prefix` has no default: `zoe serve` refuses `vector-backend qdrant` without it, and the operator gives each store that shares one Qdrant a prefix of its own. The metadata of the collection holds the tid of the index, the model, the dimension and the fingerprint of the policy; at the open, another model, dimension or fingerprint starts a rebuild. The holder keeps the pending keys of a collection in memory, and finds them at the open by one scan of the deltas of the index and of the keys of `vectors`, with no read of a vector. The distance is the dot product, the graph has 16 links and 100 candidates at the build, and a search asks for 64 candidates.
- **A point** is one passage. Its id is the key of the rid in the high 32 bits and the number of the passage in the low 32 bits. Its payload is the rid (an integer field with an index), the tid of its delta, the number of the passage and its byte offsets, the `portal_type` of the rid (a keyword field with an index), and the tokens of `allowedRolesAndUsers` of the rid (a keyword field with an index), resolved by the mirror at the tid of the step that wrote it (ADR 0061).
- **A search** groups the points by rid, with as many points in each group as the clause asks passages, and always ends with the check: a hit whose rid is not in the prefilter goes. It takes one of three ways:
  - a prefilter of at most 4,096 rids goes to Qdrant as a filter on the rid, with no over-fetch;
  - else, the hints of the plan go to Qdrant as a filter: a point with one of the tokens of the security clause, and with one of the values of the `portal_type` clause when the plan has one. The search asks for 4 times k rids. When fewer than k rids pass the check and Qdrant gave a full page, it asks again with 4 times as many, at most 3 times (4k, 16k, 64k). A plan without a security clause (a tool of the ops role, a test) does the same with no token;
  - when the third time still comes back short, the prefilter goes to Qdrant in parts of 4,096 rids, each a search of k with the filter on the rid, and the hits of the parts merge.

  These are fixed values, not settings. On 1,000,000 passages, at k = 10: with tokens that allow the rows of the prefilter alone, 10 ms at the p50 for a prefilter of 30 % or 1 %; a list of 120,000 rids, 169 to 204 ms (finding, section 3). The cost grows when the prefilter is much narrower than its hints, as a clause on the path or a date makes it: on 100,000 passages, a prefilter of 1 % of the rids with tokens of 30 % took about 100 ms at k = 10 and 370 to 420 ms at k = 100, against 2.3 ms and 9.6 to 14 ms for its rid list; on 1,000,000 passages, 124 ms at k = 10. Below 4,096 rids the rid list serves that case; above it, the cost stays.
- **A row whose security changed after its upsert.** At each step, the holder asks the mirror for the rows whose resolved `allowedRolesAndUsers` changed after I and up to L, and writes their tokens again (`set_payload` on a filter of their rids, no vector). The mirror has no such call yet: ZOE-401 adds it. A change of the local roles or of the workflow state of a container can change 100,000 rows; the refresh writes them in batches of 4,096 rids, and its cost was not measured. Meanwhile the payload is stale both ways: a token that the row lost lets the pre-filter pass the point, and the check against the rows of the plan drops it; a token that the row gained keeps the point out of the pre-filter, a missing hit until the refresh. So a stale payload costs recall, never a refused row.
- **Qdrant does not answer.** The vector side fails with `unavailable`, never with a result that skipped the check; the mode `hybrid` gives its text side (section 6). The index cannot step and drops its cap (section 3). When Qdrant answers again, the holder steps from the tid of the collection, or rebuilds it when that tid is at or before the pack watermark. On the machine of the spike, a rebuild of 1,000,000 passages uploaded in 26 to 28 s and Qdrant indexed them in 138 to 272 s.
- **The keys.** `vector-backend` (`builtin` or `qdrant`, default `builtin`), `vector-memory` and `vector-graph-rows` (section 4) are keys of `<zoe>`, `zoe://`, `zoe.Storage` and `zoe serve`. `qdrant-url` (the gRPC address), `qdrant-api-key-file` (a file that holds the key; the key never goes into a configuration file or a log) and `qdrant-prefix` are keys of `zoe serve` only: of `<zoe-server>`, its configuration file and its options. Their faces follow ADR 0072, section 8.

### 6. The vector clause and the reply (amendment of ADR 0059, section 8)

A plan holds at most one vector clause:

```text
clause  = ... | {"k": "e", "i": index | nil, "q": text | nil, "seed": rid | nil,
                 "m": "vector" | "hybrid" | "bm25", "n": depth | nil,
                 "ps": passages | nil, "c": constant | nil, "st": [staged...] | nil}
reply   = {"tid": tid, "r": rids, "sc": scores | nil, "n": len, "a": actual_result_count,
           "rows": ..., "paths": ..., "ps": [[passage...]...] | nil,
           "pd": pending | nil, "vx": reason | nil}
        | {"tid": tid, "e": error, "why": text}
        | {"tid": tid, "f": reason, "why": text}
passage = [index, number, start, end, score | nil, text]
error   = "unavailable" | "packed" | "cleared" | "corrupt" | "too_large"
        | "lag" | "no_vector" | "unsupported"
reason  = "unavailable" | "lag"
```

- `i` names the text index whose passages the clause searches; nil is the first index of the policy.
- `q` is the text of the query: the server embeds it with the provider of the first model of the policy (ADR 0072, section 10). `seed` is a rid: the query vector is the mean of the vectors of the live text of that rid at the snapshot, for the first model, made unit length, and no vector crosses the wire (the content tool `similar`, ADR 0074). A clause of the mode `vector` has exactly one of `q` and `seed`, a clause of the mode `hybrid` has `q`, and a clause of the mode `bm25` has neither.
- `m` is the mode. `vector` ranks by the vectors alone, and its plan holds no text clause. `hybrid` fuses the text clause of the plan and the vectors (section 7). `bm25` searches no vector and needs no provider: it asks only for the passages of the hits of the text clause of the plan.
- `n` is the depth of each list, an integer from 1 to 1,000, 100 when nil. `ps` is the most passages of each rid, from 0 to 16, 0 when nil. `c` is the constant of the fusion, an integer from 1 to 1,000, 60 when nil. The mode `bm25` reads neither `n` nor `c`. `st` holds the staged texts of a plan with no text clause (section 2), as the text clause holds them.
- A clause of a bad form gives the fallback `f: plan`: two vector clauses, a mode or a value out of its range, `hybrid` or `bm25` without a text clause, `vector` with one, a `seed` with a mode other than `vector`, both `q` and `seed`. A server that does not know the clause gives the same fallback (ADR 0059, section 7), so a client handles one answer for both.
- **Security.** The other clauses of the plan run first. Their rows, with the security clause and `effectiveRange` among them, are the prefilter of the vector side and the filter of the text side, so no refused row is ranked, in any mode and with any backend. The server drops each vector hit outside these rows.
- **The seed** must have a live text with vectors of the model at the snapshot, else the clause fails with `no_vector`. It need not be in the rows of the plan, so `similar` with a filter on another type works, and it is never a hit. The clause gives the seed no rule of security: a caller that serves a principal checks that the principal sees the seed before it sends the plan, as ADR 0074, section 8, does. The hits stay inside the rows.
- **The order.** With no sort, the hits come by score, then rid descending. `sc` holds the cosine times 10^6 in the mode `vector`, the fused score times 10^9 in the mode `hybrid`, and the score of the text clause in the mode `bm25`. The scores of the modes `hybrid` and `bm25` use the statistics of the whole text index, hidden texts included: a face that serves a principal gives no such score (section 8, ADR 0074). With a sort, the hits are a set in the order of the sort, as for the text clause, and `sc` is absent. `a` is the number of hits: at most `n` in the mode `vector`, at most 2n in the mode `hybrid`.
- **The passages.** `ps` covers the first `rn` rids of `r`, as `rows` and `paths` do: for each rid, at most `ps` passages, best first, or an empty list. A passage gives its text index, its number, its byte offsets, its score and its text, the slice of the live text of its delta at the snapshot.
  - In the modes `vector` and `hybrid`, a rid gets the passages that its vectors score against the query vector, with the offsets that the index holds, and their cosine times 10^6. A rid of the page that the vector side did not give (a hit of the text side alone) gets them from its vectors, one read of the store each. A pending rid of the text side gets the passages of the cut of the policy (ADR 0071, section 1), with no score.
  - In the mode `bm25`, a rid gets the passages of the cut of the policy of its live text at the snapshot (for its `portal_type`, or 1,000 and 200 with no policy; none for a type whose policy is `null`), ordered by the count of the distinct words of the query of the text clause that each holds, compared in lower case, then by number, with no score: the rule of ADR 0074, section 5. The mode needs no vector, so a catalog with no policy and a store with no provider serve it.
  - A text leaves the server only for a rid of the rows of the plan. The passages count toward the cap of a reply (16 MiB, ADR 0060, section 12): a reply that would pass it fails with `too_large`.
- `pd` is the pending count of section 2, in the modes `vector` and `hybrid`; `vx` is the reason of a failure of the vector side in the mode `hybrid`.

**The failures.** A failure of the vector side gives the error form in the mode `vector`, and the text side alone, with `vx`, in the mode `hybrid`. The mode `bm25` fails only as its text clause fails.

| Case | mode `vector` | mode `hybrid` |
| --- | --- | --- |
| no policy, no index for the text index and the model, an index whose first load passes `catalog-wait`, an index that does not fit in `vector-memory`, a backend that does not answer | `unavailable` | `vx: unavailable` |
| the provider gives `Unavailable`, `Invalid`, a refusal, the reason "busy" or "time-out" (ADR 0072, section 1) | `unavailable`, with the reason of the provider in `why` | `vx: unavailable` |
| the follower of the vectors is behind | no failure: the hits of the vectors that exist, and `pd` | the same |
| more than 10,000 replaced rids inside the prefilter | `lag` | `vx: lag` |
| a snapshot at or before `pack_watermark` | `packed` | `packed`, from the text clause |
| a snapshot before a clear delta that the index holds | `cleared` | `cleared` |
| a seed with no live text, or no vector of the model, at the snapshot | `no_vector` | (no seed in this mode) |
| an encrypted store (Q8) | through `zoe serve`, the call raises `Unsupported`; in the process, `unsupported` | through `zoe serve`, the call raises `Unsupported`; in the process, the text clause gives `f: unsupported` (specification, "Native BM25 text index") |
| a catalog without a text index in `zoe.text` | `unavailable`: no text delta, so no passage | the text clause gives `unavailable` |
| a test storage (ADR 0059, section 9) | the client gives `f: unsupported` before any plan | the same |
| a clause of a bad form, a server that does not know the clause | `f: plan` | `f: plan` |

`zoe.plone` raises `zoe.storage.Unavailable` for `unavailable`, `lag` and `no_vector`, `ReadConflictError` for `packed` and `cleared`, as for the text clause, and `zoe.storage.Unsupported` for `unsupported`. On a fallback `f` of a plan with a vector clause, it runs the search with no vector clause on the Python path in the modes `hybrid` and `bm25`, with no passages, and gives the reason as `degraded`; in the mode `vector` it raises `Unavailable` with the reason.

The other items of ADR 0059, section 8, do not change. The text clause keeps its form; the reply keeps `r`, `n`, `a`, `rows` and `paths`.

### 7. The fusion

- The fused score of a rid is the sum over the two lists of 1 / (c + rank), the rank from 1, each list cut at its first `n` hits. c is 60 by default.
- The text list is the hits of the text clause inside the rows of the plan, by its score then rid descending (ADR 0060, section 12). The vector list is the hits of the vector side, by cosine then rid descending.
- Ties of the fused score go by rid descending, as the text clause orders its ties.
- On the stand-in set, with the text side as the query parser of ZCTextIndex reads a query of words (joined by AND): nDCG at 10 of 0.416 for `hybrid`, 0.397 for `vector` and 0.197 for `bm25`; with the words joined by OR, 0.379, 0.397 and 0.313 (finding, section 7). A depth of 20 gives the same nDCG at 10 and a recall at 100 of 0.62 in the place of 0.77: the depth bounds the recall.

### 8. `@search`

- `zoe.plone` overrides the service `@search` of plone.restapi for its browser layer, with the same name. The service keeps every parameter of the stock service, and its response, and adds two:
  - `mode`: `bm25` (the default), `vector` or `hybrid`. `bm25` is the search of the stock service. With `vector` or `hybrid`, the text of the query is the value of `SearchableText`, and a request without it is a `BadRequest`. In the mode `vector`, the service takes `SearchableText` out of the query that it gives `searchResults`, as the plan of that mode holds no text clause.
  - `return=passages`: each item gets `passages`, at most 3, each with `index`, `start`, `end` and `text`, and `score` for a passage scored by its vector.
  - A request with neither `mode` nor `return` gets the response of the stock service, unchanged.
- The service calls `portal_catalog.searchResults` as the stock service does, so `searchResults` adds `allowedRolesAndUsers` and `effectiveRange` (unless the user may see inactive content). Around that call, it sets a context variable to the clause, and resets it with its token in a `finally`. The hook of `Catalog.search` takes the clause from the variable once, and only for the `Catalog` of `portal_catalog`, so another catalog, or a second search in the same call, gets no clause. ZCatalog drops a key of a query that names no index, so the clause cannot travel in the query. The hook gives the passages, the pending count and the reason of a degraded reply back in the same variable.
- The response: each item gets `score` in the mode `vector` only, the integer of `sc`: a cosine depends on the query and the item alone. The modes `bm25` and `hybrid` give no score. With `return=passages`, each item gets `passages`. The response gets `mode`, `pending` (the `pd` of the reply), and `degraded` when the mode `hybrid` or `bm25` gave the text side alone or the Python path: the code of the reason (`unavailable`, `lag`, `plan`, `unsupported`, or a reason of the mirror), never the text `why`, which goes to the log. Amendment (ZOE-503): the mode `bm25` gives `degraded` only with `return=passages`. Without passages, the Python path gives the same answer. `items_total` is the number of hits; the batch parameters work as in the stock service.
- In the mode `vector`, a failure answers 503 with a fixed text for each reason, and no text of the provider; `packed` and `cleared` raise `ReadConflictError`, and Zope retries the request.
- Known limits. The order of the hits of the modes `bm25` and `hybrid` depends on the statistics of the whole text index, so a hidden text can change it, as it changes the order of the stock ZCTextIndex. `@search` keeps the window of queued indexing (ADR 0047), as `searchResults` does: a row whose operation waits in the queue keeps its catalog data of before the save, its security included. The content tools of ADR 0074 fail closed there instead.
- A site turns the vectors on with the profile `zoe.plone:vectors` (ZOE-403), which writes the policy of its catalog (ADR 0071, section 2).
- A test storage serves no `catalog_query`, so the modes `vector` and `hybrid` give their failure there. The Plone tests of these modes (ZOE-403, ZOE-406) run on forks over a `zoe.Storage`, which their layer turns on (`install(forks=True)`, or `ZOE_PLONE_FORKS=1`).

### 9. The measures of G2 and G3

- **G2: "builtin and qdrant agree on top-k".** On a fixed corpus and fixed queries, the truth of each query is the exact search of `builtin` inside the prefilter. The measures, at k = 10, for prefilters of none, 30 % and 1 % of the rids: the recall at 10 of `builtin` as it answers (the way that it picks) and of `qdrant`, against the truth; the recall under which 5 % of the queries fall, and that of the worst query; and the overlap of the first 10 rids of the two backends. **The bound:** the mean recall at 10 of each backend at least 0.95 at each prefilter, and 95 % of the queries at a recall of 0.8 or more; the exact ways of `builtin` equal to the truth, rid for rid, where rids whose scores differ by less than 10^-6 can come in either order. Qdrant has no exact way of its own: its rid list gave the truth at 1 % in every run, but G2 holds it to the bound of the recall only. Two recalls of at least 0.95 give an overlap of at least 0.90.
- On the corpus of the spike, at 100,000 and 1,000,000 passages: `builtin` with 128 candidates, by the way that it picks, gave a mean recall at 10 of 0.961 to 1.000; `qdrant` with 64 candidates, by the ways of section 5, 0.971 to 1.000; 95 % of the queries at 0.8 or more for both; the worst query 0.2 for `builtin` and 0.6 for `qdrant`; the overlap 0.961 to 1.000 (finding, section 4). With 64 candidates, the graph of `builtin` gave 0.919 at 1,000,000 passages: hence 128. At a depth of 100, the graph takes 200 candidates (2k), and gave a recall at 100 of 0.948 at 100,000 passages, and 0.918 with no filter and 0.944 at 30 % at 1,000,000; on the stand-in set, the graph costs at most 0.002 of nDCG at 10 and 0.010 of recall at 100 against the exact search. The bound is at k = 10, the "top-k" of F21.
- In CI, the test of G2 (`crates/zoe-server/tests/backends_agree.rs`, as `qdrant` lives in `zoe-server`) builds a corpus of 20,000 passages of 384 components from a seeded generator of clustered unit vectors, with 200 queries. It runs `builtin` at `vector-graph-rows 0`, so that its graph answers at each prefilter, and at the default value for its exact ways.
- **G3: "hybrid beats BM25".** On the stand-in set (Q9), with the model of the runs (ADR 0072), the measures are nDCG at 10 and recall at 100 of `bm25`, `vector` and `hybrid`, with the same text side. **"Beats" means:** the mean nDCG at 10 of `hybrid` is higher than that of `bm25` with the same text side, the lower end of the 95 % interval of a paired bootstrap of the difference over the queries is above 0, and the recall at 100 of `hybrid` is not lower. On the stand-in: +0.219 (95 %: +0.191 to +0.249) with the words joined by AND, and +0.067 (+0.048 to +0.085) with OR; `hybrid` with AND against `bm25` with OR, the better text side of `bm25`, +0.103 (+0.078 to +0.127) (finding, section 7). Against `vector` alone, `hybrid` with AND gains +0.019 (+0.004 to +0.034), from 44 queries better and 46 worse, on the set on which the text side was chosen: weak evidence, which G3 does not claim.
- **The stand-in set**: the BEIR form of the CQADupStack part on the administration of web sites: 17,405 documents, 506 queries and 1,395 relevance judgements. Its queries are the titles of questions of a question-and-answer site, not the words of a search box, and its judgements mark duplicate questions. The paper of the set gives CC BY-SA 3.0, the licence of the site whose texts it copies. The copy that the spike used, from the public model hub at a fixed commit, is labelled Apache 2.0; the BEIR copies on the same hub are labelled CC BY-SA 4.0, and BEIR states no licence of its own. ZOE treats the texts as share-alike: `just bench vectors` downloads them into `target/` (ZOE-408, ZOE-409) and loads them as the documents of a synthetic site with `ZoeTextIndex`; they are never committed and never run in CI, only numbers leave a run, and `just bench publish` (ADR 0054) copies no text and no fixture of the set.

### 10. Metrics and logs

- `zoe_vector_search_latency_seconds{storage, backend, way}`, a histogram of the vector side of each query: `way` is `exact`, `filter`, `graph`, `rids`, `tokens` or `parts`.
- `zoe_vector_search_failures_total{storage, reason}`: `unavailable`, `lag`, `packed`, `cleared`, `no_vector`, `unsupported`.
- `zoe_vector_index_bytes{storage, catalog}`: the memory of the indexes of `builtin`, a term of N6.
- `zoe_vector_index_tid_lag{storage, catalog}`: the published tids after the tid of each index.
- One WARN line for a load or a build that does not fit, for an index that stops at its memory, for a rebuild that a pack forces, and for an index that cannot step; one INFO line at the end of a build. A line holds no text, no vector and no token.

### 11. The cards

- ZOE-400: sections 1 to 4: the trait, `builtin`, the search as of a tid, the holder, its steps, the hand-over of the puts, the fingerprint, the cap of pack, the directory, a fork, the memory and the key `vector-graph-rows`. The hand-over needs one call in the follower of ZOE-399.
- ZOE-401: section 5, in `zoe-server`, with the call of the mirror that gives the rows whose security changed; the Qdrant service of the Dagger function `test` and the process of devenv (Q10).
- ZOE-402: sections 6 and 7, the modes `bm25` and the seed included, in `zoe-catalog` and in `protocol/catalog.rs` of `zoe-server`.
- ZOE-403: section 8.
- ZOE-404: the rebuild of section 3 in `zoe catalog rebuild-vectors`, with `--index-only`, and the removal of the files of `vectors/` of the catalogs that it embeds again.
- ZOE-408 and ZOE-409: section 9.

## Consequences

- The store stays the source of truth of the vectors: a backend is a cache, and a change of backend is a rebuild with no call of a provider.
- A Plone search with a vector clause pays the embedding of its query (3.4 to 3.7 ms at the p50, ADR 0072) and the vector side: on 1,000,000 passages, at k = 10, 0.7 to 1.9 ms through the graph of `builtin` and about 10 ms through Qdrant on the machine of the spike. In Qdrant, a prefilter above 4,096 rids and much narrower than its tokens and types costs about 100 ms at k = 10 and 0.4 s at the default depth of 100 on 100,000 passages, and 124 ms at k = 10 on 1,000,000; `builtin` has no such case.
- The holder of `builtin` adds `vector-memory` to the bound of a store. The default of 2 GiB holds about 1,200,000 passages at 384 components; a model of 768 components needs a larger bound past about 600,000 passages.
- The index caps pack while it steps, as a text index does; a stopped provider does not hold pack.
- A stale payload in Qdrant costs recall, never security.
- The reply of `catalog_query` grows by the passages that the plan asks for.
- Known limits: the order of the modes `bm25` and `hybrid` depends on hidden texts, as the order of ZCTextIndex does; `@search` keeps the window of queued indexing, as `searchResults` does.
- The specification changes:
  - the error form of `catalog_query` gains `lag`, `no_vector` and `unsupported`, and a vector clause can give `cleared`;
  - `@search` gains `mode`, `return`, and the keys `mode`, `pending`, `degraded`, `score` (in the mode `vector`) and `passages` of its response;
  - `zoe_vector_search_latency_seconds` gains the labels `storage` and `way`, and three metrics join it;
  - the keys `vector-backend`, `vector-memory`, `vector-graph-rows` (the "configurable size" of `builtin`), `qdrant-url`, `qdrant-api-key-file` and `qdrant-prefix`, which `vector-backend qdrant` needs;
  - the key of a vector in `vectors` is that of ADR 0071;
  - a switch of backend is `zoe catalog rebuild-vectors --index-only`, or the rebuild at the open.

## Alternatives

- **The query vector on the wire.** The client would embed the query. Not taken: the provider lives in the process that holds the store (Q6), and a vector on the wire is 1.5 KB at 384 components that the server must check. A seed names a row instead.
- **A seed that must be a row of the plan.** `similar` with a filter on another type would give nothing. Not taken: the caller checks the seed, and the hits stay inside the rows.
- **A rid list as the only filter of Qdrant.** No over-fetch, but 169 to 204 ms for a prefilter of 120,000 rids on 1,000,000 passages, with a recall of 0.940 to 0.951. Not taken above 4,096 rids.
- **The over-fetch alone, with no token filter.** For a prefilter of 1 %, 178 to 191 of 200 queries ended in parts, at 91 to 167 ms. Not taken when the plan has a security clause.
- **No portal type in the payload of Qdrant.** The prefilter holds the clause on `portal_type` anyway. Not taken: the type narrows the pre-filter of Qdrant, and a pre-filter wider than the prefilter costs rounds of over-fetch.
- **The filtered walk of the graph for every prefilter.** 31 to 33 ms at 1 % on 1,000,000 passages with 128 candidates, against 0.8 to 2.6 ms for the exact search over the prefilter. Not taken under `vector-graph-rows`.
- **The sum or the mean of the passages as the score of a rid.** A long text would win over a short one. Not taken: the best passage.
- **Weighted fusion, or a fusion of the scores.** The scores of BM25 and of a cosine have no common scale. Not taken: reciprocal rank, with no weight; not measured.
- **The index follows the follower of the vectors** (its tid is the position of that follower). A provider that stops would hold pack through the cap. Not taken.
- **No cap of pack.** A clear delta or an unindex removed by a pack before a step leaves the vectors of a dead text in the index. Not taken.
- **`ValueError` for a clause of a bad form**, as ADR 0059, section 9, gives for a plan of a bad form. Not taken: the card ZOE-402 tests `plan`, and an older server gives `plan` to the same clause.
- **A score of BM25 or of the fusion in `@search`.** It tells something of the hidden texts. Not taken: a score in the mode `vector` only.
- **A Python module `zoe.vectors`** (Q13 (b)). Not taken.

## Open points

The human took the recommendation of each point at the acceptance. The decision above follows them.

1. **The candidates of the graph.** (a) 128, or 2k when that is more, which meets the bound of G2 at 1,000,000 passages, at 0.7 to 0.8 ms without a filter (recommended). At the default depth of 100 it gives the vector list of the mode `hybrid` a recall at 100 of 0.918 at 1,000,000 passages; G2 binds k = 10 only. (b) 64, 0.45 to 0.5 ms, with a recall of 0.919 at 1,000,000 passages, under the bound. (c) A setting of the stanza.
2. **The bound of G2.** (a) The mean recall at 10 of each backend at least 0.95 at each prefilter, 95 % of the queries at 0.8 or more, and the exact ways equal to the truth (recommended): each backend answers for itself, and one hard query does not fail a sound graph. (b) The same with a floor on the worst query: the graph of `builtin` gave one query of 200 a recall of 0.2 at 1,000,000 passages. (c) The overlap of the first 10 rids of the two backends at least 0.95: it adds the errors of both graphs, and the runs gave 0.961 at worst.
3. **The query vector of a seed.** (a) The mean of the vectors of its passages, one search (recommended). (b) One search for each passage, fused by reciprocal rank: closer to each part of a long text, at the cost of a search for each passage. Neither was measured.
4. **The passages of the mode `bm25`.** (a) In the reply of the vector clause in the mode `bm25`, by the rule of ADR 0074, section 5, with no score (recommended): `@search` with `return=passages` and the content tools get the same passages from one cut in Rust, with no provider. (b) No mode `bm25`: `@search` cuts the passages in Python, a second copy of the cut of ADR 0071, and ADR 0074 cuts them from `text_info` as it does now. (c) The cut scored by the words of the text clause as the text overlay scores a document: the scores tell something of the hidden texts (ADR 0074).
5. **The text side of the mode `hybrid`.** (a) The text clause as the catalog parses `SearchableText`: a query of words joins them by AND, as the query parser of ZCTextIndex does (recommended): `hybrid` beats `bm25` with either text side, and is not under `vector` with AND. (b) The words joined by OR in the mode `hybrid`: `hybrid` beats `bm25` and stays under `vector` (−0.018, 95 %: −0.041 to +0.005).
6. **float32 in the memory of `builtin`, which decides what the default bound holds.** (a) float32, as measured (recommended): the default of 2 GiB holds about 1,200,000 passages at 384 components and 600,000 at 768, and a larger site raises `vector-memory`. (b) float16: half the memory, so the default holds 1,000,000 passages at 768 components; the cost of its conversion in the exact search was not measured. The stored encoding does not change the quality: float16 and int8 with a scale gave the nDCG at 10 of float32 within 0.001 (finding, section 7).

## Amendment (ZOE-414): a change of the provider

Status: accepted. The human took option (b) on the card ZOE-414 (#905), which the build of ZOE-399 (#900) found. It changes no on-disk format, no wire protocol, no public Python API and no key. Section 3 ("The fingerprint") gains the rules below for both backends. The rest of the record does not change.

ADR 0072, open point 5 (a), puts the fingerprint of the provider in the name of the consumer of the follower (`zoe.vectors/<catalog>/<model>/<policy fingerprint>/<provider fingerprint>`). So a change of the provider behind a model id, with the same policy, makes a new consumer, and the follower runs a pass that embeds every live text again, with no skip and no copy, and puts each under the key of its delta. Section 3 has the index record the fingerprint of the policy only, and while that fingerprint is the fingerprint of the policy, the drain upserts only the puts of the pending keys. So the index kept the old vectors of each text that did not change until it loaded again from the store, and a query vector of the new provider ranked vectors of the old one.

1. **The provider of an index.** (The amendment of ZOE-473 replaces this item.) Each put that the follower hands to the holder names the fingerprint of its provider, as the name of the consumer does. At each load (from its file, from the head of its backend, or from the store), an index records the provider of its vectors: the provider in the name of the live consumer of the follower for its catalog, its model and the fingerprint of its policy. With no such consumer, or more than one, it records none. The record lives in memory only: the file of `builtin` and the metadata of a collection of `qdrant` do not change.
2. **The drop.** A put of another provider than the one that the index records drops the index. A query that started before the drop ends first. Then the backend drops every vector: `builtin` empties its matrix and its graph and removes its file in `vectors/`, and `qdrant` deletes the collection. The index drops its cap of pack and its pending keys. So an open after a crash finds no file and no collection, and loads from the store. A dropped index does not step, does not refresh its labels and writes no file: it follows the commits with no read.
3. **The search while the index is dropped.** Each rid of the prefilter is a replaced rid (section 2, step 3): the holder reads its live text at the snapshot and the vectors of that delta, and scores each passage. So the exact search answers, as it answers for a missing graph (section 4), over the vectors of the store at the snapshot, old and new. The way is `exact`. The pending count is the count of the rids of the prefilter whose live text is pending. More than 10,000 rids in the prefilter fail with `lag`, as section 2 says, and the mode `hybrid` then gives its text side alone with `vx: lag`.
4. **The load after the pass.** After each step, the holder reads the consumers of the follower. When the live consumer for the model and the fingerprint of the policy has another provider than the index records, the pass of the follower for that provider ended: its subscribe unsubscribed the consumer of the old provider. The index drops its vectors, when it did not yet, then loads again from the vectors of the store at the last published tid, as an open with no file does, and records the new provider. Until that load ends, the queries take the search of item 3. An index that recorded no provider takes the provider of the consumer with no load: during the pass, its fingerprint was not that of the policy, so the drain upserted each put.
5. **`qdrant`.** The same rules hold for an index of `qdrant` in `zoe serve`. After the pass, its collection holds no point of the old provider.
6. **An embed with no server.** (The amendment of ZOE-473 ends this limit.) `zoe catalog rebuild-vectors` without `--index-only` embeds the texts again while no holder runs, and leaves the consumer of its provider alone. The next open of `zoe serve` cannot tell the provider of the points of a collection of `qdrant`, whose metadata holds the fingerprint of the policy only. So after such a run with another provider, the operator runs `zoe catalog rebuild-vectors --index-only --vector-backend qdrant`, as section 3 says for a switch of backend. `builtin` needs no such run: the command removes the files of `vectors/` of the catalogs that it embeds.
7. **The logs.** One WARN line when a put of another provider drops an index, and one INFO line when the index loads again after the pass.

### Consequences of the amendment

- After a change of the provider behind a model id, a search gives only vectors of the new provider once the pass of the follower ends and the load from the store ends.
- During the pass, the vector side reads the store for each rid of the prefilter, and fails with `lag` past 10,000 rids. A query with more rows than that in its prefilter gets the text side alone in the mode `hybrid` until the load after the pass ends.
- A change of the provider costs one load of the index from the store after the pass: for `qdrant`, an upload of every point.
- The put of the hand-over gains the fingerprint of its provider, and the counts of an index gain the state `dropped`.
- The specification ("Retrieval, `zoe-vectors`", items 3 and 5) says so.

### Alternatives of the amendment

- **(a) The index records the fingerprint of the policy and of the provider**, in the file of `builtin` and in the metadata of a collection, and the drain upserts each put during the pass. The index would step during the pass with no read of the store for each rid, and an open after an embed with no server would see the change for `qdrant` too. Not taken: the human chose (b). It changes what the file and the collection hold.
- **(c) No change, documented.** The index keeps vectors of the old provider until it loads again from the store. Not taken.
- **A drop at the open, from the provider that the host configures.** The holder does not know the identity of an ONNX model before the thread of the follower reads its files. Not taken: the put names its provider.

## Amendment (ZOE-473): the fingerprint of an index covers its provider

Status: accepted, option (a) of the card ZOE-473 (#1021). It changes no on-disk format of the store, no wire protocol, no public Python API and no key. It replaces item 1 of the amendment of ZOE-414, ends the limit of its item 6, and amends section 3 ("The fingerprint"), section 4 ("The directory" and "A fork") and section 5 ("The collection").

The record of the provider of an index was in memory only. A process can stop after the pass of a new provider and before the holder takes a put of it, or after a drop that Qdrant did not make. The next open then took the file or the collection of the old provider, and a query vector of the new provider ranked its vectors.

1. **The value.** The head of the file of `builtin` and the metadata of a collection keep their fields. The fingerprint there is now the xxh3-64 hash, seed 0, of the fingerprint of the policy in 8 bytes, then the fingerprint of the provider in 4 bytes, both big-endian. The provider is the one in the name of the live consumer of the follower for the catalog, the model and the policy. The value is 0, which no open takes, while there is no such consumer, and while the rows of the follower name more than one provider of the model.
2. **The open.** An open computes the value from the policy and from the provider of that consumer. With no such consumer, it takes the only provider that the rows of the follower name for the model. A file or a collection with another value does not serve, and the index loads from the store, as for another policy.
3. **The record in memory** stays. It tells a change of the provider, which drops the index, from a change of the policy, whose puts the drain upserts.
4. **An embed with no server** with another provider needs no run of `--index-only` for `qdrant`: the next open of `zoe serve` loads the collection from the store. `--index-only` writes the value that the open computes.
5. **A fork.** A fork with rows of its own for the model computes the value from them, for its own file and for that of each base. A new fork has none (ADR 0064, section 11): it takes the value for the file of a base from the rows of that base and of each base above it, as they are at the open, because it reads the vectors of all of them. `Store::fork_base_consumers` of `zoe-core` gives these rows. The index records the provider of the file that it opens on, so a put of another provider drops it. The base can go on after the fork. A base that changed its provider gives another value, a base in the middle of a pass gives 0, and a file with a tid after the fork tid does not serve. In these cases that file does not serve, and with no other file the index loads from the store. The own file of a fork with no row does not serve either: the next open takes the file of the base again.

Consequences:

- The first open after an upgrade to this build loads each index from the store once. For `qdrant`, that is an upload of every point.
- A new fork still opens on the file of its base (item 5). While its base is in the middle of a pass, it loads them from the store, with the vectors of both providers that the fork reads there.
- Known limit: a collection whose drop fails keeps its value. The provider can go from A to B and back to A while Qdrant does not answer, from the drop until the process that ran the pass of A stops. The next open then takes the collection, which can hold a vector of B that a step put before the drop. `zoe catalog rebuild-vectors --index-only --vector-backend qdrant` repairs it.
- Known limit: a base that changes its provider while a fork is open changes the vectors that the fork reads from it. The index of the fork keeps those of the provider that it records.

Alternatives, not taken: a new fork loads each index from the store until its own follower ends a pass, which makes the open of every fork slower; the follower keeps its marks until the holder confirms the drop, so each start embeds every text again while Qdrant does not answer; no change, documented.
