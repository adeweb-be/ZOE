# 0073. The vector index and hybrid search: the trait `VectorIndex`, the backends `builtin` and `qdrant`, the vector clause of `catalog_query`, the fusion by reciprocal rank, and `@search`

Status: proposed. Card ZOE-392, a spike (finding: `docs/spikes/vector-index-and-hybrid-search.md`; prototype: branch `spike/ZOE-392` at `ce250c6`). This record gives the trait of a vector index, the backend `builtin` and the backend `qdrant`, the search as of a tid, the index holder and its cap of pack, the vector clause of a plan of `catalog_query` and the passages of its reply, the fusion of the text clause and the vector clause, `@search` with `mode` and `return`, and the measures of G2 and G3 (F21 and F20; "Retrieval, `zoe-vectors`", items 3 and 4, and its table of backends; "Testing of retrieval"). It records the decisions Q1 (b), Q6 (a), Q8 (a), Q9 (a), Q10 (a), Q12 (a) and Q13 (a) of the plan of phase 8 (#850). It changes the wire protocol: a clause of the plan and keys of the reply of `catalog_query` (an amendment of ADR 0059, section 8: section 6 below). It adds a public Python API: the parameters `mode` and `return` of `@search` and the keys of a backend. It builds on ADR 0071 and ADR 0072, both proposed. The section "Open points" lists what the human decides at the acceptance.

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

- The plan and the reply of `catalog_query` (ADR 0059, section 8), and the text clause (ADR 0060, section 12): the other clauses of the plan run first, and their rows are the filter of the text clause; the smaller side drives the filter; the reply gives `sc`, an integer score of each rid; a failure of the clause gives the error form `{"tid", "e", "why"}`.
- The text overlay (ADR 0060, section 13): the documents that changed between the tid of the index and the snapshot leave the result of the index, and their texts at the snapshot answer for them. The cap of pack of a text index (ADR 0060, section 4): pack rules 2 and 4 remove a clear delta and an unindex that is the newest delta of its key.
- The security index (ADR 0061). `searchResults` of CMFPlone adds `allowedRolesAndUsers` and `effectiveRange` to each query, so the plan of every search of Plone holds the security clause.
- ADR 0071 (proposed): a passage is two byte offsets into the text of a text delta; a vector is a row of `vectors`, keyed by the key of its delta, the model and the number of the passage; `Store::vectors` reads the vectors of one delta and `Store::vectors_as_of` those of a whole index as of a tid; the follower of the vectors puts them and keeps its position as a named consumer of the feed; a pending text is computed at the read. It leaves to this record whether a vector index outside the store holds a cap of pack.
- ADR 0072 (proposed): the provider of the first model of the policy embeds the text of a query, with a deadline of 5 s, no retry, and the reason "busy" past `embed-concurrency`. It leaves to this record what a query does with the reason.

## Decision

### 1. The trait

`zoe-vectors` gives the trait and its types. The trait is synchronous: `zoe-vectors` links no tokio.

```rust
/// The key of a rid: the rid with its sign bit flipped, so keys sort as
/// rids sort, as in the keys of `text_deltas` and `vectors`.
pub fn key(rid: i32) -> u32;

/// The rows that a search may give: every row, or the keys of a bitmap.
pub enum Prefilter<'a> { All, Rids(&'a RoaringBitmap) }

pub struct Want { pub k: usize, pub passages: usize }
pub struct PassageHit { pub n: u32, pub score: f32 }
pub struct Hit { pub rid: i32, pub tid: u64, pub score: f32, pub passages: Vec<PassageHit> }
/// The vectors of the live text of one rid, one for each passage in order,
/// with the tid of its delta.
pub struct Text { pub rid: i32, pub tid: u64, pub vectors: Vec<Vec<f32>> }
pub enum IndexError { Unavailable(String), Invalid(String) }

pub trait VectorIndex: Send + Sync {
    fn backend(&self) -> &'static str;
    /// The tid up to which the index holds the live texts, or `None`
    /// before its first build ends.
    fn tid(&self) -> Option<u64>;
    /// Replace every vector of each rid.
    fn upsert(&self, texts: &[Text]) -> Result<(), IndexError>;
    fn delete(&self, rids: &[i32]) -> Result<(), IndexError>;
    /// Record that the index holds every live text up to `tid`.
    fn advance(&self, tid: u64) -> Result<(), IndexError>;
    /// The best `want.k` rids inside `prefilter`, each with its best
    /// `want.passages` passages.
    fn search(&self, vector: &[f32], want: Want, prefilter: Prefilter<'_>)
        -> Result<Vec<Hit>, IndexError>;
    /// Replace the whole index with `texts`, the live texts at `tid`.
    fn rebuild(&self, texts: &mut dyn Iterator<Item = Text>, tid: u64) -> Result<(), IndexError>;
    fn len(&self) -> usize;
}
```

- One index serves one catalog, one text index of its policy and one model. The index holder of the store (section 3) keeps one for each model of the policy (ADR 0071, section 2), so the switch to a new first model needs no build at the switch. While two models live, the memory of the indexes is double, as the table is.
- The score of a passage is the dot product of the query vector and the vector of the passage. The holder makes each vector unit length before an upsert, and the query vector before a search, so the score is the cosine. The score of a rid is the score of its best passage. A search gives its hits by score, then by rid descending.
- A search gives only rids of its prefilter. This is a rule of each backend. The vector clause drops each hit outside the rows of the plan too (section 6), so a backend that breaks the rule gives a short page, never a refused row.
- `Prefilter::All` serves the tests and the tools. A query of `catalog_query` always gives the rows of its plan at its snapshot, also for a plan with no other clause: its prefilter is every row of the version of the query, so a hit never names a rid that the snapshot does not hold.
- `Unavailable` is a backend that does not answer or an index that builds. `Invalid` is a vector of another dimension.
- `builtin` lives in `zoe-vectors`. `qdrant` lives in `zoe-server`, which links qdrant-client: a search runs on a thread of the read pool and waits on the gRPC call through a handle of the runtime of the server. So `zoe-py` links no qdrant-client and no tonic of its own (`cargo tree -p zoe-py -e normal`), and ADR 0035 holds.

### 2. The search as of a tid

A query has the exclusive tid T, as `loadBefore`: its snapshot is the last commit before T. The index holds the live texts at its tid I. The holder answers the vector side of the query in five steps:

1. An index with no tid (its first build runs) makes the query wait for it, at most `catalog-wait`, then fail with `unavailable`.
2. **The replaced rids** are the rids of the text index with a text delta after the older and up to the newer of I and the snapshot, from `Store::text_changed`. A clear delta of the text index in that range replaces every rid of the index. These are the rids whose live text can differ between the index and the snapshot, with the index behind or ahead. More than 10,000 replaced rids fail the query with `lag`.
3. The index searches the prefilter less the replaced rids.
4. For each replaced rid of the prefilter, the holder reads its live text at the snapshot and the vectors of that delta (ADR 0071, section 5), and scores each passage. A rid with no live text gives no hit. A rid whose live text has no vector of the model is pending.
5. The hits of steps 3 and 4 merge by score, then by rid descending, and the first k stay.

So the vector side gives the hits of the live texts at the snapshot, whatever the tid of the index, as the text overlay does for the text clause. A snapshot at or before `pack_watermark` fails with `packed`: pack removed deltas that would give its texts.

**Pending.** The holder keeps the keys of the rids whose live text at I has no vector of the model. The pending count of a query is the count of these keys in the prefilter less the replaced rids, plus the pending replaced rids of step 4. The reply gives it (`pd`, section 6). A follower that is behind is no failure: its texts are pending, and the count says how many.

**A test storage and a transaction.** The rids of the staged texts of a text clause (`st`), and every rid of a text index in `cl`, leave the vector side and count as pending: their texts have no vectors. A plan with a vector clause and no text clause takes them from the staged texts that the client sends in the vector clause (`st`, as in the text clause).

### 3. The index holder, its steps and its cap of pack

The index holder of a store keeps the vector indexes of its catalogs. It runs in the process that holds the lock of the store, in both modes (Q6), as the text index and the follower of the vectors do. It starts with a store that holds a policy in `zoe.vectors`, never at import.

- **The steps.** The holder follows the published tids in a thread of its own, as the text index does (ADR 0060, section 10): every 500 ms, or after 10,000 deltas, it steps from I to L, the last published tid. For each rid with a delta of the text index after I and up to L, it reads the live text at L and its vectors: vectors give an upsert; no live text gives a delete; a live text with no vector gives a delete and a pending key. Then it advances to L. So the index follows the commits, not the follower: a follower that stops does not stop the index, and its texts are pending.
- **The puts.** The follower hands each put to the holder in the same process: the catalog, the text index, the rid, the tid of the delta and the model. When the delta is the live delta of a pending key of the index, the holder upserts it and drops the key. Else the put changes nothing: a later step reads that delta, or a later delta replaced it.
- **The open.** At its open, the holder reads the vectors of the live delta of each pending key of the index, so a put that a crash kept from the hand-over is not lost.
- **The cap of pack.** The holder caps pack at the tid of each index while that index steps, as a text index does (ADR 0060, section 4). Pack rules 2 and 4 remove a clear delta and an unindex that is the newest delta of its key: without the cap, a step after such a pack would keep the vectors of a dead text. This answers the question of ADR 0071, section 6. Because the index follows the commits and not the follower, a provider that stops does not hold pack. An index that cannot step (Qdrant does not answer) drops its cap; when it steps again with its tid at or before the pack watermark, the holder rebuilds it from the store (sections 4 and 5).
- **The rebuild** reads `Store::vectors_as_of` at a tid and calls `rebuild`: no provider, no Plone. `zoe catalog rebuild-vectors` (ZOE-404) and a change of backend use it.

### 4. The backend `builtin`

- **What it holds.** The vectors of the index as float32 in one matrix, the rows of each rid, a map from each key to its rid, the graph, and the pending keys.
- **The exact search** computes the dot product of the query and each row, with NEON on aarch64, with AVX2 and FMA on x86-64 when the processor has them (checked once at run time), and with a portable loop of 16 sums otherwise. Below 20,000 rows the index has no graph and every search is exact: about 0.5 ms at 384 components on the machine of the spike.
- **The graph** is HNSW: 16 links in the upper levels, 32 in level 0, 100 candidates at the build, and the level of a node from a hash of its row, so a build with the same rows on one thread gives the same graph. The build runs on `threads` threads with one lock for each node, then freezes level 0 into one flat array. A search walks it with at least 128 candidates, or 2k when that is more, and doubles them while it finds fewer than k rids, up to 4,096; then it scores the passages of each candidate rid exactly. These are fixed values, not settings.
- **A filtered search** takes one of two ways, chosen by the size of the prefilter, as the smaller side drives the text clause:
  - the exact search over the rows of the rids of the prefilter, when the prefilter holds fewer than 20,000 rows (its rids times the mean rows of a rid);
  - else the walk of the graph that goes through every node and keeps only the nodes of the prefilter. A refused node is a step of the walk, never a hit.
  On 1,000,000 passages, a prefilter of 1 % takes 0.8 to 2.6 ms by the first way and 18 to 19 ms by the second; one of 30 % takes 40 to 45 ms by the first and 1.1 to 1.9 ms by the second (finding, section 8).
- **The changes.** The graph never changes after its build. An upsert appends the rows of the rid to a tail, which a search scans exactly, and marks the old rows dead; a delete marks them dead. When the tail passes 20,000 rows and a tenth of the rows of the graph, the holder builds a new graph in the background, under the one-build lock of the process (ADR 0059, section 2), and swaps it in at one step.
- **The directory.** The index of each catalog, text index and model lives in `vectors/<oid>/` of the store directory, `<oid>` as 16 lowercase hexadecimal digits, in one file named by the xxh3-64 hash of the text index and the model: the matrix, the rows of each rid with the tid of its delta, the graph, the pending keys and the tid of the index, with an xxh3-64 checksum of each block. It is a cache outside N13, as `text/` is (ADR 0060, section 10). At the open, a missing file, a file whose checksum fails, a file of other fixed values or of another dimension, and a tid at or before the pack watermark or after the last tid of the store, start a rebuild from the store in the background; else the open reads the file and steps from its tid. The holder writes the file after each build and at a clean close, never at each step. Only the process that holds the lock of the store writes `vectors/`. A read-only open uses a file that the open would not rebuild and builds in memory otherwise, with no write. A backup holds no `vectors/`.
- **A fork** builds an index of its own, in `vectors/` of its folder, from the vectors of its view, in the background at its open; its queries wait for it as in section 2, step 1. An index of a fork never reads or writes `vectors/` of its base.
- **The memory** (N6). The indexes of a store hold at most `vector-memory` bytes, 2 GiB by default: the matrix, 4 bytes for each component of each row (1.54 GB for 1,000,000 passages of 384 components), and the graph, about 141 bytes for each row (141 MB). A build that would pass the bound does not start, logs one WARN line, and the queries of its index fail with `unavailable`. `vector-memory` is a term of the bound of N6 for each store with a policy.

### 5. The backend `qdrant`

- **Where.** `zoe serve` only (Q6). `<zoe>`, `zoe://` and `zoe.Storage` refuse `vector-backend qdrant` at the open with a usage error that names `zoe serve`.
- **The collection.** One collection for each catalog, text index and model, named `<prefix>-<oid>-<hash>`: `qdrant-prefix`, which defaults to the name of the storage; the oid of the catalog as 16 hexadecimal digits; the xxh3-64 hash of the text index and the model as 16 hexadecimal digits. The prefix must be unique among the stores that share one Qdrant. The metadata of the collection holds the tid of the index, the model, the dimension and the fingerprint of the policy (ADR 0071, section 2); another model, dimension or fingerprint starts a rebuild. The distance is the dot product, the graph has 16 links and 100 candidates at the build, and a search asks for 64 candidates.
- **A point** is one passage. Its id is the key of the rid in the high 32 bits and the number of the passage in the low 32 bits. Its payload is the rid (an integer field with an index), the tid of its delta, the number of the passage, and the tokens of `allowedRolesAndUsers` of the rid (a keyword field with an index), resolved by the mirror at the tid of the step that wrote it (ADR 0061). The portal type of the specification is not in it: the prefilter of the plan holds the clauses on `portal_type`.
- **A search** groups the points by rid, with as many points in each group as the clause asks passages, and always ends with the check: a hit whose rid is not in the prefilter goes. It takes one of three ways:
  - a prefilter of at most 4,096 rids goes to Qdrant as a filter on the rid, with no over-fetch;
  - else, a plan with a security clause gives Qdrant its tokens as a filter (a point with one of the tokens of the principal), and asks for 4 times k rids. When fewer than k rids pass the check and Qdrant gave a full page, it asks again with 4 times as many, at most 3 times (4k, 16k, 64k). A plan without a security clause (a tool of the ops role, a test) does the same with no filter;
  - when the third time still comes back short, the prefilter goes to Qdrant in parts of 4,096 rids, each a search of k with the filter on the rid, and the hits of the parts merge.
  These are fixed values, not settings. On 1,000,000 passages the tokens and the check took 10 ms at the p50 for a prefilter of 30 % or 1 %; a list of 120,000 rids took 188 to 204 ms (finding, section 3).
- **A row whose security changed after its upsert.** At each step the holder asks the mirror for the rows whose resolved `allowedRolesAndUsers` changed, and writes their tokens again (`set_payload`, no vector). Meanwhile the payload is stale both ways: a token that the row lost lets the pre-filter pass the point, and the check against the rows of the plan drops it; a token that the row gained keeps the point out of the pre-filter, a missing hit until the step. So a stale payload costs recall, never a refused row.
- **Qdrant does not answer.** The vector side fails with `unavailable`, never with a result that skipped the check; the mode `hybrid` gives its text side (section 6). The index cannot step and drops its cap (section 3). When Qdrant answers again, the holder steps from the tid of the collection, or rebuilds it when that tid is at or before the pack watermark. On the machine of the spike, a rebuild of 1,000,000 passages uploaded in 28 s and Qdrant indexed them in 272 s.
- **The keys.** `vector-backend` (`builtin` or `qdrant`, default `builtin`) and `vector-memory` (section 4) are keys of `<zoe>`, `zoe://`, `zoe.Storage` and `zoe serve`. `qdrant-url` (the gRPC address), `qdrant-api-key-file` (a file that holds the key; the key never goes into a configuration file or a log) and `qdrant-prefix` are keys of `zoe serve` only: of `<zoe-server>`, its configuration file and its options. Their faces follow ADR 0072, section 8.

### 6. The vector clause and the reply (amendment of ADR 0059, section 8)

A plan holds at most one vector clause:

```text
clause  = ... | {"k": "e", "i": index | nil, "q": text | nil, "seed": rid | nil,
                 "m": "vector" | "hybrid" | "bm25", "n": depth, "ps": passages,
                 "c": constant | nil, "st": [staged...]}
reply   = {"tid": tid, "r": rids, "sc": scores, "n": len, "a": actual_result_count,
           "rows": ..., "paths": ..., "ps": [[passage...]...] | nil,
           "pd": pending | nil, "vx": reason | nil}
        | {"tid": tid, "e": error, "why": text}
        | {"tid": tid, "f": reason, "why": text}
passage = [index, number, start, end, score, text]
```

- `i` names the text index whose passages the clause searches; nil is the first index of the policy.
- `q` is the text of the query: the server embeds it with the provider of the first model of the policy (ADR 0072, section 10). `seed` is a rid: the query vector is the mean of the vectors of the live text of that rid at the snapshot, made unit length, and no vector crosses the wire (the content tool `similar`, ADR 0074). A clause has exactly one of `q` and `seed`.
- `m` is the mode. `vector` ranks by the vectors alone, and its plan holds no text clause. `hybrid` fuses the text clause of the plan and the vectors (section 7). `bm25` searches no vector and needs no provider: it asks only for the passages of the hits of the text clause of the plan.
- `n` is the depth of each list, from 1 to 1,000, 100 by default. `ps` is the most passages of each rid of the page, from 0 to 16, 0 by default. `c` is the constant of the fusion, 60 by default. The mode `bm25` reads neither `n` nor `c`. `st` holds the staged texts of a plan with no text clause (section 2), as the text clause holds them.
- A plan with two vector clauses, a mode or a value out of its range, `hybrid` or `bm25` without a text clause, `vector` with one, and `seed` with a mode other than `vector` are malformed: `ValueError`.
- **Security.** The other clauses of the plan run first. Their rows, with the security clause and `effectiveRange` among them, are the prefilter of the vector side and the filter of the text side, so no refused row is ranked, in any mode and with any backend. The server drops each vector hit outside these rows. A seed outside them gives an empty reply, as a seed that does not exist does; the seed itself leaves the prefilter.
- **The order.** With no sort, the hits come by score, then rid descending. `sc` holds the cosine times 10^6 in the mode `vector`, the fused score times 10^9 in the mode `hybrid`, and the score of the text clause in the mode `bm25`. With a sort, the hits are a set in the order of the sort, as for the text clause, and `sc` is absent. `a` is the number of hits: at most `n` in the mode `vector`, at most 2n in the mode `hybrid`.
- **The passages.** `ps` gives, for each rid of `r`, at most `ps` passages, best first: the text index, the number of the passage, its byte offsets, its score (the cosine times 10^6, or the score of the words of the text clause in the mode `bm25`), and its text, the slice of the live text of its delta at the snapshot. A rid of the page that the vector side did not give (a hit of the text side alone) gets its passages from its vectors, one read of the store each. A pending rid, a hit of the text side alone in the mode `hybrid`, gets the passages of the cut of the policy (ADR 0071, section 1), with no score. In the mode `bm25`, the passages of each rid are the cut of the policy, from its vectors when it has them, scored by the words of the text clause as the text overlay scores a document (ADR 0060, section 13); a catalog with no policy takes the cut of version 1 with its defaults. A text leaves the server only for a rid of the rows of the plan. The passages count toward the cap of a reply (16 MiB, ADR 0060, section 12): a reply that would pass it fails with `too_large`.
- `pd` is the pending count of section 2; `vx` is the reason of a failure of the vector side in the mode `hybrid`.

**The failures.** A failure of the vector side gives the error form in the mode `vector` and the text side alone, with `vx`, in the mode `hybrid`. The Python path has no vector search, so the vector side never gives a fallback (`f`):

| Case | mode `vector` | mode `hybrid` |
| --- | --- | --- |
| no policy, no index for the text index and the model, an index that builds past `catalog-wait`, a backend that does not answer, a build past `vector-memory` | `unavailable` | `vx: unavailable` |
| the provider gives `Unavailable`, `Invalid`, a refusal, the reason "busy" or "time-out" (ADR 0072, section 1) | `unavailable`, with the reason of the provider in `why` | `vx: unavailable` |
| the follower is behind | no failure: the hits of the vectors that exist, and `pd` | the same |
| more than 10,000 replaced rids | `lag` | `vx: lag` |
| a snapshot at or before `pack_watermark` | `packed` | `packed`, from the text clause |
| a seed in the rows with no vector at the snapshot | `no_vector` | (no seed in this mode) |
| an encrypted store (Q8) | `unsupported` | the text clause gives `f: unsupported` (ADR 0060, section 12) |
| a catalog without a text index in `zoe.text` | `unavailable`: no text delta, so no passage | the text clause gives `unavailable` |
| a test storage | the base answers; the staged texts count as pending (section 2) | the same; the text side holds the staged texts |

`zoe.plone` raises `zoe.storage.Unavailable` for `unavailable`, `lag` and `no_vector`, `ReadConflictError` for `packed`, as for the text clause, and `zoe.storage.Unsupported` for `unsupported`. On a fallback `f` of a plan with a vector clause, it runs the search with no vector clause on the Python path in the mode `hybrid` and `bm25`, and gives the reason as `degraded`; in the mode `vector` it raises `Unavailable`.

The other items of ADR 0059, section 8, do not change. The text clause keeps its form; the reply keeps `r`, `n`, `a`, `rows` and `paths`.

### 7. The fusion

- The fused score of a rid is the sum over the two lists of 1 / (c + rank), the rank from 1, each list cut at its first `n` hits. c is 60 by default.
- The text list is the hits of the text clause inside the rows of the plan, by its score then rid descending (ADR 0060, section 12). The vector list is the hits of the vector side, by cosine then rid descending.
- Ties of the fused score go by rid descending, as the text clause orders its ties.
- A rid in both lists comes before a rid at the same rank in one list.
- On the stand-in set, with the text side as the query parser of ZCTextIndex reads a query of words (joined by AND): nDCG at 10 of 0.416 for `hybrid`, 0.397 for `vector` and 0.197 for `bm25`; with the words joined by OR, 0.379, 0.397 and 0.313 (finding, section 7). A depth of 20 gives the same nDCG at 10 and a recall at 100 of 0.62 in the place of 0.77: the depth bounds the recall.

### 8. `@search`

- `zoe.plone` overrides the service `@search` of plone.restapi for its browser layer, with the same name. The service keeps every parameter of the stock service, and its response, and adds two:
  - `mode`: `bm25`, `vector` or `hybrid`. Without it, the service is the stock service. With `vector` or `hybrid`, the text of the query is the value of `SearchableText`; a request without it is a `BadRequest`.
  - `return=passages`: each item gets `passages`, at most 3, each with `index`, `start`, `end`, `score` and `text`.
- The service calls `portal_catalog.searchResults` as the stock service does, so `searchResults` adds `allowedRolesAndUsers` and `effectiveRange` (unless the user may see inactive content). It gives the clause to the hook of `Catalog.search` in a context variable around that call, and the hook adds the vector clause to the plan: ZCatalog drops a key of a query that names no index, so the clause cannot travel in the query. The hook gives the scores and the passages of the reply to the service in the same variable.
- The response: each item gets `score` (the integer of `sc`); with `return=passages`, `passages`. The response gets `mode`, `pending` (the `pd` of the reply), and `degraded` (the reason) when the mode `hybrid` gave its text side alone. `items_total` is the number of hits; the batch parameters work as in the stock service.
- In the mode `vector`, a failure answers 503 with the reason; `packed` raises `ReadConflictError`, and Zope retries the request.
- A site turns the vectors on with the profile `zoe.plone:vectors` (ZOE-403), which writes the policy of its catalog (ADR 0071, section 2).

### 9. The measures of G2 and G3

- **G2: "builtin and qdrant agree on top-k".** On a fixed corpus and fixed queries, the truth of each query is the exact search of `builtin` inside the prefilter. The measures: the recall at 10 of `builtin` as it answers (each way that it picks), and of `qdrant`, against the truth; the overlap of the first 10 rids of the two backends; for prefilters of none, 30 % and 1 % of the rids. **The bound:** the mean of each recall at least 0.95 at each prefilter, and the exact ways equal to the truth, rid for rid. On the corpus of the spike, at 100,000 and 1,000,000 passages: `builtin` with 128 candidates, by the way that it picks, 0.961 to 1.000; `qdrant` with 64 candidates, by the ways of section 5, 0.975 to 1.000 (finding, section 4). With 64 candidates, the graph of `builtin` gave 0.919 at 1,000,000 passages: hence 128.
- **G3: "hybrid beats BM25".** On the stand-in set (Q9), with the model of the runs (ADR 0072), the measures are nDCG at 10 and recall at 100 of `bm25`, `vector` and `hybrid`, with the same text side. **"Beats" means:** the mean nDCG at 10 of `hybrid` is higher than that of `bm25`, with the lower end of the 95 % interval of a paired bootstrap of the difference over the queries above 0, and the recall at 100 of `hybrid` is not lower. On the stand-in: +0.103 (95 %: +0.078 to +0.127) with the words joined by AND, +0.067 (+0.048 to +0.085) with OR (finding, section 7).
- The stand-in set: the BEIR form of the CQADupStack part on the administration of web sites, 17,405 documents, 506 queries and 1,395 relevance judgements. Its texts carry CC BY-SA 3.0, the licence of the site that it copies. `just bench vectors` downloads it into `target/` and loads it as the documents of a synthetic site with `ZoeTextIndex` (ZOE-408, ZOE-409). It is never committed and never runs in CI.

### 10. Metrics and logs

- `zoe_vector_search_latency_seconds{storage, backend, way}` of the specification, a histogram of the vector side of each query: `way` is `exact`, `filter`, `graph`, `rids`, `tokens` or `parts`.
- `zoe_vector_search_failures_total{storage, reason}`: `unavailable`, `lag`, `packed`, `no_vector`, `unsupported`.
- `zoe_vector_index_bytes{storage, catalog}`: the memory of the indexes of `builtin`, a term of N6.
- `zoe_vector_index_tid_lag{storage, catalog}`: the published tids after the tid of each index.
- One WARN line for a build that does not fit, for a rebuild that a pack forces, and for an index that cannot step; one INFO line at the end of a build. A line holds no text, no vector and no token.

### 11. The cards

- ZOE-400: sections 1 to 4: the trait, `builtin`, the search as of a tid, the holder, its steps, the hand-over of the puts, the cap of pack and the directory.
- ZOE-401: section 5, and the Qdrant service of the Dagger function `test` and the process of devenv (Q10).
- ZOE-402: sections 6 and 7 in `zoe-catalog` and in `protocol/catalog.rs` of `zoe-server`.
- ZOE-403: section 8.
- ZOE-404: the rebuild of section 3 in `zoe catalog rebuild-vectors`.
- ZOE-408 and ZOE-409: section 9. The test of G2 in CI reads both backends, and `qdrant` lives in `zoe-server`: it is `crates/zoe-server/tests/backends_agree.rs`, not a test of `zoe-vectors` as the plan names it.

## Consequences

- The store stays the source of truth of the vectors: a backend is a cache, and a change of backend is a rebuild with no call of a provider.
- A Plone search with a vector clause pays the embedding of its query (3.4 to 3.7 ms at the p50, ADR 0072) and the vector side: on 1,000,000 passages, 0.7 to 1.9 ms through the graph of `builtin` and about 10 ms through Qdrant on the machine of the spike.
- The holder of `builtin` adds `vector-memory` to the bound of a store: 1.7 GB for 1,000,000 passages of 384 components, twice as much at 768.
- The index caps pack while it steps, as a text index does; a stopped provider does not hold pack.
- A stale payload in Qdrant costs recall, never security.
- The reply of `catalog_query` grows by the passages that the plan asks for.
- The specification changes: the backend `qdrant` carries no portal type, and the key of `vectors` is that of ADR 0071.

## Alternatives

- **The query vector on the wire.** The client would embed the query. Not taken: the provider lives in the process that holds the store (Q6), and a vector on the wire is 1.5 KB at 384 components that the server must check. A seed names a row instead.
- **A rid list as the only filter of Qdrant.** No over-fetch, but 188 to 204 ms for a prefilter of 120,000 rids on 1,000,000 passages. Not taken above 4,096 rids.
- **The over-fetch alone, with no token filter.** For a prefilter of 1 %, 178 to 191 of 200 queries ended in parts, at 91 to 167 ms. Not taken when the plan has a security clause.
- **The filtered walk of the graph for every prefilter.** 18 to 19 ms at 1 % on 1,000,000 passages, against 0.8 to 2.6 ms for the exact search over the prefilter. Not taken under 20,000 rows.
- **The sum or the mean of the passages as the score of a rid.** A long text would win over a short one. Not taken: the best passage.
- **Weighted fusion, or a fusion of the scores.** The scores of BM25 and of a cosine have no common scale. Not taken: reciprocal rank, with no weight; not measured.
- **The index follows the follower** (its tid is the position of the follower). A provider that stops would hold pack through the cap. Not taken.
- **No cap of pack.** A clear delta or an unindex removed by a pack before a step leaves the vectors of a dead text in the index. Not taken.
- **A Python module `zoe.vectors`** (Q13 (b)). Not taken.

## Open points

The human decides these at the acceptance. Each has a recommendation; the decision above follows it.

1. **The candidates of the graph.** (a) 128, which meets the bound of G2 at 1,000,000 passages, at 0.7 to 0.8 ms without a filter (recommended). (b) 64, 0.45 to 0.5 ms, with a recall of 0.919 at 1,000,000 passages, under the bound. (c) A setting of the stanza.
2. **The bound of G2.** (a) 0.95 for each mean recall at 10, at each prefilter, with exact ways equal to the truth (recommended). (b) The overlap of the first 10 rids of the two backends at 0.95: it adds the errors of both graphs.
3. **The query vector of a seed.** (a) The mean of the vectors of its passages, one search (recommended). (b) One search for each passage, fused by reciprocal rank: closer to each part of a long text, at the cost of a search for each passage. Neither was measured.
4. **The passages in the mode `bm25`.** (a) The cut of the policy, scored by the words of the text clause, with no provider (recommended): `@search` with `mode=bm25&return=passages` and the tool `search` in the mode `bm25` work on a site with no provider. (b) Scored by the vectors: it needs the provider for each query. (c) No passages in the mode `bm25`: ADR 0074 cuts them itself from `text_info`.
5. **The text side of the mode `hybrid`.** (a) The text clause as the catalog parses `SearchableText`: a query of words joins them by AND, as the query parser of ZCTextIndex does (recommended): `hybrid` beats both `bm25` and `vector` on the stand-in. (b) The words joined by OR in the mode `hybrid`: `hybrid` beats `bm25` and stays under `vector` (−0.018, 95 %: −0.041 to +0.005).
6. **float32 in the memory of `builtin`.** (a) float32, as measured (recommended). (b) float16, half the memory; the cost of its conversion in the exact search was not measured. The stored encoding does not matter to the quality: float16 and int8 with a scale gave the nDCG at 10 of float32 within 0.001 (finding, section 7).
