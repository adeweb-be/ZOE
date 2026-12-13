# Finding: the vector index and hybrid search

Card ZOE-392; requirements F21 ("VectorIndex trait with builtin (stored in the DB) and Qdrant backends, hybrid search with reciprocal rank fusion") and F20 ("the roles bitmap applied before ranking"); "Retrieval, `zoe-vectors`", items 3 and 4, and its table of backends; "Testing of retrieval"; ADR 0059, section 8, and ADR 0060, section 12. It builds on ADR 0071 (passages and vectors) and ADR 0072 (the providers), both proposed. The decision is ADR 0073, proposed.

**Verdict.** A vector index is a cache over the vectors of the store, one for each catalog, text index and model, behind a small synchronous trait. A search stays as of a tid with the mechanism of the text overlay: the rids whose text changed between the index and the snapshot leave the index, and their live vectors at the snapshot answer for them. The backend `builtin` takes the exact search under 20,000 rows to score, and a walk of an HNSW graph above it; the exact search over a small prefilter is 12 to 380 times faster than a filtered walk of the graph with 128 candidates. The backend `qdrant` takes a rid list for a small prefilter and the tokens of the security clause for a large one, then checks each hit against the rows of the plan, so a stale payload costs recall and never a refused row; a prefilter much narrower than its tokens costs it rounds of over-fetch. The vector clause of `catalog_query` runs after the other clauses of the plan, so the security clause filters before ranking in every mode. On the stand-in set, the fusion by reciprocal rank beats BM25 with the same text side, by 0.067 of nDCG at 10 with the words joined by OR and 0.219 with AND, each with a 95 % interval above 0. Against the vectors alone it shows no clear gain: +0.019 with AND, from 44 queries better and 46 worse, and −0.018 with OR.

**The numbers, in short** (this Mac: Apple M3 Pro, 12 cores, 36 GiB; other agents loaded it, at a load average of 9 to 68: each timed measure ran twice or more, the ranges below give the runs, and the runs of one sitting can differ by a factor of 2).

- **G2, the agreement**, recall at 10 against the exact search, the way that each backend picks: `builtin` with 128 candidates 0.961 to 1.000, `qdrant` with 64 candidates 0.971 to 1.000, at 100,000 and 1,000,000 passages, with no filter and with filters of 30 % and 1 %. 95 % of the queries at 0.8 or more; the worst query 0.2 for `builtin` (1,000,000 passages, no filter) and 0.6 for `qdrant`. The overlap of the first 10 rids of the two backends: 0.961 to 1.000. With 64 candidates, the graph of `builtin` gives 0.919 at 1,000,000 passages.
- **At a depth of 100**, recall at 100: the graph of `builtin` (200 candidates) 0.948 at 100,000 passages, and 0.918 to 0.944 at 1,000,000; `qdrant` 0.994 to 1.000 at both sizes.
- **Latency of `builtin`**, the p50, 1,000,000 passages of 384 components, k = 10: exact 26 to 28 ms; graph 0.45 to 0.52 ms (64 candidates), 0.74 to 0.81 ms (128); a filter of 30 % through the graph 1.8 to 1.9 ms (128); a filter of 1 % by the exact search over its rows 0.8 to 2.6 ms, against 31 to 33 ms through the graph (128). At 100,000 passages: exact 2.7 to 3.3 ms, graph 0.7 to 1.0 ms (128), a filter of 1 % 0.05 ms.
- **Latency of `qdrant`**, the p50, over gRPC on the loopback, k = 10: 3.7 to 5.9 ms at 100,000 passages and 8.8 to 13 ms at 1,000,000 with no filter; tokens equal to a 30 % filter 6.8 to 7.5 ms and 8.8 to 10.1 ms; a rid list of 1 % 2.1 to 2.3 ms and 11.4 to 12.6 ms; a rid list of 120,000 rids 169 to 204 ms; a 1 % filter with the tokens of 30 %, about 100 ms at 100,000 passages and 124 ms at 1,000,000.
- **The builds**: `builtin` 6.6 to 7.9 s for 100,000 passages and 94 to 186 s for 1,000,000 on 8 threads; the matrix holds 1.54 GB and the graph 141 MB at 1,000,000. Qdrant took 1.7 to 2.8 s to upload and 8 to 17 s to index 100,000 passages, and 26 to 28 s and 138 to 272 s for 1,000,000.
- **G3, the quality** on the stand-in set (506 queries), nDCG at 10: `bm25` 0.313 (OR) and 0.197 (AND); `vector` 0.397; `hybrid` 0.379 (OR) and 0.416 (AND). `hybrid` minus `bm25` with the same text side: +0.067 (95 %: +0.048 to +0.085) with OR, +0.219 (+0.191 to +0.249) with AND. Recall at 100: `bm25` 0.599 (OR), `vector` 0.767, `hybrid` 0.752 to 0.765.
- **The stored encodings**: float16 gives the nDCG at 10 of float32 (0.3969), and int8 with a scale 0.3976.

## Question

The card asks eight questions: the trait, the prefilter and the search as of a tid; the backend `builtin`; the backend `qdrant`; the tolerance of G2; the fusion, the wire form of the vector clause and of the reply, and the reasons; `@search`; the stand-in set and the measures of G3; and the measures of latency and quality. Sections 1 to 8 answer them in that order.

## Method

- **Code.** The prototype is on the branch `spike/ZOE-392` at `5db44ee`, over the prototype of ZOE-391 at `a1ccf09`, whose ONNX provider and cut it uses. It adds:
  - in `crates/zoe-vectors/src/`: `index.rs`, the trait `VectorIndex` and its types; `simd.rs`, the dot product with NEON, AVX2 and FMA, and a portable loop; `hnsw.rs`, the graph: a build on several threads with a lock for each node, frozen into a flat level 0, and a search that keeps only the nodes that a filter allows; `builtin.rs`, the backend, with its exact ways, its graph and its tail; `asof.rs`, the search as of a tid over a source of the live texts and a history in memory; `fusion.rs`, the fusion by reciprocal rank;
  - `crates/zoe-vectors/tests/index.rs`: a rid outside the prefilter never comes back, by every way; the graph finds most of the truth; a query sees the live texts at its tid with the index behind or ahead (120 commits of 1,500 rids, with unindexes and pending texts, the index at 5 tids, 60 queries each, filters of 2 %, 30 % and 100 %; the exact ways equal the truth, and the pending count is checked); an index with no tid is not ready;
  - `crates/zoe-vectors/examples/support/qdrant.rs`: the backend `qdrant` over qdrant-client 1.20 (gRPC, tonic), with its own runtime of 2 threads, in an example, so the library links no tokio; `examples/vindex.rs`, the measures of latency and agreement; `examples/standin.rs` with `examples/support/set.rs`, the embedding of the stand-in set, its load into a ZOE store with text deltas and a text index, and the measures of quality;
  - in `crates/zoe-catalog`, the feature `vectors`: `src/vector.rs`, the vector clause and its fusion; `View::query_vector` in `src/query.rs`; the clause in `Mirrors::query_wire` and the keys of the reply in `encode_reply`; an engine of the host (`Config::vectors`) answers the vector side; `tests/vector.rs` checks it with a stub engine: the prefilter is the keys of the rows of the other clauses, a hit outside them never comes back, the fusion, and the failures.
- **The synthetic corpus** of the measures of latency and agreement: each passage is a vector of the stand-in set, plus a weight under 0.5 of another one, plus a noise of 0.03, made unit length; a rid has 1 to 4 passages; 100,000 passages on 40,032 rids, and 1,000,000 passages on 399,734 rids. The queries are 200 query vectors of the stand-in set. The filters are 30 % and 1 % of the rids, from a hash of the rid. The token of each filter is its name, so the pre-filter of Qdrant equals the filter; the second sitting also gives the 1 % filter the token of the 30 % filter, a pre-filter 30 times wider than the filter, as a clause on the path or a date makes it. Each way runs 200 queries, twice.
- **The runs.** The first sitting, at `ce250c6`: `vindex VECTORS --size 100000 --queries 200 --threads 8 --qdrant URL` and the same at 1,000,000, k = 10, 64 candidates; then `--efs 64,128,256` at both sizes, without Qdrant. The second sitting, at `5db44ee`: `--ef 128 --efs 128 --k K --qdrant URL` at both sizes, with k = 10 and k = 100; it adds the recall of the worst query, the recall that 5 % of the queries fall under, and the overlap of the hits of `qdrant` with those of `builtin` by the way that it picks. `standin embed` with the ONNX provider of ZOE-391 (tract, 6 threads), the model of the runs (granite-embedding-107m-multilingual, 384 components, the pooling `cls`, no prefix) and the cut of ADR 0071 (1,000 characters, an overlap of 200) on the title and the text of each document; `standin quality`. Qdrant 1.20.3, the release binary for macOS on Apple silicon, in a scratch directory, on the loopback.
- **The tests.** On `ce250c6`, `cargo test -p zoe-vectors --features onnx-tract` and `cargo test -p zoe-catalog` pass, the tests of the text index included. `5db44ee` changes only the example `vindex`.
- **The machine.** An Apple M3 Pro, 12 cores (6 performance, 6 efficiency), 36 GiB. Other agents ran the gate of phase 7, builders and conformance suites on it at the same time. The reference machine is an x86-64 laptop processor; section 8 says what to expect there.

## Findings

### 1. The trait, the prefilter, and a search as of a tid

The trait of ADR 0073, section 1, took the four calls of the specification and three more: `state` and `advance`, which say up to which tid, and with which policy, the index holds the live texts, and `len`. `search` takes a `Want` (k rids, and the best passages of each), a prefilter, and the hints that Qdrant filters on first. The prototype has `tid` in the place of `state`, and no fingerprint, offsets or hints. It gives a hit its rid, the tid of its delta, its score and its passages; the score of a rid is the score of its best passage.

**The prefilter** is a bitmap of the keys of the rids (the rid with its sign bit flipped), the rows that the other clauses of the plan give at the snapshot of the query, the security clause and `effectiveRange` among them. `View::query_vector` builds it from the rows of the result of the other clauses, also for a plan with no other clause (every row of the version), so a hit never names a rid that the snapshot does not hold. It drops each hit outside the prefilter after the engine: `a_hit_outside_the_prefilter_never_comes_back` gives a stub engine that puts a refused rid first, and the reply never holds it, in the modes `vector` and `hybrid`.

**As of a tid.** The vectors of the store are versioned by the text deltas (ADR 0071), but an index holds one version of each rid: the live texts at its tid I. `asof::search` does what the text overlay does (ADR 0060, section 13): the rids with a delta between I and the snapshot, either way, leave the prefilter; the index searches the rest; the live vectors of these rids at the snapshot are scored exactly; the two lists merge. The test runs it with the index at 1, 30, 60, 90 and 120 and queries before each tid from 2 to 121: every hit is a rid of the filter with its live delta at the snapshot, and the exact ways give the truth, rid for rid. The count of replaced rids bounds the cost: above 10,000, the query fails with `lag`. The prototype steps the index between queries, never during one; ADR 0073 widens the range of the replaced rids to the target of a running step, so a query during a step stays exact.

**The pending texts.** A rid whose live text has no vector yet gives no hit and counts as pending. In the prototype, the pending count covers the replaced rids, and every text with no vector is pending; ADR 0073 adds the pending keys that the index holds, so the count covers the whole prefilter, and takes the rule of ADR 0071, section 5: a text of a type whose policy is `null`, or whose cut gives no passage, is not pending.

### 2. The backend `builtin`

**The threshold.** The exact search costs one dot product for each row. On this machine it reads about 57 GB/s: 2.7 to 3.3 ms for 100,000 rows of 384 components and 26 to 28 ms for 1,000,000. Under 20,000 rows it takes about 0.5 ms, and the graph saves little: ADR 0073 builds no graph there, and makes the threshold the key `vector-graph-rows`.

**The graph.** HNSW, with 16 links in the upper levels, 32 in level 0 and 100 candidates at the build. The build ran on 8 threads with a lock for each node: 6.6 to 7.9 s for 100,000 rows and 94 to 186 s for 1,000,000 (the slower run at a load average of 30 to 68). A search with 64 candidates visits about 1,200 rows; with 128, about 2,000; with 256, about 3,600. The graph takes 141 MB for 1,000,000 rows, beside the 1.54 GB of the matrix in float32.

**A filtered search.** The walk of the graph that skips the refused rows still visits them: at a filter of 1 % it visits 42,000 to 60,000 rows of 100,000 or 1,000,000, and costs 17 to 48 ms at 100,000 passages and 31 to 33 ms at 1,000,000 with 128 candidates. The exact search over the rows of the filter visits only them: 906 rows and 0.05 ms at 100,000; 9,671 rows and 0.8 to 2.6 ms at 1,000,000. At a filter of 30 % it is the other way: 3.1 to 6.8 ms and 40 to 45 ms exact, 1.4 to 2.9 ms and 1.8 to 1.9 ms through the graph with 128 candidates. So the size of the filter picks the way, as the smaller side drives the text clause. The prototype picks the exact way under 2,000 rids or a share of 2 %; ADR 0073 counts the rows to score (the rids times the mean rows of a rid) against the threshold of the graph, 20,000, which picks the same ways in every measure. The switch was measured at 1 % and 30 % only: from these points, the two ways cost about the same near 20,000 rows at 100,000 passages, and the exact way stays the faster up to about 50,000 rows at 1,000,000 (an estimate).

**The graph never changes.** An upsert appends to a tail that a search scans exactly, and marks the old rows dead; the prototype tests it in the as-of test, with the graph built at 500 rows. The rebuild of a graph when its tail grows was not prototyped.

**The directory.** The prototype keeps the index in memory; the file of ADR 0073, section 4, in `vectors/<oid>/` beside the store, a cache outside N13 as `text/` is, was not prototyped.

**An older tid** is section 1: the graph serves the rids that did not change, and the replaced rids are scored from the store.

**Memory (N6).** 4 bytes for each component of each row, and about 141 bytes of graph for each row: 1.7 GB for 1,000,000 passages of 384 components, 3.2 GB at 768. ADR 0073 bounds it by `vector-memory`, 2 GiB by default.

### 3. The backend `qdrant`

The prototype makes one collection for each measure: the dot product, 16 links, 100 candidates at the build, payload indexes on the rid (integer) and on the tokens (keyword). A point is one passage, with the id `key(rid) << 32 | n` and a payload of the rid, the tid of its delta, the number and the tokens. A search groups the points by the rid (`query_groups`, `group_by` the rid, `group_size` the passages asked), with 64 candidates.

**Three ways to give Qdrant the prefilter**, at 100,000 and 1,000,000 passages, k = 10:

| Way | 30 % | 1 % |
| --- | --- | --- |
| a list of the rids | 15 to 19 ms and 169 to 204 ms; recall 0.961 to 0.984 and 0.940 to 0.951 | 2.1 to 2.3 ms and 11.4 to 12.6 ms; recall 1.000 |
| the tokens of the filter, then the check | 6.8 to 7.5 ms and 8.8 to 10.1 ms; recall 0.975 to 0.993 and 0.971 to 0.975 | 3.2 to 3.4 ms and 10.2 to 10.8 ms; recall 1.000 |
| the tokens of the 30 % filter, then the check | (the row above) | about 100 ms and 124 ms; 199 and 200 queries of 200 needed a second round; recall 0.9995 and 0.993 |
| no pre-filter, the check, an over-fetch of 4 times, at most 3 rounds, then parts | 6.4 to 7.4 ms and 9.8 to 10.4 ms at the p50, 26 to 29 ms and 40 to 45 ms at the p99; 33 to 39 queries of 200 needed a second round; recall 0.996 to 0.999 | 91 to 98 ms and 153 to 167 ms; 178 to 191 queries of 200 ended in parts; recall 1.000 |

So a rid list is cheap and exact while it is short, and costs about 1.5 µs a rid when it is long, with a recall of 0.940 to 0.951 at 1,000,000 passages; tokens that allow the rows of the filter alone cost about what an unfiltered search costs; the over-fetch alone serves a large filter and fails a small one. A pre-filter 30 times wider than the filter costs as much as the parts. In the first sitting, the token of each filter was its own name, so the pre-filter equalled the filter: a real plan adds clauses on the type, the path, the language or a date, which the tokens do not hold. ADR 0073 takes the rid list up to 4,096 rids, the tokens and the values of a clause on `portal_type` with the check above it, and the parts when the third round still comes back short.

**At a depth of 100**, at 100,000 passages: no filter 14 ms, recall at 100 0.997; the tokens of a 30 % filter 46 ms; a rid list of 1 % 9.6 to 14 ms; the tokens of the 30 % filter for a 1 % filter 367 to 419 ms. At 1,000,000 passages: no filter 21 ms, recall at 100 0.997; the tokens of a 30 % filter 64 ms, recall 0.994; a rid list of 30 % 212 to 233 ms; a rid list of 1 % 23 ms. The run stopped before the 1 % filter with the tokens of 30 %. The overlap of the two backends at a depth of 100 is 0.919 to 0.944 at 1,000,000 passages: the graph of `builtin` is the weaker side there.

**The check** keeps a hit only when its rid is in the prefilter, so the result of Qdrant never holds a row that the rows of the plan refuse, whatever the payload says. A row whose security changed after its upsert has a stale payload: a lost token lets Qdrant give it, and the check drops it; a gained token keeps it out, and the hit is missing until the holder writes the payload again. The refresh of the payload was not prototyped; the mirror has no call that gives the rows whose security changed between two tids.

**Qdrant down.** The client gives `IndexError::Unavailable`, which the vector side gives as `unavailable`, never a result without the check.

**The cost of a rebuild.** The upload of 1,000,000 passages took 26 to 28 s in batches of 1,024 points; Qdrant then took 138 to 272 s to index them, during which its searches were slower. The collection holds 2.1 GB on disk for the two collections of the measures.

### 4. The tolerance of G2

"Agree on top-k" is measured against the truth, the exact search of `builtin` inside each prefilter. The mean recall at 10 of each backend, by the way that it picks:

| Passages | Filter | `builtin`, way | recall, 64 / 128 / 256 candidates | `qdrant`, way | recall, 64 candidates |
| --- | --- | --- | --- | --- | --- |
| 100,000 | none | graph | 0.956 / 0.981 / 0.991 | no filter | 0.992 to 0.993 |
| 100,000 | 30 % | graph | 0.981 / 0.993 / 0.996 | tokens | 0.975 to 0.993 |
| 100,000 | 1 % | exact over the filter | 1.000 | rid list | 1.000 |
| 1,000,000 | none | graph | 0.918 to 0.919 / 0.961 / 0.987 | no filter | 0.991 to 0.9925 |
| 1,000,000 | 30 % | graph | 0.970 to 0.972 / 0.987 to 0.988 / 0.996 | tokens | 0.971 to 0.975 |
| 1,000,000 | 1 % | exact over the filter | 1.000 | rid list | 1.000 |

The second sitting gives each query its own recall, and the overlap of the hits of `qdrant` with those of `builtin` by the way that it picks, with 128 candidates:

| Passages | Filter | `builtin`: worst query, 5 % under | `qdrant`: worst query, 5 % under | overlap of the two |
| --- | --- | --- | --- | --- |
| 100,000 | none | 0.7, 0.9 | 0.9, 0.9 | 0.978 |
| 100,000 | 30 % | 0.8, 0.9 | 0.9, 0.9 (tokens) | 0.986 |
| 100,000 | 1 % | 1.0, 1.0 | 1.0, 1.0 (rid list) | 1.000 |
| 1,000,000 | none | 0.2, 0.8 | 0.8, 0.9 | 0.963 |
| 1,000,000 | 30 % | 0.7, 0.9 | 0.6, 0.9 (tokens) | 0.961 |
| 1,000,000 | 1 % | 1.0, 1.0 | 1.0, 1.0 (rid list) | 1.000 |

The exact ways of `builtin` gave the truth, rid for rid, in every run. The rid list of `qdrant` gave the truth at 1 % in every run too, but Qdrant picks its own search inside a filter, so it is no exact way. Two recalls of at least 0.95 bound the overlap below by 0.90; the runs gave 0.961 to 1.000. One query of 200 fell to 0.2 through the graph at 1,000,000 passages, with the mean at 0.961: a floor on the worst query would fail a sound graph on one hard neighbourhood, so ADR 0073 bounds the recall that 5 % of the queries fall under, at 0.8. With 64 candidates, the graph of `builtin` falls under 0.95 at 1,000,000 passages; 128 candidates cost 0.74 to 0.81 ms in the place of 0.45 to 0.52 ms. ADR 0073 takes 128, and the bound of 0.95 for each mean recall at each filter.

**At a depth of 100** the graph takes 200 candidates (2k): recall at 100 of 0.948 at 100,000 passages (worst query 0.75), and 0.918 at 1,000,000 (worst query 0.5; 0.944 at 30 %), under the bound of G2, which is at k = 10. The quality measures of section 7 ran the graph at that depth: it cost at most 0.002 of nDCG at 10 and 0.010 of recall at 100 against the exact search.

A build on several threads gives another graph at each run: the graph of the stand-in gave nDCG at 10 of 0.3952 to 0.3966 in three builds, against 0.3969 exact.

### 5. The fusion, the wire, and the reasons

**The fusion.** Reciprocal rank: the sum of 1 / (c + rank) over the lists, each cut at its depth, the ties by rid descending, as the text clause orders its ties. The unit tests of `fusion.rs` and of `tests/vector.rs` check the order, the depth and the scores on the wire. Section 7 gives the measures of the constant and of the depth: c = 60 and a depth of 100.

**The wire.** The prototype reads `{"k": "e", "q": text, "m": "vector" | "hybrid", "n": depth, "ps": passages, "c": constant}` and gives `ps` (the passages of each rid of the page: index, number, offsets, score, text), `pd` (the pending count) and `vx` (the reason of a failed vector side in the mode `hybrid`). In the mode `vector`, `sc` holds the cosine times 10^6; in the mode `hybrid`, the fused score times 10^9, which keeps the order of the scores in an i32. A failure in the mode `vector` gives the error form, `{"tid", "e", "why"}`; in the mode `hybrid`, the reply of the text side alone with `vx`. A mode that does not match the plan gives the fallback `plan`, as ADR 0073 keeps for every clause of a bad form. ADR 0073 adds the seed (`seed`, a rid whose stored vectors make the query, for the tool `similar` of ADR 0074), the mode `bm25` (the passages of the hits of the text clause, with no provider and no score), the text index `i` and the staged texts `st`; the prototype has none of them.

**The reasons.** The table of ADR 0073, section 6: `unavailable` (no policy, no index, a load, the provider, Qdrant), `lag`, `packed`, `cleared`, `no_vector`, `unsupported` (an encrypted store, Q8), and no failure for a follower that is behind (its texts are pending). The prototype gives `unavailable` for a missing engine and for a failing one, and the tests check both modes.

### 6. `@search`

Not prototyped. ADR 0073, section 8, gives the design: `zoe.plone` overrides the service `@search` for its browser layer, keeps every parameter and its response, and adds `mode` and `return=passages`. It calls `searchResults`, so the security clause and `effectiveRange` stay. ZCatalog drops a key of a query that names no index, so the service hands the vector clause to the hook of `Catalog.search` in a context variable around the call. A test storage serves no `catalog_query` (ADR 0059, section 9), so the Plone tests of the vector modes need forks over a `zoe.Storage`.

### 7. The stand-in set, and G3

**The set.** The BEIR form of CQADupStack, its part on the administration of web sites: 17,405 documents (a title and a text), 506 queries, and 1,395 relevance judgements. The queries are the titles of questions of a question-and-answer site, and the judgements mark the questions that duplicate them: the queries are short questions, not the words of a search box, which matters to the text side joined by AND (below).

**The licence.** The paper of the set gives CC BY-SA 3.0, the licence of the site whose texts it copies. The copy that the spike used, from the public model hub at a fixed commit, is labelled Apache 2.0 on its card; the BEIR copies on the same hub are labelled CC BY-SA 4.0, and BEIR states no licence of its own. The texts are share-alike, and they name real products and brands, so they stay out of the repository: the set was downloaded into a scratch directory, never committed, and only numbers left the run. The recipe of ZOE-409 downloads it into `target/` and names its path; `just bench publish` (ADR 0054) copies no text and no fixture of it. Other public sets were set aside for their licences.

**The loader.** `standin embed` cuts each document (the title, a line feed and the text) with the cut of ADR 0071: 22,076 passages. It embedded them in 170 s, 129.5 passages a second with 6 threads of tract on this machine, and the 506 queries in 1.4 s. `bm25::Site::load` loads the documents into a ZOE store as text deltas of one index `SearchableText` in the enhanced mode, with `testing::commit_text` and a registered catalog, and waits for the text index: 1.2 to 9.1 s. A query of the text side goes through `engine::run`, as a text clause does: 0.14 to 0.19 ms at the p50 and 0.68 to 0.88 ms at the p99. The loader of the recipe (ZOE-409) loads the documents into a synthetic Plone site with `ZoeTextIndex` instead.

**The measures.** nDCG at 10 with the gains of the judgements, and recall at 100, over the 506 queries:

| Mode | nDCG at 10 | recall at 100 |
| --- | --- | --- |
| `bm25`, the words joined by OR | 0.3127 | 0.5992 |
| `bm25`, the words joined by AND | 0.1967 | 0.2110 |
| `vector`, exact | 0.3969 | 0.7670 |
| `vector`, the graph | 0.3952 to 0.3966 | 0.7572 to 0.7607 |
| `vector`, stored as float16 | 0.3969 | 0.7670 |
| `vector`, stored as int8 with a scale | 0.3976 | 0.7675 |
| `hybrid`, OR | 0.3792 | 0.7515 |
| `hybrid`, AND | 0.4160 | 0.7654 |
| `hybrid`, OR, depth 20 | 0.3824 | 0.6516 |
| `hybrid`, OR, c = 10 | 0.3925 | 0.7515 |
| `hybrid`, AND, depth 20 | 0.4163 | 0.6157 |
| `hybrid`, the hits of AND, then the other hits of OR | 0.3794 | 0.7515 |

The words joined by AND find no hit for 276 of the 506 queries; there `hybrid` is `vector` alone. BM25 with OR is near the published 0.306 for this set.

**What "beats" means.** The mean nDCG at 10 of `hybrid` is higher than that of `bm25` with the same text side, and the lower end of the 95 % interval of a paired bootstrap of the difference over the queries (2,000 samples) is above 0; the recall at 100 is not lower. The differences:

| Difference | nDCG at 10 | 95 % interval | queries better / worse |
| --- | --- | --- | --- |
| `hybrid` − `bm25`, AND | +0.2193 | +0.1914 to +0.2485 | 205 / 4 |
| `hybrid` − `bm25`, OR | +0.0666 | +0.0484 to +0.0851 | 140 / 37 |
| `hybrid` AND − `bm25` OR | +0.1033 | +0.0780 to +0.1274 | 168 / 58 |
| `vector` − `bm25` OR | +0.0843 | +0.0562 to +0.1126 | 170 / 81 |
| `hybrid` AND − `vector` | +0.0191 | +0.0041 to +0.0340 | 44 / 46 |
| `hybrid` OR − `vector` | −0.0177 | −0.0408 to +0.0048 | 106 / 115 |
| float16 − float32 | +0.0000 | −0.0001 to +0.0001 | 2 / 1 |
| int8 − float32 | +0.0007 | −0.0014 to +0.0028 | 16 / 9 |

So `hybrid` beats `bm25` with either text side, and also beats the better text side of `bm25` (OR) when its own text side joins the words by AND. Against the vectors alone the gain is small and not clear: with AND, +0.019 from 44 queries better and 46 worse, on the same set on which AND was chosen; with OR, −0.018. A smaller constant (c = 10) helps the OR side; a depth of 20 keeps the nDCG and loses recall. The stored encodings of ADR 0071 cost no quality on this set: float16 and int8 with a scale give the nDCG of float32.

### 8. The measures of latency

The p50 in ms of 200 queries, k = 10 rids with 3 passages each, from the first sitting; the ranges are the runs (two rounds in each of two runs for `builtin`, two rounds of one run for `qdrant`). In most rows the p99 stays within twice the p50; at a load average above 30, some p99 reached 0.1 to 2 s. The second sitting ran at a higher load, and its times at 100,000 passages were up to twice these.

`builtin`, 384 components:

| Passages | Filter | exact, every row | exact over the filter | graph, 64 | graph, 128 | graph, 256 |
| --- | --- | --- | --- | --- | --- | --- |
| 100,000 | none | 2.7 to 3.3 | | 0.31 to 0.41 | 0.70 to 1.02 | 1.14 to 1.28 |
| 100,000 | 30 % | 2.8 to 2.9 | 3.1 to 3.3 | 0.80 to 0.90 | 1.42 to 1.67 | 2.5 to 3.9 |
| 100,000 | 1 % | 0.26 | 0.046 to 0.048 | 11.4 to 12.7 | 17.2 to 17.7 | 22.6 to 25.1 |
| 1,000,000 | none | 26.4 to 27.6 | | 0.45 to 0.52 | 0.74 to 0.81 | 1.24 to 1.26 |
| 1,000,000 | 30 % | 29.3 to 30.1 | 39.6 to 44.8 | 1.11 to 1.51 | 1.82 to 1.89 | 3.17 to 3.37 |
| 1,000,000 | 1 % | 3.8 to 5.2 | 0.83 to 2.6 | 18.4 to 19.4 | 31.3 to 32.7 | 55.6 to 55.8 |

At a depth of 100 (k = 100, 200 candidates), from the second sitting: at 100,000 passages, the graph 0.8 ms with no filter and 2.0 ms at 30 %, the exact search over a 1 % filter 0.07 ms; at 1,000,000 passages, the graph 1.0 ms with no filter and 2.4 ms at 30 %, the exact search over a 1 % filter 0.8 ms, and the walk of the graph at 1 % 41 to 42 ms.

`qdrant`, over gRPC on the loopback, 64 candidates: section 3, and with no filter 3.7 to 5.9 ms at 100,000 passages and 8.8 to 13.1 ms at 1,000,000.

The way that `builtin` picks is the fastest of each row: the graph with no filter and at 30 %, the exact search over the filter at 1 %.

**A whole query** of the mode `hybrid` adds the embedding of its text, 3.4 to 3.7 ms at the p50 (ADR 0072), the text side (0.14 to 0.19 ms on the stand-in) and the fusion, which is a few µs for two lists of 100. The vector clause through `catalog_query` ran with a stub engine only, so the spike gives no time of a whole query.

**On the reference machine** (an x86-64 laptop processor). Not measured. The exact search reads memory at about 57 GB/s here, from one thread; a laptop processor reads one thread at about a third to a half of that, so the exact search should take two to three times as long (60 to 80 ms at 1,000,000 passages with no filter). The walk of the graph is bound by random reads and short dot products, and should take 1.5 to 2 times as long. The AVX2 kernel of `simd.rs` compiles for x86-64 and checks the processor at run time; it did not run on this machine.

## The decisions

ADR 0073, proposed, records them, with six open points: the candidates of the graph, the bound of G2, the query vector of a seed, the passages of the mode `bm25`, the text side of the mode `hybrid`, and float32 in the memory of `builtin`, which decides what the default bound holds.

## What did not run

- Nothing ran in `zoe serve`: the backend `qdrant` is a client in an example of `zoe-vectors`, not in `zoe-server`, and the vector clause is not in `protocol/catalog.rs`. The vector clause ran in `zoe-catalog` with a stub engine.
- The vectors of the store: ADR 0071 is not built, so `Store::vectors` does not exist. The search as of a tid ran over a history in memory (`asof::Memory`), and the cost of the replaced rids against a store was not measured.
- The holder of an index, its steps and the lock of section 2, the hand-over of the puts, the fingerprint, the cap of pack, the file in `vectors/`, the load from the store, the rebuild of the graph when its tail grows, the copy of the matrix, a fork, a read-only open and the bound `vector-memory`.
- The exact end of a graph walk that finds fewer than k rids.
- In Qdrant: the payload with the type, the refresh of the payload after a change of security, a real Qdrant outage, the collection metadata, ACORN, and a Qdrant in Dagger or devenv (Q10).
- The switch of the two ways of a filtered search between 1 % and 30 %.
- The seed, the mode `bm25` and its passages, the text index `i` and the staged texts of the vector clause.
- `@search` and `zoe.plone`; a Plone site; the security suite (G1).
- The loader into a Plone site with `ZoeTextIndex`: the stand-in went into a ZOE store with text deltas, in the enhanced mode; the compatibility mode did not run.
- Concurrent queries: each measure ran one query at a time.
- float16 in the memory of `builtin`.
- Any run on the reference machine, and the AVX2 kernel.
