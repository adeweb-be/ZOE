# zoe-vectors

Native retrieval: passages, embeddings, the `VectorIndex` trait and hybrid search. Specification: "AI-native: MCP server and retrieval". ADR 0073 records the decisions of the vector index.

## Layout

- `src/index/mod.rs`: the trait `VectorIndex` (`backend`, `state`, `upsert`, `delete`, `advance`, `search`, `rebuild`, `len`) and its types: `Prefilter`, `Hints`, `Want`, `Hit`, `PassageHit`, `Text`, `IndexError`; `key` and `rid`, the order of the hits, and `normalize`.
- `src/index/holder.rs`: `Holder`, the index holder of one store, with its thread (`zoe-vectors`): the policies of `zoe.vectors`, the load of each index from its file or from the vectors of the store, the steps after each commit, the hand-over of the puts of the follower, the cap of pack, the memory bound, the builds of a graph in the background, the file at each build and at a clean close, and the search as of a tid (ADR 0073, sections 2 and 3).
- `src/builtin/`: the backend `builtin` (ADR 0073, section 4). `mod.rs`: `Builtin`, its state, its ways (`exact`, `filter`, `graph`), the plan of a build (`Job`) and its swap. `matrix.rs`: the float32 matrix in chunks of 1,024 rows, shared copy-on-write with a build. `graph.rs`: the HNSW graph (16 links, 32 at level 0, 100 candidates at the build), its build on several threads, its walk and its bytes. `simd.rs`: the dot product with NEON, AVX2 and FMA, or 16 portable sums. `file.rs`: the file of an index in `vectors/<oid>/`.
- `src/policy.rs`: the policy of a catalog in `zoe.vectors` and its fingerprint (ADR 0071, section 2).

## Invariants

- Security filtering by the roles bitmap happens before ranking, in every mode and with every backend.
- A result never contains a passage of an object that does not exist at the tid of the query. The holder searches the prefilter less the rids that changed between the tid of the index and the snapshot, and scores those from the live vectors of the store at the snapshot.
- A row outside the prefilter never comes back, and never takes the place of an allowed row: a search gives k allowed rids whenever k exist. A walk of the graph that finds fewer ends with the exact search of the prefilter.
- The default embedding provider is local. A remote provider is opt-in per site, logged, and counted in `zoe_vectors_remote_bytes_total`.
- Passages are versioned by tid, so a rebuild needs no Plone.
- The file of an index is a cache. Only the holder of a writer writes it, after a build and at a clean close; a read-only open and a fork never write outside their own folder. A file that does not serve loads the index from the store.
- An encrypted store has no vector index and no `vectors/`.
- The crate has no async runtime. The holder starts its threads when a host starts it, never at import. Each build of a graph takes the one-build lock of the process that the host gives.
- The indexes of a store, their builds included, hold at most `vector-memory`. A load or a build that would pass it does not start; an upsert that would pass it stops the index at its tid.
- A log line holds no text, no vector and no token.
