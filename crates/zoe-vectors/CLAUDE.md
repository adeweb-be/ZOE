# zoe-vectors

Native retrieval: passages, embeddings, the `VectorIndex` trait and hybrid search. Specification: "AI-native: MCP server and retrieval". ADR 0071 records the decisions of the passages, the policy and the follower of the vectors, ADR 0072 those of the embedding providers, ADR 0073 those of the vector index.

## Layout

- `src/provider.rs`: the trait `Provider` (`model`, `dimension`, `max_batch`, `embed`), `Role`, `Refusal`, `Outcome`, `EmbedError` and `Stop`, the end of a call by a deadline or a flag. `normalise` makes a vector unit length.
- `src/endpoint.rs`: `Endpoint`, the provider of a server of the common JSON embeddings API, on the blocking HTTP client ureq with rustls and the ring provider. It cuts a call into requests by `embed-batch` and `embed-request-bytes`, retries a request of passages, halves a request that the server refuses, and sends the probe of ADR 0072, section 2, when each text of a call is refused. `target` checks the URL and the rule of a remote host without a name lookup. `Resolve` is the resolver of the client.
- `src/stub.rs`: `Stub`, the provider of `embed-provider stub`: a vector from the words of a text, in every build.
- `src/metrics.rs`: `Counters`, the time of each call by role and the bytes of each request, for `zoe_embed_latency_seconds` and `zoe_vectors_remote_bytes_total`. The skins add the labels.
- `src/policy.rs`: the policy of a catalog in the namespace `zoe.vectors` (`parse`) and its fingerprint (ADR 0071, section 2), and the name of the consumer of the follower of a model (`consumer`, `consumer_of` with the fingerprint of the provider, `is_consumer`).
- `src/chunk.rs`: the cut `v1` (`passages`) and the cut of a type (`cut_of`, `of_policy`).
- `src/follower/mod.rs`: `Follower`, the thread of the follower of the vectors of one store (`zoe-embed`), its `Config`, its wake-ups and its `Counts`. `Name` is the name of the consumer of a lane: catalog, model, policy fingerprint and provider fingerprint.
- `src/follower/engine.rs`: `Engine`, one round of the follower: the policies, the drops, the pass and the step of each lane, the cut, the copy of the vectors of the passages that stay, the calls of the provider, the puts, the back-off and the log lines.
- `src/settings.rs`: `Settings`, the `embed-*` keys of one store, their syntax (`set`), their checks (`check`) and the open of the provider (`open`), and `Embedder`, the provider of a store with its start line. `zoe serve` and `zoe.Storage` take their keys and their errors from it.
- `src/index/mod.rs`: the trait `VectorIndex` (`backend`, `state`, `upsert`, `delete`, `advance`, `search`, `rebuild`, `len`) and its types: `Prefilter`, `Hints`, `Want`, `Hit`, `PassageHit`, `Text`, `IndexError`; `key` and `rid`, the order of the hits, and `normalize`.
- `src/index/holder.rs`: `Holder`, the index holder of one store, with its thread (`zoe-vectors`): the policies of `zoe.vectors`, the load of each index from its file or from the vectors of the store, the steps after each commit, the hand-over of the puts of the follower, the cap of pack, the memory bound, the builds of a graph in the background, the file at each build and at a clean close, and the search as of a tid (ADR 0073, sections 2 and 3).
- `src/index/keys.rs`: `IndexKeys`, the `vector-*` keys of one store (ADR 0073, section 5), their syntax (`set`), their checks for a face (`check`: `qdrant` is refused in-process, and by `zoe serve` until it has the backend) and the settings of the holder (`holder`). `zoe serve` and `zoe.Storage` take their keys and their errors from it.
- `src/builtin/`: the backend `builtin` (ADR 0073, section 4). `mod.rs`: `Builtin`, its state, its ways (`exact`, `filter`, `graph`), the plan of a build (`Job`) and its swap. `matrix.rs`: the float32 matrix in chunks of 1,024 rows, shared copy-on-write with a build. `graph.rs`: the HNSW graph (16 links, 32 at level 0, 100 candidates at the build), its build on several threads, its walk and its bytes. `simd.rs`: the dot product with NEON, AVX2 and FMA, or 16 portable sums. `file.rs`: the file of an index in `vectors/<oid>/`.

## Invariants

- Security filtering by the roles bitmap happens before ranking, in every mode and with every backend.
- A result never contains a passage of an object that does not exist at the tid of the query. The holder searches the prefilter less the rids that changed between the tid of the index and the snapshot, and scores those from the live vectors of the store at the snapshot.
- A row outside the prefilter never comes back, and never takes the place of an allowed row: a search gives k allowed rids whenever k exist. A walk of the graph that finds fewer ends with the exact search of the prefilter.
- The default provider is an endpoint with no built-in address, so nothing is embedded until the operator configures one. An endpoint off the loopback is remote: it needs `embed-remote`, the start logs it, and `zoe_vectors_remote_bytes_total` counts its bytes.
- No text goes off the loopback without `embed-remote` and `https`. The check runs before any request and reads no file. A loopback name resolves only to a loopback address. The client follows no redirect and uses no proxy.
- The counter grows by the bytes of the body of each request before its send: retries, halves and probes count too.
- The token of `embed-token-file` goes only into the `authorization` header. It is never in a log line, an error, a metric, a `Debug` output or the store. The `log` features of `Cargo.toml` remove the records of the `log` macros below DEBUG from each build that links the crate, because ureq-proto logs the headers of a request at TRACE. `tests/providers.rs` checks it with a logger at TRACE.
- A provider is blocking. The crate has no async runtime. A provider starts no thread. The index holder and the follower start their threads only when a host starts them: the catalog mirrors of a store, and for the follower a writable, plain store with a provider. The extension module links the crate and starts no thread at import. Each build of a graph takes the one-build lock of the process that the host gives.
- The follower puts the vectors of a text only under the key of the text delta whose text it cut, and only for a text that is live at the tid of the step. It moves its consumer only after the puts of the step. So a crash loses no text: the next start steps again from the position.
- The follower hands each put to the index holder after its write (`Holder::handed`), and never waits for the holder.
- The follower puts nothing on a read-only store or on an encrypted store.
- The stub is in every build. Its model id is `stub-DIMENSION`, it refuses `embed-model`, and its start line is at WARN.
- Passages are versioned by tid, so a rebuild needs no Plone.
- The file of an index is a cache. Only the holder of a writer writes it, after a build and at a clean close; a read-only open and a fork never write outside their own folder. A file that does not serve loads the index from the store.
- An encrypted store has no vector index and no `vectors/`.
- The indexes of a store, their builds included, hold at most `vector-memory`. A load or a build that would pass it does not start; an upsert that would pass it stops the index at its tid.
- A log line holds no text, no vector and no token. A log line of the follower holds no component either.
