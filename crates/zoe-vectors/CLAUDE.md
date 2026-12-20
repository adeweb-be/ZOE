# zoe-vectors

Native retrieval: passages, embeddings, the `VectorIndex` trait and hybrid search. Specification: "AI-native: MCP server and retrieval". ADR 0072 records the decisions of the embedding providers, ADR 0073 those of the vector index.

## Layout

- `src/provider.rs`: the trait `Provider` (`model`, `dimension`, `max_batch`, `embed`), `Role`, `Refusal`, `Outcome`, `EmbedError` and `Stop`, the end of a call by a deadline or a flag. `normalise` makes a vector unit length.
- `src/endpoint.rs`: `Endpoint`, the provider of a server of the common JSON embeddings API, on the blocking HTTP client ureq with rustls and the ring provider. It cuts a call into requests by `embed-batch` and `embed-request-bytes`, retries a request of passages, halves a request that the server refuses, and sends the probe of ADR 0072, section 2, when each text of a call is refused. `target` checks the URL and the rule of a remote host without a name lookup. `Resolve` is the resolver of the client.
- `src/stub.rs`: `Stub`, the provider of `embed-provider stub`: a vector from the words of a text, in every build.
- `src/onnx/`: the local ONNX provider of `embed-provider onnx` (ADR 0072, section 4). `mod.rs`, in every build: its defaults, `Pooling` and the refusal of a build without the feature `onnx`. `provider.rs`, behind the feature: `Onnx`, the check of the model directory at the open, the load at the first call, the tokenizer, the groups of a call on at most `embed-threads` threads, the pooling and the refusals. `graph.rs`, behind the feature: the graph on tract, one for each file and sha256 in the process.
- `tests/data/onnx_model.py` writes the tiny model of `tests/onnx.rs` and its known answers, `tests/data/onnx_model.json`, with no code of the crate. Run it again after a change to it; the repository holds what it writes.
- `src/metrics.rs`: `Counters`, the time of each call by role and the bytes of each request, for `zoe_embed_latency_seconds` and `zoe_vectors_remote_bytes_total`. The skins add the labels.
- `src/settings.rs`: `Settings`, the `embed-*` keys of one store, their syntax (`set`), their checks (`check`) and the open of the provider (`open`), and `Embedder`, the provider of a store with its start line. `zoe serve` and `zoe.Storage` take their keys and their errors from it.
- `src/index/mod.rs`: the trait `VectorIndex` (`backend`, `state`, `upsert`, `delete`, `advance`, `search`, `rebuild`, `len`) and its types: `Prefilter`, `Hints`, `Want`, `Hit`, `PassageHit`, `Text`, `IndexError`; `key` and `rid`, the order of the hits, and `normalize`.
- `src/index/holder.rs`: `Holder`, the index holder of one store, with its thread (`zoe-vectors`): the policies of `zoe.vectors`, the load of each index from its file or from the vectors of the store, the steps after each commit, the hand-over of the puts of the follower, the cap of pack, the memory bound, the builds of a graph in the background, the file at each build and at a clean close, and the search as of a tid (ADR 0073, sections 2 and 3).
- `src/index/keys.rs`: `IndexKeys`, the `vector-*` keys of one store (ADR 0073, section 5), their syntax (`set`), their checks for a face (`check`: `qdrant` is refused in-process, and by `zoe serve` until it has the backend) and the settings of the holder (`holder`). `zoe serve` and `zoe.Storage` take their keys and their errors from it.
- `src/builtin/`: the backend `builtin` (ADR 0073, section 4). `mod.rs`: `Builtin`, its state, its ways (`exact`, `filter`, `graph`), the plan of a build (`Job`) and its swap. `matrix.rs`: the float32 matrix in chunks of 1,024 rows, shared copy-on-write with a build. `graph.rs`: the HNSW graph (16 links, 32 at level 0, 100 candidates at the build), its build on several threads, its walk and its bytes. `simd.rs`: the dot product with NEON, AVX2 and FMA, or 16 portable sums. `file.rs`: the file of an index in `vectors/<oid>/`.
- `src/policy.rs`: the policy of a catalog in `zoe.vectors` and its fingerprint (ADR 0071, section 2).

## Invariants

- Security filtering by the roles bitmap happens before ranking, in every mode and with every backend.
- A result never contains a passage of an object that does not exist at the tid of the query. The holder searches the prefilter less the rids that changed between the tid of the index and the snapshot, and scores those from the live vectors of the store at the snapshot.
- A row outside the prefilter never comes back, and never takes the place of an allowed row: a search gives k allowed rids whenever k exist. A walk of the graph that finds fewer ends with the exact search of the prefilter.
- The default provider is an endpoint with no built-in address, so nothing is embedded until the operator configures one. An endpoint off the loopback is remote: it needs `embed-remote`, the start logs it, and `zoe_vectors_remote_bytes_total` counts its bytes.
- No text goes off the loopback without `embed-remote` and `https`. The check runs before any request and reads no file. A loopback name resolves only to a loopback address. The client follows no redirect and uses no proxy.
- The counter grows by the bytes of the body of each request before its send: retries, halves and probes count too.
- The token of `embed-token-file` goes only into the `authorization` header. It is never in a log line, an error, a metric, a `Debug` output or the store. The `log` features of `Cargo.toml` remove the records of the `log` macros below DEBUG from each build that links the crate, because ureq-proto logs the headers of a request at TRACE. `tests/providers.rs` checks it with a logger at TRACE.
- A provider is blocking. The crate has no async runtime. A provider starts no thread outside a call: the ONNX provider runs a call on at most `embed-threads` threads, the calling thread included, and they end with the call. The index holder starts its threads when a host starts it: the extension module links the crate and starts no thread at import. Each build of a graph takes the one-build lock of the process that the host gives.
- The feature `onnx` is off by default. A build without it links no ONNX runtime and refuses `embed-provider onnx` with an error that names the feature. With it, no thread of tract or tokenizers starts: tract keeps its default features off and links no rayon, and the provider calls only the encode of one text of tokenizers, with no padding, which uses no rayon pool. `tests/onnx.rs` counts the threads after a call.
- The ONNX provider reads only the model directory of `embed-model-dir`. It downloads nothing. No model goes into the repository except the tiny model of the tests.
- The stub is in every build. Its model id is `stub-DIMENSION`, it refuses `embed-model`, and its start line is at WARN.
- Passages are versioned by tid, so a rebuild needs no Plone.
- The file of an index is a cache. Only the holder of a writer writes it, after a build and at a clean close; a read-only open and a fork never write outside their own folder. A file that does not serve loads the index from the store.
- An encrypted store has no vector index and no `vectors/`.
- The indexes of a store, their builds included, hold at most `vector-memory`. A load or a build that would pass it does not start; an upsert that would pass it stops the index at its tid.
- A log line holds no text, no vector and no token.
