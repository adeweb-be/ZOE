# zoe-vectors

Native retrieval: passages, embeddings, the `VectorIndex` trait and hybrid search. Specification: "AI-native: MCP server and retrieval". ADR 0072 records the decisions of the embedding providers.

## Layout

- `src/provider.rs`: the trait `Provider` (`model`, `dimension`, `max_batch`, `embed`), `Role`, `Refusal`, `Outcome`, `EmbedError` and `Stop`, the end of a call by a deadline or a flag. `normalise` makes a vector unit length.
- `src/endpoint.rs`: `Endpoint`, the provider of a server of the common JSON embeddings API, on the blocking HTTP client ureq with rustls and the ring provider. It cuts a call into requests by `embed-batch` and `embed-request-bytes`, retries a request of passages, halves a request that the server refuses, and sends the probe of ADR 0072, section 2, when each text of a call is refused. `target` checks the URL and the rule of a remote host without a name lookup. `Resolve` is the resolver of the client.
- `src/stub.rs`: `Stub`, the provider of `embed-provider stub`: a vector from the words of a text, in every build.
- `src/metrics.rs`: `Counters`, the time of each call by role and the bytes of each request, for `zoe_embed_latency_seconds` and `zoe_vectors_remote_bytes_total`. The skins add the labels.
- `src/settings.rs`: `Settings`, the `embed-*` keys of one store, their syntax (`set`), their checks (`check`) and the open of the provider (`open`), and `Embedder`, the provider of a store with its start line. `zoe serve` and `zoe.Storage` take their keys and their errors from it.

## Invariants

- Security filtering by the roles bitmap happens before ranking, in every mode and with every backend.
- A result never contains a passage of an object that does not exist at the tid of the query.
- The default provider is an endpoint with no built-in address, so nothing is embedded until the operator configures one. An endpoint off the loopback is remote: it needs `embed-remote`, the start logs it, and `zoe_vectors_remote_bytes_total` counts its bytes.
- No text goes off the loopback without `embed-remote` and `https`. The check runs before any request and reads no file. A loopback name resolves only to a loopback address. The client follows no redirect and uses no proxy.
- The counter grows by the bytes of the body of each request before its send: retries, halves and probes count too.
- The token of `embed-token-file` goes only into the `authorization` header. It is never in a log line, an error, a metric, a `Debug` output or the store. The `log` features of `Cargo.toml` remove the records of the `log` macros below DEBUG from each build that links the crate, because ureq-proto logs the headers of a request at TRACE. `tests/providers.rs` checks it with a logger at TRACE.
- A provider is blocking. The crate has no async runtime and starts no thread: the extension module links it and starts no thread at import.
- The stub is in every build. Its model id is `stub-DIMENSION`, it refuses `embed-model`, and its start line is at WARN.
- Passages are versioned by tid, so a rebuild needs no Plone.
