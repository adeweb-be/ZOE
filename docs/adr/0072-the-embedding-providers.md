# 0072. The embedding providers: the trait, the endpoint and the opt-in of a remote host, the local ONNX provider behind the flag `onnx`, and the model of the runs

Status: accepted. The human took the recommendation of each open point on #850. Card ZOE-391, a spike (finding: `docs/spikes/embedding-providers.md`; prototype: branch `spike/ZOE-391` at `a1ccf092`). This record gives the trait of an embedding provider, the endpoint provider and its protocol, the rule of a remote endpoint, the local ONNX provider and its build flag, the stub of the tests, the keys of all of them in `<zoe>`, `zoe://`, `zoe.Storage` and `zoe serve`, what the follower of ADR 0071 does with a provider and its errors, and the model of the runs of phase 8. It records the decisions Q3 (a), Q6 (a), Q9 (a) and Q13 (a) of the plan of phase 8 (#850). It adds public keys and a build flag, so it waits for the human. It changes no byte of the store and no message of the wire. The section "Open points" lists what the human decided at the acceptance; three of them change the text of a card.

## Context

F21 asks for "pluggable embedding providers (an endpoint by default, the local ONNX provider behind a build flag)", and F37 names the same flag. "Retrieval, `zoe-vectors`", item 2, says that "a remote provider is opt-in per site and logged, so a site's content leaves the site owner's server only by a decision". The metrics are `zoe_embed_latency_seconds{provider}` and `zoe_vectors_remote_bytes_total` ("what left the server, by provider"). The risk table names "a remote embedding provider sends content off the site owner's server". Goal 11 and the invariants of `zoe-vectors` say "local by default", which disagrees with F21 (Q3).

The decisions of the human:

- Q3 (a): the endpoint is the default provider and has no built-in address, so nothing is embedded until the operator configures one. An endpoint whose host is not a loopback address is remote: it needs an opt-in key, the start logs it, and its bytes count in `zoe_vectors_remote_bytes_total`.
- Q6 (a): the providers run in the process that holds the store, in both modes. The extension module links no new async runtime: ADR 0001 (with ADR 0035 merged into it) lets it link tokio only through `zoe-client`, and never rmcp.
- Q9 (a): one open multilingual model, chosen here, with an open licence, is the model of the runs of G2, G3, G4 and G6 on the reference machine, with the ONNX provider.
- Q13 (a): the keys of a provider are keys of `<zoe>`, `zoe://`, `zoe.Storage` and `zoe serve`; no new Python module.

ADR 0071 (accepted) gives what the providers feed: a passage of at most 1,000 characters, cut from a text delta; the ids of the models in the policy of a catalog (`zoe.vectors`), 1 to 4 of them; the follower, which embeds the passages of each changed text and puts them; a refusal of one text, which leaves that text pending; and any other error, which ends a step with no acknowledgement.

## Decision

### 1. The trait

```rust
pub enum Role { Query, Passage }

pub struct Refusal { pub reason: String }
pub type Outcome = Result<Vec<f32>, Refusal>;

pub enum EmbedError {
    Unavailable(String),
    Invalid(String),
    Stopped,
}

/// The end of a call: a deadline, a stop flag, or both.
pub struct Stop { /* deadline: Option<Instant>, flag: Option<Arc<AtomicBool>> */ }

pub trait Provider: Send + Sync {
    fn model(&self) -> &str;
    fn dimension(&self) -> Option<usize>;
    fn max_batch(&self) -> usize;
    fn embed(&self, role: Role, texts: &[&str], stop: &Stop) -> Result<Vec<Outcome>, EmbedError>;
}
```

- A provider is blocking and safe to call from several threads at once. It lives in `zoe-vectors`, which stays synchronous (Q6).
- `embed` takes a batch of texts and gives one outcome for each, in order: a vector of unit length (L2), or a refusal of that text. A caller cuts a list longer than `max_batch()`.
- `role` selects the prefix of a query or of a passage (section 5).
- `model()` is the model id that the policy of `zoe.vectors` lists (ADR 0071, section 2). The follower finds the provider of each model id of a policy by this id.
- `dimension()` is `None` until the provider knows it: an ONNX provider and an endpoint know it after their first answer, the stub at once. Each later answer has the same dimension, or it is not valid.
- `stop` ends a call early. The provider checks it before each request or each run of the graph, and in each wait between two attempts, and gives `Stopped`. A deadline also shortens the time-out of a request, so no request runs past it. A request or a run that has started is not cut: it ends at its time-out or at the end of its group (section 12).

**The outcomes.** The provider decides between "this text" and "this provider":

- A **refusal** says that the provider works and does not take this one text. An endpoint gives it for a text that it answers with 400, 413, 422, or 500 after the retries, or with an answer that is not valid, when the text is alone in its request (section 2). The ONNX provider gives it for a text that the tokenizer or the run of the graph does not take (section 4). The stub gives it for a text with no word.
- **The probe.** Before a provider refuses every text of a call, it embeds one fixed probe text, `zoe`. When the probe gets a vector, the refusals stand. When it does not, the call fails with `Invalid` (an answer that is not valid, or a refusal of the probe: a configuration error) or with `Unavailable` (the probe got no answer). So a provider that refuses everything, such as an endpoint that answers 400 to each request, gives an error, never a refusal of each text.
- **`Unavailable`**: the provider cannot answer now: no connection, a time-out, a 429, 502, 503 or 504 after the retries, a 401, 403 or 404, a redirect, a model that does not load.
- **`Invalid`**: the configuration or the provider is wrong: every text and the probe refused, or an answer of another dimension for the probe too.
- **`Stopped`**: the `stop` of the call ended it.

| Outcome | The follower (section 11, and ADR 0071, section 6) | A query (section 10) |
| --- | --- | --- |
| a vector | puts it | uses it |
| `Refusal` | counts `refused` in `zoe_vectors_puts_total`, logs one WARN line with the catalog, the index, the rid and the tid, and goes on; the text stays pending, and the step can be acknowledged | the vector clause fails with the reason |
| `Unavailable`, `Invalid` | ends the step with no acknowledgement, logs one line at the first failure, waits with a back-off, and tries again | the vector clause fails with the reason |
| `Stopped` | ends the step with no acknowledgement and returns | the vector clause fails with the reason "time-out" |

A reason names the status, the kind of the failure and the count of bytes of an answer. It never quotes the body of an answer, a text, a header or the token. What a query does with the reason (the mode `hybrid` falls back to its text side, or fails) is ADR 0073 (ZOE-392).

### 2. The endpoint

The default provider. It speaks the common JSON embeddings API that local inference servers expose:

```text
POST <embed-endpoint>
content-type: application/json
authorization: Bearer <token>          (only with embed-token-file)

{"model": "<embed-request-model>", "input": ["...", "..."], "encoding_format": "float"}

200
{"data": [{"index": 0, "embedding": [0.01, ...]}, ...]}
```

- The answer can give the entries in any order: the provider places each by its `index`. Each index comes once, and each text gets one. The provider makes each vector unit length.
- **Batches.** One request takes at most `embed-batch` texts (default 32) and at most `embed-request-bytes` of body (default 1 MiB). The provider measures the body as it serialises it, escaped characters included. A longer call becomes several requests in order. A text whose request alone passes the bound is refused alone.
- **A request that the endpoint does not take.** An answer 400, 413 or 422, a 500 that stays after the retries, or an answer that is not valid (a wrong count, an index twice or out of range, a wrong dimension, a component that is not finite, a vector of length zero), to a request of several texts, cuts the request in halves and sends each half, down to the texts that the endpoint does not take. A text alone that gets one of these answers is refused, under the probe rule of section 1. One bad text costs about 2 log₂(n) more requests; an endpoint that takes no text costs at most 2n − 1 requests for a call of n texts, then the probe.
- **Time-out.** `embed-timeout` (default 30 s) bounds one request, from the connect to the last byte of the answer, and the deadline of the call shortens it. The connect alone has at most 10 s. An answer has at most 16 MiB.
- **Retries.** A refused or reset connection, a time-out, a 429, 500, 502, 503 or 504 get `embed-retries` more attempts (default 3), after a wait of 0.5 s that doubles at each retry, or after the `retry-after` of the answer when it is longer, up to `embed-timeout`. `retry-after` is a count of seconds or an HTTP date. A host that does not resolve, a TLS error, a 401, 403, 404 and any other status get no retry. A call with `Role::Query` gets no retry (section 10).
- **Places.** At most `embed-concurrency` requests run at once (default 4), for all the callers of the provider together. So at most `embed-concurrency` × `embed-request-bytes` of requests are in flight: 4 MiB by default. The follower makes one call at a time, so it holds at most one place, and the queries have the others.
- **Where the texts go.** A text goes only to the host of `embed-endpoint`:
  - The client follows no redirect: a 3xx is `Unavailable`, so a POST never goes to another host.
  - It uses no proxy, and reads none of `HTTP_PROXY`, `HTTPS_PROXY` and `ALL_PROXY`. The client of the prototype reads them by default, and its test shows the request then goes to the proxy.
  - It resolves a loopback host itself (section 3): `localhost` connects only to `127.0.0.1` and `::1`, never through `/etc/hosts` or DNS. A remote name resolves through the system, on the calling thread: the client starts no thread of its own for a lookup.
- **The token.** `embed-token-file` names a file of one line: the bearer token. The provider reads it at the open of the store; a new token needs a new open. The token never goes to a log, an error, a metric, a `Debug` value or a file of the store. A URL with a user or a password is refused at the open, because the start line names the host of the URL, and a URL is not a place for a secret. The client crates log the head of a request, `authorization` included, at the `log` level TRACE. So no skin of ZOE lets the targets `ureq` and `ureq_proto` log below DEBUG, whatever the filter of the operator says, and a test of ZOE-395 checks it with a filter at TRACE.
- **TLS.** An `https` URL uses rustls with the ring provider, as the rest of ZOE does, and the certificates of the system, or those of `embed-tls-ca`. The open of an `https` endpoint fails when it finds no certificate of the system and no `embed-tls-ca`, and the error names `embed-tls-ca`: the server image holds no certificates.
- **The client.** ureq 3.5: blocking, no async runtime, rustls without a provider of its own (the code gives it ring), and a resolver that the code gives it (`Agent::with_parts`). ureq 3.6 needs rustls 0.23.48, which deprecates the ring provider that `zoe-client` and `zoe-server` use, so clippy with `-D warnings` fails on the workspace. The other way is `#[allow(deprecated)]` on those two calls. The move of the workspace to the next rustls provider, which also chooses its key exchange, post-quantum included, is a card of its own.

### 3. A remote endpoint (Q3)

- The host of `embed-endpoint` is **loopback** when it is `localhost` (in any case) or a literal loopback address: `127.0.0.0/8`, `::1`, or `::ffff:127.0.0.0/104`. Any other host is **remote**: another name, the address of the machine on its network, `0.0.0.0`. The rule reads the host as written, and the resolver of section 2 keeps a loopback host on the loopback.
- "Loopback" covers the first hop only. A local server can send the texts on to another host; ZOE cannot see that. So with a loopback endpoint, ZOE sends nothing off the machine; what the local server does is the operator's.
- A remote host needs `embed-remote` true. Without it, the open of the store fails before any request: `zoe serve` with a usage error (exit code 2), `zoe.Storage` with `StorageError`; the message names `embed-remote` and the host.
- A remote host needs `https`. A remote `http` URL fails the open in the same way, also with `embed-remote` true: the opt-in is the decision to send the texts away, not to send them in clear.
- The opt-in sends the text of each passage of the policy, and also the text of each vector query, to the remote host.
- The open logs one INFO line for each provider: the model id, the provider, and for an endpoint its host and port and `loopback` or `remote (embed-remote)`. The line holds no path, no query and no token.
- The count of the bytes sent: section 9 and open point 1.
- Goal 11, F21, "Retrieval" item 2, the risk of a remote provider and the invariant of `zoe-vectors` become: "The default provider is an endpoint with no built-in address, so nothing is embedded until the operator configures one. An endpoint off the loopback is remote: it needs `embed-remote`, the start logs it, and `zoe_vectors_remote_bytes_total` counts its bytes." ZOE-395 makes the change.

### 4. The local ONNX provider and the flag `onnx`

- **The flag.** A cargo feature `onnx` of `zoe-vectors`, which `zoe-server` and `zoe-py` forward under the same name. The default build, the release binary and the default wheel do not turn it on (the plan of phase 8, "What is left out, and why"). A build without it refuses `embed-provider onnx` at the open with an error that names the flag.
- **The runtime: tract** (`tract-onnx` 0.23), a runtime in Rust, with `default-features = false`. It needs no native library and fetches nothing at build time. Its kernels in assembly build with the C compiler of the target. The default feature `transformers` of tract-onnx adds operators of attention, one of which runs on the global pool of rayon (a thread for each core, which stays after the call). Without it, a graph that holds such an operator fails to load, with an error that names the operator. Both models of section 7 load without it.
- **The tokenizer.** The crate `tokenizers` 0.22 with the feature `fancy-regex` and no default feature: no C and no C++ code. It cuts a text at `embed-max-tokens` (default 512). The provider pads itself.
- **The model directory.** `embed-model-dir` names a directory that holds `model.onnx` and `tokenizer.json`, and can hold `config.json` and `1_Pooling/config.json`, as sentence-transformers writes them. Nothing is fetched at run time. The open checks that the two files exist, and that `embed-max-tokens` is at most the positions that `config.json` gives (`max_position_embeddings` less 2 for a model of the XLM-R kind: 512); it loads nothing. The graph takes the inputs `input_ids`, `attention_mask` and, when it has it, `token_type_ids`, as `int64` of shape (batch, tokens), and gives `last_hidden_state`, or its first output, of shape (batch, tokens, width).
- **Pooling and normalisation.** `embed-pooling` is `cls` (the vector of the first token) or `mean` (the mean of the vectors of the tokens that the mask keeps). By default, `1_Pooling/config.json`, else `mean`. Then L2 normalisation.
- **A refusal.** A text that the tokenizer does not take, or whose run of the graph fails, is refused. A group of several texts whose run fails runs again one text at a time, so the refusal falls on the text. The probe rule of section 1 applies.
- **Batches and threads.** A call sorts its texts by their count of tokens and cuts them into groups of `embed-batch` texts (default 1 for the ONNX provider), each padded to its longest text. It runs the groups on at most `embed-threads` threads (default 4, at most the cores of the machine), which exist for the length of the call only: each thread takes the next group until none is left. So no thread exists outside a call, and none at the import of `zoe` or at the open of a store. A query of one text runs on one thread, beside the threads of the follower, and never waits for them. On the machine of the spike a group of one passage gave the most passages a second.
- **The loaded model.** The first call loads the model (0.3 to 0.6 s on the machine of the spike) and logs the sha256 of `model.onnx` and of `tokenizer.json` at INFO. The process keeps one loaded graph for each path and sha256 of `model.onnx`, and shares it between the stores that name the same files. The weights of the model of the runs are 428 MB in float32; the memory of a loaded model was not measured.

### 5. The identity of a model id

The vectors under one model id must come from one model, called in one way: the policy of `zoe.vectors` compares and fuses them as one space. So the keys that change a vector are part of the identity of a model id: the model behind the endpoint (`embed-request-model`) or the files of `embed-model-dir`, the prefixes, the pooling and `embed-max-tokens`. Two models of the same dimension, such as the two of section 7, give vectors that the store cannot tell apart. A change of one of these keys under the same id mixes two spaces until a pass embeds every text again.

- `embed-query-prefix` and `embed-passage-prefix` go before each text of their role in both providers (default: none). The models of the e5 family need `query: ` and `passage: `, and a local inference server does not add them.
- The start line names the model id and the provider; the first load of an ONNX model logs the sha256 of its files.
- Whether the follower records a fingerprint of these keys for each model id, so that a change starts a pass: open point 5.

### 6. The stub of the tests

The provider `stub` gives the vector of a text from its words: each word, in lower case, adds +1 or -1 to one of `embed-dimension` components, which xxh3-64 of the word with a fixed seed picks; then the vector becomes unit length. A text with no word is refused. Its model id is always `stub-<dimension>`: it does not take `embed-model`, so its vectors never stand under the id of a real model. Texts that share words give near vectors (the tests of agreement and fusion mean something), and one text gives the same bits on every machine and in every build. It needs no file and no network. The start logs it at WARN, because its vectors carry no meaning. In which builds it exists: open point 7.

### 7. The model of the runs (Q9)

**granite-embedding-107m-multilingual**, licence Apache 2.0:

| | |
| --- | --- |
| Architecture | encoder of the XLM-RoBERTa kind, 6 layers, width 384, 12 heads |
| Parameters | 107 M |
| Dimension | 384 |
| Tokens | at most 512; the tokenizer of XLM-R (250,002 pieces) |
| Pooling | `cls`; no prefix |
| Languages | the 12 that its model card names |
| Revision | `d6cffd338414d6a1c1f5decfad5fec62eebc90d5` of its repository on the public model hub |
| `model.onnx` | 428,102,968 bytes, sha256 `387e6f91dce3c651cb3dc06661d74fb1d3947f20ed9c3ecf49d2b3b77086b954` |
| `tokenizer.json` | sha256 `7fc9e475f2ac473f070052d92b0c46ec2b91d9cd672935feb6fd837a65d33f78` |
| `1_Pooling/config.json` | sha256 `7fae3727656cff4a760964a58f1e4b31695c97c75d2e26346df32a87d494bbca` |

A step of `just bench vectors` (ZOE-408) downloads these files into `target/` and checks their sha256; nothing commits them. The runs set `embed-pooling cls`, so they do not depend on the pooling file. No model is in the repository or in a wheel. A site can run another model: the model id of its policy is its own. Where the address of the files may be written: open point 4.

The second choice is multilingual-e5-small (MIT licence, 12 layers, width 384, about 100 languages, prefixes `query: ` and `passage: `, mean pooling): half the passages a second of the model of the runs on the same machine (finding, section 5). Open point 3.

### 8. The keys

- **The faces.** Each key is a key of `<zoe>` with its twin `ZOE_EMBED_...`, which the section reads when it does not set the key; a query key of `zoe://` with the same name; a keyword argument of `zoe.Storage` with `_` for `-` (`embed_endpoint`); and an option of `zoe serve` (`--embed-endpoint`) with the same twin, and a key of `<zoe-server>`. `zoe://` and `zoe.Storage` do not read the twins, as for the other keys.
- **One provider for each store.** In `zoe serve`, the options, their twins and the keys at the top level of the configuration file or of `<zoe-server>` give the provider of the store of `--path` only, as `--quota` and `--encryption-key-file` do. A `[storages.NAME]` table, or a `<storage NAME>` section of `<zoe-server>`, gives the keys of its store; it inherits none. So the opt-in of a remote host is a decision for each store, that is each site. A provider belongs to its store: its places, its threads and its counters are its own. A server with k stores runs at most k × `embed-threads` threads of the ONNX provider; the stores share a loaded model (section 4).

| Key | Default | Value |
| --- | --- | --- |
| `embed-provider` | `endpoint` | `endpoint`, `onnx` (a build with the flag only) or `stub` (open point 7). |
| `embed-model` | none | The model id that the provider answers for, as the policy of `zoe.vectors` lists it, 1 to 200 bytes of UTF-8. Necessary with `endpoint` and `onnx`; refused with `stub`. |
| `embed-endpoint` | none: no built-in address | The URL of the embeddings route of an endpoint, `http` or `https`, such as `http://127.0.0.1:8080/v1/embeddings`. Without it, an endpoint provider does not exist, and nothing is embedded. |
| `embed-request-model` | the model id | The value of `model` in each request to the endpoint. |
| `embed-token-file` | none: no `authorization` header | A file of one line: the bearer token of the endpoint. A leading `~` is the home directory. |
| `embed-remote` | `false` | A boolean. True lets the provider send texts to an `https` endpoint whose host is not a loopback address. |
| `embed-tls-ca` | the certificates of the system | A PEM file of the certificates that sign the certificate of an `https` endpoint. A leading `~` is the home directory. |
| `embed-batch` | 32 for `endpoint`, 1 for `onnx` | The most texts of one request, or of one run of the graph, 1 or more. |
| `embed-request-bytes` | `1MB` | The most bytes of the body of one request, 1 or more, with the units of `cache-size`. |
| `embed-concurrency` | `4` | The most requests to the endpoint at once, 1 or more. |
| `embed-timeout` | `30s` | The longest time of one request, with the syntax of `lock-timeout`, more than 0. |
| `embed-retries` | `3` | The retries of a request of the follower, 0 or more. |
| `embed-model-dir` | none | The model directory of the ONNX provider. A leading `~` is the home directory. Necessary with `onnx`. |
| `embed-threads` | `4`, at most the cores of the machine | The most threads of one call of the ONNX provider, 1 or more. |
| `embed-pooling` | from `1_Pooling/config.json`, else `mean` | `cls` or `mean`, for the ONNX provider. |
| `embed-query-prefix` | empty | The text before each query, for both providers. |
| `embed-passage-prefix` | empty | The text before each passage, for both providers. |
| `embed-max-tokens` | `512` | The most tokens of one text for the ONNX provider, at most the positions of the model; the tokenizer cuts the rest. |
| `embed-dimension` | none | The dimension of the stub, necessary with `stub`. With another provider, a check: an answer of another dimension is not valid. |

The open of a store with keys that do not agree (a key of the endpoint with `onnx`, a missing `embed-model`, a value out of its range) fails: `zoe serve` with a usage error (exit code 2) that names the key; `zoe.Storage` with `ValueError` for a value out of its range, as its other keys do, and with `StorageError` for the refusal of a remote host (section 3), as the tests of ZOE-395 expect.

### 9. Metrics and logs

- `zoe_embed_latency_seconds{storage, provider, model, role}`: a histogram of the time of each call of a provider. `provider` is `endpoint`, `onnx` or `stub`; `role` is `query` or `passage`. The specification names `provider` only. `role` keeps the queries apart: the calls of the follower take hundreds of milliseconds, those of a query a few. `storage` and `model` tell the providers of a server apart.
- `zoe_vectors_remote_bytes_total`: the bytes of the bodies of the requests that a provider sends, retries and probes included. What it counts and its labels: open point 1. The ONNX provider and the stub send nothing, so their count stays 0.
- One INFO line at the open for each provider (section 3); one INFO line at the first load of an ONNX model (section 4); one WARN line for the stub.
- The follower logs one line at the first failed step and one at the recovery (section 11). A query logs nothing: its reason goes to its caller.
- A log line holds no text, no component and no token.

### 10. A query

A vector clause embeds the text of its query with the provider of the first model of the policy, with `Role::Query`, in the thread of the query, outside any lock of the core. In `zoe serve` that is a thread of the read pool (`--blocking-threads`); in the process, the thread of the caller, with the GIL released (ZOE-402).

- **The deadline.** The call has a deadline of the smaller of `embed-timeout` and 5 s, which covers the wait for a place and the request. A query gets no retry: it does not wait for a busy endpoint, and the follower retries for itself.
- **The waiters.** At most `embed-concurrency` queries of a store wait for a place of the endpoint at once. A query past that bound fails its vector clause at once with the reason "busy". Amendment (ZOE-503): the bound counts the queries in a call, those that wait for a place and those whose request runs. So at most 4 threads of the read pool wait on the endpoint of a store by default, and the reads of the other connections keep the rest of the pool.
- **The cost**, on the machine of the spike, with the model of the runs (finding, section 7): 3.4 to 3.7 ms at the p50 with the ONNX provider (p99 under 4.5 ms; under 11 ms at a higher load), and 3.9 ms at the p50 and 6.6 to 8.4 ms at the p99 beside a follower that embeds on 4 or 6 threads; 2.8 to 3.1 ms with a local inference server on the loopback; 0.1 ms for the protocol alone.

### 11. The follower and its provider (G4)

ADR 0071, section 6, gives the follower. This record adds how it calls a provider and what it does with an error:

- **Batches.** The follower gathers the passages to embed of all the texts of its step, from all its transactions, into calls of `max_batch()` passages: `embed-batch` × `embed-threads` for the ONNX provider (4 by default), `embed-batch` for an endpoint (32). It does not call the provider for each text: a Document has 1 to 9 passages.
- **One call at a time.** The follower makes one call at a time, with `embed-retries`, so the queries keep the other places of the endpoint and the rest of the CPU.
- **A put after its call.** It puts the vectors of a text after the call that gives its last passage, not at the end of the step, so the lag of a text is its wait and one call. It acknowledges at the end of the step, as ADR 0071 says.
- **The copy of a passage that did not change.** Before it embeds a text, the follower reads the vectors of the previous delta of the key for the model, and copies the vector of each passage whose bytes are those of a passage of the previous text, as ADR 0071, section 6, "The costs", allows. An edit moves the offsets of every passage, but the cut ends a passage at the end of a sentence, so the bytes of the later passages do not change: the copy finds a passage by its bytes. A save of B5 `edit` rewrites the title and the description of a Document: with the copy, 1.1 passages of a Document go to the provider at the mean, against 5.0 without it (finding, section 5).
- **G4.** At the 7 to 8 saves a second of B5 `edit` on `small`, the copy brings the demand from about 40 passages a second to about 10. On the machine of the spike, 4 threads of tract give 42 to 58 passages a second with the model of the runs: G4 holds with the copy with a margin of 4 to 6, and is at risk without it, since Zope shares the CPU in the run of G4 (finding, section 5). ZOE-396 measures the rate on the reference machine, and ZOE-408 runs G4.
- **A failed step.** On `Unavailable` or `Invalid`, the follower ends the step with no acknowledgement, as ADR 0071 says. It logs one line at the first failed step: WARN for `Unavailable`, ERROR for `Invalid`, with the model and the reason. Then it waits before the next step: 1 s, doubled after each failed step, at most 60 s; a new tid does not end the wait. The wait goes when no policy lists the model any more, so a policy that comes back calls the provider at once, and a failure then waits 1 s again. At the first step that succeeds after failures, it logs one INFO line with the count of failed steps. No line comes between.

**How these rules fit "pending" and "no acknowledgement" of ADR 0071.** A refusal is the only outcome that lets the position pass a text with no vector; that text stays pending, as ADR 0071 says. With the probe rule, a refusal now means that the provider works and does not take this one text, so a wrong configuration can no longer pass every text as refused and acknowledged. A fault of one text (a text too long for a server, an empty answer, a text that the tokenizer does not take) becomes a refusal of that text by the halves of section 2 or the reruns of section 4, so it cannot stop the follower. What is left for "no acknowledgement" is a fault of the provider or of its configuration, for every text: the follower waits for it with the back-off, and the lag shows it. If the fault lasts past `outbox-max-age`, the sweep drops the consumer, and the follower runs a pass when the provider comes back, as ADR 0071 says.

### 12. Stop and close

- **The close of `zoe.Storage`** sets the stop flag of the follower, then waits for its thread. A call in flight ends after its current request (at most `embed-timeout`) or its current group of the graph; a wait between two attempts or two steps ends at once. The step ends with no acknowledgement, and the next open does it again (ADR 0071, section 6). A query in flight ends at its own deadline.
- **`zoe serve`** sets the stop flag of each follower at the start of the stop. If a request of the follower still runs at the end of `--shutdown-timeout`, the server closes the store without it, as for a call of a session: the step has no acknowledgement, and the next start does it again.

### 13. The cards

- ZOE-395: sections 1 to 3, 5, 6, 8, 9 and 12, for the endpoint and the stub; the resolver, the guard of the TRACE logs, the refusal with no certificate.
- ZOE-396: section 4 and the flag; its known-answer test holds within a cosine of at least 0.99999 for each text against the vectors of its script; it reports `just tree zoe-py` with the flag.
- ZOE-399: section 11: the batches, the put after its call, the copy, the back-off and the two log lines.
- ZOE-402: section 10.
- ZOE-408: the model files of section 7 and the run of G4.

## Consequences

- ZOE sends nothing off the machine until the operator writes an `embed-endpoint` with a remote host and `embed-remote`. The default build embeds nothing until an `embed-endpoint` exists.
- The extension module links ureq (blocking, no async runtime), and with the flag, tract and tokenizers. `cargo tree -p zoe-py -e normal` stays as ADR 0001 says: tokio only through `zoe-client`, no rmcp. rayon comes with tokenizers; the provider starts none of its threads (finding, section 4).
- A build with the flag is larger: a static x86-64 musl binary of tract, tokenizers and a test of one embedding is 28.7 MB, stripped. So the release binary and the default wheel stay without it.
- `just check` gets a clippy line for `zoe-vectors` with the flag, and the Dagger function `check` runs it (ZOE-396).
- The tests in CI use the stub, the test server of the endpoint, and the tiny model of ZOE-396. No test of CI loads the model of the runs.
- The vectors of an endpoint and of the ONNX provider with the same model and the same prefixes agree: the model of the runs through llama.cpp (float16 weights) and through tract (float32) gave a lowest cosine of 1.00000 on 64 passages. So a site can move from one provider to the other under the same model id.

## Alternatives

- **ONNX Runtime through `ort`.** The reference runtime, and on x86-64 it can be the fastest. On the machine of the spike it gave fewer passages a second than tract at each thread count, near tract at a low load and half of it at a high load, and it embedded a query or one passage faster, since it splits one run over its threads (finding, section 4). Not taken, for its build: it has no build for musl, so the static binary cannot link it, and a static binary cannot load it at run time; `ort` downloads a static library at build time from its own host; it keeps the threads of its pool after the first call; on macOS its default policy adds CoreML, which fails on the model of the runs until the code asks for the CPU. The prototype holds its session behind a lock, so a query waited 160 ms at the p50 for a batch of the follower; the concurrent runs of one session that ONNX Runtime allows were not tried.
- **rten.** A runtime in Rust that reads ONNX. Not taken: a third to a half of the rate of tract here, its pool scaled badly on a loaded machine, and it keeps 10 threads after the first call with 4 asked.
- **candle.** Not tried: its models are Rust code of each architecture over safetensors weights, and the specification names ONNX.
- **A built-in address of an endpoint, or a probe at the start.** Q3: no built-in address. A probe at the start would send a text before the first commit; the dimension comes with the first answer instead.
- **Every endpoint is remote** (Q3 (b)). Not taken by the human.
- **A name that resolves to the loopback counts as loopback.** Not taken: a later lookup can give another address. The rule reads the host as written, and the resolver keeps `localhost` on the loopback.
- **The proxy of the environment.** Not taken: a text would go to the proxy, a host that the operator did not name in `embed-endpoint`.
- **A refusal for each text that the endpoint does not take, with no probe.** Not taken: an endpoint that answers 400 to everything would pass every text as refused, and the follower would acknowledge them all.
- **An error of the whole call for any fault of one text.** Not taken: one text that a server never takes would stop the follower until the sweep drops it.
- **The answer in base64.** Smaller answers, but not every local server gives it. The protocol costs 0.1 ms on the loopback.
- **`reqwest` blocking.** It runs a tokio runtime on a thread of its own, against Q6 and ADR 0001 in the extension module.
- **The multithreaded kernels of tract (`multithread-mm`), and its feature `transformers`.** They bring the pool of rayon. The provider runs groups on threads of its own instead, which exist only during a call.

## Open points

The human took the recommendation of each point at the acceptance. The decision above follows them. Points 1 and 7 change the text of ZOE-395, and point 5 the text of ADR 0071.

1. **The byte counter.** ZOE-395 tests that "the counter grows by the bytes of each request" against a loopback test server, with the label `provider`; section 3 counts only the bytes to a remote host. (a) Count only the bytes to a remote host, `zoe_vectors_remote_bytes_total{storage, model}`, and change the test of ZOE-395: a test hook that marks its test server remote, or an `https` test server with `embed-remote`. (b) Count every byte that a provider sends to an endpoint, `zoe_vectors_remote_bytes_total{storage, provider, model, remote}`, where `remote` is `true` for a host off the loopback; "what left the machine" is the sum with `remote="true"`. Recommended: (b). The test and the invariant of ZOE-395 stay as they are, and the bytes to a loopback server, which leave the process, show too.
2. **The runtime.** (a) tract (recommended), for its build: a static musl binary and no native library. Its speed on the machine of the spike comes partly from the matrix unit of Apple silicon, which its kernels use, and may not carry to x86-64. (b) ONNX Runtime, if the reference machine shows it much faster with the model of the runs: then the flag holds for the wheel and a glibc binary only, not for the static binary. ZOE-396 measures both on the reference machine with the example `measure` of the prototype before it builds.
3. **The model of the runs.** (a) granite-embedding-107m-multilingual (recommended): Apache 2.0, 6 layers, twice the throughput of multilingual-e5-small, 12 languages. (b) multilingual-e5-small: MIT, about 100 languages, half the throughput. The language of the stand-in labelled set must be one of the languages of the model; with a language outside the 12, (b).
4. **The address of the model files.** The repository of the model on the public model hub is a path that names its publisher, and CLAUDE.md asks for generic texts. (a) The path appears once, in the step of `just bench vectors` that downloads the files, beside their sha256; the documents give the name of the model, its revision and the hashes (recommended, as this record does). (b) Only the name and the hashes in the repository; the operator of the runs gives the address.
5. **The identity of a model id** (section 5). (a) The follower adds a fingerprint of the keys of section 5 (with the sha256 of the model files for the ONNX provider) to the name of its consumer, as ADR 0071 adds the fingerprint of the policy, so a change of the model behind an id starts a pass and the vectors of one id stay of one model (recommended; an amendment of ADR 0071, section 6, that ZOE-399 builds). (b) No record: the start line and the log of the hashes show the model, and the operator gives a new model id to a new model.
6. **Several providers at once**, for the switch of a model (ADR 0071, section 7). (a) The flat keys give one provider. For several, `<zoe>` takes `<embedding>` subsections, and a `<storage NAME>` section of `<zoe-server>` takes them too; each holds the keys of section 8 without `embed-`, `model` included. The configuration file of `zoe serve` takes `[[storages.NAME.embedding]]` tables, and `[[embedding]]` at the top level for the store of `--path`. `zoe.Storage` takes `embeddings`, a list of dicts with the same keys, `_` for `-`. `zoe://`, the twins and the options give only the flat keys. A store with the flat keys and subsections fails its open (recommended; ZOE-399 builds it, with the switch). (b) One provider for each store in phase 8: a switch of model stops the queries of the vector mode until the new pass ends.
7. **The stub in the builds.** ZOE-395 puts it behind the feature `testing`. (a) In every build, as the value `stub` of `embed-provider`, logged at WARN (recommended): the Python and Plone tests need it through the keys of the wheel that they build, and its id `stub-<dimension>` never stands for a real model. (b) Only behind the feature `testing`, so a production build cannot give meaningless vectors.

## Amendment (ZOE-450): the marks of a pass

Status: accepted. Card ZOE-450 (#956). It changes no on-disk format, no wire protocol, no public Python API and no key. It amends section 5, the copy of section 11 and open point 5 (a), ADR 0071, section 6 ("A pass"), and items 1, 2 and 4 of the amendment of ZOE-414 of ADR 0073.

Section 5 asks that the vectors under one model id come from one provider. Open point 5 (a) puts the fingerprint of the provider in the name of the consumer of the follower. That consumer gets its row only when the pass ends, and a vector does not tell its provider. So a pass of a provider B that stopped before its end left vectors of B beside those of the old provider A, and no row told it. After a return to A, the follower found the live consumer of A and stepped from it: the vectors of B stayed, and a query ranked the two. With two dimensions, the load of the index refused the vectors, and the index stayed unavailable after the pass that made them one again. A first pass of A that stopped, then a pass of B, kept the vectors of A in the same way.

**The marks.** A mark names a provider whose vectors the store can hold for one catalog and one model id. It is a consumer of the topic `zoe.vectors` of the outbox, named with the oid of the catalog in 16 hexadecimal digits, `/`, the model id, `/`, and the fingerprint of the provider in 8 hexadecimal digits. No message goes to that topic.

**The order of the writes of a pass:**

1. Before its first write of vectors, the pass writes a mark for each other provider that a row of the follower names for the catalog and the model (a consumer in any state, or a mark, in the store or in a base of a fork), then its own mark, then it unsubscribes its own consumer when it has one. Each is a write with a sync, and the vectors come after them. So a mark is durable before the first vector of its provider. A pass that writes nothing, as when its provider does not answer, leaves no mark.
2. The puts, with no sync of their own.
3. The drop of the catalog, then the subscribe of its consumer, with a sync that makes each put before it durable.
4. The removal of the other rows of the follower for the catalog and the model, consumers and marks, its own mark last.

**The rules of a start:**

- A lane steps only when its consumer is live and is the only row of the follower for the catalog and the model. Else it runs a pass.
- A pass keeps the vectors that it finds, with the skip of ADR 0071, section 6, step 3, only when the rows name its own provider alone, those of the bases of a fork included. Else it embeds every text again. A vector does not tell its provider, so the pass cannot keep those of its own provider alone.
- A pass never copies a vector from an earlier delta of a text, whatever the rows name. A pass embeds the live texts only, so an earlier delta keeps the vectors of the old provider until a pack removes it. After a change of the cut, or after a text that the provider refused, a copy would put such a vector under the live delta. The copy of section 11 is for a step alone.
- A step copies only vectors of its own provider. The position P of its consumer is the tid at which a pass or a step of the same provider ended. The previous delta of a text that a step embeds was live at P, or came after P. When it was live at P, its rows come from that provider, or it has none, as for a text that the provider refused. When it came after P, it has no rows, or those of a step of the same provider that failed. A text that was unindexed and set again has no previous live delta, so the step copies nothing for it. A step embeds only the last of several deltas of one text, and the delta before it has no rows.
- A pass that embeds every text again removes the vectors of a text that the provider or the store refuses: they can come from the other provider.

| A crash or a stop | What the next start finds | What it does |
| --- | --- | --- |
| before or between the marks | no vector of B | with A, a pass that only reads and removes the marks, or one that embeds every text again when the mark of B stands; with B, a pass that embeds every text again |
| after the marks, before the consumer of B | the marks of A and B | with A or B, a pass that embeds every text again |
| after the consumer of B, before the removal of the rows of A | the rows of A and B | with A or B, the same |
| before the removal of the mark of B | the consumer and the mark of B | with B, a pass that only reads and removes the mark; with A, a pass that embeds every text again |
| a first pass of A, after its mark | the mark of A | with A, a pass that goes on from the vectors that it finds; with B, a pass that embeds every text again |

**Why it is no change of the format.** `outbox_consumers` is a key space of format 5 with any topic of at most 255 bytes and any name of at most 255. ADR 0071 says that the consumers of the follower in it are not part of the format and need no row of their own. A mark is one more of them.

| | What the marks do there |
| --- | --- |
| `zoe backup`, `zoe restore` | a dump holds no consumer, so no mark. A dump taken during a pass restores vectors of both providers, and the pass of the restored store keeps them. ADR 0071, section 10, asks for a new full dump after a pass that follows a change; it also ends this case |
| pack | the floor of a pack reads the consumers of the feed only, so a mark keeps no transaction row |
| `outbox-max-age` | the sweep drops a consumer of a topic only for an old message of that topic, so a mark never goes with its age |
| a fork | its overlay starts with no consumer and no mark (ADR 0064, section 11). A pass of a fork also counts the providers that the rows of the follower in each base name at its start, through `Store::fork_base_consumers` (ZOE-551). When all of them name the provider of the pass, it embeds only the texts that the fork changed. Else, as in a fork with another provider or a fork made during a pass of its base, it writes a mark for each of them and embeds every text again, into the overlay. The base keeps its vectors. A later pass of such a fork embeds every text again too, because the rows of the base stay |
| a read-only open | the follower does not run. The holder reads the marks and answers from the store; a collection of `qdrant` stays unavailable, as a read-only open does not write it |
| an older build | it opens the store and does not read the marks. It leaves them, so the next start of this build runs a pass again |

**The queries.** During a pass, and after one that stopped, the rule of ADR 0073 (amendment of ZOE-414, item 3) holds: the index is dropped, and the exact search reads the vectors of the store at the snapshot, old and new, with `lag` past 10,000 rids. The vectors of another dimension than the query vector give no hit. The index now takes this state from the rows of the follower too: when they name more than one provider of the model, an index that opens drops its vectors, and so does one that did not load. When the pass ends and the rows name one provider, the index loads from the store. So an unavailable index loads again at the end of a pass, and a return to A, whose fingerprint the index can hold already, loads it too. At a load with no live consumer, the index records the provider of the mark of the first pass.

**Limits.**

- A pass that an older build stopped left no mark. `zoe catalog rebuild-vectors` with the `embed-*` options embeds every text again. The same command repairs a restore of a dump taken during a pass.
- A base that changes its provider after the pass of a fork changes the vectors that the fork reads from it. The follower of the fork steps from its own consumer, so it does not see the change. The next pass of the fork embeds every text again, and `zoe catalog rebuild-vectors` with the `embed-*` options on the fork does it at once.
- The vectors of a text delta that is not live stay those of the old provider until a pack removes the delta: a query as of an old tid can read them, as before.
- A pass writes no mark while it only reads. When an operator unsubscribes the consumer of A, the process stops before the next pass of A ends, and the next start has the provider B, no row names A: the pass of B keeps the vectors of A. `zoe catalog rebuild-vectors` repairs this case too.

**Alternatives.**

- **A row in `meta`, a byte in the frame of a vector or a key space of the marks.** Each is a change of the format. Not needed.
- **The state or the position of the consumer of the provider.** A live consumer holds the floor of a pack, a dropped one tells a sweep, and any row under that name tells an older build that the provider has a position. Not taken.
- **A key in the namespace `zoe.vectors`.** It holds the policies, one for each catalog, and a write of it is a transaction of the store that each reader of the policies follows. Not taken.
- **The removal of every vector of A before the first one of B.** The store never holds two providers, and a pass that stopped can go on. But the queries have no vector until the pass puts them, against item 3 of the amendment of ZOE-414. Not taken.
- **`unavailable` until the pass ends.** The vectors would never rank across two providers. The amendment of ZOE-414 chose the search of the store during a pass. Not taken.
