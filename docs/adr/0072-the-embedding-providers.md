# 0072. The embedding providers: the trait, the endpoint and the opt-in of a remote host, the local ONNX provider behind the flag `onnx`, and the model of the runs

Status: proposed. Card ZOE-391, a spike (finding: `docs/spikes/embedding-providers.md`; prototype: branch `spike/ZOE-391` at `a1ccf092`). This record gives the trait of an embedding provider, the endpoint provider and its protocol, the rule of a remote endpoint, the local ONNX provider and its build flag, the stub of the tests, the keys of all of them in `<zoe>`, `zoe://`, `zoe.Storage` and `zoe serve`, and the model of the runs of phase 8. It records the decisions Q3 (a), Q6 (a) and Q9 (a) of the plan of phase 8 (#850). It adds public keys and a build flag, so it waits for the human. It changes no byte of the store and no message of the wire. The follower that calls the providers is ADR 0071, section 6.

## Context

F21 asks for "pluggable embedding providers (an endpoint by default, the local ONNX provider behind a build flag)", and F37 names the same flag. "Retrieval, `zoe-vectors`", item 2, says that "a remote provider is opt-in per site and logged, so a site's content leaves the site owner's server only by a decision". The metrics are `zoe_embed_latency_seconds{provider}` and `zoe_vectors_remote_bytes_total` ("what left the server, by provider"). The risk table names "a remote embedding provider sends content off the site owner's server". Goal 11 and the invariants of `zoe-vectors` say "local by default", which disagrees with F21 (Q3).

The decisions of the human:

- Q3 (a): the endpoint is the default provider and has no built-in address, so nothing is embedded until the operator configures one. An endpoint whose host is not a loopback address is remote: it needs an opt-in key, the start logs it, and its bytes count in `zoe_vectors_remote_bytes_total`.
- Q6 (a): the providers run in the process that holds the store, in both modes. The extension module links no new async runtime: ADR 0001 (with ADR 0035 merged into it) lets it link tokio only through `zoe-client`, and never rmcp.
- Q9 (a): one open multilingual model, chosen here, with an open licence, is the model of the runs of G2, G3, G4 and G6 on the reference machine, with the ONNX provider.

ADR 0071 (proposed) gives what the providers feed: a passage of at most 1,000 characters, cut from a text delta; the ids of the models in the policy of a catalog (`zoe.vectors`), 1 to 4 of them; the follower that embeds the passages of each changed text and puts them; a refusal of one text that leaves it pending; and any other error that ends a step with no acknowledgement.

## Decision

### 1. The trait

```rust
pub enum Role { Query, Passage }

pub struct Refusal { pub reason: String }
pub type Outcome = Result<Vec<f32>, Refusal>;

pub enum EmbedError {
    Unavailable(String),
    Invalid(String),
}

pub trait Provider: Send + Sync {
    fn model(&self) -> &str;
    fn dimension(&self) -> Option<usize>;
    fn max_batch(&self) -> usize;
    fn embed(&self, role: Role, texts: &[&str]) -> Result<Vec<Outcome>, EmbedError>;
}
```

- A provider is blocking and safe to call from several threads at once. It lives in `zoe-vectors`, which stays synchronous (Q6).
- `embed` takes a batch of texts and gives one outcome for each, in order: a vector of unit length (L2), or a refusal of that text. A caller cuts a list longer than `max_batch()`.
- `role` lets a model put a prefix before a query or a passage (section 4).
- `model()` is the model id that the policy of `zoe.vectors` lists (ADR 0071, section 2). The follower finds the provider of each model id of a policy by this id.
- `dimension()` is `None` until the provider knows it: an ONNX provider and an endpoint know it after their first answer, the stub at once. Each later answer has the same dimension, or the call fails with `Invalid`.
- What an error does:

| Outcome | Cause | The follower (ADR 0071, section 6) | A query |
| --- | --- | --- | --- |
| a vector | | puts it | uses it |
| `Refusal` | the provider says that this one input is not valid: an endpoint that answers 400, 413 or 422 for that text alone; a text with no word for the stub | counts `refused` in `zoe_vectors_puts_total`, logs one WARN line with the catalog, the index, the rid and the tid, and goes on; the text stays pending | the vector clause fails with the reason |
| `Unavailable` | no answer, a refused connection, a time-out, a 429 or a 5xx after the retries, a 401, 403 or 404, a redirect, a model that does not load | ends the step with no acknowledgement; the next wake tries again | the vector clause fails with the reason |
| `Invalid` | an answer that breaks the protocol: a wrong count, an index out of range, a wrong dimension, a component that is not finite, a vector of length zero | as `Unavailable`, and logs one ERROR line | as `Unavailable` |

A reason names the status, the kind of the failure and the count of bytes of an answer. It never quotes the body of an answer, a text, a header or the token. What a query does with the reason (the mode `hybrid` falls back to its text side, or fails) is ADR 0073 (ZOE-392).

### 2. The endpoint

The default provider. It speaks the common JSON embeddings API that local inference servers expose:

```text
POST <embed-url>
content-type: application/json
authorization: Bearer <token>          (only with embed-token-file)

{"model": "<embed-request-model>", "input": ["...", "..."], "encoding_format": "float"}

200
{"data": [{"index": 0, "embedding": [0.01, ...]}, ...]}
```

- The answer can give the entries in any order: the provider places each by its `index`. Each index comes once, and each text gets one. The provider makes each vector unit length.
- **Batches.** One request takes at most `embed-batch` texts (default 32) and at most `embed-request-bytes` of body (default 1 MiB). A longer call becomes several requests in order. A text whose request alone passes the bound is refused alone.
- **A refused batch.** An answer 400, 413 or 422 to a request of several texts cuts the request in halves and sends each half, down to the one text that the endpoint refuses. So one bad text costs about 2 log₂(n) more requests, and the other texts get their vectors.
- **Time-out.** `embed-timeout` (default 30 s) bounds one request, from the connect to the last byte of the answer. The connect alone has at most 10 s. An answer has at most 16 MiB.
- **Retries.** A refused connection, a time-out, a 429, a 500, 502, 503 or 504 get `embed-retries` more attempts (default 3), after a wait of 0.5 s that doubles at each retry, or after the `retry-after` of the answer when it is longer, up to `embed-timeout`. Then the call fails with `Unavailable`. A 401, 403, 404 or another status does not get a retry.
- **Bytes in flight.** At most `embed-concurrency` requests run at once (default 4), for all the callers of the provider together; a caller past them waits. So at most `embed-concurrency` × `embed-request-bytes` of requests are in flight: 4 MiB by default. The follower makes one call at a time, so it holds one place, and the queries have the others.
- **Where the texts go.** The client follows no redirect: a 3xx is `Unavailable`, so a POST never goes to another host. It uses no proxy, and reads none of `HTTP_PROXY`, `HTTPS_PROXY` and `ALL_PROXY`: the client of the prototype reads them by default, and its test shows the request then goes to the proxy. So a text goes only to the host of `embed-url`.
- **The token.** `embed-token-file` names a file of one line: the bearer token. The provider reads it at the open of the store. The token never goes to a log, an error, a metric, a `Debug` value or a file of the store. A URL with a user or a password is refused at the open, because the start line names the URL host, and a URL is not a place for a secret.
- **TLS.** An `https` URL uses rustls with the ring provider, as the rest of ZOE does, and the certificates of the system, or those of `embed-tls-ca`.
- **The client.** ureq 3.5: blocking, no async runtime, rustls without a provider of its own (the code gives it ring). ureq 3.6 needs rustls 0.23.48, which deprecates the ring provider that `zoe-client` and `zoe-server` use, so clippy with `-D warnings` fails on the whole workspace: the move of the workspace to the next rustls provider is a card of its own.

### 3. A remote endpoint (Q3)

- The host of `embed-url` is **loopback** when it is `localhost` or a literal loopback address: `127.0.0.0/8`, `::1`, or `::ffff:127.0.0.0/104`. The open does not resolve a name. Any other host is **remote**: another name, the address of the machine on its network, `0.0.0.0`.
- A remote host needs `embed-remote` true. Without it, the open of the store fails with an error that names `embed-remote` and the host.
- A remote host needs `https`. A remote `http` URL fails the open, also with `embed-remote` (open point 3).
- The open logs one INFO line for each provider: the model id, the provider, and for an endpoint its host and port and `loopback` or `remote (embed-remote)`. The line holds no path, no query and no token.
- `zoe_vectors_remote_bytes_total{storage, model}` counts the bytes of the bodies of the requests to a remote host, retries included. The specification counts it by provider: one provider serves each model id, so the label `model` names the provider. A loopback endpoint and the ONNX provider count nothing: nothing leaves the machine.
- Goal 11, F21, "Retrieval" item 2, the risk of a remote provider and the invariant of `zoe-vectors` become: "The default provider is an endpoint with no built-in address, so nothing is embedded until the operator configures one. An endpoint off the loopback is remote: it needs `embed-remote`, the start logs it, and `zoe_vectors_remote_bytes_total` counts its bytes." ZOE-395 makes the change.

### 4. The local ONNX provider and the flag `onnx`

- **The flag.** A cargo feature `onnx` of `zoe-vectors`, which `zoe-server` and `zoe-py` forward under the same name. The default build, the release binary and the default wheel do not turn it on (the plan of phase 8, "What is left out"). A build without it refuses `embed-provider onnx` at the open with an error that names the flag.
- **The runtime: tract** (`tract-onnx` 0.23), a runtime in Rust. It needs no native library and fetches nothing at build time. Its kernels in assembly build with the C compiler of the target, which devenv gives for the musl target. ONNX Runtime and rten are not taken (Alternatives).
- **The tokenizer.** The crate `tokenizers` 0.22 with the feature `fancy-regex` and no default feature: no C and no C++ code. It cuts a text at `embed-max-tokens` (default 512). The provider pads itself.
- **The model directory.** `embed-onnx-dir` names a directory that holds `model.onnx` and `tokenizer.json`, and can hold `1_Pooling/config.json`, as sentence-transformers writes it. Nothing is fetched at run time. The open checks that the two files exist and loads nothing. The graph takes the inputs `input_ids`, `attention_mask` and, when it has it, `token_type_ids`, as `int64` of shape (batch, tokens), and gives `last_hidden_state`, or its first output, of shape (batch, tokens, width).
- **Pooling and normalisation.** `embed-pooling` is `cls` (the vector of the first token) or `mean` (the mean of the vectors of the tokens that the mask keeps). By default, `1_Pooling/config.json`, else `mean`. Then L2 normalisation. `embed-query-prefix` and `embed-passage-prefix` go before each text of their role (default: none; the models of the e5 family need `query: ` and `passage: `).
- **Batches and threads.** A call sorts its texts by their count of tokens and cuts them into groups of `embed-batch` texts (default 1 for the ONNX provider), each padded to its longest text. It runs the groups on at most `embed-threads` threads (default 4), which exist for the length of the call only: each thread takes the next group until none is left. So no thread exists outside a call, and none at the import of `zoe` or at the open of a store. The first call loads the model (0.3 to 0.6 s on the machine of the spike). A query of one text runs on one thread, beside the threads of the follower, and never waits for them. On the machine of the spike a group of one passage gave the most passages a second: one passage of 300 tokens is already a large product of matrices, and a larger group only pads.
- **The model is shared.** One loaded graph serves every call of the process for its model id. The weights of the model of the runs are 428 MB in float32; the memory of a loaded model was not measured.

### 5. The stub of the tests

The provider `stub` gives the vector of a text from its words: each word, in lower case, adds +1 or -1 to one of `embed-dimension` components, which xxh3-64 of the word with a fixed seed picks; then the vector becomes unit length. A text with no word is refused. Its model id is `stub-<dimension>`. So texts that share words give near vectors (the tests of agreement and fusion mean something), and one text gives the same bits on every machine and in every build. It needs no file and no network, and it is in every build, so the Python tests of `zoe.Storage` and the Plone tests can use it. The start logs it at WARN, because its vectors carry no meaning.

### 6. The model of the runs (Q9)

**granite-embedding-107m-multilingual**, licence Apache 2.0:

| | |
| --- | --- |
| Architecture | encoder of the XLM-RoBERTa kind, 6 layers, width 384, 12 heads |
| Parameters | 107 M |
| Dimension | 384 |
| Tokens | at most 512; the tokenizer of XLM-R (250,002 pieces) |
| Pooling | `cls`, from its `1_Pooling/config.json`; no prefix |
| Languages | the 12 that its model card names |
| Files | `model.onnx` (428,102,968 bytes, sha256 `387e6f91dce3c651cb3dc06661d74fb1d3947f20ed9c3ecf49d2b3b77086b954`) and `tokenizer.json` (sha256 `7fc9e475f2ac473f070052d92b0c46ec2b91d9cd672935feb6fd837a65d33f78`) of the repository `ibm-granite/granite-embedding-107m-multilingual` at the revision `d6cffd338414d6a1c1f5decfad5fec62eebc90d5` |

A step of `just bench vectors` (ZOE-408) downloads these files into `target/` and checks their sha256; nothing commits them. No model is in the repository or in a wheel. A site can run another model: the model id of its policy is its own.

The second choice is `multilingual-e5-small` (MIT licence, 12 layers, width 384, about 100 languages, prefixes `query: ` and `passage: `, mean pooling): half the passages a second of the model of the runs on the same machine (finding, section 5). Open point 2.

### 7. The keys

Each key is a key of `<zoe>` with its twin `ZOE_EMBED_...`, a query key of `zoe://` with the same name, a keyword argument of `zoe.Storage` with `_` for `-` (`embed_url`), and an option of `zoe serve` (`--embed-url`) with the same twin. The configuration file of `zoe serve` takes them at the top level, for each store, and in a `[storages.NAME]` table, for that store. So the opt-in of a remote host is a decision for each store, that is each site.

| Key | Default | Value |
| --- | --- | --- |
| `embed-provider` | `endpoint` | `endpoint`, `onnx` (a build with the flag only) or `stub` (the tests). |
| `embed-model` | none | The model id that the provider answers for, as the policy of `zoe.vectors` lists it, 1 to 200 bytes of UTF-8. Necessary with `embed-url`, `embed-onnx-dir` or `stub`. |
| `embed-url` | none: no built-in address | The URL of the embeddings route of an endpoint, `http` or `https`, such as `http://127.0.0.1:8080/v1/embeddings`. Without it, an endpoint provider does not exist, and nothing is embedded. |
| `embed-request-model` | the model id | The value of `model` in each request to the endpoint. |
| `embed-token-file` | none: no `authorization` header | A file of one line: the bearer token of the endpoint. A leading `~` is the home directory. |
| `embed-remote` | `false` | A boolean. True lets the provider send texts to an endpoint whose host is not a loopback address. |
| `embed-tls-ca` | the certificates of the system | A PEM file of the certificates that sign the certificate of an `https` endpoint. |
| `embed-batch` | 32 for an endpoint, 1 for `onnx` | The most texts of one request, or of one run of the graph, 1 or more. |
| `embed-request-bytes` | `1MB` | The most bytes of the body of one request, 1 or more, with the units of `cache-size`. |
| `embed-concurrency` | `4` | The most requests to the endpoint at once, 1 or more. |
| `embed-timeout` | `30s` | The longest time of one request, with the syntax of `lock-timeout`, more than 0. |
| `embed-retries` | `3` | The retries of a request, 0 or more. |
| `embed-onnx-dir` | none | The model directory of the ONNX provider. A leading `~` is the home directory. Necessary with `onnx`. |
| `embed-threads` | `4`, at most the cores of the machine | The most threads of one call of the ONNX provider, 1 or more. |
| `embed-pooling` | from `1_Pooling/config.json`, else `mean` | `cls` or `mean`. |
| `embed-query-prefix` | empty | The text before each query, for the ONNX provider. |
| `embed-passage-prefix` | empty | The text before each passage, for the ONNX provider. |
| `embed-max-tokens` | `512` | The most tokens of one text for the ONNX provider; the tokenizer cuts the rest. |
| `embed-dimension` | none | The dimension of the stub, necessary with `stub`. With another provider, a check: an answer of another dimension is `Invalid`. |

These keys give one provider for each store. Several at once, for the switch of a model (ADR 0071, section 7), is open point 4.

The open of a store with keys that do not agree (a key of the endpoint with `onnx`, a missing `embed-model`, a value out of its range) fails: `zoe serve` with a usage error (exit code 2) that names the key, `zoe.Storage` with `ValueError`.

### 8. The metrics

- `zoe_embed_latency_seconds{provider, role}`: a histogram of the time of each call of a provider. `provider` is `endpoint`, `onnx` or `stub`; `role` is `query` or `passage`. The label `role` is added to the label of the specification: the calls of the follower take hundreds of milliseconds, those of a query a few, and one histogram of both would hide the queries.
- `zoe_vectors_remote_bytes_total{storage, model}`: section 3.

### 9. A query (question 7 of the card)

A vector clause embeds the text of its query with the provider of the first model of the policy, with `Role::Query`, in the thread of the query, outside any lock of the core. On the machine of the spike, with the model of the runs: 3.4 to 3.7 ms at the p50 with the ONNX provider (p99 under 4.5 ms; under 11 ms at a higher load), and 3.9 ms at the p50 and 6.6 to 8.4 ms at the p99 beside a follower that embeds on 4 or 6 threads; 2.8 to 3.1 ms with a local inference server on the loopback; 0.1 ms for the protocol alone (finding, section 7). In the extension module, the call runs with the GIL released (ZOE-402). A call with `Role::Query` to an endpoint gets no retry, and a time-out of the smaller of `embed-timeout` and 5 s (open point 7): a query does not wait for a busy endpoint, and the follower retries for itself.

### 10. What the follower does with a provider (G4)

ADR 0071, section 6, gives the follower. This record adds how it calls a provider, and one change that ZOE-399 makes:

- **Batches.** The follower gathers the passages to embed of all the texts of its step, from all its transactions, into calls of `max_batch()` passages: `embed-batch` × `embed-threads` for the ONNX provider (4 by default), `embed-batch` for an endpoint (32). It does not call the provider for each text: a Document has 1 to 9 passages.
- **One call at a time.** The follower makes one call at a time, so the queries keep the other places of the endpoint and the rest of the CPU.
- **A put after its call.** It puts the vectors of a text after the call that gives its last passage, not at the end of the step, so the lag of a text is its wait and one call. It acknowledges at the end of the step, as ADR 0071 says.
- **The copy of a passage that did not change.** Before it embeds a text, the follower reads the vectors of the previous delta of the key for the model, and copies the vector of each passage whose bytes are those of a passage of the previous text, as ADR 0071, section 6, "The costs", allows. An edit moves the offsets of every passage, but the cut ends a passage at the end of a sentence, so the bytes of the later passages do not change: the copy finds a passage by its bytes. A save of B5 `edit` rewrites the title and the description of a Document: with the copy, 1.1 passages of a Document go to the provider at the mean, against 5.0 without it (finding, section 5).
- **G4.** At the 7 to 8 saves a second of B5 `edit` on `small`, the copy brings the demand from about 40 passages a second to about 10. On the machine of the spike, 4 threads of tract give 42 to 58 passages a second with the model of the runs: G4 holds with the copy with a margin of 4 to 6, and is at risk without it, since Zope shares the CPU in the run of G4 (finding, section 5). ZOE-396 measures the rate on the reference machine, and ZOE-408 runs G4.

## Consequences

- No text leaves the machine until the operator writes an `embed-url` with a remote host and `embed-remote`. The default build embeds nothing until an `embed-url` exists.
- The extension module links ureq (blocking, no async runtime), and with the flag, tract and tokenizers. `cargo tree -p zoe-py -e normal` stays as ADR 0001 says: tokio only through `zoe-client`, no rmcp. ZOE-395 checks it when `zoe-py` links `zoe-vectors`.
- A build with the flag is larger: a static x86-64 musl binary of tract, tokenizers and a test of one embedding is 28.7 MB, stripped. So the release binary and the default wheel stay without it.
- `just check` gets a clippy line for `zoe-vectors` with the flag, and the Dagger function `check` runs it (ZOE-396).
- The tests in CI use the stub and the test server of the endpoint. No test of CI loads a model.
- The vectors of an endpoint and of the ONNX provider with the same model agree: the model of the runs through llama.cpp (float16 weights) and through tract (float32) gave a lowest cosine of 1.00000 on 64 passages. So a site can move from one provider to the other with the same model id.

## Alternatives

- **ONNX Runtime through `ort`.** The reference runtime, and on x86-64 it can be the fastest. On the machine of the spike it gave fewer passages a second than tract at each thread count, near tract at a low load and half of it at a high load, and it embedded a query or one passage faster, since it splits one run over its threads (finding, section 4). Not taken: it has no build for musl, so the static binary cannot link it, and a static binary cannot load it at run time; `ort` downloads a static library at build time from its own host; it keeps the threads of its pool after the first call; on macOS its default policy adds CoreML, which fails on the model of the runs until the code asks for the CPU. The prototype holds its session behind a lock, so a query waited 160 ms at the p50 for a batch of the follower; the concurrent runs of one session that ONNX Runtime allows were not tried.
- **rten.** A runtime in Rust that reads ONNX. Not taken: a third to a half of the rate of tract here, its pool scaled badly on a loaded machine, and it keeps 10 threads after the first call with 4 asked.
- **candle.** Not tried: its models are Rust code of each architecture over safetensors weights, and the specification names ONNX.
- **A built-in address of an endpoint, or a probe at the start.** Q3: no built-in address. A probe would send a text before the first commit; the dimension comes with the first answer instead.
- **Every endpoint is remote** (Q3 (b)). Not taken by the human.
- **A name that resolves to the loopback counts as loopback.** Not taken: DNS can change after the start.
- **The proxy of the environment.** Not taken: a text would go to the proxy, a host that the operator did not name in `embed-url`.
- **The answer in base64.** Smaller answers, but not every local server gives it. The protocol cost is 0.1 ms on the loopback.
- **`reqwest` blocking.** It runs a tokio runtime on a thread of its own, against Q6 and ADR 0001 in the extension module.
- **The multithreaded kernels of tract (`multithread-mm`).** They bring a rayon pool. The provider runs groups on threads of its own instead, which exist only during a call.

## Open points

The human decides these at the acceptance. Each has a recommendation; the decision above follows the recommendations.

1. **The runtime.** (a) tract (recommended): it builds everywhere that ZOE builds, with no native library. (b) ONNX Runtime, if the reference machine shows it much faster on x86-64 with the model of the runs: then the flag would hold for the wheel and a glibc binary only, not for the static binary. ZOE-396 measures both on the reference machine with the example `measure` of the prototype before it builds.
2. **The model of the runs.** (a) granite-embedding-107m-multilingual (recommended): Apache 2.0, 6 layers, twice the throughput of e5-small, 12 languages. (b) multilingual-e5-small: MIT, about 100 languages, half the throughput. The language of the stand-in labelled set must be one of the languages of the model; with a language outside the 12, (b).
3. **A remote endpoint over `http`.** (a) Refused at the open (recommended): `embed-remote` is the decision to send the texts away, not the decision to send them in clear. (b) Allowed with `embed-remote`.
4. **Several providers at once**, for the switch of a model (ADR 0071, section 7). (a) The flat keys give one provider; `<zoe>` takes `<embedding MODEL>` subsections and the configuration file of `zoe serve` `[storages.NAME.embedding.MODEL]` tables, with the same keys without `embed-`; `zoe://`, the twins and the options give only the flat keys (recommended; ZOE-399 builds it, with the switch). (b) One provider for each store in phase 8: a switch of model stops the queries of the vector mode until the new pass ends.
5. **The label `role` of `zoe_embed_latency_seconds`** (section 8). (a) Added (recommended). (b) Only `provider`, as the specification names it.
6. **The stub as a value of `embed-provider`.** (a) In every build, logged at WARN (recommended): the Python and Plone tests need it through the keys. (b) Only behind a test feature, so a production store cannot get meaningless vectors.
7. **A query and the retries.** (a) A call with `Role::Query` gets no retry and a time-out of the smaller of `embed-timeout` and 5 s (recommended): a query does not wait for a busy endpoint; the follower retries. (b) The same retries as the follower.
8. **The token file.** (a) Read at the open only; a new token needs a new open (recommended). (b) Read again after each 401.
