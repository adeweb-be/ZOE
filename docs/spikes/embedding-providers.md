# Finding: the embedding providers, the endpoint and the local ONNX provider

Card ZOE-391; Goal 11, F21, F37, "Retrieval, `zoe-vectors`", item 2, the metrics of retrieval, the risk of a remote provider, the rows Q3, Q6 and Q9 of the plan of phase 8 (#850), and the gate item G4. The prototype is on the branch `spike/ZOE-391` at [`a1ccf092`](https://github.com/adeweb-be/ZOE/tree/a1ccf092df4841537928f6c41f80a28029b0994c), not for merge. The decision that follows is ADR 0072 (proposed).

**Verdict.** A provider is a blocking trait: a batch of texts in, one unit vector or one refusal of that text out, and errors for the whole call (`Unavailable`, `Invalid`, `Stopped`). A fault of one text must become a refusal of that text, and a provider that refuses every text must give an error: a probe text tells the two apart (ADR 0072, section 1). The endpoint speaks the common JSON embeddings API through ureq, a blocking client on rustls with no async runtime. It follows no redirect and reads no proxy from the environment, and resolves `localhost` only to the loopback, so a text goes only to the host of the URL; a host that is not a loopback address is remote and needs `embed-remote` and `https`. The local ONNX provider runs on tract, a runtime in Rust with no native library: its crates cross-build into a static x86-64 musl binary on macOS, and it starts no thread outside a call. The model of the runs is granite-embedding-107m-multilingual (Apache 2.0, 384 dimensions, 6 layers): twice the throughput of multilingual-e5-small, which is the second choice. G4 holds on this machine if the follower copies the vector of each passage that an edit did not change, as ADR 0071 allows: an edit of B5 then sends 1.1 passages of a Document to the provider at the mean, not 5.0, and 4 threads give 4 to 6 times that demand. Without the copy, the demand takes 70 to 95 % of 4 threads here, and the lag can grow without bound when Zope shares the CPU.

**The machine.** Every timed measure ran on an Apple M3 Pro (12 cores: 6 performance and 6 efficiency, 36 GiB, macOS), not on the reference machine, which was not available. Other agents loaded it: a load average of 7 to 18 during the runs. So each time is noisy. The measures that the verdict uses ran in two rounds: r1 at a load of 10 to 18, r2 at a load of 7 to 9; the tables give both. Section 8 says what to expect on the reference machine.

## Question

1. The trait: what goes in and out, the model id and the dimension, and what an error means to the follower and to a query.
2. The endpoint: the protocol, the batches, the time-out, the retries, the bound of the bytes in flight, the keys, the token, what counts as remote and how the operator opts in.
3. The HTTP client: blocking, rustls, no tokio.
4. The ONNX provider: the runtime, the build with and without the flag `onnx` (devenv, `just check`, the static musl binary, the wheel), the model files, the tokenizer, the pooling, the normalisation and the threads.
5. The model of the runs: its licence, its dimension, its throughput, whether G4 holds, and how the follower must batch.
6. The stub of the tests.
7. The cost of the embedding of a query, with the endpoint and with ONNX.

## Method

- **The prototype**, in `crates/zoe-vectors`: `provider.rs` (the trait), `endpoint.rs` (the endpoint), `testing.rs` (a test server of the endpoint), `tests/endpoint.rs` (12 tests against it), `onnx/` (the ONNX provider on three runtimes, each behind a feature: `onnx-tract`, `onnx-rten`, `onnx-ort`), `stub.rs` (the stub), `chunk.rs` (the cut of ADR 0071, from the prototype of ZOE-390), and the example `measure`, which gives every number below.
- **The texts.** `spike/corpus_texts.py` (from ZOE-390) gives the `SearchableText` of the 468 Documents of the B5 fixture `small`. The set `b5` is their passages, cut as ADR 0071 cuts them (1,000 characters, an overlap of 200): 786 characters at the mean. The set `plain` is passages of about 985 characters of common words of four languages, from a fixed seed. Every text is synthetic.
- **The models**, downloaded into a scratch directory and never committed: the ONNX export, the tokenizer and the pooling configuration of granite-embedding-107m-multilingual (revision `d6cffd338414d6a1c1f5decfad5fec62eebc90d5`) and of multilingual-e5-small, from the public model hub, and a GGUF float16 file of the first for the local inference server.
- **The timed runs.** "Query": the embedding of one text of 3 to 6 words, 100 times (50 in r1), as the p50 and the p99. "One passage": one passage of the set alone. "Rate": 96 passages (64 in r1) in calls of `embed-batch` × `embed-threads` passages, in passages a second. The first call loads the model and is not counted. A p99 of 50 to 100 samples is near the largest sample.
- **The endpoint** against the test server of the prototype in the process, and against llama-server of llama.cpp (nixpkgs, build 10809), which the profile `embeddings` of the `devenv.nix` of the prototype gives: the GGUF file of the model of the runs, on the CPU only, 4 threads, 4 slots, on the loopback.
- **The reuse.** The harness of B5 `edit` rewrites the whole title and description of a Document at each save (finding `plone-end-to-end.md`, item 24). The example models it: the first 120 or 200 characters of each text become another string, 9 characters shorter to 25 longer. It counts the passages of the new text whose bytes are those of a passage of the old text.
- **The encodings** of ADR 0071: each vector in float16, and in int8 with a scale for each vector, against float32. 100 queries (3 to 6 words cut from the passages) against 400 passages.
- **The threads**: `ps -M` on the process of the example, after the open of the provider, after its first call, and during a call.

## Findings

### 1. The trait

ADR 0072, section 1, gives the trait. What the prototype shows:

- **A batch in, one outcome for each text out.** An outcome is a vector of unit length or a `Refusal` of that one text. The follower needs the refusal of one text: ADR 0071 counts it as `refused` and leaves that text pending, and the other texts of the call get their vectors. An endpoint gives a refusal only for a whole request, so the endpoint provider cuts a refused request in halves down to the one text (section 2).
- **Two errors for the whole call in the prototype.** `Unavailable`: nothing to do but wait (no answer, a time-out, a 429 or a 5xx after the retries, a 401, a 403, a 404, a redirect, a model that does not load). `Invalid`: the answer breaks the protocol (a wrong count, an index twice, a wrong dimension, a component that is not finite). The follower ends its step with no acknowledgement on both; a query fails its vector clause with the reason.
- **Two faults of these rules.** One text that always gives `Unavailable` or `Invalid` stops the follower at that text until `outbox-max-age` drops its consumer, and the pass that follows stops on it again: a local server that answers 500 for a text longer than its batch, a short answer for an empty text, a text that the tokenizer does not take, `embed-max-tokens` above the positions of the model. The other way, an endpoint that answers 400 to everything makes every text a refusal, and the follower acknowledges them all, with one WARN line for each text and 2n − 1 requests for each call of n texts. ADR 0072, sections 1, 2, 4 and 11, gives the rules that remove both: the halves and the reruns put a fault of one text on that text as a refusal; a probe text turns "every text refused" into an error; the follower waits with a back-off and logs the first failure and the recovery.
- **No end of a call.** The trait of the prototype has no deadline and no stop, and one call can hold several requests with their retries. ADR 0072 adds a `Stop` to `embed`: the trait crosses crates, so it takes the argument now.
- **The model id** is a key of the operator (`embed-model`), not a value that the provider asks the model for: the id of the policy of `zoe.vectors` must not change when a server answers with another name for the same model.
- **The dimension** comes with the first answer. A probe at the open would send a text before any commit, and an endpoint can be down at the open. The provider keeps the first dimension; a later answer with another is `Invalid`.
- **`max_batch()`** tells the follower the size of a call that keeps the provider busy and no more: `embed-batch` for an endpoint, `embed-batch` × `embed-threads` for the ONNX provider.
- **Unit length.** Every provider normalises, so the vector index can use the dot product as the cosine. A vector of length zero is `Invalid` for an endpoint and a refusal for the stub.

### 2. The endpoint

The 12 tests of `tests/endpoint.rs` against the test server, all green:

| Test | What it shows |
| --- | --- |
| unit vectors in order | the answer's vectors (3 times the length of the stub's) come back normalised, in the order of the input; the dimension is learned; a loopback endpoint counts no remote byte |
| batches by count and by bytes | 10 texts of 100 bytes with `embed-batch` 4 and `embed-request-bytes` 300: 5 requests or more, none with more than 4 texts or 300 bytes of body |
| busy endpoint retried | two 503, then an answer: 3 requests, and the vectors |
| endpoint stays busy | 503 every time, `embed-retries` 2: `Unavailable` after 3 requests, with the status and "3 attempts" in the reason |
| a refused text | a 400 for any request that holds one text out of 8: 7 requests, 7 vectors and one refusal |
| the token | the header `authorization: Bearer ...` reaches the server; the token is not in the `Debug` of the provider, in the start line, or in the error after an answer that repeats the headers of the request |
| no redirect | a 307 to a second server: `Unavailable`, and the second server gets no request |
| no proxy of the environment | a child process with `HTTP_PROXY`, `http_proxy` and `ALL_PROXY` set to a second server: the request goes to the endpoint, the proxy gets none. ureq reads these variables by default, and without `proxy(None)` the request goes to the proxy |
| short answer | 2 vectors for 3 texts: `Invalid` |
| slow endpoint | an answer slower than `embed-timeout`: `Unavailable`, "time-out" |
| dead endpoint | a closed port: `Unavailable`, at once |
| unit tests of the URL | `localhost`, `127.9.9.9`, `[::1]` and `[::ffff:127.0.0.1]` are loopback; `0.0.0.0`, `[::2]`, a private address and a name, `localhost.example.org` included, are remote; a remote host needs `embed-remote` and `https`; a URL with a password is refused, and the error does not quote it |

The protocol alone costs little: against the test server, a query takes 0.1 ms at the p50, and the provider moves 12,600 passages a second in requests of 1 and 48,900 in requests of 32 (M3 Pro). A local inference server costs what its model costs (section 7).

**Bytes in flight.** A semaphore holds `embed-concurrency` places (4); each request takes one for its time. The body of a request is at most `embed-request-bytes` (1 MiB), so at most 4 MiB of texts are in flight for the provider. The follower makes one call at a time, so it holds at most one place, and three stay for the queries.

**What counts as remote.** The host of the URL as written: `localhost` or a literal loopback address is loopback, any other host is remote. A name off the loopback is remote even when it resolves to the loopback: a later lookup can give another address. The prototype gives `localhost` to the resolver of the system, which reads `/etc/hosts` and can ask DNS with its search domains; and the resolver of ureq starts a thread for each lookup that has a time-out, which can outlive the call. ADR 0072 gives the client a resolver of its own (`Agent::with_parts`): a loopback host connects only to `127.0.0.1` and `::1`, and a remote name resolves on the calling thread. Loopback means the first hop only: a local server can send the texts on. The counter of the prototype, `Endpoint::remote_bytes`, counts the bytes of the bodies of the requests to a remote host, retries included; the test of ZOE-395 counts every request (ADR 0072, open point 1). The start line:

```text
embedding provider endpoint for the model M: host H:P, loopback
embedding provider endpoint for the model M: host H:P, remote (embed-remote)
```

### 3. The HTTP client

**ureq 3.5.1**, with no default feature and `rustls-no-provider`: blocking, on rustls, with no async runtime. The code gives it the ring provider that `zoe-client` and `zoe-server` use, and the roots of the system through `rustls-native-certs`, or the PEM file of `embed-tls-ca`. `zoe-vectors` with the endpoint resolves 44 crates; none is tokio, and ring is the only native code.

- **3.5, not 3.6.** ureq 3.6 needs rustls 0.23.48, which deprecates `rustls::crypto::ring::default_provider`. `zoe-client` and `zoe-server` call it, so clippy with `-D warnings` fails on the workspace. The prototype pins `~3.5.1` and keeps rustls at 0.23.46. The other way is `#[allow(deprecated)]` on those two calls. The move of the workspace to the provider that rustls names next, which also chooses its key exchange, post-quantum included, is a card of its own.
- **Two defaults of ureq that ZOE must turn off.** It follows redirects (a 307 or 308 sends the body again, to another host), and it reads `HTTP_PROXY`, `HTTPS_PROXY` and `ALL_PROXY` (the request goes to the proxy). Both send a text to a host that the operator did not name. The prototype sets `max_redirects(0)` and `proxy(None)`, and two tests hold them.
- **What the prototype does not do yet.** It retries every transport error, a TLS error and a host that does not resolve included; it reads `retry-after` only as a count of seconds, not as an HTTP date; and it estimates the size of a body as twice the length of its texts, which a text of control characters passes, since each escapes to 6 bytes. ADR 0072 retries a refused or reset connection and a time-out only, reads both forms of `retry-after`, and measures the body as it serialises it.
- **The logs of the client.** ureq-proto writes the head of each request, `authorization` included, at the `log` level TRACE. ADR 0072 makes it an invariant that no skin of ZOE lets the targets `ureq` and `ureq_proto` log below DEBUG.
- **The certificates.** `rustls-native-certs` finds no certificate in the server image, which holds none. ADR 0072 fails the open of an `https` endpoint in that case, and the error names `embed-tls-ca`.
- **Not taken:** `reqwest` with its blocking client runs a tokio runtime on a thread of its own. ureq 3 also gives a time-out of the whole request (`timeout_global`), which a bound of the lag needs, and a bound of the bytes of an answer (16 MiB in the prototype).

### 4. The ONNX provider

**The runtimes.** All three load the ONNX export of both models and agree: the lowest cosine between two runtimes on the same passages is 0.999999 or more, and a text alone and in a batch agree to 0.999999.

| | tract 0.23.11 | rten 0.28 | ONNX Runtime 1.31 through `ort` 2.0.0-rc.15 |
| --- | --- | --- | --- |
| Code | Rust; kernels in assembly, built by `cc` | Rust | C++, a static library that `ort` downloads from its own host at build time |
| Crates of `zoe-vectors` with it and the tokenizer | 194 | 125 | 122 |
| Static musl binary | cross-builds (below) | not tried | no musl build of the library; a static binary cannot load it at run time |
| Threads outside a call (4 asked) | none | 10, after the first call: its own pool and a global pool | 3, after the first call: its pool |
| Query beside the follower (granite, 4 threads, M3 Pro) | p50 3.9 ms, p99 8.4 ms | not measured | p50 160 ms, p99 214 ms: the prototype holds the session behind a lock, so a query waits for a batch of the follower |
| Other | the provider runs the groups of a call on its own scoped threads | its pool scales badly under load | on macOS its default policy adds CoreML, which fails on the model of the runs; the prototype asks for the CPU |

**The throughput** of the model of the runs, in passages a second (M3 Pro; "threads × batch"; r1 at a load of 10 to 18, r2 at 7 to 9):

| Runtime | Threads × batch | `b5`, r1 | `b5`, r2 | `plain`, r1 | `plain`, r2 |
| --- | --- | --- | --- | --- | --- |
| tract | 1 × 1 | 14.4 | 20.7 | 25.3 | 36.6 |
| tract | 1 × 8 | | 17.4 | | 36.6 |
| tract | 2 × 4 | | 27.4 | | 54.3 |
| tract | 4 × 1 | | 57.8 | | 123.3 |
| tract | 4 × 4 | 41.6 | 45.5 | 78.0 | 88.8 |
| tract | 4 × 8 | | 44.0 | | 82.6 |
| tract | 6 × 4 | 50.9 | 57.7 | 98.9 | 124.7 |
| ONNX Runtime | 1 × 1 | 8.7 | 13.6 | 13.6 | 21.3 |
| ONNX Runtime | 4 × 1 | | 45.2 | | 66.6 |
| ONNX Runtime | 4 × 8 | 19.7 | 45.1 | 29.6 | 74.6 |
| ONNX Runtime | 6 × 8 | 23.8 | 55.9 | 36.7 | 90.0 |
| rten | 1 × 1 | 8.7 | | 13.7 | |
| rten | 4 × 8 | 11.2 | | 16.5 | |
| rten | 6 × 8 | 11.1 | | 11.8 | |

- tract gives the most passages a second at each thread count, in both rounds. On Apple silicon, tract-linalg has kernels for the matrix unit of the chip (`apple_amx`), which it picks for the large products of a passage: part of the rate of tract here comes from them, and an x86-64 CPU has no such unit. ONNX Runtime comes near it at the lower load of r2, and loses half its rate at the load of r1.
- For tract, a batch of 1 is best: larger batches pad the shorter passages and give its kernels nothing more, since one passage of 289 tokens is already a large product of matrices. The threads give the parallelism. So the default of `embed-batch` for the ONNX provider is 1.
- A `b5` passage has 289 tokens at the p50 and 360 at most; a `plain` passage 186 and 210 (the tokenizer of XLM-R, which both models share). No passage reaches 512. The `b5` passages cost more for their tokens: their words are rarer, so they cut into more pieces.
- rten is not taken.

**One passage and one query** (granite, `b5`, M3 Pro, r2): tract 52 to 55 ms for one passage, 3.4 to 3.7 ms for a query at the p50 and 3.9 to 4.5 at the p99, whatever the threads, since one text runs on one thread. ONNX Runtime with 4 or 6 threads: 20 to 24 ms and 2.2 ms (p99 2.8 to 3.2), since it splits one run over its threads. In r1: tract 4.6 to 6.2 ms at the p50, 7.6 to 10.6 at the p99. The first call loads the model: 0.3 to 0.6 s.

**The threads.** tract has no thread of its own: a call of the provider starts at most `embed-threads` scoped threads, each takes the next group until none is left, and all end with the call (`ps -M`: 1 thread after the open and after the first call; 6 during a call of 64 passages, the main thread and the caller included; 1 after it). No thread exists at the import or at the open. The tokenizer crate links rayon, but the provider calls `encode` for each text, never `encode_batch`, and no rayon thread starts. tract-onnx with its default feature `transformers` links tract-transformers, which links rayon too: its operator `FlashSdpaOp` runs on the global pool of rayon, a thread for each core that stays after the call. The graphs of both models hold no such operator, so no such thread started. A program of tract-onnx with `default-features = false`, outside the prototype, loads both models and gives the same vector for one text as with the feature; ADR 0072 takes tract-onnx so, and a graph that needs the operator fails to load.

**The tokenizer, the pooling and the normalisation.** The crate `tokenizers` 0.22.2 with no default feature and `fancy-regex`: no C and no C++ code. It loads `tokenizer.json`, cuts each text at 512 tokens, and adds the special tokens; the provider pads with the id of `<pad>` or `[PAD]`, and sorts the texts of a call by their count of tokens, so a group pads little. The pooling comes from `1_Pooling/config.json`: `cls` for granite, `mean` (over the mask) for e5. Then L2 normalisation. e5 needs the prefixes `query: ` and `passage: `; granite needs none.

**The model directory.** The open checks that `model.onnx` and `tokenizer.json` exist and loads nothing. The first call loads both and optimises the graph with the symbols batch and tokens free, so any shape runs. Nothing is fetched.

**The builds.**

- **devenv, macOS.** `cargo clippy -p zoe-vectors --all-targets --locked -- -D warnings` with no feature, with `onnx`, and with the three runtimes: clean. `cargo test -p zoe-vectors` with and without `onnx`: 13 tests green. `just check` on the prototype branch, with its `Cargo.lock`: green.
- **`just check` in CI.** It gets one line, `cargo clippy -p zoe-vectors --all-targets --locked --features onnx -- -D warnings`. tract-linalg needs the C compiler for its assembly, which the CI container has for ring. It did not run in CI.
- **The static musl binary.** `just release binary` needs Linux, and did not run. On macOS, with the Rust target `x86_64-unknown-linux-musl` of devenv, Apple clang for the C and the assembly of that target, and rust-lld with the musl of the Rust toolchain, a program of tract-onnx 0.23.11 and tokenizers 0.22.2 that embeds one text cross-built into a static-pie x86-64 ELF of 28.7 MB, stripped. The same program on macOS loads the model of the runs and embeds. So the flag adds no native library and no download at build time. ring did not cross-build in that set-up, for lack of the musl headers on macOS; the release binary already holds ring, built on Linux with the musl compiler of devenv. Whether the release binary with the flag links and runs on Linux stays open: ZOE-396 checks it.
- **The wheel.** Not built: `zoe-py` does not link `zoe-vectors` yet (ZOE-395). tract and tokenizers have no shared library for auditwheel or delocate to bundle, so a wheel with the flag is a larger extension module and nothing more: the program above is 21.7 MB on macOS, stripped. ONNX Runtime would bring its library into the wheel.

### 5. The model of the runs, and G4

| | granite-embedding-107m-multilingual | multilingual-e5-small |
| --- | --- | --- |
| Licence | Apache 2.0 | MIT |
| Layers, width, dimension | 6, 384, 384 | 12, 384, 384 |
| Languages | 12 | about 100 |
| Pooling, prefixes | `cls`, none | `mean`, `query: ` and `passage: ` |
| `model.onnx` | 428,102,968 bytes | 470,268,510 bytes |
| One sentence in three languages, cosine | 0.97 to 0.98 | 0.93 to 0.96 |
| Two sentences of other subjects, cosine | 0.49 to 0.50 | 0.71 to 0.82 |
| `b5`, tract, 1 × 1, r1 | 14.4 passages/s | 8.0 |
| `b5`, tract, 4 × 4, r1 | 41.6 | 20.0 |
| `b5`, tract, 6 × 4, r1 | 50.9 | 23.8 |
| Query, tract, 1 thread, p50, r1 | 4.6 ms | 11.9 ms |

granite has half the layers, so twice the rate, and it separates the subjects more and the languages less. e5 covers more languages. Both are open, small and give 384 dimensions. granite is the model of the runs; e5 is the second choice (ADR 0072, open point 2).

**The encodings of ADR 0071** (open point 1 of ADR 0071), 100 queries against 400 passages, against float32:

| Model, set | Encoding | Largest error of a cosine | Top 10 shared | Same first result |
| --- | --- | --- | --- | --- |
| granite, `b5` | float16 | 0.00008 | 99.9 % | 100 of 100 |
| granite, `b5` | int8 | 0.00223 | 97.0 % | 96 of 100 |
| granite, `plain` | float16 | 0.00007 | 100 % | 100 of 100 |
| granite, `plain` | int8 | 0.00188 | 97.4 % | 98 of 100 |
| e5, `b5` | float16 | 0.00005 | 99.8 % | 100 of 100 |
| e5, `b5` | int8 | 0.00124 | 96.3 % | 93 of 100 |

float16, the default of ADR 0071, changes nearly nothing. int8 changes the first result of 2 to 7 queries in 100.

**The reuse of the passages of an edit.** The 468 Documents of `small` have 2,325 passages: 4.97 at the mean, 9 at most.

| The new head | Passages of the new texts | Equal to a passage of the old text | To embed for each text: mean, p50, max |
| --- | --- | --- | --- |
| 9 characters shorter | 2,317 | 1,790 | 1.13, 1, 5 |
| the same length | 2,325 | 1,857 | 1.00, 1, 1 |
| 7 characters longer | 2,331 | 1,817 | 1.10, 1, 4 |
| 25 characters longer | 2,343 | 1,790 | 1.18, 1, 5 |

A head of 120 and of 200 characters give the same counts. ADR 0071, section 6, "The costs", says that an edit of a title moves the cut of the whole text. The offsets move, but the bytes do not: the cut ends a passage at the end of a sentence, so after the changed head it falls on the same ends again, and the later passages keep their bytes. So a copy must find a passage by its bytes, not by its offsets.

**G4.** G4 is the p99 of the lag under 30 s, with the scenario `edit` of B5, the ONNX provider and the model of the runs, on the reference machine.

- **The demand.** B5 `edit` on `small` gave 7.0 to 8.1 saves a second at 4 and 16 users on an Apple M3 Pro (finding `plone-end-to-end.md`, item 11), and 3.8 to 6.7 on `medium` (item 22). Each save changes one Document. Without a copy of the unchanged passages: 8 × 5 = 40 passages a second. With it: 8 × 1.2 = 10.
- **The supply** of tract with the model of the runs on `b5` passages: 14 to 21 passages a second on 1 thread, 42 to 58 on 4, 51 to 58 on 6 (r1 and r2).
- **With the copy**, the demand takes 17 to 24 % of 4 threads, or half of 1 thread. A text waits for at most a few calls of 4 passages; the slowest call of 4 passages took 88 ms in r2, and 459 ms for a call of 16 in r1. The p99 of the lag is then a few seconds at most, far under 30 s.
- **Without the copy**, the demand takes 70 to 95 % of 4 threads here. In the run of G4, Zope, the load generator and `zoe serve` take CPU too. When the demand passes the supply, the lag grows through the run: at 40 passages a second against 30, it grows by a quarter of a second each second and passes 30 s after 120 s of the run.
- **The verdict.** G4 holds with the copy, on this machine, with a margin of 4 to 6 on 4 threads. Without it, G4 is at risk. So the follower must copy, as ADR 0071, section 6, "The costs", allows: before it embeds a text, it reads the vectors of the previous delta of the key for the model, and copies the vector of each passage whose bytes are those of a passage of the old text. ZOE-399 builds it; ZOE-408 runs G4.

**How the follower must batch.**

- It gathers the passages to embed from all the texts of all the transactions of its step, and calls the provider with `max_batch()` passages at a time, not one text at a time: a Document has 1 to 9 passages, and one call of 4 threads wants at least 4.
- It makes one call at a time, so the queries keep the rest of the CPU and the places of the endpoint.
- It puts the vectors of a text after the call that gives its last passage, not at the end of the step, so the lag of a text is its wait for the provider and one call. It acknowledges at the end of the step, as ADR 0071 says.
- A query runs on its own thread with tract, beside the threads of the follower: it took 3.9 ms at the p50 and 6.6 to 8.4 ms at the p99 while the follower embedded at 4 and 6 threads (34.5 and 59.1 passages a second meanwhile), against 3.5 and 4.0 ms alone.

### 6. The stub

The stub hashes each word of a text, in lower case, with xxh3-64 and a fixed seed, into one of `embed-dimension` components, with a sign from the top bit of the hash, and normalises. A text with no word is refused, which tests the path of a refusal. Its unit tests show: the same bits on each call; a query nearer, by more than 0.3 of cosine, to a text that shares its words than to a text that does not; the refusal; and fixed bits for a fixed text, whatever the order of its words, so a test that pins a ranking holds on every machine. Its model id is `stub-<dimension>`. The test server of the endpoint answers with the vectors of the stub times 3, so the tests of the endpoint check the normalisation too.

### 7. The cost of the embedding of a query

| Provider (granite, M3 Pro) | p50 | p99 |
| --- | --- | --- |
| The endpoint, protocol only (the test server) | 0.1 ms | 0.2 ms |
| The endpoint, llama-server on the loopback, 4 threads | 2.8 to 3.1 ms | 4.3 to 5.6 ms |
| ONNX, tract, alone (r2) | 3.4 to 3.7 ms | 3.9 to 4.5 ms |
| ONNX, tract, alone (r1) | 4.6 to 6.2 ms | 7.6 to 10.6 ms |
| ONNX, tract, beside the follower on 4 or 6 threads | 3.9 ms | 6.6 to 8.4 ms |
| ONNX, ONNX Runtime, 4 or 6 threads (r2) | 2.2 ms | 2.8 to 3.2 ms |
| ONNX, tract, multilingual-e5-small, 1 thread (r1) | 11.9 ms | |

A remote endpoint adds its network and its TLS: not measured. The llama-server embedded a passage in 58 to 59 ms and gave 17.5 to 18.3 passages a second in requests of 1, 8 and 32, under tract at 4 threads; its vectors (float16 weights) agree with those of tract (float32): the lowest cosine on 64 passages is 1.00000.

### 8. What to expect on the reference machine

The reference machine is an x86-64 laptop CPU. Expect:

- **Fewer passages a second for each thread**, perhaps half to the same: a performance core of the M3 Pro is fast, tract uses the matrix unit of Apple silicon here (section 4), and a laptop CPU has fewer performance cores and a lower clock under a long load. The demand of G4 with the copy (10 passages a second) still fits in one or two threads at half the rate measured here; without the copy it does not.
- **ONNX Runtime nearer to tract, or ahead.** Its kernels for AVX2 and AVX-512 are its most tuned; tract has AVX2 and FMA kernels too. The order of section 4 can change on x86-64: ZOE-396 measures both with the example `measure` before it builds (ADR 0072, open point 1).
- **The same agreement and the same reuse.** The cosines, the effect of the encodings, the tokens and the counts of the reuse do not depend on the machine.

## The options and the recommendation

| Question | Options | Recommendation |
| --- | --- | --- |
| Runtime | tract; ONNX Runtime; rten; candle | tract, for its build: Rust, no native library, a static musl build, no thread outside a call; its rate here may not carry to x86-64 |
| HTTP client | ureq 3.5; reqwest blocking; ureq 3.6 | ureq 3.5, with no redirect and no proxy |
| Model of the runs | granite-embedding-107m-multilingual; multilingual-e5-small | granite, unless the language of the stand-in set is not one of its 12 |
| Remote host | the host as written; a resolved name | the host as written, with a resolver that keeps `localhost` on the loopback |
| A fault of one text | an error of the call; a refusal of that text | a refusal of that text, with a probe that turns "every text refused" into an error |
| Reuse of passages | copy the vector of an unchanged passage; embed each passage of a changed text | copy: it holds G4 |
| ONNX `embed-batch` | 1; 4; 8 | 1, and threads for the parallelism |

## What did not run

- No measure on the reference machine, and none on Linux. Each time comes from one shared machine, macOS on Apple silicon.
- No run of G4: no follower, no store, no B5 run. G4 comes from the rate of the provider, the rate of saves of an earlier B5 run on this machine, and the count of passages that an edit changes.
- No release binary with the flag (`just release binary` needs Linux), and no run of a musl binary. No wheel with the flag: `zoe-py` does not link `zoe-vectors` yet. No run of `just check` with the flag in CI.
- No remote endpoint, and no TLS endpoint: the tests of the endpoint run on the loopback over `http`. No hosted embeddings service.
- No measure of the memory of a loaded model.
- No quality of the models on a labelled set: that is G3, with ZOE-392 and ZOE-409.
- rten and multilingual-e5-small ran in round r1 only.
- The rules that ADR 0072 adds after the measures are not in the prototype: the probe, the refusal after `Invalid` or a lasting 500, the reruns of a group in ONNX, the `Stop` of a call, the back-off of the follower, the resolver, the guard of the TRACE logs, the refusal of an `https` endpoint with no certificate, and tract-onnx without `transformers`.
- ONNX Runtime ran with one session behind a lock. A pool of sessions, or the concurrent runs that ONNX Runtime allows, can give a query its own run; that was not tried.
