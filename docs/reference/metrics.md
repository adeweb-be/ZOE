# Admin port, metrics and logs

`zoe serve` reports through four channels: the admin port, the logs on stderr, the traces over OTLP, and at most four lines on stdout.

## stdout

stdout carries only five lines:

- `admin <address>`, when the server has an admin port;
- `mcp <address>`, when the server has an MCP listener (`--mcp-listen`);
- `replication <address>`, when the server has a replication port (`--replication-listen`);
- `read <address>`, when the server has a read port (`--read-listen`);
- `listening <address>`, once the server accepts connections on the ZEO port.

A server with `--peer` that follows at its start writes `admin <address>`, then `standby <peer>` with the address of its peer. It writes no other line, also when it leads later. One that waits for its peer writes the five lines, and refuses the clients until it leads. The log of a server with `--peer` gives the addresses of all its ports.

So a port of 0 gives a free port, and a supervisor reads the address. With a unix domain socket, the address is the path.

## Admin port

`--admin-listen HOST:PORT` (`ZOE_ADMIN_LISTEN`, the key `admin-listen`) opens the admin port, a small HTTP/1.1 server for the probes of a supervisor, for the feed and for the admin calls. Without it, the server opens no admin port.

- The port binds after the ZEO port and before the stores open. A port that does not bind fails the start, and the server creates no store. With `--peer`, the server takes the addresses of its other ports before the stores open too. Its ZEO port and its MCP listener refuse each connection until it leads, and its read port until its stores are up to date.
- The port never speaks ZEO and stays plain HTTP, also when the ZEO port speaks TLS.
- It reads one request on each connection, sends one reply and closes the connection.
- The request head must arrive within 2 seconds, with at most 8 KiB. A longer head gets 431. A slower client gets no reply.
- It serves at most 64 connections at once. So put it on a private address, never on a public one.
- A stream of `GET /feed` reads its head in one of these 64 places, then moves to a place of the feed, at most `--feed-connections` at once (see [Protocol](protocol.md#the-feed)). The feed gives the user and the description of each transaction: one more reason for a private address.
- An admin call (`POST /admin/drain`, `GET /admin/locks` and the others) holds its place until its reply. A drain replies when its storages are quiet.
- It answers until the end of a stop.

| Path | 200 | 503 | Body |
| --- | --- | --- | --- |
| `/healthz` | while every store is open | before every store is open | one line for each storage, `NAME: open`, or `starting`. With `--peer`, a server that does not lead gives 200 with `NAME: standby`, `NAME: waiting: REASON`, or `NAME: stopped: REASON` for a store that cannot follow. A leader gives 200 too while its ports are closed: `starting` until its standby is in sync, and `NAME: closed: REASON` when it has neither its standby nor the Lease of `--election` |
| `/readyz` | when every store is open, its open loaded its last tid, its lock table held no entry after the open, and every storage serves | before; from the stop signal on; when the lock table of a store held entries at the open; while a storage drains or is drained; and on a server with `--peer` that does not lead | one line for each storage, `NAME: ready`, `NAME: standby`, `NAME: waiting: REASON`, `NAME: stopped: REASON`, `NAME: closed: REASON`, `NAME: draining`, `NAME: drained` or `NAME: not ready: the lock table held entries at the open`, or `starting`, or `stopping` |
| `/readyz?standby=ok` | as `/readyz`, and on a standby that can take the place of its leader now. With `--election`, the Lease names it as in sync, and the last answer of the API server is recent. Else the stream of each storage is live | as `/readyz`, on each other server | as `/readyz` |
| `/metrics` | once every store is open | before every store is open | with 200, the metrics in the Prometheus text format, with the content type `text/plain; version=0.0.4; charset=utf-8`; with 503, `starting` |

`/feed` is a stream of JSON lines, and its errors are JSON objects (see [Protocol](protocol.md#the-feed)). The admin calls take their parameters in the query and no body, and reply with a JSON object (see [Protocol](protocol.md#the-admin-calls)): `POST` for a call that changes the state of the server, such as `/admin/drain` and `/admin/resume`, and `GET` for a call that reads, such as `/admin/clients` and `/admin/locks`. A known path with a method other than `GET` or `HEAD` gets 405, `/feed` takes `GET` only, and an admin call its one method. Another path gets 404. A request head that does not parse gets 400. A reply to `HEAD` has no body.

## Metrics

Each metric but `zoe_mcp_sessions` has the label `storage`, the storage name. A duration is a histogram in seconds, and a counter ends in `_total`. The counters and the histograms of a storage count the work of all its connections. The gauges are read at each scrape. The server counts a call before its reply goes out, so a client that has the reply reads metrics that count its call.

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `zoe_loads_total` | counter | `storage` | The `loadBefore` calls. |
| `zoe_load_latency_seconds` | histogram | `storage` | The time of each `loadBefore` call. |
| `zoe_commits_total` | counter | `storage` | The commits that `tpc_finish` made. |
| `zoe_vote_latency_seconds` | histogram | `storage` | The time of each `vote` call, its lock wait included. |
| `zoe_finish_latency_seconds` | histogram | `storage` | The time of each `tpc_finish` call that ended a transaction, until the commit is durable on this server. It does not hold the wait for a standby: `zoe_replication_confirm_seconds` gives that one. |
| `zoe_fsync_batch_size` | histogram | `storage` | The commits that one sync made durable, in commits. |
| `zoe_fold_seconds` | histogram | `storage` | The time of each slice of the fold: one durable write of commits of the write-ahead log into the tables (ADR 0056). |
| `zoe_fold_commits_total` | counter | `storage` | The commits that the fold wrote from the write-ahead log into the tables. |
| `zoe_backlog_wait_seconds` | histogram | `storage` | The time of each wait of a commit batch for the fold: for room in the backlog, or for an empty backlog before a batch that goes into the tables. |
| `zoe_lock_wait_seconds` | histogram | `storage` | The time of each vote to take its locks, a wait past the lock timeout included. |
| `zoe_lock_handoffs_total` | counter | `storage` | The locks that a finish handed to the vote at the head of their queues (ADR 0044). |
| `zoe_intent_locks_total` | counter | `storage` | The early write-intent locks that the sessions took (ADR 0044, part B). |
| `zoe_intent_lock_wait_seconds` | histogram | `storage` | The time of each `lock_intent` call to take its locks, a wait past the lock timeout included. |
| `zoe_conflicts_resolved_total` | counter | `storage`, `path` | The oids in conflict that a vote passed after their resolution. `path="native"`: tier 1 or tier 2 merged them on the server. `path="python"`: the client resolved them, and a second vote passed. |
| `zoe_structural_merges_total` | counter | `storage`, `tier`, `mode`, `outcome` | The results of tier 1 and tier 2 in the votes. `tier` is `1` or `2`, `mode` is `on` or `shadow`, `outcome` is `merged`, `refused` or `undecided`. A `passed` line of the resolution log counts as `merged`. |
| `zoe_shadow_verifications_total` | counter | `storage`, `tier`, `same` | The merges of shadow mode that a second vote compared with the record of the client. `same` is `true` when the two records are the same. |
| `zoe_conflicts_raised_total` | counter | `storage` | The transactions that raised a conflict: a vote that failed with a conflict, or a transaction that ended between the two votes, so that the client raised `ConflictError`. |
| `zoe_writes_on_get_total` | counter | `storage`, `class` | The records that the transactions of GET and HEAD requests committed, by class, the records of new objects included. `zoe.plone` marks such a transaction with the key `zoe.request_method` of its extension, also through a stock `ZEO.ClientStorage`. A deletion, a pickle whose class does not decode and a write of a KV namespace count nothing. The metric has no sample before the first such record. After 1,000 classes, a new class counts as `class="other"`, and so does a class name longer than 255 bytes. |
| `zoe_derivations_total` | counter | `storage`, `kind`, `op` | The puts of the derivations of each kind (`op="put"`), and the gets that found a value (`hit`) or none (`miss`) (ADR 0064). The metric has no sample before the first such call. After 1,000 samples, a new kind counts as `kind="other"`. |
| `zoe_outbox_messages_total` | counter | `storage` | The messages of the outbox that the commits of the store wrote (ADR 0064). |
| `zoe_outbox_behind` | gauge | `storage`, `topic`, `consumer` | For each live consumer of the outbox, the messages after its position, or the transactions for a named consumer of the feed (`topic=""`), up to 10,000, as the last sweep step read them. A consumer far behind nears `outbox-max-age`. |
| `zoe_clients_connected` | gauge | `storage` | The connections that registered, on the ZEO port and on the read port. |
| `zoe_invalidation_queue_depth` | gauge | `storage` | The messages that wait in the deepest hub queue among the connections of the storage. |
| `zoe_feed_clients` | gauge | `storage` | The open streams of the feed of the storage. |
| `zoe_feed_messages_total` | counter | `storage` | The messages that the streams of the feed of the storage wrote. |
| `zoe_replication_streams` | gauge | `storage` | The open streams of the replication port (`--replication-listen`) for the storage: the backups and the standby that read it. |
| `zoe_replication_in_sync` | gauge | `storage` | 1 while the standby holds each commit that a client saw, and each commit waits for its confirmation. 0 while the standby is away, copies or catches up, and while the server acknowledges alone (see [A leader and its standby](../guide/server.md#a-leader-and-its-standby)). Only the leader of a pair (`--peer`) gives a sample. |
| `zoe_replication_confirm_seconds` | histogram | `storage` | The time from the write of a commit to the standby up to its confirmation: the network and the sync of the standby. A commit gets its reply after it. It counts nothing without a standby. |
| `zoe_replication_role` | gauge | `storage` | 1 when the server leads the storage, 0 when the storage is a standby. A server without `--peer` leads. A storage that waits for the peer of its server has a closed store, and no metric has a sample of it. |
| `zoe_replication_term` | gauge | `storage` | The last term of the storage, 0 before the first promotion. |
| `zoe_replication_applied_tid` | gauge | `storage` | The last tid that the standby holds. This metric and the next five have a sample on a standby only. |
| `zoe_replication_leader_tid` | gauge | `storage` | The last tid of the leader, as its last beat gave it; 0 before the first beat. The leader sends a beat once a second, and after each publication. |
| `zoe_replication_last_message_seconds` | gauge | `storage` | The time of the last message of the leader, in seconds since the Unix epoch; 0 before the first message. |
| `zoe_replication_lag_tids` | gauge | `storage` | The transactions that the standby received and that wait for its store. |
| `zoe_replication_waiting_bytes` | gauge | `storage` | The bytes that the standby received and that wait for its store. Past 16 MiB, the standby reads no more. |
| `zoe_replication_packed_tid` | gauge | `storage` | The tid of the last pack that the standby ran after its leader; 0 before the first one since the open of the store. |
| `zoe_maintenance` | gauge | `storage` | 1 while the storage drains or is drained (`zoe admin drain`), 0 while it serves. |
| `zoe_mcp_sessions` | gauge | none | The sessions of the MCP listener (`--mcp-listen`) that run, for all the storages together. A session can read each storage, so the metric has no label `storage`. |
| `zoe_mcp_calls_total` | counter | `storage`, `tool` | The calls of each tool of the MCP listener on the storage, the content tools included (see [MCP tools](mcp.md#inside-zoe-serve)). The metric has no sample before the first call. |
| `zoe_mcp_denied_total` | counter | `storage`, `reason` | The refusals of the MCP listener on the storage: `ops_tool`, an ops tool, a prompt or the tail in a session with a principal; `filter`, a filter of a content tool outside the list; `not_visible`, a path of `get_document` or a seed of `similar` whose row exists and that the principal does not see (see [The content tools](mcp.md#the-content-tools)). The agent gets the same text for a hidden row and a missing one. `citation`, a citation of `answer_store` that does not hold (see [The answer cache](mcp.md#the-answer-cache)). The metric has no sample before the first refusal. |
| `zoe_mcp_answers_total` | counter | `storage`, `outcome` | The calls of the tools of the answer cache of the MCP listener on the storage, by outcome: `hit`, `miss` (no near entry), `stale` (a check of the nearest entry failed, and the entry went), `unavailable` (a check could not run, or a cited path is in the indexing queue), `stored`, `kept` (a near entry still holds) and `refused` (a citation does not hold). The hit rate is `hit / (hit + miss + stale + unavailable)`. The metric has no sample before the first call. |
| `zoe_mcp_answers_dropped_total` | counter | `storage` | The entries of the answer cache that the follower dropped, because a commit wrote a cited object or changed the first model of the policy, and that the bound dropped. |
| `zoe_mcp_answers_entries` | gauge | `storage` | The entries of the answer cache. |
| `zoe_mcp_answers_bytes` | gauge | `storage` | The bytes of the entries of the answer cache, at most `--mcp-answers-memory`. |
| `zoe_backlog_bytes` | gauge | `storage` | The backlog of the write-ahead log, in bytes: the commits that the log holds and the tables do not hold yet. |
| `zoe_pack_steps_total` | counter | `storage` | The steps of the packs of the clients of the store (`--pack-step`). Each step removes at most `--pack-step` rows in one write. |
| `zoe_pack_window_bytes` | gauge | `storage` | The bytes of the rows of the retention windows of the store (`--pack-retention`), keys and values, as `zoe verify` counts them. The sweep reads them again when the pack watermark changed, a close removed rows, or a pack of a client took a step (`zoe_pack_steps_total`) since its last read. 0 without a window. |
| `zoe_store_bytes` | gauge | `storage` | The bytes that the store holds, as its quota counts them: the keys and the values of its rows, the commits of the write-ahead log as the rows that they become, and its blob files. The disk use is higher by the overhead of redb. The store keeps the count, so the number is exact at the start. A store without one, which an earlier build wrote, counts its tables once, on a thread; until it ends, the length of `zoe.redb` stands in for the tables. |
| `zoe_quota_bytes` | gauge | `storage` | The quota of the store (`--quota`, the key `quota` of a `[storages.NAME]` table). 0 without a quota. |
| `zoe_long_locks_total` | counter | `storage` | The locks held longer than `--lock-warn`, counted when a release logs them. 0 without `--lock-warn`. |
| `zoe_slow_transactions_total` | counter | `storage` | The transactions open longer than `--transaction-warn`, counted when they end. 0 without `--transaction-warn`. |
| `zoe_scrub_frames_total` | counter | `storage` | The frames that the walks of the scrub of the store read (`--scrub-interval`), the walks that a stop ended included. |
| `zoe_scrub_faults` | gauge | `storage` | The faults that the last whole walk of the scrub of the store found, 0 before the end of the first walk. |
| `zoe_scrub_last_end_seconds` | gauge | `storage` | The end of the last whole walk of the scrub of the store, in seconds since the Unix epoch, 0 before the end of the first walk. |
| `zoe_catalog_queries_total` | counter | `storage`, `path` | The `catalog_query` calls that the catalog mirrors of the store read (ADR 0059). `path="native"`: the mirror answered. `path="python"`: the reply gave a reason of the server. |
| `zoe_catalog_query_latency_seconds` | histogram | `storage` | The time of each catalog query in the server, its wait for the mirror included. |
| `zoe_catalog_fallbacks_total` | counter | `storage`, `reason`, `side` | The catalog queries that took the Python path, by the reason that the server decided; `side` is `server`. A query before the mirrors of the store start counts too (`not_registered`). `stale` counts the queries that read a structure that a shadow rebuild builds again. A reason has no sample before its first query. |
| `zoe_catalog_mirror_drops_total` | counter | `storage` | The catalog mirrors that `--catalog-memory` dropped. |
| `zoe_catalog_overlay_records` | counter | `storage` | The records of the transaction overlays that the catalog queries sent. |
| `zoe_catalog_mirror_ready` | gauge | `storage`, `catalog` | 1 when the catalog mirror is ready, else 0; a mirror that answers during its shadow rebuild is ready. `catalog` is the oid of the `Catalog` object in 16 hex digits. A store whose mirrors did not start has no sample. |
| `zoe_catalog_mirror_build_seconds` | gauge | `storage`, `catalog` | The time of the last build or shadow rebuild of the catalog mirror, in seconds. |
| `zoe_catalog_mirror_lag_tids` | gauge | `storage`, `catalog` | The published commits that the catalog mirror did not apply yet. |
| `zoe_catalog_mirror_bytes` | gauge | `storage`, `catalog` | The memory of the catalog mirror, in bytes, with the bytes of its build, its rebase or its shadow rebuild while one runs. |
| `zoe_text_commit_lag_seconds` | gauge | `storage`, `catalog` | The age of the oldest committed text delta that the text index of the catalog does not hold yet, in seconds, and 0 when it holds all (ADR 0060). A catalog that no text index serves, because its settings in `zoe.text` name no text index or do not parse, has the lag 0. A store whose mirrors did not start has no sample. |
| `zoe_embed_latency_seconds` | histogram | `storage`, `provider`, `model`, `role` | The time of each call of the embedding provider of the store, retries and waits included (ADR 0072). `provider` is `endpoint`, `onnx` or `stub`, `model` the model id, `role` `query` or `passage`. A store without a provider has no sample. |
| `zoe_vectors_remote_bytes_total` | counter | `storage`, `provider`, `model`, `remote` | The bytes of the bodies of the requests that the embedding provider of the store sent to its endpoint, retries, halves and probes included. `remote` is `true` for a host off the loopback (`embed-remote`). A store without a provider has no sample. |
| `zoe_vectors_lag_tids` | gauge | `storage`, `catalog`, `model` | The published transactions after the position of the consumer of the follower of the vectors of the catalog (its oid in 16 hexadecimal digits) for the model, as `zoe_outbox_behind` counts them, up to 10,000. During a pass, and while the consumer has no row, it shows 10,000 (ADR 0071, section 11). A store without a provider has no sample. |
| `zoe_vectors_lag_seconds` | gauge | `storage`, `catalog`, `model` | The age of the oldest published transaction behind that consumer. During a pass, or while the follower waits after a failed step, the seconds since it started to wait. 0 when the consumer is at the last tid. |
| `zoe_vectors_puts_total` | counter | `storage`, `model`, `outcome` | The texts that the follower of the vectors handled: `put` (it put their vectors), `miss` (their delta was gone, pack removed it) or `refused` (the provider or the store refused one of their passages). |
| `zoe_vector_search_latency_seconds` | histogram | `storage`, `backend`, `way` | The time of the vector side of each query in the server, its wait for the load of the index included (ADR 0073). `backend` is the backend of the store, `builtin` or `qdrant`, and a store gives the ways of its backend. For `builtin`, `way` is `exact` (a scan of every row), `filter` (a scan of the rows of the prefilter) or `graph` (a walk of the graph and a scan of the rows after it). For `qdrant`, `way` is `rids` (a prefilter of at most 4,096 rids as a filter of Qdrant), `tokens` (the filter of the hints, the over-fetch and the check) or `parts` (the prefilter in parts of 4,096 rids, after an over-fetch that came back short). |
| `zoe_vector_search_failures_total` | counter | `storage`, `reason` | The vector searches that failed, by reason: `unavailable` (no index, an index that loads past `--catalog-wait` or does not fit in `vector-memory`), `lag` (more than 10,000 rids of the prefilter changed between the tid of the index and the snapshot), `packed`, `cleared`, `no_vector` or `unsupported` (an encrypted store). |
| `zoe_vector_index_bytes` | gauge | `storage`, `catalog` | The memory of the vector indexes of the catalog, their builds in the background included, in bytes: a term of `vector-memory`. A store whose mirrors did not start has no sample. |
| `zoe_vector_index_tid_lag` | gauge | `storage`, `catalog` | The published commits after the tid of the vector index of the catalog that lags most. |

The buckets of a histogram in seconds have the upper bounds 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10 and `+Inf`. The buckets of `zoe_fsync_batch_size` have the upper bounds 1, 2, 4, 8, 16, 32, 64, 128 and `+Inf`. The buckets of `zoe_catalog_query_latency_seconds` have the upper bounds 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1 and `+Inf`. The buckets of `zoe_embed_latency_seconds` have the upper bounds 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30 and `+Inf`.

`deploy/grafana/zoe.json` is a Grafana dashboard of these metrics.

`zoe_pack_steps_total` counts the steps of the close of the retention windows at the start of a pack too.

## Logs

The logs go to stderr, from the level INFO on.

- `--log-format text`, the default, writes one line of text for each event. `--log-format json` writes one JSON object on each line, with the fields of the event and of its spans.
- Each line of a connection has the field `client`: the label of the last `set_client_label`, with each control character replaced by a space and at most 200 characters, or else the address of the peer. A client on a unix domain socket is `PATH pid PID`. After `register`, the line also has `storage`.
- A text that a client sends goes only into a quoted field, never into the message. So it cannot add a log line.
- A log line holds no pickle bytes, no user and no description of a transaction.
- A usage error and a failure of the start are messages of the command, not log lines: they stay plain text.

Some lines that an operator looks for:

| Level | Message | Fields |
| --- | --- | --- |
| WARN | `lock held past lock-warn` | `oid`, `duration_ms`; at most 10 lines for one release, then `summary of the locks held past lock-warn` with `locks` and `max_duration_ms` |
| WARN | `transaction open past transaction-warn` | `duration_ms`, `oids`, and `oid` and `tid` when they are known |
| WARN | the repair of a store that a writer left open, which holds `repaired the store` | `storage` |
| ERROR | `the open cut the damaged last entry of the write-ahead log: the commits after previous_tid up to last_tid are lost` | `storage`, `previous_tid`, `last_tid` |
| WARN | `the fold could not prepare a spare segment of the write-ahead log: the commits go on while the current segment has room`; the store halts when the segment is full and a new one still cannot be created | `error`, `retry_seconds` (the time to the next try) |
| ERROR | `transaction timeout after the vote: closing the connection` | `seconds` |
| WARN | `released the intent locks that a client held without tpc_begin`, 60 seconds after its `lock_intent` | `oids` (their count), `first` (the first oid), `held_ms` |
| INFO | `no frame within the idle timeout: closing the connection` | `client` |
| INFO | `the limit of open files`, or `the limit of open files: raised`, once at the start | `limit`, and `before` when the server raised it |
| WARN | `cannot raise the limit of open files:` and the error | `limit`, `wanted` |
| WARN | `accept failed:` and the error; at most one line in 5 seconds for each port | `port` (`zeo`, `admin` or `mcp`), `failures` (the count since the last line) |
| INFO | `no register in the time after the accept: closing the connection` | `client`, `seconds` |
| WARN | `too many connections that did not register: closing the oldest`; at most one line in 5 seconds | `closed` (the count since the last line), `most` |
| INFO | `a stream of the feed starts` | `storage`, `client`, `from` |
| INFO | `a stream of the feed ends:` and the reason | `storage`, `client`, `from`, `last_tid`, `messages` |
| WARN | `the feed cannot read the store:` and the error | `storage` |
| WARN | `a sweep step dropped a consumer of the outbox: it fell behind by more than outbox-max-age`, once for each consumer | `storage`, `topic` (empty for a named consumer of the feed), `consumer` |
| WARN | `a subscribe made a dropped consumer of the outbox live again` | `storage`, `topic`, `consumer` |
| INFO | `the storage drains` | `storage`, `timeout_s` |
| INFO | `the storage is drained` | `storage`, `connections_closed`, `transactions_finished`, `transactions_aborted`, `last_tid` |
| WARN | `the drain cannot check the store:` and the error | `storage` |
| INFO | `the storage serves again` | `storage` |
| ERROR | `the scrub found a fault`, once for each fault in each walk; never a payload, a text or a key of a namespace | `storage`, `space` (the key space), `key` (as `zoe scrub` writes it), `problem` |
| WARN | `a walk of the scrub still runs at the end of the shutdown timeout: its store does not close cleanly` | none |
| WARN | `the shutdown timeout ends: closing the connections that remain` | none |
| INFO | `embedding provider endpoint for the model MODEL: host HOST:PORT, loopback` or `remote (embed-remote)`, once at the start for each store with an endpoint; never a path, a query or a token | `storage` |
| WARN | `embedding provider stub for the model stub-DIMENSION: its vectors carry no meaning`, once at the start for each store with the stub | `storage` |
| WARN | `the vector index does not load:` and the reason, such as the bytes that it needs past `vector-memory`, then `the next try is in SECONDS s` when it loads again by itself; its queries fail with `unavailable` | `catalog`, `index`, `model` |
| INFO | `the vector index answers again`, after a load that failed; `the vector index steps again`, after a stop at its tid | `catalog`, `index`, `model` |
| WARN | `the graph of the vector index needs BYTES bytes, past vector-memory`, once for each index | `catalog`, `index`, `model` |
| WARN | `the vector index stops at its tid:` and the reason: an upsert past `vector-memory`, or a call or a read that failed, then `the next try is in SECONDS s` when it steps again by itself | `catalog`, `index`, `model` |
| WARN | `a pack passed the vector index: it loads again from the store` | `catalog`, `index`, `model` |
| ERROR | `the thread of the vector indexes panicked at the vector index`, then `the next try is in SECONDS s`; with no field when the panic is outside the work on one index | `catalog`, `index`, `model` |
| ERROR | `the build of the graph of the vector index panicked`, then `the next try is in SECONDS s` | `catalog`, `index`, `model` |
| WARN | `the text index of CATALOG stops:` and the reason, then `the next try is in SECONDS s`; its queries fail with `unavailable` | none |
| INFO | `the text index of CATALOG answers again`, after a failure or a panic | none |
| ERROR | `the thread of the text indexes panicked at the index of CATALOG`, or `the thread of the text indexes panicked` outside the work on one index, then `the next try is in SECONDS s` | none |
| ERROR | `a text delta fails its checksum: the text index of the catalog stops`; its queries fail with `corrupt` | `catalog`, `index`, `rid`, `tid` |
| INFO | `the graph of the vector index is built`; never a text, a vector or a token | `catalog`, `index`, `model`, `rows`, `graph_rows`, `seconds` |

### The resolution log

The key `resolution-log` names this file. It is not a part of the server log, and it holds text of the site: users, descriptions and keys. Each line is one JSON object, for one result of tier 1 or tier 2 in a vote or in an undo:

| Field | Value |
| --- | --- |
| `time`, `storage` | The time, in seconds, and the storage name. In-process, `storage` is `null`. |
| `oid`, `class`, `tier`, `mode` | The object, its class, `1` or `2`, and `on` or `shadow`. |
| `policy` | The version of the merge policy, or `null`. |
| `outcome`, `code`, `reason` | `merged`, `refused`, `undecided` or `passed`. `code` is the reason number of BTrees. `passed` is a node that rule 1 of the split merge lets through (ADR 0048). |
| `shadow` | The outcome that a rule in shadow mode gives, with its `code` and `reason`, or `null`. |
| `split` | The rule of the split merge, `1`, `2` or `3`. Only a line of the split merge has it. |
| `order` | `list` or `pos`, the order or the positions of a folder (ADR 0052). Only a line of the order merge has it. |
| `applied` | True when the vote or the undo took the outcome. It is false in shadow mode. |
| `undo` | True for the merge of an undo. |
| `keys`, `changed` | At most 20 of the keys that the new record changed, and the count of them all. In tier 2, they are the fields, or the keys of a field of the strategy `keys`. |
| `fields` | The field or the coupled group whose strategy refused, in tier 2. |
| `committed`, `read` | The serial of the committed record, and the serial that the transaction read. |
| `user`, `description`, `committed_user`, `committed_description` | The user and the description of both transactions. |

When a client resolves a conflict that shadow mode merged, the second vote writes one more line. Its `outcome` is `verified`, and `same` tells if the record of the client is the merged record, byte for byte.

## Traces

`zoe serve` exports its spans over OTLP when `ZOE_OTLP_ENDPOINT` is set and not empty. The variable has no option and no key of the configuration file.

- `OTEL_EXPORTER_OTLP_PROTOCOL` picks the protocol: `grpc`, to the endpoint; `http/protobuf`, the default, or `http/json`, to `<endpoint>/v1/traces`. Another value fails the start with 1. The exporter has no TLS.
- `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` change nothing. The exporter still reads the headers, `OTEL_EXPORTER_OTLP_TRACES_HEADERS` else `OTEL_EXPORTER_OTLP_HEADERS`, and the timeout, `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` else `OTEL_EXPORTER_OTLP_TIMEOUT`. So a header that the host sets for another collector, such as a token, also goes to `ZOE_OTLP_ENDPOINT`.
- The service name is `zoe`, unless `OTEL_SERVICE_NAME` gives one.
- Each call of a session is a span named after its method. A lock wait is a span `lock_wait`, with `oid`. The write and sync of a commit batch is a span `fsync`, with `commits`. Each batch of a pack is a span `pack_batch`, with `records` and `deltas`. Each of these spans is inside the span of the call that caused it, and has the attribute `zoe.storage`.
- Each slice of the fold of the write-ahead log is a span `fold`, with `commits`. No call causes it, so it is the root of its trace and has no `zoe.storage`.
- A call of a client that negotiated the extension `trace_context` joins the trace of that client (see [Protocol](protocol.md)). Any other call is the root of its trace. By default, the server samples a call as the client sampled its trace. `zoe.zeo.ClientStorage` sends the traceparent of the current span with each call and exports no span: the application configures OpenTelemetry.
- The traces take the spans of the ZOE crates only, and no event. No attribute holds pickle bytes, a user or a description.
- The server flushes its spans when it stops.
