# 0062. The feed and the admin calls: a stream of JSON lines on the admin port, and the rule of the admin calls

Status: accepted. The checkpoint of step 1 of ZOE-328; the human accepted it with the answers that "Decisions of the human at the checkpoint" lists. It adds a public wire contract on the admin port of `zoe serve`: the resource `GET /feed`, the form of its messages, its errors and its bound, and the rule that the later calls of the admin port follow (ZOE-347, ZOE-357). It adds the subcommand `zoe feed`, in the `zoe` binary only, the option `--feed-connections` of `zoe serve` with its keys, and two metrics. It changes no on-disk format, no message of the ZEO port and no public Python API. It records the decision Q3 of the plan of phase 7 (#689) and the point 2 that the human confirmed there.

Amended by ADR 0068: the feed leaves out the key `zoe.read_set`.

Amended by ZOE-357: the calls `GET /admin/clients` and `GET /admin/locks`, which the table of the clients of each storage answers ("Amendment (ZOE-357)" below). The human accepted it in the pull request of the card.

Amended by ZOE-440: the admin port refuses the requests of a web page ("Third amendment (ZOE-440)" below).

## Context

F23 asks for a change feed: a resumable stream of the committed transactions, with the tid, the oids and their classes, the user, the description and the extension, from any tid, on the admin port, for external indexers, cache purgers, Loupe and MCP. The section "Change feed" of the specification names a gRPC stream and a WebSocket. Q3 replaced both with one long-lived HTTP request that streams JSON lines. The gate item G2 is "an external indexer driven by the feed misses no commit through the kill loop".

What exists:

- The admin port (`src/admin.rs`) is a small HTTP/1.1 server on tokio. It serves `/healthz`, `/readyz` and `/metrics`. It reads one request head of at most 8 KiB within 2 seconds, replies and closes. It serves at most 64 connections at once. It holds no store: `Health` keeps the names, the counters and the hub of each storage (`metrics::Exported`), and a weak reference to each store. It is not a task of the stop, and it answers until the stop of the runtime drops it.
- The hub of a storage (`protocol::invalidation::Invalidations`) publishes the commits in tid order, after the store made each one durable. The catalog mirrors follow it: after each publication, outside its mutex, the hub hands them the tid of each commit that it published.
- The core reads the transactions with `Store::iterator(start, stop)`: the rows, the keys of the transaction index and the records, in slices, each slice in one snapshot. `Store::pack_watermark` gives the tid of the last pack. `zoe_pickle::decode_class_name` reads the class of a record from its class pickle alone.
- A pack at T removes the records at or before T that are not current at T, and each transaction row before T that keeps no record. The row at T stays.

The later cards that read this record: the named consumers of the outbox (ZOE-334, ADR 0064), the live tail of Loupe (ZOE-350), the drain (ZOE-347), the clients and the lock table (ZOE-357), and the `tail` resource of `zoe mcp` (ZOE-359).

## Decision

### Decisions of the human

These come from Q3 and from the confirmed point 2 of the plan. This record does not reopen them.

- The feed is one long-lived `GET /feed` on the admin port that streams one JSON object per line, one for each transaction.
- The admin calls are plain HTTP requests on the same port. No gRPC and no WebSocket.
- A consumer keeps its own tid and passes it at each connect. The store keeps a position only for a named consumer, with ZOE-334.
- A transaction without a record gives a message with no pair. A deletion has no class.
- A start tid that a pack removed gets an error with the first tid that is left.

### Decisions of the human at the checkpoint

- A `from` before the pack watermark whose row the store holds starts a stream (section 6).
- The bound of the streams is an option of `zoe serve`, `--feed-connections`, 32 by default (section 7).
- The heartbeat is an empty line (section 2).
- The options of `zoe feed` take names that no other subcommand uses: `--storage-name` and `--after` (section 10). The query parameters of `GET /feed` stay `storage` and `from`.

### 1. The resource

```
GET /feed?storage=NAME&from=TID HTTP/1.1
```

- `storage` is the name of a storage of the server, as `register` takes it. It is necessary.
- `from` is a tid in ZODB form (`0x` and 1 to 16 hex digits, as `Tid::parse` reads it). It is necessary. The stream starts just after it: the first message is the first transaction with a tid above `from`. A consumer passes the tid of the last message that it handled. `from=0x00` gives every transaction that the store holds.
- A `from` above the last published tid is valid. The stream then waits for the next commit after it.
- The query has the form encoding of HTML forms: `name=value` pairs, `&` between them, `%XX` escapes. A parameter that the call does not know, or a parameter that comes twice, gets 400. So a server that does not know a later parameter refuses it, and does not ignore it.
- The parameter `consumer` is kept for the named consumers of ZOE-334 (ADR 0064). Until then it gets 400.
- `/feed` takes only `GET`. Another method gets 405 with `Allow: GET`.

### 2. The stream

The reply starts with this head:

```
HTTP/1.1 200 OK
Content-Type: application/x-ndjson
Cache-Control: no-store
Connection: close
Zoe-Last-Tid: 0x03f1a2b3c4d5e6f7
```

`Zoe-Last-Tid` is the last tid that the hub published when the stream started. The replay ends there. The head has no `Content-Length` and no `Transfer-Encoding`: the body ends when the server closes the connection, as HTTP/1.1 allows for a reply.

The body is a sequence of lines. Each line ends with `\n`. A line is a message (section 3) or an empty line. The server sends an empty line when it sent no line for 15 seconds. It keeps the connection alive through proxies and tunnels, and tells the consumer that the server is alive. A consumer skips an empty line.

The messages come in tid order, each transaction once: first the transaction rows after `from` up to `Zoe-Last-Tid`, then each later commit after the hub published it.

The server ends a stream, after the last whole line, when:

- the stop signal comes;
- the consumer closes its side, or sends a byte after its request: the stream reads its side of the connection, so a consumer that closes gives its place back at once;
- the store closes;
- a read of the store fails (a WARN line names the storage and the error);
- a write waits 60 seconds for the consumer, so a consumer that reads nothing holds its place in the bound for at most that long.

A consumer that sees the end of a stream, or no byte for 60 seconds, connects again with the tid of the last message that it handled.

### 3. The message

One JSON object on one line, with these keys in this order:

```
{"tid":"0x03f1a2b3c4d5e6f7","user":"admin","description":"/site/front-page","extension":{"zoe.request_method":"POST"},"objects":[["0x00","persistent.mapping.PersistentMapping"],["0x1f",null]]}
```

- `tid`: the tid of the transaction, in ZODB form (`Tid::repr`).
- `user` and `description`: the user name and the description of the transaction, as text. The bytes decode as UTF-8, and each sequence that is not UTF-8 becomes U+FFFD, as `String::from_utf8_lossy` gives it. The text is whole, with no cut.
- `extension`: the JSON of the decoded extension dict. An empty extension gives `{}`. The decode is `protocol::extension::unpickle`, the decode of the transaction iterator. `None` gives `null`, a bool a bool, an int a number, a float a number (a float that is not finite gives `null`), a `str` a string, `bytes` a string with the rule of `user`, a tuple or a list an array, and a dict an object whose keys are strings with the same rule. An extension that does not decode gives `null`, and the message still goes.
- `objects`: the pairs `[oid, class]` of the records of the transaction that the store holds, in oid order. The oid is in ZODB form (`Oid::repr`). The class is `module.name`, read from the class pickle of the record at that tid (`decode_class_name`), never from its state. A deletion gives `null`. A class pickle that names no class, or does not decode, gives `"<unknown>"`, as `zoe pack --dry-run` names it. A transaction without a record, such as a transaction that writes only namespaces or text deltas, gives `[]`.

A message holds no pickle bytes. A later key comes only by the rule of section 12: a consumer ignores a key that it does not know.

A transaction at or before the pack watermark shows the records that the pack left. So its pairs can be fewer than at its commit.

### 4. The replay and the follow

- The feed of a storage follows its hub. The hub keeps a watch of its last published tid, which it moves after each publication, outside its mutex, as it hands the tids to the mirrors. The watch only moves forward. The hub holds no queue for a feed and never waits for one.
- A stream reads the rows after its position up to the published tid, never past it. So it never shows a commit that the hub did not publish, and a consumer never sees a commit before the ZEO clients do.
- It reads in slices, through `Store::iterator`, on the read pool of the server (`pipeline::Pool`, `--blocking-threads`). A slice holds at most 1,024 transactions, and it stops after the transaction that brings its lines past 1 MiB. The task of the stream then writes the lines, and it holds no thread of the read pool while it waits for the consumer. So a slow consumer only lags. It never stops a commit, the hub or a ZEO client.
- When its position reaches the published tid, the stream waits for the watch, the heartbeat timer or the stop.
- The admin port still holds no store. The feeds hold the `metrics::Exported` of each storage: its name, its hub, its counters and a weak reference to its store. A slice upgrades the reference for its read, and a store that closed ends the stream.
- The code of the stream reaches its tasks, its blocking threads and the time only through `runtime::Runtime`, and takes a stream of bytes, as the connection code does. So the simulator runs it. The accept loop of the admin port stays on tokio, and hands a request for `/feed` to that code.
- The read of a transaction reads its whole records, to decode their class pickles. A slice holds one transaction at a time, as the iterator does.

### 5. The errors

An error comes before the head of a stream, as one reply with a status, `Content-Type: application/json`, a `Content-Length` and a JSON object. The object has `error`, a stable code, and `message`, a text for a human. Some errors add keys.

| Status | `error` | When | Other keys |
| --- | --- | --- | --- |
| 400 | `bad_request` | a missing or bad `storage` or `from`, an unknown or a repeated parameter, a request with a body | |
| 404 | `unknown_storage` | `storage` names no storage of the server | |
| 405 | `method_not_allowed` | a method other than `GET` | |
| 410 | `packed` | `from` is before the pack watermark, and a pack removed its row (section 6) | `first`, `watermark` |
| 503 | `starting` | the stores are not all open | |
| 503 | `stopping` | the stop signal came | |
| 503 | `busy` | the bound of the feeds is full (section 7); the head has `Retry-After: 1` | |

After the head of a stream, the server cannot change the status. A failure then ends the stream (section 2).

### 6. A start tid that a pack removed

The server reads the pack watermark W and the row at `from` before the head, on the read pool. When `0 < from < W` and the store holds no row at `from`, the reply is 410 `packed`. `first` is the oldest tid that the store holds, or `null` when it holds no row. `watermark` is W. The consumer then decides: a feed from `0x00` gives each row that the store holds, as a new consumer gets.

`from=0x00` never gets 410. A `from` at or after W never gets 410: a pack removes no row after W, and keeps the row at W.

A `from` before W whose row the store holds starts a stream. A pack can have removed other rows between it and W: a row goes only when each of its records is gone, because a later record at or before W replaced it, or the garbage collection of the pack removed it. The stream gives the rows that the store holds when it reads them. So a consumer that keeps a state, as an indexer or a cache purger does, misses nothing that it needs. A refusal of every `0 < from < W` would need the watermark and the rows in one snapshot to be exact under a pack that runs during a replay, and the iterator of the core does not give that.

### 7. The bound

- The server serves at most `--feed-connections` streams at once (`ZOE_FEED_CONNECTIONS`, 32 by default, at least 1; `ServeOptions::feed_connections`), for all its storages together. It is a key of the configuration file of `zoe serve` and of `<zoe-server>`, as each option of `zoe serve` is. A request past it gets 503 `busy`.
- A request for `/feed` reads its head as any request: in one of the 64 places of the port, within 2 seconds. When the stream starts, it gives its place back and takes a place of the feeds. So the streams never hold a probe, and the probes keep their bound and their replies.
- A stream holds its place until it ends (section 2). A consumer that closes gives it back at once, and the write wait of 60 seconds bounds a consumer that reads nothing.

### 8. What "acknowledge by tid" means here

The consumer acknowledges by the `from` of its next connect. The server keeps no position and no state for a consumer after its stream ends.

- A consumer that stores its tid in the same transaction as its own effects handles each transaction exactly once, through its crashes and those of the server.
- A consumer that stores its tid after its effects handles a transaction again after a crash between the two. That is at least once.
- The named consumers of ZOE-334 move this position into the store: `GET /feed?consumer=NAME` starts at the tid that the store keeps for NAME, and an acknowledgement moves it. ADR 0064 gives the call.

### 9. A kill, a restart and a stop

- A stream sends only commits that the hub published, and the store made each of them durable before. So a consumer never holds a tid that a crash removes.
- After a SIGKILL and a restart, the hub starts at the last tid of the store. A commit that was durable but not published before the kill is a row of the store. A stream from the last tid of the consumer replays it. So a consumer that connects again with its last tid gets each missing transaction and no other.
- From the stop signal on, a request for `/feed` gets 503 `stopping`, and each open stream ends after its current line. The commits that finish during the stop come in the replay after the restart.

### 10. `zoe feed`

```
zoe feed --admin HOST:PORT [--storage-name NAME] --after TID
```

- `--admin` (`ZOE_ADMIN`) is the admin address of the server. `--storage-name` (`ZOE_STORAGE_NAME`) is the storage name, `1` by default, the name of the store of `zoe serve --path`. `--after` (`ZOE_AFTER`) is the start tid in ZODB form: the `from` of the first request. `--admin` and `--after` are necessary. No other subcommand uses these three names, so their twins mean one thing.
- It prints each message on a line of stdout, byte for byte as the server sent it, and flushes after each line. It prints no empty line.
- When the stream ends, or no byte comes for 60 seconds, it connects again from the tid of the last line that it printed. It waits 1 second before a connect, and doubles the wait after each connect that fails or gets 503, up to 30 seconds. A message resets the wait.
- The first connect that fails, after the start or after a stream, writes one line to stderr, `zoe feed: ` and the reason: the text of the failed connect, or the status and the message of the reply. The next tries write none. The stream that then starts writes one line too.
- A reply 400, 403, 404 or 410 ends it with 1, and its message on stderr names the error and its keys. A usage error ends it with 2. A reader that closes stdout ends it with 0.
- It is in the `zoe` binary only. Without the feature `serve`, it fails with 1 and names the `zoe` binary, as `zoe serve` does. This amends ADR 0028.

### 11. Metrics and logs

- `zoe_feed_clients{storage}`: the open streams of the storage.
- `zoe_feed_messages_total{storage}`: the messages that the streams of the storage wrote.
- A stream logs one INFO line at its start and one at its end, with the storage, the peer, `from` and the last tid that it sent. A failed read logs one WARN line with the storage and the error.
- No log line holds a user, a description or an extension of a message.

### 12. The rule of the admin calls

ZOE-347 (`zoe admin drain`, `resume`) and ZOE-357 (the clients, the lock table) add calls to the admin port. Each call follows this rule. A call outside it is a change of this record.

1. **Paths.** The probes keep `/healthz`, `/readyz` and `/metrics`, and their text replies. `/feed` is the one stream. Each other call is `/admin/NAME`, for example `POST /admin/drain` and `GET /admin/locks`.
2. **Methods.** `GET` reads and changes nothing. `POST` changes the state of the server. Another method gets 405 with `Allow`.
3. **Parameters.** They go in the query, with the form encoding of section 1. A request has no body: a `Content-Length` other than 0, or a `Transfer-Encoding`, gets 400. An unknown or a repeated parameter gets 400.
4. **The storage.** `storage=NAME` names one storage. A name that the server does not serve gets 404 `unknown_storage`. A call that can act on every storage says so, and then takes no `storage` for all of them.
5. **Ids.** Oids and tids are in ZODB form, in the parameters and in the replies.
6. **Replies.** A reply is one JSON object, with `Content-Type: application/json` and a `Content-Length`. An error is the object of section 5, `error` and `message`, with the statuses of section 5; 409 `conflict` is for a call that the state of a storage refuses. Before the stores open, a call gets 503 `starting`. Each call says what it does from the stop signal on.
7. **One request per connection.** The head bound stays: 8 KiB, 2 seconds, `Connection: close`. A call takes one of the 64 places of the port until its reply. Only `/feed` moves to a bound of its own.
8. **No wait for a commit.** A call never makes a commit, the hub or a ZEO client wait. It takes no lock that a vote, a finish or the hub takes, except for a read of a state under the mutex that guards it. It reads a store on the read pool.
9. **What a reply holds.** A reply holds no pickle bytes. Only the feed carries the user, the description and the extension of a transaction. A log line of the admin port holds none of them.
10. **Changes.** A change is additive: a new key in a reply, a new optional parameter, a new call. A consumer ignores a key that it does not know. Any other change needs an ADR.
11. **The command line.** Each call has a subcommand that calls it, in the `zoe` binary only, with `--admin HOST:PORT` (`ZOE_ADMIN`): `zoe feed`, and `zoe admin NAME` for the calls. A subcommand names the storage with `--storage-name NAME` (`ZOE_STORAGE_NAME`), as `zoe feed` does.
12. **Access.** The port stays plain HTTP, without authentication, on a private address. Access to the port gives the user names and the descriptions of every transaction, and the drain of each storage. Loupe on another machine reaches it through a tunnel.

### 13. The specification

Step 5 of ZOE-328 writes these changes:

- "Change feed": the sentence that names a gRPC stream and a WebSocket becomes the stream of this record, with its message and its start rule.
- "Health, metrics, shutdown": the admin port serves `/feed`, with its own bound, and the rule of the admin calls; the two metrics.
- The tables of the options of `zoe serve`: `--feed-connections`; `docs/reference/cli.md`, `config-file.md`, `environment.md` and `zope-conf.md`.
- The naming table and "Status": `zoe feed` is built; `docs/reference/protocol.md` gets a section for the feed; `docs/reference/cli.md` and `docs/reference/metrics.md`; `crates/zoe-server/CLAUDE.md`.

## Consequences

- A consumer needs only an HTTP client and a JSON parser: `curl -N` and `jq` read the feed.
- The stream is exact for each consumer that does not fall behind a pack: each transaction row after its tid, once, in tid order, through kills of the server and of the consumer.
- A consumer that falls behind a pack gets 410 when the pack removed its row, and otherwise the rows that the store still holds (section 6).
- A transaction with many records gives one long line. The feed does not cut a message.
- A slice reads whole records to decode their classes. A read of the class pickle alone, in the core, would lower that cost; it is not part of this record.
- The admin port now gives the user names and the descriptions of the transactions. It belongs on a private address more than before.
- The simulator can run a consumer of the feed, because the stream code runs on the runtime trait.
- The options of `zoe feed` differ from the query parameters of `GET /feed`: `--storage-name` gives `storage`, and `--after` gives `from`. Their twins `ZOE_STORAGE_NAME` and `ZOE_AFTER` mean nothing else, where `ZOE_STORAGE` is `NAME=PATH` in `zoe serve` and `ZOE_FROM` is a directory in `zoe restore`.

## Alternatives

- **A gRPC stream and a WebSocket**, as the specification first said. Q3 chose one HTTP stream: no protobuf toolchain, no second protocol for browsers, and a consumer in any language with an HTTP client.
- **Server-sent events** (`text/event-stream`). They give a reconnect id to a browser. They add a framing (`data:`, `id:`) that each consumer outside a browser must parse, and the consumer already keeps its tid.
- **A queue of the hub for each consumer**, as for the ZEO clients. A full queue closes the connection, and the queue holds memory for each consumer. The replay from the rows needs no queue, and a slow consumer only lags.
- **A first JSON line with the state of the stream**, in place of the header `Zoe-Last-Tid`. Each consumer would have to tell it from a message, and `zoe feed` would print it at each connect.
- **Chunked transfer encoding.** It tells a clean end from a cut. The consumer does the same in both cases: it connects again from its tid.
- **A key per consumer in the store now.** That is the outbox of ZOE-334.

## Amendment (ZOE-357): the clients and the lock table

Status: accepted. The human accepted it at the checkpoint of ZOE-357, in the pull request of the card, with the limits of items 6 and 7 as later cards. It adds two calls that read to the admin port, by the rule of section 12, and a table of the clients of each storage in `zoe serve` that answers them. It changes no message of the ZEO port, no message of the feed, no on-disk format and no public Python API.

1. **`GET /admin/clients?storage=NAME`.** The reply is `{"clients": [...]}`: each registered connection of the storage, in the order of its `register`, as one object:

   ```json
   {"connection": 2, "client": "worker-2", "address": "127.0.0.1:50412", "read_only": false,
    "connected": 1700000000.25,
    "transaction": {"state": "voted", "since": 1700000003.5, "age": 0.41}}
   ```

   `connection` is the number of the connection in its storage, from 1, never used again in the process. `client` names the connection as the log lines name it: the label of its last `set_client_label`, else the address of its peer. `address` is the address of the peer, or `null` for a session that has none. `read_only` is true for a connection that registered read-only, by its own choice, for a read-only storage, or for a certificate of the read-only client CA. `connected` is the time of the `register`, in seconds since the Unix epoch, as a number with a fraction. `transaction` is `null`, or the open transaction: `state` is `open` from `tpc_begin`, `voting` from the start of its first vote while the vote waits for its locks or takes them, and `voted` once the vote passed and the transaction holds its locks; `since` is the time of `tpc_begin`, and `age` the seconds from then to the reply.

2. **`GET /admin/locks?storage=NAME`.** The reply is `{"locks": [...]}`: each lock of a voted transaction of the storage, in oid order, then in the order of the connections, as one object:

   ```json
   {"oid": "0x2a", "mode": "exclusive", "connection": 2, "client": "worker-2",
    "since": 1700000003.9, "age": 0.01}
   ```

   `mode` is `exclusive` for an oid that the transaction writes, and for an intent lock (ADR 0045) that its `tpc_begin` adopted; `shared` for an oid of `checkCurrentSerialInTransaction`. An oid that the transaction both reads current and writes is `exclusive`, once. `connection` and `client` name the holder as item 1 names it. `since` is the time at which the vote passed, after its checks and its merges, and `age` the seconds from then to the reply. A transaction shows its locks from the end of a vote that passed, a first vote that lists conflicts included, until its end.

3. **The rule of section 12.** Both calls are `GET` and change nothing; `storage` is required, without it 400 `bad_request`, and a name that the server does not serve gives 404 `unknown_storage`; another parameter, a repeated one or a body gives 400; another method gets 405 with `Allow: GET`; before the stores open 503 `starting`, and from the stop signal on 503 `stopping`. The ids are in ZODB form. A reply holds no user, no description, no extension and no pickle bytes.

4. **The table of the clients.** Each storage keeps the table in its status (`protocol::status::Clients`, in `Stats`, which the admin port already holds through `Exported`), so the admin port still holds no store. `register` adds the connection, after its checks; the drop of its registration, at the end of the connection, takes it out; `set_client_label` renames it. `tpc_begin` shows a new transaction of the connection. The first vote sets its state to `voting` before it takes a lock. A vote that passes sets the oids that it locked and the time, once, then the state `voted`. The end of the transaction (the finish, after the commit is durable; an abort; a failed vote; the end of the connection) sets the state `ended`, and the table leaves it out. A vote and a finish set only an atomic and a `OnceLock` of their transaction: they take no mutex of the table. `register`, the end of a connection, `tpc_begin` and `set_client_label` take the mutex of the table or of one slot of it, for one push, one removal or one swap.

5. **The read.** A read runs on a blocking thread of the runtime, not on the read pool. It copies the pointers of the table under its mutex, then copies each slot under the mutex of the slot, and builds the reply after it released both. It takes no lock that a vote, a finish, the hub, the maintenance state or the lock manager of the core takes. So it never delays a commit, and it answers while a vote waits for a lock: the case of rule 8 "a read of a state under the mutex that guards it".

6. **Limits.** The lock table of the core has no holder, so the reply comes from the table of the clients, not from the core. A vote that passes builds its list from the oids that the transaction stages after the vote (exclusive), the oids of `checkCurrentSerialInTransaction` (shared) and the intent locks that its `tpc_begin` adopted (exclusive). So:

   - a connection that holds intent locks without an open transaction does not show them;
   - an oid of a vote that waits for its locks is not listed until the vote passes;
   - a lock that the split merge (ADR 0049) takes or keeps on an oid that the transaction does not stage after the vote is not listed. An oid that the split merge resolves without a record (the new bucket of the transaction, or a node whose merged record is its committed record) leaves the staging (`drop_resolved` of the vote of the core), and the transaction keeps its exclusive lock until it ends. The bucket of the other side that rule 3 locks shows only when the vote stages it. A list from the lock table of the core needs an accessor of the core, outside the scope fence of ZOE-357.

   A vote that lists conflicts keeps its locks until its second vote, and shows them.

   Consequences of the cost and the size:

   - each vote that passes builds a map and a list of every oid that it locked, about 16 bytes for each oid, on the thread of the transaction, also when no one reads the admin port;
   - a reply of `GET /admin/locks` has no size bound: a voted transaction of a million oids gives a reply of more than 100 MB, and Loupe reads at most 64 MiB of a reply, so it fails to read such a table. The reply shape stays as item 2 gives it.

7. **The command line.** Rule 11 asks for a subcommand of each call. ZOE-357 adds none: `crates/zoe-server/src/cli/admin.rs` is outside its scope fence. ZOE-387 adds them: `zoe admin clients` calls `GET /admin/clients` and `zoe admin locks` calls `GET /admin/locks`, with `--admin HOST:PORT` (`ZOE_ADMIN`) and `--storage-name NAME` (`ZOE_STORAGE_NAME`), `1` by default, as `zoe feed` and `zoe admin consumers` name a storage. Each prints the JSON object of the reply on stdout, byte for byte. An error reply of the port, and a port that does not answer, end it with 1 and the message of the other admin commands: the status, the error and the message of the reply, or the address and the failed connect.

8. **Loupe.** Loupe reads both calls, `/readyz` and `/metrics` for its operations screen of a server, and the lock table for the dry run of an edit, a revert, a new blob file and a plan (a create, a delete, a move or a copy), and for the preview of an undo. Each dry run and each preview reads the lock table once, for the set of the objects that the commit stores or deletes and, for a plan, the objects that it marks read-current. It gives the locks of other clients that the vote waits for: each lock on an object that the commit writes, and an `exclusive` lock on an object that it only marks, because the vote takes a shared lock there. A read of the lock table that fails, or that gets no reply within 5 seconds, gives the dry run or the preview no list and the error, which the commit dialog, the plan dialog and the dialog of the undo show; the dry run and the preview do not fail for it, and the commit stays possible. It sends the pack over ZEO, and the drain and the resume as `zoe admin` does, after its own check of a read-only connection: the server keeps its rule that a connection that registered read-only by its own choice may pack.

9. **The scope fence of the card.** The table needed five files outside the first fence of ZOE-357: `protocol/pipeline.rs` (the address of the peer), `session/session.rs` (`register`, the label, the drop of the registration), `session/transaction.rs` (`tpc_begin`, the read-current oids, the end of the transaction), `session/vote.rs` (voting and voted) and `protocol/status.rs` (the table). The orchestrator extended the fence to them, with their unit tests, on the card, on the conditions of items 4 and 5. The human confirmed that extension, and the re-export of `lib.rs` for the acceptance test, with this amendment.

## Second amendment (ZOE-388): the lock table of the core, and the bound of `GET /admin/locks`

Status: accepted. The checkpoint of step 1 of ZOE-388; the human accepted it with the bound of section 3 and the answer of Loupe of section 4, and the rejected alternatives give the other options. It amends items 2, 4, 5 and 6 of the amendment of ZOE-357. It adds two keys to the reply of `GET /admin/locks` and a bound on the locks that the reply lists: a change of the wire contract of the admin port. It adds a public read of the lock table to `zoe-core`. It changes no message of the ZEO port, no message of the feed, no on-disk format and no public Python API.

### Context

Item 6 gives three limits of the reply of `GET /admin/locks`. The lock table of the core has no holder, so the reply comes from a list that each vote builds in the table of the clients:

- a lock that the split merge (ADR 0049) takes or keeps on an oid that the transaction does not stage after its vote is not listed;
- each vote that passes builds a map and a list of every oid that it locked, about 16 bytes for each oid, also when no one reads the admin port;
- the reply has no size bound. A voted transaction of a million oids gives more than 100 MB, and Loupe reads at most 64 MiB of a reply.

### 1. The holder in the lock table of the core

- Each lock of the lock table keeps its holder (`zoe_core::LockHolder`): the transaction (`Txn::lock_holder`) or the owner of intent locks (`IntentLocks::lock_holder`) that took it. A grant and a hand-off give the lock to the holder of the request that gets it. `Txn::adopt_intents` makes the transaction the holder of the intent locks that it adopts.
- `Store::lock_table` copies each lock (`HeldLock`: the oid, the kind `Exclusive` or `Shared`, the holder) and `Store::locks_of(holder)` the locks of one holder. Each takes the mutex of the lock table for the copy only, and sorts the copy in oid order, then in the order of the holders, after it releases the mutex. An intent lock is `Exclusive`. A request that waits holds no lock of its oid, so the copy does not show it.
- A vote and a finish take no new lock. A call that takes a lock writes its holder into the entry of the oid under the mutex that it holds already. A lock with one holder allocates nothing more; the other holders of a shared lock go into a list of the entry. Each entry of the lock table grows by 24 bytes. `Txn::adopt_intents` takes the mutex of the lock table once, when it adopts locks, at `tpc_begin`.
- The lock table lives in the memory of the process: the on-disk format does not change.

### 2. The source of the reply

This amends items 2, 4, 5 and 6.

- **The table of the clients.** `tpc_begin` keeps the holder of its transaction with the transaction. A vote that passes sets the time and the state `voted`, as item 4 says, and no list of oids. The rest of item 4 stays.
- **The reply.** `GET /admin/locks` reads `Store::lock_table` once, then the table of the clients as item 5 says, and lists each lock whose holder is the transaction of a registered connection in the state `voted`. So the reply lists every lock that the lock table holds for a voted transaction: the locks that the split merge takes or keeps (item 6, third limit), and the intent locks that the transaction adopted. `mode` is `exclusive` for an exclusive lock of the core, an intent lock included, and `shared` for a shared lock. `connection`, `client`, `since` and `age` and the order of the list stay as item 2 gives them.
- **The read.** It runs on a blocking thread, as item 5 says. It takes the mutex of the lock table of the core for the copy only, with no other lock under it, then the mutexes of the table of the clients as item 5 says. So a read delays a vote or a finish by the copy at most: a time in proportion to the entries of the lock table. This is the case of rule 8, "a read of a state under the mutex that guards it", and it replaces the words of item 5 that the read takes no lock of the lock manager of the core. The copy takes 24 bytes for each lock, for the time of the call. The read never writes a lock object for each lock of the table: it sorts the copy and writes the objects of the bound of section 3 only.
- **The limits that stay.** A vote that waits for its locks (`voting`) shows none of them, and a connection that holds intent locks without an open transaction shows none. The read of the core gives these locks, with the holder of the transaction or of the owner of the intent locks of the session. The table of the clients does not name the owner, so the reply does not list them. A later card can add them as a change of this record.

### 3. The bound of the reply

A lock object takes about 120 bytes of JSON, and up to about 900 with a label of 200 characters (the longest label that the table keeps).

`locks` lists at most 10,000 locks: the first ones in oid order, then in the order of the connections. That is about 1.3 MB with short labels, and less than 10 MB with the longest labels, far below the 64 MiB that Loupe reads. Two new keys are always there: `truncated`, true when the voted transactions hold more locks than `locks` lists, and `count`, the number of locks that the voted transactions hold. A list that is cut is complete for each oid below the oid of its last lock.

```json
{"locks": [{"oid": "0x1", "mode": "exclusive", "connection": 2, "client": "worker-2",
            "since": 1700000003.9, "age": 0.01}, ...],
 "truncated": true, "count": 1048576}
```

The cap is a constant of the server: the call takes no new parameter. An optional parameter `limit` can come later, as an additive change (rule 10). The shape of each lock object and the order of the list stay, so a consumer that reads only `locks` reads a reply that is not cut as before.

### 4. What Loupe does with a reply that is cut

`Admin` reads `truncated` and `count`. A reply without them, from a server before this amendment, counts as a reply that is not cut.

Loupe takes a cut reply as a read of the lock table that fails, with an error that gives `count` and the 10,000 locks that the reply lists. The "Locks" panel shows the error in the place of the list; the panel of the clients still shows each voted transaction. The dry run and the preview of an undo give no list and the error, as item 8 says for a read that fails, and the commit stays possible. A cut reply needs a voted transaction of more than 10,000 locks, or many voted transactions at once, at the time of the read.

### 5. What does not change

The path, the method, the parameters and the errors of `GET /admin/locks`, the keys of each lock object, the order of the list, `GET /admin/clients`, the ZEO port, the feed, the on-disk format and the public Python API.

### 6. The specification

Step 3 of ZOE-388 writes these changes: the row of `GET /admin/locks` and its example in `docs/reference/protocol.md` (the source, the cap, `truncated` and `count`); the "Locks" panel, the dry run and the preview with a cut reply in `docs/guide/loupe.md`; the admin calls and the dry run of Loupe in `docs/spec/technical-specification.md`; `crates/zoe-server/CLAUDE.md`.

### Rejected alternatives

- **A cap on the locks of each transaction** (1,000 each, with a key `transactions` of counts): no bound in bytes, because each connection can hold a voted transaction.
- **A filter by oid** (`oids=OID,...`) with the cap: exact dry runs up to about 500 oids, the head bound of rule 7, for a parameter with a list, its parse and its errors.
- **The list and a note in Loupe**, in the place of the error: the dry run then tells the objects whose locks are not known, but the window, its Tauri command and `locks_on` of Loupe change too.

## Third amendment (ZOE-440): the requests of a web page

Status: accepted. It adds one refusal to the admin port, 403 `forbidden`. It changes rule 12 of section 12 as below, and the errors of section 5 gain a row. It changes no message of the ZEO port, no message of the feed, no on-disk format and no public Python API.

### Context

The port has no authentication (rule 12), so an operator keeps it on a private address. The browser of the operator reaches that address too, and runs the pages of any site:

- A page may send `POST /admin/drain`. The call has no body and needs no header, so the browser sends it without a preflight request, and the storage stays in maintenance mode until a resume. The page cannot read the reply, and does not need to.
- A page may give its own name the address of the port (DNS rebinding). The browser then takes the port for the site of the page, and the page reads `/feed`, `/admin/clients` and `/metrics`.

### The two checks

1. **`Origin`.** A request for `/feed`, or for a path under `/admin/`, with a header `Origin` gets 403, whatever the value, the method and the address of the port. A browser puts the header in each `POST` of a page, the value `null` included. The clients of the port are programs, and send none. `/healthz`, `/readyz` and `/metrics` change nothing, and their replies allow no other site to read them, so they do not check the header.
2. **`Host`.** When the port listens on a loopback address, a request for any path, the probes, `/metrics` and an unknown path included, gets 403 when a `Host` of the request does not name a loopback address. `Host` holds the name of the page after a DNS rebinding. The names that pass are `localhost` in any case, each address of `127.0.0.0/8` and `[::1]`, with any port or none. The port does not count, because a tunnel or a port-forward has a port of its own. A request without a `Host` passes: HTTP/1.0 does not need the header, and a browser always sends it.

| Path | `Origin` | `Host`, on a loopback address |
| --- | --- | --- |
| `/feed`, `/admin/NAME` | checked | checked |
| `/healthz`, `/readyz`, `/metrics`, another path | not checked | checked |

The refusal of `/feed` and of a path under `/admin/` is the object of section 5, with the code `forbidden`. The refusal of another path is one line of text. The two checks come before the method, the parameters and the state of the stores.

**The name `zoe`.** Loupe sends `Host: zoe` with its calls and with the request of its live tail, whatever the address. So the value `zoe`, without a port, passes too. A browser gives the port in `Host` for each port but 80, so a page at a site of the name `zoe` does not pass on another port. `zoe` is not a public domain, so only the resolver of the operator can give the name an address.

### Another address

On an address that is not loopback, the port checks no `Host`. It does not know its names there: a Service of Kubernetes, a target of Prometheus and a probe each use another one. The check of `Origin` stays, so a page changes no state. A DNS rebinding can still read `/metrics`, `/feed` and the calls of the method `GET`, because a browser sends no `Origin` with a `GET` to the site of the page. The network guards such an address: rule 12 stays, and the guide says so.

### Consequences of the amendment

- `zoe admin`, `zoe feed`, `zoe mcp --admin`, Loupe, Prometheus, the probes of Kubernetes, `curl`, a tunnel of SSH and `kubectl port-forward` go on. Each sends no `Origin`. On a loopback address each sends a loopback name, or, for Loupe, the name `zoe`.
- A name of the operator for a loopback address, such as a line of `/etc/hosts`, gets 403, but for Loupe. The operator gives `localhost` or `127.0.0.1` in its place.
- A page of the operator that calls the port gets 403. It goes through a program that sends no `Origin`.
