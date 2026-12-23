# Protocol

`zoe serve` speaks the ZEO 6 protocol, so an unmodified `ZEO.ClientStorage` connects. This page gives the frames of the protocol, the limits and the end of a connection, the methods and what `zoe serve` does with each group, the ZOE extensions, the feed of the admin port, and the stream of the replication port. The [technical specification](../spec/technical-specification.md) gives the design, and `docs/spikes/zeo-wire.md` the shapes of the messages.

## Who talks to whom

| Client | Server | Works | Notes |
| --- | --- | --- | --- |
| stock `ZEO.ClientStorage` | `zoe serve` | yes | The client needs the package `msgpack`: `zoe serve` speaks only the msgpack protocol `M5`. The extra `zoedb[plone]` installs `msgpack`. The client declares no extension, so it gets no ZOE extension. |
| `zoe.zeo.ClientStorage`, native | `zoe serve` | yes | It declares the ZOE extensions. |
| `zoe.zeo.ClientStorage`, native | stock ZEO 6 server with `msgpack true` | yes | The server refuses the third argument of `register`, and the client registers again with two. No ZOE extension. |
| `zoe.zeo.ClientStorage`, no `native` | stock ZEO 6 server that speaks only `Z5` | yes | With `wait`, the client takes the asyncio client of ZEO inside, and logs a warning. |
| `zoe.zeo.ClientStorage`, `native=True` | stock ZEO 6 server that speaks only `Z5` | no | The connection fails. |
| ZEO 5 client or server | any | no | ZOE targets ZODB 6 and ZEO 6 only (see [Compatibility](compatibility.md)). |

## The wire

- A frame is a 4-byte big-endian length and a payload.
- The server sends `M5` first. The client answers `M5`, or `ruok` for a JSON status and a close.
- Every other payload is a msgpack array `[id, flags, method, args]`. Bytes, such as an oid, a tid or a pickle, are bin, and a name or a key of a map is str. The client reads an array as a tuple. A connection that got the extension `trace_context` can add a fifth element, its trace context.
- A call that waits for its reply has an int id, or `[oid, tid]` for `loadBefore`, and the flags false. An asynchronous call, of the client or of the server, has the id 0 and the flags true, and gets no reply.
- A reply repeats the id of its call, with the method `.reply` and the flags 0. An error has the flags 2 and `[class, args]`, where `args` holds the arguments or the attributes of the exception.
- An oid or a tid is 8 bytes. A serial can also be a str whose UTF-8 bytes are 8 bytes, as ZEO's tests send it. Any other str for an oid, a tid or a serial fails with `TypeError`, or with `POSKeyError` in `history`. The server always sends bytes.
- An unknown method, a call before `register`, an asynchronous call that fails, a frame that is cut or is not a message, and a frame past a limit close the connection. An error of a step of the open transaction, such as a `storea`, fails the vote, not the call.
- The server ignores the heartbeat, id -1, except that it is a frame for `--idle-timeout`.
- A connection has 10 seconds from its accept to send `register`, the TLS handshake included. Heartbeats do not extend them, and the time that the server takes to run the call does not count. A `register` that fails starts the 10 seconds again. Until it registers, its frames have at most 16 KiB, or `--max-frame-size` when that is less. When more than 768 connections did not register, the server closes the oldest of them. No option sets these bounds, and an idle timeout shorter than 10 seconds wins. A client that registered has none of them.
- A `ruok` must arrive within the same 10 seconds, and its reply has 10 more seconds to go out.
- A stock client with several addresses registers with one server at a time. When the first server takes longer than 10 seconds to register it and to verify its cache, the second server closes its connection. The client connects again at its next try.

## The limits of a connection

The calls of one connection run concurrently, so a reply can come before the reply of an earlier call. The calls of the transaction run in their order. The server starts no later call before the end of a `register`, a `set_client_label` or an `iterator_gc`.

| What | Limit | Past the limit |
| --- | --- | --- |
| a frame | `--max-frame-size` | The connection closes, before the server reserves memory for the frame. |
| the values of a frame | 100,000 msgpack values, about 60 levels deep | The connection closes. So a frame costs at most about twice its size and 16.2 MiB of memory. |
| the calls that run or wait | 4 for each connection | The server reads one more call, then no more bytes, so TCP makes the client wait. |
| the calls that read, such as `loadBefore` | 1 to 4 for each connection, see below | The next call waits. |
| the replies that wait for the client | 4 for each connection, and 1 MiB | No call starts, and a download sends no chunk. A larger reply goes out whole. |
| the invalidations that wait for the client | `--client-queue-size` messages for each connection | The connection closes. |
| the open transactions, and the connections that hold early locks | 384 for the server | The transaction does not begin: its later calls do nothing, and its vote fails with `StorageError`. A `lock_intent` fails with it at once. |
| the downloads (`sendBlob`) | 64 for the server | The download waits for its turn, in the order of arrival. The client gets no error. |
| the packs (`pack`) | 1 for each storage, and none during a copy on [the replication port](#the-replication-port) | The pack waits for its turn, in the order of arrival. The client gets no error, except at a drain or a stop: then the pack does not run, and fails with `StorageError`. |
| the writes outside a transaction: `derivation_put`, `derivation_delete`, `derivation_drop`, `outbox_subscribe`, `outbox_acknowledge` and `outbox_unsubscribe` | 1 for each storage, for the six together | The write waits for its turn, in the order of arrival. The client gets no error. At a drain or a stop, the write does not run and gets no reply. The connection closes, and the native client [calls again when it has a server](python-api.md#a-client-without-a-server). |

Only the two limits with an option can change.

A new connection runs 1 call that reads at a time. Each reply that the socket took, while at most 1 MiB of other replies waits, adds 1 call, up to 4. A reply that comes while more than 1 MiB waits sets the number back to 1. So the replies that wait for one client hold at most 1 MiB, and one reply for each of these calls. Small replies also add calls for a client that does not read: such a client can hold 4 large replies, once.

## The end of a connection

The server closes a connection for these causes, besides the cases of [the wire](#the-wire):

- **The client is idle.** It sent no frame for `--idle-timeout`, and no call of the connection ran. The time starts at the accept, then at the last whole frame or at the end of the last call, the later of the two. So a client that waits for the reply of its call is not idle, and a frame that takes longer than the timeout to arrive is cut.
- **The client takes nothing.** A frame waits for it, and its socket took no byte for `--idle-timeout`, also while a call runs, during a download, or after the client closed its side. Each byte that the client takes starts the time again. A heartbeat does not.
- **The client reads too slowly.** It sent a call, and the server waits until at most 1 MiB of its replies waits. During this wait, the server reads no frame, not even a heartbeat, and the idle time counts while no call runs. So with 32 MiB of replies, a client that reads under about 110 KB/s is closed at the default of 300 seconds.
- **The host of the client is gone.** See [A host that dies](#a-host-that-dies).
- **Its transaction stays open** past `--transaction-timeout` after its vote. The calls that wait do not run.
- **Its queue of invalidations is full**, or the server cannot read the oids of a commit. The client connects again and verifies its cache.
- **A call panics** in the server.
- **A drain of its storage, or a stop of the server.**

After a frame or a call that the protocol refuses, the server drops the bytes that the client still sends, until it sends nothing for 50 ms, or for 500 ms at most. So the close is not a reset.

At the end of a connection:

- The calls that arrived run, those of the transaction in their order. A call that waits does not run after a call that closed the connection or after a reply that found no client. A `sendBlob`, a `pack` or a write outside the transaction that waits for its turn never runs.
- Then the open transaction aborts. Its locks, its upload file and the iterators of the connection go.
- A vote that waits for a lock fails with `ConflictError`, and a `tpc_finish` behind it does not commit. At a drain or a stop, this vote goes on waiting.
- The server sends the replies that remain to a client that still reads. After a timeout or a full queue of invalidations, it closes at once and sends none.

### A host that dies

A host that loses its power sends no close. On TCP, the server ends the connection of its client within 5 seconds, whatever the timeouts, and the locks go. The client needs nothing for that: its system answers the server, also while the process of the client hangs or reads nothing. So a slow client keeps its connection.

- **Nothing waits for the client.** The server sets TCP keepalive on each connection: a probe after 1 second without a packet, then one each second. The connection ends after 3 probes without an answer.
- **Bytes wait for the client.** On Linux, the server reads the state of the socket twice in a second. The connection ends after 3.5 seconds without an acknowledgement, when the client did not answer the last bytes. On macOS, keepalive covers this case too.

The end can come later when the client had stopped reading, so that its window was closed, before its host died. Linux then probes the window at longer and longer intervals, up to two minutes. The connection ends after two probes without an answer, or at `--idle-timeout`.

Behind a proxy, the server sees only the proxy. A virtual machine that stops for more than 5 seconds, as for a snapshot or a move, loses its connections. The native client has the same bounds for its server (see [Python API](python-api.md#a-client-without-a-server)).

### A client that hangs

A client that hangs on a live host keeps its connection and its locks:

- until `--transaction-timeout` after its vote, or until `--idle-timeout` after its last frame or its last call, whichever comes first. With both at 0, nothing in the server ends that;
- while its vote waits for a lock, `--lock-timeout` at most. A vote that gets its locks keeps them as above;
- while its `pack` or its write outside the transaction waits for its turn or runs, for that time and the idle timeout;
- during a `sendBlob`, for the time that it waits for its turn, and for the idle timeout after the last byte that the socket took.

## Compatibility matrix

The methods that the `ZEOStorage` of ZEO 6 exposes, and the ZOE extensions:

| Group | Methods | Status | Notes |
| --- | --- | --- | --- |
| handshake | `register`, `get_info`, `set_client_label`, `ping`, `server_status`, `lastTransaction` | as ZEO | `register(storage_id, read_only)` selects a named storage. A ZOE client adds a third argument: the extensions that it declares. A name that the server does not serve fails with `ValueError`. A register to write on a read-only store fails with `ReadOnlyError`, and the connection stays open. `get_info` gives `supportsUndo` true, `supports_record_iternext` true, the interfaces of `zoe.Storage`, and `extensions` for a connection that declared some. `server_status` has the keys of ZEO 6 in its order. `set_client_label` names the connection in the log lines and in the admin calls. |
| reads | `loadBefore`, `loadSerial`, `getTid`, `getInvalidations`, `history`, `record_iternext` | as ZEO | `getInvalidations(tid)` reads the transaction index, so a restart keeps the answer. It gives nil past `--invalidation-queue-size` transactions, unless the tid is younger than `--invalidation-age`. `get_size_info`, which a stock server lacks, gives `{length, size}`. |
| commit | `tpc_begin`, `storea`, `vote`, `tpc_finish`, `tpc_abort`, `checkCurrentSerialInTransaction`, `deleteObject`, `new_oids` | as ZEO | `vote` returns the oid of each conflict that the server resolved (tiers 1 and 2), and a map `{oid, serials, data}` for each conflict that the client resolves (tier 3). The client votes again with the resolved states. A stale read-current serial fails the vote with `ReadConflictError`. `tpc_finish` replies only after the commit is durable. |
| blobs | `storeBlobStart`, `storeBlobChunk`, `storeBlobEnd`, `storeBlobShared`, `sendBlob` | as ZEO | `storeBlobStart` opens an upload in the open transaction, each `storeBlobChunk` adds to it, and `storeBlobEnd` stages the blob. They have no reply. A call out of this order, or for a transaction that is not open, and an upload file that the server cannot create or write close the connection. In `storeBlobEnd`, a bad oid, serial or pickle and an error of the store fail the vote. `storeBlobShared` needs `--shared-blob-dir`. `sendBlob` checks the size and the hash of the blob before it sends it: `receiveBlobStart`, one `receiveBlobChunk` for each chunk of 64 KiB, `receiveBlobStop`, then the reply. A blob that fails the check gives `StorageSystemError` and no chunk, and a missing blob `POSKeyError`. |
| copy and backup | `restorea`, `iterator_start`, `iterator_next`, `iterator_record_start`, `iterator_record_next`, `iterator_gc` | as ZEO | For `zodbconvert`, backups and `zodbverify`. `iterator_next` gives the status `p` for a transaction at or before the last pack of the store, and `" "` after it. The commit of a transaction that `tpc_begin` began with a tid and the status `p` raises the time of the last pack of the store to that tid. A server with a peer refuses such a transaction. A connection keeps at most 1,000 open iterators. |
| maintenance | `pack` | as ZEO | Online: the other calls go on while it runs. A read-only connection packs, as in ZEO, and a read-only store refuses. |
| undo | `undoa`, `undoInfo`, `undoLog` | as ZEO | `undoa` puts the undo in the open transaction, and the first vote runs it. The reply of the vote gives each oid of the undone transaction. An undo that no tier merges fails the vote with `MultipleUndoErrors`. |
| extensions | `sequence_next`, `kv_get`, `kv_scan`, `kv_generation`, `kv_set`, `kv_delete`, `lock_intent`, `unlock_intent`, `catalog_query`, `text_set`, `text_unindex`, `text_clear`, `text_query`, `text_info`, `derivation_put`, `derivation_get`, `derivation_list`, `derivation_delete`, `derivation_drop`, `outbox_put`, `outbox_subscribe`, `outbox_read`, `outbox_acknowledge`, `outbox_unsubscribe`, `keepRevision`, `releaseRevision` | ZOE only | Only after the client declared the extension in `register`. Another connection gets `ValueError`, and stays open, but a call without a reply closes it. |

What the table leaves out:

- **The sizes.** In `get_info`, `length` is the object count of the store, `size` the bytes of the files in the store directory, and `name` the store directory. `get_size_info` and each `info` message give the same `length` and `size`.
- **`server_status`.** The connections of a storage share its counters. `conflicts_resolved` counts the conflicts that the clients resolved through the vote. `lock_time` is nil and `waiting` is 0, because no lock covers the whole storage. `timeout-thread-is-alive` is true with an idle timeout or a transaction timeout, else `"stub"`. `start` is in UTC. `ruok` gives the same map for each storage, as JSON: `{storage id: map}`.
- **The read port** (`--read-listen`) speaks the same protocol. Each client there is read-only: the writes of the methods and of the extensions fail with `ReadOnlyError`, `pack` too. On a standby, the last published tid is the one of its leader (see [Reads from both servers](../guide/server.md#reads-from-both-servers)).
- **A tid that is not published** finds nothing: `loadSerial` and `sendBlob` fail with `POSKeyError`, and `derivation_get` gives nil. Only a server of a pair holds such a tid.
- **`getInvalidations`** gives `[last published tid, oids]`, each oid once. A server of a pair gives nil for a tid without a transaction in its store: the other server alone had that commit, so the client verifies its whole cache. The bound counts only the transactions that wrote records. No commit waits for the read of the index.
- **`getTid`** gives the serial of the record that the reads of the connection see. It fails with `POSKeyError` for an oid without a record or whose record is a deletion.
- **`history`** gives the maps of FileStorage, newest first. A bad oid fails with `POSKeyError`, and a size that is not an int with `TypeError`.
- **`record_iternext`** past the last object fails with `ValueError`.
- **The extension of `tpc_begin`** is a msgpack map. The store keeps its pickle in protocol 3, or empty bytes for an empty map, as `zoe.Storage` stores it. Another value than a map or nil is an error of `tpc_begin`.
- **An error of `tpc_begin`** fails the vote, and the connection stays open. A stock server closes the connection.
- **A nil serial** in `storea`, `storeBlobEnd` and `storeBlobShared` is the serial of a new object. When the oid has a record, the vote fails with `ConflictError`.
- **The second vote.** The transaction keeps its locks after a first vote that lists conflicts. A stock server releases its lock there. The second vote checks every serial again, and returns `[]` or fails.
- **`storeBlobShared`** takes a file name in the directory of the oid. The name has no `/` and ends in `.tmp` or `.tmp-`. The server takes the file by rename, and the clients read the committed blob in place. A refusal fails the vote and leaves the file, but the server removes a blob longer than `--max-blob-size`. The server and its clients run as the same user and trust each other.
- **The iterators** belong to their connection, with ids from 0. Past the bound, a start fails with `StorageError`. `iterator_gc` ignores an unknown id. `iterator_next` gives `[tid, status, user, description, extension]`. An extension that msgpack cannot carry, or that shares a list or a dict, fails the call with `ValueError`, and the iterator stays open. The records of a transaction come in oid order. The iterator leaves out a record that a pack removed after its start. A record that is gone after the last pack fails the call once with `CorruptTxn`.
- **`restorea`** needs a transaction that `tpc_begin` began with a tid.
- **`pack(time, wait)`** packs at the tid of `time`, as FileStorage computes it, or at the last published tid when that is lower. The reply comes after the pack, also when `wait` is false. A stock server then replies at once. Each client of the storage gets `info`, the client that packs before its reply. A client whose certificate is read-only gets `ReadOnlyError`. A record that fails its checksum or does not decode stops the pack with `StorageSystemError`. A stop or a drain ends the pack between two steps with `StorageError`.

After each commit, every other client of the storage gets one `invalidateTransaction(tid, oids)`, also with an empty list, as ZEO 6.2 does. The client that committed gets `info {length, size}`, then the reply of its `tpc_finish`, and no invalidation.

## Extensions

A client declares the extensions that it wants as a third argument of `register`: `register(storage_id, read_only, ["sequences", "kv"])`. The server accepts the names that it serves, once each, in order, and leaves out the others without an error. `get_info` gives the accepted names under the key `extensions`. A third argument that is not a list of strings fails `register` with `TypeError`, and the connection stays open and unregistered. A declaration holds for its connection only.

| Extension | Methods | What it does |
| --- | --- | --- |
| `sequences` | `sequence_next(name)` | The next value of the sequence `name` of the store, an int: unique and strictly increasing per store and per name, from 1, and consecutive across the connections while the server runs. It runs outside the transaction, also while one is open, so an abort keeps the value. Each restart of the server skips at most 100 values of a name. A name that is not a str fails with `TypeError`, and a read-only connection or store with `ReadOnlyError`. |
| `kv` | `kv_get(flavour, name, key)`, `kv_scan(flavour, name, start, stop, limit)`, `kv_generation(name)`, `kv_set(flavour, name, key, value, ttl)`, `kv_delete(flavour, name, key)` | The KV namespaces of the store (ADR 0043). `flavour` is `"ephemeral"` or `"durable"`. The reads run outside the transaction. `kv_set` and `kv_delete` have no reply, stage into the open transaction, and an error fails the vote. A scan gives at most 1,000 pairs. |
| `lock_intent` | `lock_intent(oids)`, `unlock_intent()` | The early write-intent locks (ADR 0044, part B). `lock_intent` takes the lock of each oid in ascending order, within the lock timeout, and returns the current serial of each one. A longer wait fails with `ConflictError`, and the call keeps no lock that it took. An oid at or below one that the session holds fails with `StorageTransactionError`, and the call takes nothing: release the locks and ask again for the whole set. So does a call in an open transaction. A read-only connection gets `ReadOnlyError`. The next `tpc_begin` of the session adopts the locks, and one that fails releases them, as `unlock_intent` does. A session that holds them 60 seconds without a `tpc_begin` loses them. The locks count as an open transaction: past the 384 that the server takes, the call fails with `StorageError`. |
| `trace_context` | none | Each message can carry a fifth element, a map whose key `traceparent` holds a W3C traceparent. The server ignores the other keys. The span of the call joins the trace of the client; without a valid traceparent, it is the root of its trace. A fifth element that is not a map, or on a connection without the extension, closes the connection. |
| `server_writes` | none | The client promises to give every Connection of its process the oids of its commit, also an oid that the vote wrote without a store. Only then can the split merge write in the vote the new bucket of the other side (ADR 0048). The native client of `zoe.zeo.ClientStorage` declares it. |
| `catalog_query` | `catalog_query(catalog, tid, plan, overlay)` | A query of the catalog mirror of the store (ADR 0059), below. The native client of `zoe.zeo.ClientStorage` declares it. |
| `text` | `text_set(catalog, index, rid, language, text, before)`, `text_unindex(catalog, index, rid, before)`, `text_clear(catalog, index)`, `text_query(catalog, tid, clause, filter)`, `text_info(catalog, index, tid, rid)` | The native text index of each catalog (ADR 0060), below. The native client of `zoe.zeo.ClientStorage` declares it. |
| `derivations` | `derivation_put(oid, tid, kind, name, value, keep)`, `derivation_get(oid, tid, kind, name)`, `derivation_list(oid, kind)`, `derivation_delete(oid, tid, kind, name)`, `derivation_drop(kind, limit)` | The derivations of the store (ADR 0064), below. The native client of `zoe.zeo.ClientStorage` declares it. |
| `outbox` | `outbox_put(topic, payload)`, `outbox_subscribe(topic, consumer)`, `outbox_read(topic, consumer, after, limit)`, `outbox_acknowledge(topic, consumer, tid)`, `outbox_unsubscribe(topic, consumer)` | The transactional outbox of the store (ADR 0064), below. The native client of `zoe.zeo.ClientStorage` declares it. |
| `marks` | `keepRevision(oid, tid, owner, id)`, `releaseRevision(oid, tid, owner, id)` | The marks of revisions that a pack keeps (ADR 0066, section 7), below. The native client of `zoe.zeo.ClientStorage` declares it. |

`zoe.zeo.ClientStorage` declares `sequences`, `lock_intent` and `kv`, `trace_context` when the package `opentelemetry` is installed, and `server_writes`, `catalog_query`, `text`, `derivations`, `outbox` and `marks` with the native client.

A `kv_scan` also stops after the pair that brings its keys and values to 1 MiB. So scan again from after the last key, until a reply is empty.

### `catalog_query`

Each store keeps the mirrors of the catalogs that its durable namespace `zoe.catalog` lists, under its own bound `--catalog-memory`, for every client. The mirrors start at the open of a store with a registration key, or at the first `kv_set` of the namespace, and build in the background.

- `catalog` is the 8 bytes of the oid of the `Catalog` object. `tid` is 8 bytes, exclusive as the tid of `loadBefore`: the answer is the version of the last commit before it.
- The call runs on the read pool, outside the transaction of the connection, also on a read-only connection or store. A snapshot that holds a commit that the mirror did not apply waits for it, at most `--catalog-wait`, then gives `lag`.
- `plan` has the form of ADR 0059, section 8. A plan of another form fails the call with `ValueError`, and the connection stays open. An unknown key or kind of clause gives the reason `plan`, and so does a clause whose kind does not read the class of its index: `v` reads a FieldIndex, a KeywordIndex, a DateIndex, a UUIDIndex or a `ZoeSecurityIndex`, `b` a BooleanIndex, `d` a DateRangeIndex and `p` an ExtendedPathIndex.
- `overlay` is nil, or the transaction overlay: `[[oid, pickle]...]`, each oid a bin of 8 bytes and each pickle a bin. These are the records that the transaction of the client changed and did not commit in the database of the catalog; a new object has a provisional oid, with the high bit set. The mirror reads them over the version at `tid`, for this query only. An overlay of another form fails the call with `ValueError`, and the connection stays open. A record that the mirror cannot read gives the reason `overlay`. The Python client sends at most 50,000 msgpack values and 16 MiB in a call, and gives a larger plan and overlay the Python path (`too_large`). The server takes each call that passes [the limits of a frame](#the-limits-of-a-connection).

The reply is a map with the key `tid`, the tid of the call. A native answer has `r`, the rids as signed 32-bit big-endian ints in one bin, `n`, the length of the lazy result, `a`, `actual_result_count`, and, when the plan names `cols`, `rows` and `paths` for the first `rn` rids. A fallback has `f`, the reason, one of those of ADR 0059, section 7, and `why`, a text. Each row is an array of msgpack cells, or nil:

| Cell | msgpack |
| --- | --- |
| `None`, a bool, an int of 64 bits, a float, a str, bytes | nil, bool, int, float, str, bin |
| a tuple, a dict | an array, a map |
| `Missing.Value` | ext 1, no data |
| `DateTime` | ext 2: 8 bytes of `_micros` as a big-endian int64, one byte for the naive flag (0 or 1), then the UTF-8 of `_tz` |
| `Message` | ext 3: the msgpack array of the arguments of its `__reduce__` |

A row with a value of another type is nil, and the client makes that brain from `data`.

A plan can hold the order clause `"o": {"i": index, "oid": oid, "p": path}` with the sort `[[index, reverse]]` (ADR 0059, the amendment of ZOE-302): a sort on the `GopipIndex` of plone.folder over the folder at `path`, whose order is the `PersistentList` at `oid`, a bin of 8 bytes. The mirror reads that order as of `tid`, or from the overlay, and sorts the rows by the place of their ids, as `documentToKeyMap` does. A row of another parent gives `sort`, an order that does not read `index_unavailable`, and an order of the overlay that does not decode `overlay`. An `o` that is not a map gives `plan`, and so does a server without the order clause.

A plan can hold one text clause, `{"k": "t", "i": index, "q": node, "lg": [language...] | nil, "cl": [index...], "st": [[index, rid, language, text | nil]...], "set": settings | nil}` (ADR 0060, section 12). The mirror runs the other clauses first and gives their rids to the text index of the catalog. With no sort, the reply gets `sc`, the integer score of each rid of `r` as a signed 32-bit big-endian int in one bin, in the order of the scores, then of the rids descending; each other clause adds 1 to the score. With a sort, the hits are a set in the order of the sort, and the reply has no `sc`. When the text clause fails, the reply is `{"tid", "e", "why"}`, with `e` one of `unavailable`, `packed`, `cleared`, `corrupt` and `too_large`. A text clause of another form fails the call with `ValueError`. In the mode `compat`, the clause gives the rids, the order, the counts and the scores of ZCTextIndex with the lexicon `plone_lexicon` of Plone 6.1, and reads its index alone.

A plan can hold one vector clause (ADR 0073, section 6), with no extension of its own:

```text
{"k": "e", "i": index | nil, "q": text | nil, "seed": rid | nil,
 "m": "vector" | "hybrid" | "bm25", "n": depth | nil,
 "ps": passages | nil, "c": constant | nil, "st": [staged...] | nil}
```

- `i` is the text index of the passages, the first index of the policy in `zoe.vectors` when nil. `q` is the text of the query, which the server embeds with the provider of the first model of the policy. `seed` is a rid: the query vector is the mean of the vectors of its live text, made unit length. The seed is never a hit, and it can be outside the rows of the plan. The server does not check who sees it: a caller that serves a principal does.
- The mode `vector` has exactly one of `q` and `seed`, and no text clause; `hybrid` has `q` and a text clause; `bm25` has a text clause and neither `q` nor `seed`. `n` is the depth of each list, 1 to 1,000 (100 by default); `ps` the most passages of each rid, 0 to 16 (0 by default); `c` the constant of the fusion, 1 to 1,000 (60 by default). `st` holds the staged texts of a plan with no text clause, as the text clause holds them. A rid with a staged text gets no hit of the vectors and no passage; `pd` counts it when the policy gives its text a passage. An index in `cl` of the text clause gives no hit of the vectors. A clause of another form, and two vector clauses, give the reason `plan`.
- The other clauses run first: their rows are the prefilter of the vectors and the filter of the text clause, so no row that they refuse comes in the reply or takes a rank. A plan with no other clause searches every row, so a caller that serves a principal puts the security clause in the plan.
- With no sort, `r` comes by score, then rid descending, and `sc` holds the cosine times 10^6 (`vector`), the fused score times 10^9 (`hybrid`: the sum of 1 / (c + rank) over the first `n` hits of each list), or the score of the text clause (`bm25`). The scores of `hybrid` and `bm25` depend on the whole text index, texts that the plan refuses included. `a` is at most `n` in the mode `vector` and at most 2 × `n` in the mode `hybrid`. With a sort, the hits are a set in the order of the sort, and the reply has no `sc`.
- The reply also gets `ps`, when the clause asks for passages: for each of the first `rn` rids of `r`, a list of passages `[index, number, start, end, score | nil, text]`, best first, each the slice `start..end` (byte offsets) of the live text of its rid at the snapshot, with its cosine times 10^6, or nil for a passage of the cut of the policy; `pd`, the count of the texts among the rows of the plan that wait for their vectors, in the modes `vector` and `hybrid`; and `vx`, `unavailable` or `lag`, in the place of `pd`, when the mode `hybrid` gives the text side alone because the vector side failed.
- In the modes `vector` and `hybrid`, the vectors of a rid score its passages. A rid whose text has no vector gets the first passages of the cut, and so does each rid when the query got no vector. In the mode `bm25`, the passages of the cut come by the count of the distinct words of the text query that each holds, in lower case, then by number. The cut is that of the policy for the `portal_type` of the row, with no passage for a type whose policy is `null`, or 1,000 characters with an overlap of 200 with no policy. The passages count toward the 16 MiB of a reply: past them, the error is `too_large`.
- The error form gains `lag` (more than 10,000 replaced rids inside the prefilter), `no_vector` (a seed with no live text with vectors) and `unsupported`. In the mode `vector`, a failure of the vector side (no policy, no index, no provider, a provider that fails, is busy or passes the deadline) gives `unavailable`. The deadline of the provider is 5 seconds, or `embed-timeout` when it is shorter, with no retry. An endpoint is busy when `embed-concurrency` other queries of the store are in a call. `packed` and `cleared` give the error form in the mode `hybrid` too. On an encrypted store, a vector clause fails the call with `Unsupported`, and the connection stays open.

### `text`

The extension `text` stages the text deltas of a catalog in the transaction of the connection and reads the text index of the catalog, in `text/<oid>/` of the store directory (ADR 0060). The text indexes start with the catalog mirrors of the store: a store with no registered catalog starts none, and an encrypted store never.

- `text_set`, `text_unindex` and `text_clear` have no reply and stage into the open transaction, as `kv_set` does: an error fails the vote. `catalog` and `before` are 8 bytes; `before` is the snapshot of the transaction, exclusive. `index`, `language` and `text` are str, `rid` an int in the signed 32-bit range: another rid fails the vote with `ValueError`. Two transactions that write one document with different texts fail the vote of the second with `ConflictError`, whose oid is the oid of the catalog.
- `text_query(catalog, tid, clause, filter)` runs on the read pool. `clause` is the text clause without `k`, `filter` nil or the rids as signed 32-bit big-endian ints in one bin. The reply is `{"tid", "r", "sc"}`: every hit in the filter in rid order, and its integer score, each as a bin of signed 32-bit big-endian ints.
- `text_info(catalog, index, tid, rid)` runs on the read pool. `rid` is an int or nil. The reply is `{"tid", "docs", "words", "lang", "text"}`: the documents of the index at the snapshot, the distinct words of the index at its tid, and the language and the live text of `rid` at the snapshot, or nil.
- `text_query` and `text_info` run outside the transaction, also on a read-only connection or store. Each reply can be the error form `{"tid", "e", "why"}`, with the values of `e` of a text clause. A clause or an argument of another form fails the call with `ValueError`, and the connection stays open. A reply holds at most 16 MiB; a larger one is `too_large`.
- On an encrypted store, `text_query`, `text_info` and a `catalog_query` with a text clause fail with `Unsupported`, and the connection stays open.

### `derivations`

The extension `derivations` reads and writes the derivations of the store: values of one record, under a kind and a name (ADR 0064). Each call runs outside the transaction of the connection, also while a transaction is open. Oids and tids are 8 bytes, `kind` is a str of 1 to 255 bytes, `name` and `value` are bin; a name is UTF-8 text of 0 to 255 bytes, and other bytes fail the call with `ValueError`.

- `derivation_put(oid, tid, kind, name, value, keep)` puts `value`, at most 16 MiB, in place of the value of the key; a longer one fails the call with `ValueError`. `keep` is an int of seconds or nil: the put also removes the values of the oid and the kind whose record has a next record more than `keep` seconds old. A record that the store does not hold, or holds as a deletion, fails the call with `ValueError`. The put sends no invalidation and makes no vote fail.
- `derivation_get(oid, tid, kind, name)` gives the value as bin, or nil. A damaged value fails with the class `zoe.storage.CorruptDerivation`, whose text names the oid, the tid, the kind and the name.
- `derivation_list(oid, kind)` gives `[[tid, name, length], ...]`, the values of the oid and the kind of all its records, newest tid first, at most 1,000.
- `derivation_delete(oid, tid, kind, name)` removes a value. `derivation_drop(kind, limit)` removes at most `limit` values of the kind in the whole store and gives their number, an int: call it again until it gives 0.
- The reads run on the read pool. The writes of a storage run one at a time, with those of `outbox`, in the order of arrival (see [the limits](#the-limits-of-a-connection)). A `derivation_drop` reads the whole table of the derivations, also with a small `limit`, and the next writes wait for that time. A read-only connection or store fails the writes with `ReadOnlyError`. A bad argument fails with `TypeError` or `ValueError`, and the connection stays open.

### `outbox`

The extension `outbox` stages messages in a transaction and delivers them at least once after its commit (ADR 0064). A topic and a consumer are UTF-8 text of 1 to 255 bytes, sent as bin; other bytes fail the call with `ValueError`. A message is a bin payload of at most 1 MiB.

- `outbox_put(topic, payload)` has no reply. It stages the message into the open transaction of the connection, as `kv_set` does: the message commits or aborts with the transaction. Without an open transaction it fails with `StorageTransactionError`, and the connection closes; its other errors fail the vote. A transaction stages at most 1,000 messages and at most 1 MiB of payloads in all, on all its topics: the message past either bound fails the vote with `StorageError`. The index of a message is its place among the messages of its transaction, from 0.
- `outbox_subscribe(topic, consumer)` gives the position of the consumer, 8 bytes. A new consumer starts at the last published tid; a live one keeps its position; a dropped one becomes live again at the last published tid.
- `outbox_read(topic, consumer, after, limit)` gives `[[tid, index, payload], ...]`: the messages after `after`, a tid of 8 bytes, or after the position when `after` is nil, in commit order, in whole transactions only: the messages of the first transaction whole, also when they pass `limit`, then the messages of each next transaction while the count stays at or below `limit` and the payloads at or below 1 MiB. `limit` is at most 1,000. It gives only the commits that the server published, and moves no position.
- `outbox_acknowledge(topic, consumer, tid)` moves the position to `tid`, forward only, and gives the position, 8 bytes. A position that the call gave back survives a crash. A `tid` after the last published tid fails with `ValueError`.
- `outbox_unsubscribe(topic, consumer)` removes the consumer, and gives nil.
- The four calls of the consumers run outside the transaction of the connection: the read on the read pool, the writes on a thread of their own. An unknown consumer and a limit below 1 fail with `ValueError`. A consumer that fell behind by more than `outbox-max-age` is dropped: its read and its acknowledgement fail with the class `zoe.storage.ConsumerDropped`, which names the topic and the consumer, until it subscribes again. A damaged message or consumer row fails the call with `StorageSystemError`, never as an absent message. A read-only connection or store fails the writes with `ReadOnlyError`. The connection stays open.

A consumer reads, does its work, then acknowledges the tid of the last message that it handled. After a crash, it reads from its position again, so it gets each message at least once. A read never ends inside the messages of one transaction, so an acknowledgement of the tid of the last message read passes no message. The writes of the consumers of a storage run one at a time, with those of `derivations`, in the order of arrival (see [the limits](#the-limits-of-a-connection)). An acknowledgement that did not run moves no position, so the consumer reads its messages again.

### `marks`

The extension `marks` marks a revision `(oid, tid)` for an owner, so that no pack removes it (ADR 0066, section 7). A pack that would remove a marked revision moves it into the kept revisions, where `loadSerial` and `sendBlob` still give it, and `history` lists it. No other call sees a kept revision. An owner is a str of 1 to 255 bytes of UTF-8.

- `keepRevision(oid, tid, owner, id)` has no reply. It stages a mark of `owner` on the revision of `oid` at `tid` into the open transaction `id`, in the lane of the transaction, as `storea` does. `tid` is 8 bytes, or nil for the record that the transaction stores for `oid`. The mark commits or aborts with the transaction. It takes no lock and never conflicts.
- `releaseRevision(oid, tid, owner, id)` has no reply. It stages the removal of the mark. A removal of a mark that is not there does nothing, and the next pack removes a kept revision that no mark names.
- The errors fail the vote: a revision that the store does not hold, or holds as a deletion, with `POSKeyError`; an owner of a bad length with `ValueError`; an argument of another type with `TypeError`. When a pack removed the revision after the vote, `tpc_finish` fails with `POSKeyError`. A release never fails. A call for a transaction that is not the open one closes the connection, as for `storea`. A read-only connection fails the vote with `ReadOnlyError`, because its `tpc_begin` failed. A fork refuses a mark: the vote fails with `StorageError`.

## The feed

The admin port of `zoe serve` (`--admin-listen`) serves the feed of each storage: a resumable stream of its committed transactions, as JSON lines over plain HTTP/1.1 (ADR 0062). The feed is not part of the ZEO protocol. A consumer needs only an HTTP client and a JSON parser, such as `curl -N` and `jq`. `zoe feed` reads the feed from the command line (see [The zoe command](cli.md#zoe-feed)).

```text
GET /feed?storage=NAME&from=TID HTTP/1.1
```

| Parameter | Value |
| --- | --- |
| `storage` | The storage name, as `register` takes it. It is necessary. |
| `consumer` | The name of a named consumer of the feed, in the place of `from`. The stream starts after the position of the consumer, which `POST /admin/subscribe` creates and `POST /admin/acknowledge` moves (below). |
| `from` | A tid in ZODB form, `0x` and 1 to 16 hexadecimal digits. It is necessary, unless `consumer` is given; both together get 400. The stream starts after it: give the tid of the last message that the consumer handled. `0x00` gives every transaction that the store holds. A tid above the last commit waits for the next commit. |

The query has the form encoding of HTML forms. An unknown or a repeated parameter gets 400. A request has no body.

### The stream

The reply starts with this head:

```text
HTTP/1.1 200 OK
Content-Type: application/x-ndjson
Cache-Control: no-store
Connection: close
Zoe-Last-Tid: 0x03f1a2b3c4d5e6f7
```

- `Zoe-Last-Tid` is the last tid that the server published when the stream started. The replay of the rows of the store ends there. Then each later commit comes after the server published it to the ZEO clients.
- The body is a sequence of lines, each with its `\n`: one message for each transaction, in tid order, each transaction once, or an empty line. The server sends an empty line after 15 seconds without a line. A consumer skips it.
- The body has no length: it ends when the server closes the connection. The server closes it at its stop, when the consumer closes its side or sends a byte, when the store closes, when a read of the store fails, and when a write waits 60 seconds for the consumer.
- A consumer that sees the end of a stream, or no byte for 60 seconds, connects again with the tid of the last message that it handled, or as its named consumer after it acknowledged that tid. The stream moves no position.

### The message

```json
{"tid":"0x03f1a2b3c4d5e6f7","user":"admin","description":"/site/front-page","extension":{"zoe.request_method":"GET"},"objects":[["0x00","persistent.mapping.PersistentMapping"],["0x1f",null]]}
```

| Key | Value |
| --- | --- |
| `tid` | The tid of the transaction, in ZODB form. |
| `user`, `description` | The user name and the description of the transaction, as text. Each byte sequence that is not UTF-8 becomes U+FFFD. |
| `extension` | The JSON of the decoded extension dict, without the key `zoe.read_set`, the read set of a sampled transaction (ADR 0068): `{}` for an empty extension, and `null` for an extension that does not decode or that msgpack cannot carry, such as one with an int of more than 64 bits. `None` and a float that is not finite become `null`, `bytes` a string with the rule of `user`, a tuple or a list an array, a dict an object. |
| `objects` | The pair `[oid, class]` of each record of the transaction that the store holds, in oid order. The class is `module.name`, from the class pickle of the record, never from its state. A deletion has `null`, and a class pickle that names no class or does not decode has `"<unknown>"`. A transaction without a record has `[]`. |

The keys come in this order. A message holds no pickle bytes, and the server does not cut a long message. A transaction at or before the pack watermark shows the records that the pack left. A later version can add a key, and a consumer ignores a key that it does not know.

A consumer that stores the tid of each message in the same transaction as its own effects handles each transaction exactly once, through its own crashes and those of the server. The server sends only the commits that it made durable and published. After a SIGKILL and a restart, a stream from the tid of the consumer replays each commit that the server made durable but did not publish, and no other. A consumer that stores its tid after its effects handles a transaction again after a crash between the two.

### The errors

An error comes before the head of a stream, as one reply with `Content-Type: application/json` and a JSON object: `error`, a stable code, and `message`, a text for a person. Some errors add keys.

| Status | `error` | When | Other keys |
| --- | --- | --- | --- |
| 400 | `bad_request` | a missing or bad `storage`, `from` or `consumer`, `from` and `consumer` together, an unknown or a repeated parameter, a request with a body | |
| 403 | `forbidden` | the request has the header `Origin`, as a request of a web page; or the port listens on a loopback address, and `Host` does not name one | |
| 404 | `unknown_storage` | `storage` names no storage of the server | |
| 405 | `method_not_allowed` | a method other than `GET`; the head has `Allow: GET` | |
| 404 | `unknown_consumer` | `consumer` names no named consumer of the feed of the storage | |
| 410 | `packed` | `from` is before the pack watermark, and a pack removed its row | `first`, the oldest tid that the store holds, or `null`; `watermark`, the pack watermark |
| 410 | `consumer_dropped` | the sweep dropped the named consumer: it fell behind by more than `outbox-max-age` | |
| 503 | `starting` | the stores are not all open | |
| 503 | `standby` | the server is a standby: ask its leader | |
| 503 | `waiting` | the server has a peer, and neither leads nor follows: the message says why | |
| 503 | `stopping` | the stop signal came, or the store closed | |
| 503 | `busy` | `--feed-connections` streams are open; the head has `Retry-After: 1` | |
| 503 | `unavailable` | the read of the store before the head failed | |

`from=0x00`, a `from` at or after the pack watermark, and a `from` before it whose row the store holds start a stream, which gives the rows that the store holds when it reads them. After a 410, the consumer decides: a feed from `0x00` gives each row that the store holds, as a new consumer gets.

## The admin calls

The admin port also takes calls that change the state of the server, by the rule of ADR 0062, section 12. A call is `POST /admin/NAME`, or `GET /admin/NAME` for a call that reads; another method gets 405 with `Allow`. Its parameters go in the query, with the form encoding of HTML forms; a request has no body, and an unknown or a repeated parameter gets 400 `bad_request`. `storage=NAME` names one storage; without it, a drain and a resume act on every storage of the server, in the order of the configuration, and a call of the consumers, `GET /admin/clients` and `GET /admin/locks` get 400. A reply is one JSON object with `Content-Type: application/json`. An error has the form of the errors of the feed: 400 `bad_request`, 403 `forbidden` for a request with the header `Origin` or, on a loopback address, with a `Host` that does not name one, 404 `unknown_storage`, 409 `conflict` for a call that the state of a storage refuses, 503 `starting` before the stores open, 503 `standby` on a standby, 503 `waiting` on a server with a peer that waits, 503 `stopping` from the stop signal on, also for a drain that waits then, and 503 `unavailable` when the store fails the call. The oids and the tids are in ZODB form. A later version can add a key to a reply, and a consumer ignores a key that it does not know. `zoe admin` calls each of them from the command line (see [The zoe command](cli.md#zoe-admin)): `zoe admin clients` calls `GET /admin/clients`, and `zoe admin locks` calls `GET /admin/locks`.

```text
POST /admin/drain?storage=NAME&timeout=SECONDS HTTP/1.1
POST /admin/resume?storage=NAME HTTP/1.1
POST /admin/subscribe?storage=NAME&consumer=NAME&from=TID HTTP/1.1
POST /admin/acknowledge?storage=NAME&consumer=NAME&tid=TID HTTP/1.1
POST /admin/unsubscribe?storage=NAME&consumer=NAME HTTP/1.1
GET /admin/consumers?storage=NAME HTTP/1.1
GET /admin/clients?storage=NAME HTTP/1.1
GET /admin/locks?storage=NAME HTTP/1.1
POST /admin/promote?leader-is-stopped=yes HTTP/1.1
```

| Call | Parameters | Reply |
| --- | --- | --- |
| `POST /admin/drain` | `storage`; `timeout`, the whole seconds that the transactions whose first vote started have to finish, the `--shutdown-timeout` of the server by default | when each storage is quiet, `{"storages": [{"storage", "state": "drained", "connections_closed", "transactions_finished", "transactions_aborted", "last_tid"}, ...]}`. A drain of a drained storage gives its report again. A failed check of the store gives 503 `unavailable`, and the storage stays in the drain: a new drain tries again. |
| `POST /admin/resume` | `storage` | `{"storages": [{"storage", "state": "serving"}, ...]}`. While one of the storages drains, or while the server gives its lead away, 409 `conflict`, and no storage changes. A resume of a storage that serves changes nothing. |
| `POST /admin/subscribe` | `storage`, `consumer`; `from`, a tid in ZODB form, the last published tid by default | `{"consumer", "position"}`. A new named consumer of the feed starts at `from`; a live one keeps its position; a dropped one becomes live again at `from`. A `from` after the last published tid gets 400, and a `from` whose row a pack removed 410 `packed`, with `first` and `watermark`. A read-only storage gets 409 `read_only`. |
| `POST /admin/acknowledge` | `storage`, `consumer`, `tid` | `{"consumer", "position"}`: the position moves to `tid`, never back. A `tid` after the last published tid gets 400, an unknown consumer 404 `unknown_consumer`, a dropped one 410 `consumer_dropped`. |
| `POST /admin/unsubscribe` | `storage`, `consumer` | `{"consumer", "removed"}`: `removed` is false for an unknown consumer. |
| `GET /admin/consumers` | `storage` | `{"consumers": [...]}`: each consumer of the outbox of the storage, the named consumers of the feed with `"topic": ""` and the consumers of each topic, with `topic`, `consumer`, `position`, `state` (`live` or `dropped`), `behind`, the messages or the transactions after its position, up to 10,000, and `oldest`, the tid of the oldest of them, or `null`. The consumers of the topic `zoe.vectors` are the marks of a pass of the vectors, one for each catalog, model and embedding provider, and they go when the pass ends (ADR 0072). `zoe_outbox_behind` shows them too. |
| `GET /admin/clients` | `storage` | `{"clients": [{"connection", "client", "address", "read_only", "connected", "transaction"}, ...]}`: each registered connection of the storage, in the order of its `register`. `connection` is its number in the storage. `client` is the label of its last `set_client_label`, else the address of its peer, as the log lines name it, and `address` the address of the peer or `null`. `connected` is the time of the `register`, in seconds since the Unix epoch. `transaction` is `null`, or the open transaction: `{"state", "since", "age"}`, with `state` `open`, `voting` while its first vote waits for its locks or takes them, or `voted` once it holds them, `since` the time of `tpc_begin` and `age` the seconds since then. |
| `GET /admin/locks` | `storage` | `{"locks": [{"oid", "mode", "connection", "client", "since", "age"}, ...], "truncated", "count"}`: the locks of the voted transactions of the storage, in oid order, then in the order of the connections, at most 10,000 of them. `truncated` is true when the voted transactions hold more locks than `locks` lists, and `count` is the number of their locks; a list that is cut is complete for each oid below the oid of its last lock. `mode` is `exclusive` for an exclusive lock of the core: an oid that the transaction writes, an oid that the split merge (ADR 0049) locks for it, or an intent lock that it adopted; `shared` for an oid that it read current. `connection` and `client` name the holder as `GET /admin/clients` names it. `since` is the time at which the vote passed, after its checks and its merges, and `age` the seconds since then. |
| `POST /admin/promote` | `leader-is-stopped`: `yes`, or `no`, the default | when the server leads and its ports are open, `{"term", "storages": [{"storage", "last_tid"}, ...]}`: the new term, and the last tid of each storage before it. A server that does not take the lead gives 409 with one of the [codes of a promotion](#the-codes-of-a-promotion). It is the one call that a standby and a server that waits take. |

The two reads hold no user, no description and no pickle bytes. They read the table of the clients of the storage, which a vote and a finish change without a lock. `GET /admin/locks` first copies the lock table of the core under its mutex, and lists each lock whose holder is the transaction of a connection in the state `voted`. So it lists every lock of a voted transaction, a lock that the split merge keeps on an oid that it resolves without a record included. The copy delays a vote or a finish by the time of the copy at most, and the reads answer while a vote waits for a lock. A transaction that did not vote holds no lock in the reply, and the intent locks of a connection without an open transaction are not in it. A lock takes about 120 bytes of the reply, and at most about 900 with a label of 200 characters, so a reply stays below 10 MB (ADR 0062, second amendment).

```text
$ curl -s 'http://127.0.0.1:8081/admin/locks?storage=1'
{"count":1,"locks":[{"age":0.41,"client":"worker-2","connection":3,"mode":"exclusive","oid":"0x2a","since":1700000000.5}],"truncated":false}
$ zoe admin locks --admin 127.0.0.1:8081 --storage-name 1
{"count":1,"locks":[{"age":0.43,"client":"worker-2","connection":3,"mode":"exclusive","oid":"0x2a","since":1700000000.5}],"truncated":false}
```

### The codes of a promotion

`POST /admin/promote` makes a server with a peer lead (ADR 0075, section 6). [Run a server](../guide/server.md#change-the-leader) gives the steps for a person. Each refusal has the status 409, and changes nothing, except `failed`.

| `error` | When |
| --- | --- |
| `no_peer` | the server has no `--peer`, so it leads always |
| `election` | the server has `--election`: the Lease decides, and no person |
| `leads` | the server leads already |
| `not_whole` | the copy or the catch-up of a store did not end |
| `not_in_sync` | the leader answers, and a storage does not follow it: the message says why |
| `leader_stays` | the leader keeps the lead: a storage of it is in maintenance mode, it acknowledges alone, its transactions did not end in its `--shutdown-timeout`, or a pack of it runs or stopped before its end |
| `not_packed` | the leader answers, and a storage of the server did not end the last pack of its leader, or the leader itself did not end it. The message gives the tid of the pack. A call with `leader-is-stopped` never gets this code |
| `leader_answers` | the call says `leader-is-stopped`, and the leader answers; or the peer changes its role now |
| `no_answer` | the leader does not answer. The message gives the time of the last contact and the last tid of each storage. With `leader-is-stopped=yes`, the server leads |
| `behind` | the peer answers and does not lead, and its store ends later or has a higher term: promote the peer |
| `identity` | the peer has another store in a storage |
| `busy` | a store opens or closes now: call again |
| `failed` | a store did not open, or did not take the new term. The message gives the error. Some stores can have the new term: the next promotion starts a term above it in all |
| `stopping` | the server stops |

During a drain and after it, the storage refuses `register` and each new transaction with `StorageError`. A stock client tries to register again later, as while a server is down. [Run a server](../guide/server.md#maintenance-mode) gives the steps of a drain.

A named consumer of the feed keeps the transaction rows after its position from a pack, and the sweep of the server drops it when it falls behind by more than `outbox-max-age`, with a WARN line in the log. `POST /admin/acknowledge` and `POST /admin/unsubscribe` write the store, as `POST /admin/subscribe` does, so a read-only storage refuses them too with 409 `read_only`.

## The replication port

`--replication-listen HOST:PORT` opens the replication port of `zoe serve` (ADR 0075). A reader gets a whole copy of one storage there, then each new commit. `zoe backup --server` reads the copy, or the transactions after its last dump. A standby, a server with `--peer`, reads the copy and then each commit. A server with `--peer` opens its port at its start, in each role. While it does not lead, it refuses each reader and tells the state of its store. The port takes the TLS options of the ZEO port. It is no ZEO port: it sends nothing before the first message of the reader.

A frame is a 4-byte big-endian length and a payload, as on the ZEO port, and a payload is one msgpack value. An oid and a tid are 8 bytes, big-endian. Bytes are bin, and a name is str.

### The messages

The reader sends an array: the kind, then the values.

| Message of the reader | Values |
| --- | --- |
| `hello`, the first message | a map: `version`, the version of the stream, 1; `format`, the format name of the build; `storage`, the storage name; `identity`, the 16 bytes of the identity of its store, or nil, as from a standby with an empty store; `term`, its term, an integer; `last`, the last tid that it holds, or 0; `standby`, true for a standby and false for a backup; `asks`, true for a server that wants the state of the store and no stream. Without the key, it is false |
| `confirm` | the number of the last message that the reader made durable. A standby sends the first one when its store holds the whole state. It confirms each commit up to that message: the leader of a pair then publishes them. It confirms a `beat` too, when each message before it is durable: so an idle leader knows that its standby follows. A number that the server did not send closes the connection. The server ignores the `confirm` of another reader |
| `lead` | none. A standby in sync asks for the lead. The server answers with `yours` or `stays`. From another reader, it closes the connection |

Each message of the server is the array `[number, [kind, values...]]`. The numbers start at 1 and go up by one.

| Message of the server | Values |
| --- | --- |
| `welcome`, the first message | a map: `version`; `identity`; `terms`, an array of `[term, last tid before it]`; `last`, the last tid of the store that the standby confirmed, or the last tid of a server without a peer; `watermark`, its pack watermark; `encrypted`, a boolean; `standby`, the row `standby` of the store: nil, `copying` or `complete`; `solo`, the row `solo`: nil or a tid; `follows`, what comes next (below). A refusal gives the state of the store too, when the server read it: `identity` is nil when it did not, or when the server has no store |
| `blob` | the oid, the tid, the offset, the bytes: a part of a blob. The parts come in order, before the record of the blob. An empty blob has no part |
| `transaction` | the tid; `[user, description, extension]`, or nil in a later part; the items; true in the last part. A large transaction has several parts, one after the other |
| `sequence` | the name, and the end: each value that the store gave is below it |
| `rows` | what the rows belong to; a namespace or nil; a boolean; the tid that the rows are as of; the items. With true, the rows replace each row of that kind, or of that namespace. With false, they add to it |
| `packed` | the tid of a pack that ended, and true when it collected garbage. It comes after each commit that ended before the pack did. A standby then packs its own store in the same way |
| `beat` | the last published tid, once a second, also while the server waits. A standby also gets one after each publication |
| `yours` | a tid. The answer to `lead`: the store of the server is a standby now, and ends at the tid. The reader can lead when it has `yours` for each storage and its store ends at that tid |
| `stays` | a text for a person. The answer to `lead`: the server keeps the lead |

`follows` is one of these arrays:

| `follows` | What comes next |
| --- | --- |
| `["follow"]` | the transactions after `last` of the reader |
| `["cut", tid]` | nothing: the server closes the connection. The reader led before, and holds transactions after the tid that the server does not have. It removes them, and connects again |
| `["copy"]` | the whole store: the server does not hold the transaction `last` of the reader, or a pack ran after it |
| `["refused", code, text]` | nothing: the server closes the connection. The text is for a person |

| Code | When |
| --- | --- |
| `version` | the version of the reader is older than the one of the server. A reader reads its own version and the one before it, so the reader upgrades first |
| `format` | the reader has another format name |
| `unknown_storage` | the server has no such storage |
| `busy` | 4 streams of the storage are open, or the server opens or closes the store now |
| `tls` | the store is encrypted, and the connection has no TLS |
| `identity` | the reader has the identity of another store |
| `fork` | the store is a fork |
| `read_only` | the reader says `standby` or `asks`, and its client certificate is of `--tls-read-only-client-ca`. A backup may have that certificate, and its term counts for nothing |
| `term` | the reader says `standby`, and has a higher term: this server was replaced, and stops to lead |
| `standby` | the server follows its peer |
| `waiting` | the server asks its peer, or waits for a promotion |
| `stopping` | the server changes its role: it takes the lead, gives it away, or stops |
| `leads` | the server leads, and the reader only asked (`asks`) |

A reader ignores a key of `hello` and of `welcome` that it does not know. The keys `asks`, `standby` of `welcome` and `solo` are optional.

A server that does not lead holds the `hello` of a standby for 5 seconds at most while it waits for its own role: the `hello` can be the answer that it waits for. A question (`asks`) of the same peer drops that answer, because a server asks before it takes the lead. A `hello` with a higher term for the same store tells a leader that it was replaced.

### The items

An item is an array: its kind, then its values. A blob record is `[hash, size]`, with the BLAKE3 hash.

| Item | Values |
| --- | --- |
| `record` | the oid; the pickle, or nil for a deletion; the blob record, or nil |
| `text` | the oid of the catalog; the index; the rid, or nil for a clear delta; `[language, text]`, or nil for an unindex |
| `ephemeral` | the namespace, the key, the time when the row expires in milliseconds since the Unix epoch, the value |
| `durable` | the namespace, the key, the payload. The empty key is the generation row |
| `removed` | `ephemeral` or `durable`, the namespace, the key |
| `message` | the topic, the tid, the index in its transaction, the payload |
| `consumer` | the topic, the name, the position, `live` or `dropped` |
| `mark` | the oid, the tid, the owner, the tid of the commit that set it |
| `unmark` | the oid, the tid, the owner |
| `kept` | the oid, the tid, the tid of the pack, the pickle, the blob record or nil |
| `vectors` | the oid of the catalog, the index, the rid, the tid, the model, the payloads in the order of their numbers |
| `derivation` | the oid, the tid, the kind, the name, the value |
| `watermark` | the pack watermark |

The first value of `rows` is `ephemeral`, `durable`, `outbox`, `consumers`, `marks`, `kept`, `vectors`, `derivations` or `watermark`.

The rows `consumers` come in one message, and replace the consumers of the reader. Their tid is the last published tid, or the last tid of the reader when that one is before it. Each consumer that subscribed with a position before their tid is in them. So a standby removes a message at or before that tid when each live consumer of its topic passed it, or when the topic has none. The server sends the rows after each change of a consumer, and after it removed messages itself.

### The three parts of a stream

1. **The transactions**, in tid order, each with its records and its text deltas. The vectors and the derivations of a transaction follow it, as `rows`.
2. **The state** that has no history: the sequences, the namespaces, the outbox, the consumers, the marks, the kept revisions and the pack watermark. It is as of one tid, the last tid of the transactions before it. The rows `watermark` end it.
3. **The live part**: each commit after its sync, with every write of it, and each new end of a sequence. On the leader of a pair, only a reader that says `standby` gets a commit then. Another reader gets it after the standby confirmed it. When the reader is slower than the write-ahead log, or a store writes a commit past the log, the stream goes back to the first two parts. The state then holds only what those commits wrote, or everything. To a standby, the server first sends the rows `watermark` without an item: the transactions that follow are not whole before the end of that state, so the standby confirms none of them until then. A vector or a derivation written for an older transaction meanwhile can stay out: its writer makes it again.

A backup closes the connection at the end of the state.

On the leader of a pair, a `hello` of the standby confirms each transaction up to its `last`, when `["follow"]` answers it. The standby is in sync once it confirmed the end of the state and each commit that a client saw. Whoever says `standby` can confirm, except with a read-only client certificate. So give the port TLS and a client CA: a wrong confirmation makes the leader acknowledge a commit that no other server holds.

### The limits of a stream

| What | Limit | Past the limit |
| --- | --- | --- |
| the streams of one storage | 4 | `busy` |
| a message of the reader | 64 KiB | The connection closes. |
| the time to the `hello` | the bounds of [a new connection](#the-end-of-a-connection) | The connection closes. |
| a write of 64 KiB that waits for the reader | 60 seconds | The connection closes. |
| the items of one message | about 1 MiB, and one item when it is larger | Another message follows. |
| the consumers of a storage | about 16,000, because they come in one message | The reader closes the connection. |

- **No commit waits for a reader**, but for the standby of a leader: the reply of a commit waits for its confirmation, for `--replication-timeout` at most (see [A leader and its standby](../guide/server.md#a-leader-and-its-standby)). No thread and no lock waits with it. The streams have threads of their own, 4 for each storage, and hold none while they wait for a reader. A stream holds in memory about 1 MiB of parts and their message, or one transaction when it is larger.
- **A pack** of the storage waits for the end of each copy, until the stream is live. A reader that a pack left behind gets the end of the connection, connects again, and gets `copy`.
- **During the state**, the database file grows with each commit, because the state comes from one snapshot. A slow reader makes that time long.
- Any other bytes than a `confirm` or a `lead` after the `hello` end the connection. No other connection ends.
- [A host that dies](#a-host-that-dies) ends the connection of its reader within the same bounds as on the ZEO port.
