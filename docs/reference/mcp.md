# MCP tools

`zoe mcp --path STORE` serves the read-only ops tools and prompts of one store to an agent, over MCP on stdin and stdout (see [The zoe command](cli.md#zoe-mcp)). `zoe mcp --server ADDRESS --storage NAME` serves them on a storage of a running server: a `zoe serve`, or a ZEO 6 server with msgpack. `zoe serve --mcp-listen HOST:PORT` serves them inside the server, over MCP with streamable HTTP, for each storage that it serves (see [Inside zoe serve](#inside-zoe-serve)). The server is named `zoe`. ADR 0028 records the command.

- Every tool is read-only. No tool writes to the store, and the server offers no pack and no backup.
- With `--path`, the command opens the store read-only and holds its lock while it runs. It repairs a store that a writer left open, and writes one line to stderr that holds `repaired the store`.
- With `--server`, the connection registers read-only and sends no call that writes. A tool gives the same JSON as on a folder of the same store, at the same tid. `verify` reads the files of a store, so it is a tool error there. A lost connection is a tool error, and the next call connects again.
- Oids and tids are strings in ZODB form, such as `0x00` or `0x03f0b0c0d0e0f000`.
- A path starts at `root["Application"]`, such as `/plone/folder/doc`.
- Each tool gives its JSON as the structured content of the result, and as text.
- Each list of a result has a limit, and the result gives the full count next to it. No result holds pickle bytes. Only `object_get` and `diff` give a decoded state.
- An error of a tool is a result with `isError` and a message, and the session goes on.
- With `zoe serve --mcp-listen` on a server with several storages, each tool and each prompt also takes the argument `storage`, which is necessary.

## Tools

| Tool | Arguments | Result |
| --- | --- | --- |
| `object_get` | `oid` or `path`; `as_of`, a tid, optional | One object as decoded JSON: its class, oid, serial, size, state and outbound references, and the refusal of the decoder when the record does not decode. With `as_of`, the object as it was after the transaction of that tid. |
| `history` | `oid` | The revisions of the object, newest first, at most 4,096: the tid, the user and the description of each transaction, and the size of the record. A deletion has size 0. The revisions that a pack kept for a mark are in the list, with an empty user and description when the pack removed their transaction; `object_get` with `as_of` and `diff` read them (ADR 0069, section 6). |
| `diff` | `oid`, `tid_a`, `tid_b` | The changes of the decoded state between the state after `tid_a` and the state after `tid_b`: for each change, a JSON pointer into the state, the value before and the value after. |
| `references` | `oid` | The strong outbound persistent references of the object as of the last transaction, as ZODB's `referencesf` gives them: for each one, the oid that it leads to and a JSON pointer into the state. |
| `space` | `largest`, optional: 20 by default, at most 1000 | The measure of the store as of its last transaction: for each class the current records and their bytes, the blob files, the largest current records, and the bytes that each of the newest 100 transactions wrote. The call reads every current record; against a server, over the connection. |
| `verify` | none | The check of `zoe verify`: the keys of `zoe verify --format json` (`checksums`, `blobs`, `references`, `pickles`, `classes`, `unknown_classes`), with oids and tids in ZODB form, and `findings`, `totals` and `walked`. Each list holds at most 100 findings. The call reads the whole store. Through `zoe mcp --server`, it is a tool error: run `zoe verify --path` on the store folder. Inside `zoe serve`, it reads the open store while the clients commit, so its walk does not read one snapshot: a commit or a pack during the walk can give a false finding, a reference that dangles or an object count that differs (it counts in `findings`). Call it again before you act on such a finding, or run `zoe verify --path` on the stopped store. |
| `explain_conflict` | `tid` | The transaction of `tid`: its user and description, and each object that it wrote, at most 100, with its class and size. For each object, `before` and `after` are the revisions just before and just after the transaction. The store keeps no record of conflicts: this is the history only. |

## Prompts

Each prompt gives one user message: a request, and the JSON of its tools in a fenced block.

| Prompt | Arguments | What it carries |
| --- | --- | --- |
| `explain_transaction` | `tid` | the result of `explain_conflict` for `tid` |
| `why_conflict` | `oid` | the class and the newest 32 revisions of the object |
| `summarise_changes` | `since`, a tid | at most 50 transactions after `since`, oldest first, each with the count of its records by class and at most 16 of its objects |

A bad argument of a prompt is the JSON-RPC error -32602. An error of the store is -32603.

## The tail resource

The resource `zoe://tail/NAME` gives the newest 100 messages of the feed of the storage `NAME`, oldest first, up to the last commit that the server published. Each message is one JSON line, byte for byte as `GET /feed` of the admin port writes it (ADR 0062), and the MIME type is `application/x-ndjson`. `resources/list` gives one resource for each storage.

A client that subscribes to the resource gets `notifications/resources/updated` after a commit, at most one per second. It then reads the resource again.

- Inside `zoe serve` (`--mcp-listen`), the resource reads the open store.
- `zoe mcp --server ADDRESS --admin HOST:PORT` gives the resource of the storage of `--storage` over stdio. It follows `GET /feed` on the admin port of the server, so the server must be a `zoe serve` with `--admin-listen`. A read before the first fill of the tail waits for it, at most 20 seconds. When the feed stops, the command connects again, as `zoe feed` does.
- `zoe mcp --path` and `zoe mcp --server` without `--admin` have no tail, and offer no resource.

## Inside zoe serve

`zoe serve --mcp-listen HOST:PORT` serves the tools, the prompts and the tail resource over MCP with streamable HTTP, at the path `/mcp`. Another path gets 404. The command writes the line `mcp <address>` to stdout, after the line `admin`, so a port of 0 gives a free port.

- The tools read the stores that the server holds open. They take no lock of the store and no mutex of the invalidations, so no commit waits for a lock that a tool holds. They run on the threads that the ZEO port also takes for its transactions and its reads. At most 4 tools, prompts and reads of the tail run at once, for all the sessions together, and a call past them waits for its turn without a thread, so the tools never fill the threads that the commits need. Their reads still share the disk and the processor with the ZEO clients.
- With one storage, the tools and the prompts take the arguments of `zoe mcp`. With several, each takes the argument `storage` too. A tool call without it, or with a name that the server does not serve, is a tool error. A prompt without it is the JSON-RPC error -32602.
- The listener speaks TLS with `--tls-cert` and `--tls-key`, and checks the client certificates as the ZEO port does. A certificate of `--tls-read-only-client-ca` gets the same tools: every tool is read-only.
- An address that is not loopback needs `--tls-cert` and `--tls-client-ca`, because the tools give decoded object state. Without them, `zoe serve` exits with 2 and creates no store.
- On a loopback address, the listener takes only a `Host` header of a loopback name (`localhost`, `127.0.0.1`, `::1`).
- At most 64 sessions run at once. An `initialize` past them fails. A session with no request and no message for 5 minutes ends, and its client opens a new one. A subscription to the tail pings its client every 75 seconds, and ends when the client does not answer within 75 seconds, so the session of a client that went away ends too.
- At most 256 connections are open at once. A client past them waits until a connection closes. A client of MCP 2026-07-28 or later sends its requests without a session, so it takes a connection but no session.
- A stop ends the sessions. A call that did not start fails. The stop waits for the calls that run until the end of `--shutdown-timeout`, and the server logs a warning when one still runs then: the store that it reads does not close cleanly.
- The metrics `zoe_mcp_sessions` and `zoe_mcp_calls_total{storage, tool}` count the sessions and the calls (see [Metrics](metrics.md)).

## The user and the description of a transaction

`history`, `explain_conflict` and the prompts give the user and the description of each transaction as text, with the same rule as Loupe:

- The text holds at most 4 KiB (4,096 bytes) of the record.
- A longer text is cut before a character, never inside a UTF-8 character, and ends with `…`.
- Bytes that are not UTF-8 become U+FFFD.
