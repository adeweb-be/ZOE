# MCP tools

`zoe mcp --path STORE` serves the read-only ops tools and prompts of one store to an agent, over MCP on stdin and stdout (see [The zoe command](cli.md#zoe-mcp)). `zoe mcp --server ADDRESS --storage NAME` serves them on a storage of a running server: a `zoe serve`, or a ZEO 6 server with msgpack. `zoe serve --mcp-listen HOST:PORT` serves them inside the server, over MCP with streamable HTTP, for each storage that it serves (see [Inside zoe serve](#inside-zoe-serve)). The server is named `zoe`. ADR 0028 records the command. `zoe mcp --server` and `zoe serve --mcp-listen` also serve the [content tools](#the-content-tools) of the catalog of each storage, as a [principal](#the-principal) (ADR 0074). `zoe serve --mcp-listen` with a principal also serves the [answer cache](#the-answer-cache).

- No tool writes to the store, and the server offers no pack and no backup. `answer_store` writes only the memory of `zoe serve`.
- With `--path`, the command opens the store read-only and holds its lock while it runs. It repairs a store that a writer left open, and writes one line to stderr that holds `repaired the store`.
- With `--server`, the connection registers read-only and sends no call that writes. A tool gives the same JSON as on a folder of the same store, at the same tid. `verify` reads the files of a store, so it is a tool error there. A lost connection is a tool error, and the next call connects again.
- Oids and tids are strings in ZODB form, such as `0x00` or `0x03f0b0c0d0e0f000`.
- A path starts at `root["Application"]`, such as `/plone/folder/doc`.
- Each tool gives its JSON as the structured content of the result, and as text.
- The growth of `space`, the findings of `verify` and the objects of `explain_conflict` have a limit, and the result gives the full count next to them. `history` gives the newest 4,096 revisions, and `more` tells if the object has older ones. No result holds pickle bytes. Only `object_get` and `diff` give a decoded state.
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

## The principal

A principal is a set of tokens of `allowedRolesAndUsers`, as `_listAllowedRolesAndUsers` of CMFPlone gives them for one user: `user:ID`, the global roles, `user:GROUP` for each group, `Anonymous`. The operator writes them: the server reads no user and no group of a site. Two flags go with them: the principal sees inactive content (`--principal-inactive`), and it reads older tids (`--principal-history`). Anonymous is `Anonymous` with neither flag.

- A session with a principal (`zoe mcp --principal`, `zoe serve --mcp-principal`) gets only the content tools, and inside `zoe serve` the tools of the answer cache. A call of an ops tool gets the JSON-RPC error -32602 of an unknown tool. The session announces no prompt and no resource, and `prompts/list` and the resources are the JSON-RPC error -32601.
- A session without a principal is the ops role: the ops tools, the prompts and the tail, and the content tools as Anonymous. It lists the content tools only when a storage of the session has a registered catalog at `initialize`. The list stays as it was at `initialize`.
- `zoe mcp --path` and a ZEO server give no content tool.

## The content tools

The content tools read the catalog of a store as the principal of the session. Each plan starts with the clauses of the principal: its tokens on `allowedRolesAndUsers`, and `effectiveRange` at the time of the call unless it sees inactive content. The mirror runs them before the filters and the ranking, so a hidden row takes no part in the ranking. A row that waits in the indexing queue takes no part in it either, and `count` and `pending` leave it out. No result holds a score, or a path, a title, a column, a passage, a child, a count or a citation of a row that the principal does not see at the tid of the call, no longer sees at the last published tid, or whose path is at or below an operation of the indexing queue of the catalog. A path whose row the principal does not see gives the same error as a path with no row: `no document at PATH`. The rights are those that the catalog holds. An edit in Loupe does not change the catalog: after an edit that takes a right away, the content tools give the row to the old principals until Plone reindexes the object (see [Loupe](../guide/loupe.md)).

| Tool | Arguments | Result |
| --- | --- | --- |
| `search` | `query`, 1 to 4,096 bytes; `mode`, `bm25`, `vector` or `hybrid`; `filters`; `as_of`; `k`, 1 to 50, 10 by default | `tid`, `mode`, `count`, `pending` in the modes `vector` and `hybrid`, `degraded` when the vector side of `hybrid` did not answer, and `results`: for each, `path`, `title`, `portal_type`, `modified` and `citation`. The default mode is `hybrid` on a catalog with a policy of vectors, else `bm25`. |
| `get_document` | `path`; `as_of` | `tid`, `path`, the columns `title`, `description`, `portal_type`, `review_state`, `modified`, `effective`, `subject`, `language` and `uid` (null for a column that the catalog does not have), `passages`, the first 32 passages of the live text, each with `start`, `end` and `passage`, `truncated` when there are more, and `citation`. It never gives the decoded state of the object. |
| `list_children` | `path`; `as_of`; `start`, 0 or more; `k`, 1 to 100, 50 by default | `tid`, `count`, and `children`: for each, `path`, `title`, `portal_type`, `review_state` and `modified`, in the order of the folder when the folder is a row that the principal sees and has the order of plone.folder, else by path. |
| `similar` | `path`; `k`, 1 to 50, 10 by default; `filters`; `as_of` | The result of `search` in the mode `vector`, near the text of the row at `path`, without that row. It needs a policy of vectors. |

- `filters` is an object with the keys `portal_type`, `review_state`, `Subject` and `Language`, each a string or a list of strings, any of them, and `path`, a path of the catalog and its subtree. Another key is a tool error. A catalog without the index of a filter gives a tool error that names the filter.
- `as_of` is a tid at or before the last published tid, which is the default. A tid before it needs the history flag of the principal. The rows of such a call then pass a check at the last published tid: a row stays only when the principal still sees it there with the same UID, path and rid. The result then has `count` null and no `pending`.
- A citation holds `path`, `uid`, `oid`, `serial`, `tid`, `catalog`, `index`, `rid`, `start`, `end` and `passage`. `start` and `end` are byte offsets in the live text of the row at the tid of the call. A passage is a passage of the cut of the policy of vectors of the catalog, 1,000 characters with an overlap of 200 without a policy.
- A store with several catalogs takes the argument `site`, the path of the site, in each content tool. A store with one catalog takes none.
- The tool error `the indexing queue is behind` has two causes: the indexing queue of the catalog and its failed operations hold more than 10,000 keys together, or a commit after the last published tid changed them at each of the five reads of the call. `search` and `similar` have two more: more than 10,000 rows that the principal and the filters select are at or below the operations of the queue, or one of these rows has no UID.
- Inside `zoe serve`, the content tools answer their plans on the mirrors of the store, within `--catalog-wait`. Through `zoe mcp --server`, they read the catalog through a second connection that declares `catalog_query`, `text` and `kv`.

## The answer cache

Inside `zoe serve`, a listener with `--mcp-principal` has one answer cache for each storage, in memory: an agent stores an answer with its citations, and a later lookup of a near question gets it back while each citation still holds. `--mcp-answers-memory` bounds each cache, 64 MiB by default, and `0` turns the caches and their tools off. The ops role and `zoe mcp --server` have no cache, and a call of a tool of the cache there gets the JSON-RPC error -32602 of an unknown tool. A restart empties the caches: nothing goes to the store, to disk or to a backup.

| Tool | Arguments | Result |
| --- | --- | --- |
| `answer_lookup` | `question`, 1 to 4,096 bytes | On a hit: `hit` true, `answer`, `question` (the stored question), `similarity`, `stored_at` (the tid of the store), `tid` (the last published tid) and `citations`, each checked at `tid`. Any other outcome: `{"hit": false}`. |
| `answer_store` | `question`, 1 to 4,096 bytes; `answer`, at most 64 KiB; `citations`, 1 to 32 citations of `search` or `get_document` | `{"stored": true, "tid": TID}`, or `{"stored": false}` when an entry of a near question still holds, or its checks cannot run: the cache keeps that entry. |

- A question with no word is a tool error.
- An entry holds the principal, the catalog, the first model of the policy of vectors of the catalog, the embedding of the question by the query provider of that model, the question, the answer, the tid of the store and the citations with their passage texts. An entry holds at most 256 KiB: a larger one is a tool error. Past the bound, the entries used least recently go.
- A lookup takes the nearest entry of the same principal, catalog and model whose cosine with the question is 0.91 or more. Without a provider of the model, a lookup needs the same words of the question: in lower case, in their order, repeats kept. A provider that does not answer gives a miss to a lookup and a tool error to a store. With `--embed-remote`, each question goes to that provider.
- A lookup then checks the entry at the last published tid: the principal still sees each cited row with its UID, path and rid; each cited object has the cited serial; each cited passage is the same slice of the live text. A check that fails removes the entry and gives a miss. A check that cannot run, or a cited path at or below an operation of the indexing queue, gives a miss and keeps the entry. The reply does not tell which check failed.
- A store checks each citation at the last published tid: the catalog of the session, an index of the policy, no operation of the indexing queue at or above its path, the row as the principal sees it, then the oid at the path, the serial, and `start` and `end` of one passage of the cut. The entry keeps the passage text that the server reads, not the one of the agent. Each refusal is the same tool error, `citation N does not hold at TID`, whatever its cause.
- A follower reads the objects that each commit wrote, and drops the entries that cite one of them, and the entries of a catalog whose first model changed. It keeps dead entries out of the bound. The checks of a lookup give the rule, so a lag of the follower never gives an answer whose citations changed.
- The server checks the citations of an answer, not its text. Every agent of the listener runs as the one principal and shares its cache. When the agents are not trusted alike, turn the cache off with `--mcp-answers-memory 0`.
- With several catalogs, both tools take the argument `site`, as the content tools do.

## Prompts

Each prompt gives one user message: a request, and the JSON of its tools in a fenced block.

| Prompt | Arguments | What it carries |
| --- | --- | --- |
| `explain_transaction` | `tid` | the result of `explain_conflict` for `tid` |
| `why_conflict` | `oid` | the class, the newest 32 revisions of the object, and their number, up to 4,096: `more` tells if the object has older ones |
| `summarise_changes` | `since`, a tid | at most 50 transactions after `since`, oldest first, each with the count of its records by class and at most 16 of its objects |

A bad argument of a prompt is the JSON-RPC error -32602. An error of the store is -32603.

## The tail resource

The resource `zoe://tail/NAME` gives the newest 100 messages of the feed of the storage `NAME`, oldest first, up to the last commit that the server published. Each message is one JSON line, byte for byte as `GET /feed` of the admin port writes it (ADR 0062), and the MIME type is `application/x-ndjson`. `resources/list` gives one resource for each storage.

A client that subscribes to the resource gets `notifications/resources/updated` after a commit, at most one per second. It then reads the resource again.

- Inside `zoe serve` (`--mcp-listen`), the resource reads the open store.
- `zoe mcp --server ADDRESS --admin HOST:PORT` gives the resource of the storage of `--storage` over stdio. It follows `GET /feed` on the admin port of the server, so the server must be a `zoe serve` with `--admin-listen`. A read before the first fill of the tail waits for it, at most 20 seconds. When the feed stops, the command connects again, as `zoe feed` does.
- `zoe mcp --path` and `zoe mcp --server` without `--admin` have no tail, and offer no resource.

## Inside zoe serve

`zoe serve --mcp-listen HOST:PORT` serves the tools, the prompts and the tail resource over MCP with streamable HTTP, at the path `/mcp`. Another path gets 404. The command writes the line `mcp <address>` to stdout, after the line `admin`, so a port of 0 gives a free port. The port binds before the stores open: a port that does not bind fails the start, and the server creates no store.

- The tools read the stores that the server holds open. They take no lock of the store, and the mutex of the invalidations only to read the last published tid. They run on the threads that the ZEO port also takes for its transactions and its reads. At most 4 tools, prompts and reads of the tail run at once, for all the sessions together, and a call past them waits for its turn without a thread, so the tools never fill the threads that the commits need. Their reads still share the disk and the processor with the ZEO clients.
- With one storage, the tools and the prompts take the arguments of `zoe mcp`. With several, each takes the argument `storage` too. A tool call without it, or with a name that the server does not serve, is a tool error. A prompt without it is the JSON-RPC error -32602.
- The listener speaks TLS with `--tls-cert` and `--tls-key`, and checks the client certificates as the ZEO port does. A certificate of `--tls-read-only-client-ca` gets the same tools: no tool writes the store.
- An address that is not loopback needs `--tls-cert` and `--tls-client-ca`, because the tools give decoded object state. Without them, `zoe serve` exits with 2 and creates no store.
- On a loopback address, the listener takes only a `Host` header of a loopback name (`localhost`, `127.0.0.1`, `::1`), against DNS rebinding. On another address, the client certificate guards the listener, and it takes any `Host` header.
- At most 64 sessions run at once. An `initialize` past them fails. A session with no request and no message for 5 minutes ends, and its client opens a new one. A subscription to the tail pings its client every 75 seconds, and ends when the client does not answer within 75 seconds, so the session of a client that went away ends too.
- At most 256 connections are open at once. A client past them waits until a connection closes. A client of MCP 2026-07-28 or later sends its requests without a session, so it takes a connection but no session.
- A stop ends the sessions. A call that did not start fails. The stop waits for the calls that run until the end of `--shutdown-timeout`, and the server logs a warning when one still runs then: the store that it reads does not close cleanly.
- With `--mcp-principal`, each session runs as that principal and gets only the content tools and the tools of the [answer cache](#the-answer-cache). The principal holds for every session of the listener.
- The metrics `zoe_mcp_sessions`, `zoe_mcp_calls_total{storage, tool}` and `zoe_mcp_denied_total{storage, reason}` count the sessions, the calls and the refusals. `zoe_mcp_answers_total{storage, outcome}`, `zoe_mcp_answers_dropped_total`, `zoe_mcp_answers_entries` and `zoe_mcp_answers_bytes` count the answer cache (see [Metrics](metrics.md)).

## The user and the description of a transaction

`history`, `explain_conflict` and the prompts give the user and the description of each transaction as text, with the same rule as Loupe:

- The text holds at most 4 KiB (4,096 bytes) of the record.
- A longer text is cut before a character, never inside a UTF-8 character, and ends with `…`.
- Bytes that are not UTF-8 become U+FFFD.
