# zoe-mcp

The MCP server of ZOE, on the `rmcp` SDK: the ops tools, the prompts and the tail resource; the content tools, which read a catalog as a principal; and the answer cache of `zoe serve`. `zoe mcp` runs it over stdio, `zoe serve --mcp-listen` over HTTP. Specification: "AI-native: MCP server and retrieval". ADR 0074 gives the design of the content tools and of the cache, ADR 0028 the command. This file holds the rules that you can break without seeing them in the code. Most of them keep content from a caller that may not see it. The behaviour is in the module docs and the doc comments, and for the users in `docs/reference/mcp.md`.

## Layout

In `crates/zoe-mcp/src/`:

- `lib.rs`: the entry points over stdio, `OpenStorage`, and the traits `Tail` and `Observer`.
- `principal.rs`: `Principal`.
- `service.rs`: `Service`, the handler of one session, and `Shared`, what the sessions share.
- `content.rs`: the content tools, their plans, and the trait `Catalogs`.
- `answers.rs`: the answer cache, its two tools and its follower.
- `target.rs`: `Target`, where the tools read, and `Link`, the connection of the content tools to a server.
- `http.rs`: `Http`, MCP over streamable HTTP for the listener of `zoe serve`.
- `gate.rs`: `Gate`, the bound of the blocking work.
- `ops.rs`: the ops tools. `txn.rs`: the transactions that they and the prompts give. `prompts.rs`: the prompts.
- `testing.rs`: the double of `Catalogs` of the unit tests.

## No tool writes the store

- A tool, a prompt or a resource only reads. Never call `Editor` or `Folder::into_writer`. `answer_store` writes only the memory of the process. A read-only client certificate gets every tool.
- Each connection to a server registers read-only, whatever `Settings::read_only` says. `target.rs` connects only through `Server` and `Connection` of `zoe-loupe`.

## The role of a session

- A session without a principal is the ops role, which reads every object. So `None` is the widest role. Never turn a principal that does not parse into `None`.
- One principal holds for every session of an `Http` or of a `zoe mcp` process.
- A session with a principal gets the content tools and the tools of the cache, and nothing else. The ops tools decode any object. The prompts and the tail show the users and the oids of each transaction.
- The list of the tools is no guard, because a client can call a name that it does not hold. `Service::call_tool` refuses each other name in a session with a principal. So a name in `is_content_tool` or `is_answer_tool` is open to every principal.
- Each handler of a prompt, a resource or a subscription checks `Service::principal` first. A new handler does so too.
- A refusal gives the error of an unknown tool or of an unknown method. Count each refused call of a tool, prompt, read and subscription with `Observer::denied`. A refused list counts nothing.
- The ops role runs the content tools as `Principal::anonymous`, with no flag.
- `Http` checks no address and no certificate. Its caller does: `check` in `crates/zoe-server/src/serve/mcp.rs`. `HttpSettings::any_host` turns off the guard against DNS rebinding. Set it only where a client CA guards the listener.

## The content tools

- `Call` and `Ask` are the only guard of the rights. `Catalogs`, `Target` and the server behind `zoe mcp --server` know no principal: they give any row, text and object.
- Each plan starts with `principal_clauses`, before the filters, the text clause and the vector clause. So the mirror never ranks a hidden row. Only the plan of `missing` has no such clauses. It asks for no path and no column, and its answer goes only to a metric.
- Read a path, a column or a text only of a row of such a reply, and resolve only the path of such a row.
- Take the tids and the indexing queue of a call from `Call::at`, never from a read of your own. The order of its reads gives the queue at the tid of the rights, or fails the call.
- The rights are those of the last published tid, also for an older `as_of`, which needs the history flag. `Link` asks the server for that tid at each call, because the position of its connection can be older.
- Pass the rows of each reply through `keep` before they go out, with the place of `UID` in the columns. It drops the rows that wait in the queue and, for an older tid, the rows that the principal no longer sees.
- A new ranked tool goes through `ranked`, which takes the queued rows out before the ranking. Else `count`, `pending` and the length of the page tell of them.
- No result of a content tool holds a score, because the scores of BM25 count the hidden texts. The reply of the mirror does hold scores.
- A hidden row gives the same text as a missing row. Each reason of an error has one fixed text. The text of a failure of the catalog goes to the log through `failed`, never to the agent.
- No log line, span field or metric label holds a token, a path, a query, a question or an answer.
- No content tool gives the decoded state of an object: it holds what the view of Plone hides.

## The answer cache

- Only a listener with a principal has a cache. An ops agent can read any object, so its answer can hold a hidden text.
- The key of an entry holds the whole `Principal`. A new setting that changes what a session sees goes into `Principal`, and so into the key.
- The checks of a lookup give the rule. The follower only frees memory, and it can lag.
- A lookup and a store both check the rows first (`seen`: the UID, the path and the rid), then the objects and the texts. So neither reads an object or a text of a hidden row. A new check comes after `seen`.
- An entry keeps the passage that the server reads, never the one that the agent gives.
- A check that cannot run never gives a hit. It gives a miss and keeps the entry.
- A reply does not tell which check failed. A lookup gives `{"hit": false}`, and a store gives one text for each cause.
- A store replaces an entry only when a check of that entry fails. So an agent cannot replace an answer that holds.

## The ops tools and the prompts

- A tool reads through `Source` of `zoe-loupe` and gives its JSON. So a folder, a server and an open store give the same result. Do not decode a state here. A class comes from `decode_class_key`.
- Only `verify` needs the files of a store. `Target::with_store` gives `None` for a server.
- Only `object_get` and `diff` give a decoded state. No result holds pickle bytes.
- A new list that a tool cuts gets a constant for its limit, and a key for its full count or for `more`.
- A list that is not known is an error, never an empty list: see `references`.
- On a server and in `zoe serve`, a commit can come between two reads. Read the last tid before a walk, and give the tid of the walk in the result.
- A text of the store can hold anything. A user and a description go through `note`, and the JSON of a prompt through `message`, whose fence no text can close.

## The process and the sessions

- Run each read of a source, a catalog or the tail with `Gate::run`, never on a thread of the session. The transactions of the ZEO port take their threads from the same pool. Only `Shared::session_tools` reads without a place.
- A tool holds a store only while it runs. Keep no `Arc<Store>` in a session, a cache or a follower: the stop of the server waits for it.
- In `zoe mcp`, stdout carries only MCP messages.
- Count a session in `initialize`, not in the factory of the service: rmcp calls the factory also for a request without a session.
- In the `select!` of a subscription, the ping comes before the changes. Else a session whose client went away never ends while commits come.
- The crate uses tokio and rmcp. Only the feature `serve` of `zoe-server` depends on it, so the extension module never links rmcp (ADR 0035).

## The lists that must stay equal

- `QUEUE`, `FAILED` and the key `path` of a value (`operation_path`), and those of `python/zoedb/src/zoe/plone/indexing.py`. A value without a path hides no row.
- `REGISTRATION`, and `NAMESPACE` of `crates/zoe-catalog/src/read.rs`.
- The texts that `Call::ask` compares to name a filter, and those of `crates/zoe-catalog/src/query.rs`.
- `EXTENSIONS` of `target.rs`, and the calls of `Link`.
- `THRESHOLD`, its value in ADR 0074, in the specification and in `docs/reference/mcp.md`, and `THRESHOLD` of `bench/vectors/src/vectorbench/quality.py`.
- The limits, the texts and the schemas of the tools that name them, and `docs/reference/mcp.md`.
- The reasons and the outcomes of the metrics, the docs of `Observer`, and `docs/reference/metrics.md`.

## Known limits

- The tools that write, such as a pack and a backup, are not built.
- `zoe mcp` has no log and no `Observer`. When the catalog of a server fails, nobody gets the reason. No metric counts a refusal there.
- With a principal, a server that does not accept the extensions of `Link` gives a session without a tool, and no message tells why.
- The content tools do not read the reindex queue of Loupe (`zoe.plone.reindex`). After an edit in Loupe, a row keeps its old rights until the reindex. Of the objects below the object of the edit, the queue reindexes only the rights.
- After a pack, `before` of `explain_conflict` can be null for an object that the transaction did not create.
- ADR 0074 ("Consequences") gives the limits of the rights.

## Tests

- The tests of a whole session are in `crates/zoe-server/tests/`, because `zoe-server` depends on this crate and holds the binary.
- `mcp_content_security.rs` and `retrieval_security.rs` are the suites of the rights. A change that fails one of them is a leak. A new tool, mode or argument of the content tools and of the cache gets its cases there.
- A race with the indexer is a unit test on `testing::Site`, which runs commits between the scans of a call.
- A new ops tool or prompt gives the same JSON on each target: compare it in `mcp_server.rs` (a server and a folder) and in `mcp_http.rs` (the listener).
- `python/zoedb/tests/server/test_mcp_against_zeo.py` runs `zoe mcp --server` against a stock ZEO server.
