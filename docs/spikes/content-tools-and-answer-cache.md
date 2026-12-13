# Finding: the content tools of the MCP server, the principal and the answer cache

Card ZOE-393; requirements F20 (the content half) and F37, the gate items G1, G6 and G7 of phase 8, the section "AI-native: MCP server and retrieval" of the specification, ADR 0028 (the `zoe` command), ADR 0059, section 8 (the plan of `catalog_query`), ADR 0060 (the text index), ADR 0061 (the security index), the drafts of ADR 0071 (passages), ADR 0072 (the embedding providers) and ADR 0073 (the vector index and hybrid search, ZOE-392), and the rows Q4, Q5, Q7, Q12 and Q13 of the plan of phase 8, each decided (a), and its point 13 (`effectiveRange`). The prototype is on the branch `spike/ZOE-393` at [`ca40ca16`](https://github.com/adeweb-be/ZOE/tree/ca40ca162a68132586485e95a60009dcabb399d5), not for merge. The decision that follows is ADR 0074 (proposed).

**Verdict.** The content tools build a plan of `catalog_query` whose first clauses are those of the principal: its tokens on `allowedRolesAndUsers`, and `effectiveRange` at the time of the call unless the principal sees inactive content. The mirror runs these clauses before the text clause, and gives their rows to the text index as its filter, so only rows that the principal may see take part in the ranking; a tool then reads a path, a title or a text only of a row of the reply. No change of the wire, the format or the Python API is needed: the vector clause and the passages of a reply are those of ADR 0073 (Q12). The answer cache holds no truth of its own: a hit is given only after a check at the last published tid, for the principal of the lookup, that each cited row is visible with its UID, its path and its rid, that each cited oid keeps its cited serial, and that each cited passage is still the same slice of the live text. The follower of the hub only drops dead entries to keep the bound. A change of the security of a cited row that writes no record of the cited object is caught by the check, not by the follower. A citation must bind its rid: with the UID and the path alone, a visible path with the rid of a hidden row would store the passage of the hidden row.

**The numbers, in short.**

- **The tests.** Two tests of the prototype through `zoe serve --mcp-listen` and the client of rmcp over streamable HTTP pass: an Anonymous principal gets one row of three for a query whose other words only the hidden texts hold, with no hidden path, title, word or count in the reply; a principal with the tokens of an editor gets its two rows; a principal that sees inactive content gets the expired row; the ops role searches as Anonymous and has no answer cache. The answer cache gives a hit after a store, no hit after a commit of the cited object, and no hit after a change of the security of the cited row alone, which writes only the records of the catalog. Three forged citations get the same refusal. The acceptance tests `mcp.rs`, `mcp_http.rs`, `mcp_http_load.rs`, `mcp_ops.rs` and `mcp_server.rs` pass on the branch.
- **The cost of a call.** On the loopback, a debug build, a catalog of three rows, the mean of 200 calls: `answer_lookup` with a hit and its three checks, 0.72 ms; `search`, 0.91 ms. These are the costs of the MCP session and of HTTP more than of the catalog; ZOE-407 and ZOE-409 measure on the fixture.
- **The size of the prototype.** About 2,100 added lines with the tests, in `zoe-mcp` and `zoe-server/src/serve/`.

## Question

The card asks six questions:

1. The four tools `search`, `get_document`, `list_children` and `similar`: their arguments and results, the filters, and how a filter becomes a clause of the plan.
2. How a path resolves: to a row through the paths of the mirror, and to an oid through Loupe.
3. The principal (Q4): its tokens and where the operator gives them; inactive content and `effectiveRange`; the sessions with the content tools only and the ops role; `zoe_mcp_denied_total{reason}`.
4. Where the tools run (Q5).
5. The answer cache (Q7): its key, its value, `answer_lookup` and `answer_store` and what each checks, the invalidation through the feed, the rule of G6 (a hit only when each cited oid keeps its cited serial at the last published tid), a change of the security of a cited row, the bound of its memory, its counters, and what a restart does.
6. The conformance test with the client of rmcp.

## Method

The prototype adds to `zoe-mcp` the principal, the trait `Catalog`, the content tool `search` and the two tools of the answer cache (`content.rs`), and the answer cache in memory with its bound, its counts and a stub of the embedding of a question (`answers.rs`). `Service` routes the content tools and gives a session with a principal the content tools only. `Http` keeps one answer cache for each storage of a listener with a principal, and follows the `watch` of each hub to drop the entries that cite an oid of a commit. In `zoe serve`, `ServeOptions::mcp_principal` sets the principal of the listener, and `Mirrored` implements `Catalog` over the mirrors of the hub and the text deltas of the store, as `catalog_query` answers a plan, without the wire.

The tests are in `crates/zoe-server/src/serve/mcp_content.rs`, inside the scope of the card. A store holds a root, an application, a site and three documents under `/site`: `public` (the token `Anonymous`), `private` (`Manager` and `user:editor`) and `expired` (`Anonymous`, with an expiry in the past). A model of a catalog of `zoe_catalog::testing` catalogs them with `allowedRolesAndUsers` (a KeywordIndex), `path`, `effectiveRange`, `portal_type` and `UID`, and the text index `SearchableText` holds a text for each: each holds `budget`, and only the hidden texts hold `secret`, `password` or `old`. Each test starts `zoe serve` with `--mcp-listen` on the loopback and a principal or none, and talks to it with the client of rmcp over streamable HTTP. A commit of a test goes through a raw ZEO client, so it passes through the hub.

The prototype does not build `get_document`, `list_children` and `similar`, the face `zoe mcp --server`, the options of the command line, the metrics, the embedding provider of a question or the vector clause. The finding gives their design from the code that exists and from the prototype.

## Findings

### 1. The four tools

**A plan of a content tool.** Each content tool sends one or two plans of the form of ADR 0059, section 8. The first clauses are the clauses of the principal, which the tool adds and an agent never gives:

- `{"k": "v", "i": "allowedRolesAndUsers", "q": TOKENS, "and": false}`: the rows that hold one token of the principal at least, as `searchResults` of Plone queries the index. With the security index of ADR 0061, the same clause reads the resolved value of each row.
- `{"k": "d", "i": "effectiveRange", "t": NOW}`, `NOW` in minutes, as a DateRangeIndex keeps a date: the rows in effect now. A principal that sees inactive content gets no such clause, as a user with "Access inactive portal content" (section 3).

The mirror runs every clause but the text clause first, and gives their rows to the text clause as its filter (`Mirrors::query_with_text`). So the text index ranks only rows that the principal may see, and the count of a reply counts only such rows. The vector clause of ADR 0073 takes its prefilter from the same rows (Q12): this is the rule "security filtering happens before ranking in every mode" of the specification, and the plan of a content tool holds it whatever the mode. The prototype proves it for the text clause: the query `budget secret old password` of an Anonymous principal gives `count` 1 and the public row only, while each hidden text holds more of its words than the public one.

**The filters.** `filters` is a JSON object with a closed list of keys. Each key becomes one clause after the clauses of the principal:

| Filter | Value | Clause |
| --- | --- | --- |
| `portal_type` | a string or a list of strings | `v` on `portal_type`, any of them |
| `review_state` | a string or a list | `v` on `review_state`, any of them |
| `Subject` | a string or a list | `v` on `Subject`, any of them |
| `Language` | a string or a list | `v` on `Language`, any of them |
| `path` | a path of the catalog | `p` on `path`, the subtree: depth -1 |

Any other key is a tool error, and so is a key on `allowedRolesAndUsers` or `effectiveRange`: an agent cannot widen or narrow the clauses of its principal. A catalog without the index of a filter gives the reply `f` of the mirror, and the tool error names the filter. The prototype refuses `{"allowedRolesAndUsers": "Manager"}`, and gives no row for `{"portal_type": "Folder"}`.

**`search(query, mode, filters, as_of, k)`.** `query` is a text; `mode` is `bm25`, `vector` or `hybrid`; `k` is 1 to 50, 10 by default. Without `mode`, the tool runs `hybrid` on a catalog with the vectors of its model, else `bm25`, and the result names the mode that ran. `vector` and `hybrid` on a catalog without vectors are a tool error, never a silent change of mode. The plan holds the clauses of the principal, the filters, the text clause (an atom, or the union of the atoms of the words of the query) and, for `vector` and `hybrid`, the vector clause of ADR 0073 with the embedding of the query (ADR 0072, `Role::Query`). The result:

```json
{"tid": "0x...", "mode": "bm25", "count": 1, "results": [
  {"path": "/site/public", "title": "Public", "portal_type": "Document",
   "modified": "...", "score": 123,
   "citation": {"path": "/site/public", "uid": "...", "oid": "0x03",
                "serial": "0x...", "tid": "0x...", "catalog": "0x64",
                "index": "SearchableText", "rid": 1,
                "start": 0, "end": 30, "passage": "The public budget of the year."}}]}
```

The passage is the one that the reply of `catalog_query` gives for the row (Q12, ADR 0073), with its byte offsets into the live text of the text delta (ADR 0071). The prototype has no passages in the reply yet: it reads the live text with `Store::text_before` and gives its first 1,000 characters. The columns come from the metadata of the catalog (`cols` of the plan): `Title`, `portal_type`, `UID`, `modified`. A `DateTime` cell becomes an ISO 8601 text in UTC.

**`as_of`.** A tid at or before the last published tid; the last published tid by default. The text and the vectors are those of that tid (G5), and the clauses of the principal run at that tid. The rights are those of now: the tool sends a second plan at the last published tid, with the UIDs of the rows of the first reply, and drops each row that the principal no longer sees. Without it, a row whose rights were withdrawn after `as_of` would still give its passage. The count of an older tid holds such rows, so a search with an older `as_of` gives `count` null. The prototype tests both: after a change of the security of the public row, a search as of the tid before the change gives no row and no count. To keep `k` rows after the drop, the tool asks for twice `k` rows when `as_of` is older.

**`get_document(path, as_of)`.** The row at the path, if the principal sees it: a plan with the clauses of the principal, `{"k": "p", "i": "path", "q": [[PARENT, null]], "d": 1}` and `{"k": "v", "i": "getId", "q": [ID]}`. The mirror does not serve a query of an ExtendedPathIndex at depth 0 (`index_unavailable`), so the exact path takes the depth 1 under the parent and the id. The result gives the columns of the row (`Title`, `Description`, `portal_type`, `review_state`, `modified`, `effective`, `Subject`, `Language`, `UID`), its passages as the reply gives them, and its citation. A path without a visible row is the tool error "no document at PATH", whether no row is there or the principal does not see it. It never gives the decoded state of the object: a state holds what the view of Plone hides from the user, such as the workflow history with the comments of reviewers, the local roles and the fields with a read permission. The decoded state is `object_get` of the ops role.

**`list_children(path, as_of, start, k)`.** The visible rows at depth 1 under the path: `{"k": "p", "i": "path", "q": [[PATH, null]], "d": 1}` after the clauses of the principal, sorted on `getObjPositionInParent` when the catalog has it, else on the path, with `bs` and `bz` from `start` and `k` (1 to 100, 50 by default). The result gives `count`, and for each child its path, title, portal type, review state and modified date. A path with no visible child gives an empty list, whether the path is visible or not: the children that it lists are rows that `search` gives too, so the list tells nothing more.

**`similar(path, k, filters, as_of)`.** The rows near the row at the path, by the vector clause of ADR 0073 seeded with the vectors of that row in the place of the embedding of a query; the seed row is not in the result. The tool first checks the seed as `get_document` does, with the same text for a seed that the principal does not see. Without that check, the ranking of the visible rows would tell what a hidden document is about. The seed goes in the clause as its rid, so the vectors do not cross the wire; the form of that clause is for ADR 0073 and ZOE-402. Before ZOE-402, `similar` is a tool error.

### 2. A path, a row and an oid

**A path to a row.** The rows of the mirror hold the catalog paths (`paths`). The tools reach a row by a plan, never by a table of their own: `get_document` by the parent and the id, `list_children` by the parent, and the checks of the answer cache by the `UIDIndex`, with the UID, the path and the rid of each cited row in the reply. A catalog without `getId` or `UID` gives the reply `f`, and the tool is a tool error.

**A row to an oid.** Loupe's `resolve` at the tid gives the oid and the serial of the object at a catalog path: the walk starts at `root["Application"]` and takes the keys of a BTree, of a mapping, of the `_tree` of a folder, or an attribute, as the path of Plone does. The prototype resolves `/site/public` to `0x03`. A content tool resolves only the path of a row of a reply that holds the clauses of the principal, so the object graph never tells it more than the catalog does. The specification says that objects outside the catalog are visible to the ops role only: a content tool never reaches them.

**A citation** holds the path, the UID, the oid and its serial, the tid of the call, the catalog, the text index, the rid, and the passage with its offsets. The rid and the UID bind the row; the oid and the serial bind the record; the offsets and the text bind the passage. The answer cache checks all three (section 5).

### 3. The principal

**The tokens.** A principal is a set of tokens of `allowedRolesAndUsers`, as `_listAllowedRolesAndUsers` of CMFPlone gives them for a user: `user:ID`, the global roles, `user:GROUP` for each group, and `Anonymous`; Anonymous has `["Anonymous"]` alone. `zoe serve` runs no Python and reads no user or group of a site, so the operator gives the tokens (Q4 (a)). The prototype keeps them sorted and each once, and refuses an empty token, a control character and a token of more than 256 bytes. The options (ADR 0074, amendment of ADR 0028):

- `zoe serve --mcp-principal TOKENS` (`ZOE_MCP_PRINCIPAL`, the key `mcp-principal` of the configuration file and of `<zoe-server>`), the tokens separated by commas, which needs `--mcp-listen`; and `--mcp-principal-inactive` (`ZOE_MCP_PRINCIPAL_INACTIVE`, the key `mcp-principal-inactive`), which needs `--mcp-principal`.
- `zoe mcp --principal TOKENS` (`ZOE_PRINCIPAL`) and `--principal-inactive` (`ZOE_PRINCIPAL_INACTIVE`), which need `--server`: `zoe mcp --path` has no content tools (section 4), so a principal there is a usage error.

**Inactive content.** `searchResults` of Plone adds `effectiveRange=DateTime()` for a user without "Access inactive portal content". A principal does not see inactive content unless its option says so (point 13 of the plan). The time is the clock of the server at the call, also with an older `as_of`, as the rights are those of now. A catalog without `effectiveRange` then gives the reply `f`, and the content tools of a principal without the inactive option are a tool error there.

**The roles of a session.** A session with a principal gets the content tools and the two tools of the answer cache, and nothing else:

- no ops tool: `object_get`, `history` and `diff` decode any object, `references` and `space` show the graph and the classes, and `explain_conflict` the users and the descriptions of the transactions;
- no prompt, for the same reasons;
- no tail resource: each line of the feed holds the oids, the user and the description of a transaction.

A call of an ops tool in such a session gets the JSON-RPC error -32602 of an unknown tool, as rmcp gives it, and counts in `zoe_mcp_denied_total{reason="ops_tool"}`. A session without a principal is the ops role: the ops tools, the prompts, the tail, and the content tools as Anonymous, without the answer cache (section 5). The prototype lists the content tools of the ops role only while a storage has a registered catalog whose mirrors run, so a store without a catalog lists the tools of stdio, and the acceptance tests `mcp_http.rs` and `mcp_server.rs`, which compare the list of an HTTP or a server session with the list of a folder, pass unchanged.

**One principal for each listener.** `--mcp-principal` sets the principal of every session of the listener; the ops role then reaches the store through `zoe mcp --path` or `zoe mcp --server` over stdio. A principal for each client certificate, or for each session, is an open point.

**`zoe_mcp_denied_total{storage, reason}`** counts:

- `ops_tool`: an ops tool, a prompt or the tail in a session with a principal;
- `filter`: a filter outside the list;
- `not_visible`: a path of `get_document` or a seed of `similar` with a row that the principal does not see. After a miss, the tool sends the same plan without the clauses of the principal; a row there is a denial, no row is a path that does not exist and counts nothing. The agent gets the same text in both cases;
- `citation`: a citation that `answer_store` refuses.

**What the principal bounds.** `catalog_query` is not a boundary of authorization: a ZEO client with a certificate sends the tokens it likes, and can `loadBefore` any record anyway. The principal bounds the agents behind one MCP server: what they see is what the principal sees. The trust boundary of the process is its certificate, as for Loupe. The gateway `@mcp` of the restapi, for the agents of site users with the login of Plone, is out of scope.

### 4. Where the tools run, and the faces of G1

- **Inside `zoe serve`** (`--mcp-listen`). A content tool runs on the blocking pool through the gate of `zoe-mcp`, as an ops tool does: at most 4 calls at once for all the sessions, never on the read pool and never in the hub. It builds the plan and asks the mirrors of the hub as `catalog_query` does (`Wire::from_value`, `split_text`, `decode_ordered`, `Mirrors::query_with_text`, `encode_reply`), with no frame and no wire. A wait for the mirror is at most `--catalog-wait`, as for `catalog_query`. An encrypted store has no text index, so a text clause there is a tool error, as `catalog_query` fails it with `Unsupported`.
- **`zoe mcp --server` against a `zoe serve`.** The same tools through `catalog_query` of `zoe-client` on a connection that registers read-only and declares `catalog_query` and `text`, beside the connection of Loupe. The passages come in the reply (Q12), so no method of the wire reads a text, and nothing new crosses the wire. A server that does not accept `catalog_query` in `register`, as a stock ZEO server, gets no content tool.
- **A store folder (`zoe mcp --path`)** has no mirror, so no content tool (Q5 (a)).
- **In the process.** The extension module links no rmcp (ADR 0035), so the content tools never run in a Plone process. The face of G1 in the process is `catalog_query` under `@search` (ZOE-403), where `searchResults` of Plone adds the clauses of the user, as for any query; `unrestrictedSearchResults` adds none, as on a stock catalog.
- **The answer cache** is the fourth face: section 5.

The security suite of G1 (ZOE-406) then covers, for the MCP: the listener of `zoe serve` and `zoe mcp --server`, each with an Anonymous principal and the ops role, in each mode, each tool, and `answer_lookup`. The invariant of the prototype is the invariant of that suite: a content result never holds a path, a title, a passage or a count of a row that the principal may not see at the tid of the call, nor of a row that it no longer sees.

### 5. The answer cache

**Where it lives.** In the memory of `zoe serve`, one cache for each storage of a listener with a principal, bounded, and empty after a restart (Q7 (a)). An agent writes the answer; ZOE generates nothing. No tool writes the store: the invariant of `zoe-mcp` becomes "no tool writes the store".

**The key and the value.** The key is the principal, its sorted tokens and its inactive flag, and the embedding of the question. The value is the question, the answer (at most 64 KiB), the tid at which its citations held, and the citations (1 to 32), each with its path, UID, oid, serial, rid, offsets and passage text. A lookup takes the nearest entry of the same principal whose cosine passes a threshold. The prototype embeds with a stub: the words, hashed into 256 components, then the unit vector, with the threshold 0.9. ZOE-407 takes the query provider of ADR 0072 of the catalog, so the cache follows the model of the catalog; the threshold is an open point.

**`answer_lookup(question)`.** The nearest entry, then three checks at `L`, the last published tid at the call:

1. each cited row is visible to the principal at `L` with its UID, its path and its rid: one plan, with the clauses of the principal and a clause on `UID`;
2. each cited oid has the cited serial at `L` (`load_before(oid, L + 1)`), which is the rule of G6;
3. each cited passage is the same slice of the live text at `L` (`Store::text_before`): a reindex can change the text without a record of the object.

A hit gives the answer, the question that it answered, the similarity, the tid of the store, `L`, and the citations. A failed check removes the entry, counts `stale`, and gives a plain miss: the reply does not tell which citation failed. The checks read only rows that pass check 1, and the cost is one plan, at most 32 loads and 32 reads of a text.

**`answer_store(question, answer, citations)`.** The citations are those of `search` or `get_document`. At `L`, the tool checks first that the principal sees each cited row with its UID, its path and its rid; then that each path leads to the cited oid (Loupe), that the offsets give a passage of the live text, which the entry keeps, and the three checks of a lookup. Each refusal has the same text, `citation N does not hold at TID`, whatever the cause, so a refusal tells nothing of a row or an object that the principal does not see. The entry replaces the nearest entry of the principal above the threshold.

The rid binds the row. A first design checked the UID and the path only. A citation with the visible path and UID of one row and the rid of a hidden row then reads the passage of the hidden rid, the entry keeps it, and a lookup gives it back: a leak of a hidden text through the cache. The prototype checks the triple, and its test forges such a citation, one with a hidden row, and one with another oid: the three get the same refusal.

**The text of an answer is the agent's.** The server checks the citations, not the answer. An agent of a session with a principal sees only what the principal sees through the content tools, so its answer holds only that, unless it has other sources. The cache gives an entry only to a principal with the same tokens and the same inactive flag: an answer never goes to a principal with other tokens. So an answer with a text that its citations do not hold stays inside the trust of the operator who gave those tokens.

**No cache for the ops role.** An ops agent has read any object, so its answer can hold a text that Anonymous may not see. The ops role has `search` as Anonymous and no tool of the cache.

**The invalidation.** `Http` follows the `watch` of each hub (`Invalidations::watch`, which the feed also follows) and, at each move, reads the oids of the new commits (`Store::written_oids`, from the tid after the last one it saw to the new one, at most 10,000 transactions), then drops each entry that cites one of them; past the limit, or when the read fails, it drops every entry. This keeps the dead entries out of the bound. It is not the rule of G6: the check at the lookup is. A lookup between a commit and the drop finds the entry and fails its check 2, so the lag of the follower never gives a stale hit. The follower needs no position: the cache is empty after a restart, so it needs no named consumer of the feed and no row of format 5.

**A change of the security of a cited row.** The security index of ADR 0061 resolves the inherited rights at query time, and a change of the local roles of a container writes the inputs of the container and the records of the catalog, not the cited object. The follower then drops nothing, and the entry survives in the cache. Check 1 refuses the hit. The prototype tests the case: it changes the tokens of the cited row in the catalog only, the cited object `0x03` keeps its serial, and the lookup gives no hit.

**The bound and the counters.** The entries count their bytes (the question, the answer, the embedding, the citations), and past the bound the entries used least recently go. The bound is `--mcp-answers-memory` (`ZOE_MCP_ANSWERS_MEMORY`, the key `mcp-answers-memory`), with the units of `--cache-size`, 64 MiB by default; 0 turns the cache off and removes its two tools. The counters: `zoe_mcp_answers_total{storage, outcome}` with `hit`, `miss`, `stale`, `stored` and `refused`; `zoe_mcp_answers_dropped_total{storage}` for the drops of the follower and of the bound; the gauges `zoe_mcp_answers_entries{storage}` and `zoe_mcp_answers_bytes{storage}`. The hit rate of G6 is `hit / (hit + miss + stale)`, which ZOE-409 reports on the stand-in set.

**A restart** empties the cache: the agents store again. Nothing goes to disk, and nothing goes to a backup.

**`zoe mcp --server`** has no cache: the cache lives in `zoe serve`, and to reach it from another process would need a method of the wire.

### 6. The conformance test

G7 is `crates/zoe-server/tests/mcp_content.rs` (ZOE-405), with the client of rmcp, already a dev-dependency of `zoe-server`:

- over streamable HTTP against `zoe serve --mcp-listen` with `--mcp-principal`, and with no principal;
- over stdio against `zoe mcp --server --principal`, with the feature `transport-child-process` of rmcp in the dev-dependencies of `zoe-server`.

It checks: `initialize` and the instructions of a session with a principal; `tools/list` gives the content tools and their schemas, and only them, for a principal; the ops tools and the content tools for the ops role on a store with a registered catalog, and the tools of stdio on a store without one; `zoe mcp --path` lists no content tool; each content tool gives a structured result of its schema; each tool error (a bad filter, an `as_of` after the last published tid, an unknown mode, a path without a visible row) is a result with `isError`; an ops tool, a prompt and the tail of a session with a principal get their JSON-RPC errors. G6 is `crates/zoe-server/tests/mcp_answers.rs` (ZOE-407): the cases of section 5, a principal with other tokens, a reindex that changes a passage only, and a restart. The prototype tests are the start of both.

## The options and the recommendation

The human decided Q4, Q5, Q7, Q12 and Q13; these points remain.

1. **A principal for each listener.** (a) One principal for each listener of `zoe serve` and for each `zoe mcp` process; the ops role uses stdio. (b) A principal for each client certificate, from a table of the operator. (c) A principal for each session, from a header. Recommendation: (a). It is the simplest, and (b) can come later without a change of the tools. (c) trusts the client, which the listener cannot check.
2. **The rights of an older `as_of`.** (a) The rights of now: a row must be visible at `as_of` and at the last published tid. (b) The rights of the tid. Recommendation: (a). (b) gives a passage whose rights were withdrawn.
3. **The cache of the ops role.** (a) None: `search` as Anonymous only. (b) A cache for the ops role with its own key. Recommendation: (a), as the prototype does.
4. **The cache of `zoe mcp --server`.** (a) None. (b) A method of the wire to reach the cache of the server. Recommendation: (a). (b) is a change of the wire for a face that the listener of `zoe serve` already serves.
5. **The threshold of a hit.** (a) A constant that ZOE-409 sets from the hit rate on the stand-in set, with the model of the runs, recorded in ADR 0074 then. (b) An option. Recommendation: (a). An option comes when a site asks for one.
6. **The key without an embedding provider.** (a) The question with its words in lower case, an exact match. (b) No cache. Recommendation: (a). The rule of a hit does not depend on the key.
7. **The seed of `similar`.** (a) The tool checks the seed, then sends the vector clause with the rid of the seed. (b) The tool reads the vectors and sends them in the clause. Recommendation: (a), with the form of the clause in ADR 0073. (b) puts the vectors on the wire for each call.
8. **A store with several catalogs.** (a) The argument `site`, the path of the site, required only when the storage registers several catalogs, as `storage` is with several storages. (b) An option of the listener. Recommendation: (a). The prototype gives a tool error on such a store.
9. **The default mode of `search`.** (a) `hybrid` on a catalog with vectors, else `bm25`, and the result names the mode that ran. (b) `bm25` unless the agent asks. Recommendation: (a). G3 asks that `hybrid` rank better than `bm25` alone, and an agent should not need to know the mode.

ADR 0074 gives these points as O1 to O9, in this order.

## What did not run

- `get_document`, `list_children` and `similar`, the modes `vector` and `hybrid`, and the passages of a reply: the vector clause and the passages are ZOE-402 (ADR 0073).
- The face `zoe mcp --server`, the options of the command line and of the configuration file (`crates/zoe-server/src/cli/serve.rs` is outside the scope of the card), and the metrics (`protocol/metrics.rs` is outside it too).
- The gate of the follower: the prototype reads `written_oids` on a blocking thread outside the gate of `zoe-mcp`. ADR 0074 runs it through the gate, as the reads of the tail.
- An embedding provider of a question: the prototype uses a stub.
- A Plone site: the catalog is a model of `zoe_catalog::testing` with three rows, and the security index of ADR 0061 is not in it.
- A store of a real size, the conformance over stdio, a load of the cache past its bound under a write load, CPython and the Plone suites, and the measure on the reference machine.
- Two files outside the fence of the prototype changed by `rmpv` in the dependencies of `zoe-mcp`: `Cargo.lock` and `crates/zoe-server/fuzz/Cargo.lock`, one line each.
