# 0074. The content tools and the answer cache: a principal of tokens, the security clauses first, and answers that a lookup checks

Status: accepted. The human took the recommendation of each open point on #850. Card ZOE-393, a spike (finding: `docs/spikes/content-tools-and-answer-cache.md`; prototype: branch `spike/ZOE-393` at `ca40ca16`). This record gives the design of the content half of F20, the tools `search`, `get_document`, `list_children` and `similar` of the MCP server, with the principal that they run as, and of F37, the answer cache, with its tools `answer_lookup` and `answer_store`. It amends ADR 0028 with the options of the principal of `zoe serve` and `zoe mcp`, and the option of the bound of the cache. It declares nothing in ZOE format 6: the cache lives in memory. It adds no Python module (Q13). The amendments at the end, the threshold of a hit and the queue at the last published tid, are accepted.

What it takes from the wire. `search` in the mode `bm25`, `get_document`, `list_children` and the answer cache use calls that exist: `catalog_query` with the clauses of ADR 0059, `text_info` (ADR 0060) for the live text of a row, and `kv_scan` and `kv_get` (ADR 0043) for the registration, the policy of the passages and the indexing queue. Their passages are the cut of ADR 0071 (accepted), version 1, which the tool makes from the live text. The modes `vector` and `hybrid` of `search` use the vector clause of Q12, with the text of the query, and the passages of its reply. `similar` needs one more form of that clause: a seed rid. ADR 0073, which ZOE-392 writes, gives the vector clause; this record changes no message itself, and section 9 lists what it needs from ADR 0073.

## Context

F20 asks for content tools "with search, get\_document, list\_children, similar" and "principal-based security with the roles bitmap applied before ranking", accepted with "MCP conformance with the reference client" and "an anonymous principal never receives a restricted passage". F37 asks for an answer cache "stamped with their tid and cited oids, keyed by question embedding, invalidated through the feed, exposed by zoe mcp", accepted when "no cached answer [is] served after any cited object changes". The gate of phase 8 holds them as G1 (the security suite on every mode, backend and face), G6 (no cached answer after a cited object changes, and the hit rate) and G7 (conformance with the client of rmcp, content tools included).

The human decided the rows of the plan of phase 8:

- Q4 (a): the operator gives the tokens of the principal, through an option of `zoe mcp`, an option of the listener and a key of the configuration file; Anonymous is the default; a session with a principal gets the content tools only; a session without one is the ops role, and its content tools run as Anonymous; a principal does not see inactive content unless its settings say so.
- Q5 (a): the content tools run inside `zoe serve`, and with `zoe mcp --server` against a `zoe serve`, through `catalog_query`; none on a store folder or a stock ZEO server.
- Q7 (a): the cache lives in the memory of `zoe serve`, bounded, and is empty after a restart; two tools, `answer_lookup` and `answer_store`; a hit only for a principal with the same tokens, and only while each cited oid keeps its cited serial; the feed drops dead entries; the invariant of `zoe-mcp` becomes "no tool writes the store".
- Q12 (a): a vector clause in the plan of `catalog_query` and passages in its reply; no new extension.
- Q13 (a): no new Python module.

The facts of the finding (prototype on `spike/ZOE-393`) and of its review:

- The mirror runs every clause of a plan but the text clause first, and gives their rows to the text clause as its filter. A plan whose first clauses are the tokens of the principal on `allowedRolesAndUsers` and `effectiveRange` at the time of the call ranks only the rows that the principal may see. An Anonymous principal got one row of three for a query whose other words only the hidden texts held, with a count of 1 and no hidden path, title or word in the reply.
- The statistics of BM25 are those of the whole text index. A probe of the review gave the same visible row the score 128 with two hidden texts in the index and 930 without them: a score tells something of the hidden texts.
- The mirror does not serve a query of an ExtendedPathIndex at depth 0 (`index_unavailable`): an exact path takes the depth 1 under its parent and a clause on `getId`, or a clause on `UID`.
- Loupe's `resolve` gives the oid and the serial of the object at a catalog path, from `root["Application"]`.
- A change of the security of a cited row that writes only the records of the catalog keeps the serial of the cited object: the follower of the commits drops nothing, and only a check of the row at the lookup refuses the hit.
- A citation checked by its UID and its path alone lets a citation with the rid of a hidden row store the passage of that row; the check of the triple of the UID, the path and the rid refuses it.
- With queued indexing (ADR 0047), a retraction writes the object at once, and the security value and the text delta when the indexer applies the queue; a path that fails 5 times stays in `zoe.plone.indexing.failed:`. Until then the catalog still gives the row to the tokens of before.
- The acceptance tests `mcp_http.rs` and `mcp_server.rs` compare the tools of an HTTP or a server session with the tools of a folder. They pass when the ops role lists the content tools only for a store with a registered catalog.

## Decision

### 1. The principal

A principal is a set of tokens of `allowedRolesAndUsers`, as `_listAllowedRolesAndUsers` of CMFPlone gives them for a user (`user:ID`, the global roles, `user:GROUP` for each group, `Anonymous`), and two flags: it sees inactive content, or not; it reads older tids, or not (section 4 and O2). The tokens are kept sorted and each once. A token is 1 to 256 bytes of UTF-8 with no control character; an empty list of tokens is refused. The server reads no user and no group of a site: the operator writes the tokens. A change of the groups or the roles of the user in the site does not change them.

Anonymous is `["Anonymous"]`, with neither flag.

### 2. The roles of a session

- **A session with a principal** gets the content tools and, inside `zoe serve`, the two tools of the answer cache. It gets no ops tool, no prompt and no tail resource: those decode any object or show the users, the descriptions and the oids of each transaction. A call of an ops tool gets the JSON-RPC error -32602 of an unknown tool; `prompts/list` and the resources are not announced.
- **A session without a principal** is the ops role: the ops tools, the prompts and the tail of ADR 0028, and the content tools as Anonymous, without the answer cache. It lists the content tools only when a storage of the session has a registered catalog at `initialize`: a key in the durable namespace `zoe.catalog`, which `zoe serve` reads with `Store::kv_scan` and `zoe mcp --server` with `kv_scan` (so its connection declares `kv`). The list stays as it was at `initialize`, and the session sends no `notifications/tools/list_changed`. A store without a registered catalog lists the tools of stdio.
- **One principal for each server**: the principal of the options holds for every session of the listener of `zoe serve`, and for the session of a `zoe mcp` process (O1). The rule of ADR 0028 for a listener that is not on the loopback stays: TLS with a client CA.

### 3. Where the content tools run

- **Inside `zoe serve`**, on the listener of `--mcp-listen`. A content tool runs through the gate of `zoe-mcp` on the blocking pool, as an ops tool, never on the read pool and never in the hub. It answers its plans on the mirrors of the hub of the storage as `catalog_query` does, without the wire, within `--catalog-wait`, and reads the live text of a row with `Store::text_before` and the keys of a namespace with `Store::kv_scan` and `Store::kv_get`.
- **`zoe mcp --server`** against a `zoe serve`: the same tools, through `catalog_query`, `text_info`, `kv_scan` and `kv_get` of `zoe-client`, on a connection that registers read-only and declares `catalog_query`, `text` and `kv`, beside the connection of Loupe. A server that does not accept these extensions gets no content tool.
- **`zoe mcp --path`** and a stock ZEO server: no content tool.
- The extension module links no rmcp (ADR 0035), so no content tool runs in a Plone process.

`catalog_query` is not a boundary of authorization: a client with a certificate sends any tokens and loads any record. The principal bounds the agents behind one MCP server; the certificate bounds the process.

### 4. The plan of a content tool, and the rules of every tool

**The clauses of the principal.** Each plan starts with these clauses, which no agent gives:

- `{"k": "v", "i": "allowedRolesAndUsers", "q": TOKENS, "and": false, "r": null, "not": []}`;
- `{"k": "d", "i": "effectiveRange", "t": NOW}`, `NOW` the minutes since the epoch at the call, unless the principal sees inactive content.

Then the filters, then the text clause and the vector clause of the tool. The mirror runs the clauses of the principal and the filters first, and gives their rows to the text clause and, as its prefilter, to the vector clause. A tool reads a path, a title, a column or a text only of a row of a reply of such a plan, and resolves only the path of such a row; `list_children` also reads the order of a folder that is such a row (section 7).

**The filters** are a JSON object with a closed list of keys:

| Filter | Value | Clause |
| --- | --- | --- |
| `portal_type`, `review_state`, `Subject`, `Language` | a string or a list of strings | `v` on the index of the same name, any of the values |
| `path` | a path of the catalog | `p` on `path`, depth -1: the subtree |

Another key, `allowedRolesAndUsers` and `effectiveRange` included, is a tool error. A catalog without the index of a filter gives the reply `f` of the mirror, and a tool error that names the filter.

**A tid before the last published tid.** Each tool that takes `as_of` (`search`, `get_document`, `list_children`, `similar`) takes a tid at or before `L`, the last published tid at the call; `L` by default. A tid before `L` needs the history flag of the principal (O2). Every plan at a tid `T` before `L`, the plan of the seed of `similar` included, is followed by the check at `L`: a plan with the clauses of the principal and a clause on `UID` with the UIDs of the rows of the first reply, no columns and `rn` 0. A row stays only when the check gives it back with the same UID, path and rid. A row with no UID goes. The result then has `count` null, and no `pending`. The tool asks for twice the rows of its page at `T`, so the check can drop rows and still fill it. So the rights are those of now, and a row whose rights were withdrawn after `T` gives nothing.

**The indexing queue.** Before a tool gives a row, it reads the keys of the durable namespaces `zoe.plone.indexing:` and `zoe.plone.indexing.failed:` followed by the oid of the catalog in 16 hex digits (ADR 0047), and drops each row whose path is at or below the path of an operation there (O3). The queue is empty on a site without the backend `indexing`, and the read then costs one empty scan. A queue of more than 10,000 keys is a tool error, "the indexing queue is behind", so the tool fails closed. The checks of the answer cache apply the same rule.

**What a result never holds.** No path, title, column, passage, child, count or citation of a row that the principal does not see at the tid of the call, or no longer sees at `L`, or whose path has an operation in the queue. No score: the scores of BM25 use the statistics of the whole text index, so a hidden text changes the score of a visible row. A result keeps the order of the reply.

**Errors.** Each tool error has a fixed text for each reason. The text of a reply `f` or `e` of the mirror (`why`) goes to the log, never to the agent. A path with no row that the principal sees gives the same text as a path with no row.

**Logs and metrics.** No log line, span field or metric label holds a token, a path, a query, a question or an answer.

**Several catalogs.** A store that registers several catalogs takes the argument `site`, the path of the site, in each content tool and each tool of the cache, as several storages take `storage`; a store with one catalog takes none.

### 5. Passages

A passage is a passage of the cut of ADR 0071, version 1: `zoe_vectors::chunk::passages` with the `size` and the `overlap` of the policy of the catalog (the durable namespace `zoe.vectors`, ADR 0071, section 2), for the `portal_type` of the row, or 1,000 and 200 without a policy. Its index is an index of `indexes` of the policy, `SearchableText` without a policy. Its offsets are bytes of the live text of the text delta of the row at the tid of the call. A type whose policy is `null` gives no passage.

- In the modes `vector` and `hybrid` of `search`, the passages are those of the reply of the vector clause (`ps` in the prototype of ZOE-392).
- In the mode `bm25`, and for `get_document`, the tool reads the live text of the row (`text_info(catalog, index, tid, rid)` over `zoe mcp --server`, `Store::text_before` inside `zoe serve`) and cuts it. `search` gives the passage that holds the most distinct words of the query, compared in lower case, the first one on a tie. `get_document` gives the first 32 passages, and `truncated` when there are more.

A passage is indexed text: the text that the indexer of the site put in the text index. `SearchableText` can hold the text of a field that a read permission hides on the view of the object. The content tools give it, as the text index matches on it (a limit).

### 6. `search(query, mode, filters, as_of, k)`

- `query`: a text of 1 to 4,096 bytes. The text clause is the atom of its one word, or the union of the atoms of its words.
- `mode`: `bm25`, `vector` or `hybrid`. Without it, `hybrid` on a catalog with a policy of vectors, else `bm25`. `vector` and `hybrid` on a catalog without a policy are a tool error. The vector clause carries the text of the query, and the server embeds it with the first model of the policy (ADR 0072, `Role::Query`). A reply in the mode `hybrid` whose vector side did not answer (`vx` in the prototype of ZOE-392) gives the result of its text side, with `mode` `bm25` and `degraded` the reason.
- `as_of` and `k`: section 4; `k` is 1 to 50, 10 by default.

The result: `tid`, `mode`, `count` (the rows that the principal sees and that match), `pending` (the rows of the prefilter whose text has no vector yet, `pd` in the prototype of ZOE-392, in the modes `vector` and `hybrid`), `degraded` (the reason, when the vector side of the mode `hybrid` did not answer), and `results`, each with `path`, `title`, `portal_type`, `modified` (ISO 8601 in UTC) and a citation (section 10) with its passage.

### 7. `get_document(path, as_of)` and `list_children(path, as_of, start, k)`

- `get_document`: the row at the path, by the clauses of the principal, `{"k": "p", "i": "path", "q": [[PARENT, null]], "d": 1}` and `{"k": "v", "i": "getId", "q": [ID]}`. The result gives the columns `Title`, `Description`, `portal_type`, `review_state`, `modified`, `effective`, `Subject`, `Language` and `UID` (null for a column that the catalog does not have), the passages of section 5, and the citation of the row. It never gives the decoded state of the object. A path without a row that the principal sees is the tool error "no document at PATH", whether a row is there or not.
- `list_children`: the rows at depth 1 under the path that the principal sees; `start` 0 or more, `k` 1 to 100, 50 by default. When the folder is itself a row that the principal sees, and the catalog has the GopipIndex `getObjPositionInParent`, the sort is on that index with the order clause of ADR 0059 (the amendment of ZOE-302): the tool resolves the folder at the tid with Loupe and takes the oid of its order: the `PersistentList` under `plone.folder.ordered.order` of the annotations of the folder (ADR 0052). Else, and for a folder with another ordering, the sort is on the path. The result gives `count` and, for each child, its path, title, portal type, review state and modified date. A path with no visible child gives an empty list.

### 8. `similar(path, k, filters, as_of)`

The tool checks the seed row as `get_document` does, with the same error and the rule of section 4, then sends a plan with the vector clause seeded by the rid of that row (section 9). The seed row is not in the result. The result is that of `search`, with `mode` `vector`. ADR 0073 gives the seeded form (the key `seed` of the vector clause).

### 9. What this record needs from ADR 0073

- For the modes `vector` and `hybrid`: the vector clause as the prototype of ZOE-392 gives it (the text of the query, the mode, the depth, the most passages of each rid), and in its reply the passages of each rid with their index, number, offsets and text, the count of the rows of the prefilter whose text has no vector, and the reason when the vector side does not answer.
- For `similar`: one more form of the vector clause, with a seed rid in the place of the text of the query. The query vectors are the vectors of the passages of that rid, for the first model of the policy, at the tid of the plan; the seed rid is not among the hits; a seed with no vector gives the reason of a vector side that does not answer. The tool checks the seed against the clauses of the principal before it sends the plan, so the clause needs no rule of security of its own. The vectors do not cross the wire (O5).

Nothing else of this record needs ADR 0073.

### 10. Paths, rows, oids and citations

A tool reaches a row by a plan (sections 6 to 8) and the oid of a row by Loupe's `resolve` at the tid of the call, on the target of the session. A citation holds `path`, `uid`, `oid`, `serial`, `tid`, `catalog`, `index`, `rid`, `start`, `end` and `passage`: the rid and the UID bind the row, the oid and the serial the record, the offsets and the text the passage. Oids and tids are in ZODB form. The serial of a visible object also moves when a part of the object that the principal does not see changes (a limit).

### 11. The answer cache

One cache for each storage of the listener of `zoe serve` when it has a principal, in memory, at most `--mcp-answers-memory` bytes. The ops role and `zoe mcp --server` have no cache. A restart empties it; nothing goes to disk or to a backup.

**An entry** holds the principal (its tokens and its flags), the catalog, the model of the embedding (the first model of the policy of the catalog at the store, or none), the embedding of the question, the question, the answer, the tid at which its citations held, and 1 to 32 citations, each with its passage text. An entry holds at most 256 KiB. Past the bound, the entries used least recently go.

**The key.** A lookup takes the nearest entry of the same principal, the same catalog and the same model whose cosine passes the threshold (O6). Without a provider, the key is the words of the question in lower case, in their order, repeats kept, joined by one space, and a lookup needs the same key. The embedding of a question comes from the query provider of the first model of the policy (ADR 0072). With `embed-remote`, `answer_lookup` and `answer_store` send each question to that provider, and its bytes count in `zoe_vectors_remote_bytes_total`; a provider that fails gives a miss to a lookup and a tool error to a store.

**The checks at `L`**, the last published tid at the call:

0. the first model of the policy of the catalog at `L` is the model of the entry;
1. the principal sees each cited row at `L` with its UID, its path and its rid, by one plan with the clauses of the principal and a clause on `UID`;
2. each cited oid has the cited serial at `L`;
3. each cited passage is the same slice of the live text at `L`.

Check 1 comes before checks 2 and 3, so no object and no text of a row that the principal does not see is read. A check that fails removes the entry (outcome `stale`). A check that cannot run (a reply `f` or `e`, a text index or a provider that does not answer), or a cited path with an operation in the indexing queue (section 4), gives a miss and keeps the entry (outcome `unavailable`): the entry can still hold when the indexer has run.

**The follower.** A task of `Http` follows the `watch` of each hub, through the gate of `zoe-mcp`. When the cache holds an entry, it reads in one call the oids of all the commits since its last read (`Store::written_oids`, at most 10,000 transactions), and drops each entry that cites one of them; past the limit, or after a failed read, it drops every entry. It also reads the policy of each catalog of the entries, and drops the entries of a catalog whose first model changed. The follower keeps dead entries out of the bound; the checks give the rule of G6, so a lag of the follower never gives a stale hit. It needs no position and no named consumer of the feed.

**Trust.** The server checks the citations of an answer, not its text. Every agent of the listener runs as the one principal and shares its cache, so the text of an entry is as trusted as the least trusted agent of the listener. An operator whose agents are not trusted alike turns the cache off with `--mcp-answers-memory 0` (O4). An answer never goes to a principal with other tokens.

### 12. `answer_lookup(question)` and `answer_store(question, answer, citations)`

- `answer_lookup`: the nearest entry, then the checks. A hit gives `answer`, `question`, `similarity`, `stored_at` (the tid of the store), `tid` (`L`) and `citations`. Any other outcome gives `{"hit": false}`: the reply does not tell which citation failed.
- `answer_store`: `question` (1 to 4,096 bytes), `answer` (at most 64 KiB) and 1 to 32 citations of `search` or `get_document`. Each citation names the catalog of the session and an index of the policy, and its `start` and `end` are those of one passage of the cut of section 5 at `L`. At `L`, the tool checks check 1 first, then that each path leads to the cited oid, that the offsets give a passage of the cut, whose text the entry keeps, and checks 2 and 3. Each refusal is the tool error `citation N does not hold at TID`, whatever the cause, and a catalog that does not answer gives one fixed text too. When the nearest entry of the same key above the threshold still passes its checks, the tool keeps it and answers `{"stored": false}`; it replaces only an entry whose checks fail.

### 13. Metrics

- `zoe_mcp_calls_total{storage, tool}` counts the content tools as the ops tools.
- `zoe_mcp_denied_total{storage, reason}`: `ops_tool` (an ops tool, a prompt or the tail in a session with a principal), `filter` (a filter outside the list), `not_visible` (a path of `get_document` or a seed of `similar` whose row exists and that the principal does not see: after a miss, the tool sends the plan again without the clauses of the principal, with no columns and `rn` 0), `citation` (a citation that `answer_store` refuses). The agent gets the same text for a hidden row and a missing one.
- `zoe_mcp_answers_total{storage, outcome}`: `hit`, `miss`, `stale`, `unavailable`, `stored`, `kept`, `refused`. `zoe_mcp_answers_dropped_total{storage}`: the entries that the follower and the bound drop. The gauges `zoe_mcp_answers_entries{storage}` and `zoe_mcp_answers_bytes{storage}`. The hit rate is `hit / (hit + miss + stale + unavailable)`.

### 14. Names: the amendment of ADR 0028

| Name | What |
| --- | --- |
| `--mcp-principal`, `ZOE_MCP_PRINCIPAL`, `mcp-principal` | the tokens of the principal of the listener of `zoe serve`, separated by commas: an option, and a key of the configuration file and of `<zoe-server>`; it needs `--mcp-listen` |
| `--mcp-principal-inactive`, `ZOE_MCP_PRINCIPAL_INACTIVE`, `mcp-principal-inactive` | the principal of the listener sees inactive content: a boolean, false by default, in the same places; it needs `--mcp-principal` |
| `--mcp-principal-history`, `ZOE_MCP_PRINCIPAL_HISTORY`, `mcp-principal-history` | the principal of the listener reads older tids (O2): a boolean, false by default, in the same places; it needs `--mcp-principal` |
| `--mcp-answers-memory`, `ZOE_MCP_ANSWERS_MEMORY`, `mcp-answers-memory` | the bound of each answer cache, with the units of `--cache-size`, 64 MiB by default; 0 turns the cache and its tools off |
| `--principal`, `ZOE_PRINCIPAL` | the tokens of the principal of `zoe mcp`; it needs `--server`, and with `--path` it is a usage error |
| `--principal-inactive`, `ZOE_PRINCIPAL_INACTIVE`, `--principal-history`, `ZOE_PRINCIPAL_HISTORY` | the two flags of the principal of `zoe mcp`; each needs `--principal` |
| `search`, `get_document`, `list_children`, `similar` | the content tools |
| `answer_lookup`, `answer_store` | the tools of the answer cache |
| `site` | the argument of a content tool and of a tool of the cache on a store with several catalogs |

The ops role reads older tids in its content tools only through the flag of Anonymous, which is off; its ops tools keep their `as_of`. The invariant of `zoe-mcp` "every tool is read-only" becomes "no tool writes the store": `answer_store` writes the memory of the process.

### 15. The cards

ZOE-405 builds sections 1 to 10, 13 and 14 but the cache, with `crates/zoe-server/tests/mcp_content.rs` (G7) and `mcp_content_security.rs`. ZOE-407 builds sections 11 and 12 and the metrics of the cache, with `crates/zoe-server/tests/mcp_answers.rs` (G6). ZOE-406 adds the faces of the MCP server and of the cache to the security suite (G1). ZOE-409 reports the hit rate and sets the threshold. The pull request of this record lists the changes of these cards that it proposes.

## Consequences

- No result of a content tool holds a path, a title, a column, a passage, a child, a count, a score or a citation of a row that the principal does not see at the tid of the call, no longer sees, or whose path waits in the indexing queue. The tests of G1 check it on each tool, mode and face.
- Known limits of the same kind, smaller: the order of the visible rows in the mode `bm25` depends on the statistics of the whole text index, so a hidden text can change it; the time of a call depends on the rows that the clauses of the principal filter out; the serial of a visible object moves when a hidden part of it changes; a passage can hold the text of a field that a read permission hides on the view.
- A content tool costs one or two plans of `catalog_query`, one scan of the indexing queue, a `resolve` of Loupe and a read of the live text for each row of its result. A hit of the cache costs the embedding of the question, a read of the policy, one plan, one scan of the queue, at most 32 loads and 32 reads of a text. The search of the nearest entry scans the entries under one mutex; ZOE-407 measures it at the bound.
- An agent with a principal has no ops tool. An operator who needs both runs `zoe mcp --server` for the ops role beside the listener with a principal.
- A change of the security that a container gives its children takes effect on the next call, also for an answer in the cache, without a write of the cited objects. A retraction through queued indexing takes effect at once: the row waits in the queue, and the tools drop it.
- A restart of `zoe serve` empties the caches; the hit rate starts from zero.
- The specification gets: the section "MCP server, `zoe mcp`" with the content tools, the principal and where the tools run; a new section "The answer cache"; F37 with the checks of a hit; the metrics of section 13 in "Metrics of retrieval", `zoe_mcp_calls_total` in the place of `zoe_mcp_requests_total`; the options of section 14.

## Alternatives

- **The roles of a principal from the site.** The server would read the users, the groups and the roles of PAS. That is Python state of a site, which `zoe serve` does not decode (ADR 0004), and the gateway `@mcp` will give the login of Plone. Rejected by Q4.
- **A filter after the ranking.** Rank on every row, then drop the rows that the principal does not see. The ranking and the count then depend on hidden texts. Rejected: the specification asks for the filter before the ranking.
- **A score for a principal.** The scores of BM25 use the statistics of the whole index. Rejected; the order stays, as a stated limit.
- **`get_document` with the decoded state.** The state holds what the view of Plone hides: the workflow history and its comments, the local roles, fields with a read permission. Rejected: the decoded state is `object_get` of the ops role.
- **The passages of `bm25` from the reply of `catalog_query`.** The prototype of ZOE-392 gives passages only with a vector clause. The cut of ADR 0071 on the live text gives the same passages with calls that exist.
- **A cache for the ops role.** An ops agent has read any object, so its answer can hold a text that Anonymous may not see. Rejected.
- **A cache for `zoe mcp --server`.** It needs a method of the wire to reach the cache of the server. Rejected by Q7 and the scope of ZOE-407.
- **The cache keyed by the question alone, and a check of the rights at the lookup.** A hit for another principal would give an answer whose text the agent of the first principal wrote from what it saw. Rejected by Q7.
- **Invalidation by the feed alone.** A security change of a container writes no record of a cited object, and the follower lags the hub. Rejected: the checks at the lookup give the rule; the follower keeps the bound.
- **The hub hands the oids of each commit to the cache.** The hub reads them for its invalidations, but a hand-off is one more step in the publication of each commit. The follower reads them on its own task, only while the cache holds an entry.
- **The citation checked by its UID and its path.** A citation with the rid of a hidden row would store its passage. Rejected: the check binds the rid.
- **A store that replaces the nearest entry.** One agent could replace the answers that another stored and that still hold. Rejected: a store replaces only an entry whose checks fail.
- **The tool list from the state of the mirror at each `tools/list`.** The prototype does so. A list that changes during a session needs `listChanged`. Rejected: the registration at `initialize` decides.

## Open points

Each point gives the options and the recommendation. The human took the recommendation of each point at the acceptance, and this record is written with them.

- **O1. One principal for each server.** (a) One principal for the listener of `zoe serve` and one for each `zoe mcp` process; (b) a principal for each client certificate, from a table of the operator; (c) a principal for each session, from a header that the client sends. Recommendation: (a). (b) can come later without a change of the tools; (c) trusts what the client says.
- **O2. An older tid.** A search as of an older tid gives the old text of a row, and Plone keeps the old versions of an object behind the permission "Access previous versions". (a) Any principal, with the rights of now; (b) any principal, with the rights of the tid; (c) only a principal with the history flag, with the rights of now; the others read at `L` only. Recommendation: (c). (a) gives every principal the old texts; (b) also gives a passage whose rights were withdrawn.
- **O3. Queued indexing.** (a) Fail closed: drop a row whose path is at or below the path of an operation in `zoe.plone.indexing:` or `zoe.plone.indexing.failed:` of the catalog, and fail a call past 10,000 keys (section 4); (b) the catalog is the authority, and the window of the queue is a stated limit. Recommendation: (a). With (b), a retracted document gives its passages to Anonymous until the indexer runs, and for ever after 5 failures, while the traversal of Plone refuses it.
- **O4. Who stores.** (a) Every agent of the listener; `--mcp-answers-memory 0` turns the cache off for agents that are not trusted alike; (b) a switch that turns off `answer_store` alone. Recommendation: (a). With one principal for each server (O1), a cache with no store stays empty, so (b) is the same as the bound 0; it has a use only with a principal for each certificate.
- **O5. The seed of `similar`.** (a) The tool checks the seed, then sends its rid in the vector clause (section 9); (b) the tool reads the vectors of the seed and sends them in the clause. Recommendation: (a): no vectors on the wire, and no read of vectors by the MCP server.
- **O6. The threshold of a hit.** (a) A constant that ZOE-409 sets on the stand-in set with the model of the runs, by a criterion: the lowest cosine at which no hit answers a question whose relevant documents differ from those of the stored question; this record gets the value then; (b) an option. Recommendation: (a).

## What format 6 declares

Nothing. The answer cache lives in the memory of `zoe serve`.

## Amendment: the threshold of a hit

Status: accepted. O6 (a) decides it; card ZOE-409 gives the measure. It changes no on-disk format, no wire protocol, no public Python API and no tool. Section 11 and O6 change as below. The rest of the record does not change.

1. **The criterion.** The threshold is the lowest cosine at which no hit answers a question whose relevant documents differ from those of the stored question, on the stand-in set (ADR 0073, section 9) with the model of the runs (ADR 0072). A hit needs a cosine that reaches the threshold (section 11), so the criterion holds when the threshold is above the cosine of each pair of questions whose relevant documents differ. That holds for every order of the lookups and the stores, and a lower threshold fails it for some order.
2. **The measure.** `just bench vectors quality` gives it as `similarity.wrong_max`: the highest cosine of two questions of the labelled set whose relevant documents differ, over the 20 nearest questions of each question (`similarity.depth` is 21, the question among them). When the 20 nearest questions of a question all have its relevant documents, the cosine of the 20th bounds the nearest that differs. The run reads the cosines from a second Plone site of the copy of the store, whose Documents are the questions and whose policy embeds the title alone in f32; for the model of the runs, which puts no prefix before a query or a passage, that cosine is the one of a lookup. `similarity.same_above` counts the pairs with the same relevant documents above `wrong_max`, the hits that the threshold still allows. The run also asks each question through the cache, in the order of the set, and gives the hits, the wrong hits and the hit rate at the threshold of the build (`cache.threshold`).
3. **The value.** The smallest multiple of 0.01 above `wrong_max` of the run on the reference machine. The run on the reference machine (`just bench vectors quality` on the stand-in set, 506 questions, with the model of the runs) gave a `wrong_max` of 0.902899, so the value is 0.91, and `zoe_mcp::ANSWER_THRESHOLD` is 0.91. At 0.9, the same run gave one hit in 506 lookups, and that hit answered a question whose relevant documents differ.
4. **No value.** When two questions with the same text have other relevant documents, `wrong_max` is 1 and no threshold meets the criterion. The run then gives the number, and the choice goes back to the human.

### Consequences of the amendment

- The specification ("The answer cache") names the criterion and the value 0.91.
- `bench/vectors/tests/test_quality.py` checks that the threshold of the harness is the constant of `zoe-mcp`, so the document of a run names the threshold of its build.

## Amendment (ZOE-439): the queue at the last published tid

Status: accepted. It changes no on-disk format, no wire protocol, no public Python API and no tool. Section 4 ("The indexing queue") and the checks of sections 11 and 12, which apply the same rule, change as below. The rest of the record does not change.

A tool reads the last published tid `L`, then the queue. The queue has no snapshot: a scan gives the keys of now. So an indexer that commits between the two reads takes its key from the queue, and the plan at `L` still gives the row with its old rights. A key that moves from the failed operations back to the queue between the two scans is in neither.

1. **The order of the reads.** A call reads `L`, then the keys of both namespaces, then the generation of both (`kv_generation`, ADR 0043). When both generations are at or below `L`, the scans gave the queue as of `L`. A read sees each commit up to `L`, whole and in the order of the tids. Each commit that writes or deletes a key of a namespace writes its tid in the generation, so no commit after `L` changed a namespace before the end of its scan. A namespace that no commit wrote has the zero tid. The indexer writes the new rights and deletes its key in one commit: at `L`, the row has its new rights, or its key is in the queue.
2. **A generation above `L`.** The call reads again, from the tid. It reads the queue at most 5 times, with a pause of 1, 2, 4 and 8 ms between the reads, then fails closed. A scan sees a commit just before the server publishes its tid, and the pauses cover that time. A save is one commit of the queue, and a batch of the indexer takes up to 100 keys in one commit, so five reads in a row that each meet a commit are unlikely.
3. **The error** is "the indexing queue is behind", as for a queue of more than 10,000 keys. A lookup of the answer cache then gives a miss and keeps the entry (`unavailable`), and a store fails.
4. **An older tid.** A call as of a tid before `L` keeps its rule: the check at `L`, and the queue. Both read at the same `L`, so the call compares the generations with `L`, not with its own tid.

One function, `Call::at` of `zoe-mcp`, holds the rule, and each content tool, `answer_lookup` and `answer_store` take their tids and their queue from it. The trait `Catalogs` gains `kv_generation`, which the server answers from its store and `zoe mcp --server` with the call `kv_generation` of the extension `kv`.

### Consequences of the amendment

- A retraction through queued indexing takes effect at once, also while the indexer commits.
- A call costs two more reads of a key, and a retry only when a commit of the queue meets it.

## Amendment (ZOE-530): a queued row leaves the plan before the ranking

Status: accepted. It changes no on-disk format, no wire protocol, no public Python API and no tool. Section 4 ("The indexing queue") changes as below for `search` and `similar`. The rest of the record does not change.

A ranked tool dropped the rows of the queue from the reply. The mirror had counted and ranked them: `pending` counted a queued row whose text has no vector, and a page with fewer than `k` results told that a queued row ranks among the first `k`.

1. **The queued rows.** While the queue holds operations, the tool first sends a plan with the clauses of the principal, the filters and a clause `p` on `path` with the paths of the operations, depth -1, and the column `UID`. Both plans of the call read at its tid. Without such a row, the ranked plan stays as it is.
2. **The exclusion.** With such rows, the ranked plan gets the clause `{"k": "v", "i": "UID", "q": [], "and": false, "r": null, "not": UIDS}` after the filters. The mirror runs it before the text clause and the vector clause, so the ranking, `count`, `pending` and the page never see these rows. The clause keeps a visible row without a UID. The plan that computed `count` goes away.
3. **The bound.** A queued row without a UID, or more than 10,000 queued rows, fails the call with "the indexing queue is behind". The bound keeps the plan below the 100,000 values of a frame of the server.
4. **The second guard.** The tool still drops each queued row of the reply. A call as of an older tid excludes the queued rows too, and keeps its rules: `count` null and no `pending`.

`list_children` and `get_document` drop the queued rows before they count and before they cut the page, so they do not change.

### Consequences of the amendment

- A call of `search` or `similar` costs one more plan while the queue holds operations, and no other plan for `count`.
- An operation on a folder hides each row below it. When more than 10,000 of these rows match the principal and the filters, `search` and `similar` fail until the indexer applies the operation. A filter that leaves the folder out avoids it.
- The error tells that queued rows exist, and nothing else about them.
- The exclusion needs the index `UID` of the catalog, as the check at `L` does. A catalog whose index `UID` the mirror does not serve fails a call that meets a queued row.
