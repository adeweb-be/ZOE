# 0074. The content tools and the answer cache: a principal of tokens, the security clauses first, and answers that a lookup checks

Status: proposed. Card ZOE-393, a spike (finding: `docs/spikes/content-tools-and-answer-cache.md`; prototype: branch `spike/ZOE-393` at `ca40ca16`). This record gives the design of the content half of F20, the tools `search`, `get_document`, `list_children` and `similar` of the MCP server, with the principal that they run as, and of F37, the answer cache, with its tools `answer_lookup` and `answer_store`. It amends ADR 0028 with the options of the principal of `zoe serve` and `zoe mcp`, and the option of the bound of the cache. It changes no message of the ZEO port: the tools send the plans of `catalog_query`, with the vector clause and the passages of a reply of ADR 0073 (Q12). It declares nothing in ZOE format 5: the cache lives in memory. It adds no Python module (Q13).

## Context

F20 asks for content tools "with search, get\_document, list\_children, similar" and "principal-based security with the roles bitmap applied before ranking", accepted with "MCP conformance with the reference client" and "an anonymous principal never receives a restricted passage". F37 asks for an answer cache "stamped with their tid and cited oids, keyed by question embedding, invalidated through the feed, exposed by zoe mcp", accepted when "no cached answer [is] served after any cited object changes". The gate of phase 8 holds them as G1 (the security suite on every mode, backend and face), G6 (no cached answer after a cited object changes, and the hit rate) and G7 (conformance with the client of rmcp, content tools included).

The human decided the rows of the plan of phase 8:

- Q4 (a): the operator gives the tokens of the principal, through an option of `zoe mcp`, an option of the listener and a key of the configuration file; Anonymous is the default; a session with a principal gets the content tools only; a session without one is the ops role, and its content tools run as Anonymous; a principal does not see inactive content unless its settings say so.
- Q5 (a): the content tools run inside `zoe serve`, and with `zoe mcp --server` against a `zoe serve`, through `catalog_query`; none on a store folder or a stock ZEO server.
- Q7 (a): the cache lives in the memory of `zoe serve`, bounded, and is empty after a restart; two tools, `answer_lookup` and `answer_store`; a hit only for a principal with the same tokens, and only while each cited oid keeps its cited serial; the feed drops dead entries; the invariant of `zoe-mcp` becomes "no tool writes the store".
- Q12 (a): a vector clause in the plan of `catalog_query` and passages in its reply; no new extension.
- Q13 (a): no new Python module.

The facts of the finding (prototype on `spike/ZOE-393`):

- The mirror runs every clause of a plan but the text clause first, and gives their rows to the text clause as its filter. A plan whose first clauses are the tokens of the principal on `allowedRolesAndUsers` and `effectiveRange` at the time of the call ranks only the rows that the principal may see. An Anonymous principal got one row of three for a query whose other words only the hidden texts held, with a count of 1 and no hidden path, title or word in the reply.
- The mirror does not serve a query of an ExtendedPathIndex at depth 0 (`index_unavailable`): an exact path takes the depth 1 under its parent and a clause on `getId`, or a clause on `UID`.
- Loupe's `resolve` gives the oid and the serial of the object at a catalog path, from `root["Application"]`.
- A change of the security of a cited row that writes only the records of the catalog keeps the serial of the cited object: the follower of the commits drops nothing, and only a check of the row at the lookup refuses the hit.
- A citation checked by its UID and its path alone lets a citation with the rid of a hidden row store the passage of that row; the check of the triple of the UID, the path and the rid refuses it.
- A lookup with a hit and its checks cost 0.72 ms, and a search 0.91 ms, through HTTP on the loopback, a debug build and a catalog of three rows.
- The acceptance tests `mcp_http.rs` and `mcp_server.rs` compare the tools of an HTTP or a server session with the tools of a folder. They pass when the ops role lists the content tools only while a storage has a registered catalog.

## Decision

### 1. The principal

A principal is a set of tokens of `allowedRolesAndUsers`, as `_listAllowedRolesAndUsers` of CMFPlone gives them for a user (`user:ID`, the global roles, `user:GROUP` for each group, `Anonymous`), and a flag: it sees inactive content, or not. The tokens are kept sorted and each once. A token is 1 to 256 bytes of UTF-8 with no control character; an empty list of tokens is refused. The server reads no user and no group of a site: the operator writes the tokens.

The principal sets the clauses of each plan of a content tool (section 4). Anonymous is `["Anonymous"]`, without inactive content.

### 2. The roles of a session

- **A session with a principal** gets the content tools and, inside `zoe serve`, the two tools of the answer cache. It gets no ops tool, no prompt and no tail resource: those decode any object or show the users, the descriptions and the oids of each transaction. A call of an ops tool gets the JSON-RPC error -32602 of an unknown tool; `prompts/list` and the resources are not announced.
- **A session without a principal** is the ops role: the ops tools, the prompts and the tail of ADR 0028, and the content tools as Anonymous, without the answer cache. It lists the content tools only while a storage of the session has a registered catalog whose mirrors run; a store without one lists the tools of stdio.
- **One principal for each listener** of `zoe serve` and for each `zoe mcp` process: the principal of the options holds for every session.

### 3. Where the content tools run

- **Inside `zoe serve`**, on the listener of `--mcp-listen`. A content tool runs through the gate of `zoe-mcp` on the blocking pool, as an ops tool, never on the read pool and never in the hub. It answers its plans on the mirrors of the hub of the storage as `catalog_query` does, without the wire, within `--catalog-wait`.
- **`zoe mcp --server`** against a `zoe serve`: the same tools, through `catalog_query` of `zoe-client` on a connection that registers read-only and declares `catalog_query` and `text`, beside the connection of Loupe. A server that does not accept `catalog_query` gets no content tool.
- **`zoe mcp --path`** and a stock ZEO server: no content tool.
- The extension module links no rmcp (ADR 0035), so no content tool runs in a Plone process.

`catalog_query` is not a boundary of authorization: a client with a certificate sends any tokens and loads any record. The principal bounds the agents behind one MCP server; the certificate bounds the process.

### 4. The plan of a content tool

Each plan starts with the clauses of the principal, which no agent gives:

- `{"k": "v", "i": "allowedRolesAndUsers", "q": TOKENS, "and": false, "r": null, "not": []}`;
- `{"k": "d", "i": "effectiveRange", "t": NOW}`, `NOW` the minutes since the epoch at the call, unless the principal sees inactive content.

Then the filters, then the text clause and the vector clause of the tool. The mirror runs the clauses of the principal and the filters first, and gives their rows to the text clause and, as its prefilter, to the vector clause (ADR 0073). A tool reads a path, a title, a column or a passage only of a row of a reply of such a plan, and resolves only the path of such a row.

The filters are a JSON object with a closed list of keys:

| Filter | Value | Clause |
| --- | --- | --- |
| `portal_type`, `review_state`, `Subject`, `Language` | a string or a list of strings | `v` on the index of the same name, any of the values |
| `path` | a path of the catalog | `p` on `path`, depth -1: the subtree |

Another key, `allowedRolesAndUsers` and `effectiveRange` included, is a tool error. A catalog without the index of a filter gives the reply `f` of the mirror, and a tool error that names the filter.

A store that registers several catalogs takes the argument `site`, the path of the site, in each content tool, as several storages take `storage`; a store with one catalog takes none.

### 5. `search(query, mode, filters, as_of, k)`

- `query`: a text of 1 to 4,096 bytes. The text clause is the atom of its one word, or the union of the atoms of its words.
- `mode`: `bm25`, `vector` or `hybrid`. Without it, `hybrid` on a catalog with the vectors of its model, else `bm25`. `vector` and `hybrid` on a catalog without vectors are a tool error. The embedding of the query comes from the provider of the catalog with `Role::Query` (ADR 0072).
- `as_of`: a tid at or before the last published tid; that tid by default. The plan runs at `as_of`. When `as_of` is before the last published tid, the tool asks for `2k` rows, sends a second plan at the last published tid with the clauses of the principal and the UIDs of the rows, and keeps the rows that it gives back with the same path and rid: the rights are those of now. The result then has `count` null.
- `k`: 1 to 50, 10 by default.

The result: `tid`, `mode`, `count` (the rows that the principal sees and that match), and `results`, each with `path`, `title`, `portal_type`, `modified` (ISO 8601 in UTC), `score`, and a citation (section 9) with the passage that the reply gives for the row.

### 6. `get_document(path, as_of)`

The row at the path: the clauses of the principal, `{"k": "p", "i": "path", "q": [[PARENT, null]], "d": 1}` and `{"k": "v", "i": "getId", "q": [ID]}`. The result gives the columns `Title`, `Description`, `portal_type`, `review_state`, `modified`, `effective`, `Subject`, `Language` and `UID` (null for a column that the catalog does not have), the passages of the row as the reply gives them, and its citation. It never gives the decoded state of the object. A path without a row that the principal sees is the tool error "no document at PATH", whether a row is there or not.

### 7. `list_children(path, as_of, start, k)`

The rows at depth 1 under the path that the principal sees, sorted on `getObjPositionInParent` when the catalog has it, else on the path; `start` 0 or more, `k` 1 to 100, 50 by default. The result gives `count` and, for each child, its path, title, portal type, review state and modified date. A path with no visible child gives an empty list.

### 8. `similar(path, k, filters, as_of)`

The tool checks the seed row as `get_document` does, with the same error, then sends a plan with the vector clause of ADR 0073 seeded by the rid of that row; the seed row is not in the result. The result is that of `search`, with `mode` `vector`.

### 9. Paths, rows, oids and citations

A tool reaches a row by a plan (sections 6 to 8) and the oid of a row by Loupe's `resolve` at the tid of the call, on the target of the session. A citation holds `path`, `uid`, `oid`, `serial`, `tid`, `catalog`, `index`, `rid`, `start`, `end` and `passage`: the rid and the UID bind the row, the oid and the serial the record, the offsets and the text the passage. Offsets are bytes of the live text of the text delta (ADR 0071). Oids and tids are in ZODB form.

### 10. The answer cache

One cache for each storage of a listener of `zoe serve` with a principal, in memory, at most `--mcp-answers-memory` bytes. An entry holds the principal (its tokens and its flag), the embedding of the question, the question, the answer, the tid at which its citations held, and 1 to 32 citations, each with its passage text. Past the bound, the entries used least recently go. A restart empties it; nothing goes to disk or to a backup. The ops role and `zoe mcp --server` have no cache.

The embedding comes from the query provider of the catalog (ADR 0072). A lookup takes the nearest entry of the same principal whose cosine passes a threshold that ZOE-409 sets from the hit rate on the stand-in set. Without a provider, the key is the question with its words in lower case, and a lookup needs the same words.

**The checks at `L`**, the last published tid at the call:

1. the principal sees each cited row at `L` with its UID, its path and its rid: one plan, with the clauses of the principal and a clause on `UID`;
2. each cited oid has the cited serial at `L`;
3. each cited passage is the same slice of the live text at `L`.

Check 1 comes first, so no object and no text of a row that the principal does not see is read.

**The follower.** A task of `Http` follows the `watch` of each hub, through the gate of `zoe-mcp`, reads the oids of the new commits with `Store::written_oids` (at most 10,000 transactions in one read), and drops each entry that cites one of them; past the limit, or after a failed read, it drops every entry. The follower keeps the dead entries out of the bound; the checks give the rule of G6, so a lag of the follower never gives a stale hit.

### 11. `answer_lookup(question)` and `answer_store(question, answer, citations)`

- `answer_lookup`: the nearest entry, then the checks. A hit gives `answer`, `question`, `similarity`, `stored_at` (the tid of the store), `tid` (`L`) and `citations`. A failed check removes the entry and gives `{"hit": false}`, as a miss: the reply does not tell which citation failed.
- `answer_store`: `question` (1 to 4,096 bytes), `answer` (at most 64 KiB) and 1 to 32 citations of `search` or `get_document`. At `L`, the tool checks first that the principal sees each cited row with its UID, its path and its rid, then that each path leads to the cited oid, that the offsets give a passage of the live text, which the entry keeps, and checks 2 and 3. Each refusal is the tool error `citation N does not hold at TID`, whatever the cause. The entry replaces the nearest entry of the same principal above the threshold.

An answer goes only to a principal with the same tokens and the same flag. The server checks the citations, not the text of the answer: the text stays inside the principal that stored it.

### 12. Metrics

- `zoe_mcp_calls_total{storage, tool}` counts the content tools as the ops tools.
- `zoe_mcp_denied_total{storage, reason}`: `ops_tool` (an ops tool, a prompt or the tail in a session with a principal), `filter` (a filter outside the list), `not_visible` (a path of `get_document` or a seed of `similar` whose row exists and that the principal does not see: after a miss, the tool sends the plan again without the clauses of the principal), `citation` (a citation that `answer_store` refuses). The agent gets the same text for a hidden row and a missing one.
- `zoe_mcp_answers_total{storage, outcome}`: `hit`, `miss`, `stale`, `stored`, `refused`. `zoe_mcp_answers_dropped_total{storage}`: the entries that the follower and the bound drop. The gauges `zoe_mcp_answers_entries{storage}` and `zoe_mcp_answers_bytes{storage}`. The hit rate is `hit / (hit + miss + stale)`.

### 13. Names: the amendment of ADR 0028

| Name | What |
| --- | --- |
| `--mcp-principal`, `ZOE_MCP_PRINCIPAL`, `mcp-principal` | the tokens of the principal of the listener of `zoe serve`, separated by commas: an option, and a key of the configuration file and of `<zoe-server>`; it needs `--mcp-listen` |
| `--mcp-principal-inactive`, `ZOE_MCP_PRINCIPAL_INACTIVE`, `mcp-principal-inactive` | the principal of the listener sees inactive content: a boolean, false by default, in the same places; it needs `--mcp-principal` |
| `--mcp-answers-memory`, `ZOE_MCP_ANSWERS_MEMORY`, `mcp-answers-memory` | the bound of each answer cache, with the units of `--cache-size`, 64 MiB by default; 0 turns the cache and its tools off |
| `--principal`, `ZOE_PRINCIPAL` | the tokens of the principal of `zoe mcp`; it needs `--server`, and with `--path` it is a usage error |
| `--principal-inactive`, `ZOE_PRINCIPAL_INACTIVE` | the principal of `zoe mcp` sees inactive content; it needs `--principal` |
| `search`, `get_document`, `list_children`, `similar` | the content tools |
| `answer_lookup`, `answer_store` | the tools of the answer cache |
| `site` | the argument of a content tool on a store with several catalogs |

The invariant of `zoe-mcp` "every tool is read-only" becomes "no tool writes the store": `answer_store` writes the memory of the process.

### 14. The cards

ZOE-405 builds sections 1 to 9, 12 and 13 but the cache, with `crates/zoe-server/tests/mcp_content.rs` (G7): the client of rmcp over streamable HTTP against `zoe serve --mcp-listen`, with a principal and without, and over stdio against `zoe mcp --server --principal`, with the feature `transport-child-process` of rmcp in the dev-dependencies of `zoe-server`. ZOE-407 builds sections 10 and 11 and the metrics of the cache, with `crates/zoe-server/tests/mcp_answers.rs` (G6). ZOE-406 adds the faces of the MCP server and the cache to the security suite (G1). ZOE-409 reports the hit rate and sets the threshold.

## Consequences

- No result of a content tool holds a path, a title, a column, a passage or a count of a row that the principal does not see at the tid of the call, or no longer sees. The tests of G1 check it on each tool, mode and face.
- A content tool costs one or two plans of `catalog_query`, a `resolve` of Loupe for each row of its result, and the passages of the reply. A hit of the cache costs one plan, at most 32 loads and 32 reads of a text.
- An agent with a principal has no ops tool. An operator who needs both runs `zoe mcp --server` for the ops role beside the listener with a principal.
- A change of the security that a container gives its children takes effect on the next call, also for an answer in the cache, without a write of the cited objects.
- A restart of `zoe serve` empties the caches; the hit rate starts from zero.
- The tokens of a principal are what the operator writes. A change of the groups or the roles of the user in the site does not change them.
- The specification gets: the section "MCP server, `zoe mcp`" with the content tools, the principal and where the tools run; a new section "The answer cache"; F37 with the checks of a hit; the metrics of section 12 in "Metrics of retrieval", `zoe_mcp_calls_total` in the place of `zoe_mcp_requests_total`; the options of section 13.

## Alternatives

- **The roles of a principal from the site.** The server would read the users, the groups and the roles of PAS. That is Python state of a site, which `zoe serve` does not decode (ADR 0004), and the gateway `@mcp` will give the login of Plone. Rejected by Q4.
- **A filter after the ranking.** Rank on every row, then drop the rows that the principal does not see. The ranking, the count and the scores then depend on hidden texts. Rejected: the specification asks for the filter before the ranking.
- **`get_document` with the decoded state.** The state holds what the view of Plone hides: the workflow history and its comments, the local roles, fields with a read permission. Rejected: the decoded state is `object_get` of the ops role.
- **The cache keyed by the question alone, and a check of the rights at the lookup.** A hit for another principal would give an answer whose text the agent of the first principal wrote from what it saw. Rejected by Q7.
- **Invalidation by the feed alone.** A security change of a container writes no record of a cited object, and the follower lags the hub. Rejected: the checks at the lookup give the rule; the follower keeps the bound.
- **The cache as a named consumer of the feed with a position.** The cache is empty after a restart, so it needs no position and no row of format 5.
- **The citation checked by its UID and its path.** A citation with the rid of a hidden row would store its passage. Rejected: the check binds the rid.

## Open points

Each point gives the options and the recommendation; this draft is written with the recommendations.

- **O1. A principal for each listener.** (a) One principal for each listener and each `zoe mcp` process; (b) a principal for each client certificate, from a table of the operator; (c) a principal for each session, from a header that the client sends. Recommendation: (a). (b) can come later without a change of the tools; (c) trusts what the client says.
- **O2. The rights of an older `as_of`.** (a) The rights of now (section 5); (b) the rights of the tid. Recommendation: (a): with (b), a passage whose rights were withdrawn stays readable.
- **O3. The cache of the ops role.** (a) None; (b) a cache of its own. Recommendation: (a): an ops agent has read any object.
- **O4. The cache of `zoe mcp --server`.** (a) None; (b) a method of the wire to reach the cache of the server. Recommendation: (a): (b) changes the wire for a face that the listener already serves.
- **O5. The threshold of a hit.** (a) A constant that ZOE-409 sets on the stand-in set with the model of the runs, recorded here then; (b) an option. Recommendation: (a).
- **O6. The key without a provider.** (a) The words of the question in lower case, an exact match; (b) no cache. Recommendation: (a): the checks do not depend on the key.
- **O7. The seed of `similar`.** (a) The tool checks the seed, then sends its rid in the vector clause; (b) the tool reads the vectors of the seed and sends them. Recommendation: (a), with the form of the clause in ADR 0073: no vectors on the wire.
- **O8. A store with several catalogs.** (a) The argument `site` (section 4); (b) an option of the listener that names one site. Recommendation: (a), as `storage`.
- **O9. The default mode of `search`.** (a) `hybrid` on a catalog with vectors, else `bm25`, and the result names the mode; (b) `bm25` always unless the agent asks. Recommendation: (a): G3 asks that `hybrid` rank better than `bm25` alone, and an agent should not need to know the mode.

## What format 5 declares

Nothing. The answer cache lives in the memory of `zoe serve`.
