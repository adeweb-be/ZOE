# 0059. The catalog mirror: a base built from the index trees, a change set per commit, and `catalog_query`

Status: accepted. Card ZOE-283, a spike (finding: `docs/spikes/catalog-mirror.md`; prototype: branch `spike/ZOE-283`). It adds a wire call (`catalog_query`, extension `catalog_query`), a public Python API (`catalog_query` and `catalog_supported` of `zoe.Storage` and of `zoe.zeo.ClientStorage`, the backend `catalog` of `zoe.plone`), a durable namespace and its keys, and five keys of `zoe serve` and of `<zoe>`. It changes no on-disk format and no record. It records the decisions Q2 to Q7 of the plan of phase 6 (#597) and gives the design around them.

## Context

F17 asks for ZCatalog queries answered in Rust as of the snapshot tid of the client, with identical rids, order and counts, and the Python path for what the mirror does not cover. The gate of phase 6 asks for a five-index intersection with a sort on 1,000,000 entries under 5 ms at p99 warm (G2) and a mirror ready within 60 s of a cold start (G3). The specification ("Step 2: the mirror") gives a representation, a discovery by class, a maintenance "at `tpc_finish`, before invalidations go out", versions "with structurally shared maps and copy-on-write bitmaps" kept for a window, and "the low hundreds of megabytes" for a catalog of one million objects.

The spike built a prototype in `zoe-catalog` and measured it on `catalog-1m` (56 indexes, 53 columns, 1,000,000 entries). Its numbers are in the finding. The facts that decide this record:

- A cold build from the committed trees reads one tree per index (`_unindex`), `paths`, `uids` and `data`. It needs no other tree of an index. It took 53.3 s.
- The decode of a commit is cheap per record, but not free. The invalidation hub of `zoe serve` must never wait.
- A copy-on-write version per tid copies at least one container of each changed bitmap. For a window of 10,000 tids, the finding estimates several gigabytes; the prototype did not build it. A change set per tid holds the changed values only: 21.6 KB per commit.
- The order of a ZCatalog result depends on which of its four sort paths runs. The ties of each path follow a rule of their own (finding, "The order of ZCatalog").
- The structures take 1.52 GB at one million entries, and 1.09 GB for a stock catalog. The metadata table is the largest part.

The evidence has limits (finding, "Limits"). `generic-numbers` misses G2 with 29.0 ms at p99, because the prototype unions the postings of the 3,000 keys of a range one by one. Its fix was not measured. `navtree-depth999` takes 27 ms over 14,707 overridden rows, against 0.17 ms on the base, because the prototype parses the path of each such row at each step. The build peaked at 15.2 GB of resident memory and left 11.7 GB for 1.5 GB of structures. The build of section 2 was not measured. The cold build ran once, with 22 threads. `xlarge` and the B5 runs did not run. The commits are synthetic, and the costs of the wire are estimates: the prototype has no server.

### Terms

- **Registration key**: the key of one catalog in the durable namespace of section 1. It is not the `register` of a ZEO connection.
- **Row**: one entry of the catalog in the mirror, one rid of `paths`. The row number is the rank of the rid. A row is not a record.
- **Base**: the structures of a mirror as of one tid. A base never changes. It is not the base store of a fork.
- **Change set**: what one commit changed in the mirrored trees: the old and the new value of each changed row of each tree. It is not a delta record.
- **Overrides** of a version: the value at its tid of each row that a change set after the base changed.
- **Rebase**: the build of a new base from the base and the change sets. It is not the fold of the log.
- **Mirror window**: how far back the change sets let a query reach. It is not the window of queued indexing.
- **Transaction overlay**: the records that a transaction changed and did not commit, sent with a query. It is not the overlay of `zoe.kv`.
- **Test storage**: a `DemoStorage` over a ZOE storage, at any depth of a stack, as in the test layers of plone.app.testing.

## Decision

### Decisions of the human

1. The specification states the memory of a mirror: about 1.1 GB for a stock catalog of 1,000,000 entries, and 1.5 GB with the indexes of `xlarge`. N6 counts `catalog-memory` as a term of its bound, and the default stays 2 GiB (section 6).
2. The throwaway mirror of the mode `compare` (Q7) runs on a test storage only. A ZOE store uses the real mirror (section 9).
3. `catalog-1m` stands for `xlarge` in this card, as it does for G2 and G3. The probe of ZOE-292 records the inventory of the B5 runs.
4. The durable namespace keeps the name `zoe.catalog` (section 1). The store reads it, and only `zoe.plone` reads the namespaces `zoe.plone.*`.
5. The miss of `generic-numbers` gets no new spike. ZOE-286 builds the rule that the finding calls for (finding, "Queries"), sets its threshold by cost, and tests it, and `just bench catalog` (ZOE-299) proves G2.
6. ZOE-292 adds a replay of the synthetic B5 query log in the mode `compare` on a ZOE store, with commits during the replay. So G1 covers the change sets, the rebase, the mirror window and the wire.

### 1. Registration (Q3)

The backend `catalog` of `zoe.plone` registers the catalog of each Plone site. It finds the sites as queued indexing does (ADR 0047): at the top of the Zope root in the root database, and at or just below each mount point in a mounted database. For each site, it writes one registration key to the durable namespace `zoe.catalog` (ADR 0043) of the store that holds the catalog. The key is the 8 bytes of the oid of the `Products.ZCatalog.Catalog.Catalog` object, the `_catalog` of `portal_catalog`. The value is empty. Each plan gives the path index and its physical path (section 8), so a rename changes no key.

`install()` writes the keys. At each open of a database (`IDatabaseOpenedWithRoot`), an instance with the backend writes the missing keys of the catalogs that it finds and removes the other keys. A site created later writes its key in the transaction that creates it. A site deleted removes its key. A read-only storage writes no key. `uninstall()` gives the stock search back in the process. It removes, in a transaction of its own, the keys of the catalogs of the databases that the process has open. The way back of a site: run `uninstall()` in one instance, then remove the option from every instance (#597, Q3). On a test storage, the keys go to the overlay of `zoe.kv` (ADR 0047, section 9), so the ZOE store under it never sees them.

Amendment (ZOE-446): a site can be inside a folder, such as `/folder/site`. The search of the sites does not find it at its place, and no open walks the tree of the folders. These rules keep its key:

- An open keeps each key whose oid loads a `Catalog`. It removes only a key whose oid has no record, such as the oid of a catalog that a pack removed, or is an object of another class. An error of the storage removes no key. An open that changes no key commits nothing.
- The import of `zoe.plone:text` (ADR 0060, section 14) writes the key of the catalog of its site when it is missing. So it registers a site inside a folder that is older than the backend, and a new import repairs a site whose key is lost.
- The backends `catalog`, `security`, `indexing` and `reindex` share one search of the sites, `zoe.plone._sites`: the top of the Zope root, each mount point and the objects just below it, then the site of each registered catalog that is at another place. The first path of that catalog leads to the site. So `uninstall()` also refuses while a site inside a folder holds a `ZoeTextIndex`. The search does not find the site of a catalog without an entry; its key stays all the same.
- Each store holds the keys of its own catalogs. Two databases can hold two catalogs with one oid.

The costs: when an instance without the backend deletes a site, the key and the mirror stay until a pack with garbage collection removes the catalog and an instance starts after it. The other choice, to remove a key whose site the search does not find, costs more: each text search of a live site then fails with `Unavailable`. A site inside a folder that is older than the backend, with no `ZoeTextIndex`, gets no key: its searches run in Python. After `uninstall()`, a new `install()` does not find a site inside a folder.

The store reads the namespace at its open, and after each commit that writes it. A new key starts a build. A removed key drops the mirror. When the oid of a key does not load as a `Catalog`, the catalog gets no mirror (`refused`), and the store logs it once. There is no scan of the store and no build on a first query. Amendment (ZOE-318): a refused catalog stays refused until the next open of the store, or until its key leaves the namespace; the repair `zoe.plone.catalog_repair`, with the view `@@zoe-catalog-repair`, mends the damage of a refused catalog or index in the catalog itself, and the mirror does not change.

### 2. The build

A mirror builds in the background after the open of the store, so `/readyz` and N7 do not wait for it. The build reads as of the last tid at its start: `paths`, `uids`, the record of each index with its `_unindex` tree and its `_length`, and `data`. It reads no `_index` tree: each index makes its sorted keys and postings from `_unindex`.

- When `uids` is not the inverse of `paths`, or the decoder refuses a record of `paths`, `uids` or `data`, the catalog gets no mirror (`refused`). When the decoder refuses a record of an index, only that index is unavailable (`index_unavailable`). A guessed value is never served.
- The build uses a pool of as many threads as the machine has hardware threads. A process builds one mirror at a time. The pool loads and decodes the nodes of a tree, and the structures of a tree build beside the walk of the next tree.
- The build decodes each value straight into the structure of its index. It keeps its transient values in arenas that it frees whole when the structure is built.
- Amendment (ZOE-322): the intermediates of a build do not outlive their phase. The table builds from `data` before the walks of the indexes start. Each thread of the walk of `data` keeps the distinct cells of each column once, and a grid keeps the code of each cell of each row. The distinct cells of a thread become an arena of their column with no copy, or are freed when an earlier thread holds them. So no collected copy of `data` stays during the walks of the indexes. A thread of the walk of an index keeps each str key once, and hands its values over after the bucket that brings them to 65,536 pairs or more, so no thread grows a large buffer of its own. A KeywordIndex lays out the keys of each row from the sorted pairs, with 4 bytes for each pair beside them.
- The peak of a build comes near its end: the mirror, the transient values of the last indexes, and the memory that the allocator of the C library keeps after the frees of the build. The bound of section 6 counts the bytes of the structures, not that memory. With 16 build threads and a page cache of 16 MiB, the peak resident memory (`VmHWM`) of the process grows by 1.7 times `zoe_catalog_mirror_bytes` on a synthetic catalog of 200,000 entries (174 MiB), and by 1.6 times on a production copy of a Plone 6 site of 250,000 entries (526 MiB); before the amendment, 4 times. More build threads keep more memory: 2 times with 22 threads on the synthetic catalog. `python/zoedb/tests/test_mirror_rss.py` checks at most 2 times with at most 16 threads.
- The commits during a build stay in the store. When the base is ready, the mirror reads the commits after its tid through the transaction index and applies them in tid order. Then the mirror is ready.

Until the mirror is ready, each query takes the Python path (`not_ready`). `zoe_catalog_mirror_ready` and `zoe_catalog_mirror_build_seconds` report the build.

### 3. The structures of a base

The rows of a base are the rids of `paths` in ascending order as signed 32-bit ints, the order of ZCatalog's `IISet`. So a row number orders as the rid, and every bitmap holds row numbers. The rank of a key is its position among the distinct keys of its index, so a sort compares integers.

- FieldIndex, DateIndex, UUIDIndex, BooleanIndex: the distinct keys in ascending order (a vector of ints, an arena of strs, or the values), the rows of each key (one row inline, or a roaring bitmap), the rank of the key of each row, and the bitmap of the indexed rows.
- KeywordIndex: the same keys and postings, and the ranks of each row.
- DateRangeIndex: `since` and `until` of each row, and the rows sorted by each.
- ExtendedPathIndex: the components and the rows of each (component, level), the rows that end at each level, the rows of each parent path, the rows sorted by path, and `_depth`. These structures are not a trie. Amendment (ZOE-503): the base keeps no rows sorted by path.
- The metadata table: for each column, the code of each row (1, 2 or 4 bytes) and the encoded distinct cells.
- The path of each row, from `paths`.

### 4. Versions and the mirror window

Each commit adds one change set. For a row of `data`, the change set holds only the changed cells. A version at tid `t` is the base and its overrides. A query applies each clause to the base, then to the rows of the overrides, so the overrides cost in proportion to their rows. The copy-on-write version per tid of the specification is not built (alternative 1).

A change set leaves the mirror window when 10,000 newer change sets exist, or when it is older than 10 minutes: `catalog-window-tids` and `catalog-window-seconds`. The mirror drops a change set outside the window when a base holds it. A query at tid `t` is served when each commit after `t` has its change set in the mirror. So a query at the last tid is always served, on an idle store too. Other queries take the Python path (`outside_window`).

When the overrides of the last tid hold more than `catalog-rebase-rows` rows (default 20,000), the mirror rebases in the background. A rebase builds a new structure for each index and each column that the change sets touched, one at a time: 0.2 to 2.0 s for an index at one million entries. The new base shares the other structures with the old base. It replaces the old base when its last structure is ready. The old base stays until its last query ends. The change sets keep their old values, so a version before the new base is the new base with the old values of the change sets after `t`.

### 5. The maintenance point

The mirror applies each commit after its publication, in tid order, in a thread of the mirror. In `zoe serve`, the thread follows the invalidation hub. In the process, `tpc_finish` hands the commit to the thread after its callback. The thread starts at the open of a store whose namespace holds a registration key, never at import. The publication of a commit does not wait for the mirror. A query whose snapshot holds a commit that the mirror has not applied waits for it, at most `catalog-wait` (default 1 s). Past it, the query takes the Python path (`lag`). `zoe_catalog_mirror_lag_tids` reports the distance.

To apply a commit, the mirror looks up each record of the commit in its map of the oids of the mirrored trees. It decodes the records that it owns. It registers the new buckets that a changed inner node names. It compares the items of each changed bucket with the rows of the old key range of the bucket. A record of another object costs one lookup.

Some commits change what the mirror reads: a new root of a mirrored tree (a new `_unindex`, `paths`, `uids` or `data`, as `manage_catalogClear`, `clearFindAndRebuild` and `clearIndex` write), or a change of the `Catalog` object or of the record of an index (`addIndex`, `delIndex`, `addColumn`, `delColumn`). After such a commit, the mirror is stale: the queries at its tid and later take the Python path (`stale`). A stale mirror starts a rebuild in the background: the shadow rebuild of ZOE-303 (Q12), which builds the structures of the changed trees beside the base and swaps them in. Amendment (ZOE-303): the scope of a stale mirror is the changed structures. During the shadow rebuild, a query before the stale commit reads the old base; a query at its tid or later takes `stale` only when it reads a changed structure, and every other query stays native. After the swap, a query before the stale commit that reads a changed structure takes `outside_window`. The bound of section 6 counts the copy of the shadow rebuild, which holds only the changed structures. A commit that changes the rows (a new `paths` or `uids`, as `manage_catalogClear` and `clearFindAndRebuild` write) would need a second whole base: the mirror drops its base and builds again (section 2), and its queries take `not_ready` before the stale commit and `stale` from it until the build ends. So does a shadow rebuild whose copy does not fit under the bound, and a shadow rebuild that fails for another reason.

### 6. The memory bound (Q2)

Each store has a bound for its mirrors: `catalog-memory` in the configuration of `zoe serve` and in `<zoe>`, default 2 GiB. The bound counts:

- the bases, the change sets of the window, and the map of the oids of the trees;
- the transaction overlays of the queries that run;
- the transient memory of a build, as the bytes of its structures (section 2);
- the second copy of the structures that a rebase or a shadow rebuild makes. Both make one structure at a time, so this copy is at most the largest structure: 148 MB for `object_provides` and 102 MB for the column `Description`, at one million entries.

At the bytes of the finding, the default holds one catalog of 1,000,000 entries with the indexes and columns of `xlarge` (1.52 GB), a window of 10,000 change sets (about 216 MB) and the room of a rebase (about 150 MB): about 1.9 GB of 2.15 GB. It does not hold two stock catalogs of that size: 1.09 GB each, 2.19 GB together.

A build, a rebase or a growth that would pass the bound drops the mirror of the store that answered a query least recently. `zoe_catalog_mirror_drops_total` counts the drop, and the queries of that mirror take the Python path (`dropped`). A dropped mirror builds again at the next open of the store, or when an uninstall frees its room.

N6 bounds the resident memory of a server by its configuration. The mirrors add one term to that bound: `catalog-memory` for each store with a registered catalog, beside `cache-size` and the log. The page cache of the store (`cache-size`) is a term of the resident memory in `zoe serve` and in the process alike: the reads of a build fill it. An in-process store takes it from `cache-size` of `<zoe>` or `cache_size` of `zoe.Storage`. The test of N6 (a store of 100 GB under a limit of 2 GB) registers no catalog. A server with one mirror at the default needs a limit 2 GiB higher.

### 7. What the mirror serves, and the reasons of a fallback

Served: the clauses of FieldIndex, DateIndex, UUIDIndex and KeywordIndex (`query`, `range`, `operator`, `not`), BooleanIndex (`query`), DateRangeIndex (`query`) and ExtendedPathIndex (`query`, `level`, `operator`, `depth`, `navtree`, `navtree_start`); a sort on one or several FieldIndex, DateIndex or UUIDIndex, with `sort_order`, `sort_limit`, `b_start` and `b_size`; a sort on one GopipIndex with an order clause (the amendment of ZOE-302), or split, the mirror for the filter and the hook for the sort (the amendment of ZOE-311); a query without sort. Each answer gives the rids in the order of ZCatalog, the length of its lazy result and `actual_result_count`.

A query takes the Python path, whole, with one of these reasons:

| Reason | When |
| --- | --- |
| `unsupported` | the storage does not serve `catalog_query`: a stock ZEO client, the asyncio mode of `zoe.zeo.ClientStorage`, a test storage, an older server |
| `not_registered` | the store has no registration key for the catalog |
| `refused` | the build refused the catalog (sections 1 and 2) |
| `index` | an index of the query is of another class: ZCTextIndex, DateRecurringIndex, any add-on index |
| `option` | an option that the plan does not carry, such as `usage` |
| `and_range` | a range with the operator `and` |
| `sort` | a sort on another index (ExtendedPathIndex, a GopipIndex among several sort indexes), `merge=False`, a `sort_limit` of 0, or several sort indexes on the path of ZCatalog that iterates the index |
| `transaction` | the transaction changed records before ZOE-291 merged: the interim rule of ZOE-286 (section 8) |
| `too_large` | the plan and the transaction overlay pass the cap of a call (section 8) |
| `plan` | the server does not know a key or a kind of clause of the plan: a client newer than the server (the order clause of ZOE-302, the text clause of ADR 0060) |
| `date_range_order` | a row of the result has no entry in a DateRangeIndex of the query: ZCatalog's answer then depends on the order of its plan, which it learns from timings |
| `index_unavailable` | the decoder refused a record of an index of the query |
| `overlay` | the server could not read a record of the transaction overlay |
| `not_ready`, `dropped`, `stale` | the mirror is building, was dropped, or met a commit that it cannot follow (section 5) |
| `outside_window`, `lag` | a commit after the tid of the query has no change set in the mirror, or the mirror did not reach the tid in time |

The client decides the reasons that it sees in the query: `unsupported`, `index`, `option`, `and_range`, `sort`, `transaction` and `too_large`. The server decides the others. `zoe_catalog_fallbacks_total{reason, side}` counts each one, with `side="client"` or `side="server"`. The client counts in its own process, where `zoe.plone` counts (ZOE-286). The table is a contract: the differential suite (ZOE-292) counts each reason. Amendment (ZOE-503): nothing gives the reason `transaction`, and the reasons `unsupported`, `option`, `and_range`, `sort` and `overlay` come from both sides. [The reasons of the Python path](../reference/python-api.md#the-reasons-of-the-python-path) gives the side of each reason.

### 8. The plan, the reply and the transaction overlay on the wire

The extension `catalog_query` adds one call, `catalog_query(catalog, tid, plan, overlay)`. `catalog` is the 8 bytes of the oid of the `Catalog` object. `tid` is 8 bytes, and it is exclusive, as the tid of `loadBefore`: the answer is the version of the last commit before it. The hook gives the start of the snapshot of its Connection. The call runs on the read pool, outside the transaction of the connection, and takes a turn of its connection, as `kv_get` does. A wait for the mirror (`catalog-wait`) holds its thread of the read pool.

The client builds `plan` with ZCatalog's own `IndexQuery` and the conversion of each index (`_convert`, `_convertDateTime`), so the keys reach the server in the form of the index (Q4):

```text
plan    = {"c": [clause...], "s": [[index, reverse]...], "l": sort_limit | nil,
           "bs": b_start, "bz": b_size | nil, "cols": [column...] | nil, "rn": count}
clause  = {"k": "v", "i": index, "q": [value...], "and": bool,
           "r": [min | nil, max | nil] | nil, "not": [value...]}
        | {"k": "b", "i": index, "q": bool | nil}
        | {"k": "d", "i": index, "t": minutes | nil}
        | {"k": "p", "i": index, "q": [[path, level | nil]...], "lv": level, "and": bool,
           "d": depth, "nt": bool, "ns": navtree_start, "ip": [component...]}
value   = nil | bool | int | float | str | [value...] (a tuple)
reply   = {"tid": tid, "r": rids, "n": len, "a": actual_result_count,
           "rows": [[cell...] | nil...] | nil, "paths": [path...] | nil}
        | {"tid": tid, "f": reason, "why": text}
rids    = bin: each rid as a signed 32-bit big-endian int
overlay = nil | [[oid, pickle]...]
```

- A range clause has an empty `q`. Its `r` gives the lowest and the highest key, both included, and nil for an open end: the `min` and the `max` of the `range` of ZCatalog.
- `r` of a reply holds the rids of the batch in order with `bz`, else every rid of the result, after `l`.
- `rows` and `paths` cover the first `rn` rids of `r`, with the cells of the columns `cols`. The client gives `b_size` as `rn`, or a page of its own when the query has no `b_size`. A `LazyMap` makes a brain past these rows with the stock `Catalog.__getitem__`, which loads the bucket of `data`.
- A cell is msgpack: nil, bool, an int of 64 bits, float, str, bin, an array for a tuple, a map for a dict, and three ext types: `Missing.Value` (ext 1, empty), `DateTime` (ext 2: `_micros` as int64, the naive flag, the name of `_tz`), `Message` (ext 3: the msgpack array of the arguments of its `__reduce__`). A row with a cell of another type (a list, a `datetime`, a `set`, an instance, a larger int) comes as nil, and the client makes its brain with the stock `__getitem__`.
- The reply has no scores. ADR 0060 adds them, with the text clause.
- Amendment (ZOE-654): the mirror writes each value of a cell in its shortest msgpack form. So the bytes of a row in the mirror are the bytes of the row in the reply: the server puts them into the frame, and the native client gives them to the reader of the row. Neither side makes a tree of values from the rows. The form of the reply does not change.
- Amendment (ZOE-302): the key `o` of a plan is the order clause of a sort on a GopipIndex: the amendment at the end of this record.
- Amendment (ADR 0060, section 12): a plan holds at most one text clause, `{"k": "t", "i": index, "q": node, "lg": [language...] | nil, "cl": [index...], "st": [staged...], "set": settings | nil}`. The mirror runs the other clauses first and gives the rids of their result to the text index of the catalog. The reply gets `sc`, the integer score of each rid of `r` as a signed 32-bit big-endian int in one bin, when the plan has a text clause and no sort; with a sort, the hits of the text clause are a set in the order of the sort. A failure of the text clause gives the error form `{"tid": tid, "e": error, "why": text}`, with `unavailable`, `packed`, `cleared`, `corrupt` and `too_large`. A text clause of another form makes the plan malformed: `ValueError`.
- Amendment (ADR 0073, section 6): a plan holds at most one vector clause, `{"k": "e", "i": index | nil, "q": text | nil, "seed": rid | nil, "m": "vector" | "hybrid" | "bm25", "n": depth | nil, "ps": passages | nil, "c": constant | nil, "st": [staged...] | nil}`. The other clauses of the plan run first; their rows are the prefilter of the vector side and the filter of the text side. The reply gets `"ps": [[passage...]...] | nil`, the passages `[index, number, start, end, score | nil, text]` of each of the first `rn` rids of `r`, `"pd": pending | nil`, the pending count in the modes `vector` and `hybrid`, and `"vx": reason | nil`, the reason (`unavailable` or `lag`) of a failure of the vector side in the mode `hybrid`. The error form gains `lag`, `no_vector` and `unsupported`. A vector clause of a bad form gives the fallback `f: plan`, as a server that does not know the clause gives. Section 6 of ADR 0073 gives the modes, the order, the fusion and the failures.

The transaction overlay (Q6) is the records that the transaction changed in the database of the catalog:

- the pickles of the objects that the connection registered;
- the records in the savepoint storage of the connection that no registered object replaces;
- the new objects that they reach (the buckets of a split, a new treeset). A new object that no savepoint stored has no oid yet, so the client names it with a provisional oid: the high bit set, then a counter of the transaction.

The client sends every such record, with no filter. The server keeps the records of the trees that it mirrors, and a record of another oid costs one lookup (alternative 5). The server reads the overlay as it reads a commit (section 5), over the version at `tid`, for this query only. The overlay never enters the change sets. The client pickles the overlay again for each search (alternative 6).

A call holds at most 50,000 msgpack values and 16 MiB, under the limits of a frame of the server (100,000 values, `max-frame-size`). A larger plan or overlay takes the Python path (`too_large`). Until ZOE-291 merges, the client sends no overlay: a search in a transaction whose connection holds a registered object or a savepoint record takes the Python path (`transaction`).

### 9. The Python API

- `zoe.Storage.catalog_query(catalog, tid, plan, overlay=None)` and `zoe.zeo.ClientStorage.catalog_query(...)` take the arguments of section 8: `catalog` and `tid` as 8 bytes, `plan` as a dict, `overlay` as a list of `(oid, pickle)` pairs of bytes, or `None`. The reply is a dict, with `r` as a list of ints. A plan that does not have the form of section 8 raises `ValueError`; over the wire, the connection stays open. An unknown key or kind of clause gives the reply with `f` (`plan`). The call releases the GIL, as every core call does.
- `catalog_supported()` of both storages tells if the storage serves `catalog_query`: always for `zoe.Storage`, and for `zoe.zeo.ClientStorage` when its server accepted the extension. The hook reads it with `getattr`, as `zoe.kv` reads `kv_supported()`. The asyncio mode of `zoe.zeo.ClientStorage`, a stock ZEO client and a test storage have no such call (`unsupported`).
- `zoe.plone.catalog` is the opt-in backend `catalog` (`ZOE_PLONE_BACKENDS=catalog`, or `zoe.plone:catalog.zcml`), with `install()`, `uninstall()` and `installed()` (Q5). It hooks `Catalog.search`, as `collective.solr` does. It builds the plan, sends it with the transaction overlay, and gives a `LazyMap` of brains in the order of the reply. For a refusal, or for a query that it cannot type, it runs the stock search.
- The modes: `on`, the default once installed, and `compare`. `compare` also runs the stock search, logs and counts each difference, and returns the stock result. `ZOE_PLONE_CATALOG_MODE` gives the mode of a process (Q5).
- On a test storage, in `compare` mode, the backend builds a throwaway mirror for each search (Q7). The build of section 2 reads the test storage at the snapshot of the Connection, then reads the transaction overlay as section 8 does. The mirror answers the one search and is dropped. A private function of `zoe._zoe` builds it: it is no public API. In mode `on`, a test storage has no mirror, and the backend runs the stock search. A ZOE store uses the real mirror in both modes.

### 10. Named storages and mounts

Each named storage of `zoe serve` and each store of the process keeps the mirrors of the catalogs that its namespace lists, under its own bound. A mounted database is a store of its own, so its catalog has its own key and its own mirror.

### 11. Metrics

`zoe_catalog_queries_total{path=native|python}`, `zoe_catalog_query_latency_seconds`, `zoe_catalog_mirror_ready`, `zoe_catalog_mirror_build_seconds`, `zoe_catalog_mirror_lag_tids`, `zoe_catalog_fallbacks_total{reason, side}`, and `zoe_catalog_mirror_bytes`, `zoe_catalog_mirror_drops_total`, `zoe_catalog_overlay_records`.

## Consequences

- The build cards change the specification and the reference. This record does not. The changes:
  - "Step 2: the mirror": the scope (the GopipIndex sort waits for ZOE-302); the representation of section 3, with no trie (the titles of ZOE-288 and ZOE-304 name one); discovery by registration; maintenance after publication; versions as a base, change sets and a rebase, and the rule of the mirror window; the overlay of `catalog_query` and the form of its reply; the memory line, which states about 1.1 GB for a stock catalog of 1,000,000 entries and 1.5 GB with the indexes of `xlarge`.
  - N6 and the paragraph on the memory of a server in "Server mode": `catalog-memory` is a term of the bound, for each store with a registered catalog.
  - The correctness line of "Step 2: the mirror" and "Testing of the catalog": the replay of the synthetic B5 query log in the mode `compare` on a ZOE store, with commits during the replay (ZOE-292).
  - "Extension negotiation", the naming row of the protocol extensions, the method table of "Server mode" and `docs/reference/protocol.md`: `catalog_query`.
  - The table of the Python surface and `docs/reference/python-api.md`: `catalog_query` and `catalog_supported`.
  - The five keys `catalog-memory`, `catalog-window-tids`, `catalog-window-seconds`, `catalog-rebase-rows` and `catalog-wait`, in `<zoe>`, in the flags and the configuration file of `zoe serve`, and their `ZOE_*` twins; `ZOE_PLONE_CATALOG_MODE`; their pages of `docs/reference/`.
  - "Metrics of the catalog" and `docs/reference/metrics.md`: the metrics of section 11.
  - The text of the backends of `zoe.plone`: the backend `catalog`.
  - `crates/zoe-catalog/CLAUDE.md`: the registration, the bound and the transaction overlay.
  - `CONTEXT.md`: the terms of this record. It is outside the scope fence of ZOE-283.
- ZOE-286 takes the interim rule over the registered objects and the savepoint records. ZOE-291 takes the savepoint records and the cap of a call, and no reuse of pickles. ZOE-303 is the way back from `stale`.
- `zoe-catalog` depends on `zoe-pickle`, `zoe-wire` (the scan of the bytes of a reply) and `roaring`, and reads the store through the read API of `zoe-core`. It stays synchronous. It starts its threads at the open of a store, never at the load of a module.
- A site gets native answers only after its mirror is built. The build time is the time to native answers after a cold start.
- The Plone suites run on test storages, so `compare` mode runs the throwaway mirror there. It covers the build and the read of a transaction overlay. It does not cover the change sets, the rebase, the mirror window or the wire. The replay of ZOE-292 on a ZOE store covers them.

## Alternatives

1. **A copy-on-write version per tid, as the specification says.** Each version copies the container of each bitmap that a commit changes, up to 8 KB: up to about 800 KB for the reindex of one object, so an estimated several gigabytes for 10,000 versions. The change sets keep the changed values only: 21.6 KB per commit in the measures.
2. **The maintenance before invalidations go out.** It adds the apply of each commit to its publication, in the hub that must never wait: 0.9 to 1.2 ms for an edit, 2.9 to 4.9 ms for a creation, 9.3 to 13.2 ms for a batch of the indexer (p50 to p99, finding).
3. **A build from the `_index` trees.** It reads the IITreeSets of every key, more records than `_unindex`, and still needs `_unindex` for the sort.
4. **A persisted snapshot of the mirror.** A format change; the cold build meets 60 s without it (53.3 s at one million entries).
5. **The client sends only the records of the catalog.** The client would need the set of the oids of the catalog; the server already has it.
6. **The client keeps the pickles of a transaction between two searches**, while no call of `catalogObject`, `uncatalogObject` or of the schema came between them. A savepoint moves the registered objects to the savepoint storage. `manage_catalogClear`, `clearIndex` and a direct call of the `index_object` of an index change the catalog without these calls. A resend costs 0.4 to 5.7 ms of pickling (finding).
7. **A rebase that builds a whole new base.** It holds two copies of the base at once: about 3 GB for the catalog of `xlarge`, over the default bound.

## Amendment (ZOE-302): the order clause

Status: accepted. It adds the key `o` to the plan of section 8, a change of the wire protocol, and a sort on a GopipIndex to section 7. It changes no record, no on-disk format and no public Python API. "Order" and "positions" are the words of ADR 0052, section 1.

`GopipIndex` of plone.folder stores nothing. At a sort, its `documentToKeyMap` splits the path of each rid of the result, from `paths`, at its last `/` into a parent and an id. When the result has one parent, it finds that container from the Zope root and gives each rid the place of its id in `getOrdering().idsInOrder()`, or in `objectIds()` for a container without `getOrdering`. With several parents, it asks `getObjectPosition` of each container, which reads the positions. So a listing of one folder of `DefaultOrdering` reads one record: the order, the `PersistentList` that `_order()` gives. In the inventory of ZOE-283, 1,105 of the 2,322 searches that sort on `getObjPositionInParent` have one path at depth 1; 934 have depth 3 (the navigation) and 234 have `navtree`, and these stay on the Python path.

1. **The clause.**

   ```text
   plan  = {..., "o": order}
   order = {"i": index, "oid": oid, "p": path}
   ```

   `i` is the GopipIndex, and `s` is `[[i, reverse]]`. `oid` is the 8 bytes of the oid of the order of the container. `p` is the path of the container, as the parent of a path of `paths`: `/` and its components, such as `/plone/news`. The client puts `o` in a plan only for such a sort. A plan with `o` whose `s` is not `[[i, bool]]`, or whose `oid` is not 8 bytes, is malformed (`ValueError`). An `o` that is not a map gets `plan`: a form of the clause that this version does not know. `o` is a key of the plan: not a clause of `c`, because it filters no row, and not a third item of the sort, because an older server reads a sort of three items as a malformed plan. A server that does not know `o` replies `plan`, and the client takes the Python path.

2. **The read of the order.** At each query with `o`, the mirror reads the record of `oid` before the tid of the plan, as `loadBefore` does, or takes it from the transaction overlay (point 4), and decodes it. It keeps nothing of the order across queries: no change set, no entry in its map of oids, no term of the bound. The record is a `persistent.list.PersistentList` whose state holds the list `data`; an item that is not a str keeps its place and names no row. A record that does not load before the tid (none, a deletion, a revision that a pack removed), that is larger than 16 MiB, or that does not decode as such, gives `index_unavailable`. The mirror reads an order only at the oid of the plan, before the tid of the plan, or from the overlay of the query.

   The measures, with ids of 17 to 18 bytes written as `DefaultOrdering` writes them, on a ZOE store: at 300 items the order is one record of 7,444 bytes (the positions: 9 records, 8,713 bytes), its `loadBefore` from Python takes 0.6 µs, and its decode with `zoe-pickle` 87 µs (the tree 61 µs, the heap 22 µs, the map of the ids 4 µs). At 10,000 items: one record of 283,211 bytes (the positions: 308 records, 316,768 bytes), 18.7 µs, and 3.4 ms (1,662, 1,553 and 145 µs). So the order costs a listing about 0.1 ms at 300 items and 3.4 ms at 10,000 items, under the 5 ms at p99 of G2. A structure kept across tids with the change sets saves the decode of an order that did not change, but it needs a first read anyway, the oids of the listed folders in the map of the mirror, their change sets in the window and the rebase, and a term of the bound.

3. **The sort.** The mirror makes the map of `documentToKeyMap` step by step. It takes the rows of the result in the order of rids and splits the path of each row in the version at its last `/`. A row whose parent is not `p` gives `sort`: the result has several containers. Each row goes into a map under its id, and a later row replaces an earlier row of the same id. Each item of the order then gives its place, from 0, to the row of its id: a later place replaces an earlier one, and the rid 0 gets no place (`if rid:`). So no two rows share a place, and the sort has no ties. The sort takes the paths of `sortResults` that the mirror takes for one FieldIndex, with the place as the key: `_sort_iterate_resultset`, `_sort_nbest` for a reverse sort and `_sort_nbest_reverse` for an ascending one, never the path that iterates the index, since `len()` of a GopipIndex is 2**31 - 1. A row without a place leaves the result and `actual_result_count`. `sort_order`, `sort_limit`, `b_start` and `b_size` act as section 7 gives. A batch past the middle of the result takes the other end, and that rule counts the rows without a place in the length of the result, as `sortResults` does. The mirror serves `o` only when `i` is a `plone.folder.nogopip.GopipIndex` in the version; else `sort`.

4. **The overlay.** When the transaction overlay of the query holds a record of `oid`, the mirror decodes that record and does not read the store. The client sends every record that the transaction changed (section 8). So a move, a creation, a rename or a delete in the container, which writes the order, reaches the mirror, and the listing gives the order of the transaction. The rows and their paths come from the version with the overlay, as for each query. The order is one record, so it needs no shape. A record of the order in the overlay that does not decode gives `overlay`.

5. **The hook.** It puts `o` in the plan for a sort on one index of the class `plone.folder.nogopip.GopipIndex`, alone, when:

   - the plan has one path clause, with one path, the level 0, `depth` 1 and no `navtree`; `p` is that path without its empty components;
   - the container, found as `documentToKeyMap` finds it (`plone.folder.nogopip.traverse` from `getPhysicalRoot()` of the `ISiteRoot` utility), has `getOrdering`, and its ordering is a `DefaultOrdering`, the class itself;
   - `_order()` of the ordering, which `idsInOrder` copies, is a `PersistentList`, the class itself, with an oid, in the Connection of the catalog.

   Else the search takes the Python path with `sort`: the GopipIndex among several sort indexes; several paths, another level or depth, `navtree`, or no path clause; a container that does not traverse, has no `getOrdering`, or has another ordering (`unordered`, `partial`, an add-on); no order, an order of another class (a plain `list`), an order without an oid (new in the transaction, before a savepoint), or an order in another database (below a mount point). A `ConflictError` of these steps goes to the caller. Another exception gives `sort`, and the stock search answers or raises as it does. On a reply with `f`, the hook runs the stock search (section 7). The throwaway mirror of a test storage reads the order through its `load`, as it reads the trees.

6. **The reasons.** Section 7 then serves a sort on one GopipIndex with an order clause. No reason is new: `sort` covers a sort on a GopipIndex that this amendment does not serve, on both sides; `index_unavailable` an order that does not read; `overlay` an order of the overlay that does not decode.

Alternatives:

- **The positions of the container, which Q11 names.** `documentToKeyMap` reads them only for several containers. For one container it reads the order, and the two can differ (ADR 0052: a merge of the order alone leaves `pos` wrong); then only the order gives the answer of the Python path. The positions are a tree, 308 records at 10,000 items, and their read over the overlay needs the shapes of their nodes.
- **The order kept across tids with the change sets** (point 2).
- **The ids of the order in the plan.** It serves every ordering and needs no read on the server. But a folder of 10,000 items sends 10,000 values and about 184 KB at each search, and the client copies the order and counts the values of the plan in Python at each search.
- **Several containers.** They need the positions of each container; a later card.

## Amendment (ZOE-311): the order over several containers

Status: accepted. Card ZOE-311, a spike (finding: `docs/findings/order-over-several-containers.md`). It adds to section 7 a sort on a GopipIndex over several containers, which the mirror filters and the hook sorts. It changes no key of the plan, no reply, no record, no on-disk format and no public Python API. "Order" and "positions" are the words of ADR 0052, section 1. The amendment of ZOE-302 does not change. Built in `zoe.plone.catalog`; its acceptance test is the class `SplitTests` of `python/zoedb/src/zoe/plone/tests/test_catalog_gopip.py`.

`documentToKeyMap` gives each row of a result over several containers the key `container.getObjectPosition(id)`: `pos[id]` for a folder of `DefaultOrdering`, a `ValueError` for an id outside `pos`, `None` for `UnorderedOrdering`, and 0 for a container that does not traverse or has no `getObjectPosition`. The keys of two containers repeat, so the order of the ties depends on the path of `sortResults`. The containers of a search at a depth of 2 or more are not known before the search. In the inventory of ZOE-283, 934 searches of the navigation (depth 3) and 234 of `navtree` sort so. The probe of the finding: of the 13.9 ms of the navigation of 448 rows on the Python path, the filter takes 0.6 ms and the sort 13.3 ms, of which `getObjectPosition` takes 10.8 ms (24 µs for each row: the lookup of the ordering adapter and of the annotations at each call).

1. **The split.** For a sort on one GopipIndex, alone, that the order clause of ZOE-302 does not take, the hook sends the plan without its sort: `s` empty, `l` nil, `bs` 0, `bz` nil, `cols` nil, `rn` 0. The mirror answers the filter: every rid of the result, in ascending order, with the reasons of section 7. The hook makes an `IISet` of the rids and calls the stock `Catalog.sortResults` with the arguments of `Catalog.search` (`_sort_limit_arguments`, `actual_result_count` the length of the result, `merge`), and with a sort index that gives the key map below. So the order, the ties, `len()`, `actual_result_count`, the batch past the middle and the brains are those of the Python path by construction: each brain comes from `Catalog.__getitem__`. An empty result gives `LazyCat([])`, as `Catalog.search` does.

2. **The key map.** The hook makes the map of `documentToKeyMap` in the Connection of the search, step by step: the path of each rid from `paths`, its parent and its id, each parent found once with `plone.folder.nogopip.traverse` from `getPhysicalRoot()` of the `ISiteRoot` utility. With one parent, it takes `getOrdering().idsInOrder()`, or `objectIds()`, as `documentToKeyMap` does. With several, it reads the positions once for each container whose class keeps the `getObjectPosition` of `OrderedBTreeFolderBase` and whose `getOrdering()` is a `DefaultOrdering`, the class itself: `_pos()`, then `pos[id]` for each row. For an id outside `pos`, and for each row of any other container, it calls `container.getObjectPosition(id)` as `documentToKeyMap` does, so the stock exceptions and keys come as they come on the Python path. A container that does not traverse, or has no `getObjectPosition`, gives 0.

3. **The transaction.** The filter reads the transaction overlay (section 8). The key map reads the Connection, which holds the changes of the transaction. So a search after a move in the transaction gives the order of the transaction.

4. **The counts.** Such a search counts as native (`zoe_catalog_queries_total{path="native"}`), and `zoe.plone` counts it once more as `client_sort` (`client_sort` of `_counts_now()` and of the line of `ZOE_PLONE_CATALOG_COUNTS`). A refusal of the filter gives the Python path whole, with its reason. No reason is new: `sort` stays for a GopipIndex among several sort indexes.

Alternatives:

- **The order clause over several containers on the wire.** The plan names each container with the oids of its order and of its positions, the mirror reads the positions at the tid of the plan or from the overlay and sorts in Rust, and a reply `need` names the containers that the plan lacks, since the client does not know them before the search; the client resolves them and calls again. On the probe it costs about the same as the split (finding, "The options"): the client still finds each container (48 µs each), and the server reads and decodes its positions (9 µs each). It adds a key of the plan, a form of the reply, a second call, and a read of a tree through the overlay. It saves the work for each row in Python (about 3 µs), which counts only with tens of thousands of rows.
- **The server finds the containers.** It would read the folders from the Zope root (`_tree`, `__annotations__`) in Rust, at the tid and through the overlay: one call and no work on the client, but the containment of Zope in the server, and three to four records of each folder at each query, or a containment index kept with the change sets. No such index exists: the path prefetch of ZOE-304 is not built (`docs/findings/path-prefetch.md`).
- **The stock `GopipIndex` on the rids of the mirror.** It is the order of the Python path, but it keeps the 24 µs of `getObjectPosition` for each row: the filter of the mirror (0.9 ms) and the stock sort (13.2 ms) take as long as the Python path (13.9 ms).
- **`navtree` only, with the containers known before the call.** It leaves the 934 searches of the navigation on the Python path.
