# zoe-catalog

The catalog mirror keeps the indexes of each registered ZCatalog of a store in memory, and answers queries as of a tid (ADR 0059). Each catalog also has a native text index on tantivy (ADR 0060), and a plan can hold a vector clause (ADR 0073). Specification: "Catalog acceleration and search". This file holds the rules that you can break without seeing them in the code. The behaviour is in the module docs and the doc comments, and the contract of a query in ADR 0059, sections 7 and 8.

## Layout

- `src/read.rs`: `Reads`, what the mirror reads of a store, the decode of a record and the walk of a tree.
- `src/base.rs`, `src/build.rs`: the rows and the structures of a base, and their build. `src/value.rs`: their values. `src/table.rs`, `src/cell.rs`: the metadata table and its cells.
- `src/change.rs`: the change sets and the read of a commit. `src/mirror.rs`: the versions, the window and the rebase. `src/shadow.rs`: the shadow rebuild.
- `src/plan.rs`: the codec of a plan and of a reply. `src/query.rs`: the clauses and the sorts. `src/order.rs`: the order clause. `src/overlay.rs`: the transaction overlay.
- `src/security.rs`: the `ZoeSecurityIndex`. `src/tokens.rs`: the tokens of the rows, for a vector backend outside the process. `src/vector.rs`: the vector clause.
- `src/mirrors.rs`: `Mirrors`, the mirrors of a store, their thread and the memory bound. `src/reason.rs`, `src/counts.rs`: the reasons of a fallback and the counts.
- `src/text/`: the text index. `settings.rs` holds the namespace `zoe.text`; `clause.rs` the clause and the replies; `engine.rs` the answer; `texts.rs` the indexes of a store and their thread; `index.rs` the directory and the maps; `rebuild.rs` `zoe catalog rebuild-text`; `analysis.rs`, `translate.rs`, `search.rs` and `overlay.rs` the enhanced mode; `lexicon.rs`, `plone_table.rs` and `compat.rs` the compatibility mode.
- `src/testing.rs`: the records of a catalog as Products.ZCatalog writes them, for tests.

## The answer of a query

- The rids, their order, `len()` and `actual_result_count` equal those of ZCatalog at the snapshot, ties included. When you cannot prove it, return a reason (`fallback`), never a guess. Do so when ZCatalog raises, when its answer depends on the order of its plan, and when it reads a tree that the mirror does not. The whole query then takes the Python path.
- Each of the four sort paths of ZCatalog keeps its own rule of ties, and a batch past the middle takes the other end. A shortcut of one path can be wrong in another.
- An index reads its record, its `_length` and its `_unindex`, or `_inputs` for a `ZoeSecurityIndex`. The change sets follow no other tree, so a structure made from `_index` becomes stale with no error.
- A path clause follows `ExtendedPathIndex.search` step by step. The `None` of BTrees is not an empty set: an intersection with `None` gives the other set whole.
- A clause names its kind on the wire. `check_kinds` compares it with the class of the index before the index reads the clause. A new class gets its arm in `ClauseKind::reads`.
- A row of a reply gives the brain that `Catalog.__getitem__` makes. A record of another length or a cell of another type makes the row nil. Never convert a value to fit a cell.
- The bytes of a row go into the reply as they are. So `cell::encode` writes the shortest msgpack form of each value, as rmpv does. A form of its own changes the bytes on the wire.
- Security stays in Plone: the mirror applies the tokens of the plan and gives nobody a right. `ZoeSecurityIndex` resolves an entry as `zoe.plone.security` does.
- A change set holds the changed inputs of a `ZoeSecurityIndex`, never a resolved value. A change of a folder also changes the rows below it, which no change set names.

## The version of a query

- The tid of a query is exclusive, as in `loadBefore`: the query reads the version at `tid - 1`. A result never names an object that the Connection cannot load.
- `Shared::version` checks the state and takes the version in one critical section. Between two, the thread can lay another base.
- A query computes with no mutex of the mirrors. Only the read of an overlay holds a lock: `Maint`, for reading.
- The mirror reads the order of a folder at each query, before the tid or from the overlay. Keep nothing of it: no change set follows it.

## The transaction overlay

- An overlay serves one query. It goes into overrides of its own, never into the base, the change sets or the shapes.
- A commit and an overlay use the same `read_records`. A change for one changes both.
- The shapes are those of the last applied commit, not those of the tid of the query. `Maint::moved` keeps the tid of the last change of each node, and an overlay on a node that changed after the tid of the query gives `overlay`.
- The thread lays the shapes of a commit before its change set. In the other order, a query reads a new version with old shapes.
- The thread prunes `moved` and raises `pruned` under one write lock.
- An overlay asks `fits`, which drops no mirror, never `room`.

## The base and the change sets

- A base never changes: queries and later bases share its structures.
- A rebase keeps the number of each row, and a new row goes only to a rid with no row in the old base. The shared structures hold row numbers, so another number gives wrong rows with no error.
- A rebase numbers its new rows after the others, so the rows are not in the order of their rids. Use `by_rid`.
- A change set keeps the value of a row in the form of `Index::normalize`, with its old and its new value. A version before the base reads the old ones.

## The shadow rebuild

- A record that the change sets cannot follow goes through `Read::lose`, which makes the mirror stale. Never skip such a record.
- `Changed::needed_by` names each structure that a query reads. A structure that it lacks gives the values of another tid with no error.
- No rebase starts while a shadow rebuild is due or runs: it drops the change sets that the shadow rebuild still reads.
- The swap lays the new versions and the new `Maint` in one critical section.
- A shadow rebuild that refuses an index again watches only its index object. Else a refused record that each commit writes starts a rebuild at each commit.

## The threads and the memory

- The crate is synchronous: no tokio, no Python. It starts its threads in `Mirrors::start`, never at the load of a module.
- `Mirrors::committed` only records the tid. No mirror and no text index makes a commit wait or fail.
- Only a registered catalog builds. No scan of the store and no query starts a build.
- Each build and each shadow rebuild of the mirrors holds `BUILDS`, and so does the build of a vector graph.
- A thread of the mirrors stops at the flag of the `Signal`, calls `wake` at its end, and is one of the `workers` that `Passes::last` joins.
- You can call the `Signal` under the mutex of the mirrors, except `wait`, whose test takes that mutex.
- A structure that a build, a rebase or a shadow rebuild makes asks `room` for its bytes. A new field of a base or of a change set counts in its `heap_bytes`.

## The text index

- The index is a cache of the text deltas. The hits at a snapshot are those of the live texts at that snapshot, with the index behind it or ahead. A new search leaves the replaced documents out and takes them from the text overlay. A damaged delta gives `corrupt`, never a guessed text.
- An index takes a new tid only when `settings_hold` is true, and a query waits for the tid that `floor` gives. Else a query reads with the layout of older settings.
- An index commits or takes a new tid only when `cap_lost` is false. Else a pack can have removed an unindex that it did not read.
- For a document with a word in a field, an `and` leaves out each item that the analyzer of the field drops whole. `Translator::translate`, `Translator::bound` and `Scorer::eval` follow this one rule (ADR 0060, its amendment).
- The work on one index runs under `guard`, so its failure or its panic stops that index alone.
- A commit or a publication that fails drops its `Live`. Two writers of one directory never live at once.
- Each change of a state calls `Signal::publish`. Else a query waits until the end of the pass.
- Each way out of `follow` reaches `commit_due`. After a stop, no writer commits: the stop can cut a batch.
- Only `Refused::Unfit` builds an index again. A lack of memory or of file descriptors is `Refused::Check`, which keeps the directory. The type of an error decides, never its text.
- An open of an index checks `Store::has_passed` for its tid. A cut can remove the last commits of a store, and later commits then pass that tid.
- Only a new tid resets the `Retry` of an index. An open that works does not prove that the next commit does.
- The log line of a panic leaves its message out, because it can hold a text.
- Only the process that holds the lock of the store writes `text/`. A read-only open uses `ReadOnly`.
- Nothing of a fork writes the `text/` of its base. The reader of a borrowed index never reloads: a later commit of the base can hold texts after the fork tid.
- An encrypted store has no text index, because `text/` holds words in plain bytes. A new way into `text/` refuses such a store first.

In the compatibility mode, the rids, the order, the counts and the integer scores equal those of ZCTextIndex with `plone_lexicon`:

- Take the length of a document from the maps, never from the norms of tantivy, which round it.
- Never edit `plone_table.rs`. Run `plone_table.py` when Plone changes its pin of Unidecode.

## The vector clause

- The rows of the other clauses are the prefilter of both sides. Check each hit of the holder against them: a backend can give another rid. So a refused row takes no rank and gives no passage.
- A token of `tokens.rs` can be stale. That costs recall only, because this check always runs.

## The lists that must stay equal

- The names of `Reason`, ADR 0059, section 7, and `docs/reference/python-api.md`. They are a contract.
- The classes in `base.rs`, `security.rs` and `order.rs`, `ClauseKind::reads`, and `_CLAUSES`, `_SORTS` and `_GOPIP` of `zoe.plone.catalog`.
- The ext types of `cell.rs`, ADR 0059, section 8, and `cell` of `crates/zoe-mcp/src/content.rs`.
- The form of the inputs in `security.rs`, `zoe.plone.security` and `testing.rs`.
- The settings of `zoe.text` in `text/settings.rs` and `zoe.plone.textindex`.
- `MAX_VALUES` and `MAX_BYTES` of `text/clause.rs`, and `_CAP_VALUES` and `_CAP_BYTES` of `zoe.plone.catalog` and `zoe.plone.textindex`.
- `PROVISIONAL` of `overlay.rs` and `_PROVISIONAL` of `zoe.plone.catalog`.
- The defaults of `Config`, and `cli.md`, `zope-conf.md` and `environment.md` in `docs/reference/`.

## Known limits

- A refused catalog, also after a panic of the thread, stays refused until its key goes or the store opens again.
- A dropped mirror comes back at the next open, or when a removed registration frees its room.
- The cells of one column hold at most 4 GiB. Past it, the build refuses the catalog and a rebase fails.
- tantivy does not check its files on read. A file damaged after the open gives wrong hits until a rebuild.

## Tests

- The answers of ZCatalog and of ZCTextIndex in `tests/data/*.json` come from the real classes. Never edit them. The generator beside each file names its interpreter and its options.
- A test that starts the mirrors with a vector index, or a walk that panics, calls `watchdog()` of `crates/zoe-vectors/tests/watch/mod.rs` first.
- `Hooks::drop_clause` lets the security suite of retrieval prove that it finds a leak. Keep it behind the feature `testing`.
