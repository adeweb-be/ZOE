# ZOE — technical specification

@Antoine Duchêne

This document is the technical specification: what ZOE is and how it works. The way of working, the units of work, the sessions, the roadmap and the project organisation are in ZOE — working methods and roadmap (`working-methods.md`). The decisions and their reasons are in the ADRs (`docs/adr/`).

The sections describe the design, built or not. The section "Status" says what works today.

**Which document governs what.** This specification governs what ZOE does and why, and the requirements. It hands two subjects to other documents. The [settings reference](../reference/README.md) governs each setting, option, method and metric: its name, its values, its default and its errors. An ADR governs the design that it records. When two of these documents disagree, the code does not decide which one is right: the disagreement is a question on the card.

## Summary

ZOE (Zope Object Engine) is a ZODB storage written in Rust that Plone can use unchanged: in-process for a single Zope instance, or behind a tokio server that speaks the existing ZEO wire protocol for a cluster. It aims to be the fastest storage backend available for Plone while staying ACID, and it attacks ConflictError at the storage layer with per-object locking and native conflict resolution.

### Goals

1. **Drop-in for Plone 6.1 and later.** Only the storage section of `zope.conf` changes, no code: `<zoe>`, or a `<zeoclient>` with `msgpack` on `zoe serve` (F2).
2. **The fastest storage for Plone**: faster than `FileStorage`, ZEO and RelStorage on Postgres in `zodbshootout`, cold, warm and hot. The published runs compare it with ZEO only.
3. **Asynchronous where it pays**: the server answers the requests of a connection side by side, and `zoe-client` is asynchronous. ZODB objects load synchronously. The awaitables for Python are not built.
4. **ACID** (N1, N2): a commit is atomic, and durable when `tpc_finish` returns, except a deferred restore (see "Tids"). Each connection reads a snapshot. After a crash, the last durable commit is the state. The replicated acknowledgement is not built.
5. **Fewer `ConflictError`s**: a lock for each object, optional early locks, and merges in Rust. Python resolves only the rest, never in the server.
6. **Two shapes of one store**: in the process of Zope, or behind a server. A restart changes the shape, not the files.
7. **Kubernetes in three tiers**: one replica; a leader and followers with a failover; stateless fronts over FoundationDB or TiKV. Only the first is built.
8. **Ready for free-threading** (N8): the threads of one Zope process commit in parallel.
9. **Loupe**, a desktop app that inspects and edits a store without Python, and converters, so that ZOE replaces `Data.fs`. The converter from RelStorage is not built.
10. **A faster catalog** behind the ZCatalog API: a mirror that answers in Rust, and a native text index. The projection, which ends the conflicts on buckets, is not built.
11. **Ready for AI**: an MCP server that applies the permissions of Plone before the ranking, and search over texts and vectors, in ZOE or Qdrant. Nothing is embedded until the operator configures a provider, and a remote one needs `embed-remote`.
12. **Operations as features**: checksums, compression, encryption, dumps, forks, a change feed, named storages, and tools that verify, rename and export. Continuous backup comes after the roadmap.

### Non-goals

- Rewriting `persistent` and `BTrees` in Rust. That is a separate, client-side project ("What stays on persistent and BTrees" says what is left there). The decode of a record into the state of a ghost may move into Rust, as a reader of ZOE in place of ZODB's `ObjectReader` that calls the C of `persistent` and keeps no cache of objects of its own (`docs/spikes/ghost-to-cache.md`).
- An asynchronous persistent-object API (`await obj.load()`). It would break every Plone add-on; the design keeps lazy loading synchronous.
- ZODB 5 and ZEO 5. ZOE targets ZODB ≥ 6.0 and ZEO ≥ 6.0, which means Plone 6.1 and later; older clients are not supported (ADR 0006).
- Requiring a new client. `ZEO.ClientStorage` stays supported for the life of the project; the native Rust client of F28 is a drop-in, never a requirement; the server replaces `runzeo`.
- Multi-tenancy inside one server. Isolation is by process and by named storage (F22); per-storage quotas are the only shared-server feature.
- The sixteen features triaged as Won't in the roadmap's Feature triage section, among them agent branches with merge-back, actor-tagged transactions, read replicas with session tokens, WASM plugins, server-side subtree clone and blocks as CRDT documents. Everything else from that triage has a requirement below (F29 to F38, N18, N19) or waits after the roadmap.

### Success criteria

- Plone 6 test suites (`Products.CMFPlone`, `plone.app.contenttypes`, `plone.restapi`) pass against both modes with no skips attributed to the storage.
- `ZODB.tests` conformance suites and the ZEO client test suite pass against the server.
- On the reference benchmark machine, `zodbshootout` shows lower latency and higher throughput than ZEO and RelStorage/Postgres in every scenario, by the margins of the [acceptance thresholds](testing.md#acceptance-thresholds).
- A crash test (`kill -9` or power cut at any point of `tpc_finish`) never loses an acknowledged transaction and never needs manual repair.
- On a write-heavy replay of production traffic, ConflictErrors raised to Zope drop by at least an order of magnitude against ZEO with the same data.

## Status

The column "Not built" names each part of the design that does not exist yet. The [test plan](testing.md) does so for the tests.

| Area | Works today | Not built |
| --- | --- | --- |
| Storage core | the redb backend with its write-ahead log; two-phase commit with a lock for each object; checksums and zstd for the records; undo; blobs in a directory; sequences, KV namespaces, derivations, vectors and the outbox; the online [pack](../guide/pack.md), with marks and a retention window; [forks](../guide/forks.md); [encryption at rest](../guide/encryption.md); limits and quotas; the scrub | the append-only log backend, FoundationDB and TiKV; the S3 blob store, with signed URLs and deduplication (F38); the zstd dictionary and delta chains between revisions (N14); asynchronous side-effect writes (F32) |
| Conflict resolution | the three tiers of merges; shadow mode; the resolution log; the merge policy; early locks | a named native merge of tier 2 |
| In-process storage | [`zoe.Storage`, `<zoe>` and `zoe://`](../guide/in-process.md); test layers on forks | a read-only open of the core for `read_only=True`; `IMVCCStorage` |
| Server | [`zoe serve`](../guide/server.md): the ZEO protocol and the ZOE extensions, named storages, read-only stores, TLS, unix sockets, the maintenance mode, the change feed; [health, metrics, logs and traces](../guide/monitoring.md) | the reload of a certificate; the readiness of a replica, and reads during a failover (F27); a fork made through the server |
| Native client | [`zoe.zeo.ClientStorage`](../guide/clients.md): the storage API of ZEO's client, a connection pool, the cache in memory or in a file, blobs, TLS, several addresses | the shared cache of a node (F38); compressed cache entries (F28); call timeouts in `zoe-client`; the awaitables of the async interface, such as `aprefetch`; an encrypted client key (`password-function`); v1 server certificates |
| `zoe.plone` | the ids of `portal_uidgenerator`; the merge policy from the schemas; `WorkflowHistory` and `PrincipalProperties`; the opt-in [backends](../guide/plone.md#the-backends); `ZoeTextIndex`; `@search` over texts and vectors; the writes-on-GET report | a session data manager |
| Tools | the [commands of `zoe`](../reference/cli.md): conversion from and to `Data.fs`, verify, scrub, migrate, rename, export, pack, fork, rekey, backup, restore, feed, admin, index rebuilds, replay | the RelStorage and ZOE-to-ZOE converters (F14); dumps to a bucket, a backup through the server, continuous backup with point-in-time recovery (N15) |
| MCP | "MCP server, `zoe mcp`"; "The answer cache" | a role that writes; the gateway `@mcp` |
| Loupe | on a store folder or a `zoe serve`, [the screens](../guide/loupe.md): objects, history, space, writes on GET, operations; the editor and the undo of one transaction, in expert mode; on a folder, inbound references; on a server, the live tail | lock waits, conflicts and sizes in the live tail; classes with no module in the integrity check; a point-in-time restore into a fork; a BTree insert that splits the root or an inner node, and a removal that empties the first bucket of an inner node; Plone-aware writes in a folder that keeps an order; the list of classes for a create; the create and copy of a blob; the undo of several transactions at once; the converter screen; on a server, inbound references, the dry run of a pack, the close of one client and the replication lag; a test on a real classic ZEO server |
| Catalog and retrieval | the [catalog mirror](../guide/plone.md#the-catalog-backend) and `catalog_query`, in the process and through a server; the native [text index](../guide/plone.md#the-text-index); [vectors](../guide/plone.md#the-vectors-and-search) in `builtin` or `qdrant`, and hybrid search; the catalog repair | the projection (F19); the reference index (F33); snippets, and fuzzy matching and boosts in `@search` (F18) |
| Deployment | the Tier 1 manifests, the host units, the Grafana dashboard; wheels, binary and image, [built from the source](../guide/install.md) | Tier 2, Tier 3 and the Helm chart; a backup job in the manifests; published releases; packages of Loupe and for macOS (N11) |
| Harness | the [conformance suites, benchmarks, crash loop, simulation and fuzz targets](testing.md) | power loss on a device (C3); `criterion` microbenchmarks (B3); fsync classes (B4); `loom` tests; the `kind` cluster; a fuzz target for the pickle decoder; the regression gate |

## Naming

ZOE, the Zope Object Engine, is the project name: an anagram of ZEO, a first name, and an acronym in the ZODB/ZEO/ZRS tradition. The stem for every identifier is `zoe`, written ZOE in prose. The distribution ships as `zoedb`, because other projects hold the PyPI name `ZOE` and the crates.io name `zoe`; a PEP 541 transfer of `ZOE` is requested, and no bare `zoe` crate is published (ADR 0017).

### Conventions derived from the stem `zoe`

| Thing | Name |
| --- | --- |
| Rust crates | `zoe-core`, `zoe-server`, `zoe-client`, `zoe-py`, `zoe-catalog`, `zoe-vectors`, `zoe-mcp`, `zoe-bench`, `zoe-loupe`, `zoe-pickle`, `zoe-convert`, `zoe-wire` |
| Python | distribution `zoedb`, extras `plone` and `uri`; import `zoe` and `zoe.plone`, with the modules of the [Python API](../reference/python-api.md) |
| CLI | `zoe` with `serve`, `pack`, `backup`, `restore`, `verify`, `scrub`, `convert`, `fork`, `feed`, `rename-class`, `export`, `admin`, `mcp`, `migrate`, `catalog` (`rebuild-text`, `rebuild-vectors`), `replay`, `rekey` |
| `zope.conf` | `%import zoe`, then `<zoe>`, `<zoeclient>` or `<zoe-server>` |
| URI scheme | `zoe://` |
| environment | `ZOE_*`: a twin for each key of `<zoe>` and each option of the CLI |
| protocol extensions | `sequences`, `kv`, `lock_intent`, `trace_context`, `server_writes`, `catalog_query`, `text`, `derivations`, `outbox`, `marks` |
| metrics | `zoe_*` |
| container image | `ghcr.io/adeweb-be/zoe` |
| Kubernetes label | `app.kubernetes.io/name: zoe` |
| on-disk format | `ZOE format 6`; a new name needs a step of `zoe migrate` |
| desktop app | Loupe, `dev.adeweb.zoe.loupe` |

## Context

A storage plugs into the ZODB through `ZODB.interfaces.IStorage`, as `FileStorage` and RelStorage do. So ZOE replaces the storage, and touches none of the C packages above it: `persistent`, `BTrees` and `zodbpickle`.

On CPython 3.14t, the import of an extension that does not declare `Py_mod_gil_not_used` turns the GIL back on. The releases of these packages do not declare it, nor do eight others that Zope imports ([finding](../spikes/free-threading-upstream.md)). So the threads of Zope run in parallel only when all of them do. [Known issues](../guide/known-issues.md#the-free-threaded-cpython-314t) gives the forks to use.

`persistent` and `BTrees` have pure-Python references with tests, so a Rust port could be tested against them.

### Targets

CPython 3.12, 3.13 and 3.14, with 3.14t as the free-threaded build; 3.13t is not a target and 3.15 joins when it ships. Linux x86-64 and macOS on Apple silicon, and a run on either is evidence (ADR 0006). The release builds for macOS come later, for the wheels, the server binary and Loupe alike.

### Prior art

- byteserver, a ZEO server in Rust: the per-OID lock manager at vote time, and a server that treats data as opaque.
- filestorage2: the crash-safety pattern of the append-only log backend (aligned segments, a marker flip after the fsync, a CRC per record).
- RelStorage on PostgreSQL: the `(zoid, tid)` data model and `zodbshootout`.
- NEO: a global tid sequencer over replicated storage nodes works, and its complexity is the warning.
- ZEO 5 and 6: the wire protocol and the client, unchanged; `prefetch` is the way to overlap I/O under a synchronous ZODB API.

The links are in "References".

## Requirements

Every requirement has a test that decides it; the [test plan](testing.md) says what runs, and when. "Must" gates the first release, "should" the second, "may" is on the roadmap. A long cell keeps its rule and names the section that gives the details.

### Functional

| # | Requirement | Level | Accepted when |
| --- | --- | --- | --- |
| F1 | Implements `ZODB.interfaces.IStorage`, `IBlobStorage`, `IStorageCurrentRecordIteration`, `IStorageIteration`, `IStorageRestoreable` and `loadBefore` in-process | must | `ZODB.tests` conformance suites pass |
| F2 | Serves the ZEO 6 msgpack protocol so an unmodified `ZEO.ClientStorage` works, blobs and shared blob directories included | must | ZEO client tests pass against the server; a Plone 6 site runs on `<zeoclient>` |
| F3 | Same on-disk format in both modes; switching mode is a restart | must | open a store written in-process with the server and back, no conversion |
| F4 | Two-phase commit with per-OID locks; concurrent transactions on disjoint objects commit in parallel | must | `MTStorage` tests; contention benchmark (B2) |
| F5 | Conflict resolution without Python on the server: structural merges (tier 1), policy-driven field-level three-way merges (tier 2), client-side `_p_resolveConflict` through the vote reply of ZEO 6, for every client (tier 3), shadow mode and a resolution log (see "Conflict resolution dispatch" and "The merge policy"; ADR 0042, ADR 0046) | must | `ConflictResolution` tests; BTrees and `Length` merge as today |
| F6 | Tier 1 structural merges for BTree buckets, sets and `Length` with int, float, string, bytes and tuple keys; tier 2 field-level merges driven by the policy that `zoe.plone` derives from Dexterity schemas; the rules of tier 1 beyond ZODB's resolver, the strategy `keys` and the switches of the profile of `zoe.plone` are in "Conflict resolution dispatch" | should | differential test against the Python resolver on generated conflicts |
| F7 | Early write-intent locks, negotiated per client, falling back to vote-time locks for stock clients: the lock comes before the read of a declared hot class (ADR 0044, part B) | should | contention benchmark: zero ConflictErrors on a hot counter with the extension on; `test_hot_objects.py` and `test_early_locks.py` |
| F8 | Pack with garbage collection, online: reads never wait, and a commit waits for at most one step of the pack; the key `pack-gc` false packs without garbage collection, as the `pack-gc` of FileStorage and RelStorage: old revisions only, for sites whose objects are referenced from another database | must | pack during the write benchmark; `ZODB.tests.PackableStorage` |
| F9 | Invalidations delivered to every connected client after each commit; `getInvalidations(tid)` replay on reconnect | must | ZEO reconnect tests; cache verification test |
| F10 | Iterator, `history`, `loadSerial`, `restore` for backup, verification and `zodbconvert` | must | round-trip a Plone `Data.fs` through `zodbconvert` both ways, byte-identical pickles |
| F11 | Undo: `IStorageUndoable` (`undo`, `undoLog`, `undoInfo`); undoing a record that is no longer current is a three-way merge through the resolution tiers; no undo past the last pack; a blob undo re-links the previous blob file | should (phase 4) | `ZODB.tests.TransactionalUndoStorage` and `ConflictResolvingTransUndoStorage` green in-process, the undo tests of ZEO green against `zoe serve` with both clients, and `test_undo.py`; `supportsUndo()` returns `True`. Out of the run: `testTransactionalUndoIterator` (the records of an undo have no `data_txn`), and through `zoe serve` `testUndoConflictResolution` (an undo that only the Python `_p_resolveConflict` of a class merges) |
| F12 | `zope.conf` stanza `<zoe path="…">` and a `zodburi` scheme `zoe://` | must | a Plone instance starts with the stanza alone |
| F13 | Server extensions are negotiated through `register`/`get_info`; stock ZEO clients never see them | must | stock ZEO client passes with every extension enabled server-side |
| F14 | Converters in Rust: Data.fs → ZOE, RelStorage (PostgreSQL) → ZOE, ZOE → Data.fs, ZOE → ZOE; resumable, with a verification report | must (Data.fs), should (RelStorage) | round trip on a production copy: identical tids, byte-identical pickles, blobs present |
| F15 | Loupe desktop app: folder and server modes, object browser, time travel, live tail, space, integrity, operations | must (browser, time travel) / should (rest) | tauri-driver end-to-end suite green against a Plone 6 store |
| F16 | Loupe full CRUD through zoe-pickle with byte-identical round trip, expert mode, pickle diff before commit, and the optional zoe.plone reindex queue | should (phase 7) | pickle round-trip property tests pass on the corpus; an edit in Loupe is visible and reindexed in Plone within 10 s |
| F17 | Catalog mirror: ZCatalog queries answered by zoe-catalog as of the client's snapshot tid through the catalog\_query extension and the zoe.plone.catalog hook, with fallback to the Python path for unsupported indexes or old snapshots | should (phase 6) | differential suite: identical rids, order and counts on the Plone test suites and a production query log |
| F18 | Native BM25 text index on tantivy: ZoeTextIndex, delta records in the transaction, stemming per site language, accent folding, phrase, prefix, fuzzy, field boosts, snippets, ZCTextIndex query translation and compatibility switch | should (phase 6) | compatibility mode identical to ZCTextIndex on the Plone test suites; enhanced mode beats it on a labelled query set in the site's language; p99 under 20 ms |
| F19 | Catalog as a projection: delta records for every index type, persisted delta log with snapshots, proxy index classes, one-time rebuild migration | may (phase 10) | a production site runs on the projection with zero bucket conflicts and identical results over a full release cycle |
| F20 | MCP server: ops and dev tools and prompts, read-only, on a store folder, inside `zoe serve` and against a server, with the `tail` resource; content tools with search, get\_document, list\_children, similar; stdio and streamable HTTP; principal-based security with the roles bitmap applied before ranking | should (ops, phases 2 and 7) / should (content, phase 8) | MCP conformance with the reference client; security suite: an anonymous principal never receives a restricted passage |
| F21 | Native retrieval: versioned passages, pluggable embedding providers (an endpoint by default, with no built-in address, so nothing is embedded until the operator configures one; an endpoint off the loopback needs `embed-remote`; the local ONNX provider behind the build flag `onnx`, which the default build, the release binary and the default wheel leave off), VectorIndex trait with builtin (stored in the DB) and Qdrant backends, hybrid search with reciprocal rank fusion, rebuild without Plone | should (phase 8) | builtin and qdrant agree on top-k within tolerance; hybrid beats BM25 on the labelled query set; as-of correctness under write load |
| F22 | Several named storages per server: one `zoe serve` process serves any number of stores selected by `register(storage_id)`, each with its own path, blob store, read-only flag, quotas and metric labels; Plone mount points work unchanged, in both modes | must | a Plone site with a mount point runs on one server; the ZEO multi-storage tests green; a read-only storage refuses `tpc_begin` |
| F23 | Change feed: a resumable stream of committed transactions (tid, oids, classes, user, description, extension) from any tid, on the admin port, for external indexers, cache purgers, Loupe and MCP | should (phase 7) | an external indexer driven by the feed misses no commit through the kill loop; resume from a tid replays exactly once |
| F24 | Forks: a copy-on-write overlay store (`zoe fork`), the native DemoStorage, for test layers, upgrade rehearsals and sandboxes on real data | should (phase 7) | a fork of a production copy opens without copying it and a Plone upgrade runs on it; `plone.app.testing` layers run on forks |
| F25 | Data tools in Rust: `zoe verify` (references, classes, checksums), `zoe rename-class` (zodbupdate without Python: the current records only, at most 1,000 records in a transaction, a name inside an opaque node reported and not changed), `zoe export --parquet` for chosen classes and attributes | should (verify phase 2; rename-class and export phase 7) | same findings as `zodbverify` and `zodbupdate` on the corpus; the Parquet export loads in DuckDB |
| F26 | Pack safety: dry-run report, a retention window before physical deletion, incremental pack with no pack weekend | should (dry-run phase 1; the retention window and incremental pack phase 7) | the dry-run report matches what the pack removes; a pack is reverted inside its window (`zoe pack --revert`); incremental pack keeps p99 reads inside the benchmark budget |
| F27 | Read-only and maintenance modes: `zoe serve --read-only`, read-only fallback while a follower is promoted, a maintenance mode that drains clients cleanly | must (read-only phase 2; fallback phase 5; maintenance phase 7) | ZEO read-only tests green; reads continue through a failover; a drain completes every in-flight `tpc_finish` (built: `zoe admin drain` and `zoe admin resume`, see "Modes") |
| F28 | Native Rust client for Python: `zoe.zeo.ClientStorage` as a drop-in for `ZEO.ClientStorage`, built on `zoe-client`, with an mmap'd persistent cache, with compression as a setting (raw entries by default), and the extensions on by default. The native client is the default of `zoe.zeo.ClientStorage` and `<zoeclient>`; `native=False` keeps the asyncio client of ZEO inside, and so does a stock ZEO server that speaks only the pickle protocol `Z5` when `native` is not given (see "The native client (F28)"). A load that the server serves prefetches the objects that its record refers to, one level deep, at most 256 for a record of at most 16 KiB (`prefetch-references`, on by default; see "Prefetch-then-touch") | should (phase 3) | ZEO client tests green against it; beats `ZEO.ClientStorage` on the client benchmark (B7), cold and warm cache and commits: in every row against `zoe serve`, a higher rate and a lower client CPU per object |
| F29 | Sequences: storage.sequence(name).next() monotonic per store, allocated outside the 2PC lock path, in-process and over the protocol; zoe.plone gives `portal_uidgenerator` (the `UniqueIdGeneratorTool` of Products.CMFUid, which gives the history ids of CMFEditions), the one shared id counter that new content writes in Plone 6.1, its ids from a sequence | must (primitive phase 1; protocol and zoe.plone wiring phase 2) | 0 ConflictErrors on `portal_uidgenerator` with 50 concurrent creators of Documents, in-process and through `zoe serve`; history ids unique; ZEO conformance unchanged |
| F30 | Merge primitives as strategies of tier 2 (ADR 0046): append-only fields (`append`, with the option `state` that refuses two changes of state of one workflow from one state), CRDT sets (`union`) and registers (`lww`), with no change of the wire or the format; counters are the sequences of F29; the stored primitive append(oid, field, record), materialised on load, only if B5 shows that rewriting the history costs too much; zoe.plone behaviours for workflow\_history, comments and audit entries: `zoe.plone.history` for workflow\_history; comments need none, because they are BTrees and a `Length`, which tier 1 merges; Plone 6.1 keeps no audit log in the ZODB | should (phase 4) | 0 conflicts on workflow\_history on replay; the merged history equals, byte for byte, the history of the same transitions one after the other |
| F31 | KV namespaces: an ephemeral namespace with TTL (sessions, CSRF keys, locks: no history, no pack) and a durable flavour for plone.app.registry; zoe.plone provides the locking backend and the registry backend, and no session data manager, as Plone 6.1 has no session container (ADR 0043) | should (phase 4) | the locking suite green on the zoe.plone backend; an expired key is gone without a pack; the suites of plone.app.registry (`test_setup`, `test_controlpanel`, `test_exportimport`) green with the registry moved; two sites in one database keep their registries apart; a copy of a moved registry raises `Unsupported` until its rows come back; a control-panel save without the token of plone.protect changes no record |
| F32 | Incidental writes: a writes-on-GET report in metrics and in Loupe (live from the tail, and over a range of tids), then a context that commits side-effect writes (last login, member data, lock info) asynchronously at low priority, lost on crash by design | should (report in metrics phase 4, in Loupe phase 7; async path after the outbox) | a last-login write on a GET causes no ConflictError and no fsync on the request path |
| F33 | Mirror extensions: incremental security index (the inherited inputs of allowedRolesAndUsers, resolved through the containers of each entry: in the mirror at the version of the query, in the Python path at query time), reference index (back-references from the decode pass, for link integrity and relations), order index for ordered folders (built: the order index of "Step 2: the mirror", for a listing of one folder, and the split for several folders, where the mirror filters and the hook sorts), shadow rebuilds with atomic swap (built: the maintenance of "Step 2: the mirror") | should (phase 6) | security bitmaps equal to reindexObjectSecurity on the corpus; a local-role change on a folder with 50,000 descendants writes O(1) records; a shadow rebuild serves queries throughout |
| F34 | Outbox and derivations: a transactional outbox with at-least-once post-commit delivery (the change feed is one consumer); derivations keyed (oid, tid, kind), computed by workers, invalidated by the store, with their own retention; plone.scale first (built: the backend `scales` of `zoe.plone`, see "`zoe.plone` and the scales (F34)"), embeddings in phase 8 | should (phase 7) | no delivery lost through the kill loop; plone.scale writes nothing on GET once on derivations |
| F35 | Commit forensics (ADR 0068, "Commit forensics, `zoe replay`"): zoe replay \<tid> opens a fork at tid-1 with the recorded read set of the transaction; read sets recorded behind a sampling flag, and a record of each conflict of a vote that `zoe replay --conflict` raises again on a fork | should (phase 7) | a production ConflictError reproduces on the fork; in the repository, every conflict of the synthetic stand-in raises again (`just bench replay conflicts`, G6) |
| F36 | Versioning from history: a zoe.plone versioning backend whose versions are records of the object in the store's (oid, tid) history, kept through a pack by marks, replacing CMFEditions storage for sites that opt in (ADR 0069); field diffs through CMFDiffTool on retrieved versions | should (phase 7, after retention) | plone.app.versioningbehavior tests green on the behaviour; the history view shows the same versions as CMFEditions on a converted site |
| F37 | Answer cache: answers stamped with their tid and cited oids, keyed by question embedding, invalidated through the feed, exposed by zoe mcp; the local ONNX provider behind the build flag `onnx` (ADR 0072, section 4) | should (phase 8) | no cached answer served after any cited object changes; hit rate reported on the labelled query set |
| F38 | Fast paths: blob\_url(oid, ttl) on the S3 blob store with zoe.plone redirecting downloads; blob dedup by BLAKE3; one shared mmap'd cache per node for the native client | should (the shared cache phase 3; blob\_url and dedup phase 9) | a download never passes through Zope; two workers on one node share one cache and apply each invalidation once |

### Non-functional

| # | Requirement | Level | Accepted when |
| --- | --- | --- | --- |
| N1 | Durability: an acknowledged `tpc_finish` survives `kill -9` and power loss at any instruction | must | crash-consistency harness (C), 10,000 runs, zero losses |
| N2 | Atomicity and isolation: readers see either none or all of a transaction; `loadBefore` is consistent at any tid | must | MVCC tests; concurrent reader during group commit |
| N3 | Latency: p99 `loadBefore` under 0.3 ms in-cluster for a cache miss on a 10 GB store | should | server benchmark (B2) |
| N4 | Throughput on the same hardware: at least parity with ZEO 6 in every `zodbshootout` cell that reaches the server, both through `ZEO.ClientStorage` (phase 2); `zoe serve` through the native client of F28 faster than ZEO 6 through `ZEO.ClientStorage` in every cell of the gate set of the native gate, on evidence (phase 3, ADR 0039); and faster than RelStorage/Postgres in every `zodbshootout` scenario | must | `zodbshootout` and the native gate (B1) |
| N5 | Commit cost: group commit coalesces fsyncs; on a 10 ms fsync device, 50 concurrent writers reach at least 1,000 commits/s | should | contention benchmark |
| N6 | Memory: server RSS bounded by configuration, independent of store size; the page cache of each store (`cache-size`) is a term of the bound, in `zoe serve` and in-process; `catalog-memory` is a term of the bound for each store with a registered catalog, and so is the text index of each catalog: the 256 MB budget of its writer and its maps in memory, and so is `vector-memory`, the bound of the vector indexes of the store | must | 100 GB store under a 2 GB limit, with no registered catalog |
| N7 | Startup: ready to serve within 2 s on a 100 GB store after a clean close (no index rebuild); after a killed writer, the first writer open repairs the file and can take longer | must | restart test |
| N8 | Free-threaded: extension declares `Py_mod_gil_not_used`; no data race under ThreadSanitizer in the core | must | `just tsan` green, on demand; the Python suite on 3.14t, on each pull request |
| N9 | Observability: Prometheus metrics, structured logs, health and readiness endpoints | must | the Tier 1 manifest of "Deployment" |
| N10 | Graceful shutdown on SIGTERM: in-flight `tpc_finish` completes, staged transactions abort, clients get a clean close | must | shutdown test under load |
| N11 | Portability: Linux x86-64 wheels for CPython 3.12, 3.13 and 3.14 plus the 3.14t free-threaded build, and a static server binary; macOS (wheels, binary, Loupe packages) in a later phase | must | the workflow `release` builds the server binary; `just release wheel` builds the wheels, and no workflow runs it yet |
| N12 | Compatibility: ZODB ≥ 6.0 and ZEO ≥ 6.0 (Plone 6.1+); existing pickles, oids and tids unchanged; `zodbpickle.binary` honoured | must | F10 round trip on a production copy |
| N13 | Integrity: a checksum on every record, every blob and every text delta, verified on read; the files of the text index are a cache outside N13 (ADR 0060); `zoe scrub` walks the store and lists every mismatch once, and `zoe serve --scrub-interval` walks each store on a schedule at low priority (see "Record framing"). One exception: after a crash, a damaged last entry of the write-ahead log reads as a torn write; the open cuts it, logs its tids at ERROR and gives them through `Store::cut_at_open`, and the fold on age bounds the exposed commits to those of the last 5 s (ADR 0056) | must (checksums phase 1; scheduled scrub phase 7) | bit-flip injection harness: every corruption detected on read, the frames of `text_deltas` included (`CorruptText`); scrub finds every injected fault |
| N14 | At rest: zstd per record as a setting, off by default (ADR 0020, section 6), with a dictionary trained on the store's own records and delta chains between revisions added only where the benchmark shows they pay; optional AES-GCM encryption of records and blobs with the key from a file, the environment or a KMS (ADR 0065) | should (compression phase 1; encryption phase 7: the frames in ZOE-337, the blob files and the dumps in ZOE-338) | with `compression zstd`, a Plone store shrinks by at least 3× against `Data.fs`; conformance green on an encrypted store, except the tests that ADR 0065, D10, lists; no plaintext record or blob on disk |
| N15 | Backup: continuous shipping of the transaction log and blobs to a bucket, snapshots, `zoe restore --to-tid` for point-in-time recovery, backup verification as a scheduled job; repozo-style dumps as the fallback | must (dumps phase 2); could (continuous backup and PITR, after the roadmap) | a dump restores a store with the same content: the same tids, records, transaction metadata, blobs and sequence ends; after a pack of the source, the restore keeps more history than the source; `zoe verify --backup` checks the dumps as a scheduled job |
| N16 | Guardrails: configurable maximum record, transaction and blob sizes; per-storage quotas; long-lock and slow-transaction logging | must (limits phase 1; quotas phase 7) | an oversized store fails at `store` with a clear error; a vote that stores into a store at its quota fails with a clear error that names the storage and `quota`, and writes nothing; a lock held past the threshold is logged with its oid and client |
| N17 | Traces: OpenTelemetry spans per request, lock wait, fsync and pack step; a `trace_context` extension carries the client's traceparent so a slow Plone request and its server work share one trace | should (phase 2) | a Plone request trace shows its server spans in Jaeger or Tempo |
| N18 | Deterministic simulation: zoe-core, zoe-server and zoe-client written against clock, I/O and network traits; a simulator drives a whole cluster with seeded schedules and fault injection; every phase gate from phase 2 runs under it | should (traits phase 1; simulator phase 2) | the kill loop and the Tier 2 failover test run inside the simulator; a failing seed reproduces deterministically |
| N19 | Format room: every record carries a codec byte, a branch id and a typed-field-slot header, every blob record its BLAKE3 hash, from the first store written; the fields stay unused until their feature ships, so no format migration when it does | must (phase 1) | a store opens under every later phase's build, after the migration tool of its format: `zoe migrate` moves a store of `ZOE format 5`, `ZOE format 4` or `ZOE format 3` to `ZOE format 6` (ADR 0060, ADR 0067, ADR 0071); conformance green on it |
| N20 | Dead clients: `zoe serve` closes a connection that sends no frame for `--idle-timeout` (300 s by default; 0 turns it off) while no call of the connection runs, a connection whose socket takes no byte of a frame that waits for that time, and a connection whose transaction stays open for longer than `--transaction-timeout` (off by default), the `transaction-timeout` of ZEO, after a vote that passed; the close aborts the transaction and releases its locks. A stock client sends a heartbeat every 60 s and keeps its connection, and the transaction timeout closes no connection without a voted transaction (see "Command line" and "End of a connection") | must (phase 2) | a client that stalls after its vote loses its locks after the timeout, also when it reads none of its replies; a voted transaction that stays open past `--transaction-timeout` loses its connection, also when its client sends heartbeats, and the next connection of the client stays open while it has no voted transaction; a client that sends only heartbeats keeps its connection and its transaction; a client that waits for the reply of a call that runs longer than the timeout keeps its connection; a client that reads its replies too slowly to free room within the timeout is closed, also when it sends heartbeats; a client that votes, then reads nothing of a download, loses its connection and its locks after the timeout, and one that takes a few bytes within each timeout gets its whole blob |

## Architecture overview

One Rust crate implements the storage; two thin skins expose it, in-process and over the ZEO wire. Everything above the storage seam is today's Plone, untouched.

### Layers, top to bottom

1. **Plone / Zope, unchanged.** Worker threads, one `ZODB.Connection` and pickle cache each, `persistent` and `BTrees` as they are, `transaction` as it is. Lazy loading stays synchronous.
2. **Storage seam.** In simple mode, `zoe.Storage` implements `IStorage` and friends and is wrapped by ZODB's own `MVCCAdapter`, exactly like `FileStorage`. In clustered mode, the unmodified `ZEO.ClientStorage` talks msgpack to the server.
3. **Server skin (clustered mode only).** A tokio process: one task per client connection, pipelined requests with out-of-order replies, invalidation fan-out, blob streaming, health and metrics, in a single static binary with no Python inside.
4. **Storage core (the crate).** Synchronous, no tokio and no Python inside: the transaction coordinator (2PC state machine), the per-OID lock manager, conflict detection and resolution, pack, the blob store, and the `Storage` trait that backends implement.
5. **Durable store.** A backend behind the trait: redb first (embedded, ACID, single writer, MVCC), an append-only log with in-memory index as the speed option, FoundationDB or TiKV for Tier 3. Blobs are files beside the store, or an S3-compatible bucket with a local cache.

### Two modes from one core

`zoe.Storage(path)` and `zoe serve --path …` open the same directory with the same format: `zoe.redb` (the database), `lock` (the single-writer lock, an exclusive `flock` held while the store is open) and the blob store. A new database is written as `zoe.redb.new`, synced, renamed to `zoe.redb` and the directory synced, so a crash during the creation leaves no store or a complete empty one. Moving from one Zope instance to a cluster is: stop the instance, start the server on the directory, point the instances at it.

### One write, clustered mode

1. The client sends `tpc_begin`, one `storea` for each changed object, then `vote`.
2. The vote locks the written oids in oid order. Transactions on disjoint oids go on in parallel (F4).
3. For an oid with a newer serial than the client saw, tier 1, then tier 2 where the merge policy allows it, merge in Rust. The vote reply lists the oids that neither resolves. The client runs the `_p_resolveConflict` of their classes, stores the results and votes again, with the locks still held, or raises `ConflictError`.
4. `tpc_finish` allocates the tid and joins a commit batch (see "Group commit"). Once the commit is durable, the client gets its reply, and each other client one invalidation message.

### One read

`loadBefore(oid, tid)` gives the newest record of `oid` before `tid`, through the server or in the process. It waits for no lock of a writer.

In the process of ZODB, the reader of ZOE then decodes the record in Rust (ADR 0057). ZODB's `ObjectReader` gets each record that the reader does not decode, so the state is the same. [`zoe.reader`](../reference/python-api.md#zoereader) says which connections have the reader. `native-reader off` turns it off.

### Where async lives

In the server skin, and in the crates that talk to a network or to an agent: `zoe-client`, `zoe-bench`, `zoe-mcp` and the server mode of Loupe. The core is synchronous. The extension module `zoe._zoe` links tokio only through `zoe-client`, for the native client of F28, and starts its threads when the first native client opens, never at import; it never links rmcp (ADR 0001). The ZODB side of a client is synchronous; `prefetch` is how a client overlaps I/O, and the server answers prefetched loads out of order on the same connection.

## Storage core

The core is a synchronous Rust library, `zoe-core`, with no Python and no tokio inside; both skins call it. It owns correctness: the data model, 2PC, locking, conflict handling, pack and blobs. Backends own bytes.

### Data model

Each key space is a table of redb. Numbers are big-endian in a key, so its bytes sort as its numbers, and little-endian in a value. An oid and a tid are `u64`; a time is a `u64` of milliseconds since the Unix epoch. A *name* is its length (1 byte), then 1 to 255 bytes of UTF-8. A value with a checksum tag is the payload of a frame, which "Record framing" describes. A payload marked *z* has the codec of `compression`; the others have the codec 0. The previous serial is 0 where the table does not give it.

| Key space | Tag | Key | Value | Holds |
| --- | --- | --- | --- | --- |
| `records` | 1 | oid, tid | *z*: the pickle; previous serial: that of the previous record | the object versions; an empty payload marks a deletion by `deleteObject` |
| `txn_oids` | none | tid, oid | empty | the transaction index, one key per record (ADR 0026) |
| `txns` | 3 | tid | the status byte (1 committed; 0 committing is declared and never written), the oid count `u64`, then user, description and extension, each after its length `u32` | the transaction log |
| `blobs` | 2 | oid, tid | the BLAKE3 hash of the blob file (32 bytes), its size `u64` | the blob revisions (ADR 0023); a store without the table has no blobs |
| `sequences` | 5 | the sequence name, UTF-8 text | the first value that the store has not reserved, `u64` | the sequences (ADR 0024) |
| `kv_ephemeral` | 7 | the namespace (a name), then the key (1 to 1,024 bytes) | the expiry (a time), then the value | the ephemeral namespaces of F31 (ADR 0043); in a fork, the empty key marks a namespace that the overlay holds |
| `kv_expiry` | none | the expiry, then the key of the `kv_ephemeral` row | empty | the index of the expiries, for a sweep step |
| `kv_durable` | 8 | as for `kv_ephemeral` | the value; under the empty key, the tid of the last commit that wrote the namespace | the durable namespaces of F31 (ADR 0043) |
| `text_deltas` | 9 | a text delta: the oid of the catalog, the index id (a name), the rid (4 bytes, sign bit flipped), the tid; a clear delta: the oid, the byte 0, the index id, the tid | *z*: the length of the language (1 byte), the language (0 to 35 bytes of ASCII), the text (UTF-8); empty for an unindex and a clear delta; previous serial: the tid of the previous delta of the same key | the text deltas of F18 (ADR 0060) |
| `text_txn` | none | the tid, then the key of the delta without its tid | empty | the index of the deltas by tid |
| `outbox` | 10 | the topic (a name), the tid, its index in the transaction `u32` | *z*: the message, 0 to 1 MiB | the outbox of F34 (ADR 0064) |
| `outbox_consumers` | 11 | the topic (a name, or the byte 0 for the feed), the consumer (1 to 255 bytes of UTF-8) | the position, a tid, then the state (1 byte: 0 live, 1 dropped) | the consumers (ADR 0064) |
| `derivations` | 12 | oid, tid, the kind (a name), the name (a name, or the byte 0 for none), the part `u32` | *z*: 32,000 bytes of the value, the last part its rest; part 0 starts with the length of the value `u64`, at most 16 MiB | the derivations of F34 (ADR 0064) |
| `pack_window` | 13 | a header: the byte 0, the pack tid; a row: the tag of its key space (1, 3, 9, 14 or 15), the pack tid, its key there | a header: the time of the pack, the watermark that a revert sets, the state (1 byte: 0 open, 1 reverting), the close time; a row: its stored frame, for a record with the frame of its blob record | the retention window (ADR 0066) |
| `pack_marks` | 14 | oid, tid, the owner (a name) | the tid of the commit that set the mark | the marks (ADR 0066) |
| `pack_kept` | 15 | oid, tid | the pack tid, the record frame after its length `u32`, then the frame of its blob record or nothing | the marked revisions that a pack moved (ADR 0066) |
| `vectors` | 6 | the key of the text delta, the model id (a name), the number of the passage `u32` | the encoding (1 byte: 1 float32, 2 float16, 3 int8), the dimension `u16`, the start and the end of the passage `u32`, the components | the vectors (ADR 0071) |

Intent files have the tag 4. The first use creates the tables of the KV namespaces, F34, pack and the vectors; a new store has the others.

The table `meta` has text keys. Its values are not frames and have no tag; a number is a big-endian `u64`.

| Row of `meta` | Value |
| --- | --- |
| `format` | `ZOE format 6` |
| `last_tid` | the folded tid: the tables hold each commit up to it, the log the commits after it |
| `next_oid` | the next oid to give |
| `pack_watermark` | the tid of the last pack; no row before the first one |
| `object_count` | the number of oids with a record, a deletion included (ADR 0033) |
| `encryption` | the wrapped data key, 70 bytes, in an encrypted store only (ADR 0065) |
| `fork_base` | in a fork only, as the next rows: the path of its base (ADR 0063) |
| `fork_tid` | the tid at which the fork reads its base |
| `fork_base_txn` | the hash of its transaction row at that tid |
| `fork_branch` | the branch id in the frames of the fork |
| `fork_base_blob_dir` | optional: the blob directory of the base |

`loadBefore(oid, tid)` is a reverse range scan of `records` from `(oid, tid - 1)`, `load(oid)` is `loadBefore(oid, MAX)`, and `loadSerial` is a point read: the RelStorage history-preserving layout, which makes MVCC and `history()` free.

The directory `wal/` holds the write-ahead log. An entry is one commit batch, each frame byte for byte as in the tables. ADR 0056 gives the bytes of a segment, an entry and the ops 1 to 8, ADR 0060 the op 9, ADR 0067 the ops 10 to 12.

A change of a key space, a key, a value, a tag, an op, a flag or a row of `meta` is a new format name, with a step of `zoe migrate`. An open takes `ZOE format 6` only: any other name fails with `Format`. [`zoe migrate`](../reference/cli.md#zoe-migrate) moves a store of format 5, 4 or 3. ADR 0067 and ADR 0071 declare the formats 5 and 6.

### KV namespaces (F31, ADR 0043)

A namespace holds keys and values beside the object graph. An ephemeral key has a TTL, for sessions and locks. A durable key stays until a delete, for the registry.

- **Staging.** `kv_set` and `kv_delete` stage a write in the transaction. It takes no lock: of two transactions that write one key, the later tid wins.
- **Finish.** The commit batch writes the staged writes after the records, so they commit with the transaction and are as durable (N1). A transaction with only namespace writes commits with a tid and a transaction row with an oid count of 0.
- **Reads** give the last committed value, not the value at a snapshot. An expired key reads as absent.
- **The sweep step** removes at most 1,000 expired keys. `zoe serve` and `zoe.Storage` run it once a minute for each writable store, and at once after a full step.

### Derivations (F34, ADR 0064)

A derivation is a value that a worker computes from one record, such as a scale of an image. The store keeps it under the oid and the tid of the record, a kind and a name (F34). It is not a record: a put is a backend write of its own, outside the commit sequencer, that writes no transaction row, takes no per-OID lock, raises no conflict, sends no invalidation and makes no vote fail. An embedding is one too, but it lives in `vectors` (see "Vectors"). ADR 0064, sections 6 to 8, gives the design, `crates/zoe-core/CLAUDE.md` the invariants, and the [reference](../reference/python-api.md#zoederivations) the calls.

- **The record comes first.** In its write, a put checks that the store holds the record and that it is not a deletion. So a put never leaves a value of a record that a pack removed.
- **What makes a value die.** The next record of the oid does: a reader then asks for the new tid. A pack removes the values of each record that it removes. A put with a retention, `keep`, also removes the values of its oid and kind that are dead for longer.
- **A lost put is a miss.** A put has no sync. The next synced write of the store makes it durable, at the latest the sweep step of each minute. A crash before that loses the put whole, and the worker computes the value again.
- **No wrong value.** A read gives a value only under its own key. A damaged value is an error, never an absent value.
- **The copies.** A fork reads the values of its base (see "Forks"). A dump and a `Data.fs` hold none.

### Vectors (F21, F34, ADR 0071)

A vector is the embedding of one passage of one text delta by one model. A passage is two byte offsets into the UTF-8 text of the delta. The vectors live in `vectors` (tag 6), one row for each passage of each text delta and each model, under the key of the delta, then the model and the number of the passage (see "Data model"). So the rows of one delta are one range, and the rows of one delta and one model a range inside it. The calls are calls of the core: the faces on the wire and in Python come with the follower and the search.

- `Store::vector_put(catalog, index, rid, tid, model, passages, encoding)` puts the vectors of one text delta for one model: the start, the end and the vector of each passage, in order, in the encoding float32, float16 or int8 with a scale. It is one backend write of its own, with no sync, outside the commit sequencer, as `derivation_put`: it writes no record and no transaction row, takes no per-OID lock, raises no conflict, sends no invalidation, and never makes a vote fail. In the same write it reads the delta from `text_deltas`, else from the backlog of the write-ahead log, under the read lock of the backlog inside the write of redb. No delta under the key is `NoDelta`; a delta that does not read is `CorruptText`; an unindex is `InvalidVector`. A clear delta has another key, so a put never names one. It checks each passage against the text of the delta: the start before the end, the end at most the length of the text, both on characters, and each start after the start before it. It checks one dimension for every passage, from 1 to 65,535, a finite value for each component in its encoding (float16 holds at most 65,504), and the model id, 1 to 255 bytes of UTF-8. Else it fails with `InvalidVector` and writes nothing. It removes every row of the delta and the model, then writes the new rows with the numbers 0 to n − 1, so a put replaces the vectors of a text whole; a put with no passage removes them. The int8 encoding takes the largest absolute component as the scale s, and stores round(x × 127 / s) for each component x.
- A read-only store refuses a put with `ReadOnly`, and an encrypted store with `Unsupported`, before any read. A put checks the quota (`Options::quota`) as the vote does, before any read, and fails with `QuotaExceeded`. A put marks the store, as a put of a derivation does: the next sweep step, or any other synced write, makes it durable. A crash before that loses the put whole, never a part. A commit batch on the log path never waits for a put; a direct batch, a slice of the fold or a pack batch waits for at most one put, because redb has one writer. The first put with a passage creates the table, so a store that never takes one has none.
- `Store::vectors(catalog, index, rid, tid, model)` reads the rows of one delta and one model in one snapshot, in the order of their numbers. A frame that fails its checksum, a payload that does not decode, a component that is not finite, a missing number and a key out of its range raise `CorruptVector` with the catalog, the index, the rid, the tid, the model and the number, never an absent vector. An encoding, a codec or a flag that format 6 does not declare is `Format`.
- `Store::vectors_as_of(catalog, index, model, before, each)` reads a whole index as of a tid: for each rid, the live delta before `before` by the rules of the deltas (the newest delta, not an unindex, not before the newest clear delta), with its text and the vectors of the model. A rid whose live delta has no vectors of the model gives nothing. It reads in chunks of whole rids, and the deltas and the vectors of a chunk in one snapshot, so a reader sees the old passages of a text or the new ones, never a mix. The reads never look past the last published tid.
- `Store::vector_drop(catalog, models, indexes, after, limit)` scans the range of the catalog after the key `after`, and removes at most `limit` rows whose model is not in `models` or whose index is not in `indexes`, in one backend write with no sync. Empty lists remove every row of the catalog. It gives the rows that it removed and the key of the last row that it read, the `after` of the next call, or none at the end of the range.
- Pack removes the vectors of each delta that it removes, in the write that removes the delta (see "Pack"). Undo moves no vector: the delta of an undo gets its own vectors.
- A fork reads the vectors of its base (see "Forks"). An encrypted store holds no vector (ADR 0071, section 9).
- A dump holds the vectors of the text deltas of each of its transactions, the entry `V`, and `zoe restore` puts them back byte for byte (see "`zoe backup` and `zoe restore`"; ADR 0071, section 10). `Store::delta_vectors(catalog, index, rid, tid)` reads the rows of one delta for each model, in key order and in one snapshot, each with its offsets, its encoding and its payload byte for byte, with the checks of `Store::vectors`. `Store::vector_restore(catalog, index, rid, tid, model, payloads)` is the put with stored payloads: it writes each payload byte for byte, checks it as a read does, and checks one encoding, one dimension and starts that increase for the rows; every other rule of the put holds. `zoe convert --to-data-fs` leaves the vectors out, since a `Data.fs` holds no vector, and its report and its warning count them; `--from-data-fs` makes none.
- `zoe verify` reads every row: the frame, with the codec 0 and the previous serial 0; the key; the payload, with finite components; the delta, which exists and is a text delta with a text; the offsets in that text; the numbers 0 to n − 1, with starts that increase, one encoding and one dimension, for each delta and model; one dimension for each model in the store. A finding names the catalog, the index, the rid, the tid, the model and the number, never the text or a component, and the key `vectors` of the report gives the texts, the passages, the bytes, the dimension and the encoding of each catalog and model. The scrub checks every row with the tag 6, and the link of each row to its delta in `text_deltas`.

### The outbox (F34, ADR 0064)

A transaction can say what must happen after its commit: it stages messages on a topic, and the consumers of the topic read them after the commit (F34). ADR 0064, sections 1 to 5 and its amendment, gives the design, `crates/zoe-core/CLAUDE.md` the invariants, and the [reference](../reference/python-api.md#zoeoutbox) the calls.

- **With its transaction.** A message commits or aborts with the objects of its transaction. A transaction stages at most 1,000 messages and 1 MiB of payloads in all: past either bound, its commit fails.
- **At least once, in commit order.** The store keeps the position of each consumer: the tid of the last transaction whose messages it passed. A consumer reads, does its work, then acknowledges the tid of the last message that it handled. After a crash, it reads from its position again. A read gives whole transactions, so an acknowledgement passes no message that the consumer did not get. It gives published commits only, so a consumer that loads an object after a message sees the commit of the message. A damaged row is an error, never an absent message.
- **From the subscribe on.** A new consumer starts at the last published tid. The sweep step removes a message when every live consumer of its topic passed it. A topic with no live consumer keeps none.
- **A consumer that falls behind.** The sweep step drops a consumer when the oldest message after its position is older than `outbox-max-age`, 7 days by default. The consumer loses the messages after its position. Its reads and its acknowledgements then fail with `ConsumerDropped`, and the log names it. A new subscribe makes it live again at the last published tid.
- **The named consumers of the feed** are consumers of the empty topic, with a tid of the transaction rows as position (see "Change feed"). A pack keeps every transaction row from the lowest position of the live ones on, also a row that keeps no record.
- **The copies.** The outbox of a fork starts empty (see "Forks"). A dump holds no message and no consumer: after a restore, the consumers subscribe again. `zoe convert --to-data-fs` leaves the outbox out, and warns when a live consumer did not pass every message.

### Tids

A tid is ZODB's 8-byte `TimeStamp`. The core makes it at `tpc_finish`, under the commit sequencer: the later of the clock and one tick after the last tid. So tids always increase (ADR 0014).

Only a restore transaction, for a copy or a replication, takes the tid of its client, at `tpc_begin`. The tid must be after the last tid, at `tpc_begin` and again at `tpc_finish`, and below `MAX`.

**The deferred restore.** Only the converter of `Data.fs` uses it: every other commit is durable when `tpc_finish` returns. A deferred commit is visible at once, and durable with the next durable commit or `Store::sync`. A crash loses each deferred commit after the last durable one, and the store ends at a whole commit. The blob files are durable in their places before their records are; when that placement fails, no later commit of the open store becomes durable (`crates/zoe-core/CLAUDE.md`).

### Two-phase commit, per transaction

```
Begin ──storea*──▶ Staged ──vote──▶ Locked ──tpc_finish──▶ Durable ──▶ Invalidated
```

- `Staged`: the pickles are in memory up to `staging-memory`, and beyond it in a spill file, which is never durable data.
- `Locked`: the vote holds an exclusive lock on each written oid, and a shared lock on each oid of `checkCurrentSerialInTransaction`. It resolves the conflicts here, so a vote that fails has written nothing to the tables or the log.
- `Durable`: the transaction is durable before `tpc_finish` returns, except for a deferred restore (see "Tids"). A crash leaves all of it or nothing.
- `Invalidated`: the other Connections or clients get the oids, never before the commit is durable (see "Commit publication" and "Invalidations").

### Lock manager

A `HashMap<oid, LockState>` with a wait queue per oid, protected by one mutex (contention on the map is negligible against disk time; a sharded map is a later optimisation). Locks are acquired in ascending oid order, so two transactions cannot deadlock on each other; a transaction that must wait releases nothing and queues once. Shared locks (readCurrent) and exclusive locks (writes) follow the usual compatibility matrix. A lock-wait timeout (default 10 s) turns a wait into a `ConflictError`, so a stuck client cannot stall the store.

### Early write-intent locks (extension, ADR 0044)

An early write-intent lock makes the second writer of a hot object wait before it reads, not conflict after its work (F7). The client asks for it for hot classes only, off by default, and a stock client never does (see "Lever 3: early write-intent locks (ADR 0044)").

- [`lock_intent(oids)`](../reference/protocol.md#extensions) waits as a vote waits, and returns the current serials when it holds every lock. It takes no lock hand-off, so the store holds the commit of each serial.
- The locks come in ascending oid order: a request at or below an oid that the owner holds fails with `LockOrder` and takes nothing. The next transaction of the owner adopts them. A vote that must wait for a lower oid first releases the intent locks above it, then takes them again.
- The locks are advisory: the vote checks every serial. A lost lock, at the end of the connection or after 60 s without a `tpc_begin`, can cost a `ConflictError`, never a wrong commit.

### Conflict resolution dispatch

#### 1. Detect

For each staged `(oid, serial_seen)`, compare with the current serial; equal means no conflict.

#### 2. Tier 1, structural

Tier 1 (F5, F6) merges in Rust the conflicts of `BTrees.Length.Length` and of the buckets, sets, BTrees and tree sets of every BTrees family but `fs`, in the vote and an undo. The merged record equals that of ZODB's resolver, byte for byte, when that resolver imports each class under the name in the record. As in BTrees, a tree merges only when it holds one bucket inline.

**It never guesses.** A comparison that Rust cannot make, a record that does not decode or an object outside the model gives no answer: the conflict goes on as without the merge. A refusal fails the vote with `ConflictError`.

Three switches, off by default, merge where ZODB's resolver refuses:

- `posting-dicts`: two rules for the postings of ZCTextIndex (ADR 0042).
- `split_merges`: the split merge, of concurrent splits in one BTree (ADR 0048).
- `folder_orders`: the order merge, of concurrent creations in one plone.folder folder (ADR 0052).

The last two never run in an undo. The profile `zoe.plone:default` sets both to `on`; the [lowest mode](../reference/python-api.md#the-modes-that-the-sites-of-a-database-share) of the sites wins. Details: the `CLAUDE.md` of `zoe-core` and `zoe-pickle`.

#### 3. Tier 2, field-level

Tier 2 (F5, F6, F30) merges two changes of one persistent object field by field. It runs in the vote that takes the locks, after tier 1, on a stale written oid whose class is not a class of tier 1 and whose entry in the merge policy has `tier2` `on` or `shadow`. ADR 0046, sections 4 and 10 to 12, holds the rules, and the [Python API](../reference/python-api.md#zoepolicy) each strategy.

**The fields.** The state of each record is a dict of str fields. A change of one side, or the same change of both sides, stands. A field that both sides changed differently takes its strategy:

- `strict`, the default, refuses;
- `lww` takes the value of the transaction that votes, `max` the greater one, and `sum` adds the two changes of an int;
- `union` and `append` keep the new items of both sides. `append` refuses when a side did more than append and, with the option `state`, when the committed side changed the state;
- `keys` merges a dict key by key, and refuses two different changes of one key.

A delete against a change refuses, and so do two changes of a group of coupled fields that disagree. A refusal fails the vote with `ConflictError`.

**It never guesses.** Records of different classes, a value that the strategy does not take, or a merge past its step budget gives no answer: the conflict goes on to tier 3. So does a state where two fields hold one mutable object: a list, a dict, a set, or an object other than a `DateTime`.

**A mapping class.** An entry names one class, not its subclasses. The state of a `PersistentMapping` is one field, `data`, so a site gives `data` the strategy `keys` in the entry of a subclass of its own, whose keys are independent. It never names `persistent.mapping.PersistentMapping` or `Persistence.mapping.PersistentMapping`: the root of each database and the WebDAV locks of `plone.locking` are of these classes.

#### 4. Tier 3, the long tail

Classes with their own `_p_resolveConflict` and no policy. The core keeps the locks of the vote and returns the committed states. In server mode, the reply of `vote` lists each such conflict as a ZEO 6 server with `client-conflict-resolution` does: `{oid, serials: [committed, read], data}`, where `data` is the pickle that the client stored. Every stock `ZEO.ClientStorage` accepts this reply, with no negotiation: it loads the read and the committed states with `loadSerial`, runs the method locally, where the class already lives, re-stores the resolved state over the committed serial and votes again. The locks stay held between the two votes, where a stock ZEO server releases its commit lock. The second vote takes no lock, checks every serial again, and replies `[]` or fails. A class that does not resolve raises `ConflictError` in the client, which aborts; a client that disconnects between the two votes releases the locks. In-process mode runs the method through the `ConflictResolvingStorage` mixin, with the same vote. A stale read-current serial is never resolved, nor is a new object, a deletion or a deleted object: the vote fails at once. Only rule 1 of the split merge lets a stale read-current node through, and it writes nothing.

#### 5. Unresolved

The vote fails with `ConflictError`, or the client raises it when the class does not resolve. No tier ever runs Python on the server.

#### Modes and the resolution log

Tier 1 is `on` (the default), `shadow` or `off`, for all its classes or for one. `<zoe>` and `zoe serve` take [the same keys](../reference/zope-conf.md#zoe).

- **The policy wins.** A switch of the merge policy wins over the key of the same name. `split_merges` and `folder_orders` have no key, so a copy of the store keeps them.
- **Shadow mode** runs a merge and logs its result, and the conflict goes on as without it. So a shadow mode of a key without `resolution-log` fails the open, and one of the policy gives a warning.
- **[The resolution log](../reference/metrics.md#the-resolution-log)** is a file of JSON lines beside the store, one for each result of tiers 1 and 2. It holds users and descriptions, so it is off by default. The conflict log is another file (see "Commit forensics, `zoe replay`").

### The classes and the profile of `zoe.plone`

Each class makes each item of a stock mapping a field, which tier 2 merges (F30; ADR 0046, sections 9 to 12; the [guide](../guide/plone.md#the-profile-zoeplonedefault)):

- **`zoe.plone.history.WorkflowHistory`** ends the conflict of two transitions of one object from one snapshot, when each status of the committed one keeps the old state, as a comment does. Two changes of state from one state still conflict. A type opts in with the behaviour `zoe.plone.history`.
- **`zoe.plone.properties.PrincipalProperties`** ends the conflict of two logins. PAS keeps the properties of each member and group as a dict in a shared bucket, where the resolver of BTrees refuses any two changes. The bucket now holds references, which tier 1 merges, and the two login times take `max`. Two changes of another property of one principal conflict.

**The profile** `zoe.plone:default` moves the stock values to the classes and writes the merge policy, with both classes on and an entry derived for the class of each Dexterity type:

- the fields merge one by one: `modification_date` takes `max`, the marker of the versioning backend `lww`, the others `strict`;
- an `@invariant` couples the fields of its interface and those that it reads; a class whose group would be empty never merges.

The derived entries start in shadow mode, but the profile switches on the two container classes of stock Plone, with `folder_orders` and `split_merges`. A site changes them with `zoe-merge-policy.json` in a profile of its own. The policies of the sites of one database add up.

**The way back.** A client without `zoedb`, a stock ZEO client included, loads these records as broken objects: it cannot read the properties of the members, nor the histories. So before a site leaves `zoedb`, it imports `zoe.plone:uninstall`, which gives the stock values back, and packs ([Uninstall](../guide/plone.md#uninstall)). `zoe convert --to-data-fs` refuses a store that still holds one.

### The merge policy

The merge policy is a versioned object in the store, so it is transactional and the server reloads it on change (F6, ADR 0046). It is `root['zoe.merge_policy']`, with a version, the switches and an entry for each class; [`zoe.policy`](../reference/python-api.md#zoepolicy) gives the keys and the functions. The core reads it only at a vote with a conflict, or at an undo that merges. A policy that does not read counts as no policy. `zoe.plone` derives it from the Dexterity schemas and an overrides file, and Loupe edits it.

**Shadow first.** A derived entry starts in shadow mode, and a site switches its class on once its log shows that the merges are right. The classes of `zoe.plone` and the two stock container classes start on. When the client resolves a conflict that shadow mode merged, the second vote compares the two records and logs the result.

### Pack

A pack removes old revisions, and the objects that nothing refers to (F8). See ADR 0025, ADR 0066, the [guide](../guide/pack.md), [`<zoe>`](../reference/zope-conf.md#zoe) and [`zoe pack`](../reference/cli.md#zoe-pack).

**What it keeps.** T is the lower of the requested tid and the last tid. A pack at T keeps every record after T and, for each object that a reader at T or later can reach, the newest record at or before T, a deletion included. With `pack-gc` false, that record stays for every object, unless it is a deletion. The mark starts at the root object and each object that a record after T refers to; weak references and references into another database keep nothing. Every other record goes, with its blob and derivations.

A transaction row before T goes when it keeps no record and no text delta, also when its commit wrote no record. The row at T stays, and the rows that a live consumer of the feed still needs (ADR 0064). In a reachable catalog, the live text of a document at T or later never changes; an open text index caps T (ADR 0060).

**How it removes.** Reads never wait, and a commit waits for one batch at most: online, a pack pauses after each (F26). The first batch writes the watermark W: nothing at or before W can be undone (F11), and only a revert lowers W. A blob file goes only after the removal of its record is durable. After a stop or crash, the store is valid, and the next pack at T or later removes the rest. A reachable record that does not decode fails the pack before any removal; a failed checksum stops it.

**Marks** (F36). A pack moves a marked revision that it would remove into the kept revisions, with its blob, where only `loadSerial`, `loadBlob` and `history` read it (ADR 0069). When the mark is gone, the next pack removes it.

**The retention window** (F26). With `pack-retention` above 0, a pack moves the rows into a window that no read opens, until the close removes them for good.

- `zoe pack --revert`, offline, gives back the window at W: records with their blobs, transaction rows, text deltas, kept revisions, marks, and the watermark before the pack. The commits after the pack stay.
- It cannot give back derivations, vectors, the rows of a pack without retention, or a window whose close began.
- A refusal changes nothing. A revert that stops must run again before the store serves.

**Forks.** The pack of a fork removes rows of its overlay only (see "Forks").

### Blobs

The blob store is the directory `blobs/`, or that of `blob-dir`, in ZODB's `BushyLayout`, so existing tools understand it (ADR 0023). A committed file is read-only and never changes. The S3 blob store of F38 is not built.

- **The order.** The finish syncs an intent file that names the tid and the oids, moves each file into its place, then writes the blob records with the records. So a crash never leaves a blob record without its file.
- **After a crash**, a writer open removes the files that an intent file names and that have no blob record, in the store or in an open retention window. It keeps the files of the clients of a shared blob directory.
- **Errors.** A file that cannot go into its place fails only its own commit. A failed sync halts the store.
- **Reads** through the core check the size and the BLAKE3 hash, and a mismatch is `CorruptBlob` (N13). In the process, `loadBlob` gives a path, and ZODB reads that file with no check.

### Undo

Every `(oid, tid)` record stays until a pack, so the undo of a transaction T (F11) stores, for each oid of T, the state before T, or a deletion when T created the object. Several undos in one transaction undo one over the other.

**A later change.** When a later transaction changed the object, the undo is a three-way merge: the state of T is the base, the current state the committed one, and the state before T the new one. Tiers 1 and 2 merge it as the vote does, but a field of strategy `lww` that both sides changed refuses, so an undo never drops a later change silently. What no tier resolves goes to `tryToResolveConflict` in-process, as in FileStorage, and fails the undo in `zoe serve`, which runs no Python. A text delta has no merge: a later change of its text, or a later clear of its index, fails the undo (ADR 0060, section 5).

**What fails with `UndoError`:** a merge that refuses, a transaction that cleared a text index, and a creation, a deletion or a blob that a later transaction changed. For the blob, FileStorage gives the earlier one back. Nothing is undoable at or before the last pack: the undo, its vote and its finish check it.

**The locks.** The undo takes no lock: the vote locks its oids and checks their serials as for `store`, and its texts with `TextConflict`. A blob undo links the earlier file, or copies it where the filesystem cannot link. `crates/zoe-core/CLAUDE.md` gives the steps.

**The undo log.** `undoLog` and `undoInfo` give the transactions after the last pack, newest first, with the [keys of FileStorage](../reference/python-api.md#zoestorage). `size` is the length of the record that FileStorage writes for the same transaction. It costs a read of each record of the transaction.

### Record framing: checksums, compression, encryption

The value of each row that has a checksum tag in "Data model" is a frame. Intent files are frames, and the entries of the write-ahead log hold frames. A frame is a 32-byte little-endian header, then the typed-field slots, then the payload. The header holds the frame version (byte 0), the flags (1), the codec (2), a reserved byte (3), the branch id as a `u32` (4 to 7), the previous serial (8 to 15), the payload length as a `u32` (16 to 19), the length of the typed-field slots as a `u16` (20 and 21), two reserved bytes (22 and 23) and the checksum (24 to 31). The flags byte is `0x01` in an encrypted store and 0 in a plain one. The branch id is 0, or in a fork the branch id of its overlay (ADR 0063, section 6).

**The checksum (N13).** It is xxh3-64 over the tag of the key space, the key of the row, bytes 0 to 23, the slots and the stored payload (ADR 0020, section 3). The tag is not stored: a reader takes the tag of the table or the file that it reads. ADR 0067, section 5, lists the tags, and ADR 0071 declares the tag 6. Each read verifies the checksum and the branch id. So a flipped bit in a frame, or a frame under another key, in another key space or of another branch, never reads as data. The read fails with the corruption error of its key space, such as `CorruptRecord` or `CorruptText`, never with a `POSKeyError` and never as an absent value. `crates/zoe-core/CLAUDE.md` lists these errors.

The checksum does not protect the pages of redb around the frames, and redb does not check them on a read. A flip there can hide a row, give a stale read or fail the open (ADR 0020, "Consequences").

**Compression (N14).** The codec 0 is the data as it is, and the codec 1 is one zstd frame. The setting `compression` is `none` by default: a cold read of a large record is faster without zstd (ADR 0020, "Context"). With `zstd`, the store keeps a compressed payload only when it is smaller. Transaction rows, blob records and intent files take the codec 0. A store reads every codec whatever its own setting. A zstd payload is valid only when it is exactly one standard zstd frame (its magic number is checked), the length that it states is at least 1 and at most `u32::MAX` and 32,768 times the stored length, and it decodes to exactly that length; any other payload is a `CorruptRecord`. A later codec adds a dictionary trained on a sample of the store's own records, kept in the store header and versioned.

**Encryption (N14, ADR 0065).** An encrypted store seals its frames, blob files, spill files and dumps with AES-256-GCM. This protects a copy of the files, not a running process.

- The wrapping key is 32 bytes that the operator keeps outside the store, in a file, behind a command or in `ZOE_ENCRYPTION_KEY` (see [Give the key to a store](../guide/encryption.md#give-the-key-to-a-store)). It wraps the data key, which the row `encryption` of `meta` holds. A store is encrypted from its creation: no tool encrypts or decrypts it in place. `zoe rekey` changes the wrapping key and no frame.
- The store compresses, seals, then computes the checksum. The seal binds the payload to its key space, key and header. A nonce never comes from the key of a frame (sections 3 and 4).
- A fork of an encrypted base has its own data key (section 5).
- An encrypted store has no text index and no vectors, and refuses a shared blob directory and a conflict log (sections 8, 10 and 15; ADR 0071, section 9).
- ZODB opens a blob by its path, so an encrypted `zoe.Storage` gives it plain copies outside the store folder (see [Blobs in the process](../guide/encryption.md#blobs-in-the-process)).
- These stay plain in the store folder: the keys of every table, the transaction index, the expiries, the frame headers, the other rows of `meta`, the names and sizes of the blob files, and the headers of the log. Section 14 and [What stays plain](../guide/encryption.md#what-stays-plain) also list the plain files outside it.

**The scrub (N13).** `Store::scrub` is one walk of every frame, every blob file and the links between the tables. It lists each fault once, with its key space and key, and never stops at a fault. It writes nothing, runs beside writers and packs, and needs no key: it checks the stored bytes and opens no seal. [`zoe scrub`](../reference/cli.md#zoe-scrub) runs it on a closed store, and `zoe serve --scrub-interval` on a schedule, with [metrics](../reference/metrics.md#metrics). `crates/zoe-core/CLAUDE.md` holds its rules.

### Forks

A fork is an overlay store over a base (F24): a read falls through to the base as of one transaction, the fork tid F, and each write lands in the overlay. It copies no record, so its make takes no longer on a large base, and deleting its folder discards it. It does the work of ZODB's `DemoStorage`: the layers of `plone.app.testing` can stack forks, an upgrade is rehearsed on a fork of a production copy, and `zoe replay` works in one. A fork never merges back: what is kept is made again on the base. ADR 0063 gives the design, and the [guide](../guide/forks.md) the use and each refusal.

The `meta` rows of a fork name the folder and the blob directory of its base, F, the branch id of its frames, and a proof of the base, the hash of its transaction at F. The base keeps no trace of its forks, and can be a fork itself.

**The rules:**

- **No read shows a commit of the base after F.** A read takes the overlay first, then the base as of F, and a deletion in the overlay hides the object of the base. Only sequences and ephemeral namespaces, which have no history, read the base as of now.
- **No write reaches the base**, in any mode and after any crash. An undo on the fork can undo a transaction of the base: it writes into the overlay, and a blob becomes a copy.
- **Every tid of the overlay is after F**, and `new_oid` starts at the next oid of the base.

**What a fork shares with its base, and what starts empty:**

- **Shared as of F**: the records, the blobs, the text deltas, the derivations and the vectors. A value of the overlay hides the value of the base. A delete or a drop of a derivation or of vectors acts on the overlay only, so a value of the base stays visible (ADR 0064, section 11; ADR 0071, section 9).
- **The outbox** starts with no message and no consumer, and never reads the base.
- **A KV namespace** reads from the base until the first commit of the fork that writes it, which copies the whole namespace into the overlay. A read of a durable namespace that the base wrote after F fails with `Fork`.
- **A sequence** starts from the larger of the two ends, so the fork gives no value that the base gave before the fork opened.
- **The text index** is the index of the base, read-only, while that index stops at F or before. The fork builds its own after its first commit that writes a text of the catalog, or when no index of the base serves (ADR 0063, section 8).
- **The catalog mirror** is built from the view of the fork. **The marks** are refused with `Fork`.

**The pack** of a fork removes rows of the overlay only (see "Pack"). It keeps the newest record of the overlay of each object that the base holds, and each delta that hides a delta of the base. A pack at F or before removes nothing.

**The open** of a fork opens its base for reads only, under a shared lock. Many forks can hold one base; a writer of it then gets `Locked`, and so does a fork while a writer holds it. The open fails with `Fork` when the base is missing, was not closed cleanly, was packed after F or does not match the proof, and with `Format` when the base has another format.

**Two ways to make a fork:**

- `zoe fork` and `zoe.fork` fork a closed base at its last tid, or at the newest tid at or before `--at`.
- `zoe.Storage.fork` forks an open storage at its last tid. The base goes on committing, and its packs stop at F while the fork is open. With `durable=False` the overlay syncs nothing, so a crash can leave it in any state: it is for the forks of tests (ADR 0063, section 9).

**The tools** ([reference](../reference/cli.md#zoe-fork)): `zoe verify` reads through the fork and does not verify the base. `zoe scrub` and `zoe pack` act on the overlay alone. `zoe backup` refuses a fork, because a dump of the overlay alone does not restore; `zoe convert --to-data-fs` keeps a fork whole. `zoe migrate` moves a fork after its base, and never writes the base. Loupe and `zoe serve` open a fork folder as any store.

**Known limits:**

- **A running server makes no fork**: this is not built.
- **A pack of the base after F loses the fork**: its next open fails with `Fork`, unless a revert of the pack sets the pack watermark back. A pack that already runs when `zoe.Storage.fork` makes the fork does the same.
- **The base has no writer while a fork opened from its folder reads it.** So a rehearsal needs a copy of a live store.
- **The fork holds the absolute path of its base**, so it does not open while the base is at another path.
- **The first write of a namespace copies it.** When the base wrote a durable namespace after F, that commit alone fails with `Fork`. A row of the base that does not decode, or a commit of the base to a durable namespace during the copy, halts the store of the fork; no acknowledged commit is lost.
- **The build of a text index takes time.** A fork made within 500 ms of a text commit on its base starts that build at its first commit, about 255 s on one million documents. Until a build ends, a text query costs more with each text of the fork.

### Commit forensics, `zoe replay`

A conflict on a production site happens once, under a load that no test gives again. ZOE records it, and `zoe replay` raises it again on a fork of the store (F35): the operator sees what the transaction read and wrote, and runs the resolver on the same states. ADR 0068 records the design. The reference holds the settings of [`<zoe>`](../reference/zope-conf.md#zoe), of [`<zoeclient>`](../reference/zope-conf.md#zoeclient) and of [`zoe serve`](../reference/cli.md#zoe-serve), [the command](../reference/cli.md#zoe-replay) and [the conflict log](../reference/cli.md#the-conflict-log). The [guide](../guide/troubleshooting.md#a-conflict-that-happened-once) gives the steps.

- **The read set** holds the oid and the serial of each object that a sampled transaction read, loaded or changed in one Connection, and nothing else. It is off by default: `read-sets` is the share of the transactions that send one. It goes in the transaction extension, so the transaction row keeps it. `undoLog`, `undoInfo` and the iterators show it; the feed leaves it out.
- **The record of a conflict** is one line of the conflict log, a file beside the store, off by default. `zoe serve` writes one for each conflict of a vote of its clients, and `zoe.Storage` for its own votes, sampled or not. It holds the staged pickles with their serials, what the tiers did, the read-current oids, the read set and the fork tid, but no user and no description. Its side is `server` when a vote of the store raised the conflict, and `client` when the resolver of Python refused it or the transaction ended before a second vote passed. The process creates the file with the mode 0600, and no log line, metric or trace holds a part of a record.
- **An encrypted store** refuses the conflict log, because a record holds pickles in plain bytes. The read sets stay allowed: the transaction row is sealed.
- **`zoe replay --conflict ID`** makes a fork at the fork tid of the record, stores its pickles there, votes with its modes, and aborts. It exits with 0 only when the conflict comes again. It writes only in the fork, which stays for the operator. The vote runs tiers 1 and 2 and, with `--python` in the console script of the wheel, the `_p_resolveConflict` of the classes of the site.
- **`zoe replay TID`** makes a fork at the transaction before TID, prints the read set and the write set of TID, and votes it again: the vote passes unless the store is damaged.
- **A replay cannot raise again** a `TextConflict`, which gets no record, a conflict on a blob, whose file the record does not hold, a conflict on a store that a pack passed after the fork tid, or a read of a namespace that the base wrote after the fork tid.
- **The stand-in of G6.** `just bench replay conflicts` records the conflicts of a B5 run of `edit` with every transaction sampled, replays each on a fork of its own, and passes only when all come again.

### Pack safety

`zoe pack --dry-run` prints what a pack would remove, by class and by size, without touching the store. A client marks a revision, and a pack keeps it until the mark is cleared (`zoe pack --keep`, see "Pack"). With the retention window (`pack-retention`, a number of days, see "Pack"), a pack does not delete at once: the rows that it removes move into the window of the pack, `zoe pack --revert` gives the last window back while it is open, and the close removes the rows when the window is due. Without `pack-retention`, a pack removes records at once. The packs of `zoe serve`, of ZEO and of `zoe.Storage` run in steps between the commits (see "Pack"): each step removes at most `pack-step` rows in one backend write and pauses `pack-pause` after it, so a commit waits for one small step and there is no pack weekend. `zoe pack` stays the full pack, for migrations and for a store that no process serves. `zoe-bench pack` measures the p99 of the reads and of the commits during both (`bench/README.md`).

### Guardrails

N16 asks for limits that keep one site from filling a server. None is set by default. The settings: [`zoe serve`](../reference/cli.md#zoe-serve), [`<zoe>`](../reference/zope-conf.md#zoe), [`zoe.Storage`](../reference/python-api.md#zoestorage).

**The limits.** `max-record-size`, `max-transaction-size` and `max-blob-size` refuse a `store` before anything is written, with a `StorageError` that names the key; `zoe serve` gives it at the vote. A restore transaction checks no size limit, so a copy never refuses what its source took. Yet a pickle or a text delta has at most 3,221,159,877 bytes before its compression, and a namespace value 8 bytes less: redb takes a value of at most 3 GiB. `staging-memory` refuses nothing: the pickles past it go to a spill file. `lock-warn` and `transaction-warn` of `zoe serve` log and count long locks and slow transactions.

**The quota** is the most bytes that a store holds. It counts the keys and the values of every table, the commits of the write-ahead log as the rows that they become, and the blob files. It does not count the overhead of redb, nor the blob files of a retention window or a kept revision, so the disk needs more room.

- **What checks it:** a vote that stores a record or a blob, in a restore transaction too, and a put of vectors. While the store holds its quota or more, each fails with `QuotaExceeded` and writes nothing, and the vote holds no lock.
- **What never checks it:** a read, a pack, an undo, a deletion, a sweep, a put of a derivation, such as a scale, and a transaction that writes only namespace rows, text deltas or outbox messages. The rows that they write count, so they can take the store past its quota.
- **What gives room:** a pack, by the rows and the blob files that it removes. With `pack-retention`, the rows count until their window closes.

A thread counts the tables once after the open (N7). Until it ends, the length of the database file stands in, so a store near its quota can refuse votes. See the [guide](../guide/server.md#quotas).

### The storage trait

The trait `Backend` separates the core from the tables (ADR 0002). **The core owns** the locks, the two-phase commit, the conflict resolution, the group commit, the invalidations and the blob files. **A backend owns** the rows of "Data model": it stores and reads bytes under their keys, and a `WriteTxn` is one atomic write, durable when its `commit` returns. The documentation of `crates/zoe-core/src/backend.rs` gives the contract of each method. Three backends implement the trait: redb, the log over redb (`src/wal/`), and a fork (`src/fork/`).

**A new backend** implements each method that has no default. A default keeps the store correct without the mechanism: without a log, each batch goes into the tables; without deferred commits, `commit_deferred` is a durable commit; without a later key space, such as the outbox or the vectors, its reads give nothing and its writes fail. Two defaults do not serve every store: `indexed_tids` holds each oid of its range in memory, against N6, and `frames` serves no encrypted store and no fork.

### Backends

| Backend | When | Durability | Trade-off |
| --- | --- | --- | --- |
| redb (embedded, pure Rust, MVCC, single writer), with the write-ahead log of ADR 0056 | first release, both modes | a commit batch is durable with the sync of its entry of the log; the fold writes the tables in slices, each ACID with a sync | the log takes the write amplification of the copy-on-write B-tree off the commit path; a load still makes one lookup |
| append-only log + in-memory oid→offset index (filestorage2 design) | when `zodbshootout` shows redb's write path is the bottleneck | sequential appends, one fsync per group, marker flip | custom format: own backup, verify and index-rebuild tools |
| FoundationDB or TiKV | Tier 3 | replicated before acknowledgement | network hop per operation; FDB caps a transaction at 5 s and 10 MB, so large commits stage locally and write in one short transaction |

### The database file

The core opens the redb file and the segments of the write-ahead log through its `Vfs`. On a disk, the database file holds the page writes that redb makes for a commit and makes them before the sync, in the order of their offsets, each run of adjacent pages as one write; a read, a change of the length and the close make them first too. A growth of the file of at most 64 MiB gets zeros, so a commit that later writes into the new space syncs no allocation of blocks; the sync after a growth writes the zeros once. On macOS, a sync is `fsync(2)`, as for FileStorage, and not `F_FULLFSYNC` (ADR 0006). On Linux, a sync is `fdatasync` for the database file and the segments of the log, and `fsync` for the other files and the directories. A segment makes each write at once and holds no copy of an entry, and each growth of it gets zeros, so an append to the space that the fold grew syncs no allocation of blocks.

### The write-ahead log (ADR 0056)

A finish appends its commit batch to a segment of `wal/` as one entry, and syncs that segment alone: **the commit is durable when this sync ends** (N1). The batch then goes into the unfolded table in memory. Every read takes that table before the tables, so it sees a prefix of the commits (N2), and a load makes one lookup. The entry holds the text deltas of a commit too (ADR 0060, section 3).

**The fold**, one thread for each writable store, writes the commits of the log into the tables in slices of 4 MiB, each with a sync. It runs when the backlog reaches 16 MiB, when its oldest commit is 5 s old, and on a request, such as a pack or the close. The backlog is bounded by 256 MiB (N6): a finish that would pass it waits, and does not fail. A fold that fails halts the store. `Options::write_log` holds these values, and no skin exposes them.

**A direct batch** goes into the tables without an entry, and is durable with their sync: mostly large records on an empty backlog, more than half of the bound, the first write of a namespace in a fork, or deferred restores, which wait for the next durable commit.

**A crash loses no acknowledged commit**: the open replays each commit that the tables do not hold. Until the fold, `wal/` alone holds a commit, so a copy of `zoe.redb` without `wal/` loses it. After a clean close, which folds the whole log, the open reads 32 bytes of each segment (N7).

**A damaged entry** with a valid entry after it, or a broken chain of tids, fails the open with `CorruptTxn`, and an I/O error fails it with that error. **The last entry is the one exception of N13**: when it is damaged, it reads as a torn write, and the open cuts it. So damage of the disk after its sync, then a crash before the fold, loses acknowledged commits. When the header of the entry passes, the open logs the tids at ERROR and gives them through `Store::cut_at_open`; else the open reports nothing.

### Group commit

`tpc_finish` calls join a commit batch; the batch leader writes all members as one entry of the write-ahead log, or in one backend transaction for a direct batch, syncs once, and wakes every member. The leader writes an attached payload as it is and encodes only the records without one, so the frames are the same either way. A batch whose members are all deferred restores commits without the fsync; a batch with any other member fsyncs, which makes the deferred commits before it durable too. A finish waits for its batch on the store clock, so the simulator runs other threads meanwhile. On a 10 ms fsync device this is the difference between 100 and several thousand commits per second.

### The lock hand-off (ADR 0044)

The votes on a hot object, such as a `Length`, must not wait for one sync each. So a lock passes from a commit whose finish started to the vote that merges onto it.

A finish in the queue of group commit cannot abort. It hands the lock of each oid that it writes, of a class that tier 1 merges in mode `on`, to the first exclusive vote in the queue of the oid, with a copy of its staged record. That vote merges onto the copy, or fails at once on a refusal that the split merge cannot take. Else it waits until the commit of the holder is durable, within `lock-timeout`.

- The merged commit comes after the commit of the holder, and a failed write halts the store. So no commit is durable before the one that it merged onto (N1).
- A shared request waits until the store holds the last commit of the oid.
- A finish releases the locks that it did not hand off before it wakes the votes that wait for its commit.

## In-process mode

`zoe.Storage` is a PyO3 extension class that implements ZODB's storage interfaces directly over the core, so one Zope instance runs without any server, the way it runs on `FileStorage` today. `crates/zoe-py/CLAUDE.md` holds the invariants of the extension.

### Python surface

`zoe.Storage` implements the interfaces of ZODB for a storage with blobs, undo, iteration, restore and external garbage collection (F1), with the calls of the [Python API](../reference/python-api.md#zoestorage).

- **Beyond ZODB**: sequences (F29), KV namespaces (F31), the catalog mirror (F17), the text index (F18), forks (F24), derivations and the outbox (F34), marks (F36) and early locks (F7). `zoe.zeo.ClientStorage` has them too, except forks, each through an extension of the protocol. So `zoe.plone` works in both modes.
- **KV namespaces (F31)**: ZODB has no hook for writes beside the objects, so `zoe.kv` gives one (ADR 0043).
- **No `IMVCCStorage`**: the `MVCCAdapter` of ZODB builds the snapshots from `loadBefore` (ADR 0019).

### Opening

`zoe.Storage(path)` opens the store in the directory `path`, and creates the directory when it is missing. Its keyword arguments are the keys of "Configuration". Each open takes the exclusive lock of the store, the open of a read-only storage too, which creates nothing. The store does not record its blob directory (`blob_dir`, ADR 0023), so each open gives the same one, and refuses a directory that is not the one of its blobs.

### Thread model

`Storage` is thread-safe and shared by all Connections of a process. Per-transaction state is a core transaction in a table of the storage, keyed by the identity of the ZODB transaction object. A second `tpc_begin` of the same transaction, or a call with a transaction that the storage did not begin, raises `StorageTransactionError`; `tpc_abort` of an unknown transaction does nothing. The thread that calls `tpc_begin` drives the transaction. From another thread, `store`, `deleteObject`, `undo`, `restore`, `storeBlob`, `restoreBlob`, `checkCurrentSerialInTransaction`, `tpc_vote`, and each call that stages a write of a KV namespace, of the text index, of the outbox or of a mark raise `zoe.WrongThread`, a subclass of `StorageTransactionError`, and change nothing; `tpc_finish` and `tpc_abort` may run on any thread, as ZODB's own tests do. On a free-threaded build, worker threads can be inside `tpc_finish` at the same time. No mutex of the core or of the extension is held while Python code runs; the per-OID locks of a vote stay held while `_p_resolveConflict` runs, until the second vote ends, the transaction aborts or the storage closes. The module declares `Py_mod_gil_not_used`.

### Commit publication

The core makes a commit durable and visible before `tpc_finish` calls its callback, which hands the invalidations to the other Connections. A commit is published when its callback has run, and `lastTransaction` gives only a published tid: it waits for the callback of the last commit, so a Connection never starts a snapshot after a commit whose invalidations it did not get. Callbacks run in commit order: a commit waits until the commit before it is published. A callback that calls `lastTransaction` gets the tid before its own commit. A callback cannot commit in its own storage, because that commit would wait for the callback: its `tpc_finish` raises `StorageTransactionError` and commits nothing.

### The reads of a commit (ADR 0070)

ZOE fixes a defect of ZODB's `Connection`. During a commit, the connection loads a ghost at the snapshot from before the transaction. The commit makes a ghost of each blob that it stores, and after a savepoint the cache can make one of any object that the transaction wrote. A data manager that reads such an object in the commit gets `ReadConflictError` for a new object, or the old state of a changed one, which the next commit can write back with no conflict.

Each ZOE storage, in both modes, patches the `Connection` when it opens. So each connection of the process on ZODB's `MVCCAdapter` gets the fix, also one of another storage, and no change is lost without an error.

The limits:

- Before `Connection.tpc_finish`, a read of a blob that the transaction wrote still gives its old file, or `ReadConflictError` for a new blob.
- A storage that implements `IMVCCStorage` itself, and a connection class that replaces a patched method, keep the stock reads.
- On a release of ZODB whose code the fix did not read ([Compatibility](../reference/compatibility.md)), it changes nothing and logs one warning.

### Stop by a signal

When `zoe.Storage` opens a store, read-only too, the extension installs a handler of SIGTERM and one of SIGHUP, each only when `signal.getsignal` gives `signal.SIG_DFL` for that signal; an ignored signal and a handler of the application keep their action, and a handler that the application sets later replaces the handler of the extension for good. The handler wakes the watcher thread of the extension, one per process, which runs no Python code. The watcher closes each open storage of the process as `close` does, so the database closes cleanly and Loupe, `zoe mcp` and `zoe verify` open it with no repair; a `tpc_finish` whose commit started before the signal commits, durably. The wait lasts at most 5 seconds for all the storages together; a store that a call still holds then, such as a running pack, stays open. Then the watcher restores the default action of the signal and raises it again, so the process ends with the status of the signal. A child of `os.fork()` has no watcher: an at-fork hook gives it the default action back where Python sees `SIG_DFL`. SIGINT needs no handler, because `KeyboardInterrupt` ends the interpreter, whose drop closes the store. ADR 0031 records the design.

### Errors

Core errors arrive as the exceptions of ZODB: `NotFound` as `POSKeyError(oid)`; `Conflict` as `ConflictError` and `ReadConflict` as `ReadConflictError`, both with `oid` and, for a stale serial, `serials == (current, read)`; a `ConflictError` on a stored object also gets the stored pickle as `data`; a conflict that `_p_resolveConflict` does not resolve raises the `ConflictError` of `tryToResolveConflict`; `Protocol` and `LockOrder` as `StorageTransactionError`; `WrongThread` as `zoe.WrongThread`; `Halted`, `CorruptRecord`, `CorruptTxn` and `Backend` as `StorageSystemError`; `Locked`, `Closed`, `Format`, `Fork`, `TooLarge` and a call on a closed storage as `StorageError`; `Io` as `OSError`.

### Configuration

```xml
%import zoe
<zodb_db main>
  <zoe>
    path  var/zoe
    # optional; defaults to <path>/blobs
    blob-dir  var/blobstorage
    # redb is the only backend built
    backend  redb
    lock-timeout  10s
    # the hot classes of early locks; off by default
    early-locks  off
    early-lock-classes  persistent.mapping.PersistentMapping
  </zoe>
  mount-point /
</zodb_db>
```

- Each key has an environment twin. The key wins over its twin, and an empty value counts as not set: the key takes its twin, then its default.
- A `zoe://` URI opens the same storage for scripts, `zodbverify` and `zodbconvert`. It takes the same keys and does not read the twins.
- The text of an encryption key is never a key of a stanza, a URI, a configuration file or a command line. The keys name a file or a command that gives the text; `ZOE_ENCRYPTION_KEY` is the only setting that holds it (ADR 0065, section 6).
- `log` and `fdb` are the names that `backend` takes when the other backends of "Backends" are built.

[zope.conf sections](../reference/zope-conf.md#zoe) lists the keys and the query of the URI, [Environment variables](../reference/environment.md) the twins. The guides show the use: [Run in-process](../guide/in-process.md) and [Encryption at rest](../guide/encryption.md).

### Migration from `Data.fs`

1. `zoe convert --from-data-fs`, or `zodbconvert` from `<filestorage>` to `<zoe>`: tids, oids, pickles and blobs are copied unchanged. A conversion from a `Data.fs` writes no text delta: the site installs `ZoeTextIndex` on the converted store, which indexes again.
2. Verify with `zodbverify` or `zoe verify` on the new store, then compare `lastTransaction()` and a random sample of `loadSerial` results between the two.
3. Swap the stanza, start the instance.
4. The reverse direction works the same way, which is the exit path if something goes wrong. A `Data.fs` has no place for the text deltas: `zoe convert --to-data-fs` leaves them out, never fails for them, and its report counts them with no text. It leaves the vectors of the passages out too, and counts them (ADR 0071, section 9). A site that leaves ZOE puts ZCTextIndex back first (ADR 0060, section 14).

A copy through the ZODB iterator, such as `zodbconvert` and `copyTransactionsFrom`, gives the records only: it leaves the deltas out with no error, and a transaction of deltas only gives no record. The catalog of such a copy needs each `ZoeTextIndex` reindexed.

## Server mode

`zoe serve` runs a tokio server that speaks ZEO's msgpack protocol so that `ZEO.ClientStorage` connects unchanged; it replaces `runzeo`, not the client. This section gives the contract of the server; `crates/zoe-server/CLAUDE.md` holds the invariants of its mechanisms.

### Command line

`zoe serve --path STORE --listen HOST:PORT` serves one store under the storage name `1`, the default of ZEO. Each option has an environment twin and, but `--config` and `--storage`, a key of the configuration file; the option wins over its twin, and both win over the file. The server announces and takes only `M5`. stdout carries only the lines `admin <address>`, `mcp <address>` and `listening <address>`, in this order, the last once the server accepts connections, so a port of 0 gives a free port; the logs go to stderr. The listening TCP socket takes `SO_REUSEADDR`, so a restarted server binds the same port at once. A store that does not exist is created, except a read-only store. `tpc_finish` replies only after the commit is durable, so a SIGKILL at any point loses no acknowledged commit. The extension of `tpc_begin` comes as a msgpack map, which the store keeps pickled in protocol 3, or empty for an empty map, as `zoe.Storage` stores `extension_bytes`. The console script of the wheel has no server: `zoe serve` there fails with 1 and names the `zoe` binary.

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | none | the store of the storage name `1` |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `<path>/blobs` | the blob directory of the store of `--path`; a `[storages.NAME]` table has its own `blob-dir`. The store does not record it, so each start gives the same one |
| `--quota SIZE` | `ZOE_QUOTA` | none: no quota | the quota of the store of `--path`, 1 byte or more, with the units of `--cache-size` (see "Guardrails"); it needs `--path`, and a `[storages.NAME]` table has its own `quota`. A vote that stores into a store at its quota fails with `StorageError`, whose text names the storage and `quota` |
| `--encryption-key-file PATH`, `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND`, which the store reads (see [Keys of an encrypted store](../reference/cli.md#keys-of-an-encrypted-store)) | none | the key source of the store of `--path`; they need `--path`, and a `[storages.NAME]` table has its own `encryption-key-file` or `encryption-key-command`. A store that names no source, the stores of `--storage` included, takes its key from the variables. The server reads each key once, at its start, and a store whose key does not open fails the start with 1 |
| `--embed-provider`, `--embed-model`, `--embed-endpoint` and the other `--embed-*` options of ADR 0072, section 8 | `ZOE_EMBED_*` | none: no provider | the embedding provider of the store of `--path` (see "Retrieval, `zoe-vectors`"); a `[storages.NAME]` table gives its own `embed-*` keys and inherits none. Keys that do not agree, `--embed-provider onnx` in a build without the feature `onnx`, and an endpoint off the loopback without `--embed-remote` or without `https`, are a usage error that creates no store; a key file or a model directory that does not read fails the start. The start logs one line for each provider, at WARN for the stub |
| `--vector-backend`, `--vector-memory`, `--vector-graph-rows` | `ZOE_VECTOR_BACKEND`, `ZOE_VECTOR_MEMORY`, `ZOE_VECTOR_GRAPH_ROWS` | `builtin`, `2GB`, `20000` | the vector indexes of the store of `--path`, as the keys of `<zoe>` (ADR 0073, section 5); a `[storages.NAME]` table gives its own `vector-*` keys and inherits none. `--vector-backend qdrant` needs `--qdrant-url` and `--qdrant-prefix` |
| `--qdrant-url URL`, `--qdrant-api-key-file FILE`, `--qdrant-prefix PREFIX` | `ZOE_QDRANT_URL`, `ZOE_QDRANT_API_KEY_FILE`, `ZOE_QDRANT_PREFIX` | none | the Qdrant of the vector indexes of the store of `--path`, with `--vector-backend qdrant` only (ADR 0073, section 5): its gRPC address, `http://` or `https://`; the file of its API key, one line, which goes to Qdrant only and to no log line, error or metric; the prefix of the names of the collections of the store, 1 to 64 ASCII letters, digits, `_` or `-`. The address and the prefix have no default: the oids of the catalogs repeat from store to store, so each store that shares one Qdrant needs a prefix of its own. A `[storages.NAME]` table gives its own `qdrant-*` keys and inherits none. A key without `qdrant`, and `qdrant` without the address or the prefix, are a usage error that creates no store; a key file that does not read fails the start. The start logs the address and the prefix of each store, and sends nothing to Qdrant before the index holder opens its indexes |
| `--outbox-max-age SECONDS` | `ZOE_OUTBOX_MAX_AGE` | 7 days | the longest time that a consumer of the outbox of each store can fall behind, in whole seconds with the syntax of `--lock-timeout` (see "The outbox"); the key `outbox-max-age` of a `[storages.NAME]` table sets it for one store |
| `--storage NAME=PATH` | `ZOE_STORAGE`, one store | none | one more store under the storage name `NAME`; it repeats. One store at least is necessary, and a storage name that comes twice is a usage error |
| `--config FILE` | `ZOE_CONFIG` | none | the configuration file |
| `--listen ADDRESS` | `ZOE_LISTEN` | `127.0.0.1:8100` | `HOST:PORT`, or the path of a unix domain socket when the value holds a `/` |
| `--admin-listen HOST:PORT` | `ZOE_ADMIN_LISTEN` | none: no admin port | the admin port (see "Health, metrics, shutdown") |
| `--mcp-listen HOST:PORT` | `ZOE_MCP_LISTEN` | none: no MCP listener | the MCP listener, the ops tools over streamable HTTP (see "MCP server, `zoe mcp`"); an address that is not loopback needs `--tls-cert` and `--tls-client-ca` |
| `--mcp-principal TOKENS` | `ZOE_MCP_PRINCIPAL` | none: the ops role | the principal of each session of the MCP listener, the tokens of `allowedRolesAndUsers` separated by commas; each session then gets only the content tools and the tools of the answer cache (see "MCP server, `zoe mcp`"); it needs `--mcp-listen` |
| `--mcp-principal-inactive[=BOOL]`, `--mcp-principal-history[=BOOL]` | `ZOE_MCP_PRINCIPAL_INACTIVE`, `ZOE_MCP_PRINCIPAL_HISTORY` | false | the principal of the listener sees inactive content, and reads older tids with `as_of`; each needs `--mcp-principal` |
| `--mcp-answers-memory BYTES` | `ZOE_MCP_ANSWERS_MEMORY` | 64 MiB | the bound of each answer cache of the listener, with the units of `--cache-size`; 0 turns the caches and their tools off (see "The answer cache") |
| `--feed-connections N` | `ZOE_FEED_CONNECTIONS` | 32, at least 1 | the most streams of the feed at once, for all the storages together (see "Change feed") |
| `--invalidation-queue-size N` | `ZOE_INVALIDATION_QUEUE_SIZE` | 100,000 transactions | the gap that `getInvalidations` covers |
| `--invalidation-age SECONDS` | `ZOE_INVALIDATION_AGE` | 0, off | see `getInvalidations` in [Protocol](../reference/protocol.md#compatibility-matrix) |
| `--client-queue-size N` | `ZOE_CLIENT_QUEUE_SIZE` | 1,000 messages, at least 1 | the hub queue of one connection (see "Invalidations") |
| `--max-frame-size BYTES` | `ZOE_MAX_FRAME_SIZE` | 256 MiB | the longest frame that a client can send; a `storea` or `restorea` frame holds a whole record, so a copy through the server needs a limit above the largest record of its source |
| `--lock-timeout SECONDS` | `ZOE_LOCK_TIMEOUT` | 10 s | the longest lock wait; whole seconds such as `10`, `10s` or `2m`, the syntax of each time option |
| `--shutdown-timeout SECONDS` | `ZOE_SHUTDOWN_TIMEOUT` | 30 s | the longest stop (see "Stop") |
| `--idle-timeout SECONDS` | `ZOE_IDLE_TIMEOUT` | 300 s; 0 turns it off | closes a connection that sends no frame for that time while no call of it runs, or that takes no byte of a frame that waits for that time (N20, see "Wire contract") |
| `--transaction-timeout SECONDS` | `ZOE_TRANSACTION_TIMEOUT` | 0, off | the `transaction-timeout` of ZEO's `<zeo>` section (N20), below |
| `--scrub-interval SECONDS` | `ZOE_SCRUB_INTERVAL` | 0, off | the time between two walks of the scrub of each store (N13), below |
| `--scrub-rate SIZE` | `ZOE_SCRUB_RATE` | 16 MiB, at least 1 byte | the most bytes that a walk of the scrub reads in a second, with the units of `--cache-size` |
| `--read-only[=BOOL]` | `ZOE_READ_ONLY` | `false` | every store serves reads only (see "Modes") |
| `--pack-gc[=BOOL]` | `ZOE_PACK_GC` | `true` | `false` packs every store without garbage collection; a store packs with garbage collection only when this option and the `pack-gc` of its table are true |
| `--pack-retention DAYS` | `ZOE_PACK_RETENTION` | 0 | the retention window of each pack of each store, in days (see "Pack"); the key `pack-retention` of a `[storages.NAME]` table sets it for one store |
| `--pack-step ROWS` | `ZOE_PACK_STEP` | 100 | the most rows of one step of a pack of a client and of the close of the windows, 1 or more (see "Pack"); the key `pack-step` of a `[storages.NAME]` table sets it for one store |
| `--pack-pause MILLISECONDS` | `ZOE_PACK_PAUSE` | 2 | the pause after each step, 0 to 1,000; a stop of the server ends a pause at once; the key `pack-pause` of a `[storages.NAME]` table sets it for one store |
| `--cache-size SIZE` | `ZOE_CACHE_SIZE` | 1 GiB | the page cache of each store, a whole number with `KB`, `MB` or `GB` (powers of 1024), or none for bytes |
| `--max-record-size SIZE`, `--max-transaction-size SIZE`, `--max-blob-size SIZE` | `ZOE_MAX_RECORD_SIZE`, `ZOE_MAX_TRANSACTION_SIZE`, `ZOE_MAX_BLOB_SIZE` | none: no limit | the size limits of each store, 1 byte or more, with the units of `--cache-size` (see "Guardrails"); a store over a limit fails the vote with `StorageError`, whose text names the key |
| `--staging-memory SIZE` | `ZOE_STAGING_MEMORY` | 16 MiB | the staged pickles that one transaction keeps in memory, 0 or more, with the units of `--cache-size`; the others go to a spill file of the store |
| `--compression MODE` | `ZOE_COMPRESSION` | `none` | `none`, `zstd` or `zstd:LEVEL` for the records that each store writes |
| `--catalog-memory SIZE` | `ZOE_CATALOG_MEMORY` | 2 GiB | the bound of the catalog mirrors of each store with a registered catalog, with the units of `--cache-size` (ADR 0059, section 6) |
| `--catalog-window-tids N` | `ZOE_CATALOG_WINDOW_TIDS` | 10,000 | the change sets of the mirror window, at least 1 |
| `--catalog-window-seconds SECONDS` | `ZOE_CATALOG_WINDOW_SECONDS` | 600 s | the age past which a change set leaves the mirror window |
| `--catalog-rebase-rows N` | `ZOE_CATALOG_REBASE_ROWS` | 20,000, at least 1 | the rows of the overrides of the last tid past which a mirror rebases |
| `--catalog-wait SECONDS` | `ZOE_CATALOG_WAIT` | 1 s | the longest wait of a `catalog_query` for the mirror to apply the commits of its snapshot; past it, the reply is `lag` |
| `--blocking-threads N` | `ZOE_BLOCKING_THREADS` | the number of cores | the threads of the read pool (see "Connection handling") |
| `--shared-blob-dir[=BOOL]` | `ZOE_SHARED_BLOB_DIR` | off | accepts `storeBlobShared` (see [Protocol](../reference/protocol.md#compatibility-matrix)) |
| `--structural-merges`, `--structural-merge-class CLASS=MODE`, `--posting-dicts`, `--resolution-log FILE` | `ZOE_STRUCTURAL_MERGES`, `ZOE_STRUCTURAL_MERGE_CLASSES`, `ZOE_POSTING_DICTS`, `ZOE_RESOLUTION_LOG` | as in `<zoe>` | see "Modes and the resolution log"; the file takes a table `[structural-merge-classes]` |
| `--conflict-log FILE`, `--conflict-log-size SIZE` | `ZOE_CONFLICT_LOG`, `ZOE_CONFLICT_LOG_SIZE` | off, 1 GiB | the file of the records of conflicts of every storage, and its bound with the units of `--cache-size` (see [The conflict log](../reference/cli.md#the-conflict-log)); a usage error with an encrypted store |
| `--lock-warn SECONDS`, `--transaction-warn SECONDS`, `--log-format json` | `ZOE_LOCK_WARN`, `ZOE_TRANSACTION_WARN`, `ZOE_LOG_FORMAT` | off, off, text | see "Logs" |
| `--tls-cert`, `--tls-key`, `--tls-client-ca`, `--tls-read-only-client-ca` | `ZOE_TLS_CERT`, `ZOE_TLS_KEY`, `ZOE_TLS_CLIENT_CA`, `ZOE_TLS_READ_ONLY_CLIENT_CA` | off | see "TLS" |

A boolean option alone means `true`, and it takes a value only with `=`: `--pack-gc=false`. `--pack-gc false` is a usage error (exit code 2). The same holds for `--read-only`, `--shared-blob-dir`, and `--dry-run` and `--force` of the other subcommands.

The transaction timeout counts from the end of a vote that passed until the transaction ends, also through the second vote of a conflict that the client resolves, because the locks stay held between the two votes. When the thread of the transaction waits for the next call past that time, or gets a call after it, the server logs one ERROR line, `transaction timeout after the vote: closing the connection`, with the field `seconds`, and closes the connection as the idle timeout does: the calls that wait do not run, the transaction aborts and releases its locks, and the client gets no reply. A call of the transaction that runs, such as a `tpc_finish`, runs whole. Heartbeats and other calls do not reset the time, and the transaction timeout closes no connection without a voted transaction.

With a scrub interval, the server walks each store with the scrub of "Record framing", one store after the other, on a thread of its own: never on the read pool or the runtime. The first walk starts one interval after the start, and each next one one interval after the end of the one before. A walk reads at most `--scrub-rate` bytes in a second: after each chunk, it waits until the rate lets it read on. It holds a store only during its walk. Each walk logs each fault once, at ERROR, with the storage, the key space and the key, never a payload. The scrub writes nothing, so it walks the read-only stores too. A stop ends a walk after its current chunk, and the server waits for the thread, within the shutdown timeout, before the stores close. `zoe.Storage` starts no scrub.

After an accept that fails, as at the limit of open files, the accept loops of the ZEO port, of the admin port and of the MCP listener wait 100 ms, then twice as long after each failure in a row, 1 s at most. Each logs at most one WARN line in 5 seconds, `accept failed`, with the port and the count of the failures. At its start, the command `zoe serve` raises its soft limit of open files to the hard limit and logs the limit; a raise that fails is a WARN line, not a failed start.

A listen address that holds a `/` is the path of a unix domain socket, as the `address` of ZEO's `<zeo>` section can be. At its start, the server removes a stale socket file at the path, as runzeo does, and fails with 1 when a process accepts on it or when the path is not a socket. At a stop, it removes its socket file when the file at the path is still the socket that it bound. TLS does not apply: `--tls-cert` with a socket path is a usage error. The log lines name a client on a socket by the path and the process id of the peer.

### Process shape

The server is a single static binary with no Python inside and no Plone eggs beside it: conflict resolution runs in Rust (see "Conflict resolution dispatch") and the long tail is resolved by the client. `zoe serve` is the only entry point, and the same binary is the Tier 3 front.

### Memory and startup (N6, N7)

**The start.** After a clean close, the open reads the free-space map of redb and a fixed number of pages. It rebuilds no index, so `/readyz` gives 200 soon on a store of any size (N7). After a crash, the open replays the log, and redb rebuilds the free-space map from every page of the file, which is slow on a large store (ADR 0028).

**The memory.** Only the free-space map grows with the size of a store, by about 128 bytes for each MB of the file. The configuration and the clients bound the rest (N6):

- for each store, the page cache (`cache-size`), the held writes of the database file and the backlog of the log;
- the stacks of the threads;
- for each connection, its decoded calls, its replies and its hub queue, which has no bound in bytes;
- for each open transaction, about three times `staging-memory`;
- for each store with a registered catalog, the mirrors (`catalog-memory`), the text indexes, the vector indexes (`vector-memory`) and the answer cache (`mcp-answers-memory`).

The guide gives [the numbers](../guide/deploy-host.md#the-memory-of-the-server). `crates/zoe-server/tests/large_store.rs` checks N6 and N7.

### Named storages

One process serves any number of stores, as ZEO does: `zoe serve --storage main=/var/zoe/main --storage catalog=/var/zoe/catalog`, or a `[storages]` table in the configuration file, and the client's `register(storage_id, read_only)` selects one; `register` with a name that the server does not serve fails with ZEO's `ValueError`. Each store has its own path or backend, blob store, lock manager, invalidations, status, pack schedule, read-only flag, quotas, and a `storage` label on every metric and log line; commits on different stores never wait for each other. Plone mount points therefore work unchanged: one `<zeoclient>` per mount, same server. In-process mode is the same thing with one `<zoe>` stanza per mount.

### Configuration file

`--config FILE` reads the options of `zoe serve` from [a TOML file](../reference/config-file.md), and each `[storages.NAME]` table adds a store. The command line wins over the variable, and the variable over the file; the encryption key sources have their own rule (ADR 0065, section 6). The command checks the whole file before it opens or creates anything, so a wrong file changes nothing on disk.

### The `<zoe-server>` section

`python -m zoe.serve -C FILE` runs `zoe serve` with [this section](../reference/zope-conf.md#zoe-server) of a ZConfig file, for buildout users (ADR 0028). The command replaces itself with the `zoe` binary, so no Python stays in the server process. The settings go through a file with no name on disk, so no value goes into the arguments. The section wins over the variables. Those of the key sources stay, for the stores that name none.

### Modes

**Read-only** (F27). `--read-only` makes every store read-only, and `read-only = true` in a `[storages.NAME]` table one store. The server repairs a store that a killed writer left open (ADR 0028), and holds its lock. Each write fails with `ReadOnlyError`: a `register` to write, a vote, `new_oids`, `pack`, and the writes of the extensions. The connection stays open, so a client with `read_only_fallback` registers again read-only. A follower of Tier 2 serves read-only until it holds the lease, so reads go on through a failover.

**Maintenance** (F27). A drain takes the clients off one storage, or every storage, while the process and the other storages go on. See the [guide](../guide/server.md#maintenance-mode) and the [protocol](../reference/protocol.md#the-admin-calls).

1. The storage refuses each `register`, each new transaction and each first vote with `StorageError`.
2. The drain waits for the transactions whose first vote passed, until its timeout.
3. It closes each connection as a stop does (see "Stop"): a received `tpc_finish` commits and gets its reply, an open transaction aborts, and a pack stops between two batches.
4. With no connection and no lock left, it folds the log and gives its report.

A drained storage commits no transaction until a resume, and keeps its store open, so no other process opens it. The mode lives in the process: a restart serves every storage.

### Connection handling

The calls of one connection run concurrently, and each reply carries the message id of its call and goes out when its call ends, so `prefetch` and pipelined loads return out of order; the replies of the calls of one transaction keep the order of their calls. `register` runs first, alone, and so do `set_client_label` and `iterator_gc`: the server starts no later call of the connection before they end. The calls of the transaction (`tpc_begin` to `tpc_finish` or `tpc_abort`, the stores and the three upload calls) run in their order on one thread, which drives the core transaction. The calls that read run on a read pool of `--blocking-threads` threads that all connections share, because the core is synchronous; `sendBlob` and `pack` run on a thread of their own, and a `sendBlob` waits for its place first (see below). So a vote that waits for a lock holds no thread of the read pool, and a connection with no call that runs and no open transaction holds no thread.

At most 384 transactions hold a thread at once, for all the connections together: a constant, with no option. The early write-intent locks of a session count as one. Past the bound, `tpc_begin` begins nothing and the vote fails with `StorageError`, and `lock_intent` fails with `StorageError`; the connection stays open. A transaction that did not begin (a read-only client, a drain, a bad tid, the bound), or that an error ended, holds no thread: its later calls do nothing, and its vote fails with the first error. The blocking pool has 384 threads for these transactions, the threads of the read pool and of the compression pool, and 128 for the rest: the downloads, the packs, the other calls with a thread of their own, the MCP calls, the sweep and the admin calls. So the open transactions never take the threads of the read pool.

At most 64 downloads hold a thread at once, for all the connections together: a constant, with no option, which is half of these 128 threads. So clients that read nothing never take the threads of the read pool, of the packs or of the sweep. Past the bound, a `sendBlob` waits for a place in the order of arrival, without a thread, and its client gets the blob later and no error. The end of its connection or a stop of the server ends the wait: then the download does not run. The idle timeout gives back the place of a client that reads nothing; with `--idle-timeout 0`, such a client keeps its place.

`storea` and `restorea` stage the pickle, queue a job of a shared compression pool that encodes it, and reply at once; the first vote waits for the jobs of its transaction before it takes a lock, encodes itself a job that no thread took yet, and fails with `StorageError` when a job failed. The reply of a load holds the bytes of the record as the core gives them, with no copy.

Each call takes, before it starts, one of the 4 slots of its connection and room for its reply in the session queue of 4 replies, and starts only while at most 1 MiB of replies waits for the client. A call of the read pool also takes a turn in the window of its connection: 1 call for a new connection, opened by 1 call up to 4 for each reply written to the socket while at most 1 MiB of other replies waited, and closed to 1 call by a reply that goes into the session queue while more than 1 MiB waits. So a client that reads promptly runs up to 4 calls of the read pool at once, and a client that does not read its large replies runs them one at a time. The calls of the transaction, `sendBlob` and `pack` take no turn. A download keeps its slot until it ends.

### Wire contract

A frame is a 4-byte big-endian length and a payload. The server sends `M5` first, as raw bytes; the client answers `M5`, or `ruok` for a JSON status and a close. Every other payload is a msgpack array `[id, flags, method, args]`, encoded with bin types and decoded with str keys and arrays as tuples. A connection that got the extension `trace_context` can add a fifth element to a message, its trace context (see "Traces"); a message with five elements closes any other connection. A call that waits has an int id (or `[oid, tid]` for `loadBefore`) and flags false; an asynchronous call, in either direction, has id 0 and flags true and gets no reply. An oid or a tid is 8 bytes. A serial (of `storea`, `storeBlobEnd`, `storeBlobShared`, `checkCurrentSerialInTransaction` and `deleteObject`) can also be a str whose UTF-8 bytes are 8 bytes, as ZEO's tests send `'\0' * 8`; any other str for a serial, an oid or a tid fails with `TypeError`. The server always sends bytes. A reply echoes the id with `.reply` and flags 0, or flags 2 and `[class, __dict__ or args]` for an error. The method shapes are those of `docs/spikes/zeo-wire.md`, and the traces in `docs/spikes/zeo-wire/` are the reference for the protocol tests.

An unknown method, a call before `register`, an error in an asynchronous call, a frame that is cut or is not a message, and a frame longer than `--max-frame-size` close the connection; the bytes of a client close only their own connection. The decode of a frame stops at a depth of about 60 levels and at 100,000 msgpack values, before the server builds the values, so one frame costs at most about twice its size plus 16.2 MiB. Before such a close, after the handshake, the server ends the calls of the connection, aborts its transaction, and drops the bytes of the client until the client sends nothing for 50 ms, or for 500 ms at most: so the calls that the client sent before it saw the close arrive before the FIN, and the close is not a reset, as with ZEO's server.

The server ignores id -1, the heartbeat that a stock client sends every 60 s, except that it is a frame for `--idle-timeout`. The idle time counts from the accept, then from the later of the last whole frame read and the end of the last call of the connection, so one frame that takes longer than the timeout to arrive is cut. It does not count while a call of the connection runs, from its start until it queues its reply, nor while 4 calls run or wait: a client that waits for the reply of its own call is not idle. It counts while the next call waits for room or for a turn and no call runs.

The same time bounds a client that takes nothing: when a frame waits for the client and the socket takes no byte for `--idle-timeout`, the server closes the connection, also while a call runs, during a download, and after the client closed its side. Each byte that the socket takes starts that time again, and so does each byte that the client takes from the send queue of the socket, so a slow client keeps its connection during a large frame. A heartbeat does not.

The server bounds the connections that did not register, with constants and no option. The frame of `register` must arrive within 10 s of the accept, the TLS handshake included; the heartbeats do not extend that time, and the time that the call waits or runs does not count, so a busy server closes no client that sent it. A `ruok` must arrive within the same time, and its reply then has 10 s to go out. A `register` that fails leaves the connection open and starts the 10 s again. An idle timeout shorter than 10 s wins, and `--idle-timeout 0` turns off only the idle timeout. A frame before the end of `register` has at most 16 KiB, or `--max-frame-size` when that is less. At most 768 connections are unregistered at once: one more closes the oldest of them, so the server never stops accepting. Limit: a stock client with several addresses registers with one server at a time, so its connection to the second server is closed when the first one takes longer than 10 s to register it and to verify its cache; the client connects again at its next try.

At most 4 decoded calls of a connection run or wait; then the server reads no more bytes of that connection, so TCP makes the client wait. A call starts, and a download sends its next chunk, only while at most 1 MiB of replies waits to be written to the socket, a constant (N6); a larger reply goes out whole, and the invalidations do not count. So the replies that wait for one client hold at most 1 MiB plus one reply for each call of its window. Limit: small replies open the window also for a client that does not read, so such a client can hold one large reply for each call of its window, once. Nothing bounds the memory of many connections together.

### End of a connection

A connection ends when its client closes or resets it, when its hub queue overflows, when it sends no `register` in its first 10 s, when it sends no frame for `--idle-timeout`, when it takes no byte for that time while a frame waits, when its transaction stays open past `--transaction-timeout` after its vote, or when the server stops. The calls that arrived before the end run, the calls of the transaction in order, as ZEO does: a `tpc_finish` that arrived commits whole, unless it waits behind a vote whose lock wait the end cancelled. The calls that did not start stop when a call closes the connection or when the client is gone. A `sendBlob` that waits for its place does not run after any of these ends, and gets no reply, also at a stop. The client gets no reply when it, the hub or a timeout closed the connection; at a stop, it gets the replies (see "Stop"). Then the open transaction aborts at any state, between the two votes too, which releases its locks and removes its upload file, and the iterators of the connection go. A server killed during a vote commits nothing of that transaction.

Each end of a connection but a stop of the server also ends the lock wait of its session: a vote that waits leaves the queue, releases the locks that it took and fails with `ConflictError`, and a `tpc_finish` queued behind it does not commit. So a client that disconnects during its vote holds no lock after its disconnect, whatever `--lock-timeout`. At a stop, a vote that waits goes on waiting: the other connections abort their transactions, so the vote gets its lock, and a `tpc_finish` that arrived behind it commits.

The server sets no TCP keepalive, so a host that dies without a FIN or a reset, or a client that stalls during a commit, keeps its connection, its transaction and its locks until `--idle-timeout` closes the connection (for ever with 0), or, after its vote, until `--transaction-timeout` closes it. The idle time counts from the end of the last call: a host that dies while its vote waits keeps its locks for `--lock-timeout` at most; one that dies while its `pack` runs keeps the locks of its voted transaction for the pack plus the idle timeout; a client that reads nothing of a `sendBlob`, or a host that dies during one, keeps its download threads and its locks for the idle timeout after the last byte that its socket took, and before that for the time that the `sendBlob` waits for its place. While the server waits for room for a call and no call runs, it reads no frame, heartbeats included, and the idle time counts. So a client that does not free 1 MiB within `--idle-timeout` is closed while it sends heartbeats: with 4 large replies of about 32 MiB in its window, a client that reads under about 110 KB/s is closed at the default of 300 s. The server keeps this behaviour on purpose.

### Protocol compatibility matrix

`zoe serve` serves each method that an unmodified `ZEO.ClientStorage` of ZEO 6 calls, shared blob directories included, with the replies of a stock server (F2). The [compatibility matrix](../reference/protocol.md#compatibility-matrix) gives the methods.

It differs where that helps the client: it keeps the locks between the two votes of a client that resolves conflicts, the answer of `getInvalidations` survives a restart, and an error of `tpc_begin` fails the vote, not the connection.

It refuses:

- the protocol `Z5`, whose messages are pickles: it speaks only msgpack, `M5`;
- a write on a read-only store or connection, with `ReadOnlyError`;
- `storeBlobShared` without `--shared-blob-dir`, because both sides must mount the directory;
- more than 1,000 open iterators of a connection (N6);
- a method of an extension that the client did not declare (F13).

### Invalidations

After each commit, every other client of the storage gets one `invalidateTransaction(tid, oids)`, also with an empty list, and the client that committed gets `info`, then its reply. This is the contract of ZEO:

- **Commit order.** The cache of a stock client refuses a tid that goes back, so one hub for each storage orders the commits by tid. A commit waits there without a thread.
- **No early read.** A stock client caches a record without a next serial as current. So a `loadBefore` reply shows only the commits that the hub published, and goes out before the invalidation of any later one.
- **A slow client stops no commit.** When the hub queue of a connection is full (`--client-queue-size`), the server closes the connection, and the client catches up through `getInvalidations`.

### Change feed

The change feed (F23, ADR 0062) is the broadcast of the commits, made public and resumable. External indexers, cache purgers, webhook bridges and the live tail of Loupe read it, with no hook in Plone. A consumer needs only an HTTP client and a JSON parser.

`GET /feed` on the admin port streams the committed transactions of one storage after a tid, one JSON object on each line: the tid, the user, the description, the extension, and the oid and the class of each record. [The feed](../reference/protocol.md#the-feed) gives the parameters, the message and the errors. [`zoe feed`](../reference/cli.md#zoe-feed) prints the stream.

- **The order.** Each transaction comes once, in tid order: first the rows that the store holds, then each later commit after the hub published it. So a consumer never sees a commit before the ZEO clients do, and never holds a tid that a crash removes.
- **The position.** An anonymous consumer keeps its own position: the tid of the last message that it handled, which it gives as `from` at its next connect. When it stores that tid in one transaction with its effects, it handles each transaction exactly once, also through a crash. A named consumer leaves its position to the store (ADR 0064, section 5). The stream does not move that position: the consumer acknowledges each tid that it handled.
- **A pack.** A pack keeps the transaction rows after the position of each live named consumer. The sweep drops a consumer that falls behind by more than `outbox-max-age`. A pack does not know the anonymous consumers: a `from` whose row it removed gets an error, and the consumer chooses a new start. A transaction at or before the pack watermark shows only the records that the pack left.
- **A slow consumer** only lags. The hub holds no queue for a stream, so a stream never stops a commit. `--feed-connections` bounds the streams.
- **What a message leaves out.** A message holds no pickle bytes, and not the read set of a sampled transaction (ADR 0068).

Each program that reaches the admin port can read the feed (see "Health, metrics, shutdown").

### Blob streaming

A client without a shared blob directory sends and gets a blob [in chunks](../reference/protocol.md#compatibility-matrix). The server holds a few chunks in memory (N6).

- **Upload.** The transaction takes the file of the chunks. The end of a transaction removes a file that it did not take, and the next writer open one that a crash left.
- **Download.** The server checks the size and the hash, then reads the file again and sends it. A blob that fails this check gives an error and no chunk, because a stock client keeps the partial file of a download that stops. A file that changes between the reads also gives an error, and the client does not take it.
- A download runs on its own thread, so a commit of another client never waits for it.

An S3 blob store (not built) uploads at `tpc_finish`.

### Health, metrics, shutdown

`zoe serve` shows its health, its work and its errors (N9). The reference governs the calls, the metrics and the log lines. This section gives their purpose, rules and limits.

#### Health and readiness

`--admin-listen` opens the admin port, a small HTTP/1.1 server for a supervisor, Prometheus, the change feed and the admin calls. It binds with the ZEO port, before the stores open, so the probes get an answer during a long open. It never speaks ZEO, and it answers until the end of a stop.

- `GET /healthz` tells that every store is open.
- `GET /readyz` tells that the server can take clients: every store is open and loaded its last tid, no store held a lock after its open, no storage drains or is drained (see "Modes"), and no stop signal came. With Tier 2, the replica must also be caught up.

The port has no authentication and stays plain HTTP, and the feed gives the user and the description of each transaction. So it belongs on a private address, and it refuses the requests of a web page (ADR 0062, third amendment). The streams of the feed have places of their own (`--feed-connections`), so they never hold a probe. [Admin port](../reference/metrics.md#admin-port) gives the bounds, the statuses and the bodies.

#### Admin calls

The calls under `/admin/` drain and resume a storage (F27, see "Modes"), manage the named consumers of the feed (F23, see "Change feed"), and list the clients and the locks of a storage. [The admin calls](../reference/protocol.md#the-admin-calls) gives the parameters, the reply and the errors of each call, and [`zoe admin`](../reference/cli.md#zoe-admin) its subcommand.

Each call follows the rule of ADR 0062, section 12. The choices:

- `GET` reads and changes nothing. `POST` changes the state of the server.
- A call never makes a commit, the hub or a ZEO client wait, except for the copy of a state under its mutex.
- A reply holds no pickle bytes. Only the feed carries the user, the description and the extension of a transaction.
- A change is additive. Any other change needs an ADR.

`GET /admin/locks` copies the lock table of the core, so a vote or a finish waits for that copy at most. It lists at most 10,000 locks, and it does not show the intent locks of a connection without an open transaction (ADR 0062, second amendment).

#### Metrics

`GET /metrics` gives the metrics in the Prometheus text format, once every store is open. [Metrics](../reference/metrics.md#metrics) lists each metric with its labels. The choices:

- Each metric but `zoe_mcp_sessions` has the label `storage`, because one server serves several stores.
- The server counts a call before its reply goes out, so a client that has the reply reads metrics that count its call.
- `zoe_writes_on_get_total` is the writes-on-GET report (F32). The mark of `zoe.plone` travels in the extension of the transaction, so the report also covers a stock `ZEO.ClientStorage`.

#### Logs

The logs go to stderr, as text or as one JSON object on each line (`--log-format`). A line holds no pickle bytes, no user and no description. A text that a client sends goes only into a quoted field, so it cannot add a line. `--lock-warn` and `--transaction-warn` log the long locks and the slow transactions (N16). An open that cuts a damaged last entry of the write-ahead log logs its tids at ERROR (N13, ADR 0056). [Logs](../reference/metrics.md#logs) gives the fields and the lines that an operator looks for.

#### Stop

SIGTERM and SIGINT stop the server, and the command exits with 0. The calls received run, so a received `tpc_finish` commits and gets its reply. Then the open transactions abort, and the connections and the stores close.

- **The bound.** `--shutdown-timeout` bounds the wait for the calls and the connections, not the close of the stores after it. Shortly before its end, the connections left close at once. A call that still runs at its end keeps its store open, and the next open repairs it (ADR 0028).
- **The start.** A signal during the start stops the server when the start ends, so it never leaves a store directory without a store. A SIGKILL or a power loss can: the next writer open then makes one.
- **A pack** stops between two steps with `StorageError`, and the next pack removes the rest. A stop during its mark waits for the mark and the first step (ADR 0025).
- **The admin port** answers `/feed` and the admin calls with 503 `stopping`, and each stream ends.

### Traces

With `ZOE_OTLP_ENDPOINT` set, `zoe serve` exports [its spans](../reference/metrics.md#traces) over OTLP, without TLS (N17). They hold method names, oids, counts and the storage name, and never pickle bytes, a user or a description. With `trace_context`, each call carries the traceparent of its client, so a slow Plone request and the work of the server show in one trace.

### TLS

[TLS](../guide/server.md#tls) covers the ZEO port, also for ZEO's `ssl` option, and the MCP listener. Without a client CA, it checks no client: each one that reaches the port can write.

- `--tls-client-ca` makes a client certificate necessary. Its holder registers as it asks, on every storage.
- `--tls-read-only-client-ca` does so too, but its holder registers read-only and cannot pack, because a pack deletes data. A certificate that chains to both CAs is read-write.
- The admin port stays plain HTTP, with no authentication: [keep it on a private address](../guide/monitoring.md#the-admin-port).

### Extension negotiation

ZOE adds to the protocol of ZEO only for a client that asks (F13). It declares [extensions](../reference/protocol.md#extensions) in the third argument of `register`, and `get_info` gives back the accepted names, for that connection. A stock client declares nothing, sees no extension, and gets vote-time locking. An undeclared call fails with `ValueError`.

`server_writes` adds no call: it is a promise of the native client (ADR 0048, section B4). When a vote lists an oid that the transaction did not store, the client ends its cache entry, and gives every Connection of its process one invalidation with every oid of the commit, before `lastTransaction()` gives the tid. Only then can the split merge write the new bucket of the other side in the vote (see "Conflict resolution dispatch").

### Sequences over the protocol (F29)

A sequence gives numbers to transactions that run at the same time, without a conflict (F29, ADR 0024). The extension `sequences` adds `sequence_next(name)`: the values of a name are unique and strictly increasing in the store, from 1, for all the connections together. The call is outside the two-phase commit, so an abort gives no value back. The values can have gaps: each restart of the server skips at most 100 values of a name. The [reference](../reference/protocol.md#extensions) gives the errors.

### KV namespaces over the protocol (F31, ADR 0043)

The extension `kv` adds five calls. `flavour` is the str `"ephemeral"` or `"durable"`, `name` a str, and `key`, `start`, `stop` and `value` are bin. `kv_get(flavour, name, key)` gives the value or nil, `kv_scan(flavour, name, start, stop, limit)` gives `[[key, value], ...]` in key order from `start` (included) to `stop` (excluded), nil for an open end, at most `limit` and at most 1,000 pairs, and `kv_generation(name)` gives the generation of a durable namespace as 8 bytes. These three run on the read pool, outside the transaction of the connection. `kv_set(flavour, name, key, value, ttl)` and `kv_delete(flavour, name, key)` have no reply: they run in the lane of the open transaction of the connection, and an error fails the vote, as an error of `storea` does; without an open transaction, the call fails with `StorageTransactionError`, which closes the connection. `ttl` is an int or a float of seconds for `"ephemeral"`, and nil for `"durable"`. A read-only connection or store fails them at the vote with `ReadOnlyError`. A bad argument of a read fails it with `TypeError` or `ValueError`, and the connection stays open. A stock client sees no key, and sees a namespace-only commit as a transaction without records.

### Catalog queries over the protocol (F17, ADR 0059)

The extension `catalog_query` answers a ZCatalog query from the catalog mirror of the store: the rids, the order and the counts that ZCatalog gives at the snapshot of the client, with the records that its transaction changed (F17). Each named storage keeps one set of mirrors for all its clients, under its own bound `catalog-memory`. The [reference](../reference/protocol.md#catalog_query) gives the arguments, the reply and the errors, and ADR 0059, section 8, the plan.

- **The mirrors never delay a commit, and never make one fail.** They build in the background after the open or the first registration, so `/readyz` does not wait for them. The invalidation hub hands them each tid after its publication, and never waits.
- **A query waits for its snapshot.** When the mirror did not apply a commit of the snapshot, the call waits on its thread of the read pool, at most `catalog-wait`. Past it, the reply is the reason `lag`.
- **When the mirror cannot answer**, the reply holds a reason in the place of the rids, never a guess: for example `not_ready`, or `plan` for a clause of a newer client. The client then runs the stock search in Python. ADR 0059, section 7, lists the reasons, and `zoe_catalog_fallbacks_total` counts them. A text or a vector clause can also fail with an error of its own.

### Text queries over the protocol (F18, ADR 0060)

The extension [`text`](../reference/protocol.md#text) stages the texts of a catalog in the transaction of the connection, and searches them.

- A text commits or aborts with the objects. When two transactions write one document with different texts, the vote of the second fails with `ConflictError`.
- A query answers at the snapshot of the client, with its staged texts, or gives an error, never a partial result.
- On an encrypted store, it fails with `Unsupported` (ADR 0065, section 10).

### Derivations over the protocol (F34, ADR 0064)

The extension `derivations` adds five calls, each outside the transaction of the connection, also while a transaction is open: `derivation_put(oid, tid, kind, name, value, keep)`, `derivation_get(oid, tid, kind, name)`, which gives bin or nil, `derivation_list(oid, kind)`, which gives `[[tid, name, length], ...]`, `derivation_delete(oid, tid, kind, name)` and `derivation_drop(kind, limit)`, which gives an int. Oids and tids are 8 bytes, `kind` is a str, `name` and `value` are bin, `keep` is an int of seconds or nil, and `limit` an int. A name that is not UTF-8 fails with `ValueError`. `derivation_get` and `derivation_list` run on the read pool; the three writes run on a thread of their own, because each waits for the writer of the store. A write sends no invalidation. A record that the store does not hold, or holds as a deletion, fails a put with `ValueError`, and so does a bad kind or name; a read-only connection or store fails the writes with `ReadOnlyError`; a damaged value fails with the class `zoe.storage.CorruptDerivation`, a `StorageError`, whose text names the oid, the tid, the kind and the name. The connection stays open. The native client declares the extension and caches no value; the asyncio mode and a stock client have no derivations.

### The marks over the protocol (ADR 0066, section 7)

The extension `marks` adds two calls of the transaction, without a reply, in the lane of the transaction, as `kv_set`: `keepRevision(oid, tid, owner, id)`, with `tid` 8 bytes or nil for the record that the transaction stores for the oid, and `releaseRevision(oid, tid, owner, id)`. `owner` is a str of 1 to 255 bytes of UTF-8. Each stages its mark into the open transaction `id`, and its errors fail the vote: a revision that the store does not hold, or holds as a deletion, with `POSKeyError`; a bad owner with `ValueError`; another type with `TypeError`; a transaction that is not the open one closes the connection. A pack that removed the revision after the vote fails the finish with `POSKeyError`. A read-only connection fails them at the vote with `ReadOnlyError`, because its `tpc_begin` failed. A call of a connection that did not declare the extension fails with `ValueError`, and the connection stays open. The native client declares the extension; the asyncio mode, a stock client and a stock server have no marks, and `keep_revision` and `release_revision` raise `Unsupported` there.

### The outbox over the protocol (F34, ADR 0064)

The extension [`outbox`](../reference/protocol.md#outbox) gives the native client the calls of "The outbox".

- A message commits or aborts with the transaction of the connection. The calls of a consumer run outside it, also while it is open.
- A read gives only published commits, so a consumer that loads an object after a message sees the commit of the message.

### `zoe.zeo.ClientStorage`

A Python subclass of `ZEO.ClientStorage.ClientStorage`, with the same arguments and `native`. By default the native client of F28 runs inside; with `native=False`, or `native false` in `<zoeclient>`, the asyncio client of ZEO runs inside, and so it does by default in a subclass, which can change its methods (`native=True` there raises `TypeError`). Each connection declares `sequences`, `kv` and `lock_intent` in `register`, and `trace_context` when `opentelemetry` is installed; the native mode also declares `server_writes`, `catalog_query`, `text`, `derivations`, `outbox` and `marks`; a stock ZEO server refuses the third argument with `TypeError` and logs it, and the connection registers again with two. `sequence(name).next()` and the `kv_*` methods of `zoe.Storage` raise `Unsupported` when the server did not accept their extension.

`%import zoe` gives the ZConfig section `<zoeclient>`, which opens it: it takes every key of `<zeoclient>`, with the same values, `wait-timeout`, as ZEO's `<clientstorage>` has it, `native`, `early-locks` and `early-lock-classes` (ADR 0044, part B; `early-locks on` needs `native true`), `prefetch-references` (see "Prefetch-then-touch"), `read-sets` and `read-sets-limit` (see [`<zoeclient>`](../reference/zope-conf.md#zoeclient)), `native-reader`, as in `<zoe>`, without a twin (ADR 0057), and an `<ssl>` section with the keys of the `<ssl>` section of `<clientstorage>` (`certificate`, `key`, `password-function`, `authenticate`, `check-hostname`, `server-hostname`). ZEO's client gets the context that ZEO makes from that section; the native client reads its files. ZEO's component also declares a section type `ssl`, so a configuration cannot import `zoe` and `ZEO` together; it uses `<zoeclient>` with `native false` and `<ssl>` in place of `<clientstorage>`, which opens ZEO's client with the same TLS.

### The native client (F28)

`zoe.zeo.ClientStorage` runs on the crate `zoe-client`, in place of the asyncio client of ZEO. See the [Python API](../reference/python-api.md#the-native-client).

- **The pool** lets the threads of a process commit side by side, at most 64 at once (N4, ADR 0036).
- **The cache**: a hit takes no lock and sends nothing (ADR 0034). Not built: the compression of its entries (F28), and one cache for the processes of a node (F38).
- **Tier 3** runs in the client, because the server runs no Python (F5).
- **The crates**: `zoe-wire` holds the protocol for both sides (F2, ADR 0055). The simulator runs the code of the client (N18, ADR 0001).
- **The invalidations**: a vote can write an oid that the transaction did not store. The client gives every Connection of its process each oid of the commit, also with the cache off.

#### The client cache (ADR 0034, stages 1 and 2)

The cache has the semantics of `ZEO.cache.ClientCache`. It is in memory, or in a file that outlives the process. Three rules keep it correct:

- The pool applies each commit to the cache before the DB gets it.
- A load reply that a commit overtook does not go in (ADR 0036).
- A doubt is a miss, and a file in doubt loses every entry. The cache holds only what the server gave or confirmed, so a drop is always correct.

The file ends in `.zoec`, so the native client never opens the file of a stock client. It serves nothing before its verification against the server.

#### Reconnects

A client that loses its listener closes all its connections, and connects again in the background. A transaction that began before the loss never commits on a later connection. The client verifies its cache as ZEO does, and refuses a server that is behind it. A call runs again only when a second run does no harm, and a step of a transaction never does. The reference gives [the calls](../reference/python-api.md#a-client-without-a-server) and [the differences from ZEO's client](../reference/python-api.md#differences-from-the-client-of-zeo).

#### Blobs

The client has the two modes of ZEO, a blob cache and a directory that it shares with the server, with the code of ZEO for the directory. So a blob cache works with either client. A file gets its name only when the whole blob came. A download takes a connection other than the listener when one is open, so the invalidations do not wait for it.

#### The rest of the storage API

The iterators, the history, the undo log and the pack are the methods of `ZEO.ClientStorage`. Their calls go on the listener, because the server keeps an iterator for its connection. The calls of a transaction go on its own connection, and the listener refuses them.

### `zoe.plone` and the sequences (F29)

In Plone 6.1, one shared counter gives ids to new content: `portal_uidgenerator`, from which CMFEditions takes a history id for each object that it versions. So two editors who create content at the same time both write that tool, and one gets a `ConflictError`. On a storage with sequences, `zoe.plone` gives each tool its ids from a sequence of its own, and the transaction of the editor does not write the tool (F29). Plone loads this wiring in every instance with the wheel. The module documentation of `zoe.plone.uidgenerator` gives the details.

- **The ids** stay unique, and above each id that the stock counter gave. A reservation raises the stock counter above the ids of the wiring, in a transaction of its own, about once for each 100 ids.
- **The way back** needs no step. Without the wheel, or on a storage without sequences, the stock counter goes on above the ids of the wiring. It also serves a tool that is new or changed in the transaction, and a `DemoStorage` over a ZOE storage.
- **A copy of a site** through `iterator` and `restore` starts its sequences at 1 again, and an import of a zexp file gives the tool a new sequence. The wiring knows the copy by a value at or below its last mark, and starts a new range above every id of the site. It does not know it when the new store already gave the values of that sequence up to the mark, which is 101 or more: an id can then come again. A dump keeps the sequences.
- **The other counters stay stock.** The ZCTextIndex lexicon, the intid utility, the catalog and `BTreeFolder2.generateId` take new ids from a volatile counter with a random start. The `Length` objects give no ids.

### `zoe.plone` and queued indexing (ADR 0047)

The indexing queue of Products.CMFCore gives the catalog operations of a transaction (index, reindex with its indexes, unindex), before the commit and before each search, to each `IIndexQueueProcessor` utility; the utility `portal-catalog` writes the catalog in the transaction of the save. So a save writes many objects of the catalog (`docs/spikes/queued-indexing.md`), and two saves of different objects conflict on its buckets. The opt-in backend `indexing` of `zoe.plone` (`zoe.plone:indexing.zcml`, or `indexing` in `ZOE_PLONE_BACKENDS`) changes that:

- `zoe.plone.indexing.install()` registers its queue processor as the global utility `portal-catalog` and keeps the stock one; `uninstall()` gives the stock one back, and `installed()` tells. When the storage of the catalog has KV namespaces, the processor writes, in the transaction of the save, one key for each operation in the durable namespace `zoe.plone.indexing:` followed by the oid of the catalog in 16 hex digits, and writes no object of the catalog. The key is 20 bytes: the time in microseconds, 8 random bytes of the processing of the queue, and the number of the operation; the value is JSON with the operation, the path (the old path for the unindex of a move), the indexes and the metadata flag. The queue of CMFCore merges the operations of an object, and a security reindex with a reindex of all indexes gives an operation that names no index. So `install()` also puts a method in the place of `IndexQueue.optimize` of CMFCore, until `uninstall()`: it notes the paths with a security reindex, then calls the stock method. The processor writes a second key, a reindex of `allowedRolesAndUsers` without metadata, after an operation that does not name this index in two cases: the path is a noted one, or the operation is a reindex of an object that the save did not create and that the catalog does not hold in the snapshot of the save (`reindexObjectSecurity` finds no entry for it, so it queues nothing). A storage without namespaces keeps the stock processor, with one WARN event for each process and storage.
- `zoe.plone.indexing.Indexer(site, batch_size=100)` applies the queue on a connection of its own, under the system user. Each batch scans at most `batch_size` keys, reads the generation of the namespace and waits, at most 10 s, until its storage saw that tid. It coalesces the operations of each path, adds the paths below a path with an operation that names `allowedRolesAndUsers`, alone or with other indexes, whatever the other operations of the path (none when the catalog holds a `ZoeSecurityIndex`, whose entries resolve through their containers, ADR 0061), resolves each path against its snapshot without acquisition, applies the removals first (a path without an object, a path whose object has another UID, and a path that the UID index holds for the UID of an object of the batch and that no longer holds that object), then indexes or reindexes the other paths with the calls of the stock processor (in path order when the catalog holds a `ZoeSecurityIndex`, so that each entry reads the new entries of its containers; such a batch also removes the catalog entries below each path of the batch that traversal does not find, from its highest container that traversal does not find either, climbing through the paths that the batch lists as gone and through catalog entries, and stopping at the first container that exists; an object that the catalog cannot index, as a conversation of plone.app.discussion, exists, and so does an object of another physical path that its container holds under the last id of the path), deletes the keys of the batch, and commits, with the note `zoe.plone: indexing queue`. `run()` applies batches until the queue is empty and calls `after_batch(indexer, keys)` after each commit. A `TransientError` gives the batch 5 tries, then `run()` raises it; another error on one path, a read error of the store included, counts a failure in its keys and writes the time of their next try in their values (the optional field `retry`), after 2, 8, 32, then 128 s, and a key with 5 failures moves to the durable namespace `zoe.plone.indexing.failed:` followed by the oid, with an ERROR event; so does a value that is not an operation. The threads leave out a key until its next try and apply the others; a run without a lease tries it at once. `zoe.plone.indexing.retry_failed(site)` puts the failed operations of a site back into its queue, without their failures, in the transaction of the caller. A path is one without an object only when traversal finds no object of the path (`KeyError` but not `POSKeyError`, `AttributeError`, `NotFound`, or an object of another path) and a container on the path does not hold the next id. The indexer asks each container with `hasObject`, because the traversal of a BTreeFolder2 gives an item as missing when a record of its tree does not load, and `hasObject` raises the error. A failed search of a subtree is a failure of the path that reindexes its security. A path without keys whose application fails (a stale path of the UID index, a path of a security subtree) logs an ERROR event and gets an operation of its own in a transaction of its own, with its first failure and the time of its next try: a reindex of `allowedRolesAndUsers` for a path of a security subtree, else an unindex. Its key has the time and the number of the last key that brought the path into the batch, and 8 bytes of a digest of that key and of the path. Only after that commit does the batch go on without the path, until a later security reindex brings it in again. Each path resolves against the newest state, so the catalog converges to a reindex from scratch in any order of the batches, and the keys go in the transaction that applies them, so a crash between two batches loses no operation and applies none twice.
- When the backend is installed, each Zope process starts at `IDatabaseOpenedWithRoot` a daemon thread for each of its databases with KV namespaces, the root database and each mounted database (a database that joins later gets its thread at its first key). The thread of a database runs the indexer of each site whose catalog is in that database while it holds the lease of the site: a key of the ephemeral namespace `zoe.plone.indexing.lease` in that database, with a TTL of 30 s, which each batch writes again and the exit of the process deletes. Each thread finds the sites of its own database, at its start and every minute, at the top of the Zope root or at and just below each mount point of its database, and through the registration keys of the catalogs of its database (ADR 0059, section 1) for a site inside a folder, so the thread of a mounted ZOE store under a root without namespaces still finds its sites and applies the keys that a restart left (ADR 0047). The thread and the indexer of a mounted site open a connection on the root database and find the site through the mount point; the catalog, the queue and its keys are in the mounted store, so a batch commits them in one transaction of that store. A commit that wrote keys wakes the thread of each database that it wrote to; each thread also scans its queues every 0.2 s. A run stops at a batch when the lease holds the token of another thread. After a failure of the queue of a site, the thread waits before it serves that site again, from 0.4 s doubled up to 30 s, and the other sites of the thread stay served. `Indexer.run()` alone takes no lease, and the test layers of plone.testing start no thread.
- The window from a save to its batch is the wake and the batch: meanwhile the navigation, the folder views, the collections, the searches and `uuidToObject` show the site before the save, and a page that reads the object itself shows the save. A request that queued operations sets the session cookie `zoe.indexing` (the oid of the catalog, its last key, the name of its database and the path of the site; `HttpOnly`, `SameSite=Lax`). A later request with it waits at `PubStart`, at most 2 s, until the queue holds no key at or below that key, other than those that wait for their next try, and the storage saw the generation, then begins its transaction again and marks it again for the writes-on-GET report, and expires the cookie, also after a wait that ran out, with a WARN event. A cookie that does not parse, or whose key is more than 60 s in the future, is expired at once. Searches in the transaction of a save do not see its own operations; direct calls of the catalog API (`catalog_object`, `uncatalog_object`, `clearFindAndRebuild`, upgrade steps) still write the catalog in their own transaction.
- `@@zoe-indexing` on a site, for `Manage portal`, gives JSON: the keys in the queue, the age of the oldest, the failed keys, whether a thread holds the lease, and the count, p50, p95 and maximum of the delays of the keys that the indexers of the process applied, since a time that the form value `since` gives.
- The way back: run the indexer until the queues are empty, then remove the backend from every instance. A copy through the ZODB iterator or `zoe convert` to a `Data.fs` leaves the queue out, so the catalog of the copy needs a rebuild unless the queue was empty; `zoe backup` and `zoe restore` keep it. An undo of a save gives back no catalog write and no key: reindex the objects after it. plone.protect does not see the keys; a save writes its content object, which it checks as before.

### `zoe.plone` and the registry (F31, ADR 0043)

The opt-in backend `registry` moves the records of `portal_registry` to a durable namespace, so a write writes a small object and the rows that change. Its steps are explicit: `move`, `move_back`, `copy_rows` and `reset`. See ADR 0043, part B, and the [guide](../guide/plone.md#the-registry-backend).

- **The rows** hold the pickles of each record, and a marker: the oid of the registry and its write counter.
- **The data decides**, not the option: every process with `zoedb` reads a moved registry.
- **The check.** The first read of a transaction compares the marker with the registry, so a copy without its rows raises `Unsupported`, and never reads as empty.
- **The cache** of the process holds at most 16 namespaces for each storage. Its rows can be newer than the snapshot of the registry, never older.
- **A write** raises the counter in the registry object, so plone.protect sees it, and two writes conflict and retry.
- **The guard.** In a store with namespaces, a read of a stock registry calls `readCurrent` on the roots of its trees, which the move empties, so a write that began before a move conflicts. It returns at once when its marks of the current transaction still hold.
- **The way back.** `move_back` loses nothing. Do it before you leave ZOE, downgrade `zoedb`, or copy or delete the site: a conversion, a zexp and a copy hold no row. Never undo a move back, nor the undo of a move: an undo gives back no row.

### `zoe.plone` and the scales (F34)

Stock Plone writes the scales of an image on a GET. With the opt-in backend `scales`, they are derivations of the record of the object, so a GET commits no record. A message of the outbox tells one worker to make them. ADR 0064, section 10, gives the design, and the [guide](../guide/plone.md#the-scales-backend) the way back.

### `zoe.plone` and the versions (F36)

With the opt-in backend `versioning`, a version is a record of the object, so a save writes no copy, and two saves of different fields can merge. A mark keeps the record through a pack, so the profile refuses a storage without marks. ADR 0069 gives the design, and the [guide](../guide/plone.md#the-versioning-backend) the limits and the way back.

### `zoe.plone` and retrieval (ADR 0073, section 8)

A site turns retrieval on with the profile `zoe.plone:vectors`. Then `@search` of plone.restapi takes the modes of "Retrieval, `zoe-vectors`", item 4 (F21). The [guide](../guide/plone.md#the-vectors-and-search) gives the operations, and the [reference](../reference/python-api.md#zoeplone) the policy, the parameters, the response and the errors.

- **The profile** writes the policy of the vectors of `portal_catalog` (ADR 0071, section 2) and adds a browser layer. The follower of the vectors then embeds the texts of the catalog. The passages come from the text deltas. So the profile refuses, and writes nothing, without the backend `catalog`, without the extension `text` of the storage, on an encrypted store, and without a serving `ZoeTextIndex` for each index of the policy.
- **The way back.** `zoe.plone:vectors-uninstall` removes the policy and the layer, and the follower drops the vectors (ADR 0071, section 7).
- **`@search`.** A request with neither `mode` nor `return` gets the stock service, unchanged. The modes `vector` and `hybrid` take the text of `SearchableText`. `return=passages` gives at most 3 passages for each item. Only the mode `vector` gives an item a score.
- **The security.** The service calls `searchResults` as the stock service does. So `allowedRolesAndUsers`, and `effectiveRange` unless the user may see inactive content, filter the rows before the ranking, in every mode. The vector clause goes to the hook of `Catalog.search` in a context variable. The hook takes it once, and only for `portal_catalog`, so no other search gets it.
- **A limit of queued indexing.** Until the indexer applies a save, `@search` uses the rights of before the save, as `searchResults` does. The content tools of the MCP server drop such a row.
- **The failures.** When the vector side fails, the mode `hybrid` gives the text side alone. When the mirror does not take the plan, the modes `hybrid` and `bm25` run the stock search, without passages. The response gives the reason in `degraded`, in the mode `bm25` only with `return=passages`. The mode `vector` has no other path: it answers 503 with a fixed text, and the cause goes to the log. After a `ReadConflictError`, Zope retries the request.

## Async and free-threading

Async lives in the server and in the client's ability to overlap I/O; the persistent-object model stays synchronous because a ghost loads inside `__getattribute__`, where nothing can await. Free-threading is what makes one Zope process commit in parallel.

### What is asynchronous

| Layer | Today | In this design |
| --- | --- | --- |
| ZEO client | asyncio loop on a helper thread, synchronous facade to ZODB | unchanged for `ZEO.ClientStorage` and for `zoe.zeo.ClientStorage` with `native=False`; the native client of F28: `zoe-client` on a tokio runtime of 2 threads inside the extension, a synchronous facade whose calls wait without the GIL, and several transactions at once on a pool of connections (ADR 0036); the dispatcher and the pool take no lock that a load waits for, beyond the short pick of a connection, and a hit of the client cache runs on the calling thread and takes no lock |
| ZEO server | asyncio in Python, one loop, GIL-bound | tokio, work-stealing runtime, blocking pool for storage calls, no GIL on the request path |
| Request pipelining | message ids, concurrent calls | handled concurrently; replies out of order; `prefetch` becomes a real batch |
| Storage core | — | synchronous by design; async wrappers around it, never inside |
| Object loading in Zope | synchronous on attribute access | unchanged |

### Async storage interface for new clients

The server exposes the same methods as `async fn` in a Rust client crate (`zoe-client`) and, through PyO3, as awaitables (`await storage.aload_before(oid, tid)`, `await storage.aprefetch(oids)`, `await tm.acommit()`). This is what an async web layer such as collective.starlette uses for things that are not Plone page requests: streaming, WebSocket handlers, background jobs. A Plone request itself keeps running on a worker thread with a synchronous Connection.

`zoe-client` speaks the ZEO 6 msgpack protocol as `ZEO.ClientStorage` does: it registers, declares its extensions and falls back to two arguments for a stock server, loads, runs one transaction at a time, gets the invalidations of the other clients, and sends the heartbeat of a stock client every 60 seconds. Each reply goes to its call by its message id, in any order. It resolves no conflict: a conflict that the vote lists is an error of the call. A single client does not reconnect; the pool of the native client does. It reaches the network, its tasks and the time only through a `Runtime` trait, so the simulator of N18 runs it (`crates/zoe-client/CLAUDE.md`).

### Prefetch-then-touch

Async code uses persistent objects safely in one way: `await conn.aprefetch(oids)` (not built, see "Status") warms the cache, then the code touches the objects. `prefetch` of the native client sends one `loadBefore` for each oid, all at once: the protocol has no batch load.

Plone never calls `Connection.prefetch`, so the native client (F28) prefetches by itself. After each load that the server serves, it loads in the background the objects of the same database that the record refers to and that its cache does not hold. So a walk of a folder waits about once, not once for each child.

It goes one level deep: a record that a prefetch brought starts none. It loads at most 256 objects for one record, enough for a node of a BTree, and scans no record of more than 16 KiB. What a `Connection` reads does not change. [`prefetch-references`](../reference/zope-conf.md#zoeclient) turns it off. `crates/zoe-client/CLAUDE.md` gives the rules; the workload `traverse` of B7 measures it.

### Transaction managers

Async code uses an explicit `TransactionManager` per task (`db.open(transaction_manager=tm)`), never the thread-local default.

### Free-threading in one process

- The extension declares `Py_mod_gil_not_used`; on 3.14t the GIL stays off when `zoe` loads.
- The core is `Send + Sync`; the lock manager, group commit, the pack state and the sequence counters are its only shared mutable state, behind mutexes sized for disk latency.
- Two worker threads in `tpc_finish` at once hold their per-OID locks, join one commit batch and share one fsync, where `FileStorage` takes one storage-wide commit lock. With the GIL off, two threads can also resolve conflicts at the same time.

### Thread-safety invariants the core enforces

1. The thread that begins a transaction drives it. A call from another thread fails with `WrongThread` and changes nothing, except `tpc_finish` and `tpc_abort` (see "Thread model").
2. Locks are acquired in oid order. A request out of order is refused.
3. redb has one writer at a time. In an open store, each write of records or `meta` runs under the commit sequencer, except a slice of the fold (`crates/zoe-core/CLAUDE.md` lists the writes). Readers use snapshots and never block the writer.

Tests: `just tsan`, the simulation (N18).

### What stays on persistent and BTrees

With `zoe` loaded but `persistent`, `BTrees` and `zodbpickle` undeclared, CPython re-enables the GIL at import and the parallel-commit benefit disappears, so those packages need `Py_mod_gil_not_used` and a thread-safety audit upstream. On 3.14t the `persistent` fork takes the critical section of the pickle cache on each change of its LRU ring, because a sweep from another thread otherwise corrupts the ring, at about 6 ns per attribute access on 3.14t and nothing on the GIL builds. A sweep from another thread of a Connection in use stays unsupported. With the stock `persistent` on 3.14t, a multi-thread stress of ZODB's `test_race_loadopen_vs_local_invalidate` fails on every storage measured, so ZOE's tests skip it on free-threaded builds until the fork is in use. A Rust port of `persistent` and `BTrees` is a separate project; it would share the native merge code of the core.

A load from the client cache spends most of its time in the Python frames of ZODB and of the client, and little in the C of `persistent` (`docs/spikes/load-path.md`). A reader of ZOE in place of `Connection._reader` decodes the record in Rust, finds each class once through the class factory of the database, and resolves each persistent reference with `cPickleCache.get` or a new ghost; a record that it does not decode goes to ZODB's `ObjectReader` whole (`docs/spikes/ghost-to-cache.md`).

## ConflictError strategy

ConflictError is optimistic concurrency at pickle granularity: two transactions write the same object and the second to vote loses. A storage cannot abolish that; it can resolve more conflicts, shrink the window, or serialise writers on the hot object so they wait instead of failing. The design does all three, in that order of cost.

### Step 0: measure before building

Zope logs the oid and class on every ConflictError it retries or raises. The conflicts of the Plone end-to-end benchmark (B5) and of the log replay (B6), ranked by class and by oid, decide which merges go native first. Both run on a synthetic site: the repository and CI hold no production data. B5 ranks first the posting dicts in the `_wordinfo` buckets of ZCTextIndex, then the shared `BTrees.Length` counters that every save writes (`docs/findings/plone-end-to-end.md`).

### Lever 1: resolve in Rust, never in Python on the server

A ZEO server needs every Plone egg to resolve a conflict in Python. The tiers of "Conflict resolution dispatch" replace that (F5, F6). The key `posting-dicts`, off by default, adds two rules for ZCTextIndex (ADR 0042):

- **The posting-dict rule** merges two changes of the postings of one word entry by entry. It refuses an entry that both sides changed differently, or that one side changed and the other deleted; a dict against a tree; a dict of more than 10 entries; and a merged dict of none. A word that both sides add, or that one side deletes, stays a refusal of BTrees, so the `Length` of the words stays exact.
- **The first-key rule** lets the delete of the first key of a bucket through only when the committed transaction made it, in a bucket that a tree holds inline, with no next bucket.

### Lever 2: shrink the window

Faster votes and finishes shorten the time in which a second writer can read a serial that is about to be stale: fewer conflicts, not none.

### Lever 3: early write-intent locks (ADR 0044)

Part B of ADR 0044 holds the design, with ADR 0045 merged into it. Part A is the lock hand-off.

Only this lever avoids conflicts on an object that cannot merge (F7). An object of a hot class takes its intent lock when its state loads. So a second writer waits before it reads, then reads the commit of the first one, and its vote has no conflict. "Early write-intent locks (extension, ADR 0044)" gives the rules of the core and of `zoe serve`.

**In the client.** `early-locks` and `early-lock-classes` of [`<zoe>`](../reference/zope-conf.md#zoe) and [`<zoeclient>`](../reference/zope-conf.md#zoeclient) name the hot classes. The storage then patches the `Connection` of ZODB with `zoe.zodb.LockingConnection`. A load of a hot object waits for its lock, then reads the record that is current at the grant, past the snapshot of the transaction, or the change that a savepoint of the transaction holds. The end of the transaction releases the locks and makes ghosts of the hot objects, so the next access locks again.

**Out of order.** A load of a hot object below one that the transaction holds gets `LockOrder`. The connection then releases its intent locks and takes them again with the new oid, in oid order, in one `lock_intent`. When the serial of a hot object that it read changed, it raises `ConflictError`. The transaction manager then keeps these oids as a retry hint for the next transaction only: its first load of a hot object takes them all, so a retry does not fail the same way.

**Who takes none.** A class of tier 1 is never hot: the lock hand-off serves it. A historical connection, a read-only storage or client, and a client whose server does not accept `lock_intent`, as a stock ZEO 6 server, take no early lock. `<zoeclient>` with `native false` refuses `early-locks on` with `ValueError`: the client of ZEO has one session and one commit lock for every thread.

Early locks are off by default, for their costs:

- A transaction sees a hot object at a state newer than its snapshot. So the invariants of a hot class span no other object: a counter, a queue head, a lock record.
- Every reader of a hot object waits for its lock. So the readers of a hot class nearly always write it.
- A hot class must be a leaf record, which refers to no other persistent object: a child that the snapshot does not hold can raise `ReadConflictError`.
- A long transaction holds its locks long. A wait past `lock-timeout` raises `ConflictError`, which Zope retries.
- A hot object can stall every thread of a four-thread Zope. In a free-threaded Zope with many threads, a waiting thread costs nothing.

### Lever 4: structural, in Plone

Counters as `Length`, shorter batch transactions and hot BTrees split by key range stay the work of the application. ZOE gives queued indexing (ADR 0047): a save writes a few keys, not the 85 catalog objects of an edit in B5. The page after a save waits for its indexing, so the median latency rises and the p95 falls.

The evidence: the `ConflictError`s of the small fixture of B5, at 4 and 16 users.

- **Queued indexing:** none in `edit`, against 280 to 290 per 1,000 operations on `zeo`.
- **The split merge** with it, the gate of phase 4: 0 % of those of `zeo` in `edit`, 2.7 % and 3.0 % in `create-spread`, under 10 %.
- **`PrincipalProperties`** and the locking backend with it, in B6 at 1×, 4× and 16×: none, against 6.7 per 1,000.

### What remains

Two transactions that write the same object that cannot merge, with early locks off, still conflict, which is correct: the alternative is lost updates. The success criterion comes from levers 1 and 3 together.

## Catalog acceleration and search

The Plone catalog is where write amplification, ConflictErrors, cold starts and memory meet, so ZOE treats it in three steps: the storage-level relief already specified (native merges, early locks, a shared hot cache); `zoe-catalog`, a mirror of ZCatalog's indexes in memory that answers queries in Rust behind the unchanged ZCatalog API, with a native BM25 text index on tantivy; and a projection that replaces bucket writes with commutative deltas. The fallback is the correctness guarantee: anything the mirror does not cover takes the path Plone has always taken.

### Where the catalog hurts today

One content change reindexes 20 to 40 indexes, which makes most of the pickle volume and most of the ConflictErrors of a Plone site. Each query loads bucket pickles into the cache of its process, so each Zope process holds its own copy and is slow until warm. `ZCTextIndex` scores with BM25 in Python, with a splitter that knows no language, so sites add Solr or Elasticsearch and its consistency lag.

### Step 2: the mirror, `zoe-catalog`

ADR 0059 records the design; its finding is `docs/spikes/catalog-mirror.md`.

- Scope: `FieldIndex`, `KeywordIndex`, `DateIndex`, `DateRangeIndex`, `BooleanIndex`, `UUIDIndex`, `ExtendedPathIndex`, plus the `data` metadata table, `uids` and `paths`. The sort on `GopipIndex` is the order index (F33). `ZCTextIndex` is not mirrored; the native text index below replaces it. Built: `FieldIndex`, `KeywordIndex`, `DateIndex` and `UUIDIndex` with their clauses (`query` with one value or several, `operator`, `range` with `min`, `max` and `minmax`, `not`), `BooleanIndex` with `query`, `DateRangeIndex` with `query`, `ExtendedPathIndex` with `query` (one path or several, each with its own level or none), `level`, `operator`, `depth`, `navtree` and `navtree_start`, the `ZoeSecurityIndex` of `zoe.plone` with `query` and `operator` (a range or `not` takes the Python path, `option`), a sort on one or several FieldIndexes, DateIndexes or UUIDIndexes with `sort_order`, `sort_limit`, `b_start` and `b_size`, a sort on the `GopipIndex` of plone.folder (below), and a query without sort. A clause on a DateRangeIndex applies after the others; a row of the result without an entry in it takes the Python path (`date_range_order`), since the answer of ZCatalog then depends on the order of its plan. A UUIDIndex whose `_length` differs from its rows with a UUID takes the Python path (`index_unavailable`): after a UUID at two rows, `_index` can hold other rows than `_unindex` gives. A path clause gives what `ExtendedPathIndex.search` gives, its quirks included: a search at the level 0 starts below the components that the physical path of the index starts with (the plan carries it), so `/plone` with no depth gives every row of the index; a level at which no row ends adds the whole set of the path; `_depth`, read from the index record, never goes down. A search that reads `_index_items` takes the Python path (`index_unavailable`): a search at the level 0 with a depth of 0, a `navtree` of depth 0, and a `navtree` of depth 1 on an index with `multi_valued`. `_index_items` keeps one rid for each path and loses it when any row of that path leaves, and its key for a path of one component never leaves, so it can differ from `_unindex` in a way that no tree that the mirror reads shows. A sort on an ExtendedPathIndex takes the Python path (`sort`); so do a `depth` below -1, a negative `navtree_start` with `navtree`, and a level or a depth whose sum passes the ints of 64 bits (`option`). The metadata table gives the brains of the first rids of a reply (below).
- The order index (ADR 0059, the amendment of ZOE-302): `GopipIndex` stores nothing, and its `documentToKeyMap` gives the rows of one folder the place of their ids in `idsInOrder()` of the folder: with `DefaultOrdering`, its order, a `PersistentList` in its annotations. For a sort on the `GopipIndex` alone, over one path at the level 0 with `depth` 1 and no `navtree`, the hook finds the folder as `documentToKeyMap` finds it and sends the oid of its order and its path in the plan (the key `o`). At each query, the mirror reads that record as of the tid of the plan, or from the transaction overlay, and keeps nothing of it across queries. It gives each row the place of its id in the order, as `documentToKeyMap` does (a later rid takes an id that two rows share, a later place wins, and the rid 0 gets none), and sorts by place on the sort paths of `sortResults`; a row without a place leaves the result and `actual_result_count`. A row whose parent is not the folder of the plan gives `sort`. The hook splits every other sort on the `GopipIndex` alone (ADR 0059, the amendment of ZOE-311): several folders (the navigation at depth 3, `navtree`, several paths, no path clause), a folder of another ordering, and an order of another class or without an oid. It sends the plan without its sort, the mirror gives every rid of the filter, and the hook calls the stock `sortResults` on them with the keys of `documentToKeyMap`: it reads the positions of each folder of `DefaultOrdering` once, and calls `getObjectPosition` for each row of another container and for an id outside the positions. So the order, the ties, the exceptions and the batches are those of the Python path, and each brain comes from `Catalog.__getitem__`. A split search counts as native, and `zoe.plone` counts it once more as `client_sort`. A sort on the `GopipIndex` with another sort index takes the Python path (`sort`). An order that does not load or decode at the tid gives `index_unavailable`, and one of the overlay that does not decode `overlay`. A read and a decode of the order take about 0.1 ms for a folder of 300 items and 3.4 ms for 10,000.
- Representation (ADR 0059, section 3): the rows of a base are the rids of `paths` in ascending order as signed 32-bit ints, the order of ZCatalog's `IISet`, and every bitmap holds row numbers. A FieldIndex, a DateIndex, a UUIDIndex and a BooleanIndex keep their distinct keys in ascending order (a vector of ints, an arena of strs, or the values), the rows of each key (one row inline, or a roaring bitmap), the rank of the key of each row, and the bitmap of the indexed rows. A KeywordIndex keeps the same keys and postings, and the ranks of each row. A DateRangeIndex keeps `since` and `until` of each row, and the rows sorted by each. An ExtendedPathIndex keeps the path of each row as `_unindex` holds it, its distinct components, the rows of each component and level, the rows that end at each level, the rows of each parent path, and `_depth` and `multi_valued` of its record: not a trie, and no `_index_items`. It keeps no rows sorted by path: they would serve only the lookups of `_index_items`, which take the Python path. A query parses the path of each overridden row of the index once, into the same keys. Each index builds from its `_unindex` and its `_length`. The base keeps the path of each row.
- Registration (ADR 0059, section 1): the backend `catalog` of `zoe.plone` writes one registration key for the catalog of each Plone site to the durable namespace `zoe.catalog` of the store that holds it: the 8 bytes of the oid of the `Catalog` object, with an empty value. Each start of an instance writes the missing keys of the sites at the top of the Zope root and at or just below each mount point. It keeps each other key whose oid loads a `Catalog`, such as that of a site inside a folder, and removes a key whose oid has no record or is another object. An error of the storage removes no key, and a start that changes no key commits nothing. While an error of the store hides a site, a start registers the other ones, and so the thread of queued indexing serves the other ones; a later start or search finds that site when it loads again. The import of `zoe.plone:text` writes the key of its site when it is missing. The store reads the namespace at its open and after each commit that writes it. A new key starts a build, and a removed key drops the mirror. A build reads the store at the last commit that the mirrors were handed: the build of a key waits for the hand-off of the commit that wrote it, so the catalog of that commit is in the build. A key whose oid does not load as a `Catalog` gets no mirror (`refused`). There is no scan of the store and no build on a first query.
- Build (section 2): in the background after the open of the store, so N7 does not wait, one build at a time in a process, as of the last published tid at its start. It reads `paths`, `uids`, `data`, and the record of each index with its `_unindex` and its `_length`; it reads no `_index` tree. When `uids` is not the inverse of `paths`, or the decoder refuses a record of `paths`, `uids` or `data`, the catalog is refused; a refused record of an index makes that index unavailable only (`index_unavailable`). The build decodes each value straight into the structure of its index and keeps its transient keys in arenas that it frees whole. Then the mirror applies the commits after its tid, through the transaction index, in tid order. Until it is ready, each query takes the Python path (`not_ready`).
- Maintenance (section 5): in the process, `tpc_finish` hands each commit to the thread of the mirror after its callback; in `zoe serve`, the invalidation hub of the store hands it the tid of each commit after the publication; the publication never waits for the mirror. The thread looks up each record of the commit in its map of the oids of the mirrored trees, decodes the records that it owns, registers the new buckets that a changed inner node names, and compares the items of each changed bucket with the rows of the old key range of the bucket. A query whose snapshot holds a commit that the mirror did not apply waits for it, at most `catalog-wait`; past it, it takes the Python path (`lag`). A commit that writes a new root of a mirrored tree, or changes the `Catalog` object or the record of a mirrored index, or writes a new record that an unavailable index refused, makes the mirror stale. The way back is the shadow rebuild (F33): the mirror keeps its base and builds the structures that the commit changed in a thread of its own, beside the base, one structure at a time and one build at a time in a process, as of the tid of that commit; the other structures come from the version at that tid. The shadow then applies the later commits to them in tid order, and the thread of the mirror lays the new base in at one step when the shadow reached its last applied commit; the old base stays until its last query ends. Meanwhile a query before the stale commit reads the old base, a query at its tid or later that reads a changed structure (an index of a clause or of the sort, the table for a reply with rows) takes the Python path (`stale`), and every other query stays native. After the swap, a query before the stale commit that reads a changed structure takes `outside_window`. The bound counts the copy that the shadow holds, the changed structures only, and a shadow that would pass it drops the mirror that answered least recently. A commit that changes the rows (`manage_catalogClear`, `clearFindAndRebuild`) would need a second whole base: the mirror drops its base and builds again from nothing, as for a new key, so its queries take `not_ready` before that commit and `stale` from it until the build ends. A shadow rebuild whose copy does not fit beside the other mirrors, and one that fails for another reason (a panic, a refused catalog), do the same, and log once. A commit never waits for it, and it never runs in the hub or on the read pool of `zoe serve`. `zoe_catalog_mirror_build_seconds` reports it. The text index is no structure of the mirror: it has its own rebuild (ADR 0060, section 10).
- Versions (section 4): each commit adds one change set: the old and the new value of each changed row of each mirrored tree. A version at tid `t` is the base and its overrides; a query applies each clause to the base, then to the rows of the overrides. A change set leaves the mirror window past `catalog-window-tids` newer change sets (10,000) or `catalog-window-seconds` (10 minutes), and the mirror drops it once a base holds it. A query at tid `t` is served when each commit after `t` has its change set in the mirror, so a query at the last tid is always served; other queries take the Python path (`outside_window`). When the overrides of the last tid hold more than `catalog-rebase-rows` rows (20,000), or a change set out of the window is not in the base, the mirror rebases in the background: a new structure for each index that the change sets touched, one at a time, the other structures shared, and the new base in place of the old one when the last structure is ready. A rebase keeps the number of each row; a new rid gets a row after the others.
- Transaction overlay (section 8): a query can carry the records that the transaction of the client changed and did not commit in the database of the catalog: the pickles of the objects that the Connection registered, the records of its savepoint storage that no registered object replaces, and the new objects that they reach. A new object that no savepoint stored has a provisional oid: the high bit set, then a counter of the overlay. The client sends every such record with no filter, and pickles the overlay again for each search; the server keeps the records of the trees that it mirrors, and a record of another oid costs one lookup. The mirror reads the overlay as it reads a commit, with the same code, over the version at the tid of the query, for that query only: the overlay never enters the change sets, and no other query sees it. A record that does not decode, a new pickle of the `Catalog` object or of a mirrored index, and a node of the overlay whose shape (the children of an inner node, the key range of a bucket) a commit after the tid of the query changed give the reason `overlay`: the mirror keeps the shapes of the last commit that it applied, with the tid of the last change of each node; the mirror forgets these changes at the floor of its versions, so a query whose tid passed below that floor before its overlay read takes `overlay` too. The read takes each record once, whatever the order of the records. A call holds at most 50,000 msgpack values and 16 MiB; the client gives a larger plan and overlay the Python path (`too_large`). It counts the records before any pickle, and stops pickling as soon as the overlay passes the cap. The client also gives `overlay` for an object that it cannot pickle without a change to it: a weak reference to an object of another database, or a persistent class without an oid. `overlay` is so a reason of both sides.
- Memory bound (section 6): `catalog-memory` (2 GiB) bounds the mirrors of a store, the memory of a build, of a rebase and of a shadow rebuild included, and the overlays of the queries that run: two copies of each pickle and the copy of the overrides that the overlay makes. An overlay that does not fit beside the mirrors and the other overlays takes the Python path (`overlay`), and drops no mirror; a build, a rebase and a growth do not count the overlays. A build, a rebase or a growth that would pass it drops the mirror that answered a query least recently, counted by `zoe_catalog_mirror_drops_total`; its queries take the Python path (`dropped`). A dropped mirror builds again at the next open of the store, or when an uninstall frees its room.
- Metadata table (sections 3 and 8): for each column of the `schema` of the catalog, the code of each row (1, 2 or 4 bytes) and the encoded distinct cells, and the length of the record of each row. A cell is msgpack: nil, bool, an int of 64 bits, float, str, bin, an array for a tuple, a map for a dict, and three ext types: `Missing.Value` (ext 1, empty), `DateTime` (ext 2: `_micros` as 8 bytes of a big-endian int64, one byte for `_timezone_naive`, then the UTF-8 of the name of `_tz`) and `Message` (ext 3: the msgpack array of the arguments of its `__reduce__`). A value of another type (a list, a `datetime`, a `set`, an instance, a persistent reference, a larger int) has no cell. For a record of `data`, a change set holds the changed cells only, and the length of the record when it changed. The plan names the columns `cols` and the number `rn` of rids of `r` that get their rows; the reply then gives `rows` and `paths` for the first `rn` rids of `r`: the cells of the columns `cols` as a msgpack array, or nil, and the path. A row is nil when a cell of the row has another type, when the record of the rid does not have one value for each column of the schema (the fast path of `Catalog.instantiate`), or when the schema has no column of `cols`. A schema that does not give each position from 0 once serves no row.
- `catalog_query(catalog, tid, plan)`: `catalog` and `tid` are 8 bytes, `tid` exclusive as the tid of `loadBefore`; the plan and the reply have the form of ADR 0059, section 8. The reply gives the rids in the order of ZCatalog, the length of its lazy result and `actual_result_count`, or a fallback with its reason (section 7). Beside the reasons of the store in that table, the store also gives `sort` for several sort indexes on the path of ZCatalog that iterates the first sort index, which only the size of the result decides; the client gives `sort` for the other cases. In-process mode calls it through PyO3 with no wire, and gives `rows` as a sequence that makes the Python values of a row when the row is read, each cell as the Python value that the unpickler makes from `data`: a tuple, a dict, `Missing.Value`, a new `DateTime` with the slots of the `DateTime` that `__setstate__` makes from its state, a `Message` of its arguments; a row that does not make Python values comes as `None`. `__setstate__` of `DateTime` parses its state, so the process keeps the values of the slots of the `DateTime` of each state that a cell gave, not the `DateTime`, and sets them on the new `DateTime` of the next cell of that state: no two cells share a `DateTime`. When it holds 16,384 states, it forgets them all. It keeps a state only when each value of a slot is exactly an int, a float, a bool, a str or None; else each cell of that state calls `__setstate__`. When `DateTime` keeps its state outside its slots, each cell calls `__setstate__`. `catalog_query(catalog, tid, plan, overlay=None)` takes the transaction overlay as a list of `(oid, pickle)` pairs of bytes, or `None`; the protocol extension carries it to `zoe serve`.
- Plone side, `zoe.plone.catalog`: a hook on `Catalog.search`, as `collective.solr` hooks in, builds the plan with ZCatalog's own `IndexQuery` and the conversion of each index, sends it with the start of the snapshot of its Connection, and gives a `LazyMap` of brains in the order of the reply. The plan names the columns of the schema in the order of their positions, and `rn` is a page of 50,000 cells, or `b_size` when it is smaller. The hook makes the brain of each rid with a row as `Catalog.instantiate` makes it from `data`, when the `LazyMap` reads it, and its `getPath()` gives the path of the reply, so the Connection loads no bucket of `data` and no bucket of `paths` for it. A rid whose row is nil, a rid past `rn`, and each brain made after the Connection registered an object, stored a savepoint record or moved to another snapshot, gets its brain from the stock `Catalog.__getitem__`, which reads `data` as the Connection sees it then. Otherwise the whole query takes the Python path, with its reason. A search in a transaction whose Connection holds a registered object or a savepoint record sends the transaction overlay with the query: the hook pickles copies of the states with ZODB's `ObjectWriter`, names each new object with a provisional oid, and changes no object. Such a search names no columns, so each brain of its result comes from `Catalog.__getitem__`, which reads `data` as the Connection sees it when the brain is made. A plan and an overlay past the cap of a call take the Python path (`too_large`), and so does an overlay that the hook cannot pickle (`overlay`). An error of the call that the hook catches (`Unsupported`, `StorageError`) goes to the log once for each class, and the search takes the Python path (`unsupported`). The counts of the hook keep the text (`why`) of each reply that takes the Python path, by reason: cut to 200 characters, at most 50 texts for each reason, the others under one key. The first text of a reason goes to the log at WARNING, once for each process, or at INFO for `not_ready`, the state of a mirror that builds, and each later new text of that reason at DEBUG; a text that `@@zoe-catalog-repair` can mend goes to the log only with the name of the view, once for each catalog. The texts name indexes, oids and rids, never a value of a query. Security stays in Plone: `allowedRolesAndUsers` is a `KeywordIndex`, or the `ZoeSecurityIndex` of `zoe.plone` (ADR 0061), which the mirror resolves as its Python path does.
- The security index (ADR 0061; finding `docs/spikes/security-index.md`): the opt-in backend `security` of `zoe.plone` (`zoe.plone:security.zcml`, or `security` in `ZOE_PLONE_BACKENDS`, with `install()`, `uninstall()` and `installed()`) puts the index class `zoe.plone.security.ZoeSecurityIndex` in the place of the `KeywordIndex` `allowedRolesAndUsers`. Its tree `_inputs` keeps, for each rid, the inputs that the object holds itself, as the tuple `(kind, roles, local, block, chain)`: the kind of its setting of "Access contents information" as `rolesForPermissionOn` reads it (`""` none, `"t"` a tuple, `"l"` another sequence, `"a"` the setting `None`), its roles, its local roles of the default adapter of borg.localrole as sorted pairs `(principal, roles)`, its block flag, and the chain: the same inputs, with the path, of each container outside the catalog above it up to the first entry, nearest first (the Zope root, a mount point, a `++conversation++default`). An opaque entry (a setting that is a str, a local role provider other than the default adapter, an `IWorkspace` adapter, a callable `__ac_local_roles__`, another `allowedRolesAndUsers` indexer, an `acl_users` without exactly one active `ILocalRolesPlugin`, the `WorkspaceLocalRoleManager`, or an entry below an opaque entry) holds `("v", value, (), False, ())`, the value of the indexer. The value of an entry follows from its inputs and from the entries of its containers, found by path, as the indexer of CMFPlone computes it: an entry at a path of the chain takes the place of the item of the chain, and an entry below an opaque entry, or below a container that is neither an entry nor an item of its chain, gives no token. A container that leaves the catalog becomes a container outside it: when an entry that is not opaque is unindexed, each entry below it that stays in the catalog and resolves through it gets, in its chain, the inputs of the removed entry and the items of its chain, in the place of the items at and above its path. The Indexer of queued indexing writes these chains once, at the end of its batch, after its updates, and skips the entries that the batch indexed; another unindex writes them at once. An entry that comes back at that path takes the place of the item. `install()` replaces `CatalogAware.reindexObjectSecurity` (the object, then the opaque entries below it, or every entry below an object that gives an opaque entry; the stock walk for an object that the catalog does not hold, for another `_cmf_security_indexes`, and for a catalog without the index) and `MembershipTool.deleteLocalRoles` (a reindex of each object whose local roles it removes), and puts the index into each catalog of the open databases in a thread, under the lease of queued indexing, which it writes again every 10 s; a site created later gets it in the transaction that creates it. A site that an error of the store hides gets it at a later start. `uninstall()` gives the stock methods back, then puts the stock index back into each catalog that loads. When a catalog keeps its index, or an error of the store hides a site, it then raises `StorageError` with their names, and the next call does the rest. The transaction that puts an index in or out sets the counter of the old index to None, a state that no conflict resolution merges: a request in flight that changed the old index gets a `ConflictError` at its commit, and Zope runs it again on the new index. A read-only storage and a storage without the namespaces of `zoe.kv` get no index. The Python path resolves the candidates of a query with a memo, and keeps the values of the two newest snapshots of each index in the process, by the tid of their start, with one frozenset for each distinct value; a connection with a change of its transaction resolves without the cache; a query with `not`, a range or `usage` answers as a `KeywordIndex` of the values of every entry. The mirror keeps the inputs of each row, the value of each row as one of the distinct values, and the rows of each value; a change set holds the changed inputs; a query resolves again the rows whose inputs or path the overrides changed and the rows below them, and the rebase counts these rows against `catalog-rebase-rows`. The tests of `zoe.plone.tests.test_security_index` put the index into their own sites; the suites of Plone keep the stock index unless `ZOE_PLONE_BACKENDS` names `security`, which gives the site of the fixture of plone.app.testing the index in the transaction that creates it.
- Correctness is a differential test: every query of the Plone test suites and a recorded production query log run through both paths, and rids, order and counts must be identical, with ties as each of the four sort paths of ZCatalog breaks them, and so must the brains of the rows of a reply: each column and the path. The Plone suites run on test storages, which have no mirror: in the mode `compare`, each search there builds a throwaway mirror from what its Connection sees, with its transaction overlay, and drops it after the one search (`just plone zoe catalog`). The replay of the synthetic B5 query log runs in the mode `compare` on a ZOE store, with commits during the replay, in the process and through `zoe serve`, with low `catalog-rebase-rows` and mirror window, so it covers the change sets, the rebase, the mirror window, a stale mirror and the wire (`just bench catalog replay`). The probe of B5 records the log, one line for each call of `Catalog.search`. A difference that the stock search with an empty cache of the request does not show comes from the cache of ZCatalog, which is not consistent with itself; it is no mismatch. A report holds no value of a query, and a production log stays on the runner of its site.
- Memory: about 1.1 GB for a stock catalog of 1,000,000 entries, and 1.5 GB with the indexes of `xlarge`; the metadata table is about half of it.

### Native BM25 text index

ZCTextIndex scores with BM25, but its splitter knows no language, and each save writes its buckets. The native text index (F18) is tantivy with BM25 (`k1` 1.2 and `b` 0.75, fixed), Snowball stemmers, stop words, ASCII folding, phrases, prefixes, fuzzy matching and boosts. One tantivy index serves each catalog. It has a field for each text index and, with `plone.app.multilingual`, for each language of the site. F18 asks for the results of ZCTextIndex in one mode (G1), for better results in the other, and for a query under 20 ms at p99 (G4).

ADR 0060 records the design. The reference holds [the class and its settings](../reference/python-api.md#the-text-index), [the errors](../reference/python-api.md#zoestorageunavailable), [the command](../reference/cli.md#zoe-catalog-rebuild-text) and [the lag](../reference/metrics.md). The [guide](../guide/plone.md#the-text-index) gives the install and the way back.

- **The index class.** `ZoeTextIndex` of `zoe.plone` takes the place of ZCTextIndex for `SearchableText`, `Title` and `Description`. It keeps no word and no posting: it stages the text of an object as a text delta of the transaction, and an unindex and a clear as deltas too. So two saves of different documents never conflict on a text index. It pilots the delta mechanism of step 3.
- **What it needs.** The backend `catalog` of `zoe.plone` in each instance, and a storage with the extension `text`: `zoe.Storage`, `zoe.zeo.ClientStorage` in its native mode, or a test storage over one (ADR 0060, section 9). Elsewhere each write and each search raises `Unsupported`, so no instance writes content whose text no delta holds. A site on FileStorage or on a stock ZEO client keeps ZCTextIndex.
- **Durability**: the deltas are records in the ZOE transaction, so the tantivy directory beside the store is a cache that `zoe catalog rebuild-text` recreates without Plone. A writer that opens the store builds a missing or damaged index again by itself. N13 covers the deltas, not the files of tantivy: a file damaged after the open gives wrong results until a rebuild.
- **Consistency.** The index follows the commits in the background, and a commit never waits for it. A search still sees the snapshot of its transaction and its own writes: for that query only, the text overlay replaces the documents that changed between the index and the snapshot, and those that the transaction staged. The counts of the documents and of the words of an index leave the staged texts out.
- **When the index does not answer**, no Python index takes the query, and the search fails:
  - `zoe.storage.Unavailable`: the catalog has no text index, its index failed, or an open, a rebuild or a change of the settings runs past `catalog-wait`. Staged texts or a reply past the cap of a call raise it too. An index that failed opens again by itself (see [Troubleshooting](../guide/troubleshooting.md)).
  - `ReadConflictError`, so Zope retries at a new snapshot: the snapshot is at or before the pack watermark, or before a clear that the index holds.
  - `StorageSystemError`: a delta fails its checksum. The index never serves a guessed text.
- **The mode `enhanced`**, the default, changes the results of ZCTextIndex. A word finds the words of its stem, the stop words of a language do not count in its texts, and a query on `SearchableText` also reads the other two indexes, with the boosts `Title^3` and `Description^1.5`. `running*`, the pattern that the search form of Plone makes, finds the words of the stem `run` and the words that start with `running`, and not `runway`. The scores use the statistics of the current index, not those of the snapshot. This mode does not split CJK, Thai or Hangul text, so a search of such text finds nothing.
- **The mode `compat`** gives the rids, the order, the counts and the integer scores of ZCTextIndex with the lexicon `plone_lexicon` of Plone 6.1, at every snapshot that a search serves. It is for a site whose tests pin that ranking, and for CJK, Thai or Hangul text. The languages, the boosts and fuzzy matching do not apply. One risk stays: a character that Unicode assigned between the version of the interpreter and those of ZOE can split or fold in another way. A change of the mode builds the index again from the deltas, with no reindex.
- **The query.** The parser of ZCTextIndex reads it in both modes, so the syntax and the errors stay the same. A plan of `catalog_query` holds one text clause at most, and the clause searches inside the rids of the other clauses. With no sort, the hits come by score, then by rid, both descending. A query that the mirror refuses reads the text index without the mirror.
- **An encrypted store** has no text index, because its `text/` would hold the words of the documents in plain bytes (ADR 0065, section 10). A text query raises `Unsupported`; in the process, `catalog_query` gives the reason `unsupported` in its place. The profile `zoe.plone:text` refuses such a store before any change, so the site keeps ZCTextIndex.
- **A pack** goes to the tid of the index at most (see "Pack"), and **a fork** reads the index of its base (see "Forks").
- **Not built** (ADR 0060, "Consequences"): the snippets that F18 names, and the extension of `@search` of plone.restapi that gives fuzzy matching, field boosts and snippets to new interfaces.

### Step 3: the catalog as a projection

Plone keeps computing index values in Python at commit, but emits deltas, `(catalog, rid, index, old value, new value)`, as a record type in the same ZOE transaction, instead of writing buckets. The core applies them to the mirror and appends them to a persisted delta log per catalog with periodic snapshots. Deltas on different rids commute, so two editors indexing different documents never conflict on a shared bucket; the only true conflict left is the same rid and index in two concurrent transactions. Catalog BTrees and `Length` counters leave the store. ZCatalog objects stay as thin proxy index classes, so `plone.app.querystring`, collections and navigation never notice; migration is one rebuild. ACID holds because the deltas ride the transaction that changed the content, and in-process mode works the same way. The projection starts only after the mirror has answered production queries identically.

### Metrics of the catalog

`zoe_catalog_queries_total{path=native|python}`, `zoe_catalog_query_latency_seconds`, `zoe_catalog_mirror_ready`, `zoe_catalog_mirror_build_seconds`, `zoe_catalog_mirror_lag_tids`, `zoe_catalog_fallbacks_total{reason, side}`, `zoe_catalog_mirror_bytes`, `zoe_catalog_mirror_drops_total`, `zoe_text_commit_lag_seconds`. In-process, `zoe.Storage._catalog_counts()` gives the counts of the store, with `side="server"`, and `zoe.plone.catalog` counts the queries of its process and the reasons that it decides, with `side="client"`. `zoe serve` gives the metrics of the mirrors of each store on its admin port, each with the label `storage`: the counters `zoe_catalog_queries_total{path}`, `zoe_catalog_fallbacks_total{reason, side="server"}` (the reasons that the server decided) and `zoe_catalog_mirror_drops_total`, the histogram `zoe_catalog_query_latency_seconds` (the wait for the mirror included), and the gauges of each mirror with the label `catalog`, the oid of its `Catalog` object in 16 hex digits: `zoe_catalog_mirror_ready` (1 or 0), `zoe_catalog_mirror_build_seconds` (the last build), `zoe_catalog_mirror_lag_tids` (the published commits that the mirror did not apply) and `zoe_catalog_mirror_bytes`, and the gauge of each text index with the same labels: `zoe_text_commit_lag_seconds`, the age of the oldest committed delta that the index does not hold yet, and 0 when it holds all: the age of the oldest commit after the tid of the index that the index did not apply, also while it opens or rebuilds, and the time since the start of an open or a rebuild of an index that holds no tid yet. `zoe.Storage._catalog_counts()` gives it under `texts`. A store whose mirrors did not start gives 0 for each counter and no gauge.

### Testing of the catalog

On each pull request, the tests of `zoe-catalog` compare the mirror and the text index with recorded answers of ZCatalog and ZCTextIndex. The gate of phase 6 runs on demand (`plone/README.md`, `bench/README.md`):

- **G1, the mirror** (F17): the rids, the order and the counts of ZCatalog. `just plone zoe catalog` runs the Plone suites in the mode `compare`; `just bench catalog replay` replays the query log of B5 on a ZOE store during commits, in the process and through `zoe serve`.
- **G1, the text index** (F18): the mode `compat` answers as ZCTextIndex. `just plone zoe catalog text` runs the suites on it; `just bench catalog replay --text` replays their queries as above.
- **G2**: a five-index intersection with a sort on 1,000,000 entries, under 5 ms at p99 warm: `just bench catalog`.
- **G3**: its mirror ready within 60 s of a cold start: the same run.
- **G4**: a text query under 20 ms at p99, on the 12 terms of `catalog-1m`, in both modes: `just bench catalog text`.
- **G5** (F33): the security index equals a full `reindexObjectSecurity`: `just plone zoe backends`.

No recipe compares the relevance of the enhanced mode with ZCTextIndex on a labelled set (F18).

## AI-native: MCP server and retrieval

ZOE exposes its store to agents through an MCP server and gives Plone content native retrieval, on pieces of the catalog work: the delta pipeline carries the text, the mirror holds the `allowedRolesAndUsers` of every object as a bitmap, and `zoe-pickle` turns any object into JSON.

### MCP server, `zoe mcp`

`zoe-mcp`, on the `rmcp` SDK, gives agents read-only tools on a store (F20). ADR 0028 records the command, ADR 0074 the content tools and the principal. See the [tools](../reference/mcp.md), the [options](../reference/cli.md#zoe-mcp) and the [guide](../guide/mcp.md).

| It runs on | Transport | It gives |
| --- | --- | --- |
| a closed store folder, `zoe mcp --path` | stdio | the ops tools and the prompts |
| a running server, `zoe mcp --server`: a `zoe serve`, or a ZEO 6 server with msgpack | stdio | the same without `verify`, which needs the files; from a `zoe serve`, the content tools too, and the tail with `--admin` |
| the stores of `zoe serve`, with `--mcp-listen` | streamable HTTP | the ops tools, the prompts, the tail and the content tools |

**Roles.** A session without a principal has the ops role: it reads every object, decoded, with its history, and it alone sees objects outside the catalog. Its content tools read as Anonymous. A principal is a set of tokens of `allowedRolesAndUsers` that the operator writes, one for all the sessions of the process. Its sessions get only `search`, `get_document`, `list_children` and `similar`, and in `zoe serve` the tools of "The answer cache".

**Security.**

- No tool writes the store.
- Each plan starts with the clauses of the principal: its tokens, and the effective range unless it sees inactive content. So a hidden row leaves before the filters, the text, the vectors and the ranking.
- A tool reads a path, a column or a text only of a row that such a plan gives.
- An older tid needs the history flag, and each of its rows must pass again at the last published tid.
- A row that waits in the indexing queue is in no result.
- No result holds a score, and a hidden path gives the error of a missing path.
- The principal bounds the agents, not the clients of the server: `catalog_query` is no boundary of authorization.
- Two limits stay (ADR 0074): hidden texts change the order of BM25, and a passage can hold a field that the view hides.

**The tail.** The resource `zoe://tail/NAME` gives the newest 100 commits of a storage as lines of the "Change feed", and notifies its subscribers at most once per second.

**The listener** is off by default. It runs at most 4 calls, 64 sessions and 256 connections at once, and takes no lock of the store, so agents do not stop the commits. An address that is not loopback needs TLS with client certificates. On loopback, only a loopback `Host` header passes, against DNS rebinding.

**Not built**: a role that writes, with `pack` and `backup`; the gateway `@mcp` in plone.restapi, with the login and permissions of a Plone user.

### The answer cache

An agent can store its answer to a question with the passages that it cites. A later question near it gets that answer, while each citation holds (F37). Each storage of the listener of `zoe serve` with `--mcp-principal` has one cache in memory, of at most `--mcp-answers-memory` bytes; 0 turns the caches and their tools off. The ops role and `zoe mcp --server` have none. ADR 0074, sections 11 to 13, gives the design, and the [reference](../reference/mcp.md#the-answer-cache) the tools, their limits and their errors.

- **A near question.** A lookup takes the nearest entry of the same principal (its tokens and its flags), catalog and first model of the policy whose cosine with the question is 0.91 or more. This constant is the lowest cosine at which no hit answers a question whose relevant documents differ from those of the stored question, on the stand-in set with the model of the runs (ADR 0074, "the threshold of a hit"). Without a provider of the model, both questions must have the same words.
- **A hit** passes three checks at the last published tid. The principal sees each cited row with its UID, path and rid. Each cited object has the cited serial. Each cited passage is the same slice of the live text. The check of the rows comes first, so a lookup reads no object and no text of a row that the principal does not see. A check that fails removes the entry. A check that cannot run, or a cited path in the indexing queue, gives a miss and keeps the entry. The reply never tells why.
- **A store** makes the same checks on each citation, and keeps the passage that the server reads, not that of the agent. It replaces only an entry whose checks fail.
- **The follower** drops the entries that cite an object that a commit wrote, and those of a catalog whose first model changed. It only frees memory: the checks give the rule, so its lag never gives a stale hit.
- **The limits.** The server checks the citations of an answer, not its text. Every agent of the listener shares the cache of its one principal: turn it off when you do not trust them alike. A restart empties the caches. With `embed-remote`, each question goes to that provider.

### Retrieval, `zoe-vectors`

1. Chunking: the `(rid, index, text)` delta that feeds tantivy is split into passages with offsets, stored in the core and versioned by tid, so retrieval returns text and not pointers. One default policy (passage size, overlap, which text indexes) with overrides per `portal_type`. The policy of a catalog is a JSON value in the durable namespace `zoe.vectors`, under the 8-byte oid of the catalog (ADR 0071, section 2). The cut `v1` counts characters: a window of `size` characters (1,000 by default) ends at the last sentence end of its second half, else at its last space there, else at the window; the next passage starts `overlap` characters (200 by default, at most `size / 2`) before that end, at a word.
2. Embedding: asynchronous, like tantivy commits, with `zoe_vectors_lag_tids` as the metric and the as-of-tid bitmap filter so a deleted page never returns. The follower of the vectors (ADR 0071, section 6) is a thread of the catalog mirrors of a writable, plain store with a provider, in `zoe serve` and in `zoe.Storage`; it starts when the mirrors start, never at import. For each catalog with a key in `zoe.catalog` and a policy, and each model of the policy, it reads the text deltas through a named consumer of the feed, `zoe.vectors/<catalog>/<model>/<policy fingerprint>/<provider fingerprint>`, cuts each live text, sends the new passages to the provider in batches, copies in a step, never in a pass, the vector of each passage that the previous text of the rid holds, puts the vectors of a text after the call that gives its last passage, and moves the consumer only after the puts. A new consumer starts with a pass over the live texts; a change of the policy, of the model or of the keys of the provider that change a vector gives a new consumer. Before its first write, a pass writes its marks: a consumer of the topic `zoe.vectors`, `<catalog>/<model>/<provider fingerprint>`, for each provider whose vectors the store can hold for the model. The marks go when the pass ends. So a start after a pass that stopped knows the providers: with a mark or a consumer of another provider, the pass embeds every text again and a refused text loses its old vectors; with the marks of its own provider alone, it goes on and keeps the vectors that it finds (ADR 0072, amendment of the marks of a pass). `GET /admin/consumers` and `zoe_outbox_behind` show the marks during a pass. For the ONNX provider these keys hold the sha256 of `model.onnx` and of `tokenizer.json`: the thread of the follower reads both files before its first round, so the open reads neither. A text that the provider refuses stays without vectors, and the step goes on. A failed step acknowledges nothing, logs one line, and waits 1 second, then twice as long at each failure up to 60 seconds. The stop of `zoe serve` and the close of `zoe.Storage` stop it. Providers are pluggable (ADR 0072). The default build calls an embedding endpoint, which speaks the common JSON embeddings API; a local multilingual model through ONNX, in the process that holds the store, is behind the build flag `onnx` (F37). That provider, `embed-provider onnx`, runs the graph on tract, a runtime in Rust with no native library, and reads the tokenizer with the crate `tokenizers`; it reads `model.onnx` and `tokenizer.json` only from the directory of `embed-model-dir` and fetches nothing. The open checks the files and that `embed-max-tokens` is at most the positions of the model, and loads nothing; the first call loads the model and logs the sha256 of both files, and the process shares one loaded graph between the stores that name the same file. A call sorts its texts by their count of tokens, cuts them into groups of `embed-batch` texts (1 by default), and runs the groups on at most `embed-threads` threads (4 by default, at most the cores), the calling thread included, which end with the call; a query of one text runs on its own thread. The pooling is `cls` or `mean` (`embed-pooling`, by default from `1_Pooling/config.json`), then L2 normalisation. A text that the tokenizer or the run of the graph does not take is refused, and a group whose run fails runs again text by text. The cargo feature `onnx` of `zoe-vectors`, which `zoe-server` and `zoe-py` forward, turns it on: `just release binary DIR onnx` and `just release wheel DIR VERSION... onnx` build with it. A build without it refuses `embed-provider onnx`: a usage error of `zoe serve` and a `ValueError` of `zoe.Storage`, which names the feature. The `stub` provider, in every build, gives vectors from the words of a text for tests; it refuses only a text with no word, and a text whose words cancel out takes the vector of the word with the smallest hash. The default provider is an endpoint with no built-in address, so nothing is embedded until the operator configures one. An endpoint off the loopback is remote: it needs `embed-remote`, the start logs it, and `zoe_vectors_remote_bytes_total` counts its bytes. So a site's content leaves the site owner's server only by a decision. The `embed-*` keys give the provider of each store: in `<zoe>`, `zoe://` and the arguments `embed_*` of `zoe.Storage`; in `zoe serve` as options, twins and top-level keys of the configuration file for the store of `--path`, and in each `[storages.NAME]` table and `<storage NAME>` subsection for its store, which inherits none. Keys that do not agree are a usage error of `zoe serve` and a `ValueError` of `zoe.Storage`; an endpoint off the loopback without `embed-remote` or without `https` is a usage error and a `StorageError`. The token of `embed-token-file` goes to no log line, error, metric or store. The endpoint follows no redirect, uses no proxy, resolves a loopback name only to a loopback address, and caps the logs of its HTTP client at DEBUG, below which they would show the token.
3. Vector backend behind one trait, `VectorIndex` (`upsert`, `delete`, `advance`, `search(vector, want, prefilter, hints)`, `rebuild`; ADR 0073, section 1), chosen with the key `vector-backend`. An index serves one catalog, one text index of its policy and one model. The index holder of each store follows its commits in a thread of its own, and answers a search as of the tid of the snapshot of the query: the index searches the prefilter less the rids whose text changed between the tid of the index and the snapshot, and the holder scores the live vectors of those rids from the store (ADR 0073, section 2). So a hit is always a passage of a text that is live at the snapshot. A snapshot at or before the pack watermark fails with `packed`, one before a clear delta that the index holds with `cleared`, more than 10,000 changed rids in the prefilter with `lag`, and an index that does not load within `catalog-wait` with `unavailable`. An encrypted store has no vector index, and a search fails with `unsupported`. Each index records the provider of its vectors, from the live consumer of the follower for its model and the fingerprint of its policy at its load, or during a first pass from its mark. A put of another provider, after a change of the provider behind the model id with the same policy, drops the index, and an open in the middle of such a pass, or after one that stopped, drops it too: `builtin` empties its matrix and removes its file, `qdrant` deletes its collection, and the index drops its cap of pack. Until the pass of the follower ends and the index loads again from the vectors of the store, a search scores each rid of the prefilter from the live vectors of the store at the snapshot, exactly, and more than 10,000 of them fail with `lag`. After it, a search reads only vectors of the new provider (ADR 0073, amendment of ZOE-414). An index that is unavailable, as when the vectors of the store have two dimensions, loads again when the pass ends too. A failure or a panic of the work on an index stops that index alone, and logs one line that names the next try. An index whose step fails keeps its tid and its answers, and one that does not load, or whose work panicked, gets `unavailable` and holds no vector in memory; both drop their cap of pack. The holder tries again after a wait that doubles from 1 to 30 seconds and that is at least four times the time of the try, with the same rule for every backend; when a pack passed the tid of the index, it loads again from the store, and until then a search scores each rid of the prefilter from the live vectors of the store. An index past `vector-memory`, and an index of `builtin` at a row that fails its checksum, do not try again by themselves. When the index of the first model of a policy does not fit, the holder evicts the indexes of the other models of the catalog: they free their memory, and their queries get `unavailable` until a commit changes the order of the models, or until the next start. A search that found such an index before its eviction scores each rid of the prefilter from the live vectors of the store, and more than 10,000 of them fail with `lag`. The build of a graph that panics gives its memory back, and the next build starts after the same wait.

| Backend | What it is | When |
| --- | --- | --- |
| `builtin` | vectors stored in the ZOE store itself, in the key space `vectors`, keyed by the text delta, the model and the number of the passage (see "Vectors"; ADR 0071, section 3); in memory, the float32 matrix of the unit vectors of the live texts: an exact SIMD search under `vector-graph-rows` rows (20,000 by default), and an HNSW graph above it, built in the background on its own threads under the one-build lock of the process, with the rows after the graph scanned exactly; a prefilter narrow enough is scanned exactly, a wider one walks the graph and keeps the rows of the prefilter, and a walk that finds fewer than k rids ends with the exact search of the prefilter, so a search gives k allowed rids whenever k exist (ADR 0073, section 4). The index is cached in `vectors/<oid>/` beside the store, one file for each text index and model, with a checksum of each block, written after each build and at a clean close by the process that holds the lock of the store; a missing, damaged or stale file loads the matrix from the vectors of the store, and a damaged graph alone is built again, in the background, while the exact search answers. A read-only open writes nothing; a fork reads the file of its base. `vector-memory` (2 GiB by default) bounds the indexes of a store. `builtin` runs in both modes. The dumps hold the vectors of the store, and `zoe restore` gives them back byte for byte, so a restored store needs no new embedding of the texts that the dumps hold (see "`zoe backup` and `zoe restore`"; ADR 0071, section 10) | the simple deployment: no extra service, vectors in the backup, and `search(as_of=tid)` answers what the index knew at that tid because the vectors are versioned like everything else |
| `qdrant` | a Qdrant collection per catalog over gRPC, in `zoe serve` only (ADR 0073, section 5): one collection for each catalog, text index and model, `<prefix>-<oid>-<hash>` with the oid in 16 hexadecimal digits and the hash of the text index and the model of the file of `builtin`; the dot product, an HNSW graph of 16 links and 100 candidates at the build, 64 candidates at a search. A point is one passage: its id is the key of the rid and the number of the passage, its payload the rid, the tid of its delta, the number and the offsets of the passage, the portal type and the tokens of `allowedRolesAndUsers` of the rid, with an index on the rid, the portal type and the tokens. The metadata of the collection holds the tid, the target of a step that runs, the fingerprint of the policy, the model and the dimension, so an open of `zoe serve` steps from the tid of the collection, and builds it again from the vectors of the store when that head does not serve: another model or fingerprint, a tid after the store or at the pack watermark, another dimension. A search groups the points by rid: a prefilter of at most 4,096 rids goes to Qdrant as a filter on the rid (`way="rids"`); a wider one filters on the tokens and the portal types of the hints, asks for 4 times k rids, checks each against the prefilter, and asks again with 4 times as many, at most 3 times, when fewer than k pass (`tokens`); then the prefilter goes in parts of 4,096 rids (`parts`). So a hit reaches the ranking only after the check against the rows of the mirror at the tid of the query. The catalog mirror gives the portal type and the tokens of a rid at the target of the step that writes its points: the tokens are the resolved value of the rid in a `ZoeSecurityIndex` (ADR 0061), or its keys in a KeywordIndex. After each pass, the holder refreshes the labels of each collection at the tid of the index: the mirror gives the rids whose tokens changed since the last refresh, and the holder writes their labels again with `set_payload` on a filter of their rids, 4,096 rids at a time, with the rids whose tokens the mirror did not give at their write. So a commit that changes the local roles of a container reaches the payload of each row below it at the next step. While the mirror does not hold the tid of the index, the refresh waits for a later pass. The first open of a collection from its head refreshes every row once; a rebuild from the store refreshes the rows whose tokens the mirror did not give. A point with no portal type or no token passes the filter of the hints, so a label that the payload lacks costs time, never a hit, and a stale label costs recall, never a refused row: the check against the rows of the plan always runs. Qdrant out of reach gives `unavailable`, never a result without the check; the holder stops the index at its tid and opens it again after the wait of a failure. A read-only store gives `unavailable`. The store keeps every vector: a collection is an index that a rebuild makes again from the store, with no new embedding | sites that already run Qdrant or want vector search scaled separately |
| others | the trait is small enough for pgvector or Milvus later | not planned |

4. Hybrid search: BM25 from tantivy and vectors from the backend fused by reciprocal rank, behind the same `catalog_query` extension, the `@search` restapi extension (`mode=bm25|vector|hybrid`, `return=passages`) and the MCP `search` tool. Security filtering happens before ranking in every mode. `@search` and the profile that writes the policy of a site: "`zoe.plone` and retrieval". In `catalog_query`, it is the vector clause of a plan (ADR 0073, sections 6 and 7):
   - `{"k": "e", "i": index | nil, "q": text | nil, "seed": rid | nil, "m": "vector" | "hybrid" | "bm25", "n": depth | nil, "ps": passages | nil, "c": constant | nil, "st": [staged...] | nil}`, at most one in a plan. `i` is the text index of the passages, the first index of the policy when nil. The mode `vector` has exactly one of `q` and `seed`, and its plan holds no text clause; `hybrid` has `q` and a text clause; `bm25` has a text clause and neither `q` nor `seed`. `n` is the depth of each list (1 to 1,000, 100 by default), `ps` the most passages of each rid (0 to 16, 0 by default), `c` the constant of the fusion (1 to 1,000, 60 by default). Another form, and two vector clauses, give the reason `plan`.
   - The other clauses of the plan run first. Their rows, the security clause and `effectiveRange` among them, are the prefilter of the vector side and the filter of the text side, and the mirror drops each vector hit outside them; a plan with no other clause searches every row of its version. So no refused row comes in the reply or takes a rank, in any mode.
   - `q` is embedded with the provider of the first model of the policy, with the role `query`, on the thread of the query (ADR 0072, section 10): within the smaller of `embed-timeout` and 5 seconds, the wait for a place included, with no retry; at most `embed-concurrency` queries of a store wait for a place of an endpoint at once, and a query past that bound fails at once with the reason "busy". A `seed` gives the mean of the vectors of the live text of that rid at the snapshot, for the first model, made unit length; the seed is never a hit, and a seed with no live text with vectors gives `no_vector`. Texts that the transaction stages (`st` of the text clause or of the vector clause) and the texts of an index that the transaction clears leave the vector side, and count as pending when the policy cuts them.
   - The mode `vector` ranks the rows by the cosine of their best passage: with no sort, by score, then rid descending, with `sc` the cosine times 10^6. The mode `hybrid` sums 1 / (c + rank) over the first `n` hits of the text clause and the first `n` hits of the vector side, the rank from 1; ties go by rid descending, and `sc` is the fused score times 10^9. The mode `bm25` gives the reply of the text clause. With a sort, the hits are a set in the order of the sort, with no `sc`.
   - `ps` gives, for each of the first `rn` rids of `r`, at most `ps` passages `[index, number, start, end, score | nil, text]`, best first: the slices of the live text of the rid at the snapshot. In the modes `vector` and `hybrid`, the vectors of the rid score them against the query vector (score: the cosine times 10^6); a rid with a live text and no vector gets the first passages of the cut of the policy, with no score. In the mode `bm25`, a rid gets the passages of the cut of the policy (1,000 and 200 with no policy, none for a type whose policy is `null`), ordered by the count of the distinct words of the text query that each holds, in lower case, then by number, with no score. The passages count toward the cap of a reply: past 16 MiB, `too_large`.
   - `pd` is the pending count in the modes `vector` and `hybrid`. A failure of the vector side (no policy, no index, no provider, a provider that fails, "busy", "time-out", more than 10,000 replaced rids) gives the error form in the mode `vector`, and the text side alone in the mode `hybrid`, with `vx` (`unavailable` or `lag`). `packed`, `cleared` and `unsupported` give the error form in each mode. On an encrypted store, the vector clause raises `Unsupported` through `zoe serve`; in the process, the mode `vector` gives `unsupported`, and the text clause of the mode `hybrid` gives the reason `unsupported`.
5. Rebuild: `zoe catalog rebuild-vectors STORE [--catalog OID] [--index-only]`, with the `embed-*`, `vector-*` and `qdrant-*` options of `zoe serve`, runs on a store folder that no process holds, with no Plone and no server (ADR 0071; ADR 0073, section 3). A read-only open without a key takes the lock first, so a held store fails with exit code 1 and nothing changes, and an encrypted store fails with 1 before any write (Q8); then the command opens the store as its writer. A catalog has retrieval when it is registered in `zoe.catalog` and has a policy in `zoe.vectors`; a policy that does not parse, and a `--catalog` that names no such catalog, fail the command before any write, and a policy with types reads the `portal_type` of each row from a catalog mirror that the command builds at the last tid.
   - Without `--index-only`, the command needs a provider (no `embed-*` option is a usage error). For each catalog whose policy lists the model of the provider, it removes the files of the catalog in `vectors/`, then runs the pass of the follower at the last tid with no skip: it cuts each live text with the policy, embeds every passage again and puts the vectors. It syncs the store before the drop of the vectors of the models and of the text indexes that the policy does not list, so the vectors of the old model stay until the new ones are durable. The consumer of the follower for the policy and the provider then stands at the last tid, and the consumers and the marks of the other providers of the model and of the models that the policy does not list go. A collection of `qdrant` keeps the points of the old provider after such a run with another provider, as the open of `zoe serve` cannot tell them: a run with `--index-only --vector-backend qdrant` builds it again. A catalog whose policy does not list the model is skipped; with `--catalog`, it fails the command. A switch of model is this rebuild after the policy lists the new model.
   - With `--index-only`, the command calls no provider: a switch of backend is this rebuild. For `builtin`, it removes the files of the catalog in `vectors/` and writes the file of each index of the policy again from `Store::vectors_as_of` at the last tid, one index at a time, with its graph when its rows pass `vector-graph-rows` and it fits in `vector-memory`, through the load of the index holder. For `qdrant`, in the binary only, it deletes the collection of each index and writes it again from the vectors of the store, with the portal types and no tokens, so the first open of `zoe serve` refreshes the labels of every row. The console script of the wheel fails with 1 on `qdrant`. A collection of `qdrant` that `zoe serve` finds stale builds again so at its open.
   - The report gives the documents, the passages, the bytes that the provider sent and the time of each catalog, or the documents and passages of each index, never a text or a vector. The binary and the console script run the same code.

### Metrics of retrieval

`zoe_mcp_calls_total{storage, tool}`, `zoe_mcp_denied_total{storage, reason}` (`ops_tool`, `filter`, `not_visible`, `citation`; ADR 0074, section 13), `zoe_mcp_answers_total{storage, outcome}` (`hit`, `miss`, `stale`, `unavailable`, `stored`, `kept`, `refused`; the hit rate is `hit / (hit + miss + stale + unavailable)`), `zoe_mcp_answers_dropped_total{storage}` (the entries that the follower or the bound dropped), `zoe_mcp_answers_entries{storage}` and `zoe_mcp_answers_bytes{storage}`, `zoe_vectors_lag_tids{storage, catalog, model}` (the published transactions after the position of the consumer of the follower, up to 10,000, and 10,000 during a pass), `zoe_vectors_lag_seconds{storage, catalog, model}` (the age of the oldest transaction behind the consumer, or the time since the follower waits for the provider), `zoe_vectors_puts_total{storage, model, outcome}` (`put`, `miss` or `refused`), `zoe_embed_latency_seconds{storage, provider, model, role}`, `zoe_vector_search_latency_seconds{storage, backend, way}` (`way`: `exact`, `filter` or `graph` for `builtin`; `rids`, `tokens` or `parts` for `qdrant`), `zoe_vector_search_failures_total{storage, reason}`, `zoe_vector_index_bytes{storage, catalog}`, `zoe_vector_index_tid_lag{storage, catalog}`, `zoe_vectors_remote_bytes_total{storage, provider, model, remote}` (the bytes that the provider sent to its endpoint, retries and probes included; `remote="true"` is what left the server). `zoe.Storage._catalog_counts()` gives the two metrics of the provider under `embedding`, and the state and the counts of the follower of the vectors under `vectors`.

### Testing of retrieval

The gate of phase 8:

| Item | What it proves | Where it runs |
| --- | --- | --- |
| G1 | no face of retrieval gives a principal a row, a passage, a count, a score or a citation that its tokens do not allow, in any mode, on either backend, at any tid; without the security clause, the checks find a leak | each pull request (`crates/zoe-server/tests/retrieval_security.rs` names the faces); `@search` on demand: `just plone zoe backends -t test_retrieval_security` |
| G2 | `builtin` and `qdrant` each have a mean recall at 10 of 0.95 or more, and 0.8 or more for 95 % of the queries (ADR 0073, section 9) | each pull request, on synthetic vectors; `just bench vectors agree` |
| G3 | hybrid beats BM25 on a labelled set (ADR 0073, section 9) | `just bench vectors quality` |
| G4 | the lag of the follower under a write load is under 30 s at p99 | `just bench vectors lag` |
| G5 | a search as of a tid under a write load gives no passage of a text that is not live at that tid | each pull request; `just bench vectors asof` |
| G6 | no cached answer comes after a cited object changed | each pull request; the hit rate: `just bench vectors quality` |
| G7 | the MCP server, with the content tools, conforms with the reference client | each pull request |
| G8 | a crash loses no embedding | each pull request, under the simulator |

The tests of `qdrant` need the Qdrant of `ZOE_TEST_QDRANT_URL`, and fail without it. `just bench vectors` runs on demand, with the ONNX provider and the model of the runs (ADR 0072, section 7); `bench/README.md` gives its scenarios. The stand-in set and the model are never committed and never run in CI. A site runs `quality` on its own labelled set, on its own runner, and only numbers leave that machine.

## Deployment

The same wheel and binary cover a laptop, a single server and a Kubernetes cluster; what changes is who opens the store directory.

### Simple

One Zope instance with `<zoe>` in `zope.conf`. No server, no extra process, one directory to back up.

### Clustered, bare metal or VMs

`zoe serve` on the storage host, instances with `<zeoclient>` as today. The repository holds a supervisor unit and a systemd unit (`deploy/`); the server is a single static binary, no Python and no Plone eggs on the storage host.

### Kubernetes

| Tier | Shape | What you get | What you give up |
| --- | --- | --- | --- |
| 0 | one Plone pod, in-process storage, PVC, `Recreate` strategy | simplest possible site, no server | no horizontal scaling of Plone |
| 1 | StatefulSet ×1 for the server, one PVC (redb + blobs), Plone as a stateless Deployment | horizontal Plone scaling, seconds of downtime on a reschedule, full observability | a single point of failure for writes |
| 2 | leader + follower StatefulSet ×2, two PVCs, log shipping, leader election through the Lease API, a Service that follows the lease | automatic failover in seconds, read-only clients served by the follower at a lagged tid | more disk, a replication lag to watch |
| 3 | server Deployment ×N, FoundationDB or TiKV cluster as backend, S3 for blobs | stateless fronts, no PVC on the server, durability and failover owned by the KV cluster | an extra network hop per operation; the FDB transaction limits |

### Tier 1 manifest essentials

- `StatefulSet` with `replicas: 1`, `podManagementPolicy: OrderedReady`, a `volumeClaimTemplate` on an SSD storage class; `fsync` latency of the class decides write throughput, so benchmark the class before choosing it.
- `readinessProbe` on `/readyz`, `livenessProbe` on `/healthz`, `terminationGracePeriodSeconds` above `shutdown-timeout`.
- A `Service` on the ZEO port and a second on the admin port; a `ServiceMonitor` for Prometheus.
- `PodDisruptionBudget` with `maxUnavailable: 0` so a node drain waits for a manual window until Tier 2 exists.
- A `NetworkPolicy` that opens the ZEO port to every client, and the admin port only to Prometheus and to the pods with the label `zoe.dev/admin: "true"`.
- Backups: a `CronJob` running `zoe backup` into a backup directory or a bucket (incremental, by tid range, through the iterator) and `zoe verify --backup`. Both open the store read-only and take its lock, so they cannot run on a store that a running instance or a server holds.

### Tier 2 mechanics

The follower streams transactions from the leader's log (`iterator_start` from its own last tid, kept open) and applies them with `restore`; it is read-only to clients. Both pods renew a `coordination.k8s.io/Lease`; the holder serves writes. On lease loss the old leader closes client connections, and clients reconnect through the Service, which selects by the `zoe/role=leader` label that a sidecar sets from the lease. Promotion requires the follower to be at the leader's last acknowledged tid; with `replication acks=1`, a leader acknowledges a commit only after the follower confirmed it, which also replaces fsync on slow cloud disks.

### Backup and point-in-time recovery

Continuous shipping comes after the roadmap; the repozo-style dumps of `zoe backup` through the iterator are the backup until then, and stay available for sites without a bucket. The log shipping that feeds a follower feeds a bucket too: `backup.target = s3://bucket/zoe/main` makes the leader ship every committed transaction and every new blob to object storage, with a full snapshot on a schedule (`backup.snapshot = daily`), so a restore reads one snapshot plus the log after it. `zoe restore --from s3://... --to-tid TID` (or `--to-time`) rebuilds a store at any transaction still in the bucket, and `zoe backup verify` restores the latest snapshot plus log into a scratch directory and checks it against the live store's checksums, as a CronJob whose result is a metric. The recovery point is the last shipped transaction, seconds behind the leader. Encryption keys are never in the bucket: a restore needs the wrapping key from its file, environment or KMS, the one secret an operator keeps outside the cluster.

### Tier 3 mechanics

The backend trait maps onto an ordered KV: records under `(oid, tid)` keys, the tid sequencer under one key updated inside the same transaction, invalidations read from a tid-ordered change log that every front tails. Any front can take any client; clients see one Service. Blobs go to S3 with a per-front LRU cache. The FDB limits (5 s, 10 MB per transaction) are met by staging locally and committing in one short write; a commit larger than 10 MB is split by oid range inside one logical tid using FDB's atomic versionstamp ordering.

### Configuration and observability, all tiers

Flags and `ZOE_*` variables, a `ConfigMap` for the server stanza, secrets for TLS and S3. Metrics as listed in [Metrics](../reference/metrics.md#metrics), with a Grafana dashboard in the repository (`deploy/grafana/`): commit latency, fsync batch size, lock wait, conflicts resolved by path, invalidation queue depth, replication lag (Tier 2), backend latency (Tier 3).

## Loupe: desktop inspector and editor

Loupe is a Tauri 2 desktop application for ops people and developers that opens a ZOE store or connects to a ZOE server, browses, edits, creates and deletes objects without a Python interpreter, travels in time, tails live commits and runs operations. It never opens a `Data.fs`; it converts one. Crate `zoe-loupe`, product name Loupe. Everything it touches already exists in the design, except the reverse-reference index that it keeps for itself and the reindex queue that it leaves for Plone.

### Two ways in, same screens

Loupe (F15) reads one source at a time, and the same screens read both:

- a store folder, with `zoe-core` in the process. Loupe holds the lock of the store, so the instance must be stopped;
- a running server, over the ZEO protocol with TLS (`zoe-client`). The running Plone instances see each write of Loupe through invalidations.

The [guide](../guide/loupe.md) gives the steps, `crates/zoe-loupe/CLAUDE.md` the invariants, `apps/loupe/README.md` the commands and the errors.

The screens and `zoe mcp` read through one trait, `Source`, so the same object at the same tid gives the same JSON, history and diff in both modes. A view as of a tid never mixes the revisions of two tids, and reads the kept revisions too (ADR 0069, section 6). A view without a tid reads the last transaction at each read, so it shows the commits of the other clients of a server.

**A folder** opens read-only, as `zoe verify` opens a store: a store that a writer left open gets its repair, and the window says so; a store that was closed cleanly gets no byte changed. A fork opens so too, with the shared lock of its base (ADR 0063, section 10). The first write to the store opens the folder again for writes, until the folder closes. Loupe checks the change with the reader first, so a refused change leaves the folder read-only. Between the two opens, the folder holds no lock: when another process takes it, the change fails and writes nothing. A change goes only to the source that checked it. The window takes no wrapping key yet, so it opens no encrypted store.

**A connection** takes the settings of `<zoeclient>`. It registers read-write, or read-only when the server refuses, and the window shows which it holds. Loupe sends a transaction only for a commit or an undo in expert mode. A read-only connection has no expert mode. Neither has a classic ZEO server, which refuses the extensions that Loupe declares: Loupe only reads it, to inspect a site before its conversion.

### Pickle layer, `zoe-pickle`

ZOE never unpickles a record: that runs the code of the application, so a server would need every egg of Plone (ADR 0004). `zoe-pickle` decodes its two pickles, class and state, of protocols 0 to 3, into a generic tree.

- **The same bytes.** Decode then encode gives a record back byte for byte. So an edit in Loupe or `zoe rename-class` (F25) changes only what it names.
- **Opaque nodes.** A construct that the tree does not model, such as a custom `__reduce__`, keeps its bytes. An edit inside it is refused, except of a date.
- **Refusals.** The decoder refuses what Python's unpickler refuses as malformed, and more: PROTO after the start, values left on the stack at STOP, bytes after the state pickle, and text arguments that no pickler writes. For pack and the converters, a refusal is a hard error, never a record without references.
- **The bound.** The node budget of a record is 2²⁰ for Loupe, and its length for pack and the converters.

### Screens

| Screen | For | What it shows and does |
| --- | --- | --- |
| Object browser | developers | the root and the references from it; paths from the Zope application, such as `/plone/news/2026`, through the `_tree` of a folder, the keys of a BTree or a mapping, and attributes such as `__annotations__`; the class, oid, serial, size, decoded state and references of each object, the inbound ones on a folder only |
| Time travel | both | the history of an object, the diff of the states of two revisions, and the "as of" switch, backed by `loadBefore` |
| Live tail | ops | on a server with its admin address, the commits of the change feed, see "The live tail and the writes-on-GET report" |
| Writes on GET | ops | the records that GET and HEAD requests wrote, by class: live from the tail, and over a range of tids in both modes (F32) |
| Space | ops | the size per path and per class, the blob files, the largest objects, the growth from the history, and what a pack would reclaim. The size of a path counts each object once, for the first item that reaches it |
| Operations | ops | the integrity check and the other tools, see "Operations tools in Loupe" |
| Editor | developers | see "Full CRUD, and what each operation really does" |

The space screen reads the store as of its last transaction. On a server, it reads every current record over the connection and downloads every blob, and it has no dry run of a pack, because the protocol has no call for it.

### Full CRUD, and what each operation really does

The editor (F16) works in expert mode only, and writes past Plone (see "Application invariants"). The [guide](../guide/loupe.md#edit-an-object) gives the steps, `crates/zoe-loupe/CLAUDE.md` the invariants of the write path.

| Operation | What it does | Guard |
| --- | --- | --- |
| Create | stores an object of a class, given by its dotted name, with a typed value as its state, and links it from a container or from none | an object that no container links is reported as garbage; a blob is not created |
| Read | shows the decoded state and the references in both directions; the inbound ones come from the index (see "The reverse-reference index") | — |
| Update | sets, adds or removes a value of the state, named by its JSON pointer; what the edit does not touch keeps its bytes. A blob gets a new file, and its record stays | an opaque node is not editable, nor a value that holds one, except a date, which takes only a new date; a value that a memo get uses outside it is not editable; a new blob file must not change after the dry run |
| Revert | stores the record that the object had at an earlier tid, byte for byte, with its blob file, as a new record | the dry run and the commit of an update; the dry run names each new reference to an object without a current record, and the commit stays possible |
| Undo | undoes one transaction in one step with the `undo` of the store, after a preview of each object | a transaction at or before the last pack has no undo; an object that the store refuses stops the undo before it writes |
| Delete | removes the reference from the container (an unlink), and deletes the object with `deleteObject`, or also each object that only deleted objects refer to (a cascade) | a delete and a cascade need the index at the last tid, so a server, which has no index, takes an unlink only; they are refused while an object that stays refers to a deleted one, or while the index holds an object whose references zoe-pickle refuses; the root, `0x00`, is never deleted |
| Move and copy | a move unlinks the object from its container and links it in the other. A copy stores its record under a new oid and links it: it refers to the same objects as the original | a move into the object itself or below it is refused, and so is a move that Loupe cannot check in a walk of 10,000 objects; with a current index, a move to a target that no path from the root reaches is refused; a blob is not copied |

**A new reference** needs a target with a current record: a kept revision of an object that a pack removed is not one, and Loupe refuses the edit.

**The place of a link.** A raw link is a JSON pointer in the state of the container. A Plone-aware link is an item of a folder with `_tree`, `_count` and `_mt_index`: Loupe changes the three as `_setOb` and `_delOb` of `BTreeFolder2` do, and sets the `id` of the state, when it is a str. The meta type is, in this order, the one that the operator gives, the one of the first folder of a move, the `meta_type` of the state, or the one of the other items of the class. Without one, the insert is refused.

**The commit.** Each write is one ZODB transaction, with the user `loupe:<operating-system user>`, a description that the operator types, and the extension `{"tool": "loupe", "version": …}`. A dry run comes first: it writes nothing and allocates no oid. The commit plans a create, a delete, a move or a copy again, with new oids of the store.

The commit stores each record over the serial that the window or the plan read, and marks read-current the folder, the BTree nodes that it only reads, and the object of a move or a copy. So a later change of one of them fails the vote. A vote that merges a record fails too, because the operator did not see the merged record. The commit then writes nothing. Loupe resolves nothing and retries nothing: the window shows the new state, and the operator makes the edit again.

**The undo.** The preview gives each object a kind, by the rules of "Undo": `current`, a plain undo; `merge`, an object that a later transaction changed, for the merge tiers; or `fails`. The vote checks that each object still has the serial of the preview, so an object that the preview marks `current` is undone plainly or not at all. The description is `loupe:undo <tid>: <description>`.

**Limits**

- In a Plone folder, Loupe refuses an insert that splits the root or an inner node of a BTree, and a removal that empties the first bucket of an inner node.
- Loupe does not write the order of a folder of `plone.folder`, so it refuses each Plone-aware write in a folder that keeps one. It does not find an ordered folder whose order Plone did not write yet.
- On a server, another client can move an ancestor of the target of a move below the object between the plan and the vote, as the paste of Zope can.
- The preview of an undo lists the records of the transaction, not the text deltas that the undo also puts back.

### The reverse-reference index

The inbound references of an object are the objects whose current record holds a strong reference to it. The window keeps an index of them, for a store folder only. A delete needs this index (F16), so on a server Loupe shows no inbound references and deletes no object.

The index is the file `references` in the directory `loupe-index` of the folder. It holds oids and tids, no pickle bytes, and takes 16 bytes for each pair of a target and a source, in memory too. Only the window writes it, never another tool. An encrypted store gets no file, because the pairs give the reference graph that the sealed pickles hold (ADR 0065, D8).

A background job brings the index to the last tid, at the open of the folder and after each write of the window. It reads again the objects that changed since the tid of the file, or every current record without a readable file or after a pack. The module documentation of `crates/zoe-loupe/src/inbound.rs` gives the rules and the layout.

- A list of inbound references is whole or absent: while the job runs, the pane lists nothing. It is of the last tid, whatever the "as of" switch holds.
- A record whose references zoe-pickle refuses can refer to any object, so a delete is refused while the store holds one. Loupe does not decode it with the larger budget of a pack: a crafted record must not exhaust the memory of an online reader.

### The live tail and the writes-on-GET report

On a server with its admin address, Loupe shows the commits as they come (F15). The live tail reads the change feed after the last tid of the connect, and shows each commit once. After a pause or a lost stream, it reads on after its last commit, so it misses no commit that the store still holds. [The guide](../guide/loupe.md#the-live-tail) gives the screen, its filters and its bounds, and `crates/zoe-loupe/CLAUDE.md` the invariants. The tail shows no lock wait, no conflict and no size, because the feed carries none.

A GET or a HEAD request should write nothing. The writes-on-GET report (F32) shows what such requests wrote: `zoe.plone` marks their transactions with `zoe.request_method`, and the report counts the records of the marked transactions, by class. It covers the commits of a server in the metric `zoe_writes_on_get_total`, and in [Loupe](../guide/loupe.md#writes-on-get) the live tail, or a range of tids of a store folder or a server. Its limits:

- It sees only a marked transaction.
- A deletion, a record whose class does not decode and a write of a namespace count nothing.
- A transaction whose extension does not read counts as not marked, and Loupe gives their number. A server cannot give each extension that a folder reads, so its report can count less than the report of the folder.
- A method that is bytes counts in the live tail only.

### Application invariants

Raw edits bypass Plone: the catalog, `ObjectModifiedEvent` handlers, workflow, `modified` dates, the UUID index. Loupe is a scalpel, not a content editor, and the design says so in four ways:

1. Writes need an explicit expert mode per session. It is a switch of the window, off at each open of a folder and each connect. A read-only connection and a classic ZEO server have no switch. While it is off, each write call of `zoe-loupe` fails, `Editor::write` included, and the window shows no editor. A commit also needs a description that is not empty: `Editor::write` checks it too.
2. Objects that are catalogued carry a badge, and the commit dialog lists which indexes will be stale. The dry run takes the path that the window used to reach the object. It looks for a `portal_catalog` in each object on the path above the object, the deepest first, whose `_catalog.uids` holds the path of the object. The badge names that catalog and its indexes. Without the reindex queue of guard 3, the dialog lists the oids to reindex by hand. An object that the window reached without a path gets no badge, and the dialog says so.
3. An optional Plone integration in `zoe.plone` provides a reindex queue: the backend `reindex` (`zoe.plone:reindex.zcml`, or `reindex` in `ZOE_PLONE_BACKENDS`, with `install()`, `uninstall()` and `installed()`). The queue is the durable namespace `zoe.plone.reindex` of the store, not a persistent object, and a thread drains it, not a request. The backend writes the marker of the queue in it: the key `marker`, whose value is the JSON object `{"sites": [...]}` with the path of each site. While the store holds the marker, each commit, undo and commit of a plan of the editor stages one key for each object that it writes, in its own transaction, so the key commits or aborts with the edit: the 8 bytes of the oid, with the time of the commit in microseconds since the Unix epoch, 8 bytes, as the value. Loupe reads the marker before the commit, with `kv_get` of the extension `kv` on a server that accepted it, and stages no key on a server that did not. The commit dialog and the plan dialog say whether the store holds the marker, with its sites; the commit dialog of an object that no catalog indexes says that Plone reindexes only an object that the catalog of a site indexes at its path. A read of the marker that fails does not fail the dry run: the dialog gives the error, and the commit reads the marker again. In each instance with the backend, the thread `zoe.plone.reindex` starts when the root database opens. It takes each database of the root database whose storage has KV namespaces and takes writes. At its start and every 60 seconds, it finds the sites (the local sites with a `portal_catalog` of their own, at the top of the Zope root, at or just below each mount point, and at the place of each registered catalog, ADR 0059, section 1) and writes the marker of each store whose marker does not hold them; a store with no site gets no marker. When the object of a key is in no site that the thread knows, it finds the sites again at once, at most once a pass, and tries the key again, so the objects of a new site are reindexed. An error of the store can hide a site from the search: a record that does not load, of an object at the top of the Zope root, of a registered catalog or of a container on the path to its site, or a mount point whose database gives no object. The search skips it and finds the other sites, for each backend that uses it, and the logger `zoe.plone.sites` names it once at WARNING. While an error of the store can hide a site, the thread does not decide that an object is in no site: the key is a failure, and the marker keeps the paths that it held. The thread still reindexes the objects of the sites that load. A registered catalog without a record is gone and hides nothing, unless the thread or the marker knows the path of its site. Every 2 seconds it reads at most 1,000 keys of each queue, and it opens a connection only when a key waits; it then waits, at most 10 s, until the storage saw the generation of the namespace. For each key it opens a transaction of its own on the thread, with the note `zoe.plone: reindex queue` and the system user, loads the object by its oid, and finds its site: the site whose catalog gives, for the UID of the object (`_plone.uuid`), a path whose traversal gives that object and that is the physical path of the object. So a traversal that finds the object by acquisition, at a path that the object left, does not count. When the traversal does not give the object, the containers on the path tell if it is gone, with `hasObject`, as for the indexer of queued indexing (ADR 0047). An error of the store in the catalog of a site or on the path is a failure of the key when no other site holds the object. It marks the object read-current and joins the connection of the object to the transaction, so the commit checks the mark also when the object is in another database than its catalog. It sends `ObjectModifiedEvent` when `ZOE_PLONE_REINDEX_EVENT=1` (`0` or nothing sends none; another value fails `install()` with `ValueError`): the subscribers of the event run as for a save, so in Plone `reindexOnModify` of plone.dexterity reindexes every index and sets the modification date, and a retry after a conflict sends the event again. Then it calls `reindexObject` with every index of the catalog, so this call does not change the modification date, deletes the key, and commits. A key whose object is gone, is not at its path in the catalog, or is no content of a site, goes with a WARNING event: a new object, which has no UID yet, a copy, whose UID gives the path of its original, a moved or deleted object, and an object that is no content, such as a bucket of a BTree, are not reindexed. The key of an object without a UID goes also while an error of the store hides a site: no catalog can hold it. A conflict leaves its key for the next pass; so does a later edit of the object, through the read-current mark. Another failure leaves its key too, and the thread skips that key for a pause that doubles at each failure, from 4 s up to 300 s, so the keys after it do not wait; it logs the traceback of the first failure, then the count. The pauses live in the memory of the thread. Two instances that take one key reindex the object twice at worst. `uninstall()` stops the thread of the process, then removes the marker from the stores of the root database (the database of the last `IDatabaseOpenedWithRoot`, else `Zope2.DB`), also in a process where the backend is not installed; the keys that wait stay. An instance with the backend writes the marker again at its next search of the sites. So to turn the queue off, the operator takes the backend out of the configuration of every instance, restarts them, then calls `uninstall()` once, in a script that an instance runs. With the backend, a Loupe edit is reindexed within seconds; without it, Loupe stages no key, lists the touched oids, and the operator reindexes by hand, and nothing of Plone changes.
4. Every commit is preceded by a dry run that shows the pickle diff and the list of transactions it would conflict with if any client has them in flight. The dry run shows the diff of the decoded states, as time travel compares them, the count of the record bytes that change, the size of the new record and of a new blob file, and whether another transaction changed the object since the pane read it. On a server connected with its admin address, the dry run also lists the voted transactions of other clients that hold a lock on the object, as `GET /admin/locks` gives them, with the client, the connection, the mode and the age of each lock: the commit waits for them. A transaction that did not vote yet holds no lock, so it is not in the list. A folder holds the store lock, so no other client writes it, and its dry run gives no list; neither does a server without its admin address. A read of the lock table that fails, or that gets no reply within 5 seconds, gives no list and its error, which the commit dialog shows; the dry run does not fail for it. A reply that the server cut at 10,000 locks is a read that fails, and its error gives the number of the locks. The dry run of a plan (a create, a delete, a move or a copy) and the preview of an undo read the lock table in the same way, once for the set of the objects that the commit stores or deletes and, for a plan, the objects that it marks read-current, and their dialogs show the list or the error. The list holds each lock on an object that the commit writes, and only an `exclusive` lock on an object that a plan only marks: the vote takes a shared lock there, which waits only for an exclusive lock.

### Converters, `zoe convert` and a Loupe screen

ZOE replaces `Data.fs`, so it converts in both directions, in Rust without Python (F14): nobody is locked in. [The reference](../reference/cli.md#zoe-convert) gives the options and the report, the [guide](../guide/convert.md) the steps, `crates/zoe-convert/CLAUDE.md` the invariants.

| Direction | Copies | Leaves out |
| --- | --- | --- |
| `Data.fs` → ZOE | each transaction with its tid, metadata, oids and pickles unchanged, and the blob files | the transactions that ZODB skips too; the blobs, as a problem of the report, without `--data-fs-blob-dir` |
| ZOE → `Data.fs` | the same | what a `Data.fs` cannot hold: the KV namespaces, the sequences, the text deltas, the vectors, the derivations, the outbox, the marks, the kept revisions and the retention windows |
| RelStorage → ZOE, not built | PostgreSQL through `sqlx`, with and without history, blobs from the blob directory or `blob_chunk` | |
| ZOE → ZOE, not built | the iterator into another backend, Tier 1 to Tier 3 | |

- **The proof.** The command compares the target with the source: the metadata and the pickles of every transaction, the size of each blob, and the bytes of one blob in 16. A difference fails the command. A new `Data.fs` takes its name only after this check, so a failure keeps the old file.
- **The resume.** A run goes on after the last tid of its target. From a `Data.fs`, the store syncs once for each batch, so a crash loses the open batch at most (see "Tids").
- **The last pack.** The target refuses each undo that the source refuses as packed (F11). A run changes no transaction of an existing `Data.fs`, so the way back needs a new file after a pack of the store.
- **The guard.** `--to-data-fs` refuses a store with data of `zoe.plone`, before it writes anything: a registry that moved into a namespace, because the registry of the copy raises `Unsupported` on each request (ADR 0043, part B), and a current record of a class of `zoe.plone`, because a client without `zoedb` loads it as a broken object (ADR 0046, section 9). The message gives the way back of each. `--force` converts anyway, with a warning.

`zodbconvert` works too, without the proof and the guard. Loupe has no converter screen yet.

### `zoe verify`

`zoe verify` (F25) checks a store without Python. It takes the lock of the store and opens it read-only: it changes no byte of a store that was closed cleanly, and first repairs one that a writer left open (ADR 0028). A damaged write-ahead log is a finding, and the check then reads the tables alone (ADR 0056). [The reference](../reference/cli.md#zoe-verify) gives the report, the [guide](../guide/verify-repair.md) what to do with a finding. The check reads:

- each row that has a checksum, in every table, deletions included, and each blob file, against the size and the hash of its blob record;
- the class and the persistent references of each current record: a reference to an object without a current record dangles;
- the object count of the store (ADR 0033);
- with `--classes`, the classes that the application does not provide.

A record that does not decode is a finding, not a crash. A blob record without its record is not checked. `zoe mcp` and Loupe run the same check.

### `zoe rename-class`

`zoe rename-class` (F25) renames classes from a map of old and new names, as zodbupdate does, without Python. It opens the store for writes, so no process may hold it. [The reference](../reference/cli.md#zoe-rename-class) gives the map and the report.

- It changes the current records only: the class of the record, a class in its state, and the class hint of a persistent reference. Every other byte stays.
- It stores each changed record as a new revision, with its blob. So the old revisions keep the old names, and an undo takes the rename back.
- It cannot change a name inside an opaque node, such as the arguments of a `__reduce__`, a class written as a pair of strings, or a record that holds an old name and does not decode. The report lists these records, and the command exits with 1 after it renamed the others.
- A second run with the same map changes nothing.

### `zoe export`

`zoe export --parquet` (F25) writes the current records of one class as one Parquet file, for DuckDB or another reader, without Python. [The reference](../reference/cli.md#zoe-export) gives the options and the types of the columns.

- The file holds one row for each object of the class: its oid, its serial and the attributes that the operator names, and nothing else. `--as-of` gives the objects as of an earlier tid, back to the last pack.
- A column whose values have one kind gets the type of that kind, and each other column holds the JSON of Loupe, so the export never turns a value into another one.
- A record that does not decode is no row: the command counts it, and exits with 1 after it wrote the file.
- The command holds the lock of the store and refuses a damaged write-ahead log, so an export misses no commit.
- The wheel has no Parquet writer: only the `zoe` binary and Loupe export.

### `zoe backup` and `zoe restore`: dumps (N15)

`zoe backup --path STORE --to DIR` (`ZOE_PATH`, `ZOE_TO`) opens the store as `zoe verify` does and writes one dump file into the backup directory `DIR`: the full dump the first time, then a dump of the transactions after the last tid of the dumps, read through the iterator. A dump holds the pack watermark of the store (the entry `W`, the first one of the file, 0 for a store that was never packed), each transaction with its tid, user, description, extension and records, deletions included, each blob with its size and BLAKE3 hash, the end of each sequence, every row of the durable KV namespaces at its last tid (ADR 0043), and every mark and every kept revision at its last tid (ADR 0066, section 10): the entries `M` (a mark: the oid, the tid, the owner and the tid of the commit that set it), `P` (a kept revision: the oid, the tid, the pack tid and the pickle) and `Q` (a kept revision with its blob: the same, then the size, the BLAKE3 hash and the bytes of the blob), each kind in key order, before the transactions; the ephemeral namespaces stay out. After the records of each transaction come its text deltas, in the key order of `text_deltas`: the entries `X` (a text delta: the oid of the catalog, the index id, the language, the text and the rid), `Y` (an unindex: the oid, the index id and the rid) and `C` (a clear delta: the oid and the index id); the rid is a signed 32-bit big-endian int, the transaction entry counts its records only, and a transaction of deltas only has a transaction entry with no record. After the deltas of each transaction come the vectors of its text deltas, as the store holds them when the backup reads the transaction, in the key order of `vectors`: the entry `V` (the oid of the catalog, the index id, the rid, the model id, the number of the passage and the payload of the row, byte for byte), one for each row; the backup reads the rows of each delta in one snapshot (ADR 0071, section 10). A vector that a put writes after the dump of its transaction is in no dump, so the operator takes a new full dump in a new directory after each pass of the follower that follows a change of the policy or of a model. It ends with the BLAKE3 hash of its bytes. ADR 0030 gives its layout, ADR 0060, section 6, its version 3, the amendment of ADR 0066 its version 4, the amendment of ADR 0071 its version 5, and the amendment of the pack watermark its version 6. The backup refuses a backup directory that holds a dump of version 2, 3, 4 or 5, and asks for a new full dump in a new directory. The backup writes the file under a temporary name, syncs it and renames it, so it never changes a dump, and takes a `flock` on `DIR`. With nothing new, it writes nothing and exits with 0. It refuses, and writes nothing, when the store does not continue the dumps: when their last tid is not a tid of the store, when the store was packed after that tid, and, also with nothing new, when the pack watermark of the store is before the one of the full dump: a revert gave back what the pack removed, and the dumps do not hold it; a chain that started before that pack holds it and goes on, and the revert of a pack that removed nothing refuses too (ADR 0030, the amendment of ZOE-424). The report of `zoe pack --revert` says that a chain that started after the pack needs a new directory. The message names `DIR` and asks for a new full dump in a new directory, because one directory holds one chain. A fork folder fails with `Fork` and exit code 1 before the call creates or reads anything in `DIR`: a dump of the overlay alone does not restore, and `zoe convert --to-data-fs` keeps a fork whole (see "Forks"). An encrypted store needs its key (`--encryption-key-file`, `--encryption-key-command` or their variables), as in the other tools: without it, the backup fails with 1 and writes nothing. Its dumps are sealed dumps (ADR 0065, section 11, and the amendment of ADR 0030): the plain magic `ZOESDMP` `0x01`, `after`, `last` and a dump key of 32 random bytes that the wrapping key of the store wraps, then the plain dump in chunks of 64 KiB sealed with AES-256-GCM under the dump key, then a BLAKE3 trailer of the stored bytes. The plain dump never reaches a file in plain bytes, the temporary file included. An encrypted store holds no vector, so a sealed dump holds no entry `V`, and its form stays `ZOESDMP` `0x01` around a plain dump of version 6. One directory holds one kind of dump and one key id: plain dumps and an encrypted store, sealed dumps and a plain store, and a last dump under another key id than the key of the store fail the backup, also with nothing new. It writes nothing, and the message asks for a new full dump in a new directory; for a key, it names both key ids, so a `zoe rekey` starts a new chain.

`zoe restore --from DIR --path STORE` (`ZOE_FROM`) refuses a target that holds a store or other files, or a mount point, checks the hash of every dump of the chain before it writes anything, and rebuilds the store in the work directory `STORE.restore`: each transaction under its own tid, with a sync, each blob after a check of its hash, each sequence raised to its end in the dumps, and the durable rows of the last dump in one backend write. It writes the marks and the kept revisions of the last dump with `Store::restore_marks`, in backend writes of at most 1,024 rows, 64 kept blobs or 64 MiB of pickles, each kept blob in its place first; a kept revision whose record an earlier dump of the chain holds is that record, and stays out. Each delta of a transaction goes into its restore transaction with `Txn::restore_text` and `Txn::restore_clear`, in the order of the dump, so it gets its tid. The restore transaction commits at the first vector of its transaction; then the rows of each delta and model go back in one put, byte for byte, with `Store::vector_restore`, and `Store::sync` at the end of the build makes them durable before the rename; an error of that sync fails the restore. A restore into an encrypted store leaves the vectors out, and its report counts them (`left out`). A restored store has no consumer of the follower of the vectors. After the last transaction, it raises the pack watermark of the new store with `Store::restore_pack_watermark` to the watermark of the last dump, or to the one of the full dump when that is higher: a revert of a pack lowers the watermark of the store, but gives no history back to the chain. So the new store refuses each undo that the store refused as packed, and each undo that needs history that the dumps lack (F11). A restore reads only the dumps of version 6, and refuses a dump of any other version; a dump of version 2, 3, 4 or 5 gets a message that asks for a new full dump in a new directory. The text indexes are not in a dump: the open after a restore builds them. Then it renames the work directory to `STORE`, and reports the last tid and its UTC time. A damaged dump, or a missing dump in the middle of the chain, fails the restore with 1 and leaves nothing at the target; a missing newest dump is not seen, as with repozo. A restore to an earlier point restores from a copy of a prefix of the chain. The dumps are not compressed, and they keep the history that a later pack removes. With a key (`--encryption-key-file`, `--encryption-key-command` or their variables), the restore makes a store encrypted under that key, from sealed or plain dumps, and without one a plain store. Sealed dumps without a key fail with 1 before the restore reads a dump, and with another key after the check of the hashes, with a message that names both key ids; neither makes a store. The check of the hashes reads the trailer of a sealed dump without the key. A new key, the key of the new store, comes from `--new-key-file`, `--new-key-command` or the variables `ZOE_NEW_ENCRYPTION_KEY_FILE`, `ZOE_NEW_ENCRYPTION_KEY_COMMAND` and `ZOE_NEW_ENCRYPTION_KEY`, as for `zoe rekey`; both options together are a usage error (ADR 0065, the amendment of a restore under a new key). With a new key, the key of the options above is the key of the dumps: it opens the sealed dumps and nothing else, and the new key alone wraps the new data key, so no row of the new store is under the key of the dumps. This is the way to a new data key after a leak of a wrapping key. Sealed dumps with a new key and no key of the dumps fail as without a new key; plain dumps with a new key alone give a store encrypted under it; plain dumps with a key of the dumps and a new key fail with 1, with a message that says that the dumps are plain. Each refusal comes before the restore writes anything. A new key equal to the key of the dumps gives the store of a restore without a new key.

`zoe verify --path STORE --backup DIR` (`ZOE_BACKUP`) restores the dumps into a throwaway copy in `--scratch SCRATCH` (`ZOE_SCRATCH`, else `TMPDIR`), then opens the store read-only, compares the copy with it up to the last tid of the dumps, and removes the copy, also when the check fails; a copy that a killed check left goes at the next check, and the copy of a check whose process runs stays. Each transaction, record and blob record must be the same, but a record or a transaction that a pack removed at or before the pack watermark is no difference, a kept revision included, and a pack watermark after the last tid of the dumps is one. A record, a transaction or a delta of the store at or before the last tid of the first dump that the dumps lack is no difference either: `zoe pack --revert` gives back rows that a chain started after the pack never held (ADR 0066, section 10). The check counts the current records of the store among them, also when a later pack raised the watermark again: the report gives the count on a line of its own, which says that the chain is incomplete, and the exit code does not change. A pack watermark of the store below the one of the first dump is a difference when the store holds no more transactions, records and deltas up to the last tid of that dump than the dumps: then no revert lowered it, and the store accepts an undo that needs what the pack removed. The current record of each oid at the last tid of the dumps must be the same, but a current record of the store at or before the last tid of the first dump is no difference when the copy has no record of its oid at its tid, and each sequence of the store must end at or above its end in the dumps. When the store has no commit after the last tid of the dumps, each durable row must be the same; a difference names the namespace and the xxh3-64 hash of the key. Each delta of the dumps must be the same in the store, but a delta that a pack removed at or before the pack watermark is no difference; the store must have no other delta. The live text of each key at the last tid of the dumps must be the same, unless the store lacks it, the newest delta of the key is at or before the watermark, and the store has no current record of the catalog at that tid, which a pack with garbage collection of a catalog that no reader reaches leaves. A difference of a delta names the catalog, the index, the rid and the tid, never the text. Each row of the vectors of a text delta of the dumps must be in the store byte for byte, for each model, unless a pack removed the delta, or the store holds other passages or another encoding for the delta and the model, which the follower writes when it embeds the text again (ADR 0071, section 6); a row or a model of the store that the dumps lack is no difference, and a model of the dumps whose rows the store lacks is one. A difference of the vectors names the delta and the model, never a text or a component. The copy of a check with a key is encrypted and holds no vector, so it compares none. A difference or a damaged dump exits with 1. Sealed dumps need the key of the store, and the copy is then encrypted under it. With `--format json`, the report has the keys `dumps`, `last_tid`, `transactions`, `records`, `blobs`, `sequences`, `durable_rows`, `deltas`, `marks`, `kept`, `vectors`, `vectors_left_out`, `differences` and `missing`, the count of the current records that the dumps lack after a revert. The library is `zoe_convert::backup`, `restore`, `restore_with`, `restore_with_keys` (the key of the dumps and the key of the new store apart), `verify_backup` and `verify_backup_with`, `zoe_core::crypt::SealedDumpWriter` and `SealedDumpReader`, and `Store::delta_vectors` and `Store::vector_restore`.

### Operations tools in Loupe

The operations screen has one panel for each tool. A panel calls the library of its tool, or the server, and shows the report unchanged. The guide describes the panels of [a folder](../guide/loupe.md#the-operations-screen) and of [a server](../guide/loupe.md#the-operations-screen-of-a-server).

| Panel | What it runs |
| --- | --- |
| Integrity, Scrub | `zoe verify`, `zoe scrub`, with a jump from a finding to its object |
| Pack | `zoe pack`: the dry run as a treemap, the pack, the retention windows and the revert |
| Backup | `zoe backup`, the list of the dumps, `zoe verify --backup` |
| Fork, Rename classes, Export | `zoe fork`, whose fork the window then opens; `zoe rename-class`, after its dry run; `zoe export --parquet` |
| Clients, Locks (server) | `GET /admin/clients`, `GET /admin/locks` |
| Maintenance (server) | the mode, the size, the quota and the last scrub, from `/readyz` and `/metrics`; the drain and the resume |
| Pack (server) | the ZEO call `pack`, as `zeopack -d` |

- A panel that reads changes no byte of the store. The pack, the revert, a new dump, the rename, the drain and the resume need expert mode and the word of the panel, typed in a dialog. Loupe checks both before it writes or sends anything.
- On a folder, a pack runs at the tid of its dry run. A stop ends it after a batch, and a later pack at that tid removes the rest. A revert gives back only the window of the last pack.
- A panel writes no file and no folder in the folder of the store or in its blob directory: the export, the save of a report and the fork refuse such a path.
- A fork takes a shared lock of its base, so the window closes the folder first. It opens the folder again when the fork fails.
- On a server, the panels that read need the admin address. Loupe itself refuses the writes on a read-only connection, because the server takes a pack from a client that chose to register read-only.
- A drain closes the connection of Loupe too. After a resume, the window connects again, with expert mode off.

Not built: a point-in-time restore into a fork and the replication lag of Tier 2. The guide lists [the other gaps](../guide/known-issues.md#not-built-yet).

### Stack

Tauri 2; the Rust side links `zoe-core`, `zoe-client`, `zoe-pickle` and `zoe-convert`, exposed to the window as IPC commands; frontend React and TypeScript with Vite, since that is what the Plone frontend world already writes; d3 for the treemap and timelines, a virtualised tree for the browser; UI strings in a translation catalog from the first release. Packages for Linux first, macOS in a later phase, with Tauri's updater and code signing.

### Security of Loupe

Loupe carries production credentials, so the server distinguishes read-only from read-write client certificates and Loupe shows which it holds; read-only mode hides the editor and operations. On a read-only connection the operations screen of a server shows its reads only, and the pack, the drain and the resume refuse it before they send anything. The connect dialog takes the paths of the PEM files of the certificate, its key and the CA certificates, never their content; Loupe reads the files only to connect. It keeps the settings of the last connect that succeeded, the address, the storage name and these paths, with Tauri's store plugin, in a JSON file of its data directory (`loupe.json`), so the dialog starts with them. No key material and no password goes into that file, a config file, a log line or the state of the window. An encrypted key needs a password, which `zoe-client` does not take yet, so Loupe holds no password.

### Testing of Loupe

Pickle round-trip property tests over the corpus; CRUD invariants against a Plone 6 site (edit in Loupe, assert Plone shows the change after invalidation and the `zoe.plone` reindex: `zoe/plone/tests/test_reindex.py`, which `just plone zoe backends -t test_reindex` runs, edits the title of a Document through `zoe serve` with the test binary `loupe_edit` and finds the new title with a catalog search within 10 s, in a request that writes nothing; `tests/test_zoe_plone_reindex.py` drains the queue on a `zoe.Storage` with fake content objects, and `crates/zoe-loupe/tests/editor.rs` checks the keys that a commit stages, with the marker and without it); the Plone-aware container writes read back by Python (`BTrees.check.check` of `_tree` and `_mt_index`, each id found or absent, `_count()` and the meta types), after bucket splits and removals that empty buckets, also in a BTree of depth 2, and the refusals in a folder that keeps an order of `plone.folder`; reverse-index correctness against a brute-force scan; converter equivalence (`Data.fs` → ZOE → `Data.fs` byte-identical pickles and tids); end-to-end Tauri tests with `tauri-driver`.

## Performance and testing harness

Speed and durability are the product, so the harness is part of the first milestone. The [test plan](testing.md) says for each kind of test, A to G, what it proves, which recipe runs it and when, and it names the tests that are not built. It also holds the [acceptance thresholds](testing.md#acceptance-thresholds), which are gates. `bench/README.md` describes the benchmarks, their published results and the dashboard.

## Risks and open questions

The largest risks are not in Rust; they are in matching ZEO's exact semantics and in the Plone-side hook for early locks.

### Risks

CI runs a test "each PR"; a person starts one "on demand" ([test plan](testing.md)). A single owner and a leak of production data are [process risks](working-methods.md#process-risks-and-open-questions).

| Risk | Impact | Mitigation |
| --- | --- | --- |
| ZOE differs from ZEO after a long disconnect, a gap in the invalidations or with shared blobs | a cluster sees stale objects | the tests of ZOE each PR; the suites of ZEO against `zoe serve` on demand; a long invalidation queue |
| The write amplification of redb limits the commits | N4 fails on updates | the write-ahead log takes redb off the path of most commits (ADR 0056); the append-only log backend is planned |
| Early locks stall a Zope instance on a hot object | more latency than retries | off by default; `lock-timeout` ends a wait |
| `zoe.zodb` patches `ZODB.Connection`, whose internals can change | an upgrade of ZODB breaks | one small module, tests each PR on the locked ZODB; the fix of the commit reads is off on an unknown release (ADR 0070); no upstream hook is proposed |
| A release of `BTrees` changes its merges | silent differences in data | differential tests each PR on the pinned `BTrees`; no run tries a newer release |
| `persistent`, `BTrees` and `zodbpickle` do not declare free-threading support | the GIL stays on in Zope | forks at fixed commits; no pull request is open upstream |
| FoundationDB limits a transaction to 5 s and 10 MB, and adds a hop | large commits fail; p99 rises | planned with Tier 3: stage locally, commit in one short write |
| A store from Python 2 breaks an assumption on pickles | a conversion fails | `zoe convert` verifies its result; a synthetic corpus each PR, no production copy |
| `zoe-pickle` does not write a construct back byte for byte | an edit changes more than the operator asked | opaque nodes are not editable; the round-trip test each PR, on the same corpus |
| An edit in Loupe bypasses Plone | a stale catalog | the four guards of "Application invariants" |
| The schema of RelStorage changes | the converter misreads a site | planned with the converter: refuse an unknown schema |
| The mirror answers differently from ZCatalog | silent wrong results | recorded answers of ZCatalog each PR; the differential suite on demand; an uncovered index or operator takes the Python path |
| The text index lags, or ranks differently from ZCTextIndex | a saved page is missing; tests of the ranking break | answers as of the snapshot; a lag metric, with no alert in place; the mode `compat` |
| A remote embedding provider gets the content of a site | exposure of personal data | no built-in address; a remote endpoint needs `embed-remote` and `https`, and the start logs it; a metric counts the bytes |
| An agent reads content that Plone hides | a bypass of permissions | the rules of "MCP server, `zoe mcp`"; the security suite of "Testing of retrieval" each PR, on both backends |
| A field-level merge joins two valid saves into an invalid object | silent inconsistency | strict by default; the entries from the schemas start in shadow mode, except the stock containers (ADR 0046); `resolution-log`, off by default, records the merges; the history keeps the revisions until a pack |
| An encryption key is lost or leaks | nobody, or anybody, reads the store and its dumps | off by default; the [guide](../guide/encryption.md#make-a-key) asks for a copy of the key; after a leak, a restore under a new key, because `zoe rekey` does not revoke the old one (ADR 0065) |

### Open questions

- [ ] Does an on-premise server or a cloud VM replace the reference machine, a developer workstation today? The benchmark numbers only mean something on one fixed box.
- [ ] Should the async Python client (`aload_before`, `aprefetch`, `acommit`) ship for collective.starlette before the end of the roadmap, or after it?

## References

Pages opened during the analysis; repository figures come from clones made at the same time.

- [PEP 779 – Criteria for supported status for free-threaded Python](https://peps.python.org/pep-0779/)
- [PEP 803 – "abi3t": Stable ABI for free-threaded builds](https://peps.python.org/pep-0803)
- [PyO3 guide: Supporting free-threaded CPython](https://pyo3.rs/latest/free-threading.html)
- [persistent on PyPI, changelog and cp314t wheels](https://pypi.org/project/persistent/)
- [zope.interface 8.x changelog](https://simple-repository.app.cern.ch/project/zope-interface) and [issue #384, VerifyingBase cache races](https://github.com/zopefoundation/zope.interface/issues/384)
- [ZODB.interfaces – Connection thread model](https://zodb-docs.readthedocs.io/en/latest/_modules/ZODB/interfaces.html)
- [zopefoundation/ZODB](https://github.com/zopefoundation/ZODB), [zopefoundation/ZEO](https://github.com/zopefoundation/ZEO), [zopefoundation/persistent](https://github.com/zopefoundation/persistent), [zopefoundation/BTrees](https://github.com/zopefoundation/BTrees), [zopefoundation/zodbpickle](https://github.com/zopefoundation/zodbpickle)
- Prior art: [jimfulton/byteserver](https://github.com/jimfulton/byteserver) and [jimfulton/filestorage2](https://github.com/jimfulton/filestorage2)
- [Byteserver project status thread, 2019](https://groups.google.com/g/zodb/c/u_QWRSRR14A)
- [Jim Fulton – The ZODB, PloneConf 2016 notes](https://2016.ploneconf.org/maurits.vanrees.org/weblog/archive/2016/10/jim-fulton-the-zodb.html)
