# ZOE — technical specification

@Antoine Duchêne

This document is the technical specification: what ZOE is and how it works. The way of working, the units of work, the sessions, the roadmap and the project organisation are in ZOE — working methods and roadmap (`working-methods.md`). The decisions and their reasons are in the ADRs (`docs/adr/`).

The sections describe the design, built or not. The section "Status" says what works today.

**Which document governs what.** This specification governs what ZOE does and why, and the requirements. It hands two subjects to other documents. The [settings reference](../reference/README.md) governs each setting, option, method and metric: its name, its values, its default and its errors. An ADR governs the design that it records. When two of these documents disagree, the code does not decide which one is right: the disagreement is a question on the card.

## Summary

ZOE (Zope Object Engine) is a ZODB storage written in Rust that Plone can use unchanged: in-process for a single Zope instance, or behind a tokio server that speaks the existing ZEO wire protocol for a cluster. It aims to be the fastest storage backend available for Plone while staying ACID, and it attacks ConflictError at the storage layer with per-object locking and native conflict resolution.

### Goals

1. **Drop-in for Plone 6.1 and later.** Only the storage section of `zope.conf` changes, no code: `<zoe>`, or a `<zeoclient>` with `msgpack` on `zoe serve` (F2).
2. **The fastest storage for Plone**: faster than `FileStorage`, ZEO and RelStorage on Postgres in `zodbshootout`, cold, warm and hot. It holds against ZEO and RelStorage, and against `FileStorage` but for the commits of 1 MB back to back with one thread, which are a tie. Commits like those of a Plone site win all 40 cells against the four ([the finding](../findings/faster-than-the-other-storages.md)). A Plone site is faster on ZOE than on the three with the backends `indexing`, `locking` and `catalog` of `zoe.plone`: 71 of 72 comparisons, and one undecided. With the storage alone, 33 are faster, 38 undecided and one is slower ([the finding](../findings/plone-against-the-other-storages.md)). The published runs compare it with ZEO only.
3. **Asynchronous where it pays**: the server answers the requests of a connection side by side, and `zoe-client` is asynchronous. ZODB objects load synchronously. The awaitables for Python are not built.
4. **ACID** (N1, N2): a commit is atomic, and durable when `tpc_finish` returns, except a deferred restore (see "Tids"). Each connection reads a snapshot. After a crash, the last durable commit is the state. With a standby in sync, both servers hold a commit with a sync before `tpc_finish` returns (ADR 0075).
5. **Fewer `ConflictError`s**: a lock for each object, optional early locks, and merges in Rust. Python resolves only the rest, never in the server.
6. **Two shapes of one store**: in the process of Zope, or behind a server. A restart changes the shape, not the files.
7. **Kubernetes in three tiers**: one replica; a leader and a standby with a failover; stateless fronts over FoundationDB or TiKV. The first two are built.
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
| Server | [`zoe serve`](../guide/server.md): the ZEO protocol and the ZOE extensions, named storages, read-only stores, TLS, unix sockets, the maintenance mode, the change feed, the replication port, [a pair of servers](../guide/server.md#a-leader-and-its-standby): a standby that confirms each commit, its promotion by a person, and a port for clients that only read on both servers; [health, metrics, logs and traces](../guide/monitoring.md) | the reload of a certificate; a fork made through the server |
| Native client | [`zoe.zeo.ClientStorage`](../guide/clients.md): the storage API of ZEO's client, a connection pool, the cache in memory or in a file, blobs, TLS, several addresses | the shared cache of a node (F38); call timeouts in `zoe-client`; the awaitables of the async interface, such as `aprefetch`; an encrypted client key (`password-function`); v1 server certificates |
| `zoe.plone` | the ids of `portal_uidgenerator`; the merge policy from the schemas; `WorkflowHistory` and `PrincipalProperties`; the opt-in [backends](../guide/plone.md#the-backends); `ZoeTextIndex`; `@search` over texts and vectors; the writes-on-GET report | a session data manager |
| Tools | the [commands of `zoe`](../reference/cli.md): conversion from and to `Data.fs`, verify, scrub, migrate, new identity, rename, export, pack, fork, rekey, backup, restore, feed, admin, index rebuilds, replay | the RelStorage and ZOE-to-ZOE converters (F14); dumps to a bucket, continuous backup with point-in-time recovery (N15) |
| MCP | "MCP server, `zoe mcp`"; "The answer cache" | a role that writes; the gateway `@mcp` |
| Loupe | on a store folder or a `zoe serve`, [the screens](../guide/loupe.md): objects, history, space, writes on GET, operations; the editor and the undo of one transaction, in expert mode; on a folder, inbound references; on a server, the live tail | lock waits, conflicts and sizes in the live tail; classes with no module in the integrity check; a point-in-time restore into a fork; a BTree insert that splits the root or an inner node, and a removal that empties the first bucket of an inner node; Plone-aware writes in a folder that keeps an order; the list of classes for a create; the create and copy of a blob; the undo of several transactions at once; the converter screen; on a server, inbound references, the dry run of a pack, the close of one client and the replication lag; a test on a real classic ZEO server |
| Catalog and retrieval | the [catalog mirror](../guide/plone.md#the-catalog-backend) and `catalog_query`, in the process and through a server; the native [text index](../guide/plone.md#the-text-index); [vectors](../guide/plone.md#the-vectors-and-search) in `builtin` or `qdrant`, and hybrid search; the catalog repair | the projection (F19); the reference index (F33); snippets, and fuzzy matching and boosts in `@search` (F18) |
| Deployment | the Tier 1 and Tier 2 manifests, and a [Helm chart](../guide/deploy-helm.md) with the same objects; the host units, the Grafana dashboard; wheels, binary and image, [built from the source](../guide/install.md) | Tier 3; a backup job in the manifests; published releases; packages of Loupe and for macOS (N11) |
| Harness | the [conformance suites, benchmarks, crash loop, simulation, fuzz targets and scenarios on a `kind` cluster](testing.md) | power loss on a device (C3); `criterion` microbenchmarks (B3); `loom` tests; a fuzz target for the pickle decoder; the regression gate |

## Naming

ZOE, the Zope Object Engine, is the project name: an anagram of ZEO, a first name, and an acronym in the ZODB/ZEO/ZRS tradition. The stem for every identifier is `zoe`, written ZOE in prose. The distribution ships as `zoedb`, because other projects hold the PyPI name `ZOE` and the crates.io name `zoe`; a PEP 541 transfer of `ZOE` is requested, and no bare `zoe` crate is published (ADR 0017).

### Conventions derived from the stem `zoe`

| Thing | Name |
| --- | --- |
| Rust crates | `zoe-core`, `zoe-server`, `zoe-client`, `zoe-py`, `zoe-catalog`, `zoe-vectors`, `zoe-mcp`, `zoe-bench`, `zoe-loupe`, `zoe-pickle`, `zoe-convert`, `zoe-wire` |
| Python | distribution `zoedb`, extras `plone` and `uri`; import `zoe` and `zoe.plone`, with the modules of the [Python API](../reference/python-api.md) |
| CLI | `zoe` with `serve`, `pack`, `backup`, `restore`, `verify`, `scrub`, `convert`, `fork`, `feed`, `rename-class`, `export`, `admin`, `mcp`, `migrate`, `new-identity`, `catalog` (`rebuild-text`, `rebuild-vectors`), `replay`, `rekey` |
| `zope.conf` | `%import zoe`, then `<zoe>`, `<zoeclient>` or `<zoe-server>` |
| URI scheme | `zoe://` |
| environment | `ZOE_*`: a twin for each key of `<zoe>` and each option of the CLI |
| protocol extensions | `sequences`, `kv`, `lock_intent`, `trace_context`, `server_writes`, `catalog_query`, `text`, `derivations`, `outbox`, `marks` |
| metrics | `zoe_*` |
| container image | `ghcr.io/adeweb-be/zoe` |
| Kubernetes label | `app.kubernetes.io/name: zoe` |
| on-disk format | `ZOE format 7`; a new name needs a step of `zoe migrate` |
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
| F18 | Native BM25 text index on tantivy: ZoeTextIndex, delta records in the transaction, stemming per site language, accent folding, phrase, prefix, fuzzy, field boosts, snippets, ZCTextIndex query translation and compatibility switch | should (phase 6) | compatibility mode identical to ZCTextIndex on the Plone test suites; p99 under 20 ms |
| F19 | Catalog as a projection: delta records for every index type, persisted delta log with snapshots, proxy index classes, one-time rebuild migration | may (phase 10) | a production site runs on the projection with zero bucket conflicts and identical results over a full release cycle |
| F20 | MCP server: ops and dev tools and prompts, read-only, on a store folder, inside `zoe serve` and against a server, with the `tail` resource; content tools with search, get\_document, list\_children, similar; stdio and streamable HTTP; principal-based security with the roles bitmap applied before ranking | should (ops, phases 2 and 7) / should (content, phase 8) | MCP conformance with the reference client; security suite: an anonymous principal never receives a restricted passage |
| F21 | Native retrieval: versioned passages, pluggable embedding providers (an endpoint by default, with no built-in address, so nothing is embedded until the operator configures one; an endpoint off the loopback needs `embed-remote`; the local ONNX provider behind the build flag `onnx`, which the default build, the release binary and the default wheel leave off), VectorIndex trait with builtin (stored in the DB) and Qdrant backends, hybrid search with reciprocal rank fusion, rebuild without Plone | should (phase 8) | builtin and qdrant agree on top-k within tolerance; hybrid beats BM25 on the labelled query set; as-of correctness under write load |
| F22 | Several named storages per server: one `zoe serve` process serves any number of stores selected by `register(storage_id)`, each with its own path, blob store, read-only flag, quotas and metric labels; Plone mount points work unchanged, in both modes | must | a Plone site with a mount point runs on one server; the ZEO multi-storage tests green; a read-only storage refuses `tpc_begin` |
| F23 | Change feed: a resumable stream of committed transactions (tid, oids, classes, user, description, extension) from any tid, on the admin port, for external indexers, cache purgers, Loupe and MCP | should (phase 7) | an external indexer driven by the feed misses no commit through the kill loop; resume from a tid replays exactly once |
| F24 | Forks: a copy-on-write overlay store (`zoe fork`), the native DemoStorage, for test layers, upgrade rehearsals and sandboxes on real data | should (phase 7) | a fork of a production copy opens without copying it and a Plone upgrade runs on it; `plone.app.testing` layers run on forks |
| F25 | Data tools in Rust: `zoe verify` (references, classes, checksums), `zoe rename-class` (zodbupdate without Python: the current records only, at most 1,000 records in a transaction, a name inside an opaque node reported and not changed), `zoe export --parquet` for chosen classes and attributes | should (verify phase 2; rename-class and export phase 7) | same findings as `zodbverify` and `zodbupdate` on the corpus; the Parquet export loads in DuckDB |
| F26 | Pack safety: dry-run report, a retention window before physical deletion, incremental pack with no pack weekend | should (dry-run phase 1; the retention window and incremental pack phase 7) | the dry-run report matches what the pack removes; a pack is reverted inside its window (`zoe pack --revert`); incremental pack keeps p99 reads inside the benchmark budget |
| F27 | Read-only and maintenance modes: `zoe serve --read-only`, read-only fallback while a standby is promoted, a maintenance mode that drains clients cleanly | must (read-only phase 2; fallback phase 5; maintenance phase 7) | ZEO read-only tests green; reads continue through a failover (built: `--read-listen`, see "The read port"); a drain completes every in-flight `tpc_finish` (built: `zoe admin drain` and `zoe admin resume`, see "Modes") |
| F28 | Native Rust client for Python: `zoe.zeo.ClientStorage` as a drop-in for `ZEO.ClientStorage`, built on `zoe-client`, with an mmap'd persistent cache of raw entries, and the extensions on by default. The native client is the default of `zoe.zeo.ClientStorage` and `<zoeclient>`; `native=False` keeps the asyncio client of ZEO inside, and so does a stock ZEO server that speaks only the pickle protocol `Z5` when `native` is not given (see "The native client (F28)"). A load that the server serves prefetches the objects that its record refers to, one level deep, at most 256 for a record of at most 16 KiB, but not the nodes of an index (`prefetch-references`, on by default; see "Prefetch-then-touch") | should (phase 3) | ZEO client tests green against it; beats `ZEO.ClientStorage` on the client benchmark (B7), cold and warm cache and commits: in every row against `zoe serve`, a higher rate and a lower client CPU per object |
| F29 | Sequences: storage.sequence(name).next() monotonic per store, allocated outside the 2PC lock path, in-process and over the protocol; zoe.plone gives `portal_uidgenerator` (the `UniqueIdGeneratorTool` of Products.CMFUid, which gives the history ids of CMFEditions), the one shared id counter that new content writes in Plone 6.1, its ids from a sequence | must (primitive phase 1; protocol and zoe.plone wiring phase 2) | 0 ConflictErrors on `portal_uidgenerator` with 50 concurrent creators of Documents, in-process and through `zoe serve`; history ids unique; ZEO conformance unchanged |
| F30 | Merge primitives as strategies of tier 2 (ADR 0046): append-only fields (`append`, with the option `state` that refuses two changes of state of one workflow from one state), CRDT sets (`union`) and registers (`lww`), with no change of the wire or the format; counters are the sequences of F29; the stored primitive append(oid, field, record), materialised on load, only if B5 shows that rewriting the history costs too much; zoe.plone behaviours for workflow\_history, comments and audit entries: `zoe.plone.history` for workflow\_history; comments need none, because they are BTrees and a `Length`, which tier 1 merges; Plone 6.1 keeps no audit log in the ZODB | should (phase 4) | 0 conflicts on workflow\_history on replay; the merged history equals, byte for byte, the history of the same transitions one after the other |
| F31 | KV namespaces: an ephemeral namespace with TTL (sessions, CSRF keys, locks: no history, no pack) and a durable flavour for plone.app.registry; zoe.plone provides the locking backend and the registry backend, and no session data manager, as Plone 6.1 has no session container (ADR 0043) | should (phase 4) | the locking suite green on the zoe.plone backend; an expired key is gone without a pack; the suites of plone.app.registry (`test_setup`, `test_controlpanel`, `test_exportimport`) green with the registry moved; two sites in one database keep their registries apart; a copy of a moved registry raises `Unsupported` until its rows come back; a control-panel save without the token of plone.protect changes no record |
| F32 | Incidental writes: a writes-on-GET report in metrics and in Loupe (live from the tail, and over a range of tids), then a context that commits side-effect writes (last login, member data, lock info) asynchronously at low priority, lost on crash by design | should (report in metrics phase 4, in Loupe phase 7; async path after the outbox) | a last-login write on a GET causes no ConflictError and no fsync on the request path |
| F33 | Mirror extensions: incremental security index (the inherited inputs of allowedRolesAndUsers, resolved through the containers of each entry: in the mirror at the version of the query, in the Python path at query time), reference index (back-references from the decode pass, for link integrity and relations), order index for ordered folders (built: the order index of "Step 2: the mirror", for a listing of one folder, and the split for several folders, where the mirror filters and the hook sorts), shadow rebuilds with atomic swap (built: the shadow rebuild of "Step 2: the mirror") | should (phase 6) | security bitmaps equal to reindexObjectSecurity on the corpus; a local-role change on a folder with 50,000 descendants writes O(1) records; a shadow rebuild serves queries throughout |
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
| N6 | Memory: server RSS bounded by configuration, independent of store size; the page cache of each store (`cache-size`) is a term of the bound, in `zoe serve` and in-process; `catalog-memory` is a term of the bound for each store with a registered catalog, and so is the text index of each catalog: the 256 MB budget of its writer and its maps in memory, and so is `vector-memory`, the bound of the vector indexes of the store; with `mcp-principal`, `mcp-answers-memory` is a term of the bound for each storage of the MCP listener | must | 100 GB store under a 2 GB limit, with no registered catalog |
| N7 | Startup: ready to serve within 2 s on a 100 GB store after a clean close (no index rebuild); after a killed writer, the first writer open repairs the file and can take longer | must | restart test |
| N8 | Free-threaded: extension declares `Py_mod_gil_not_used`; no data race under ThreadSanitizer in the core | must | `just tsan` green, on demand; the Python suite on 3.14t, on each pull request |
| N9 | Observability: Prometheus metrics, structured logs, health and readiness endpoints | must | the Tier 1 manifest of "Deployment" |
| N10 | Graceful shutdown on SIGTERM: in-flight `tpc_finish` completes, staged transactions abort, clients get a clean close | must | shutdown test under load |
| N11 | Portability: Linux x86-64 wheels for CPython 3.12, 3.13 and 3.14 plus the 3.14t free-threaded build, and a static server binary; macOS (wheels, binary, Loupe packages) in a later phase | must | the workflow `release` builds the server binary; `just release wheel` builds the wheels, and no workflow runs it yet |
| N12 | Compatibility: ZODB ≥ 6.0 and ZEO ≥ 6.0 (Plone 6.1+); existing pickles, oids and tids unchanged; `zodbpickle.binary` honoured | must | F10 round trip on a production copy |
| N13 | Integrity: a checksum on every record, every blob and every text delta, verified on read; the files of the text index are a cache outside N13 (ADR 0060); `zoe scrub` walks the store and lists every mismatch once, and `zoe serve --scrub-interval` walks each store on a schedule at low priority (see "Record framing"). One exception: after a crash, a damaged last entry of the write-ahead log reads as a torn write; the open cuts it and, when the header of the entry passes, logs its tids at ERROR and gives them through `Store::cut_at_open`; the fold on age bounds the exposed commits to those of the last 5 s (ADR 0056) | must (checksums phase 1; scheduled scrub phase 7) | bit-flip injection harness: every corruption detected on read, the frames of `text_deltas` included (`CorruptText`); scrub finds every injected fault |
| N14 | At rest: zstd per record as a setting, on by default in `zoe serve` and off in-process (ADR 0020, section 6), with a dictionary trained on the store's own records and delta chains between revisions added only where the benchmark shows they pay; optional AES-GCM encryption of records and blobs with the key from a file, the environment or a KMS (ADR 0065) | should (compression phase 1; encryption phase 7: the frames in ZOE-337, the blob files and the dumps in ZOE-338) | with `compression zstd`, a Plone store shrinks by at least 3× against `Data.fs`; conformance green on an encrypted store, except the tests that ADR 0065, D10, lists; no plaintext record or blob on disk |
| N15 | Backup: continuous shipping of the transaction log and blobs to a bucket, snapshots, `zoe restore --to-tid` for point-in-time recovery, backup verification as a scheduled job; repozo-style dumps as the fallback | must (dumps phase 2); could (continuous backup and PITR, after the roadmap) | a dump restores a store with the same content: the same tids, records, transaction metadata, blobs and sequence ends; after a pack of the source, the restore keeps more history than the source; `zoe verify --backup` checks the dumps as a scheduled job |
| N16 | Guardrails: configurable maximum record, transaction and blob sizes; per-storage quotas; long-lock and slow-transaction logging | must (limits phase 1; quotas phase 7) | an oversized store fails at `store` with a clear error; a vote that stores into a store at its quota fails with a clear error that names the storage and `quota`, and writes nothing; a lock held past the threshold is logged with its oid and client |
| N17 | Traces: OpenTelemetry spans per request, lock wait, fsync and pack step; a `trace_context` extension carries the client's traceparent so a slow Plone request and its server work share one trace | should (phase 2) | a Plone request trace shows its server spans in Jaeger or Tempo |
| N18 | Deterministic simulation: zoe-core, zoe-server and zoe-client written against clock, I/O and network traits; a simulator drives a whole cluster with seeded schedules and fault injection; every phase gate from phase 2 runs under it | should (traits phase 1; simulator phase 2) | the kill loop and the Tier 2 failover test run inside the simulator; a failing seed reproduces deterministically |
| N19 | Format room: every record carries a codec byte, a branch id and a typed-field-slot header, every blob record its BLAKE3 hash, from the first store written; the fields stay unused until their feature ships, so no format migration when it does | must (phase 1) | a store opens under every later phase's build, after the migration tool of its format: `zoe migrate` moves a store of `ZOE format 6`, `ZOE format 5`, `ZOE format 4` or `ZOE format 3` to `ZOE format 7` (ADR 0060, ADR 0067, ADR 0071, ADR 0075); conformance green on it |
| N20 | Dead clients: `zoe serve` closes a connection that sends no frame for `--idle-timeout` (300 s by default; 0 turns it off) while no call of the connection runs, a connection whose socket takes no byte of a frame that waits for that time, and a connection whose transaction stays open for longer than `--transaction-timeout` (off by default), the `transaction-timeout` of ZEO, after a vote that passed or that listed conflicts; the close aborts the transaction and releases its locks. A TCP connection whose client is on a host that died ends within 5 seconds, whatever these timeouts. A stock client sends a heartbeat every 60 s and keeps its connection, and the transaction timeout closes no connection without a voted transaction (see "Wire contract" and "End of a connection") | must (phase 2) | a client that stalls after its vote loses its locks after the timeout, also when it reads none of its replies; a voted transaction that stays open past `--transaction-timeout` loses its connection, also when its client sends heartbeats, and the next connection of the client stays open while it has no voted transaction; a client that sends only heartbeats keeps its connection and its transaction; a client that waits for the reply of a call that runs longer than the timeout keeps its connection; a client that reads its replies too slowly to free room within the timeout is closed, also when it sends heartbeats; a client that votes, then reads nothing of a download, loses its connection and its locks after the timeout, and one that takes a few bytes within each timeout gets its whole blob; a client whose packets stop loses its locks within 5 seconds, idle or with an invalidation on its way, and a live client that reads nothing for longer keeps its connection |

## Architecture overview

One Rust crate implements the storage; two thin skins expose it, in-process and over the ZEO wire. Everything above the storage seam is today's Plone, untouched.

### Layers, top to bottom

1. **Plone / Zope, unchanged.** Worker threads, one `ZODB.Connection` and pickle cache each, `persistent` and `BTrees` as they are, `transaction` as it is. Lazy loading stays synchronous.
2. **Storage seam.** In simple mode, `zoe.Storage` implements `IStorage` and friends and is wrapped by ZODB's own `MVCCAdapter`, exactly like `FileStorage`. In clustered mode, the unmodified `ZEO.ClientStorage` talks msgpack to the server.
3. **Server skin (clustered mode only).** A tokio process: one task per client connection, pipelined requests with out-of-order replies, invalidation fan-out, blob streaming, health and metrics, in a single static binary with no Python inside.
4. **Storage core (the crate).** Synchronous, no tokio and no Python inside: the transaction coordinator (2PC state machine), the per-OID lock manager, conflict detection and resolution, pack, the blob store, and the `Storage` trait that backends implement.
5. **Durable store.** A backend behind the trait: redb first (embedded, ACID, single writer, MVCC), an append-only log with in-memory index as the speed option, FoundationDB or TiKV for Tier 3. Blobs are files in one directory, beside the store or at `blob-dir`; the S3 blob store of F38 is not built.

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

Each table of a store is a *key space*, with its own keys and one kind of value.

- **Objects.** `records` holds each version of each object, a pickle under its oid and its tid. `txns` is the transaction log, and `txn_oids` the oids of each transaction (ADR 0026).
- **Beside the objects.** `blobs` holds the hash and the size of each blob file (ADR 0023), and `sequences` the end of the reserved values of each sequence (ADR 0024). `kv_ephemeral` and `kv_durable` hold the KV namespaces (F31, ADR 0043), and `kv_expiry` the ephemeral keys by expiry.
- **Texts.** `text_deltas` holds each change of an indexed text (F18, ADR 0060), and `text_txn` the changes of each transaction. `vectors` holds the embeddings (ADR 0071).
- **Work after the commit** (F34, ADR 0064). `outbox` holds the messages, `outbox_consumers` the position of each consumer, and `derivations` the values computed from records.
- **Pack** (ADR 0066). `pack_window` holds the retention window, `pack_marks` the marks, and `pack_kept` the marked revisions that a pack moved.
- **The store itself.** `meta` holds the format name, the last tid and the next oid of the tables, the pack watermark, the object count (ADR 0033), the wrapped data key (ADR 0065), the base of a fork (ADR 0063), the identity of the store, the rows of a pair of servers and the count of the stored bytes (ADR 0075).

**Why this layout.** The versions of one object are neighbours, in tid order. So `loadBefore` is one scan back from a tid, `loadSerial` is one lookup, and MVCC and `history()` need no structure of their own.

**The log.** The directory `wal/` holds the commits that the tables do not hold yet (see "The write-ahead log").

**The format name.** A change of these tables or of their bytes takes a new format name. The row of the count of the stored bytes has none: a build that does not know it reads and writes the store as before, and the next build sees that the count is old. An open takes `ZOE format 7` only: any other name fails with `Format`. [`zoe migrate`](../reference/cli.md#zoe-migrate) moves a store of format 6, 5, 4 or 3. ADR 0067, ADR 0071 and ADR 0075 declare the formats 5, 6 and 7, and the module docs of `crates/zoe-core/src/format/` give the bytes.

**The identity** (ADR 0075). Each store has an identity, 16 random bytes, and its blob directory holds the same one. The creation of a store makes it, and so does `zoe migrate` for a store of an older format. A fork, a restore, a conversion and the revert of a pack make a new one, because the store no longer has the history of the other. A copy of the files keeps it: [`zoe new-identity`](../reference/cli.md#zoe-new-identity) gives the copy its own.

**The rows of a pair of servers** (ADR 0075). `terms` holds each term with the last tid before it, `standby` the state of a standby, and `solo` the last tid that a standby confirmed. The core reads and writes them, and an open for writes of a store with the row `standby` fails with `Standby`, except with `Options::open_standby`. The row `standby` says if the store is whole: it then holds each write of each transaction up to its last tid. Only a whole store can lead. `zoe serve` writes this row on a standby (see "Standby"). The leader of a pair writes the row `solo` before it acknowledges alone (see "A leader and its standby"). A promotion writes the term and the row `solo`, and removes the row `standby`, in one write (`Store::promote_alone`). An open for writes outside the pair holds no commit back. So on a store with a term, the first commit after it writes the row `solo` first, with a sync. A store that never had a peer has no term, and pays nothing.

**The cut of an old leader** (ADR 0075, section 5). `Store::cut` works on a closed store: it removes the commits after a tid that the new leader names, with their blob files, their derivations and their vectors, and makes the store a standby. It refuses, and changes nothing, when the store acknowledged commits alone or when its tables end after that tid. One backend write removes the commits: it marks the standby as not whole, and an open drops the log of such a store. So a crash leaves the old leader with each of its commits, or a standby that ends at that tid. `Store::standing` gives what the two servers compare before that. The text index and the vector indexes check that the store holds the commit of their tid when they open (`Store::has_passed`), and build again otherwise.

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

A vector is the embedding of one passage of a text by one model. A passage is two byte offsets into a text delta, so the store keeps no second copy of the text. The follower computes the vectors after the commit (see "Retrieval, `zoe-vectors`"). Only the core has calls to put and read them, which `crates/zoe-core/src/vectors.rs` documents.

- **A vector lives with its text.** Its key starts with the key of the text delta. So a read as of a tid gives only vectors of texts live at that tid, a pack removes a delta with its vectors, and the new delta of an undo gets its own.
- **A put replaces all the vectors of one text and one model.** A reader never sees old and new passages together.
- **A put is outside the transaction**, as for a derivation: it never fails a commit. A crash can lose a put whole, and the follower makes it again. A store at its quota refuses a put.
- **No wrong value.** A damaged vector is `CorruptVector`, never an absent vector.
- **The copies.** A dump holds the vectors, and a fork reads those of its base. A `Data.fs` holds none. An encrypted store refuses a put with `Unsupported`.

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

A `HashMap<oid, LockState>` with a wait queue per oid, protected by one mutex (contention on the map is negligible against disk time; a sharded map is a later optimisation). Locks are acquired in ascending oid order, so two transactions cannot deadlock on each other; a transaction that must wait releases nothing and queues once. A vote that adopted early locks is the exception: when it must wait, it first releases those above the lowest oid that it needs, then takes them again. Shared locks (readCurrent) and exclusive locks (writes) follow the usual compatibility matrix. A lock-wait timeout (default 10 s) turns a wait into a `ConflictError`, so a stuck client cannot stall the store.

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

**How it removes.** Reads never wait, and a commit waits for one batch at most: online, a pack pauses after each (F26). The first batch writes the watermark W: nothing at or before W can be undone (F11), and only a revert lowers W. A blob file goes only after the removal of its record is durable. After a stop or crash, the store is valid, and the next pack at T or later removes the rest. The packs of a server look at their stop in the mark too: a stop there ends the pack before it removed anything (ADR 0025). A reachable record that does not decode fails the pack before any removal; a failed checksum stops it. With garbage collection, a store that has a record at or before T fails it too when it has no root object at T or later: the pack would take the older objects for garbage.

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
- **The right directory.** The file `.identity` of the directory holds the identity of the store, as 32 hexadecimal digits. A writer open refuses a directory with another identity, with `ForeignBlobDir`, and changes nothing in it. A directory without the file, such as the one of an older format, gets it after the other checks of the open (ADR 0023).
- **Errors.** A file that cannot go into its place fails only its own commit. A failed sync halts the store.
- **Reads** through the core check the size and the BLAKE3 hash, and a mismatch is `CorruptBlob` (N13). In the process, `loadBlob` gives a path, and ZODB reads that file with no check.

### Undo

Every `(oid, tid)` record stays until a pack, so the undo of a transaction T (F11) stores, for each oid of T, the state before T, or a deletion when T created the object. Several undos in one transaction undo one over the other.

**A later change.** When a later transaction changed the object, the undo is a three-way merge: the state of T is the base, the current state the committed one, and the state before T the new one. Tiers 1 and 2 merge it as the vote does, but a field of strategy `lww` that both sides changed refuses, so an undo never drops a later change silently. What no tier resolves goes to `tryToResolveConflict` in-process, as in FileStorage, and fails the undo in `zoe serve`, which runs no Python. A text delta has no merge: a later change of its text, or a later clear of its index, fails the undo (ADR 0060, section 5).

**What fails with `UndoError`:** a merge that refuses, a transaction that cleared a text index, and a creation, a deletion or a blob that a later transaction changed. For the blob, FileStorage gives the earlier one back. Nothing is undoable at or before the last pack: the undo, its vote and its finish check it.

**The locks.** The undo takes no lock: the vote locks its oids and checks their serials as for `store`, and its texts with `TextConflict`. A blob undo links the earlier file, or copies it where the filesystem cannot link. `crates/zoe-core/src/undo/mod.rs` gives the rules.

**The undo log.** `undoLog` and `undoInfo` give the transactions after the last pack, newest first, with the [keys of FileStorage](../reference/python-api.md#zoestorage). `size` is the length of the record that FileStorage writes for the same transaction. It costs a read of each record of the transaction.

### Record framing: checksums, compression, encryption

Each value outside `meta` and the indexes is a *frame*: a header of 32 bytes, then the data. The log and the intent files of the blobs hold frames too.

**The checksum (N13)** covers the header, the data, the key and the key space (ADR 0020). Each read verifies it. A flipped bit or a frame in the wrong place never reads as data: the read fails with the corruption error of its key space, such as `CorruptRecord`, never with a `POSKeyError` or an absent value. `crates/zoe-core/CLAUDE.md` lists these errors.

The checksum does not cover the pages of redb around the frames, and redb does not check them on a read. A flip there can hide a row, give an older one, fail the open or stop the process (ADR 0020, "Consequences").

**Compression (N14).** `zoe serve` compresses with `zstd:1` by default, because its clients share one disk. In-process, `compression` is `none` by default: a read of a large record is faster without zstd (ADR 0020, section 6). `zstd` compresses the records, text deltas, messages and derivations that it makes smaller. A store reads both forms whatever its setting.

**Encryption (N14, ADR 0065).** An encrypted store seals its frames, blob files, spill files and dumps with AES-256-GCM. This protects a copy of the files, not a running process.

- A store is encrypted from its creation: no tool encrypts or decrypts it in place. The operator [keeps the wrapping key](../guide/encryption.md#give-the-key-to-a-store) outside the store. `zoe rekey` changes it, and no frame.
- An encrypted store has no text index and no vectors, and refuses a shared blob directory and a conflict log.
- ZODB opens a blob by its path, so an encrypted `zoe.Storage` gives it [plain copies](../guide/encryption.md#blobs-in-the-process) outside the store folder.
- The keys of the tables, the frame headers and the sizes of the blob files are among [what stays plain](../guide/encryption.md#what-stays-plain).

**The scrub (N13).** `Store::scrub` checks every checksum, every blob file and the links between the tables. It lists each fault once, stops at none, writes nothing, runs beside writers and packs, and needs no key. [`zoe scrub`](../reference/cli.md#zoe-scrub) runs it on a closed store, and `zoe serve --scrub-interval` on a schedule, with [metrics](../reference/metrics.md#metrics).

### Forks

A fork is an overlay store over a base store (F24). It reads the base as of one transaction, the fork tid F, and writes in its own folder only. A new fork copies no record. A fork never merges back. It serves tests, like ZODB's `DemoStorage`, and the rehearsal of an upgrade. See ADR 0063, the [guide](../guide/forks.md) and the [command](../reference/cli.md#zoe-fork).

- **No write reaches the base**, in any mode and after any crash. A pack removes rows of the overlay only.
- **No read shows a commit of the base after F.** A read takes the overlay first, then the base. What has no history reads the base as it is now: sequences, ephemeral namespaces, and the derivations and vectors of data up to F. A durable namespace that the base wrote after F fails its reads with `Fork`.
- **The rest is its own.** Its outbox starts empty. It reads the text index of its base until its own is ready. It refuses marks.
- **Two ways to make one.** `zoe fork` forks a closed base, also at an older transaction. `zoe.Storage.fork` forks an open storage, which goes on with its commits.

**Limits.** The base of a fork opened from its folder has no writer, so a rehearsal needs a copy of a live store. A pack of the base after F loses the fork, unless that pack is reverted. The base must stay at its path. A running server makes no fork.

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

The store keeps the count of its tables in `meta`, and each write of the tables updates it in the same transaction. So an open knows the number at once, also after a crash. A store without a right count gets one from a thread that reads every row, once in its life: a store of a build that kept no count, or one that such a build wrote to. Until the thread ends, the length of the database file stands in, so a store near its quota can refuse votes. See the [guide](../guide/server.md#quotas).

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

The core opens the redb file and the segments of the write-ahead log through its `Vfs`. On a disk, the database file holds the page writes that redb makes for a commit and makes them before the sync, in the order of their offsets, each run of adjacent pages as one write; a read, a change of the length and the close make them first too. It makes a write of 64 KiB or more at once, because the merge of a long page saves less than its copies cost. redb gives a large record a page whose size is a power of two, and fills its end with zeros. On Linux, such a write leaves out the whole blocks of zeros at its end where the file has a hole, because a hole reads as zeros: a new record of 100 KB takes 104 KiB of the disk, not 128 KiB. A growth of the file stays sparse: redb grows it inside a commit, and doubles it, so zeros there would hold that commit for the time of a whole growth. The first commit into the new space syncs the allocation of its blocks, as an append of FileStorage does. On macOS, a sync is `fsync(2)`, as for FileStorage, and not `F_FULLFSYNC` (ADR 0006). On Linux, a sync is `fdatasync` for the database file and the segments of the log, and `fsync` for the other files and the directories. A segment makes each write at once and holds no copy of an entry, and each growth of it gets zeros, so an append to the space that the fold grew syncs no allocation of blocks.

### The write-ahead log (ADR 0056)

A finish appends its commit batch to a segment of `wal/` as one entry, and syncs that segment alone: **the commit is durable when this sync ends** (N1). The batch then goes into the unfolded table in memory. Every read takes that table before the tables, so it sees a prefix of the commits (N2), and a load makes one lookup. The entry holds the text deltas of a commit too (ADR 0060, section 3).

**The fold**, one thread for each writable store, writes the commits of the log into the tables in slices, each with a sync. A slice ends at a cost of 4 MiB: the bytes of its commits, and 4 KiB for the page of each object that it changes. It runs when the backlog reaches 16 MiB and no commit came for 20 ms, when the backlog reaches 128 MiB, when its oldest commit is 5 s old, and on a request, such as a pack or the close. The wait for a pause keeps the sync of a slice away from the commits of a series. The backlog is bounded by 256 MiB (N6): a finish that would pass it waits, and does not fail. A fold that fails halts the store. `Options::write_log` holds these values, and no skin exposes them.

**A direct batch** goes into the tables without an entry, and is durable with their sync: mostly large records on an empty backlog or in one commit directly after another such batch, more than half of the bound, the first write of a namespace in a fork, or deferred restores, which wait for the next durable commit. Large records go to the log after a pause that is longer than the last batch of them took: the commit is shorter there, and the fold writes the tables during the next pause.

**A crash loses no acknowledged commit**: the open replays each commit that the tables do not hold. Until the fold, `wal/` alone holds a commit, so a copy of `zoe.redb` without `wal/` loses it. A clean close folds the log, and the next open then reads 32 bytes of each segment (N7). The close starts no slice after 10 seconds: it leaves the rest in the log, and the next open replays it, with no repair of `zoe.redb`.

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

### Logs in the process

The events of the core, of the catalog mirrors and of the vectors reach the `logging` module of Python from the level INFO on, under the logger `zoe.<crate>`: `zoe.core`, `zoe.catalog` and `zoe.vectors`. A line is the message of the event, then each field as ` name=value`. The rules of the fields are those of `zoe serve`: oids, tids, counts, paths and texts of errors, never pickle bytes, a text of a document, a user, a description, a key or a token. The spans give no line.

- The first open of a store sets the subscriber of `tracing` of the process. A process that has one keeps it, and then the events do not reach `logging`. The subscriber puts each line in a queue and runs no Python, because an event can come from a thread that holds a lock of the core. The queue holds 1,000 lines. A full queue drops its oldest lines, and a WARNING of `zoe.storage` says how many.
- One daemon thread of Python for the process, `zoe-log`, gives the lines to `logging`, with no lock of ZOE held, so a handler can call the storage. The open of a store starts it when none runs, never the import. It ends when the last store of the process closed and the queue is empty. `close` does not wait for it.
- At the exit of the interpreter, a hook of `atexit` waits for the queue, for at most 5 seconds. A stop by a signal waits for it too, inside its bound of 5 seconds.
- A child of `os.fork()` starts with an empty queue and no thread, and its first open of a store starts one. It never logs a line of its parent.
- The storage logs its own lines under `zoe.storage`. After the open of a store that cut a damaged last entry of the write-ahead log, it logs the path of the store and the tids of `Store::cut_at_open` at ERROR, before the open returns (ADR 0056). The thread of the sweep steps logs an error of a step and of a close of the retention windows at WARNING with the path of the store, as `zoe serve` does, and no line for a halted store.
- The lines of the follower of the vectors and of the events of the catalog mirrors stay as they are. When the storage has a follower, the event of the vector indexes for an invalid policy gives no line, because the follower logs it.

### Errors

Core errors arrive as the exceptions of ZODB, or as those of ZOE that [the reference](../reference/python-api.md) gives. `crates/zoe-py/src/errors.rs` maps each error. The main ones: `NotFound` as `POSKeyError(oid)`; `Conflict` as `ConflictError` and `ReadConflict` as `ReadConflictError`, both with `oid` and, for a stale serial, `serials == (current, read)`; a `ConflictError` on a stored object also gets the stored pickle as `data`; a conflict that `_p_resolveConflict` does not resolve raises the `ConflictError` of `tryToResolveConflict`; `Protocol` and `LockOrder` as `StorageTransactionError`; `WrongThread` as `zoe.WrongThread`; `Halted`, `CorruptRecord`, `CorruptTxn` and `Backend` as `StorageSystemError`; `Locked`, `Closed`, `Format`, `Fork`, `TooLarge` and a call on a closed storage as `StorageError`; `Io` as `OSError`.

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

`zoe serve --path STORE --listen ADDRESS` serves one store under the storage name `1`, the default of ZEO. `--storage` and the configuration file add stores (F22, see "Named storages"). `zoe serve` is a subcommand of the one `zoe` binary, and the console script of the wheel has no server (ADR 0028).

- **One parser.** Each option has an environment twin, `ZOE_*`, and a key of the configuration file. The parser of the options reads all three, so a value has one syntax. Three options have no key: `--config`, `--storage` and `--structural-merge-class`. The file has tables for the last two.
- **Which one wins.** The command line wins over the twin, and the twin over the file. Only the sources of an encryption key have their own rule (ADR 0065, section 6).
- **A usage error changes nothing on disk.** The command checks every option, the whole file and the options that need each other before it opens or creates anything. A wrong one ends it with exit code 2.
- **Closed by default.** The server listens on the loopback only, and opens no admin port, no MCP listener, no replication port and no read port. The MCP listener takes another address only with TLS and client certificates, and the replication port gives an encrypted store only over TLS. Limit: the ZEO port, the read port, the admin port and the replication port take any address without them.

[The reference](../reference/cli.md#zoe-serve) gives each option with its twin, its default and its bounds, [The configuration file](../reference/config-file.md) the keys and the tables, and [Environment variables](../reference/environment.md) every twin.

### Process shape

The server is a single static binary with no Python inside and no Plone eggs beside it: conflict resolution runs in Rust (see "Conflict resolution dispatch") and the long tail is resolved by the client. `zoe serve` is the only entry point, and the same binary is the Tier 3 front.

### Memory and startup (N6, N7)

**The start.** After a clean close, the open reads the free-space map of redb and a fixed number of pages. It rebuilds no index, so `/readyz` gives 200 soon on a store of any size (N7). After a crash, the open replays the log, and redb rebuilds the free-space map from every page of the file, which is slow on a large store (ADR 0028).

**The memory.** Only the free-space map grows with the size of a store, by about 128 bytes for each MB of the file. The configuration and the clients bound the rest (N6):

- for each store, the page cache (`cache-size`), the held writes of the database file and the backlog of the log;
- the stacks of the threads;
- for each connection, its decoded calls, its replies and its hub queue, which has no bound in bytes;
- for each open transaction, about three times `staging-memory`;
- for each store with a registered catalog, the mirrors (`catalog-memory`), the text indexes and the vector indexes (`vector-memory`);
- for each storage of the MCP listener, with `mcp-principal`, the answer cache (`mcp-answers-memory`);
- for each stream of the replication port, at most 4 for each storage, about 1 MiB of parts and their message, or one transaction when it is larger;
- for each storage of a standby, 64 MiB of a catch-up and 16 MiB of parts that wait, or one transaction when it is larger.

The guide gives [the numbers](../guide/deploy-host.md#the-memory-of-the-server). `crates/zoe-server/tests/large_store.rs` checks N6 and N7.

### Named storages

One process serves any number of stores, as ZEO does: `zoe serve --storage main=/var/zoe/main --storage catalog=/var/zoe/catalog`, or a `[storages]` table in the configuration file, and the client's `register(storage_id, read_only)` selects one; `register` with a name that the server does not serve fails with ZEO's `ValueError`. Each store has its own path or backend, blob store, lock manager, invalidations, status, pack schedule, read-only flag, quotas, and a `storage` label on every metric and log line; commits on different stores never wait for each other. Plone mount points therefore work unchanged: one `<zeoclient>` per mount, same server. In-process mode is the same thing with one `<zoe>` stanza per mount.

### Configuration file

`--config FILE` reads the options of `zoe serve` from [a TOML file](../reference/config-file.md), and each `[storages.NAME]` table adds a store. The command checks the whole file before it opens or creates anything, so a wrong file changes nothing on disk.

### The `<zoe-server>` section

`python -m zoe.serve -C FILE` runs `zoe serve` with [this section](../reference/zope-conf.md#zoe-server) of a ZConfig file, for buildout users (ADR 0028). The command replaces itself with the `zoe` binary, so no Python stays in the server process. The settings go through a file with no name on disk, so no value goes into the arguments. The section wins over the variables. Those of the key sources stay, for the stores that name none.

### Modes

**Read-only** (F27). `--read-only` makes every store read-only, and `read-only = true` in a `[storages.NAME]` table one store. The server repairs a store that a killed writer left open (ADR 0028), and holds its lock. Each write fails with `ReadOnlyError`: a `register` to write, a vote, `new_oids`, `pack`, and the writes of the extensions. The connection stays open, so a client with `read_only_fallback` registers again read-only. Each server of a pair can serve read-only clients on [a port of its own](#the-read-port), so reads go on through a failover.

**Maintenance** (F27). A drain takes the clients off one storage, or every storage, while the process and the other storages go on. See the [guide](../guide/server.md#maintenance-mode) and the [protocol](../reference/protocol.md#the-admin-calls).

1. The storage refuses each `register`, each new transaction and each first vote with `StorageError`.
2. The drain waits for the transactions whose first vote started, until its timeout.
3. It closes each connection as a stop does (see "Stop"): a received `tpc_finish` commits and gets its reply, an open transaction aborts, and a pack stops between two batches.
4. With no connection and no lock left, it folds the log and gives its report.

A drained storage commits no transaction until a resume, and keeps its store open, so no other process opens it. The mode lives in the process: a restart serves every storage.

### Connection handling

The calls of one connection run concurrently, and each reply goes out when its call ends, so `prefetch` and pipelined loads return out of order. [The reference](../reference/protocol.md#the-limits-of-a-connection) gives the limits.

**The threads.** The core is synchronous, so a call holds a blocking thread while it runs. A connection with no call and no open transaction holds none.

- The calls that read share the read pool, `--blocking-threads` threads for all the connections. No call there waits for a client or for the lock of an object.
- The calls of a transaction run in their order on one thread, which drives the core transaction to its end. Past a bound of open transactions, one does not begin, and its vote fails with `StorageError`.
- A download, a pack and a write outside the transaction each run on a thread of their own. Past a bound, a download waits without a thread. A pack waits in the same way while another pack of a client runs on its storage, and a write while another of these writes runs there. So these writes run in the order of arrival.
- The streams of the replication port have a pool of their own, 4 threads for each storage. A stream holds one only while it reads the store, never while it waits for its reader. A standby has 4 threads for each storage: the apply, the pack, the sweep, and the close of the store.
- The read port has a read pool and downloads of its own, with the bounds of the ZEO port. So its clients take no thread of the clients that write.

So open transactions, downloads that a client does not read, and packs and writes that wait never take the threads of the loads.

A shared pool compresses the pickles in memory before the first vote takes a lock.

**The memory (N6).** Each connection has a bound on the size and the values of a frame, on the calls that run or wait, and on the replies that wait for the client. Past the last two, the server reads no more of its bytes, so TCP makes the client wait. So a slow client slows down only itself. Nothing bounds the memory of many connections together.

### Wire contract

An unmodified ZEO client works (F2): `zoe serve` speaks the msgpack protocol `M5` of ZEO 6. [The wire](../reference/protocol.md#the-wire) gives the frames, the messages and the errors, and `docs/spikes/zeo-wire.md` the shapes of the methods, with the traces for the protocol tests. An extension acts only on a connection whose client declared it in `register` (F13, see "Extension negotiation").

- **The bytes of a client close only its own connection**: an unknown method, a call before `register`, an asynchronous call that fails, a frame that is not a message or is past a limit. The close is not a reset, as with ZEO's server.
- **Silent peers keep no client out.** A connection must send `register` within 10 s, and the server closes the oldest of too many that did not.
- **A dead client loses its connection (N20)**: when it sends no frame for `--idle-timeout` while no call of it runs, or when its socket takes no byte of a waiting frame for that time. The heartbeat of a stock client is a frame. A client whose host dies loses it within 5 seconds (see "End of a connection").

### End of a connection

A connection ends when its client or a rule above closes it, when its hub queue is full, when its transaction stays open past `--transaction-timeout` after its vote, and at a drain or a stop. [The reference](../reference/protocol.md#the-end-of-a-connection) gives each case.

- **The calls** that arrived run, those of the transaction in order, as in ZEO. So a received `tpc_finish` commits whole, except after a call that closed the connection, after a reply that found no client, or past the transaction timeout.
- **The transaction** then aborts at any state, between the two votes too. Its locks, its early locks and its upload file go. A server killed during a vote commits nothing of it.
- **A host that dies** sends no close. On TCP, the server ends the connection of its client within 5 seconds, idle or busy, and the native client does the same for its server. TCP keepalive finds the loss. On Linux, keepalive does not run while bytes wait for their acknowledgement, so both sides also read `TCP_INFO`. They do not set `TCP_USER_TIMEOUT`: it also ends the connection of a live peer that reads nothing (`crates/zoe-client/src/liveness.rs`).
- **A vote that waits for a lock** fails and releases its locks, and a `tpc_finish` behind it does not commit. So a client that disconnects during its vote holds no lock, whatever `--lock-timeout`. Only at a drain or a stop (see "Stop") does it go on: the other connections abort, so it gets its lock, and a received `tpc_finish` commits.

**Known limits:**

- **A host that dies while its client reads nothing**, so that the window of the client is closed, can keep its locks for longer than 5 seconds on Linux: up to some minutes, or until the idle timeout.
- **A stock ZEO client** finds the death of the host of its server late, at the limits of its operating system. The [guide](../guide/clients.md#a-server-host-that-dies) gives the settings.
- **A client that stalls but sends heartbeats** keeps them until `--transaction-timeout` after its vote, which is off by default.
- **A client that reads too slowly** is closed, on purpose: when it sends a call before it took its replies, it must take them within the idle timeout. Heartbeats do not help: the server reads none while it waits for room.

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

### Replication port

`--replication-listen` opens a port that gives a running store as a stream (ADR 0075, section 2). `zoe backup --server` reads it. A [standby](#standby) follows the same stream. [The reference](../reference/protocol.md#the-replication-port) gives the messages and the limits.

- **Three parts, one reader of the store.** First the transactions after the last tid of the reader, in tid order. Then the state that has no history: the sequences, the namespaces, the outbox, the marks and the kept revisions. Then each new commit, after its sync.
- **The state is as of one tid**, the last tid of the transactions before it. The core folds its log, then reads the state from one snapshot of redb. It opens this snapshot only for the state, not for the transactions, because the file grows while a snapshot is open.
- **A slow reader** waits alone: the store holds no queue for it. When the log moved past a live stream, the stream reads the tables again. The store notes which rows without history the later commits wrote, in a bounded list, and the stream sends only those, or the whole state when the list is full.
- **A pack** of the storage waits for the end of a copy, in the queue of the packs. It does not wait for a live stream.
- **A reader that stops leaves nothing** on the server, on disk or in memory.
- **Whoever reaches the port reads the stores.** It takes the TLS options of the ZEO port, and an encrypted store needs TLS there. A certificate of `--tls-read-only-client-ca` is enough for a backup, because the stream changes nothing. It is not enough for a standby: a confirmation makes the leader publish a commit, so the port refuses it.

### A leader and its standby

With `--peer`, a server whose stores are no standby leads a pair (ADR 0075, sections 3 and 4). It publishes a commit only after its standby confirmed it, or after the row `solo` is durable.

- **The order of a commit.** The leader syncs the commit in its log. The stream gives it to the reader that says `standby`. The standby syncs it and sends `confirm`. The leader gives the confirmed tid to the store, then to the hub, which publishes each commit up to it: the replies, the invalidations, the feed, the mirrors and the consumers. No thread waits, and no lock is held. The hub keeps the commits that wait. The store still gives a record at the exact serial of such a commit, so the calls that name a tid check it first.
- **The store knows the confirmed tid** (`Options::await_standby`, `Store::confirm`). The last tid, the reads without an exact serial, the fold, a pack and a backup stop at it. So the tables never hold a commit that the standby lacks, unless the row `solo` is there. While the store waits, each commit goes through the log, also a large one.
- **The one exception**: a vote can return the serial of a commit that waits, because the vote checks each commit of the store. The reply of that vote comes before the confirmation, and its own commit waits after the other one.
- **A sequence** gives a value after the standby holds the end of its block.
- **In sync** means that the standby confirmed a whole state and each commit that this server published. A standby that copies or catches up is not in sync.
- **Solo.** After `--replication-timeout` without a confirmation or without a standby in sync, the leader writes the row `solo` with the last published tid, with a sync, into each store. Then it publishes the commits that wait, and waits for none. The time counts from the first commit that waits, and the end of the connection does not start it again. When the standby caught up, the leader waits for the confirmations again first, and removes the row once the standby holds each commit that a client saw. So at each point of a crash, the row is there when a client saw a commit that the standby lacks. With an election, the Lease comes before the row, and names the standby again only after the row is gone (see "The roles of a pair").
- **One state for the server.** A server leads all its storages or none, and one standby takes over all of them. So one storage without its standby puts each storage alone. The row stays a fact of each store.
- **A full log.** The commits that wait stay in the write-ahead log. At the bound of the log, a commit waits for room without the sequencer, so the server can still write the row `solo`. The timeout then ends the wait of each commit.
- **A pack** waits for the standby before it takes its place, because a standby that comes back needs a share of that place.
- **The ports.** The ports for the clients and `/readyz` open when the standby is in sync, or when the server is alone. A store with the row `solo` is alone when its server leads. While a server with a peer does not lead, it holds the addresses of these ports and listens on none.
- **A stop** closes the replication port after the clients, so the last commits get their confirmation inside `--shutdown-timeout`. A commit without one gets no reply and stays in the log.

[The guide](../guide/server.md#a-leader-and-its-standby) says what to do when a server acknowledges alone.

### Standby

A server with `--peer` and empty stores, or stores of a standby, follows the replication port of its peer (ADR 0075). It keeps a second store: a copy, then each commit. The leader waits for its confirmations. "The roles of a pair" tells how a server becomes a standby or a leader.

- **Whole or not.** The store records if it holds each write of each transaction up to its last tid. The first copy and a long catch-up go into the store in parts, and the store is not whole before their end. A shorter catch-up, of at most 64 MiB, waits in memory and goes in with one write. So a crash leaves a whole store or one that goes on, and never a store that serves.
- **One sync for what waits.** The transactions that wait go into the store as one commit batch. Then the standby confirms the last message, unless the store is not whole. It confirms a `beat` too, once a second, so an idle leader knows that its standby follows.
- **A lost connection** starts a new try after a pause, which grows from 1 to 2 seconds. So after a restart of either server, the standby is back before the default `--replication-timeout` of its leader ends. Each try resolves the name of the peer again and tries each address. The log gives a reason once, not at each try.
- **What follows.** The catalog mirrors, the text indexes and the vector indexes follow the applied transactions, as they follow the commits of a leader.
- **What does not run.** No embedding: the vectors come from the leader. The scrub runs, because it only reads.
- **The sweep.** The standby sweeps its own store once a minute, as a leader does. Its clock tells which ephemeral keys are expired. It removes a message only when the consumers of its leader passed it: the stream gives the consumers with the last published tid, and a consumer can still need each message after that tid. So it removes no message during a catch-up. It drops no consumer: the leader decides that.
- **The pack.** The stream carries no removal. The standby packs its store after its leader, at the same tid, with the same choice of garbage. It waits until the clients of its read port see that tid. The leader tells of a pack after each commit that its store held at the end of the pack, and after the first state of a connection it tells of the last one again. So the standby packs after the commits that link what the pack kept. The end of the task ends a pack at once.
- **A source.** A stopped standby is the source of a backup, a fork, a conversion or an export only when it is whole. Else the command fails and writes nothing.
- **A new copy.** A standby that misses what a pack of the leader removed starts with an empty store again. A store whose pack watermark is after the one of its leader does so too, whatever its row says. This happens only after the leader answered, only to a store with the row `standby`, and only when both stores have one identity. One rename replaces the store.
- **The refusals.** A fork, `--shared-blob-dir`, a read-only store, another identity, a term that the leader does not hold, another format name and a version of the stream that the build does not read.
- **The ports.** The standby opens the admin port, the replication port and the [read port](#the-read-port). The replication port refuses each reader, and tells the state of the store. `/healthz` gives 200 and `/readyz` gives 503, both with `standby`, so nothing sends a client that writes there.

The core holds the apply (`zoe-core`, `stream/apply.rs`), and `crates/zoe-server/src/replication/standby.rs` the connection.

### The read port

`--read-listen` opens a port of the ZEO protocol for clients that only read (ADR 0075, section 7, and its amendment). A leader, a standby and a server without a peer can have one. Each write there fails with `ReadOnlyError`, and so does a `register` to write, so a client with `read_only_fallback` registers again read-only. It moves to the server that takes writers once there is one.

- **The bound.** A client of a standby sees the commits that the leader published, and no later one. The standby holds more: a commit comes to it first. Its store hides each commit until a `beat` of the leader gave its tid (`Store::await_leader`, `Store::confirm`), and its hub publishes the commit after that. So each call has the bound that it has on a leader, and the invalidations come in the same order.
- **The queries.** The catalog mirrors, the text indexes and the vector indexes of the standby follow its hub. A query as of a tid gives the answer that the leader gives as of that tid.
- **When the port is open.** On a server that leads, from the time when its other ports open. On a standby, while its store is whole and the leader published each commit that the store shows. A catch-up, a new copy and a batch without room in the log show their commits at once, so the connections close before them. A closed port refuses each connection at the level of TCP.
- **A promotion** keeps the connections. The commits that waited are published then.
- **A client never goes back in time.** A server whose last published tid is before the cache of a client does not serve this client: the client refuses it. When the store has no transaction at the last tid of the client, a server whose store has a term answers `getInvalidations` with nil, so the client verifies its whole cache.
- **No bound of staleness.** A standby that lost its leader shows its last published commit until its leader comes back or a person promotes it.

`crates/zoe-server/src/replication/reads.rs` holds the bound, and `serve/readers.rs` the port.

### The roles of a pair

A server with `--peer` is in one of four states: it asks its peer, waits, follows or leads (ADR 0075, sections 5 and 6, and its amendments). One task moves it between them, from its start to its stop (`replication/role.rs`). Two tables of pure functions decide: `start.rs` what a server does after the answer of its peer, and `terms.rs` how a store follows a leader.

- **The question.** A server asks before it opens its stores, because an open publishes the commits of the log, also those that no standby confirmed. The replication port of its peer answers in each role with the terms, the last tid and the rows `standby` and `solo`. A `hello` of a standby counts as an answer too.
- **The first leader** starts the term 1 before its first client. A server leads without an answer only when its stores have no term: nobody can have replaced it. A server whose stores have a term waits for its peer or for a person.
- **At most one leads.** Of two servers that ask each other, at most one leads by itself. A server says at its replication port that it takes the lead before its last question to its peer, at a start and at a promotion. So of two servers that do so at the same moment, at least one goes back. Each other way to two leaders needs a person who says that a server that runs is stopped, or two copies of one store that never met.
- **A promotion** keeps the open stores of the standby, with their mirrors and their indexes. The term and the row `solo` go into each store in one write, and the ports open at once. The connections of the read port go on. The term is one above each term that the two servers know.
- **A switchover** is a promotion with the consent of the leader. The standby asks for the lead on its stream. The leader ends the work of its clients, waits for the last confirmation, writes the row `standby` into each store with a sync, and only then gives the lead away with its last tid. The standby leads only when each of its stores ends at that tid. So at no time can both stores lead. A lost answer leaves two standbys, and the next promotion takes the later one.
- **A pack and a switchover.** The new leader must not have packed less than the old one, because the old one would need a new copy. So the leader keeps the lead while one of its packs did not end, and the standby refuses while it did not end the pack of its leader. A promotion after the loss of the leader waits for no pack.
- **With an election** (`--election kubernetes`), the Lease gives the word of the person, and no person promotes a server (`replication/role/elected.rs`). `election/rules.rs` decides, as a state machine that does no I/O. The order is always the same: a server says that it takes the lead, asks its peer, writes the Lease, and only then opens its stores to lead. A server that does not get the Lease goes back within seconds. An empty server leads only when its peer says that it is empty too. A store has the row `solo` only while the Lease names no standby. To go alone, the leader writes the Lease without a standby, then the row, and then it publishes. On the way back, it waits for the confirmations, removes the row when the standby is in sync, and then names the standby. So an old leader has the row only when clients saw commits that its standby can lack. A leader with neither its standby nor the Lease publishes nothing, and closes its clients after `--replication-timeout`. It opens them again when one of the two is back. An idle leader closes them too: while it does not have the Lease, a standby that confirms no `beat` for that time counts as gone. The election reaches the Lease through one trait, so a test or the simulator gives its own.
- **A leader that was replaced** learns it from its peer: while it has no standby, it asks its peer every 2 seconds. With an election, the Lease tells it, or the peer when the leader closed its clients: it then asks also when a connection of the standby is there. A higher term makes it close its clients, without a drain, and return.
- **The return.** A store that led follows from its last tid, cuts the commits that nobody confirmed (`Store::cut`), or takes a new copy, for example because it packed more than the new leader. When it acknowledged commits alone that the new leader lacks, the server changes nothing, serves nobody and says why on its admin port and in its log.
- **What starts with the lead**: the sweep and the packs of a leader, the follower of the vectors, the feed and the MCP listener. A promotion makes the follower of the vectors look at each text again, and it embeds only the texts without a vector.

[The guide](../guide/server.md#change-the-leader) gives the steps of a switchover, of a failover and of a return.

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

- `GET /healthz` tells that every store is open. A server with a peer that waits, follows, or leads with closed ports gives 200 too, with the reason: a restart would not help it.
- `GET /readyz` tells that the server can take clients: every store is open and loaded its last tid, no store held a lock after its open, no storage drains or is drained (see "Modes"), and no stop signal came. A server with a peer is ready only while it leads, so a standby gives 503, also when it is in sync. `GET /readyz?standby=ok` also gives 200 on a standby that can take the place of its leader now: with `--election`, the Lease names it as in sync, else its stream is live. The probe of the Tier 2 manifests asks this.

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
- **A pack** stops between two steps with `StorageError`, and the next pack removes the rest. A stop during its mark ends it soon, before it removed anything (ADR 0025).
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
- **The cache**: a hit takes no lock and sends nothing (ADR 0034). Not built: one cache for the processes of a node (F38).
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

A client that loses its listener closes all its connections, and connects again in the background. It finds the death of the host of its server within 5 seconds (see "End of a connection"). An address that does not answer a connect fails after 5 seconds, and does not delay a writable server on another address. A transaction that began before the loss never commits on a later connection. The client verifies its cache as ZEO does, and refuses a server that is behind it. A call runs again only when a second run does no harm, and a step of a transaction never does. The reference gives [the calls](../reference/python-api.md#a-client-without-a-server) and [the differences from ZEO's client](../reference/python-api.md#differences-from-the-client-of-zeo).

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

In stock Plone, a save writes the catalog too, so saves of different objects conflict on shared buckets. With the opt-in backend `indexing`, a save writes each catalog operation as a key of a queue in the store, and no object of the catalog. An indexer applies it later. See ADR 0047, the [guide](../guide/plone.md#queued-indexing) and the docstrings of `zoe.plone.indexing`.

- **No operation is lost, and none applies twice.** The keys commit or abort with the save, and the transaction that applies them deletes them. It reads the newest state of each object, so the order does not change the result.
- **One indexer for each site.** Each Zope process has a thread for each of its databases. The thread that holds the lease of a site applies its queue. A commit wakes it, also one of another process.
- **The window.** Until the indexer commits, listings and searches show the site before the save. But a search with the rights of the user leaves out an entry whose object is gone, or that the user may not view any more. A page that reads the object shows the save. The next request of the user who saved waits until the commit of the indexer, at most 2 s.
- **Outside the queue.** A search in the transaction of a save does not see that save. A direct call of the catalog API still writes the catalog.
- **The failures.** A failed operation waits, and the others go on. After 5 failures it leaves the queue, until `retry_failed`. An object that does not load is a failure, and keeps its entry.
- **Without KV namespaces**, as on a stock ZEO client, a save writes the catalog.
- **The way back.** Empty the queue, then remove the backend from every instance. A copy to a `Data.fs` leaves the queue out: unless it was empty, rebuild the catalog of the copy. An undo of a save gives back no catalog write and no key: reindex its objects.

### `zoe.plone` and the registry (F31, ADR 0043)

The opt-in backend `registry` moves the records of `portal_registry` to a durable namespace, so a write writes a small object and the rows that change. Its steps are explicit: `move`, `move_back`, `copy_rows` and `reset`. See ADR 0043, part B, and the [guide](../guide/plone.md#the-registry-backend).

- **The rows** hold the pickles of each record, and a marker: the oid of the registry and its write counter.
- **The data decides**, not the option: every process with `zoedb` reads a moved registry.
- **The check.** The first read of a transaction compares the marker with the registry, so a copy without its rows raises `Unsupported`, and never reads as empty.
- **The cache** of the process holds at most 16 namespaces for each storage. Its rows can be newer than the snapshot of the registry, never older.
- **The request.** plone.registry 3 (Plone 6.2) keeps the settings that it read for the life of a request. A moved registry drops them at a rollback to a savepoint and at the end of the transaction.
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
- **The security.** The service calls `searchResults` as the stock service does. So `allowedRolesAndUsers`, and `effectiveRange` unless the user may see inactive content, filter the rows before the ranking, in every mode. The vector clause goes to the hook of `Catalog.search` in a context variable. The hook takes it once, and only for `portal_catalog`, so no other search gets it. A passage is a part of `SearchableText`, so a user who finds an item can read in it a field that a read permission hides on the item.
- **The window of queued indexing.** Until the indexer applies a save, `@search` ranks with the rights of before the save. Then it leaves out each item that the user may not view any more, as `searchResults` does. The content tools of the MCP server drop each row with a pending operation.
- **The failures.** When the vector side fails, the mode `hybrid` gives the text side alone. When the mirror does not take the plan, the modes `hybrid` and `bm25` run the stock search, without passages. The response gives the reason in `degraded`, in the mode `bm25` only with `return=passages`. The mode `vector` has no other path: it answers 503 with a fixed text, and the cause goes to the log. After a `ReadConflictError`, Zope retries the request.

## Async and free-threading

Async lives in the server and in the client's ability to overlap I/O; the persistent-object model stays synchronous because a ghost loads inside `__getattribute__`, where nothing can await. Free-threading is what makes one Zope process commit in parallel.

### What is asynchronous

| Layer | Today | In this design |
| --- | --- | --- |
| ZEO client | asyncio loop on a helper thread, synchronous facade to ZODB | unchanged for `ZEO.ClientStorage` and for `zoe.zeo.ClientStorage` with `native=False`; the native client of F28: `zoe-client` on a tokio runtime of 2 threads inside the extension, a synchronous facade whose calls wait without the GIL, and several transactions at once on a pool of connections (ADR 0036); the dispatcher and the pool take no lock that a load waits for, beyond the short pick of a connection, and a hit of the client cache runs on the calling thread and takes no lock |
| ZEO server | asyncio in Python, one loop, GIL-bound | tokio, work-stealing runtime, blocking pool for storage calls, no GIL on the request path |
| Request pipelining | message ids, concurrent calls | handled concurrently; replies out of order; `prefetch` of the native client sends one `loadBefore` for each oid, all at once |
| Storage core | — | synchronous by design; async wrappers around it, never inside |
| Object loading in Zope | synchronous on attribute access | unchanged |

### Async storage interface for new clients

The server exposes the same methods as `async fn` in a Rust client crate (`zoe-client`) and, through PyO3, as awaitables (`await storage.aload_before(oid, tid)`, `await storage.aprefetch(oids)`, `await tm.acommit()`). This is what an async web layer such as collective.starlette uses for things that are not Plone page requests: streaming, WebSocket handlers, background jobs. A Plone request itself keeps running on a worker thread with a synchronous Connection.

`zoe-client` speaks the ZEO 6 msgpack protocol as `ZEO.ClientStorage` does: it registers, declares its extensions and falls back to two arguments for a stock server, loads, runs one transaction at a time, gets the invalidations of the other clients, and sends the heartbeat of a stock client every 60 seconds. Each reply goes to its call by its message id, in any order. It resolves no conflict: a conflict that the vote lists is an error of the call. A single client does not reconnect; the pool of the native client does. It reaches the network, its tasks and the time only through a `Runtime` trait, so the simulator of N18 runs it (`crates/zoe-client/CLAUDE.md`).

### Prefetch-then-touch

Async code uses persistent objects safely in one way: `await conn.aprefetch(oids)` (not built, see "Status") warms the cache, then the code touches the objects. `prefetch` of the native client sends one `loadBefore` for each oid, all at once: the protocol has no batch load.

Plone never calls `Connection.prefetch`, so the native client (F28) prefetches by itself. After each load that the server serves, it loads in the background the objects of the same database that the record refers to and that its cache does not hold. So a walk of a folder waits about once, not once for each child.

It goes one level deep: a record that a prefetch brought starts none. It loads at most 256 objects for one record, and scans no record of more than 16 KiB.

It does not load the nodes of an index. A search in the catalog takes one child of each node that it reads, and a node of the catalog of a large site has hundreds. So a record of BTrees (a bucket, a set, a BTree or a tree set) prefetches no other record of BTrees, with one exception: a bucket or a set prefetches the next one of its chain, which a walk of the chain reads. The other objects that a record of BTrees holds stay in the prefetch, such as the children of a folder of Plone. The persistent id of a reference names its class, so the client loads nothing to know it. What a `Connection` reads does not change. [`prefetch-references`](../reference/zope-conf.md#zoeclient) turns it off. `crates/zoe-client/src/pool/references.rs` gives the rules; the workload `traverse` of B7 measures it.

### Transaction managers

Async code uses an explicit `TransactionManager` per task (`db.open(transaction_manager=tm)`), never the thread-local default.

### Free-threading in one process

- The extension declares `Py_mod_gil_not_used`; on 3.14t the GIL stays off when `zoe` loads.
- The core is `Send + Sync`. Its shared mutable state is behind mutexes sized for disk latency, or in atomics: the lock manager, group commit and the commit sequencer, the write-ahead log, the pack state, the sequence counters, the merge policy, the text reservations, the derivations, the outbox and the blob store.
- Two worker threads in `tpc_finish` at once hold their per-OID locks, join one commit batch and share one fsync, where `FileStorage` takes one storage-wide commit lock. With the GIL off, two threads can also resolve conflicts at the same time.

### Thread-safety invariants the core enforces

1. The thread that begins a transaction drives it. A call from another thread fails with `WrongThread` and changes nothing, except `tpc_finish` and `tpc_abort` (see "Thread model").
2. Locks are acquired in oid order. A request out of order is refused.
3. redb has one writer at a time. In an open store, each write of records or `meta` runs under the commit sequencer, except a slice of the fold (`crates/zoe-core/CLAUDE.md` lists the writes). Readers use snapshots and never block the writer.

Tests: `just tsan`, the simulation (N18).

### What stays on persistent and BTrees

With `zoe` loaded but `persistent`, `BTrees` and `zodbpickle` undeclared, CPython re-enables the GIL at import and the parallel-commit benefit disappears, so those packages need `Py_mod_gil_not_used` and a thread-safety audit upstream. So do [eight more C extensions](../spikes/free-threading-upstream.md) that Zope imports, such as `ExtensionClass`. On 3.14t the `persistent` fork takes the critical section of the pickle cache on each change of its LRU ring, because a sweep from another thread otherwise corrupts the ring, at about 6 ns per attribute access on 3.14t and nothing on the GIL builds. A sweep from another thread of a Connection in use stays unsupported. With the stock `persistent` on 3.14t, a multi-thread stress of ZODB's `test_race_loadopen_vs_local_invalidate` fails on every storage measured, so ZOE's tests skip it on free-threaded builds until the fork is in use. A Rust port of `persistent` and `BTrees` is a separate project; it would share the native merge code of the core.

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

The process that holds the store keeps the indexes of each registered catalog in memory, in Rust: the catalog mirror (F17). A search then loads no bucket of an index into Zope. The backend `catalog` sends it the searches. See ADR 0059, the [guide](../guide/plone.md#the-catalog-backend), and in the reference [the call](../reference/protocol.md#catalog_query), [the reasons of a fallback](../reference/python-api.md#the-reasons-of-the-python-path) and [the settings](../reference/zope-conf.md#zoe).

- **The answer** holds the rids, the order and the counts that ZCatalog gives at the snapshot of the Connection, with the changes of its transaction.
- **The fallback.** When the mirror cannot answer, the stock `Catalog.search` answers the whole query: the Python path. This costs time, and never gives a wrong answer. The main cases: an index or a sort that the mirror does not serve, a mirror that builds, an old snapshot, a stock ZEO client.
- **No commit waits or fails, and no open waits.** The mirror builds in the background after the open (N7), and applies each commit after its publication. A search waits for the commits of its snapshot, at most `catalog-wait`.
- **The shadow rebuild** (F33). When a commit replaces a tree or changes an index, the mirror builds only that part again, beside the old one, then swaps it in. Meanwhile, only the queries that read it take the Python path. After a clear of the catalog, the whole mirror builds again.
- **The order index** (F33). The mirror sorts the listing of one folder by the order of the folder. For several folders, it filters and Python sorts.
- **The rights.** Security stays in Plone: `allowedRolesAndUsers` is a `KeywordIndex`, or the `ZoeSecurityIndex` of `zoe.plone` (ADR 0061), which the mirror resolves as its Python path does. With this index (F33, the backend [`security`](../guide/plone.md#the-security-backend)), a share of a folder writes one entry. An entry whose containers do not resolve is in no restricted search.
- **The memory.** `catalog-memory`, 2 GiB for each store by default, bounds the mirrors (N6). Past it, the mirror that answered least recently goes, until the next open at the latest. A mirror takes about 1.1 GB for a stock catalog of 1,000,000 entries, and 1.5 GB with the indexes of `xlarge`.
- **A damaged catalog or index** takes the Python path until [its repair](../guide/plone.md#the-repair-of-a-damaged-catalog).
- **The mode `compare`** runs both paths for each search, returns the stock result and logs each difference.

### Native BM25 text index

ZCTextIndex knows no language, and each save writes its buckets. The native text index (F18) is tantivy: BM25, stemmers, stop words, phrases, prefixes, fuzzy matching and boosts. F18 asks for the results of ZCTextIndex in one mode (G1), better ones in the other, and a query under 20 ms at p99 (G4). See ADR 0060, the [guide](../guide/plone.md#the-text-index) and the [reference](../reference/python-api.md#the-text-index).

- **The index class.** `ZoeTextIndex` takes the place of ZCTextIndex for `SearchableText`, `Title` and `Description`. A save stages its texts as text deltas, so saves of different documents never conflict on a text index. It pilots the deltas of step 3.
- **What it needs.** The backend `catalog`, and `zoe.Storage`, the native client or a test storage over one. Elsewhere, writes and searches raise `Unsupported`.
- **Durability**: the deltas are records in the ZOE transaction, so the tantivy directory beside the store is a cache that `zoe catalog rebuild-text` recreates without Plone. N13 covers the deltas only.
- **Consistency.** No commit waits for the index. A search sees the snapshot of its transaction and its own writes.
- **When the index cannot answer**, the search fails: no Python index is left. It raises [`zoe.storage.Unavailable`](../reference/python-api.md#zoestorageunavailable), a `ReadConflictError` that Zope retries, or, for a damaged delta, `StorageSystemError`.
- **The mode `enhanced`**, the default: a word finds the words of its stem, and the title and description weigh more. It finds no CJK, Thai or Hangul text.
- **The mode `compat`** gives the rids, the order, the counts and the scores of ZCTextIndex with the lexicon of Plone 6.1.
- **An encrypted store** has no text index (ADR 0065, section 10). A text query raises `Unsupported`; in the process, `catalog_query` gives the reason `unsupported`.
- **Not built**: the snippets of F18, and fuzzy matching, boosts and snippets in `@search`.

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

`zoe-vectors` searches the texts of a catalog by meaning, and gives passages, not pointers (F20, F21). It needs no Plone. See ADR 0071, 0072 and 0073, the [guide](../guide/plone.md#the-vectors-and-search), the [vector clause](../reference/protocol.md#catalog_query) and the [options](../reference/cli.md#zoe-serve).

1. **Passages.** A passage is two byte offsets into one text delta, so it is versioned by tid. The policy of a catalog gives its size and the models. A passage can hold the text of a field that a read permission hides on the view.
2. **Embedding.** The follower of the vectors puts a vector for each passage (F34). No commit waits for it or fails with it. The default provider is an endpoint with no built-in address, so nothing is embedded before the operator gives one. A remote one needs `embed-remote`. A build with `onnx` can embed in the process (F37).
3. **The index.** One index serves one catalog, text index and model, behind the trait `VectorIndex`. A query sees the texts that are live at its tid, so no hit comes from a deleted or later text. An index too far from that tid fails the query with `lag`. The index caches the vectors of the store, within `vector-memory` (N6). After a change of the provider, searches read the store until the index loads again.

| Backend | What it is |
| --- | --- |
| `builtin` | the default, in memory: exact, or approximate for many rows |
| `qdrant` | a Qdrant collection for each index, in `zoe serve` only |
| others | not planned |

4. **Hybrid search.** The mode `vector` ranks by the best passage, `hybrid` fuses BM25 and the vectors by reciprocal rank, `bm25` ranks by the text alone.
   - The other clauses run first, in every mode and backend. A row that they refuse takes no rank and gives no passage. So the caller gives the security clause and `effectiveRange`, and checks that the principal sees the seed.
   - The scores of `bm25` and `hybrid` depend on hidden texts too, so no face gives them to a principal.
   - When the vectors do not answer, `hybrid` gives the hits of the text, and `vector` fails.
5. **Rebuild.** [`zoe catalog rebuild-vectors`](../reference/cli.md#zoe-catalog-rebuild-vectors) embeds the texts again, or makes the indexes again for a new backend.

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
| 2 | leader + standby StatefulSet ×2, two PVCs, a stream of every write, leader election through the Lease API, clients that list both servers | automatic failover in seconds, read-only clients served by the standby | more disk, the memory of a second server, a round trip in each commit |
| 3 | server Deployment ×N, FoundationDB or TiKV cluster as backend, S3 for blobs | stateless fronts, no PVC on the server, durability and failover owned by the KV cluster | an extra network hop per operation; the FDB transaction limits |

### Tier 1 manifest essentials

- `StatefulSet` with `replicas: 1`, `podManagementPolicy: OrderedReady`, a `volumeClaimTemplate` on an SSD storage class; `fsync` latency of the class decides write throughput, so benchmark the class before choosing it.
- `readinessProbe` on `/readyz`, `livenessProbe` on `/healthz`, `terminationGracePeriodSeconds` above `shutdown-timeout`.
- A `Service` on the ZEO port and a second on the admin port; a `ServiceMonitor` for Prometheus.
- `PodDisruptionBudget` with `maxUnavailable: 0`, so a node drain waits for a manual window.
- A `NetworkPolicy` that opens the ZEO port to every client, and the admin port only to Prometheus and to the pods with the label `zoe.dev/admin: "true"`.
- Backups: a `CronJob` running `zoe backup --server` into a backup directory (incremental, by tid range) against the replication port of the running server. The manifests hold no such job yet. `zoe verify --backup` opens the store and takes its lock, so it cannot run on a store that a running instance or a server holds.

### Tier 2 manifest essentials

- `StatefulSet` with `replicas: 2`, `podManagementPolicy: Parallel`, a `volumeClaimTemplate` for each pod, and an anti-affinity that keeps the pods on two nodes. The `readinessProbe` asks `/readyz?standby=ok`, so a ready pod leads or can lead now. The update strategy is `RollingUpdate`: it stops the second server only when the first one is ready.
- A configuration file for each pod in one `ConfigMap`. The files differ in `peer`.
- A headless `Service` that publishes the pods that are not ready. The clients list the names of both pods.
- A `ServiceAccount` and a `Role` with `get` and `update` on the one Lease, and `create` on Leases, which Kubernetes cannot limit to a name. The servers make the Lease: it lives as long as the volumes, not as long as the manifests.
- `PodDisruptionBudget` with `minAvailable: 1`: a drain evicts the leader only while its standby is in sync, and never the only ready server.
- A `NetworkPolicy` that opens the replication port to the two pods only.

### Tier 2 mechanics

[ADR 0075](../adr/0075-replication.md) gives the design, and "The roles of a pair" the rules. On Kubernetes, a Lease is the referee of the pair. The standby serves reads on a port of its own ("The read port"). The [finding](../findings/a-pair-of-servers.md) gives the times of a failover and the cost of a confirmed commit.

A pair of servers, a leader and a standby, each with its own store. The leader streams every write to the standby. A commit is acknowledged, and visible to the clients, only when it is durable in both stores. So a failover loses no commit that a client saw.

- **The clients** list both servers. The standby keeps its ZEO port closed until its promotion, so a client finds the new leader by itself, on Kubernetes and on a host alike. A client that also lists the read ports reads while nobody takes writers.
- **Without its standby**, the leader goes on alone, and records it first. A standby that is not in sync is never promoted by itself.
- **On Kubernetes**, a Lease decides who leads, and a standby that is in sync takes over. **On a host**, a person promotes the standby with `zoe admin promote`. The same command changes the roles for an upgrade, with no loss.
- **An old leader that comes back** knows from the term that it was replaced. It drops the commits that no client saw, and becomes the standby.
- **The same stream gives a backup of a running store** (`zoe backup --server`).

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

The editor (F16) works in expert mode only, and writes past Plone (see "Application invariants"). See the [guide](../guide/loupe.md#edit-an-object).

| Operation | What it does |
| --- | --- |
| Create | stores a new object, linked from a container or from none |
| Read | shows the decoded state, and the references in both directions |
| Update | changes a value of the state, or the file of a blob; the rest keeps its bytes |
| Revert | stores the record of an earlier tid as a new record |
| Undo | undoes one transaction, after a preview |
| Delete | unlinks the object, or also deletes it, alone or with what only it refers to; never the root, nor an object with another reference |
| Move and copy | a move changes the container, never to one below the object; a copy has a new oid and the same references |

**The commit.** Each write is one ZODB transaction of the user `loupe:<operating-system user>`, with a description. A dry run comes first, and the commit writes only what it showed. When another transaction changed an object of the plan, the commit writes nothing, and Loupe does not retry. The store merges only what the preview of an undo marks.

**Limits.** Loupe creates and copies no blob. On a server it only unlinks, and another client can move the target of a move below the object. It refuses some changes of a very large Plone folder, and of one that keeps an order.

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

Loupe writes records past Plone: the catalog, the event handlers, the workflow, the `modified` date and the UUID index do not change. It is a scalpel, not a content editor, and four guards say so (F16). The [guide](../guide/loupe.md#edit-an-object) shows the dialogs, and `crates/zoe-loupe/CLAUDE.md` holds the invariants.

1. **Expert mode**, so that nobody writes by accident. It is off at each open and each connect. While it is off, each write call of `zoe-loupe` fails, not only the window. A read-only connection and a classic ZEO server have none. A commit also needs a description, so that the history tells why.
2. **The badge `catalogued`**, because the searches show the old values after an edit. The commit dialog names the nearest catalog above the object, when it holds the path of the object, and its indexes. An object that the window reached without a path gets no badge. Without the queue of guard 3, the dialog lists the objects to reindex by hand.
3. **The reindex queue**, so that the catalog follows the edit. It is an option: the backend [`reindex`](../guide/plone.md#the-reindex-backend) of `zoe.plone`, which puts a marker in the durable namespace `zoe.plone.reindex` of the store. With the marker, each commit and each undo of Loupe also stages the oid of each object that it writes, so the oid commits or aborts with the edit. A thread of each instance, never a request, reindexes the object in the catalog of its site, then removes the oid.
   - A commit or an undo that changes the local roles or a permission of an object stages a second key, the oid and `s`. The thread then reindexes the security of the object and of the objects below it. The key is separate, so a later edit of the object does not overwrite it.
   - It reindexes an object at its path in the catalog. The oid of a new, copied, moved or deleted object, or of an object that is no content, goes with a WARNING.
   - An error loses no oid: after a conflict, a failure, or while a site does not load, the oid stays in the queue. Two instances can reindex one object twice.
4. **The dry run**, so that the operator sees the write before it happens. The window shows the diff of the decoded states, the sizes, and whether another transaction changed the object since the pane read it. With the admin address of a server, it also lists the locks that voted transactions of other clients hold on the objects: the commit waits for them. A transaction that did not vote yet is not in the list, so the vote can still fail with a conflict. A list that does not read shows its error, and the commit stays possible.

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
- **The guard.** `--to-data-fs` refuses a store with data of `zoe.plone`, before it writes anything: a registry that moved into a namespace, because the registry of the copy raises `Unsupported` on each request (ADR 0043, part B), and a current record of a class of `zoe.plone`, because a client without `zoedb` loads it as a broken object (ADR 0046, section 9). The message gives the way back of each. `--force` converts anyway, with a warning. In each direction, a conversion also refuses a path that mixes its files with those of its source, and `--force` does not change that.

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

`zoe backup` writes a store into dump files, as repozo does for a `Data.fs`, and `zoe restore` builds a new store from them. [ADR 0030](../adr/0030-dump-files.md) gives the form of a dump, the reference the options ([backup](../reference/cli.md#zoe-backup), [restore](../reference/cli.md#zoe-restore), [verify](../reference/cli.md#zoe-verify)), the [guide](../guide/backup-restore.md) the procedure.

**The chain.** The first dump of a backup directory is the full dump: every transaction that the store holds. Each later dump holds the transactions after the dump before it. One directory holds one chain, and a restore needs every dump of it. A backup never changes a dump.

**Two sources.** `--path` opens the store and takes its lock, so it does not run beside an instance or a server. `--server` reads a running server through its [replication port](#replication-port) (ADR 0075, section 9): the dump ends at the last commit that the stream gave before the state, and its state is as of that tid. Both write the same dumps, so a chain can hold dumps of both. A dump starts with its last tid and the state, which the stream gives last. So the command keeps the transactions in unlinked files of the backup directory, sealed for an encrypted store, and writes the dump after the end of the stream.

**A restore gives back:**

- each transaction under its own tid, with its user, description, extension, records, blobs and text deltas, also when a later pack removed it from the source;
- the sequences, the durable KV namespaces, the marks and the kept revisions, as the last dump holds them;
- each vector that the store held at the dump of its transaction, byte for byte;
- the pack watermark: the new store refuses each undo that the source refused as packed, or that needs history that the dumps lack (F11).

**A restore does not give back:**

- a commit after the last dump. It does not see that the newest dump is missing, and a sequence can give the later values again;
- the ephemeral KV namespaces, the outbox with its consumers, the derivations and the retention windows;
- the text indexes, which the next open builds, and the vectors of a later put, which the follower embeds again.

The restore checks the hash of every dump before it writes anything, builds the store in a work directory, syncs it, then renames it. So a damaged dump gives no store, and a restore never writes into an existing store.

**`zoe backup` writes no dump when:**

- the last tid of the dumps is not a tid of the store;
- a pack went past the last dump;
- a revert gave back what a pack before the full dump removed. The command can miss this after another pack;
- a dump in the middle of the chain is missing, or a dump has another version, kind or key;
- the backup directory is in the directory of the store;
- the store is a fork, or is encrypted and its key is not given.

It does not see a damage inside an earlier dump. The check does.

**The check.** `zoe verify --backup` restores the dumps into a scratch copy and compares it with the store, up to the last tid of the dumps: the transactions, records, blob hashes, text deltas, vectors, sequences and pack watermark. It compares the durable rows only when no commit followed the last dump, and never the marks and the kept revisions. What a pack removed from the store is no difference. Records that only a revert gave back are none either: the report counts them, and says that the chain is incomplete.

**An encrypted store** gets sealed dumps (ADR 0065, section 11), with no content in plain bytes. A restore needs their key, and can give the new store another key. An encrypted new store gets no vector.

**Not built:** the shipping of the log to a bucket and `zoe restore --to-tid` (see "Backup and point-in-time recovery"). To restore an earlier point, use a copy of the dumps up to it.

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

Not built: a point-in-time restore into a fork. The guide lists [the other gaps](../guide/known-issues.md#not-built-yet).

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
