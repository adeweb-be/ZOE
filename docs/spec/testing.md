# Test plan

This page says what each kind of test proves, where it lives, which recipe runs it, and when:

- **each PR**: CI runs it on each pull request;
- **on demand**: a person runs it, as a rule at the end of a phase;
- **not built**: with its [phase](working-methods.md#roadmap), when the roadmap names one.

The [requirements](technical-specification.md#requirements), the ADRs and `bench/README.md` use the letters A to G and the numbers B1 to B7 and C1 to C6. A path without a crate or a folder of the repository is under `python/zoedb/tests/`.

## What CI runs

The functions of the Dagger module `ci/`, which thin workflows call. `just ci FUNCTION` runs one on a developer machine.

| Function | When | What |
| --- | --- | --- |
| `check` | each PR | the format, the lints, a type check of the fuzz targets |
| `test` | each PR | `just test` on Linux x86-64, with a Qdrant service: the Rust tests; the Python suite on CPython 3.13 and 3.14t, a smoke set on 3.12 and 3.14 (ADR 0006) |
| `docs` | each PR; each push to `main`, which publishes the site | the links, the book |
| `release` | each tag `v*` | the static binary and the server image; no workflow builds the wheels |
| `conformance`, `plone`, `bench`, `crash` | on demand | no workflow calls them |
| `tsan`, `fuzz`, `loupe-e2e` | on demand | no workflow calls them |

CI has synthetic corpora only. A run on a production copy stays on the private runner of its site and gives numbers, never data.

## A. Conformance (correctness against ZODB's own definition)

| Tests | What they prove | Recipe and time |
| --- | --- | --- |
| the storage suites, the blob suite and the test modules of `ZODB.tests` | `IStorage`, MVCC, pack, iteration, undo, blobs, `Connection` and `DB`, in-process | `just conformance`, on demand |
| `ZEO.tests`, whose forker starts `zoe serve` | the protocol, reconnects, cache verification, invalidations, blobs | `just conformance`, on demand |
| both on encrypted stores, less the list of ADR 0065, D10 | encryption changes no behaviour | `ZOE_TEST_ENCRYPTION=1 just conformance`, on demand; a part in `test_zoe_encryption_suites.py`, each PR |
| the native merges: `acceptance/test_native_merges.py`, `acceptance/test_posting_dicts.py` | the record of ZODB's resolver, byte for byte; the index of a reindex | each PR |
| the field merges (ADR 0046): `acceptance/test_field_merges.py` | each strategy merges or refuses as the policy says | each PR |
| the split merge (ADR 0048): `test_zoe_split_merges.py` | no lost key where ZODB's resolver refuses | each PR |
| the order merge (ADR 0052): `test_zoe_folder_orders.py` | the order of a folder agrees with its positions | each PR |
| 64 writers of a hot object: `acceptance/test_hot_objects.py` | no lost update; no `ConflictError` with early locks | each PR |
| `Data.fs` to ZOE and back: `acceptance/test_zodbconvert.py` | the same tids, pickles and blobs | each PR |
| the security suite of retrieval (ADR 0073): `crates/zoe-server/tests/retrieval_security.rs`, `test_zoe_retrieval_security.py` | no answer holds what the principal may not see | each PR; `@search`, on demand |
| the suites of `Products.CMFPlone`, `plone.app.contenttypes`, `plone.restapi` | the drop-in claim | `just plone zoe suites`, `just plone zeoclient suites`, on demand |
| `zoe.plone` in a Plone site: `python/zoedb/src/zoe/plone/tests/` | logins, creations, queued indexing, the registry | `just plone zoe backends`, on demand |
| the differential suite of the catalog | the mirror answers as ZCatalog | `just plone zoe catalog`, `just bench catalog replay`, on demand |

## B. Performance

Each benchmark runs on demand, on the reference machine. `bench/README.md` gives the fixtures, the rules, the published results (ADR 0054), and the benchmarks of the pack, the catalog and the vectors.

| # | What it measures | Recipe |
| --- | --- | --- |
| B1 | `zodbshootout` against `FileStorage`, ZEO 6 and RelStorage; the native gate (ADR 0039); ZOE against `FileStorage` and RelStorage with the method of the gate | `just bench run`; `just bench native`; `just bench versus` |
| B2 | `zoe-bench`: contention, and the loads per second at a p99 ceiling | `just bench load`, `just bench saturate` |
| B3 | `criterion` microbenchmarks of the core: load, vote, finish, group commit, locks, merges, frame decode | not built, no phase |
| B4 | what a standby costs: one write load on a server alone, on a leader whose standby is away and on a leader with its standby; the time until a standby is in sync again. A run on each kind of disk sizes the Kubernetes storage classes | `just bench pair`, `just bench catch-up`; [recorded](../findings/a-pair-of-servers.md) on one disk |
| B5 | what a Plone user gets: pages, saves, conflicts | `just bench plone` |
| B6 | the conflicts of a replayed transaction log | `just bench replay` |
| B7 | the native client against `ZEO.ClientStorage`, without ZODB | `just bench client` |

## C. Durability and crash consistency

1. **Simulated filesystem**, each PR. `MemVfs` records each write and sync of the core. The tests open the states that a crash can leave, lost and torn writes included, and load each acknowledged commit (`crates/zoe-core/tests/write_log_crash.rs`, the unit tests of the core).
2. **Process kill loop**, on demand: `just crash RUNS SEED`, 200 rounds by default, 10,000 in the Dagger function. `SIGKILL` stops `zoe serve` under writers. Then `zoe verify` passes, and each acknowledged commit and blob loads (`crash/test_kill_loop.py`).
3. **Power loss on a device**, not built, no phase: the same loop on `dm-flakey`, or in a QEMU guest that is force-stopped.
4. **Blob atomicity**: no blob file without its record, no record without its file. C1, each PR; C2.
5. **Pack under load**: reads and commits go on, and each reachable object loads (`crates/zoe-core/tests/pack_incremental.rs`, `acceptance/test_pack.py`), each PR. The latency: `just bench pack`, on demand.
6. **Deterministic simulation** (N18): `crates/zoe-server/tests/simul*.rs`, 50 seeds each PR; `just crash` runs three of them with more. The production code runs on a simulated network, clock and disk. A seed decides the schedule, the faults and the crashes; `ZOE_SIM_SEED` repeats it. Not covered: a graceful stop, blob downloads, named storages, read-only mode. The runs of a pair (section F) pack, the others do not.

## D. Concurrency and free-threading

- **ThreadSanitizer**, on demand: `just tsan`, on the tests of `zoe-core`, or on those of `zoe-server` that a filter names.
- **Free-threaded stress**, each PR, on 3.14t too: 32 threads commit on shared and separate objects. After each round, serials increase, no update is lost, and the lock table is empty (`acceptance/test_free_threaded_commits.py`).
- **Lock order**, each PR: a request out of oid order fails with `LockOrder`, and a wait ends at the timeout or the disconnect (`locks.rs` and `intent_locks.rs` of `zoe-core`, `lock_wait_disconnect.rs` of `zoe-server`).
- **`loom`** on the lock manager and the commit batch: not built, no phase.

## E. Protocol and input fuzzing

- **Fuzz smoke**, each PR: `fuzz_smoke.rs` of `zoe-server` and of `zoe-pickle`.
- **Fuzz targets**, on demand: `just fuzz` runs `frame`, `handshake`, `merge`, `fields` and `plan` for 60 seconds, the Dagger function for an hour. The repository keeps only the seeds. A target for the pickle decoder is not built.
- **Faults on the wire**, each PR: a disconnect at each state of the two-phase commit, a kill during a vote, a client that does not read, a cut upload leave no lock and no half commit (`wire_faults.rs`).

## F. Replication and Kubernetes (Tier 2 and 3)

- **The standby**, each PR: after commits of every kind, a catch-up and a pack, the store of the standby holds what the store of its leader holds. Each crash image of a copy, a catch-up, a live batch and a pack opens as a standby that goes on (`standby.rs` of `zoe-core`). A stop in the mark of a pack leaves the bytes of the store as before, and a standby packs after the commits that waited during the pack of its leader (`pack_pair.rs`). The same between two processes, with kills, and with the indexes (`standby.rs` of `zoe-server`).
- **The simulated pair**, each PR, 50 seeds, more with `ZOE_SIM_SEEDS`: two servers with the role of production, each with its own disk and its own clock, and their clients, on one simulated network (`simulated_pair.rs` of `zoe-server`). The seed kills each server, or takes its power, also during a copy, a long catch-up, a pack, a new copy and a switchover. It cuts the link in both directions or in one, makes the link or a disk slow, moves the clocks, and packs with or without garbage collection. A person promotes a server, with and without `--leader-is-stopped`, also while the other server starts or takes the lead, and two people promote both at the same moment. The person gives the word only when the other server is down and the link is good. Two more clients unlink objects and link them again later, one by an undo of its transaction, also on the next leader, and one by a new revision during a pack. Some seeds put a pack beside a change of the leader: a person promotes the standby while the leader packs, or while the standby does, and is refused, the leader is lost once its pack removed an unlinked object, and the link ends for a moment while a commit that links an object again waits for its confirmation. The rules: no two servers serve clients at once or lead in one term. The transactions of a standby are always a prefix of those of the leader at the end. That leader holds each commit that a client saw acknowledged. The only exception is a commit of a server that acknowledged alone and that a person then called stopped: this server stops with a word, and its directory holds the commit. A store that says that it is whole holds what its transactions wrote. No client reads an older state than one that a client saw, also across a change of the leader. Once the faults end, one server leads, the other one gets live, and each store holds every object that its root reaches. The run checks this before a last pack at the last tid makes both stores equal, because that pack hides which store packed more. Not covered: two commits in one batch, a promotion during the mark of a pack, which takes no simulated time (`pack_pair.rs`), a link that comes too late for a pack, TLS, encryption, the indexes, several storages, a graceful stop of a server, and a wrong word of a person (ADR 0075, known limits).
- **The simulated pair with an election**, each PR, 50 seeds, more with `ZOE_SIM_SEEDS`: the same two servers with a Lease in the place of the person (`simulated_pair.rs` of `zoe-server`). The API server of the seed orders the writes and refuses a write that names an old version. It loses requests and answers, so a write without an answer can land late. The seed takes it away from one server or from both, makes it slow, and deletes the Lease. It stops or pauses each server, also just after the Lease names a new leader, after a leader closed its clients, and once the pack of a leader removed an unlinked object. In a pause, no task and no thread of the server runs, its connections stay open, and its monotonic clock jumps or stands still. The wall clocks are wrong. The rules: the leader at the end holds each commit that a client saw acknowledged. No two servers acknowledge commits in one term. No server gives an older state than one that a client saw in its term or before it. A leader that was replaced serves clients for 30 seconds at the most, and its pauses do not count. A pair in which only the Lease fails keeps its leader and its clients. Once the faults end, one server leads and the Lease names the other one as in sync, without a person: a server that stops with a word fails the run. Not covered: a leader that ran alone and is lost with its disk, a pause inside one step of a task or between two waits of a thread, and the HTTP of the API server.
- **The leader**, each PR: no client, feed, consumer or backup sees a commit before the standby confirmed it, or before the row `solo` is durable. The test plays the standby, then runs two servers as a pair, with kills (`leader.rs` of `zoe-server`). Each crash image of the steps to solo and back has the row when a client saw more than the standby (`leading.rs`).
- **The roles**, each PR: the two tables as pure functions, for each pair of stores (`start.rs`, `terms.rs`). Two roles in memory that take the lead at the same moment, by the table or by a promotion (`role.rs`). Two servers change the lead under commits, and after a kill of the leader. An old leader cuts, stops or follows. A leader that was replaced while it ran closes its clients. A pack that did not end refuses a switchover, and an old leader that packed more takes a new copy. At the end of each test, the two stores are equal (`pair.rs` of `zoe-server`). A crash image at each step of a promotion and of a cut leads with all its commits, or does not lead (`cut.rs` and `pair_alone.rs` of `zoe-core`).
- **The election**, each PR: the rules of the Lease with two servers as a model, over HTTP against an API server in the test that can be away, refuse, answer late or not at all (`election/tests` of `zoe-server`). After each order and each write, so at each point of a crash, a server with the row `solo` has a Lease that names no standby. Two roles with their stores and the Lease in memory, a clock for each server, and connections that the test cuts: the pair goes on without the API server, a leader with neither the Lease nor its standby publishes nothing and closes its clients, also an idle one on a dead connection, its store follows the new leader after a kill without a person, a paused leader acknowledges nothing after a promotion, a leader that is alone goes on, and an empty server waits (`replication/role/tests/elected.rs`). Two servers with their sockets: the standby in sync takes the place of a leader that stops, and the commit of a client is there (`serve/pair/tests.rs`). No test runs on a cluster.
- **The clients of a pair**, each PR: the native client and the stock client of ZEO commit during a switchover and after a kill, and no acknowledged commit is missing (`test_native_failover.py`).
- **The read port**, each PR: while the standby holds a commit that its leader did not publish, each call that reads gives the answers of the leader, on both servers. The connections go on through a promotion. A new copy closes them, and no client keeps a cache that the store contradicts. The catalog and the text queries give the answers of the leader at each tid (`read_port.rs` of `zoe-server`). The native client and the stock client read through a failover (`test_read_port.py`).
- **The failover**, on demand: `just bench failover`. Rounds of a kill, a lost host and a switchover, with the native client and the stock client of ZEO. It gives the time to the promotion and to the first commit of each client, and fails when an acknowledged commit is missing. No recorded run.
- **The pair on a cluster**, on demand: `just deploy kind` runs the Helm chart on a `kind` cluster with two workers, and native clients commit on it. The leader gets SIGKILL, its node stops, a partition cuts it off from its standby and from the API server while the clients still reach it, both servers restart one after the other, and the API server stops. After each one, the leader holds each acknowledged commit, one server led in each term, and the pair is in sync again (`deploy/kind/run.py`). Not covered: the stock client, a wrong clock, a paused leader.

The rest is not built.

- Phase 9: the conformance suites on a single-node FoundationDB.

## G. Operations

- **Bit-flip injection**, each PR: a flipped bit in a frame or a blob file gives an error, never data (`bit_flips.rs`, `bit_flip_harness.rs`, `kv_namespaces.rs` of `zoe-core`). A scrub lists each fault once, and nothing else (`scrub.rs`).
- **Backup**, each PR: a restore gives the same store (`backup*.rs` of `zoe-server`). Continuous shipping to a bucket, with `restore --to-tid` at ten random tids against `loadBefore`, comes after the roadmap.
- **Feed**: a consumer gets each commit once, in order, through crashes (`simulated_feed.rs`, each PR; C2).
- **Forks**, on demand: `just plone zoe rehearsal` upgrades Plone on a fork and changes no file of the base (`plone/README.md`).
- **Named storages**: `server/test_named_storages.py`, each PR; a Plone site in a mount point, `just plone test plone/tests/test_mount_point.py`, on demand. No test packs one store beside commits on another.
- **Pack safety**, each PR: the dry run reports what the pack removes, and a revert restores every record (`pack_dry_run.rs`, `pack_retention.rs` of `zoe-core`).

## Acceptance thresholds

The thresholds of the first release. They are gates.

| Requirement | Metric | Threshold | Measured by |
| --- | --- | --- | --- |
| N1 durability | acknowledged tids lost in C1, C2, C3 | 0 | C1, C2, C6; C3 is not built |
| N3 latency | p99 `loadBefore`, cache miss, 10 GB store, in-cluster | ≤ 0.3 ms | `just bench saturate`; no recorded run on such a store |
| N4 throughput | `zodbshootout` ops/s versus ZEO 6, both through `ZEO.ClientStorage`, every cell but `read_hot`, which reads from the cache of `ZEO.ClientStorage` only | ≥ 1× (phase 2) | B1 |
| N4 throughput | the native gate: the time of the slowest worker for one transaction, `zoe serve` through the native client versus ZEO 6 through `ZEO.ClientStorage`, every scenario of `zodbshootout`, threads at concurrency 1 and 16 and processes at 16, 1 KB and 100 KB, in alternating pairs of batches of about 20 ms, `zoe serve` with its defaults; the 99 % confidence interval of the mean log ratio above 0 after at least 10 pairs, a cell without a verdict at 100 pairs or 10 s fails (ADR 0039); `zoe-native` on CPython 3.14t | faster than ZEO in every cell (phase 3) | B1 |
| N4 throughput | `zodbshootout` ops/s versus RelStorage/Postgres with history and without (`keep-history false`), every scenario | > 1× | B1 |
| N5 commit | commits/s, 50 writers, 10 ms fsync device | ≥ 1,000 | no run on such a device |
| N7 startup | ready on a 100 GB store after a clean close (after a killed writer, the first writer open repairs the file and can take longer) | ≤ 2 s | `large_store.rs` of `zoe-server`, 128 MB, each PR; no run on 100 GB |
| F28 client | each row against `zoe serve`: calls/s and client CPU per object of the native client versus `ZEO.ClientStorage` | higher rate and lower CPU in every row | B7 |
| F7 conflicts | ConflictErrors on a hot `Length` with early locks on, 64 writers | 0 | `acceptance/test_hot_objects.py` |
| gate of phase 4 | ConflictErrors reaching Zope in B5 versus ZEO: per 1,000 operations of `edit` and `create-spread` at 4 and 16 users, `zoe-native-qi` against `zeo`, in each scenario | ≤ 10% | B5 |
| gate of phase 5 | each scenario of `just deploy kind`: the acknowledged commits that the leader misses, and the longest time that a client waits for a reply | 0; ≤ 10 s | `just deploy kind`; [met](../findings/a-pair-of-servers.md) |
| success criterion | ConflictErrors reaching Zope in B6 versus ZEO: per 1,000 transactions over the runs that count, at 1×, 4× and 16×; a measure, not a gate | ≤ 10% | B6, `just bench replay report` |
| regression gate | p99 or ops/s change on B1 quick scenarios, per PR | within 5% | not built, no phase |
