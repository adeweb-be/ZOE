# Finding: forks, the overlay store over a base store at a fixed tid

Card ZOE-323; requirement F24, the sections "Forks", "Data model" and "Record framing" of the specification, the harness line "Forks" of "G. Operations", ADR 0020 (the branch id), ADR 0060 (the text index of a fork), and the rows Q2 and Q6 of the plan of phase 7. The prototype and its scripts are on the branch `spike/ZOE-323` at [`443fe015`](https://github.com/adeweb-be/ZOE/tree/443fe0150f850266542cacbc3b4296754b0e6320), not for merge. The decision that follows is ADR 0063 (accepted). It ends with the section "What format 5 declares".

**Verdict.** A fork is a store folder of its own, the overlay, with five rows of `meta` that name its base, the fork tid F, a proof of the base and a branch id. Its backend reads the overlay first, then the base as of F, and writes into the overlay only. The base opens read-only with a shared lock, so many forks read one base in one process or in many, and no writer holds the base meanwhile. The key spaces without history need a rule each: a sequence gives the larger end of the overlay and the base, and a namespace is copied whole into the overlay at the first write of the fork to it; until then a durable namespace reads through only when the base did not write it after F, else its reads fail. A fork on disk is cheap when it syncs nothing, so the test layers stack such forks at about the cost of a `DemoStorage`. The rehearsal of an upgrade works on a fork of a store that no process holds, at its last tid.

**The numbers, in short.**

- **The cost of a fork.** On disk, a fork costs 89 ms to make and about 122 ms to make, open, commit once, close and remove: almost all of it in about 30 syncs. Without the syncs, the same cycle costs 1.1 ms. In memory (`MemVfs`), 0.39 ms and 2.2 MB while it is open. Through ZODB, a test cycle with a `DemoStorage` costs 0.17 ms, with an unsynced fork 1.2 ms, with a synced fork 144 ms. The cost does not grow with the base: 10,000 and 100,000 objects give the same times.
- **A Plone test class on stacked forks.** 120 tests of plone.restapi (`TestUsersEndpoint` and `TestSearchFunctional`) pass on stacked unsynced forks, five levels deep, 124 forks in all: 12.48 and 12.88 s, against 12.34 and 12.86 s on stacked `DemoStorage`s. The set-up of the Plone fixture takes 2.69 s on forks and 3.05 to 3.16 s on `DemoStorage`s.
- **The depth.** A load of an object of the base through 8 stacked forks costs 5.7 µs, and 0.83 µs on the base.
- **The rehearsal.** On a synthetic Plone site whose registry is in a durable namespace, with its profile version lowered from 6112 to 6025, `portal_migration.upgrade()` runs its 15 steps on a fork, with no error, the registry read and written, the catalog mirror of the fork with no mismatch, and the blobs read from the base. The base keeps every byte. A fork whose base wrote the registry after F fails its first read of the registry. Without that rule, the fork would read the registry of a later time.
- **The base never changes.** Each probe that opens the base through a fork folder hashes every file of the base before and after: no fork changed a byte. A fork of an open storage shares the writer open of its base, whose own open and close write the header of its database file even when idle; there the probes compare the records of the base instead.

## Question

The card asks ten questions: the folder of a fork and the proof of its base; the lock of the base; the reads through a fork; the key spaces without history; the writes, the branch id, the pack of an overlay and undo; the text deltas, the text index and the mirror of a fork; a fork of a fork and the cost of a fork against a `DemoStorage`; what format 5 declares; the tools on a fork; and the constraints of a fork of an encrypted base. Sections 1 to 10 below answer them in that order.

## Method

- **Code.** `main` at `3692bcfa`. The prototype adds `crates/zoe-core/src/fork/mod.rs` (the rows, the backend of a fork, the copy of a namespace, the checks of the base), the shared lock and an unsynced mode of `OsVfs` (`vfs/os.rs`), the open of a fork and the two ways to make one (`store.rs`), the count of a new oid in an overlay (`redb/write.rs`), a refusal of the pack of a fork (`pack/mod.rs`), `fork_of` and `durable` of `zoe.Storage`, `zoe._zoe._create_fork` (`crates/zoe-py`), `zoe.Storage.fork`, and the fork switch of `zoe.plone.testing` (`ZOE_PLONE_FORKS`).
- **The probes in Rust.** `crates/zoe-core/tests/fork_spike.rs`: the reads of a fork at the last tid and at an old tid against the base at the same tid; two forks of one base at once; the refusals; the namespaces and the sequences; undo across F; a deletion of an object of the base; a fork in memory of an open store, and a fork of that fork. Each probe hashes every file of the base before and after. `measure_the_cost_of_a_fork`, in release, 200 cycles on disk and 1,000 in memory over a base of 10,000 and of 100,000 objects, then 8 stacked forks in memory. The same measure ran on a tmpfs (`/dev/shm`), where a sync costs nothing, and under `strace -c -w` for the time of each system call.
- **The probe in Python.** `fork_spike_scripts/forks_vs_demo.py`: a base of 10,000 `PersistentMapping`s through `zoe.Storage`, then 200 cycles of one functional test of plone.testing (a stacked storage, a `DB`, a commit, 0 or 200 loads of base objects, a close) with a `DemoStorage`, a synced fork and an unsynced fork, at depth 1 and at depth 3. Then two processes open two forks of the base at the same time while a third tries a writer open.
- **The Plone test classes.** The Plone instance of the scenario `zoe` (`just plone zoe build`: Products.CMFPlone 6.1.5, plone.restapi 9.15.6, plone.app.upgrade 3.3.2, Zope 5.14.2) on CPython 3.13 with the GIL. `just plone zoe suites -t 'TestUsersEndpoint|TestSearchFunctional'`, four runs, alternated: without and with `ZOE_PLONE_FORKS=1`.
- **The rehearsal.** `fork_spike_scripts/rehearsal.sh` in the same instance, with the backends `registry` and `catalog` of `zoe.plone` (the mode `compare`):
  - the stand-in: `create_site.py` makes a site with plone.app.contenttypes; `stand_in.py` moves its registry into its durable namespace, adds 200 Documents in 20 Folders and 3 Files of 100 KB, and lowers the recorded version of the profile of Products.CMFPlone from 6112 to 6025, so that 15 upgrade steps run again. The store has 29 MB, its blobs are in `var/blobstorage`;
  - case 1: `zoe._zoe._create_fork` makes a fork at the last tid of the stand-in, through the read-only open, and the instance runs `upgrade.py` on the fork: the upgrade, a read and a write of the registry, two searches, the read of the 3 blobs;
  - case 1b: the same fork opens again;
  - case 2: a second fork at the same tid, then `base_write.py` changes the registry of the base, then the upgrade on the second fork;
  - case 3: the first fork again, after the base moved on.

  The hash of every file of the base runs after each case. The machine holds no B5 fixture `small`. Its build needs the scenarios `zeo` and `zoeclient` and `just bench plone prepare`, and the fixture is converted from a `Data.fs`, so it holds no namespace: an upgrade on it would not reach question 4. The stand-in is the smallest store that reaches it. The recipe on `small` is ZOE-333 (plan, point 6).
- **The machine.** Linux x86-64, 22 CPUs, 30 GiB, ext4 on an SSD. Other builders used the machine; each measure ran under the lock of the heavy commands.
- **The code read**: `vfs/os.rs`, `store.rs`, `redb/`, `wal/`, `pack/`, `kv.rs`, `format/`, ADR 0043, ADR 0047, ADR 0056, ADR 0059, ADR 0060, `zoe/plone/testing.py`, `zoe/plone/registry_ops.py`, `plone/testing/zodb.py`.

## Findings

### 1. The folder of a fork

The overlay is a store folder: `zoe.redb`, `wal/`, its blob directory, `staging/`, `lock`. After the creation and one commit it holds 2,105,344 bytes in 3 files. The fork of the rehearsal holds 8.3 MB after its upgrade.

The overlay names its base in `meta`, in five rows that the prototype writes in the backend write that creates it: `fork_base` (the path of the base), `fork_tid` (F), `fork_base_txn` (the proof), `fork_branch` (the branch id) and `fork_base_blob_dir` (only when the blob directory of the base is outside its folder). A store does not record its blob directory, and the scenario `zoe` keeps its blobs in `var/blobstorage`, so the fork must record it. The overlay also gets `last_tid` F, `next_oid` from the base, and `object_count` the count of the base at F: the count of the base less the oids whose first record is after F. That cost grows with the commits after F, not with the base.

**What proves the base.** The proof is the xxh3-64 hash of the transaction row of the base at F: its tid, user, description and extension, each with its length. Pack changes the oid count of a row, so the proof leaves it out. Each open reads that row and compares. A copy of the base passes, as it should; another store at the same path fails (probe `a_fork_refuses_a_base_that_changed`). A store id row in every store would prove the same, with a new row in every store.

**At each open** the prototype:

- refuses a missing base;
- refuses a base packed after F: its `pack_watermark` is later than F. A pack at F or before F removes no revision that the fork reads (probe: the base packed at its last tid, after a fork at an older tid, refuses the fork with "packed");
- refuses a base whose row at F is missing or has another proof ("not the base");
- refuses a base that was not closed cleanly or whose log holds commits that are not folded. A read-only open does not repair. The rehearsal met it once: the scripts that `bin/instance run` runs must close the databases, else the store stays not closed cleanly;
- accepts a base that moved on: the commits after F stay out of the reads of the fork, but for the namespaces (section 4). The probe forks at an old tid, commits to the base, and reads the same view;
- refuses a base of a format that the build does not open, with the error of the base.

### 2. The lock of the base

Today each open takes the exclusive `flock` of the folder, a read-only open too. The prototype gives the base open of a fork a shared `flock` (`OsVfs::existing_shared`). The results:

- Two forks of one base open at once in one process (probe), and in two processes (the Python probe: two children read the base through two forks while they sleep).
- While the two children hold their forks, a writer open of the base fails: "the store or its blob directory is locked by another open store". While a writer holds the base, a fork open fails with `Locked` (probe).
- In one process, `zoe.Storage.fork` (and `Store::fork_in`) forks an open store: the fork shares the open base, takes no lock, and caps each pack of the base at F while it is open. The base can commit meanwhile; the fork reads it as of F. The 124 forks of the Plone run are of this kind.
- A fork cannot read a base that `zoe serve` or an instance holds. redb's `SingleWriter` mode would let read-only processes open a database that a writer holds, but the `OsFile` of ZOE does not give the lock methods of redb's file backend, the commits in the log of the writer are in no table until the fold, and the pack of the writer would need a pin of F across processes. So `zoe replay` and the rehearsal run on a copy of the store.

### 3. Reads through a fork

All reads of the store go through the backend of the fork. They show the base up to F:

| Read | Prototype |
| --- | --- |
| `load`, `loadBefore` | the overlay when the tid is after F and the overlay has a record before it; else the base at the lower of the tid and F + 1 |
| `loadSerial` | the base at or before F, the overlay after F |
| `history` | the overlay, then the base at or before F |
| the iterator, `undoLog` | the base at or before F, then the overlay |
| `lastTransaction` | the overlay, F before the first commit of the fork |
| `new_oid` | from the next oid of the base at the creation |
| `len()` | the count of the base at F, plus the oids that the overlay writes first |
| the blobs | the blob directory of the base for a record at or before F, else the overlay |
| `current_from`, `record_keys` | the merge of both, the base at or before F |
| the text deltas, `text_txn` | the base at or before F, then the overlay |

The probe `a_fork_reads_the_base_as_of_the_fork_tid_and_never_writes_it` compares, for every oid, `load`, `loadBefore`, `loadSerial`, `history`, the iterator, the undo log, `lastTransaction`, the object count and the blobs of a fork at the last tid and of a fork at an old tid with the base at the same tid, then commits to the fork and checks the overlay. The rehearsal reads the 3 blob files of the base through the fork.

### 4. The key spaces without history

`sequences`, `kv_durable` and `kv_ephemeral` keep one row per key, with no tid. A fork at an old tid cannot read them as of F. The prototype gives each a rule:

- **Sequences.** A read gives the larger end of the overlay and of the base; the first reservation of the fork writes the row of the overlay from there. The fork never repeats a value that the base gave before the open.
- **Durable namespaces.** The first commit of the fork that writes a namespace copies every row of the base namespace into the overlay, in its backend write, before its own writes: 256 rows a page in the prototype. The generation row of the overlay then marks the namespace as the overlay's, and its reads never reach the base again: a key that the fork deleted stays deleted. Before the copy, a read reads the base, but only when the generation row of the base names a tid at or before F: no commit after F wrote the namespace, so its rows are those of F. Else every read fails.
- **Ephemeral namespaces.** The same copy, with a marker row (the empty key, expiry `u64::MAX`, no key in `kv_expiry`) in place of the generation row. Before the copy, the reads give the base rows with their expiries, as of now.

The probe `the_namespaces_and_sequences_of_a_fork` checks the copy of both flavours, a deleted key, a sequence above the end of the base, and a fork at an old tid that fails the read of a namespace that the base wrote after F.

**What question 4 breaks in the rehearsal.** The moved registry of `zoe.plone` reads its rows from the durable namespace `zoe.plone.registry:<id>`, and the registration of the catalog mirror is in `zoe.catalog`.

| Case | Result |
| --- | --- |
| 1: a fork at the last tid of a base that no process writes | the 15 steps run in 0.067 s, the profile goes from 6025 to 6112, the report holds no error; the registry reads, then takes a write (the copy of the namespace runs in the first commit that writes it); the mirror of the fork answers the search of the Documents (200) with no mismatch in the mode `compare`; the text search takes the Python path (ZCTextIndex) and finds 200; the 3 blobs read 100,000 bytes each |
| 1b: the same fork opens again | the profile is 6112, no step is left, the written title is there |
| 2: a fork at the last tid; then the base writes its registry | the first read of the registry in the fork fails: "the durable namespace zoe.plone.registry:… of the base changed at …, after the fork tid …" |
| 3: fork 1 after the base moved on | as case 1b: the fork holds its copy of the namespace |

The hash of the base does not change in cases 1, 1b, 2 and 3; only the writer of the base in case 2 changes it. A plain fall-through would have given case 2 the registry rows of the later time with the objects of F: the site would run with records that its transaction never saw. The prototype names the failure `Format`, so the message starts with "unknown store format"; ADR 0063 gives it an error of its own.

So a rehearsal works on a fork at the last tid of a copy, which no process writes. A fork at an old tid works for the namespaces that the base did not write since F.

### 5. Writes

- **The first tid** of the overlay is after F: the sequencer of the overlay starts at F. Its later tids can repeat tids of the base after F, in an old fork, and the tids of a sibling fork. Nothing reads a tid of one store against a tid of the other, but encryption must (section 10).
- **The branch id.** The prototype writes `fork_branch` as the depth (1 for a fork of a store that is not a fork) and still writes 0 into each frame; no read checks it. The depth is not unique: two siblings have the same. ADR 0063 gives a random non-zero id per overlay, written in each frame of the overlay and checked at each read of a frame, so a file of another store in the folder fails its first read.
- **A deletion** of an object of the base writes a deletion record in the overlay. The read of the fork stops there and raises, the base keeps its record, and the object count does not change (probe `a_fork_deletes_an_object_of_the_base_and_refuses_a_pack`).
- **The new oids** of the overlay start at the next oid of the base at the creation. The count of an object in the overlay checks whether the base holds its oid at or before F (`redb/write.rs`, `in_base`).
- **The pack of an overlay** is not in the prototype: a pack of a fork fails. Its mark must read through the fork, and its sweep must read the record keys of the overlay only. One rule is new: an oid that the base holds keeps its newest revision of the overlay at the pack tid, also when no object reaches it, else the record of the base reads again. ADR 0063, section 7, gives the rules.
- **Undo across F.** The undo log of a fork lists the transactions of the base, and an undo of a transaction of the base writes the records of the base before it into the overlay (probe `an_undo_in_a_fork_reaches_a_transaction_of_the_base`). An undo of a blob record of the base must copy the file of the base: a hard link changes the inode of the base, and the base can be on another file system.

### 6. The text deltas, the text index and the catalog mirror

- **The text deltas** read as of F through the fork, as the other key spaces with history: the rows of the base whose key ends with a tid at or before F, then those of the overlay. The probe does not write deltas; the code reads `text_rows` and `text_txn_keys` of the base up to F.
- **The text index** was not prototyped. ADR 0060 says that a fork answers from the index of its base at F, with the texts of the fork as staged texts. That holds only when the index of the base holds the deltas up to a tid at or before F: a tantivy index has no history, so an index that holds the deltas after F cannot answer as of F. When it holds them, the deltas of the base from the tid of the index to F go to the query with the texts of the fork. Else the fork builds its own index in `text/` of its folder from the live texts of its view: a rebuild, 196 to 243 s for one million documents (ADR 0060). A fork at the last tid of a store closed cleanly, as a rehearsal on a copy, is in the first case.
- **The catalog mirror** of a fork is built from the view of the fork at its open, as for any store: the registration of the catalog reads through the fork, and the mirror reads the index trees through the fork. In the rehearsal, it answered with no mismatch, and the first search took 0.02 s for 200 Documents. For a catalog of one million entries, the first query of a fork costs the cold build of the mirror (F17: 60 s). Nothing of the mirror of a base is shared: a mirror lives in the memory of a process, and the base of a fork in another process is closed.

### 7. A fork of a fork, and the cost of a fork

**In Rust, release** (10,000 objects; 100,000 in brackets):

| Fork | Make | Open | One commit | Close and remove | Cycle |
| --- | ---: | ---: | ---: | ---: | ---: |
| on disk | 89.3 ms (82.4) | 8.4 ms (8.9) | 1.9 ms (2.8) | 22.8 ms (21.9) | about 122 ms, 8 a second |
| on disk, no log | | | | | 88 ms (190) |
| on tmpfs | 0.70 ms | 0.12 ms | 0.02 ms | 0.26 ms | 1.1 ms, 909 a second |
| in memory | | | | | 0.39 ms, 2,535 a second |

- **The syncs.** `strace -c -w` over 30 cycles on disk, 30 without the log and the build of the base: 1,294 `fdatasync` and 610 `fsync` take 12.7 s of the 12.8 s of the system calls. A fork on disk is about 30 syncs: the database file of redb at its creation and at its first commit, the log, the folders. The cycle on tmpfs is the cost without them. The unsynced mode of the prototype (`OsVfs::unsynced`) syncs no file and no folder.
- **In memory.** 1,000 cycles leave the memory of the process as it was (11.9 MB, then 12.9 MB). 100 forks open at once take 229 MB: 2.2 MB each, most of it the pages of the database in memory.
- **Depth.** 8 stacked forks in memory take 3.2 ms to make. A load of an object of the base through the 8 levels costs 5.7 µs, and 0.83 µs on the base: about 0.6 µs a level, a miss in the overlay of each.

**Through ZODB** (`forks_vs_demo.py`, 200 cycles of one test: a stacked storage, a `DB`, one commit, a close):

| Stacked storage | Depth 1, no load | Depth 1, 200 loads | Depth 3, no load | Depth 3, 200 loads |
| --- | ---: | ---: | ---: | ---: |
| `DemoStorage` | 0.17 ms | 15.4 ms | 0.17 ms | 15.7 ms |
| fork, unsynced | 1.20 ms | 16.4 ms | 1.19 ms | 17.0 ms |
| fork, synced | 144 ms | 247 ms | 188 ms | 94 ms |

An unsynced fork costs about 1 ms more than a `DemoStorage` per test, and its loads cost about the same: the unpickling dominates. The synced forks vary with the latency of the syncs.

**A fork in memory has no blob files for ZODB.** `loadBlob` returns a path, and the blob store of a `MemVfs` keeps its files in memory. So the test layers stack unsynced forks on disk, in the folder of the layer, and the close of each fork removes its folder.

**The Plone test classes.** `TestUsersEndpoint` (85 tests) and `TestSearchFunctional` (35 tests) of plone.restapi, on the layer `PLONE_RESTAPI_DX_FUNCTIONAL_TESTING`. With `ZOE_PLONE_FORKS=1` the layer of `zoe.plone.testing` stacks a fork in place of each `DemoStorage` over a `zoe.Storage`: `Startup`, `PloneFixture`, `PloneAppContenttypes`, `PloneRestApiDXLayer` and each test, so a test runs on a fork of depth 5. 124 forks in all.

| Run | 120 tests | Set-up of `PloneFixture` |
| --- | ---: | ---: |
| `DemoStorage`, 1 | 12.340 s | 3.158 s |
| forks, 1 | 12.476 s | 2.685 s |
| `DemoStorage`, 2 | 12.859 s | 3.046 s |
| forks, 2 | 12.877 s | 2.687 s |

All 120 tests pass in each run. The forks cost 0.02 to 0.14 s more for 120 tests, 0.2 to 1.1 ms a test, as the probe says. The fixture, which writes the site, sets up faster on a fork.

### 8. What format 5 declares

The prototype writes the five rows of `meta` and the ephemeral marker; ADR 0063 gives them byte for byte in its last section, with the branch id of a frame and the new meaning of the generation row of a durable namespace in an overlay. No table, tag or flag is new. A build without forks refuses a store with `fork_base`, and a frame whose branch id is not 0.

### 9. The tools on a fork

None ran on a fork in the spike. From the code:

- `zoe verify` reads the frames of the overlay. It must also check the link: the base opens, the proof holds, the base was not packed after F. The base is verified on its own.
- `zoe scrub` scrubs the overlay: the base belongs to its owner.
- `zoe pack` packs the overlay (section 5).
- `zoe backup` of an overlay alone does not restore. `zoe convert --to-data-fs` reads through the iterator, which gives the base at or before F and then the overlay: it writes the whole view of the fork into one `Data.fs`. So a backup refuses a fork, and convert is the way to keep a fork whole.
- `zoe migrate` writes the store it migrates. On a fork it migrates the overlay only; a base of an older format must be migrated by its owner first.
- Loupe and `zoe serve` open a store through `Store::open`, which opens a fork folder: they hold the shared lock of the base while they run.

### 10. A fork of an encrypted base

The constraints for ZOE-325:

- An overlay can write a frame under a key `(oid, tid)` that its base also holds: an old fork commits at tids that the base reaches after F, and two siblings commit at the same tids. A nonce made from the key of a frame under one data key then repeats with another plaintext. So the overlay of an encrypted base needs a data key of its own, wrapped by the key-encryption key of the base, or nonces with enough random bits for all the stores of one key. The branch id (32 bits, and not unique in the prototype) is not nonce material.
- Each copy of data of the base into the overlay is sealed under the key of the overlay: the copy of a namespace, an undo across F, the copy of a blob file.
- The open of a fork needs the keys of each level.
- The fork rows of `meta` hold a path, a tid, a hash and the branch id: nothing secret.

## The options and the recommendation

| Question | Options | Recommendation |
| --- | --- | --- |
| The lock of the base | (a) a shared lock, no writer meanwhile; (b) redb `SingleWriter` with a pin of F across processes; (c) a base over the wire | (a): it holds every use of the specification but a fork of a live server, and the rehearsal and the replay run on a copy |
| The namespaces | (a) the copy at the first write, with the check of the generation of the base; (b) only forks at the last tid of a base that no process writes; (c) a refusal of each base with namespaces, the interim rule of the plan; (d) a tombstone per key; (e) empty namespaces | (a): the rehearsal runs, `--at` works for the namespaces that did not change, and a read that would mix two times fails |
| The branch id | (a) random, non-zero, checked on read; (b) the depth; (c) 0 everywhere | (a): it identifies the overlay and catches a file of a sibling |
| The test forks | (a) unsynced on disk; (b) in memory; (c) synced on disk | (a): 1 ms a test; (b) gives ZODB no blob path; (c) costs 120 ms or more a test |
| The proof of the base | (a) the hash of the transaction row at F; (b) a store id row in every store | (a): no new row in the base |
| The cards | (a) the namespaces and the sequences in ZOE-330, the pack of an overlay in ZOE-331; (b) the plan | (a), with the reasons of ADR 0063, section 13 |

ADR 0063, accepted, takes the recommendation of each row.

## What did not run

- No B5 fixture `small`: the stand-in of the rehearsal is a synthetic site of 200 Documents, built by script in the instance (section Method).
- The pack of an overlay, the branch id in the frames and its check, the text index of a fork, and `zoe fork`: not in the prototype. `zoe._zoe._create_fork` stands for `zoe fork`.
- The tools of section 9 on a fork, and the conformance suites on a fork.
- The cost of the copy of a large namespace, and a mirror of a large catalog on a fork.
- CPython 3.14t, and macOS: the shared `flock` is the same call there, but it did not run.
- The Plone suites whole on forks: only the two classes above.
