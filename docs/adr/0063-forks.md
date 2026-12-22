# 0063. Forks: an overlay store over a base store at a fixed tid

Status: accepted. Card ZOE-323, a spike (finding: `docs/spikes/forks.md`; prototype: branch `spike/ZOE-323`). This record gives the design of the forks of F24 and the section of ZOE format 5 that forks need. It changes the data model (five rows of `meta`, the branch id of a frame, one row of `kv_ephemeral`) and pack, two red zones. It adds the subcommand `zoe fork` and a public Python API: `zoe.Storage.fork`, `zoe.fork`, and the fork option of `zoe.plone.testing`. It changes no wire message.

## Context

The specification ("Forks") says: "A fork is an overlay store: reads fall through to the base at a fixed tid, writes land in the overlay, and the overlay has its own tids, pack and blobs. `zoe fork base sandbox --at TID` opens one without copying the base; discarding it is deleting a directory." The test layers of plone.app.testing stack forks in place of DemoStorages, an upgrade is rehearsed on a fork of a production copy, and Loupe opens a fork as any store. A fork is never merged back. ADR 0020 keeps a branch id in the header of each frame, unused until forks ship. ADR 0060 says that a fork answers text queries from the index of its base at the fork tid, with its own texts as staged texts.

The code before this record:

- Each open of a store takes the exclusive lock of its folder (`vfs/os.rs`), a read-only open too.
- Every frame carries the branch id 0, and no read checks it.
- The key spaces `sequences`, `kv_durable` and `kv_ephemeral` keep no history. A read at an old tid cannot give their state at that tid.

The facts of the finding (prototype on `spike/ZOE-323`, on the reference machine):

- An overlay store over the read-only open of its base gives, through `zoe.Storage`, the same reads as the base at the fork tid, and never changes a byte of the base. Two processes read one base through two forks at the same time with a shared lock. A writer cannot open the base then.
- A fork on disk costs 89 ms to make, almost all in about 30 syncs. Without the syncs it costs about 1 ms to make, open, commit once, close and remove. A `DemoStorage` costs 0.17 ms. A fork in memory costs 0.39 ms, but it has no blob files for ZODB.
- 120 tests of plone.restapi ran on stacked forks five levels deep in the time of stacked `DemoStorage`s, plus at most about 1 ms per test (section 9).
- On a synthetic Plone site whose registry is in a durable namespace, `portal_migration.upgrade()` ran 15 upgrade steps on a fork, with the base unchanged to the byte. On a fork whose base changed its registry after the fork tid, the first read of the registry fails. A plain fall-through would have read the registry of a later time.

## Decision

### Decisions taken at the checkpoint

1. **The lock of the base.** A fork opens its base read-only with a shared lock. Many forks read one base, in one process or in many. No writer holds the base meanwhile, and a fork cannot open a base that a server or an instance holds. `zoe replay` and the rehearsal run on a copy of the store (section 3).
2. **The key spaces without history.** A rule for each key space (section 5): a sequence gives the larger end of the overlay and of the base; a namespace is copied into the overlay at the first write of the fork to it; a durable namespace that the base wrote after the fork tid, and that the fork did not copy, fails its reads.
3. **The branch id.** Each overlay draws a random non-zero branch id at its creation. Its frames carry it, and each read of a frame checks it (section 6).
4. **The test forks.** The test layers stack forks on disk, in the folder of the layer, that sync no file. A fork in memory gives ZODB no blob path (section 9).
5. **The proof of the base.** A hash of the transaction row of the base at the fork tid, checked at each open (section 2). No new row in the base.
6. **The names**: `zoe fork`, `zoe.Storage.fork`, `zoe.fork`, `install(forks=True)` and `ZOE_PLONE_FORKS` (section 12).
7. **The split of the cards** (section 13): the namespaces and the sequences move from ZOE-331 into ZOE-330, and the pack of an overlay moves from ZOE-330 to ZOE-331.
8. **The tools on a fork** (section 10): `zoe backup` refuses a fork; `zoe convert --to-data-fs` keeps a fork whole, the base at F and the overlay in one `Data.fs`.

### 1. The folder of a fork

A fork is a store folder, the overlay, with all that a store folder holds: the database file `zoe.redb`, the write-ahead log `wal/`, the blob directory (`blobs/`, or the `blob-dir` of its open), `staging/`, the lock file, and `text/` when it has a text index of its own. `meta` of the overlay holds the rows of every store, and five fork rows ("What format 5 declares"):

- `fork_base`: the path of the folder of the base, absolute or relative to the folder of the fork. A relative path lets an operator move the two folders together. Amendment (ZOE-503): the open reads a relative path, but each way to make a fork writes an absolute one.
- `fork_tid`: the fork tid F. The fork reads the base as of F.
- `fork_base_txn`: the proof of the base (section 2).
- `fork_branch`: the branch id of the overlay (section 6).
- `fork_base_blob_dir`: the blob directory of the base, when it is not `blobs/` in the folder of the base. A store does not record its blob directory (`Options::blob_dir`), so the fork records it for its base. The Plone scenario `zoe` keeps its blobs in `var/blobstorage`.

At its creation, the overlay gets `last_tid` F, `next_oid` the next oid of the base, `object_count` the object count of the base at F, and no `pack_watermark`. The count at F is the count of the base less the oids whose first record is after F: the cost grows with the commits after F, not with the base. A fork never copies a record of the base.

A fork of a fork is a fork whose base is a fork. The open follows the rows level by level.

### 2. The open of a fork, and what it refuses

An open of a folder with `fork_base` opens the base first, read-only, with the shared lock (section 3), then the overlay. The base folder of a fork of a fork opens the same way. The open refuses the fork, with the error `Fork` (section 12), when:

- the base is missing at its path;
- the base was packed after F: its `pack_watermark` is later than F. A pack at a tid before F or at F removes no record that the fork reads;
- the base is not the base: the transaction row of the base at F is missing, or its proof differs. The proof is the xxh3-64 hash of F and of the user, the description and the extension of that row. Pack changes the oid count of a row, so the proof leaves it out;
- the base was not closed cleanly, or its log holds commits that are not folded: a read-only open cannot repair it. The message says to open the base once with a writer;
- the base has a format that this build does not open. This refusal alone is the error `Format`, with the path of the base; `zoe migrate` on the fork gives `Fork`.

A base that moved on is not refused: the commits after F stay out of every read of the fork, but for the namespaces (section 5). A copy of the base is the base: it has the same row at F.

A fork is made in two ways:

- **From a folder**: `zoe fork BASE FORK [--at TID] [--base-blob-dir DIR]` and `zoe.fork(base, path, *, at=None, base_blob_dir=None)` open the base read-only with the shared lock, take F as the newest tid at or before `at` (the last tid without it), and write the new folder. A base of a pack watermark later than `at` is refused. The new folder must be missing or empty.
- **From an open storage**: `zoe.Storage.fork(path, *, durable=True)` forks the store of the storage at its last tid, in the process. The fork shares the open base, so it takes no lock of the base. The base stays open and can commit: the fork reads it as of F, and each pack of the base stops at F while the fork is open. The rows name the folder of the base, so the folder of such a fork opens later from its folder, when the base is closed.

### 3. The lock of the base

The base open of a fork takes a shared `flock` on the lock file of the base. A writer takes the exclusive one, as before. So:

- many forks read one base at the same time, in one process (a stack of test layers) and in many (measured with two processes);
- a writer open of the base fails with `Locked` while a fork holds it, and a fork open fails with `Locked` while a writer holds the base;
- a fork cannot read a base that a `zoe serve` or an instance holds. `zoe replay` and the rehearsal run on a copy of the store, or on a store that no process holds.

The read-only open of a store that is not a fork keeps the exclusive lock. A fork never writes a byte of its base: the base open writes nothing, and every write of the fork goes to the overlay. The prototype checks the bytes of every file of the base before and after each probe that opens the base through a fork folder.

### 4. Reads through a fork

| Read | What it gives |
| --- | --- |
| `load`, `loadBefore(oid, tid)` | the overlay at `tid` when `tid` is after F and the overlay holds a record before `tid`; else the base at the lower of `tid` and F + 1 |
| `loadSerial(oid, tid)` | the base for a `tid` at or before F, the overlay after F |
| a deletion in the overlay | the deletion: the read does not fall through to the base |
| `history` | the records of the overlay, then those of the base at or before F |
| the iterator, `undoLog`, `undoInfo` | the transactions of the base at or before F, then those of the overlay |
| `lastTransaction` | the last tid of the overlay; F before the first commit of the fork |
| `new_oid` | from the next oid of the base at the creation of the fork |
| `len()` (`object_count`) | the count of the base at F, plus each oid that the overlay writes first |
| `loadBlob` | the blob file of the base, for a record at or before F; the blob file of the overlay after F |
| `current_from`, the pack scan (`record_keys`) | the merge of the overlay and of the base at or before F |
| the text deltas | the deltas of the base at or before F, then those of the overlay |

An oid that the base gave after F can be a new oid of the fork too. The two stores never merge, so the two objects never meet.

### 5. The key spaces without history

- **`sequences`**: a read of a sequence gives the larger end of the overlay and of the base. The first reservation of the fork writes the row of the overlay from that end. The fork never gives a value that the base gave before the open; it can skip values.
- **Durable namespaces**: the overlay holds a namespace whole, or not at all. The first commit of the fork that writes a namespace copies every row of the base namespace into the overlay, in the backend write of that commit, before its own writes. The generation row of the overlay then marks that the overlay holds the namespace. Until then, a read of the namespace reads the base, if the generation row of the base names a tid at or before F: no commit after F wrote the namespace, so its rows are its rows at F. When the base wrote the namespace after F, each read of it fails with `Fork`. So does the first commit of the fork that writes it, alone in its commit batch: the batch checks the generation row of the base before it writes the commit. The copy reads the rows in more than one read, and checks the generation row again after the last one, so it never mixes rows of F with later rows. A commit of the base between the two checks fails the batch, and the store of the fork halts as after any failed write. A deleted key of a copied namespace is absent from the overlay, so a read of it does not fall through.
- **Ephemeral namespaces**: the same copy at the first write. An ephemeral namespace has no generation row, so the copy also writes the ephemeral marker: the row of the empty key, with the expiry `u64::MAX` and an empty value, and no `kv_expiry` key, so no sweep removes it. Until the copy, a read gives the rows of the base, with their expiries, as of now. The keys of an ephemeral namespace are locks and sessions, and their time is the clock, not a tid.
- **Derivations** (ADR 0064, section 11): the key of a value holds the tid of its record, not the tid of its write. So the fork reads the values of the records at or before F as the base has them now: a value that the base puts or removes after F shows through the fork, unless the overlay holds a value under that key.

The copy writes each row of the namespace once, in the first commit of the fork that writes it. The spike did not measure it for a large namespace, such as the queue of queued indexing after a change of security on a large folder (ADR 0047). A fork at the last tid of a base that no process writes reads every namespace. A fork at an old tid reads the namespaces that the base did not write since F.

### 6. Writes, the branch id, deletions and undo

- The first tid of the overlay is after F: the sequencer of the overlay starts at F. The overlay keeps its own tids, which can repeat tids of the base after F. Section 11 gives what that means for encryption.
- **The branch id.** Each overlay draws a random non-zero `u32` at its creation, different from the branch id of each level below it, and keeps it in `fork_branch`. Each frame that the overlay writes carries it in bytes 4 to 7 of its header: records, blob records, transaction rows, sequence rows, namespace rows, text deltas, intent files, and the frames of its log. A store that is not a fork writes 0. Each read of a frame checks its branch id against the branch id of the store that holds it, as it checks its checksum: another branch id is a corrupt frame of the key space (`CorruptRecord`, `CorruptTxn`, ...). So a file of another store in the folder, such as a segment of the log of a sibling fork, fails its first read. `zoe verify` and Loupe show the branch id of a fork.
- **A deletion** of an object of the base writes a deletion record in the overlay. The object count does not change: the oid keeps a record, as in a store that is not a fork.
- **Undo across F.** The undo log of a fork lists the transactions of the base at or before F, so an undo of a transaction of the base is allowed. It writes into the overlay the records of the base before that transaction. An undo of a blob record of the base copies the blob file of the base into the blob directory of the overlay. It never makes a hard link: the base can be on another file system, and a link changes the base inode.

### 7. The pack of an overlay

The pack of a fork packs the overlay. Its mark reads the graph through the fork, from the root, overlay first, then the base at F. Its sweep reads the record keys of the overlay only, and removes rows of the overlay only:

- the revisions of an oid in the overlay older than its current revision at the pack tid go, as in a store that is not a fork;
- an oid that only the overlay has and that no object reaches goes whole, with its blob files, and the object count drops by one;
- an oid that the base has keeps its newest revision of the overlay at the pack tid, also when no object reaches it. Without that revision, its record of the base would read again;
- the text deltas of the overlay follow the rules of ADR 0060, in the overlay;
- a pack at F or before F removes nothing. The overlay keeps its own `pack_watermark`.

Amendment (ZOE-331): a text delta of the overlay hides the deltas of its key in the base, and a clear delta of the overlay hides the text deltas of its index in the base. So the newest text delta of a key in the overlay stays when the rules of ADR 0060 remove it and the base holds a delta of the key at or before F, and the newest clear delta of an index stays when the base holds a text delta of the index at or before F: without them, a delta of the base would show through the fork again.

No pack of a fork removes or changes a row or a file of the base. The pack of the base stops at F while a fork that shares it in the process is open (section 2). A pack of the base after F, when no fork holds it, makes each fork refuse to open (section 2).

### 8. The text deltas, the text index and the catalog mirror

- **The text deltas** read as of F through the fork (section 4). The overlay writes its own.
- **The text index.** The fork reads the index of the base, read-only, as a read-only open of the base does (ADR 0060, section 10), when that index holds the deltas up to a tid at or before F. The deltas of the base after the tid of the index and up to F, and the texts of the fork, go to the query as staged texts (ADR 0060, section 9). When the index of the base holds deltas after F, or the base has no index, or the staged texts pass the cap of a call, the fork builds an index of its own in `text/` of its folder, from the live texts of its view, at its first text query. That build costs as a rebuild: 196 to 243 s for one million documents (ADR 0060, section 10). A fork at the last tid of a store closed cleanly is in the first case.
  Amendment (ZOE-331, ZOE-372): both cases are built. A fork with no index of its own in `text/` of its folder reads an index of its chain of bases, read-only: the index of the nearest base whose index holds the deltas up to a tid at or before the tid at which the fork reads that base, the lowest fork tid from the fork down to that base (`Store::fork_bases`). Nothing writes the folder of a base. The documents that changed after the tid of that index, in the base up to F and in the fork, get their live texts at the snapshot through the text overlay (ADR 0060, section 13), which stages them on the server for each query: the client sends no text for them. The fork builds an index of its own in `text/` of its folder, from the live texts of its view, at the start of its mirrors, and its queries wait for that build as for a rebuild: when no base holds such an index (none, torn, of other settings, after the bound, before the pack watermark); when the deltas after the tid of the index hold a clear delta of the catalog, or more than 10,000 texts (a text is the text of one rid in one index), the cap of a call at 5 msgpack values for each staged text; when a commit of `zoe.catalog` or `zoe.text` comes after the deltas that the index holds; and when the fork wrote a text of the catalog before the start. The fork also builds an index of its own in the background, while its queries read the index of the base with the text overlay: at the first commit of the fork that writes a text of the catalog; and, when the index of the base lacks deltas of the base up to F, at the first commit of the fork of any kind, or at the start of its mirrors when the fork has a commit already. An index of the base that lacks deltas keeps its tid, and so the cap of pack of the fork, before them: a pack of the fork packs at that tid at most and removes nothing, until the build of the fork takes its own cap at the tid that it reads. A fork with no commit has nothing to pack, so it builds nothing. The build starts at the first commit and not at the first pack, because a pack does not tell the thread of the text indexes that it waits for a cap. The writer of an index commits every 500 ms. So an in-process fork (section 2) made within 500 ms of a text commit on its base gets an index of the base that lacks that commit, and its first commit starts a build: about 255 s on one million documents. The thread opens every catalog of the fork before it starts such a build, so the build delays the open of no other catalog. Until the index of the fork is ready, the overlay holds each text of the catalog that the fork commits, so the cost of a query grows with those texts during the build: about 0.06 ms for each document (ADR 0060, section 13), for a build of about 255 s on one million documents. Then the queries read the index of the fork, whose overlay holds only the commits after its tid, and the next open of the fork reads its own index. The reader of the index of a base reads the one commit that the open checked, and never reloads: a base that a process shares (section 2) commits its index after F too. A read-only fork builds nothing: it reads the index of the base with each later delta, its own included, through the text overlay. On a fork of `catalog-1m` (one million entries, the mode enhanced) at the last tid of its store, `zoe serve` gave the first text answer 4.7 s and 6.0 s after its start in two runs, against 254.6 s and 256.0 s when the base had no index and the fork built its own; the catalog mirror was ready after 31.0 to 32.1 s and 29.2 to 29.8 s, so a `catalog_query` with a text clause answered after about 32 s, against about 256 s.
- **The catalog mirror** of a fork is built from the view of the fork, as the mirror of any store at its open. It shares nothing with a mirror of the base. A catalog of one million entries costs a cold build at the first query of the fork (F17: 60 s); the 200 Documents of the rehearsal took 0.02 s, with no mismatch in the mode `compare`. A test fork (section 9) starts a mirror only when its sites registered a catalog, as any `zoe.Storage` does.

### 9. Forks in memory, on disk, and the test layers

| Fork | Make, open, one commit, close, remove |
| --- | --- |
| on disk, synced | 120 to 144 ms, 89 ms of it to make; about 30 syncs |
| on disk, unsynced | 1.1 to 1.2 ms |
| in memory (`MemVfs`) | 0.39 ms; 2.2 MB of memory while it is open |
| `DemoStorage` | 0.17 ms |

The cost of a fork does not grow with its base: 10,000 and 100,000 objects give the same times. A load of an object of the base through 8 stacked forks costs 5.7 µs, and 0.83 µs on the base.

A fork in memory gives ZODB no path for `loadBlob`, so the test layers use unsynced forks on disk: `durable=False` opens the overlay without a sync of any file or directory. A crash can leave it in any state, and a test throws it away. `zoe.plone.testing` with `install(forks=True)` or `ZOE_PLONE_FORKS=1` makes `stackDemoStorage` stack such a fork of the storage below, when that storage is a `zoe.Storage`, in a new folder of the layer that the close of the fork removes. The other storages keep the `DemoStorage`. On 120 tests of plone.restapi, five levels deep, stacked forks took 12.48 and 12.88 s, and stacked `DemoStorage`s 12.34 and 12.86 s (finding, section 7). The overlays of `zoe.kv` and of the text deltas of a test storage stay (plan, point 4).

Amendment (ZOE-332): a test fork lives in a new folder of the folder of the forks of its process, under `zoe-forks-UID` in the temporary directory, and not in the folder of the layer, so that a test process that dies leaves no fork that the next run does not remove. The process holds a `flock` on the file `lock` of its folder while it lives. Its first fork removes, under the `flock` of the file `.lock` of `zoe-forks-UID`, each folder whose lock no process holds, and the process removes its own folder when it exits. `zoe.testing.fork(storage)` makes such a fork of an open `zoe.Storage` at its last tid, with `Storage.fork(path, durable=False)`, and its close removes the folder. `zoe.plone.testing` stacks these forks, and `zoe.testing.FORK_LAYER` runs each test on one. 200 of them, made and closed one after the other, leave no folder, and the resident memory of the process grows by less than the 2.2 MB of one fork.

### 10. The tools on a fork

- `zoe verify` on a fork checks the overlay, every frame with its branch id, and the link: the base opens, its proof holds, and it was not packed after F. It does not verify the base: `zoe verify` on the base does.
- `zoe scrub` scrubs the overlay only.
- `zoe pack` packs the overlay (section 7). `zoe pack --dry-run` reports for the overlay.
- `zoe backup` refuses a fork with `Fork`: a backup of the overlay alone does not restore. `zoe convert --to-data-fs` reads through the fork, so it writes the whole view of the fork, the base at F and the overlay, into one `Data.fs`. That is the way to keep a fork whole.
- `zoe migrate` on a fork migrates the overlay only. It never writes the base: a base of an older format must be migrated first, by its owner.
- Loupe opens a fork as it opens a store, with the shared lock of the base, and shows the fork rows.
- `zoe serve` serves a fork folder as any store: it holds the shared lock of the base while it runs.

### 11. A fork of an encrypted base (constraints for ZOE-325)

- The overlay can write a record under a key `(oid, tid)` that the base also holds: an old fork commits at tids that the base reaches after F, and two forks of one base commit at the same tids. Under one data key, a nonce made from the key of a frame then repeats with another plaintext. So the overlay of an encrypted base has a data key of its own, wrapped by the key-encryption key of the base, or each nonce holds enough random bits for a birthday bound over all the stores of one key. The branch id is 32 bits and not unique: it is not nonce material.
- A fork of an encrypted base is encrypted. Each copy of data of the base into the overlay seals it under the key of the overlay: the copy of a namespace, an undo across F, the copy of a blob file.
- The open of a fork needs the keys of each level: the base, then the overlay.
- The fork rows of `meta` are not secret: they name a path, a tid, a hash and the branch id.

### 12. Names and errors

- The subcommand `zoe fork BASE FORK [--at TID] [--base-blob-dir DIR]` makes a fork and prints its fork tid. Deleting the folder of a fork discards it.
- `zoe.fork(base, path, *, at=None, base_blob_dir=None)` makes a fork through the read-only open of `base`, and returns the fork tid as 8 bytes.
- `zoe.Storage.fork(path, *, durable=True)` makes a fork of the open storage at its last tid, and returns the storage of the fork, of the class of the storage.
- `zoe.Storage(path)` and `<zoe>` with `path` open a fork folder as any store folder. No key of `<zoe>` is new: the rows name the base. A `blob-dir` applies to the blobs of the overlay.
- `zoe.plone.testing.install(forks=True)` and `ZOE_PLONE_FORKS=1` (ZOE-332).
- Amendment (ZOE-332): `zoe.testing.fork(storage)` makes a test fork of an open `zoe.Storage` at its last tid (section 9), and returns its storage, of the class of the storage. `zoe.testing.FORK_LAYER` is a layer of zope.testrunner: its `storage` is the store of the layer and its `db` a database on it, and its tests each run on test forks of `storage`. The signature is `install(zeo=None, text=None, forks=False)`. `ZOE_PLONE_FORKS` takes `1`, `0` or an empty value; another value raises `ValueError`.
- The error `Fork` of the core, a `StorageError` in Python, names the fork, the base and the cause: the base is missing, packed after F, not the base, not closed cleanly, or a namespace of the base changed after F; and `zoe backup` of a fork.

### 13. The cards

The plan splits the forks into ZOE-330 (the overlay store, `zoe fork`, the open in both modes), ZOE-331 (the namespaces, the sequences, the text deltas and the mirrors of a fork, and the tools), ZOE-332 (the test layers) and ZOE-333 (the rehearsal). This record splits ZOE-330 and ZOE-331 in another way:

- **ZOE-330**: the overlay store, both ways to make a fork, the open paths and their refusals, the lock of the base, the branch id, the sequences and the namespaces (section 5), `zoe fork`, `zoe.fork`, `zoe.Storage.fork`. The pack of a fork fails with `Fork`.
- **ZOE-331**: the pack of an overlay (section 7, red zone `pack/`), the text index of a fork, the mirror of a fork, and the tools (section 10).

The reasons: the namespace rule is a part of the read path of the overlay (about 150 lines of the prototype). Every Plone site with a backend of `zoe.plone` has a durable namespace, so the interim refusal of ZOE-330 (plan, point 5) would refuse them all, and ZOE-339 (replay), which waits only for ZOE-330, would not run on them. The pack of an overlay is not on the path of a rehearsal or a replay: those forks live for one run. ZOE-332 and ZOE-333 wait for ZOE-331 in both splits, so the path to G1 does not change.

## Consequences

- F24 is a store folder that names its base. Discarding a fork is deleting its folder. A fork costs about 2 MB of disk at its creation and grows with its own writes; the rehearsal fork took 8.3 MB after its upgrade, over a base of 29 MB.
- A base cannot take writes while a fork of another process reads it. The rehearsal and the replay of a production store run on a copy. A fork of a live store over the wire is not possible.
- In the process, a fork of an open storage works while the storage commits. Its namespaces then fail their reads once the base writes them, until the fork writes them itself.
- A fork at an old tid reads the records, the blobs and the text deltas of that tid, and the sequences and namespaces of now, for those that the base did not change since F. Its other namespaces fail their reads.
- Every read of a frame checks one more field. A store of format 4 that ZOE-327 migrates keeps the branch id 0 in every frame, and 0 is the branch id of a store that is not a fork.
- A test fork is as fast as a `DemoStorage` to within about 1 ms per test, and gives the test real ZOE semantics: the namespaces, the sequences and the text deltas of the fork are those of a store.
- The read-only open of a store that is not a fork still takes the exclusive lock.
- `crates/zoe-core/CLAUDE.md` gets the invariants: a fork never writes its base; a pack of a fork removes rows of the overlay only; each frame carries the branch id of its store.

## Alternatives

- **A fork of a live base**: redb's `SingleWriter` lets read-only processes open a database that one writer holds. The `OsFile` of ZOE would need the lock methods of redb's file backend, the fork would need the log of the writer, which is in no table until the fold, and the pack of the writer would need a pin of F that crosses processes. No card names it, and a copy serves the rehearsal and the replay.
- **A fork over a server**: the base read through `loadBefore` of a `zoe serve`. A wire client in the core, which ADR 0035 keeps out.
- **Only forks at the last tid of a base that no process writes**: simple, but `zoe fork --at` of the specification then fails for every store with a namespace.
- **A refusal of every base with namespaces**: the interim rule of the plan. It refuses every Plone site with a backend of `zoe.plone`.
- **A tombstone for each key**: an overlay row per deleted key with a flag, and reads that merge the overlay and the base key by key. A new flag, a merge in every scan, and still no answer for a base that changed the namespace after F. The copy holds the namespace whole and needs no flag.
- **Empty namespaces in a fork**: the moved registry of `zoe.plone` reads as missing, and the site does not run.
- **The depth of the fork as its branch id**: two siblings get the same id, so a file of one in the folder of the other passes the check.
- **The branch id 0 everywhere**: the fork rows of `meta` alone say that a store is a fork, and no read checks a frame. The field of ADR 0020 stays unused.
- **A store id row in every store** as the proof of the base: a random id at the creation, kept by copies. It needs a new row in every store, and the transaction row at F proves the same for a fork.
- **Forks in memory for the test layers**: 0.39 ms, but ZODB gets no blob path. A fork that kept its blob files on disk and its database in memory needs a third kind of folder.
- **Synced forks for the test layers**: 120 ms or more per test.

## What format 5 declares

Numbers in `meta` are 8 bytes big-endian, as the other rows of `meta`; the fields of a frame header are little-endian (ADR 0020). No new table, tag or flag.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without forks |
| --- | --- | --- | --- | --- | --- |
| `meta` `fork_base` | the UTF-8 text `fork_base` | the path of the folder of the base, UTF-8, no terminator: absolute, or relative to the folder of the fork | not a frame | written once, in the backend write that creates the overlay; never changes; only in a fork | refuses to open the store with `Format`: the store is a fork, and this build has no forks |
| `meta` `fork_tid` | `fork_tid` | F, a `u64`, 8 bytes big-endian; 0 for a fork of an empty base | not a frame | with `fork_base` | the store is refused at `fork_base` |
| `meta` `fork_base_txn` | `fork_base_txn` | the xxh3-64 hash, seed 0, as a `u64`, 8 bytes big-endian, of: F as 8 bytes big-endian, then for the user, the description and the extension of the transaction row of the base at F, in this order, the length as a `u64` of 8 bytes big-endian and the bytes; 0 when F is 0 | not a frame | with `fork_base` | the store is refused at `fork_base` |
| `meta` `fork_branch` | `fork_branch` | the branch id of the overlay, a `u64` of 8 bytes big-endian whose value is 1 to 2^32 − 1 | not a frame | with `fork_base` | the store is refused at `fork_base` |
| `meta` `fork_base_blob_dir` | `fork_base_blob_dir` | the path of the blob directory of the base, UTF-8, no terminator, absolute | not a frame | with `fork_base`, only when the blob directory of the base is not `blobs` in the folder of the base | the store is refused at `fork_base` |
| the branch id of a frame | bytes 4 to 7 of the header of every frame | a `u32` little-endian: 0 in a store without `fork_branch`; the value of `fork_branch` in each frame of an overlay, in its tables and in its log | the checksum covers it, as before | in each frame that an overlay writes | each read of a frame checks it: a branch id other than 0 is a corrupt frame of its key space (`CorruptRecord`, `CorruptBlob`, `CorruptTxn`, `CorruptSequence`, `CorruptKv`, `CorruptText`) |
| the ephemeral marker | a row of `kv_ephemeral`: the length of the namespace name, the name, and the empty key | a frame, tag 7, codec 0, previous serial 0, the branch id of the overlay; payload: the expiry `u64::MAX` as 8 bytes little-endian, then an empty value; no key in `kv_expiry` | tag 7, no flag | in an overlay only, in the backend write of the first commit of the fork that writes the ephemeral namespace, after the copy of the rows of the base; a sweep never removes it | it never reads one: the overlay that holds it is refused at `fork_base`; in a store that is not a fork, `zoe verify` reports the row |
| the generation row of a durable namespace in an overlay | the existing row with the empty key (ADR 0043) | unchanged: the tid of the last commit that wrote the namespace, `u64` little-endian | tag 8 | in the first commit of the fork that writes the namespace | no change: it is the generation row of the format |
| `meta` `last_tid`, `next_oid`, `object_count` of an overlay | unchanged | unchanged; at the creation: F, the next oid of the base, the object count of the base at F | not frames | at the creation of the overlay | the store is refused at `fork_base` |

The meaning of the generation row of a durable namespace grows: in an overlay, it also marks that the overlay holds the whole namespace. Its bytes do not change.

A store of format 4 that `zoe migrate` moves to format 5 gets no fork row and keeps the branch id 0 in every frame. A build of format 5 before ZOE-330 refuses a store with `fork_base`, and a frame with a branch id other than 0, as the last column says. ZOE-330 removes these refusals.
