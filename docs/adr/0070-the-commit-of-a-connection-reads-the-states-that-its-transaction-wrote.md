# 0070. The commit of a connection reads the states that its transaction wrote

Status: accepted. The human chose this fix on #845 (option B of the findings). Card ZOE-382. This record changes the behaviour of `ZODB.Connection.Connection` in each process that opens a ZOE storage, as the early locks (ADR 0044, part B) and the read sets (ADR 0068, section 1) do. It adds no public Python API, no key of a configuration, no message of the ZEO port, and declares nothing in ZOE format 5. Amended by its section "Amendment (ZOE-410)": the end of each commit makes a ghost of each blob that the commit stored, also without a savepoint.

## Context

The defect is in ZODB: in `Connection` together with `MVCCAdapterInstance`. ZOE plays no part in it. ZODB 6.0 to 6.5.1 and the main branch of ZODB have it, on each storage under ZODB's `MVCCAdapter`: `MappingStorage`, `FileStorage` and `zoe.Storage` give the same results.

1. With a savepoint in the transaction, `Connection.commit` takes one more savepoint, and `savepoint()` ends with `cacheGC()`. Each object that a savepoint stores becomes up to date in the cache, so the garbage collection of the cache can make a ghost of an object that the transaction wrote. The state of that ghost is then only in the savepoint storage, a `TmpStore`.
2. `_commit_savepoint` stores the changes from the savepoint storage into the storage, switches the connection back to the normal storage, and closes the savepoint storage at its end.
3. From then until `afterCompletion`, the connection loads a ghost through `MVCCAdapterInstance.load`, at the snapshot from before the transaction. `MVCCAdapterInstance.tpc_finish` does not move that snapshot, and the instance that commits gets no invalidation of its own commit.

So a data manager that reads a persistent object of the connection in its `commit`, `tpc_vote` or `tpc_finish`, after the commit of the connection, gets:

- for a new object, `ReadConflictError ... object deleted`, or `POSKeyError` before the `tpc_finish` of the storage. After the `tpc_finish` of the storage, the commit is durable, but `transaction.commit()` raises a `ConflictError`. A caller that retries on it, as the Zope publisher does, runs the work a second time.
- for a changed object, its state from before the transaction, with no error. When the read comes before `Connection.tpc_finish`, `tpc_finish` gives that stale state the serial of the commit, and the next commit of the connection writes the stale state with no conflict: the change is lost. When the read comes after it, the stale state stays in the cache until a write of the object raises `ConflictError`.

The commit also makes a ghost of each blob that it stores, so a read of that blob after the commit of the connection meets the same snapshot.

The reproducer, in short: a database on `MappingStorage` with a cache of one object. A transaction adds a new object and changes an object `x` from `a = 1` to `a = 2`, takes a savepoint, makes the cache drop both, and joins a data manager that reads them in its `tpc_finish`. The new object raises `ReadConflictError` after the commit is durable. The changed object gives `a = 1`, and the next commit of the connection stores `a = 1`. The tests of `python/zoedb/tests/test_zoe_commit_reads.py` hold the cases of the reproducer.

Where it shows: `QueueTM.tpc_finish` of CMFCore calls `IndexQueue.commit()`, which reads the site manager. PluggableAuthService takes a savepoint while `addPloneSite` replaces the user folder. A transaction that creates a Plone site and its content, on a database with the default cache of 400 objects, fails at its commit with `ReadConflictError` on the new site manager when it changes more than about 400 objects after its last savepoint. 23 tests of the security backend of `zoe.plone` (ADR 0061) failed so with `ZOE_PLONE_BACKENDS=locking,versioning`: each test makes its site in a database with the default cache. The versioning backend takes no savepoint at a save (ADR 0069), so the savepoint of the commit stores more objects than with the stock tools of CMFEditions, and the site manager falls out of the 400 newest. A site that `plone.recipe.zope2instance` configures has a cache of 30,000 objects, and meets the defect only in a larger transaction.

ZODB issue 402 and its pull request 435 have the same root. That pull request keeps the savepoint storage readable only while `_commit_savepoint` runs. With it, the reproducer gives the same results.

ZOE carries the fix so that the processes of ZOE are correct now, without a change of the tests of the backends or of a cache size, until a release of ZODB holds a fix (section 5). The human chose not to file an upstream issue now, and not to change CMFCore.

## Decision

### 1. What the fix changes

`zoe.zodb` replaces seven methods of `ZODB.Connection.Connection`:

- `_commit_savepoint` keeps the savepoint storage open. It gives the savepoint storage a close that does nothing, then runs the stock method, which stores the changes into the storage. The connection keeps the savepoint storage until the end of the commit.
- `setstate` loads each object whose oid the kept savepoint storage holds from that storage, but a blob. It runs the stock method with the savepoint storage as the storage of the connection. A blob loads as before: the commit gave its file to the storage, so the savepoint storage holds its pickle without its file.
- `get` and `__getitem__` read an oid that the kept savepoint storage holds from that storage, in the same way. ZODB makes `__getitem__` the stock `get`, so the fix replaces both. `WeakRef` of `persistent` calls `__getitem__`. So an object that the transaction created, and that left the cache, loads by its oid.
- `tpc_finish` runs the stock method and closes the kept savepoint storage. When the commit kept one, it then makes a ghost of each blob of the savepoint storage that loaded in the commit, and runs the poll part of the stock `newTransaction`: it polls the invalidations of the storage and drops them from the cache. It does not call `newTransaction`. The snapshot of the connection then holds its own commit, so a data manager after the connection reads the committed states, also of a blob and of an object that the vote resolved. A commit without a savepoint polls no more than before. For an object that the garbage collection of the cache makes a ghost, the defect needs a savepoint. For a blob, it does not (see below).
- `tpc_abort` and `abort` close the kept savepoint storage, then run the stock method. The stock method can load an object again, a persistent class, and must not read the savepoint storage of a commit that failed.

The kept savepoint storage serves a read only while the connection is in a transaction: after `_tpc_cleanup`, `_needs_to_join` of the connection is true, and the methods read as the stock methods do.

The early locks (ADR 0044, section B2) change in two places:

- The load of a hot object whose state the kept savepoint storage holds takes no intent lock: that state is the write of the transaction, not a record of the store.
- After `Connection.tpc_finish`, an object that the transaction committed loads without an intent lock until the end of the transaction, with the stock load, at the snapshot of the connection. When the commit kept a savepoint storage, that snapshot holds the commit. The `tpc_finish` of the storage released its lock, so another transaction can hold it: a request would wait after the commit is durable. And the serial of the grant is the serial from before the commit. `LockingConnection.tpc_finish` keeps the committed oids, and the end of the transaction drops them. The end also makes a ghost of each object that loads so, and the next transaction loads it again with the lock. Another hot object loads as before.

A blob that loads in the commit, before `Connection.tpc_finish`, gives its file from before the transaction: the commit gave the new file to the storage, and the savepoint storage has it no more. A new blob raises `ReadConflictError` there. The stock `tpc_finish` then gives the old file the serial of the commit, so in stock ZODB the next transaction of the connection reads the old file, and a write that appends to it loses the change of the commit. The ghost at the end of `tpc_finish` loads the blob again, at the commit.

A commit without a savepoint has the defect for each blob that it stores too. The stock `_store_objects` makes a ghost of each blob that it stores. A data manager after the connection that reads such a blob in its `commit` or `tpc_vote` gets the file from before the transaction, or `ReadConflictError` for a new blob. The stock `tpc_finish` gives that old file the serial of the commit, so the next transaction of the connection reads the old file, and a write that appends to it loses the change of the commit, with no conflict. A read in its `tpc_finish` gives the old file with its old serial, and a write of the blob in a later transaction raises `ConflictError`. Stock ZODB on `FileStorage` does the same. The amendment (ZOE-410) fixes it.

A read in the commit, before `Connection.tpc_finish`, of an object that the vote resolved gives the state that the transaction wrote, before the resolution: the client knows the resolved state only after the `tpc_finish` of the storage. Stock ZODB gives the state from before the transaction there. The commit that caused the conflict came before the vote, so the poll at the end of `tpc_finish` gets its invalidation, and the cache drops the state of the read.

### 2. Which connections

`zoe.Storage`, at each open, read-only too, and so each fork, and `zoe.zeo.ClientStorage`, in both modes, call `zoe.zodb._install_commit_reads()` when they open, before `install()` of the early locks. It puts the methods on `Connection` once per process, under the lock of the other installs of `zoe.zodb`. It keeps the methods that it finds on `Connection`, so a patch that another package made before stays in the chain, as `install()` and `install_read_sets()` do. It puts `_commit_savepoint` last: a commit on another thread that keeps its savepoint storage then runs the methods that close it. From then on, each connection of the process has the fix, also a connection of another storage: the defect is in ZODB, and a process that opens a ZOE storage gets the fix for all its databases.

The fix applies only to a connection on ZODB's `MVCCAdapter`, whose normal storage is an `MVCCAdapterInstance`: each storage that does not implement `IMVCCStorage` itself, as `zoe.Storage`, `zoe.zeo.ClientStorage`, `ZEO.ClientStorage`, `FileStorage`, `MappingStorage` and `DemoStorage`. A storage that implements `IMVCCStorage` keeps the stock methods: its snapshot is its own, and ZOE does not test it. A historical connection does not commit.

The fix applies only to a connection whose class takes each of the seven methods from `Connection`. A class that replaces one with its own can skip the fix in it: its commit keeps no savepoint storage, and it keeps the stock reads. `ZODB.Connection.Connection` and `zoe.reader.Connection` replace none. `LockingConnection`, the class of the early locks for a program that gives `DB` its `klass`, has its own `setstate` and `tpc_finish`, which call the methods that `install()` found on `Connection`. A ZOE storage installs the fix before `install()`. So once a ZOE storage with hot classes opened in the process, and ran `install()`, these are the methods of the fix, and `install()` put the same functions on `Connection`: `DB(klass=LockingConnection)` gets the fix. Before that, the methods of `LockingConnection` are not those of `Connection`, and its connections keep the stock reads. A program that calls `install()` itself before a ZOE storage opens puts the early locks on `Connection` before the fix: the methods of `LockingConnection` then skip the fix, and its connections keep the stock reads.

Why the fix is safe:

- The poll at the end of `tpc_finish` is the poll of `newTransaction` at `afterCompletion`, earlier, in the same thread. Between the two, only the `tpc_finish` of the data managers after the connection runs. `afterCompletion` then polls again, which changes nothing unless another commit came meanwhile. With an explicit transaction manager, `afterCompletion` does not call `newTransaction` and the next `begin()` does: the fix moves the snapshot at the end of the commit, and `begin()` moves it again.
- The loads from the kept savepoint storage give the states that the transaction stored. The storage commits them unchanged, unless the vote resolves a conflict (section 1).
- The commit keeps one temporary file, and its directory of blob files, open a few steps longer. It closes them at the end of `tpc_finish`, or at `tpc_abort` or `abort` when the commit fails.
- The fix does not call `newTransaction` in the commit, so its patches run only at the end of the transaction, as without the fix. There, `newTransaction` or `afterCompletion` of the early locks releases the intent locks of the connection and makes ghosts of its hot objects, and `newTransaction` of the read sets draws the sample of the next transaction. In the commit, the hot objects that the transaction committed stay in the cache, and a data manager after the connection reads them without a request of a lock. A committed hot object that the cache made a ghost loads without a lock (section 1).
- The suites of ZODB and ZEO in `just conformance` run with the fix in place, because the first ZOE storage of the run installs it.

### 3. The versions of ZODB

The fix knows the releases of ZODB whose code it read: 6.0, 6.0.1, 6.1, 6.2, 6.3, 6.4, 6.5 and 6.5.1. Their `Connection.py` and `mvccadapter.py` are the same in the parts that the fix replaces and reads: 6.0 and 6.0.1 differ from the others only in the format of two strings, and 6.4, 6.5 and 6.5.1 hold the same two files byte for byte. The main branch of ZODB is the same as 6.4 there.

`_install_commit_reads()` reads the version of ZODB from its metadata, with `importlib.metadata`, and compares it with these releases as text. For another version, a new patch release or a pre-release too, or when the metadata does not give the version, it changes nothing and logs one warning on the logger `zoe.zodb`, which names the version, the known releases and this record. So an unknown ZODB behaves as stock ZODB, with the defect, and the fix never runs on code that it did not read.

The tests of `zoe.zodb` run on the ZODB of `python/uv.lock` (6.5.1), and the Plone suites on the ZODB of the Plone instance (6.2). A test fails when the installed ZODB is not a release that the fix knows, so a lock file that moves to a new release of ZODB fails until a card reads that release (section 5).

### 4. No public name

The fix adds no public Python API: `_CommitConnection` and `_install_commit_reads()` are private names of `zoe.zodb`. A program does not call them: a ZOE storage does.

### 5. How ZOE takes the fix out

When a lock file moves to a new release of ZODB, the test of section 3 fails. The card reads the `Connection` and the `MVCCAdapterInstance` of that release:

- When the release has the defect and the same code in the parts that the fix replaces and reads, the card adds the release to the releases of the fix.
- When the release has a fix of the defect, the card changes `zoe.zodb` so that `_install_commit_reads()` changes nothing and logs nothing on that release and the releases after it. The tests of the reads must then pass on that release without the fix of ZOE.
- When the lowest release of ZODB that ZOE supports has a fix, a card removes `_CommitConnection`, `_install_commit_reads()` and their calls, and this record becomes superseded.

## Consequences

- With `ZOE_PLONE_BACKENDS=locking,versioning`, the 24 tests of `test_security` of `zoe.plone` pass, with `test_security_index.py` unchanged and the default cache.
- A process that opens a ZOE storage commits differently from stock ZODB in the window of the context, for all its databases.
- The fix depends on private parts of ZODB: `_commit_savepoint`, `_savepoint_storage`, `_normal_storage`, `_storage`, `_needs_to_join` and `_cache` of `Connection`, the stock `setstate` and `get`, which load through `_storage`, the poll part of the stock `newTransaction`, and `index` and `close` of `TmpStore`. The check of section 3 bounds that.
- Each commit with a savepoint, on `MVCCAdapter`, polls the invalidations once more. A commit without a savepoint does not.
- The ghost of a blob at the end of `tpc_finish` closes each file of that blob that is still open. A data manager that opens a blob that the transaction wrote in its vote, and reads the file in its `tpc_finish`, gets a closed file. It read the file from before the transaction in any case.
- What the fix leaves as stock ZODB does: before `Connection.tpc_finish`, a read of a blob that the transaction wrote gives the file from before the transaction, or `ReadConflictError` for a new blob, and a read of an object that the vote resolved gives the state that the transaction wrote, not the resolved state. After a commit without a savepoint, the snapshot moves at `afterCompletion`, as in stock ZODB, so a data manager after the connection that reads an object that its vote resolved gets the state from before the transaction. After a commit without a savepoint, a read of a blob that the commit stored, in the `tpc_finish` of a data manager after the connection, gives the file from before the transaction with its old serial, and a write of the blob in a later transaction raises `ConflictError` (the amendment, ZOE-410). A connection whose class replaces a method of the fix keeps all the stock reads (section 2).

## Alternatives

- **An upstream fix in ZODB** (option A of the findings): the fix for every user of ZODB, with a release that ZOE does not control. The human chose not to file it now. Section 5 takes the fix of ZOE out when a release holds one.
- **No read in `QueueTM.tpc_finish` of CMFCore** (option C): it removes one trigger, and the stale read stays for every other data manager that reads in the commit.
- **A larger cache in the test databases of the security backend**: it hides the defect in the tests, and a site still meets it in a larger transaction. The human refused it.
- **A savepoint storage that stays readable only while `_commit_savepoint` runs**, as ZODB pull request 435 does: with it, the reproducer gives the same results.

## Amendment (ZOE-410): the blobs of a commit without a savepoint

Status: accepted. Card ZOE-410 (#880), from the review of ZOE-382 (#845). It adds no public Python API and no key of a configuration. It changes `tpc_finish` of section 1, for the blobs of every commit.

Section 1 makes a ghost of a blob at the end of `tpc_finish` only when the commit kept a savepoint storage. A commit without a savepoint kept the defect for each blob that it stored: a data manager after the connection that read the blob in its `commit` or `tpc_vote` got the file from before the transaction, the stock `tpc_finish` gave that file the serial of the commit, and an append in the next transaction lost the change of the commit with no error.

1. **The ghost.** Before the stock method, `tpc_finish` keeps the oids of `_modified` and `_creating` of the connection whose object in the cache is a `Blob`. After the stock method, it makes a ghost of each, with or without a savepoint. `_commit_savepoint` adds each oid of the savepoint storage to `_modified`, so the blobs of a kept savepoint storage are among them: this ghost replaces the ghost of section 1. When the commit kept a savepoint storage, `tpc_finish` then closes it and polls, as section 1 says. Amendment (ZOE-503): `tpc_finish` closes the savepoint storage right after the stock method, then makes the ghosts, then polls.
2. **No poll.** A commit without a savepoint does not poll, and the snapshot of the connection moves at `afterCompletion`, as in stock ZODB.
3. **What a read gives.** A read of the blob in the commit, before `Connection.tpc_finish`, gives the file from before the transaction, or `ReadConflictError` for a new blob, as before. The ghost drops the serial of the commit that the stock `tpc_finish` gave to the old file, so the next transaction of the connection loads the committed file, and an append keeps the change of the commit. A read in the `tpc_finish` of a data manager after the connection comes after the ghost and before the poll: without a savepoint, it gives the old file with its old serial, as in stock ZODB, and a write of the blob in a later transaction raises `ConflictError`. So no committed change of a blob is lost with no error.
4. **Which connections.** Those of section 2: a connection on ZODB's `MVCCAdapter` whose class takes the seven methods from `Connection`. Another connection keeps the stock behaviour and the defect.
5. **The costs.** Each commit of such a connection looks up each oid of `_modified` and `_creating` in the cache once more, as the stock `tpc_finish` does once. The ghost of a blob closes each file of that blob that is still open (consequences): this now holds for the blobs of every commit.

The tests of `python/zoedb/tests/test_zoe_commit_reads.py` hold the case on `zoe.Storage`, through `zoe serve` with the native client, and on `FileStorage` with the fix: a data manager after the connection reads the blob in its `commit`, `tpc_vote` or `tpc_finish`, and the append of the next transaction gives `two+three`, or its commit raises `ConflictError` and the blob holds `two`, never `one+three`.

### Alternatives of the amendment

- **A poll at the end of every commit**, as with a savepoint: a read in the `tpc_finish` of a data manager after the connection would then give the committed file. It adds a poll to each commit, and moves the snapshot in the commit of a transaction without a savepoint, which stock ZODB does not do. Not taken: the `ConflictError` of a later write already keeps the change.
