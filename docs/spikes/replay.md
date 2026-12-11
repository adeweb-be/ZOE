# Finding: zoe replay, the read set of a transaction and the record of a conflict

Card ZOE-326; requirement F35 ("Commit forensics"), the gate item G6 of phase 7, the sections "Modes and the resolution log" and "Naming" of the specification, ADR 0042 (the resolution log), ADR 0063 (forks), the draft of ADR 0065 (encryption at rest, pull request #744), and the rows Q2, Q4 and Q6 of the plan of phase 7. The prototype and its scripts are on the branch `spike/ZOE-326` at [`1d38da9c`](https://github.com/adeweb-be/ZOE/tree/1d38da9c07db98d8bf9ff390d14e996cc163fd1d), not for merge. The decision that follows is ADR 0068 (proposed).

**Verdict.** The client knows the read set, and a mark in the ring of the pickle cache of a Connection gives it whole: each object that the transaction read, from the cache or from the storage, with its serial. The read set goes in the transaction extension, with no change of the wire or the format. The server writes the record of a conflict at the vote, into a file beside the store: the staged pickles with their serials, what the tiers did, the read-current oids, the read set, and a fork tid at which each staged oid has the serial that the vote met. On four B5 runs of `edit` with the read sets on, a replay on a `DemoStorage` over the kept store at the fork tid, in the order of the vote, raised again every conflict of the runs with the same oid and class: 1,072 of 1,072. A transaction that ends in a conflict leaves no tid, and one commit beats several transactions, so an operator names a conflict by the id of its record. The records are large: about 235 KB for a save of `edit`, because they hold every staged pickle.

**The numbers, in short.**

- **The replay.** Four B5 runs of `edit` on `zoe-native` with every transaction sampled, two with steps of 4, 16 and 32 users and two at 32 users: the probe saw 363, 344, 173 and 192 conflicts, the server wrote as many records, and the replay raised each of the 1,072 conflicts again with the same oid and class. 882 are of the side `client`: 865 `IOBucket`s that tier 1 left undecided and that ZODB's resolver refused with "Conflicting changes", 12 `OOBucket`s, 3 `OFS.Application.Application`s and 2 `Assignment`s of a portlet. 190 are of the side `server`: 152 refusals of tier 1, 125 of them on an `IIBTree`, and 38 `ReadConflictError`s. The replay of a record took 3.3 to 4.3 ms on average.
- **The cost in the client.** The walk of the cache at `tpc_begin` took 1.6 to 1.8 ms at the median and 2.2 to 3.7 ms on average for each sampled transaction that reached it, with 7,700 to 8,900 live objects in the cache at the median. A successful operation of `edit` made 2.2 to 2.3 votes, so the walks cost about 5 to 8 ms for each operation, against a Zope CPU of about 220 to 240 ms for each operation. The runs with the read sets on and off do not separate this cost from the noise of the machine: at 32 users, the Zope CPU of an operation was 231.7 and 238.0 ms with the read sets and 219.0 and 236.0 ms without, a difference of 7.4 ms on the means, less than the 17 ms between the two runs without.
- **The size of the read set.** About 500 pairs at the median, 544 at most: 8,016 to 8,048 bytes in the row at the median, where the extension without it holds 6 bytes. With zlib, 1,697 to 1,704 bytes. It adds 10.5 to 10.9 % to the bytes of the records of an average commit of the runs (69.8 to 73.6 KB), and more than the records to the half of the commits that write less than 2.5 KB.
- **The size of a record of a conflict.** 235 to 240 KB at the median, 281 KB at most: 125 to 134 staged pickles at the median, each in base64. 85 and 81 MB for the two runs of four minutes of load, 41 and 45 MB for the two runs of two and a half minutes.
- **The id.** On the four runs, 59, 82, 22 and 25 records share their fork tid with another record, and 34, 39, 8 and 17 share both the fork tid and the oid of their conflict. The commit that won does not name a conflict.

## Question

The card asks six questions: who knows the read set, what it records, its cost and the bound of the flag; where the read set goes and its size; what the record of a conflict holds, where it goes, what an encrypted store does with it, and which side records it; what `zoe replay` does; the id of a conflict; the privacy of a read set. Sections 1 to 6 below answer them in that order.

## Method

- **Code.** `main` at `d4084b2c`. The prototype adds:
  - in `python/zoedb/src/zoe/zodb.py`: the rate (`ZOE_READ_SETS`), the mark and `ReadSetConnection`, which `zoe.Storage` and `zoe.zeo.ClientStorage` put on `Connection` when the rate is above 0. `ZOE_READ_SETS_TRACE` names a file of JSON lines: for each sampled transaction at `tpc_begin`, the time of the mark and the walk, the live objects of the cache and the pairs;
  - in `crates/zoe-server/src/protocol/session/replay.rs`, with calls in `transaction.rs` and `vote.rs`: the record of a conflict, which `zoe serve` writes when `ZOE_CONFLICT_LOG` names a file and the transaction sent a read set;
  - `bench/replay/conflicts.py` and the recipe `just bench replay conflicts`: `b5 --read-sets RATE` runs one B5 run with the rate in the environment of each Zope instance and the file of the records in the environment of `zoe serve`, and keeps both files in the folder of the run; `check RUN` replays each record of the run, compares the result with the probe of the run, and measures the read sets in the rows of the kept store.
- **The replay.** `check` runs in the interpreter of the instance of the scenario `zoeclient`, so the classes of Plone import. For each record, it makes a `DemoStorage` over a read-only view of the kept store at the fork tid (`loadBefore` stops at that tid). It stores each pickle with its serial, in the order of the vote, checks the read-current oids, votes and aborts. It keeps the class of the exception, the oid and the class of the object of the conflict that the replay raises.
- **The truth.** The probe of B5 writes each `ConflictError` that a Zope instance met, with the oid and the class of the object (`probe/instance*.jsonl`). The check compares the multiset of (oid, class) of the probe with the multiset of the replay. It does not use the records to find the truth.
- **The runs.** `just bench replay conflicts b5 --read-sets R --stack zoe-native --scenario edit --keep-store`, on the fixture `small`:
  - runs 1 to 4: the steps of B5 (4, 16 and 32 users, 60 seconds each, after a warm-up of 60 seconds at 8 users), in the order R = 0, 1, 1, 0;
  - runs 5 to 8: 32 users for 90 seconds (`--steps 32:90`), after the same warm-up, in the order R = 1, 0, 0, 1, for the cost.

  Then `just bench plone report` on each run, and `just bench replay conflicts check` on each run with the read sets: runs 2, 3, 5 and 8. R = 1 samples each transaction: it gives the size and the replay of all the conflicts, and the upper bound of the cost.
- **Before B5.** A script against `zoe serve` and the native client made four conflicts by hand: a `PersistentMapping` that the client cannot resolve, a bucket whose same key two transactions change, a stale read-current oid, and a bucket in which two transactions add other keys. The server wrote a record for each of the first three, and the replay raised each of the three again. The fourth gave no record.
- **The machine.** Apple M3 Pro, 12 CPUs (6 performance, 6 efficiency), 36 GiB, APFS, macOS 27; CPython 3.13 with the GIL; Plone 6.1.5, Zope 5.14.2, ZODB 6.2, BTrees 6.3, persistent 6.5. macOS has no CPU affinity, so B5 pins nothing. Other builders used the machine during the runs.
- **The code read**: `zoe/zodb.py`, `zoe/zeo/_native.py`, `zoe/storage.py`, `crates/zoe-server/src/protocol/session/`, `crates/zoe-core/src/commit/`, ZODB's `Connection`, `DemoStorage` and `ConflictResolution`, the `pickleCache` of `persistent`, ADR 0042, ADR 0044, ADR 0063, the draft of ADR 0065, `bench/plone`.

## Findings

### 1. Who knows the read set

The server sees the loads of a connection: the misses of the object cache of the Connection and of the client cache. It does not see the reads that these caches answer, which are most of the reads of a warm instance. On B5, a vote of `edit` loads 44 objects from the server on average, and its read set holds about 500. So the client records.

`zoe.zodb` puts the methods of `ReadSetConnection` on `ZODB.Connection.Connection` when a storage with a rate above 0 opens, as it does for the early locks:

- `newTransaction` draws the sample. A sampled transaction puts a mark, a `Persistent` with the reserved oid `0xffffffffffffffff` and the Connection as its jar, into the pickle cache. The cache puts a new object at the newest end of its ring.
- Each access of a persistent object (`_p_accessed`, the load of a ghost, a change) moves the object to the newest end of the ring. So at `tpc_begin`, the objects after the mark are the objects that the transaction read, loaded or changed.
- `tpc_begin` walks the ring (`lru_items`), takes each object after the mark with its `_p_serial`, leaves out the new objects (serial 0), sorts the pairs, and puts them in the extension. Then the mark leaves the cache. `close` and the next `newTransaction` take it out too.

What it misses: an object that the cache turns into a ghost during the transaction leaves the ring, and so the read set; the garbage collection of the cache runs between transactions and at a savepoint. A mark that the cache turns into a ghost loses the start, and the transaction sends no read set: the runs lost none. A read in a second Connection of the same transaction is in the read set of that Connection. The prototype puts the read set in the extension of the transaction, which the Connections share, so the read set of a second Connection would replace the first; the build puts it in the metadata that each Connection gives to its own storage.

The cost is the walk of the whole ring at `tpc_begin`, not of the read set. The trace of the runs with the read sets:

| Measure | Run 2 | Run 3 | Run 5 | Run 8 |
| --- | ---: | ---: | ---: | ---: |
| sampled transactions that reached `tpc_begin` | 3,023 | 2,596 | 1,818 | 1,788 |
| live objects of the cache, median | 8,851 | 7,816 | 7,701 | 7,826 |
| live objects of the cache, p95 | 15,159 | 14,075 | 12,091 | 12,005 |
| the mark and the walk, median | 1.77 ms | 1.77 ms | 1.56 ms | 1.61 ms |
| the mark and the walk, p95 | 5.94 ms | 9.09 ms | 3.64 ms | 3.74 ms |
| the mark and the walk, mean | 3.35 ms | 3.69 ms | 2.20 ms | 2.24 ms |
| votes for each successful operation, in the steps | 2.28 | 2.31 | 2.23 | 2.27 |

The time is the wall time of the code, so it holds the waits for the GIL that the other thread of the instance holds. At the medians, the walk costs about 0.2 µs for each live object of the cache: 1.77 ms for 8,851 objects, 1.56 ms for 7,701. So an operator picks the rate from the live objects of the caches of an instance. Every run sampled each transaction: no run used a rate below 1. A successful operation makes 2.2 to 2.3 votes, so the walks cost about 5 ms for each operation on runs 5 and 8, and 8 ms on runs 2 and 3, against a Zope CPU of about 220 to 240 ms for each operation. A transaction that writes nothing calls no `tpc_begin` of the Connection, so it pays only the draw and the mark.

The runs with the read sets on and off do not separate this cost from the noise of the machine. Zope CPU in ms for each successful operation, and successful operations a second, from `just bench plone report`:

| Run | Read sets | Zope CPU at 4, 16, 32 users | ok ops/s at 4, 16, 32 users |
| --- | --- | --- | --- |
| 1 | off | 209.3, 233.6, 231.5 | 8.1, 7.8, 8.2 |
| 2 | on | 245.9, 225.8, 291.7 | 6.8, 8.1, 6.1 |
| 3 | on | 220.0, 312.5, 352.3 | 7.4, 5.3, 4.8 |
| 4 | off | 218.5, 291.6, 233.5 | 7.8, 6.3, 7.9 |

| Run | Read sets | Zope CPU | server CPU | ok ops/s | p50 | p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 5 | on | 231.7 | 9.91 | 8.1 | 3,613 ms | 5,400 ms |
| 6 | off | 219.0 | 7.65 | 9.0 | 3,336 ms | 4,461 ms |
| 7 | off | 236.0 | 9.95 | 7.9 | 3,702 ms | 5,764 ms |
| 8 | on | 238.0 | 9.86 | 7.9 | 3,828 ms | 5,587 ms |

At 32 users for 90 seconds, the means differ by 7.4 ms of Zope CPU for each operation (3.2 %), less than the 17 ms between runs 6 and 7, which are the same. The steps of 60 seconds spread more: 225.8 to 312.5 ms at 16 users. So the trace gives the cost, and the runs show no cost above their noise.

The flag bounds the cost by the share of the sampled transactions, and a limit of pairs bounds one read set.

### 2. Where the read set goes

The read set goes in the transaction extension, under the key `zoe.read_set`: bytes, 16 bytes a pair (the oid, then the serial), in oid order. The native client sends the extension at `tpc_begin` as a msgpack map, and `zoe serve` pickles it into the transaction row. No run used a stock ZEO server. FileStorage refuses an extension of more than 65,535 bytes (`FileStorageError('too much extension data')`), and so does a `Data.fs` that `zoe convert --to-data-fs` writes (`TooLong`): a read set of 4,000 pairs, 64,000 bytes, stays under it.

On the four runs with the read sets on, each of the 8,153 transaction rows of the runs held one (2,660, 2,252, 1,645 and 1,596). The ranges are over the four runs:

| Measure | Median | p95 | Max |
| --- | ---: | ---: | ---: |
| pairs | 501 to 503 | 520 to 521 | 544 |
| bytes of the read set | 8,016 to 8,048 | 8,320 to 8,336 | 8,704 |
| the same with zlib | 1,697 to 1,704 | 1,838 to 1,888 | 2,161 |
| the extension, pickled | 8,085 to 8,101 | 8,389 to 8,405 | 8,737 |
| the extension without the read set, pickled | 6 | 42 | 42 |
| the bytes of the records of the transaction | 2,486 to 2,541 | 164,138 to 164,913 | 182,992 |

So a sampled row grows by about 8 KB. The records of a commit of the runs hold 69.8 to 73.6 KB on average, and its read set 7.6 to 7.8 KB: the read set adds 10.5 to 10.9 % to the bytes of a commit. Half of the commits write less than 2.5 KB of records (the lock of the edit form, among others) and still read about 500 objects, so their read set is three times their records. The rate bounds the share of the rows that grow; a limit of pairs bounds one read set. The prototype sends no read set over 1,000,000 pairs; the runs met none over 544.

The extension shows in `undoLog`, `undoInfo`, the iterators, a `Data.fs` that `zoe convert --to-data-fs` writes, and the feed, which writes bytes as text through `from_utf8_lossy`: a read set of 8 KB would give 8 to 24 KB of U+FFFD in each sampled message. ADR 0068 leaves the read set out of the feed.

### 3. The record of a conflict

The prototype records in the server, for each transaction that sent a read set. At the vote the server holds what a replay needs: the staged pickles and their serials, the committed serial of each stale oid, the outcome of tiers 1 and 2, the read-current oids. The client holds the pickles and the conflict that it raises, but not what the tiers did, and each instance would keep a file on its own machine.

A record is written:

- at a first vote that fails with a conflict: a refusal of tier 1, a stale read-current oid, a stale new object (the side `server`);
- when a transaction ends after a first vote that listed conflicts and before a second vote passed: the client failed to resolve one of them and aborted (the side `client`). A second vote that fails writes it too, as the side `server`.

The fork tid F is the newest committed serial that the vote met: the conflict raised, the conflicts listed, the results of the tiers. At F each staged oid has the serial that the vote met: a stale oid has its committed serial, at or before F, and an oid that was not stale had no commit between its read and the vote. The last tid of the store after the vote is not that tid: after a failed vote, another commit can come before the server reads it.

On the four runs:

| Measure | Run 2 | Run 3 | Run 5 | Run 8 |
| --- | ---: | ---: | ---: | ---: |
| records | 363 | 344 | 173 | 192 |
| side `client` | 293 | 283 | 142 | 164 |
| side `server` | 70 | 61 | 31 | 28 |
| bytes of the file | 85,076,823 | 80,980,408 | 40,614,055 | 44,520,208 |
| bytes of a record, median | 237,031 | 238,017 | 240,058 | 234,547 |
| bytes of a record, max | 268,806 | 280,533 | 273,654 | 272,277 |
| staged pickles of a record, median | 126 | 125 | 134 | 130 |
| bytes of its read set, median | 7,824 | 7,808 | 7,904 | 7,856 |

A save of `edit` stages 125 to 134 records at the median: the Document, its versions, the catalog and its indexes. The record keeps them all in base64, so a record is about 235 KB, and a run of four minutes of load with every transaction sampled writes about 83 MB. The bound of the file matters.

The file is opened once in append mode and never synced, as the resolution log is. The record holds pickles: it never goes to a log line. The prototype has a bound of 1 GiB for the file.

An encrypted store (ADR 0065, proposed) seals every frame, so the read set in the row is sealed. The file of the records is outside the store and holds pickles in plain bytes. Two answers: refuse the file on an encrypted store, or seal each record as a chunk of a sealed dump (ADR 0065, section 11). The second is a new sealed file form. ADR 0068 proposes the first.

### 4. What `zoe replay` does

The prototype replays a record on a `DemoStorage` over a read-only view of the kept store at F, which stands in for the fork of ADR 0063. It begins a transaction, stores each staged pickle with its serial, checks each read-current oid, and votes. `DemoStorage.store` runs ZODB's resolver when the serial is stale, with the classes of the site.

The order matters, and the first replays found it twice:

- The first replay stored the oids of every result of tier 1 first, the undecided ones too. 67 of the 70 records of the side `server` of run 2 then raised a conflict on an `IOBucket` that tier 1 had left undecided, before the `IIBTree` or `OOBucket` that tier 1 refused: the server refuses before it lists.
- The replay then checked the read-current oids in the order of the calls of the client. On runs 5 and 8, 4 of the 59 records of the side `server` were a `ReadConflictError` with two stale read-current oids, and the replay raised it on the other oid. The vote keeps one serial for each read-current oid, the last that the client gave, and checks them in oid order.

With the order of the vote (the oids that tier 1 or 2 merged or refused, then the read-current oids in oid order, then the others in oid order), every record raised its own conflict again:

| Measure | Run 2 | Run 3 | Run 5 | Run 8 |
| --- | ---: | ---: | ---: | ---: |
| conflicts that the probe saw | 363 | 344 | 173 | 192 |
| raised again with the same oid and class | 363 | 344 | 173 | 192 |
| records of the side `server` with the conflict of the record | 70 of 70 | 61 of 61 | 31 of 31 | 28 of 28 |
| records of the side `client` that raised a conflict | 293 of 293 | 283 of 283 | 142 of 142 | 164 of 164 |
| conflicts raised that the probe did not see | 0 | 0 | 0 | 0 |
| time of the replay of all the records | 1.56 s | 1.36 s | 0.63 s | 0.63 s |

The probe gives no serials, so the match with the probe is by oid and class, as a multiset. A record of the side `server` matches its own conflict by oid, class and exception class.

So `zoe replay` (ADR 0068, section 5) makes a fork at F, prints the read set, the read-current oids, the write set with the serials, stores the pickles again in the order of the vote, and votes. A conflict of the side `server` should need no Python, since the vote of the fork runs tier 1 as the server did. No run shows it: here ZODB's resolver of BTrees refused the conflicts that tier 1 had refused. A conflict of the side `client` needs the resolver of the class, so the binary shows it as listed, and the wheel (`--python`) raises it in the interpreter of the site.

### 5. The id of a conflict

A transaction that ends in a conflict has no tid. The tid of the commit that won, F, is shared: one commit beats several transactions. On runs 2, 3, 5 and 8, 333, 301, 162 and 179 fork tids for 363, 344, 173 and 192 records: 59, 82, 22 and 25 records share their fork tid with another record, and 34, 39, 8 and 17 share both the fork tid and the oid of the conflict raised again. So the operator names a conflict by the id of its record, which `zoe replay --list` gives with the oid, the class and the time.

### 6. The privacy of a read set

A read set holds oids and serials only. The prototype puts no class, no user, no description and no pickle in it, and the record of a conflict holds no user and no description. The record holds the pickles of the refused save: content, with the rights of the store, never in a log line.

## The options and the recommendation

| Question | Options | Recommendation |
| --- | --- | --- |
| Who records the read set | (a) the client, with a mark in the ring of the cache; (b) the server, from the loads of the connection; (c) a hook on `Connection.setstate` | (a): (b) and (c) see the 44 objects that a vote loads, not the 500 that it reads |
| Where the read set goes | (a) the transaction extension; (b) only the record of a conflict; (c) a row in the store | (a): no change of the wire or the format, and a committed transaction keeps its read set; (c) is another format name (plan, Q2) |
| Which conflicts get a record | (a) each conflict of a vote, when the server has the file; (b) only the conflicts of the sampled transactions | (a): a replay needs the write set, the serials and F, not the read set, and the bound of the file bounds the records. The prototype did (b); at the rate 1 of the runs, (a) and (b) are the same |
| Who records the conflict | (a) the server, in a file beside the store; (b) the client, in a file on each instance machine | (a): only the server knows what the tiers did, and the file is beside the store that `zoe replay` forks |
| An encrypted store | (a) refuse the file of the records; (b) seal each record as a chunk of a sealed dump | (a): (b) is a new sealed file form, a decision of its own |
| The id of a conflict | (a) the id of the record; (b) the tid that won; (c) the tid that won and the oid | (a): (b) and (c) are shared by several records on B5 |
| The limit of one read set | (a) 4,000 pairs, the default and the most; (b) 10,000 pairs; (c) none | (a): 64,000 bytes, so the extension stays under the 65,535 bytes that a header of `Data.fs` and FileStorage hold; B5 met 544 at most |

ADR 0068, proposed, takes the recommendation of each row.

## What did not run

- No Linux machine with pinned CPUs, and other builders on the machine: the cost per request (section 1) has the noise of the machine. Only the trace of the walk measures the cost of the read set alone.
- Only the rate 1. A rate below 1 is a draw in `newTransaction`; no run measured it.
- No fork: a `DemoStorage` over a read-only view of the kept store at F stands for the fork of ADR 0063, which ZOE-330 builds.
- `zoe replay`, `--list`, `--python` and `zoe replay TID`: not built. The script `check` plays the part of `--python`. The vote of the fork with tier 1 in Rust did not run: `DemoStorage` gave each stale oid to ZODB's resolver, the oids of the side `server` too, and the resolver of BTrees refused the conflicts that tier 1 refused.
- The record in `zoe.Storage` (the in-process mode): not built. Only `zoe serve` writes records.
- The bound of the file: in the prototype, not met by the runs.
- An encrypted store: not built (ADR 0065, proposed).
- A lock-wait timeout, and a conflict between two commits that a hand-off of locks links (ADR 0044): the runs met none.
- A mark that the cache turned into a ghost, and a read set over the limit: the runs met none.
- Two Connections in one transaction. The prototype puts the read set in the extension of the transaction, which the Connections share, so the second Connection would replace the read set of the first. The build puts it in the metadata that each Connection gives to its storage.
- CPython 3.14t, the in-process mode and the scenario `zeo`.
- A production conflict: G6 names one, and the adopting site runs it on a copy of its store (plan, Q6).
