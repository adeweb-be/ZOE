# 0068. Replay: the read set of a transaction, the record of a conflict, and `zoe replay`

Status: accepted. Card ZOE-326, a spike (finding: `docs/spikes/replay.md`; prototype: branch `spike/ZOE-326` at `1d38da9c`). This record gives the design of F35, commit forensics: the read set that a client records for a sampled transaction, the record of a conflict that the server writes beside the store, and the subcommand `zoe replay`, which raises a recorded conflict again on a fork (ADR 0063). It adds `replay` to the naming table of the subcommands, keys of `<zoe>` and `<zoeclient>` with their arguments, two options of `zoe serve` with their keys, and the module `zoe.replay` of the wheel. It amends section 3 of ADR 0062: the feed leaves out the key `zoe.read_set` of the extension. It changes no message of the ZEO port and declares nothing in ZOE format 5.

## Context

F35 says: "zoe replay \<tid> opens a fork at tid-1 with the recorded read set of the transaction; read sets recorded behind a sampling flag or for conflicting transactions", accepted when "a production ConflictError reproduces on the fork". The gate item G6 of phase 7 asks the same, on a synthetic stand-in: the conflicts of a B5 run of the scenario `edit` with the read sets on (plan of phase 7, Q6).

The code before this record:

- The server sees the loads of a connection, not the reads that the object cache of a Connection or the client cache answers. So only the client knows what a transaction read.
- `zoe.zodb` patches `ZODB.Connection.Connection` for the early locks (ADR 0045) when a storage asks for them.
- The transaction extension goes from the client to the server at `tpc_begin`, and the transaction row keeps it (`extension::pickle`). `undoLog`, `undoInfo`, the iterators and the feed give it back.
- A failed vote has no tid. The server knows the staged pickles, their serials, the committed serial of each conflict and what tiers 1 and 2 did. The client knows the conflicts that it fails to resolve.
- The resolution log (ADR 0042) is a file beside the store, never synced, never in a log line.
- A fork reads its base at a fixed tid and needs a base that no process holds (ADR 0063, section 3).

The facts of the finding (prototype on `spike/ZOE-326`):

- A mark in the ring of the pickle cache gives the whole read set: each object that the transaction read from the cache, loaded or changed, with its serial. On B5 (`edit`, every transaction sampled), a commit read about 500 objects (544 at most) and loaded 44 from the server on average.
- The walk of the ring at `tpc_begin` took 1.6 to 1.8 ms at the median and 2.2 to 3.7 ms on average for a sampled transaction, over 7,700 to 8,900 live objects at the median: about 0.2 µs for each live object (1.77 ms for 8,851), and about 5 to 8 ms for each operation of `edit`, which makes 2.2 to 2.3 votes. Runs with the read sets on and off did not separate this cost from the noise of the machine. Every run sampled each transaction: no run used a rate below 1.
- A read set of 500 pairs is 8,016 bytes in the extension; a commit of the runs holds 69.8 to 73.6 KB of records on average, so the read set adds 10.5 to 10.9 % to it.
- A record of a conflict in the server was about 235 KB: a save of `edit` stages 125 to 134 pickles at the median. A run of four minutes of load wrote 81 to 85 MB of records.
- A replay on a `DemoStorage` over the kept store at the fork tid, with the order of the vote, raised again each of the 1,072 conflicts of four runs with the same oid and class. The replay ran in Python: ZODB's resolver of BTrees refused the conflicts that tier 1 had refused. The vote of a fork with tier 1 in Rust did not run.
- The tid of the commit that won is shared: 22 to 82 records of each run share their fork tid with another record.
- No run used a stock ZEO server, two Connections in one transaction, or CPython 3.14t.

## Decision

### 1. The read set, in the client

A sampled transaction records its read set in the client, in `zoe.zodb`. At the start of each transaction of a Connection (`newTransaction`), the Connection draws the sample. A sampled transaction puts a mark, a persistent object with the reserved oid `0xffffffffffffffff`, at the newest end of the ring of its pickle cache. Each access of a persistent object moves the object to the newest end of the ring. At `tpc_begin`, the objects after the mark are the objects that the transaction read, loaded or wrote. The read set is each such object with the serial that it has, `_p_serial`, less the new objects. The mark leaves the cache at `tpc_begin`, at the next `newTransaction` and at `close`.

- A transaction that writes nothing calls no `tpc_begin` of the Connection, so it pays only the draw and the mark.
- The walk at `tpc_begin` reads the whole ring (`lru_items`): its cost grows with the live objects of the cache, not with the read set. It costs about 0.2 µs for each live object (1.77 ms for 8,851 live objects at the median of one run). An operator picks the rate from the live objects of the caches of an instance. No run measured a rate below 1.
- The walk is the same on CPython 3.14t: ZODB loads the stock `persistent` there, which turns the GIL back on (`crates/zoe-py/CLAUDE.md`). No run used 3.14t.
- An object that the cache turns into a ghost during the transaction leaves the ring and so the read set. The garbage collection of the cache runs at the boundaries of a transaction, and at a savepoint.
- A cache that turns the mark into a ghost loses the start: the transaction sends no read set.
- A read in another Connection of the same transaction (a mount) is not in the read set of the first Connection: each Connection sends its own.
- A read set of more than `read-sets-limit` pairs is not sent. The limit is 4,000 pairs, 64,000 bytes, by default and at most: a value above 4,000 is refused with `ValueError`. A read set whose extension, pickled as ZODB pickles it, would pass 65,535 bytes is not sent either (section 2). In both cases the transaction commits without it.
- Each Connection puts its read set in the transaction metadata that it gives to its own storage, not in the extension of the transaction, which the Connections of a transaction share. ZODB's `Connection.tpc_begin` makes that metadata (`TransactionMetaData`) with the dict of `transaction.extension` itself, not a copy, so the Connection copies the dict before it adds `zoe.read_set`. No run had two Connections in one transaction.

The flag: the key `read-sets` of `<zoe>` and of `<zoeclient>`, the argument `read_sets` of `zoe.Storage` and of `zoe.zeo.ClientStorage`, and the twin `ZOE_READ_SETS`, which `zoe.zeo.ClientStorage` reads too, as `ZOE_PREFETCH_REFERENCES`. It is the share of the transactions that are sampled, a number from 0 to 1, 0 by default. With 0, `zoe.zodb` patches nothing, and a transaction does and sends nothing more than today. A read-only storage samples nothing. The key `read-sets-limit` (`read_sets_limit`, twin `ZOE_READ_SETS_LIMIT`) bounds the pairs of one read set. As every key of `<zoe>`, `read-sets` and `read-sets-limit` are also query keys of `zoe://`.

### 2. Where the read set goes

The read set goes in the transaction extension, under the key `zoe.read_set`: bytes, the pairs of the 8 bytes of an oid and the 8 bytes of its serial, in oid order. So `zoe serve` keeps it in the transaction row with no change of the wire or the format, and a committed transaction keeps its read set for `zoe replay TID`. A stock ZEO server keeps the extension as it gets it, within the bound below; no run used one.

On B5, the read set of a commit held 501 to 503 pairs at the median and 544 at most: 8,016 to 8,048 bytes at the median, where the rest of the extension pickles to 6 bytes. With zlib it is 1,697 to 1,704 bytes. The read set goes raw, as the prototype sends it: the 16 bytes of a pair stay readable without a codec. A commit of the runs writes 69.8 to 73.6 KB of records on average, so the read set adds 10.5 to 10.9 % to the bytes of a sampled commit; to a commit that writes less than 2.5 KB of records, the half of the commits of `edit`, it adds three times its records.

The extension of a transaction stays under 65,535 bytes. A header of a `Data.fs` holds its length in 2 bytes: `zoe convert --to-data-fs` fails with `TooLong` past it (`crates/zoe-convert/src/writer.rs`), and FileStorage behind a stock ZEO server raises `FileStorageError('too much extension data')`. So a read set holds at most 4,000 pairs, 64,000 bytes, and a read set whose pickled extension would pass 65,535 bytes is not sent: the transaction commits without it.

The flag bounds it: the rate bounds the share of the rows that hold one, and the limit bounds each one.

The read set shows where the extension shows: `undoLog`, `undoInfo`, the iterators and `zoe convert --to-data-fs`. The feed leaves it out. The feed writes the bytes of the extension as text through `from_utf8_lossy` (ADR 0062, section 3), so a read set of 8 KB would give 8 to 24 KB of U+FFFD in each sampled message. This record amends section 3 of ADR 0062: the JSON of the extension in a message of the feed has no key `zoe.read_set`.

### 3. The record of a conflict, in the server

With `--conflict-log FILE` (`ZOE_CONFLICT_LOG`, the key `conflict-log` of the configuration file and of `<zoe-server>`), `zoe serve` writes one record for each transaction whose vote raises a conflict, sampled or not. Amendment (ZOE-503): a `TextConflict` (ADR 0060) gets no record. The cases:

- at a first vote that fails with a `ConflictError` or a `ReadConflictError`: a refusal of tier 1 or 2, a stale read-current oid, a stale new object or deletion, a lock-wait timeout. The side is `server`;
- at a first vote that lists conflicts for the client, the server keeps what the vote saw. It writes the record when the transaction ends before a second vote passes (an abort, a finish without a second vote, the end of the connection): the side `client`. A second vote that fails writes it as the side `server`. A second vote that passes drops it.

A stock ZEO client sends no read set, so its records have `read_set` null. They hold all the rest.

A record is one JSON line:

| Key | Value |
| --- | --- |
| `id` | the id of the record: a tid of the clock of the process, after the id before it (section 6) |
| `storage` | the storage name |
| `side` | `server` or `client` |
| `raised` | the conflict that was raised: `error` (the class of the exception), `oid`, `class` (the class of the object, or null), `serials` (`[current, read]`, or null). For the side `server`, the conflict that the server raised. For the side `client`, null in `zoe serve`, which does not see the exception of the client; `zoe.Storage` gives the `ConflictError` of its own side `client` |
| `unresolved` | for the side `client`, the listed oids that the client did not store again before the end of the transaction, in the order of `listed`; empty for the side `server` |
| `fork_tid` | the fork tid F: the newest committed serial that the vote met (the conflict raised, the conflicts listed, the results of the tiers), or the last tid of the store when it met none |
| `last_tid` | the last tid of the store after the vote |
| `modes` | the keys of tier 1 of the store at the vote, before the merge policy wins over them: `structural-merges`, `structural-merge-class` (a map of each class to its mode) and `posting-dicts`, each `on`, `shadow` or `off` |
| `policy` | the version of the merge policy of the vote, or null without a policy, as a line of the resolution log gives it (ADR 0046) |
| `listed` | the conflicts that the vote listed: `oid`, `committed`, `read` |
| `merged` | the results of tiers 1 and 2 in the vote: `oid`, `tier`, `outcome`, `committed`, `read` |
| `read_current` | the read-current oids in oid order, each with one serial: the last that the client gave |
| `stores` | each staged record, in oid order: `oid`, `serial`, `class`, `data` (the pickle in base64; empty for a deletion) |
| `read_set` | the read set in base64, or null when the transaction sent none |

The oids and the tids are 16 hex digits. A record holds no user and no description. At F, each staged oid has the serial that the vote met: a stale oid has its committed serial, which is at or before F, and an oid that was not stale had no commit between its read and the vote.

ZEO's client and the native client store each listed oid that they resolve before they raise on the next one (`crates/zoe-py/src/client/transaction.rs`). So the first oid of `unresolved` is the oid of the conflict that the client raised. In a record of `zoe.Storage`, it is the oid of `raised`.

The file is opened once, in append mode, and never synced, as the resolution log (ADR 0042). The server creates it with mode 0600; a file that exists keeps its mode. A record is one write. A record holds pickles, so it never goes to a log line, a metric or a trace. `--conflict-log-size` (`ZOE_CONFLICT_LOG_SIZE`, the key `conflict-log-size` of the configuration file and of `<zoe-server>`; 1 GiB by default, with the syntax of `--cache-size`) bounds the length of the file. The server reads the length of the open file before each record: its length at the open, plus the records that it wrote. It writes no record that would pass the bound, and logs one WARN line each time the file reaches it. So a restart does not reset the bound. Rotation is the operator's job, and copytruncate works, as for the resolution log (ADR 0042): the writes in append mode go on at the new end, and the length that the server reads drops with the truncation.

Between the two votes, the server keeps a copy of each staged pickle for the record (`Snapshot::of` in the prototype), beside the staged pickles of the transaction. A record whose snapshot would pass `staging-memory` is not written: the server takes no snapshot of that vote, and when it would write the record, it logs one WARN line with the storage, the oid of the conflict and the bytes of the staged pickles, never a pickle. So the snapshots add at most `staging-memory` to the memory of each transaction between its votes. With `--staging-memory 0`, the server writes no record.

`zoe.Storage` takes the same as the keys `conflict-log` and `conflict-log-size` of `<zoe>` and of the query of `zoe://`, and the arguments `conflict_log` and `conflict_log_size`, for the conflicts of its own votes. There the side `client` is a conflict that `_p_resolveConflict` refuses, and `raised` holds the `ConflictError` that `tryToResolveConflict` raised.

The server records, not the client: it holds the staged pickles, the serials, the committed serial and the results of the tiers, in one place beside the store that `zoe replay` forks. A record in the client would be a file on each instance machine, and would not know what the tiers did.

### 4. An encrypted store

An encrypted store (ADR 0065) refuses the file of the records of conflicts: `zoe serve` with `--conflict-log` on an encrypted store, and `zoe.Storage` with `conflict_log` and a key, fail at the start with a usage error that names both. A record holds the pickles of a refused save in plain bytes, outside the sealed frames.

The read sets stay allowed: they go in the transaction row, which an encrypted store seals as any frame. So on an encrypted store `zoe replay TID` works and `zoe replay --conflict` does not.

This is the choice of D2. The card of the build (ZOE-339, under Q4 of the plan) offers two answers: seal the record, or refuse the sampling flag. This record refuses the file of the records and keeps the flag, because the read sets are sealed in the rows.

To seal the records is a later choice: each record would be a sealed chunk in the form of a sealed dump (ADR 0065, section 11), under a key of the file wrapped under the wrapping key, and `zoe replay` would need the key. That is a new sealed file form; this record does not design it.

### 5. `zoe replay`

`zoe replay --path STORE --fork DIR (--conflict ID --conflict-log FILE | TID) [--python [--python-script SCRIPT]]`:

- **A conflict.** It reads the record `ID` of the file. An id that the file does not hold fails with 1, and makes no fork. It makes a fork of the store at its `fork_tid` in `DIR` (ADR 0063: the store is a copy, or no process holds it), and prints the read set, the read-current oids, the write set with the serial and the class of each record, and the conflict of the record. Then it begins a transaction on the fork, stores each pickle of the record with its serial, checks the read-current oids, and votes as `zoe serve` does: tiers 1 and 2 with the `modes` of the record and the merge policy at F, then the read-current oids in oid order, then the other conflicts in oid order. Before the vote, it reads the version of the merge policy at F: when it is not the `policy` of the record, `zoe replay` fails with 1 and names both versions. It prints the conflict that the vote raises or lists, with its oid, its class and its serials, and aborts. The report holds oids, tids and class names, never pickle bytes. The base keeps its bytes, and the fork stays for the operator.
- **The outcome.** For the side `server`, it exits with 0 when the conflict raised again has the oid, the class and the exception class of `raised`, and with 1 when it differs. For the side `client`, it exits with 0 when the vote of the fork lists the first oid of `unresolved` with the serials of that oid in `listed`, or when `--python` raises `ConflictError` on that oid with its class, and with 1 otherwise.
- **The resolver of Python.** The static binary has no interpreter. So `zoe replay` in the binary votes with tiers 1 and 2 of the core only, and a conflict that only `_p_resolveConflict` refuses shows as listed. With `--python`, the resolver of ZODB runs: the console script `zoe` of the wheel, installed in the environment of the site, runs the code of the binary (ADR 0028), and for `--python` that code runs the module `zoe.replay` in the interpreter of the console script, so that the resolver imports the classes of the site. The vote resolves each listed conflict in Python, in the order of `listed`, as the client does, and raises the same `ConflictError`. `--python-script SCRIPT` runs the Python file SCRIPT on a ZODB database over the fork before the abort; it needs `--python`, and without it is a usage error. The static binary refuses `--python` with 1, and its message names the console script `zoe` of the wheel `zoedb`.
- **A committed transaction.** `zoe replay TID` makes a fork at the tid before TID, and prints the read set of the transaction from its extension, its write set and the serials of both. It stores the records of TID again on the fork, votes and aborts: the vote passes, unless the store is damaged.

What a replay cannot raise again:

- a `TextConflict` (ADR 0060): the record holds the pickles, and no text delta. Amendment (ZOE-503): it has no record (section 3);
- a conflict on a blob: the record holds the pickle of the blob, not its file, so the replay stores the pickle without the blob;
- a conflict on a store that a pack passed after F: ADR 0063, section 2, refuses the fork, and `zoe replay` fails with 1;
- a read of a namespace that the base wrote after F: it fails on the fork (ADR 0063, section 5). A `--python-script` that reads such a namespace fails, for example with a backend of `zoe.plone` that keeps its data in a namespace.

### 6. The id of a conflict

An operator names a conflict by the id of its record, `--conflict ID`. `zoe replay --list --conflict-log FILE` prints one line for each record: its id, its side, the oid, the class and the exception class of its conflict, its fork tid and its time; `--oid OID` and `--since TIME` filter it. The Zope log gives the oid and the time of a `ConflictError`, which find its record.

The id of a record is a tid of the clock of the process that writes it, after the id before it. At the open, the process reads the id of the last line of the file that parses, and gives its first record an id after it. So the ids of one file increase, across restarts too. A crash can cut the last write: the open then ends the file with a line feed, and `zoe replay` skips a line that does not parse.

The tid that won does not name a conflict: on four runs of B5, 59, 82, 22 and 25 of the 363, 344, 173 and 192 records share their fork tid with another record, and 34, 39, 8 and 17 share both the fork tid and the oid of the conflict. A transaction that failed has no tid of its own.

### 7. Privacy

A read set holds oids and serials only: no class, no user, no description, no pickle. A record of a conflict holds the pickles of one refused save, so it is content: it has the rights of the store, it stays out of every log line, metric and trace, and its size has a bound. It holds no user and no description.

### 8. Names

| Name | What |
| --- | --- |
| `zoe replay` | the subcommand; a new row of the naming table |
| `read-sets`, `read_sets`, `ZOE_READ_SETS` | the sampling rate of the read sets, in `<zoe>`, the query of `zoe://`, `<zoeclient>`, `zoe.Storage` and `zoe.zeo.ClientStorage` |
| `read-sets-limit`, `read_sets_limit`, `ZOE_READ_SETS_LIMIT` | the most pairs of one read set: 4,000 by default and at most |
| `zoe.read_set` | the key of the transaction extension |
| `--conflict-log`, `ZOE_CONFLICT_LOG`, `conflict-log`, `conflict_log` | the file of the records of conflicts: an option of `zoe serve` and a key of its configuration file and of `<zoe-server>`; a key of `<zoe>` and of the query of `zoe://`, and an argument of `zoe.Storage` |
| `--conflict-log-size`, `ZOE_CONFLICT_LOG_SIZE`, `conflict-log-size`, `conflict_log_size` | its bound in bytes, in the same places |
| `--python`, `--python-script` | the options of `zoe replay` that run the resolver of Python, in the console script of the wheel only |
| `zoe.replay` | the module of the wheel that `zoe replay --python` runs |

The naming table gets `replay` in the subcommands of `zoe`.

### 9. The card

ZOE-339 builds sections 1 to 8: the read set in `zoe.zodb` with the flag, the record in `zoe serve` and in `zoe.Storage`, and `zoe replay` on the forks of ZOE-330, with `test_zoe_replay.py` and `just bench replay conflicts` (G6).

## Consequences

- A sampled transaction costs the walk of the ring of its cache at `tpc_begin`, about 0.2 µs for each live object, and its row the bytes of its read set, 64,000 at most. The rate bounds both.
- `zoe replay --conflict` raises a conflict of the side `server` again without Python: the vote of the fork runs tiers 1 and 2 as the server did. No run showed it: the replays of the finding ran in Python, where ZODB's resolver of BTrees refused what tier 1 had refused. A conflict of the side `client` needs `--python`, through the console script of the wheel in the environment of the site, because only `_p_resolveConflict` of the class refuses it.
- The record gives the pickles that the transaction stored, not the Python code of the request: the replay stores what the request stored, it does not run the view (out of scope of the card).
- A refusal on a commit in flight that the lock hand-off links (ADR 0044) has no serials when the holder has no tid yet. The fork tid then comes from the other serials or the last tid, which can be before the commit of the holder, and the replay can then pass where the vote failed. The runs met none.
- The read sets show in `undoLog`, `undoInfo`, the iterators and a converted `Data.fs`, not in the feed.
- Between its two votes, a transaction with a conflict can hold its staged pickles twice in the server: at most `staging-memory` more.
- The specification gets: F35 with the flag and the record; the naming table with `replay`; the section "Modes and the resolution log" with the file of the records; the section "Change feed" with the key `zoe.read_set` that the feed leaves out; a harness line for `just bench replay conflicts` (G6).

## Alternatives

- **The client records the conflict.** The client has the pickles, the serials and the conflict that it raises. It does not know what the tiers did, and each instance would keep a file of its own, on its own machine. Rejected: the server is one place, beside the store that `zoe replay` forks.
- **A table in the store.** A row for each record would be a key space of format 5, and pickles of refused saves would go into the backups and the dumps. Rejected by the plan (Q2): the records are a file beside the store, as the resolution log is.
- **Only the conflicts of the sampled transactions.** The prototype records a conflict only when the transaction sent a read set, so one flag, in the client, bounds both. A replay does not need the read set: it needs the write set, the serials and F. Recording every conflict makes the option of the server enough for G6, and the bound of the file bounds the records. The rule of the prototype stays possible: it changes only the condition of the server.
- **The read set only in the record, not in the row.** The server could take `zoe.read_set` out of the extension before it writes the row, and keep it only in a record of a conflict. The rows then stay as they are, and `zoe replay TID` has no read set. Rejected: F35 asks for the read set of a committed transaction.
- **The reads that the connection loads.** A hook on `Connection.setstate` sees each load, but not the reads that the object cache answers, which are most of the reads of a warm instance. Rejected.
- **The read set as the oids that the server loaded for the connection.** The server sees only the misses of the client cache. Rejected.

## Decisions

The human takes these at the acceptance of this record. Each gives the options and the recommendation; this draft is written with the recommendations.

- **D1. Which conflicts get a record.** (a) each conflict of a vote, when the server has `--conflict-log` (section 3); (b) only the conflicts of the transactions that sent a read set, as the prototype does, so that one flag in the client bounds both. Recommendation: (a): a replay needs the write set, the serials and F, not the read set, and the bound of the file bounds the records.
- **D2. An encrypted store.** (a) refuse `--conflict-log` (section 4); (b) seal each record as a chunk of a sealed dump, a new sealed file form; (c) refuse the sampling flag, the other answer of the card of the build. Recommendation: (a): the read sets are sealed in the rows, so only the file of the records needs a refusal.
- **D3. The read set in the row.** (a) in the extension of the row: `zoe replay TID` has it, and a sampled row grows by 16 bytes a pair, 8 KB on B5; (b) only in the record of a conflict: the server takes `zoe.read_set` out of the extension, the rows stay as they are, and `zoe replay TID` has no read set. Recommendation: (a): F35 names the read set of a committed transaction.
- **D4. The limit of one read set.** (a) 4,000 pairs, 64,000 bytes, the default and the most, and a read set whose pickled extension would pass 65,535 bytes is not sent, so the transaction commits without it; (b) 10,000 pairs, 160 KB, by default, with no most: `zoe convert --to-data-fs` fails on such a row with `TooLong`, and FileStorage behind a stock ZEO server refuses it; (c) no limit. Recommendation: (a): B5 met 544 pairs at most, and each row of (a) converts to a `Data.fs`.
- **D5. The twin in `<zoeclient>`.** (a) `zoe.zeo.ClientStorage` reads `ZOE_READ_SETS` and `ZOE_READ_SETS_LIMIT`, as it reads `ZOE_PREFETCH_REFERENCES`; (b) no twin, as the other keys of `<zoeclient>`. Recommendation: (a): an operator samples an instance for a time with no change of `zope.conf`.
- **D6. The Python API.** The arguments `read_sets`, `read_sets_limit`, `conflict_log` and `conflict_log_size` of `zoe.Storage`, with their keys of `<zoe>` and of the query of `zoe://`; `read_sets` and `read_sets_limit` of `zoe.zeo.ClientStorage`; the constant `zoe.zodb.READ_SET`; and the module `zoe.replay` that `zoe replay --python` runs. Recommendation: as sections 1, 3, 5 and 8.

## What format 5 declares

Nothing. The read set is a key of the transaction extension, which the transaction row keeps today, and the record of a conflict is a file outside the store.
