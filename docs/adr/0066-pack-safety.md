# 0066. Pack safety: the retention window, the marks of kept revisions, and the paced pack

Status: proposed. Card ZOE-340, a spike (finding: `docs/spikes/pack-safety.md`; prototype: branch `spike/ZOE-340` at `e733d1b3`). This record amends ADR 0025. It gives the design of the retention window and of incremental pack of F26, the mark of a kept revision that the plan of phase 7 assigns to this spike (Q5), and the section of ZOE format 5 that the three mechanisms need. It changes the data model (three tables, two ops of the log) and pack, two red zones. It adds the flags `--revert` and `--keep` of `zoe pack`, the keys `pack-retention`, `pack-step` and `pack-pause`, two calls of a transaction on the wire, and a public Python API: `keep_revision` and `release_revision` of `zoe.Storage` and of `zoe.zeo.ClientStorage`.

## Context

The specification ("Pack safety") says: "With the retention window (`pack-retention`, a number of days), a pack will not delete at once: removed records will move into the window, `zoe pack --revert` will restore them during it, and physical deletion will happen when the window closes. Incremental pack will be the default: a bounded slice of oids per step interleaved with normal traffic, so there is no pack weekend; a full pack will stay available for migrations." F26 accepts "a pack is reverted inside its window; incremental pack keeps p99 reads inside the benchmark budget". The plan of phase 7 (Q5) adds a third mechanism: a client marks a revision `(oid, tid)`, and a pack keeps it until the mark is cleared. The versioning backend (ZOE-343, ZOE-344) marks the records of a version. The window stays the undo of a pack, a separate mechanism. One format name, ZOE format 5, declares every new row of the phase (Q2).

The pack before this record (ADR 0025, specification "Pack"):

- A pack at `at` packs at T, the lower of `at` and the last tid. It folds the log, marks the graph from the root and from the references of the records after T, then removes records in batches of 1,000 under the commit sequencer, oldest first for each oid. Each batch is one backend write. The first batch writes `pack_watermark`, W.
- A blob file goes after its blob record, behind an intent file in `blobs/tmp/`. The open removes the files that an intent names and that have no blob record.
- A finish during the pack notes its oids. The pack marks what they refer to before each batch, outside and again under the sequencer.
- A stopped pack ends between two batches. A later pack at the same tid removes the rest. The state of a pack lives in memory only.
- The records of an oid go oldest first, so the records left of each oid are the newest ones: a suffix of its history. `loadBefore`, `history`, the iterator and `object_count` rely on it.

The facts of the finding (prototype on `spike/ZOE-340`):

- A prototype in `zoe-core` moves the removed rows into a window, reverts it, closes it, keeps marked revisions out of `records`, and paces a pack. Its 13 tests pass, with the 30 tests of the pack of today. In the crash simulation of a pack with a window in batches of one record and of its revert, every crash image opens, reverts, and equals the store before the pack.
- On a store of 14.0 GB (the fixture `catalog-1m` with 2.0 million of its 15.5 million objects written again), with four readers and a writer in the process, the p99 of `loadBefore` goes from 8 µs at rest to 16 µs at most during any pack, full or paced, with a window or without: the budget of B2 is 300 µs.
- A commit waits for the batch that holds the commit sequencer. During the batches of a full pack (1,000 records each, about 100 ms) a commit takes 39 ms at p50 and 202 ms at p99; with batches of 100 and a pause of 2 ms, 4.8 ms and 54 ms.
- The mark of 15.5 million objects takes 6 to 9 minutes and is most of a pack. A pause in the mark took it from 527 to 933 s and bought 3 µs at p99 of the reads.
- The window adds about a quarter to the time of the batches and keeps the removed bytes in the file until the close. The revert of 2.0 million records took 233 s.

## Decision

### 1. The window: where the removed rows go

With `pack-retention` above 0, a pack moves each row that it removes into one table, `pack_window`, under its pack tid P (P is T). It moves the stored frame of the row, byte for byte: never decoded, never encoded again. A moved row keeps its checksum, its codec, its branch id and, on an encrypted store, its seal (section 10).

| What the pack removes | What goes into the window |
| --- | --- |
| a record | the record frame of `records`, with the frame of its blob record of `blobs` when it has one, in one row (tag 1) |
| a blob file | nothing: the file stays in place until the close |
| the key of the record in `txn_oids` | nothing: the revert derives it from the key of the record |
| a lower oid count of a transaction row | nothing: the revert counts each record that comes back |
| a transaction row that keeps no record | the frame of `txns` (tag 3) |
| a text delta, a clear delta | the frame of `text_deltas` (tag 9); the key of `text_txn` comes from it |
| a kept revision that no mark keeps (section 7) | the frame of `pack_kept` (tag 15) |
| a mark, with `--keep=false` | the frame of `pack_marks` (tag 14) |
| `object_count` | nothing: the count follows the records that come back, as a commit counts them |
| the derivations of a removed record (ADR 0064) | nothing: they go for good. A value is a cache; a record that comes back computes it again on its next read |

The batch that writes the watermark writes the header of the window too: the time of the pack, the watermark before the pack and the state, open. A pack at the tid of an open window (a stopped pack, then a pack at the same tid) moves its rows into that window. A pack at the tid W with no open window at W, or a store with `pack-retention` 0, moves nothing: it removes as ADR 0025 says.

The rows of a window are rows of the database file. A pack writes each removed byte a second time, in the same backend write, and the file does not get the space back until the close. The finding gives the cost.

### 2. What a reader sees

Nothing of the window. No read path opens `pack_window`: `load`, `loadBefore`, `loadSerial`, `history`, the iterator, the feed, `zoe verify`, the dumps, the catalog mirror and the text index see the store as packed. A record that a pack removed stays invisible inside the window and after it. The prototype checks it: the reads of a store packed with a window equal those of the same store packed without one.

### 3. The revert

`zoe pack --revert STORE` gives back the window at W, and only that one. It opens the folder with the exclusive lock, as `zoe pack` does, so no server and no instance holds the store. It folds the log, then:

1. It checks, and writes nothing: the header at W is open, no object of the window was written again (section 4), and each blob file of the window is in place. A failed check refuses the revert with `Undo`, names the oid, and changes nothing.
2. The first batch sets the state of the header to reverting.
3. It puts back the transaction rows of the window with an oid count of 0, then the records and their blob records, each with its key in `txn_oids`, and raises the oid count of the row of each record. The kept revisions that the pack at W moved into `pack_kept` go back into `records` the same way (section 7). Then the text deltas with their keys in `text_txn`, then the kept rows and the marks of the window. Each batch is one backend write under the commit sequencer, removes the window rows that it puts back, and writes `object_count` as a commit does.
4. The last batch removes the header and sets W to the watermark before the pack, or removes the row of the watermark when there was none.

The commits after the pack stay: the revert writes only rows at or before P. Each record that comes back is older than every record of its oid that the pack left, so the records of each oid are again a suffix of its history, the same as before the pack.

A revert that stops (a crash, a kill) leaves the state reverting. Every open of the store but the one of `zoe pack --revert` then fails with `Format`, and the message names `zoe pack --revert`. The next revert goes on from the rows that are left, with no check. With two windows, P1 before P2, a revert gives back P2 and sets W to P1; a second revert gives back P1.

The revert is a command, not an online call. Its check and its writes must not race a commit that writes an object of the window, and a reader must not see records come back. A revert is a rare act, after a mistake, and the stop of a server costs less than a lock of each oid of the window. ZEO and `zoe.Storage` get no revert call.

### 4. What a revert cannot give back, and its refusals

The revert refuses, whole, before any write, with `Undo` (an existing error of undo, so the clients and the Python layer need no new variant):

- **No open window at W.** The store has no window, the window at W is closed or closing (its header is gone), or the pack at W ran without retention. A window below W does not revert while the window at W is not reverted.
- **An object written again.** For each oid of the window, the oldest record of the oid that the pack left must follow the newest record that the pack moved: its previous serial is the tid of that record. An oid that a pack removed whole and that a later commit created again (a store with the serial 0, a restore, `copyTransactionsFrom`) breaks it. The revert would put an old history under a new object, so it refuses and names the oid.
- **A missing blob file.** A file of the window that is not in its place.

What a revert does not give back, by design:

- the derivations of the records that come back (section 1);
- a window that the close removed, also in part.

A fork (ADR 0063). A fork refuses a base packed after its fork tid F: W > F. The window does not change it: a fork reads `records` of its base, never its window, so the window does not keep the fork alive. A revert of the base that sets W back to F or before lets the fork open again. Its proof holds: the revert gives back the transaction row at F if the pack removed it, with the same user, description and extension. A fork made at a tid after the pack is not changed by a revert of its base: the records that come back are older than what it reads at F. The pack of an overlay has its own window, in the tables of the overlay, under the same rules.

### 5. The watermark and undo during the window

During the window, W is P: an undo of a transaction at or before P is refused, as after any pack, because its records may be gone. After the revert, W is the watermark before the pack, and such an undo works again when the transaction is after that watermark. An undo of a transaction after P works during the window and stays after the revert: it writes new records after P. A revert after later commits keeps them (section 3).

The watermark can now go down. Its readers accept that: a pack at a tid before W still does nothing; the feed (ADR 0062) answers 410 for a `from` whose row a pack removed, and a revert gives the row back; a text index rebuilds when W is above its cap, never when W goes down; `zoe backup` refuses a chain when W is after its last tid, and a revert can lower W below it again.

### 6. The close

`pack-retention` is a number of days, an option of the open store, as `pack-gc`. 0, the default, keeps no window. A window closes when its time plus the retention is past. The header keeps the time of the pack, not its end, so a change of the retention applies to every open window.

The close runs:

- at the start of each pack, before its mark. A pack of a store whose retention is 0 closes every window;
- in the sweep of `zoe serve` and of `zoe.Storage` (specification, "KV namespaces"), once a minute, for each writable store with a window.

The close first removes the header of each window that is due, in a backend write of its own: from then on the window cannot be reverted. Then it removes the rows of each window without a header, at most 1,000 in each backend write under the commit sequencer. Before each write, an intent file names the blob files of its rows. After the write, the close removes the files, syncs their directories and removes the intent, as a pack batch does today. The open's recovery of `blobs/tmp/` needs no change: a file of the window has no blob record, so the recovery removes it. A crash during the close leaves a window without a header; the next close goes on. The close never closes a window whose revert started.

### 7. The marks and the kept revisions

A **mark** names a revision `(oid, tid)` and an owner: a short name, 1 to 255 bytes of UTF-8, such as `versions`. One revision can have marks of several owners. The mark keeps the record and its blob, nothing else.

**What it keeps beside its record.** Nothing. The core cannot tell a sub-object that a version owns from a reference to a parent, a relation or a shared object. A closure of the references as of the tid of the version would keep large parts of a site for one version. So the caller marks each record that a version needs: the versioning backend knows the oids and the serials of the object, its annotations and its sub-objects when it makes a version, and marks each of them in the same transaction. A blob comes with the record that holds it.

**Where a kept revision goes.** A pack that would remove a marked revision moves it into `pack_kept`, out of `records`: the frame of its record and of its blob record, byte for byte, with the pack tid. Its blob file stays in place; no intent file names it. So `records` keeps a suffix of each history, and `load`, `loadBefore`, `history`, the iterator, `object_count` and `zoe verify` stay as they are. Two reads look into `pack_kept` when `records` has no row: `loadSerial(oid, tid)` and `loadBlob(oid, tid)`. A kept revision has no row in `txns` once the pack removed the row of its transaction; the tid gives its time.

The rule is the same with and without garbage collection, and for an object that no reader reaches: such an object goes from `records` as before, and its marked revisions go into `pack_kept`. A mark on a record that a pack keeps in `records` changes nothing.

**The release.** A pack also sweeps `pack_kept`: each kept row that no mark names goes, with its blob file behind an intent file, or into the window when the store keeps one.

**The calls.** A mark is set and cleared in a transaction, between `tpc_begin` and the vote:

- Python: `zoe.Storage.keep_revision(oid, tid, owner, transaction)` and `release_revision(oid, tid, owner, transaction)`, and the same methods of `zoe.zeo.ClientStorage`. `tid=None` names the record that the transaction stores for `oid`.
- The wire: the calls `keepRevision(oid, tid, owner, txn)` and `releaseRevision(oid, tid, owner, txn)` of the protocol extension `marks`, sent as `storea` is sent, with the transaction id. A server without the extension does not offer it.
- The core: `Transaction::keep(oid, Option<Tid>, owner)` and `Transaction::release(oid, tid, owner)`.

The vote checks each keep: the record exists, in `records`, in the log or in `pack_kept`, and is not a deletion; a `None` tid needs a store of `oid` in the transaction. A failed check fails the vote with `NotFound`. A release of a mark that is not there does nothing. The commit leader writes the marks with the records of the commit, in the same backend write, and in the log as ops 11 and 12. A mark never waits for a lock of its oid and never conflicts.

**`zoe pack --keep`.** `--keep`, true by default, keeps the marked revisions. `zoe pack --keep=false` packs as if no mark existed, and removes every mark and every kept row: into the window when the store keeps one, else for good. It is the one way to drop every version of a store at once. ZEO pack and `zoe.Storage.pack` always keep. A dry run counts the kept revisions and their bytes.

### 8. The paced pack (incremental pack)

A pack of `zoe serve`, of ZEO pack and of `zoe.Storage.pack` runs in steps. A step is one batch: at most `pack-step` records, text deltas or empty transaction rows, in one backend write under the commit sequencer. After each step the pack pauses `pack-pause` milliseconds with no lock and no backend transaction held, so the commits that waited run. Defaults: `pack-step` 100, `pack-pause` 2. They are options of the open store, as `pack-gc`: the key of `<zoe>` and of a `[storages.NAME]` table, `zoe serve --pack-step` and `--pack-pause`, `zoe.Storage(pack_step=..., pack_pause=...)`.

The mark is not cut into steps. It holds no lock and no write transaction, so the reads and the commits run beside it; a pause in it made it 77 % longer and bought 3 µs at p99 of the reads (finding, section 6). The step bounds what a commit can wait for: one batch of 100 records, about 10 ms on the reference machine, in place of 100 ms.

`zoe pack`, offline, runs the full pack of today, batches of 1,000 and no pause: no other process holds the store, so a pause buys nothing. That is the full pack that the specification keeps for migrations.

**Between steps.** The pack keeps its state in memory, as today: T, the set of reachable oids, the work list of the mark, the cursor of the key scan, the noted finishes and the tids of the kept deltas. It keeps nothing across a restart: the next pack at the same or a later tid marks again, and its batches skip what is gone. The mark of 15.5 million objects took 6 to 9 minutes on the store of the finding. A restart during a pack loses that time once. A state in the store would add a row of format 5, a write at each step and its own crash rules, to save it. So format 5 declares no state of a pack.

**The finishes during a slow pack.** The records at or before T never change during a pack: a commit gets a tid after T, and only the pack removes records at or before T. So the batches that pause between their steps work on the graph that the mark read, and the pack needs no write barrier. A finish notes its oids, and the pack marks what they refer to before each batch, outside and again under the commit sequencer, as ADR 0025 says. The list of noted finishes grows during the mark: a few bytes for each oid that a finish writes.

**When the pack of a tid is done.** When its last step of the empty rows ends. The watermark goes with the first batch, as today. A stopped or a killed pack leaves W at T; the next pack at T or later removes the rest.

Generational pack stays out of scope (triage: could): each paced pack marks the whole graph once.

### 9. A pack without garbage collection

The same rules: a pack without garbage collection moves the records that it removes, the objects whose newest record at or before T is a deletion included, into the window, and moves the marked ones into `pack_kept`. It has no mark; its steps are the same.

### 10. The other tools

- **Dumps (ADR 0030).** A dump never holds the window: it is the undo of a pack, not data. A dump holds the marks and the kept revisions, which a version needs: ZOE-360 amends ADR 0030 with two entries (a mark; a kept revision with its pickle and its blob) and the next version of the dump. `zoe verify --backup` treats a kept revision as a record that the pack removed. A revert gives back records that a chain started during the window does not hold: ZOE-341 amends the rule of `zoe verify --backup` so that a record or a transaction of the store at or before the last tid of the first dump of the chain, that the chain lacks, is no difference.
- **`zoe verify`.** It reads each frame of the three tables, and each frame inside them. A window row without a header is not a fault: it is a close that a crash stopped. A kept row whose record `records` also holds is a fault. It reports the windows (P, time, state, rows, bytes) and the kept revisions (count, bytes).
- **`zoe scrub` (ZOE-329).** It walks the frames of `pack_window` and `pack_kept`, and the frames inside their payloads.
- **`zoe convert`.** FileStorage has no window and no marks: the conversion leaves both out and says so.
- **The outbox and the feed (ADR 0062, ADR 0064).** A pack keeps the transaction rows after the lowest live position of the consumers of the feed: these rows do not move. A row that moves into the window gives 410 to a `from` before W, as a removed row does.
- **A fork (ADR 0063).** Section 4.
- **An encrypted store (ZOE-325, ADR 0065).** A moved frame keeps its bytes and its seal, and comes back under the same key in the same key space, so its nonce rule holds without a new seal. The frames of the three tables are sealed as any frame, with one constraint for ADR 0065: the same key of these tables can be written again with another payload. The header of a window changes state; a pack at a tid that a revert gave back writes a header and rows under the same keys again; a mark can be set, cleared and set again with another tid in its payload. So the nonce of a frame must not come from its key alone.

### 11. The split of the cards

The split of the plan stands, in the order 360, 341, 342:

- **ZOE-360, the kept revisions:** the marks, the calls of section 7 on the wire and in Python, the ops 11 and 12 of the log, `pack_kept`, the reads of `loadSerial` and `loadBlob`, the sweep of the kept rows, `zoe pack --keep`, the dump entries (ADR 0030).
- **ZOE-341, the retention window:** `pack_window`, `pack-retention`, the close in the pack and in the sweep, `zoe pack --revert`, the state reverting and the refusal of the open, the rule of `zoe verify --backup`.
- **ZOE-342, the paced pack:** the steps, `pack-step`, `pack-pause`, the default of the online packs, and the benchmark of F26.

## Consequences

- A pack can be undone during the retention, at the cost of a second write of each removed byte, and of the space of the window until the close.
- A version of the versioning backend survives every pack until its mark goes, and its records stay readable with stock `loadSerial` and `loadBlob`. The core keeps no list of versions: the backend keeps its own index.
- A pack never removes a record that a reader at T or later needs, with or without a window or a mark: the suffix rule of ADR 0025 holds.
- The online pack takes longer, and the commits and the reads during it keep a tail close to a store at rest.
- The pack watermark can go down, by a revert only.
- The tests of each card: the crash simulation of a pack with a window, of a revert and of a close (the prototype has the first two), the refusals of section 4, the reads of a store packed with a window against one packed without, the marks with and without garbage collection and on an object that no reader reaches, a paced pack against a full pack, and the benchmark of F26.

## Alternatives

- **A mark as a flag of the record frame.** It needs a write of the record to set it, a new frame of an old record, and it cannot hold several owners. Not taken.
- **Kept revisions left in `records`.** It breaks the suffix rule: a gap in the history of an oid gives a stale `loadBefore`, a current state to an object that no reader reaches or that a deletion ended, and dangling references to `zoe verify`. Not taken.
- **A mark that keeps the closure of the references as of its tid.** Section 7. Not taken.
- **A window as a flag on the rows that stay in place.** Every read would skip the flagged rows, and every read path would change. Not taken.
- **An online revert.** A lock of every oid of the window during the check and the writes, and readers that see records come back. Kept for later if a site needs it.
- **A state of the paced pack in the store, to go on after a restart.** It saves at most one mark for each restart, minutes on 15.5 million objects, and adds a row, its writes and its crash rules. Not taken.
- **Windows reverted in any order.** A revert of an older window under a newer one leaves a gap in the history of an oid. Not taken.

## What format 5 declares

Numbers in keys are big-endian, numbers in payloads little-endian. Each frame has the header of ADR 0020: codec 0, previous serial 0, no flag, the branch id of the store (ADR 0063). The tags 13, 14 and 15 are new; ADR 0067 gives the final numbers when another ADR of format 5 takes them. The tags 10, 11 and 12 and the op 10 are those of ADR 0064.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without the mechanism |
| --- | --- | --- | --- | --- | --- |
| table `pack_window`, a header | the byte 0; the pack tid P, `u64` (9 bytes) | a frame; payload, 17 bytes: the time of the pack in milliseconds since the Unix epoch, `u64`; the pack watermark before the pack, `u64` (0 when there was none); the state, 1 byte: 0 open, 1 reverting | tag 13, no flag | with `pack-retention` above 0, in the pack batch that writes the watermark | the open refuses a store that has the table with `Unsupported`, and names the retention window |
| table `pack_window`, a row | the tag of the key space that the row comes from, 1 byte: 1 `records`, 3 `txns`, 9 `text_deltas`, 14 `pack_marks`, 15 `pack_kept`; P, `u64`; the key of the row in that key space, as it was: `records` and `pack_kept` the oid then the tid, `u64` each; `txns` the tid; `text_deltas` and `pack_marks` their own keys | a frame; payload for tag 1: the length of the record frame, `u32`; the record frame as `records` stored it; then the frame of its blob record as `blobs` stored it, or nothing. For tags 3, 9, 14 and 15: the frame as its table stored it | tag 13, no flag | in the pack batch that removes the row | as above |
| table `pack_marks` | the oid, `u64`; the tid, `u64`; the length of the owner, 1 byte, 1 to 255; the owner, UTF-8 | a frame; payload, 8 bytes: the tid of the commit that set the mark, `u64` | tag 14, no flag | at the fold, or the direct batch, of the first commit that keeps a revision | the open refuses a store that has the table with `Unsupported`, and names the marks |
| table `pack_kept` | the oid, `u64`; the tid, `u64` (the key of the record) | a frame; payload: the pack tid that moved it, `u64`; the length of the record frame, `u32`; the record frame as `records` stored it; then the frame of its blob record as `blobs` stored it, or nothing | tag 15, no flag | in the first pack batch that removes a marked revision | the open refuses a store that has the table with `Unsupported`, and names the kept revisions |
| op 11 of an entry of the log: a mark | in the body of an entry: the byte 11; the key length, `u16`; the key of `pack_marks`; the length, `u32`; the frame of the mark as `pack_marks` stores it | — | the frame has tag 14 | in each entry of a commit that keeps a revision, after its ops of the outbox; the key holds the tid of the commit when the call gave `None` | the open fails with `Format` at the read of the entry: an op that the build does not know |
| op 12 of an entry of the log: the removal of a mark | the byte 12; the key length, `u16`; the key of `pack_marks` | — | — | in each entry of a commit that releases a revision, after its ops 11 | as op 11 |
| `meta` `pack_watermark` | unchanged | unchanged: a tid, 8 bytes big-endian, as the other rows of `meta` | not a frame | unchanged | no change. Its meaning grows: a revert sets it back to the watermark before the pack, or removes it |

No row of `meta`, no flag of a frame and no state of a pack. The rules of the mechanisms are not part of the format: the retention, the step and the pause, `--keep`. They need no row.
