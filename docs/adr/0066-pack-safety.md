# 0066. Pack safety: the retention window, the marks of kept revisions, and the paced pack

Status: accepted. Card ZOE-340, a spike (finding: `docs/spikes/pack-safety.md`; prototype: branch `spike/ZOE-340` at `e733d1b3`). This record amends ADR 0025. It gives the design of the retention window and of incremental pack of F26, the mark of a kept revision that the plan of phase 7 assigns to this spike (Q5), and the section of ZOE format 5 that the three mechanisms need. It changes the data model (three tables, two ops of the log) and pack, two red zones. It adds the flags `--revert` and `--keep` of `zoe pack`, the keys `pack-retention`, `pack-step` and `pack-pause`, two calls of a transaction on the wire, and a public Python API: `keep_revision` and `release_revision` of `zoe.Storage` and of `zoe.zeo.ClientStorage`. Amended by ADR 0069, section 6: `history` gives the kept revisions of an oid with its records, newest first; three reads look into `pack_kept`: `loadSerial`, `loadBlob` and `history` (section 7).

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
- The mark phase of 15.5 million objects takes 6 to 9 minutes and is most of a pack. A pause in the mark phase took it from 527 to 933 s and bought 3 µs at p99 of the reads.
- The window adds about a quarter to the time of the batches and keeps the removed bytes in the file until the close. The revert of 2.0 million records took 233 s.

## Decision

### 1. The window: where the removed rows go

With `pack-retention` above 0, a pack moves each row that it removes into one table, `pack_window`, under its pack tid P (P is T). It moves the stored frame of the row, byte for byte: never decoded, never encoded or sealed again. A moved row keeps its checksum, its codec, its branch id and, on an encrypted store, its seal (section 10).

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

The batch that writes the watermark writes the header of the window too: the time of the pack, the watermark before the pack, the state, open, and the close time (section 6). A copy from another store can raise the watermark later (`Store::restore_pack_watermark`): the header of each window at or after the raised tid then holds that tid, when it held a lower one. A pack at the tid of an open window (a stopped pack, then a pack at the same tid) moves its rows into that window, whatever the `pack-retention` of its open, and leaves its header as it is, so the window stays whole. A pack at a tid after W opens a window only when its open has `pack-retention` above 0. A pack at the tid W with no open window at W, and a pack after W with `pack-retention` 0, move nothing: they remove as ADR 0025 says.

The rows of a window are rows of the database file. A pack writes each removed byte a second time, in the same backend write, and the file does not get the space back until the close. The finding gives the cost.

### 2. What a reader sees

Nothing of the window. No read path opens `pack_window`: `load`, `loadBefore`, `loadSerial`, `history`, the iterator, the feed, `zoe verify`, the dumps, the catalog mirror and the text index see the store as packed. A record that a pack removed stays invisible inside the window and after it. The prototype checks it: the reads of a store packed with a window equal those of the same store packed without one.

### 3. The revert

`zoe pack --revert STORE` gives back the window at W, and only that one. It opens the folder with the exclusive lock, as `zoe pack` does, so no server and no instance holds the store. It folds the log, then:

1. It checks, and writes nothing. The header at W is open. Every row of the window at W and each frame inside it pass their checksums and decode; so does every row of `pack_kept`, which names the pack that moved it, and each frame inside a row that P moved. No object of the window was written again (section 4). Each blob file of the window is in place. A frame that fails refuses the revert with the corruption error of the row that it holds, named by its key: `CorruptRecord` for a record or a kept revision, `CorruptBlob` for its blob record, `CorruptTxn` for a transaction row, `CorruptText` for a text delta, and `Format`, whose message names `pack_marks`, for a mark. A failed check of section 4 refuses the revert with `Undo` and names the oid. Each refusal comes before the state reverting, and writes nothing.
2. The first batch sets the state of the header to reverting.
3. It puts back the transaction rows of the window with an oid count of 0, then the records and their blob records, each with its key in `txn_oids`, and raises the oid count of the row of each record. The kept revisions that the pack at W moved into `pack_kept` go back into `records` the same way (section 7). Then the text deltas with their keys in `text_txn`, then the kept rows and the marks of the window. Each batch is one backend write under the commit sequencer, removes the window rows that it puts back, and writes `object_count` as a commit does.
4. The last batch removes the header and sets W to the watermark that the header holds, or removes the row of the watermark when the header holds none.

The commits after the pack stay: the revert writes only rows at or before P. Each record that comes back is older than every record of its oid that the pack left, so the records of each oid are again a suffix of its history, the same as before the pack.

A revert that stops (a crash, a kill) leaves the state reverting. Every open of the store but the one of `zoe pack --revert` then fails with `Format`, and the message names `zoe pack --revert`. So each open reads the header of each window: a header that does not decode, or whose state byte is not 0 or 1, fails the open with `Format`. The next revert goes on from the rows that are left, with no check. Amendment (ZOE-503): a scrub of an encrypted store passes a window that reverts. The header is sealed, so an open without the key cannot read its state. With two windows, P1 before P2, a revert gives back P2 and sets W to P1; a second revert gives back P1.

The revert is a command, not an online call. Its check and its writes must not race a commit that writes an object of the window, and a reader must not see records come back. A revert is a rare act, after a mistake, and the stop of a server costs less than a lock of each oid of the window. ZEO and `zoe.Storage` get no revert call.

### 4. What a revert cannot give back, and its refusals

The revert refuses, whole, before any write, with `Undo` (an existing error of undo, so the clients and the Python layer need no new variant). A damaged frame refuses it too, with its own corruption error (section 3, step 1).

- **No open window at W.** The store has no window, the window at W is closed or closing (its header is gone), or the pack at W ran without retention. A window below W does not revert while the window at W is not reverted. A window that keeps its header reverts, also after its close time when no close ran yet.
- **An object written again.** For each oid of the window, the oldest record of the oid that the pack left must follow the newest record that the pack moved: its previous serial is the tid of that record. An oid that a pack removed whole and that a later commit created again (a store with the serial 0, a restore, `copyTransactionsFrom`) breaks it. The revert would put an old history under a new object, so it refuses and names the oid.
- **A missing blob file.** A file of the window that is not in its place.

What a revert does not give back, by design:

- the derivations of the records that come back (section 1);
- a window that the close removed, also in part.

**A known limit: the text deltas.** The check of an object written again covers the records only. When the pack moved every delta of a key at or before P, a delta of that key committed after P has the previous serial 0. After the revert, the deltas of the window come back before it, and `zoe verify` (`Store::verify_text`) reports its previous serial. The live text of the key does not change: the newest delta of the key gives it, and that delta is after P.

A fork (ADR 0063). A fork refuses a base packed after its fork tid F: W > F. The window does not change it: a fork reads `records` of its base, never its window, so the window does not keep the fork alive. A revert of the base that sets W back to F or before lets the fork open again. Its proof holds: the revert gives back the transaction row at F if the pack removed it, with the same user, description and extension. A fork made at a tid after the pack is not changed by a revert of its base: the records that come back are older than what it reads at F. The pack of an overlay has its own window, in the tables of the overlay, under the same rules.

### 5. The watermark and undo during the window

During the window, W is P: an undo of a transaction at or before P is refused, as after any pack, because its records may be gone. After the revert, W is the watermark that the header held, and such an undo works again when the transaction is after that watermark. An undo of a transaction after P works during the window and stays after the revert: it writes new records after P. A revert after later commits keeps them (section 3).

The watermark can now go down. Its readers accept that: a pack at a tid before W still does nothing; the feed (ADR 0062) answers 410 for a `from` whose row a pack removed, and a revert gives the row back; a text index rebuilds when W is above its cap, never when W goes down; `zoe backup` refuses a chain when W is after its last tid, and a revert can lower W below it again.

### 6. The close

`pack-retention` is a number of days, an option of the open store, as `pack-gc`. It sets only the window of the packs that the open runs: 0, the default, opens no window. The pack that opens a window writes its close time in the header: the time of the pack plus the `pack-retention` that the pack ran with, in milliseconds since the Unix epoch, saturating at 2^64 − 1. The time of the pack is the time of its start, not of its end. No write changes the close time, so a later change of `pack-retention` changes no open window.

An open window is due when its close time is at or before the time of the close; a window whose revert started is never due. The close removes each window that is due, whatever the `pack-retention` of the open that runs it, and never a window that is not due: no open closes a window early, and an open with `pack-retention` 0 closes only the windows that are due.

The close runs:

- at the start of each pack, before its mark phase;
- in the sweep of `zoe serve` and of `zoe.Storage` (specification, "KV namespaces"), once a minute, for each writable store with a window.

The close holds the lock of a pack; the sweep skips its close while a pack runs. So a close never runs beside a pack: a pack runs its own close, and a pack that starts during the close of a sweep waits for it, as it waits for another pack.

The close first removes the header of each window that is due, in a backend write of its own: from then on the window cannot be reverted. Then it removes the rows of each window without a header, at most `pack-step` rows in each backend write under the commit sequencer, with a pause of `pack-pause` after each, as the steps of section 8. The close at the start of the offline `zoe pack` takes batches of 1,000 and no pause, as that pack does. Before each write, an intent file names the blob files of its rows. After the write, the close removes the files, syncs their directories and removes the intent, as a pack batch does today. The recovery of `blobs/tmp/` at the open (`blob/recover.rs`) removes a file that an intent file names when neither the store nor a window with a header has its blob record. So it removes the files of a window that closes, because its header is gone, and it keeps a file that an open window holds. A crash during the close leaves a window without a header; the next close goes on.

### 7. The marks and the kept revisions

A **mark** names a revision `(oid, tid)` and an owner: a short name, 1 to 255 bytes of UTF-8, such as `versions`. One revision can have marks of several owners. The mark keeps the record and its blob, nothing else. A mark is a row; the mark phase of a pack is its walk of the references from the root, another thing.

**What it keeps beside its record.** Nothing. The core cannot tell a sub-object that a version owns from a reference to a parent, a relation or a shared object. A closure of the references as of the tid of the version would keep large parts of a site for one version. So the caller marks each record that a version needs: the versioning backend knows the oids and the serials of the object, its annotations and its sub-objects when it makes a version, and marks each of them in the same transaction. A blob comes with the record that holds it.

**Where a kept revision goes.** A pack that would remove a marked revision moves it into `pack_kept`, out of `records`: the frame of its record and of its blob record, byte for byte, with the pack tid. Such a revision is a **kept revision**. The batch that moves it removes its derivation values in the same backend write, as for a removed record (ADR 0064, section 8), and `derivation_put` refuses a kept revision, as it refuses every revision that `records` does not hold. Its blob file stays in place. The intent file of the pack can name it: the open after a crash keeps a file whose blob record is in `pack_kept`. So `records` keeps a suffix of each history, and `load`, `loadBefore`, the iterator, `object_count` and `zoe verify` stay as they are. Three reads look into `pack_kept`: `loadSerial(oid, tid)` and `loadBlob(oid, tid)` when `records` has no row, and `history(oid, size)`, which gives the kept revisions of the oid with its records, newest first (amended by ADR 0069, section 6). A kept revision has no row in `txns` once the pack removed the row of its transaction; the tid gives its time, and `history` gives it an empty user and description.

The rule is the same with and without garbage collection, and for an object that no reader reaches: such an object goes from `records` as before, and its marked revisions go into `pack_kept`. A mark on a record that a pack keeps in `records` changes nothing.

**The release.** A pack also sweeps `pack_kept`: each kept row that no mark names goes, with its blob file behind an intent file, or into the window when the store keeps one.

**The calls.** A mark is set and cleared in a transaction, between `tpc_begin` and the vote:

- Python: `zoe.Storage.keep_revision(oid, tid, owner, transaction)` and `release_revision(oid, tid, owner, transaction)`, and the same methods of `zoe.zeo.ClientStorage`. `tid=None` names the record that the commit writes for `oid` (below).
- The wire: the calls `keepRevision(oid, tid, owner, txn)` and `releaseRevision(oid, tid, owner, txn)` of the protocol extension `marks`, sent as `storea` is sent, with the transaction id. A server without the extension does not offer it.
- The core: `Txn::keep(oid, Option<Tid>, owner)` and `Txn::release(oid, tid, owner)`.

**The errors of the calls.** `zoe.Storage` always has the calls. `zoe.zeo.ClientStorage` raises `Unsupported` in the asyncio mode, and when its server did not accept the extension `marks`. On the wire, a call of `marks` on a connection that did not declare the extension fails with `ValueError`, and the connection stays open. A read-only connection or store refuses both calls with `ReadOnlyError`. A bad argument fails with `TypeError` or `ValueError`.

**The vote.** The vote checks each keep after the resolution of its conflicts: the record exists, in `records`, in the log or in `pack_kept`, and is not a deletion. A keep with the tid `None` names the record that the commit really writes for `oid`: the transaction stores `oid`, and the resolution leaves a record of it. The split merge can resolve an oid that the transaction stored with no record (ADR 0048, section B2); a keep of that oid with `None` then fails. A failed check fails the vote with `NotFound` (`POSKeyError` in Python). A release of a mark that is not there does nothing. The commit leader writes the marks with the records of the commit, in the same backend write, and in the log as ops 11 and 12. A mark never waits for a lock of its oid and never conflicts.

**A keep or a release during a pack.** A committed mark can still be in the log, where a read of the table `pack_marks` does not see it. So a finish during a pack notes its keeps and its releases, as it notes its oids. Before each batch, and in the sweep of `pack_kept`, under the commit sequencer, the pack reads the noted keeps and releases with the table, in the order of their commits. So no batch removes a revision whose keep is committed but still in the log. The finish checks again, under the commit sequencer, each keep whose tid is at or before the pack watermark: the record must still be in `records` or in `pack_kept`. Else it fails only its member with `NotFound`, as the finish of an undo checks its tid against the watermark again. The watermark covers each pack that ran between the vote and the finish, also one that started and ended there. So no mark names a removed record: a finish before the batch makes the batch keep the record, and a batch before the finish fails the keep.

**`zoe pack --keep`.** `--keep`, true by default, keeps the marked revisions. `zoe pack --keep=false` packs as if no mark existed, and removes every mark and every kept row: into the window when the store keeps one, else for good. It is the one way to drop every version of a store at once. `zoe pack` runs offline, so no commit sets a mark during it. ZEO pack and `zoe.Storage.pack` always keep. A dry run counts the kept revisions and their bytes.

### 8. The paced pack (incremental pack)

A pack of `zoe serve`, of ZEO pack and of `zoe.Storage.pack` runs in steps. A step is one batch: at most `pack-step` records, text deltas, kept rows or empty transaction rows, in one backend write under the commit sequencer. After each step the pack pauses `pack-pause` milliseconds with no lock and no backend transaction held, so the commits that waited run. Defaults: `pack-step` 100, `pack-pause` 2. They are options of the open store, as `pack-gc`: the key of `<zoe>` and of a `[storages.NAME]` table, `zoe serve --pack-step` and `--pack-pause`, `zoe.Storage(pack_step=..., pack_pause=...)`.

The mark phase is not cut into steps. It holds no lock and no write transaction, so the reads and the commits run beside it; a pause in it made it 77 % longer and bought 3 µs at p99 of the reads (finding, section 6). The step bounds what a commit can wait for: one batch of 100 records in place of 1,000. At the 5,300 records a second that the finding measured for steps of 100, a step takes about 19 ms with its pause of 2 ms on the reference machine; a batch of 1,000 took about 100 ms.

`zoe pack`, offline, runs the full pack of today, batches of 1,000 and no pause: no other process holds the store, so a pause buys nothing. That is the full pack that the specification keeps for migrations.

**Between steps.** The pack keeps its state in memory, as today: T, the set of reachable oids, the work list of the mark phase, the cursor of the key scan, the noted finishes with their keeps and releases (section 7) and the tids of the kept deltas. It keeps nothing across a restart: the next pack at the same or a later tid marks again, and its batches skip what is gone. The mark phase of 15.5 million objects took 6 to 9 minutes on the store of the finding. A restart during a pack loses that time once. A state in the store would add a row of format 5, a write at each step and its own crash rules, to save it. So format 5 declares no state of a pack.

**The finishes during a slow pack.** The records at or before T never change during a pack: a commit gets a tid after T, and only the pack removes records at or before T. So the batches that pause between their steps work on the graph that the mark phase read, and the pack needs no write barrier. A finish notes its oids, and the pack marks what they refer to before each batch, outside and again under the commit sequencer, as ADR 0025 says. The list of noted finishes grows during the mark phase: a few bytes for each oid, keep and release of a finish.

**When the pack of a tid is done.** When its last step of the empty rows ends. The watermark goes with the first batch, as today. A stopped or a killed pack leaves W at T; the next pack at T or later removes the rest.

Generational pack stays out of scope (triage: could): each paced pack marks the whole graph once.

### 9. A pack without garbage collection

The same rules: a pack without garbage collection moves the records that it removes, the objects whose newest record at or before T is a deletion included, into the window, and moves the marked ones into `pack_kept`. It has no mark phase; its steps are the same.

### 10. The other tools

- **Dumps (ADR 0030).** A dump never holds the window: it is the undo of a pack, not data. A dump holds the marks and the kept revisions, which a version needs: ZOE-360 amends ADR 0030 with two entries (a mark; a kept revision with its pickle and its blob) and the next version of the dump. `zoe verify --backup` treats a kept revision as a record that the pack removed. A revert gives back records that a chain started during the window does not hold: ZOE-341 amends the rule of `zoe verify --backup` so that a record or a transaction of the store at or before the last tid of the first dump of the chain, that the chain lacks, is no difference. A restore of such a chain gives a store without these records. So `zoe backup` refuses to continue the chain when the watermark of the store is before the one of its first dump, and asks for a new full dump in a new directory; `zoe verify --backup` counts the current records that the chain lacks on a line of its own, also when a later pack raised the watermark again; and the report of `zoe pack --revert` says that such a chain needs a new directory (ADR 0030, the amendment of ZOE-424). A chain that started before the pack holds the records, and goes on.
- **`zoe verify`.** It reads each frame of the three tables, and each frame inside them. A window row without a header is not a fault: it is a close that a crash stopped. A kept row whose record `records` also holds is a fault. It reports the windows (P, time, close time, state, rows, bytes) and the kept revisions (count, bytes).
- **`zoe scrub` (ZOE-329).** It walks the frames of `pack_window`, `pack_marks` and `pack_kept`. In a plain store, it also walks the frames inside the payloads of `pack_window` and `pack_kept`. In an encrypted store, it checks each outer frame by its checksum and its flag, and opens no seal.
- **`zoe convert`.** FileStorage has no window and no marks: the conversion leaves both out and says so.
- **The outbox and the feed (ADR 0062, ADR 0064).** A pack keeps the transaction rows after the lowest live position of the consumers of the feed: these rows do not move. A row that moves into the window gives 410 to a `from` before W, as a removed row does.
- **A fork (ADR 0063).** Section 4.
- **An encrypted store (ZOE-325, ADR 0065).** A frame that the window or `pack_kept` moves is copied byte for byte: never decoded, never sealed again. It comes back under the same key in the same key space, so it opens as it was stored. The outer frames of tags 13 and 15, and the frames of `pack_marks`, are sealed as any frame of an encrypted store; the frames inside the payloads of tags 13 and 15 stay as they were stored, sealed already. The same key of these tables can be written again with another payload: the header of a window changes state; a pack at a tid that a revert gave back writes a header and rows under the same keys again; a mark can be set, cleared and set again with another tid in its payload. ADR 0065 takes no nonce from the key of a frame, so each of these writes is a new seal.
- **The quota of a store (N16).** The rows of `pack_window`, `pack_marks` and `pack_kept` count in the quota (`Store::stored_bytes`), as the rows of every key space do. Their blob files do not: the quota counts a blob file from its row in `blobs`, and a blob file of the window or of a kept revision has none. So a pack with retention frees nothing on the disk until the close. In the quota, it keeps the bytes of the rows that it moves, and frees only the blob files of the records that it moves, which stay on the disk until the close. The close frees the rows of the window.

### 11. The split of the cards

The split of the plan stands, in the order 360, 341, 342:

- **ZOE-360, the kept revisions:** the marks, the calls of section 7 on the wire and in Python, the ops 11 and 12 of the log, `pack_kept`, the reads of `loadSerial` and `loadBlob`, the sweep of the kept rows, `zoe pack --keep`, the dump entries (ADR 0030).
- **ZOE-341, the retention window:** `pack_window` with the close time in its header, `pack-retention`, the close in the pack and in the sweep, `zoe pack --revert` with its check, the state reverting and the refusal of the open, the rule of `zoe verify --backup`.
- **ZOE-342, the paced pack:** the steps, `pack-step`, `pack-pause`, the default of the online packs, the steps of the close, and the benchmark of F26.

This record overrides these texts of the cards. The planner rewrites them before the cards go to Ready:

- **ZOE-342 (#709).** "Incremental is the default of `Store::pack`, of ZEO's `pack` call and of `zoe pack`; `zoe pack --full` runs the pack of today", and step 3, "`zoe pack --full`": `zoe pack` stays the full pack, offline, and has no flag `--full`; the packs of `zoe serve`, of ZEO and of `zoe.Storage` run in steps (section 8). "A pack that a stop or a crash interrupts goes on from its last step": a pack keeps no state across a restart, and the next pack marks again (section 8). "the mark of a pack with garbage collection in steps": the mark phase is not cut into steps. "public Python API: none new": `zoe.Storage` takes `pack_step` and `pack_pause`.
- **ZOE-341 (#708).** "A marked revision (ZOE-360) never enters the window: the pack keeps it." A marked revision goes into `pack_kept`, not into the window. But a kept row that the sweep of `pack_kept` releases, and the marks and the kept rows that `zoe pack --keep=false` removes, do enter the window (section 1).
- **ZOE-360 (#727).** "A set and a clear never make a commit fail or wait." A keep fails the vote with `NotFound` when its record is not there, and fails its member at the finish when a pack removed the record after the vote (section 7); a release never fails, and neither waits. "and the records that it refers to as of its tid, when the ADR says so": a mark keeps its record and its blob, nothing that the record refers to (section 7).

## Consequences

- A pack can be undone during the retention, at the cost of a second write of each removed byte, and of the space of the window until the close.
- A version of the versioning backend survives every pack until its mark goes, and its records stay readable with stock `loadSerial` and `loadBlob`. The core keeps no list of versions: the backend keeps its own index.
- For the versioning backend (ZOE-343): a mark is not counted. Its key is the revision and the owner, so one release clears a revision that two versions share, unless each version uses its own owner. `loadBefore` and a historical Connection never see a kept revision, so a retrieve after a pack reads each record of a version with `loadSerial`, at the (oid, tid) that the index of the backend gives. `derivation_put` refuses a kept revision (section 7).
- The quota counts the rows of the window and of `pack_kept`, not their blob files, and a pack with retention frees nothing on the disk until the close (section 10).
- A pack never removes a record that a reader at T or later needs, with or without a window or a mark: the suffix rule of ADR 0025 holds.
- The online pack takes longer, and the commits and the reads during it keep a tail close to a store at rest.
- The pack watermark can go down, by a revert only.
- The tests of each card: the crash simulation of a pack with a window, of a revert and of a close (the prototype has the first two), the refusals of sections 3 and 4, a keep and a release during a pack, the reads of a store packed with a window against one packed without, the marks with and without garbage collection and on an object that no reader reaches, a paced pack against a full pack, and the benchmark of F26.

## Alternatives

- **A mark as a flag of the record frame.** It needs a write of the record to set it, a new frame of an old record, and it cannot hold several owners. Not taken.
- **Kept revisions left in `records`.** It breaks the suffix rule: a gap in the history of an oid gives a stale `loadBefore`, a current state to an object that no reader reaches or that a deletion ended, and dangling references to `zoe verify`. Not taken.
- **A mark that keeps the closure of the references as of its tid.** Section 7. Not taken.
- **A window as a flag on the rows that stay in place.** Every read would skip the flagged rows, and every read path would change. Not taken.
- **An online revert.** A lock of every oid of the window during the check and the writes, and readers that see records come back. Kept for later if a site needs it.
- **A state of the paced pack in the store, to go on after a restart.** It saves at most one mark phase for each restart, minutes on 15.5 million objects, and adds a row, its writes and its crash rules. Not taken.
- **Windows reverted in any order.** A revert of an older window under a newer one leaves a gap in the history of an oid. Not taken.

## What format 5 declares

Numbers in keys are big-endian, numbers in payloads little-endian. Each new frame has the header of ADR 0020: codec 0, previous serial 0, the branch id of the store (ADR 0063), and no flag of its own: flag 0; in a store with the `meta` row `encryption`, the flag `0x01` and the sealed form of ADR 0065. The payload sizes below are sizes before the seal; a sealed frame is 28 bytes longer. The frames inside a payload are the stored frames, byte for byte, sealed already in an encrypted store. The numbers are final: ADR 0064 takes the tags 10, 11 and 12 and the op 10 of the log; this record takes the tags 13, 14 and 15 and the ops 11 and 12; ADR 0063 and ADR 0065 take no tag and no op; the tag 6 stays reserved for `vectors`.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without the mechanism |
| --- | --- | --- | --- | --- | --- |
| table `pack_window`, a header | the byte 0; the pack tid P, `u64` (9 bytes) | a frame; payload, 25 bytes: bytes 0 to 7, the time of the pack in milliseconds since the Unix epoch, `u64`; bytes 8 to 15, the pack watermark that a revert sets, `u64` (0 for none): the one before the pack, or the tid of a later raise (section 1); byte 16, the state: 0 open, 1 reverting, and any other value fails the open with `Format`; bytes 17 to 24, the close time in milliseconds since the Unix epoch, `u64`: the time of the pack plus its `pack-retention` times 86,400,000, saturating at 2^64 − 1 | tag 13; no flag of its own, the seal flag of ADR 0065 on an encrypted store | with `pack-retention` above 0, in the pack batch that writes the watermark | the open refuses a store that has the table with `Format`, and the message names the retention window |
| table `pack_window`, a row | the tag of the key space that the row comes from, 1 byte: 1 `records`, 3 `txns`, 9 `text_deltas`, 14 `pack_marks`, 15 `pack_kept`; P, `u64`; the key of the row in that key space, as it was: `records` and `pack_kept` the oid then the tid, `u64` each; `txns` the tid; `text_deltas` and `pack_marks` their own keys | a frame; payload for tag 1: the length of the record frame, `u32`; the record frame as `records` stored it; then the frame of its blob record as `blobs` stored it, or nothing. For tags 3, 9, 14 and 15: the frame as its table stored it | tag 13; no flag of its own, the seal flag of ADR 0065 on an encrypted store | in the pack batch that removes the row | as above |
| table `pack_marks` | the oid, `u64`; the tid, `u64`; the length of the owner, 1 byte, 1 to 255; the owner, UTF-8 | a frame; payload, 8 bytes: the tid of the commit that set the mark, `u64` | tag 14; no flag of its own, the seal flag of ADR 0065 on an encrypted store | at the fold, or the direct batch, of the first commit that keeps a revision | the open refuses a store that has the table with `Format`, and the message names the marks |
| table `pack_kept` | the oid, `u64`; the tid, `u64` (the key of the record) | a frame; payload: the pack tid that moved it, `u64`; the length of the record frame, `u32`; the record frame as `records` stored it; then the frame of its blob record as `blobs` stored it, or nothing | tag 15; no flag of its own, the seal flag of ADR 0065 on an encrypted store | in the first pack batch that removes a marked revision | the open refuses a store that has the table with `Format`, and the message names the kept revisions |
| op 11 of an entry of the log: a mark | in the body of an entry: the byte 11; the key length, `u16`; the key of `pack_marks`; the length, `u32`; the frame of the mark as `pack_marks` stores it | — | the frame has tag 14 | in each entry of a commit that keeps a revision, after its ops of the outbox; the key holds the tid of the commit when the call gave `None` | the open fails with `Format` at the read of the entry: an op that the build does not know |
| op 12 of an entry of the log: the removal of a mark | the byte 12; the key length, `u16`; the key of `pack_marks` | — | — | in each entry of a commit that releases a revision, after its ops 11 | as op 11 |
| `meta` `pack_watermark` | unchanged | unchanged: a tid, 8 bytes big-endian, as the other rows of `meta` | not a frame | unchanged | no change. Its meaning grows: a revert sets it to the watermark that the header holds, or removes it |

No row of `meta`, no flag of a frame of its own and no state of a pack. The rules of the mechanisms are not part of the format: the retention, the step and the pause, `--keep`. They need no row. The close time that the retention gives a window is in the header of the window.

## Amendment (ZOE-379): a damaged header is a finding

Status: accepted. Card ZOE-379, from the review of ZOE-341 (#792). It changes no on-disk format and no wire call. It changes the rule of the open of section 3 and the tools of section 10.

Section 3 makes each open read the header of each window, so a header frame that fails its checksum, from one flipped bit, failed every open with `Format`: the opens of `zoe scrub`, `zoe verify` and `zoe pack --revert` too. No tool then named the damage, and the operator could not tell a damaged header from a revert that did not end.

1. **A header that does not read.** Its frame fails its checksum or another check of the frame, or its payload does not decode: a length other than 25 bytes, or a state byte other than 0 or 1. The open tells it from a header in the state reverting.
2. **The writer open** refuses both with `Format`, each with its own message. A header that does not read names its pack tid and `zoe scrub`; a header in the state reverting names `zoe pack --revert`, as section 3 says.
3. **`zoe scrub` and `zoe verify`** open a store with a header that does not read (`Options::damaged_headers`, which only a read-only open takes, and the repair of such an open) and report the header as a fault or a finding of `pack_window` with its pack tid, as they report another damaged frame. The scrub also decodes the payload of each header of a plain store. `zoe verify` gives the window with the mark that its header does not read, and the rows and the bytes of the window. They write nothing. A header in the state reverting still refuses their open: the store opens only for the revert.
4. **`zoe pack --revert`** refuses a header that does not read with `Format`, and the command exits with 1. It checks the store on a read-only database before it opens the database for writes, so the refusal writes no byte. A database that a writer left open does not open read-only: the open for writes repairs it first, as every writer open does.

### Reasons

- A header that does not read can hide the state reverting. So a writer open, a read-only open of the skins and the revert refuse it: a reader of a store whose revert did not end can get a stale record. `zoe scrub` and `zoe verify` read no record for a client, and their report is the way to find the damage.
- The scrub and the check of `zoe verify` already name every other damaged frame by its key space and its key. A header is one more frame.

### Alternatives of the amendment

- **Every read-only open passes a header that does not read.** `zoe serve --read-only`, `zoe backup` and `zoe.Storage(read_only=True)` would then serve a store whose revert perhaps did not end. Not taken.
- **The revert repairs a header that does not read.** The revert cannot tell whether the window was open or reverting, so it cannot know which rows to put back. Not taken.
