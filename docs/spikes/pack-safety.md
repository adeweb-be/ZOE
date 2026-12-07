# Finding: pack safety, the retention window, the marked revisions and incremental pack

Card ZOE-340; requirement F26, the sections "Pack safety" and "Pack" of the specification, ADR 0025, the triage rows "Retention rules" and "Generational pack", the glossary term Retention window, and the rows Q2 and Q5 of the plan of phase 7. The prototype and its probe are on the branch `spike/ZOE-340` at [`e733d1b3`](https://github.com/adeweb-be/ZOE/tree/e733d1b3504f78590142f4fe9649430cc2ca26a9), not for merge. The decision that follows is ADR 0066 (proposed). It ends with the section "What format 5 declares".

**Verdict.** A pack with a retention window moves each row that it removes, as its stored frame byte for byte, into one table `pack_window` under its pack tid, with a header that holds the time of the pack and the watermark before it. No read path sees the window. `zoe pack --revert` gives back the window at the pack watermark, offline, after a check that refuses the whole revert when an object of the window was written again or a blob file is missing; the commits after the pack stay. The close removes the header first, then the rows and the blob files behind intent files, at each pack and in the sweep. A mark keeps one revision for an owner, nothing that it refers to: a pack moves a marked revision into `pack_kept`, out of `records`, so every read but `loadSerial` and `loadBlob` stays as it is. An incremental pack is the pack of today in steps with a pause after each: it keeps its state in memory and marks again after a restart, because a mark of the 15.5 million objects of a 14 GB store takes 6 to 9 minutes, which a restart loses once. ZOE format 5 declares three tables, two ops of the log and no state of a pack.

**The numbers, in short.**

- **The store.** The fixture `catalog-1m` (a catalog of one million entries), moved to format 4, then 2.0 million of its objects written again with their own state: 14.0 GB, 15.5 million objects, 17.5 million records. A pack at the last tid removes 2.0 million records, 0.91 GB of pickles, and no object.
- **Reads.** `loadBefore` in the process, four threads with no pause: p99 8.3 µs at rest, 15.6 µs during the mark of a full pack, 12.8 µs during its batches; 12.4 and 11.8 µs during a paced pack. The budget of B2 is 300 µs through `zoe serve`. Every pack keeps the reads inside it.
- **Commits.** A commit of 10 records every 20 ms: during the batches of a full pack, p50 39 ms and p99 202 ms, because a commit waits for a batch of 1,000 records; during the batches of a paced pack (steps of 100, a pause of 2 ms), p50 4.8 ms and p99 54 ms. The tail above p99 (0.3 to 1.1 s) is the same at rest: the syncs of the disk.
- **Time.** A full pack took 734 s (mark 527 s, 2,012 batches 207 s); a paced pack 1,313 s (mark 933 s, batches 380 s); a full pack with a window 759 s (mark 503 s, batches 256 s). The mark of a read-only dry run took 356 s. The process peaked at 2.3 to 2.7 GB.
- **The window.** It adds about a quarter to the time of the batches, and 0.8 GB to a file of 14.0 GB for 0.91 GB of pickles. The revert of its 2.0 million records took 233 s, with no other load. A close of 1,002 rows took under 0.05 s.

## 1. The retention window (question 1)

**Where the rows go.** A table of its own, `pack_window`, with one row for each row that the pack removes. The key is the tag of the key space of the row, the pack tid P, then the key of the row in its key space; the value is a frame of tag 13 whose payload is the stored frame of the row, byte for byte. A record and its blob record share one row. A header row at P (tag byte 0) holds the time of the pack, the watermark before the pack and the state of the window. Three other shapes were weighed:

- *A mark on the row that stays in place.* Every read path of `records`, `txns`, `txn_oids`, `text_deltas` and `text_txn` would skip the marked rows, and every index would keep keys of removed records. The window would cost every read, inside and outside the window.
- *A key space for each key space.* Five more tables for the same rule, and five more declarations in format 5.
- *Moved frames decoded and encoded again.* A frame encoded again could change codec or seal; the stored bytes keep their checksum and their nonce (section 9).

**What a reader sees.** Nothing of the window: no read opens it. The test `the_window_changes_nothing_that_a_reader_sees` packs two stores with the same commits, one with a window and one without, and compares the records, the transaction rows and `object_count` of the two: they are equal.

**What a revert puts back**, and how the prototype checks it:

| Part | In the window | Back by the revert |
| --- | --- | --- |
| records | the record frame, with its blob frame (tag 1) | `put_record_back`: the frame into `records`, its key into `txn_oids` |
| keys of the transaction index | not kept | derived from the key of the record |
| blob records | inside the row of their record | into `blobs` |
| blob files | not moved; they stay in place until the close | nothing to do; the check finds each file |
| oid counts of the rows | not kept | each record that comes back counts in its row |
| removed transaction rows | the frame of `txns` (tag 3) | into `txns` with a count of 0, then counted |
| `object_count` | not kept | the write of each batch counts the oids that have records again, as a commit does |
| text deltas | the frame of `text_deltas` (tag 9) | into `text_deltas`, with the key of `text_txn` |
| derivations (ADR 0064) | not kept: a cache | computed again on a read |
| kept revisions (section 7) | moved by the pack into `pack_kept` with its tid; swept ones into the window (tag 15) | back into `records`, or back into `pack_kept` |
| marks removed by `--keep=false` | the frame (tag 14) | into `pack_marks` |

The test `a_revert_gives_back_the_store_before_the_pack` compares every record with its data, every transaction row, `object_count`, the watermark, `pack_kept` and `pack_marks` before the pack and after the revert: they are equal, and the window is empty.

## 2. The watermark and undo during the window (question 2)

During the window W is P, so an undo of a transaction at or before P is refused, as after any pack. The revert sets W back to the watermark before the pack (`set_pack_watermark` in the prototype; the row goes when there was none), and such an undo works again for a transaction after that watermark. An undo of a transaction after P writes new records after P and stays.

A revert after later commits gives back the records of the window and keeps the commits: the test `a_revert_keeps_the_commits_after_the_pack` commits a new object and a new revision of a packed object after the pack, reverts, and finds every record from before the pack, the three records of the later commits, the count of objects plus one, and the later revision current.

With two windows, only the one at W reverts: `only_the_window_at_the_watermark_reverts_newest_first` packs at t3 then t4, reverts to the state after the pack at t3, then to the state before both packs. A revert of the older window first would leave a gap in the history of an oid.

## 3. The close (question 3)

`pack-retention` is in days, an option of the open store as `pack-gc`; 0 keeps no window. In the prototype, the header holds the time of the pack, so a change of the retention applies to the open windows. Both the next pack and the sweep close: each pack closes the due windows before its mark (in the prototype, a pack with retention 0 closes all), and the sweep of `zoe serve` and of `zoe.Storage` closes them once a minute. A store that nobody packs then still frees its window. ADR 0066 departs from the prototype here: the header also holds a close time, the time of the pack plus the retention that the pack ran with, so a change of the retention changes no open window, and no open closes a window before its close time.

The close removes the header first, in a write of its own, so a window is either revertible whole or closing. Then it removes the rows of the windows without a header in batches. The blob files that a pack names today in its intent files are named by the close instead: an intent file for the files of each batch before its write, the files removed after it, then the intent. The recovery of `blobs/tmp/` at the open needs no change, because a file of the window has no blob record. The pack itself writes no intent for a record that it moves, and removes no file.

The tests: `a_closed_window_cannot_be_reverted` closes nothing at the time of the pack, closes the window two days later, finds the store as packed and the window empty, and the revert refused; `a_pack_without_retention_closes_every_window` closes a window at the next pack of a store opened without retention.

## 4. What a revert cannot give back, and its refusal (question 4)

The cases, each with its behaviour in the prototype:

| Case | Behaviour | Test |
| --- | --- | --- |
| no window at W: no pack with retention, or a second revert | refused, `Undo`, nothing written | `a_revert_gives_back_the_store_before_the_pack` |
| the window at W is closed or closing | refused, `Undo` | `a_closed_window_cannot_be_reverted` |
| an object that the pack removed whole, created again by a later commit (a store with the serial 0) | refused, `Undo` with the oid; the store and the header unchanged | `a_revert_refuses_an_object_created_again_and_changes_nothing` |
| a blob file of the window is missing | refused, `Undo` with the oid | the check is in the prototype; no test |
| an older window under a newer one | not reverted until the newer one is | `only_the_window_at_the_watermark_reverts_newest_first` |
| a revert that a crash stopped | goes on at the next revert, with no check | the crash simulation, section 6 |
| the derivations of the records that come back | not given back; computed again | by design |

The check for an object written again: for each oid of the window, the oldest record that the pack left must follow the newest record that the pack moved, its previous serial equal to that tid. A commit can still be in the log and not yet in the tables, so the revert folds the log before its check, as the pack does. The prototype showed it: without the fold, the check found the key of the new record through the log, then no frame for it in the tables.

**A fork.** ADR 0063 refuses a base packed after the fork tid F. A fork reads `records` of its base, never its window, so a window does not keep a fork alive. A revert of the base sets W back to the watermark before the pack; when that is at or before F, the fork opens again, and its proof holds because the revert gives back the transaction row at F with its user, description and extension. A fork made after the pack is not changed by a revert of its base.

The revert is offline, under the exclusive lock of the folder. An online revert would have to stop each commit that writes an oid of the window between the check and the last batch.

## 5. Incremental pack (question 5)

**What a step is.** The pack of today has one long part, the mark, and short parts, the batches. A commit waits only for a batch: the batch holds the commit sequencer for its write, and the mark holds nothing. So a step is one batch of at most `pack-step` records, deltas or empty rows, and the pack pauses `pack-pause` after it, with no lock and no backend transaction held. The prototype (`Store::pack_paced`) also cuts the mark into steps of reads with a pause after each; the measures of section 6 show that this pause makes the mark 77 % longer and changes the p99 of the reads by 3 µs, so ADR 0066 leaves the mark whole. `a_paced_pack_removes_what_a_full_pack_removes` checks the report and the store of a paced pack against a full pack, with a step of 1. The defaults that ADR 0066 proposes, a step of 100 and a pause of 2 ms, are the ones measured.

**What a pack keeps between steps.** The state of today, in memory: T, the reachable set, the work list of the mark, the cursor of the key scan, the noted finishes, the tids of the kept deltas. Nothing across a restart: the next pack marks again. The mark of the store of section 6 (15.5 million reachable objects, 14 GB) took 356 s in a read-only dry run and 503 to 566 s under load, with a peak of 2.3 to 2.7 GB for the whole process. A restart loses that time once. A state in the store would hold the reachable set (124 MB at 8 bytes an oid) and the work list, written at each step, with its own crash rules and a row of format 5, to save one mark for each restart. A commit cannot change the graph at or before T, so such a state would stay valid; it is the cost, not the correctness, that rules it out.

**How the finishes keep their objects.** As today: the records at or before T never change during the pack, so a mark that pauses reads a frozen graph and needs no write barrier; each finish notes its oids, and the pack marks what they refer to before each batch, outside and again under the sequencer.

**When the pack of a tid is done.** When the step of the last empty row ends. The watermark goes with the first batch, as today.

## 6. The cost (question 6)

**Method.** The probe `examples/pack_probe.rs` of the branch, in release, on the reference machine (22 cores, 31 GB of memory, ext4 on an NVMe disk that is 92 % full and that other sessions use), under the heavy lock, one run at a time with at least 14 GB of memory available. The store is a copy of the fixture `catalog-1m`, a store of 11.2 GB with one record for each of its 15,536,816 objects: a pack of it removes nothing. So the probe moved a copy to format 4 (5.4 s), then wrote 1,999,989 objects again with their own state in 2,000 commits of 1,000 records (183 s): 14.0 GB, about 2.0 million records for a pack to remove. Each run starts from a fresh copy of that store and opens it with the options of the run.

The load: four reader threads call `Store::load_before(oid, Tid(u64::MAX))` with no pause, on 200,000 oids that the probe samples across the store; one writer thread commits a transaction of up to 10 of these objects, each with its own state, then sleeps 20 ms. Each call goes into a histogram of its phase: 60 s at rest, the mark, the batches, 30 s after. Then the pack at the last tid: `pack_until` for the full pack (batches of 1,000), `pack_paced` with a step of 100 and a pause of 2 ms for the paced pack, `pack_until` on a store with a retention of one day for the window. The run with the window then reverts, packs again for at least 120 s and closes.

This is the core in the process, not B2: B2 measures `loadBefore` through `zoe serve` and its wire. The pack adds its cost in the core, so the comparison holds: at rest the core gives 8 µs at p99, and the budget of B2 is 300 µs.

**Results.** Latency in µs for the reads and in ms for the commits; p50 / p99 / p999.

| Run and phase | Duration | `loadBefore` (µs) | Commit (ms) | Commits per s |
| --- | --- | --- | --- | --- |
| full, at rest | 60 s | 4.5 / 8.3 / 16.7 | 33 / 129 / 634 | 20 |
| full, mark | 527 s | 5.2 / 15.6 / 32.2 | 3.0 / 79 / 328 | 36 |
| full, batches (2,012 of 1,000 records) | 207 s | 5.4 / 12.8 / 29.5 | 39 / 202 / 329 | 17 |
| full, after | 30 s | 5.7 / 9.7 / 17.7 | 37 / 134 / 388 | 19 |
| paced, at rest | 60 s | 4.4 / 8.6 / 18.2 | 3.1 / 117 / 259 | 27 |
| paced, mark (a pause of 2 ms each 100 reads) | 933 s | 5.1 / 12.4 / 23.8 | 3.0 / 90 / 312 | 35 |
| paced, batches (of 100 records, a pause of 2 ms each) | 380 s | 5.3 / 11.8 / 23.9 | 4.8 / 54 / 405 | 34 |
| paced, after | 30 s | 5.4 / 9.4 / 18.3 | 37 / 127 / 307 | 20 |
| window, at rest | 60 s | 4.5 / 8.2 / 16.6 | 36 / 123 / 156 | 17 |
| window, whole pack (mark 503 s) | 759 s | 5.4 / 15.2 / 32.6 | 2.9 / 168 / 340 | 30 |
| window, after | 30 s | 5.0 / 8.8 / 16.8 | 33 / 116 / 127 | 20 |

The maximum of a read reaches 43 to 236 ms in most phases, at rest too: a few calls in hundreds of millions: the scheduler and the disk, not the pack. The p50 of a commit at rest and after a pack moves between 3 and 37 ms from run to run: the write-back of the copy of 14 GB just before the run and of the pack itself slows the syncs. The phases inside one run compare better than the runs.

What the numbers say:

- **Reads stay in the budget with any pack.** The mark and the batches double p99 at most, from 8 to 16 µs, twenty times under the budget of B2. A pack holds no lock that a read waits for: the mark reads, and a batch is one write transaction of redb, which readers do not wait for.
- **Commits wait for the batches.** A commit takes the commit sequencer, which a batch holds for its write. A batch of 1,000 records takes about 100 ms here, so the commits during the batches of a full pack get p50 39 ms and p99 202 ms, and their rate halves. Batches of 100 bring p50 to 4.8 ms and p99 to 54 ms, under the p99 at rest of these runs. The mark holds no lock, so the commits during the mark are as fast as the fastest at rest.
- **Pacing the mark buys little.** It took the mark from 527 to 933 s and its p99 of reads from 15.6 to 12.4 µs. The cost is the pause: 155,000 pauses of 2 ms.
- **The window costs writes, not reads.** The batches with a window took 256 s against 207 s, the file grew by 0.8 GB more, and the reads did not change.
- **The mark is the long part of a pack.** 15.5 million reachable objects took 6 to 9 minutes under load, 6 minutes alone. The batches are about 100 s for each million records removed.

**The scaling argument.** The store is 14 GB, above the 10 GB of the question, so no size is extrapolated. The mark grows with the reachable objects (about 30,000 a second here, under load), the batches with the removed records (about 10,000 a second in batches of 1,000, 5,300 in paced steps of 100), and neither with the bytes of the file. A Plone store of 10 GB holds fewer, larger records than this catalog, so its mark is shorter. The cost of a batch to a commit is its time under the commit sequencer, which the step bounds whatever the size of the store.

## 7. The marked revisions (question 7)

**The form.** A row of its own in `pack_marks`: the oid, the tid, the length of the owner and the owner; payload, the tid of the commit that set it. A flag of the record frame would need a new frame of an old record to set it, and could not hold several owners.

**The calls.** In a transaction: `keep_revision(oid, tid, owner, transaction)` and `release_revision(oid, tid, owner, transaction)` on `zoe.Storage` and `zoe.zeo.ClientStorage`, the calls `keepRevision` and `releaseRevision` of the wire extension `marks`. `tid=None` names the record that the transaction stores. A version is made in a commit, so the mark goes in the same transaction as the record, and the log carries it (ops 11 and 12). The prototype sets the mark outside a transaction, in one backend write under the sequencer; the ops of the log are not built.

**What a mark keeps beside its record.** Nothing but its blob. The versioning backend retrieves an object with its annotations, blobs and sub-objects as of the tid of the version, but the core cannot tell an owned sub-object from a reference to a parent, a relation or a shared object, and a closure as of an old tid keeps large parts of a site for one version. The backend knows the oid and the serial of each record of a version when it makes the version, so it marks each one; it reads them back with `loadSerial`.

**Where a kept revision goes.** Not in `records`. A kept revision left there makes a gap in the history of its oid, and a gap breaks four reads: `loadBefore` between the kept revision and the next record gives the kept one, a stale state; an object that no reader reaches keeps a current record after a pack with garbage collection; an object whose newest record is a deletion gets its kept revision as its current state; `zoe verify` finds the references of these records dangling. So a pack moves a marked revision into `pack_kept`, out of `records`. Only `loadSerial` and `loadBlob` read it there. The tests: `a_mark_keeps_an_old_revision_for_load_serial_only` (the kept revision reads by serial; `loadBefore` and `history` are those of a pack without the mark; the release and the next pack remove it), `a_mark_keeps_a_revision_of_an_unreachable_object` (the object goes, the revision stays readable by serial).

**The rule with and without garbage collection, and for an unreachable object.** One rule: a revision that a pack removes and that a mark names goes into `pack_kept`. A mark on a record that the pack keeps changes nothing.

**`--keep`.** `zoe pack --keep`, true by default, keeps the marked revisions; `--keep=false` packs as if no mark existed and removes the marks and the kept rows, into the window when the store keeps one (`a_pack_that_does_not_keep_ignores_and_removes_the_marks`). A revert gives back the kept revisions that its pack moved and the kept rows that it swept (`a_revert_gives_back_a_kept_revision_and_a_released_one`).

## 8. What ZOE format 5 declares (question 8)

ADR 0066, section "What format 5 declares": the table `pack_window` (tag 13) with its header and its rows, the table `pack_marks` (tag 14), the table `pack_kept` (tag 15), the ops 11 (a mark) and 12 (the removal of a mark) of the log, and the meaning of `pack_watermark`, which a revert can lower. No row of `meta`, no flag of its own, and no state of a pack: question 5 keeps none in the store. The tags 10 to 12 and the op 10 belong to ADR 0064; the tags 13 to 15 and the ops 11 and 12 are final. The prototype writes these bytes (`format/pack.rs` on the branch), with a header of 17 bytes: ADR 0066 adds the close time, 8 bytes more.

## 9. The other rules (question 9)

- **A pack without garbage collection.** The same window and the same marks: the objects whose newest record at or before T is a deletion move into the window.
- **The dumps.** A dump never holds the window. It holds the marks and the kept revisions, which a version needs: two entries and a new dump version, in ZOE-360. A chain started during the window lacks the records that a revert gives back: `zoe verify --backup` needs a rule for them (ZOE-341).
- **`zoe scrub`.** It walks the frames of the three tables and, in a plain store, the frames inside the payloads of `pack_window` and `pack_kept`. In an encrypted store, it checks each outer frame by its checksum and its flag, and opens no seal.
- **A fork.** Section 4. The overlay packs with its own window and its own marks.
- **An encrypted store (ZOE-325).** A moved frame keeps its bytes and its nonce, and comes back under its own key and key space, so it is never sealed again. The constraint for ADR 0065: the same key of these tables gets another payload over time (the state of a header, a header and rows written again at a pack tid that a revert gave back, a mark set, cleared and set again), so the nonce of a frame must not come from its key alone.

## 10. The prototype

The branch `spike/ZOE-340`, in `crates/zoe-core`:

- `format/pack.rs`: the keys and payloads of the three tables.
- `backend.rs`, `redb/`, `wal/read.rs`: raw access to the tables, the put of a stored record frame with its index key and its count, and a watermark that can go down.
- `pack/mod.rs`: the moves into the window and into `pack_kept`, the header with the watermark, the paced pack.
- `pack/safety.rs`: the revert and its check, the close, the marks, the sweep of `pack_kept`, the reads of `loadSerial` and `loadBlob`, and 13 tests.
- `examples/pack_probe.rs`: the probe of section 6.

The crash simulation: `every_crash_image_of_a_pack_and_its_revert_reverts_to_the_store_before` marks a revision, packs with a window in batches of one record, then reverts. Every crash image after the mark opens, gets a revert when it has a window, and then equals the store before the pack, byte for byte in its records, its rows, its count, its watermark, its marks and its kept rows. The images in the middle of the revert go on from the reverting state. The 30 tests of the pack of today pass with the changes.

Not built or not tested: the marks in a transaction and the ops 11 and 12 (the prototype writes a mark in a backend write of its own, under the commit sequencer), the calls on the wire and in Python, the refusal of an open of a reverting store, the close in the sweep, the dump entries, `zoe verify` and `zoe scrub` of the tables, blob files and text deltas in the tests, the crash simulation of the close, and a dry run that counts the kept revisions.

## 11. Decisions for the human

Each with the options and the recommendation of the spike, which ADR 0066 writes.

1. **Where the revert runs.** (a) `zoe pack --revert`, on a store that no process holds: no commit races the check, and no reader sees records come back. (b) An online call of `zoe serve`, with a lock of each oid of the window from the check to the last batch. Recommended: (a). A revert is a rare act after a mistake.
2. **Where a kept revision lives.** (a) In `pack_kept`, out of `records`; `loadSerial` and `loadBlob` read it there. (b) In `records`, with a rule in `loadBefore`, `history`, the iterator, `object_count` and `zoe verify` that skips a kept revision. Recommended: (a). It changes two reads, not five, and keeps the suffix rule of ADR 0025.
3. **What a mark keeps.** (a) Its record and its blob; the versioning backend marks each record of a version. (b) The closure of the references of the record as of its tid. Recommended: (a). The core cannot tell an owned sub-object from a reference to a parent or a relation.
4. **The steps of an online pack.** (a) A step is a batch of 100 records, a pause of 2 ms after it, and a mark with no step. (b) The mark in steps too, as the prototype does. (c) Other defaults: a step of 1,000 halves the time of the batches and lets a commit wait about 100 ms. Recommended: (a), the measured defaults.
5. **The state of a pack across a restart.** (a) None: the next pack marks again. (b) A state in the store, in format 5. Recommended: (a). It costs one mark, 6 to 9 minutes on 15.5 million objects, once for each restart.
6. **The dumps and the versions.** (a) A dump holds the marks and the kept revisions: two entries and a new version of the dump, in ZOE-360. (b) A dump leaves them out, and a restore loses every version. Recommended: (a).
7. **`zoe pack --keep=false`.** (a) It removes every mark and every kept row, into the window when there is one. (b) It ignores the marks for this pack only, and leaves marks that name nothing. Recommended: (a).
