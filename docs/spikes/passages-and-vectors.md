# Finding: the passages of a text and the stored form of their vectors

Card ZOE-390; requirement F21 ("versioned passages", "rebuild without Plone", "as-of correctness under write load"), F34, "Retrieval, `zoe-vectors`", items 1, 2 and 5, the row `builtin` of its table of backends, ADR 0064, section 13, ADR 0060, ADR 0020 and ADR 0067, and the rows Q1, Q2, Q6 and Q8 of the plan of phase 8 (#850). The prototype is on the branch `spike/ZOE-390` at [`b0d09190`](https://github.com/adeweb-be/ZOE/tree/b0d09190720de7b57b10c21b73d80841d01f38f6), not for merge. The decision that follows is ADR 0071 (accepted). It ends with the section "What format 6 declares".

**Verdict.** A passage is two byte offsets into the text of one text delta: the store keeps no copy of its text. A vector is a row of the key space `vectors` (tag 6) whose key is the key of its text delta, then the model and the number of the passage. So the rows of a delta are one range of keys: a put replaces them in one write, a pack removes them with their delta, and a read as of a tid reads only under the key of the live delta, so it never gives a vector of a text that is not live at that tid. A put is one backend write outside the transaction, with no sync, that checks its delta in the same write, as the put of a derivation. The follower runs in the process that holds the lock of the store. It keeps one position for each catalog, model and fingerprint of the policy, as a named consumer of the feed, embeds the live text of each changed key and acknowledges after its puts, so its position moves only after they are durable. Format 6 declares one table, a format name and the step of `zoe migrate`, and no row: the policy is a key of the durable namespace `zoe.vectors`, and the position is a row of `outbox_consumers` of format 5.

**The numbers, in short.** The machine was shared with other agents, so each time is noisy; the timed runs on `small` and `medium` ran twice or more.

- **The passages (question 1).** The texts of `SearchableText` of the B5 fixtures, cut into passages of at most 1,000 characters with an overlap of 200: `small` 685 texts and 2,962 passages, `medium` 4,865 and 22,046, `large` 27,609 and 126,521, `xlarge` 249,988 and 1,103,674. A Document gives 5 passages at its median and 9 at most; a File or a Folder gives 1.
- **The bytes for each passage (question 2).** In the pages of redb on `medium`, with a model id of 8 bytes (9 bytes in the runs at 1,024 components): at 384 components 2,120 bytes in float32, 1,060 in float16 and 530 in int8; at 768, 4,239, 2,120 and 1,060; at 1,024, 8,338, 4,242 and 1,414. The rows hold 1,627, 3,163 and 4,188 bytes in float32. Two rows of 1,627 bytes share a page of 4 KiB of redb, a row of 2,140 bytes takes a page alone, and a row of 4,188 bytes takes two: so the bytes step with the dimension and the encoding.
- **The table on a B5 fixture (question 2).** On `small`: 6.3 MB at 384 in float32, 12.6 MB at 768 in float32 or 6.3 MB in float16, 24.7 MB at 1,024 in float32 or 12.6 MB in float16, beside 67.4 MB of `zoe.redb`. On `xlarge`, from its passages: 4.7 GB at 768 in float32, 2.3 GB in float16, 9.2 GB at 1,024 in float32.
- **A put (question 4).** One put holds the passages of one text: 19 to 33 µs at its median, 28 to 58 µs at p99, on `small`, `medium` and `large`. Beside commits, a put waits for the writer of redb: its p99 was 13 to 15 ms and its maximum 14 to 40 ms.
- **The commits beside the puts (question 4).** Four writers, each commit 30 records of 2,600 bytes and one text delta, with the follower on and off. With the log (the default): p50 0.20 to 0.32 ms and p99 0.43 to 2.1 ms in both, with no difference beyond the noise between runs. With the log off, each batch a write of redb with a sync: p50 4.2 and 5.1 ms with no follower, 4.9 and 5.9 ms with it, and 16 % fewer commits a second. The half with no follower always ran first, and the store grew during each round, so the 16 % can be high. Each run started on a new store.
- **A read as of a tid (question 3).** The live text and the vectors of one document: 8 to 10 µs at the median, 12 to 16 µs at p99, at the last tid and at the tid of the end of the load, 8,000 commits before it on `medium`. A whole index as of a tid (`medium`, 4,865 texts and 62,913 rows of vectors): 53 to 54 ms.

## Question

The card asks seven questions: the passage; where a vector lives; the read as of a tid; the write; the follower; the rules of the key space in the tools; and the declaration of format 6 with the step of `zoe migrate`. Sections 1 to 7 answer them in that order. Section 2 gives the bytes and the sizes of step 2, sections 3 and 4 its times. The section "The options and the recommendation" gives what the human decided in ADR 0071.

## Method

- **Code.** `main` at `a2d043ca`. The prototype adds to `zoe-core` the key space `vectors` (`KeySpace::Vectors`, tag 6, `format/mod.rs`), its key and payload codec (`format/vectors.rs`), the write and the scan of the table (`redb/vectors.rs`), the check of the delta in the backlog of the log (`wal/read.rs`), the removal of the vectors of a delta by pack (`redb/write.rs`, in `remove_text`), the calls of the store (`vectors.rs`: `vector_put`, `vectors_of`, `vectors_as_of`, `text_live`, `vector_drop`, `table_stats`) and the error variants `InvalidVector`, `NoDelta` and `CorruptVector`. It adds to `zoe-vectors` the cut (`chunk.rs`), the policy (`policy.rs`), the provider trait and a stub (`provider.rs`), the follower (`follow.rs`), the tests of the invariants (`tests/prototype.rs`), the harness of the measures (`examples/measure.rs`) and the script of the texts (`spike/corpus_texts.py`).
- **What the prototype leaves out.** The format name stays `ZOE format 5`, and no open refuses the table. No `zoe migrate`, no dump, no `zoe convert`, no `zoe verify`, no scrub, no bit-flip case, no dry run count, no fork, no mirror (the harness gives the `portal_type` of each rid), no read of the namespace `zoe.vectors`, no fingerprint, one model, no pass: the first step of the follower subscribes at the tid 0 and reads every key from there.
- **Where the prototype differs from ADR 0071.** A put of an encrypted store fails with `InvalidVector`, not `Unsupported`. A put takes a passage whose start is its end, and checks neither that the starts increase nor that the components are finite. Its errors are those of the ADR for the rest: `NoDelta` for an absent delta, `CorruptText` for a frame of the delta that does not decode, `InvalidVector` for an unindex. `vector_drop(model, limit)` scans the table from its start in each write, with no catalog and no cursor. A put does not check the quota. The rows of `vectors` do not count toward `pack-step`. The `CorruptVector` error holds the xxh3-64 hash of the key. The encoding 3, int8 with a scale, has the layout of the declaration.
- **The stub provider.** The vector of a text is a unit vector whose components a splitmix64 sequence gives, seeded by the xxh3-64 hash of the text. It has no model, so no time of a model is in the measures.
- **The texts.** The B5 fixtures run with the stock ZCTextIndex, so their stores hold no text delta. `spike/corpus_texts.py` rebuilds the text of `SearchableText` of each entry of a fixture from the plan of its preset (`plonebench.corpus.plan_site`), which gives the fixture entry for entry: the id, the title, the description, the body without its tags, and the subjects. The words are generated and are of no natural language. The rid of an entry is its place in the plan. The fixture `small` holds 685 items, and the script gives 685 texts.
- **The checks.** `tests/prototype.rs`: a read at the last tid after a new text and before its put gives no vector and counts the text as pending; a read before the new text gives the vectors of the old text under its own tid; another model reads nothing; an unindex ends the vectors of the rid; a put without its delta fails with `NoDelta`, and a passage outside its text or two dimensions with `InvalidVector`; a put with fewer passages leaves no old passage; pack removes the vectors of the delta that it removes and keeps those of the newest delta; the follower skips a type with `null`, embeds the live text of an edited rid and not its old text, and keeps its position across a new start. The unit tests of `chunk.rs`, `policy.rs` and `format/vectors.rs` check the cut, the policy and the codecs.
- **The measures.** `measure count` cuts each text of a preset. `measure size` loads the texts of a preset as text deltas into a new store, 100 texts in each commit, then runs a full pass of the follower for each dimension and encoding, and reads the statistics of the tables from redb: the leaf and branch pages, the stored, metadata and fragmented bytes. The bytes of a passage are the stored, metadata and fragmented bytes of `vectors` over its rows. `measure edit` loads `small` or `medium`, runs the follower, then starts four writer threads, each with its own 30 oids and its own share of the Documents and News Items. Each commit stores the 30 records of 2,600 bytes and a new text for one entry: its text with a suffix. A round is 200 (`small`) or 500 (`medium`) commits for each writer with no follower, then as many with the follower in a thread beside them, which steps to the last tid as soon as one is there. The harness runs two rounds. Then it reads 300 edited documents, one at a time, at the last tid and at the tid of the end of the load, and the whole index at both tids, three times. With `NO_LOG` in the environment, the store writes each commit batch into redb, with no log. Each store is new and goes at the end.
- **The machine.** macOS on Apple silicon, 12 cores, 36 GiB, APFS on an SSD, release build. A sync is `fsync(2)` (ADR 0040), which on macOS does not flush the cache of the drive. Other agents ran on the machine during the measures: the phase 7 gate, a builder and a reviewer.
- **The code read.** `text.rs`, `derivation.rs`, `outbox.rs`, `redb/`, `wal/read.rs`, `pack/`, `format/`, ADR 0020, ADR 0030, ADR 0047, ADR 0059, ADR 0060, ADR 0063, ADR 0064, ADR 0065, ADR 0066, ADR 0067; the B5 corpus (`bench/plone/src/plonebench/corpus.py`) and its scenario `edit` (`locustfile.py`).

## Findings

### 1. The passage

**The cut.** A passage holds at most `size` characters. It ends after the last end of a sentence in the second half of its window, else at the last space there, else at the window. The next passage starts `overlap` characters before the end of the passage before it, at the start of a word. A passage starts and ends at no space. The defaults are 1,000 characters and 200. The cut counts characters, not bytes, so a text in a script of two or three bytes for each character gets passages of the same length in characters. It reads no language. ADR 0071 gives the cut a version, 1, which is part of the fingerprint of a policy: a build that changes the cut takes a new version, and the follower embeds the texts again.

**A text of a CJK script.** Its full stops have no space after them, so the cut of version 1 ends its passages at a space or at the window, and a text with few spaces is cut every `size` characters. 1,000 such characters can also pass the input of a model of 512 tokens. A site of such texts sets a smaller `size`.

**The offsets.** A passage keeps the byte offsets of its start and its end into the UTF-8 text of its delta. Both fall on characters: the put checks it, and a slice of the text gives the passage. The text of the delta is at the same tid, and the vectors of a delta go with it, so the offsets always name the text that they were cut from.

**The passages of B5.** With the defaults:

| Preset | Texts | Passages | Passages of a text, p50 and max | Bytes of text |
| --- | --- | --- | --- | --- |
| `small` | 685 | 2,962 | 4 and 9 | 1.8 MB |
| `medium` | 4,865 | 22,046 | 5 and 9 | 13.6 MB |
| `large` | 27,609 | 126,521 | 5 and 9 | 78.3 MB |
| `xlarge` | 249,988 | 1,103,674 | 5 and 9 | 676 MB |

A Document has 3,078 characters at its median on `small` and gives 5 passages; a News Item 3,146; a File or a Folder 75 to 78, one passage. Of the passages of `xlarge`, 81 % are of Documents and 15.5 % of News Items. ZOE-391 chooses the model: a model whose input stops at 512 tokens takes a passage of 1,000 characters of an alphabetic script, not always of a CJK script. The size is a setting of the policy, not of the format.

**The indexes and the policy.** `SearchableText` gives passages by default: it is the text index of Plone that holds the body. The policy of a catalog is a JSON object in the durable namespace `zoe.vectors` under the 8 bytes of the oid of the catalog, as `zoe.text`: the models, the indexes, the size, the overlap, the encoding, and for each `portal_type` either `null` (no passage) or another size and overlap. `policy.rs` parses it and refuses a key that it does not know. A namespace key is data of format 5, so the policy adds no row to the format.

**The `portal_type` of a rid.** A text delta has no type. The mirror of the catalog (ADR 0059) gives the value of the index `portal_type` of a rid at a tid, in the process that runs the follower. The follower reads it at the tid at which it reads the text. A policy without `types` needs no mirror. The prototype has no mirror: the harness gives the type of each rid from the plan.

### 2. Where a vector lives

**Option (b), decided (Q1).** The key of a vector is the key of its text delta, byte for byte, then the length of the model id, the model id and the number of the passage. The payload is the encoding (1 byte), the dimension (`u16`), the start and the end (`u32` each), then the components. The frame has the codec 0, the flag 0 and the previous serial 0.

The key of the specification is `(catalog, rid, chunk, tid)`. With the number before the tid, the rows of one delta are not one range, and a put, a pack and a read as of a tid each need a scan of every tid of the rid. The prototype puts the tid of the delta before the model and the number, and so does ADR 0071.

**The bytes for each passage.** The row is the key (48 bytes with `SearchableText` and a model id of 8 bytes; the runs at 1,024 components had a model id of 9 bytes, so a key of 49), the header of the frame (32), the head of the payload (11, and 4 for the scale of int8) and the components. The pages are the stored, metadata and fragmented bytes of the table in redb, over its rows, on `medium` (on `small` and `large` within 0.1 %):

| Components | Encoding | Bytes of a row | Bytes of pages for each passage |
| --- | --- | --- | --- |
| 384 | float32 | 1,627 | 2,120 |
| 384 | float16 | 859 | 1,060 |
| 384 | int8 with a scale | 479 | 530 |
| 768 | float32 | 3,163 | 4,239 |
| 768 | float16 | 1,627 | 2,120 |
| 768 | int8 with a scale | 863 | 1,060 |
| 1,024 | float32 | 4,188 | 8,338 |
| 1,024 | float16 | 2,140 | 4,242 |
| 1,024 | int8 with a scale | 1,120 | 1,414 |

A leaf page of redb holds 4 KiB. Two rows of 1,627 bytes share a page, so such a row costs half a page; a row of 2,140 or 3,163 bytes costs a page; a row of 4,188 bytes passes a page and costs two. A model id of 30 bytes adds 22 bytes to each row: in float32 and float16 no row then passes the edge of half a page or of a page, so the lines of these encodings stay.

**The table on the B5 fixtures**, in pages of redb; `small` and `medium` measured, `large` measured in float32, the other cells from the passages and the bytes for each passage:

| Preset | 384, float32 | 768, float32 | 768, float16 | 1,024, float32 | 1,024, float16 |
| --- | --- | --- | --- | --- | --- |
| `small` (2,962 passages) | 6.3 MB | 12.6 MB | 6.3 MB | 24.7 MB | 12.6 MB |
| `medium` (22,046) | 46.7 MB | 93.5 MB | 46.7 MB | 183.8 MB | 93.5 MB |
| `large` (126,521) | 268 MB | 536 MB | 268 MB | 1,055 MB | 537 MB |
| `xlarge` (1,103,674) | 2.3 GB | 4.7 GB | 2.3 GB | 9.2 GB | 4.7 GB |

The store of `small` holds 67.4 MB in `zoe.redb` and 21 MB of blobs: the vectors add 9 % (768, float16) to 37 % (1,024, float32) to `zoe.redb`. The store of `xlarge` holds about 11 GB (the finding of ADR 0064): 21 % to 84 %. The text deltas of `SearchableText`, which the fixtures do not hold, take 2.4 MB of pages on `small`, 17.3 MB on `medium` and 100 MB on `large`. The live texts only: these sizes hold the vectors of one text for each rid. Each edit adds the vectors of its new text, and a pack removes those of the text before it.

**Option (a), analysed, not measured.** The vectors as derivations of the kind `zoe.vectors.<model>`, keyed by the oid and the tid of a record (ADR 0064, section 13):

- **The oid of a rid.** A text delta has no oid. The catalog gives the path of a rid (`paths`, a column of the mirror). The follower would then resolve the path at the tid of the delta: a load of each container from the root and a read of its tree of children (`_tree` of a BTreeFolder2, `_objects`). No code of the store does that, and every container class of a site would need a reader. The other way, the oid in the delta, changes the text deltas of ADR 0060.
- **A put without a record.** A put of a derivation needs the record `(oid, tid)`. The indexing of a save writes its delta in the transaction of the save, so the object has a record at that tid. The other writers of deltas do not: queued indexing (ADR 0047) writes the delta in the transaction of its batch, a rebuild of the catalog and a reindex of one index write the deltas of objects that they do not save, and a reindex of the security of a container reindexes the entries below it. The put under the tid of the delta then fails with `NoRecord`. The follower would have to put under the tid of the record live at the delta, a record whose text it does not read.
- **The carry.** A value of a derivation is dead from the tid of the next record of its oid (ADR 0064, section 8). Every save writes a record, whether the text changed or not: a workflow transition, a change of a field outside `SearchableText`, the lock of plone.locking. Each such record needs the vectors again: a copy of each value under the new record, or a new embedding. At 768 components in float32, a Document of 5 passages is 5 values of 3,163 bytes: about 16 KB read and written at each save, and one more copy kept for each record of the object until a pack removes the record. With option (b), a save that does not change the text writes no delta, so no vector.

### 3. The read as of a tid

A query at the tid T reads, for each rid, the live text before T with the tid of its delta, then the rows of that delta and the model. So it sees the vectors of the text that is live at T, under the tid of its delta, and only those: the key of the read is the key of the live delta. A live text without rows of the model has no vector at T; `vectors_as_of` counts it as pending. A rid without a live text at T has no vector. The tests of the prototype check both invariants of the card: a read at the last tid after a new text and before its put gives no vector and counts one text as pending; at the tid before it, the vectors of the old text read under its own tid.

The times, in the process, after the edit rounds of section 4 (two of each):

| Read | `small` (685 texts) | `medium` (4,865 texts) |
| --- | --- | --- |
| one document at the last tid: p50, p99 | 9, 13 µs | 10, 16 µs |
| one document at the tid of the end of the load: p50, p99 | 8, 12 µs | 9, 13 µs |
| the whole index at the last tid | 11.5 to 12.1 ms (14,400 rows) | 53.5 to 94.3 ms (62,913 rows); 94.3 ms is the first, cold read |
| the whole index at the tid of the end of the load | 11.1 to 11.5 ms | 53.0 to 53.5 ms |

An old tid costs the same as the last tid: the read seeks the live delta, then the range of its key. The read of a whole index reads the rows of the texts that the edits replaced too: no pack ran, so 62,913 rows hold 22,046 live passages. A pack removes the others.

### 4. The write

**What a put does.** One backend write of its own, with `Durability::None`, outside the commit sequencer, as `derivation_put`. In the same write it reads the delta from `text_deltas`, else from the unfolded table of the log (`LogTextBacklog`), decodes it, refuses an unindex, checks the offsets of each passage against its text and one dimension for the put, removes the rows of the delta and the model, and writes the new ones. Then it marks the store, so the next sweep step syncs. The check and the write are one transaction of redb, which has one writer, so a pack that removes the delta comes before the put, which then fails with `NoDelta`, or after it, and removes its rows.

**The batch.** The follower puts the passages of one text in one put. A put of one text is 1 to 9 rows.

**The times of a put** (the full pass of each preset, 768 components in float32; the other dimensions within 30 %):

| Preset | Puts | p50 | p99 | Max | All the puts |
| --- | --- | --- | --- | --- | --- |
| `small` | 685 | 23 to 25 µs | 36 to 45 µs | 1.8 to 6.3 ms | 18 to 24 ms |
| `medium` | 4,865 | 25 to 27 µs | 38 to 49 µs | 4.9 to 10.3 ms | 124 to 143 ms |
| `large` | 27,609 | 27 µs | 43 µs | 0.7 ms | 760 ms |

At 1,024 components in float32 on `large`, one put took 539 ms; the other maxima of the full passes were at most 11.5 ms. A put that grows the file of redb waits for that growth.

**The commits beside the puts.** The scenario `edit` of B5 saves a Document with a new title and description through the edit form: its text in `SearchableText` changes at each save. The harness models one save as 30 records of 2,600 bytes and one text delta. Four writers commit at once, first with no follower, then with the follower in a thread beside them, at 768 components in float32:

| Run | Commits | No follower: p50, p90, p99, max | Follower: p50, p90, p99, max | Puts of the follower: p50, p99, max |
| --- | --- | --- | --- | --- |
| `small`, round 1 | 800 | 0.29, 0.39, 2.10, 5.55 ms | 0.30, 0.36, 1.71, 2.17 ms | 0.030, 12.7, 13.9 ms |
| `small`, round 2 | 800 | 0.31, 0.38, 1.86, 2.25 ms | 0.20, 0.23, 0.43, 0.59 ms | 0.030, 13.2, 15.4 ms |
| `medium`, round 1 | 2,000 | 0.32, 0.41, 1.94, 2.46 ms | 0.24, 0.37, 0.54, 2.44 ms | 0.032, 13.1, 34.5 ms |
| `medium`, round 2 | 2,000 | 0.23, 0.34, 0.55, 2.42 ms | 0.22, 0.34, 0.71, 2.19 ms | 0.033, 15.1, 39.6 ms |

On `medium` the writers committed 11,577 and 15,396 commits a second with no follower, and 13,772 and 14,968 with it. The follower put 2,000 texts of about 10,200 passages in each round with it. The commits on the log path take no write of redb, so a put does not delay them. The puts wait: the fold holds the writer of redb for the write of each slice and its sync, and their p99 of 13 to 15 ms is the time of such a write on this machine.

A direct batch takes the writer of redb, as a put does. The same harness on `medium` with the log off (`WriteLog::enabled` false), so that each commit batch is a write of redb with a sync:

| Round | No follower: p50, p90, p99, max; commits a second | Follower: p50, p90, p99, max; commits a second | Puts: p50, p90, p99 |
| --- | --- | --- | --- |
| 1 | 4.18, 5.07, 5.92, 9.30 ms; 940 | 4.91, 5.76, 7.28, 8.55 ms; 790 | 0.046, 2.8, 3.5 ms |
| 2 | 5.10, 5.63, 8.08, 11.30 ms; 769 | 5.87, 7.26, 10.41, 11.95 ms; 643 | 0.046, 3.5, 6.8 ms |

Both rounds give the commits 0.7 to 0.8 ms more at their median and 16 % fewer commits a second with the follower. A put waits for a batch, and a batch for a put; the sync of a batch also writes the pages of the puts before it. So on the direct path the follower costs the commits; on the log path, the default, it does not. The fold of the log still writes the slices beside the puts, so a store with a long backlog of the log gets the same contention in its fold, not in its commits.

Three limits of these numbers:

- The halves did not alternate: in each round the half with no follower ran first, on a smaller store. From round 1 to round 2, the median with no follower went from 4.18 to 5.10 ms as the store grew. So a part of the 0.7 to 0.8 ms, and of the 16 %, can come from the order, and the 16 % can be high.
- Each run started on a new store. A store whose file is larger than the cache of pages was not measured.
- A sync here is `fsync(2)`, which does not flush the cache of the drive (ADR 0040). On Linux, `fsync(2)` also flushes it, so each sync takes longer, and the share of a put in the time of a batch can differ. These are times of this machine, not a bound.

### 5. The follower

**Where it runs (Q6).** In the process that holds the lock of the store, in both modes, as the text index: a thread of each store of `zoe serve`, which the hub wakes at each published tid, and a thread of `zoe.Storage`. It needs the published tid, `text_changed`, the live texts, the mirror for the types, and the provider. A process that does not hold the lock has none of them for writes.

**How it follows.** A step reads the keys of the deltas from its position P to the last published tid L (`text_changed_each`), keeps one key for each index and rid of the policy, reads the live text of each at L, skips the texts whose rows it finds, cuts, embeds and puts. A put that fails with `NoDelta` is a miss: a later delta of the rid holds its live text. Then it acknowledges L. The follower embeds the live text at L and not each delta before L.

**Its position.** A named consumer of the feed, a row of `outbox_consumers` of format 5. The prototype names it `zoe.vectors/` with the model. ADR 0071 adds the oid of the catalog and the fingerprint of the policy: a hash of the version of the cut, the indexes, the size, the overlap, the encoding and the types. The name then holds at most 246 bytes, under the 255 bytes of a consumer name. The prototype subscribes at the tid 0, so its first step reads every key, and acknowledges with `feed_acknowledge`. A new start takes the stored position: the test of the follower checks it. The acknowledgement is a write with a sync, and redb makes each write with `Durability::None` before it durable at that sync. So the position moves only after the puts of the step are durable: a crash loses no vector of an acknowledged step.

**A dropped consumer.** The sweep step drops a consumer of the feed whose oldest transaction after its position is older than `outbox-max-age` (ADR 0064, section 4). A subscribe then revives it at the last published tid, so the changes between are lost to it. The follower must then run a pass over every live text. The same pass serves a new model, a restore, a fork and a change of the cut. A consumer at the tid 0 during a long pass, as in the prototype, would be dropped at once on a store whose first transaction is older than the bound. So ADR 0071 runs the pass with no consumer row and subscribes at the tid of the pass when the pass ends: a crash during a pass leaves no consumer, and the next start runs the pass again and skips the texts that it put.

**A change of the policy.** A position P is valid only for the policy with which the follower put the texts up to P. Two ways keep a change of the policy safe through a crash. The follower can unsubscribe, a synced write, at the commit that writes `zoe.vectors`, before it acknowledges any tid at or after it; but a crash between the commit and the unsubscribe leaves a consumer at P whose policy the next start cannot know, because the namespace keeps only its last value. Or the name of the consumer holds the fingerprint of the policy: each start finds the consumer of the current policy, or none, and none means a pass. ADR 0071 takes the fingerprint. The models are not in the fingerprint, so a new model leaves the consumers of the other models as they are.

**A change of the model.** A model is part of the key, so the vectors of two models live side by side. A new model gets a consumer and a pass of its own, and the model that answers the queries keeps its vectors until the operator switches. While both live, the table and the calls of the provider are double. The prototype tests one model. A change of the cut keeps the model: a put replaces the rows of one text whole, so the old passages of a text serve until its new put. The follower tells a text that it must embed again by its offsets: the cut is deterministic, so the rows of a text cut with the new settings have the offsets of a new cut. The prototype skips a text with any row; ADR 0071 compares the offsets and the encoding.

**The removal of vectors.** The rows of one model are not one range of keys: the model comes after the key of the delta. So a drop of a model reads the range of its catalog and keeps the rows of the other models. The prototype drops a model from the start of the table in each write. ADR 0071 makes a drop take the catalog, the models and the indexes to keep, and a cursor, so each write starts where the one before it stopped. The follower runs the drop of a catalog after each pass, after a model or the key of the catalog goes from `zoe.vectors`, and at its start for a catalog with rows and no key. It unsubscribes the consumers of the removed work after the drop, so a crash during a drop leaves a trace that the next start finds. An invalid policy never makes a drop. Pack never removes the vectors of a live text, because it keeps the newest delta of each key, so pack alone does not clean up after a change of the policy.

**Pending.** A text is pending at a tid for a model when it is live in an index of the policy, its type has no `null`, its cut gives a passage, and its delta has no row of the model. It is computed at the read; no row marks it. A text that the provider refuses stays pending, so the switch to a new model waits for the end of its pass, not for zero pending texts.

**No acknowledgement.** With an invalid policy, a provider that fails, or a full quota (open point 6), the follower acknowledges nothing: its lag grows, pack keeps the transaction rows after its position, and after `outbox-max-age` the sweep drops the consumer, which means a pass. An acknowledgement would lose the texts of the step with no trace.

**The cap of pack.** The vectors of the store need none: a put checks its delta in its own write, and a pack that removes a delta removes its vectors in its own write. The follower needs none either: a pack keeps the newest delta of each key at or before its tid, so a step that misses a delta reads the later one in a later step. The consumer row keeps the transaction rows after its position (ADR 0064, section 5), which the follower does not read. A vector index outside the store (ZOE-392) decides for itself, as the text index did.

**The time of a full pass** with the stub (no model), at 768 components in float32: `small` 33 to 40 ms, `medium` 0.46 to 0.59 s, `large` 6.3 s; the puts took 18 to 24 ms, 124 to 143 ms and 0.76 s of it. With a model, the provider takes the rest: ZOE-391 measures it.

### 6. The rules of the key space in the tools

ADR 0071, section 9, gives the table. The points that the spike settles:

- **Pack.** The prototype removes the vectors of a delta in `remove_text`, with the range of the key of the delta; a test checks that the vectors of the removed delta go and those of the newest delta stay. A dry run counts them. In the prototype the rows do not count toward `pack-step`. A delta of 9 passages for 4 models has 36 rows, so ADR 0071 counts them, and a step stays in the bound of ADR 0066, section 8.
- **The retention window.** ADR 0066 lets the derivations of a removed record go for good. The vectors of a delta follow that rule: a window that held them would hold the largest rows of the store, and the keys of `pack_window` of format 5 would change. A revert gives the delta back without vectors, and no live text at the last tid loses its vectors through a pack.
- **Undo.** An undo stages a new delta with the text before. The follower embeds it.
- **The dumps (Q2).** Each transaction of a dump carries the vectors of its deltas, after its deltas, as the store holds them when the backup reads the transaction: a new version of a dump, `0x05`, with an entry `V`. An incremental dump does not hold a vector that the follower put after the dump of its transaction. Each pass after a change of the cut, of the encoding or of a model puts the vectors of old deltas again, and no incremental dump holds them. A restore from such a chain gives the old vectors or none, and the pass of the restored store embeds again every live text whose rows do not match the policy: after a change of the cut, every live text, with the calls of the provider. So the operator takes a full dump after such a pass. A restore puts the payloads of the dump byte for byte; the put refuses a component that is not finite, so every stored row reads back.
- **`zoe convert`, `zoe verify`, `zoe scrub`, the bit-flip harness.** `--to-data-fs` drops and counts them. `zoe verify` checks each row against its delta: the frame, the key, the payload with finite components, a text delta with a text, the offsets, the numbers 0 to n − 1 with starts that increase, one encoding and one dimension for each delta and model, and one dimension for each model. The scrub walks the frames of tag 6 and their links to their deltas. A flipped bit in a row gives `CorruptVector`: the checksum covers the tag, the key and the payload, so a row moved under another key fails too.
- **A fork.** A read of the vectors of a delta at or before F reads the overlay, then the base, as a read of a derivation does; a put goes to the overlay. A row of the overlay can name a delta of the base: `zoe verify` of the fork checks it through the fork, and `zoe scrub`, which reads the overlay only, checks its frame and skips its link. Each fork starts with a pass, which finds the vectors of the base and embeds only the texts that the fork changed.
- **An encrypted store (Q8).** It takes no vector: the put fails before it reads anything, and the follower does not start. A frame of tag 6 is never sealed, so an open of an encrypted store that holds the table fails with `Format`.
- **A test storage.** It has no vector of its own; a query reads the base, and the texts of the `DemoStorage` count as pending.
- **`zoe migrate`.** Section 7.

### 7. What format 6 declares

ADR 0071, "What format 6 declares", gives the declaration in the form of ADR 0067: the row `format` with `ZOE format 6`; the table `vectors`, its key and payload byte for byte, the tag 6, the flag 0 in every store, when it comes to exist (the first put; never in an encrypted store); what a build without the mechanism does (every open refuses a store that holds the table, with `Format`, and the message names the vectors); and the order of the refusals, with `vectors` first among the tables. The log gets no op: a vector is never in the log. No `meta` row is new: the policy is a namespace key and the position a consumer row, both of format 5.

The step of `zoe migrate` from format 5 has no fold. The log of format 6 is the log of format 5, so the tool only writes the row `format` in one backend write with a sync, after it checks that the store holds no table `vectors`. It reads no frame, so it needs no key, also for an encrypted store. The fold of the step from format 4 opens the store with `RedbBackend::open_migrating`, which gives no key (`Given::Nothing`), and `crypt::frames` refuses an encrypted store so with `KeyRequired`: the step from format 5 cannot use it. No store of format 4 is encrypted. A store of format 4 or 3 moves to format 6 as ADR 0067 moves it to format 5. A fork moves after its base.

## The options and the recommendation

ADR 0071 takes the decisions Q1 (b), Q2 (a), Q6 (a) and Q8 (a) as given. Six points remain for the human when the record is accepted:

1. **The encodings that format 6 declares.** (a) float32 only. (b) float32 and float16. (c) float32, float16 and int8 with a scale (recommended). The cost is not the same both ways: an encoding that format 6 declares costs a decoder and its tests; an encoding that it leaves out costs another format name, a step of `zoe migrate` and a move of the fixtures when a site wants it. float16 halves the table at every dimension of the table of section 2; int8 halves it again at 384 and 768 components and takes a third of float16 at 1,024. The builtin backend and a Qdrant collection read the same stored values, so their agreement (G2) does not depend on the encoding. The stub cannot measure the quality of a model with float16 or int8: ZOE-391 and ZOE-392 do, with the model of the runs, before a site sets int8.
2. **The default encoding of the policy.** float16 (recommended) or float32. A setting, not a format choice.
3. **The vectors and the retention window.** (a) They go for good, as the derivations (recommended). (b) They go into the window, which changes the keys of `pack_window`.
4. **The vectors that a chain of dumps does not hold.** (a) The pass of the follower embeds them after a restore, and the operator takes a full dump after each pass that follows a change of the policy (recommended). (b) A dump also holds the vectors put since the dump before it for older deltas: this needs a record of the time of each put, a row that the format does not have.
5. **A change of model.** (a) The policy lists the models, and the first one answers the queries, so the old vectors serve until the new ones are ready (recommended). (b) One model: the queries of the vector mode find no vector for the texts that the new model has not reached yet.
6. **The quota.** (a) A put checks the quota of the store and fails with `QuotaExceeded`, and the texts stay pending until the space comes back (recommended): the vectors can be the largest rows of the store. (b) A put does not check it, as the put of a derivation does not, and the store can pass its quota.

## What did not run

- No model: the stub gives the vectors, so no time of an embedding, no quality and no effect of float16 or int8 on the scores is measured.
- No B5 run through Plone: the texts come from the plan of each fixture, and the commits of the scenario `edit` are modelled by the harness, in the process, with no `zoe serve`, no hub and no mirror.
- No measure of option (a).
- No crash test of the follower, no kill loop (G8), no measure of a pack with the vectors, no measure of a dump.
- No pass, no fingerprint, no change of the policy, no second model and no drop with a cursor: ADR 0071 designs them, and the prototype does not run them.
- The halves with and without the follower did not alternate, and each run started on a new store (section 4).
- No measure on Linux. The times come from one shared machine; the bytes of the pages do not depend on it.
- The edit rounds and the reads ran on `small` and `medium`, the rounds with the log off on `medium` only; the sizes on `small`, `medium` and `large`; `xlarge` is extrapolated from its passages.
