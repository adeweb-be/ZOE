# Finding: the transactional outbox and the derivations, with plone.scale as the first consumer

Card ZOE-324; requirement F34, the triage rows "Transactional outbox", "Derivations" and "Incidental writes", the glossary term Derivation, ADR 0062 (the feed), ADR 0063 (forks), and the rows Q2 and Q3 of the plan of phase 7. The prototype is on the branch `spike/ZOE-324` at [`ccb73517`](https://github.com/adeweb-be/ZOE/tree/ccb735178eb614eb906764f8cfba8b70df894644), not for merge. The decision that follows is ADR 0064 (proposed). It ends with the section "What format 5 declares".

**Verdict.** A transaction stages a message on a topic, as it stages a namespace write; the leader of the commit batch writes it as op 10 of the log entry, after the deltas, and the fold writes it into the table `outbox`. So a message commits and aborts with its transaction. A named consumer is a row of `outbox_consumers` with a position, which the consumer moves with an acknowledgement after its work: each message comes at least once, in commit order. A sweep step removes the messages that every live consumer passed, and drops a consumer that falls behind by more than a bound. A named consumer of the feed is a consumer of the empty topic. A derivation is a value under `(oid, tid, kind, name)`, in parts of 32,000 bytes in the table `derivations`, written by a backend write of its own outside any transaction; a pack removes the values of each record that it removes. With the backend `scales` of `zoe.plone` on these two mechanisms, the GET requests of the measure commit 0 records for scales, against 51 records in 17 transactions with stock plone.scale.

**The numbers, in short.**

- **The writes on a GET (question 6).** A site of 6 Images and a News Item with a lead image, one crawl of 6 pages and 15 scale URLs, twice. Stock plone.scale: 18 GET transactions commit 66 records. 17 of them are scales: each commits a `ScalesDict`, a `NamedBlobImage` and a `Blob` (51 records, 460 KB of blob files). The 18th is the first render of a folder: 15 records of portlet assignments, not scales. With the backend `scales`: 1 GET transaction, the same 15 records of portlets, and 0 records for scales, whether the worker ran first or each GET computed its scale.
- **The time of a scale.** The first request of the 15 scale URLs: 553 ms in all with stock (median 32.5 ms), 286 ms with the backend when each GET computes and puts its scale (median 11.4 ms), 38 ms when the worker ran first (median 2.4 ms). A second request: 2.2 to 2.3 ms (median) in all three.
- **The worker.** 11 scales of a JPEG of 3000 × 2000 pixels in 0.31 to 0.40 s on one thread: about 3 images and 35 scales a second. Most of it is the decode of the original for each scale, which stock plone.scale also pays.
- **A put and a get.** In the process, with `keep`: 87 µs a put (11,500 a second), 7.5 µs a get of a scale value. No sync: a put is a redb commit without durability.
- **The bytes.** A save of an image costs one message: 98 bytes in the log and 91 bytes of key and frame in `outbox`, until the worker passes it. With the backend, the save of the 7 objects writes 22 records and 15 KB less than stock: no `ScalesDict` and no annotation tree. The 11 scales of an image hold 374 to 402 KB; in parts of 32,000 bytes they take 1.14 times their bytes in pages of redb, in one frame each 1.63 times.
- **The size on B5.** The fixtures of B5 hold no image. With a lead image of this size on each News Item, the scales would take about 48 MB on `small` (104 News Items) and about 15.6 GB on `xlarge` (34,000 News Items) in `derivations`; that is 1.4 times the store of `xlarge` (about 11 GB). Smaller originals give smaller scales: the sizes of `plone.allowed_sizes` that are wider than the original are not made.

## Question

The card asks eight questions: the outbox; the feed as a consumer; the derivations; the workers of plone.scale; the invalidation and the retention; what plone.scale writes on a GET in Plone 6.1, and the way back; the rules of the key spaces in the tools; and what phase 8 needs. Sections 1 to 8 answer them in that order. Section 9 gives the cost of step 3, and section 10 the declaration of format 5.

## Method

- **Code.** `main` at `b9fd2f03`. The prototype adds to `zoe-core` the key spaces 10, 11 and 12 (`format/mod.rs`), the op 10 of the log (`format/wal.rs`, `wal/mod.rs`, `wal/fold.rs`, `wal/table.rs`), the staging of messages and `Txn::outbox_put` (`commit/staging.rs`, `commit/stage.rs`), their write by the leader (`commit/group.rs`), the tables (`redb/outbox.rs`), the removal of the values of a record by pack (`redb/write.rs`), and the calls of the store (`outbox.rs`): subscribe, read, acknowledge, unsubscribe, the consumers, the sweep step, and put, get, list, delete and drop of derivations. `zoe-py` gives them to `zoe.Storage`. `zoe.outbox` (Python) has the data manager of `put` and `Consumer`. `zoe.plone.scales` is the backend `scales`: the adapter `ScaleStorage`, the subscriber of the saves and the worker thread.
- **What the prototype leaves out.** The consumer rows and the derivations write through the redb database of the store, outside the backend trait (`Backend::redb_database`). A read of messages folds the log first, in place of an index in the table of the backlog. A put checks its record with `load_serial` before its write, not in it. No wire call, no admin call, no feed consumer, no lease of the worker, no `zoe.derivations` module, no limit of `staging-memory` for messages. On a miss, the adapter computes the scale and never looks for the value of the same uid under an older record, which ADR 0064 adds (section 10 there).
- **The check of the core.** `check_outbox.py` runs with the Python of the instance on a new `zoe.Storage`: two messages commit, a third aborts, a transaction with a message only commits; a read gives the first three in order and the aborted one never; an acknowledgement moves the position; the sweep removes the two passed messages; a bound of 0 drops the consumer, whose read then fails, and a subscribe revives it at the last tid. Then the derivations: put, get, list; a put for a record that does not exist fails; a put with `keep` 0 removes the value of an older record; a pack removes the values of the records that it removes. Then the rates: 200 objects with the 11 scale sizes each, 2,200 puts with `keep` and 2,200 gets.
- **The Plone measure.** The Plone instance of the scenario `zoe` (`just plone zoe build`: Products.CMFPlone 6.1.5, plone.scale 4.3.1, plone.namedfile 7.4.0, plone.app.contenttypes 4.0.10, Zope 5.14.2) on CPython 3.13, `zoe.Storage` in the process. `measure.sh LABEL 6 [scales]`: a new store, `set_admin.py`, `create_site.py`; `content.py` adds a Folder `gallery` (layout `album_view`) with 6 Images, and a Folder `news` with a News Item with a lead image, all published, in one commit; each image is a synthetic JPEG of 3000 × 2000 pixels at quality 90 (760 to 770 KB) made from a seed. Then the instance starts (`bin/instance console`), and `crawl.py` requests, anonymously, the pages `/gallery`, `/gallery/image-0`, the `image_view` of `image-0` and `image-1`, `/news` and `/news/news-1`, twice; then each `@@images` URL of their `src` and `srcset`, and two scales by name (`image-3/@@images/image/preview`, `news-1/@@images/image/mini`), twice. Then the instance stops, and `count.py` reads the transactions after the content commit and counts the records of each transaction whose extension `zoe.request_method` is `GET` or `HEAD`, by class and by path: the rule of `zoe_writes_on_get_total`. Three runs: `stock`; `scales-warm`, with `ZOE_PLONE_BACKENDS=scales`, where the crawl starts after the worker logged its 7 jobs; `scales-cold`, with the backend and no worker (`ZOE_PLONE_SCALES_WORKER=0`, a switch of the prototype only), where each GET computes and puts. Each run makes a new site.
- **The carry.** `carry.py`, on a new site with 2 images and the backend: the worker runs on `image-0`, then its title changes (an `ObjectModifiedEvent`, a new record), the worker runs again; then its image changes, and the worker runs again.
- **The redb probes.** `redbchunk`: 1,000 images of 11 scale values each, in one frame per value or in parts of 32,000, 16,000, 8,000 and 4,000 bytes, with durable commits, then the churn of a new record for each; the allocated bytes come from the statistics of redb. `cache`: 400,000 records of 200 to 800 bytes and the scales of 2,000 images in one file with a cache of 512 MB, then in two files (records with 512 MB, derivations with 64 MB); random reads of records before and after a read of every part.
- **The scripts.** The commit `ccb73517` holds the code of the prototype only. No commit and no branch holds the scripts of the measures: `check_outbox.py`, `measure.sh` with `set_admin.py`, `create_site.py`, `content.py`, `crawl.py` and `count.py`, `carry.py`, `redbchunk` and `cache`. So no measure of this finding can be reproduced from the commit: the check of the core and the rates of a put and a get, the writes on a GET and the times of a scale (section 6), the rate of the worker and the carry (section 4), the bytes of the parts (section 3), the bytes of a save and the cache probe (section 9). ZOE-335 measures the ratio of the parts again before it fixes their size, and the counts of G5 are the acceptance test of ZOE-336 (ADR 0064).
- **The machine.** Linux x86-64, 22 CPUs, 30 GiB, ext4 on an SSD. Other builders used the machine; each measure ran under the lock of the heavy commands, and each Plone run under the Plone lock.
- **The code read.** `commit/`, `wal/`, `redb/`, `pack/`, `kv.rs`, `text.rs`, `format/`, ADR 0043, ADR 0047, ADR 0056, ADR 0060, ADR 0062, ADR 0063, `zoe/kv.py`, `zoe/plone/indexing.py`, `zoe/plone/report.py`; plone.scale `storage.py`, plone.namedfile `scaling.py`, `adapters.py`, `file.py` and `utils`, plone.app.layout `viewlets/social.py`, plone.app.contenttypes `behaviors/leadimage.pt`.

## Findings

### 1. The outbox

**A message** is a topic (UTF-8, 1 to 255 bytes) and a payload (at most 1 MiB). `Txn::outbox_put(topic, payload)` stages it from the thread of the transaction, between the begin and the vote, as `kv_set` stages a namespace write; a restore transaction refuses it, and so does a call after the vote. The prototype keeps the messages of a transaction in memory in its `Staging`, in the order of the calls.

**The write.** The leader writes the messages of each member after its text deltas, in the write of the batch: in the log, op 10 of the entry (kind, key length, key, frame length, frame), and in a direct batch, rows of `outbox`. The fold writes op 10 into `outbox`. The order rule of an entry (the deltas of a commit come after its other ops) becomes: the deltas, then the messages. The key is the length of the topic, the topic, the tid and the index of the message in its transaction, in the order of the calls: the messages of one topic are in commit order, and one range read gives them. The index counts every message of the transaction, so the indexes of one topic can have gaps; the key stays unique. The frame has the tag 10 and the codec of `compression`. So a message is as durable as the records of its transaction, and `check_outbox.py` shows that an abort leaves none. A transaction with messages only commits with an oid count of 0; the data manager of `zoe.outbox` begins a storage transaction of its own when the connection changed no object, as `zoe.kv` does.

**A consumer** is a name on one topic, a row of `outbox_consumers`: its key is the length of the topic, the topic and the name; its payload is the position, a tid, and a state byte (live, dropped). `subscribe` creates the row at the last published tid; `read` gives the messages after the position (or after a given tid), at most 1,000 and about 1 MiB, of published commits only (the prototype bounds the range at `last_transaction`); `acknowledge` moves the position forward only. The consumer reads, works, then acknowledges the tid of the last message that it handled. A crash of the consumer or of the store makes it read again from its position: at least once, in commit order.

**The removal.** A sweep step removes the messages that every live consumer of the topic passed, and every message of a topic without a live consumer: a consumer that subscribes later starts at the last tid, so nobody would read them. Subscribe and the step take one lock, so that the step does not remove a message after the position that a subscribe just gave. The prototype runs the step on demand (`outbox_sweep`); the store runs it with its sweep of the namespaces.

**The bound of a dead consumer.** The step drops a live consumer when the oldest message after its position is older than `outbox-max-age` (7 days by default), by the time of its tid. A dropped consumer keeps its row with the state "dropped", holds no message, and its `read` and `acknowledge` fail until it subscribes again (`check_outbox.py` checks it with a bound of 0). A process that subscribes the consumer at each open makes it live again without a read that fails, so ADR 0064 logs a WARN line at each drop and at each such revival.

**What the design does not need.** No lock: a message never conflicts. No vote check. No wait in `read`: a consumer reads again after each commit that it sees through its invalidations, or on a timer (the worker of section 4 reads every second when it found nothing).

### 2. The feed as a consumer

The feed of ZOE-328 streams the transaction rows from a tid that its client keeps. The outbox adds a named consumer whose position the store keeps: a row of `outbox_consumers` with the empty topic (topic length 0), whose position is a tid of the transaction rows. `GET /feed?consumer=NAME` starts after that position, `POST /admin/acknowledge` moves it, `POST /admin/subscribe` and `/admin/unsubscribe` create and remove the row, and `GET /admin/consumers` lists the consumers of the feed and of the topics with how far behind each is. These calls follow the rule of section 12 of ADR 0062. `zoe feed --consumer NAME` acknowledges what it printed.

**What pack does from the lowest position on.** A pack keeps every transaction row at or after the lowest position of the live consumers of the feed, also a row that keeps no record, and removes records by its rules. So a named consumer of the feed gets a line for each commit after its position, with the records that the pack left, and the row at its position stays, so its stream gets no 410 `packed` (ADR 0062, section 6). The bound of section 1 holds the rows: a consumer of the feed is dropped when the oldest row after its position is older than `outbox-max-age`. Pack never reads `outbox`: the messages go by the sweep step only. The prototype has no consumer of the feed; this section is design only.

### 3. The derivations

**The key.** `(oid, tid, kind, name, part)`: the oid and the tid name the record; the kind (UTF-8, 1 to 255 bytes, `zoe.` reserved) names what the value is; the name (0 to 255 bytes) tells apart the values of one kind of one record: the uid of a scale, the number of a chunk. The card names the key space `(oid, tid, kind)`; plone.scale needs one value per scale, and an embedding one per chunk, so the name is part of the key. The oid and the tid come first, so the values of one record are one range and pack removes them with one range scan.

**Where a large value lives.** In the table `derivations` of the database file, in parts of 32,000 bytes; part 0 begins with the length of the value as 8 bytes. The measure of the 11 scale values of an image (`redbchunk`, 1,000 images, 383 MB of values):

| Layout | Allocated in redb | Ratio | File | Read of a value |
| --- | --- | --- | --- | --- |
| one frame per value | 624 MB | 1.63 | 1,078 MB | 0.9 µs |
| parts of 32,000 bytes | 437 MB | 1.14 | 539 MB | 0.7 µs |
| parts of 8,000 bytes | 428 MB | 1.12 | 539 MB | 1.5 µs |
| a file per value on ext4 (computed) | 410 MB | 1.07 | — | — |

redb allocates a value larger than a page in a run of pages whose length is a power of two, so a value of 134,000 bytes takes 256 KiB. A part of 32,000 bytes fits in 32 KiB with little waste; smaller parts save little more and cost more keys. A churn of a new record for each image (put the new values, remove the old) gives the same ratios: the pages come back. The file of redb grows by doubling, so its size says less than the allocation.

A file beside the blobs would take 1.07 times the bytes, but each put would need the crash order of the blobs (an intent file, a sync of the file and of its directory), an encrypted form of its own, and a path of the base for a fork. The table gives the atomic write of redb, a checksum on each part, the seal and the branch id of each frame, and one range for pack.

**The calls.** `derivation_put(oid, tid, kind, name, value, keep=None)` is a backend write of its own, outside the commit sequencer: no record, no transaction row, no lock, no invalidation, no conflict. It checks that the record exists and is not a deletion. It commits without a sync: a crash loses the puts after the last synced write, and a lost put is a miss. `derivation_get` reads every part in one snapshot and never returns the value of another key; a damaged or missing part is an error, never an absent value. `derivation_list(oid, kind)` gives `(tid, name, length)` of every record of the oid. `derivation_delete` and `derivation_drop(kind, limit)` remove. In the prototype these are methods of `zoe.Storage`; ADR 0064 gives them the wire extension `derivations` and the same methods on the native client.

### 4. The workers of plone.scale

**The candidates.** A thread of each Zope process, a script of `bin/instance run`, a process of its own. The prototype runs a thread, started when the database opens, as the indexer of ADR 0047. A thread needs no deployment change, and ADR 0064 keeps the thread only. One thread of the cluster works at a time, with a lease in the ephemeral namespace, as the indexer does (not in the prototype).

**How it gets its work.** A subscriber of `IObjectAddedEvent` and `IObjectModifiedEvent` on Dexterity content stages one message on the topic `zoe.plone.scales` for an object with an image: its oid (8 bytes) and its physical path. The worker needs the path: the factory of the scales and `plone.allowed_sizes` need the object in its site with its acquisition chain, which a load by oid does not give. Each process subscribes the consumer when its database opens, so a save before the first worker is not lost: the first prototype run lost the saves of the content script, which ran before any worker existed, until the subscribe moved to the open.

**What it does.** For each message, it traverses the path in a new connection and checks the oid; for each image field it carries the values of an older record whose uid still holds (below), then computes each size of `plone.allowed_sizes` that is not wider than the original and that the record lacks, and puts it with `keep=86400`. Then it acknowledges the tid of the last message. On the measure: 11 scales an image in 0.31 to 0.40 s.

**The carry.** The uid of a scale is the md5 of its parameters and of the modification time of the image field. So an equal uid under a newer record of the object is an equal scale. After an edit of the title, the worker copies each value of the older record whose uid the new record gives again (`carry.py`: the 11 values in 3 ms, nothing computed). After a new image, the uids change: it computes the 11 scales again (0.28 s) and carries none. The values of the older records stay until their retention or the pack.

**A GET on a miss.** The adapter reads only the value of the uid under the record that the request reads (`_p_serial` of the object). On a miss, the GET computes the scale in memory with the factory of plone.namedfile, serves it, and puts it. The uid of a scale URL is a hash, so `get_or_generate` finds the parameters of a uid without a value in two places: the value without bytes that `pre_scale` put when a page rendered the tag, or else the sizes of `plone.allowed_sizes`, whose uids the adapter computes. The second covers the URLs of the metadata `image_scales` of the catalog, which the save computes before any value exists. A uid that neither gives is a 404, as stock gives for an unknown uid.

**An object that the transaction changed.** During a save, the object has no committed record of its new state, so there is no key. The adapter computes in memory and puts nothing. The save of an image runs `pre_scale` for each allowed size for `image_scales`: stock writes a `ScalesDict` and an annotation tree there; the backend writes none.

### 5. Invalidation and retention

A new record of an oid makes the values of its older records dead: a reader asks for the key of the tid that it reads, and the store never gives the value of another key. Nothing goes at the commit; the commit reads and writes no derivation. The dead values go:

- with their record, at the pack: the prototype removes the values of each record in the backend write that removes the record (`check_outbox.py`: after the pack, the oid has no value left);
- by the retention of their kind: `keep`, in seconds, given at each put. A put removes, in its write, the values of the same oid and kind whose death (the tid of the next record of the oid) is more than `keep` before now. plone.scale takes `keep=86400`, the day of `KEEP_SCALE_MILLIS` of stock plone.scale; the embeddings of phase 8 take `None` (until the pack).

A retention by time and a removal at the pack need no table of the kinds. The other candidates, a removal at the commit and a retention by count, are in the alternatives of ADR 0064.

### 6. What plone.scale writes on a GET, before and after

**Stock, the writes.** Plone 6.1 writes a scale in three places, all through `AnnotationStorage`:

- **The save.** The metadata `image_scales` of the catalog (`plone.namedfile.adapters.ImageFieldScales`) calls `scale(..., pre=True)` for each allowed size when the object is indexed. So the save writes the annotation `plone.scale` (a `ScalesDict` with the information of each size, no data) and the annotation tree of the object. On the measure: 8 `ScalesDict` records (14 KB) in the content commit.
- **A page with a tag.** `pre_scale` writes a new entry when a tag names a uid that the annotation lacks. On the measure, no page did: `image_scales` named every size at the save. But the social viewlet of plone.app.layout calls `scale("image", scale=...)` without `pre` for `og:image`, which computes the data of a scale at the first render of the view of an object with an image: 1 `ScalesDict`, 1 `NamedBlobImage`, 1 `Blob`.
- **The first request of a scale URL.** `get_or_generate` computes the data and stores it: the same 3 records, and a blob file.

| Run | GET transactions | Records | Records of scales | `ScalesDict` | `NamedBlobImage` | `Blob` |
| --- | --- | --- | --- | --- | --- | --- |
| stock | 18 | 66 | 51 | 17 | 17 | 17 |
| backend `scales`, worker first | 1 | 15 | 0 | 0 | 0 | 0 |
| backend `scales`, no worker | 1 | 15 | 0 | 0 | 0 | 0 |

The 17 transactions of stock: the `image_view` of `image-0` and `image-1` and the `newsitem_view` of `news-1` (the social viewlet), 13 first requests of uid URLs, and `image-3/@@images/image/preview`, which computed the size `preview`. `news-1/@@images/image/mini` served a scale that an earlier request had computed. The second round wrote nothing. The one transaction left with the backend is the first render of `/gallery`: plone.app.portlets creates the assignment mappings of the portlet managers (5 `OOBTree`s, 5 `PersistentMapping`s, 5 assignments). It is not a scale; stock writes it too, at the first page of the crawl only. So the Plone test of ZOE-336 renders each page once before it counts. The scales served have the same sizes as those of stock (the 15 lengths are equal); the measure did not compare the bytes, and ZOE-336 tests them.

**The adapter that replaces `AnnotationStorage`.** `zoe.plone.scales.ScaleStorage`, a subclass of `AnnotationStorage`, registered for `(*, *)` and `IImageScaleStorage` in the global registry by `install()`, in place of the registration of plone.namedfile. It falls back to `AnnotationStorage` for a storage without derivations and for an object without a jar. It changes no code of plone.scale or plone.namedfile.

**The way back.** `uninstall()` registers `AnnotationStorage` again. The annotations that an object held before the install are read again; the scales of the time of the backend are made again on demand, as stock does, with its writes. `uninstall(drop=True)` removes the values of the kind with `derivation_drop`; without it, they go with the pack of their records.

### 7. The rules of the key spaces

ADR 0064, section 11, gives the rule of each tool for the outbox and for the derivations. In short:

- **Pack** removes the values of each record that it removes, in the same write (the prototype does), keeps the transaction rows at or after the lowest position of a consumer of the feed, and never reads `outbox`.
- **Undo** stages no message of the undone transaction, and its records are new records without values.
- **A dump** holds neither: a derivation is computed again, and a message is work that a restored store does not owe. ADR 0030 does not change.
- **`zoe convert`** leaves both out of a `Data.fs`, with a warning count of the messages that a live consumer did not pass.
- **`zoe verify`, `zoe scrub` and the bit-flip harness** read each frame and each part like the others: a damaged part is a finding, never an absent value.
- **A fork** (ADR 0063, section 5 asks): the outbox of a fork starts empty and never falls through to the base, so neither delivers the messages of the other. A derivation of a record at or before F falls through to the base under its own key; a put goes to the overlay.
- **An encrypted store** seals each frame. A consumer row and a part are written again under the same key, so their nonce does not come from the key alone.
- **A `DemoStorage` over a ZOE storage** has neither the outbox nor the derivations: `_record_of` of the prototype asks `derivations_supported` of `db.storage`, which a `DemoStorage` does not have, so the backend `scales` falls back to `AnnotationStorage`. ADR 0064 keeps that rule; a test layer of forks (ZOE-332) has the rules of a fork.

### 8. What phase 8 needs

An embedding is a derivation of the kind `zoe.vectors.<model>`, named by the number of the chunk, with `keep=None`: a search as of a tid reads the vector of the record of that tid. A vector of 768 floats is 3 KB: one part. The code that computes the embeddings reads the feed (section 2), or a topic that the save stages, as a named consumer, and the store keeps its position. `derivation_drop` removes the vectors of a model that a site gives up. The key space `vectors` of the specification (tag 6) stays the index; the derivations do not use tag 6.

### 9. The cost

- **Bytes per save.** One message per saved object with an image: topic `zoe.plone.scales` (16 bytes) and a payload of the oid and the path (30 bytes for `/Plone/gallery/image-0`). In the log, op 10 is 1 + 2 + 29 (key) + 4 + 32 (header) + 30 = 98 bytes; in `outbox`, 29 bytes of key and 62 of frame, until the sweep step removes it. The save no longer writes the annotation of the scales: on the measure, the content commit holds 316 records and 81,145 bytes with the backend, against 338 records and 96,595 bytes with stock.
- **The rate of a worker.** 0.31 to 0.40 s for the 11 scales of one image of 3000 × 2000 pixels, on one thread with the GIL: about 3 images a second. A put costs 87 µs of it; the rest is Pillow, which decodes the original once for each scale. A worker of the cluster computes each scale once; with stock, the first visitor of each scale pays it, inside a write transaction.
- **The size of the tables.** The 7 images of the measure: 2,817,154 bytes of frames in 135 parts (402 KB an image). The fixtures of B5 have no image. With such an image on each News Item: `small` (104 News Items) about 42 MB of values, 48 MB in redb; `xlarge` (34,000) about 13.7 GB of values, about 15.6 GB in redb, beside a store of about 11 GB. The scales of stock live in blob files (and their `ScalesDict` in the records); with the backend they live in `zoe.redb`. A site with many images should plan the size of its database file.
- **The cache of redb.** Stock keeps the data of a scale in a blob file, which the page cache of the kernel holds. In `derivations`, a read of a scale goes through the cache of redb, which the records share. The probe `cache`, two runs: 400,000 records (about 200 MB) and the scales of 2,000 images (766 MB) in one file with a cache of 512 MB; random reads of records take 0.50 to 0.51 µs before, 0.92 to 0.99 µs just after a read of every scale, and 0.56 to 0.63 µs after one more pass of reads. With the derivations in a second file with a cache of 64 MB: 0.47 to 0.54, 0.49 to 0.57, and 0.48 to 0.50 µs. The pages that the scales pushed out came back from the page cache of the kernel, which held both files on this machine. A store whose records do not fit in the memory of its machine would pay a read of the disk for each of them. A second database file for the derivations removes the effect, at the cost of a file to open, lock, migrate, fork and pack. ADR 0064 keeps one file in format 5: a measure that shows harm opens a new ADR and a new format name.

### 10. What format 5 declares

ADR 0064 ends with the section "What format 5 declares", in the form of ZOE-327: the table `outbox` (tag 10), op 10 of the log, the table `outbox_consumers` (tag 11), and the table `derivations` (tag 12) with the parts of a value; each key and payload byte for byte; when each comes to exist; and what a build without the mechanism does. No `meta` row and no file is new. A store has none of the tables until the first use of its mechanism.

## The options and the recommendation

| Question | Options | Recommendation |
| --- | --- | --- |
| The place of a large value | (a) parts of 32,000 bytes in `derivations`; (b) one frame per value; (c) a file beside the blobs; (d) a second database file | (a): 1.14 times the bytes, the atomic write and the checksum of every frame; (d) only through a new ADR and a new format name, if a measure shows that the cache of redb suffers (section 9) |
| The key | (a) `(oid, tid, kind, name)`; (b) `(oid, tid, kind)` with one value per kind | (a): a scale per uid, a vector per chunk |
| The retention | (a) `keep` at each put, and the pack; (b) a registry of the kinds; (c) a count of records; (d) a removal at the commit | (a): no table, no read on the commit path |
| The read of plone.scale | (a) the own key only, and the worker carries the values whose uid holds; (b) a fall back of the core to an older record | (a): a value is never read for another `(oid, tid, kind)`. On a miss, the adapter of ADR 0064 also reads the value of the same uid of an older record under its own key, and carries it |
| The bound of the outbox | (a) `outbox-max-age`, a dropped state; (b) no bound; (c) a count of messages | (a): the reads of a dropped consumer fail, and a drop and a revival each log a WARN line |
| The acknowledgement | (a) a write of its own, synced; (b) in the transaction of the consumer | (a): the plan keeps the position in the store, outside a transaction |
| The tags | (a) 10, 11, 12, the next free, and the op 10; (b) other numbers | (a): the numbers are final |
| The cards | (a) the plan's split, with `derivation_list` and `derivation_drop` in ZOE-335; (b) another split | (a) |

## What did not run

- No wire call, no admin call, no consumer of the feed, no `zoe feed --consumer`: the prototype is in-process. The ZOE-334 build gives them.
- No lease of the worker, no second process; one worker in one instance.
- The scripts of the measures are in no commit (section "Method"): no measure can run again from `ccb73517`.
- No crash loop: "no delivery lost through the kill loop" of F34 is the acceptance of ZOE-334.
- No pack with garbage collection on a Plone site, no dump, no `zoe convert`, `zoe verify` or `zoe scrub` on the new tables.
- No B5 fixture with images: section 9 computes the size from the measured scales.
- No CPython 3.14t, no macOS, no `zoe.zeo.ClientStorage`.
- The counter `zoe_writes_on_get_total` of `zoe serve` did not run: the instance ran `zoe.Storage` in its process, and `count.py` applies the rule of the counter to the transaction rows, with the same mark of `zoe.plone.report`.
- The prototype bypasses the backend trait for the consumers and the derivations, and folds the log before a read of messages; the build indexes the messages of the backlog as it indexes the deltas.
