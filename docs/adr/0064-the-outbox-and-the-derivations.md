# 0064. The outbox and the derivations: messages that commit with their transaction, named consumers, and values keyed by oid, tid and kind

Status: accepted. Card ZOE-324, a spike (finding: `docs/spikes/outbox-and-derivations.md`; prototype: branch `spike/ZOE-324` at `ccb73517`). This record gives the design of the transactional outbox and of the derivations of F34, with plone.scale as the first consumer, and the section of ZOE format 5 that they need. It changes the data model (three tables, one op of the log) and pack, two red zones. It adds two extensions of the wire protocol (`outbox`, `derivations`), four admin calls and a parameter of `GET /feed`, an option of the store, and a public Python API: the calls of `zoe.Storage` and of `zoe.zeo.ClientStorage`, the modules `zoe.outbox` and `zoe.derivations`, and the backend `scales` of `zoe.plone`.

Amended by ADR 0067: the number of parts and the fixed part size. Amended by ADR 0071, section 3: an embedding is a vector in `vectors`, not a value of `derivations` (section 13).

## Context

F34 asks for "a transactional outbox with at-least-once post-commit delivery (the change feed is one consumer); derivations keyed (oid, tid, kind), computed by workers, invalidated by the store, with their own retention; plone.scale first, embeddings in phase 8". Its acceptance: "no delivery lost through the kill loop; plone.scale writes nothing on GET once on derivations". The gate item G5 of phase 7 is the second half. The specification gives each mechanism one sentence; this record writes their design.

What exists:

- A transaction stages namespace writes (`Txn::kv_set`) and text deltas (`Txn::text_set`) beside its pickles. The leader of a commit batch writes them after the records of each member, in one write: an entry of the log, with the ops 4 to 9, or a direct batch into the tables. The fold writes the log into the tables; the unfolded table indexes the backlog for the reads (ADR 0043, 0056, 0060).
- A sequence reservation and a sweep step are backend writes of their own, outside the commit sequencer.
- The feed (ADR 0062) streams the transaction rows from a tid that the consumer keeps, and holds the parameter `consumer` back for this record. Its section 12 gives the rule of every later admin call.
- Pack folds the log, then removes records in batches; a transaction row goes when it keeps no record and no text delta.
- plone.scale 4.3 and plone.namedfile 7.4 (Plone 6.1) keep the scales of an object in the annotation `plone.scale`, a `ScalesDict` (`AnnotationStorage`). The finding counts what they write on a GET.

The facts of the finding are in its sections; this record cites them where a decision rests on one.

## Decision

### 1. A message

A message is a topic and a payload. The topic is UTF-8 text of 1 to 255 bytes. The payload is bytes, at most 1 MiB: a message names work, it does not carry data.

`Txn::outbox_put(topic, payload)` stages a message between the begin and the vote, from the thread that drives the transaction, as `kv_set` stages a namespace write. The payload counts in `staging-memory` and `max-transaction-size`, and the topic and the payload in `max-record-size`. The messages of a transaction keep the order of their calls. A message takes no lock, and the vote checks nothing for it. A restore transaction refuses it with `Protocol`, and a read-only store at the vote with `ReadOnly`.

The leader of the commit batch writes the messages of each member after its text deltas, in the write of the batch: the op 10 of an entry of the log, or the rows of `outbox` in a direct batch. The fold writes the op 10 into `outbox`. So a message commits or aborts with its transaction, and is as durable as its records. A transaction with messages only commits as a transaction of namespace writes only does: a tid, and a transaction row with an oid count of 0. The feed gives it with `"objects":[]`.

The key of a message is its topic, the tid of its commit and its index: the place of the message among all the messages of its transaction, from 0, in the order of the calls. So the messages of one topic are in commit order in the table, and one range read gives them. The indexes of one topic in a transaction can have gaps; the key stays unique.

### 2. A consumer, its position, and the delivery

A consumer is a name, UTF-8 text of 1 to 255 bytes, on one topic. Its row holds its position: the tid of the last transaction whose messages it passed. The store keeps the row.

- `subscribe(topic, consumer)` creates the row with the last published tid as its position, and gives that tid. The consumer gets the messages of the commits after it. A subscribe of a live consumer changes nothing and gives its position. A subscribe of a dropped consumer (section 4) makes it live again at the last published tid.
- `read(topic, consumer, after=None, limit=1000)` gives the messages of the topic after `after`, or after the position when `after` is `None`, in key order: each as `(tid, index, payload)`. It gives at most `limit` messages and at most 1,000, and stops after the message that brings its payloads to 1 MiB. It gives only the messages of published commits: the hub of `zoe serve` published them, or their `tpc_finish` returned in the process. So a consumer that loads an object after a message sees the commit of the message. A read does not wait, and does not move the position.
- `acknowledge(topic, consumer, tid)` moves the position to `tid` when `tid` is after it, and never back. A `tid` after the last published tid fails with `ValueError` and moves nothing. It is a backend write of its own, outside the commit sequencer, with a sync: a position that the call gave back survives a crash.
- `unsubscribe(topic, consumer)` removes the row.

A consumer reads, does its work, then acknowledges the tid of the last message that it handled. After a crash of the consumer or of the store, it reads from its position again. So it gets each message at least once, in commit order. A consumer that acknowledges in the same transaction as its effects is not possible: the acknowledgement is not part of a transaction. A consumer reads again after each commit that it sees, as a ZODB client sees each commit through its invalidations, or on a timer.

A commit waits for at most one write of a consumer (a subscribe, an acknowledgement, an unsubscribe), because redb has one writer. The leader writes messages whatever the consumers do, and a read runs on the read pool.

### 3. The removal of a message

A message goes when every live consumer of its topic passed it. A topic without a live consumer keeps no message: a consumer that subscribes later starts at the last published tid, so it would not get the older ones. A topic with a consumer row that does not read keeps every message. While a consumer key does not parse, no message goes: its topic is not known.

The sweep step of the store (`Store::sweep`, ADR 0043) removes them, after the expired keys, at most 1,000 messages a step, in one backend write that reads the consumers and removes the messages. `subscribe` and the removal take one mutex of the store, so a removal never takes a message after the position that a subscribe gives. `zoe serve` runs the step once a minute for each writable store (ADR 0043). `zoe.Storage` runs it on its thread from the open of a store with an `outbox` or a `derivations` table, or from its first message or its first put of a derivation (section 7).

### 4. The bound of a dead consumer

The option `outbox-max-age` of the store (`<zoe>` and `[storages.NAME]`, `zoe serve --outbox-max-age`, `ZOE_OUTBOX_MAX_AGE`), in seconds, 604,800 (7 days) by default, bounds the outbox. The sweep step drops a live consumer when the oldest message of its topic after its position is older than `outbox-max-age`, by the time of its tid. A consumer of the feed (section 5) is dropped when the oldest transaction row after its position is older.

A dropped consumer keeps its row, with the state "dropped". It holds no message and no row any more, so the messages that only it held go at the next step. Its `read` and `acknowledge` fail with `ConsumerDropped`, which names the topic and the consumer, until a `subscribe` makes it live again or an `unsubscribe` removes it. The step logs one WARN line with the storage, the topic and the consumer. A `subscribe` that makes a dropped consumer live again logs one WARN line with the same fields, also when a process subscribes it at its open (section 10). So each loss of messages shows in the log, also for a consumer that never reads while it is dropped.

### 5. The feed as a consumer

A named consumer of the feed is a consumer of the empty topic: its row has the topic length 0. Its position is a tid of the transaction rows. ADR 0062, section 12, gives the form of these calls:

- `POST /admin/subscribe?storage=NAME&consumer=CONSUMER[&from=TID]` creates the consumer at `from`, or at the last published tid, and gives `{"consumer", "position"}`. A `from` before the pack watermark whose row a pack removed gets 410 `packed`, as `GET /feed` does.
- `GET /feed?storage=NAME&consumer=CONSUMER` starts the stream after the position of the consumer. `from` and `consumer` together get 400. An unknown consumer gets 404 `unknown_consumer`, a dropped one 410 `consumer_dropped`.
- `POST /admin/acknowledge?storage=NAME&consumer=CONSUMER&tid=TID` moves the position, and gives `{"consumer", "position"}`. A `tid` after the last published tid gets 400.
- `POST /admin/unsubscribe?storage=NAME&consumer=CONSUMER` removes the consumer.
- `GET /admin/consumers?storage=NAME` gives every consumer of the storage, of the feed and of each topic: `{"consumers": [{"topic", "consumer", "position", "state", "behind", "oldest"}]}`, where `behind` counts the messages (the transactions for the feed) after the position, up to 10,000, and `oldest` is the tid of the oldest of them, or `null`.

From the stop signal on, each call gets 503 `stopping`. `zoe feed --consumer NAME` takes the place of `--after`: it starts at the stored position, and acknowledges the tid of the last line that it printed, at most once a second and at the end of each stream. `zoe admin subscribe`, `unsubscribe`, `acknowledge` and `consumers` call the admin calls, with `--admin`, `--storage-name` and `--consumer`. They join the subcommands that `zoe admin` has (`drain`, `resume`).

**What pack does from the lowest position on.** A pack keeps every transaction row at or after the lowest position of the live consumers of the feed, also a row that keeps no record. It still removes the records by its rules. So a named consumer of the feed gets a message for each commit after its position, with the pairs of the records that the pack left (ADR 0062, section 3). The row at its position stays too, so its stream never gets 410 `packed` (ADR 0062, section 6) while its position is the tid of a row or `0x00`, as `subscribe` and the lines of the feed give it. Pack never reads the table `outbox`.

### 6. A derivation

A derivation is a value computed from one record and kept under the key `(oid, tid, kind, name)`:

- `oid` and `tid` name the record. A record that is a deletion has no derivation.
- `kind` names what the value is, UTF-8 text of 1 to 255 bytes, for example `plone.scale`. A kind starting with `zoe.` belongs to ZOE.
- `name` tells apart the values of one kind of one record, 0 to 255 bytes: the uid of a scale, the number of a chunk of an embedding. A kind with one value per record uses the empty name.

The value is bytes, at most 16 MiB. The table keeps it in parts of 32,000 bytes, each part a frame under its own key. A value of L bytes has max(1, ⌈L / 32,000⌉) parts: every part but the last holds 32,000 bytes of the value, and the last part holds the rest. The last part is never empty, but a value of 0 bytes has one part. Part 0 starts with the length of the value. A value of the size of an image scale in one frame costs 1.63 times its bytes in pages of redb, and in parts of 32,000 bytes 1.14 times (finding, section 3). The script of that measure is not in the commit of the prototype (finding, "Method"). The part size of 32,000 bytes is fixed by ZOE format 5 (ADR 0067). ZOE-335 can measure the ratio again; another size needs another format name and a decision of the human.

The values live in the table `derivations` of the database file. Not in files beside the blobs: a file needs the crash order of the blobs (an intent file, a sync of the file and of its directory), a stored form of its own for an encrypted store, and a path of the base for a fork. The table gives the atomic write of redb, the checksum of each frame, and the seal and the branch id of each frame.

### 7. The write and the reads

- `derivation_put(oid, tid, kind, name, value, keep=None)` writes the value, in place of the value of the key. It is a backend write of its own, outside the commit sequencer: it writes no record and no transaction row, takes no per-OID lock, raises no `ConflictError`, sends no invalidation, and never makes a vote fail. A commit waits for at most one put, because redb has one writer. It checks, in the same write, that the record `(oid, tid)` exists in `records` or in the backlog and is not a deletion; else it fails with `ValueError` (`NoRecord` in the core). A revision that `pack_kept` holds (ADR 0066) is not in `records`, so a put for it fails too, and it has no derivation. A pack batch is a backend write too, so a put never leaves a value of a record that a pack removed. The write has no sync: the next synced write of the store makes it durable (a direct batch, a slice of the fold, a sweep step, a sequence block, an acknowledgement, the close). It does not mark the tables unsynced, so the next commit batch still goes to the log. The sweep step bounds the wait: a store that took a put runs the step once a minute also without an `outbox` table (section 3), and a step that follows a put commits with a sync also when it removes nothing. A crash loses at most the puts after the last sync, each one whole: a lost put is a miss, and the worker or the next GET computes the value again.
- `derivation_get(oid, tid, kind, name)` gives the value, or `None`. It reads every part in one snapshot. It never gives the value of another key: a value is never read for another `(oid, tid, kind)` than its own. A part that fails its checksum, a missing part or a length that the parts do not give raises `CorruptDerivation` with the oid, the tid, the kind and the name, never an absent value.
- `derivation_list(oid, kind)` gives the values of one oid and one kind, of all its records: `(tid, name, length)`, newest tid first, at most 1,000. A worker finds there the names that it already computed, and the values of the older records that it can carry to the new one (section 10).
- `derivation_delete(oid, tid, kind, name)` removes a value.
- `derivation_drop(kind, limit=1000)` removes up to `limit` values of a kind in the whole store, and gives the number that it removed; the caller calls it again until it gives 0. A backend gives up a kind with it (the way back of section 10), and phase 8 a model of embeddings.

The iterator, `history`, `loadBefore`, the invalidations, `object_count` and the feed do not see derivations.

### 8. Invalidation and retention

A new record of an oid makes the values of its older records dead: a reader of the new record asks for the key of the new tid, and never gets the value of an older one by accident. Nothing goes at the commit: the commit reads no derivation and writes none. Dead values go in two ways:

- **With their record, at the pack.** A pack batch that removes a record removes every value of that record in the same backend write, with and without garbage collection. A batch that moves a record out of `records` into `pack_kept` (ADR 0066) removes its values in the same way. A dry run counts them. So pack never keeps a value of a record that it removed, and never removes a value of a record that it keeps, but by the retention below.
- **By the retention of their kind.** `keep` is the retention of a kind: the seconds that a dead value stays. A value is dead from the tid of the next record of its oid. A put of `(oid, tid, kind, ...)` with `keep` removes, in its write, the values of the same oid and kind whose death is more than `keep` seconds before the put. `keep=None` keeps them until the pack. The writer of a kind gives the same `keep` at each put: the store keeps no table of the kinds.

plone.scale takes `keep=86400`, the day that stock plone.scale keeps an old scale (`KEEP_SCALE_MILLIS`). Within that day, a URL of an old scale still answers (section 10). The embeddings of phase 8 take `None`: a search as of a tid needs the vector of the record of that tid.

### 9. Wire and Python

Two extensions, declared in `register` as the others:

- `outbox`: `outbox_put(topic, payload)` has no reply and stages into the open transaction of the connection, in its lane, as `kv_set` does: an error fails the vote; without an open transaction it fails with `StorageTransactionError`. `outbox_subscribe(topic, consumer)` gives the position as 8 bytes. `outbox_read(topic, consumer, after, limit)` gives `[[tid, index, payload], ...]`, with `after` nil or 8 bytes. `outbox_acknowledge(topic, consumer, tid)` gives the position. `outbox_unsubscribe(topic, consumer)` has no reply value. Reads run on the read pool, writes on the blocking pool, outside the transaction of the connection.
- `derivations`: `derivation_put(oid, tid, kind, name, value, keep)`, `derivation_get(oid, tid, kind, name)` (bin or nil), `derivation_list(oid, kind)` (`[[tid, name, length], ...]`), `derivation_delete(oid, tid, kind, name)`, `derivation_drop(kind, limit)` (an int). Oids and tids are 8 bytes, `keep` an int or nil.

The msgpack types are those of the calls of the prototype on `zoe.Storage`: `topic` and `consumer` are bin, the UTF-8 bytes of the text; `kind` is str; `name`, `payload` and `value` are bin, in the calls and in the replies. A `topic` or a `consumer` that is not UTF-8 fails with `ValueError`.

A read-only connection or store refuses the writes with `ReadOnlyError` (`outbox_put` at the vote). A call of an extension that the connection did not declare fails with `ValueError`, and the connection stays open. A bad argument fails with `TypeError` or `ValueError`. `ConsumerDropped` and `CorruptDerivation` reach the client as `StorageError`s of their own name.

`zoe.Storage` and the native mode of `zoe.zeo.ClientStorage` have the same calls as methods, oids and tids as 8 bytes, `topic`, `consumer`, `name`, `payload` and `value` as bytes and `kind` as a str, and `outbox_supported()` and `derivations_supported()`; `outbox_put(topic, payload, transaction)` stages into the storage transaction of `transaction`, as `kv_set` does. A stock client, the asyncio mode, and a server that refused an extension give `Unsupported`. The native client caches no derivation value and no message: a put replaces a value in place, under the same key, so a cache by key could give an old value. Two modules give them to an application:

- `zoe.outbox.put(connection, topic, payload)` joins the current transaction of the connection with a data manager, as `zoe.kv` does, and stages the message at the commit. `zoe.outbox.Consumer(storage, topic, name)` has `subscribe`, `read`, `acknowledge` and `unsubscribe`.
- `zoe.derivations.put`, `get`, `list`, `delete` and `drop` take a storage.

Both modules work with a `zoe.Storage`, or a `zoe.zeo.ClientStorage` with the extension, as the storage of the connection or as the storage given. Another storage, a `DemoStorage` too, raises `Unsupported` (section 11).

The threads, also on a free-threaded CPython:

- `zoe.outbox.put` runs on the thread that uses the connection, as a write of `zoe.kv` does. The data manager stages the messages on the thread that commits the transaction, so the core gets them from the thread that drives it.
- The methods of `Consumer` run on any thread. Each one is one call of the store, and the store orders its writes. Two threads that read one consumer at once can get the same messages, which delivery at least once allows. The worker of section 10 reads from one thread.
- The calls of `zoe.derivations` run on any thread, also during a transaction of that thread: they are outside any transaction.

### 10. plone.scale on derivations: the backend `scales` of `zoe.plone`

What stock plone.scale writes is in the finding, section 6. The save of an image writes the annotation `plone.scale` with the information of each allowed size, for the metadata `image_scales` of the catalog. A page writes the information of a new scale when its tag names a uid that the annotation lacks, and the data of a scale, a new `NamedBlobImage` with its blob, when it asks for the scale itself: the social viewlet does, for `og:image`. The first request of a scale URL writes its data (`get_or_generate`). On the site of the finding, 17 of 18 GET transactions were scales, with 51 records. The 18th was the first render of a folder, which writes 15 records of portlet assignments, not scales. So the Plone test of ZOE-336 renders each page once before it counts the writes. The counts of the finding come from scripts that are not in the commit of the prototype (finding, "Method"): the counts of G5 are the acceptance test of ZOE-336.

The backend `scales` replaces the adapter `IImageScaleStorage` of `(*, *)` in the component registry with `ScaleStorage`, a subclass of `AnnotationStorage`. `install()`, `uninstall()`, `installed()`, `scales.zcml` and the name `scales` in `ZOE_PLONE_BACKENDS` work as for the other backends. It changes no code of plone.scale or plone.namedfile.

- **The key.** The derivations of the scales of an object are values of the record of the object (the context), of the kind `plone.scale`, named by the uid of the scale. The uid stays the uid of stock plone.scale: the field name, the width and the md5 of the parameters and of the modification time of the image field. The value is a header (a JSON object: the uid, the parameters, the modification time, the MIME type, the width, the height and the field name) and the bytes of the scale. A value without bytes is the information of a scale that `pre_scale` named and nothing computed yet.
- **A lookup.** The adapter reads the value of the uid under the tid of the record that the request reads (`_p_serial` of the context).
- **A miss, and an old scale URL.** On a miss, the adapter looks in `derivation_list(oid, "plone.scale")` for a value of an older record whose name is exactly the uid asked for. It reads that value under its own key, `(oid, older tid, "plone.scale", uid)`, as the worker does, so the core still reads each value only under its own key. It serves the value and puts it under the tid of the current record: the carry of the worker, for one uid. So the URL of an old scale still answers after an edit of the image, while the retention of its value lasts (section 8). So does each scale after a write of the object that stages no message, such as a rename or a change of the sharing. Only when no record has a value of the uid does the GET compute the scale (below).
- **`pre_scale`** (a page renders a tag) puts the information of a new uid, without bytes, when the record has no value of the uid. It writes no object.
- **`scale` and `get_or_generate`** (a GET of a scale) serve the bytes of the value. When neither the current record nor an older one has a value of the uid, the GET makes the scale in memory with the factory of plone.namedfile, serves it, and puts it. A uid without a value is found by its parameters: the value without bytes that `pre_scale` put, or else the sizes of `plone.allowed_sizes`, whose uids the adapter computes, as the metadata `image_scales` of the catalog names them. It writes no object.
- **An object that the transaction changed** (`_p_changed`, or a new object): its record is not committed, so there is no key yet. `pre_scale` and `scale` compute in memory and put nothing. The save of an image runs `pre_scale` for each allowed size, for the metadata `image_scales`: with the backend, the save no longer writes the annotation.
- **The save.** A subscriber of the events of an added and of a modified Dexterity object stages one message on the topic `zoe.plone.scales` for each object with an image: the 8 bytes of its oid, then its physical path in UTF-8 (it adds a new object to the connection first, so that the object has its oid). The worker needs the path: the factory of the scales and `plone.allowed_sizes` need the object in its site, with its acquisition chain, which a load by oid does not give. Amendment (ZOE-502): a transaction stages one message for each database, not one for each object. A hook before the commit stages it. It names each object once: the 8 bytes of its oid, the length of its path in 4 bytes, big-endian, then the path. It stays within 1 MiB, the bound of a payload. An object that does not fit gets its scales at its first GET. The worker does the steps below for each object that a message names.
- **The worker.** A thread of each Zope process, for each database whose storage has the outbox and the derivations, as the indexer of ADR 0047: it runs while it holds the lease of the storage, a key of the ephemeral namespace `zoe.plone.scales.lease`, so one thread of the cluster works at a time. It is the consumer `zoe.plone.scales` of the topic; each process subscribes it when its database opens, so a save before the first worker is not lost. When that subscribe makes a dropped consumer live again, it logs the WARN line of section 4; the objects of the lost messages get their scales at their first GET. For each message, it traverses the path in a new snapshot and checks the oid. Then, for each image field: it carries to the current record each value of an older record whose uid still holds (the uid hashes the parameters with the modification time of the image, so an equal uid is an equal scale: an edit of the title computes nothing); then it makes the scale of each size of `plone.allowed_sizes` that the record lacks. Then it acknowledges the tid. The worker runs only as this thread. The backend has no switch of the worker: `ZOE_PLONE_SCALES_WORKER` of the prototype is not part of it.
- **A storage without derivations** (a stock client, the asyncio mode, a `DemoStorage` over a ZOE storage), or a context that is not persistent: the adapter is `AnnotationStorage`, unchanged, and the save stages no message. The adapter asks `derivations_supported` of the storage of the database of the context, and a `DemoStorage` has none. So on the test layers of plone.app.testing, which stack `DemoStorage`s, plone.scale works as stock. The proof of G5 runs on a site on a ZOE storage, not on such a layer. Once the test layers stack forks (ZOE-332), the backend works on those layers, with the rules of a fork (section 11).
- **The way back.** `uninstall()` gives `AnnotationStorage` back. A page that renders makes its scales again on demand, as stock does, and the annotations that an object held before the install are read again. `uninstall(drop=True)` also removes the values of the kind `plone.scale` with `derivation_drop`. Without it, they go with the pack of their records.
- **The URLs of the catalog after the way back.** `AnnotationStorage` serves a uid only when the annotation of the object holds it. A save with the backend writes no annotation, so the URLs of the metadata `image_scales` answer 404 after the backend goes. `update_image_scales(site)` is the last step of the way back. For each catalog entry that names scales, it computes the column `image_scales` again with the indexer of the site, whose `pre_scale` puts each uid in the annotation. It writes this column only when it differs, and no index. It commits for each 100 entries, and a second run writes only what is left. It is a function of its own, not a part of `uninstall()`: `uninstall()` changes one process and knows no site, an instance that starts without the backend never calls it, and a save of an instance that still has the backend writes no annotation. So the step runs once for each site, when no instance has the backend, and it raises `RuntimeError` in a process that has it.

### 11. The rules of the key spaces

| Tool | Messages (`outbox`) and consumers (`outbox_consumers`) | Derivations (`derivations`) |
| --- | --- | --- |
| pack | never reads the messages; keeps the transaction rows at or after the lowest live position of the feed (section 5) | removes the values of each record that it removes or moves into `pack_kept` (ADR 0066), in the same batch; a dry run counts them |
| undo | an undo stages no message of the undone transaction: it stages what its caller stages | nothing: the records of an undo are new records, with no value |
| a dump (`zoe backup`) | not in a dump; a restore gives a store without messages and consumers; consumers subscribe again | not in a dump: a value is computed again; ADR 0030 does not change |
| `zoe convert` | `--to-data-fs` leaves them out, and its report gives the count of the messages that a live consumer did not pass, as a warning | `--to-data-fs` leaves them out; `--from-data-fs` makes none |
| `zoe verify` | reads every frame; a damaged one is a finding under `checksums` with its topic, tid and index, or its topic and consumer; `--format json` gets the key `outbox`: the messages of each topic, and each consumer with its position and state | reads every part; a damaged part, a missing part, a wrong length and a value without its record are findings under the key `derivations`, by oid, tid, kind and name, never the value; `--format json` gets the count and the bytes of each kind. Amendment (ZOE-503): the findings are under `checksums`; the key `derivations` holds the counts and the bytes |
| `zoe scrub` | walks every frame, as every other frame | walks every part |
| the bit-flip harness | a message, a consumer row, and the op 10 of the log | a part 0 and a later part |
| a fork (ADR 0063) | the overlay starts with no message and no consumer, and a read never falls through to the base: a fork delivers no message of the base, and the base none of the fork. A consumer of the fork subscribes on the fork | a read of a record at or before F falls through to the base when the overlay has no value under the key. A put goes to the overlay, also for a record of the base. `derivation_delete`, `derivation_drop` and the `keep` of a put act on the overlay only: a value of the base stays visible through the fork. Format 5 declares no tombstone row. The pack of an overlay removes values of the overlay only |
| an encrypted store (ADR 0065) | each frame is sealed. A consumer row is written again under its key at each acknowledgement, so its nonce does not come from its key alone | each part is sealed. A put writes a key again, so the nonce of a part does not come from its key alone |
| a test storage (a `DemoStorage` over a ZOE storage) | none: `zoe.outbox` raises `Unsupported`, and the save of the backend `scales` stages no message | none: `zoe.derivations` raises `Unsupported`, and the backend `scales` falls back to `AnnotationStorage` (section 10). A test layer of forks (ZOE-332) has the rules of a fork |

The core keeps one invariant for each: a message commits or aborts with its transaction, and a message of an acknowledged commit survives a crash; a value is read only under its own key, and a checksum fault is an error, never an absent value.

### 12. Metrics and logs

- `zoe_outbox_messages_total{storage}`: the messages of the commits.
- `zoe_outbox_behind{storage, topic, consumer}`: the messages (transactions for the feed, `topic=""`) after the position of each live consumer, read by the sweep step, up to 10,000.
- `zoe_derivations_total{storage, kind, op}`: `op` is `put`, `hit` or `miss` of a get.
- One WARN line for each consumer that the sweep step drops, and for each dropped consumer that a `subscribe` makes live again (section 4).
- A log line holds no payload of a message and no value of a derivation.

### 13. Phase 8

An embedding is a derivation of the kind `zoe.vectors.<model>`, one value for each chunk, named by the number of the chunk, with `keep=None`. The code of phase 8 that computes the embeddings reads the feed, or a topic that the save of `zoe.plone` stages, as a named consumer, and needs nothing more of this record: a value of a few kilobytes is one part, a search as of a tid reads the value of the record of that tid, `derivation_drop` removes the vectors of a model that a site gives up, and the store keeps its position. The `vectors` key space of the specification (`builtin`, tag 6) stays the index; this record does not use tag 6.

**Amendment (ADR 0071, section 3; ZOE-397).** An embedding is not a value of `derivations`. It is a vector in `vectors` (tag 6), one row for each passage of a text delta and a model, keyed by the key of the delta, the model and the number of the passage, so a read as of a tid reads only under the live delta, and pack removes the vectors with their delta. It stays a derivation in the sense of F34: a follower computes it outside the transaction, and computes it again after a loss. The kind `zoe.vectors.<model>` is not used, and `derivation_drop` does not remove vectors: `vector_drop` does. The rest of this record does not change: `derivations` keeps the scales of plone.scale and the kinds of later cards.

### 14. The cards

The plan's split stands: ZOE-334 builds sections 1 to 5, 9 (outbox) and 11 to 12 for the outbox; ZOE-335 builds sections 6 to 8, 9 (derivations) and 11 to 12 for the derivations, with `derivation_list` and `derivation_drop`, which the plan did not name; ZOE-336 builds section 10. ZOE-335 does not wait for ZOE-334. ZOE-336 needs both.

The cards need these files beyond their scope fences:

- ZOE-334: `python/zoedb/src/zoe/outbox.py` (new); `crates/zoe-server/src/cli/**` (`zoe feed --consumer`, the calls of `zoe admin`, `--outbox-max-age`, the key `outbox` of `zoe verify`, the warning of `zoe convert`); `crates/zoe-server/src/serve/**` and `defaults.rs` (the option `outbox-max-age` of a store); `crates/zoe-server/src/telemetry.rs`; `crates/zoe-core/src/kv.rs` (`Store::sweep`); `python/zoedb/src/zoe/config.py` and `component.xml` (the key `outbox-max-age` of `<zoe>`); in `crates/zoe-py/src/**`, the thread of the sweep steps, beyond the calls.
- ZOE-335: `python/zoedb/src/zoe/derivations.py` (new); `crates/zoe-server/src/cli/**` (the key `derivations` of `zoe verify`); `crates/zoe-server/src/telemetry.rs`; `crates/zoe-core/src/kv.rs` (the sync of the sweep step after a put); in `crates/zoe-py/src/**`, the thread of the sweep steps, beyond the calls.
- ZOE-336: `python/zoedb/src/zoe/outbox.py` and `zoe/derivations.py`, when the backend needs a change of them.

## Consequences

- A transaction can say what must happen after its commit, and the work happens at least once, also through a crash of the consumer or of the server. A consumer that falls behind by more than `outbox-max-age` is dropped: its reads fail, and the drop and a later revival each log a WARN line.
- A named consumer of the feed needs no state of its own, and holds the transaction rows at and after its position through a pack.
- A GET of a page with image tags or of a scale writes no record on a site with the backend: the scales are values beside the records, written outside any transaction. On the site of the finding, the GET requests committed 66 records in 18 transactions with stock plone.scale, and 15 records in 1 transaction with the prototype: the portlet assignments of the first render of a folder, which are not scales. The save of an image no longer writes the annotation of its scales.
- The scales of the images of a site move from blob files into the database file, about 1.14 times their bytes. A pack makes the scales of the removed records go with them.
- A value of a derivation is lost by a crash after its put and before the next sync, at the latest the next sweep step; it is computed again.
- An old scale URL answers through the retention of its value, and on a `DemoStorage` plone.scale works as stock.
- The tables of format 5 grow by three, and the log by one op. A store that does not use them has none of them.

## Alternatives

- **Values in files beside the blobs.** 1.07 times their bytes on ext4, against 1.14 in parts of the table, but an intent file and two syncs for each put, a sealed form of their own for ZOE-338, a path of the base for a fork, and files that a crash leaves. Not taken.
- **A value in one frame.** 1.63 times its bytes in redb for the sizes of a scale. Not taken.
- **A second database file for the derivations.** It keeps the values out of `zoe.redb` and gives them a cache of their own, but adds a file to open, lock, migrate and fork, and a pack that writes two files. Not taken: format 5 keeps one database file. The probe of the finding (section 9) saw random reads of records go from 0.5 to 0.9 µs just after a read of 766 MB of scales through a shared cache of 512 MB, and stay at 0.5 µs with a second file; the page cache of the kernel held both files. A measure that shows harm opens a new ADR and a new format name; no build card decides it.
- **A registry of the kinds**, a row or a durable namespace with the retention of each kind. The put carries it in place: no row, and no read at each put.
- **Removal at the commit**: a commit that writes an oid removes its values. A read and a write on the commit path, and an old scale URL stops answering at once. Not taken.
- **A retention by count** (keep the values of the N newest records). No clock, but an edit of a title pushes the scales of the image out. Not taken.
- **Keyed by the record of the image field** (the `NamedBlobImage`) in place of the object. An edit of a title keeps the scales, but the request reads the object, so the adapter would load the field record first, and a new upload gives a new oid. The carry of the worker gives the same reuse.
- **A read of the core that falls back to an older record** when the current record has no value under a key. Every kind would get a value under another `(oid, tid, kind)` than its own. Not taken: the adapter of `scales` finds an older value by its exact name with `derivation_list`, reads it under its own key and carries it (section 10).
- **A message without a topic in its key**: one range for every consumer, and each consumer reads every message. Not taken.
- **The acknowledgement in the transaction of the consumer**: exactly once for a consumer whose effects are ZODB writes. The positions would have to be namespace rows with the rules of the commit, and the plan names a position that the store keeps outside a transaction. Not taken; a consumer that needs it keeps its own tid, as the feed allows.
- **A wait in `read`**: a long poll would hold a thread of the read pool for each waiting consumer. Not taken.

## What format 5 declares

Keys are big-endian, so their byte order is the order of their numbers. Payload numbers and frame headers are little-endian (ADR 0020). Each frame has the header of every frame: version 1, the codec, the branch id of the store (0, or the branch of a fork, ADR 0063), previous serial 0, and its checksum over its tag, its key, its header and its payload. Its flag is 0; in a store with the `meta` row `encryption`, the flag is `0x01` and the frame has the sealed form of ADR 0065. The payload sizes below are sizes before the seal; a sealed frame is 28 bytes longer. No `meta` row, no flag and no file is new. The tags 10, 11 and 12 and the op 10 of the log are final: ADR 0066 takes the tags 13, 14 and 15 and the ops 11 and 12, and the tag 6 stays reserved for `vectors`.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without the mechanism |
| --- | --- | --- | --- | --- | --- |
| table `outbox`: the messages | the length of the topic, 1 byte, 1 to 255; the topic, UTF-8; the tid of the commit, `u64`; the index of the message among all the messages of its transaction, in the order of the calls, `u32`, from 0 | a frame; payload: the message, 0 to 1,048,576 bytes, with the codec of `compression` when it is smaller (codec 0 or 1) | tag 10; flag 0, or `0x01` in an encrypted store | at the first fold or direct batch that writes a message | every open (writer, read-only, repairing, tables only) refuses the store with `Format`, and the message names the outbox; `zoe migrate` reads the row `format` first and reports a store of format 5 as current |
| op 10 of an entry of the log: a message | in the body of an entry: the byte 10, the key length as a `u16` little-endian, the key of `outbox`, the length as a `u32` little-endian, then the frame of the message, byte for byte as `outbox` stores it; the lengths are those of the op 9 | — | the frame has tag 10, and the flag of the table | in each entry of a commit with messages, after the ops of its deltas (op 9); the key ends in the tid of its commit and an index. An op 10 fails the open with `Format` when its key does not parse, when its tid is not the tid of its commit, or when it comes before an op 9 of its commit | an open that reads the entry (writer, repairing, migrating) fails with `Format`: an op that the build does not know |
| table `outbox_consumers`: the consumers | the length of the topic, 1 byte, 0 to 255 (0: a named consumer of the feed); the topic, UTF-8; the name of the consumer, UTF-8, 1 to 255 bytes | a frame, codec 0; payload, 9 bytes: the position, a tid as a `u64` little-endian; the state, 1 byte: 0 live, 1 dropped | tag 11; flag 0, or `0x01` in an encrypted store | at the first subscribe | every open (writer, read-only, repairing, tables only) refuses the store with `Format`, and the message names the outbox; `zoe migrate` reads the row `format` first and reports a store of format 5 as current |
| table `derivations`: the parts of the values | the oid, `u64`; the tid, `u64`; the length of the kind, 1 byte, 1 to 255; the kind, UTF-8; the length of the name, 1 byte, 0 to 255; the name; the number of the part, `u32`, from 0 | a frame; payload of part 0: the length of the value as a `u64` little-endian (0 to 16,777,216), then its first 0 to 32,000 bytes; payload of part n: the bytes from n × 32,000; every part but the last holds 32,000 bytes of the value; each part with the codec of `compression` when it is smaller (codec 0 or 1) | tag 12; flag 0, or `0x01` in an encrypted store | at the first put | every open (writer, read-only, repairing, tables only) refuses the store with `Format`, and the message names the derivations; `zoe migrate` reads the row `format` first and reports a store of format 5 as current |

A store of format 4 that `zoe migrate` moves to format 5 gets none of these tables, and a new store of format 5 has none: each comes at the first use of its mechanism. A build of format 5 before ZOE-334 refuses a store with `outbox` or `outbox_consumers`, and an entry with the op 10; before ZOE-335, a store with `derivations`, as the last column says. ZOE-334 and ZOE-335 remove these refusals.

The rules of the mechanisms are not part of the format: the rows that pack keeps for the consumers of the feed, the retention of a kind, the bound of `outbox-max-age`. They need no row.

## Amendment: whole transactions in a read

Status: accepted. Card ZOE-369, from the review of ZOE-334 (#778). It changes no on-disk format: the stored forms of `outbox` and `outbox_consumers` stay as they are. It changes no wire call: each call keeps its arguments and its reply. It changes the rule of a read and adds a refusal to the put, in the core, in `zoe.Storage` and through `zoe serve`. Sections 1 and 2 change as below. The rest of the ADR does not change.

1. **The bounds of a transaction** (section 1). A transaction stages at most 1,000 messages, and at most 1 MiB of payloads in all, on all its topics. `Txn::outbox_put` refuses the message past either bound with `OutboxTooLarge`, as it refuses a message past `max-record-size`. It counts at the call, before the vote, and reads no payload. The refused call stages nothing. The skins then fail the transaction: in-process the call raises `StorageError`, and the commit of ZODB aborts the transaction; through `zoe serve` the error of the call fails the vote with `StorageError`. A restore transaction takes no message, so no copy meets the bounds.
2. **Whole transactions in a read** (section 2). A read gives whole transactions only. It gives the messages of the first transaction after `after`, or after the position, whole, also when they alone pass `limit`. Then it adds the messages of the next transaction while the count stays at or below `limit` and the payloads at or below 1 MiB. `limit` stays at most 1,000. So a read never ends inside the messages of one transaction, and a consumer that acknowledges the tid of the last message that it handled passes no message. With the bounds of point 1, a read gives at most 1,000 messages and 1 MiB of payloads. A store that a build before this amendment wrote can hold a transaction past the bounds: a read gives it whole too.

### Reasons

- `after` and the position of a consumer are tids. A read that ends inside the messages of one transaction cannot go on inside it: a read after the tid before it gives the same first messages again, and an acknowledgement of the tid passes the rest. So a transaction of more than 1,000 messages, or of two messages of 1 MiB, had messages that no consumer could get, and the delivery at least once failed for them.
- The bounds of a transaction are the bounds of one read. So one read always holds a whole transaction, and a read stays near 1,000 messages and 1 MiB.
- A message names work and carries no data (section 1), so a transaction stages few messages.

### Alternatives of the amendment

- **A position of `(tid, index)`.** A read could then end anywhere. But the payload of a row of `outbox_consumers` is a tid, and `ZOE format 5` is final (ADR 0067). Another stored form is another format name. Not taken.
- **Whole transactions without bounds of a transaction.** One read of a transaction of a million messages would hold all of them in memory and in one reply. Not taken.
