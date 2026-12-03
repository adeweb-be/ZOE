# 0064. The outbox and the derivations: messages that commit with their transaction, named consumers, and values keyed by oid, tid and kind

Status: proposed. Card ZOE-324, a spike (finding: `docs/spikes/outbox-and-derivations.md`; prototype: branch `spike/ZOE-324` at `ccb73517`). This record gives the design of the transactional outbox and of the derivations of F34, with plone.scale as the first consumer, and the section of ZOE format 5 that they need. It changes the data model (three tables, one op of the log) and pack, two red zones. It adds two extensions of the wire protocol (`outbox`, `derivations`), four admin calls and a parameter of `GET /feed`, an option of the store, and a public Python API: the calls of `zoe.Storage` and of `zoe.zeo.ClientStorage`, the modules `zoe.outbox` and `zoe.derivations`, and the backend `scales` of `zoe.plone`.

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
- `acknowledge(topic, consumer, tid)` moves the position to `tid` when `tid` is after it, and never back. It is a backend write of its own, outside the commit sequencer, with a sync: a position that the call gave back survives a crash.
- `unsubscribe(topic, consumer)` removes the row.

A consumer reads, does its work, then acknowledges the tid of the last message that it handled. After a crash of the consumer or of the store, it reads from its position again. So it gets each message at least once, in commit order. A consumer that acknowledges in the same transaction as its effects is not possible: the acknowledgement is not part of a transaction. A consumer reads again after each commit that it sees, as a ZODB client sees each commit through its invalidations, or on a timer.

A consumer never makes a commit wait: the leader writes messages whatever the consumers do, and a read runs on the read pool.

### 3. The removal of a message

A message goes when every live consumer of its topic passed it. A topic without a live consumer keeps no message: a consumer that subscribes later starts at the last published tid, so it would not get the older ones.

The sweep step of the store (`Store::sweep`, ADR 0043) removes them, after the expired keys, at most 1,000 messages a step, in one backend write that reads the consumers and removes the messages. `subscribe` and the removal take one mutex of the store, so a removal never takes a message after the position that a subscribe gives. `zoe serve` runs the step once a minute for each writable store with an `outbox` table, and `zoe.Storage` on its thread, from the open of such a store or its first message.

### 4. The bound of a dead consumer

The option `outbox-max-age` of the store (`<zoe>` and `[storages.NAME]`, `zoe serve --outbox-max-age`, `ZOE_OUTBOX_MAX_AGE`), in seconds, 604,800 (7 days) by default, bounds the outbox. The sweep step drops a live consumer when the oldest message of its topic after its position is older than `outbox-max-age`, by the time of its tid. A consumer of the feed (section 5) is dropped when the oldest transaction row after its position is older.

A dropped consumer keeps its row, with the state "dropped". It holds no message and no row any more, so the messages that only it held go at the next step. Its `read` and `acknowledge` fail with `ConsumerDropped`, which names the topic and the consumer, until a `subscribe` makes it live again or an `unsubscribe` removes it. So a consumer that lost messages always knows it. The step logs one WARN line with the storage, the topic and the consumer.

### 5. The feed as a consumer

A named consumer of the feed is a consumer of the empty topic: its row has the topic length 0. Its position is a tid of the transaction rows. ADR 0062, section 12, gives the form of these calls:

- `POST /admin/subscribe?storage=NAME&consumer=CONSUMER[&from=TID]` creates the consumer at `from`, or at the last published tid, and gives `{"consumer", "position"}`. A `from` before the pack watermark whose row a pack removed gets 410 `packed`, as `GET /feed` does.
- `GET /feed?storage=NAME&consumer=CONSUMER` starts the stream after the position of the consumer. `from` and `consumer` together get 400. An unknown consumer gets 404 `unknown_consumer`, a dropped one 410 `consumer_dropped`.
- `POST /admin/acknowledge?storage=NAME&consumer=CONSUMER&tid=TID` moves the position, and gives `{"consumer", "position"}`.
- `POST /admin/unsubscribe?storage=NAME&consumer=CONSUMER` removes the consumer.
- `GET /admin/consumers?storage=NAME` gives every consumer of the storage, of the feed and of each topic: `{"consumers": [{"topic", "consumer", "position", "state", "behind", "oldest"}]}`, where `behind` counts the messages (the transactions for the feed) after the position, up to 10,000, and `oldest` is the tid of the oldest of them, or `null`.

From the stop signal on, each call gets 503 `stopping`. `zoe feed --consumer NAME` takes the place of `--after`: it starts at the stored position, and acknowledges the tid of the last line that it printed, at most once a second and at the end of each stream. `zoe admin subscribe`, `unsubscribe`, `acknowledge` and `consumers` call the admin calls, with `--storage-name` and `--consumer` (ZOE-347 adds `zoe admin`; the card that comes second adds its calls to it).

**What pack does after the lowest position.** A pack keeps every transaction row after the lowest position of the live consumers of the feed, also a row that keeps no record. It still removes the records by its rules. So a named consumer of the feed gets a message for each commit after its position, with the pairs of the records that the pack left (ADR 0062, section 3). Pack never reads the table `outbox`.

### 6. A derivation

A derivation is a value computed from one record and kept under the key `(oid, tid, kind, name)`:

- `oid` and `tid` name the record. A record that is a deletion has no derivation.
- `kind` names what the value is, UTF-8 text of 1 to 255 bytes, for example `plone.scale`. A kind starting with `zoe.` belongs to ZOE.
- `name` tells apart the values of one kind of one record, 0 to 255 bytes: the uid of a scale, the number of a chunk of an embedding. A kind with one value per record uses the empty name.

The value is bytes, at most 16 MiB. The table keeps it in parts of 32,000 bytes, the last one shorter, each part a frame under its own key. Part 0 starts with the length of the value. A value of the size of an image scale in one frame costs 1.63 times its bytes in pages of redb, and in parts of 32,000 bytes 1.14 times (finding, section 3).

The values live in the table `derivations` of the database file. Not in files beside the blobs: a file needs the crash order of the blobs (an intent file, a sync of the file and of its directory), a stored form of its own for an encrypted store, and a path of the base for a fork. The table gives the atomic write of redb, the checksum of each frame, and the seal and the branch id of each frame.

### 7. The write and the reads

- `derivation_put(oid, tid, kind, name, value, keep=None)` writes the value, in place of the value of the key. It is a backend write of its own, outside the commit sequencer: it writes no record and no transaction row, takes no per-OID lock, raises no `ConflictError`, sends no invalidation, and never makes a vote fail or a commit wait. It checks, in the same write, that the record `(oid, tid)` exists and is not a deletion, in the tables or in the backlog; else it fails with `ValueError` (`NoRecord` in the core). A pack batch is a backend write too, so a put never leaves a value of a record that a pack removed. The write has no sync: the next synced write of the store makes it durable (a slice of the fold, a sweep step, a sequence block, an acknowledgement, the close). It does not mark the tables unsynced, so the next commit batch still goes to the log. A crash loses at most the puts after the last sync, each one whole: a lost put is a miss, and the worker or the next GET computes the value again.
- `derivation_get(oid, tid, kind, name)` gives the value, or `None`. It reads every part in one snapshot. It never gives the value of another key: a value is never read for another `(oid, tid, kind)` than its own. A part that fails its checksum, a missing part or a length that the parts do not give raises `CorruptDerivation` with the oid, the tid, the kind and the name, never an absent value.
- `derivation_list(oid, kind)` gives the values of one oid and one kind, of all its records: `(tid, name, length)`, newest tid first, at most 1,000. A worker finds there the names that it already computed, and the values of the older records that it can carry to the new one (section 10).
- `derivation_delete(oid, tid, kind, name)` removes a value.
- `derivation_drop(kind, limit=1000)` removes up to `limit` values of a kind in the whole store, and gives the number that it removed; the caller calls it again until it gives 0. A backend gives up a kind with it (the way back of section 10), and phase 8 a model of embeddings.

The iterator, `history`, `loadBefore`, the invalidations, `object_count` and the feed do not see derivations.

### 8. Invalidation and retention

A new record of an oid makes the values of its older records dead: a reader of the new record asks for the key of the new tid, and never gets the value of an older one by accident. Nothing goes at the commit: the commit reads no derivation and writes none. Dead values go in two ways:

- **With their record, at the pack.** A pack batch that removes a record removes every value of that record in the same backend write, with and without garbage collection. A dry run counts them. So pack never keeps a value of a record that it removed, and never removes a value of a record that it keeps, but by the retention below.
- **By the retention of their kind.** `keep` is the retention of a kind: the seconds that a dead value stays. A value is dead from the tid of the next record of its oid. A put of `(oid, tid, kind, ...)` with `keep` removes, in its write, the values of the same oid and kind whose death is more than `keep` seconds before the put. `keep=None` keeps them until the pack. The writer of a kind gives the same `keep` at each put: the store keeps no table of the kinds.

plone.scale takes `keep=86400`, the day that stock plone.scale keeps an old scale (`KEEP_SCALE_MILLIS`). The embeddings of phase 8 take `None`: a search as of a tid needs the vector of the record of that tid.

### 9. Wire and Python

Two extensions, declared in `register` as the others:

- `outbox`: `outbox_put(topic, payload)` has no reply and stages into the open transaction of the connection, in its lane, as `kv_set` does: an error fails the vote; without an open transaction it fails with `StorageTransactionError`. `outbox_subscribe(topic, consumer)` gives the position as 8 bytes. `outbox_read(topic, consumer, after, limit)` gives `[[tid, index, payload], ...]`, with `after` nil or 8 bytes. `outbox_acknowledge(topic, consumer, tid)` gives the position. `outbox_unsubscribe(topic, consumer)` has no reply value. Reads run on the read pool, writes on the blocking pool, outside the transaction of the connection.
- `derivations`: `derivation_put(oid, tid, kind, name, value, keep)`, `derivation_get(oid, tid, kind, name)` (bin or nil), `derivation_list(oid, kind)` (`[[tid, name, length], ...]`), `derivation_delete(oid, tid, kind, name)`, `derivation_drop(kind, limit)` (an int). Oids and tids are 8 bytes, `keep` an int or nil.

A read-only connection or store refuses the writes with `ReadOnlyError` (`outbox_put` at the vote). A call of an extension that the connection did not declare fails with `ValueError`, and the connection stays open. A bad argument fails with `TypeError` or `ValueError`. `ConsumerDropped` and `CorruptDerivation` reach the client as `StorageError`s of their own name.

`zoe.Storage` and the native mode of `zoe.zeo.ClientStorage` have the same calls as methods, oids and tids as 8 bytes, and `outbox_supported()` and `derivations_supported()`; `outbox_put(topic, payload, transaction)` stages into the storage transaction of `transaction`, as `kv_set` does. A stock client, the asyncio mode, and a server that refused an extension give `Unsupported`. Two modules give them to an application:

- `zoe.outbox.put(connection, topic, payload)` joins the current transaction of the connection with a data manager, as `zoe.kv` does, and stages the message at the commit. `zoe.outbox.Consumer(storage, topic, name)` has `subscribe`, `read`, `acknowledge` and `unsubscribe`.
- `zoe.derivations.put`, `get`, `list`, `delete` and `drop` take a storage: a ZOE storage, or a test storage (section 11).

### 10. plone.scale on derivations: the backend `scales` of `zoe.plone`

What stock plone.scale writes is in the finding, section 6. The save of an image writes the annotation `plone.scale` with the information of each allowed size, for the metadata `image_scales` of the catalog. A page writes the information of a new scale when its tag names a uid that the annotation lacks, and the data of a scale, a new `NamedBlobImage` with its blob, when it asks for the scale itself: the social viewlet does, for `og:image`. The first request of a scale URL writes its data (`get_or_generate`). On the site of the finding, 17 of 18 GET transactions were scales, with 51 records.

The backend `scales` replaces the adapter `IImageScaleStorage` of `(*, *)` in the component registry with `ScaleStorage`, a subclass of `AnnotationStorage`. `install()`, `uninstall()`, `installed()`, `scales.zcml` and the name `scales` in `ZOE_PLONE_BACKENDS` work as for the other backends. It changes no code of plone.scale or plone.namedfile.

- **The key.** The derivations of the scales of an object are values of the record of the object (the context), of the kind `plone.scale`, named by the uid of the scale. The uid stays the uid of stock plone.scale: the field name, the width and the md5 of the parameters and of the modification time of the image field. The value is a header (a JSON object: the uid, the parameters, the modification time, the MIME type, the width, the height and the field name) and the bytes of the scale. A value without bytes is the information of a scale that `pre_scale` named and nothing computed yet.
- **A lookup.** The adapter reads the value of the uid under the tid of the record that the request reads (`_p_serial` of the context), and under no other key. A miss is a miss.
- **`pre_scale`** (a page renders a tag) puts the information of a new uid, without bytes, when the record has no value of the uid. It writes no object.
- **`scale` and `get_or_generate`** (a GET of a scale) serve the bytes of the value. On a miss, the GET makes the scale in memory with the factory of plone.namedfile, serves it, and puts it. A uid without a value is found by its parameters: the value without bytes that `pre_scale` put, or else the sizes of `plone.allowed_sizes`, whose uids the adapter computes, as the metadata `image_scales` of the catalog names them. It writes no object.
- **An object that the transaction changed** (`_p_changed`, or a new object): its record is not committed, so there is no key yet. `pre_scale` and `scale` compute in memory and put nothing. The save of an image runs `pre_scale` for each allowed size, for the metadata `image_scales`: with the backend, the save no longer writes the annotation.
- **The save.** A subscriber of the events of an added and of a modified Dexterity object stages one message on the topic `zoe.plone.scales` for each object with an image: the 8 bytes of its oid, then its physical path in UTF-8 (it adds a new object to the connection first, so that the object has its oid). The worker needs the path: the factory of the scales and `plone.allowed_sizes` need the object in its site, with its acquisition chain, which a load by oid does not give.
- **The worker.** A thread of each Zope process, for each database whose storage has the outbox and the derivations, as the indexer of ADR 0047: it runs while it holds the lease of the storage, a key of the ephemeral namespace `zoe.plone.scales.lease`, so one thread of the cluster works at a time. It is the consumer `zoe.plone.scales` of the topic; each process subscribes it when its database opens, so a save before the first worker is not lost. For each message, it traverses the path in a new snapshot and checks the oid. Then, for each image field: it carries to the current record each value of an older record whose uid still holds (the uid hashes the parameters with the modification time of the image, so an equal uid is an equal scale: an edit of the title computes nothing); then it makes the scale of each size of `plone.allowed_sizes` that the record lacks. Then it acknowledges the tid. A script, `bin/instance run -m zoe.plone.scales`, runs the same loop in a process of its own, for a site that wants the work out of its instances.
- **A storage without derivations** (a stock client, the asyncio mode), or a context that is not persistent: the adapter is `AnnotationStorage`, unchanged.
- **The way back.** `uninstall()` gives `AnnotationStorage` back. The scales are made again on demand, as stock does, and the annotations that an object held before the install are read again. `uninstall(drop=True)` also removes the values of the kind `plone.scale` with `derivation_drop`. Without it, they go with the pack of their records.

### 11. The rules of the key spaces

| Tool | Messages (`outbox`) and consumers (`outbox_consumers`) | Derivations (`derivations`) |
| --- | --- | --- |
| pack | never reads the messages; keeps the transaction rows after the lowest live position of the feed (section 5) | removes the values of each record that it removes, in the same batch; a dry run counts them |
| undo | an undo stages no message of the undone transaction: it stages what its caller stages | nothing: the records of an undo are new records, with no value |
| a dump (`zoe backup`) | not in a dump; a restore gives a store without messages and consumers; consumers subscribe again | not in a dump: a value is computed again; ADR 0030 does not change |
| `zoe convert` | `--to-data-fs` leaves them out, and its report gives the count of the messages that a live consumer did not pass, as a warning | `--to-data-fs` leaves them out; `--from-data-fs` makes none |
| `zoe verify` | reads every frame; a damaged one is a finding under `checksums` with its topic, tid and index, or its topic and consumer; `--format json` gets the key `outbox`: the messages of each topic, and each consumer with its position and state | reads every part; a damaged part, a missing part, a wrong length and a value without its record are findings under the key `derivations`, by oid, tid, kind and name, never the value; `--format json` gets the count and the bytes of each kind |
| `zoe scrub` | walks every frame, as every other frame | walks every part |
| the bit-flip harness | a message, a consumer row, and the op 10 of the log | a part 0 and a later part |
| a fork (ADR 0063) | the overlay starts with no message and no consumer, and a read never falls through to the base: a fork delivers no message of the base, and the base none of the fork. A consumer of the fork subscribes on the fork | a read of a record at or before F falls through to the base when the overlay has no value under the key. A put goes to the overlay, also for a record of the base. The pack of an overlay removes values of the overlay only |
| an encrypted store (ADR 0065) | each frame is sealed. A consumer row is written again under its key at each acknowledgement, so its nonce does not come from its key alone | each part is sealed. A put writes a key again, so the nonce of a part does not come from its key alone |
| a test storage (a `DemoStorage` over a ZOE storage) | the messages and the consumers of a test storage are in the overlay of the `DemoStorage`, in memory, as the namespace writes of `zoe.kv`; they never reach the base | a put goes to the overlay of the `DemoStorage`; a read looks at the overlays from the top, then at the base |

The core keeps one invariant for each: a message commits or aborts with its transaction, and a message of an acknowledged commit survives a crash; a value is read only under its own key, and a checksum fault is an error, never an absent value.

### 12. Metrics and logs

- `zoe_outbox_messages_total{storage}`: the messages of the commits.
- `zoe_outbox_behind{storage, topic, consumer}`: the messages (transactions for the feed, `topic=""`) after the position of each live consumer, read by the sweep step, up to 10,000.
- `zoe_derivations_total{storage, kind, op}`: `op` is `put`, `hit` or `miss` of a get.
- A log line holds no payload of a message and no value of a derivation.

### 13. Phase 8

An embedding is a derivation of the kind `zoe.vectors.<model>`, one value for each chunk, named by the number of the chunk, with `keep=None`. The indexer of phase 8 is a named consumer of the feed, or of a topic that the save of `zoe.plone` stages, and needs nothing more of this record: a value of a few kilobytes is one part, a search as of a tid reads the value of the record of that tid, `derivation_drop` removes the vectors of a model that a site gives up, and the store keeps the position of the indexer. The `vectors` key space of the specification (`builtin`, tag 6) stays the index; this record does not use tag 6.

### 14. The cards

The plan's split stands: ZOE-334 builds sections 1 to 5, 9 (outbox) and 11 to 12 for the outbox; ZOE-335 builds sections 6 to 8, 9 (derivations) and 11 to 12 for the derivations, with `derivation_list` and `derivation_drop`, which the plan did not name; ZOE-336 builds section 10. ZOE-335 does not wait for ZOE-334. ZOE-336 needs both.

## Consequences

- A transaction can say what must happen after its commit, and the work happens at least once, also through a crash of the consumer or of the server. A consumer that falls behind by more than `outbox-max-age` is dropped, and knows it.
- A named consumer of the feed needs no state of its own, and holds the transaction rows after its position through a pack.
- A GET of a page with image tags or of a scale writes no record on a site with the backend: the scales are values beside the records, written outside any transaction. On the site of the finding, the GET requests committed 66 records in 18 transactions with stock plone.scale, and 15 records in 1 transaction with the prototype: the portlet assignments of the first render of a folder, which are not scales. The save of an image no longer writes the annotation of its scales.
- The scales of the images of a site move from blob files into the database file, about 1.14 times their bytes. A pack makes the scales of the removed records go with them.
- A value of a derivation is lost by a crash after its put and before the next sync; it is computed again.
- The tables of format 5 grow by three, and the log by one op. A store that does not use them has none of them.

## Alternatives

- **Values in files beside the blobs.** 1.07 times their bytes on ext4, against 1.14 in parts of the table, but an intent file and two syncs for each put, a sealed form of their own for ZOE-338, a path of the base for a fork, and files that a crash leaves. Not taken.
- **A value in one frame.** 1.63 times its bytes in redb for the sizes of a scale. Not taken.
- **A second database file for the derivations.** It keeps the values out of `zoe.redb` and gives them a cache of their own, but adds a file to open, lock, migrate and fork, and a pack that writes two files. Not taken; it stays the answer if the cache of redb suffers from the values (finding, section 9: random reads of records went from 0.5 to 0.9 µs just after a read of 766 MB of scales through a shared cache of 512 MB, and stayed at 0.5 µs with a second file; the page cache of the kernel held both files). A B5 run with images, in ZOE-335, decides.
- **A registry of the kinds**, a row or a durable namespace with the retention of each kind. The put carries it in place: no row, and no read at each put.
- **Removal at the commit**: a commit that writes an oid removes its values. A read and a write on the commit path, and an old scale URL stops answering at once. Not taken.
- **A retention by count** (keep the values of the N newest records). No clock, but an edit of a title pushes the scales of the image out. Not taken.
- **Keyed by the record of the image field** (the `NamedBlobImage`) in place of the object. An edit of a title keeps the scales, but the request reads the object, so the adapter would load the field record first, and a new upload gives a new oid. The carry of the worker gives the same reuse.
- **A read that falls back to an older record of the object** when the current one has no value of a uid. It serves the old scale URL at once after an edit of the title, but a value would be read for another `(oid, tid, kind)` than its own. Not taken: the worker carries the values, and a GET before it computes the scale.
- **A message without a topic in its key**: one range for every consumer, and each consumer reads every message. Not taken.
- **The acknowledgement in the transaction of the consumer**: exactly once for a consumer whose effects are ZODB writes. The positions would have to be namespace rows with the rules of the commit, and the plan names a position that the store keeps outside a transaction. Not taken; a consumer that needs it keeps its own tid, as the feed allows.
- **A wait in `read`**: a long poll would hold a thread of the read pool for each waiting consumer. Not taken.

## What format 5 declares

Keys are big-endian, so their byte order is the order of their numbers. Payload numbers and frame headers are little-endian (ADR 0020). Each frame has the header of every frame: version 1, no flag, the codec, the branch id of the store (0, or the branch of a fork, ADR 0063), previous serial 0, and its checksum over its tag, its key, its header and its payload. No `meta` row, no flag and no file is new. The tags 10, 11 and 12 are the next free tags (`KeySpace`); if another ADR of the round of ADR 0067 takes them first, ADR 0067 gives the numbers, and the keys and payloads below do not change.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without the mechanism |
| --- | --- | --- | --- | --- | --- |
| table `outbox`: the messages | the length of the topic, 1 byte, 1 to 255; the topic, UTF-8; the tid of the commit, `u64`; the index of the message among all the messages of its transaction, in the order of the calls, `u32`, from 0 | a frame; payload: the message, 0 to 1,048,576 bytes, with the codec of `compression` when it is smaller (codec 0 or 1) | tag 10, no flag | at the first fold or direct batch that writes a message | the open refuses the store with `Unsupported`, and names the outbox |
| op 10 of an entry of the log: a message | in the body of an entry: the byte 10, the key length as a `u16`, the key of `outbox`, the length as a `u32`, then the frame of the message, byte for byte as `outbox` stores it | — | the frame has tag 10 | in each entry of a commit with messages, after the ops of its deltas; the key ends in the tid of its commit and an index | the open fails with `Format` at the read of the entry: an op that the build does not know |
| table `outbox_consumers`: the consumers | the length of the topic, 1 byte, 0 to 255 (0: a named consumer of the feed); the topic, UTF-8; the name of the consumer, UTF-8, 1 to 255 bytes | a frame, codec 0; payload, 9 bytes: the position, a tid as a `u64` little-endian; the state, 1 byte: 0 live, 1 dropped | tag 11, no flag | at the first subscribe | the open refuses the store with `Unsupported`, and names the outbox |
| table `derivations`: the parts of the values | the oid, `u64`; the tid, `u64`; the length of the kind, 1 byte, 1 to 255; the kind, UTF-8; the length of the name, 1 byte, 0 to 255; the name; the number of the part, `u32`, from 0 | a frame; payload of part 0: the length of the value as a `u64` little-endian (0 to 16,777,216), then its first 0 to 32,000 bytes; payload of part n: the bytes from n × 32,000; every part but the last holds 32,000 bytes of the value; each part with the codec of `compression` when it is smaller (codec 0 or 1) | tag 12, no flag | at the first put | the open refuses the store with `Unsupported`, and names the derivations |

A store of format 4 that `zoe migrate` moves to format 5 gets none of these tables, and a new store of format 5 has none: each comes at the first use of its mechanism. A build of format 5 before ZOE-334 refuses a store with `outbox` or `outbox_consumers`, and an entry with the op 10; before ZOE-335, a store with `derivations`, as the last column says. ZOE-334 and ZOE-335 remove these refusals.

The rules of the mechanisms are not part of the format: the rows that pack keeps for the consumers of the feed, the retention of a kind, the bound of `outbox-max-age`. They need no row.
