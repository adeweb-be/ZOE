# 0071. Passages and vectors: the passages of a text delta, their vectors in the key space `vectors`, the follower of the vectors, and ZOE format 6

Status: proposed. Card ZOE-390, a spike (finding: `docs/spikes/passages-and-vectors.md`; prototype: branch `spike/ZOE-390` at `b0d09190`). This record gives the data model of the passages and of their vectors (F21, "Retrieval, `zoe-vectors`", items 1, 2 and 5, and the row `builtin` of its table of backends), the follower that puts the vectors, and the section of `ZOE format 6`. It records the decisions Q1 (b), Q2 (a), Q6 (a) and Q8 (a) of the plan of phase 8 (#850). It changes the data model (the key space `vectors`, tag 6, and a format name) and pack, two red zones. It amends ADR 0064, section 13 (an embedding), ADR 0030 (the version 5 of a dump) and ADR 0067 (the format name). It adds a public Python API: the settings of the durable namespace `zoe.vectors`. It changes no wire message: the calls that read vectors are ZOE-392 and ZOE-402.

## Context

F21 asks for "versioned passages", a "rebuild without Plone" and "as-of correctness under write load". "Retrieval" item 1 cuts "the `(rid, index, text)` delta that feeds tantivy" into passages with offsets, "stored in the core and versioned by tid". The row `builtin` keeps the vectors "in a `vectors` key space keyed `(catalog, rid, chunk, tid)`" and "in the backup". ADR 0064, section 13, makes an embedding a derivation of the kind `zoe.vectors.<model>`, keyed by the oid and the tid of a record, and leaves the tag 6 to "the index". So the specification disagrees with itself (plan of phase 8, point 1).

The human decided:

- Q1 (b): the vectors live in the key space `vectors` (tag 6), one row for each passage of a text delta, in a new format name `ZOE format 6`. The store keeps them for every backend. An embedding stays a derivation in the sense of F34: computed outside the transaction, and computed again after a loss. ADR 0064, section 13, is amended.
- Q2 (a): a dump holds the vectors, in a new version of a dump.
- Q6 (a): the follower runs in the process that holds the lock of the store, in both modes.
- Q8 (a): an encrypted store has no vector index and takes no vector.

What exists:

- The text deltas (ADR 0060): the row of `text_deltas` (tag 9) for one text of one index of one catalog at one tid, keyed by the oid of the catalog, the length of the index id, the index id, the rid with its sign bit flipped and the tid; the index `text_txn` by tid; `Store::text_before` and `Store::text_changed`; the rules of pack (the newest delta of a key at or before T stays, and the others go) and the cap of pack of a text index. A text delta has no oid.
- The derivations (ADR 0064): a put outside the transaction, one backend write with no sync, that checks its record in the same write, with the backlog of the log; a sync of a later write makes it durable.
- The named consumers of the feed (ADR 0064, section 5): a row of `outbox_consumers` with the empty topic, a position that the consumer moves with an acknowledgement, and the drop of a consumer that falls behind by more than `outbox-max-age`.
- The text index follows the commits in a thread of the process that holds the lock of the store, in both modes (ADR 0060, section 10). The mirror (ADR 0059) answers a query at a tid in the same process.
- `ZOE format 5` (ADR 0067) is final: a table that it does not list is another format name. ADR 0020 reserved the tag 6 for `vectors`.

## Decision

### 1. A passage

A passage is a piece of the text of one text delta that one vector covers. It is two byte offsets into the UTF-8 text of its delta, the start and the end. The store keeps no copy of the text of a passage: the text is the slice of the text of the delta. So retrieval gives text and not pointers, and a rebuild needs no Plone.

The cut, `zoe_vectors::chunk::passages`:

- A passage holds at most `size` characters (Unicode scalar values) of the text. Default: 1,000.
- A passage ends after the last end of a sentence (`.`, `!`, `?`, a line feed, and the full stops of CJK scripts, each before a space or the end of the text) in the second half of its window. Else it ends at the last space in that half. Else it ends at the window.
- The next passage starts `overlap` characters before the end of the passage before it, then moves forward to the start of the next word. Default overlap: 200. An overlap above half the size counts as half the size.
- A passage starts and ends at no space. A text of spaces only, and an empty text, give no passage.
- The cut reads no language: the delta has one, and the cut does not use it.

The same text and the same settings give the same passages. So the follower, a rebuild and a check of the store cut alike.

### 2. The policy of a catalog

The policy lives in the durable namespace `zoe.vectors`, under the 8 bytes of the oid of the `Catalog` object, as `zoe.text` keeps the settings of the text index (ADR 0060). Its value is a JSON object:

```json
{"models": ["model-a"], "indexes": ["SearchableText"], "size": 1000, "overlap": 200,
 "encoding": "f16", "types": {"File": {"size": 2000}, "Image": null}}
```

| Key | Value | Default |
| --- | --- | --- |
| `models` | the ids of the models, 1 to 4, each 1 to 200 bytes of UTF-8; the first one answers the queries, and the follower puts vectors for each | required |
| `indexes` | the ids of the text indexes that give passages | `["SearchableText"]` |
| `size` | the most characters of a passage, at least 1 | 1,000 |
| `overlap` | the characters that two passages share | 200 |
| `encoding` | `f32` or `f16`: the encoding of the components (section 3) | `f16` |
| `types` | for each `portal_type`, `null` (no passage) or an object with `size` and `overlap` | none |

A key that the table does not list, or a value out of its range, refuses the policy: the follower logs one WARN line and puts nothing for the catalog until a valid policy comes. A catalog with no key in `zoe.vectors` has no vectors. The follower reads the namespace at its start and after each commit that writes it.

The `portal_type` of a rid comes from the mirror of the catalog (ADR 0059), at the tid at which the follower reads the text (section 6): the value of the index `portal_type`. A rid without a value takes the cut of the catalog. A policy with `types` needs the mirror of the catalog: without a mirror, the follower refuses the policy, as above. A policy without `types` needs no mirror.

### 3. Where a vector lives: the key space `vectors`

A vector is the embedding of one passage by one model. It lives in the key space `vectors` (tag 6), one row for each passage of each text delta and each model:

- **The key** is the key of the text delta, byte for byte, then the length of the model id (1 byte), the model id, and the number of the passage (`u32` big-endian, from 0). So the rows of one delta are one range of keys, and the rows of one delta and one model are one range inside it.
- **The payload** gives the encoding (1 byte: 1 float32, 2 float16), the dimension (`u16`), the start and the end of the passage (`u32` each), then the components. "What format 6 declares" gives it byte for byte.
- **The frame** has the codec 0, the previous serial 0 and the flag 0, and the branch id of the store. zstd does not make floats smaller, so a vector is never compressed.

The order of the key serves the reads and the writes:

- A read as of a tid reads only under the key of the live delta (section 5). So a read never gives a vector of a text that is not live at that tid: the key of a vector names its text.
- A pack removes the vectors of a delta with the range of its key, in the write that removes the delta (section 8).
- A put replaces the range of its delta and its model in one write (section 4).
- A scan of `vectors` over the key range of one index gives its rows in the order of the deltas of the index, so a read of a whole index as of a tid merges the two scans (section 5).

The key of the specification, `(catalog, rid, chunk, tid)`, puts the number of the passage before the tid. Then the rows of one delta are not one range, and each of the three uses above needs a scan of every tid of the rid. This record puts the tid of the delta before the model and the number.

**The amendment of ADR 0064, section 13.** An embedding is not a value of `derivations`. It is a vector in `vectors`, keyed by its text delta and its model. It stays a derivation in the sense of F34: the follower computes it outside the transaction, and computes it again after a loss. The rest of ADR 0064 does not change: `derivations` keeps the scales of plone.scale and the kinds of later cards, and the kind `zoe.vectors.<model>` is not used.

### 4. The write

`Store::vector_put(catalog, index, rid, tid, model, passages, encoding)` puts the vectors of one text delta for one model. `passages` gives the start, the end and the vector of each passage, in order.

- The put is one backend write of its own, with no sync, outside the commit sequencer, as `derivation_put` (ADR 0064, section 7). It writes no record and no transaction row, takes no per-OID lock, raises no conflict and sends no invalidation.
- In the same write it checks the delta: the key of the delta is in `text_deltas` or in the unfolded table of the log, and its frame reads and is a text delta with a text, not an unindex and not a clear delta. Else it fails with `NoDelta` and writes nothing. It takes the read lock of the unfolded table inside the write of redb, as the put of a derivation does.
- It checks each passage against that text: the start is before the end, the end is at most the length of the text, and both fall on characters. It checks one dimension for every passage of the put, from 1 to 65,535, and the model id, 1 to 255 bytes of UTF-8. Else it fails with `InvalidVector` and writes nothing.
- It removes every row of the delta and the model, then writes the new rows with the numbers 0 to n − 1. So a put replaces the vectors of a text whole: a reader sees the old passages or the new ones, never a mix.
- A read-only store refuses it with `ReadOnly`, and an encrypted store with `Unsupported`, before any read. A fork writes it into the overlay; its check of the delta reads through to the base at or before F.
- A put marks the store, as a put of a derivation does (`derivation::Pending`): the next sweep step, or any other synced write, makes it durable. A crash before that loses the whole put, never a part of it. A lost put is a text without vectors: the follower puts it again (section 6).

The follower puts the passages of one text in one put. On B5 `medium`, with 768 components in float32, a put of one text (5 passages at the median of a Document) took 25 to 33 µs at its median in the process (finding, section 4). With the log, the default, the commits beside the puts showed no difference beyond the noise. With the log off, a put and a commit batch wait for each other at the writer of redb: the follower gave the commits 0.7 to 0.8 ms more at their median, and 16 % fewer commits a second.

### 5. The read as of a tid

- `Store::vectors(catalog, index, rid, tid, model)` reads the rows of one delta and one model, in one snapshot, in the order of their numbers. A frame that fails its checksum, a payload that does not decode, and a key out of its range raise `CorruptVector` with the catalog, the index, the rid, the tid, the model and the number, never an absent vector.
- A query at the tid T reads, for each rid, the live text before T (`Store::text_before`, with the tid of its delta), then the vectors of that delta. A rid whose live text has no vectors of the model yet has none at T: the follower is behind, or the put was lost. A rid with no live text has none.
- `Store::vectors_as_of(catalog, index, model, before, each)` reads a whole index as of a tid: it scans the deltas of the index in key order and keeps the live delta of each rid before `before`, with the clear deltas, then scans `vectors` over the key range of the index and gives the rows of each live delta and the model. It counts the live texts, those with vectors and those without (`pending`). A builtin index and a rebuild read it; ZOE-392 gives the reply of a query its count of pending texts.
- The reads never look past the last published tid, as `text_before` does.

So the two invariants of the vectors hold by the key: a vector is read only under its own key, and a read as of a tid never gives a vector of a text that is not live at that tid.

### 6. The follower of the vectors

The follower embeds the live texts of the indexes of each policy and puts their vectors. It runs in the process that holds the lock of the store, in both modes (Q6): in `zoe serve`, a thread of each store that the hub wakes at each published tid; in the process, a thread of `zoe.Storage`, as the text index does. One follower serves every catalog of the store. It calls the provider of each model (ZOE-395) outside any lock of the core.

**The position.** The follower keeps one position for each catalog and model: a named consumer of the feed (ADR 0064, section 5), named `zoe.vectors/`, then the oid of the catalog in 16 hexadecimal digits, then `/` and the model id. It is a row of `outbox_consumers` of format 5. So the follower adds no row to the format.

**A step** goes from the position P to L, the last published tid:

1. It reads the keys of the deltas from P to L (`Store::text_changed`), keeps those of the catalog and of the indexes of the policy, and keeps one key for each index and rid.
2. For each, it reads the `portal_type` of the rid in the mirror at L and skips a type with `null`. It reads the live text before L + 1, with the tid of its delta. A rid with no live text gets nothing: the vectors of its earlier deltas stay for the reads before the unindex, and pack removes them with their deltas.
3. It cuts the text. When the rows of the delta and the model have the offsets of that cut and the encoding of the policy, it skips the text. Else it embeds the passages and puts them (section 4).
4. A put that fails with `NoDelta` is a miss: a pack removed the delta meanwhile, so a later delta of the rid holds its live text, and a later step reads it.
5. Then it acknowledges L. The acknowledgement is a write with a sync, so the puts before it are durable before the position moves. A crash before it loses no vector of an acknowledged step: the next start does the step again, and skips the texts whose vectors it finds.

The follower embeds the live text at L, never each delta of a key before L: a text that a later delta replaced before L gets no vector. A query at a tid where that text was live counts it as pending.

**A pass** embeds every live text of the policy at one tid L0, with the skip of step 3. It reads the keys from the deltas of each index, in key order. The follower runs a pass, with no consumer row of its own:

- at the first start of a catalog and model, and after a restore (a dump holds no consumer);
- after the sweep dropped its consumer (`outbox-max-age`): the follower unsubscribes the dropped consumer first;
- after a change of the policy that changes the cut, the indexes or the encoding (section 7).

When the pass ends, the follower subscribes its consumer at L0 (`feed_subscribe` with `from`), then steps from L0. So a crash during a pass leaves no consumer, and the next start runs the pass again, which skips the texts that it put. A pack during the pass with a watermark above L0 makes the subscribe fail with `FeedPacked`: the follower runs the pass again at a new L0.

**Pack and the follower.** The follower needs no cap of pack. A pack at T keeps the newest delta of each key at or before T. So a delta that a pack removes has a later delta of its key at or before T. When the pack removes the live text at L of a key during a step, the step reads no text for the key or gets a miss (point 4), and a later step reads the later delta. A put checks its delta in its own write, and redb has one writer, so a put never leaves a vector of a delta that a pack removed. The consumer row keeps the transaction rows after its position through a pack (ADR 0064, section 5); the follower reads no transaction row.

A vector index outside the store (the graph of `builtin`, a Qdrant collection, ZOE-392) follows the vectors. ZOE-392 decides whether it holds a cap of pack, as the text index does.

### 7. A change of the policy or of the model

- **A new model.** The policy lists it after the model that answers the queries. The follower runs a pass for it, then steps. The first model answers the queries meanwhile, with its own vectors. When the new model has no pending text, the operator puts it first: from that commit, the queries use it. Then the operator removes the old model from the list. The follower then removes its vectors with `Store::vector_drop(model, limit)`, at most `limit` rows in each backend write, and unsubscribes its consumer.
- **A change of the cut, of the indexes or of the encoding.** The model stays, so its rows stay valid until a put replaces them. The follower runs a pass for each model: the texts whose rows have the new offsets are skipped, the others are embedded again. Each put replaces the rows of one text whole, so a query reads the old passages or the new ones of each text.
- **A removed index or type.** Its vectors stay until a pack removes their deltas, or until `vector_drop` of the model. A query reads only the indexes and the types of the policy.

### 8. Pack, the retention window and undo

- Pack removes the vectors of each delta that it removes, in the backend write that removes the delta: the range of the key of the delta (`WriteTxn::remove_text`). With and without garbage collection, in a step and in a full pack. The rows of `vectors` do not count toward `pack-step`: a step bounds its deltas, and each delta brings at most its passages for each model. A dry run counts them (`PackReport::vectors` and `vector_bytes`). Pack never decodes a vector.
- **The retention window** (ADR 0066). The vectors of a delta that a pack moves into the window go for good, as the derivations of a removed record do (ADR 0066, section 1): the window holds no row of `vectors`, and its keys keep the bytes of format 5. A revert gives the delta back without vectors. A query before the tid of that pack counts its text as pending. A pack keeps the newest delta of each key, so no live text at the last tid loses its vectors through a pack, and the follower needs no pass after a revert.
- **Undo.** An undo of a transaction with a text delta stages the live text before it as a new delta (ADR 0060, section 5). It moves no vector: the follower embeds the new delta in its next step.

### 9. The rules of the key space in the tools

| Tool | Vectors (`vectors`) |
| --- | --- |
| pack | removes the vectors of each delta that it removes, in the same write; a dry run counts them; none go into a retention window (section 8) |
| undo | moves no vector; the follower embeds the delta of the undo |
| a dump (`zoe backup`) | the vectors of the deltas of each transaction of the dump, as the store holds them when the backup reads that transaction (section 10) |
| `zoe restore` | puts the vectors of each restored transaction after its commit; a restore into an encrypted store leaves them out and counts them in its report |
| `zoe verify --backup` | each vector of the dumps is in the store byte for byte, unless the store holds other rows of its delta and model (the follower embedded the text again) or a pack removed its delta; a vector of the store that the dumps lack is no difference |
| `zoe convert` | `--to-data-fs` leaves them out, and its report counts them; `--from-data-fs` makes none |
| `zoe verify` | reads every row: the frame; the key; the payload; the delta, which exists and is a text delta with a text; the offsets in that text; the numbers 0 to n − 1, with one encoding and one dimension, for each delta and model; one dimension for each model in the store. A finding names the catalog, the index, the rid, the tid, the model and the number, never the text or a component. `--format json` gets the key `vectors`: for each catalog and model, the texts, the passages, the bytes, the dimension and the encoding |
| `zoe scrub` | walks every frame of `vectors` with the tag 6, and the link of each row to its delta in `text_deltas`; a fault names the row as `zoe verify` does |
| the bit-flip harness | a row of `vectors`: a read gives `CorruptVector`, never a vector of another key and never an absent vector |
| a fork (ADR 0063) | a read of the vectors of a delta at or before F reads the overlay, then the base when the overlay has no row of the delta and the model. A put goes to the overlay, also for a delta of the base. `vector_drop` and the pack of an overlay act on the overlay only. `zoe migrate` moves a fork after its base (see "What format 6 declares") |
| an encrypted store (ADR 0065) | none: a put fails with `Unsupported`, the follower does not start, and an open of an encrypted store that holds `vectors` fails with `Format` (Q8) |
| a test storage (a `DemoStorage` over a ZOE storage) | none of its own: a query goes to the base, as a text query does (ADR 0060, section 9), and the texts that the `DemoStorage` holds have no vector; ZOE-402 counts them as pending |
| `zoe migrate` | moves a store of format 5, 4 or 3 to format 6 (see "What format 6 declares") |

### 10. The dumps (an amendment of ADR 0030)

A dump gets the version `0x05`. After the text deltas of a transaction (the entries `X`, `Y` and `C`) come the vectors of its text deltas, in the key order of `vectors`:

| Entry | Tag | Fields after the tag |
| --- | --- | --- |
| vector | `V` (`0x56`) | the oid of the catalog, 8 bytes; the index id, as a byte string of UTF-8; the rid, 4 bytes, a signed 32-bit big-endian int; the model id, as a byte string of UTF-8; the number of the passage, 4 bytes; the payload of the row, as a byte string, byte for byte as `vectors` stores it |

- The tid of a vector is the tid of its transaction, and an entry `X` of the same transaction holds its delta. The rows of one delta and one model have the numbers 0 to n − 1.
- A dump holds the vectors that the store holds when the backup reads the transaction. A vector that the follower puts after the dump of its transaction is in no dump. After a restore, the follower has no consumer, so its pass embeds each live text without vectors (section 6). So a restore loses no vector of a live text; a text that no read at the last tid sees can stay without vectors.
- `zoe restore` puts the vectors of a delta and a model with one `vector_put` after the commit of the restore transaction of the delta. The next restore transaction, or the sync at the end of the restore, makes them durable.
- A build that writes the version `0x05` refuses a dump of version `0x02`, `0x03` or `0x04`, with a message that asks for a new full dump in a new directory. An encrypted store has no vector, so its sealed dumps hold no entry `V`; the sealed form does not change.

### 11. Metrics and logs

- `zoe_vectors_lag_tids{storage, catalog, model}` of the specification: the published transactions after the position of the consumer, as `zoe_outbox_behind` counts them, up to 10,000.
- `zoe_vectors_puts_total{storage, model, outcome}`: `outcome` is `put` or `miss`.
- One WARN line for a refused policy, for each pass (its start, its end and its texts), and for a dropped consumer.
- A log line holds no text and no component.

### 12. The cards

- ZOE-394: "What format 6 declares": the format name, the declaration and its refusal, the step of `zoe migrate`, the move of the fixtures.
- ZOE-397: sections 3 to 5, 8 and 9 in the core (the put, the reads, `vector_drop`, pack and its dry run, `zoe verify`, `zoe scrub`, the bit-flip harness, a fork, the refusal of an encrypted store); it removes the refusal of ZOE-394.
- ZOE-398: section 10, `zoe convert` and `zoe verify --backup`.
- ZOE-399: sections 1, 2, 6, 7 and 11: the cut, the policy, the follower and its metrics.
- ZOE-404: `zoe catalog rebuild-vectors` reads the passages and the vectors of section 5.

## Consequences

- The vectors are versioned by the text deltas, with no new history: a vector of a delta is valid as long as its delta lives, and a query at a tid reads only the vectors of the live texts at that tid.
- An edit that does not change a text writes no vector. An edit that changes a text makes one put of all its passages for each model.
- The store keeps the vectors for every backend, so `zoe catalog rebuild-vectors` and a change of backend read them with no Plone and no model.
- The size of the store grows by the vectors of the live and the kept texts. On B5, with 768 components: about 2,120 bytes of pages of redb for each passage in float16, 4,240 in float32; 6.3 MB or 12.6 MB on `small` (67.4 MB of `zoe.redb`), and about 2.3 GB or 4.7 GB on `xlarge` (finding, section 2).
- A dump grows by the vectors of its transactions.
- The format takes one table and a new name. A store moves with one write of `zoe migrate`.

## Alternatives

- **The vectors as derivations, keyed by the oid and the tid of a record** (Q1 (a), ADR 0064, section 13). A text delta has no oid: the follower would find the oid of a rid through the path of the catalog and a traversal of the containers at the tid. A save that does not change the text, such as a workflow transition, writes a new record and needs a copy of the vectors under it (a carry), or a new embedding. A rebuild of the catalog writes deltas for objects whose record has another tid, so a put under the tid of the delta fails with `NoRecord`. Not taken (Q1).
- **The text of each passage in its row.** It doubles the text in the store, and the delta holds it. Not taken: a passage is two offsets.
- **One row for each delta and model, with every passage in it.** Fewer keys and fewer pages for the passages of one text, but a read of one passage reads all of them, and the plan says one row for each passage. Not taken.
- **The order of the specification, `(catalog, rid, chunk, tid)`.** Not taken (section 3).
- **zstd on the payload.** The components of an embedding are near random floats. Not taken: the codec is 0.
- **An int8 encoding with a scale** (code 3 in the prototype): 1,414 bytes of pages for each passage at 1,024 components, against 4,242 in float16. It changes the scores more than float16, and the plan measures quality with the model of the runs (ZOE-391, ZOE-392). Not declared: it would take another format name.
- **The vectors in the retention window**, with the tag 6 as the first byte of a key of `pack_window`. A revert would give the vectors back too. It changes the keys of `pack_window` of format 5 and makes the window hold the largest rows of the store, for a value that the follower computes again. Not taken (section 8).
- **The follower embeds every delta**, not only the live text at L. A query at an old tid would find vectors for more texts, at the cost of a model call for each text that no current query reads. Not taken.
- **A row of its own for the position of the follower.** The consumer of the feed has a position that survives a crash, and the plan names it. Not taken.
- **A mark of an unfinished pass** in the namespace `zoe.vectors`. The order of the pass and of the subscribe tells it: no consumer row means a pass to run. Not taken.

## What format 6 declares

This section has the form of ADR 0067. It declares the format name, the step of `zoe migrate` from format 5, and the key space `vectors`. A row, a table, a key space, a tag, an op, a flag or a stored form that ADR 0067 or this section does not list is not `ZOE format 6`: a build that needs one stops and asks on its card (ADR 0067, section 4).

### The format name

The row `format` of `meta` holds the 12 bytes of the ASCII text `ZOE format 6`, with no terminator. The name covers the tables, the `meta` rows, the frames and the ops of the log of format 5 (ADR 0067), and the declarations of this section.

A store of format 6 that holds no vector holds the tables and the rows of a store of format 5, with the new name. A new store and a store that `zoe migrate` moves hold no table `vectors`: the first put creates it.

An open of a store of `ZOE format 5`, `ZOE format 4` or `ZOE format 3` fails with `Format`, and the message names `zoe migrate`. Every other name fails the open with `Format`. The refused open writes no row, so the store keeps its format name.

### The step of `zoe migrate` from format 5

`zoe migrate STORE` runs on a store folder that no process holds. It reads the row `format` before any other row.

- **A store of format 5**, encrypted or not. The tool opens the store with the rules of format 5, with the check of its declarations, and folds its whole log under those rules. Then it writes the row `format` with `ZOE format 6`, in one backend write with a sync. It creates no table and writes no other row. It takes no key: `meta` rows are not frames. A crash before that write leaves a store of format 5. A crash after it leaves a store of format 6.
- **A store of format 4** moves to format 6 as it moves to format 5 (ADR 0067, section 2), with the name `ZOE format 6`: one backend write with a sync.
- **A store of format 3** moves to format 6 in one backend write with a sync, which writes the row `format` and creates the tables `text_deltas` and `text_txn`, as ADR 0067, section 2, says for format 5.
- **A fork** moves after its base. The tool reads the format of the base with the read-only database of redb, and fails with `Fork`, whose text names the base, when the base is not of format 6. Else it moves the overlay as a store of format 5. It never writes the base (ADR 0063, section 10).
- **A store of format 6** is current. The tool reports it and exits with 0, and writes nothing.
- **Any other format name** fails with `Format` before any write, and the tool exits with 1.

The log of format 6 has the ops of format 5: a vector is never in the log. `prepare` of the B5 fixtures and of `catalog-1m` runs `zoe migrate`, so no fixture is built again.

### A build without the mechanism

ZOE-394 writes the declaration into `format/` and puts it behind a refusal; ZOE-397 removes the refusal. Before ZOE-397, every open (writer, read-only, repairing, tables only) of a store that holds the table `vectors`, also when it holds no row, fails with `Format`, and the message names the vectors. The refused open creates nothing and writes no row. `zoe migrate` reads the row `format` first and reports a store of format 6 as current.

**The order of the refusals.** The open checks the declarations in the order of ADR 0067, section 3, with `vectors` first among the tables, in the order of their tags: the row `encryption`; the fork rows and the ephemeral marker; then `vectors` (6), `outbox` (10), `outbox_consumers` (11), `derivations` (12), `pack_window` (13), `pack_marks` (14), `pack_kept` (15).

**An encrypted store.** A build with the mechanism also refuses, at every open, an encrypted store that holds the table `vectors`, with `Format`, and the message names the vectors and encryption at rest. An encrypted store never creates the table (Q8).

### The declaration

Keys are big-endian, so their byte order is the order of their numbers. Payload numbers and frame headers are little-endian (ADR 0020). The frame has the header of every frame: version 1, the codec, the flag, the branch id of the store (0, or the branch of a fork, ADR 0063), the previous serial, and its checksum over its tag, its key, its header and its payload.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without the mechanism |
| --- | --- | --- | --- | --- | --- |
| `meta` `format` | the UTF-8 text `format` | the 12 bytes of the ASCII text `ZOE format 6`, no terminator | not a frame | at the creation of a store, and in `zoe migrate` | writes it at the creation of a store and in `zoe migrate` |
| table `vectors`: the vector of one passage of one text delta for one model | the key of the text delta in `text_deltas`, byte for byte: the oid of the catalog, `u64`; the length of the index id, 1 byte, 1 to 255; the index id, UTF-8; the rid, 4 bytes, the `i32` big-endian with its sign bit flipped; the tid of the delta, `u64`. Then the length of the model id, 1 byte, 1 to 255; the model id, UTF-8; the number of the passage, `u32`, from 0 | a frame, codec 0, previous serial 0. Payload, 11 + d × w bytes: the encoding, 1 byte: 1 float32 (w = 4) or 2 float16 (w = 2); the dimension d, `u16`, 1 to 65,535; the start, `u32`, and the end, `u32`, byte offsets into the UTF-8 text of the delta, start before end, end at most the length of the text, both on characters; then the d components, each an IEEE 754 binary32 or binary16, little-endian. The rows of one delta and one model have the numbers 0 to n − 1, one encoding, one dimension, and starts that increase with the number. The delta of a row is a text delta with a text: never an unindex, never a clear delta | tag 6; flag 0, also in an encrypted store, which holds no row of `vectors` | at the first put, in its backend write; never in an encrypted store | every open (writer, read-only, repairing, tables only) refuses the store with `Format`, and the message names the vectors; `zoe migrate` reads the row `format` first and reports a store of format 6 as current |

The tags of format 6 are those of format 5 (ADR 0067, section 5), with the tag 6 given:

| Tag | Key space | Record |
| --- | --- | --- |
| 6 | `vectors` | ADR 0071 |

A frame kind after them takes the tag 16, with another format name. The log has no new op: the ops of format 6 are the ops 1 to 12 of format 5.

The rules of the mechanism are not part of the format: the cut, the policy in `zoe.vectors`, the consumer of the follower in `outbox_consumers`, the removal of the vectors with their deltas by pack, and the version 5 of a dump. They need no row of their own.
