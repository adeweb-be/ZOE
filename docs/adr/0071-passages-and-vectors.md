# 0071. Passages and vectors: the passages of a text delta, their vectors in the key space `vectors`, the follower of the vectors, and ZOE format 6

Status: accepted. The human took the recommendation of each open point on #850. Card ZOE-390, a spike (finding: `docs/spikes/passages-and-vectors.md`; prototype: branch `spike/ZOE-390` at `b0d09190`). This record gives the data model of the passages and of their vectors (F21, "Retrieval, `zoe-vectors`", items 1, 2 and 5, and the row `builtin` of its table of backends), the follower that puts the vectors, and the section of `ZOE format 6`. It records the decisions Q1 (b), Q2 (a), Q6 (a) and Q8 (a) of the plan of phase 8 (#850). It changes the data model (the key space `vectors`, tag 6, and a format name) and pack, two red zones. It amends:

- ADR 0030: the version 5 of a dump (section 10);
- ADR 0063: the reads of a fork, its scrub and its verify, and the move of a fork by `zoe migrate` (section 9, "What format 6 declares");
- ADR 0064, sections 6 to 8 and 13: an embedding is a vector, not a value of `derivations` (section 3);
- ADR 0065, section 10: an encrypted store has no vector either (section 9);
- ADR 0066, sections 1 and 8: the vectors do not go into a retention window, and their rows count toward `pack-step` (section 8);
- ADR 0067, section 3: the order of the refusals only ("What format 6 declares").

It adds a public Python API: the settings of the durable namespace `zoe.vectors`. It changes no wire message: the calls that read vectors are ZOE-392 and ZOE-402. The section "Open points" lists what the human decided at the acceptance.

## Context

F21 asks for "versioned passages", a "rebuild without Plone" and "as-of correctness under write load". "Retrieval" item 1 cuts "the `(rid, index, text)` delta that feeds tantivy" into passages with offsets, "stored in the core and versioned by tid". The row `builtin` keeps the vectors "in a `vectors` key space keyed `(catalog, rid, chunk, tid)`" and "in the backup". ADR 0064, section 13, makes an embedding a derivation of the kind `zoe.vectors.<model>`, keyed by the oid and the tid of a record, and leaves the tag 6 to "the index". So the specification disagrees with itself (plan of phase 8, point 1).

The human decided:

- Q1 (b): the vectors live in the key space `vectors` (tag 6), one row for each passage of a text delta, in a new format name `ZOE format 6`. The store keeps them for every backend. An embedding stays a derivation in the sense of F34: computed outside the transaction, and computed again after a loss. ADR 0064, section 13, is amended.
- Q2 (a): a dump holds the vectors, in a new version of a dump.
- Q6 (a): the follower runs in the process that holds the lock of the store, in both modes.
- Q8 (a): an encrypted store has no vector index and takes no vector.

What exists:

- The text deltas (ADR 0060): the row of `text_deltas` (tag 9) for one text of one index of one catalog at one tid, keyed by the oid of the catalog, the length of the index id, the index id, the rid with its sign bit flipped and the tid; the index `text_txn` by tid; `Store::text_before` and `Store::text_changed`; the rules of pack (the newest delta of a key at or before T stays, and the others go) and the cap of pack of a text index. A text delta has no oid. The vote drops a delta whose text is the live text.
- The derivations (ADR 0064): a put outside the transaction, one backend write with no sync, that checks its record in the same write, with the backlog of the log; a sync of a later write makes it durable.
- The named consumers of the feed (ADR 0064, section 5): a row of `outbox_consumers` with the empty topic, a position that the consumer moves with an acknowledgement, the drop of a consumer that falls behind by more than `outbox-max-age`, and the calls `GET /admin/consumers` and `POST /admin/unsubscribe`.
- The text index follows the commits in a thread of the process that holds the lock of the store, in both modes (ADR 0060, section 10). The mirror (ADR 0059) answers a query at a tid in the same process.
- `ZOE format 5` (ADR 0067) is final: a table that it does not list is another format name. ADR 0020 reserved the tag 6 for `vectors`.

## Decision

### 1. A passage

A passage is a piece of the text of one text delta that one vector covers. It is two byte offsets into the UTF-8 text of its delta, the start and the end. The store keeps no copy of the text of a passage: the text is the slice of the text of the delta. So retrieval gives text and not pointers, and a rebuild needs no Plone.

The cut, `zoe_vectors::chunk::passages`, version 1:

- A passage holds at most `size` characters (Unicode scalar values) of the text. Default: 1,000.
- A passage ends after the last end of a sentence (`.`, `!`, `?`, a line feed, and the full stops `。`, `！` and `？`, each before a space or the end of the text) in the second half of its window. Else it ends at the last space in that half. Else it ends at the window.
- The next passage starts `overlap` characters before the end of the passage before it, then moves forward to the start of the next word. Default overlap: 200. An overlap above half the size counts as half the size.
- A passage starts and ends at no space. A text of spaces only, and an empty text, give no passage.
- The cut reads no language: the delta has one, and the cut does not use it.

The same text, the same settings and the same version give the same passages. So the follower, a rebuild and a check of the store cut alike. A build that changes the cut takes the next version. The version is part of the fingerprint of a policy (section 2), so a new version is a change of the cut, and the follower runs a pass (section 6).

A known limit of version 1: in a text of a CJK script, a full stop has no space after it, so the cut ends such a passage at the window, and a text with few spaces is cut every `size` characters. 1,000 characters of a CJK script can also pass the input of a model of 512 tokens. A site of such texts sets a smaller `size`; a later version of the cut can end a passage at a full stop with no space after it.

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
| `encoding` | `f32`, `f16` or `i8`: the encoding of the components (section 3) | `f16` |
| `types` | for each `portal_type`, `null` (no passage) or an object with `size` and `overlap` | none |

A key that the table does not list, a value out of its range, and a value that is not JSON make the policy **invalid**. The follower then logs one WARN line and does nothing for the catalog: no put, no acknowledgement, no drop (sections 6 and 7). A catalog with no key in `zoe.vectors` has no policy: the follower removes its vectors (section 7). The follower reads the namespace at the start of each step and of each chunk of a pass.

**The fingerprint** of a policy is the xxh3-64 hash, seed 0, of the compact JSON text, with sorted keys, of the version of the cut and of `indexes` (sorted), `size`, `overlap`, `encoding` and `types` of the policy, with the defaults filled in. The models are not in it. Two policies that differ only in their models have the same fingerprint, so a commit that writes the policy again, or adds a model, changes nothing for the other models.

The `portal_type` of a rid comes from the mirror of the catalog (ADR 0059), at the tid at which the follower reads the text (section 6): the value of the index `portal_type`. A rid without a value takes the cut of the catalog. A policy with `types` needs the mirror of the catalog: without a mirror, the policy is invalid. A policy without `types` needs no mirror.

### 3. Where a vector lives: the key space `vectors`

A vector is the embedding of one passage by one model. It lives in the key space `vectors` (tag 6), one row for each passage of each text delta and each model:

- **The key** is the key of the text delta, byte for byte, then the length of the model id (1 byte), the model id, and the number of the passage (`u32` big-endian, from 0). So the rows of one delta are one range of keys, and the rows of one delta and one model are one range inside it.
- **The payload** gives the encoding (1 byte: 1 float32, 2 float16, 3 int8 with a scale), the dimension (`u16`), the start and the end of the passage (`u32` each), then the components. "What format 6 declares" gives it byte for byte.
- **The frame** has the codec 0, the previous serial 0 and the flag 0, and the branch id of the store. zstd does not make floats smaller, so a vector is never compressed.

The order of the key serves the reads and the writes:

- A read as of a tid reads only under the key of the live delta (section 5). So a read never gives a vector of a text that is not live at that tid: the key of a vector names its text.
- A pack removes the vectors of a delta with the range of its key, in the write that removes the delta (section 8).
- A put replaces the range of its delta and its model in one write (section 4).
- A scan of `vectors` over the key range of one index gives its rows in the order of the deltas of the index, so a read of a whole index as of a tid merges the two scans (section 5).

The rows of one model are not one range: the model comes after the key of the delta. So a removal of the vectors of one model is a scan of the range of its catalog, filtered by the model (section 7).

The key of the specification, `(catalog, rid, chunk, tid)`, puts the number of the passage before the tid. Then the rows of one delta are not one range, and each of the first three uses above needs a scan of every tid of the rid. This record puts the tid of the delta before the model and the number.

**The amendment of ADR 0064, sections 6 to 8 and 13.** An embedding is not a value of `derivations`. It is a vector in `vectors`, keyed by its text delta and its model. It stays a derivation in the sense of F34: the follower computes it outside the transaction, and computes it again after a loss. The rest of ADR 0064 does not change: `derivations` keeps the scales of plone.scale and the kinds of later cards, and the kind `zoe.vectors.<model>` is not used.

### 4. The write

`Store::vector_put(catalog, index, rid, tid, model, passages, encoding)` puts the vectors of one text delta for one model. `passages` gives the start, the end and the vector of each passage, in order.

- The put is one backend write of its own, with no sync, outside the commit sequencer, as `derivation_put` (ADR 0064, section 7). It writes no record and no transaction row, takes no per-OID lock, raises no conflict and sends no invalidation.
- In the same write it reads the delta from `text_deltas`, else from the unfolded table of the log. It takes the read lock of the unfolded table inside the write of redb, as the put of a derivation does. The errors:
  - no delta under the key: `NoDelta`;
  - a frame that fails its checksum or does not decode: `CorruptText`, with the catalog, the index, the rid and the tid, as a read of the delta gives;
  - an unindex: `InvalidVector`, whose message says that the delta is an unindex. A clear delta has another key, so a put never names one.
- It checks each passage against the text of the delta: the start is before the end, the end is at most the length of the text, both fall on characters, and each start is after the start of the passage before it. It checks one dimension for every passage of the put, from 1 to 65,535, an encoding that format 6 declares, a finite value for each component in that encoding (no NaN and no infinity; float16 holds at most 65,504), and the model id, 1 to 255 bytes of UTF-8. Else it fails with `InvalidVector` and writes nothing. So every row holds values that a restore and `zoe verify --backup` read back byte for byte.
- It removes every row of the delta and the model, then writes the new rows with the numbers 0 to n − 1. So a put replaces the vectors of a text whole. A put with no passage removes the rows and writes none: the follower uses it for a text of a type with `null`, or whose cut gives no passage.
- A read-only store refuses it with `ReadOnly`, and an encrypted store with `Unsupported`, before any read. A fork writes it into the overlay; its check of the delta reads through to the base at or before F.
- A put marks the store, as a put of a derivation does (`derivation::Pending`): the next sweep step, or any other synced write, makes it durable. A crash before that loses the whole put, never a part of it. A lost put is a text without vectors: the follower puts it again (section 6).
- The quota (`Options::quota`): open point 6. The recommendation: a put checks it as the vote does, before any read, and fails with `QuotaExceeded`; the follower then acknowledges nothing, and the texts stay pending.

The follower puts the passages of one text in one put. On B5 `medium`, with 768 components in float32, a put of one text (5 passages at the median of a Document) took 25 to 33 µs at its median in the process (finding, section 4). With the log, the default, the commits beside the puts showed no difference beyond the noise. With the log off, a put and a commit batch wait for each other at the writer of redb, and the follower slowed the commits of that harness (finding, section 4).

### 5. The read as of a tid

- `Store::vectors(catalog, index, rid, tid, model)` reads the rows of one delta and one model in one snapshot, in the order of their numbers. A frame that fails its checksum, a payload that does not decode, a component that is not finite, and a key out of its range raise `CorruptVector` with the catalog, the index, the rid, the tid, the model and the number, never an absent vector.
- A query at the tid T reads, for each rid, the live text before T (`Store::text_before`, with the tid of its delta), then the vectors of that delta. A rid whose live text has no vectors of the model has none at T. A rid with no live text has none.
- `Store::vectors_as_of(catalog, index, model, before, each)` reads a whole index as of a tid: it scans the deltas of the index in key order and keeps the live delta of each rid before `before`, with the clear deltas, then scans `vectors` over the key range of the index and gives the rows of each live delta and the model. It reads in chunks; a chunk ends only at the end of the rows of a delta, and it reads the deltas and the vectors of its rids in one snapshot. So the rows of one text always come from one snapshot, and a reader sees the old passages of a text or the new ones, never a mix. A builtin index and a rebuild read it.
- The reads never look past the last published tid, as `text_before` does.

So the two invariants of the vectors hold by the key: a vector is read only under its own key, and a read as of a tid never gives a vector of a text that is not live at that tid.

**Pending.** A text is pending at T for a model when it is live at T in an index of the policy, its `portal_type` has no `null`, its cut gives at least one passage, and its delta has no row of the model. The count is computed at the read, from the policy, the mirror and the rows; no row marks a pending text. A text of a type with `null` and a text whose cut gives no passage are not pending, and have no vector. A text that the provider refuses (section 6) stays pending. ZOE-392 gives the reply of a query its count of pending texts.

### 6. The follower of the vectors

The follower embeds the live texts of the indexes of each policy and puts their vectors. It runs in the process that holds the lock of the store, in both modes (Q6): in `zoe serve`, a thread of each store that the hub wakes at each published tid; in the process, a thread of `zoe.Storage`, as the text index does. One follower serves every catalog of the store. It calls the provider of each model (ZOE-395) outside any lock of the core.

**The position.** The follower keeps one position for each catalog, model and fingerprint: a named consumer of the feed (ADR 0064, section 5), named `zoe.vectors/`, then the oid of the catalog in 16 hexadecimal digits, `/`, the model id, `/`, and the fingerprint of the policy in 16 hexadecimal digits: at most 246 bytes. It is a row of `outbox_consumers` of format 5, so the follower adds no row to the format. `GET /admin/consumers` shows each of them with its position.

**A step** goes from the position P to L, the last published tid:

1. It reads the keys of the deltas from P to L (`Store::text_changed`), keeps those of the catalog and of the indexes of the policy, and keeps one key for each index and rid.
2. For each, it reads the `portal_type` of the rid in the mirror at L. It reads the live text before L + 1, with the tid of its delta. A rid with no live text gets nothing: the vectors of its earlier deltas stay for the reads before the unindex, and pack removes them with their deltas.
3. It cuts the text with the policy, or takes no passage for a type with `null`. When the rows of the delta and the model have the offsets of that cut and the encoding of the policy, it skips the text. Else it embeds the passages and puts them, or makes a put with no passage (section 4).
4. A put that fails with `NoDelta` is a miss: a pack removed the delta meanwhile, so a later delta of the rid holds its live text, and a later step reads it.
5. Then it acknowledges L. The acknowledgement is a write with a sync, so the puts before it are durable before the position moves. A crash before it loses no vector of an acknowledged step: the next start does the step again, and skips the texts whose vectors it finds.

The follower embeds the live text at L, never each delta of a key before L: a text that a later delta replaced before L gets no vector. A query at a tid where that text was live counts it as pending.

**The provider.** A refusal of one text (the provider says that the input is not valid) logs one WARN line with the catalog, the index, the rid and the tid, counts in `zoe_vectors_puts_total` with the outcome `refused`, and the step goes on: the text stays pending, and a later delta of the rid or a pass tries again. Any other error of the provider (no answer, a time-out, a provider that the process does not have) ends the step with no acknowledgement; the next wake tries again.

**No acknowledgement.** For a catalog whose policy is invalid, a model whose provider fails, and a put that fails with `QuotaExceeded` (open point 6), the follower acknowledges nothing. Its texts stay pending, `zoe_vectors_lag_tids` grows, and pack keeps the transaction rows after its position (ADR 0064, section 5). After `outbox-max-age`, the sweep drops the consumer. When the policy, the provider or the space comes back, the follower steps from the position of its consumer, or runs a pass when the sweep dropped the consumer or the fingerprint changed. An acknowledgement of a tid whose texts the follower did not put would lose them with no trace, so the follower never does it.

**A pass** embeds every live text of the policy at one tid L0, with the skip of step 3. It reads the keys from the deltas of each index, in key order. The follower runs a pass for a catalog, a model and a fingerprint that have no consumer row, or whose row the sweep dropped (it unsubscribes that row first):

- at the first start of a catalog and model, after a restore (a dump holds no consumer), and in a fork (its overlay starts with no consumer, ADR 0064, section 11);
- after a commit that changes the fingerprint: a new cut, a new version of the cut, new indexes, a new encoding, a new type with `null` or its own cut;
- after `POST /admin/unsubscribe` of one of its consumers.

A pass reads the policy at each chunk, and stops when the policy no longer lists its model or has another fingerprint. When the pass ends, the follower runs the drop of the catalog (section 7), subscribes its consumer at L0 (`feed_subscribe` with `from`), unsubscribes the consumers of the other fingerprints of the catalog and the model, then steps from L0. So a crash before the subscribe leaves no consumer for the new fingerprint, and the next start runs the pass again, which skips the texts that it put, and the drop again. A crash after the subscribe leaves consumers of old fingerprints beside the new one: the next start unsubscribes them. A pack during the pass with a watermark above L0 makes the subscribe fail with `FeedPacked`: the follower runs the pass again at a new L0. While a pass runs, its consumer has no row, so `zoe_vectors_lag_tids` shows its cap, 10,000 (section 11).

**Why a fingerprint in the name.** A position P is valid only for the cut, the indexes and the encoding with which the follower put the texts up to P. With the fingerprint in the name, each start finds the consumer of the current policy, or none, and none means a pass. So nothing that the follower acknowledged under an old policy counts for a new one, whatever crash comes between. The other way is an unsubscribe, a synced write, at a commit C that writes `zoe.vectors`, before the follower acknowledges a tid at or after C. A crash between that commit and the unsubscribe then leaves a consumer at P < C, and the next start cannot tell whether the policy that put the texts up to P is the current one: the namespace keeps only its last value. Not taken.

**Pack and the follower.** The follower needs no cap of pack. A pack at T keeps the newest delta of each key at or before T, so a delta that the pack removes is not live at T: its key has a later delta at or before T. A pack at a tid after L can remove the live text at L of a key during a step, because the key has a later delta: the step then reads no text for the key or gets a miss (point 4), and a later step reads the later delta. A put checks its delta in its own write, and redb has one writer, so a put never leaves a vector of a delta that a pack removed. The consumer row keeps the transaction rows after its position through a pack (ADR 0064, section 5); the follower reads no transaction row.

A vector index outside the store (the graph of `builtin`, a Qdrant collection, ZOE-392) follows the vectors. ZOE-392 decides whether it holds a cap of pack, as the text index does.

**A test layer.** Each fork of a test layer starts with a pass. The pass reads every live text of the view of the fork and finds the vectors of the base through the fork, so it embeds only the texts that the fork changed. A test layer with no provider runs no follower.

**The costs.** An edit of a title moves the cut of the whole text, so the follower embeds every passage of the text again. `clearFindAndRebuild` clears each text index, so each text gets a new delta, and the follower embeds every text again. An undo of an edit writes a new delta, and the follower embeds it. A copy of the vector of a passage whose text and model did not change, from the previous delta of the key, is a put of the same bytes: ZOE-399 can make it, with no change of the format.

### 7. A change of the policy or of the model

- **A new model.** The policy lists it after the model that answers the queries. The follower runs a pass for it, then steps. The first model answers the queries meanwhile, with its own vectors. When the consumer of the new model has its row (its pass ended) and its lag is small, the operator puts it first: from that commit, the queries use it. Then the operator removes the old model from the list. While both models live, the table and the calls of the provider are double. The switch waits for the row of the consumer, not for zero pending texts: a text that the provider refuses stays pending.
- **A change of the cut, of the indexes or of the encoding.** The fingerprint changes. The model stays, so its rows stay valid until a put replaces them. The follower runs a pass for each model with the new fingerprint: the texts whose rows have the new offsets and encoding are skipped, the others are embedded again, and a text of a type with `null` gets a put with no passage. Each put replaces the rows of one text whole, so a query reads the old passages or the new ones of each text.
- **The removal of vectors.** `Store::vector_drop(catalog, models, indexes, after, limit)` scans the range of the catalog in `vectors` after the key `after`, and removes at most `limit` rows whose model is not in `models` or whose index is not in `indexes`, in one backend write. Empty lists remove every row of the catalog. It returns the rows that it removed and the key of the last row that it read, the `after` of the next call. So each write starts where the one before it stopped, never at the start of the range. A drop reads every row of the catalog: the rows of one model are not one range (section 3). The **drop of a catalog** is the calls of `vector_drop` from the start to the end of its range, with the models and the indexes of its policy. The follower runs it:
  - after each pass, before its subscribe (section 6). It removes the rows of the models and of the indexes that the policy does not list, also those that a restore brought back;
  - after a commit that removes a model from a valid policy. Then it unsubscribes the consumers of that model;
  - after a commit that removes the key of a catalog from `zoe.vectors`, with empty lists. Then it unsubscribes the consumers of the catalog;
  - at its start, with empty lists, for each catalog that holds rows of `vectors` and has no key in `zoe.vectors`. One seek for each catalog finds them, because the oid of the catalog starts each key.

  A crash during a drop leaves the consumers that the follower unsubscribes after it, or a catalog with rows and no key. So the next start finds a consumer of a model that the valid policy does not list, a consumer of a catalog with no key, a catalog with rows and no key, or a pass to run again, and runs the drop again from the start of the range: the rows that it removed are gone. An invalid policy never makes a drop: the follower keeps every row of its catalog until a valid policy comes or the key goes. A type that gets `null` loses the vectors of its live texts through the puts with no passage of its pass; the vectors of its older deltas go with those deltas at a pack.

### 8. Pack, the retention window and undo

- Pack removes the vectors of each delta that it removes, in the backend write that removes the delta: the range of the key of the delta (`WriteTxn::remove_text`). With and without garbage collection, in a step and in a full pack. A dry run counts them (`PackReport::vectors` and `vector_bytes`). Pack never decodes a vector.
- **The steps** (an amendment of ADR 0066, section 8). The rows of `vectors` count toward `pack-step`, as the records and the deltas do: a step removes at most `pack-step` rows of records, text deltas, vectors, kept revisions or empty transaction rows. A delta goes in one step with its vectors, so a step that would pass the bound with the vectors of the next delta ends before that delta; a step holds at least one delta. So a step stays in the bound of the latency of ADR 0066, section 8.
- **The retention window** (an amendment of ADR 0066, section 1). The vectors of a delta that a pack moves into the window go for good, as the derivations of a removed record do: the window holds no row of `vectors`, and its keys keep the bytes of format 5. A revert gives the delta back without vectors. A query before the tid of that pack counts its text as pending. A pack keeps the newest delta of each key, so no live text at the last tid loses its vectors through a pack, and the follower needs no pass after a revert.
- **Undo.** An undo of a transaction with a text delta stages the live text before it as a new delta (ADR 0060, section 5). It moves no vector: the follower embeds the new delta in its next step.

### 9. The rules of the key space in the tools

| Tool | Vectors (`vectors`) |
| --- | --- |
| pack | removes the vectors of each delta that it removes, in the same write; they count toward `pack-step`; a dry run counts them; none go into a retention window (section 8) |
| undo | moves no vector; the follower embeds the delta of the undo |
| a dump (`zoe backup`) | the vectors of the deltas of each transaction of the dump, as the store holds them when the backup reads that transaction (section 10) |
| `zoe restore` | puts the vectors of each restored transaction after its commit; a restore into an encrypted store leaves them out and counts them in its report |
| `zoe verify --backup` | each vector of the dumps is in the store byte for byte, unless the store holds other rows of its delta and model (the follower embedded the text again) or a pack removed its delta; a vector of the store that the dumps lack is no difference |
| `zoe convert` | `--to-data-fs` leaves them out, and its report counts them; `--from-data-fs` makes none |
| `zoe verify` | reads every row: the frame, with the codec 0 and the previous serial 0; the key; the payload, with finite components; the delta, which exists and is a text delta with a text; the offsets in that text; the numbers 0 to n − 1, with starts that increase, one encoding and one dimension, for each delta and model; one dimension for each model in the store. A finding names the catalog, the index, the rid, the tid, the model and the number, never the text or a component. `--format json` gets the key `vectors`: for each catalog and model, the texts, the passages, the bytes, the dimension and the encoding |
| `zoe scrub` | walks every frame of `vectors` with the tag 6, and the link of each row to its delta in `text_deltas`; a fault names the row as `zoe verify` does |
| the bit-flip harness | a row of `vectors`: a read gives `CorruptVector`, never a vector of another key and never an absent vector |
| a fork (ADR 0063) | a read of the vectors of a delta at or before F reads the overlay, then the base when the overlay has no row of the delta and the model. A put goes to the overlay, also for a delta of the base. `vector_drop` and the pack of an overlay act on the overlay only. `zoe verify` of a fork checks a row of the overlay whose delta tid is at or before F against the delta of the base at or before F, through the fork. `zoe scrub` of a fork checks the frame of such a row and skips its link: the scrub reads the stored bytes of the overlay only, and the scrub of the base checks the base. `zoe migrate` moves a fork after its base ("What format 6 declares") |
| an encrypted store (ADR 0065, section 10) | none: a put fails with `Unsupported`, the follower does not start, and an open of an encrypted store that holds `vectors` fails with `Format` (Q8) |
| a test storage (a `DemoStorage` over a ZOE storage) | none of its own: a query goes to the base, as a text query does (ADR 0060, section 9), and the texts that the `DemoStorage` holds have no vector; ZOE-402 counts them as pending |
| `zoe migrate` | moves a store of format 5, 4 or 3 to format 6 ("What format 6 declares") |

### 10. The dumps (an amendment of ADR 0030)

A dump gets the version `0x05`. After the text deltas of a transaction (the entries `X`, `Y` and `C`) come the vectors of its text deltas, in the key order of `vectors`:

| Entry | Tag | Fields after the tag |
| --- | --- | --- |
| vector | `V` (`0x56`) | the oid of the catalog, 8 bytes; the index id, as a byte string of UTF-8; the rid, 4 bytes, a signed 32-bit big-endian int; the model id, as a byte string of UTF-8; the number of the passage, 4 bytes; the payload of the row, as a byte string, byte for byte as `vectors` stores it |

- The tid of a vector is the tid of its transaction, and an entry `X` of the same transaction holds its delta. The rows of one delta and one model have the numbers 0 to n − 1.
- A dump holds the vectors that the store holds when the backup reads the transaction. It reads the deltas and the vectors of one transaction in one snapshot, so the rows of one text in a dump never mix two puts.
- `zoe restore` puts the payloads of a delta and a model, byte for byte, in one put after the commit of the restore transaction of the delta: the put of section 4 with stored payloads, which checks each payload as a read does ("What format 6 declares"). It does not encode the components again, so a restored row is the row of the dump. The put has no sync: `Store::sync` at the end of the build makes the rows durable before the rename of the work directory, and its error fails the restore (ADR 0030).
- A build that writes the version `0x05` refuses a dump of version `0x02`, `0x03` or `0x04`, with a message that asks for a new full dump in a new directory. An encrypted store has no vector, so its sealed dumps hold no entry `V`; the sealed form does not change.

**What a chain of dumps does not hold** (open point 4). A dump holds the vectors of the transactions that it holds, so:

- a vector that the follower puts after the dump of its transaction is in no dump;
- each pass puts the vectors of old deltas again, after a change of the cut, of the encoding or of a model, and no incremental dump holds them: the chain keeps the vectors of the old cut, or none;
- a restore from such a chain gives the old vectors, or none. The follower of the restored store has no consumer, so it runs a pass, which embeds again every live text whose rows do not match the policy: after a change of the cut, every live text of the model, with the calls of its provider.

So the operator takes a new full dump, in a new directory, after each pass that follows a change of the policy or of a model. After the pass of a restored store, every live text has its vectors; a text that is not live at the last tid can stay without vectors.

### 11. Metrics and logs

- `zoe_vectors_lag_tids{storage, catalog, model}` of the specification: the published transactions after the position of the consumer of the current fingerprint, as `zoe_outbox_behind` counts them, up to 10,000. During a pass that consumer has no row, so the gauge shows 10,000 until the pass ends.
- `zoe_vectors_puts_total{storage, model, outcome}`: `outcome` is `put`, `miss` (section 6, step 4) or `refused` (a text that the provider refused).
- One WARN line for an invalid policy, for each pass (its start, its end and its texts), for a refused text, and for a dropped consumer.
- A log line holds no text and no component.

### 12. The cards

- ZOE-394: "What format 6 declares": the format name, the declaration and its refusal, the step of `zoe migrate`, the move of the fixtures.
- ZOE-397: sections 3 to 5, 8 and 9 in the core (the put, the reads, `vector_drop`, pack, its steps and its dry run, `zoe verify`, `zoe scrub`, the bit-flip harness, a fork, the refusal of an encrypted store); it removes the refusal of ZOE-394.
- ZOE-398: section 10, `zoe convert` and `zoe verify --backup`.
- ZOE-399: sections 1, 2, 6, 7 and 11: the cut, the policy and its fingerprint, the follower, the drops and the metrics.
- ZOE-404: `zoe catalog rebuild-vectors` reads the passages and the vectors of section 5.

## Consequences

- The vectors are versioned by the text deltas, with no new history: a vector of a delta is valid as long as its delta lives, and a query at a tid reads only the vectors of the live texts at that tid.
- An edit that does not change a text writes no vector. An edit that changes a text makes one put of all its passages for each model.
- The store keeps the vectors for every backend, so `zoe catalog rebuild-vectors` and a change of backend read them with no Plone and no model.
- The size of the store grows by the vectors of the live and the kept texts. On B5, with 768 components: about 2,120 bytes of pages of redb for each passage in float16, 4,239 in float32, 1,060 in int8; 6.3 MB or 12.6 MB on `small` (67.4 MB of `zoe.redb`), and about 2.3 GB or 4.7 GB on `xlarge` (finding, section 2).
- A dump grows by the vectors of its transactions, and a full dump is due after each pass that follows a change of the policy.
- The format takes one table and a new name. A store moves with one write of `zoe migrate`.

## Alternatives

- **The vectors as derivations, keyed by the oid and the tid of a record** (Q1 (a), ADR 0064, section 13). A text delta has no oid: the follower would find the oid of a rid through the path of the catalog and a traversal of the containers at the tid. A save that does not change the text, such as a workflow transition, writes a new record and needs a copy of the vectors under it (a carry), or a new embedding. A rebuild of the catalog writes deltas for objects whose record has another tid, so a put under the tid of the delta fails with `NoRecord`. Not taken (Q1).
- **The text of each passage in its row.** It doubles the text in the store, and the delta holds it. Not taken: a passage is two offsets.
- **One row for each delta and model, with every passage in it.** Fewer keys and fewer pages for the passages of one text, but a read of one passage reads all of them, and the plan says one row for each passage. Not taken.
- **The order of the specification, `(catalog, rid, chunk, tid)`.** Not taken (section 3).
- **zstd on the payload.** The components of an embedding are near random floats. Not taken: the codec is 0.
- **The vectors in the retention window**, with the tag 6 as the first byte of a key of `pack_window`. A revert would give the vectors back too. It changes the keys of `pack_window` of format 5 and makes the window hold the largest rows of the store, for a value that the follower computes again. Not taken (open point 3).
- **The follower embeds every delta**, not only the live text at L. A query at an old tid would find vectors for more texts, at the cost of a model call for each text that no current query reads. Not taken.
- **A row of its own for the position of the follower.** The consumer of the feed has a position that survives a crash, and the plan names it. Not taken.
- **An unsubscribe at a change of the policy** in place of the fingerprint in the name. Not taken (section 6).
- **A mark of an unfinished pass or of a pending text** in the namespace `zoe.vectors`. The consumer rows tell the work to do, and the pending texts come from the rows at the read. Not taken.

## Open points

The human took the recommendation of each point at the acceptance. The declaration below follows them.

1. **The encodings that format 6 declares.** (a) float32 only. (b) float32 and float16. (c) float32, float16 and int8 with a scale. Recommended: (c). The cost is not the same both ways: an encoding that format 6 declares costs a decoder and its tests in ZOE-397; an encoding that it leaves out costs another format name, a step of `zoe migrate` and a move of the fixtures when a site wants it. float16 halves the table at every dimension; int8 takes a third of float16 at 1,024 components (1,414 bytes of pages for each passage, against 4,242). The builtin backend and a Qdrant collection read the same stored values, so their agreement (G2) does not depend on the encoding. The stub of the spike cannot measure the quality of a model with float16 or int8: ZOE-391 and ZOE-392 do, with the model of the runs, before a site sets `i8`. With (b), the declaration loses the encoding 3; with (a), also the encoding 2.
2. **The default encoding of the policy.** float16 (recommended) or float32. A setting, not a format choice.
3. **The vectors and the retention window.** (a) They go for good, as the derivations (recommended). (b) They go into the window, which changes the keys of `pack_window`.
4. **The vectors that a chain of dumps does not hold** (section 10). (a) The pass of the follower embeds them after a restore, and the operator takes a full dump after each pass that follows a change of the policy (recommended). (b) A dump also holds the vectors put since the dump before it for older deltas: this needs a record of the time of each put, a row that the format does not have.
5. **A change of model.** (a) The policy lists the models, and the first one answers the queries, so the old vectors serve until the new ones are ready (recommended). (b) One model: the queries of the vector mode find no vector for the texts that the new model has not reached yet.
6. **The quota.** (a) A put checks `Options::quota` and fails with `QuotaExceeded`; the follower acknowledges nothing, and the texts stay pending until the space comes back (recommended): the vectors can be the largest rows of the store, and a quota that does not count them does not bound it. (b) A put does not check it, as the put of a derivation: the follower never stops for the quota, and the store passes it.

## What format 6 declares

This section has the form of ADR 0067. It declares the format name, the step of `zoe migrate` from format 5, and the key space `vectors`. A row, a table, a key space, a tag, an op, a flag or a stored form that ADR 0067 or this section does not list is not `ZOE format 6`: a build that needs one stops and asks on its card (ADR 0067, section 4).

### The format name

The row `format` of `meta` holds the 12 bytes of the ASCII text `ZOE format 6`, with no terminator. The name covers the tables, the `meta` rows, the frames and the ops of the log of format 5 (ADR 0067), and the declarations of this section.

A store of format 6 that holds no vector holds the tables and the rows of a store of format 5, with the new name. A new store and a store that `zoe migrate` moves hold no table `vectors`: the first put creates it.

An open of a store of `ZOE format 5`, `ZOE format 4` or `ZOE format 3` fails with `Format`, and the message names `zoe migrate`. Every other name fails the open with `Format`. The refused open writes no row, so the store keeps its format name.

### The step of `zoe migrate` from format 5

`zoe migrate STORE` runs on a store folder that no process holds. It reads the row `format` before any other row.

- **A store of format 5**, encrypted or not. The log of format 6 is the log of format 5: the version 1 of a segment and the ops 1 to 12. So the tool does not fold the log and reads no frame. It opens the database file of redb for writes, which repairs a store that a crash left open, and checks that the store holds no table `vectors`: format 5 does not declare it, so such a store fails with `Format`, and the message names the vectors. Then it writes the row `format` with `ZOE format 6` in one backend write with a sync, and writes no other row. The next writer open replays the log, as for any store of format 6. It needs no key: the tool reads no frame, and the rows of `meta` are not frames. This is not the migrating open of a store of format 4 (`RedbBackend::open_migrating`), which opens the frames with no key and fails on an encrypted store with `KeyRequired` (`crypt::frames`). A crash before the write leaves a store of format 5. A crash after it leaves a store of format 6.
- **A store of format 4** moves to format 6 as it moves to format 5 (ADR 0067, section 2), with the name `ZOE format 6`: the tool folds its log under the rules of format 4, then writes the row in one backend write with a sync. No store of format 4 is encrypted.
- **A store of format 3** moves to format 6 in one backend write with a sync, which writes the row `format` and creates the tables `text_deltas` and `text_txn`, as ADR 0067, section 2, says for format 5.
- **A fork** moves after its base. The tool reads the format of the base with the read-only database of redb, and fails with `Fork`, whose text names the base, when the base is not of format 6. Else it moves the overlay as a store of format 5. It never writes the base (ADR 0063, section 10).
- **A store of format 6** is current. The tool reports it and exits with 0, and writes nothing.
- **Any other format name** fails with `Format` before any write, and the tool exits with 1.

`prepare` of the B5 fixtures and of `catalog-1m` runs `zoe migrate`, so no fixture is built again.

### A build without the mechanism

ZOE-394 writes the declaration into `format/` and puts it behind a refusal; ZOE-397 removes the refusal. Before ZOE-397, every open (writer, read-only, repairing, tables only) of a store that holds the table `vectors`, also when it holds no row, fails with `Format`, and the message names the vectors. The refused open creates nothing and writes no row. `zoe migrate` reads the row `format` first and reports a store of format 6 as current.

**The order of the refusals** (an amendment of ADR 0067, section 3). The open checks the declarations in the order of ADR 0067, section 3, with `vectors` first among the tables, in the order of their tags: the row `encryption`; the fork rows and the ephemeral marker; then `vectors` (6), `outbox` (10), `outbox_consumers` (11), `derivations` (12), `pack_window` (13), `pack_marks` (14), `pack_kept` (15).

**An encrypted store.** A build with the mechanism also refuses, at every open, an encrypted store that holds the table `vectors`, with `Format`, and the message names the vectors and encryption at rest. An encrypted store never creates the table (Q8).

### The declaration

Keys are big-endian, so their byte order is the order of their numbers. Payload numbers and frame headers are little-endian (ADR 0020). The frame has the header of every frame: version 1, the codec, the flag, the branch id of the store (0, or the branch of a fork, ADR 0063), the previous serial, and its checksum over its tag, its key, its header and its payload.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without the mechanism |
| --- | --- | --- | --- | --- | --- |
| `meta` `format` | the UTF-8 text `format` | the 12 bytes of the ASCII text `ZOE format 6`, no terminator | not a frame | at the creation of a store, and in `zoe migrate` | writes it at the creation of a store and in `zoe migrate` |
| table `vectors`: the vector of one passage of one text delta for one model | the key of the text delta in `text_deltas`, byte for byte: the oid of the catalog, `u64`; the length of the index id, 1 byte, 1 to 255; the index id, UTF-8; the rid, 4 bytes, the `i32` big-endian with its sign bit flipped; the tid of the delta, `u64`. Then the length of the model id, 1 byte, 1 to 255; the model id, UTF-8; the number of the passage, `u32`, from 0 | a frame, codec 0, previous serial 0. Payload: the encoding, 1 byte; the dimension d, `u16`, 1 to 65,535; the start, `u32`, and the end, `u32`, byte offsets into the UTF-8 text of the delta; then the components. Encoding 1, float32: d IEEE 754 binary32 values, 4 bytes each; payload 11 + 4d bytes. Encoding 2, float16: d IEEE 754 binary16 values, 2 bytes each; payload 11 + 2d bytes. Encoding 3, int8 with a scale: the scale s, an IEEE 754 binary32 value, at least 0, then d signed bytes q; component i is q[i] × s / 127; payload 15 + d bytes. Every value is finite: no NaN and no infinity. The start is before the end, the end is at most the length of the text, and both fall on characters. The rows of one delta and one model have the numbers 0 to n − 1, one encoding, one dimension, and starts that increase with the number. The delta of a row is a text delta with a text: never an unindex, never a clear delta | tag 6; flag 0, also in an encrypted store, which holds no row of `vectors` | at the first put, in its backend write; never in an encrypted store | every open (writer, read-only, repairing, tables only) refuses the store with `Format`, and the message names the vectors; `zoe migrate` reads the row `format` first and reports a store of format 6 as current |

**The reader.** A read checks the checksum of each frame of `vectors` with the tag 6, and decodes the frame as every frame (ADR 0020). Then:

- an unknown codec, an unknown flag, and an encoding that format 6 does not declare are `Format`, as a frame of a newer format (ADR 0020);
- the codec 1 decodes, and the read does not use the previous serial. Format 6 writes the codec 0 and the previous serial 0 only, so `zoe verify` reports a row with another codec or another previous serial;
- a payload whose length is not the length of its encoding and dimension, a dimension of 0, a start at or after the end, a value that is not finite, and a negative scale are `CorruptVector`;
- `zoe verify` reports each of them, and the rules of the rows of one delta and one model, which a read of one row cannot check.

With open point 1 (b), the encoding 3 leaves the declaration, and a reader refuses it with `Format`; with (a), the encoding 2 too.

The tags of format 6 are those of format 5 (ADR 0067, section 5), with the tag 6 given:

| Tag | Key space | Record |
| --- | --- | --- |
| 6 | `vectors` | ADR 0071 |

A frame kind after them takes the tag 16, with another format name. The log has no new op: the ops of format 6 are the ops 1 to 12 of format 5, and a vector is never in the log.

The rules of the mechanism are not part of the format: the cut and its version, the policy and its fingerprint in `zoe.vectors`, the consumers of the follower in `outbox_consumers`, the removal of the vectors with their deltas by pack, and the version 5 of a dump. They need no row of their own.
