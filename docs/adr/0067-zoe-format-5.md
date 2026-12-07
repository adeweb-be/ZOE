# 0067. ZOE format 5: every row, table, tag, flag and stored form of phase 7, declared at once

Status: accepted. Card ZOE-327. This record names `ZOE format 5`, the one format name of phase 7. It collects the sections "What format 5 declares" of ADR 0063 (forks), ADR 0064 (the outbox and the derivations), ADR 0065 (encryption at rest) and ADR 0066 (pack safety), and adds to them only the format name, the step of `zoe migrate` from format 4, the refusal of a build without a mechanism, the rule of a row that this record does not list, and the points of those sections that it settles (section 7). The design of each mechanism stays in its own record. It changes the data model, a red zone. It extends `zoe migrate` (ADR 0060, section 2). It changes no wire message and no public Python API.

## Context

`ZOE format 4` (ADR 0060) names the tables of format 3 with `text_deltas` and `text_txn`, and the write-ahead log of ADR 0056 with the op 9 of a delta. The row `format` of `meta` holds the name. An open refuses a store of `ZOE format 3` with `Format`, and the message names `zoe migrate`. It refuses every other name with `Format`. `zoe migrate` moves a store of format 3 to format 4 in one backend write with a sync.

The human decided (plan of phase 7, #689, Q2, option (b)): one format name for the phase, `ZOE format 5`, declares every new row and key space of the phase at once, with no `features` row. So every store and every fixture moves once, with one step of `zoe migrate`. Each of the four design records of the phase ends with a section "What format 5 declares", in one form: the name of each row or table, its key and its value byte for byte, its tag, its flag, when it comes to exist, and what a build without the mechanism does with it.

ADR 0020 gives the frame, its header and the rules of the tags: a tag never changes and is never reused, 0 is never a tag, the tag 6 is reserved for `vectors`, and a build refuses a frame with a flag that it does not know with `Format`. ADR 0056 gives the entries of the log and their ops. Every integer of the log is little-endian (`format/wal.rs`).

The code before this record writes the flag 0 and the branch id 0 in every frame, and no read checks the branch id.

## Decision

### 1. The format name

The row `format` of `meta` holds the 12 bytes of the ASCII text `ZOE format 5`, with no terminator. The name covers the tables, the `meta` rows, the frame and the ops of the log of format 4, and the declarations of section 6. A row, a table, a key space, a tag, an op, a flag or a stored form that this record does not list is not `ZOE format 5` (section 4).

A store of format 5 that uses no mechanism of phase 7 holds the tables and the rows of a store of format 4, with the new name. A new store, and a store that `zoe migrate` moves, hold none of the declared tables and none of the declared `meta` rows: each comes at the first use of its mechanism, as its record says. Such a store reads and writes as a store of format 4 did.

An open of a store of `ZOE format 4` fails with `Format`, and the message names `zoe migrate`. An open of a store of `ZOE format 3` does the same. Every other name fails the open with `Format`, as before. The refused open writes no row, so the store keeps its format name.

### 2. The step of `zoe migrate` from format 4

`zoe migrate STORE` runs on a store folder that no process holds, as ADR 0060 says. It reads the row `format` before any other row.

- **A store of format 4.** The tool opens the store with the rules of format 4 and folds its whole log under those rules. Then it writes the row `format` with `ZOE format 5`, in one backend write with a sync. It creates no table and writes no other row. A crash before that write leaves a store of format 4. A crash after it leaves a store of format 5.
- **A store of format 3** moves to format 5 in one backend write with a sync. The tool opens the store with the rules of format 3 and folds its whole log under those rules, as ADR 0060 says. Then it writes the row `format` with `ZOE format 5` and creates the tables `text_deltas` and `text_txn`, in one write. A crash leaves a store of format 3 or of format 5, and the next run of the tool goes on from a store of format 3. Amended at the build of ZOE-327: a store of format 3 moved through format 4 in two writes in the accepted text. The acceptance test of ADR 0060 (`a_crash_during_the_tool_leaves_a_store_of_format_3_or_of_format_4` in `crates/zoe-core/tests/format_migration.rs`) wants each crash image of the tool on a store of format 3 to open, or to be refused as a store of format 3. The invariant of ZOE-327 wants a crash to leave a store that opens under one of the two names. A store of format 4 between the two writes is neither, and an acceptance test never changes to make a build pass.
- **A store of format 5**, encrypted or not, is current. The tool reports it and exits with 0. It reads no other row, takes no key and writes nothing (ADR 0064 and ADR 0065, section 2).
- **Any other format name** fails with `Format` before any write, and the tool exits with 1.

`prepare` of the B5 fixtures and of `catalog-1m` runs `zoe migrate`, as it does for format 4, so no fixture is built again.

### 3. A build without a mechanism

ZOE-327 writes each declaration of section 6 into the code of the format and puts it behind a refusal. Each later card builds one mechanism and removes its refusal; section 5 names the card. No card changes a declaration.

A build without a mechanism never gives data from a row, a table, a frame or an op of that mechanism. It refuses them:

- **The store.** Every kind of open (writer, read-only, repairing, tables only) of a store that holds a declared `meta` row or a declared table of a mechanism that the build does not have fails with `Format`, and the message names the mechanism: forks, encryption at rest, the outbox, the derivations, the retention window, the marks, or the kept revisions. The refused open creates nothing and writes no row, as the refusal of a format name. `zoe migrate` reads the row `format` first and reports a store of format 5 as current (section 2).
- **A frame.** In a store without the row `encryption`, a frame with the flag `0x01` is `Format`, never data (ADR 0065). A frame with any other flag bit is `Format`, as ADR 0020 says. In a build without forks, a frame whose branch id is not 0 is a damaged frame of its key space (ADR 0063), and an intent file whose branch id is not 0 is `Format` (section 7).
- **An entry of the log.** An entry with the op 10, 11 or 12 fails the open that reads it (writer, repairing, migrating) with `Format`: an op that the build does not know.

What "holds" means:

- A store holds a table when the table exists in the database file of redb, also when the table holds no row.
- A store holds a `meta` row when its key is in `meta`, whatever its value.
- A store holds the ephemeral marker when `kv_ephemeral` has a row whose key is the length of a namespace name and the name, with the empty key. The marker is the first key of its namespace, so the open finds it with one lookup for each ephemeral namespace.
- Each declared `meta` row, the ephemeral marker and each declared table refuse the open by themselves. ADR 0063 refuses the four other fork rows "at `fork_base`". A store that holds one of them without `fork_base` is refused all the same, with the message of forks.

**The order of the refusals.** An open reads the row `format` first. Then it checks the store in this order, and the first declaration that it finds gives the refusal:

1. the row `encryption`;
2. the fork rows: `fork_base`, `fork_tid`, `fork_base_txn`, `fork_branch`, `fork_base_blob_dir`, then the ephemeral marker;
3. the tables, in the order of their tags: `outbox` (10), `outbox_consumers` (11), `derivations` (12), `pack_window` (13), `pack_marks` (14), `pack_kept` (15).

So a store with the rows `encryption` and `fork_base` is refused as an encrypted store, and the message names encryption at rest. The row `encryption` comes first because ADR 0065 (section 2) has every open read it before any frame: a build that cannot open a seal reads nothing more of the store. The open reads the frames and the log only after these checks.

### 4. A row that this record does not list

`ZOE format 5` is what this record lists, and nothing else. A build that needs a row, a table, a key space, a tag, an op, a flag or a stored form that this record does not list stops and asks on its card. So does a build that finds a declaration wrong. That is another format name, with another step of `zoe migrate`, and a decision of the human. No declaration changes after ZOE-327 merges.

### 5. The declarations

Each line is one declaration of section 6. The last column is what a build of ZOE-327 does with it, before the card of its mechanism.

| ADR | Declaration | Tag, op or `meta` key | Card of the mechanism | A build without the mechanism |
| --- | --- | --- | --- | --- |
| 0067 | the format name | `meta` `format`: `ZOE format 5` | ZOE-327 | writes it at the creation of a store and in `zoe migrate` |
| 0063 | the folder of the base of a fork | `meta` `fork_base` | ZOE-330 | refuses the open; the message names forks |
| 0063 | the fork tid F | `meta` `fork_tid` | ZOE-330 | refuses the open; forks |
| 0063 | the proof of the base | `meta` `fork_base_txn` | ZOE-330 | refuses the open; forks |
| 0063 | the branch id of an overlay | `meta` `fork_branch` | ZOE-330 | refuses the open; forks |
| 0063 | the blob directory of the base | `meta` `fork_base_blob_dir` | ZOE-330 | refuses the open; forks |
| 0063 | the branch id of a frame | header bytes 4 to 7 of every frame | ZOE-330 | a branch id other than 0 is a damaged frame of its key space |
| 0063 | the ephemeral marker | a row of `kv_ephemeral` with the empty key, tag 7 | ZOE-330 | refuses the open; forks (section 7) |
| 0063 | the generation row of a durable namespace in an overlay | the row of `kv_durable` with the empty key, tag 8; bytes unchanged | ZOE-330 | no change |
| 0063 | `last_tid`, `next_oid` and `object_count` of an overlay | `meta`; bytes unchanged | ZOE-330 | no change |
| 0064 | the messages | table `outbox`, tag 10 | ZOE-334 | refuses the open; the outbox |
| 0064 | a message in the log | op 10 | ZOE-334 | `Format` at the read of the entry |
| 0064 | the consumers | table `outbox_consumers`, tag 11 | ZOE-334 | refuses the open; the outbox |
| 0064 | the parts of the values of the derivations | table `derivations`, tag 12 | ZOE-335 | refuses the open; the derivations |
| 0065 | the wrapped data key | `meta` `encryption` | ZOE-337 | refuses the open; encryption at rest |
| 0065 | the sealed flag of a frame | header byte 1: `0x01` | ZOE-337 | `Format` in a store without the row `encryption` |
| 0065 | the stored form of a sealed frame | the tags 1 to 5 and 7 to 15, flag `0x01` | ZOE-337 | the store is refused at the row `encryption` |
| 0065 | the sealed blob file | not a frame; its blob record is a sealed frame of tag 2 | ZOE-338 | the store is refused at the row `encryption` |
| 0066 | the header of a window | table `pack_window`, tag 13, a key that starts with the byte 0 | ZOE-341 | refuses the open; the retention window |
| 0066 | a row of a window | table `pack_window`, tag 13, a key that starts with the byte 1, 3, 9, 14 or 15 | ZOE-341 | refuses the open; the retention window |
| 0066 | the marks | table `pack_marks`, tag 14 | ZOE-360 | refuses the open; the marks |
| 0066 | the kept revisions | table `pack_kept`, tag 15 | ZOE-360 | refuses the open; the kept revisions |
| 0066 | a mark in the log | op 11 | ZOE-360 | `Format` at the read of the entry |
| 0066 | the removal of a mark in the log | op 12 | ZOE-360 | `Format` at the read of the entry |
| 0066 | the pack watermark | `meta` `pack_watermark`; bytes unchanged, a revert can lower it | ZOE-341 | no change |

ADR 0065 also gives a known-answer vector: the row `encryption`, one sealed frame, and the sealed blob files of blobs of 0 and of 65,537 bytes (section 6.3). ZOE-337 commits it (section 7), and ZOE-337 and ZOE-338 test their bytes against it.

The tags of format 5. A frame kind after them takes the tag 16, with another format name (section 4).

| Tag | Key space | Record |
| --- | --- | --- |
| 0 | none: 0 is never a tag | ADR 0020 |
| 1 | `records` | ADR 0020 |
| 2 | `blobs` | ADR 0020 |
| 3 | `txns` | ADR 0020 |
| 4 | the intent files in `blobs/tmp/` | ADR 0020 |
| 5 | `sequences` | ADR 0020 |
| 6 | reserved for `vectors` | ADR 0020 |
| 7 | `kv_ephemeral` | ADR 0043 |
| 8 | `kv_durable` | ADR 0043 |
| 9 | `text_deltas` | ADR 0060 |
| 10 | `outbox` | ADR 0064 |
| 11 | `outbox_consumers` | ADR 0064 |
| 12 | `derivations` | ADR 0064 |
| 13 | `pack_window` | ADR 0066 |
| 14 | `pack_marks` | ADR 0066 |
| 15 | `pack_kept` | ADR 0066 |

The ops of an entry of the log in format 5:

| Op | What | Record |
| --- | --- | --- |
| 1 to 8 | the transaction row, a record, a blob record, the rows of the namespaces, their removals, an expiry key | ADR 0056 |
| 9 | a delta | ADR 0060 |
| 10 | a message | ADR 0064 |
| 11 | a mark | ADR 0066 |
| 12 | the removal of a mark | ADR 0066 |

### 6. The sections of the four records

Each subsection below is the section "What format 5 declares" of its record, byte for byte. A section number in it names a section of its own record. Section 7 settles points of these sections; where a point and a section differ, the point holds.

### 6.1 Forks (ADR 0063)

Numbers in `meta` are 8 bytes big-endian, as the other rows of `meta`; the fields of a frame header are little-endian (ADR 0020). No new table, tag or flag.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without forks |
| --- | --- | --- | --- | --- | --- |
| `meta` `fork_base` | the UTF-8 text `fork_base` | the path of the folder of the base, UTF-8, no terminator: absolute, or relative to the folder of the fork | not a frame | written once, in the backend write that creates the overlay; never changes; only in a fork | refuses to open the store with `Format`: the store is a fork, and this build has no forks |
| `meta` `fork_tid` | `fork_tid` | F, a `u64`, 8 bytes big-endian; 0 for a fork of an empty base | not a frame | with `fork_base` | the store is refused at `fork_base` |
| `meta` `fork_base_txn` | `fork_base_txn` | the xxh3-64 hash, seed 0, as a `u64`, 8 bytes big-endian, of: F as 8 bytes big-endian, then for the user, the description and the extension of the transaction row of the base at F, in this order, the length as a `u64` of 8 bytes big-endian and the bytes; 0 when F is 0 | not a frame | with `fork_base` | the store is refused at `fork_base` |
| `meta` `fork_branch` | `fork_branch` | the branch id of the overlay, a `u64` of 8 bytes big-endian whose value is 1 to 2^32 − 1 | not a frame | with `fork_base` | the store is refused at `fork_base` |
| `meta` `fork_base_blob_dir` | `fork_base_blob_dir` | the path of the blob directory of the base, UTF-8, no terminator, absolute | not a frame | with `fork_base`, only when the blob directory of the base is not `blobs` in the folder of the base | the store is refused at `fork_base` |
| the branch id of a frame | bytes 4 to 7 of the header of every frame | a `u32` little-endian: 0 in a store without `fork_branch`; the value of `fork_branch` in each frame of an overlay, in its tables and in its log | the checksum covers it, as before | in each frame that an overlay writes | each read of a frame checks it: a branch id other than 0 is a corrupt frame of its key space (`CorruptRecord`, `CorruptBlob`, `CorruptTxn`, `CorruptSequence`, `CorruptKv`, `CorruptText`) |
| the ephemeral marker | a row of `kv_ephemeral`: the length of the namespace name, the name, and the empty key | a frame, tag 7, codec 0, previous serial 0, the branch id of the overlay; payload: the expiry `u64::MAX` as 8 bytes little-endian, then an empty value; no key in `kv_expiry` | tag 7, no flag | in an overlay only, in the backend write of the first commit of the fork that writes the ephemeral namespace, after the copy of the rows of the base; a sweep never removes it | it never reads one: the overlay that holds it is refused at `fork_base`; in a store that is not a fork, `zoe verify` reports the row |
| the generation row of a durable namespace in an overlay | the existing row with the empty key (ADR 0043) | unchanged: the tid of the last commit that wrote the namespace, `u64` little-endian | tag 8 | in the first commit of the fork that writes the namespace | no change: it is the generation row of the format |
| `meta` `last_tid`, `next_oid`, `object_count` of an overlay | unchanged | unchanged; at the creation: F, the next oid of the base, the object count of the base at F | not frames | at the creation of the overlay | the store is refused at `fork_base` |

The meaning of the generation row of a durable namespace grows: in an overlay, it also marks that the overlay holds the whole namespace. Its bytes do not change.

A store of format 4 that `zoe migrate` moves to format 5 gets no fork row and keeps the branch id 0 in every frame. A build of format 5 before ZOE-330 refuses a store with `fork_base`, and a frame with a branch id other than 0, as the last column says. ZOE-330 removes these refusals.

### 6.2 The outbox and the derivations (ADR 0064)

Keys are big-endian, so their byte order is the order of their numbers. Payload numbers and frame headers are little-endian (ADR 0020). Each frame has the header of every frame: version 1, the codec, the branch id of the store (0, or the branch of a fork, ADR 0063), previous serial 0, and its checksum over its tag, its key, its header and its payload. Its flag is 0; in a store with the `meta` row `encryption`, the flag is `0x01` and the frame has the sealed form of ADR 0065. The payload sizes below are sizes before the seal; a sealed frame is 28 bytes longer. No `meta` row, no flag and no file is new. The tags 10, 11 and 12 and the op 10 of the log are final: ADR 0066 takes the tags 13, 14 and 15 and the ops 11 and 12, and the tag 6 stays reserved for `vectors`.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without the mechanism |
| --- | --- | --- | --- | --- | --- |
| table `outbox`: the messages | the length of the topic, 1 byte, 1 to 255; the topic, UTF-8; the tid of the commit, `u64`; the index of the message among all the messages of its transaction, in the order of the calls, `u32`, from 0 | a frame; payload: the message, 0 to 1,048,576 bytes, with the codec of `compression` when it is smaller (codec 0 or 1) | tag 10; flag 0, or `0x01` in an encrypted store | at the first fold or direct batch that writes a message | every open (writer, read-only, repairing, tables only) refuses the store with `Format`, and the message names the outbox; `zoe migrate` reads the row `format` first and reports a store of format 5 as current |
| op 10 of an entry of the log: a message | in the body of an entry: the byte 10, the key length as a `u16` little-endian, the key of `outbox`, the length as a `u32` little-endian, then the frame of the message, byte for byte as `outbox` stores it; the lengths are those of the op 9 | — | the frame has tag 10, and the flag of the table | in each entry of a commit with messages, after the ops of its deltas (op 9); the key ends in the tid of its commit and an index. An op 10 fails the open with `Format` when its key does not parse, when its tid is not the tid of its commit, or when it comes before an op 9 of its commit | an open that reads the entry (writer, repairing, migrating) fails with `Format`: an op that the build does not know |
| table `outbox_consumers`: the consumers | the length of the topic, 1 byte, 0 to 255 (0: a named consumer of the feed); the topic, UTF-8; the name of the consumer, UTF-8, 1 to 255 bytes | a frame, codec 0; payload, 9 bytes: the position, a tid as a `u64` little-endian; the state, 1 byte: 0 live, 1 dropped | tag 11; flag 0, or `0x01` in an encrypted store | at the first subscribe | every open (writer, read-only, repairing, tables only) refuses the store with `Format`, and the message names the outbox; `zoe migrate` reads the row `format` first and reports a store of format 5 as current |
| table `derivations`: the parts of the values | the oid, `u64`; the tid, `u64`; the length of the kind, 1 byte, 1 to 255; the kind, UTF-8; the length of the name, 1 byte, 0 to 255; the name; the number of the part, `u32`, from 0 | a frame; payload of part 0: the length of the value as a `u64` little-endian (0 to 16,777,216), then its first 0 to 32,000 bytes; payload of part n: the bytes from n × 32,000; every part but the last holds 32,000 bytes of the value; each part with the codec of `compression` when it is smaller (codec 0 or 1) | tag 12; flag 0, or `0x01` in an encrypted store | at the first put | every open (writer, read-only, repairing, tables only) refuses the store with `Format`, and the message names the derivations; `zoe migrate` reads the row `format` first and reports a store of format 5 as current |

A store of format 4 that `zoe migrate` moves to format 5 gets none of these tables, and a new store of format 5 has none: each comes at the first use of its mechanism. A build of format 5 before ZOE-334 refuses a store with `outbox` or `outbox_consumers`, and an entry with the op 10; before ZOE-335, a store with `derivations`, as the last column says. ZOE-334 and ZOE-335 remove these refusals.

The rules of the mechanisms are not part of the format: the rows that pack keeps for the consumers of the feed, the retention of a kind, the bound of `outbox-max-age`. They need no row.

### 6.3 Encryption at rest (ADR 0065)

Numbers in `meta` are big-endian, as the other rows of `meta`; the fields of a frame header are little-endian (ADR 0020). No new table and no new tag. The strings of the derivations and of the associated data are ASCII, without a terminator.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without encryption |
| --- | --- | --- | --- | --- | --- |
| `meta` `encryption`: the wrapped data key | the UTF-8 text `encryption` | 70 bytes: byte 0, the version of the row, `0x01`; byte 1, the algorithm, `0x01` for AES-256-GCM; bytes 2 to 9, the key id of the wrapping key, the first 8 bytes of `blake3::derive_key("ZOE format 5 wrapping key id", wrapping key)`; bytes 10 to 21, the nonce, 12 random bytes; bytes 22 to 53, the data key sealed with AES-256-GCM under the wrapping key; bytes 54 to 69, the tag. The associated data is the 21 bytes `ZOE format 5 data key`, then bytes 0 to 9 of the row | not a frame | in the backend write that creates the store with a key, with the row `format`; changed only by `zoe rekey`, which keeps bytes 0 and 1 | every open (writer, read-only, repairing, tables only) fails with `Format`, and the message names encryption at rest; `zoe migrate` reads the row `format` first and reports a store of format 5 as current |
| the sealed flag of a frame | header byte 1 of every frame | `0x01`: the payload is sealed. Every other bit of the byte stays reserved | the checksum covers it, as before | in every frame of a store with the row `encryption`, in its tables, in its log and in its intent files | the store is refused at the row `encryption`; in a store without the row, a frame with the flag is `Format`, never data |
| the stored form of a sealed frame | the key of its key space, unchanged | header: byte 0 the version `0x01`; byte 1 `0x01`; byte 2 the codec of the plain payload; byte 3 `0`; bytes 4 to 7 the branch id; bytes 8 to 15 the previous serial; bytes 16 to 19 the stored payload length, the length of the codec payload plus 28; bytes 20 and 21 the slot length, `0`; bytes 22 and 23 `0`; bytes 24 to 31 the xxh3-64 checksum over the tag, the key, header bytes 0 to 23 and the stored payload. Stored payload: the nonce (12 bytes: 9 bytes of prefix, then a counter of 3 bytes big-endian, section 4), the codec payload sealed with AES-256-GCM under the frame key `blake3::derive_key("ZOE format 5 frame key", data key)`, then the tag (16 bytes). The associated data is the tag of the key space (1 byte), the key, then header bytes 0 to 23 | the tags 1 to 5 and 7 to 15 (ADR 0064 takes 10 to 12, ADR 0066 takes 13 to 15), and every later tag; flag `0x01` | at each seal | as the flag |
| the sealed blob file | the BushyLayout path of `(oid, tid)` and the temp names of `blobs/tmp/`, unchanged | bytes 0 to 7, the magic `ZOEBLOB` then `0x01`; bytes 8 to 39, the salt, 32 random bytes; then the chunks: chunk `i` is up to 65,536 bytes of the blob sealed with AES-256-GCM, then its tag (16 bytes); every chunk but the last holds 65,536 bytes of the blob, the last holds 0 to 65,536, and a blob has at least one chunk; the key of the file is `blake3::keyed_hash(blob key, salt)`, with the blob key `blake3::derive_key("ZOE format 5 blob key", data key)`; the nonce of chunk `i` is 7 zero bytes, `i` as a `u32` big-endian, then `0x01` for the last chunk and `0x00` for the others; the associated data of each chunk is bytes 0 to 39. Then the trailer: the BLAKE3 hash of bytes 0 to the end of the last tag, 32 bytes. The file of a blob of P bytes holds 72 + P + 16 × max(1, ⌈P / 65,536⌉) bytes | not a frame; its blob record is a sealed frame of tag 2 whose payload keeps the form of ADR 0023: the BLAKE3 hash (32 bytes) and the size (8 bytes, little-endian) of the plain blob | each blob file of a store with the row `encryption`, from the first byte written into `blobs/tmp/` | the store is refused at the row `encryption` |

A store of format 4 that `zoe migrate` moves to format 5 gets no row `encryption` and keeps the flag 0 in every frame: format 4 has no encrypted store. A new store of format 5 has the row only when it is created with a key. A build of format 5 before ZOE-337 refuses a store with the row, and a frame with the flag, as the last column says. ZOE-337 removes these refusals and seals the frames; until ZOE-338, an encrypted store refuses a blob with `Format`, and the message names the sealed blob files. ZOE-338 writes and reads them.

The other sections of format 5 give each new frame the flag 0, and in a store with the row `encryption` the flag `0x01` and the sealed form above. The payload sizes that they give are sizes before the seal: a sealed frame is 28 bytes longer.

**A known-answer vector.** ZOE-327 commits one test vector, computed from the construction of this record and not by the code under test: fixed values for the wrapping key, the data key, the nonce of the row, the seed of the nonces and the salt of each blob file; and the expected bytes of the row `encryption`, of one sealed frame, and of the sealed blob files of blobs of 0 and of 65,537 bytes. ZOE-327 commits it; ZOE-337 and ZOE-338 test bytes against it, not only round trips.

The sealed dump (section 11) is not part of the format of a store: it is the version `0x01` of `ZOESDMP`, an amendment of ADR 0030. The spill files (section 9) are never durable and are not part of the format.

### 6.4 Pack safety (ADR 0066)

Numbers in keys are big-endian, numbers in payloads little-endian. Each new frame has the header of ADR 0020: codec 0, previous serial 0, the branch id of the store (ADR 0063), and no flag of its own: flag 0; in a store with the `meta` row `encryption`, the flag `0x01` and the sealed form of ADR 0065. The payload sizes below are sizes before the seal; a sealed frame is 28 bytes longer. The frames inside a payload are the stored frames, byte for byte, sealed already in an encrypted store. The numbers are final: ADR 0064 takes the tags 10, 11 and 12 and the op 10 of the log; this record takes the tags 13, 14 and 15 and the ops 11 and 12; ADR 0063 and ADR 0065 take no tag and no op; the tag 6 stays reserved for `vectors`.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without the mechanism |
| --- | --- | --- | --- | --- | --- |
| table `pack_window`, a header | the byte 0; the pack tid P, `u64` (9 bytes) | a frame; payload, 25 bytes: bytes 0 to 7, the time of the pack in milliseconds since the Unix epoch, `u64`; bytes 8 to 15, the pack watermark before the pack, `u64` (0 when there was none); byte 16, the state: 0 open, 1 reverting, and any other value fails the open with `Format`; bytes 17 to 24, the close time in milliseconds since the Unix epoch, `u64`: the time of the pack plus its `pack-retention` times 86,400,000, saturating at 2^64 − 1 | tag 13; no flag of its own, the seal flag of ADR 0065 on an encrypted store | with `pack-retention` above 0, in the pack batch that writes the watermark | the open refuses a store that has the table with `Format`, and the message names the retention window |
| table `pack_window`, a row | the tag of the key space that the row comes from, 1 byte: 1 `records`, 3 `txns`, 9 `text_deltas`, 14 `pack_marks`, 15 `pack_kept`; P, `u64`; the key of the row in that key space, as it was: `records` and `pack_kept` the oid then the tid, `u64` each; `txns` the tid; `text_deltas` and `pack_marks` their own keys | a frame; payload for tag 1: the length of the record frame, `u32`; the record frame as `records` stored it; then the frame of its blob record as `blobs` stored it, or nothing. For tags 3, 9, 14 and 15: the frame as its table stored it | tag 13; no flag of its own, the seal flag of ADR 0065 on an encrypted store | in the pack batch that removes the row | as above |
| table `pack_marks` | the oid, `u64`; the tid, `u64`; the length of the owner, 1 byte, 1 to 255; the owner, UTF-8 | a frame; payload, 8 bytes: the tid of the commit that set the mark, `u64` | tag 14; no flag of its own, the seal flag of ADR 0065 on an encrypted store | at the fold, or the direct batch, of the first commit that keeps a revision | the open refuses a store that has the table with `Format`, and the message names the marks |
| table `pack_kept` | the oid, `u64`; the tid, `u64` (the key of the record) | a frame; payload: the pack tid that moved it, `u64`; the length of the record frame, `u32`; the record frame as `records` stored it; then the frame of its blob record as `blobs` stored it, or nothing | tag 15; no flag of its own, the seal flag of ADR 0065 on an encrypted store | in the first pack batch that removes a marked revision | the open refuses a store that has the table with `Format`, and the message names the kept revisions |
| op 11 of an entry of the log: a mark | in the body of an entry: the byte 11; the key length, `u16`; the key of `pack_marks`; the length, `u32`; the frame of the mark as `pack_marks` stores it | — | the frame has tag 14 | in each entry of a commit that keeps a revision, after its ops of the outbox; the key holds the tid of the commit when the call gave `None` | the open fails with `Format` at the read of the entry: an op that the build does not know |
| op 12 of an entry of the log: the removal of a mark | the byte 12; the key length, `u16`; the key of `pack_marks` | — | — | in each entry of a commit that releases a revision, after its ops 11 | as op 11 |
| `meta` `pack_watermark` | unchanged | unchanged: a tid, 8 bytes big-endian, as the other rows of `meta` | not a frame | unchanged | no change. Its meaning grows: a revert sets it back to the watermark before the pack, or removes it |

No row of `meta`, no flag of a frame of its own and no state of a pack. The rules of the mechanisms are not part of the format: the retention, the step and the pause, `--keep`. They need no row. The close time that the retention gives a window is in the header of the window.
### 7. Points that this record settles

The orchestrator took these at the acceptance, on the decisions that the human delegated. Each point holds over the copied sections of section 6.

1. **The flag of the ephemeral marker.** In a store with the row `encryption`, the overlay of an encrypted fork too, the marker has the flag `0x01` and the sealed form; in a plain store, the flag 0. Reason: the seal of ADR 0065 applies to every frame of format 5, and no frame reads as plain in an encrypted store.
2. **The parts of a derivation.** A value of L bytes has max(1, ⌈L / 32,000⌉) parts. Part 0 holds the 8-byte length and the first min(L, 32,000) bytes. A value of k × 32,000 bytes has k parts, never an empty last part, and a value of 0 bytes has one part. A missing or an extra part is a corruption of the value. Reason: a reader must know the number of parts to find a missing one, as for the chunks of a blob file.
3. **The part size.** Format 5 fixes the parts at 32,000 bytes. ZOE-335 can measure the ratio again; another size needs another format name and a decision of the human. Reason: no declaration changes after ZOE-327 merges (section 4).
4. **Each row and table by itself.** Each declared row and table refuses the open by itself: a store with `fork_tid` and no `fork_base` is refused with the message of forks. Reason: a build never gives data from a row of a mechanism that it does not have, also when another row of the mechanism is missing.
5. **No state of the paced pack.** Format 5 declares no row of the state of a pack. Reason: ADR 0066 (section 8) declares none, and the goal of the card, which names "the state of an incremental pack", is out of date on that point.
6. **The known-answer vector of ADR 0065 moves to ZOE-337.** ZOE-337 adds the crypto dependency and the seal, and commits the vector with the script that computed it, independent of the code under test. ZOE-327 builds no vector and adds no crypto dependency. Reason: the vector needs AES-256-GCM, which only ZOE-337 brings.
7. **An intent file with a branch id.** An intent file (tag 4) whose branch id is not 0 is `Format`, as any frame whose header the build does not accept. Reason: an intent file that fails names nothing, so the read of its header is the only check.
8. **The ephemeral marker is a declared row.** A build without forks finds it at the open, with one lookup for each ephemeral namespace, and refuses the store with the message of forks. What a read or a scan gives for it in a store that is not a fork is left to ZOE-330. Reason: a build never gives data from a row of a mechanism that it does not have.
9. **The lengths of the ops 11 and 12** are little-endian. Reason: every integer of the log is little-endian (ADR 0056).

## Consequences

- Every store and every fixture moves once in the phase, with one run of `zoe migrate`, which writes one row.
- A store of format 5 does not open under a build of format 4: that build refuses the name.
- Until the card of a mechanism merges, its rows, its tables, its flag and its ops make a store that the build refuses. Only the test hook writes them before then.
- The declarations freeze before the mechanisms are built. A declaration that a build finds wrong costs another format name and another step of `zoe migrate` (section 4). Each spike built its prototype on the bytes that its record declares, and the tests of ZOE-327 check each declared key and payload.
- The core gets no new error: a refusal is `Format`, and a branch id other than 0 is the error of a damaged frame of its key space.
- The tags 1 to 15 are taken, and the tag 6 stays reserved for `vectors`.
- The specification ("Data model", "Record framing", the paragraph of `zoe migrate`, the naming table, N19, "Status"), the invariants of `zoe-core` and the reference of the CLI say `ZOE format 5` (ZOE-327, step 6).

## Alternatives

- **A `features` row** in `meta`, with one entry for each mechanism in use, and no new format name for a mechanism: option (a) of Q2. Not taken by the human.
- **One format name for each mechanism**: a move of every store and every fixture for each card. Not taken (Q2).
- **The tables at the migration**: `zoe migrate` creates the six tables, empty. A build without a mechanism then refuses every migrated store, and the four records give each table at the first use of its mechanism. Not taken.
- **Format 3 to format 5 through format 4**: the step of ADR 0060 to format 4, then the step from format 4, each in its own backend write. Not taken at the build: a crash between the two writes leaves a store of format 4, which the acceptance test of ADR 0060 does not let through (section 2).
- **The refusal `Unsupported`**, which the text of the card names. The core has no such error, and the four records give `Format`, the error of a store that a build does not open. Not taken.
- **The fork rows before the row `encryption`** in the order of the refusals. The order changes only the message of a store that holds both. Not taken: section 3 gives the reason of the order.
