# 0030. Dump files: a format of ZOE's own, one file per tid range

Status: accepted. Amended by ADR 0060, section 6: the version `0x03` adds the entries `X`, `Y` and `C` of the text deltas after the records of each transaction, and a build that writes it refuses a dump of version `0x02`. Amended by ADR 0066, section 10: the version `0x04` adds, after the durable rows and before the transactions, every mark and every kept revision at `last`, each kind in key order: `M` (`0x4D`, a mark: the oid and the tid, 8 bytes each; the owner, as a byte string of 1 to 255 bytes of UTF-8; the tid of the commit that set it, 8 bytes), `P` (`0x50`, a kept revision: the oid, the tid and the pack tid, 8 bytes each; the pickle, as a byte string, never empty) and `Q` (`0x51`, a kept revision with its blob: the fields of `P`, then the blob size, 8 bytes, the BLAKE3 hash of the blob, 32 bytes, and the blob bytes). A mark is set at or after its revision and at or before `last`; a kept revision is packed at or after its tid and at or before `last`. A restore writes the marks and the kept revisions of the last dump of the chain, and leaves out a kept revision whose record an earlier dump holds: that record is the same revision. `zoe verify --backup` reads `records` only, so a kept revision is a record that a pack removed. A build that writes the version `0x04` refuses a dump of version `0x02` or `0x03` with a message that asks for a new full dump in a new directory. Amended by ADR 0065, section 11: the sealed dump of an encrypted store (see "Amendment (ZOE-338): sealed dumps"). Amended by ADR 0071, section 10: the version `0x05` adds the entry `V` of the vectors of the text deltas after the deltas of each transaction, and a build that writes it refuses a dump of version `0x02`, `0x03` or `0x04` (see "Amendment (ZOE-398): the vectors"). Amended again: the version `0x06` adds the entry `W` of the pack watermark, the first entry of the file, and a build that writes it refuses a dump of version `0x02`, `0x03`, `0x04` or `0x05` (see "Amendment (ZOE-423): the pack watermark"). Amended again: `zoe backup` refuses to continue a chain that lacks what a revert of a pack gave back (see "Amendment (ZOE-424): a chain that a revert made incomplete").

## Context

N15 asks for repozo-style dumps: `zoe backup` writes a full dump, then incremental dumps by tid range through the iterator, and `zoe restore` rebuilds the store from them. A restore must give the same tids, oids, pickles, user, description, extension and blob files, and sequences that never give a value twice (ADR 0024). A damaged dump must fail before anything is restored.

repozo copies the bytes of a `Data.fs`. For ZOE that means FileStorage transaction records, which FileStorage tools read. But the `.dat` list of repozo changes at each backup. A data record holds a back pointer across the whole file, so each incremental dump needs the offsets of every earlier dump. The user, description and extension have 2-byte lengths, so some stores cannot be dumped. A record has no checksum. Blobs and sequences need files of their own. So a dump would be four formats, and FileStorage tools read only one.

## Decision

A dump is one file in a format of ZOE's own. The backup writes it once and never changes it. To get a `Data.fs`, restore the dumps and run `zoe convert --to-data-fs`.

**The backup directory.** It holds a chain of dump files. Each covers the transactions after a tid `after` up to a tid `last`:

- The name is `<after>-<last>.zoedump`, each tid as 16 lowercase hexadecimal digits. The commands ignore and keep files with other names.
- The first dump is the full dump: `after` is 0. The `after` of each later dump is the `last` of the dump before it, so the names sort in chain order.
- Only the full dump of an empty store has `after` equal to `last`.
- A dump that a backup still writes has the suffix `.tmp`.

**The file.** All integers are big-endian. A byte string is its length in 4 bytes, then its bytes.

| Part | Bytes |
| --- | --- |
| magic | `ZOEDUMP`, then the version `0x02`: 8 bytes |
| header | `after`, 8 bytes; `last`, 8 bytes |
| sequences | zero or more sequence entries |
| durable rows | zero or more durable row entries, in key order: every row of the durable KV namespaces at `last`, generation rows included (ADR 0043) |
| transactions | zero or more transaction entries, each followed by its records |
| end | the tag `E` (`0x45`), then the BLAKE3 hash of every byte before the hash, the tag included: 32 bytes |

| Entry | Tag | Fields after the tag |
| --- | --- | --- |
| sequence | `S` (`0x53`) | the name, as a byte string of UTF-8; the end, 8 bytes |
| durable row | `K` (`0x4B`) | the namespace, the key and the frame payload, each as a byte string. A generation row has an empty key, and its payload is the tid of the last commit that wrote the namespace |
| transaction | `T` (`0x54`) | the tid, 8 bytes; the user, the description and the extension, as byte strings; the number of its records, 8 bytes |
| record | `R` (`0x52`) | the oid, 8 bytes; the pickle, as a byte string |
| deletion | `D` (`0x44`) | the oid, 8 bytes |
| record with a blob | `B` (`0x42`) | the oid, 8 bytes; the pickle, as a byte string; the blob size, 8 bytes; the BLAKE3 hash of the blob, 32 bytes; the blob bytes |

The rules of a file:

- The end of a sequence is the first value that the store has not reserved (ADR 0024).
- The tids increase, each after `after` and at or before `last`.
- The records of a transaction follow it, as many as it says, in increasing oid order. A transaction can have none.
- A pickle is never empty and never compressed. A deletion is the entry `D`.
- The size and hash of a blob are those of its blob record (ADR 0023).
- Nothing follows the hash.

A reader refuses a file that breaks a rule, a blob that does not match its hash, and a file whose hash does not match.

**Versions.** The last byte of the magic is the version. A change of the layout takes the next version. A build reads only the version that it writes. It refuses a dump of every other version as it refuses a file that is not a dump, version `0x01` included: nothing runs ZOE in production, so no dump of an earlier version needs a reader (#523).

**The commands.** The rules of `zoe backup`, `zoe restore` and `zoe verify --backup`: specification, "Loupe: desktop inspector and editor", "`zoe backup` and `zoe restore`: dumps (N15)". Amendment (ZOE-503): that section is a summary. The rules are in [the guide](../guide/backup-restore.md) and in [the reference](../reference/cli.md#zoe-backup). These rules are not in the specification:

- `zoe backup` creates `DIR` when it is missing, and takes the `flock` on a descriptor of `DIR`, so the lock adds no file. It removes the `.tmp` files of a stopped backup. A chain with a missing dump or an overlap fails the backup. The pack watermark never excuses a last tid of the dumps that the store does not have. The backup syncs the dump, renames it, then syncs `DIR`. A failed backup removes its `.tmp` file.
- `zoe restore` refuses a target that is not a directory. Its hash pass reads no length, so a damaged length allocates nothing. It fails when the work directory `<STORE>.restore` exists. It restores with `tpc_begin_restore`, `restore` and `restore_blob`, and raises each sequence with `Sequence::restore_end`. It renames the work directory to the target, then syncs the parent directory. A crash leaves the work directory, never a store at the target.
- `zoe verify --backup` writes nothing outside the scratch directory. It forgives a current record that the store lacks when its serial is at or before the pack watermark.
- A revert of a pack (ADR 0066, section 3) gives back rows that a chain started during the window does not hold. So `zoe verify --backup` forgives a record, a transaction or a delta of the store that the chain lacks when it is at or before the last tid of the first dump of the chain, and a current record of the store at or before that tid when the copy has no record of its oid at its tid. A store that a commit after the first dump changed still differs.

## Consequences

- The hash covers every byte, so a damaged dump fails its check wherever the damage is. The hash of each blob names the blob that a damage hits.
- No field limit below 4 GiB: every transaction of the store can be dumped.
- A backup reads only the names and headers of earlier dumps, and the pack watermark of the full dump.
- A backup with nothing new writes nothing, also when a sequence moved. A value given after the last dump can come again after a restore.
- A pack at or before the last tid of the dumps lets the backups go on: on a quiet site, run `zoe pack --days 0` right after a backup. A later pack needs a new directory. ZOE does not start a new full dump at a pack, as repozo does, because each full dump copies every blob again.
- A damaged dump in the chain makes the dumps after it useless. Start a new directory.
- A damaged store stops every backup until it is repaired.
- A backup holds one transaction and a 64 KiB blob buffer in memory. A restore holds one record and the same buffer. A blob of 200 MB took 12 MB of memory to back up and restore.
- The dumps hold no `next_oid`. A restored store gives new oids above every oid of the dumps.
- `zoe backup` takes the lock of the store, so it cannot back up a store that a server holds. It takes no blob directory option. Amendment (ZOE-503): it takes the blob directory of the store with `--blob-dir`. Amendment (ADR 0075, section 9): `zoe backup --server` writes the same dumps from the replication port of a running server, without the lock of the store. The form of a dump does not change.
- No FileStorage tool reads a dump.

## Alternatives

- **repozo's files with FileStorage records.** Four formats, an offset index across dumps, 2-byte field lengths and no checksum.
- **The record frame of ADR 0020 for each entry.** The dumps would follow each change of the store format. One hash for the file is enough.
- **A dump as a directory with blob files.** The blobs are outside the hash of the file, and each needs an entry in a list.
- **A copy of the redb file.** No incremental dump by tid range, and it depends on the page format of redb.

## Amendment (ZOE-338): sealed dumps

Status: accepted. ADR 0065, section 11, decides it. The dump of an encrypted store is a sealed dump. A plain dump keeps the layout above.

**The file.** The content of a sealed dump is a whole plain dump of the version that the build writes: its magic, its header, its entries, its end tag and its hash. With the version `0x04`, the entries `M`, `P` and `Q` of the marks and the kept revisions are inside it, and so is the blob of each kept revision. That plain dump never reaches a file in plain bytes, the `.tmp` file included. The name of a sealed dump is the name of a plain dump.

| Part | Bytes |
| --- | --- |
| magic | `ZOESDMP`, then the version `0x01`: 8 bytes |
| header | `after`, 8 bytes; `last`, 8 bytes; the dump key, wrapped: 70 bytes |
| chunks | the plain dump in chunks of 65,536 bytes, the last chunk with the rest (at least 1 byte, because a plain dump is never empty); each chunk sealed with AES-256-GCM under the dump key, followed by its tag of 16 bytes |
| trailer | the BLAKE3 hash of every byte before it: 32 bytes |

- The dump key is 32 random bytes, one for each dump. The wrapped key has the form of the row `encryption` (ADR 0065, "What format 5 declares"): the version `0x01`, the algorithm `0x01`, the key id of the wrapping key (8 bytes), a random nonce (12 bytes), the sealed dump key (32 bytes) and its tag (16 bytes). Its associated data is the 19 bytes `ZOE sealed dump key`, then bytes 0 to 9 of the wrapped key. So the key id is at bytes 26 to 33 of the file.
- The nonce of chunk `i` is 7 zero bytes, `i` as a u32 big-endian, then 1 for the last chunk and 0 for the others: the nonce of a chunk of a sealed blob file (ADR 0065, section 8). The associated data of each chunk is the 94 bytes of the magic and the header. So a chunk moved to another place or into another dump fails its tag, and a file cut after a chunk has no last chunk.
- A sealed dump of a plain dump of `n` bytes has 94 + `n` + 16 × ⌈`n` / 65,536⌉ + 32 bytes.
- `after` and `last` of the header are those of the file name and of the plain dump inside. A dump file holds the wrapped dump key, never the wrapping key.

**The chain.** A chain holds one kind of dump, plain or sealed, and one key id. A reader of the chain reads `after`, `last` and the key id of a sealed dump without the key. A dump of another kind or of another key id than the full dump breaks the chain, as a missing dump does. `zoe backup` of an encrypted store writes a sealed dump under the wrapping key that opened the store, and of a plain store a plain dump. Plain dumps and an encrypted store, or sealed dumps and a plain store, fail the backup. A last dump whose key id is not the key id of the key of the store fails it too, and the message names both key ids. Both refusals write nothing, also when nothing is new, and ask for a new full dump in a new directory. So a `zoe rekey` starts a new chain.

**The restore.** `zoe restore` checks the trailer of each sealed dump without the key, in its pass of the hashes. Sealed dumps without a key fail with `KeyRequired` after the read of the headers, before the pass of the hashes. With another key, the restore fails with `WrongKey` after the pass of the hashes, so a damaged key id is a damaged dump. Neither creates the work directory. With the key, the restore opens each chunk and reads the plain dump in it with the rules above, the check of its hash included, and makes a store encrypted under that key. A chunk that does not open fails the restore as a damaged dump. Plain dumps with a key give an encrypted store, and without a key a plain store. `zoe verify --backup` of sealed dumps needs the key, and its copy in the scratch directory is encrypted under it.

**Versions.** A change of the sealed form takes the next version of `ZOESDMP`, and a change of the plain dump the next version of `ZOEDUMP`. A build reads only the versions that it writes: a sealed dump of another version breaks the chain, and a sealed dump whose plain dump has another version fails the restore as a plain dump of that version does. The version `0x04` of the plain dump (ADR 0066, section 10) does not change the sealed form, so a sealed dump stays `ZOESDMP` `0x01`.

## Amendment (ZOE-398): the vectors

Status: accepted. ADR 0071, section 10, decides it (decision Q2 (a) of the plan of phase 8): a dump holds the vectors of the text deltas of its transactions, so a restored store needs no new embedding.

**The file.** A dump gets the version `0x05`. After the text deltas of a transaction (the entries `X`, `Y` and `C`) come the vectors of its text deltas, in the key order of `vectors`:

| Entry | Tag | Fields after the tag |
| --- | --- | --- |
| vector | `V` (`0x56`) | the oid of the catalog, 8 bytes; the index id, as a byte string of UTF-8; the rid, 4 bytes, a signed 32-bit big-endian int; the model id, as a byte string of UTF-8; the number of the passage, 4 bytes; the payload of the row, as a byte string, byte for byte as `vectors` stores it |

- The tid of a vector is the tid of its transaction, and an entry `X` of the same transaction holds its delta. The index id and the model id have 1 to 255 bytes.
- The rows of one delta and one model follow each other, with the numbers 0 to n − 1. All the vectors of a transaction have its tid, so the key order of `vectors` is the order of the oid, the length of the index id, the index id, the rid with its sign bit flipped, then the length of the model id and the model id: the order of the deltas, then of the models.
- No delta comes after the first vector of a transaction. The transaction entry counts its records only, and the next `T` or `E` ends its vectors.
- The reader refuses a vector outside a transaction, a vector whose delta is not a text delta of its transaction, vectors out of key order, a number that is not the next one, an id of a bad length and an id that is not UTF-8. It does not decode the payload: the restore checks it.

**What a dump holds.** The vectors that the store holds when the backup reads the transaction (`Store::delta_vectors`). The backup reads the rows of each text delta in one snapshot, so the rows of one text in a dump never mix two puts; a backup opens the store read-only, so no writer changes it during the backup. A vector that a put writes after the dump of its transaction is in no dump. ADR 0071, section 10, gives what a chain of dumps does not hold, and why the operator takes a new full dump after each pass of the follower that follows a change of the policy or of a model.

**The restore.** The restore transaction of a transaction with vectors commits at its first vector, after its records and its deltas. Then the restore puts the payloads of each delta and model, byte for byte, in one put (`Store::vector_restore`): the put of ADR 0071, section 4, with stored payloads. It checks each payload as a read does, one encoding and one dimension for the rows, starts that increase, and the delta and the offsets in its text as a put does. It encodes no component again, so a restored row is the row of the dump. A put writes with no sync: `Store::sync` at the end of the build makes the puts durable before the rename of the work directory, and its error fails the restore. A restore into an encrypted store leaves the vectors out and counts them in its report (ADR 0071, section 9; ADR 0065, section 10, as ADR 0071 amends it). The vectors restore with no consumer of the follower, so the follower of the restored store runs a pass.

**`zoe verify --backup`.** Each row of the vectors of a text delta of the dumps must be in the store, byte for byte, for each model, unless:

- the store lacks the delta, and its transaction is at or before the pack watermark: a pack removed the delta with its vectors;
- the store holds other passages or another encoding for the delta and the model: the follower embedded the text again. The follower puts a text again only when its rows do not have the offsets of the cut or the encoding of the policy (ADR 0071, section 6), so rows with the same passages, the same encoding and other bytes are a difference.

A row of the store that the dumps lack is no difference, and a model of the store that the dumps lack neither. A model of the dumps whose rows the store lacks is a difference. A delta that the store lacks after the watermark is a difference of the delta, and its vectors add none. A difference names the catalog, the index, the rid, the tid and the model, never a text or a component. The copy of a check with a key is an encrypted store, which holds no vector, so such a check compares none.

**Versions.** A build that writes the version `0x05` refuses a dump of version `0x02`, `0x03` or `0x04` in `zoe backup` and `zoe restore`, with a message that asks for a new full dump in a new directory. An encrypted store has no vector, so its sealed dumps hold no entry `V`: the sealed form does not change, and a sealed dump stays `ZOESDMP` `0x01` around a plain dump of version `0x05`.

**`zoe convert`.** `--to-data-fs` leaves the vectors out, since a `Data.fs` holds no vector, and its report and its warning count the rows of the text deltas of the store. `--from-data-fs` makes none.

## Amendment (ZOE-423): the pack watermark

Status: accepted. A dump holds the pack watermark of its store, and a restore gives it to the new store. So the new store refuses each undo that the store refuses as packed (F11). Without the watermark, a restored store accepts the undo of a transaction before the last pack. The dumps do not hold the revisions that the pack removed, so such an undo deletes live objects.

**The file.** A dump gets the version `0x06`. Its first entry, right after the header, is the pack watermark:

| Entry | Tag | Fields after the tag |
| --- | --- | --- |
| pack watermark | `W` (`0x57`) | the pack watermark of the store at `last`, 8 bytes; 0 for a store that was never packed |

- Each dump has this entry once, also when the watermark is 0.
- The watermark is at or before `last`, because a pack never goes past the last tid of its store.
- The reader refuses a file whose first entry is another one, a second entry `W`, and a watermark after `last`.
- The entry has a fixed place, so a command reads the watermark of a dump without a read of the rest of the file. For a sealed dump, it opens the first chunk.

**The backup.** The dump holds the watermark that the store has when the backup writes it. The backup opens the store read-only, so no pack changes it during the call.

**The restore.** After the last transaction, the restore raises the watermark of the new store with `Store::restore_pack_watermark`, in one durable write. It takes the higher of two watermarks:

- The watermark of the last dump: the store had it at the last tid of the chain.
- The watermark of the full dump. The full dump lacks the history that a pack at or before it removed. A revert of that pack (ADR 0066, section 3) lowers the watermark of the store and gives the history back to the store, but not to the chain. So the last dump can have a lower watermark than the history of the chain allows.

A watermark of a dump between them does not count. Each dump after the full dump holds every record of its range, because a backup refuses a store that was packed after the last tid of the dumps. A restore of the first dumps of a chain follows the same rule, with the last dump that it reads. A chain that began before a pack gives a store with more history than its source, and that store refuses the same undos as its source.

**`zoe verify --backup`.** The check compares the watermark of the store with the watermark of the full dump:

- A higher watermark is no difference, because a pack can follow the backup. A watermark after the last tid of the dumps is a difference: that pack changed history that the next dump must hold.
- A lower watermark is a difference when the store holds no more transactions, records and text deltas up to the last tid of the full dump than the chain: the store lacks what the pack removed, and accepts an undo that needs it.
- A lower watermark is no difference when the store holds more of them: a revert of the pack gave the history back.

The watermark of the last dump needs no comparison of its own. The chain holds all the history after the watermark of the full dump, so the check already finds each record that the store lacks after its own watermark. A lower watermark there comes from a revert after the backup.

**Versions.** A build that writes the version `0x06` refuses a dump of version `0x02`, `0x03`, `0x04` or `0x05` in `zoe backup` and `zoe restore`, with a message that asks for a new full dump in a new directory. The sealed form does not change: a sealed dump stays `ZOESDMP` `0x01` around a plain dump of version `0x06`.

## Amendment (ZOE-424): a chain that a revert made incomplete

Status: accepted. It changes no format: the watermark of the full dump tells what the backup needs.

A pack with a retention window moves an unreachable object out of the records. A chain that starts during the window does not hold the object. A revert of the pack (ADR 0066, section 3) gives the object back to the store, but no later dump of the chain holds it, because it is at or before the last tid of the full dump. A restore of that chain gives a store without the object.

**`zoe backup`.** The backup compares the watermark of the store with the watermark of the full dump. Only a revert lowers the watermark of a store. So a store with a lower watermark reverted a pack that ran before the full dump, and the chain does not hold what the revert gave back. The backup then fails with an error that names the backup directory and asks for a new full dump in a new directory. It writes nothing, and it fails also when the store has no transaction after the dumps. A chain that started before the pack holds the rows, and the watermark of its full dump is at or before the one that the revert gives back, so that chain goes on.

**`zoe verify --backup`.** A pack after the revert can raise the watermark of the store again, and the backup then goes on. The check reads the whole chain, so it is the complete check. It counts the current records of the store at or before the last tid of the full dump that the chain lacks, and gives them on a line of their own, which says that the chain is incomplete. They stay no difference, so the exit code does not change.

**A known limit.** The revert of a pack that removed nothing gives nothing back, and the chain lacks nothing. The backup refuses that chain too: the revert leaves no trace of the window in the store, and a dump holds no count of its rows. A new full dump costs less than a read of the whole chain in each backup after a revert.

The rule of the restore stays: it takes the higher of the watermarks of the full dump and of the last dump. The refusal keeps `zoe backup` from a last dump with a lower watermark than the full dump, and the restore does not depend on that.
