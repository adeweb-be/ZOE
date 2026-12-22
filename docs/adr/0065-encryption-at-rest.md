# 0065. Encryption at rest: sealed frames, sealed blob files and the keys of a store

Status: accepted. Card ZOE-325, a spike (finding: `docs/spikes/encryption-at-rest.md`; prototype: branch `spike/ZOE-325` at `418c98d2`). This record gives the design of the encryption at rest of N14 and the section of ZOE format 5 that it needs. It changes the data model (a flag of the frame, one `meta` row, the stored form of a blob file), a red zone. It adds keys of `<zoe>`, `zoe://`, `zoe.Storage`, `zoe serve` and of the tools, and an exception of the public Python API. It adds the subcommand `zoe rekey` to the command of ADR 0028 (an amendment). It changes the layout of a dump (an amendment of ADR 0030). It changes no wire message.

## Context

N14 asks for "optional AES-GCM encryption of records and blobs with the key from a file, the environment or a KMS", with "conformance green on an encrypted store; no plaintext record or blob on disk". The section "Record framing" of the specification says: "the frame is sealed with AES-256-GCM under a per-store data key, itself wrapped by a key from a file, the environment or a KMS; the tid and oid are the nonce material, so no two records share a nonce." The risk row "An encryption key is lost" makes the wrapping key the one secret that an operator keeps outside the cluster.

The human decided (plan of phase 7, #689):

- Q4, option (a): an encrypted store seals every frame of every key space, the write-ahead log, the blob files and the dumps. It refuses a text index. The key of a KMS comes from an external command.
- Q2, option (b): one format name for the phase, `ZOE format 5`, declares every new row and key space at once. This record gives the declarations of an encrypted store; ZOE-327 writes them, ZOE-337 and ZOE-338 build the mechanism.

The code before this record:

- Every frame is encoded in one function (`format::append_frame_payload`) and decoded in one (`format::decode_frame`). Header byte 1 holds the flags; ADR 0020 reserves the encrypted flag, and a build refuses a flag that it does not know with `Format`.
- The checksum (xxh3-64) covers the tag of the key space, the key, header bytes 0 to 23, the slots and the stored payload. A reader checks with the tag of the table that it reads.
- The entries of the write-ahead log hold the frames byte for byte, and the fold writes them into the tables as they are (ADR 0056).
- A blob file is the plain bytes of the blob. Its blob record holds the BLAKE3 hash and the size of the file. `sendBlob` streams it in chunks of 64 KiB.
- `ring` 0.17 is in the wheel and in the `zoe` binary already, through rustls (ADR 0055).
- A dump is the version `0x03` of ADR 0030 and ADR 0060.

The facts of the finding (prototype on `spike/ZOE-325`, on the reference machine):

- With every frame sealed and every blob file sealed in chunks, a scan of every file of the store folder finds none of 336 markers (pickles, users, descriptions, extensions, namespace values, blob bytes), and the same workload on a plain store shows each of them in `zoe.redb`, in `wal/` or in a blob file.
- ZODB's storage suites and test modules pass in the process on encrypted stores, except two examples of `blob_transaction.txt` that count the savepoint directories in `blob_dir/tmp` (section 8). Through `zoe serve`, ZEO's suites and the suites of the native client pass, except the tests of the shared blob directory, which an encrypted store refuses, and one test that compares the bytes of the blob file of the server with the blob. D10 says how the conformance run treats these tests.
- A wrong key, no key, and a key for a plain store each fail the open with an error, and give no data.
- The prototype keeps one data key and one nonce generator for the whole process. Over its probes (restores at the same tids, rows replaced under one key, pack, undo, reopens in one process), that one counter gave no nonce twice. The case across opens rests on the proof of section 4. The data key of each overlay (section 5) was not prototyped.
- A seal adds about 150 ns to the encode of a frame of 100 B, 220 ns at 1,000 B, and 0.085 ns for each byte above 10 KB (12 GB/s with VAES); the opening a little less. In `zodbshootout` in the process, the loads from the store per second fall by 4 to 8 % at 1 KB and by 27 to 34 % at 100 KB; the writes vary more with their syncs than with the seal.

## Decision

### 1. What a store seals, and what it does not protect

An encrypted store keeps the content of its files secret from a reader of the files who does not have the wrapping key: a stolen disk, a copy of the folder, a backup of the file system, a dump in a bucket. It seals:

- every frame of every key space: the records, the blob records, the transaction rows, the intent files, the sequence rows, the rows of the KV namespaces, the text deltas, and each later key space of frames (ADR 0064 adds the tags 10, 11 and 12, ADR 0066 the tags 13, 14 and 15). The entries of the write-ahead log hold these frames byte for byte, so they are sealed too;
- every blob file, in chunks (section 8);
- the spill files of a transaction (section 9);
- every dump (section 11).

It refuses a text index (section 10). Section 14 lists what stays plain.

It does not protect a running process: its memory, its swap, its core dumps, the ZEO port (TLS is the guard there), the admin port. It does not stop a writer of the files: a changed frame fails its checksum or its tag and gives an error, never data; but a frame that a writer copies back from an older copy of the store, under the same key, opens. Signed commits and a hash-chained log are out of scope (triage: Could).

It does not protect against a memory snapshot of a running writer that resumes twice, such as a snapshot of a virtual machine or a checkpoint of CRIU: both copies go on with one seed and one counter (section 4), so their seals repeat nonces with other inputs. The guide says to resume such a snapshot at most once, or to take it with no writer open.

### 2. The keys

- **The wrapping key** is 32 bytes that the operator keeps outside the store. Its text is 64 hexadecimal digits, or the standard base64 of the 32 bytes, 44 characters with the padding. ASCII white space before and after it is ignored. Any other text fails with `KeySource`, and the message never holds the text. `openssl rand -hex 32` makes one.
- **The key id** is the first 8 bytes of `blake3::derive_key("ZOE format 5 wrapping key id", wrapping key)`. It is not secret: error messages give it in hexadecimal, so an operator can tell which key a store needs.
- **The data key** is 32 random bytes from the random source of the system (`ring::rand::SystemRandom`), made at the creation of the store. It never leaves the process in plain bytes. The `meta` row `encryption` holds it, wrapped (section "What format 5 declares"): AES-256-GCM under the wrapping key, with a random nonce and the associated data `ZOE format 5 data key` followed by bytes 0 to 9 of the row.
- **The frame key** is `blake3::derive_key("ZOE format 5 frame key", data key)`, and **the blob key** `blake3::derive_key("ZOE format 5 blob key", data key)`. The data key itself seals nothing.

The writer, read-only, repairing and tables-only opens read the row `encryption` before any frame:

| The store | No key given | A key given |
| --- | --- | --- |
| no row `encryption` | opens, plain | fails with `NotEncrypted` |
| the row `encryption` | fails with `KeyRequired` | opens when the row opens under the key; fails with `WrongKey`, which names the key id of the row and the key id of the key given, when the two key ids differ; the rules of the row are below |

Two opens take no key:

- **`zoe migrate`** reads the row `format` before the row `encryption`. A store of format 5, encrypted or not, is current: the command reports it and reads no other row. A store of format 4 has no row `encryption`.
- **`zoe scrub`** opens without a key, the open of the tables alone included. It reads that the row `encryption` is there and opens no seal. Its repair folds the log by copy, with the checksum of each frame only. The walk accepts a frame with the flag `0x01` by its checksum and its flag. Any decode of a payload fails with `KeyRequired`. Section 12 gives what it checks.

**The row.** The open checks the row in this order. A length other than 70 bytes, a version other than `0x01` or an algorithm other than `0x01` fails with `Format`. A key id other than the key id of the key given fails with `WrongKey`. With the same key id, a tag that does not open is damage: the open fails with `Format`, and the message says that the row `encryption` is damaged, never `WrongKey`. A flipped bit in the key id reads as `WrongKey`, with a key id that no key has. The row is not a frame: it has no checksum, and `zoe scrub` does not read it. Only the dumps recover a store whose row is damaged: a restore with the wrapping key makes a new store (section 11).

A store is encrypted from its creation: an open that creates a store with a key writes the row in the backend write that writes `format`. No tool encrypts or decrypts a store in place. A restore of the dumps of a plain store into a new store with a key is the way to an encrypted store (section 11).

### 3. The seal of a frame

- The seal is AES-256-GCM under the frame key, from `ring`.
- The input of the seal is the payload as the codec gives it: compression comes first.
- The stored payload is the nonce (12 bytes), the cipher text (as long as the input), then the tag (16 bytes). Header bytes 16 to 19 hold the stored length: the length of the input plus 28.
- Header byte 1 is `0x01`. The slots of a sealed frame have the length 0: a later format that uses the slots says how they are sealed.
- The associated data is the tag of the key space (1 byte), the key, then header bytes 0 to 23. So the seal binds the frame to its key space, its key, its branch id, its previous serial, its codec and its length.
- The checksum is the checksum of every frame, over the stored bytes. So `zoe scrub` checks a sealed frame without the key.
- A read checks the checksum, then the flag, then opens the seal, then decodes the codec. A seal that does not open is the error of a damaged frame of the key space (`CorruptRecord`, `CorruptBlob`, `CorruptTxn`, `CorruptSequence`, `CorruptKv`, `CorruptText`): the open of the store checked the key, so a failed tag is damage. A flipped bit is found twice: by the checksum, and by the tag.
- In an encrypted store, a frame with the flag `0x00` is a damaged frame of its key space, never data: no frame reads as plain in an encrypted store. In a plain store, a frame with the flag `0x01` fails with `Format`.
- A deletion is a sealed empty payload: 28 stored bytes. The decoded empty pickle marks it, as today.
- The finish of a payload encoded before the finish (`Encoded`, the compression pool of `zoe serve`) seals it in the finish. Its frame then has another nonce than the frame of an inline encode, and its plain payload and its header are the same. `tests/encoded_payloads.rs` compares the opened payloads on an encrypted store.

### 4. The nonce, for every key space

The nonce of a frame does not come from its key. Each open of an encrypted store has one generator:

- At the open, the store draws a seed of 32 random bytes. A counter `n` starts at 0.
- Each seal takes the next `n`. Its generation is `g = n >> 24`, its index `i = n mod 2^24`.
- The nonce is the first 9 bytes of `blake3::keyed_hash(seed, g as 8 bytes little-endian)`, then `i` as 3 bytes big-endian.

The proof that no two frames under one data key share a nonce:

1. Within one open, two seals have two values of `n`. With one generation, they have one prefix and two indexes. With two generations, their prefixes are two outputs of a keyed hash, under a random key, of two different inputs: they are the same with a probability of 2^-72.
2. Across opens (a restart, a crash, a restore of a copy of the folder or of a disk snapshot, a copy of the store opened in another process), the seeds are independent, so the prefixes are independent random values of 72 bits.
3. So with `k` generations drawn over the life of a data key, the probability that two of them share a prefix is at most k²/2^73. Each open draws at least one generation, and each generation covers 2^24 seals (about 16.7 million). One million opens, each with fewer than 16.7 million seals, give at most 2^-33. The bound of NIST SP 800-38D for random nonces, 2^-32, holds up to about 1.48 million generations.
4. A seal never takes a nonce from the frame that it replaces or from the key of the frame. So every case of the card is a new seal with a new nonce:

| Key space (tag) | A new seal at | The case of the card |
| --- | --- | --- |
| `records` (1) | each commit, restore, undo and merge of the oid | a restore at the same tid as the source: a new seal, as every write |
| `blobs` (2) | each blob record that a commit, a restore or an undo writes | as `records` |
| `txns` (3) | each commit; each rewrite of a row by pack (`replace_txn`, the oid count) | a rewritten row is a new seal |
| intent files (4) | each intent file that a finish or a pack writes; a merge into an existing intent file | a new seal |
| `sequences` (5) | each reservation and each `restore_end` | a row replaced under one name: a new seal each time |
| `kv_ephemeral` (7) | each write of a key, each copy into an overlay | a row replaced under one key: a new seal each time |
| `kv_durable` (8) | each write of a key, each generation row | as `kv_ephemeral` |
| `text_deltas` (9) | each delta | as `records` |
| the tables of ADR 0064 (10, 11, 12) | each message, each consumer row, each part | a consumer row written again under its key: a new seal |
| `pack_window` (13) | each header that a pack writes, and each change of its state; each row that a pack moves into the window, as a new outer frame | a header under one pack tid written again after a revert, or set to reverting: a new seal each time. The frames inside a row are copies (point 5) |
| `pack_marks` (14) | each mark that a commit sets (op 11 of the log holds the same frame) | a mark set, cleared and set again with another tid in its payload: a new seal |
| `pack_kept` (15) | each kept row that a pack writes, as a new outer frame | a revision kept again under its key after a revert and a later pack: a new seal. The frames inside a row are copies (point 5) |

5. A copy of stored bytes is not a seal: the fold copies the frames of the log into the tables; a hard link of a blob file; a restore of a copy of the folder; a frame that the retention window or the kept revisions of ADR 0066 move. A pack copies such a frame byte for byte into the payload of a frame of `pack_window` or `pack_kept`, and a revert copies it back: it is never decoded and never sealed again. A copy gives the same cipher text under the same nonce for the same input and the same associated data, so it repeats no nonce with another input.
6. The `meta` rows are not frames. Of them, only the row `encryption` holds a seal, with a random nonce of 96 bits for each wrap; a store makes one wrap at its creation and one at each `zoe rekey`. Each store, each overlay of a fork (section 5) and each dump (section 11) adds a wrap under the same wrapping key. A wrapping key so makes far fewer than 2^32 wraps, the bound of NIST SP 800-38D for random nonces.

Section 5 gives the forks.

### 5. Forks (ADR 0063)

- A fork of an encrypted base is encrypted, and a fork of a plain base is plain. The overlay has a data key of its own, made at the creation of the fork and wrapped by the wrapping key that opened the base, in its own row `encryption`. So a frame of the overlay and a frame of its base under one key `(oid, tid)` are under two data keys.
- Each copy of data of the base into the overlay opens it with the data key of the base and seals it with the data key of the overlay, with a new nonce: the copy of a namespace, an undo across F, a blob file that the overlay takes from the base. A read through the overlay opens a frame of the base with the data key of the base.
- The open of a fork takes one key source, and that key opens the row of each level. A level whose row does not open under it fails the open with `WrongKey`, which names the folder of the level. `zoe rekey` changes the row of one folder: run it on each level.
- The branch id (header bytes 4 to 7) is part of the associated data. It is never nonce material, and its bytes keep the meaning that ADR 0063 gives them.

### 6. The key sources

A store takes its wrapping key from one source:

| Source | `<zoe>`, `zoe://`, `[storages.NAME]` and `<zoe-server>` | `zoe.Storage` | Command line | Environment |
| --- | --- | --- | --- | --- |
| a file | `encryption-key-file PATH` | `encryption_key_file` | `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` |
| a command | `encryption-key-command COMMAND` | `encryption_key_command` | `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` |
| the environment | none | none | none | `ZOE_ENCRYPTION_KEY`, the key text |

- A file or a command that the store names wins over the environment. Two sources of the store, or two of the environment, fail with `KeySource`. The key text itself is never a key of `<zoe>`, of `zoe://`, of a configuration file or of a command line.
- `ZOE_ENCRYPTION_KEY` applies to every store that the process opens and that names no source. A process that opens a plain store and an encrypted store gives the encrypted one a file or a command.
- **The file** holds the key text. The store reads it at each open. The store does not check its mode: a secret volume of Kubernetes mounts files with the mode `0644` by default. The guide says `0600`.
- **The command** prints the key text on its standard output. The store splits `COMMAND` on ASCII white space into a program and its arguments, with no shell and no quoting: a command that needs a shell is a script. It runs the command at each open of the store (once at the start of `zoe serve`), with the environment of the process, the standard input closed, the standard error of the process, and a timeout of 30 seconds, after which it kills the command. An exit status other than 0, a timeout, an output of more than 4 KiB, or an output that is not a key text fails the open with `KeySource`, whose message names the program and the status, never the output. The store overwrites the output with zeros after the parse. The command covers the command line of any KMS, for example `vault kv get -field=key secret/zoe`; a pipe of commands goes into a script. The command writes to the standard error of the process, so the diagnostics of a KMS tool reach the logs of the process. The guide says so, and says that a command must never print the key there.
- `zoe.Storage` and `<zoe>` resolve the source in Rust, in the open (`zoe_core::crypt::KeySource`), so every skin and every tool reads it the same way. The core takes the wrapping key in `Options`.
- **The tools.** `zoe verify`, `zoe pack`, `zoe backup`, `zoe restore`, `zoe convert`, `zoe export`, `zoe rename-class`, `zoe mcp`, `zoe fork`, `zoe rekey`, `zoe replay` and Loupe take the options and the variables. `zoe scrub`, `zoe migrate` and `zoe catalog rebuild-text` take no key: scrub opens no seal and migrate reads the row `format` first (section 2), and rebuild-text refuses an encrypted store (section 10). Amendment (ZOE-503): the library of Loupe takes the key (`Folder::open_with`), and its window takes none. So the window opens no encrypted store: the open fails with `KeyRequired`.
- **The errors** of the core are `KeyRequired`, `NotEncrypted`, `WrongKey { store, given }` (two key ids) and `KeySource(String)`. `zoe.Storage` raises `zoe.EncryptionKeyError`, a subclass of `ZODB.POSException.StorageError`, for each of them. `zoe serve` and the tools fail their start with the message, as a store that does not open.
- **The key stays out** of every log line, metric, trace, error message, dump and argument of a process. `python -m zoe.serve` passes the path of a file or the command, never the key; `ZOE_ENCRYPTION_KEY` reaches `zoe serve` through the environment, never through its arguments. The guide prefers a file or a command to the variable, because the environment of a process is readable by its user (`/proc/PID/environ`).

### 7. A new wrapping key: `zoe rekey`

`zoe rekey --path STORE` takes the current key from the usual sources and the new key from `--new-key-file PATH` (`ZOE_NEW_ENCRYPTION_KEY_FILE`), `--new-key-command COMMAND` (`ZOE_NEW_ENCRYPTION_KEY_COMMAND`) or the key text in `ZOE_NEW_ENCRYPTION_KEY`. It is a new subcommand of the command of ADR 0028, an amendment: the store is `--path` (`ZOE_PATH`), as in every subcommand, and each option has its `ZOE_*` twin. It takes the lock of the store, so a running server makes it fail with `Locked`. It opens the row `encryption` with the current key, wraps the same data key under the new key with a new random nonce, and writes the row in one backend write with a sync. No frame and no blob file changes. A crash leaves the old row or the new one.

`zoe rekey` changes the key that wraps the data key. It does not revoke a key that leaked: the data key stays the same, and the old row survives in the free pages of `zoe.redb` and in each copy of the folder. A holder of the old wrapping key and of such a copy still gets the data key, which opens every frame, the new ones too. The way after a leak is a new data key.

A dump keeps the key id of its time: a restore of an older dump needs the key that made it. The guide says to keep a wrapping key while a dump under it is kept. After a `zoe rekey`, `zoe backup` refuses to extend the chain of the old key: a new full dump starts in a new directory, as after a pack (section 11). A new data key is a restore of the dumps into a new store.

### 8. The blob files

- **The sealed blob file** (byte for byte in "What format 5 declares"): a header of 40 bytes (the magic `ZOEBLOB\x01` and a salt of 32 random bytes), the chunks, and a trailer of 32 bytes. A chunk seals at most 64 KiB of the blob with AES-256-GCM under the key of the file, `blake3::keyed_hash(blob key, salt)`, with the nonce `7 zero bytes, the index of the chunk as a u32 big-endian, 1 for the last chunk and 0 for the others`, and the header as associated data. Every chunk but the last holds 65,536 bytes of the blob; an empty blob has one last chunk of 0 bytes. The trailer is the BLAKE3 hash of every byte before it.
- **No nonce repeats**: each file has its own key from a random salt of 256 bits, and in one file the index and the last flag differ for each chunk. A file cut after a chunk has no last chunk, a chunk moved to another place fails its tag, and a file of another blob of the store fails the plain hash of the blob record.
- **The blob record keeps its form**: its payload is the BLAKE3 hash and the size of the plain blob, as ADR 0023 says, in a sealed frame. So a dump, `zoe verify` and an undo read the same fields.
- **A write** seals as the bytes come, so no plain byte of a blob reaches `blobs/`: a blob file of the core (`new_blob_file`: an upload of `zoe serve`, `zoe convert`, `zoe restore`) seals into `blobs/tmp/<n>.tmp`. `storeBlob` in the process copies the plain file that ZODB wrote into a blob file of the core, and keeps the plain file in the plain blob directory as the plain copy of the blob (below). `store_blob_at` and `restore_blob_at` take by rename a file that another program wrote into `blobs/tmp/`, in plain bytes: an encrypted store refuses them with `Protocol`, and the message names encryption at rest.
- **`max-blob-size`** counts the plain size of the blob, not the size of its sealed file.
- **A read** (`open_blob`, `sendBlob`) opens each chunk before it gives its bytes, and checks the plain size and hash of the blob record at the end. `sendBlob` keeps its two passes: the first opens every chunk and checks the hash, the second streams. A read of a range starts at the chunk that holds its first byte.
- **`zoe scrub`** checks a sealed blob file without the key: the magic, and the trailer over the stored bytes. On an encrypted store this check takes the place of the check of the size and the BLAKE3 hash of the blob record (the module docs of `crates/zoe-core/src/scrub/mod.rs`): they are in a sealed frame. The trailer hashes the file alone, and the associated data of a chunk is the header of its file. So neither binds the file to the oid and the tid of its blob record, and a sealed blob file that takes the place of another sealed blob file of the same store passes scrub. A read with the key finds it: the chunks open under the salt of the file, and the plain size and hash of the blob record then fail with `CorruptBlob`. `zoe verify` finds it too. Without the key, scrub cannot check the binding: the trailer does not carry it.
- **An undo** links the sealed file of the earlier blob record, as today: the file opens under its own salt.
- **The shared blob directory** is refused: ZEO's clients read and write its files themselves. `zoe serve --shared-blob-dir` on an encrypted store is a usage error, and `store_blob_shared` fails with `Protocol`.
- **ZODB in the process** needs files with plain bytes: `loadBlob` and `openCommittedBlobFile` give a path that ZODB opens, and ZODB writes uncommitted and savepoint blobs into `temporaryDirectory()`. An encrypted `zoe.Storage` has a plain blob directory outside the store folder:
  - `plain-blob-dir` (`ZOE_PLAIN_BLOB_DIR`, `zoe.Storage(plain_blob_dir=)`) names the directory in which the storage makes it. By default it is `$XDG_RUNTIME_DIR`, a file system in memory on most Linux systems. Without `plain-blob-dir` and without `$XDG_RUNTIME_DIR` (macOS, most containers), the open of an encrypted store that holds blob records fails, and the message names `plain-blob-dir`. A fork counts the blob records of its base. On a store without blob records, the first `temporaryDirectory()` fails the same way. The open refuses a directory that is the store folder or the blob directory, or that is inside one of them, and the message names `plain-blob-dir`. The guide says to put it on a file system in memory: on a disk, it puts plain blob bytes on that disk (section 14). `zoe.testing` names one for the encrypted stores of its layers.
  - The storage makes a new directory there with the mode `0700`, holds a `flock` on a lock file in it while it exists, and removes it at the drop of the storage, not at the close (the amendment below). A process that crashes leaves its directory. So the open of an encrypted `zoe.Storage` removes each directory that another storage made there and whose lock it can take.
  - `loadBlob` opens the sealed file into a plain copy there, once, and gives its path. `plain-blob-cache-size` (`ZOE_PLAIN_BLOB_CACHE_SIZE`, default 256 MiB) bounds the copies: the oldest go first. Eviction can remove a path that ZODB got and did not open yet, so it removes only the copies whose path no `loadBlob` gave in the last 60 seconds, and the copies can pass the bound for that time. A file that a reader holds open stays readable after its removal. A path that `Blob.committed()` gave and that the caller opens later than that can be gone; `Blob.open` calls `loadBlob` again and gets a new copy.
  - `temporaryDirectory()` is its subdirectory `tmp`. So ZODB writes the plain bytes of a new blob there, and `storeBlob` seals them into the store.
  - **Amendment (ZOE-338): ZODB's `loadblob_tmpstore` and `commit_from_wrong_partition` pass on every store.** The aim is the answer of the human on the card: "fix the tests, no skipping". The means are decisions of the orchestrator on the card, by the delegation of the human: the plain copy that `storeBlob` keeps, `loadBlob` and `openCommittedBlobFile` after `close`, `temporaryDirectory()` after `close`, `rename_or_copy_blob` in `storeBlob`, and the blob record that `loadBlob` finds before it gives a copy.
    - `storeBlob` keeps the plain file that it sealed as the plain copy of the blob at the tid of the commit, in the plain blob directory, under the bound and the 60 seconds of any copy. An abort removes it.
    - While the storage is open, `loadBlob` finds the blob record of the revision before it gives a copy. A revision that a pack removed raises `POSKeyError`, as on a plain store, and its copy goes, unless a `loadBlob` gave its path in the last 60 seconds. A revision that a mark keeps (ADR 0066) has its blob record, and loads.
    - `loadBlob` and `openCommittedBlobFile` work after `close`, as on ZODB's blob storages, where `loadBlob` reads only the blob directory. A plain store gives the path from its blob directory and its layout, without the store, and a missing file raises `POSKeyError`. An encrypted store gives a plain copy that its plain blob directory holds; without one, it raises `StorageError`, since a closed storage holds no key and no table. So the plain blob directory goes at the drop of the storage, not at the close. `temporaryDirectory()` works after `close` too, and gives the same directory: ZODB's `TmpStore.loadBlob` calls it. Every other call of a closed storage raises `StorageError`.
    - `storeBlob` takes the file as ZODB's blob storages take it: it moves the file into `temporaryDirectory()` with ZODB's `rename_or_copy_blob`, which copies the file when the rename fails and logs the copy on `ZODB.blob.copied`. Then the extension takes the file from there. A file of the store directory, or of the blob directory outside `tmp`, is refused before it moves, and a call that the extension refuses puts the file back. This holds on a plain store too.
  - Two examples of `ZODB/tests/blob_transaction.txt` (its lines 239 and 262) count the savepoint directories in `blob_dir/tmp` and find 0. Every other example passes. This is a decision of the human (Decisions, D2); D10 says how the conformance run treats them.
  - `zoe serve` needs no plain blob directory: `sendBlob` streams from the sealed file, and the client keeps its own blob cache.

### 9. The files beside the tables

- **The write-ahead log** holds the frames of the commits byte for byte, so its entries are sealed. The headers of its entries (tids, lengths, the ops and the keys) stay plain. The fold and the replay copy frames, and never open one.
- **The intent files** are frames: sealed.
- **The spill files** of a transaction (`staging/<n>.spill`) are never durable and the next open removes them. On an encrypted store, each spill file has a key of 32 random bytes that lives in the memory of its transaction only. Each spilled pickle is sealed with AES-256-GCM under it, with a counter as the nonce. The index in memory keeps the xxh3-64 hash of the plain pickle, as today. The spill file is not part of the format. Amendment (ZOE-502): a spill file also holds the values of the KV namespaces, the texts and the messages of the outbox that do not stay in memory. The store seals and hashes each of them as it does a pickle.
- **The temp files of an upload** are blob files: sealed from the first byte. A kill of the server during an upload leaves a sealed partial file, which the next open removes.
- `zoe.redb.new`, the lock file, `blobs/.layout` and `blobs/tmp/layout.tmp` hold no content.

### 10. The text index

An encrypted store has no text index: its `text/` would hold the plain words of the documents. The refusal is at four places (ZOE-338): the open of the native text index (`zoe-catalog`) starts none and makes no `text/`; the profile step of `ZoeTextIndex` (`zoe.plone.textindex`) raises `Unsupported`, so the site keeps ZCTextIndex; a text clause of `catalog_query` raises `Unsupported`; `zoe catalog rebuild-text` fails with 1 on an encrypted store, with a key or without one, and writes nothing. The core does not refuse a text delta: a text delta is a sealed frame. The catalog mirror lives in memory and stays. Amendment (ZOE-338): in the process, a text clause of `catalog_query` on an encrypted store gives the reason `unsupported`, and the search takes the Python path; through `zoe serve`, it fails with `Unsupported`.

Note (ADR 0071, section 9; ZOE-397): an encrypted store has no vector either, for the same reason: a vector is the meaning of its passage in plain bytes. The core refuses a put of vectors with `Unsupported` before any read and creates no table `vectors`, and every open of an encrypted store that holds the table fails with `Format`, whose message names the vectors and encryption at rest. The follower of the vectors does not start on an encrypted store.

### 11. The dumps (an amendment of ADR 0030)

`zoe backup` of an encrypted store writes sealed dumps, and only sealed dumps. The plain dump of ADR 0030, with its version (`0x04` today, with the marks and the kept revisions of ADR 0066), is the content of a sealed dump; it never reaches a file in plain bytes.

| Part | Bytes |
| --- | --- |
| magic | `ZOESDMP`, then the version `0x01`: 8 bytes |
| header | `after`, 8 bytes; `last`, 8 bytes (big-endian, as ADR 0030); the dump key, wrapped: 70 bytes in the form of the row `encryption`, with the associated data `ZOE sealed dump key` followed by bytes 0 to 9 of the wrapped key |
| chunks | the plain dump in chunks of at most 65,536 bytes, each sealed with AES-256-GCM under the dump key, with the nonce of a chunk of a blob file and the 94 bytes of the magic and the header as associated data |
| trailer | the BLAKE3 hash of every byte before it: 32 bytes |

- The dump key is 32 random bytes, one for each dump, wrapped under the wrapping key. So a restore needs the wrapping key only, never the data key of the store, and a dump is never under the key of a seal of the store.
- `after` and `last` stay plain, so a backup reads the names and the headers of earlier dumps as today. A chain holds one kind: a backup into a directory whose dumps are of the other kind fails.
- A chain holds one key id. `zoe backup` reads the key id of the wrapped dump key of the last dump, and refuses, and writes nothing, when it is not the key id of the key of the store. The message names both key ids and asks for a new full dump in a new directory, as after a pack. So a `zoe rekey` starts a new chain (section 7).
- `zoe restore` makes an encrypted store when it has a key, and a plain store without one. Sealed dumps without a key fail with `KeyRequired`. Plain dumps with a key give an encrypted store: the way from a plain store to an encrypted one.
- `zoe verify --backup` of sealed dumps needs the key. The trailer lets a check of a dump file run without the key.
- A change of the sealed form takes the next version of `ZOESDMP`; a change of the plain dump takes the next version of `ZOEDUMP`. Each reader reads only the versions that it writes, as ADR 0030 says.

### 12. The tools

| Tool | Key | What it does on an encrypted store |
| --- | --- | --- |
| `zoe scrub` | none | opens without a key (section 2). It checks the checksum and the flag of each frame, and the magic and the trailer of each blob file in the place of the size and the hash of its blob record (section 8). It walks the frames inside the payloads of `pack_window` and `pack_kept` (ADR 0066) on a plain store only; on an encrypted store it checks the outer frame alone. It opens no seal |
| `zoe verify` | needed | as today: it decodes the pickles, and checks each blob file against the plain size and hash of its blob record |
| `zoe pack` | needed | the mark reads the references of the pickles; a pack without garbage collection reads the newest record of each oid to tell a deletion |
| `zoe backup`, `zoe restore`, `zoe verify --backup` | needed | section 11 |
| `zoe convert` | to and from the store | from `Data.fs` with a key: an encrypted store; `--to-data-fs`: a plain `Data.fs`, the choice of the operator |
| `zoe export` | needed | it decodes the pickles; its Parquet file is plain, the choice of the operator (section 14) |
| `zoe rename-class` | needed | it decodes the current records, and seals each changed record as a commit does |
| `zoe replay` | needed | `TID` works; `--conflict` has no file of records on an encrypted store (ADR 0068, section 4) |
| `zoe catalog rebuild-text` | none | refused: an encrypted store has no text index (section 10) |
| `zoe migrate` | none | it reads the row `format` first: a store of format 5, encrypted or not, is current (section 2) |
| `zoe rekey` | the current and the new | section 7 |
| `zoe fork`, `zoe mcp` | needed | they open the store |
| Loupe | needed | it opens the store, and writes no reverse index (D8). Amendment (ZOE-503): only the library takes the key, not the window (section 6) |

### 13. The feed (ADR 0062)

The feed of an encrypted store gives the same messages as the feed of a plain store: the tid, the user, the description, the extension, the oids and their classes. Encryption at rest protects the files, not a running server: the ZEO port gives the pickles themselves to each client. The admin port stays on a private address (ADR 0062, section 12), and the guide says that it carries the users and the descriptions in plain.

### 14. What stays plain

In the store folder, readable without the key:

- the keys of every table: the oids, the tids and so the time of each commit, the names of the sequences, the names and the keys of the KV namespaces, the catalog, index id and rid of each text delta, and the keys of the tables of ADR 0064 (topics, names of consumers, kinds and names of derivations). The guide says: never put a secret or a personal identifier in the key of a namespace;
- the keys of the tables of ADR 0066: the pack tid P of each window; inside the key of each row of `pack_window`, the key that the row had in its key space (an oid and a tid, a tid, or the key of a text delta or of a mark); the owner of each mark, in the keys of `pack_marks` and in ops 11 and 12 of the log;
- the transaction index (`txn_oids`: the oids of each transaction), `kv_expiry` (the expiry of each ephemeral key), `text_txn`;
- the `meta` rows, the row `encryption` included (wrapped);
- the frame headers: the version, the flag, the codec (compressed or not), the branch id, the previous serial, the lengths. So the size of each record and of each blob is visible, a deletion is a payload of 28 bytes, and with `compression zstd` the size of a record depends on its content;
- the layout of the blob tree (an oid and a tid for each file) and the size of each blob file;
- the headers of the entries of the write-ahead log.

Outside the store folder, plain, named by the guide:

- the plain blob directory of an encrypted `zoe.Storage` (section 8). On a file system in memory its bytes stay in memory and in the swap. A `plain-blob-dir` on a disk puts plain blob bytes on that disk, and a crash leaves them there until the next open removes the directory;
- the client caches: the cache file and the blob cache of `zoe.zeo.ClientStorage` and of `ZEO.ClientStorage` hold pickles and blobs in plain bytes, on the client machine. Without a cache file, the cache is in memory;
- the resolution log (`resolution-log`), which an encrypted store allows: the users and the descriptions of two transactions, and up to 20 keys of a merged dict or bucket, in each line;
- a `Data.fs` that `zoe convert --to-data-fs` writes;
- the Parquet file of `zoe export`: the values of the attributes that it names, the choice of the operator;
- the memory, the swap and the core dumps of each process that holds the key.

Two files are never written for an encrypted store: the reverse index of Loupe, which gives the reference graph that the sealed pickles hold (D8), and the file of the records of conflicts of ADR 0068, which holds pickles (section 15).

### 15. Constraints on the other records

- **ADR 0063 (forks)**: section 5. The row `fork_base_txn` is an xxh3-64 hash, without a key, of the user, the description and the extension of the transaction row of the base at F. On an encrypted base it lets a guess of these texts be checked (Decisions, D9).
- **ADR 0064 (the outbox and the derivations)**: each of its tables holds frames, so each is sealed by section 3 with no new declaration, and its keys hold no content. A consumer row and a part written again under one key take a new nonce (section 4).
- **ADR 0066 (pack safety)**: its tables hold frames (tags 13, 14 and 15), each sealed by section 3 with no new declaration; a key of them written again with another payload takes a new nonce (section 4). A frame that the retention window or the kept revisions move is copied byte for byte: never decoded, never sealed again. The outer frames of tags 13 and 15 are sealed as any frame, and the frames inside their payloads stay as they were stored, sealed already. A frame inside stays checked and opened under its first tag and key. A seal never takes a nonce that it read. A revert puts back the same bytes. `zoe scrub` walks the frames inside those payloads on a plain store only; on an encrypted store it checks the outer frame by its checksum and its flag and opens no seal. Section 14 lists the keys of these tables, which stay plain.
- **ADR 0068 (replay)**: it refuses the file of the records of conflicts on an encrypted store: `zoe serve --conflict-log` on an encrypted store, and `zoe.Storage` with `conflict_log` and a key, fail at the start with a usage error, because a record holds the pickles of a refused save in plain bytes. The read sets stay: they are in the transaction row, a sealed frame. The resolution log stays allowed, with its plain texts and BTree keys (section 14).
- **ZOE-329 (`zoe scrub`)**: sections 2 and 12.

### 16. The cards

- **ZOE-327** writes the declarations of "What format 5 declares", with the refusals of a build without the mechanism. It builds no seal and adds no crypto dependency (ADR 0067).
- **ZOE-337** seals the frames, reads the keys, commits the known-answer vector with the script that computed it, and adds `zoe rekey` with the amendment of ADR 0028 (section 7).
- **ZOE-338** seals the blob files and the dumps, refuses the text index, and runs the conformance suites on encrypted stores as D10 says. Its fence gains `crates/zoe-py/src/storage/**`, `python/zoedb/src/zoe/storage.py`, `config.py` and `component.xml`, for `plain-blob-dir` and `plain-blob-cache-size`; and `crates/zoe-loupe/src/inbound.rs` and `apps/loupe/src-tauri/src/inbound.rs`, for D8.

## Consequences

- An encrypted store is N14. A plain store keeps its bytes: the encode and the decode of a frame test one flag.
- A sealed frame is 28 bytes longer. A sealed blob file is longer than its blob by 72 bytes, plus 16 bytes for each chunk of 64 KiB or less.
- An encrypted store gives 4 to 8 % fewer loads per second at 1 KB and about a third fewer at 100 KB, in the process. A commit takes about 0.2 µs more for each frame of 1 KB, which the sync hides.
- In the process, a blob costs one more copy at `storeBlob` (the seal, in place of a rename) and one plain copy at its first `loadBlob`.
- A lost wrapping key loses the store and every dump under it. The guide makes the key the one secret that an operator keeps, outside the cluster, with its dumps under another protection.
- No new crate: `ring` and `blake3` are in the wheel and in the binary already.
- The invariants of `zoe-core` get: every frame of an encrypted store is sealed; a nonce never comes from a key; the checksum covers the stored bytes; an encrypted store never reads a plain frame; a key never reaches a log line, an error or a file.

## Alternatives

- **The tid and the oid as the nonce**, as the specification says. A key of `records` is 16 bytes and a nonce 12; the other key spaces have other keys; a row replaced under one key (`sequences`, the namespaces, a transaction row that pack rewrites) would repeat its nonce with another input; a fork writes frames under keys of its base. Not taken.
- **A durable counter** in `meta`. A restore of a copy of the folder, or of a disk snapshot, rewinds it, and the next seals repeat nonces with other inputs. Not taken.
- **96 random bits for each frame.** The bound is n²/2^97: 2^-33 at 2^32 frames, which a busy store reaches over its life, and a call to the random source for each frame. The counter of section 4 draws random bits once for each 2^24 frames. Not taken.
- **AES-GCM-SIV or XChaCha20-Poly1305**, which tolerate a repeated or a random nonce better. `ring` has neither, N14 names AES-GCM, and section 4 needs neither.
- **The crate `aes-gcm` of RustCrypto** (audited by NCC Group, no finding). It adds crates to the wheel and to the binary; `ring` is there already, with assembly for AES-NI and for the Arm crypto extensions.
- **A seal of each page of `zoe.redb`** in the `Vfs`, as SQLCipher does. It seals the keys too, but redb rewrites its pages in place, so each page needs a counter of its own and a new layer under the crash rules of redb and of the log. Not taken.
- **The hash of the stored bytes in the blob record**, or the salt of the file in it. It lets the first pass of `sendBlob` skip the opening of the chunks, and changes the payload of a blob record (Decisions, D4).
- **The disk encryption of the system** (LUKS, FileVault). It protects a stolen disk, not a copied folder, a backup of the file system or a dump. The guide recommends it in addition.
- **An encrypted text index.** Q4 leaves it out.

## Decisions

The human takes these at the acceptance of this record. Each gives the options and the recommendation; this draft is written with the recommendations.

- **D1. The nonce.** (a) a counter of 24 bits under a random prefix of 72 bits for each open (section 4); (b) 96 random bits for each frame; (c) a durable counter. Recommendation: (a).
- **D2. The blobs of ZODB in the process.** (a) the plain blob directory outside the store folder, in memory by default; the run of the conformance suite on encrypted stores expects the two examples of `blob_transaction.txt` to fail, against the invariant "a conformance test never changes for an encrypted store" of ZOE-338 (D10); (b) `temporaryDirectory()` stays `blobs/tmp/` of the store: the suite passes whole, but ZODB writes the plain bytes of each new blob and of each savepoint to the disk of the store before the seal, and a crash leaves them there. Recommendation: (a), because (b) puts plain blob bytes on the disk that the encryption protects.
- **D3. The key sources and their names** (section 6): the keys `encryption-key-file` and `encryption-key-command`, the variable `ZOE_ENCRYPTION_KEY` for every store without a source, the two forms of the key text, the command without a shell. Recommendation: as section 6.
- **D4. The payload of a blob record.** (a) unchanged: the hash and the size of the plain blob, sealed; (b) add the salt of the file (72 bytes), so the first pass of `sendBlob` checks the trailer and the salt without opening the chunks. Recommendation: (a): the opening of every chunk costs less than the read of the file.
- **D5. The change of the wrapping key.** (a) `zoe rekey --path STORE`, offline under the lock of the store; (b) `zoe admin rekey` through the admin port of a running server. Recommendation: (a): the admin calls of ADR 0062 act on a running server, and the change of one row needs none.
- **D6. The Python error.** (a) `zoe.EncryptionKeyError(StorageError)` for the four errors of the key; (b) `StorageError` with a message. Recommendation: (a).
- **D7. The feed of an encrypted store.** (a) the same messages (section 13); (b) messages without the user, the description and the extension; (c) no feed. Recommendation: (a).
- **D8. The reverse index of Loupe on an encrypted store.** The window of Loupe keeps the index in the file `loupe-index/references` of the store folder (`crates/zoe-loupe/src/inbound.rs`). The file holds a tid, the pack watermark, the object count and pairs of oids, no pickle bytes. But each pair says that one object refers to another: the pairs give the reference graph that the sealed pickles hold, which section 14 does not leave plain. (a) Loupe writes no index file for an encrypted store: the inbound panel builds the index in memory at each open of the window; (b) the file as on a plain store, named by the guide. Recommendation: (a). ZOE-338 does it (section 16).
- **D9. The row `fork_base_txn` of a fork of an encrypted base.** (a) keep it: one transaction, and the guess needs the other texts of the row; (b) compute it over the stored frame of the row of the base, a change of ADR 0063. Recommendation: (a).
- **D10. The conformance suites on an encrypted store (G4).** `ZOE_TEST_ENCRYPTION=1 just conformance` treats the tests that an encrypted store cannot pass so:
  - **On plain stores only.** An encrypted store refuses `zoe serve --shared-blob-dir`, and so a client with `shared_blob_dir` (section 8): the clients of a shared blob directory read its files in place, and a sealed file is not the blob. So the layers and the tests that use a shared blob directory run on plain stores only: 19 tests of ZEO's suites (`BlobWritableCacheTests`, `ClientStorageSharedBlobsBlobUndoTests` and the doctests of ZODB's blob suite with shared blobs) and 3 tests of the blob suite of the native client. ZEO's `checkStoreAndLoadBlob` runs on plain stores only too: it reads the blob file of the server and compares its bytes with the blob.
  - **Expected failures.** The two examples of `ZODB/tests/blob_transaction.txt` that D2(a) fails, at its lines 239 and 262, go on a named list of expected failures of the encrypted run. The reason of each: it counts the savepoint directories in `blob_dir/tmp` and finds 0, because `temporaryDirectory()` is in the plain blob directory (section 8).
  - Every other test of the suites runs on an encrypted store and passes.

  This narrows G4: "conformance green on an encrypted store" means green except this list. It narrows in the same way the harness line "Encrypted store" of the specification, and the acceptance test of ZOE-338 with its invariant "a conformance test never changes for an encrypted store". The card of ZOE-338 records it. The finding counts these tests by suite and names their classes, not each test: the build of ZOE-338 gives the list by test id, and the review of its pull request accepts it.

## What format 5 declares

Numbers in `meta` are big-endian, as the other rows of `meta`; the fields of a frame header are little-endian (ADR 0020). No new table and no new tag. The strings of the derivations and of the associated data are ASCII, without a terminator.

| Name | Key | Value, byte for byte | Tag, flag | When it comes to exist | A build without encryption |
| --- | --- | --- | --- | --- | --- |
| `meta` `encryption`: the wrapped data key | the UTF-8 text `encryption` | 70 bytes: byte 0, the version of the row, `0x01`; byte 1, the algorithm, `0x01` for AES-256-GCM; bytes 2 to 9, the key id of the wrapping key, the first 8 bytes of `blake3::derive_key("ZOE format 5 wrapping key id", wrapping key)`; bytes 10 to 21, the nonce, 12 random bytes; bytes 22 to 53, the data key sealed with AES-256-GCM under the wrapping key; bytes 54 to 69, the tag. The associated data is the 21 bytes `ZOE format 5 data key`, then bytes 0 to 9 of the row | not a frame | in the backend write that creates the store with a key, with the row `format`; changed only by `zoe rekey`, which keeps bytes 0 and 1 | every open (writer, read-only, repairing, tables only) fails with `Format`, and the message names encryption at rest; `zoe migrate` reads the row `format` first and reports a store of format 5 as current |
| the sealed flag of a frame | header byte 1 of every frame | `0x01`: the payload is sealed. Every other bit of the byte stays reserved | the checksum covers it, as before | in every frame of a store with the row `encryption`, in its tables, in its log and in its intent files | the store is refused at the row `encryption`; in a store without the row, a frame with the flag is `Format`, never data |
| the stored form of a sealed frame | the key of its key space, unchanged | header: byte 0 the version `0x01`; byte 1 `0x01`; byte 2 the codec of the plain payload; byte 3 `0`; bytes 4 to 7 the branch id; bytes 8 to 15 the previous serial; bytes 16 to 19 the stored payload length, the length of the codec payload plus 28; bytes 20 and 21 the slot length, `0`; bytes 22 and 23 `0`; bytes 24 to 31 the xxh3-64 checksum over the tag, the key, header bytes 0 to 23 and the stored payload. Stored payload: the nonce (12 bytes: 9 bytes of prefix, then a counter of 3 bytes big-endian, section 4), the codec payload sealed with AES-256-GCM under the frame key `blake3::derive_key("ZOE format 5 frame key", data key)`, then the tag (16 bytes). The associated data is the tag of the key space (1 byte), the key, then header bytes 0 to 23 | the tags 1 to 5 and 7 to 15 (ADR 0064 takes 10 to 12, ADR 0066 takes 13 to 15), and every later tag; flag `0x01` | at each seal | as the flag |
| the sealed blob file | the BushyLayout path of `(oid, tid)` and the temp names of `blobs/tmp/`, unchanged | bytes 0 to 7, the magic `ZOEBLOB` then `0x01`; bytes 8 to 39, the salt, 32 random bytes; then the chunks: chunk `i` is up to 65,536 bytes of the blob sealed with AES-256-GCM, then its tag (16 bytes); every chunk but the last holds 65,536 bytes of the blob, the last holds 0 to 65,536, and a blob has at least one chunk; the key of the file is `blake3::keyed_hash(blob key, salt)`, with the blob key `blake3::derive_key("ZOE format 5 blob key", data key)`; the nonce of chunk `i` is 7 zero bytes, `i` as a `u32` big-endian, then `0x01` for the last chunk and `0x00` for the others; the associated data of each chunk is bytes 0 to 39. Then the trailer: the BLAKE3 hash of bytes 0 to the end of the last tag, 32 bytes. The file of a blob of P bytes holds 72 + P + 16 × max(1, ⌈P / 65,536⌉) bytes | not a frame; its blob record is a sealed frame of tag 2 whose payload keeps the form of ADR 0023: the BLAKE3 hash (32 bytes) and the size (8 bytes, little-endian) of the plain blob | each blob file of a store with the row `encryption`, from the first byte written into `blobs/tmp/` | the store is refused at the row `encryption` |

A store of format 4 that `zoe migrate` moves to format 5 gets no row `encryption` and keeps the flag 0 in every frame: format 4 has no encrypted store. A new store of format 5 has the row only when it is created with a key. A build of format 5 before ZOE-337 refuses a store with the row, and a frame with the flag, as the last column says. ZOE-337 removes these refusals and seals the frames; until ZOE-338, an encrypted store refuses a blob with `Format`, and the message names the sealed blob files. ZOE-338 writes and reads them.

The other sections of format 5 give each new frame the flag 0, and in a store with the row `encryption` the flag `0x01` and the sealed form above. The payload sizes that they give are sizes before the seal: a sealed frame is 28 bytes longer.

**A known-answer vector.** ZOE-337 commits one test vector, with the script that computed it, computed from the construction of this record and not by the code under test: fixed values for the wrapping key, the data key, the nonce of the row, the seed of the nonces and the salt of each blob file; and the expected bytes of the row `encryption`, of one sealed frame, and of the sealed blob files of blobs of 0 and of 65,537 bytes. ZOE-337 and ZOE-338 test bytes against it, not only round trips.

The sealed dump (section 11) is not part of the format of a store: it is the version `0x01` of `ZOESDMP`, an amendment of ADR 0030. The spill files (section 9) are never durable and are not part of the format.

## Amendment (ZOE-377): a restore under a new key

Status: accepted. It amends sections 7 and 11, and the command of ADR 0028.

After a leak of a wrapping key, the way to a new data key is a restore of the sealed dumps into a new store (section 7). Without this amendment, `zoe restore` opens the dumps with the key that sealed them and wraps the data key of the new store under that same key. So the leaked key wraps the new data key first. `zoe rekey` then wraps it under the new key, but the old row stays in the free pages of `zoe.redb` until a compaction, and a holder of the leaked key and of a copy of the folder gets the new data key.

- `zoe restore` takes a second key, the key of the new store, from `--new-key-file PATH` (`ZOE_NEW_ENCRYPTION_KEY_FILE`), `--new-key-command COMMAND` (`ZOE_NEW_ENCRYPTION_KEY_COMMAND`) or the key text in `ZOE_NEW_ENCRYPTION_KEY`, as `zoe rekey` takes its new key (section 7). The key options of `cli::KeyArgs` (`--encryption-key-file`, `--encryption-key-command` and their variables) stay the key of the dumps.
- With a new key, the new store is encrypted, and its new data key is wrapped under the new key only: the restore never wraps a key of the new store under the key of the dumps. The key of the dumps opens the dump keys and nothing else. Without a new key, the restore stays as section 11 gives it: the key seals the new store.
- The table of the keys:

  | Dumps | `--encryption-key-*` | `--new-key-*` | New store |
  | --- | --- | --- | --- |
  | sealed | key A | key B | encrypted under B |
  | sealed | key A | none | encrypted under A (section 11) |
  | sealed | none | any | fails with `KeyRequired` |
  | plain | none | key B | encrypted under B |
  | plain | key A | none | encrypted under A (section 11) |
  | plain | key A | key B | refused: a key of the dumps for plain dumps |
  | plain | none | none | plain (ADR 0030) |

- The refusals come before any write, so a refused restore makes nothing at the target, as ADR 0030 says: a wrong key of the dumps is `WrongKey`, which names the key ids, and the key of plain dumps with a new key fails with 1 and a message that says that the dumps are plain. A new key equal to the key of the dumps is accepted: the restore is then the restore of section 11. Both new key options together are a usage error, as for `zoe rekey`.
- `zoe_convert::restore_with` keeps its signature. A new function takes the key of the dumps and the key of the new store apart. The Python API has no restore, so it does not change.
- The guide ("A new wrapping key") says to restore with the old key as the key of the dumps and the new key as `--new-key-*`, and then to destroy the old key, the old folder and its copies.

Acceptance tests: a restore of sealed dumps with a dump key A and a store key B gives a store that opens with B and not with A, with the same records, blobs, marks and deltas as the dumps; a scan of the bytes of the `zoe.redb` of the new store finds no row wrapped under A (no key id of A); a wrong dump key fails with `WrongKey` and creates nothing.
