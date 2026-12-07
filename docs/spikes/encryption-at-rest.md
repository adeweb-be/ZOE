# Finding: encryption at rest, sealed frames and sealed blob files

Card ZOE-325; requirement N14, the section "Record framing: checksums, compression, encryption" of the specification, the flags byte of the frame (ADR 0020), the risk row "An encryption key is lost", "Backup and point-in-time recovery", ADR 0063 (a fork of an encrypted base), ADR 0062 (the feed), and the rows Q2 and Q4 of the plan of phase 7. The prototype and its scripts are on the branch `spike/ZOE-325` at [`418c98d2`](https://github.com/adeweb-be/ZOE/tree/418c98d21d1b999ef73699944dc07cb8246d7b51), not for merge. The decision that follows is ADR 0065 (proposed). It ends with the section "What format 5 declares".

**Verdict.** Encryption at rest fits in the two functions that encode and decode a frame, plus a stored form of the blob file. Each frame of an encrypted store is sealed with AES-256-GCM after its codec and under its checksum: the checksum still covers the stored bytes, so `zoe scrub` needs no key, and the write-ahead log, which holds the frames byte for byte, is sealed with no code of its own. The tid and the oid cannot be the nonce: a key has 16 bytes, other key spaces have other keys, and rows are replaced under one key. A random prefix of 72 bits for each open and a counter of 24 bits give every seal its own nonce, also after a restore of a copy of the folder. A blob file is sealed in chunks of 64 KiB under a key of its own. ZODB in the process needs plain blob files: an encrypted `zoe.Storage` keeps them in a directory outside the store folder, in memory by default, and two examples of ZODB's blob doctest then count 0 savepoint directories in `blob_dir/tmp`. `ring` is in the wheel and in the binary already.

**The numbers, in short.**

- **The scan.** After a workload of 200 objects, 5 blobs, users, descriptions, extensions, namespace values, an undo, a pack, a reopen and a copy, a scan of every file of the store folder finds 0 of 336 markers on encrypted stores. On plain stores the same scan finds every kind: the pickles, the users, the descriptions, the extensions and the namespace values in `zoe.redb` and in `wal/`, and each blob in its file.
- **The suites.** In the process, on encrypted stores: 35 of the 36 tests of `test_zodb_suites.py` pass (ZODB's storage suites, its blob suite and its test modules on the default storage); the blob suite fails on two examples of its doctest that count savepoint directories in `blob_dir/tmp`. Through `zoe serve` on encrypted stores, ZEO's suites and the storage and blob suites of the native client pass, except 22 tests of the shared blob directory, which an encrypted store refuses, and `checkStoreAndLoadBlob`, which compares the bytes of the blob file of the server with the blob.
- **The keys.** A wrong key, no key, and a key for a plain store each fail the open with their error and give no data.
- **The nonces.** 489 sealed frames of two stores under one data key, and every seal of the conformance runs (a check in the prototype panics on a repeated nonce): no nonce twice. The prototype has one data key and one nonce generator for each process, so the probe tests one counter; the case across opens rests on the proof.
- **The cost.** A seal adds about 150 ns to the encode of a frame of 100 B, 220 ns at 1,000 B, and 0.085 ns for each byte above 10 KB (12 GB/s); the opening a little less. In `zodbshootout` in the process, the loads from the store per second fall by 4 to 8 % at 1 KB and by 27 to 34 % at 100 KB. The writes vary more with their syncs than with the seal.

## Question

The card asks eight questions: the nonce of each key space and its proof; what the seal covers and where its tag goes; the data key, its wrap and the key sources; the blob files; the bytes outside the tables; what `ZOE format 5` declares; the cost on the reference machine; and the crate. Sections 1 to 8 below answer them in that order.

## Method

- **Code.** `main` at `b9fd2f03`. The prototype adds `crates/zoe-core/src/crypt/mod.rs` (the wrapping key, the row `encryption`, the frame key and the blob key, the nonces, the seal and the opening of a frame, the sealer and the opener of a blob file), the seal in the encode of a frame and the opening in its decode (`format/mod.rs`), the row at the creation and its check at the open (`redb/mod.rs`), the sealed blob files (`blob/mod.rs`, `blob/file.rs`), and the plain copies of the blobs for ZODB in the process (`crates/zoe-py/src/storage/`). It takes the key from the file that `SPIKE_ENCRYPTION_KEY_FILE` names, and keeps one data key for each process: a spike, not the design of the key sources.
- **The keys** are made at run time, 32 random bytes in hexadecimal, in files under the work directory of the card, outside the repository. No key, wrapped or not, appears in a log or an output: the outputs give key ids only.
- **The scan.** `crates/zoe-py/encryption_spike_scripts/workload.py` runs, through `zoe.Storage` on CPython 3.13, a workload whose every pickle, user, description, extension, namespace value and blob holds a marker of its own: 200 objects, 5 blobs of 10 B to 1 MB, 20 transactions with their texts, 50 durable and 20 ephemeral namespace values, a sequence, an undo, a pack, a reopen, then a copy of the store by `copyTransactionsFrom`. Then it reads every file of the two store folders, `zoe.redb`, `wal/` and the blob tree included, and searches each marker as a byte string. It ran on plain stores and on encrypted ones.
- **The keys check.** `crates/zoe-py/encryption_spike_scripts/keys_check.py` opens an encrypted store with its key, with another key and with none, and a plain store with a key and with none, each in a child process.
- **The nonces.** `crates/zoe-core/tests/encryption_spike.rs` reads every frame of the tables of the two encrypted stores of the scan (one data key) and fails when two different frames share a nonce. With `SPIKE_ENCRYPTION_NONCE_CHECK`, the prototype keeps every nonce that it gives and panics at a repeat; the conformance runs set it.
- **The suites.** `zoedb/tests/conformance`: `test_zodb_suites.py` in the process, then `test_zeo_suites.py`, `test_native_storage_suites.py` and `test_native_blob_suites.py` through `zoe serve`, on CPython 3.13, with every store encrypted.
- **The cost.** `measure_the_seal_of_a_frame`, in release: the encode and the decode of frames of 100 B to 1 MB, plain and sealed, and the set-up of the keys of a store. Then `just bench run --storage zoe --quick` with the cells of 1 KB at 1 and 16 threads and of 100 KB at 1 thread, 5 values each, two runs without the key and two with it, alternated, through the same build. The cell of 100 KB at 16 threads writes about 8 GB for each value, too slow for the spike: it did not run.
- **The crate.** `cargo tree` of `zoe-py` and `zoe-server`, and the advisories and audits of `ring` and of `aes-gcm`.
- **The machine.** Linux x86-64, Intel Core Ultra 7 155H (22 CPUs, AES-NI, VAES and VPCLMULQDQ), 30 GiB, ext4 on an SSD. Other builders used the machine; each measure ran under the lock of the heavy commands.
- **The code read**: `format/`, `blob/`, `wal/`, `redb/`, `commit/stage.rs`, `pack/`, `merge/mod.rs` (the resolution log), `crates/zoe-py/src/storage/`, ADR 0020, ADR 0023, ADR 0030, ADR 0056, ADR 0060, ADR 0062, ADR 0063, the draft of ADR 0064, and ZODB's `blob.py` and `blob_transaction.txt`.

## Findings

### 1. The nonce of each key space, and its proof

The specification makes the tid and the oid the nonce material. That cannot hold:

- a nonce of GCM is 12 bytes, and the key `(oid, tid)` 16;
- the other key spaces have other keys: 8 bytes for a transaction row and an intent file, a name for a sequence, up to 1,280 bytes for a namespace row, a key of its own for a text delta;
- `sequences`, `kv_durable`, `kv_ephemeral` and the generation rows replace a row under one key, and pack rewrites a transaction row under its tid. A nonce from the key repeats there with another input, which breaks GCM: two inputs under one nonce give the XOR of the two inputs, and the authentication key of GCM;
- an overlay of a fork commits frames under keys `(oid, tid)` that its base holds (ADR 0063, section 11).

So the nonce does not come from the key. The prototype draws a seed of 32 random bytes at each open. The nonce of the seal number `n` of the open is the first 9 bytes of the BLAKE3 keyed hash of `n >> 24` under the seed, then `n mod 2^24` on 3 bytes. ADR 0065, section 4, gives the proof and its table for each key space: within one open the counter differs; across opens the prefixes are independent random values of 72 bits; with `k` generations over the life of a data key the probability of a repeat is at most k²/2^73, 2^-33 for a million opens. Every write of a frame is a new seal, so a restore at the same tid, a replaced row, a rewritten transaction row and a copy into an overlay each take a new nonce. A copy of stored bytes (the fold, a move into a retention window and back, a hard link of a blob file) is not a seal: same nonce, same input, same associated data.

A durable counter fails after a restore of a copy of the folder or of a snapshot of the disk: the counter goes back, and the next seals repeat nonces with other inputs. 96 random bits for each frame reach the bound of NIST SP 800-38D (2^-32) at about 2^32 frames, which a busy store writes over its life.

The probe found no repeat: 489 sealed frames in the tables of the two stores of the scan, which share one data key (the store and its copy by `copyTransactionsFrom`, a restore at the same tids), and every seal of the conformance runs, which the check of the prototype watched. The prototype keeps one data key and one generator for the whole process, so its reopens go on with the same seed and counter: the probe shows that one counter gives no nonce twice. The case across opens, with a new seed for each, rests on the proof of ADR 0065, section 4. The data key of each overlay of a fork was not prototyped.

| Key space | Frames of the probe | Sealed |
| --- | --- | --- |
| `records` | 414 | 414 |
| `txns` | 42 | 42 |
| `kv_ephemeral` | 20 | 20 |
| `blobs` | 10 | 10 |
| `kv_durable` | 2 | 2 |
| `sequences` | 1 | 1 |

The intent files and the entries of the log are not in the tables: the intent files went at the end of their finish, and the log holds copies of the frames of the tables.

### 2. What the seal covers, and where its tag goes

The prototype seals in `append_frame_payload` and opens in `decode_frame`: every frame of every key space passes there, so the prototype has no other place to change. The input of the seal is the payload after the codec, so compression comes first. The stored payload is the nonce, the cipher text and the tag; the header says the stored length (the input plus 28 bytes) and the flag `0x01`. The associated data is the tag of the key space, the key and header bytes 0 to 23. The checksum is unchanged: xxh3-64 over the tag, the key, the header and the stored payload. So:

- `zoe scrub` and the bit-flip harness check a sealed frame without the key: a flipped bit fails the checksum first, and the tag after it;
- a sealed frame moved under another key or into another key space fails its checksum, then its tag;
- the fold copies sealed frames and never opens one.

In an encrypted store a frame with the flag 0 is a damaged frame, never data, so no writer of the files can slip a plain frame in. A sealed deletion is an empty input: 28 stored bytes.

The scan of step 2 of the card. Store `a` holds the workload; store `b` is its copy by `copyTransactionsFrom`, which copies no namespace. Each store folder holds 9 files (`zoe.redb`, a segment of `wal/`, the lock file, `blobs/.layout` and 5 blob files).

| Marker | Count | Plain `a` | Plain `b` | Encrypted `a` | Encrypted `b` |
| --- | --- | --- | --- | --- | --- |
| pickles | 201 | `zoe.redb`, `wal/` | `zoe.redb`, `wal/` | none | none |
| users | 20 | `zoe.redb`, `wal/` | `zoe.redb`, `wal/` | none | none |
| descriptions | 20 | `zoe.redb`, `wal/` | `zoe.redb`, `wal/` | none | none |
| extensions | 20 | `zoe.redb`, `wal/` | `zoe.redb`, `wal/` | none | none |
| durable namespace values | 50 | `zoe.redb`, `wal/` | not copied | none | not copied |
| ephemeral namespace values | 20 | `zoe.redb`, `wal/` | not copied | none | not copied |
| blobs | 5 | the 5 blob files | the 5 blob files | none | none |

### 3. The data key, its wrap and the key sources

The data key is 32 random bytes made at the creation of the store. The `meta` row `encryption` holds it sealed with AES-256-GCM under the wrapping key, with a random nonce, the key id of the wrapping key and a version byte (70 bytes, ADR 0065). The key id is the first 8 bytes of a BLAKE3 key derivation of the wrapping key: an error can name the key that a store needs without the key.

The keys check gave:

| Open | Result |
| --- | --- |
| encrypted store, its key | opens, 207 objects |
| encrypted store, another key | refused: wrong key, the store needs the key `<id of the row>`, the key given is `<id of the key>` |
| encrypted store, no key | refused: the store is encrypted, and no key was given |
| plain store, a key | refused: a key was given, and the store is not encrypted |
| plain store, no key | opens, 207 objects |

The prototype raises these as `StorageError` with a message of `Format`. ADR 0065, section 6, gives the errors of the design (`KeyRequired`, `NotEncrypted`, `WrongKey`, `KeySource`, and `zoe.EncryptionKeyError` in Python), the three sources (a file, a command, the variable `ZOE_ENCRYPTION_KEY`), how the command runs (no shell, standard input closed, 30 s, at most 4 KiB of output, an error that names the program and the status, never the output), and `zoe rekey`, which wraps the same data key under a new wrapping key in one backend write and rewrites nothing else. The prototype has the file only, and no `zoe rekey`.

### 4. The blob files

A sealed blob file is a header of 40 bytes (a magic and a random salt), chunks of at most 64 KiB, each sealed under the key of the file (a keyed hash of the salt under the blob key) with a nonce from its index and a flag of the last chunk, and a trailer: the BLAKE3 hash of the stored bytes. The chunk size is the chunk of `sendBlob`. The prototype seals in `BlobFile` as the bytes come, so an upload never writes a plain byte into `blobs/tmp/`, and opens in the reader of `open_blob`. Its unit tests read back blobs of 0 bytes, of the sizes around one and two chunks, and of 1 MB, and refuse a file cut after a chunk.

- **The hash of the blob record.** The record keeps the BLAKE3 hash and the size of the plain blob, in a sealed frame. A read checks each tag, then the plain hash at the end, so a file of another blob of the store fails. `zoe scrub` checks the trailer instead, without the key. Binding the salt into the record would let `sendBlob` check the file before it opens the chunks; it changes the payload of a blob record, and the opening of each chunk costs less than the read of the file (section 7).
- **The shared blob directory.** ZEO's clients read and write its files themselves, in plain bytes. An encrypted store refuses it: `zoe serve --shared-blob-dir` is a usage error, and the prototype refuses `store_blob_shared`. Through `zoe serve`, the tests of the shared blob directory fail on that refusal: 19 in ZEO's suites (`BlobWritableCacheTests`, `ClientStorageSharedBlobsBlobUndoTests` and the doctests of ZODB's blob suite with shared blobs), 3 in the blob suite of the native client. `checkStoreAndLoadBlob` reads the blob file of the server and compares its bytes with the blob: it finds the sealed file. Every test of the blob suites without a shared directory passes.
- **ZODB in the process.** ZODB opens the path that `loadBlob` gives, and writes new blobs and savepoints into `temporaryDirectory()`. The prototype gives `loadBlob` a plain copy in a directory outside the store folder, and `temporaryDirectory()` a subdirectory of it; `storeBlob` reads the plain file, seals it into the store and removes it. ZODB's storage suites pass on it, but `blob_transaction.txt` counts the savepoint directories in `os.path.join(blob_dir, 'tmp')` at its lines 239 and 262 and finds 0 where it expects 1. The other way, `temporaryDirectory()` in `blobs/tmp/` of the store, passes the doctest and writes the plain bytes of each new blob to the disk of the store before the seal: the disk keeps them after their removal, and a crash leaves the file. ADR 0065 recommends the directory outside the store, in memory by default, and gives the human the choice (D2).

### 5. The bytes outside the tables

| File | On an encrypted store |
| --- | --- |
| the entries of the write-ahead log | sealed: they hold the frames byte for byte. The scan of `wal/` found no marker. The headers of the entries (tids, keys, lengths) stay plain |
| the intent files | sealed: they are frames of tag 4 |
| the temp files of an upload | sealed from the first byte: they are blob files |
| the spill files (`staging/<n>.spill`) | plain in the prototype; the design seals them under a random key that lives in the memory of the transaction only (ADR 0065, section 9) |
| the dumps of `zoe backup` | the design seals the plain dump in chunks under a key for each dump, wrapped by the wrapping key, with `after` and `last` plain: `ZOESDMP` version 1, an amendment of ADR 0030 (ADR 0065, section 11); not in the prototype |
| the text index (`text/`) | refused: the open of the index, the profile step of `ZoeTextIndex` and a text query (ADR 0065, section 10) |
| the cache file and the blob cache of a client | outside the store, plain; the guide says so |
| the reverse index of Loupe | `loupe-index/references` in the store folder: pairs of oids, no pickle bytes, but the pairs give the reference graph that the sealed pickles hold; ADR 0065 (D8) recommends that Loupe writes no such file for an encrypted store and builds the index in memory |
| the resolution log | users, descriptions and up to 20 keys of a merged dict or bucket in each line, in plain, in a file that the operator names |

The feed of an encrypted store gives the same messages as the feed of a plain store (ADR 0065, section 13): the admin port of a running server is not data at rest.

### 6. What `ZOE format 5` declares

Three declarations, and no new table or tag: the `meta` row `encryption` (70 bytes), the flag `0x01` of header byte 1 with the stored form of a sealed frame, and the stored form of a sealed blob file. The blob record keeps its payload. ADR 0065 gives each byte for byte, with what a build without the mechanism does: it refuses every open of a store with the row, and a flagged frame, with `Format`. The sealed dump is a version of the dump, not of the format; the spill files are never durable. A plain store becomes an encrypted one by a restore of its dumps into a new store with a key.

### 7. The cost

The seal of a frame, in release (`measure_the_seal_of_a_frame`, a frame of `records`, codec 0, the mean of two runs; 1,000 B is 1,000 bytes):

| Payload | Encode, plain | Encode, sealed | Decode, plain | Decode, sealed |
| --- | --- | --- | --- | --- |
| 100 B | 51 ns | 197 ns | 51 ns | 134 ns |
| 1,000 B | 103 ns | 320 ns | 97 ns | 241 ns |
| 10,000 B | 472 ns | 1.35 µs | 399 ns | 1.25 µs |
| 100,000 B | 5.3 µs | 13.5 µs | 4.0 µs | 12.4 µs |
| 1,000,000 B | 65 µs | 148 µs | 39 µs | 129 µs |

A seal adds about 150 ns to a frame of 100 B and 220 ns to one of 1,000 B; the opening adds 85 and 145 ns. From 10 KB, each adds about 0.085 ns for each byte: 12 GB/s on this CPU, with VAES. A key of its own for each frame (a BLAKE3 derivation and the set-up of an AES-256 key) would add 171 to 186 ns to each frame: so the frames share the frame key, and only a blob file takes a key of its own.

`zodbshootout`, through `zoe.Storage` in the process, CPython 3.13, operations per second, the mean of two runs, and each run:

| Scenario | Threads | Size | Plain | Sealed | Sealed / plain | Plain runs | Sealed runs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| add | 1 | 1 KB | 4,813 | 11,714 | 2.43 | 3,195 / 6,431 | 9,685 / 13,743 |
| update | 1 | 1 KB | 5,348 | 8,618 | 1.61 | 4,586 / 6,110 | 8,182 / 9,054 |
| read_cold | 1 | 1 KB | 121,382 | 111,527 | 0.92 | 121,153 / 121,610 | 113,021 / 110,032 |
| read_warm | 1 | 1 KB | 7,440 | 10,816 | 1.45 | 9,831 / 5,050 | 13,422 / 8,209 |
| read_hot | 1 | 1 KB | 127,891 | 122,195 | 0.96 | 127,171 / 128,611 | 121,296 / 123,095 |
| add | 16 | 1 KB | 12,734 | 10,992 | 0.86 | 7,349 / 18,119 | 10,541 / 11,443 |
| update | 16 | 1 KB | 15,311 | 18,657 | 1.22 | 15,416 / 15,206 | 20,834 / 16,481 |
| read_cold | 16 | 1 KB | 53,921 | 50,013 | 0.93 | 53,839 / 54,003 | 50,230 / 49,797 |
| read_warm | 16 | 1 KB | 13,986 | 13,935 | 1.00 | 16,996 / 10,976 | 17,894 / 9,975 |
| read_hot | 16 | 1 KB | 73,699 | 62,116 | 0.84 | 75,190 / 72,207 | 68,044 / 56,188 |
| add | 1 | 100 KB | 578 | 682 | 1.18 | 561 / 595 | 687 / 677 |
| update | 1 | 100 KB | 859 | 951 | 1.11 | 863 / 856 | 999 / 904 |
| read_cold | 1 | 100 KB | 35,494 | 25,937 | 0.73 | 36,104 / 34,885 | 26,769 / 25,105 |
| read_warm | 1 | 100 KB | 907 | 810 | 0.89 | 964 / 850 | 800 / 820 |
| read_hot | 1 | 100 KB | 37,700 | 24,985 | 0.66 | 38,224 / 37,176 | 25,776 / 24,194 |

- **The loads.** `read_cold` opens a new database for each loop, and `read_hot` empties the cache of the connection and keeps the cache of the storage, which a `zoe.Storage` does not have: both load every object from the store. At 1 KB the loads per second fall by 4 to 8 % (by 16 % for `read_hot` at 16 threads, where one sealed run gave 56,188); `read_cold` is stable across runs. That is about 0.7 µs for each load at 1 thread, where the decode measure gives 0.15 µs. At 100 KB the loads per second fall by 27 to 34 %: 10 to 14 µs more for each load, where the decode measure gives 8.5 µs. The measure decodes one frame that stays in the CPU cache; a load reads its frame from the pages of the file. The prototype also copies the stored payload into a new buffer and opens it there; an opening from the page into the buffer of the caller saves one pass over the bytes. The rest of the gap was not measured apart.
- **The writes.** `add`, `update` and `read_warm` (which commits) vary from run to run by up to 2.5 times without the key (`add` at 16 threads: 7,349 and 18,119). The syncs of the commits set them, and the sealed runs fall inside that spread: the seal does not show.

### 8. The crate

| Crate | Version | Audit | In the wheel and the binary today |
| --- | --- | --- | --- |
| `ring` | 0.17.14 | no published audit of the crate; its AES-GCM is the assembly of BoringSSL, with AES-NI, VAES and the Arm crypto extensions. Advisory GHSA-4p46-pwfr-66x6 (a panic in AES functions with overflow checks) is fixed since 0.17.12 | yes, through rustls 0.23.46: `cargo tree -p zoe-py` and `cargo tree -p zoe-server` list it |
| `aes-gcm` (RustCrypto) | 0.10 | audited by NCC Group, with no significant finding | no: it adds `aes-gcm`, `aes`, `ghash`, `polyval` and their dependencies |
| `blake3` | 1.8.7 | no published audit; the reference implementation | yes: the blob hashes |

The prototype takes `ring` (workspace `Cargo.toml` of the branch). It adds no crate to the wheel or to the binary, only the code of the seal: the release `zoe` binary (x86-64, glibc), stripped, grows by 65,904 bytes, from 25,465,200 to 25,531,104 (0.26 %), with the measures and the checks of the spike in it.

## The options and the recommendation

| Question | Options | Recommendation |
| --- | --- | --- |
| The nonce | (a) a random prefix of 72 bits for each open and a counter of 24 bits; (b) 96 random bits for each frame; (c) a durable counter; (d) the key | (a): no repeat across a restore of a copy, 2^-33 for a million opens; (b) reaches the bound of NIST at about 2^32 frames; (c) repeats after a restore of a copy; (d) is impossible |
| The blobs of ZODB in the process | (a) plain copies and `temporaryDirectory()` in a directory outside the store, in memory by default, with two doctest examples that fail; (b) `temporaryDirectory()` in `blobs/tmp/`, the doctest whole, plain bytes on the disk of the store | (a) |
| The blob record | (a) unchanged, sealed; (b) with the salt of the file | (a) |
| The crate | (a) `ring`; (b) `aes-gcm` | (a): already in the wheel and in the binary, with the assembly of BoringSSL |
| The key sources | a file, a command and `ZOE_ENCRYPTION_KEY`, as ADR 0065, section 6 | as the ADR |
| The change of the wrapping key | (a) `zoe rekey`, offline; (b) `zoe admin rekey` through the admin port | (a) |
| The feed | (a) the same messages; (b) without the texts; (c) no feed | (a) |

ADR 0065, proposed, takes the recommendation of each row and lists the decisions of the human.

## What did not run

- The key sources of the design: the prototype reads one key file through a variable of the spike. No command, no `ZOE_ENCRYPTION_KEY`, no `zoe rekey`, no keys of `<zoe>` or of `zoe serve`.
- The sealed dumps, the sealed spill files, the refusal of the text index, and the tools on an encrypted store. `zoe scrub` is built (ZOE-329, on `main` after the base of the prototype); it did not run on an encrypted store.
- Forks of an encrypted base: the forks of ZOE-323 are a prototype on another branch.
- The bit-flip harness on sealed frames, and the crash simulation of a sealed blob commit.
- The repairing open of the tools on an encrypted store. The read-only open ran only through the read-only servers of ZEO's suites, which passed.
- The bound of the plain copies of the blobs and their removal at the close: the prototype keeps every copy in a directory named after the path of the store.
- CPython 3.14t, the other interpreters, macOS and Arm.
- The Plone suites and B5 on an encrypted store.
- The static binary of `just release binary`: the size above is of the release binary of `cargo build`, linked to glibc.
