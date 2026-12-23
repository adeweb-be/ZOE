# zoe-convert

The converters between a `Data.fs` and a store in both directions, the check of a store, the dumps with their restore and their check, the rename of classes, and the Parquet export of one class. The `zoe` command, `zoe mcp`, Loupe and the simulator of `zoe-server` use it. There is no RelStorage converter and no ZOE-to-ZOE converter. Specification: "Loupe", from "Converters, `zoe convert` and a Loupe screen" to "`zoe backup` and `zoe restore`: dumps (N15)", F14 and F25. This file holds the rules that you can break without seeing them in the code. The behaviour is in the module docs and the doc comments, and for the users in `docs/reference/cli.md` and in the guides.

## Layout

- `src/lib.rs`: the exports, and `Error`.
- `src/datafs.rs`: `from_datafs`. `src/filestorage.rs`: the reader of a `Data.fs`.
- `src/to_datafs.rs`: `to_datafs`. `src/writer.rs`: the writer of a `Data.fs`.
- `src/blobs.rs`: the blob directory of a FileStorage, and the test of a blob record.
- `src/compare.rs`: the comparisons that the checks share. `src/report.rs`: `Report`, `ProblemKind` and `Problems`.
- `src/fsutil.rs`: the checks of the paths, the durable directories and the lock.
- `src/walk.rs`: the walks over the record keys, the durable rows, the marks and the kept revisions.
- `src/classes.rs`: `records_of_classes`. `src/verify.rs`: `verify`. `src/rename.rs`: `rename_classes`.
- `src/export.rs`: `export_parquet`, with the feature `parquet`.
- `src/backup/`: `mod.rs` holds `dumps`; `backup.rs` `backup`; `chain.rs` the chain and the names of the dumps; `dump.rs` the layout of a dump, its writer and its reader; `stream.rs` the backup from the stream of a running store, with its files in `scratch.rs`; `restore.rs` the restores; `check.rs` `verify_backup`; `tests.rs` the unit tests.

## Every tool

- The crate runs no Python and no unpickler. It reads a record with `zoe-pickle`.
- A tool that changes, exports or checks a record decodes it with a node budget of the length of the record. The default budget refuses a large record, and the tool then leaves it out.
- A length and an offset in a `Data.fs` or in a dump can be damaged. Check the order of two numbers before you subtract them. Never allocate a length that you read: use `buffer` of `filestorage.rs`, which can fail, or let the buffer grow as the bytes come.
- A report, a finding and an error hold oids, tids, names and counts. They never hold a pickle, the text of a document, a component of a vector, a payload, a key or a value of a namespace, or the owner of a mark. For a key of a namespace, give its xxh3-64 hash. A finding of `verify` also names no path, because a path can hold any word.
- The close of a store gives no error: a failure there goes to the log only. So a path that writes a store ends with `Store::sync`, or another durable write, and returns its error. `from_datafs` does this before the verification, and `restore` before the rename of the work directory.
- `process_is_gone` in `backup/check.rs` holds the only `unsafe` code, with its own `#[allow(unsafe_code)]` and a `SAFETY` comment. The workspace lint `unsafe_code = "deny"` stays.

## The paths

- The store and a `Data.fs` give their blob files the same names. A shared directory loses the blobs of one of them.
- What a tool writes stays outside each directory of the store. Call `outside_open_store` before the first write, lock or create. `outside_store` is for a store that is not open: it does not know the bases of a fork.
- `export_parquet` replaces the file at its path. It refuses only a path in a blob directory, which it knows by the layout file. Each caller calls `outside_open_store` first.
- A caller of `from_datafs` calls `separate_blob_dirs` before it opens the store. The open for writes already creates the store and recovers `tmp/` of its blob directory. The check inside `from_datafs` comes after that.

## Every conversion

- A conversion copies the tids, the oids and the pickles unchanged. It repairs nothing.
- Every conversion verifies the transaction count, the last tid, every pickle byte for byte, and the bytes of the first blob and of one blob in 16, and writes a report.
- A conversion resumes after the last tid of its target. That tid must be a tid of the source. Check this before the first write, else the target mixes two histories.
- Report what the target does not get: as a problem, or as a count of what a `Data.fs` has no place for. `docs/reference/cli.md` names the data that has no count.
- An empty `Report.problems` means that the target holds the whole source, but for that data and the blobs of "Known limits". A conversion that stops before the end of the file never gives an empty list. The one exception is a commit in progress at the end.
- Give each problem its `ProblemKind` with `add` or `add_summary`. `push` and `summary` count nothing: they are for the check of the dumps, which has no kinds. A problem of the whole source is a summary, so the cap of the list never hides it.

## From a `Data.fs`

- The store has no status of a transaction. The status `p` becomes the pack watermark. Without it, the store accepts the undo of a transaction whose history a pack removed. A transaction with the status `u` does not go over, as in the index of ZODB.
- The watermark is the highest tid with the status `p`, because the undo of FileStorage looks for a `p` from the end of the file. A resume counts the transactions that the store already holds too, so the pass reads the status of every transaction.
- The pass raises the watermark after its last sync, also after an error, and never past the last copied transaction. A file that the store does not continue changes no watermark.
- The restores are deferred: only `Store::sync` makes them durable. The pass syncs after each full batch, at its end, and before it returns an error. It returns the first error.
- The reader stops where ZODB cuts the file when it opens it for writing. It never goes past a cut, and it never skips a damaged transaction. A new reason to stop is a new `Cut`, and a problem.
- A blob record without its blob file goes over without the blob, and it is a problem. It does not stop the conversion.

## To a `Data.fs`

- Keep this order: the blobs, each one durable; the `.new` file with its sync; the verification; the rename; the sync of the directory. So the final name holds the old file or the whole new file.
- Never change an existing file in place, and never change the status of its transactions. A transaction at or before the pack watermark without the status `p` is a difference, so the way back after a pack needs a new file. A `p` after the watermark is no difference: FileStorage then refuses more undos.
- Look for a blob for each record that has a pickle, not only for a record of the class `Blob`. Else the copy loses the blob of a subclass.
- Write `.layout` before `tmp/`. ZODB takes a directory with `tmp/` and no `.layout` for the lawn layout.
- A blob that the store does not read goes into `Report.problems`: it is a problem of the store, and the file still takes its name. Each other finding is a difference, blocks the rename and fails with `Mismatch`.
- What a `Data.fs` has no place for never fails the conversion. It gets a count in `Report`, and a warning of `zoe convert`. The refusal of a store with data of `zoe.plone` is in the command, not in `to_datafs`.
- The same store gives the same bytes, in one run or in several. So write nothing that depends on the time or on the run.

## Verify

- A store error is a finding, never a failure of the call, and the check goes on.
- A new key space of the store gets its check in `verify_with`. Its problems go into `checksums`.
- One damaged record gives one finding. An oid whose newest record does not read still exists, so no reference to it dangles. When the walk stops early, a load of the oid confirms each dangling reference.
- The walk keeps a few bytes for each oid and for each reference to a later oid. It never keeps a record or a row.

## The rename of classes

- The walk marks no record that it changed. So `ClassMap::parse` refuses a new class that is also an old class: a second run, or a run after a stop, would rename a record twice.
- A dry run goes through the same walk and gives the report of the run. Put a new refusal before the split of the two.

## The Parquet export

- The extension module never links the Parquet writer: `cargo tree -p zoe-py -e normal` lists no `parquet`. So the code stays behind the feature `parquet`.
- zoe-loupe depends on this crate, so this crate never depends on it. The export reads through the trait `ExportSource`.
- A value never changes to fit the type of its column. A value with no `ColumnType`, or a column of several kinds, is the JSON of Loupe.

## The dumps

- ADR 0030 and its amendments give the layout of a dump. A change of it is a stop-and-ask. It takes the next version, and a build reads only the version that it writes.
- The plain bytes of a sealed dump never reach a file: not the `.tmp` file, and not the copy of a check.
- `backup` reads the last tid of the store, then the ends of the sequences, then the transactions. In another order, a dump can hold a value of a sequence above its end, and the restored store gives that value again.
- `Entries` of `backup/dump.rs` is the one layout of the entries. `backup` and `StreamBackup` both write through it, so a chain can go on with either. A second writer of an entry breaks that.
- `StreamBackup` keeps what comes before the state in two unlinked files of the backup directory, because a dump starts with its last tid and its state. For an encrypted store, it seals their bytes. It writes no `.tmp` file before the end of the stream.
- The stream of a server carries the ephemeral namespaces, the outbox, its consumers and the derivations for a standby. `StreamBackup` leaves them out.
- A chain holds one history. The pack watermark never excuses a last tid of the dumps that the store does not have, because it does not tell one store from another. A pack after that tid, or the revert of a pack that ran before the full dump, needs a new full dump in a new directory.
- Each refusal of `backup` comes before it writes a dump, and before its return for a store with nothing new. A fork and a missing key fail before the directory exists. A backup never changes a dump, and a restore never writes into a store that exists.
- `restore` checks the hash of every dump before it creates anything. It builds the store in the work directory and renames it at the end.
- `restore` raises the pack watermark after the last transaction, to the higher of the watermarks of the full dump and of the last dump. The full dump lacks what a pack before it removed, also when a revert then lowered the watermark of the store.
- The durable rows, the marks and the kept revisions come from the last dump only. Each dump holds all of them.
- A put of a vector checks its delta in the store, so the restore commits a transaction before it puts its vectors.
- For a transaction, a record and a delta, `verify_backup` excuses only what a pack or a revert explains: a row at or before the pack watermark that the store lacks, and a row at or before the last tid of the full dump that the dumps lack. A wider exception hides a loss.

## The lists that must stay equal

- The version of a dump: `MAGIC` and `OLD_VERSIONS` of `backup/dump.rs`, the head of `backup/mod.rs`, ADR 0030, and the tests that read the magic.
- `ProblemKind::label`, and the table of the kinds in `docs/reference/cli.md` (`zoe convert`).
- The counts of what a `Data.fs` has no place for: the fields of `Report`, the lines `left out` and the warnings of `crates/zoe-server/src/cli/convert.rs`, and `docs/reference/cli.md`, which also names what has no count.
- The lists of findings of `Verification`: `problems`, `to_json`, the two reports of `crates/zoe-server/src/cli/verify.rs`, `verification_json` of `zoe-mcp`, and the keys in `docs/reference/cli.md` (`zoe verify`).
- `ColumnType`, and the table of the types in `docs/reference/cli.md` (`zoe export`).
- `BATCH_TRANSACTIONS` and `BATCH_BYTES`, and `docs/guide/convert.md`. `RENAME_USER` and `RENAME_BATCH`, and `docs/reference/cli.md` (`zoe rename-class`).
- `Reader::open`, and `check_data_fs` of the command, which refuses a wrong file before the open creates the store.

## Known limits

- `from_datafs` takes only a record of the class `ZODB.blob.Blob` itself for a blob record, as ZODB does. ZODB makes no object of a subclass: `Blob.__init__` refuses it. A record of a subclass that some other code wrote goes over without its blob file, and the report does not name it.
- `verify` does not check a blob record without its record: no read of the store lists the blob records. `zoe scrub` walks them.

## Tests

- A test that spawns a process goes into a test binary of its own. Until its `exec`, the child holds a copy of each `flock` of the test process, and another test then gets `Locked`. `tests/spawn_locks.rs` shows the rule.
- `tests/data-fs/generate.py` writes the fixture and `expected.txt` with ZODB. Change the script, never its output.
- An acceptance test reads the written `Data.fs` with a reader of its own. The reader of the crate would hide an error that the writer shares.
- A unit test builds a `Data.fs` with `FileBuilder`. A test of a sparse file with a huge record first asks `refuses_huge_allocations`, else it can fill the memory.
- `python/zoedb/tests/acceptance/test_exit_path.py` runs `data_fs_round_trips_through_zoe` by its name. Keep the name.
