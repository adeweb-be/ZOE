# Verify and repair

`zoe verify` checks a store and changes nothing. Run it after a conversion, after a restore, and when you suspect damage.

## Verify a store

`zoe verify` opens the store itself, and a store has one lock. Stop the Zope instance or the server first.

```sh
zoe verify --path var/zoe
```

```text
Verified the store var/zoe
  transactions     5
  sequences        0
  ephemeral keys   0
  durable keys     0
  expired keys     0
  records          68
  objects          45
  blobs            1
  object count     45
Findings: 0
  checksums        0
  blob files       0
  references       0
  pickles          0
  unknown classes  0
  count mismatch   0
  log              0
Classes: 2
   1  ZODB.blob.Blob
  44  persistent.mapping.PersistentMapping
```

The command checks:

- the checksum of each row of the tables: the records, the transactions, the sequences, the KV namespaces, the text deltas, the vectors, the derivations, the outbox, and the marks, the kept revisions and the retention windows of a pack (the line `checksums`); the rows of `meta` have no checksum;
- the blob file of each blob record: its size and its hash (`blob files`);
- the references of each current record: each object that it refers to has a record (`references`);
- each current record: the command reads its references from the pickle (`pickles`), and counts its class under `Classes`; a class that does not read counts as `<unknown>` there, and is not a finding;
- the object count of the store (`count mismatch`);
- with `--classes`, each class of the store against the classes of your application (`unknown classes`);
- the write-ahead log in `wal/` (`log`): a damaged log is a finding, and the command then checks the tables alone.

Each problem is a finding. A finding fails the command with exit code 1. The report goes to stdout. It has more lines for a fork, and for a store that holds vectors, derivations, messages, marks or retention windows.

| Option | Use it to |
| --- | --- |
| `--blob-dir DIR` | check a store whose blobs are not in `blobs` in the store directory |
| `--classes FILE` | also report each class of the store that your application does not provide. The file names one class on each line, as `module.name`. |
| `--format json` | get one JSON document for a program, with oids and tids as integers |
| `--backup DIR` | compare the dumps of a backup directory with the store (see [Back up and restore](backup-restore.md#check-a-backup)) |

## Scrub a store

`zoe scrub` reads every frame and every blob file of the store, and checks each checksum and each blob hash. It lists every fault once, with its key space and its key, and goes on to the end. It reads no reference and no class: `zoe verify` does that. As `zoe verify`, it opens the store itself, so stop the Zope instance or the server first.

```sh
zoe scrub --path var/zoe
```

```text
Scrubbed the store var/zoe
  frames           152
  bytes            48211
  blob files       1
  log entries      0
Faults: 1
  records oid 0x0000000000000002, tid 0x03f6db4f22222222: the frame fails its checksum
```

The walk reads every table whose rows have a checksum, the blob files, then the entries of the write-ahead log that the tables do not hold yet. It also checks that each record has its key in the transaction index and each key its record. A fault names a record by its oid and its tid, a row of a namespace by the namespace and a hash of its key, and a text delta by the catalog, the index, the rid and the tid. [The zoe command](../reference/cli.md#zoe-scrub) lists the tables and the key of each fault. The report never holds the data of a record, a text or a key of a namespace.

A fault fails the command with exit code 1. `--format json` gives one JSON document, and `--blob-dir DIR` reads the blob files of a store whose blobs are not in `blobs` in the store directory. A fault means damage: do as for a record or a blob that fails its check (see [A finding](#a-finding)).

`zoe serve` scrubs its stores on a schedule, without a stop: `--scrub-interval 7d` walks each store once a week, on a thread of its own, at most `--scrub-rate` bytes in a second (16MB by default). Each walk logs each fault at ERROR, and `/metrics` gives `zoe_scrub_faults`, the faults of the last walk, and `zoe_scrub_last_end_seconds`, the end of the last walk (see [Admin port, metrics and logs](../reference/metrics.md)). Alert on `zoe_scrub_faults` above 0, and on a last end older than the interval.

## A store that was not closed cleanly

A process that ends without a close leaves the database file open: after SIGKILL, a crash or a loss of power. Every commit that a client saw complete is in the store directory: in `zoe.redb`, or in the write-ahead log `wal/` alone. So keep the directory whole (see [The store directory](in-process.md#the-store-directory)). The database file needs a repair before a read-only open.

A busy store can also keep commits in the log after a stop with SIGTERM: the close moves commits into `zoe.redb` for at most about 10 seconds. The next writer then replays the log, which takes less than a second, and reads no page of the file for a repair. A tool that only reads moves these commits into `zoe.redb` first, with the line below.

The repair happens on its own:

- A writer, such as the Zope instance or `zoe serve`, repairs the file at its next open. The open then reads every page of the file, and takes longer on a large store.
- A tool that only reads the tables, such as `zoe verify`, `zoe backup`, `zoe mcp`, `zoe catalog rebuild-text`, or Loupe until its first commit, repairs the file first, then opens it read-only. It writes one line that says so:

  ```text
  zoe verify: var/zoe: the store was not closed cleanly: repaired the store
  ```

The repair writes only the database file `zoe.redb`, and moves the commits of the log into it. It keeps every durable commit and changes no data. On a store that was closed cleanly, a tool changes no byte.

The repair needs write access to `zoe.redb`. On a read-only file system, or for a user that cannot write the file, it fails, and the tool exits with 1:

```text
zoe verify: var/zoe: the store was not closed cleanly, and its repair failed: Permission denied (os error 13)
```

Copy the whole store directory to a writable place, or open the store once with a writer.

## A finding

A finding means damage or a missing part:

| Finding | What to do |
| --- | --- |
| a record or a blob that fails its check | Restore the store from a backup. Check the backup first with `zoe verify --backup`. |
| a blob file that is missing | Check `--blob-dir`: the store does not record its blob directory. Then restore the blob directory from a backup. |
| a reference to an object without a record | An object is gone that another object still refers to. Find the object that refers to it with Loupe, then restore the store from a backup. |
| a class that the application does not provide | Install the add-on that provides the class, or remove its objects in the application. |

Loupe and `zoe mcp` read a store and show each object and its history (see [Loupe](loupe.md) and [MCP](mcp.md)). In expert mode, Loupe also changes a value of an object, reverts an object to an earlier revision, or gives a blob a new file, one transaction for each commit (see [Edit an object](loupe.md#edit-an-object)). It does not restore a record that is gone, and it does not repair a store.

## Rebuild a text index

The text index of each catalog, in `text/<oid>/` of the store directory, is a cache: the text deltas of the store are the source of truth. The store rebuilds an index on its own when its directory is missing or a file fails its checksum at the open. tantivy does not check its files after the open, so a file damaged later gives wrong results until a rebuild. `zoe catalog rebuild-text` rebuilds each text index from the deltas, with no Plone and no server. Stop the Zope instance or the server first: the command takes the lock of the store.

```sh
zoe catalog rebuild-text var/zoe
```

```text
The text indexes of the store var/zoe at tid 0x03f6db4f22222222:
  catalog 0x0000000000000010  rebuilt  25 documents  0.04 s
```

The command writes nothing in the tables, and keeps the old index until the new one is complete. `--catalog OID` rebuilds the index of one catalog (see [The zoe command](../reference/cli.md#zoe-catalog-rebuild-text)).
