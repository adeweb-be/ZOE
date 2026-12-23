# Pack

A pack removes old revisions of the objects, and the objects that no object refers to any more. ZOE packs as ZODB packs a FileStorage: a pack as of a time keeps each revision after that time and, of the older revisions, the newest one of each object that a reader at that time can reach. A pack also removes the blob files of the records that it removes.

After a pack, you cannot undo a transaction at or before the pack time. A pack with a retention window can itself be reverted while its window is open (see [The retention window](#the-retention-window)).

## Pack a store that runs

A pack runs online: the clients read and commit while it runs.

- In-process, and from a client of `zoe serve`: the pack form of the Zope management interface, in the Control Panel, under the database. It packs as of a number of days ago.
- Through `zoe serve`, from the command line: the `zeopack` script of ZEO packs a store of the server.

```sh
zeopack -d 7 127.0.0.1:8100
```

For a named store, add its storage name: `127.0.0.1:8100:catalog`. `zeopack` connects read-only. The server lets a read-only connection pack, as ZEO does. A read-only store, and a client of `--tls-read-only-client-ca`, cannot pack.

### Steps

A pack of a store that runs removes its rows in steps. Each step removes at most 100 rows in one write, and a commit that comes during the step waits for it. Then the pack pauses 2 milliseconds, and the commits that waited go on. So a commit waits for one short step, never for the whole pack, and you can pack in the middle of the day.

The steps make the pack longer. To pack faster, take larger steps or a shorter pause. To leave more room to the commits, take a longer pause. The store does not record these settings. Give them to the process that packs:

| Where | Setting |
| --- | --- |
| `<zoe>` | `pack-step 100` and `pack-pause 2` |
| `zoe.Storage` | `pack_step=100` and `pack_pause=2` |
| `zoe serve` | `--pack-step 100` and `--pack-pause 2` for every store, or `pack-step = 100` and `pack-pause = 2` in the table of one store of the configuration file |

`pack-step` is a number of rows, 1 or more. `pack-pause` is a number of milliseconds, 0 to 1,000. A stop of the server, a drain and the close of `zoe.Storage` end a pause at once (see [A stopped pack](#a-stopped-pack)). Before its steps, a pack reads the whole graph of the objects once, with no lock: the reads and the commits go on during that time. A stop of the server or a drain ends this read too, and the pack then removed nothing. The server counts the steps of the packs of its clients in `zoe_pack_steps_total` (see [Metrics](../reference/metrics.md)).

## Pack a stopped store

`zoe pack` opens the store itself. It runs only while no other process holds the store: stop the Zope instance or the server first. No commit waits for it, so it runs the full pack, with no steps: it removes 1,000 rows in each write, and does not pause.

See first what the pack would remove, and change nothing:

```sh
zoe pack --path var/zoe --days 0 --dry-run
```

```text
A pack of the store var/zoe as of tid 0x040c7f8a35ed8685 would remove:
  records  44 (4661 bytes)
  objects  21
  blobs    0 (0 bytes)
  by class:
    records  bytes  class
         44   4661  persistent.mapping.PersistentMapping
```

Then pack:

```sh
zoe pack --path var/zoe --days 0
```

```text
Packed the store var/zoe as of tid 0x040c7f8a35f72679. It removed:
  records  44 (4661 bytes)
  objects  21
  blobs    0 (0 bytes)
  by class:
    records  bytes  class
         44   4661  persistent.mapping.PersistentMapping
```

A pack removes blob files. The store does not record its blob directory. When yours is not `blobs` in the store directory, give it to the pack and to its revert with `--blob-dir` (`ZOE_BLOB_DIR`). It is the directory of the key `blob-dir` of the `<zoe>` section:

```sh
zoe pack --path var/zoe --blob-dir var/blobstorage --days 0
```

Without it, a store with blobs fails the pack, which removes nothing and exits with 1.

`--days N` packs as of N days ago, as `DB.pack(days=N)` of ZODB does. `--days 0` packs as of now, as in the example. Keep some days of history, such as `--days 7`, to undo recent transactions.

A pack past the last backup breaks the chain of the dumps: the next `zoe backup` needs a new full dump in a new directory (see [Back up and restore](backup-restore.md#a-pack-and-the-chain-of-dumps)). So `--days 0` breaks the chain when a commit came after the last backup.

## Without garbage collection

A pack with garbage collection removes the objects that no object of the store refers to. A Plone site with mount points has references from one database to another, which the pack of one store does not see. So pack each store of such a site without garbage collection. Such a pack removes old revisions only, as the `pack-gc false` of FileStorage does.

A pack with garbage collection needs the root object of the database, where it starts to look for the objects in use. A store that ZODB opened as a database has one. A pack of a store that has older objects and no root object fails and removes nothing (see [Troubleshooting](troubleshooting.md#zoe-pack-the-store-has-no-root-object)).

The store does not record this choice. Give it to the process that packs:

| Where | Setting |
| --- | --- |
| `zoe pack` | `--pack-gc=false` |
| `<zoe>` | `pack-gc false` |
| `zoe serve` | `--pack-gc=false` for every store, or `pack-gc = false` in the table of one store of the configuration file |

Write the boolean option of `zoe` with `=`: `--pack-gc false` is a usage error.

## Marked revisions

An application can mark a revision of an object, so that no pack removes it. The mark has an owner, a name of 1 to 255 bytes, and a commit sets it or clears it, with the methods `keep_revision` and `release_revision` of the storage (see [Python API](../reference/python-api.md)). Through `zoe serve`, only the native client of `zoe.zeo.ClientStorage` has them.

A pack that would remove a marked revision moves it aside, into the kept revisions, with its blob. `loadSerial` and `loadBlob` of that revision still give it, and `history` lists it. The current state, `loadBefore`, the undo log and the iterator do not show it, as after a pack without marks. A mark keeps only its own revision and its blob, not the objects that it refers to.

After the mark is cleared, the next pack removes the kept revision and its blob file.

The pack report has two more lines:

```text
  kept     2 marked revisions (300 bytes), into the kept revisions
  marks    0
```

`kept` counts the revisions that the pack moved, or that the dry run would move. `marks` counts the marks that the pack removed: only `--keep=false` removes marks. A pack with `--keep=false` (`ZOE_KEEP=false`) obeys no mark: it removes every mark, every kept revision and every revision that only a mark kept.

`zoe verify` counts the marks and the kept revisions. A backup holds them, and a restore gives them back. A conversion to a `Data.fs` leaves them out and says so: a `Data.fs` has no marks, so a pack of the copy removes the revisions that they keep.

## The retention window

A pack with a retention window does not delete at once. It moves what it removes into the window of the pack, and `zoe pack --revert` gives it back while the window is open. The window closes a number of days after the pack, and the close removes its rows and its blob files for good. The close takes the steps of the pack (see [Steps](#steps)), and a stop ends it between two steps; the next close goes on.

Give the number of days to the process that packs. The store does not record it, and 0, the default, opens no window:

| Where | Setting |
| --- | --- |
| `zoe pack` | `--pack-retention 7` |
| `<zoe>` | `pack-retention 7` |
| `zoe.Storage` | `pack_retention=7` |
| `zoe serve` | `--pack-retention 7` for every store, or `pack-retention = 7` in the table of one store of the configuration file |

The pack report has one more line:

```text
  window   the rows go into the retention window of the pack at tid 0x040c7f8a35f72679
```

Nothing reads the window. The current state, `loadSerial`, the history, the undo log, the iterator and the backups show the store as packed. The rows of the window stay in the database file until the close, so a pack with a window frees no space, and the rows count toward the quota of the store. The server and the storage close the windows that are due once a minute, and each pack closes them first.

To give back the last pack, stop the processes that hold the store, then revert:

```sh
zoe pack --path var/zoe --revert
```

```text
Reverted the pack of the store var/zoe at tid 0x040c7f8a35f72679. It gave back:
  records  44
  txns     3
  deltas   0
  kept     0
  marks    0
A chain of dumps that started after that pack does not hold these rows: its next zoe backup needs a new directory.
```

The revert gives back the records, the transactions, the text deltas, the kept revisions and the marks that the pack removed, and the pack time of the pack before it. The commits after the pack stay. A second revert gives back the pack before, when its window is still open. The revert checks the window first, and changes nothing when the last pack has no open window, when a commit created again an object that the pack removed whole, or when a row or a blob file of the window is damaged or missing.

A revert that stops, such as at a crash, leaves the store in a state that no other process opens: the message names `zoe pack --revert`. Run it again to finish the revert.

The revert gives the store a new identity, in the store and in its blob directory: its history is no longer the one that a copy of the files has.

`zoe verify` gives each window with its pack time, its close time, its state and its rows. A backup never holds a window, and a conversion to a `Data.fs` leaves the windows out and says so.

A chain of dumps that started after the pack does not hold the rows that a revert gives back, so a restore of it gives a store without them. After the revert, the next `zoe backup` into its directory fails: write a new full dump into a new directory (see [A revert and the chain of dumps](backup-restore.md#a-revert-and-the-chain-of-dumps)). A chain that started before the pack holds the rows, and goes on.

## A stopped pack

A stop of the server stops a pack, before its first step or between two steps, and so does a drain of its storage. A switchover of [a pair](server.md#change-the-leader) is refused until a pack of the storage ends. A later pack at the same time removes what the first one left. It reads the graph of the objects again first: a pack keeps nothing of its work across a restart, except what it removed. The close of `zoe.Storage` stops no pack: a pack in progress runs to its end, and holds the store until then. A record that fails its checksum stops the pack, which then removes nothing more. Check the store, and restore it from a backup when the check finds damage (see [Verify and repair](verify-repair.md)).
