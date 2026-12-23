# Convert

`zoe convert` copies the transactions of a `Data.fs` into a ZOE store, and back. The tids, the oids, the pickles and the blobs do not change. The way back is your exit path: a store becomes a `Data.fs` again, which FileStorage opens.

The command runs from the binary or from the console script of the wheel.

## From a `Data.fs` to a store

1. Stop the instance, so that the `Data.fs` does not change during the conversion.
2. Convert:

   ```sh
   zoe convert --from-data-fs var/filestorage/Data.fs --data-fs-blob-dir var/blobstorage --path var/zoe --blob-dir var/zoe/blobs
   ```

3. Read the report. The command verifies the store against the `Data.fs` and exits with 0 when the report lists no problem.
4. Check the store (see [Verify and repair](verify-repair.md)):

   ```sh
   zoe verify --path var/zoe --blob-dir var/zoe/blobs
   ```

5. In `zope.conf`, replace the `<filestorage>` section with a `<zoe>` section with `path var/zoe` and `blob-dir var/zoe/blobs` (see [Run in-process](in-process.md)). Or serve the store with `zoe serve --path var/zoe --blob-dir var/zoe/blobs` (see [Run a server](server.md)).
6. Start the instance.

The output of a conversion:

```text
Converted var/filestorage/Data.fs into the store var/zoe
  transactions  5
  copied        5
  records       68
  blobs         1
  last tid      0x040c8044afd8db00
  problems      0
```

- `--path` is the store directory. The command creates the store when it does not exist.
- `--data-fs-blob-dir` is the blob directory of the `Data.fs`. Without it, the command copies no blob. The report then counts a problem, and the command exits with 1:

  ```text
    problems      1
      no blob directory  1
      the Data.fs has 1 blob records, and no blob directory was given
  zoe convert: the conversion does not verify: the report lists the problems
  ```

- `--blob-dir` sets the blob directory of the store. Without it, the blobs go to `blobs` in the store directory, as in the example. Give the same directory to `<zoe>` or to `zoe serve` later.
- Never give the store the blob directory of the `Data.fs`, such as `var/blobstorage`. The store writes its new blobs there, and a pack of the store removes blob files there. The command refuses it: `--blob-dir` and `--data-fs-blob-dir` must name separate directories, and neither may lie in the other. The `Data.fs` and its blob directory are your way back: keep them as they are.
- A conversion that stops resumes: run the same command again. It copies the transactions after the last transaction of the store.
- The store keeps the last pack of the `Data.fs`: it refuses the undo of a transaction at or before that pack, and its undo log does not list one, as in FileStorage. The command writes the time of that pack at its end. So when a conversion stopped, run it to its end before you use the store.
- The conversion makes the store durable once per batch of at most 1,000 transactions or 64 MiB of pickles and blobs. The blob files of a batch wait in `tmp/` of the blob directory of the store, without a sync, until the end of the batch. Then they all go into their place with two syncs of the blob directory, and the database syncs. A crash or a kill during a batch loses only that batch: the store ends at the last transaction of the batch before, and its blob directory can hold temporary files and blob files of the lost batch. The next open of the store removes them, and the next run copies the batch again. An error of the disk while the blobs of a batch go into their place, such as a full disk, also loses the batch: the command fails, and the next run copies it again.

`zodbconvert` of ZODB also works: give it a source `<filestorage>` and a destination `<zoe>` section, with `%import zoe`. `zoe convert` also verifies the result.

`zodbconvert`, and each other tool that calls `copyTransactionsFrom`, keeps the last pack of the source too, in both directions, for a `<zoe>` section and for a client of `zoe serve`. The target refuses the undo of each transaction that the source refuses. A copy into `<zoe>` writes the time of that pack at its end, or when an error stops it. So when the process of the copy was killed, start the copy again into a new store. Do not pack the target during a copy.

A server with `--peer` refuses the copy of a packed storage: the copy fails at its first transaction at or before the last pack. Copy into a server without a peer, or with `zoe convert`. Then [give the server its peer](server.md#a-leader-and-its-standby): the standby copies the store with its last pack.

## Guards

The command checks its input before it writes anything:

- `--from-data-fs` must name a regular file that starts with the magic `FS30` of FileStorage. Another file creates no store.
- `--to-data-fs` needs `--data-fs-blob-dir`, and the store must exist. The directory of the `Data.fs` must exist too.
- A conversion never mixes its files with those of its source, also through a symbolic link. The message names both paths, and the command exits with 1:
  - `--from-data-fs` refuses one blob directory for the store and the `Data.fs`, and one inside the other. It then creates no store.
  - `--to-data-fs` refuses a `Data.fs` and a blob directory in the store directory or in the blob directory of the store. For a fork, it also refuses those of each base.
- When the store has blobs, its blob directory must hold the layout file of its blobs, and must not be the blob directory of another store. A wrong `--blob-dir` fails the command before it writes anything.
- `--to-data-fs` refuses a store that holds data of `zoe.plone` that a `Data.fs` cannot hold:
  - a registry that the backend `registry` moved into a namespace of the store;
  - a current record of a class of the package `zoe.plone`, which a client without `zoedb` loads as a broken object:

    | Class | What a site of the copy loses | The way back |
    | --- | --- | --- |
    | `zoe.plone.textindex.ZoeTextIndex` | the text searches | the profile `zoe.plone:text-uninstall` |
    | `zoe.plone.security.ZoeSecurityIndex` | every search of the catalog | `zoe.plone.security.uninstall()` |
    | `zoe.plone.properties.PrincipalProperties` | the properties of the members and groups | the profile `zoe.plone:uninstall` |
    | `zoe.plone.history.WorkflowHistory` | the workflow histories | the profile `zoe.plone:uninstall` |
    | `zoe.plone.versioning.HistoryRepositoryTool`, `zoe.plone.versioning.HistoryArchivistTool` | the versioning of its content | the profile `zoe.plone:uninstall` |

  The message names each registry, and each class with its way back. Do these steps, then pack the store with garbage collection (see [Plone](plone.md#uninstall)): an index that a step replaced stays in the store until the pack, and the command refuses it until then. The command exits with 1. A record in the history alone does not refuse.

`--force` converts such a store anyway, and writes a warning that names each registry and each class. Use it only when the copy does not need these data. `--force=false` refuses, also when `ZOE_FORCE` is set.

A command line error, such as `--force false` without `=`, exits with 2 and changes nothing on disk.

## From a store to a `Data.fs`

Stop the process that holds the store. Create the directory of the `Data.fs`, then convert:

```sh
mkdir -p var/export
zoe convert --path var/zoe --to-data-fs var/export/Data.fs --data-fs-blob-dir var/export/blobstorage
```

The output:

```text
Converted the store var/zoe into var/export/Data.fs
  transactions  5
  copied        5
  records       68
  blobs         1
  last tid      0x040c7f8a7e3a0155
  problems      0
```

FileStorage then opens `var/export/Data.fs` with the blob directory `var/export/blobstorage`. A second run copies only the transactions after the last transaction of the `Data.fs`.

The `Data.fs` keeps the last pack of the store: each transaction at or before that pack has the status `p`, so FileStorage refuses its undo. A second run does not change the transactions that the `Data.fs` holds. So after a pack of the store, convert into a new file: a second run into the old file fails with a message that names a difference, and keeps the old file.

A `Data.fs` holds no KV namespace and no sequence. The report counts the keys of the durable namespaces that it leaves out, with a warning. So the copy loses the queue of queued indexing and the locks of edit forms. Empty the queue before the conversion.

## Rename classes

When a class moves to another module or gets another name, the records of the store still name the old class. `zoe rename-class` writes the new name into the current records without Python, as zodbupdate does with a map of renames. See [the reference](../reference/cli.md#zoe-rename-class) for each option.

1. Write the map: one line for each old class, with the old name and the new name.

   ```text
   app.content.OldDocument app.content.Document
   ```

2. Stop the instance or the server. The command opens the store for writes, so it refuses a store that a process holds.
3. See what the rename would change. A dry run changes nothing:

   ```sh
   zoe rename-class --path var/zoe --map classes.map --dry-run
   ```

4. Rename:

   ```sh
   zoe rename-class --path var/zoe --map classes.map
   ```

5. Check the store:

   ```sh
   zoe verify --path var/zoe --blob-dir var/zoe/blobs
   ```

The output of the rename:

```text
Renamed the classes of the map classes.map in the store var/zoe:
  records       1520
  rewritten     312
  transactions  1
  unchanged     0
  unreadable    0
  by class:
    records  states  references  unchanged  class
        300       0          12          0  app.content.OldDocument -> app.content.Document
```

The command changes the current records only, in transactions with the user `zoe:rename-class`. The old revisions keep the old names: an undo of these transactions takes the rename back, and the history of an object still needs the old class to load an old revision. A second run with the same map changes nothing.

A record that names an old class in a form that the command does not change stays as it is, for example a class in the arguments of a `__reduce__`. The report lists each such record by its oid, and the command exits with 1 after it renamed the other records. Rename these records with zodbupdate, or keep the old class importable.

The command reads the blob files in `blobs` in the store directory. `--blob-dir` names another directory.

## Export a class to Parquet

`zoe export --parquet` writes the current records of one class as a Parquet file, with the attributes that you name: one row for each object, one column for each attribute. DuckDB, and every other reader of Parquet, then queries the objects with SQL, with no ZODB and no Python. Only the `zoe` binary has the command, not the console script of the wheel.

Stop the process that holds the store, or export from a copy, because the command takes the lock of the store. Then export:

```sh
zoe export --parquet var/items.parquet --path var/zoe --class my.module.Item --attribute title,count,modified,parent
```

Read the file with DuckDB:

```sql
SELECT oid, title, count FROM 'var/items.parquet' WHERE count > 10 ORDER BY modified;
```

- `oid` and `tid` are unsigned 64-bit integers: the oid of the object and the tid of its current record.
- A column of bools, ints, floats, strs or bytes keeps that type. A `datetime` without a time zone is a timestamp that is not adjusted. A Zope `DateTime`, and a `datetime` with a time zone of `datetime.timezone` or `pytz`, is a timestamp adjusted to UTC. A persistent reference, such as `parent` here, is the oid of its target, so a join on `oid` follows it.
- A list, a dict, an int past 64 bits, a `datetime` with another time zone, and a column whose values have several types, are text: the JSON that Loupe shows for each value. `None` and a missing attribute are null.
- `--as-of TID` exports the objects as they were at that tid, back to the pack watermark of the store.

The command changes no byte of a store that was closed cleanly. A record that does not decode is left out of the file: the report counts it on the line `not decoded`, and the command exits with 1. [The `zoe` command](../reference/cli.md#zoe-export) gives each option.

## Switch between in-process and server

Both modes use one format of the store. To change the mode, change the configuration. Convert nothing.

From in-process to a server:

1. Stop the Zope instance. It closes the store.
2. Start `zoe serve` on the store directory, with the blob directory of the store: `zoe serve --path var/zoe --blob-dir var/zoe/blobs`.
3. In `zope.conf`, replace the `<zoe>` section with a `<zeoclient>` or a `<zoeclient>` section (see [Connect clients](clients.md)). Give the client a blob cache of its own, not the blob directory of the store.
4. Start the instance.

From a server to in-process: stop the clients, stop the server, then replace the client section with a `<zoe>` section on the same store directory and blob directory.
