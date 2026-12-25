# Troubleshooting

This page lists the messages that a user of ZOE can see, with their cause and their fix. A message of the `zoe` command starts with `zoe <subcommand>:` and goes to stderr. A usage error starts with `error:` and exits with 2. A failure exits with 1.

## The store

### `the store or its blob directory is locked by another open store`

```text
zoe verify: var/zoe: the store or its blob directory is locked by another open store
```

**Cause.** Another process holds the store: a Zope instance in-process, `zoe serve`, `zoe mcp`, Loupe, or another command. A store has one lock, also for a read-only open. In-process, a second instance on the same store gets this message as a `StorageError`.

**Fix.** Stop the process that holds the store, or run the command on a copy of the store, such as a restore of a backup. For several Zope instances on one store, run a server (see [Run a server](server.md)).

### `the store was not closed cleanly: repaired the store`

```text
zoe verify: var/zoe: the store was not closed cleanly: repaired the store
```

**Cause.** A process ended without a close of the store: SIGKILL, a crash or a loss of power. Or the store was busy until its stop, and its close left commits in the log. The tool repaired the database file before it read the store. `zoe serve` writes the same words in a WARN log line, and Loupe in its window.

**Fix.** Nothing. Every commit that a client saw complete is in the store. To avoid the long repair after a kill, stop the instance and the server with SIGTERM, and give them the time of their stop (see [Verify and repair](verify-repair.md#a-store-that-was-not-closed-cleanly)).

### `the store was not closed cleanly, and its repair failed`

```text
zoe verify: var/zoe: the store was not closed cleanly, and its repair failed: Permission denied (os error 13)
```

**Cause.** The repair writes the database file `zoe.redb`, and it cannot: the file system is read-only, or the user cannot write the file.

**Fix.** Run the tool as the user that owns the store, or copy the whole store directory to a writable place and run the tool there.

### `the store has blobs, but the blob directory ... has no layout file`

```text
zoe verify: var/zoe: the store has blobs, but the blob directory /srv/empty-blobs has no layout file: give the blob directory of the store with --blob-dir (ZOE_BLOB_DIR)
```

In-process, the open raises a `StorageError` that ends with `open the store with its blob directory`.

**Cause.** The store does not record its blob directory. The open got a directory that is not the blob directory of the store: a wrong or missing `blob-dir` or `--blob-dir`, or a file system that is not mounted.

**Fix.** Give the blob directory of the store: the key `blob-dir` of `<zoe>`, or the option `--blob-dir` of `zoe` and `zoe serve`. Without the option, it is `blobs` in the store directory.

### `the blob directory ... is the one of another store`

```text
zoe verify: var/zoe: the blob directory /srv/other/blobs is the one of another store: give the blob directory of the store with --blob-dir (ZOE_BLOB_DIR). When this directory is the one of the store, remove the file .identity in it: the next open for writes writes it again
```

**Cause.** The file `.identity` of the blob directory holds the identity of another store. Or the open found none of the blob files that it looked for, and it found blob files that the store has no record of. The blob directory is the one of another store. The open changes nothing there.

**Fix.** Give the blob directory of the store, as for the message above. When the directory is the right one:

- the store and the directory come from two copies, such as a store folder put back from an older copy than its blob directory. Remove the file `.identity` in the blob directory. The next open for writes checks the blob files, then writes the file again;
- or, when the message stays without that file, the blob files of the store are lost: restore the blob directory from a backup.

### `the blob directory ... has no layout file and holds other files`

**Cause.** The blob directory has no layout file, and it holds files of another program. The open refuses it, so it removes none of these files.

**Fix.** Give an empty or a missing directory.

### `unknown store format`

```text
unknown store format: ZOE format 6: run `zoe migrate STORE` to move the store to ZOE format 7
```

**Cause.** The store has another format than the one that this build reads.

**Fix.** When the message names `zoe migrate`, stop the process that holds the store, then run `zoe migrate STORE` (see [The zoe command](../reference/cli.md#zoe-migrate)). When it does not, this build cannot move the store: open it with the build that wrote it.

### An encryption key error

In-process, these errors are `zoe.EncryptionKeyError`. A command writes the message and exits with 1.

| Message | Cause | Fix |
| --- | --- | --- |
| `the store is encrypted: give its key with ...` | the open got no key | Give the key: `encryption-key-file`, `encryption-key-command` or `ZOE_ENCRYPTION_KEY`. |
| `the store is not encrypted: open it without a key` | the open of a plain store got a key, for example from a variable that is meant for another store | Remove the key for this store. |
| `wrong key: ...`, with two key ids | the key is not the key of the store | Give the key whose key id the message names for the store. |
| `encryption key: ...` | the source of the key failed: a file that does not read, a command that fails, a text that is not a key, or two sources | Correct the source that the message names. |

See [Give the key to a store](encryption.md#give-the-key-to-a-store).

### `the open cut the damaged last entry of the write-ahead log`

```text
/srv/zoe: the open cut the damaged last entry of the write-ahead log: the commits after 0410f9c02a8b1d33 up to 0410f9c02f51a6ee are lost
```

The line is at the level ERROR. In-process, it is under the logger `zoe.storage`. `zoe serve` writes it with the name of the storage.

**Cause.** The process or the machine stopped without a close, and the last entry of the write-ahead log does not pass its checksum. The crash stopped a commit during its write, and then no client saw that commit complete. Or the disk damaged commits that were complete. The open cannot tell the two apart.

**Fix.** The store works, and its last commit is the first tid of the line. Check the disk. If a user saw a change that is gone, do that change again.

### `a finish failed: reopen the store to commit again`

**Cause.** A commit failed at its write to the disk, for example on a full disk. The outcome of that commit is unknown, so the store refuses every later commit. In-process, the error is a `StorageSystemError`.

**Fix.** Free space on the disk, then restart the instance or the server. The open of the store gives the last durable commit.

### `the text index of 0x… stops` or `the vector index does not load`

```text
WARN the text index of 0x2a stops: No space left on device (os error 28); the next try is in 8.0 s
WARN the vector index does not load: ...; the next try is in 2.0 s catalog="0x2a" index="SearchableText" model="..."
```

**Cause.** The text index or a vector index of a catalog failed: a full disk, no free file descriptor, a read that failed, a Qdrant that does not answer. The searches that need it fail with `unavailable` until the index answers again. A vector index that logs `the vector index stops at its tid` still answers, more slowly after each commit. No data is lost: the store holds each text and each vector.

**Fix.** Remove the cause, for example free space on the disk. No restart is necessary: the index tries again by itself, at the time that the line names. The wait doubles from 1 to 30 seconds after each failure, and is at least four times the time that the try took. The log then holds `answers again` or `steps again`. While it waits, the index holds no pack and keeps no memory for its search, except a vector index that stopped at its tid. When a pack ran meanwhile, the index builds again from the store.

An index that logs a line with no next try waits for another event:

| Line | Fix |
| --- | --- |
| `a text delta fails its checksum: the text index of the catalog stops` | The store is damaged. See [Verify and repair](verify-repair.md). |
| `the vector index does not load`, or `stops at its tid`, with a row that fails its checksum | As above. |
| `the vector index does not load`, or `stops at its tid`, with `vector-memory` | Give a larger `vector-memory`, then restart the process. |

### `the thread of the text indexes panicked` or `the thread of the vector indexes panicked`

**Cause.** A fault of ZOE in the work on an index. The line is at ERROR. The panic itself is on stderr, just before.

**Fix.** The index tries again by itself, as after a failure, and the other indexes go on. When the line comes back, report the fault with the lines of stderr. Read them first: the message of a panic can hold a piece of a text of the site.

## The command line

### `error: unexpected argument 'false' found`

```text
error: unexpected argument 'false' found

Usage: zoe pack [OPTIONS] --path <STORE> --days <N>
```

**Cause.** A boolean option takes its value only with `=`. The command read `false` as a second argument.

**Fix.** Write `--pack-gc=false`. The same holds for `--read-only`, `--shared-blob-dir`, `--dry-run` and `--force`. An option alone means `true`.

### `this build has no ...; run the zoe binary`

```text
zoe serve: this build has no server; run the `zoe` binary
```

**Cause.** You ran `zoe serve`, `zoe mcp`, `zoe feed`, `zoe export` or `zoe admin` through the console script of the wheel, which does not hold these commands. The message names the missing part: `no server`, `no MCP server`, `no feed`, `no Parquet writer` or `no admin calls`.

**Fix.** Run the static `zoe` binary (see [Install](install.md#the-binary-and-the-image)). `python -m zoe.serve` also runs the binary.

### `zoe convert: ... not a FileStorage file`

```text
zoe convert: notes.txt: not a FileStorage file: the magic is not "FS30"
```

**Cause.** The file of `--from-data-fs` is not a `Data.fs`.

**Fix.** Give the `Data.fs` itself, not its index, its lock file or a directory. The command created nothing.

### `zoe convert: ... Data.fs.lock: No such file or directory`

```text
zoe convert: var/export/Data.fs.lock: No such file or directory (os error 2)
```

**Cause.** The directory of the `Data.fs` of `--to-data-fs` does not exist.

**Fix.** Create the directory, then run the command again.

### `zoe convert: the conversion does not verify`

**Cause.** The report lists a problem: the target differs from the source. A conversion from a `Data.fs` without `--data-fs-blob-dir` counts each blob record as a problem.

**Fix.** Read the problems in the report. Give `--data-fs-blob-dir` when the `Data.fs` has blobs, then run the command again: it resumes after the last transaction of the store.

### `zoe convert: ... the store holds ... of the classes of zoe.plone`

```text
zoe convert: var/zoe: the store holds 2 records of the classes of zoe.plone. A client without zoedb loads them as broken objects, so a site of the copy fails where it uses them:
  zoe.plone.security.ZoeSecurityIndex: 1 record (0x0000000000000051): call zoe.plone.security.uninstall() in an instance that has the backend security
  zoe.plone.history.WorkflowHistory: 1 record (0x000000000000002d): import the profile zoe.plone:uninstall on each site
Do the step of each class first, in this order: it gives the stock values back. Then pack the store with zoe pack, with its GC, at a time after the last step: the pack removes the records that no object references, such as those of an index that a step replaced, of a deleted member or of deleted content. Then convert. Or give --force (ZOE_FORCE) to convert anyway.
```

**Cause.** `--to-data-fs` found records of the classes of `zoe.plone`, which a client without `zoedb` loads as broken objects. A moved registry gives a message of the same kind, which names `move_back`.

**Fix.** Follow the steps of [Uninstall](plone.md#uninstall): move each registry back, do the step that the message names for each class, then pack the store with garbage collection. When the message still names an index after its step, the store holds the old record of the index: pack it. Or give `--force` when the copy does not need these data.

### `zoe pack`: the store has no root object

```text
zoe pack: var/zoe: the store has no root object (oid 0) at the pack time or after it, so a pack with garbage collection would remove its older objects: check the store, or pack it with pack-gc false
```

**Cause.** A pack with garbage collection keeps the objects that the root object reaches. This store has none, so each older object would go. The store is damaged or a partial copy, or a program filled it without `ZODB.DB`. The pack and its dry run change nothing. An instance and a client of `zoe serve` get the same text as a `StorageError`.

**Fix.** Check the store with `zoe scrub` and `zoe verify` (see [Verify and repair](verify-repair.md)), and restore a backup when the root object is lost. When the store needs no root object, pack it with `--pack-gc=false`: the pack then removes old revisions only.

### `zoe restore`: the target holds a store

```text
zoe restore: var/zoe-restored: holds a store; a restore never writes into a store
```

**Cause.** `zoe restore` builds a new store. It refuses a directory that holds a store.

**Fix.** Give a new or an empty directory. To restore in place, move the old store away first.

### `zoe backup`: the store was packed after the last tid of the dumps

```text
zoe backup: backups/zoe: the store was packed at tid 0x040c80440de1d2aa, after the last tid 0x040c80440d4f6f11 of the dumps; write a new full dump into a new directory
```

**Cause.** A pack ran past the last backup. It removed history that the next dump of the chain must hold, so the command writes nothing.

**Fix.** Write a new full dump into a new backup directory: `zoe backup --path var/zoe --to backups/zoe-2`. Keep the old directory as long as you need its history. To keep one chain, pack only as of a time at or before the last backup (see [Back up and restore](backup-restore.md#a-pack-and-the-chain-of-dumps)).

## `zoe serve`

### `no store to serve`

```text
error: no store to serve: give --path, --storage or a [storages.NAME] table of --config
```

**Cause.** The command got no store. It exits with 2.

**Fix.** Give `--path`, a `--storage NAME=PATH`, or a `[storages.NAME]` table in the configuration file.

### The port is in use

```text
zoe serve: cannot listen on 127.0.0.1:8100: Address already in use (os error 98)
```

**Cause.** Another process listens on the address of `--listen` or `--admin-listen`. The server creates no store and exits with 1.

**Fix.** Stop the other process, or give another port. On a unix domain socket, the server removes a socket file on which no process accepts connections, and fails when a process accepts there.

### `accept failed: Too many open files`

```text
WARN zoe_server::serve::failures: accept failed: Too many open files (os error 24) port="zeo" failures=9
```

**Cause.** The server reached its limit of open files. Each connection takes one descriptor, and a Zope process on the native client opens several. The new connections wait. The server tries again after 100 ms, then after a time that doubles with each failure, up to 1 second. A commit that must open a file, such as one with a blob, can fail at the limit.

**Fix.** The server raises its soft limit to the hard limit at its start, and logs the result as `the limit of open files`. Raise the hard limit to 65,536 or more: `LimitNOFILE=` in the systemd unit, `minfds` in the section `[supervisord]` of supervisor (see [Deploy on a host](deploy-host.md#the-limit-of-open-files)), or the container runtime of the node (see [Deploy on Kubernetes](deploy-kubernetes.md#how-the-pod-runs)). Then restart the server. When the log also holds `too many connections that did not register`, look for the peers that connect and send nothing: limit the ZEO port to the hosts of the instances.

### The configuration file

A file that does not parse, an unknown key, a value of the wrong type and a `[storages.NAME]` table without `path` exit with 2, before the server creates anything. The message names the file and the key, such as `the configuration file zoe.toml: no-such-key is not a key of the file`. [The configuration file of zoe serve](../reference/config-file.md#errors) lists the errors.

### `the server acknowledges the commits alone`

A server with `--peer` waited `--replication-timeout` for its standby. The line gives the reason. The clients work, but a loss of this server loses the commits from then on. Bring the standby back: the server then waits for it again by itself (see [A leader and its standby](server.md#a-leader-and-its-standby)).

### `/readyz` answers not ready

`/readyz` answers 503:

| Body | Cause | Fix |
| --- | --- | --- |
| `starting` | the stores still open. An open after a crash repairs the database file and takes longer. With `--peer`, the server also waits for its standby, `--replication-timeout` at most. | Wait. Give the startup probe time. |
| `NAME: standby` | the server is the standby of a pair. | Nothing: send the clients to both servers. Without a leader, [promote](server.md#change-the-leader) it. |
| `NAME: waiting: REASON` | a server with `--peer` led before, and cannot know if it was replaced: the peer does not answer, or both servers led. | Start the other server. When it does not come back, promote this one with `--leader-is-stopped` (see [Who leads after a start](server.md#who-leads-after-a-start)). |
| `NAME: stopped: REASON` | the store cannot follow the new leader without a loss, or it does not open. | Read the reason (see [The old leader comes back](server.md#the-old-leader-comes-back)). |
| `stopping` | the server got SIGTERM or SIGINT | Nothing: the readiness probe keeps the clients away during the stop. |
| `NAME: draining` | a `zoe admin drain` of the storage runs | Wait for its report. |
| `NAME: drained` | the storage is in maintenance mode | Resume it: `zoe admin resume --admin HOST:PORT --storage-name NAME` (see [Maintenance mode](server.md#maintenance-mode)). |
| `NAME: not ready: the lock table held entries at the open` | the lock table of the store held entries just after the open. The lock table lives in memory, and a new open starts with an empty table, so this is a fault of ZOE. | Restart the server. Report the fault with the log of the start. |

## The clients

### A stock ZEO client does not connect

**Cause.** `zoe serve` speaks only the msgpack protocol of ZEO 6, and the client has no `msgpack`. The log of the instance shows an error for each try, then the client raises `ClientDisconnected`:

```text
ERROR ZEO.asyncio.smp: Processing message `b'M5'` failed
ModuleNotFoundError: No module named 'msgpack'
```

**Fix.** Install `msgpack` 1 or later in the Python environment of the instance. The extra `zoedb[plone]` installs it.

### `ReadOnlyError` at the start

**Cause.** The client asks to write, and the store serves reads only: `--read-only`, `read-only = true` for the store, or a client certificate of `--tls-read-only-client-ca`.

**Fix.** Serve the store for writes, or give the client `read-only true`, or `read-only-fallback true` to connect read-only when it cannot write (see [Connect clients](clients.md#the-read-only-fallback)).

### `ValueError` at the start

**Cause.** The key `storage` of the client names a store that the server does not serve. The server answers the `register` of the client with `ValueError`, and the client does not connect.

**Fix.** Give a storage name of the server. The store of `--path` has the name `1`. Each `--storage NAME=PATH` and each `[storages.NAME]` table gives its name.

### `ConflictError` after a wait

**Cause.** A commit waited longer than the lock timeout for the lock of an object, 10 seconds by default. Another transaction held that lock: a long commit, or a client that stopped during its commit.

**Fix.** Zope retries the request. When it happens often, look for the slow commits with `--lock-warn` and `--transaction-warn` (see [Monitoring](monitoring.md#logs)). `--transaction-timeout` closes a client that holds its locks too long after its vote.

### A conflict that happened once

**Cause.** A `ConflictError` or a `ReadConflictError` that Zope logged, under a load that no test gives again. The Zope log gives its oid and its time, not what the transaction read and wrote.

**Fix.** Record the conflicts, then raise one again on a fork with `zoe replay` (ADR 0068):

1. Start `zoe serve` with `--conflict-log FILE`, or give `conflict-log` to the `<zoe>` section of an in-process site. Each conflict of a vote then gets one record in the file, with the pickles that the transaction stored. To record what each transaction read too, give `read-sets 1` to `<zoeclient>` or `<zoe>`, or a smaller share such as `0.1`.
2. Find the record: `zoe replay --list --conflict-log FILE --oid OID --since TIME` prints one line for each record, with its id.
3. Copy the store, or stop the server, so that no process holds it. Then run `zoe replay --path STORE --fork DIR --conflict ID --conflict-log FILE`. The report gives the read set, the write set and the conflict that the vote raises on the fork. The command exits with 0 when it is the recorded conflict.
4. For a conflict that the resolver of a class refused in the client (the side `client`), add `--python` and run the console script `zoe` of the wheel `zoedb` in the environment of the site, so that the classes import. `--python-script SCRIPT` runs a Python file on the fork before the abort, with `db`, `record` and `raised`.
5. Open the fork with Loupe or with `zoe.Storage`, then delete its directory. The store keeps its bytes.

A record holds pickles of the site: keep the file as you keep the store, and never send it to a log or a ticket. A conflict of a text index, a `ConflictError` on the oid of the catalog, gets no record, and a replay does not raise again a conflict on a blob. See [The `zoe` command](../reference/cli.md#zoe-replay).

### `--conflict-log refuses an encrypted store`

```text
error: --conflict-log refuses an encrypted store: a record holds pickles in plain bytes, and a key source names the encryption key of a store
```

**Cause.** A record of the conflict log holds the pickles of a transaction in plain bytes, outside the sealed frames of an encrypted store. So `zoe serve` refuses `--conflict-log` when a store has a key source, or when a `ZOE_ENCRYPTION_KEY*` variable is set. `zoe.Storage` raises `ValueError` with the same reason for `conflict_log` with a key, or on an encrypted store.

**Fix.** Make a plain copy of the store to record conflicts on, or record none. The read sets (`read-sets`) stay allowed on an encrypted store.

### `--python runs the resolver of ZODB, and this binary has no Python`

```text
zoe replay: --python runs the resolver of ZODB, and this binary has no Python: run the console script zoe of the wheel zoedb, installed in the environment of the site
```

**Cause.** `zoe replay --python` runs `_p_resolveConflict` of the classes of the site. The static binary has no interpreter.

**Fix.** Run the console script `zoe` of the wheel `zoedb` in the virtual environment of the site, such as `bin/zoe` of a buildout, with the same arguments.

### ZConfig refuses `%import zoe` with `%import ZEO`

```text
ZConfig.SchemaError: type name cannot be redefined: 'ssl'
```

**Cause.** The components of ZEO and of `zoedb` both declare a section `<ssl>`, so one file cannot import both.

**Fix.** Use `<zoeclient>` with `native false` and its `<ssl>` section in place of `<clientstorage>` of ZEO (see [Connect clients](clients.md#tls)).

## In-process

### `<zoe> needs path`

```text
ValueError: <zoe> needs path, or the ZOE_PATH variable
```

**Cause.** The `<zoe>` section has no `path`, and the variable `ZOE_PATH` is not set.

**Fix.** Give `path` in the section, or set `ZOE_PATH`.

### `zoe.WrongThread`

**Cause.** A thread called a method of a transaction that another thread began, such as `store` or `tpc_vote`. The thread that begins a transaction drives it. Application code that shares a connection between threads gets this error.

**Fix.** Give each thread its own connection.

### `RuntimeWarning: The global interpreter lock (GIL) has been enabled`

**Cause.** On the free-threaded CPython 3.14t, a C extension that does not declare that it runs without the GIL turns the GIL back on.

**Fix.** See [Known issues](known-issues.md#the-free-threaded-cpython-314t).

## Plone

### `no backend ... of zoe.plone`

```text
ValueError: no backend 'search' of zoe.plone: use locking, indexing, registry, catalog, security, scales, versioning or reindex
```

**Cause.** `ZOE_PLONE_BACKENDS` names a backend that does not exist. The instance does not start.

**Fix.** Use the names that the message gives, separated by commas (see [The backends](plone.md#the-backends)).

### `Unsupported` on each request, from the registry

**Cause.** The registry of the site is a copy whose records stayed in the namespaces of another store: a copy through `zodbconvert`, `zoe convert --force`, a zexp or a copy of the site.

**Fix.** On the source store, move the registry back with `zoe.plone.registry.move_back`, then copy again. When the source is gone, `zoe.plone.registry.reset` gives the copy empty records, and an import of the profiles of the site gives the default values back.

### `the catalog 0x… gets no mirror` or `index_unavailable`

```text
the catalog 0x2a gets no mirror: uids is not the inverse of paths: they differ in length
```

**Cause.** The catalog of a site is damaged: a path catalogued twice, a ghost rid, a UUIDIndex without its forward entry, or a half-catalogued row. The mirror never guesses a value, so the store refuses the catalog or the index, and the searches take the Python path. `zoe.plone` logs a warning that names `@@zoe-catalog-repair`.

**Fix.** Make a backup of the store. Open `@@zoe-catalog-repair` on the site as a Manager for the dry run, then POST `repair=1` with the token of plone.protect, or run `zoe.plone.catalog_repair.repair` in a script (see [The repair of a damaged catalog](plone.md#the-repair-of-a-damaged-catalog)). When the report gives `mirror` `next_open`, restart the process that opens the store: the mirror builds at its next open.

### `a search of the catalog 0x… takes the Python path`

```text
catalog mirror: a search of the catalog 0x2a takes the Python path (index_unavailable): the order: no record of 0x2b before the tid
```

**Cause.** The store did not answer a search of the catalog, and the search took the Python path of ZCatalog, with the stock results. The words in parentheses give the reason, and the text after them, the `why` of the reply, gives the cause: it names the index, the oid or the rid, never a value of the query. `zoe.plone` logs the first text of each reason at WARNING, once for each process, and each later new text of that reason at DEBUG. The reason `not_ready`, a mirror that builds after a start, logs its first text at INFO. A cause that `@@zoe-catalog-repair` mends goes to the log once, with the name of the view (see above).

**Fix.** Read the reason and the text. `not_ready` while the mirror builds after a start is normal, and logs at INFO. To count the searches of a process, call `zoe.plone.catalog._counts_now()` in a debug session of the instance, or set `ZOE_PLONE_CATALOG_COUNTS` (see [Environment variables](../reference/environment.md)): the process then adds its counts to that file when it exits. `fallbacks` gives the searches of the Python path by reason and side, and `whys` the texts of each reason of the store, with their counts. A reason keeps at most 50 texts, and counts the others under `(other texts)`. For an `index_unavailable` that names a rid outside `paths`, repair the catalog. For the other reasons, see [The reasons of the Python path](../reference/python-api.md#the-reasons-of-the-python-path).
