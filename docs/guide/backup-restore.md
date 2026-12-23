# Back up and restore

`zoe backup` writes the store into dump files in a backup directory. `zoe restore` builds a new store from them. A dump holds the time of the last pack, the transactions with their records, blobs, text deltas and vectors, the sequences, the durable KV namespaces, and the marks and the kept revisions of a pack (see [Pack](pack.md)). So a restore gives the same tids, oids, pickles and blob files, the deltas of the text indexes, the vectors, the data of `zoe.plone`, and the revisions that the marks keep. A dump has the version 6. A backup directory that holds a dump of version 2, 3, 4 or 5 needs a new full dump in a new directory. The dumps of an encrypted store are sealed (see [An encrypted store](#an-encrypted-store)).

## When to back up

With a server, back up [while it runs](#back-up-a-running-server): `zoe backup --server` reads the store from the server, and the clients go on.

`zoe backup --path` opens the store itself, and a store has one lock. So it runs only while no other process holds the store. In-process, stop the Zope instance for it. A store that a process holds gives this error:

```text
zoe backup: var/zoe: the store or its blob directory is locked by another open store
```

## Back up

```sh
zoe backup --path var/zoe --to backups/zoe
```

The first backup writes the full dump. Each later backup writes an incremental dump: the transactions after the last dump. With nothing new, the command writes nothing and exits with 0:

```text
Nothing new: the dumps in backups/zoe end at tid 0x040c7f8a22d772dd, the last tid of the store var/zoe
```

The output of the first backup:

```text
Backed up the store var/zoe into backups/zoe
  dump          backups/zoe/0000000000000000-040c7f8a22d772dd.zoedump (full)
  after tid     0x0000000000000000
  last tid      0x040c7f8a22d772dd
  transactions  5
  records       68
  blobs         1 (4096 bytes)
  sequences     0
  durable rows  0
  deltas        0
  marks         0
  kept          0
  vectors       0
```

A dump holds the blobs of its transactions. The store does not record its blob directory. When yours is not `blobs` in the store directory, give it with `--blob-dir` (`ZOE_BLOB_DIR`). It is the directory of the key `blob-dir` of the `<zoe>` section:

```sh
zoe backup --path var/zoe --blob-dir var/blobstorage --to backups/zoe
```

Without it, a store with blobs fails the command. It writes nothing and exits with 1:

```text
zoe backup: var/zoe: the store has blobs, but the blob directory var/zoe/blobs has no layout file: give the blob directory of the store with --blob-dir (ZOE_BLOB_DIR)
```

The backup directory holds one file for each dump, named after its range of tids: `<after>-<last>.zoedump`. The command never changes a dump that it wrote. Copy the whole directory to your backup media. Keep the dumps of a chain together: a restore needs each dump from the full dump on. The dumps are not compressed, and they keep the history that a later pack removes, so a backup directory only grows.

### The place of the backup directory

Keep the backup directory outside the directory of the store and outside its blob directory. A dump there is lost with the store, and a dump in the blob directory can stop the next start of the instance. The command refuses such a path, also when it already holds dumps. It writes nothing and exits with 1:

```text
zoe backup: var/zoe/dumps: the path is in /srv/plone/var/zoe, a folder of the open store; pick a path outside it
```

To keep a chain that is already there, move its dumps, then back up into the new place. The chain stays valid, because a dump holds no path. When the dumps have a directory of their own, move that directory:

```sh
mkdir -p backups
mv var/zoe/dumps backups/zoe
```

When the dumps lie between the files of the store, move only the files with the suffix `.zoedump`. The other files belong to the store:

```sh
mkdir -p backups/zoe
mv var/zoe/*.zoedump backups/zoe/
```

### The place of the backup directory

Keep the backup directory outside the directory of the store and outside its blob directory. A dump there is lost with the store, and a dump in the blob directory can stop the next start of the instance. The command refuses such a path, also when it already holds dumps. It writes nothing and exits with 1:

```text
zoe backup: var/zoe/dumps: the path is in /srv/plone/var/zoe, a folder of the open store; pick a path outside it
```

To keep a chain that is already there, move its dumps, then back up into the new place. The chain stays valid, because a dump holds no path. When the dumps have a directory of their own, move that directory:

```sh
mkdir -p backups
mv var/zoe/dumps backups/zoe
```

When the dumps lie between the files of the store, move only the files with the suffix `.zoedump`. The other files belong to the store:

```sh
mkdir -p backups/zoe
mv var/zoe/*.zoedump backups/zoe/
```

`zoe backup` knows only the blob directory `blobs` in the directory of the store. When yours is in another place, keep the backup directory out of it.

### Back up a running server

Give the server a [replication port](../reference/protocol.md#the-replication-port), with TLS and a client CA:

```sh
zoe serve --path var/zoe --listen 192.0.2.10:8100 --replication-listen 192.0.2.10:8102 \
  --tls-cert server.pem --tls-key server-key.pem --tls-client-ca clients-ca.pem
```

Then back up from any host that reaches the port. `--storage` names the store, `1` by default:

```sh
zoe backup --server 192.0.2.10:8102 --to backups/zoe \
  --tls-cert backup.pem --tls-key backup-key.pem --tls-ca server-ca.pem
```

- **The dumps** are the same as those of `--path`, and one chain can hold both. The dump ends at the last commit that the command read. A commit after it goes into the next dump.
- **The port gives the whole store** to each program that reaches it. Without `--tls-client-ca`, it asks nobody who they are. Then keep it on the loopback address, and run the command on the host of the server.
- **An encrypted store** needs TLS on the port, and its key for the command. The dumps are sealed, and the command writes no plain bytes to a file.
- **A pack** of the store waits until the command read everything. No commit waits. A first backup reads the whole store, so do not start it just before a pack.
- **The space.** During the backup, the backup directory needs about twice the bytes of the new transactions: the command first keeps what it reads in files that have no name, then writes the dump. A command that stops leaves nothing of them behind.
- **A failure of the connection** ends the command with 1, and writes no dump. Run it again.
- **A pair of servers.** Read the leader: a [standby](server.md#a-standby) opens no replication port.
- The command does not know the directories of the server. Do not put the backup directory in the directory of the store or in its blob directory. It refuses only a blob directory, which it knows by its layout file.

### A pack and the chain of dumps

A pack keeps the chain when its pack time is at or before the last backup. For example, a daily backup and a pack with `--days 7` keep the chain.

A pack breaks the chain when its pack time is after the last tid of the dumps: the pack removed history that the next dump must hold. A pack never goes past the last transaction of the store, so when no commit came after the last backup, a pack keeps the chain, also with `--days 0`. When the chain breaks, the next backup refuses, writes nothing and exits with 1:

```text
zoe backup: backups/zoe: the store was packed at tid 0x040c80440de1d2aa, after the last tid 0x040c80440d4f6f11 of the dumps; write a new full dump into a new directory
```

Then start a new chain: write a new full dump into a new backup directory, such as `zoe backup --path var/zoe --to backups/zoe-2`. Keep the old directory as long as you need the history that it holds.

### A revert and the chain of dumps

A pack with a retention window can be reverted (see [The retention window](pack.md#the-retention-window)). A chain that started after the pack does not hold what the pack removed, and no later dump of the chain gets it back. So after `zoe pack --revert`, the next backup into that directory refuses, also when nothing is new. It writes nothing and exits with 1:

```text
zoe backup: backups/zoe: the pack watermark of the store is 0x0000000000000000, before the pack watermark 0x040c7f8a35f72679 of the first dump: the dumps do not hold what the revert of that pack gave back; write a new full dump into a new directory
```

The pack watermark is the time of the last pack. Start a new chain, as after a pack that breaks the chain. A chain that started before the pack holds everything, and goes on after the revert.

- The backup cannot tell whether the pack removed something. So it also refuses after the revert of a pack that removed nothing.
- Another pack after the revert, before the next backup, can hide the revert from `zoe backup`. `zoe verify --backup` still finds what the chain lacks (see [Check a backup](#check-a-backup)). So write a new full dump right after a revert.

### The vectors and the chain of dumps

A dump holds the vectors that the store holds at the time of the backup, for the transactions of that dump only. A change of the policy of the vectors or of a model makes the follower embed the old texts again, and `zoe catalog rebuild-vectors` does so too. The new vectors belong to old transactions, so no later dump of the chain holds them. A restore then gives the old vectors, or none, and the follower embeds the texts again, with the calls to the provider.

So write a new full dump into a new directory after such a pass of the follower. During the pass, the gauge `zoe_vectors_lag_tids` shows 10,000 (see [Metrics](../reference/metrics.md#metrics)).

## Check a backup

`zoe verify --backup` restores the dumps into a scratch copy and compares the copy with the store:

```sh
zoe verify --path var/zoe --backup backups/zoe
```

```text
Compared the dumps in backups/zoe with the store var/zoe
  dumps            1
  last tid         0x040c7f8a22d772dd
  transactions     5
  records          68
  blobs            1
  sequences        0
  durable rows     0
  deltas           0
  marks            0
  kept             0
  vectors          0
Differences: 0
```

The scratch copy goes to the temporary directory, or to `--scratch DIR`. It needs room for the whole store. The command removes it at the end. A difference fails the command with 1.

The check proves that the dumps restore, and that they agree with the store up to their last tid:

- It compares the transactions, the records, the size and the hash of each blob, the text deltas, the live texts, the vectors, the ends of the sequences and the time of the last pack.
- It compares the rows of the durable KV namespaces only when the store has no commit after the last dump. So run it right after a backup.
- It does not compare the marks and the kept revisions. The report counts those of the last dump.
- It does not read the blob files of the store: `zoe verify` without `--backup` does.
- It does not tell that commits followed the last dump, or that the newest dump is missing. Compare the `last tid` of the report with the one of your last backup.
- What a pack removed from the store after the backup is no difference: the dumps keep it. The vectors that the follower embedded again are none either.

After a revert of a pack, a chain that started after that pack can lack current records of the store. The report then counts them on a line of its own:

```text
Current records that the dumps lack: 12. A revert of a pack gave them back, and the chain is incomplete: write a new full dump into a new directory
```

These records are no difference, so the line alone does not change the exit code. A restore of the chain gives a store without them. The panel "Backup" of Loupe gives the same count and the same advice (see [The operations screen](loupe.md#the-operations-screen)).

## Restore

```sh
zoe restore --from backups/zoe --path var/zoe-restored
```

```text
Restored the store var/zoe-restored from backups/zoe
  dumps         1
  last tid      0x040c7f8a22d772dd (2026-10-22 04:26:08.166 UTC)
  transactions  5
  records       68
  blobs         1
  sequences     0
  durable rows  0
  deltas        0
  marks         0
  kept          0
  vectors       0
```

- The target must not exist, or must be an empty directory. The command refuses a directory that holds a store, with `zoe restore: var/zoe-restored: holds a store; a restore never writes into a store`. To restore in place, move the damaged store away first.
- The command checks every dump before it writes anything. A damaged dump fails the restore, and the target stays empty.
- The new store keeps the last pack of the dumps: it refuses the undo of a transaction at or before that pack, and its undo log does not list one, as the store that you backed up.
- The blobs of the new store go to `blobs` in the store directory. Point `blob-dir` or `--blob-dir` there, or move the directory.

Then check the new store with `zoe verify` (see [Verify and repair](verify-repair.md)), and start the instance or the server on it.

### What a restore does not give back

- The commits after the last dump. A missing dump in the middle of the chain fails the restore, but a missing newest dump does not: the restore gives the older state. Compare the `last tid` of the report with the one of your last backup.
- The values that a sequence gave after the last dump. The new store can give them again.
- The ephemeral KV namespaces.
- The messages and the consumers of the outbox. Each consumer subscribes again.
- The derivations. They are computed again.
- The retention windows. `zoe pack --revert` cannot give back in the new store what a pack removed from the old one.
- The history that a pack removed before the full dump.
- The files of the text indexes. The next open builds them from the text deltas.
- The vectors that the store got after the dump of their transaction (see [The vectors and the chain of dumps](#the-vectors-and-the-chain-of-dumps)).

### Restore an earlier point

A restore gives the state at the last tid of the last dump in the directory. For an earlier point, copy the full dump and the dumps up to that point into a new directory, and restore from it. The names of the files give the tids. The new store does not continue the whole chain: write its first backup into a new directory.

## An encrypted store

The dumps of an encrypted store are sealed dumps (see [Encryption at rest](encryption.md)). `zoe backup`, `zoe restore` and `zoe verify --backup` take the key as the other tools do: `--encryption-key-file`, `--encryption-key-command`, or the variables `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND` and `ZOE_ENCRYPTION_KEY`.

```sh
zoe backup --path var/zoe --to backups/zoe --encryption-key-file /run/keys/zoe.key
```

- A sealed dump holds the dump in chunks that are sealed with AES-256-GCM. No file of the backup directory holds a pickle, a user, a description, a text or a blob in plain bytes, and the backup writes no plain temporary file. Each dump has a key of its own, which the key of the store wraps. The name of the file, its tids and the key id of the key of the store stay plain.
- Without the key, `zoe backup` of an encrypted store fails with 1 and writes nothing. It never writes a plain dump of an encrypted store.
- `zoe restore` of sealed dumps needs the key that made them, and makes a store that is encrypted under that key. Without a key, it fails with 1 and makes no store. With another key, it fails with 1, and the message gives the key id that the dumps need and the key id of the key given.
- `zoe verify --backup` of sealed dumps needs the key. Its scratch copy is encrypted under the key too.
- Plain dumps and a key give an encrypted store. An encrypted store holds no vectors: the restore leaves them out, and the line `vectors` of the report counts them. This is the way from a plain store to an encrypted one:

```sh
zoe restore --from backups/zoe --path var/zoe-encrypted --encryption-key-file /run/keys/zoe.key
```

### A restore under a new key

`zoe restore` takes a second key, the key of the new store, from `--new-key-file`, `--new-key-command` or the variables `ZOE_NEW_ENCRYPTION_KEY_FILE`, `ZOE_NEW_ENCRYPTION_KEY_COMMAND` and `ZOE_NEW_ENCRYPTION_KEY`, as `zoe rekey` takes its new key. With a new key, the key of the dumps opens the sealed dumps only, and the new key alone wraps the data key of the new store. This is the way to a new data key after a key leaked (see [A new wrapping key](encryption.md#a-new-wrapping-key)):

```sh
zoe restore --from backups/zoe --path var/zoe-new --encryption-key-file /run/keys/zoe.key --new-key-file /run/keys/new.key
```

| Dumps | Key of the dumps | New key | New store |
| --- | --- | --- | --- |
| sealed | A | B | encrypted under B |
| sealed | A | none | encrypted under A |
| sealed | none | any | the command fails with 1: the dumps need their key |
| plain | none | B | encrypted under B |
| plain | A | none | encrypted under A |
| plain | A | B | the command fails with 1: plain dumps take no key of the dumps |
| plain | none | none | plain |

Every refusal comes before the command writes anything, and a refused restore makes nothing at the target. A wrong key of the dumps fails with 1, and the message gives the key id that the dumps need and the key id of the key given. A new key equal to the key of the dumps is the restore without a new key. `--new-key-file` and `--new-key-command` together are a usage error, and two variables of the new key fail with 1.

### One kind of dump and one key in a chain

A backup directory holds one kind of dump, plain or sealed, and dumps under one key. A backup of an encrypted store into a directory of plain dumps fails, and so does a backup of a plain store into a directory of sealed dumps. After `zoe rekey`, the next backup into the directory of the old key fails, also when nothing is new. It writes nothing, and the message gives both key ids:

```text
zoe backup: backups/zoe: the dumps are sealed under the key 3b9c4e0d5a7f2e61, and the store has the key c04f1a92e6d83b75: a chain holds one key; write a new full dump into a new directory
```

Then start a new chain: write a new full dump into a new backup directory. Keep the old key as long as you keep a dump under it: a restore of that dump needs it.

## A `Data.fs` from a backup

The dumps are a format of ZOE. To give a backup to FileStorage, restore it, then convert the store (see [Convert](convert.md#from-a-store-to-a-datafs)).
