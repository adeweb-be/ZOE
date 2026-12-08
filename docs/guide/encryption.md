# Encryption at rest

An encrypted store keeps the content of its files secret from a reader who does not have its key: a stolen disk, a copy of the store folder, a backup of the file system. Each frame of each table is sealed with AES-256-GCM: the pickles, the users and the descriptions, the namespaces, the sequences, the text deltas, the derivations, the messages and the consumers of the outbox, the marks and the kept revisions. The write-ahead log and the spill files of a transaction are sealed too. ADR 0065 gives the design.

Encryption at rest does not protect a running process. The ZEO port gives the pickles to each client (TLS guards the port), and the admin port gives the users and the descriptions in the feed. Keep both on a private address.

This build does not seal blob files or dumps yet. So an encrypted store refuses a blob, and `zoe backup` refuses an encrypted store (see [What this build does not do](#what-this-build-does-not-do)).

## Make a key

The wrapping key is 32 random bytes. Its text is 64 hexadecimal digits, or the standard base64 of the 32 bytes.

```sh
umask 077
openssl rand -hex 32 > /etc/zoe/zoe.key
```

Keep the file with the mode `0600`, readable by the user of the process only. The store does not check the mode.

The key is the one secret of the store. A lost key loses the store, and every copy of it. Keep a copy of the key outside the machine and outside the cluster, apart from the copies of the store.

## Give the key to a store

A store takes its key from one source:

| Source | `<zoe>`, `zoe://`, `<zoe-server>`, `[storages.NAME]` | `zoe.Storage` | The `zoe` command | Environment |
| --- | --- | --- | --- | --- |
| a file | `encryption-key-file PATH` | `encryption_key_file` | `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` |
| a command | `encryption-key-command COMMAND` | `encryption_key_command` | `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` |
| the key text | none | none | none | `ZOE_ENCRYPTION_KEY` |

- A file or a command that the store names wins over the environment. Two sources of one store, or two variables, fail the open.
- The variables give the key of each store that the process opens and that names no source. A process that opens a plain store and an encrypted store gives the encrypted one a file or a command.
- The key text itself is never a key of a configuration or an argument of a command.
- Prefer a file or a command to `ZOE_ENCRYPTION_KEY`: the user of a process can read its environment.

A store is encrypted from its creation. A new store opened with a key is encrypted. A new store opened without a key is plain, and stays plain.

```
%import zoe
<zodb_db main>
  <zoe>
    path var/zoe
    encryption-key-file /etc/zoe/zoe.key
  </zoe>
  mount-point /
</zodb_db>
```

```python
import zoe

storage = zoe.Storage("var/zoe", encryption_key_file="/etc/zoe/zoe.key")
```

### A key command

A key command prints the key text on its standard output. It is the way to a key management service: the command line of the tool of the service, or a script.

```
encryption-key-command /usr/local/bin/zoe-key main
```

- The store splits the command on white space into a program and its arguments, and runs it with no shell and no quoting. A command that needs a shell, a pipe or quotes is a script.
- It runs at each open of the store, and once at the start of `zoe serve`, with the environment of the process and the standard input closed.
- Its standard error is the standard error of the process, so the messages of the tool reach the logs. A command must never print the key there.
- An exit status other than 0, a run of more than 30 seconds, an output of more than 4 KiB, or an output that is not a key text fails the open. The message names the program and the status, never the output.

### The errors

| Case | `zoe.Storage` | The `zoe` command |
| --- | --- | --- |
| an encrypted store without a key | `zoe.EncryptionKeyError` | exit code 1 |
| a key that is not the key of the store | `zoe.EncryptionKeyError`, with the key id of the store and of the key given | exit code 1, the same message |
| a key for a plain store | `zoe.EncryptionKeyError` | exit code 1 |
| a source that fails, or two sources | `zoe.EncryptionKeyError` | exit code 1; two options are a usage error, exit code 2 |

The key id is the first 8 bytes of a hash of the key, in hexadecimal. It is not secret: it tells which key a store needs. No message, log line, metric or trace holds a key.

## Run a server

`zoe serve` takes a key source for each store. The options `--encryption-key-file` and `--encryption-key-command` are for the store of `--path`. A `[storages.NAME]` table of the configuration file, or a `<storage NAME>` section of `<zoe-server>`, names the source of its store. A store that names none takes its key from the variables. The server reads each key once, at its start.

```toml
path = "/var/lib/zoe/main"
encryption-key-file = "/etc/zoe/main.key"

[storages.catalog]
path = "/var/lib/zoe/catalog"
encryption-key-command = "/usr/local/bin/zoe-key catalog"
```

`python -m zoe.serve` gives `zoe serve` the path of a key file or the command, in its configuration file, and keeps the variables of the key sources in the environment of the server. So the key never shows in the arguments of the process.

On Kubernetes, mount the key from a secret as a file, and give its path. A secret volume mounts its files with the mode `0644` by default: set `defaultMode: 0400`.

## The tools

| Tool | Key |
| --- | --- |
| `zoe verify`, `zoe pack`, `zoe rename-class`, `zoe export`, `zoe mcp`, `zoe fork` | needed: they read the pickles |
| `zoe convert` | with `--from-data-fs`, a key makes the new store encrypted; with `--to-data-fs`, the store needs its key and the `Data.fs` is plain |
| `zoe restore` | with a key, the new store is encrypted |
| `zoe rekey` | the current key and the new key |
| `zoe scrub` | none: it checks the stored bytes and opens no seal |
| `zoe migrate` | none: it reads the format of the store first |
| `zoe backup` | none: it refuses an encrypted store in this build |

A fork of an encrypted base is encrypted, with a data key of its own that the key of the base wraps. One key opens the fork and its base.

## Encrypt an existing store

No tool encrypts a store in place. Make an encrypted copy from the dumps of the plain store:

```sh
zoe backup --path var/zoe --to var/dumps
zoe restore --from var/dumps --path var/zoe-encrypted --encryption-key-file /etc/zoe/zoe.key
zoe verify --path var/zoe-encrypted --encryption-key-file /etc/zoe/zoe.key
```

Then remove the plain store, its dumps and every other plain copy. A copy that stays plain keeps the data in plain bytes.

## A new wrapping key

`zoe rekey` wraps the data key of a store under a new wrapping key. It writes one row: no frame changes, so it takes the same short time on any store. No process may hold the store.

```sh
openssl rand -hex 32 > /etc/zoe/new.key
zoe rekey --path var/zoe --encryption-key-file /etc/zoe/zoe.key --new-key-file /etc/zoe/new.key
```

After it, the store opens with the new key only. A fork has one row in each folder: run `zoe rekey` on the fork and on each base.

`zoe rekey` does not revoke a key that leaked. The data key stays the same, and the old row stays in the free pages of the database file and in each copy of the folder. A holder of the old key and of such a copy gets the data key. After a leak, make a new data key: restore the dumps of the store into a new store with a new key, as in [Encrypt an existing store](#encrypt-an-existing-store), and remove the old store and its copies.

## What stays plain

Readable in the store folder without the key:

- the keys of every table: the oids, the tids and so the time of each commit, the names of the sequences, the names and the keys of the namespaces. Never put a secret or a personal identifier in the key of a namespace;
- the transaction index (the oids of each transaction), the expiry of each ephemeral key;
- the frame headers: the size of each record, and with `compression zstd` a size that depends on the content;
- the headers of the entries of the write-ahead log.

Plain outside the store folder:

- the caches of a ZEO client, the cache file and the blob cache;
- the resolution log of `resolution-log`: users, descriptions and keys of merged buckets;
- a `Data.fs` that `zoe convert --to-data-fs` writes, and the Parquet file of `zoe export`;
- the memory, the swap and the core dumps of each process that holds the key.

A memory snapshot of a running writer, such as a snapshot of a virtual machine, must resume once at most. Two copies that resume from one snapshot both go on with the same nonces. Take such a snapshot with no writer open, or resume it once.

Encryption at rest does not replace the disk encryption of the system. Use both.

## What this build does not do

- An encrypted store refuses a blob: `storeBlob`, `restoreBlob` and `temporaryDirectory()` raise `ZODB.POSException.Unsupported`, and a blob upload through `zoe serve` fails. Sealed blob files come with a later build.
- `zoe backup` of an encrypted store fails with 1 and writes no dump. It never writes a plain dump of an encrypted store. Sealed dumps come with a later build. Until then, copy the folder of the closed store: its files are sealed.
- The text index of a catalog is not refused yet. Do not register a text index in the enhanced mode on an encrypted store: its `text/` folder holds the plain words of the documents.
