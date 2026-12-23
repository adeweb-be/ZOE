# Run a server

`zoe serve` serves ZOE stores to ZEO clients over the ZEO 6 protocol. It replaces `runzeo` of ZEO. The clients stay as they are: a stock `ZEO.ClientStorage` connects. The server is the static `zoe` binary, with no Python inside (see [Install](install.md#the-binary-and-the-image)).

## Quickstart

Start a server on one store:

```sh test:serve
zoe serve --path var/zoe --listen 127.0.0.1:8100 --admin-listen 127.0.0.1:8101
```

The server creates the store when it does not exist. When it is ready, it writes two lines on stdout:

```text
admin 127.0.0.1:8101
listening 127.0.0.1:8100
```

The logs go to stderr. The store of `--path` has the storage name `1`, the default of ZEO.

Ask the admin port if the server is ready:

```sh test:readyz
curl http://127.0.0.1:8101/readyz
```

It answers `1: ready`, with the status 200. Connect a stock ZEO client, which needs the package `msgpack`, then commit and read an object:

```python test:client
import ZEO

db = ZEO.DB(("127.0.0.1", 8100))
with db.transaction() as connection:
    connection.root()["greeting"] = "hello"
with db.transaction() as connection:
    print(connection.root()["greeting"])
db.close()
```

Stop the server with Ctrl-C or SIGTERM. It completes the commits that it received, closes the store cleanly and exits with 0.

[Connect clients](clients.md) gives the `zope.conf` of a Zope or Plone instance.

## Several stores

One server serves several stores, each under its own storage name. `--storage NAME=PATH` adds a store:

```sh
zoe serve --listen 127.0.0.1:8100 --storage main=var/main --storage catalog=var/catalog
```

A client selects a store by its storage name: the key `storage` of its section. A Plone site with mount points uses one client section for each mount point, all on one server.

## A configuration file

`zoe serve --config FILE` reads the options from a TOML file. The keys are the options without `--`:

```toml test:zoe.toml
path = "var/zoe"
listen = "127.0.0.1:8100"
admin-listen = "127.0.0.1:8101"
shutdown-timeout = "30s"
```

```sh test:serve-config
zoe serve --config zoe.toml
```

Each `[storages.NAME]` table adds a store under the storage name `NAME`, with its own `path`, `blob-dir`, `read-only`, `pack-gc` and `quota`.

For each option, the command line wins over the environment twin, `ZOE_*`, and the twin wins over the file. The source of an encryption key is [an exception](../reference/config-file.md#precedence). [The configuration file of zoe serve](../reference/config-file.md) gives the rules and a file with named stores.

## A `<zoe-server>` section, for buildout users

`python -m zoe.serve -C FILE` reads a `<zoe-server>` section of a ZConfig file, and starts `zoe serve` with its settings. A buildout can then write the settings of the server with the other files of the instance:

```xml test:zoe-server.conf
%import zoe
<zoe-server>
  path var/zoe
  listen 127.0.0.1:8100
  admin-listen 127.0.0.1:8101
</zoe-server>
```

```sh test:serve-zconfig
python -m zoe.serve -C zoe-server.conf
```

The Python of the command needs the `zoedb` wheel. The wheel has no server, so `zoe.serve` runs the `zoe` binary: the key `binary` of the section, else the variable `ZOE_BINARY`, else the `zoe` binary on the `PATH`. The process of the binary replaces the Python process, so a supervisor stops the server with SIGTERM as before. A `<storage NAME>` subsection adds a named store. [zope.conf sections](../reference/zope-conf.md#zoe-server) lists the keys.

## Common options

| Option | Use it to |
| --- | --- |
| `--blob-dir DIR` | keep the blobs of the store of `--path` outside the store directory. Give the same directory at each start. |
| `--lock-timeout SECONDS` | change how long a commit waits for the lock of an object, 10 seconds by default |
| `--read-only[=BOOL]` | serve each store for reads only |
| `--pack-gc=false` | pack without garbage collection, for a site with mount points (see [Pack](pack.md)) |
| `--log-format json` | write one JSON object for each log line |
| `--lock-warn SECONDS`, `--transaction-warn SECONDS` | log each lock held, and each transaction open, longer than this; `zoe_long_locks_total` and `zoe_slow_transactions_total` count them |
| `--max-record-size BYTES`, `--max-transaction-size BYTES`, `--max-blob-size BYTES` | refuse a record, a transaction or a blob over this size, such as `16MB`: the vote fails with `StorageError`, which names the key. No limit by default |
| `--staging-memory BYTES` | change how many bytes of pickles one transaction keeps in memory before a spill file, 16 MiB by default |
| `--quota BYTES` | refuse the votes that store into the store of `--path` while it holds this many bytes or more, such as `50GB`; see [Quotas](#quotas). No quota by default |
| `--shutdown-timeout SECONDS` | change the longest wait of a stop for the calls and the connections, 30 seconds by default; the stores close after it |

A boolean option alone means `true`. To give `false`, write it with `=`: `--pack-gc=false`. `--pack-gc false` is a usage error, and the command exits with 2.

[The zoe command](../reference/cli.md#zoe-serve) lists every option of `zoe serve`, its twin and its default.

## Quotas

A quota keeps one store from filling the disk of the others. Give it with `--quota` for the store of `--path`, or with the key `quota` of a `[storages.NAME]` table:

```toml
[storages.catalog]
path = "var/catalog"
quota = "50GB"
```

When the store holds its quota or more, a vote that stores a record or a blob fails with `StorageError`. The text names the storage and `quota`. The vote writes nothing and holds no lock, and the connection stays open. The other storages of the server do not see it. A read, a pack, an undo and a put of a derivation never check the quota, so a pack frees room, and the next commits pass.

The quota counts the bytes of the rows of the store: the keys and the values, the commits of the write-ahead log as the rows that they become, and the blob files. This number is below the disk use of the store by the overhead of redb: its branch pages, the free space in its pages and its free pages. The overhead is large: in a measure, a store of 1.1 GB of rows had a `zoe.redb` of 2.2 GB. So give the disk room for the quota and that overhead. `zoe_store_bytes` gives the number of each storage, and `zoe_quota_bytes` its quota: watch the two on the [metrics](../reference/metrics.md) to act before the votes fail.

At the start, a thread counts the rows of each store with a quota. The start does not wait for it. Until the count ends, the length of `zoe.redb` stands in for the rows, so a store near its quota can refuse votes for that time. Meanwhile, redb reuses no page that the writes free, so the file can grow.

## A unix domain socket

A listen address with a `/` is the path of a unix domain socket:

```sh
zoe serve --path var/zoe --listen ./zeo.sock
```

A client gives the same path as its server address. The path must be shorter than 108 bytes. At its start, the server removes a socket file on which no process accepts connections. At its stop, it removes its socket file.

## TLS

`--tls-cert FILE` and `--tls-key FILE` make the ZEO port speak TLS. Both files are PEM.

```sh
zoe serve --path var/zoe --listen 10.0.0.5:8100 \
  --tls-cert server.pem --tls-key server-key.pem \
  --tls-client-ca clients-ca.pem
```

- `--tls-client-ca FILE` asks each client for a certificate that chains to one of these CA certificates.
- `--tls-read-only-client-ca FILE` adds a second CA. The holder of a certificate of this CA connects read-only only. Use it for tools that only read.
- The MCP listener and the [replication port](backup-restore.md#back-up-a-running-server) take the same options.
- The admin port stays plain HTTP.
- The server reads the files at its start only. To change a certificate, restart the server.

TLS needs a `HOST:PORT` address, not a socket. [Connect clients](clients.md#tls) gives the side of the clients.

## Clients and locks

The admin port tells which clients a storage has, and which locks their transactions hold. Both commands print one JSON object, and neither delays a commit:

```sh
zoe admin clients --admin 127.0.0.1:8101 --storage-name 1
zoe admin locks --admin 127.0.0.1:8101 --storage-name 1
```

`zoe admin clients` gives each registered connection: its label or its address, whether it is read-only, and its open transaction with its state (`open`, `voting` or `voted`) and its age. `zoe admin locks` gives each lock of a voted transaction: the oid, the mode and the connection that holds it. A vote that waits for a lock shows as `voting` in the clients, and the holder of the lock shows in the locks. Use them before a drain, to see which transactions it waits for. [The admin calls](../reference/protocol.md#the-admin-calls) gives the keys of each reply.

The server takes at most 384 open transactions at once, for all its storages and clients together. A transaction counts from its `tpc_begin` to its end, and so does a client that holds early locks. A client has one open transaction for each connection that commits, so a site stays far below the bound. Past it, a transaction does not begin: its vote fails with `StorageError`, whose text gives the bound, and the client keeps its connection. The loads and the other commits go on. A transaction that a client leaves open counts until the client goes on or its connection ends. `zoe admin clients` shows it with its age, and `--transaction-timeout` closes the connection of a transaction that stays open after its vote.

## Maintenance mode

A drain empties one storage of its clients while the server and its other storages keep running. Use it before a pack with a full stop, a migration or a restore of that store.

```sh
zoe admin drain --admin 127.0.0.1:8101 --storage-name 1 --timeout 60
```

During the drain, the server:

1. refuses each new client and each new transaction of the storage, with `StorageError`; a stock client tries again later;
2. lets each transaction whose first vote started finish, for `--timeout` at most, the `--shutdown-timeout` of the server by default;
3. closes each connection of the storage as at a stop: the client gets the reply of each `tpc_finish` that the server received, then a clean close;
4. checks that the store holds no lock and folds its log.

Then the command prints the report, one JSON object, and exits with 0:

```json
{"storages":[{"storage":"1","state":"drained","connections_closed":12,"transactions_finished":3,"transactions_aborted":1,"last_tid":"0x03f1a2b3c4d5e6f7"}]}
```

The storage stays drained: it accepts no client and commits no transaction. The work of the server on the store goes on. Once a minute, it removes the expired rows of the ephemeral namespaces, the messages that every consumer passed and the rows of the retention windows that are due. The follower of the vectors still embeds the texts that wait. The server keeps the store open, so no other process opens it. `/readyz` gives 503 with the line `1: drained`, and the metric `zoe_maintenance` is 1. Without `--storage-name`, the drain acts on every storage. To serve again:

```sh
zoe admin resume --admin 127.0.0.1:8101 --storage-name 1
```

The mode does not survive a restart: a server that starts serves every storage. A SIGTERM during a drain stops the server as usual. [The zoe command](../reference/cli.md#zoe-admin) gives the options.

## A leader and its standby

A second server can follow the first one and keep a second copy of its stores (ADR 0075). The first server is the leader: it serves the clients, and a commit waits until the second one holds it too. The second one is its standby.

**What is not built yet.** No command turns the standby into a leader, and its store does not open for writes without `--peer`. So keep your [backups](backup-restore.md).

Give each server a [replication port](../reference/protocol.md#the-replication-port), and the address of the replication port of the other one. Start the server that holds the stores first:

```sh
zoe serve --path var/zoe --listen 192.0.2.10:8100 --admin-listen 127.0.0.1:8101 \
  --replication-listen 192.0.2.10:8102 --peer 192.0.2.11:8102 \
  --tls-cert server.pem --tls-key server-key.pem --tls-client-ca clients-ca.pem --peer-tls-ca server-ca.pem
```

Start the standby on the other host with an empty store and the same options, with the addresses changed. It writes:

```text
admin 127.0.0.1:8101
standby 192.0.2.10:8102
```

- **The role comes from the stores.** A server whose stores are empty, or are the stores of a standby, follows its peer. Another server leads. It does not ask its peer first, so never start two servers with `--peer` on two copies of one store: both would lead. Two servers whose stores are all empty wait for each other: start the first one once without `--peer`, and commit.
- **The storages.** Each storage of the standby follows the storage of the same name. A server has one role for all of them.
- **The certificate.** With `--tls-cert`, the standby shows its own certificate to its leader. So the CA of `--tls-client-ca` of the leader must sign it too. A certificate of `--tls-read-only-client-ca` is enough for a backup only: the leader refuses such a standby.
- A fork, `--read-only` and `--shared-blob-dir` do not go with `--peer`.

Give the replication port TLS and a client CA. Whoever connects as the standby can read the stores, and can confirm a commit that no other server holds.

### A commit waits for the standby

The leader syncs a commit, and the standby syncs it too and confirms it. Only then does the client get its reply, and only then do the other clients, the feed, the consumers of the outbox and a backup see the commit. A value of a sequence waits in the same way. So each commit costs one more trip over the network and one more sync. `zoe_replication_confirm_seconds` gives this time.

**Without its standby, the leader goes on alone.** When a commit waits longer than `--replication-timeout`, 5 seconds by default, or no standby is there for that time, the leader:

1. writes into each store that it acknowledges alone, with a sync: the row `solo`;
2. gives the waiting commits their replies, and does not wait for the later ones.

It does this for all its storages at once, also when only one of them lost its standby. The log has an ERROR line, and `zoe_replication_in_sync` is 0. From then on, a loss of the leader loses the commits that the standby does not hold. A connection of the standby that comes back within the time changes nothing.

**When the standby is back**, it copies what it misses. The leader waits for its confirmations again before it removes the row. An INFO line says so, and the metric is 1.

**The start.** The leader opens its ports for the clients when the standby holds the whole store, or after `--replication-timeout`. Until then, `/readyz` gives 503. A leader that acknowledged alone before its stop does so at once at its next start.

**A stop and a drain** wait for the last confirmations, a stop inside `--shutdown-timeout` and a drain inside `--timeout`. A commit that nobody confirmed by then gets no reply. It stays in the store, and waits for the standby again at the next start.

What to do when the leader acknowledges alone:

1. Read the ERROR line. It gives the storage and the reason: no standby is connected, the standby does not confirm, or it still copies.
2. Start the standby again, or repair its disk or its network. A standby whose disk is slower than the commits also ends here.
3. Wait for `zoe_replication_in_sync` 1 in each storage before you stop the leader for longer than a restart.

A larger `--replication-timeout` holds the site longer when the standby stops. A smaller one makes the leader go alone at a short break of the network.

### A standby

- **The ports.** The standby opens its admin port only. `/healthz` gives 200, and `/readyz` gives 503, both with the line `1: standby`. Use `/healthz` for a liveness probe. The feed and the admin calls give 503 with the code `standby`.
- **A pack** of the leader runs on the standby after it, with the option `--pack-gc` of the leader. Give both servers the same options. A server that was away during a pack asks its own `--pack-gc`.
- **A standby that was away** follows from its last transaction. When a pack of the leader removed what it misses, it drops its store and copies the store of the leader again. The log says so at WARN. The copy needs the time and the network of the whole store.
- **Its work.** The standby keeps its own catalog mirrors, text indexes and vector indexes, so it needs the memory of the leader. It removes the expired keys and the read messages itself, so its clock must be right. It embeds nothing: the vectors come from the leader. With Qdrant, give each server its own `--qdrant-prefix`, or both write the same collections.
- **Encryption.** Each store has its own key, and an encrypted leader needs TLS on the port. When only the standby is encrypted, it holds no vectors.

[Monitoring](monitoring.md#the-lag-of-a-standby) gives the metrics of the lag.

## Stop

SIGTERM and SIGINT stop the server. At a stop, the server:

1. reads no new call;
2. completes each commit whose `tpc_finish` it received;
3. aborts the other transactions;
4. closes the connections and the stores.

`--shutdown-timeout`, 30 seconds by default, bounds the wait for the calls and the connections, not the close of the stores after it. The command exits with 0. Give your supervisor a longer wait before it sends SIGKILL: the units of [Deploy on a host](deploy-host.md) wait 45 seconds.

A SIGKILL loses no commit that a client saw complete: `tpc_finish` replies only after the commit is durable. The next start repairs the database file, and takes longer on a large store.
