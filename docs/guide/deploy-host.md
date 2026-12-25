# Deploy on a host

On a host, `zoe serve` is one static binary under systemd or supervisor. The host needs no Python. The directory [`deploy/`](https://github.com/adeweb-be/ZOE/tree/main/deploy) of the repository holds the files of this page. `just deploy check` tests them.

| File | What it is |
| --- | --- |
| [`deploy/zoe.toml`](https://github.com/adeweb-be/ZOE/blob/main/deploy/zoe.toml) | an example of the configuration file |
| [`deploy/systemd/zoe.service`](https://github.com/adeweb-be/ZOE/blob/main/deploy/systemd/zoe.service) | the systemd unit |
| [`deploy/supervisor/zoe.conf`](https://github.com/adeweb-be/ZOE/blob/main/deploy/supervisor/zoe.conf) | the supervisor program |

## Prepare the host

1. Build the static binary and install it as `/usr/local/bin/zoe` (see [Install](install.md#install-the-binary-on-a-host)).
2. Create the system user `zoe`.
3. Install `deploy/zoe.toml` as `/etc/zoe/zoe.toml`, and edit it.

The example file:

```toml
path = "/var/lib/zoe"
listen = "127.0.0.1:8100"
admin-listen = "127.0.0.1:8101"
shutdown-timeout = "30s"
log-format = "json"
```

- `path` is the store of the storage name `1`. Its blobs go to `/var/lib/zoe/blobs`. Add stores with `[storages.NAME]` tables.
- `listen` is the ZEO port. Put it on the private address of the host that the ZEO clients reach.
- `admin-listen` is the admin port, with the probes, `/metrics`, the feed and the calls that drain and resume a storage. It has no authentication. Put it on the loopback address or on a private address, never on a public one (see [The admin port](monitoring.md#the-admin-port)).
- `shutdown-timeout` is the longest wait of a stop for the calls and the connections. The stores close after it. The units wait longer before they send SIGKILL.

[The configuration file of zoe serve](../reference/config-file.md) gives every key.

## systemd

```sh
cp deploy/systemd/zoe.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now zoe
```

The unit runs `/usr/local/bin/zoe serve --config /etc/zoe/zoe.toml` as the user `zoe`. systemd creates the state directory `/var/lib/zoe` for that user. The logs go to the journal: `journalctl -u zoe`.

- `TimeoutStopSec=45`: on SIGTERM, the server waits at most `shutdown-timeout`, 30 seconds, for the calls and the connections, then closes the stores, one after the other. The close of a busy store takes about 10 seconds at most. systemd sends SIGKILL only after 45 seconds. If you raise `shutdown-timeout`, raise `TimeoutStopSec` above it.
- `Restart=on-failure`: systemd restarts the server when it fails. A stop on SIGTERM exits with 0, which is not a failure.
- The unit hardens the service: the server writes only to its state directory. If you put a store or a blob directory elsewhere, add that directory to `ReadWritePaths=`.

## supervisor

1. Create `/var/lib/zoe` and `/var/log/zoe`, owned by the user `zoe`.
2. Copy `deploy/supervisor/zoe.conf` into the include directory of supervisord, for example `/etc/supervisor/conf.d/`.
3. Run `supervisorctl update`.

The program waits 45 seconds after SIGTERM before SIGKILL (`stopwaitsecs=45`). It restarts the server when it exits with a code other than 0. The log goes to `/var/log/zoe/zoe.log`: stdout holds the lines `admin` and `listening`, and stderr the logs.

## The limit of open files

Each connection takes a file descriptor, and so do the files of the stores. A Zope process on the native client opens several connections. The default soft limit of many systems, 1,024, is too low for many processes. At its start, the server raises its soft limit to the hard limit and logs it as `the limit of open files`. So the hard limit counts: give 65,536 or more.

- systemd: the unit sets `LimitNOFILE=65536`.
- supervisor: a program section has no key for it. The server inherits the limit of supervisord. Set `minfds=65536` in the section `[supervisord]` of the main configuration file, then restart supervisord. It can raise its hard limit only when it runs as root.

## The memory of the server

The memory of the server does not grow with the size of its stores, except by about 128 bytes for each MB of a database file. The configuration, the clients and the catalogs bound the rest. Add these parts to choose the memory of the host, or the limit of a container:

| For each | Part | At most |
| --- | --- | --- |
| store | the page cache | `cache-size`, 1 GiB by default |
| store | the writes of the database file that wait | 64 MiB |
| writable store | the commits of the write-ahead log that the tables do not hold yet | 256 MiB, and the commit batch that the server writes |
| open transaction | its pickles, their copies and their compressed form | about three times `staging-memory`, 16 MiB by default. At most 384 transactions are open at once |
| connection | its calls | 5 calls, each of the size of its frame and 16.2 MiB. `max-frame-size` bounds a frame |
| connection | the replies that wait | 1 MiB, and one reply for each call that runs, 4 at most |
| connection | the invalidations that wait | `client-queue-size` messages, 1,000 by default, with no bound in bytes |
| store with a registered catalog | the catalog mirrors | `catalog-memory`, 2 GiB by default. Near its end, the build of a mirror takes about 1.6 to 2 times the bytes of `zoe_catalog_mirror_bytes` |
| catalog with a text index | the writer and the maps of the documents | 256 MiB, and about 12 MB for 1,000,000 documents. The mode `compat` adds about 4 MB for each index |
| store with a registered catalog | the vector indexes, with their builds | `vector-memory`, 2 GiB by default |
| stream of the replication port | the parts that it reads and sends | about 3 MiB, or about three times the largest transaction or KV value when that is larger. A storage has at most 4 streams |
| storage of [a standby](server.md#a-standby) | the parts that wait for its store | 64 MiB for a catch-up, and 16 MiB, or the largest transaction when that is larger |
| storage of the MCP listener | the [answer cache](../reference/mcp.md#the-answer-cache), with `mcp-principal` | `mcp-answers-memory`, 64 MiB by default |

The threads add their stacks, at most 2 MiB each: one runtime thread for each core, and at most 512 blocking threads, plus the threads of `blocking-threads`, plus one more for each core, plus two more for each storage: one for its pack and one for its writes outside a transaction. With `replication-listen`, add four more for each storage, and with `peer` two more, and four more for each storage. With `read-listen`, add the threads of `blocking-threads` once more, and 64.

A store without a registered catalog has no mirror, no text index and no vector index. So a server with one catalog mirror at the default needs a limit 2 GiB higher than a server without one.

In the process of Zope, a store adds the parts of the store, of its open transactions and of its catalogs, without the answer cache.

The size of the store adds nothing to a start after a clean close, except the read of the same 128 bytes for each MB. After a crash, the server replays the write-ahead log, about 0.4 s for 256 MiB, and [repairs the database file](known-issues.md#a-slow-first-open-after-a-crash), which reads every page.

## Check the server

```sh
curl http://127.0.0.1:8101/readyz
```

It answers `1: ready` with the status 200 when every store is open. Then connect the instances (see [Connect clients](clients.md)), and scrape the metrics (see [Monitoring](monitoring.md)).

## Back up

Give the server a replication port on the loopback address, with the key `replication-listen = "127.0.0.1:8102"` of its configuration file, and restart it. Then back up while it runs (see [Back up a running server](backup-restore.md#back-up-a-running-server)):

```sh
sudo -u zoe zoe backup --server 127.0.0.1:8102 --to /var/backups/zoe
```

Create `/var/backups/zoe` for the user `zoe` first. Each program of the host can read the stores through this port. When you do not trust them all, set `tls-client-ca`, which also covers the ZEO port.

Without a replication port, stop the server for the backup:

```sh
systemctl stop zoe
sudo -u zoe zoe backup --path /var/lib/zoe --to /var/backups/zoe
systemctl start zoe
```

Run it as the user `zoe`: a repair of the store then keeps the owner of the store. The clients reconnect when the server is back.
