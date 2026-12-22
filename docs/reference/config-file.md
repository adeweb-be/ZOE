# The configuration file of `zoe serve`

`zoe serve --config FILE`, or the twin `ZOE_CONFIG`, reads a TOML file of options and stores. `python -m zoe.serve` writes such a file from a [`<zoe-server>` section](zope-conf.md#zoe-server).

## Precedence

For each option, the first source that gives it wins:

1. the command line;
2. the environment twin, `ZOE_*`;
3. the configuration file;
4. the default of the option.

The key sources break this order. A key file or a key command that the command line or the file names wins over the variables `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND` and `ZOE_ENCRYPTION_KEY`, which give the key of each store that names no source (ADR 0065, section 6).

The stores add up. The server serves the store of `--path` under the storage name `1`, then the stores of `--storage`, then the stores of the `[storages.NAME]` tables of the file, in the order of their names. A storage name that comes twice is a usage error.

## Keys

- The top-level keys are the long options of `zoe serve` without `--`, such as `listen` and `admin-listen` (see [The zoe command](cli.md#zoe-serve)). Three options are not keys: `config`, `storage` and `structural-merge-class`. The `[storages.NAME]` tables take the place of `--storage`, and the table `[structural-merge-classes]` the place of `--structural-merge-class`.
- A key takes a string, an integer or a boolean, with the syntax of its option: `listen = "127.0.0.1:8100"`, `client-queue-size = 1000`, `feed-connections = 32`, `read-only = true`, `shutdown-timeout = "30s"`, `scrub-interval = "1d"`, `scrub-rate = "16MB"`. The keys of the catalog mirrors are `catalog-memory`, `catalog-window-tids`, `catalog-window-seconds`, `catalog-rebase-rows` and `catalog-wait`: `catalog-memory = "2GB"`, `catalog-wait = "1s"`. The guardrails of each store are `max-record-size`, `max-transaction-size`, `max-blob-size` and `staging-memory`: `max-record-size = "16MB"`, `staging-memory = 0`. The keys `blob-dir`, `quota`, `encryption-key-file`, `encryption-key-command` and the `embed-*`, `vector-*` and `qdrant-*` keys are for the store of `--path` only, and need it. The key `mcp-listen` opens the MCP listener: `mcp-listen = "127.0.0.1:8102"`. The key `mcp-principal` gives the principal of its sessions: `mcp-principal = "Anonymous"`, with the booleans `mcp-principal-inactive` and `mcp-principal-history`. The key `mcp-answers-memory` bounds each answer cache of the listener: `mcp-answers-memory = "64MB"`, or `0` to turn the caches off. An address that is not loopback needs the keys `tls-cert`, `tls-key` and `tls-client-ca` too, or the file is a usage error.
- Each `[storages.NAME]` table adds a store under the storage name `NAME`.
- The table `[structural-merge-classes]` gives the mode of classes of tier 1, as `CLASS = MODE`. When the command line or the twin gives `--structural-merge-class`, the server ignores this table.

| Key of `[storages.NAME]` | Default | Value |
| --- | --- | --- |
| `path` | necessary | The directory of the store, a string that is not empty. The server creates the store when it does not exist, except a read-only store. |
| `blob-dir` | `blobs` in `path` | The blob directory of the store, a string that is not empty. The store does not record it, so give the same one at each start. |
| `read-only` | `false` | `true` or `false`. If true, the server serves this store for reads only. |
| `pack-gc` | `true` | `true` or `false`. If false, a pack of this store removes old revisions only. A store packs with garbage collection only when this key and the option `pack-gc` are both true. |
| `pack-retention` | the option `pack-retention` | An integer, 0 or more: the days of the retention window of each pack of this store. It wins over the option. |
| `pack-step` | the option `pack-step` | An integer, 1 or more: the most rows of one step of a pack of this store. It wins over the option. |
| `pack-pause` | the option `pack-pause` | An integer, 0 to 1,000: the pause after each step of a pack of this store, in milliseconds. It wins over the option. |
| `quota` | none: no quota | The quota of the store, 1 byte or more: a string with the syntax of `--quota`, such as `"50GB"`, or an integer of bytes. A vote that stores into the store while it holds its quota or more fails with `StorageError`, whose text names the storage and `quota`. |
| `outbox-max-age` | the option `outbox-max-age` | The longest time that a consumer of the outbox of the store can fall behind: a string or an integer with the syntax of `--outbox-max-age`, such as `"7d"` or `604800`. It wins over the option for this store. 0 does not turn the bound off: the next sweep step drops each live consumer with an unread message. To keep a slow consumer, set a long time. |
| `encryption-key-file` | none: the key of the variables | The file of the wrapping key of the store, a string that is not empty (see [Keys of an encrypted store](cli.md#keys-of-an-encrypted-store)). |
| `encryption-key-command` | none: the key of the variables | The command that prints the wrapping key of the store, a string. A table gives one source at most. |
| `embed-provider`, `embed-model`, `embed-endpoint`, `embed-request-model`, `embed-token-file`, `embed-remote`, `embed-tls-ca`, `embed-batch`, `embed-request-bytes`, `embed-concurrency`, `embed-timeout`, `embed-retries`, `embed-model-dir`, `embed-threads`, `embed-pooling`, `embed-query-prefix`, `embed-passage-prefix`, `embed-max-tokens`, `embed-dimension` | none: no provider | The keys of the embedding provider of the store (ADR 0072), each a string, an integer or a boolean with the syntax of its option (see [The zoe command](cli.md#zoe-serve)). A table inherits none of the top-level `embed-*` keys. |
| `vector-backend`, `vector-memory`, `vector-graph-rows` | the defaults of the options | The keys of the vector indexes of the store (ADR 0073), each a string or an integer with the syntax of its option (see [The zoe command](cli.md#zoe-serve)). A table inherits none of the top-level `vector-*` keys. |
| `qdrant-url`, `qdrant-api-key-file`, `qdrant-prefix` | none | The keys of the backend `qdrant` of the vector indexes of the store (ADR 0073, section 5), each a string with the syntax of its option. `qdrant-url` and `qdrant-prefix` are necessary with `vector-backend = "qdrant"`. A table inherits none of the top-level `qdrant-*` keys. |

A relative path is relative to the working directory of the server.

## Errors

These are usage errors. The command exits with 2 before it opens or creates anything:

- a file that does not read or does not parse;
- an unknown key, at the top level or in a table;
- a value of the wrong type, or a value that its option refuses;
- a `[storages.NAME]` table without `path`, or with an empty name;
- a `[storages.NAME]` table with both `encryption-key-file` and `encryption-key-command`;
- no store at all: no `--path`, no `--storage` and no table;
- a storage name that comes twice;
- a key of the store of `--path`, such as `quota`, without that store;
- keys of an embedding provider that do not agree, or a value out of its range;
- `vector-backend = "qdrant"` without `qdrant-url` or `qdrant-prefix`, or a `qdrant-*` key without that backend;
- an endpoint whose host is not a loopback address, without `embed-remote` or without `https`.

## Example

`deploy/zoe.toml` is the example of a host, for the systemd unit and the supervisor program. Install it as `/etc/zoe/zoe.toml`:

```toml
# The store of the storage name 1, the default of ZEO. Its blobs go to
# /var/lib/zoe/blobs. Add stores with [storages.NAME] tables.
path = "/var/lib/zoe"

# The ZEO port. Put it on the private address of the host that the ZEO
# clients reach.
listen = "127.0.0.1:8100"

# The admin port: the probes /healthz, /readyz and /metrics, the feed
# /feed, and the admin calls /admin/drain and /admin/resume. It gives the
# user and the description of each transaction, and drains a storage
# without a password. Put it on a private address, never on a public one.
admin-listen = "127.0.0.1:8101"

# The longest wait of a stop on SIGTERM for the calls and the connections.
# The stores close after it. TimeoutStopSec of the systemd unit and
# stopwaitsecs of the supervisor program are above it.
shutdown-timeout = "30s"

# One JSON object for each log line on stderr.
log-format = "json"
```

A file with named stores and a mode for one class:

```toml
listen = "0.0.0.0:8100"
lock-timeout = "10s"
resolution-log = "/var/log/zoe/merges.log"

[structural-merge-classes]
"BTrees.OOBTree.OOBucket" = "shadow"

[storages.main]
path = "/var/zoe/main"

[storages.catalog]
path = "/var/zoe/catalog"
blob-dir = "/var/zoe/catalog-blobs"
read-only = false
quota = "50GB"
```
