# zope.conf sections and the `zoe://` URI

`%import zoe` loads the ZConfig component of the `zoedb` wheel, `component.xml`. It declares five section types: `<zoe>` and `<zoeclient>`, which a `<zodb_db>` section takes as its storage, the `<ssl>` section of `<zoeclient>`, and `<zoe-server>` with its `<storage NAME>` subsections, which `python -m zoe.serve -C FILE` reads.

The keys are in kebab-case. ZConfig keeps a `#` after a value as part of the value, so put a comment on a line of its own.

A boolean key takes `true`, `false`, `yes`, `no`, `on` or `off`, in any case: the `boolean` of ZConfig. It does not take `1`, `0`, `y`, `n`, `t` or `f`, which the options of `zoe` take. So `read-only 1` in `<zoe-server>` exits with 2, but `zoe serve --read-only=1` runs.

## `<zoe>`

A ZOE storage in this process: `zoe.Storage` (see [Python API](python-api.md)). It mirrors `<filestorage>`.

```
%import zoe
<zodb_db main>
  <zoe>
    path  var/zoe
    blob-dir  var/blobstorage
    lock-timeout  10s
  </zoe>
  mount-point /
</zodb_db>
```

Each key has an environment twin: `ZOE_` and the key in upper case, with `_` for `-`. One key breaks this rule: the twin of `structural-merge-class` is `ZOE_STRUCTURAL_MERGE_CLASSES`, which takes `CLASS=MODE` pairs separated by commas. The twin gives the value only when the section does not set the key. An empty value counts as not set, so the key takes its twin, then its default. The twin takes the same values as the key.

| Key | Twin | Default | Value |
| --- | --- | --- | --- |
| `path` | `ZOE_PATH` | none: the section or the twin must give it | The directory of the store. The storage creates it when it is missing. A leading `~` is the home directory. |
| `blob-dir` | `ZOE_BLOB_DIR` | `blobs` in `path` | The directory of the blob files. A leading `~` is the home directory. The store does not record it, so each open must give the same one. |
| `backend` | `ZOE_BACKEND` | `redb` | The backend of the store. `redb` is the only backend. Another value raises `ValueError`. |
| `lock-timeout` | `ZOE_LOCK_TIMEOUT` | the default of the store, 10 seconds | The longest time that a vote waits for the lock of an object, in whole seconds, 0 or more, such as `10`, `10s` or `2m`. A longer wait raises `ConflictError`. |
| `early-locks` | `ZOE_EARLY_LOCKS` | `false` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, an object of a class of `early-lock-classes` takes its early write-intent lock when its state loads (ADR 0044, part B). A second writer then waits for the lock, and reads the commit of the first one. |
| `early-lock-classes` | `ZOE_EARLY_LOCK_CLASSES` | none: no lock | The hot classes of `early-locks`, each as `module.name`, separated by spaces or commas. A hot class must be a leaf record, whose state refers to no other persistent object. A class of tier 1 raises `ValueError`. |
| `read-only` | `ZOE_READ_ONLY` | `false` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the storage refuses writes and does not create a missing directory. |
| `pack-gc` | `ZOE_PACK_GC` | `true` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If false, a pack removes old revisions only, as the `pack-gc` of FileStorage does. The store does not record it. |
| `pack-retention` | `ZOE_PACK_RETENTION` | `0` | The days of the retention window of each pack that the storage runs, 0 or more. Above 0, a pack moves the rows that it removes into a window, and `zoe pack --revert` gives them back, with the storage closed, until the window closes, this number of days after the pack. The storage closes each window that is due once a minute. The store does not record it. |
| `pack-step` | `ZOE_PACK_STEP` | `100` | The most rows that one step of a pack removes in one write, 1 or more (ADR 0066, section 8). A commit waits for at most one step. The close of the retention windows takes the same steps. The store does not record it. |
| `pack-pause` | `ZOE_PACK_PAUSE` | `2` | The pause after each step of a pack, in milliseconds, 0 to 1,000. The commits that wait for a step run in it. The store does not record it. |
| `compression` | `ZOE_COMPRESSION` | `none` | The compression of the records that the store writes: `none`, `zstd` or `zstd:LEVEL`. `zstd` is zstd at level 3. A store reads every compression, so the key can change between opens. Another value raises `ValueError`. |
| `cache-size` | `ZOE_CACHE_SIZE` | `1GB` | The most bytes that the page cache of the store holds, as a byte size such as `256MB` or `1GB`, 0 or more, as `--cache-size` of `zoe serve`. The page cache is a term of the resident memory of the process. |
| `max-record-size` | `ZOE_MAX_RECORD_SIZE` | none: no limit | The longest pickle that the store takes, as a byte size such as `16MB`, 1 or more. A longer pickle raises `StorageError` at its store, and the text names `max-record-size`. A restore transaction checks no size limit. |
| `max-transaction-size` | `ZOE_MAX_TRANSACTION_SIZE` | none: no limit | The largest sum of the pickles of one transaction, as a byte size, 1 or more. Blob bytes do not count. The store that passes it raises `StorageError`, and the text names `max-transaction-size`. |
| `max-blob-size` | `ZOE_MAX_BLOB_SIZE` | none: no limit | The longest blob that the store takes, as a byte size, 1 or more. A longer blob raises `StorageError` at its store, and the text names `max-blob-size`. |
| `staging-memory` | `ZOE_STAGING_MEMORY` | `16MB` | The most bytes of staged pickles that one transaction keeps in memory, as a byte size, 0 or more. The other pickles go to a spill file in `staging/` of the store. |
| `quota` | `ZOE_QUOTA` | none: no quota | The quota of the store, as a byte size such as `50GB`, 1 or more. A vote that stores a record or a blob while the store holds its quota or more raises `StorageError`, whose text names the path of the store and `quota`. A read, a pack, an undo and a put of a derivation never check it. The quota counts the keys and the values of the rows of the store, the commits of the write-ahead log as the rows that they become, and the blob files. The disk use is higher by the overhead of redb. |
| `outbox-max-age` | `ZOE_OUTBOX_MAX_AGE` | `7d` | The longest time that a consumer of the outbox can fall behind, in whole seconds with the syntax of `lock-timeout`, 0 or more. A sweep step drops a live consumer whose oldest message after its position is older, and logs a warning; its reads then raise `ConsumerDropped` until it subscribes again (ADR 0064). 0 does not turn the bound off: the next sweep step drops each live consumer with an unread message. To keep a slow consumer, set a long time. |
| `structural-merges` | `ZOE_STRUCTURAL_MERGES` | `on` | The mode of the structural merges (tier 1) of each class that `structural-merge-class` does not name: `on`, `shadow` or `off` (ADR 0042). A shadow mode needs `resolution-log`. |
| `structural-merge-class` | `ZOE_STRUCTURAL_MERGE_CLASSES` | none | The mode of one class of tier 1, as `CLASS MODE`, such as `BTrees.IOBTree.IOBucket shadow`. The key comes once for each class. The twin takes `CLASS=MODE` pairs separated by commas. |
| `posting-dicts` | `ZOE_POSTING_DICTS` | `off` | The mode of the posting-dict rule and the first-key rule of ADR 0042: `on`, `shadow` or `off`. A shadow mode needs `resolution-log`. |
| `resolution-log` | `ZOE_RESOLUTION_LOG` | none: no line | A file of JSON lines, one for each result of tier 1 and tier 2, in a vote or in an undo. The storage creates it with the mode 0600, opens it in append mode and never syncs it. A file that exists keeps its mode. A leading `~` is the home directory. In a line, `tier` is the tier, `keys` holds the keys or, in tier 2, the fields that the new record changed, and `undo` is true for the merge of an undo. In tier 2, a field of the strategy `keys` gives the changed keys of its dict in the place of its name, and `fields` names the field or the coupled group that refused. |
| `read-sets` | `ZOE_READ_SETS` | `0`: no read set | The share of the transactions of a Connection that send their read set in the transaction extension, a number from 0 to 1 (ADR 0068): each oid that the transaction read, with the serial that it read. With 0, a transaction does and sends nothing more. A read-only storage sends none. |
| `read-sets-limit` | `ZOE_READ_SETS_LIMIT` | `4000` | The most pairs of an oid and a serial of one read set, from 1 to 4,000. A longer read set is not sent, and the transaction commits without it. Nor is a read set whose transaction extension, pickled, would pass 65,535 bytes. |
| `conflict-log` | `ZOE_CONFLICT_LOG` | none: no record | The conflict log: a file of JSON lines, one record for each conflict of a vote of the storage, with the pickles that the transaction stored, for `zoe replay` (see [The conflict log](cli.md#the-conflict-log)). The storage creates it with the mode 0600, opens it in append mode and never syncs it. A leading `~` is the home directory. An encrypted store, or a key source, raises `ValueError`. A read-only storage opens no file. |
| `conflict-log-size` | `ZOE_CONFLICT_LOG_SIZE` | `1GB` | The bound of the length of the conflict log, as ZConfig's `byte-size`, 1 or more. A record that would pass it is not written, and the logger `zoe.storage` gets one warning for the first such record since the last written one. |
| `native-reader` | `ZOE_NATIVE_READER` | `true` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the connections of a database on the storage decode their records with the reader of ZOE, in Rust, in place of ZODB's `ObjectReader` (ADR 0057): `zoe.plone` gives the reader at the start of Zope, and `zoe.reader.install` outside Zope. If false, they keep ZODB's `ObjectReader`. |
| `catalog-memory` | `ZOE_CATALOG_MEMORY` | `2GB` | The bound of the memory of the catalog mirrors of the store, as a byte size such as `2GB` or `512MB`, more than 0 (ADR 0059, section 6). A build, a rebase or a growth that would pass it drops the mirror that answered a query least recently. |
| `catalog-window-tids` | `ZOE_CATALOG_WINDOW_TIDS` | `10000` | The newer change sets past which a change set leaves the mirror window, 1 or more. |
| `catalog-window-seconds` | `ZOE_CATALOG_WINDOW_SECONDS` | `10m` | The age past which a change set leaves the mirror window, as a time such as `10m`. |
| `catalog-rebase-rows` | `ZOE_CATALOG_REBASE_ROWS` | `20000` | The rows of the overrides of the last tid past which a mirror rebases in the background, 1 or more. |
| `catalog-wait` | `ZOE_CATALOG_WAIT` | `1s` | The longest wait of a catalog query for the mirror to apply the commits of its snapshot, as a time such as `1s`; past it, the query takes the Python path. |
| `encryption-key-file` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (ADR 0065): 64 hexadecimal digits or the base64 of 32 bytes. A leading `~` is the home directory. A new store with a key is encrypted. An encrypted store opens only with its key, and a plain store refuses a key: both raise `zoe.EncryptionKeyError`. See [Encryption at rest](../guide/encryption.md). |
| `encryption-key-command` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key, run with no shell at each open. It does not go with `encryption-key-file`. |
| `plain-blob-dir` | `ZOE_PLAIN_BLOB_DIR` | `XDG_RUNTIME_DIR` | The directory in which an encrypted store makes its plain blob directory (ADR 0065, section 8): a new directory of mode `0700` for the plain copies of its blobs that ZODB opens and for the `temporaryDirectory()` of ZODB. It stays after the close of the storage, and goes when Python frees the storage. Put it on a file system in memory: it holds plain blob bytes. A leading `~` is the home directory. A directory in the store folder or in the blob directory raises `StorageError`. Without a place, an encrypted store with blobs raises `StorageError`. See [Blobs in the process](../guide/encryption.md#blobs-in-the-process). |
| `plain-blob-cache-size` | `ZOE_PLAIN_BLOB_CACHE_SIZE` | `256MB` | The bound of the plain copies of the blobs of an encrypted store, as a byte size such as `256MB`, 0 or more. The oldest copies go first, but not a copy that `loadBlob` gave in the last minute. |
| `embed-provider` | `ZOE_EMBED_PROVIDER` | `endpoint` | The embedding provider of the store (ADR 0072): `endpoint`, `onnx` in a build with the feature `onnx` only, or `stub`, whose vectors come from the words of a text and carry no meaning. Without an `embed-*` key, the store has no provider, and nothing is embedded. |
| `embed-model` | `ZOE_EMBED_MODEL` | none | The model id that the provider answers for, 1 to 200 bytes. Necessary with `endpoint` and `onnx`. The stub refuses it: its model id is `stub-DIMENSION`. |
| `embed-endpoint` | `ZOE_EMBED_ENDPOINT` | none: no built-in address | The URL of the embeddings route of the endpoint, `http` or `https`, such as `http://127.0.0.1:8080/v1/embeddings`. A host that is not a loopback address (`localhost`, `127.0.0.0/8`, `::1`) is remote: it needs `https` and `embed-remote`. A URL with a user or a password is refused. |
| `embed-request-model` | `ZOE_EMBED_REQUEST_MODEL` | `embed-model` | The value of `model` in each request to the endpoint. |
| `embed-token-file` | `ZOE_EMBED_TOKEN_FILE` | none: no `authorization` header | A file of one line: the bearer token of the endpoint. A leading `~` is the home directory. The token goes to no log line, error or metric. |
| `embed-remote` | `ZOE_EMBED_REMOTE` | `false` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the provider can send texts to an `https` endpoint whose host is not a loopback address. |
| `embed-tls-ca` | `ZOE_EMBED_TLS_CA` | the certificates of the system | A PEM file of the certificates that sign the certificate of an `https` endpoint. A leading `~` is the home directory. |
| `embed-batch` | `ZOE_EMBED_BATCH` | `32` for `endpoint`, `1` for `onnx` | The most texts of one request to the endpoint, or of one run of the graph of the `onnx` provider, 1 or more. |
| `embed-request-bytes` | `ZOE_EMBED_REQUEST_BYTES` | `1MB` | The most bytes of the body of one request, as a byte size, 1 or more. |
| `embed-concurrency` | `ZOE_EMBED_CONCURRENCY` | `4` | The most requests to the endpoint at once, 1 or more. |
| `embed-timeout` | `ZOE_EMBED_TIMEOUT` | `30s` | The longest time of one request, in whole seconds, more than 0. |
| `embed-retries` | `ZOE_EMBED_RETRIES` | `3` | The retries of a request of passages, 0 or more. A query gets no retry. |
| `embed-model-dir` | `ZOE_EMBED_MODEL_DIR` | none | The model directory of the `onnx` provider: `model.onnx` and `tokenizer.json`, and optionally `config.json` and `1_Pooling/config.json`, as sentence-transformers writes them. Necessary with `onnx`. A leading `~` is the home directory. The provider reads only this directory and fetches nothing. |
| `embed-threads` | `ZOE_EMBED_THREADS` | `4`, at most the cores of the machine | The most threads of one call of the `onnx` provider, 1 or more. The threads exist only during a call. |
| `embed-pooling` | `ZOE_EMBED_POOLING` | from `1_Pooling/config.json`, else `mean` | The pooling of the `onnx` provider: `cls` or `mean`. |
| `embed-query-prefix` | `ZOE_EMBED_QUERY_PREFIX` | empty | The text before each query. |
| `embed-passage-prefix` | `ZOE_EMBED_PASSAGE_PREFIX` | empty | The text before each passage. |
| `embed-max-tokens` | `ZOE_EMBED_MAX_TOKENS` | `512` | The most tokens of one text for the `onnx` provider, 1 or more and at most the positions of the model. The tokenizer cuts the rest. |
| `embed-dimension` | `ZOE_EMBED_DIMENSION` | none | The dimension of the vectors, 1 to 65535. Necessary with `stub`. With an endpoint or `onnx`, a vector of another dimension is an error. |
| `vector-backend` | `ZOE_VECTOR_BACKEND` | `builtin` | The backend of the vector indexes of the store (ADR 0073). `qdrant` is a backend of `zoe serve` only: the open raises `ValueError`, which names `zoe serve`. |
| `vector-memory` | `ZOE_VECTOR_MEMORY` | `2GB` | The most memory of the vector indexes of the store, as a byte size, more than 0. An index that does not fit does not load, and its searches fail with `unavailable`. |
| `vector-graph-rows` | `ZOE_VECTOR_GRAPH_ROWS` | `20000` | The rows below which a vector index has no graph, so that each search is exact. `0` gives each index a graph. |

The store reads the twins of the two key sources itself, and the key text in `ZOE_ENCRYPTION_KEY`, when the section names no source. It reads `ZOE_PLAIN_BLOB_DIR` itself too, when the section names no `plain-blob-dir`. So they apply to the URI too. Two sources raise `zoe.EncryptionKeyError`.

A value of `pack-retention`, `pack-step` or `pack-pause` out of its range raises `ValueError`, from the section, from the URI and from a twin.

The `embed-*` keys give the embedding provider of the store (ADR 0072). `zoe.Storage` checks them before it opens the store, and sends no request: a value out of its range and keys that do not agree raise `ValueError`, which names the key; an endpoint off the loopback without `embed-remote` or without `https`, a key file or a model directory that does not read and an `https` endpoint with no certificate raise `StorageError`. `embed-provider onnx` needs a build of the extension with the feature `onnx`; the default wheel refuses it with `ValueError`, which names the feature. The open logs one line under the logger `zoe.storage`: the provider, the model id, and for an endpoint its host and port and `loopback` or `remote (embed-remote)`, with no path, query or token; at WARNING for the stub. ZConfig strips the spaces at the end of a value, so a prefix that ends with a space comes only through the URI, as `embed-query-prefix=query%3A%20`.

## `<zoeclient>`

A client of a ZOE server: `zoe.zeo.ClientStorage`, a subclass of `ZEO.ClientStorage` (see [Python API](python-api.md)). It extends `<zeoclient>` of ZODB, so it takes every key of `<zeoclient>` with the same values. It declares the ZOE extensions to the server (see [Protocol](protocol.md)), and works as a `<zeoclient>` against a stock ZEO server. `prefetch-references`, `read-sets` and `read-sets-limit` have an environment twin, `ZOE_PREFETCH_REFERENCES`, `ZOE_READ_SETS` and `ZOE_READ_SETS_LIMIT`; the other keys have none, as `<zeoclient>` has none, `native-reader` included.

The keys of `<zeoclient>`: `server` (one for each address), `storage`, `cache-size`, `name`, `client`, `var`, `min-disconnect-poll`, `max-disconnect-poll`, `wait`, `read-only`, `read-only-fallback`, `drop-cache-rather-verify`, `username`, `password`, `realm`, `blob-dir`, `shared-blob-dir`, `blob-cache-size`, `blob-cache-size-check` and `client-label`. `min-disconnect-poll`, `max-disconnect-poll`, `drop-cache-rather-verify`, `username`, `password` and `realm` change nothing, as in ZEO 6. `cache-size` is 20 MB by default, and `0` turns the client cache of the native client off. With `client`, that cache is the file `<client>-<storage>.zoec` in `var`, which one client at a time can open. [The native client](python-api.md#the-native-client) gives the rules of each value and the errors. The keys that `<zoeclient>` adds:

| Key | Default | Value |
| --- | --- | --- |
| `wait-timeout` | `30` | The longest wait for a connection to the server, in seconds, at the open and after a disconnection. A longer wait raises `ClientDisconnected`. |
| `native` | not set | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the client runs on the native client, built on the Rust crate `zoe-client`. Against a stock ZEO server, it needs `msgpack true` on the server. If false, the asyncio client of ZEO runs inside. When the key is not set, the client is native, but a stock ZEO server that speaks only the pickle protocol `Z5` at the open, with `wait`, gives the asyncio client of ZEO and one warning. |
| `early-locks` | `false` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, an object of a class of `early-lock-classes` takes its early write-intent lock on the server when its state loads (ADR 0044, part B). It needs the native client: with `native false`, the open raises `ValueError`. A server that does not accept the extension `lock_intent` gives no early lock and one warning at each connection. When the client of ZEO runs inside because the server speaks only `Z5`, the client takes no early lock and logs one warning at its open. A read-only client takes none. |
| `early-lock-classes` | none | The hot classes of `early-locks`, each as `module.name`, separated by spaces or commas, as in `<zoe>`. |
| `prefetch-references` | `ZOE_PREFETCH_REFERENCES`, else `true` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, a load that the server serves also prefetches into the client cache the objects of the same database that its record refers to, one level deep: at most 256 objects, for a record of at most 16 KiB. A node of BTrees prefetches no other node of BTrees but the next bucket or set of its chain, so a search in a large catalog loads only what it reads. The record goes to the application first. Only the native client reads it. The twin gives the value when the key is not set; an empty twin counts as not set. |
| `read-sets` | `ZOE_READ_SETS`, else `0` | The share of the transactions of a Connection that send their read set to the server, a number from 0 to 1, as in `<zoe>`. The conflict log of `zoe serve` keeps it with the record of a conflict. Both the native client and the asyncio client of ZEO inside take it. A read-only client sends none. |
| `read-sets-limit` | `ZOE_READ_SETS_LIMIT`, else `4000` | The most pairs of one read set, from 1 to 4,000, as in `<zoe>`. |
| `native-reader` | `true` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the connections of a database on the client decode their records with the reader of ZOE, as with `native-reader` of `<zoe>`; the native client and the asyncio client of ZEO inside both take it. If false, they keep ZODB's `ObjectReader`. It has no twin. |

### `<ssl>`

The TLS of a `<zoeclient>` section, with the keys of the `<ssl>` section of ZEO's `<clientstorage>`. The native client reads the files itself, refuses a v1 certificate of the server, and never connects without TLS when a check fails. ZEO's client gets the context that ZEO makes from them.

ZEO's component also declares a section type `ssl`, so ZConfig refuses a configuration that imports `zoe` and `ZEO` together. In such a configuration, use `<zoeclient>` with `native false` and this `<ssl>` section in place of `<clientstorage>`: it opens ZEO's client with the same TLS.

| Key | Default | Value |
| --- | --- | --- |
| `certificate` | necessary | The PEM file of the certificate of the client. It holds the private key too when `key` is not set. |
| `key` | none | The PEM file of the private key of the certificate. |
| `password-function` | none | The dotted name of a function that returns the password of the key. Only ZEO's client reads an encrypted key: the native client refuses this key. |
| `authenticate` | the CA certificates of the system | The PEM file or the directory of the CA certificates that the certificate of the server must chain to. A certificate of the server that is itself one of these certificates is valid too, in its validity period. In a directory, the native client reads every file. For the CA certificates of the system, it reads `SSL_CERT_FILE` and `SSL_CERT_DIR` when one is set, else the default paths of OpenSSL. Without this key, keep `check-hostname` true. |
| `check-hostname` | `true` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the certificate of the server must be valid for the name of the server. On a unix domain socket, the native client then needs `server-hostname`. |
| `server-hostname` | the host of the address | The name of the server for TLS. |

## `<zoe-server>`

The settings of `zoe serve`. `python -m zoe.serve -C FILE` reads the one `<zoe-server>` section of a ZConfig file, writes the settings as a [configuration file](config-file.md) that has no name on disk, and replaces itself with `zoe serve --config` on that file. So no Python stays in the process of the server, and a supervisor stops it with SIGTERM.

```
%import zoe
<zoe-server>
  listen 0.0.0.0:8100
  lock-timeout 10s
  <storage main>
    path /var/zoe/main
  </storage>
</zoe-server>
```

The keys other than `binary` are the options of `zoe serve` without `--`, with the syntax of the option (see [The zoe command](cli.md#zoe-serve)). Each option has its environment twin. The section wins over the twins: `zoe.serve` removes from the environment of the server the twin of each key that the section sets. The twins of the key sources stay, because they give the key of each store that names none, and a source that the section names wins over them. So the key reaches `zoe serve` as a path, a command or a variable, never as an argument. An empty value counts as not set. A leading `~` in a key that names a file or a directory is the home directory.

An unknown key, a bad boolean, a storage without a path and a storage name that comes twice exit with 2 before the server starts. A missing binary exits with 1.

| Key | Option of `zoe serve` | Value |
| --- | --- | --- |
| `binary` | none | The `zoe` binary to run. The default is `ZOE_BINARY`, else the `zoe` binary on the PATH that is not a script. The wheel has no server. |
| `path` | `--path` | The directory of the store of the storage name `1`. |
| `blob-dir` | `--blob-dir` | The blob directory of the store of `path`. |
| `quota` | `--quota` | The quota of the store of `path`, as a byte size, 1 or more. No quota by default. |
| `outbox-max-age` | `--outbox-max-age` | The longest time that a consumer of the outbox of each store can fall behind. 7 days by default. |
| `encryption-key-file` | `--encryption-key-file` | The file of the wrapping key of the store of `path`. A leading `~` is the home directory. |
| `encryption-key-command` | `--encryption-key-command` | The command that prints the wrapping key of the store of `path`. |
| `embed-provider` | `--embed-provider` | The embedding provider of the store of `path` (ADR 0072): `endpoint`, `onnx` in a build with the feature `onnx` only, or `stub`, whose vectors come from the words of a text and carry no meaning. Without an `embed-*` key, the store of `path` has no provider, and nothing is embedded. The default is `endpoint`. |
| `embed-model` | `--embed-model` | The model id that the provider answers for, 1 to 200 bytes. Necessary with `endpoint` and `onnx`. The stub refuses it: its model id is `stub-DIMENSION`. The default is none. |
| `embed-endpoint` | `--embed-endpoint` | The URL of the embeddings route of the endpoint, `http` or `https`, such as `http://127.0.0.1:8080/v1/embeddings`. A host that is not a loopback address (`localhost`, `127.0.0.0/8`, `::1`) is remote: it needs `https` and `embed-remote`. A URL with a user or a password is refused. The default is none: no built-in address. |
| `embed-request-model` | `--embed-request-model` | The value of `model` in each request to the endpoint. The default is `embed-model`. |
| `embed-token-file` | `--embed-token-file` | A file of one line: the bearer token of the endpoint. A leading `~` is the home directory. The token goes to no log line, error or metric. The default is none: no `authorization` header. |
| `embed-remote` | `--embed-remote` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the provider can send texts to an `https` endpoint whose host is not a loopback address. The default is `false`. |
| `embed-tls-ca` | `--embed-tls-ca` | A PEM file of the certificates that sign the certificate of an `https` endpoint. A leading `~` is the home directory. The default is the certificates of the system. |
| `embed-batch` | `--embed-batch` | The most texts of one request to the endpoint, or of one run of the graph of the `onnx` provider, 1 or more. The default is `32` for `endpoint` and `1` for `onnx`. |
| `embed-request-bytes` | `--embed-request-bytes` | The most bytes of the body of one request, as a byte size, 1 or more. The default is `1MB`. |
| `embed-concurrency` | `--embed-concurrency` | The most requests to the endpoint at once, 1 or more. The default is `4`. |
| `embed-timeout` | `--embed-timeout` | The longest time of one request, in whole seconds, more than 0. The default is `30s`. |
| `embed-retries` | `--embed-retries` | The retries of a request of passages, 0 or more. A query gets no retry. The default is `3`. |
| `embed-model-dir` | `--embed-model-dir` | The model directory of the `onnx` provider: `model.onnx` and `tokenizer.json`. Necessary with `onnx`. A leading `~` is the home directory. The default is none. |
| `embed-threads` | `--embed-threads` | The most threads of one call of the `onnx` provider, 1 or more. The default is `4`, at most the cores of the machine. |
| `embed-pooling` | `--embed-pooling` | The pooling of the `onnx` provider: `cls` or `mean`. The default comes from `1_Pooling/config.json`, else `mean`. |
| `embed-query-prefix` | `--embed-query-prefix` | The text before each query. The default is empty. |
| `embed-passage-prefix` | `--embed-passage-prefix` | The text before each passage. The default is empty. |
| `embed-max-tokens` | `--embed-max-tokens` | The most tokens of one text for the `onnx` provider, at most the positions of the model. The default is `512`. |
| `embed-dimension` | `--embed-dimension` | The dimension of the vectors, 1 to 65535. Necessary with `stub`. With an endpoint or `onnx`, a vector of another dimension is an error. The default is none. |
| `vector-backend` | `--vector-backend` | The backend of the vector indexes of the store of `path`: `builtin` or `qdrant`, which needs `qdrant-url` and `qdrant-prefix`. The default is `builtin`. |
| `vector-memory` | `--vector-memory` | The most memory of the vector indexes of the store of `path`, as a byte size, 1 or more. The default is `2GB`. |
| `vector-graph-rows` | `--vector-graph-rows` | The rows below which a vector index of the store of `path` has no graph. `0` gives each index a graph. The default is `20000`. |
| `qdrant-url` | `--qdrant-url` | The gRPC address of the Qdrant of the store of `path`, `http://` or `https://`, with `vector-backend qdrant`. No default. |
| `qdrant-api-key-file` | `--qdrant-api-key-file` | A file of one line: the API key of that Qdrant. A leading `~` is the home directory. The key goes to Qdrant only. The default is none: no key. |
| `qdrant-prefix` | `--qdrant-prefix` | The prefix of the names of the collections of the store of `path` in Qdrant: 1 to 64 ASCII letters, digits, `_` or `-`. No default: each store that shares one Qdrant needs a prefix of its own. |
| `listen` | `--listen` | The address of the ZEO port, `HOST:PORT` or the path of a unix domain socket. The default is `127.0.0.1:8100`. |
| `admin-listen` | `--admin-listen` | The address of the admin port. Without it, the server opens no admin port. |
| `mcp-listen` | `--mcp-listen` | The address of the MCP listener: the read-only ops tools over MCP with streamable HTTP. Without it, the server opens no MCP listener. An address that is not loopback needs `tls-cert`, `tls-key` and `tls-client-ca`. |
| `mcp-principal` | `--mcp-principal` | The tokens of the principal of each session of the MCP listener, separated by commas. Each session then gets only the content tools. It needs `mcp-listen`. |
| `mcp-principal-inactive` | `--mcp-principal-inactive` | If true, the principal of the listener sees inactive content. The default is false. It needs `mcp-principal`. |
| `mcp-principal-history` | `--mcp-principal-history` | If true, the principal of the listener reads a tid before the last published tid. The default is false. It needs `mcp-principal`. |
| `mcp-answers-memory` | `--mcp-answers-memory` | The most bytes of each answer cache of the MCP listener, such as `64MB`. The default is 64MB. 0 turns the caches and their tools off. |
| `replication-listen` | `--replication-listen` | The address of the replication port, which `zoe backup --server` reads. Without it, the server opens no replication port. It takes the TLS keys of the ZEO port. An encrypted store needs `tls-cert` and `tls-key` there. |
| `read-listen` | `--read-listen` | The address of the read port, for clients that only read. Without it, the server opens no read port. With `peer`, the port is open on [the standby](../guide/server.md#reads-from-both-servers) too. It takes the TLS keys of the ZEO port. |
| `peer` | `--peer` | The replication port of the other server of a pair, as `HOST:PORT`. The server asks its peer at its start, then leads, waits, or follows as [a standby](../guide/server.md#a-standby). A server whose stores are empty follows. It needs `replication-listen`, and refuses `shared-blob-dir`, `read-only` and a fork. |
| `peer-tls-ca` | `--peer-tls-ca` | The CA certificates that the certificate of the peer must chain to, as PEM. With it or with `tls-cert`, the connection to the peer speaks TLS. Without it, the CA certificates of the system. It needs `peer`. |
| `replication-timeout` | `--replication-timeout` | The longest time that a leader waits for its standby, in whole seconds, 1 or more. The default is 5. Past it, the server acknowledges the commits alone. |
| `feed-connections` | `--feed-connections` | The most streams of the feed at once, 1 or more. The default is 32. |
| `election` | `--election` | What decides which server of a pair leads: `kubernetes`, for one Lease in the namespace of the pod. Without it, a person decides, with `zoe admin promote`. It needs `peer`, whose host starts with the name of the other pod. |
| `invalidation-queue-size` | `--invalidation-queue-size` | The most transactions that `getInvalidations` covers. |
| `invalidation-age` | `--invalidation-age` | The age under which `getInvalidations` covers every transaction, in whole seconds. 0, the default, turns it off. |
| `client-queue-size` | `--client-queue-size` | The most messages that wait for one client. |
| `cache-size` | `--cache-size` | The page cache of each store, such as `512MB`. The default is 1 GiB. |
| `max-record-size` | `--max-record-size` | The longest pickle that each store takes, as a byte size, 1 or more. No limit by default. |
| `max-transaction-size` | `--max-transaction-size` | The largest sum of the pickles of one transaction, as a byte size, 1 or more. No limit by default. |
| `max-blob-size` | `--max-blob-size` | The longest blob that each store takes, as a byte size, 1 or more. No limit by default. |
| `staging-memory` | `--staging-memory` | The staged pickles that one transaction keeps in memory, as a byte size. The default is 16 MiB. |
| `catalog-memory` | `--catalog-memory` | The bound of the catalog mirrors of each store with a registered catalog, such as `2GB`. The default is 2 GiB. |
| `catalog-window-tids` | `--catalog-window-tids` | The change sets of the mirror window. The default is 10000. |
| `catalog-window-seconds` | `--catalog-window-seconds` | The age past which a change set leaves the mirror window, in whole seconds. The default is 600. |
| `catalog-rebase-rows` | `--catalog-rebase-rows` | The rows of the overrides past which a mirror rebases, 1 or more. The default is 20000. |
| `catalog-wait` | `--catalog-wait` | The longest wait of a catalog query for the mirror, in whole seconds. The default is 1. |
| `compression` | `--compression` | `none`, `zstd` or `zstd:LEVEL`. The default is `zstd:1`. |
| `lock-timeout` | `--lock-timeout` | The longest lock wait of a vote, in whole seconds. |
| `max-frame-size` | `--max-frame-size` | The longest frame that a client can send, in bytes. |
| `shutdown-timeout` | `--shutdown-timeout` | The longest wait of a stop for the calls and the connections, in whole seconds. The stores close after it. |
| `idle-timeout` | `--idle-timeout` | The longest idle time of a connection, in whole seconds. 0 closes no idle connection. |
| `transaction-timeout` | `--transaction-timeout` | The longest time of a transaction after its vote, in whole seconds. 0 turns it off. |
| `scrub-interval` | `--scrub-interval` | The time between two walks of the scrub of each store, in whole seconds. 0, the default, runs no walk. |
| `scrub-rate` | `--scrub-rate` | The most bytes that a walk of the scrub reads in a second, as a byte size such as `16MB`. The default is 16MB. |
| `blocking-threads` | `--blocking-threads` | The threads of the read pool. The default is the number of cores. |
| `lock-warn` | `--lock-warn` | Log each lock held longer than this, in whole seconds. |
| `transaction-warn` | `--transaction-warn` | Log each transaction open longer than this, in whole seconds. |
| `log-format` | `--log-format` | `text` or `json`. |
| `read-only` | `--read-only` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, every store serves reads only. The default is false. |
| `pack-gc` | `--pack-gc` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If false, a pack of each store removes old revisions only. The default is true. |
| `pack-retention` | `--pack-retention` | The days of the retention window of each pack of each store, 0 or more. The default is 0: a pack removes the rows for good. |
| `pack-step` | `--pack-step` | The most rows of one step of a pack of each store, 1 or more. The default is 100. |
| `pack-pause` | `--pack-pause` | The pause after each step of a pack of each store, in milliseconds, 0 to 1,000. The default is 2. |
| `shared-blob-dir` | `--shared-blob-dir` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the server accepts `storeBlobShared`. The default is false. |
| `structural-merges` | `--structural-merges` | `on`, the default, `shadow` or `off`. |
| `structural-merge-class` | `--structural-merge-class` | The mode of one class, as `CLASS MODE`. The key comes once for each class. It becomes the table `[structural-merge-classes]`. |
| `posting-dicts` | `--posting-dicts` | `on`, `shadow` or `off`, the default. |
| `resolution-log` | `--resolution-log` | A file of JSON lines, one for each result of tier 1 and tier 2. |
| `conflict-log` | `--conflict-log` | The conflict log: one record for each conflict of a vote, for `zoe replay`. |
| `conflict-log-size` | `--conflict-log-size` | The bound of the length of the conflict log, as a byte size such as `1GB`. |
| `tls-cert` | `--tls-cert` | The certificate chain of the server, as PEM. |
| `tls-key` | `--tls-key` | The private key of `tls-cert`, as PEM. |
| `tls-client-ca` | `--tls-client-ca` | The CA certificates of the clients, as PEM. |
| `tls-read-only-client-ca` | `--tls-read-only-client-ca` | The CA certificates of the read-only clients, as PEM. |

### `<storage NAME>`

A store that `zoe serve` serves under the storage name `NAME`, the name of the section: a `[storages.NAME]` table of the configuration file. ZConfig gives the name in lower case, as for `runzeo`, and refuses two sections with the same name. The section comes once for each store.

| Key | Default | Value |
| --- | --- | --- |
| `path` | necessary | The directory of the store. The server creates it when it is missing, except for a read-only store. A leading `~` is the home directory. |
| `blob-dir` | `blobs` in `path` | The directory of the blob files. A leading `~` is the home directory. |
| `read-only` | `false` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the server serves this store for reads only. |
| `pack-gc` | `true` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If false, a pack of this store removes old revisions only. |
| `pack-retention` | the `pack-retention` of the section | The days of the retention window of each pack of this store, an integer, 0 or more. |
| `pack-step` | the `pack-step` of the section | The most rows of one step of a pack of this store, an integer, 1 or more. The parse refuses another value. |
| `pack-pause` | the `pack-pause` of the section | The pause after each step of a pack of this store, in milliseconds, an integer, 0 to 1,000. The parse refuses another value. |
| `quota` | none: no quota | The quota of this store, as a byte size such as `50GB`, 1 or more. |
| `outbox-max-age` | the `outbox-max-age` of the section | The longest time that a consumer of the outbox of this store can fall behind, in whole seconds. |
| `encryption-key-file` | none: the key of the variables | The file of the wrapping key of this store. A leading `~` is the home directory. |
| `encryption-key-command` | none: the key of the variables | The command that prints the wrapping key of this store. It does not go with `encryption-key-file`. |
| `embed-provider` | `endpoint` | The embedding provider of this store (ADR 0072): `endpoint`, `onnx` in a build with the feature `onnx` only, or `stub`, whose vectors come from the words of a text and carry no meaning. Without an `embed-*` key, this store has no provider, and nothing is embedded. The section gives none of its `embed-*` keys to this store. |
| `embed-model` | none | The model id that the provider answers for, 1 to 200 bytes. Necessary with `endpoint` and `onnx`. The stub refuses it: its model id is `stub-DIMENSION`. |
| `embed-endpoint` | none: no built-in address | The URL of the embeddings route of the endpoint, `http` or `https`, such as `http://127.0.0.1:8080/v1/embeddings`. A host that is not a loopback address (`localhost`, `127.0.0.0/8`, `::1`) is remote: it needs `https` and `embed-remote`. A URL with a user or a password is refused. |
| `embed-request-model` | `embed-model` | The value of `model` in each request to the endpoint. |
| `embed-token-file` | none: no `authorization` header | A file of one line: the bearer token of the endpoint. A leading `~` is the home directory. The token goes to no log line, error or metric. |
| `embed-remote` | `false` | A boolean: `true`, `false`, `yes`, `no`, `on` or `off`. If true, the provider can send texts to an `https` endpoint whose host is not a loopback address. |
| `embed-tls-ca` | the certificates of the system | A PEM file of the certificates that sign the certificate of an `https` endpoint. A leading `~` is the home directory. |
| `embed-batch` | `32` for `endpoint`, `1` for `onnx` | The most texts of one request to the endpoint, or of one run of the graph of the `onnx` provider, 1 or more. |
| `embed-request-bytes` | `1MB` | The most bytes of the body of one request, as a byte size, 1 or more. |
| `embed-concurrency` | `4` | The most requests to the endpoint at once, 1 or more. |
| `embed-timeout` | `30s` | The longest time of one request, in whole seconds, more than 0. |
| `embed-retries` | `3` | The retries of a request of passages, 0 or more. A query gets no retry. |
| `embed-model-dir` | none | The model directory of the `onnx` provider: `model.onnx` and `tokenizer.json`. Necessary with `onnx`. A leading `~` is the home directory. |
| `embed-threads` | `4`, at most the cores of the machine | The most threads of one call of the `onnx` provider, 1 or more. |
| `embed-pooling` | from `1_Pooling/config.json`, else `mean` | The pooling of the `onnx` provider: `cls` or `mean`. |
| `embed-query-prefix` | empty | The text before each query. |
| `embed-passage-prefix` | empty | The text before each passage. |
| `embed-max-tokens` | `512` | The most tokens of one text for the `onnx` provider, at most the positions of the model. |
| `embed-dimension` | none | The dimension of the vectors, 1 to 65535. Necessary with `stub`. With an endpoint or `onnx`, a vector of another dimension is an error. |
| `vector-backend` | `builtin` | The backend of the vector indexes of the store: `builtin` or `qdrant`, which needs `qdrant-url` and `qdrant-prefix`. |
| `vector-memory` | `2GB` | The most memory of the vector indexes of the store, as a byte size, 1 or more. |
| `vector-graph-rows` | `20000` | The rows below which a vector index of the store has no graph. `0` gives each index a graph. |
| `qdrant-url` | none | The gRPC address of the Qdrant of the store, `http://` or `https://`, with `vector-backend qdrant`. |
| `qdrant-api-key-file` | none: no key | A file of one line: the API key of that Qdrant. A leading `~` is the home directory. The key goes to Qdrant only. |
| `qdrant-prefix` | none | The prefix of the names of the collections of the store in Qdrant: 1 to 64 ASCII letters, digits, `_` or `-`. Each store that shares one Qdrant needs a prefix of its own. |

## The `zoe://` URI

zodburi opens a `zoe://` URI with the resolver `zoe.config:resolve_uri`, the entry point `zoe` of the group `zodburi.resolvers` of the wheel. Scripts, `zodbverify` and `zodbconvert` take such a URI. The extra `zoedb[uri]` installs zodburi 3 or later.

```
zoe:///var/zoe?lock-timeout=10s&compression=zstd
```

- The path of the URI is the key `path`, and it must be absolute. A URI with a host or a fragment raises `ValueError`.
- The query takes the other keys of `<zoe>`, with the same values. Each key comes at most once, except `structural-merge-class`, which comes once for each class, as `structural-merge-class=CLASS=MODE`.
- The URI does not read the environment twins. The store reads the variables of the key sources itself when the URI names no source, as for `<zoe>`.
- The other keys of the query go to zodburi, which takes the keys of the database, such as `database_name`, and refuses the rest.
