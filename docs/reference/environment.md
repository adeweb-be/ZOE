# Environment variables

ZOE reads two kinds of `ZOE_*` variables:

- the twins: each option of the `zoe` command and each key of `<zoe>` has a twin, `ZOE_` and the name of the option or key in upper case, with `_` for `-`. Three names break this rule: the twin of `--structural-merge-class` and of the key `structural-merge-class` is `ZOE_STRUCTURAL_MERGE_CLASSES`, with `CLASS=MODE` pairs separated by commas, and the twins of `--new-key-file` and `--new-key-command` of `zoe rekey` and `zoe restore` are `ZOE_NEW_ENCRYPTION_KEY_FILE` and `ZOE_NEW_ENCRYPTION_KEY_COMMAND`;
- a few variables that are not twins, such as `ZOE_OTLP_ENDPOINT` and `ZOE_ENCRYPTION_KEY`.

A twin gives a value only when its option or key is not set: the command line and the `<zoe>` section win over the environment. An empty twin of `<zoe>` counts as not set. A twin takes the same values as its option or key (see [Values](cli.md#values)). A boolean twin of the `zoe` command takes the words of clap, and a boolean twin of `<zoe>` the words of ZConfig, which do not include `1` and `0` (see [zope.conf sections](zope-conf.md)). `ZOE_READ_ONLY` and `ZOE_PACK_GC` have both readers, so give them `true` or `false`: both readers accept these.

The twins of the key sources follow another rule (ADR 0065, section 6). The store reads `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND` and `ZOE_ENCRYPTION_KEY` itself, for every store that the process opens and whose option, key, table or argument names no source. So a source that the configuration file of `zoe serve` names wins over them too. Two of them fail the open. `python -m zoe.serve` keeps them in the environment of the server.

One twin can serve several readers. For example, `ZOE_PATH` gives the store of each `zoe` subcommand and of the `<zoe>` section in the same environment. `<zoeclient>` has three twins, `ZOE_PREFETCH_REFERENCES`, `ZOE_READ_SETS` and `ZOE_READ_SETS_LIMIT`, which `zoe.zeo.ClientStorage` reads too; its other keys have none, as `<zeoclient>` has none. `python -m zoe.serve` removes from the environment of the server the twin of each key that its `<zoe-server>` section sets.

## Twins

| Variable | Read by | Value |
| --- | --- | --- |
| `ZOE_PATH` | every `zoe` subcommand, `<zoe>` | the directory of the store |
| `ZOE_BLOB_DIR` | `zoe convert`, `zoe serve`, `zoe mcp`, `zoe verify`, `zoe scrub`, `zoe replay`, `zoe backup`, `zoe pack`, `zoe rename-class`, `zoe new-identity`, `zoe catalog rebuild-vectors`, `<zoe>` | the blob directory of the store. A command on another store in the same environment needs its own `--blob-dir` |
| `ZOE_BACKEND` | `<zoe>` | the backend of the store: `redb` |
| `ZOE_LOCK_TIMEOUT` | `zoe serve`, `<zoe>` | the longest lock wait of a vote, in whole seconds |
| `ZOE_EARLY_LOCKS` | `<zoe>` | a boolean: early write-intent locks of the hot classes |
| `ZOE_EARLY_LOCK_CLASSES` | `<zoe>` | the hot classes, each as `module.name`, separated by spaces or commas |
| `ZOE_PREFETCH_REFERENCES` | `<zoeclient>`, `zoe.zeo.ClientStorage` | a boolean: the native client prefetches the objects that a record from the server refers to; `true` when not set |
| `ZOE_READ_ONLY` | `zoe serve`, `<zoe>` | a boolean: serve or open read-only |
| `ZOE_PACK_GC` | `zoe pack`, `zoe serve`, `<zoe>` | a boolean: pack with garbage collection |
| `ZOE_KEEP` | `zoe pack` | a boolean: the pack keeps the marked revisions; `true` when not set |
| `ZOE_PACK_RETENTION` | `zoe pack`, `zoe serve`, `<zoe>` | the days of the retention window of a pack, 0 or more; 0 when not set |
| `ZOE_PACK_STEP` | `zoe serve`, `<zoe>` | the most rows of one step of a pack, 1 or more; 100 when not set |
| `ZOE_PACK_PAUSE` | `zoe serve`, `<zoe>` | the pause after each step of a pack, in milliseconds, 0 to 1,000; 2 when not set |
| `ZOE_REVERT` | `zoe pack` | a boolean: give back the retention window of the last pack |
| `ZOE_COMPRESSION` | `zoe serve`, `<zoe>` | `none`, `zstd` or `zstd:LEVEL` |
| `ZOE_STRUCTURAL_MERGES` | `zoe serve`, `<zoe>` | the mode of tier 1: `on`, `shadow` or `off` |
| `ZOE_STRUCTURAL_MERGE_CLASSES` | `zoe serve`, `<zoe>` | `CLASS=MODE` pairs separated by commas |
| `ZOE_POSTING_DICTS` | `zoe serve`, `<zoe>` | the mode of the rules of ADR 0042: `on`, `shadow` or `off` |
| `ZOE_RESOLUTION_LOG` | `zoe serve`, `<zoe>` | the file of the resolution log |
| `ZOE_CONFLICT_LOG` | `zoe serve`, `zoe replay`, `<zoe>` | the conflict log: the file of the records of the conflicts of the votes (ADR 0068); an encrypted store refuses it |
| `ZOE_CONFLICT_LOG_SIZE` | `zoe serve`, `<zoe>` | the bound of the length of the conflict log, as a byte size such as `1GB`; `1GB` when not set |
| `ZOE_READ_SETS` | `<zoe>`, `<zoeclient>`, `zoe.zeo.ClientStorage` | the share of the transactions of a Connection that send their read set, a number from 0 to 1 (ADR 0068); `0` when not set |
| `ZOE_READ_SETS_LIMIT` | `<zoe>`, `<zoeclient>`, `zoe.zeo.ClientStorage` | the most pairs of one read set, from 1 to 4,000; `4000` when not set |
| `ZOE_NATIVE_READER` | `<zoe>` | a boolean: the connections of a database on the storage decode their records with the reader of ZOE (ADR 0057); `true` when not set |
| `ZOE_CATALOG_MEMORY` | `zoe serve`, `<zoe>` | the bound of the memory of the catalog mirrors of each store, as a byte size such as `2GB` (ADR 0059); `2GB` when not set |
| `ZOE_CATALOG_WINDOW_TIDS` | `zoe serve`, `<zoe>` | the newer change sets past which a change set leaves the mirror window; `10000` when not set |
| `ZOE_CATALOG_WINDOW_SECONDS` | `zoe serve`, `<zoe>` | the age past which a change set leaves the mirror window, as a time such as `10m`; `10m` when not set |
| `ZOE_CATALOG_REBASE_ROWS` | `zoe serve`, `<zoe>` | the rows of the overrides past which a mirror rebases; `20000` when not set |
| `ZOE_CATALOG_WAIT` | `zoe serve`, `<zoe>` | the longest wait of a catalog query for the mirror, as a time such as `1s`; `1s` when not set |
| `ZOE_FROM_DATA_FS` | `zoe convert` | the `Data.fs` to copy into the store |
| `ZOE_TO_DATA_FS` | `zoe convert` | the `Data.fs` to copy the store into |
| `ZOE_DATA_FS_BLOB_DIR` | `zoe convert` | the blob directory of the `Data.fs` |
| `ZOE_FORCE` | `zoe convert` | a boolean: convert a store with the data of `zoe.plone` into a `Data.fs` |
| `ZOE_DAYS` | `zoe pack` | pack as of this number of days ago |
| `ZOE_DRY_RUN` | `zoe pack`, `zoe rename-class` | a boolean: report and change nothing |
| `ZOE_CATALOG` | `zoe catalog rebuild-text`, `zoe catalog rebuild-vectors` | the oid of the one catalog whose text index, vectors or vector indexes the command rebuilds |
| `ZOE_INDEX_ONLY` | `zoe catalog rebuild-vectors` | a boolean: make the vector indexes again from the vectors of the store, with no provider |
| `ZOE_STORAGE` | `zoe serve`, `zoe mcp`, `zoe backup` | `zoe serve`: one store, as `NAME=PATH`; `zoe mcp` and `zoe backup`: the storage name on the server of `--server` |
| `ZOE_CONFIG` | `zoe serve` | the configuration file |
| `ZOE_LISTEN` | `zoe serve` | the address of the ZEO port |
| `ZOE_ADMIN_LISTEN` | `zoe serve` | the address of the admin port |
| `ZOE_MCP_LISTEN` | `zoe serve` | the address of the MCP listener |
| `ZOE_REPLICATION_LISTEN` | `zoe serve` | the address of the replication port |
| `ZOE_READ_LISTEN` | `zoe serve` | the address of the read port |
| `ZOE_PEER` | `zoe serve` | the replication port of the other server of a pair |
| `ZOE_PEER_TLS_CA` | `zoe serve` | the CA certificates that check the certificate of the peer |
| `ZOE_REPLICATION_TIMEOUT` | `zoe serve` | the longest time that a leader waits for its standby |
| `ZOE_MCP_PRINCIPAL` | `zoe serve` | the tokens of the principal of the MCP listener |
| `ZOE_MCP_PRINCIPAL_INACTIVE` | `zoe serve` | the principal of the MCP listener sees inactive content |
| `ZOE_MCP_PRINCIPAL_HISTORY` | `zoe serve` | the principal of the MCP listener reads older tids |
| `ZOE_MCP_ANSWERS_MEMORY` | `zoe serve` | the most bytes of each answer cache of the MCP listener |
| `ZOE_FEED_CONNECTIONS` | `zoe serve` | the most streams of the feed at once |
| `ZOE_ELECTION` | `zoe serve` | what decides which server of a pair leads: `kubernetes` |
| `ZOE_INVALIDATION_QUEUE_SIZE` | `zoe serve` | the most transactions that `getInvalidations` covers |
| `ZOE_INVALIDATION_AGE` | `zoe serve` | the age under which `getInvalidations` covers every transaction |
| `ZOE_CLIENT_QUEUE_SIZE` | `zoe serve` | the most messages that wait for one client |
| `ZOE_CACHE_SIZE` | `zoe serve`, `<zoe>` | the page cache of each store, as a byte size such as `1GB`; `1GB` when not set |
| `ZOE_MAX_RECORD_SIZE` | `zoe serve`, `<zoe>` | the longest pickle that each store takes, as a byte size; no limit when not set |
| `ZOE_MAX_TRANSACTION_SIZE` | `zoe serve`, `<zoe>` | the largest sum of the pickles of one transaction, as a byte size; no limit when not set |
| `ZOE_MAX_BLOB_SIZE` | `zoe serve`, `<zoe>` | the longest blob that each store takes, as a byte size; no limit when not set |
| `ZOE_STAGING_MEMORY` | `zoe serve`, `<zoe>` | the staged pickles that one transaction keeps in memory, as a byte size; `16MB` when not set |
| `ZOE_QUOTA` | `zoe serve`, `<zoe>` | the quota of the store, as a byte size; for `zoe serve`, the store of `--path` only; no quota when not set |
| `ZOE_OUTBOX_MAX_AGE` | `zoe serve`, `<zoe>` | the longest time that a consumer of the outbox can fall behind; 7 days when not set |
| `ZOE_LOCK_WARN` | `zoe serve` | log each lock held longer than this |
| `ZOE_TRANSACTION_WARN` | `zoe serve` | log each transaction open longer than this |
| `ZOE_LOG_FORMAT` | `zoe serve` | `text` or `json` |
| `ZOE_MAX_FRAME_SIZE` | `zoe serve` | the longest frame that a client can send |
| `ZOE_SHUTDOWN_TIMEOUT` | `zoe serve` | the longest wait of a stop for the calls and the connections; the stores close after it |
| `ZOE_IDLE_TIMEOUT` | `zoe serve` | the longest idle time of a connection |
| `ZOE_TRANSACTION_TIMEOUT` | `zoe serve` | the longest time of a transaction after its vote |
| `ZOE_SCRUB_INTERVAL` | `zoe serve` | the time between two walks of the scrub of each store; `0`, no walk, when not set |
| `ZOE_SCRUB_RATE` | `zoe serve` | the most bytes that a walk of the scrub reads in a second; `16MB` when not set |
| `ZOE_BLOCKING_THREADS` | `zoe serve` | the threads of the read pool |
| `ZOE_SHARED_BLOB_DIR` | `zoe serve` | a boolean: accept `storeBlobShared` |
| `ZOE_TLS_CERT` | `zoe serve`, `zoe mcp`, `zoe backup` | `zoe serve`: the certificate chain of the server; `zoe mcp` and `zoe backup`: the certificate chain of the client |
| `ZOE_TLS_KEY` | `zoe serve`, `zoe mcp`, `zoe backup` | the private key of the certificate of `ZOE_TLS_CERT` |
| `ZOE_TLS_CA` | `zoe mcp`, `zoe backup` | the CA certificates that the certificate of the server must chain to |
| `ZOE_SERVER` | `zoe mcp` | the address of the server that the command reads |
| `ZOE_PRINCIPAL` | `zoe mcp` | the tokens of the principal of the session |
| `ZOE_PRINCIPAL_INACTIVE` | `zoe mcp` | the principal of the session sees inactive content |
| `ZOE_PRINCIPAL_HISTORY` | `zoe mcp` | the principal of the session reads older tids |
| `ZOE_TLS_CLIENT_CA` | `zoe serve` | the CA certificates of the clients |
| `ZOE_TLS_READ_ONLY_CLIENT_CA` | `zoe serve` | the CA certificates of the read-only clients |
| `ZOE_FORMAT` | `zoe verify`, `zoe scrub`, `zoe rename-class` | the format of the report: `text` or `json` |
| `ZOE_CLASSES` | `zoe verify` | the file of the classes of the application |
| `ZOE_BACKUP` | `zoe verify` | the backup directory to compare with the store |
| `ZOE_SCRATCH` | `zoe verify` | the directory of the copy of `--backup` |
| `ZOE_ADMIN` | `zoe feed`, `zoe admin`, `zoe mcp` | the address of the admin port of the server; for `zoe mcp`, the source of the tail resource |
| `ZOE_STORAGE_NAME` | `zoe feed`, `zoe admin` | the storage name: of the feed and of a call of the consumers, `1` when not set; of a drain and a resume, every storage when not set |
| `ZOE_AFTER` | `zoe feed`, `zoe admin subscribe` | the tid after which the feed starts, or the position of a new named consumer of the feed |
| `ZOE_CONSUMER` | `zoe feed`, `zoe admin subscribe`, `acknowledge`, `unsubscribe` | the name of the named consumer of the feed |
| `ZOE_TID` | `zoe admin acknowledge`, `zoe replay` | the tid of the last transaction that the named consumer handled; the committed transaction that `zoe replay` replays |
| `ZOE_TIMEOUT` | `zoe admin drain` | the time that the transactions whose first vote started have to finish in a drain; the shutdown timeout of the server when not set |
| `ZOE_MAP` | `zoe rename-class` | the map of the old and the new class names |
| `ZOE_PARQUET` | `zoe export` | the Parquet file to write |
| `ZOE_CLASS` | `zoe export` | the class of the records to export, as `module.name` |
| `ZOE_ATTRIBUTE` | `zoe export` | the attributes to export, separated by commas |
| `ZOE_AS_OF` | `zoe export` | the tid of the view of the export; the last tid when not set |
| `ZOE_TO` | `zoe backup` | the backup directory |
| `ZOE_BACKUP_SERVER` | `zoe backup` | the replication port of the server that holds the store |
| `ZOE_FROM` | `zoe restore` | the backup directory |
| `ZOE_BASE` | `zoe fork` | the directory of the base store |
| `ZOE_AT` | `zoe fork` | the tid of the fork: the newest tid of the base at or before it; the last tid when not set |
| `ZOE_BASE_BLOB_DIR` | `zoe fork` | the blob directory of the base, when it is not `blobs` in the base |
| `ZOE_FORK` | `zoe replay` | the directory of the new fork of a replay |
| `ZOE_CONFLICT` | `zoe replay` | the id of the record of the conflict log to replay |
| `ZOE_LIST` | `zoe replay` | a boolean: print one line for each record of the conflict log |
| `ZOE_OID` | `zoe replay` | with `ZOE_LIST`, the oid of the records to print |
| `ZOE_SINCE` | `zoe replay` | with `ZOE_LIST`, the tid or the UTC time of the first record to print |
| `ZOE_PYTHON` | `zoe replay` | a boolean: vote with the resolver of ZODB in Python; the console script only |
| `ZOE_PYTHON_SCRIPT` | `zoe replay` | the Python file to run on the fork before the abort |
| `ZOE_ENCRYPTION_KEY_FILE` | each `zoe` subcommand that takes a key, `<zoe>`, `zoe://`, `zoe.Storage`, `zoe.fork` | the file of the wrapping key of each store that names no source (see [Keys of an encrypted store](cli.md#keys-of-an-encrypted-store)) |
| `ZOE_ENCRYPTION_KEY_COMMAND` | the readers of `ZOE_ENCRYPTION_KEY_FILE` | the command that prints the wrapping key of each store that names no source |
| `ZOE_NEW_ENCRYPTION_KEY_FILE` | `zoe rekey`, `zoe restore` | the file of the new wrapping key: the new key of `zoe rekey`, the key of the new store of `zoe restore` |
| `ZOE_NEW_ENCRYPTION_KEY_COMMAND` | `zoe rekey`, `zoe restore` | the command that prints the new wrapping key |
| `ZOE_PLAIN_BLOB_DIR` | `<zoe>`, `zoe://`, `zoe.Storage` | the directory in which an encrypted `zoe.Storage` makes its plain blob directory, when no argument, key or parameter names one; `zoe.Storage` reads it itself (see [Blobs in the process](../guide/encryption.md#blobs-in-the-process)) |
| `ZOE_PLAIN_BLOB_CACHE_SIZE` | `<zoe>` | the bound of the plain copies of the blobs of an encrypted store |
| `ZOE_EMBED_PROVIDER` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the embedding provider of the store: `endpoint`, `onnx` or `stub` (ADR 0072) |
| `ZOE_EMBED_MODEL` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the model id of the provider |
| `ZOE_EMBED_ENDPOINT` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the URL of the embeddings route of the endpoint |
| `ZOE_EMBED_REQUEST_MODEL` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the value of `model` in each request to the endpoint |
| `ZOE_EMBED_TOKEN_FILE` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the file of the bearer token of the endpoint |
| `ZOE_EMBED_REMOTE` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | a boolean: the provider can send texts to an `https` endpoint off the loopback |
| `ZOE_EMBED_TLS_CA` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the PEM file of the certificates of an `https` endpoint |
| `ZOE_EMBED_BATCH` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the most texts of one request or of one run of the graph, 1 or more; 32 for `endpoint` and 1 for `onnx` when not set |
| `ZOE_EMBED_REQUEST_BYTES` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the most bytes of the body of one request, as a byte size; `1MB` when not set |
| `ZOE_EMBED_CONCURRENCY` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the most requests at once, 1 or more; 4 when not set |
| `ZOE_EMBED_TIMEOUT` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the longest time of one request, in whole seconds; `30s` when not set |
| `ZOE_EMBED_RETRIES` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the retries of a request of passages, 0 or more; 3 when not set |
| `ZOE_EMBED_MODEL_DIR` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the model directory of the `onnx` provider |
| `ZOE_EMBED_THREADS` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the most threads of one call of the `onnx` provider, 1 or more; 4, at most the cores, when not set |
| `ZOE_EMBED_POOLING` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the pooling of the `onnx` provider, `cls` or `mean` |
| `ZOE_EMBED_QUERY_PREFIX` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the text before each query |
| `ZOE_EMBED_PASSAGE_PREFIX` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the text before each passage |
| `ZOE_EMBED_MAX_TOKENS` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the most tokens of one text for the `onnx` provider; 512 when not set |
| `ZOE_EMBED_DIMENSION` | `zoe serve`, `zoe catalog rebuild-vectors`, `<zoe>` | the dimension of the vectors, 1 to 65535 |
| `ZOE_VECTOR_BACKEND` | `zoe serve`, `zoe catalog rebuild-vectors --index-only`, `<zoe>` | the backend of the vector indexes: `builtin`, or `qdrant` for the `zoe` command only |
| `ZOE_VECTOR_MEMORY` | `zoe serve`, `zoe catalog rebuild-vectors --index-only`, `<zoe>` | the most memory of the vector indexes, as a byte size |
| `ZOE_VECTOR_GRAPH_ROWS` | `zoe serve`, `zoe catalog rebuild-vectors --index-only`, `<zoe>` | the rows below which a vector index has no graph |
| `ZOE_QDRANT_URL` | `zoe serve`, `zoe catalog rebuild-vectors --index-only` | the gRPC address of the Qdrant of the vector indexes, with `vector-backend qdrant` |
| `ZOE_QDRANT_API_KEY_FILE` | `zoe serve`, `zoe catalog rebuild-vectors --index-only` | the file of the API key of that Qdrant |
| `ZOE_QDRANT_PREFIX` | `zoe serve`, `zoe catalog rebuild-vectors --index-only` | the prefix of the names of the collections of the store in Qdrant |

## Other variables

| Variable | Read by | Value |
| --- | --- | --- |
| `ZOE_ENCRYPTION_KEY` | the readers of `ZOE_ENCRYPTION_KEY_FILE` | The key text of the wrapping key of each store that names no source: 64 hexadecimal digits or the base64 of 32 bytes. It has no option and no key: a key text is never an argument or a value of a file. The user of a process can read its environment, so prefer a key file or a key command. |
| `ZOE_NEW_ENCRYPTION_KEY` | `zoe rekey`, `zoe restore` | The key text of the new wrapping key. |
| `ZOE_OTLP_ENDPOINT` | `zoe serve` | The OTLP endpoint of the traces, such as `http://127.0.0.1:4318`. Without it, or empty, no exporter starts. It has no option and no key of the configuration file. See [Traces](metrics.md#traces). |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `zoe serve` | The OTLP protocol, with `ZOE_OTLP_ENDPOINT`: `grpc`, `http/protobuf`, the default, or `http/json`. Another value fails the start with 1. |
| `OTEL_SERVICE_NAME` | `zoe serve` | The service name of the traces. The default is `zoe`. |
| `POD_NAME` | `zoe serve` | With `--election kubernetes`, the name of the pod: the name of the server in the Lease. Without its number, it is the name of the StatefulSet and of the Lease. The manifest sets it from `metadata.name`. |
| `KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT` | `zoe serve` | With `--election kubernetes`, the address of the API server. Kubernetes sets both in each pod. |
| `ZOE_BINARY` | `python -m zoe.serve`, `zoe.testing` | The `zoe` binary to run. `python -m zoe.serve` takes the key `binary` first, then this variable, then the `zoe` binary on the PATH. `zoe.testing` takes this variable, else the debug build of the repository. |
| `ZOE_PLONE_BACKENDS` | `zoe.plone`, `zoe.plone.testing` | The backends of `zoe.plone` to install, separated by commas: `locking`, `indexing`, `registry`, `catalog`, `security`, `scales`, `versioning` and `reindex`. An instance sets it with `<environment>` in `zope.conf`; the ZCML of `zoe.plone` reads it when it loads. An unknown name raises `ValueError`. |
| `ZOE_PLONE_REINDEX_EVENT` | `zoe.plone.reindex` | `1` makes the drain of the reindex queue send `ObjectModifiedEvent` for each object before its reindex; `0` or nothing sends none. The subscribers run as for a save: in Plone, `reindexOnModify` of plone.dexterity reindexes every index and sets the modification date of the object, and a retry after a conflict sends the event again. Another value raises `ValueError` at `install()`. |
| `ZOE_PLONE_CATALOG_MODE` | `zoe.plone.catalog` | The mode of the catalog backend: `on`, the default, answers a search from the catalog mirror; `compare` also runs the stock search, logs each difference at ERROR with the indexes and the options of the query and no value, and returns the stock result. On a test storage, `compare` answers each search from a throwaway mirror of what the Connection sees. Another mode raises `ValueError` at `install()`. |
| `ZOE_PLONE_CATALOG_COUNTS` | `zoe.plone.catalog` | A file. When the backend is installed, each process adds its counts of the catalog backend to the end of the file as one JSON line when it exits: the searches by path, the reasons of the Python path with their side, the texts of the replies of the store by reason, the comparisons and the mismatches of the mode `compare`, with the indexes and the options of each mismatch and no value. A harness variable: `just plone zoe catalog` sets it. Unset, nothing is written. |

`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` change nothing in `zoe serve`. The exporter still reads the headers, `OTEL_EXPORTER_OTLP_TRACES_HEADERS` else `OTEL_EXPORTER_OTLP_HEADERS`, and the timeout, `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT` else `OTEL_EXPORTER_OTLP_TIMEOUT`. So a header that the host sets for another collector, such as a token, also goes to `ZOE_OTLP_ENDPOINT`.

## Development and test variables

The tests, the benchmarks and the recipes of the repository read these variables. A deployment does not set them.

| Variable | Read by | Value |
| --- | --- | --- |
| `ZOE_SIM_SEED`, `ZOE_SIM_SEEDS` | the simulation tests of `zoe-server` | one seed to run, or the number of seeds |
| `ZOE_FLIP_SEED`, `ZOE_FLIPS` | the bit-flip harness of `zoe-core` | the seed, and the number of flips of each run |
| `ZOE_KILL_LOOP_SEED`, `ZOE_KILL_LOOP_RUNS` | the kill loop, `just crash` | the seed, and the number of rounds |
| `ZOE_FUZZ_SEED`, `ZOE_FUZZ_ROUNDS` | the fuzz smoke test of `zoe serve` | the seed, and the number of inputs |
| `ZOE_LARGE_STORE_MB`, `ZOE_CACHE_SIZE_MB`, `ZOE_RSS_LIMIT_MB` | the large-store test of `zoe serve` | the size of the store, the page cache, and the bound of the resident memory |
| `ZOE_LOAD_OBJECTS`, `ZOE_LOAD_DIR` | the load-time test of `zoe-core` | the number of objects, and the directory of the stores |
| `ZOE_FINISH_TXNS`, `ZOE_FINISH_SIZE`, `ZOE_FINISH_DIR`, `ZOE_FINISH_ATTACH` | the finish-time test of `zoe-core` | the transactions, the record size, the directory, and the encode before the finish |
| `ZOE_EXIT_PATH_DIR` | the exit-path tests of `zoe convert` | a directory with a `Data.fs` to convert and back |
| `ZOE_LOUPE_FIXTURE` | the tests of Loupe | a store to open |
| `ZOE_TEST_READER` | `python/zoedb/tests/conftest.py`, `just conformance` | `on`: each ZODB `Connection` of the run has the reader of ZOE, also those that the tests of ZODB make (ADR 0057) |
| `ZOE_PLONE_PORT`, `ZOE_PLONE_ADMIN`, `ZOE_PLONE_ADMIN_FILE`, `ZOE_PLONE_ZEO_ADDRESS` | the Plone scenarios of `plone/`, `just plone` | the HTTP port, the admin user, the file of the admin user, the address of the server of the suites |
| `ZOE_BENCH_*` | the benchmarks of `bench/` and `zoe-bench`, `just bench` | the commit, the machine, the PostgreSQL database, the lock and the switches of the runs |
| `ZOE_CXX_LIBS` | `devenv.nix`, the benchmarks of Plone | the directory of the C++ library of the shell |
| `ZOE_FLIP_CHILD`, `ZOE_CLIENT_TLS_TEST_CHILD`, `ZOE_WALKING_SKELETON_WRITER` | tests that start a child process | set by the test for its child; do not set them |
