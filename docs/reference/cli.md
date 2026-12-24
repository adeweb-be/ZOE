# The `zoe` command

`zoe` is one binary with eighteen subcommands. This page gives each subcommand, each of its options, the environment twin of each option, its default and the exit codes. ADR 0028 records the decisions of the command.

## Entry points

| Entry point | What it runs |
| --- | --- |
| the `zoe` binary | every subcommand |
| the console script `zoe` of the `zoedb` wheel | the same code as the binary, without `serve`, `mcp`, `feed`, `export` and `admin` |
| `python -m zoe` | the console script |
| `python -m zoe.serve -C FILE` | `zoe serve`, with the `<zoe-server>` section of a ZConfig file (see [zope.conf sections](zope-conf.md#zoe-server)) |

The extension module of the wheel has no server, no MCP server, no feed, no Parquet writer and no admin calls. So `zoe serve`, `zoe mcp`, `zoe feed`, `zoe export` and `zoe admin` through the console script fail with exit code 1, write a message that names the `zoe` binary, and create nothing.

`zoe --help` and `zoe <subcommand> --help` give the help on stdout. `zoe --version` gives the version. Both exit with 0. `zoe` with no argument writes the help to stderr and exits with 2.

## Rules of all subcommands

- Each option has an environment twin, `ZOE_` and the name of the option in upper case, with `_` for `-`. Three options break this rule: the twin of `--structural-merge-class` is `ZOE_STRUCTURAL_MERGE_CLASSES`, which takes `CLASS=MODE` pairs separated by commas, and the twins of `--new-key-file` and `--new-key-command` of `zoe rekey` and `zoe restore` are `ZOE_NEW_ENCRYPTION_KEY_FILE` and `ZOE_NEW_ENCRYPTION_KEY_COMMAND`. The help of each option names its twin. An option on the command line wins over its twin. [Environment variables](environment.md) lists the twins.
- `zoe serve` also reads a [configuration file](config-file.md). The command line wins over the twin, and the twin wins over the file. The source of an encryption key is [an exception](config-file.md#precedence).
- The command parses all its arguments before it opens a file. So a usage error changes nothing on disk.
- The report of a subcommand goes to stdout. A failure goes to stderr, as `zoe <subcommand>: <message>`. A usage error goes to stderr, as `error: <message>` and the usage.
- A subcommand that only reads a store opens it read-only. On a store that was closed cleanly, it changes no byte. `zoe catalog rebuild-text` uses this open too: it changes no byte of the tables, and writes only in `text/`. On a store that a writer left open, it repairs the store first, and writes one line to stderr that says `repaired the store` (ADR 0028).

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | success; also `--help`, `--version`, and the end of `zoe serve` on SIGTERM or SIGINT |
| 1 | a failure: the work failed, a conversion does not verify, `zoe verify` found a problem, `zoe scrub` found a fault, `zoe rename-class` cannot change a record that names an old class, `zoe export` left out a record that does not decode, or the report cannot go out |
| 2 | a usage error: no argument, a bad option, a bad value, a missing option, or for `zoe serve` a configuration file that does not read or parse |

## Keys of an encrypted store

An encrypted store opens only with its wrapping key (ADR 0065). The subcommands that open a store take the key from one source. [Encryption at rest](../guide/encryption.md) tells how to make and keep a key.

| Source | Option | Variable |
| --- | --- | --- |
| a file that holds the key text | `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` |
| a command that prints the key text | `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` |
| the key text itself | none | `ZOE_ENCRYPTION_KEY` |

- The key text is 64 hexadecimal digits, or the standard base64 of 32 bytes. White space before and after it does not count. `openssl rand -hex 32` makes one.
- The store reads the variables itself, and only when the command line names no source. So an option wins over all three variables. Both options together are a usage error, and two variables fail the command with 1. The help shows no `[env: ...]` for these options.
- The command runs with no shell: the store splits it on white space into a program and its arguments. It runs with the standard input closed, and prints the key on its standard output. An exit status other than 0, a run of more than 30 seconds, or an output that is not a key text fails the command with 1.
- A missing key, a wrong key, a key for a plain store and a source that gives no key fail the command with 1. The message gives the key id of the store and of the key given, never a key or the text of a source.
- `--conflict-log` or `--shared-blob-dir` of `zoe serve` with a key source, of one of its stores or in a variable, is a usage error. A record of the conflict log holds pickles in plain bytes, and the clients of a shared blob directory would read sealed files.
- A store that a subcommand creates with a key is encrypted, and a store created without a key is plain. No subcommand encrypts or decrypts a store in place.
- `zoe scrub`, `zoe migrate`, `zoe catalog rebuild-text` and `zoe catalog rebuild-vectors` take no key. `zoe catalog rebuild-text` refuses an encrypted store, which has no text index (ADR 0065, section 10), and `zoe catalog rebuild-vectors` refuses it too, since an encrypted store has no vector (ADR 0071, section 9). `zoe feed` and `zoe admin` open no store.

## Values

| Value | Syntax |
| --- | --- |
| `BOOL` | `true` or `false`, in any case. `yes`, `no`, `on`, `off`, `y`, `n`, `t`, `f`, `1` and `0` also work. The ZConfig sections take fewer words (see [zope.conf sections](zope-conf.md)). The option alone means `true`. A value needs `=`: `--read-only=false`. `--read-only false` is a usage error. The twin takes the same values. |
| `SECONDS` | a whole number of seconds, 0 or more, with the suffix `s`, `m`, `h` or `d` in any case, or no suffix for seconds: `30`, `30s`, `5m`, `1h`, `1d`. It is the syntax of ZConfig's `time-interval`. |
| `BYTES` of `--cache-size` | a whole number, with the suffix `KB`, `MB` or `GB` in any case, or no suffix for bytes. Each suffix is a power of 1024, as in ZConfig's `byte-size`. |
| `MODE` | `on`, `shadow` or `off`, in any case. |
| `CODEC` | `none`, `zstd` or `zstd:LEVEL`, in any case. `zstd` is zstd at level 3. |

## `zoe convert`

Convert a `Data.fs` into a store, or a store into a `Data.fs`. Give `--from-data-fs` or `--to-data-fs`, not both. Each conversion resumes after the last transaction of its target, verifies the target, and writes a report. A report that lists a problem fails the command with 1.

With `--to-data-fs`, the store of a [standby](../guide/server.md#a-standby) must be whole. A standby whose copy or catch-up did not end fails the command with 1, and it writes nothing.

Each conversion keeps the last pack of its source, so the target refuses the undo of a transaction at or before that pack. With `--from-data-fs`, the last pack of the store is the last transaction of the file with the status `p`, which a pack of FileStorage gives to the transactions that it keeps. With `--to-data-fs`, each transaction at or before the last pack of the store gets the status `p`. The command does not change the transactions of an existing `Data.fs`, so it fails with 1 and keeps the file when the store was packed after the file was written.

A `Data.fs` has no place for the text deltas of the text indexes of ZOE (ADR 0060, section 6). With `--to-data-fs`, the command leaves them out and never fails for them: its report counts them on the line `left out`, with no text, and a warning goes to stderr. With `--from-data-fs`, it writes no delta.

A `Data.fs` has no place for the messages of the outbox either (ADR 0064, section 11). With `--to-data-fs`, the command leaves them out and never fails for them: its report counts the messages that a live consumer of their topic did not pass on the line `left out`, and a warning goes to stderr.

A `Data.fs` has no place for the marks and the kept revisions either (ADR 0066, section 10). With `--to-data-fs`, the command leaves them out and never fails for them: its report counts them on the line `left out`, and a warning goes to stderr, because a pack of the copy removes the revisions that the marks keep.

A `Data.fs` has no place for the retention windows either. With `--to-data-fs`, the command leaves them out and never fails for them: its report counts them on the line `left out`, and a warning goes to stderr, because `zoe pack --revert` cannot give back a pack of the copy.

A `Data.fs` has no place for the KV namespaces, the vectors, the derivations and the sequences either. With `--to-data-fs`, the command leaves them out: its report counts the keys of the durable namespaces and the vectors, each on a line `left out` with a warning on stderr, and it does not count the ephemeral keys, the derivations and the sequences. A moved registry of `zoe.plone` is a namespace that fails the command (see `--force`).

The report describes the source: the lines `transactions`, `records`, `blobs` and `last tid`. `copied` counts the transactions that this run copied. The line `problems` gives the number of problems. One line for each kind of problem follows, with its count, then the problems: first those of the whole source, then at most 100 others, and a line that counts the rest.

| Kind | Problem |
| --- | --- |
| `stops before the end of the file` | The `Data.fs` ends inside a transaction or in bytes that are no transaction. The conversion stops there. |
| `no blob directory` | The `Data.fs` has blob records, and the command got no `--data-fs-blob-dir`. This is one problem, whatever the number of blob records. |
| `missing transactions` | One side has a transaction that the other side does not have. |
| `users, descriptions or extensions that differ` | The metadata of a transaction differs. |
| `missing records` | One side of a transaction has a record that the other side does not have. |
| `records that differ` | A pickle differs. |
| `missing blob files` | The blob directory of the `Data.fs` has no file for a blob record. |
| `blobs that the store does not have` | The store has no blob for a blob record of the `Data.fs`. |
| `blobs that differ` | The size or the bytes of a blob differ. |
| `blobs that the store does not read` | A blob file of the store is missing, or fails its check. |
| `failed reads of the store` | The store does not read its transactions. |

With `--to-data-fs`, the report lists only the blobs that the store does not read: the command does not write them, keeps the new `Data.fs` and exits with 1. Each other difference fails the command with no report. The message on stderr lists the differences, and an existing `Data.fs` stays as it was.

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | necessary | The directory of the store. With `--from-data-fs`, the command creates the store when it does not exist. With `--to-data-fs`, the store must exist. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store, as the key `blob-dir` of `<zoe>`. The store does not record it. With `--from-data-fs`, the blobs of the store go there. With `--to-data-fs`, a store with blobs whose blob directory has no layout file, or is the one of another store, fails the command before it writes anything. |
| `--from-data-fs FILE` | `ZOE_FROM_DATA_FS` | none | Copy the transactions of this `Data.fs` into the store. |
| `--to-data-fs FILE` | `ZOE_TO_DATA_FS` | none | Copy the transactions of the store into this `Data.fs`. It needs `--data-fs-blob-dir`. A path in the directory of the store or in its blob directory, or in those of a base below a fork, also through a symbolic link, fails the command with 1 before it writes. |
| `--data-fs-blob-dir DIR` | `ZOE_DATA_FS_BLOB_DIR` | none | The blob directory of the `Data.fs`. A conversion from a `Data.fs` without it copies no blob, and its report counts the blob records as a problem. With `--from-data-fs`, the blob directory of the store, a directory in it or a directory that holds it fails the command with 1 before it creates the store. With `--to-data-fs`, the paths that `--to-data-fs` refuses fail it too. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of the store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). With `--from-data-fs`, a new store with a key is encrypted. With `--to-data-fs`, the `Data.fs` is plain. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |
| `--force[=BOOL]` | `ZOE_FORCE` | `false` | With `--to-data-fs`, convert a store that holds a moved registry of `zoe.plone` (ADR 0043, part B) or records of the classes of `zoe.plone`, and write a warning that names each registry and each class, on stderr and in the report. Without it, the command refuses such a store and writes nothing: a `Data.fs` holds no namespace, and a client without `zoedb` loads these records as broken objects. The message names each registry by its oid and its namespace, and each class with its count, its first five oids and its way back (see [Guards](../guide/convert.md#guards)). `--force=false` refuses also when the twin forces. It has no effect with `--from-data-fs`. |

## `zoe pack`

Pack a store as of a number of days ago, report what that pack would remove, or give back the retention window of the last pack.

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | necessary | The directory of the store. It must hold a store. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store. A store with blobs whose blob directory has no layout file, or is the one of another store, fails the command before it changes the store. A pack removes blob files there, and nowhere else. A dry run reads no blob file and does not check the directory. |
| `--days N` | `ZOE_DAYS` | necessary, except with `--revert` | Pack as of N days ago: the time of the clock minus N times 86,400 seconds, as ZODB's `DB.pack(days=N)` computes it. The pack keeps every revision after that time. Of the older revisions, it keeps the newest one of each object that a reader at that time can reach, and removes the others. |
| `--pack-gc[=BOOL]` | `ZOE_PACK_GC` | `true` | Collect garbage. A store that has records at or before the pack time and no root object fails the command, which then removes nothing. With `false`, the pack removes old revisions only, as the `pack-gc` of FileStorage does: of the revisions at or before the pack time, it keeps the newest one of each object, also when no reader can reach the object. An object whose newest revision there is a deletion goes. |
| `--keep[=BOOL]` | `ZOE_KEEP` | `true` | Keep the marked revisions (ADR 0066, section 7): the pack moves each marked revision that it would remove into the kept revisions, where `loadSerial`, `loadBlob` and `history` still read it, and removes each kept revision that no mark names. With `false`, the pack obeys no mark: it removes every mark, every kept revision and every revision that only a mark kept. |
| `--pack-retention DAYS` | `ZOE_PACK_RETENTION` | `0` | The days of the retention window of the pack (ADR 0066). Above 0, the pack moves each row that it removes into a window that closes DAYS days after the pack, and `--revert` gives the rows back until then. 0 removes them for good. A pack closes each window whose close time passed, whatever this option. |
| `--revert[=BOOL]` | `ZOE_REVERT` | `false` | Give back the retention window of the last pack, and pack nothing. The revert first checks every row of the window and changes nothing when a row is damaged, when an object of the window was written again, when a blob file of the window is missing, or when the last pack has no open window: the command then exits with 1. It keeps the commits after the pack. A revert that stops goes on at the next `zoe pack --revert`, with no check; until then, no server and no other command opens the store, except `zoe scrub` on an encrypted store. It does not go with `--days` or `--dry-run`. |
| `--dry-run[=BOOL]` | `ZOE_DRY_RUN` | `false` | Report what the pack would remove, by class, and change nothing. A dry run opens the store read-only. `--dry-run=false` packs, also when the twin asks for a dry run. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). A pack reads the pickles, so it needs the key. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |

The pack runs with no other process on the store, so it runs the full pack: it removes 1,000 rows in each write and does not pause. It has no option of the steps of `zoe serve`.

The pack applies the rules of the text deltas too (ADR 0060, section 4): it keeps every delta after the pack time and the newest text of each document at or before it, and removes the texts that a newer text, an unindex or a clear of the index replaced. The report gives the text deltas and the clear deltas that it removes, on the line `deltas`.

The report gives the marked revisions that the pack moves into the kept revisions, with their bytes, on the line `kept`, and the marks that it removes, on the line `marks`: only `--keep=false` removes marks. A dry run counts them too.

With `--pack-retention`, the report gives the line `window` with the pack tid of the window that takes the rows. A pack at the tid of an open window, such as a pack after a stopped pack, moves its rows into that window whatever `--pack-retention` says. The report of `--revert` gives the pack tid of the window, then the rows that came back: `records`, `txns` (the transaction rows), `deltas` (the text deltas), `kept` (the kept revisions) and `marks`. Its last line says that a chain of dumps that started after the pack needs a new directory for its next `zoe backup`. With two windows, a revert gives back the newer one, and a second revert the older one.

## `zoe serve`

Serve stores with the ZEO 6 msgpack protocol until SIGTERM or SIGINT, each store under its own storage name. A stock `ZEO.ClientStorage` connects. The server announces and takes only the protocol `M5`.

- The store of `--path` has the storage name `1`, the default of ZEO. `--storage NAME=PATH` adds a store, and so does each `[storages.NAME]` table of the [configuration file](config-file.md). The order is: `--path`, then `--storage`, then the tables of the file in the order of their names. One store at least is necessary. A storage name that comes twice is a usage error.
- `--blob-dir`, `--quota`, the options of the key sources, and the `--embed-*`, `--vector-*` and `--qdrant-*` options are for the store of `--path` only. Without `--path`, each is a usage error.
- The server creates a store that does not exist, except a read-only store.
- stdout carries only four lines: `admin <address>` when the server has an admin port, then `mcp <address>` when it has an MCP listener, then `replication <address>` when it has a replication port, then `listening <address>` once the server accepts connections. A server with `--peer` that follows at its start writes `admin <address>`, then `standby <peer>` in the place of the other lines, and nothing more when it leads later. One that waits writes the four lines, and its ZEO port refuses the clients until it leads. So a port of 0 gives a free port. The logs go to stderr (see [Admin port, metrics and logs](metrics.md)).
- SIGTERM or SIGINT stops the server, and the command exits with 0. `--shutdown-timeout` bounds the wait for the calls and the connections, not the close of the stores after it. The command handles both signals before it creates anything on disk. A signal during the start stops the server when the start ends.
- At its start, the command raises its soft limit of open files to the hard limit, and on macOS to 10,240 at most. When the raise fails, the server logs a WARN line and starts with the limit that it has (see [The limit of open files](../guide/deploy-host.md#the-limit-of-open-files)).

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | none | The directory of the store of the storage name `1`. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store of `--path`. It needs `--path`. The key `blob-dir` of a `[storages.NAME]` table sets the blob directory of that store. The store does not record its blob directory, so give the same one at each start. |
| `--quota BYTES` | `ZOE_QUOTA` | none: no quota | The quota of the store of `--path`, 1 or more, with the units of `--cache-size`. It needs `--path`. The key `quota` of a `[storages.NAME]` table sets the quota of that store. A vote that stores a record or a blob while the store holds its quota or more fails with `StorageError`, whose text names the storage and `quota`, and the connection stays open. A read, a pack, an undo and a put of a derivation never check it. The quota counts the keys and the values of the rows of the store, the commits of the write-ahead log as the rows that they become, and the blob files. The disk use is higher by the overhead of redb. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of the store of `--path` (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). It needs `--path`. The keys `encryption-key-file` and `encryption-key-command` of a `[storages.NAME]` table name the source of that store. A store that names no source, the stores of `--storage` included, takes its key from the variables. The server reads each key once, at its start. A new store with a key is encrypted. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store of `--path`. It needs `--path`, and does not go with `--encryption-key-file`. |
| `--embed-provider PROVIDER` | `ZOE_EMBED_PROVIDER` | `endpoint` | The embedding provider of the store of `--path` (ADR 0072): `endpoint`, `onnx` in a build with the feature `onnx` only, or `stub`, whose vectors come from the words of a text and carry no meaning. The stub refuses only a text with no word: when the words of a text cancel out, the word with the smallest hash gives the vector. A store without an `embed-*` option or key has no provider, and nothing is embedded. The `embed-*` options need `--path`. The `embed-*` keys of a `[storages.NAME]` table give the provider of that store, and a table inherits none. A value out of its range, or keys that do not agree, are a usage error that names the key. The start logs one line for each provider: the provider, the model id, and for an endpoint its host and port and `loopback` or `remote (embed-remote)`, with no path, query or token; at WARN for the stub. A key file that does not read fails the start. The start sends no request. |
| `--embed-model MODEL` | `ZOE_EMBED_MODEL` | none | The model id that the provider answers for, 1 to 200 bytes. Necessary with `endpoint` and `onnx`. The stub refuses it: its model id is `stub-DIMENSION`. |
| `--embed-endpoint URL` | `ZOE_EMBED_ENDPOINT` | none: no built-in address | The URL of the embeddings route of the endpoint, `http` or `https`, such as `http://127.0.0.1:8080/v1/embeddings`. It takes `{"model", "input", "encoding_format": "float"}` and gives `{"data": [{"index", "embedding"}]}`. A host that is not a loopback address (`localhost`, `127.0.0.0/8`, `::1`) is remote: it needs `https` and `--embed-remote`, else the command exits with 2, names `embed-remote` and the host, and creates no store. A URL with a user or a password is refused. The provider follows no redirect and uses no proxy. |
| `--embed-request-model MODEL` | `ZOE_EMBED_REQUEST_MODEL` | `--embed-model` | The value of `model` in each request to the endpoint. |
| `--embed-token-file FILE` | `ZOE_EMBED_TOKEN_FILE` | none: no `authorization` header | A file of one line: the bearer token of the endpoint. A leading `~` is the home directory. The server reads it once, at its start. The token goes to no log line, error or metric. |
| `--embed-remote[=BOOL]` | `ZOE_EMBED_REMOTE` | `false` | Let the provider send texts to an `https` endpoint whose host is not a loopback address. |
| `--embed-tls-ca FILE` | `ZOE_EMBED_TLS_CA` | the certificates of the system | A PEM file of the certificates that sign the certificate of an `https` endpoint. A leading `~` is the home directory. An `https` endpoint with no certificate fails the start, and the message names `embed-tls-ca`. |
| `--embed-batch TEXTS` | `ZOE_EMBED_BATCH` | `32` for `endpoint`, `1` for `onnx` | The most texts of one request to the endpoint, or of one run of the graph of the `onnx` provider, 1 or more. |
| `--embed-request-bytes BYTES` | `ZOE_EMBED_REQUEST_BYTES` | `1MB` | The most bytes of the body of one request, 1 or more, with the units of `--cache-size`. A text that passes it alone is refused. |
| `--embed-concurrency REQUESTS` | `ZOE_EMBED_CONCURRENCY` | `4` | The most requests to the endpoint at once, 1 or more. |
| `--embed-timeout SECONDS` | `ZOE_EMBED_TIMEOUT` | `30s` | The longest time of one request, in whole seconds with the syntax of `--lock-timeout`, more than 0. |
| `--embed-retries RETRIES` | `ZOE_EMBED_RETRIES` | `3` | The retries of a request of passages, 0 or more, after a refused or reset connection, a time-out, or an answer 429, 500, 502, 503 or 504. The wait starts at 0.5 seconds and doubles, or is the `retry-after` of the answer when that is longer. A query gets no retry. |
| `--embed-model-dir DIR` | `ZOE_EMBED_MODEL_DIR` | none | The model directory of the `onnx` provider: `model.onnx` and `tokenizer.json`, and optionally `config.json` and `1_Pooling/config.json`, as sentence-transformers writes them. Necessary with `onnx`. A leading `~` is the home directory. The start checks that the two files read and that `--embed-max-tokens` is at most the positions that `config.json` gives; it loads nothing. A file that does not read fails the start, and the message names `embed-model-dir`. The provider reads only this directory and fetches nothing. The first call loads the model and logs the sha256 of `model.onnx` and of `tokenizer.json`. |
| `--embed-threads THREADS` | `ZOE_EMBED_THREADS` | `4`, at most the cores of the machine | The most threads of one call of the `onnx` provider, 1 or more. The threads exist only during a call. |
| `--embed-pooling POOLING` | `ZOE_EMBED_POOLING` | from `1_Pooling/config.json`, else `mean` | The pooling of the `onnx` provider: `cls`, the vector of the first token, or `mean`, the mean of the vectors of the tokens. |
| `--embed-query-prefix TEXT` | `ZOE_EMBED_QUERY_PREFIX` | empty | The text before each query, such as `query: `. |
| `--embed-passage-prefix TEXT` | `ZOE_EMBED_PASSAGE_PREFIX` | empty | The text before each passage. |
| `--embed-max-tokens TOKENS` | `ZOE_EMBED_MAX_TOKENS` | `512` | The most tokens of one text for the `onnx` provider, 1 or more and at most the positions of the model. The tokenizer cuts the rest. |
| `--embed-dimension COMPONENTS` | `ZOE_EMBED_DIMENSION` | none | The dimension of the vectors, 1 to 65535. Necessary with `stub`. With an endpoint or `onnx`, a vector of another dimension is an error. |
| `--vector-backend BACKEND` | `ZOE_VECTOR_BACKEND` | `builtin` | The backend of the vector indexes of the store of `--path` (ADR 0073): `builtin` or `qdrant`, a Qdrant collection for each catalog, text index and model, which needs `--qdrant-url` and `--qdrant-prefix`. The points of a collection hold the `portal_type` and the tokens of `allowedRolesAndUsers` of their row. After a start, the server writes these labels again for every row of a collection that it opens, then after each commit for the rows whose tokens changed, once the mirror of the catalog holds that commit. A row with no label costs time in a search, never a hit. A `[storages.NAME]` table gives its own `vector-*` keys and inherits none. |
| `--vector-memory BYTES` | `ZOE_VECTOR_MEMORY` | `2GB` | The most memory of the vector indexes of the store of `--path`, 1 or more, with the units of `--cache-size`. An index that does not fit does not load, and its searches fail with `unavailable`. |
| `--vector-graph-rows ROWS` | `ZOE_VECTOR_GRAPH_ROWS` | `20000` | The rows below which a vector index of the store of `--path` has no graph, so that each search is exact. `0` gives each index a graph. |
| `--qdrant-url URL` | `ZOE_QDRANT_URL` | none | The gRPC address of the Qdrant of the store of `--path`, `http://` or `https://`, such as `http://127.0.0.1:6334`, with `--vector-backend qdrant` only. No default. The start logs it, and the server sends nothing to Qdrant before the index holder opens its indexes. |
| `--qdrant-api-key-file FILE` | `ZOE_QDRANT_API_KEY_FILE` | none: no key | A file of one line: the API key of the Qdrant of the store of `--path`. A leading `~` is the home directory. The key goes to Qdrant only, never to a log line, error or metric. A file that does not read fails the start with 1. |
| `--qdrant-prefix PREFIX` | `ZOE_QDRANT_PREFIX` | none | The prefix of the names of the collections of the store of `--path` in Qdrant: 1 to 64 ASCII letters, digits, `_` or `-`. No default: the oids of the catalogs repeat from store to store, so each store that shares one Qdrant needs a prefix of its own. A collection is `<prefix>-<oid>-<hash>`. A `[storages.NAME]` table gives its own `qdrant-*` keys and inherits none. `--vector-backend qdrant` without `--qdrant-url` or `--qdrant-prefix`, and a `qdrant-*` key without it, exit with 2. |
| `--outbox-max-age SECONDS` | `ZOE_OUTBOX_MAX_AGE` | `7d` | The longest time that a consumer of the outbox of each store can fall behind, in whole seconds with the syntax of `--lock-timeout`. A sweep step drops a live consumer whose oldest message after its position is older, and logs a WARN line; its reads then fail until it subscribes again (ADR 0064). 0 does not turn the bound off: the next sweep step drops each live consumer with an unread message. To keep a slow consumer, set a long time. The key `outbox-max-age` of a `[storages.NAME]` table sets it for one store. |
| `--storage NAME=PATH` | `ZOE_STORAGE` | none | A store under the storage name `NAME`, which a client gives to `register`. Repeat the option for more stores. The twin gives one store. |
| `--config FILE` | `ZOE_CONFIG` | none | The [configuration file](config-file.md), a TOML file of options and stores. A file that does not read or parse, or an unknown key, is a usage error. |
| `--listen ADDRESS` | `ZOE_LISTEN` | `127.0.0.1:8100` | The address of the ZEO port: `HOST:PORT` with an IP address, or the path of a unix domain socket. A value with a `/` is a path, such as `./zeo.sock`. A port of 0 takes a free port. The server binds a relative path as it is, so the path must be shorter than 108 bytes. At its start, the server removes a socket file on which no process accepts connections. The start fails with 1 when a process accepts there, or when the path is not a socket. At its stop, the server removes the file when it is still the socket that it bound. TLS needs `HOST:PORT`: `--tls-cert` with a path is a usage error. The TCP socket takes `SO_REUSEADDR`, so a server that starts again binds the same port at once. |
| `--admin-listen HOST:PORT` | `ZOE_ADMIN_LISTEN` | none: no admin port | The address of the admin port, an HTTP port with `/healthz`, `/readyz`, `/metrics`, `/feed` and the admin calls of `/admin/` (see [Admin port, metrics and logs](metrics.md)). It has no authentication. A port of 0 takes a free port. |
| `--mcp-listen HOST:PORT` | `ZOE_MCP_LISTEN` | none: no MCP listener | The address of the MCP listener: the read-only ops tools, the prompts and the tail resource of `zoe mcp` for each storage, over MCP with streamable HTTP at the path `/mcp` (see [MCP tools](mcp.md#inside-zoe-serve)). A port of 0 takes a free port. The listener speaks TLS with `--tls-cert`, and checks the client certificates as the ZEO port does. An address that is not loopback needs `--tls-cert` and `--tls-client-ca`: without them, the command exits with 2 and creates no store. |
| `--mcp-principal TOKENS` | `ZOE_MCP_PRINCIPAL` | none: the ops role | The principal of each session of the MCP listener: the tokens of `allowedRolesAndUsers` of one user of the sites, separated by commas, such as `Anonymous` or `user:ID,Member,Authenticated` (see [The principal](mcp.md#the-principal)). Each token is 1 to 256 bytes of UTF-8 with no control character. Each session then gets only the content tools and the tools of the [answer cache](mcp.md#the-answer-cache). It needs `--mcp-listen`. |
| `--mcp-principal-inactive[=BOOL]` | `ZOE_MCP_PRINCIPAL_INACTIVE` | `false` | The principal of the listener sees inactive content. It needs `--mcp-principal`. |
| `--mcp-principal-history[=BOOL]` | `ZOE_MCP_PRINCIPAL_HISTORY` | `false` | The principal of the listener reads a tid before the last published tid, with the argument `as_of` of the content tools. It needs `--mcp-principal`. |
| `--mcp-answers-memory BYTES` | `ZOE_MCP_ANSWERS_MEMORY` | `64MB` | The most bytes of each [answer cache](mcp.md#the-answer-cache) of the MCP listener, with the suffixes of `--cache-size`. With `--mcp-principal`, each storage has one cache in memory, and the sessions get the tools `answer_lookup` and `answer_store`. Past the bound, the entries used least recently go. A restart empties the caches. `0` turns the caches and their tools off. |
| `--replication-listen HOST:PORT` | `ZOE_REPLICATION_LISTEN` | none: no replication port | The address of the replication port (see [The replication port](protocol.md#the-replication-port)): it gives a whole copy of each storage, then each new commit. `zoe backup --server` reads it. A port of 0 takes a free port. The port speaks TLS with `--tls-cert`, and checks the client certificates as the ZEO port does. Without `--tls-client-ca`, each host that reaches the port can read the stores. The port refuses the stream of an encrypted store without `--tls-cert`. |
| `--read-listen HOST:PORT` | `ZOE_READ_LISTEN` | none: no read port | The address of the read port: a port of the ZEO protocol for clients that only read (see [Reads from both servers](../guide/server.md#reads-from-both-servers)). A write there fails with `ReadOnlyError`. A server that leads has it, with or without `--peer`, and a standby too, which shows the commits that its leader published. A port of 0 takes a free port. The port speaks TLS with `--tls-cert`, and checks the client certificates as the ZEO port does. |
| `--peer HOST:PORT` | `ZOE_PEER` | none: no peer | The replication port of the other server of a pair (ADR 0075): the address of its `--replication-listen`. `HOST` is an IP address or a name, which the server resolves at each try. Both servers have this option. The server asks its peer before it opens its stores, then leads, follows or waits (see [Who leads after a start](../guide/server.md#who-leads-after-a-start)). A server whose stores are empty, or are the stores of a standby, follows. While the server does not lead, its ZEO port and its MCP listener refuse each connection, and only `--read-listen` takes clients of a standby. `zoe admin promote` makes it lead. It needs `--replication-listen`. With `--shared-blob-dir` or a read-only storage, the command exits with 2, and a fork fails the start with 1. So does the store of a standby beside a store that never had a peer: a server has one role. Without `--peer`, the store of a standby does not open for writes. |
| `--peer-tls-ca FILE` | `ZOE_PEER_TLS_CA` | the CA certificates of the system | The CA certificates that the certificate of the peer must chain to, as PEM: a file or a directory. With it or with `--tls-cert`, the connection to the peer speaks TLS, checks the name of the peer and sends the certificate of `--tls-cert`. It needs `--peer`. |
| `--replication-timeout SECONDS` | `ZOE_REPLICATION_TIMEOUT` | `5` | The longest time that a leader waits for its standby, 1 or more. Past it, the server writes the row `solo` into each store and acknowledges the commits alone (see [A leader and its standby](../guide/server.md#a-leader-and-its-standby)). With `--election`, it does so only once the Lease names no standby, and it closes its clients when it does not reach the Lease either (see [Who leads](../guide/deploy-kubernetes.md#who-leads)). The server also takes its first client after this time at the latest. It has an effect with `--peer` only. |
| `--feed-connections STREAMS` | `ZOE_FEED_CONNECTIONS` | `32` | The most streams of `GET /feed` that the admin port serves at once, for all the storages together, 1 or more. A request past it gets 503 `busy`. A stream does not take one of the 64 connections of the probes. |
| `--election REFEREE` | `ZOE_ELECTION` | none: a person decides, with `zoe admin promote` | What decides which server of a pair leads. `kubernetes`: one Lease in the namespace of the pod, with the name of its StatefulSet (see [Who leads](../guide/deploy-kubernetes.md#who-leads)). The standby takes the place of a leader that is gone, when the Lease says that it is in sync. The pod gives its name in `POD_NAME`, and its service account can `get`, `create` and `update` the Lease. The first label of the host of `--peer` is the name of the other pod, as in `zoe-1.zoe:8103`. `zoe admin promote` is refused then. A server that is in no such pod does not start. It needs `--peer`. |
| `--invalidation-queue-size TRANSACTIONS` | `ZOE_INVALIDATION_QUEUE_SIZE` | `100000` | The most transactions that `getInvalidations` covers, 0 or more. A client that reconnects further behind gets nil and verifies its cache. |
| `--invalidation-age SECONDS` | `ZOE_INVALIDATION_AGE` | `0`, off | Past `--invalidation-queue-size`, `getInvalidations` also covers every transaction after the tid of a client when the time of that tid is less than this before the clock of the server, as the key `invalidation-age` of ZEO's `<zeo>` section. |
| `--client-queue-size MESSAGES` | `ZOE_CLIENT_QUEUE_SIZE` | `1000`, at least 1 | The most messages that wait in the hub queue of one connection. Past it, the server closes the connection, and the client reconnects and verifies its cache. |
| `--cache-size BYTES` | `ZOE_CACHE_SIZE` | the default of the store, 1 GiB | The most bytes that the page cache of each store holds, such as `512MB` or `1GB`. |
| `--max-record-size BYTES` | `ZOE_MAX_RECORD_SIZE` | none: no limit | The longest pickle that a store of each storage takes, 1 or more, with the units of `--cache-size`. A longer pickle fails the vote with `StorageError`, whose text names `max-record-size`, and the connection stays open. A restore transaction checks no size limit. |
| `--max-transaction-size BYTES` | `ZOE_MAX_TRANSACTION_SIZE` | none: no limit | The largest sum of the pickles of one transaction, 1 or more, with the units of `--cache-size`. Blob bytes do not count. A larger sum fails the vote with `StorageError`, whose text names `max-transaction-size`. |
| `--max-blob-size BYTES` | `ZOE_MAX_BLOB_SIZE` | none: no limit | The longest blob that a store takes, 1 or more, with the units of `--cache-size`. A longer blob fails the vote with `StorageError`, whose text names `max-blob-size`. |
| `--staging-memory BYTES` | `ZOE_STAGING_MEMORY` | the default of the store, 16 MiB | The most bytes of staged pickles that one transaction keeps in memory, 0 or more, with the units of `--cache-size`. The other pickles go to a spill file in `staging/` of the store. The memory of an open transaction can reach about three times this value. |
| `--catalog-memory BYTES` | `ZOE_CATALOG_MEMORY` | 2 GiB | The bound of the memory of the catalog mirrors of each store with a registered catalog, with the units of `--cache-size`, more than 0 (ADR 0059). A build, a rebase or a growth that would pass it drops the mirror that answered a query least recently, and its queries take the Python path (`dropped`). |
| `--catalog-window-tids TIDS` | `ZOE_CATALOG_WINDOW_TIDS` | `10000`, at least 1 | The change set of a commit leaves the mirror window when this many newer change sets exist. A query at an older tid takes the Python path (`outside_window`). |
| `--catalog-window-seconds SECONDS` | `ZOE_CATALOG_WINDOW_SECONDS` | `600`, 10 minutes | The age past which a change set leaves the mirror window. |
| `--catalog-rebase-rows ROWS` | `ZOE_CATALOG_REBASE_ROWS` | `20000`, at least 1 | The rows of the overrides of the last tid past which a catalog mirror rebases in the background. |
| `--catalog-wait SECONDS` | `ZOE_CATALOG_WAIT` | `1` | The longest wait of a `catalog_query` for the mirror to apply the commits of its snapshot. The wait holds a thread of the read pool. Past it, the reply is `lag`. |
| `--lock-timeout SECONDS` | `ZOE_LOCK_TIMEOUT` | the default of the store, 10 seconds | The longest time that a vote waits for the lock of an object. A longer wait fails the vote with `ConflictError`. |
| `--lock-warn SECONDS` | `ZOE_LOCK_WARN` | none: no line | Log each lock held longer than this, when the lock is released, and count it in `zoe_long_locks_total`. 0 logs no lock. |
| `--transaction-warn SECONDS` | `ZOE_TRANSACTION_WARN` | none: no line | Log each transaction open longer than this, when it ends, and count it in `zoe_slow_transactions_total`. 0 logs no transaction. |
| `--log-format FORMAT` | `ZOE_LOG_FORMAT` | `text` | The format of the log lines on stderr: `text`, or `json` for one JSON object on each line. |
| `--max-frame-size BYTES` | `ZOE_MAX_FRAME_SIZE` | `268435456`, 256 MiB | The longest frame that a client can send: a whole number of bytes, 1 or more, with no suffix. A longer frame closes its connection. A client that did not register can send 16 KiB at most. A `storea` or `restorea` frame holds a whole record, so a copy through the server needs a limit above the largest record of its source. |
| `--shutdown-timeout SECONDS` | `ZOE_SHUTDOWN_TIMEOUT` | `30` | The longest time that a stop on SIGTERM or SIGINT waits for the calls and the connections. The server commits each `tpc_finish` that it received, aborts the other transactions and closes the connections. Then it closes the stores, and this time does not bound their close. A call that still runs at the end keeps the store of its session open, and that store does not close cleanly. |
| `--idle-timeout SECONDS` | `ZOE_IDLE_TIMEOUT` | `300` | The longest time that a connection sends no frame while no call of it runs. A heartbeat is a frame, and a stock client sends one every 60 seconds. The server closes an idle connection: its transaction aborts and its locks go. It also closes a connection that takes no byte of a reply or of a blob for that time. A slow client that takes some bytes keeps its connection. 0 closes no idle connection. A client whose host dies loses its connection within 5 seconds, also with 0 (see [Protocol compatibility](protocol.md#a-host-that-dies)). A connection that does not register closes after 10 seconds, also with 0 (see [Protocol compatibility](protocol.md#the-wire)). |
| `--transaction-timeout SECONDS` | `ZOE_TRANSACTION_TIMEOUT` | `0`, off | The longest time that a transaction stays open after its vote, as the key `transaction-timeout` of ZEO. The time starts at the end of a vote that passed, or that listed conflicts for the client to resolve. It runs on through the second vote, because the transaction keeps its locks. Past it, the server logs one ERROR line (see [Logs](metrics.md#logs)) and closes the connection: the transaction aborts, its locks go, the calls that wait do not run, and the client gets no reply. A call of the transaction that runs, such as a `tpc_finish`, runs whole. Heartbeats and other calls do not start the time again. A connection without a voted transaction stays open. |
| `--scrub-interval SECONDS` | `ZOE_SCRUB_INTERVAL` | `0`, off | The time between two walks of the scrub of each store (see [`zoe scrub`](#zoe-scrub)). The walks run on one thread of their own, never on the read pool: one store after the other, the read-only stores too. A walk writes nothing. The first walk starts one interval after the start, and each next one one interval after the end of the one before. Each walk logs each fault once at ERROR, and the metrics `zoe_scrub_*` count the frames and the faults (see [Admin port, metrics and logs](metrics.md)). A stop ends a walk after its current chunk, and waits for it within `--shutdown-timeout` before the stores close. `zoe.Storage` starts no walk. |
| `--scrub-rate BYTES` | `ZOE_SCRUB_RATE` | `16MB` | The most bytes that a walk of the scrub reads in a second, 1 or more, with the units of `--cache-size`. After each chunk, the walk waits until the rate lets it read on. |
| `--blocking-threads THREADS` | `ZOE_BLOCKING_THREADS` | the number of cores | The threads that run the calls that read, such as `loadBefore`, for all the connections together, 1 or more. A transaction, a download and a pack each run on a thread outside this pool. At most 384 transactions are open at once: past that, a vote fails with `StorageError`. At most 64 downloads run at once: past that, a download waits. |
| `--compression CODEC` | `ZOE_COMPRESSION` | `zstd:1` | The compression of the records that the stores write: `none`, `zstd` (level 3) or `zstd:LEVEL`. A record that zstd does not make smaller stays raw. A store reads every compression, whatever this option, so an older store keeps its raw records and gets compressed ones beside them. |
| `--read-only[=BOOL]` | `ZOE_READ_ONLY` | `false` | Serve every store for reads only. The store must exist. The server holds the lock of each store, so no writer opens it. A client that registers to write gets `ReadOnlyError`. The key `read-only` of a `[storages.NAME]` table makes one store read-only. |
| `--pack-gc[=BOOL]` | `ZOE_PACK_GC` | `true` | Pack each store with garbage collection. With `false`, a pack removes old revisions only. The key `pack-gc = false` of a `[storages.NAME]` table sets it for one store: a store packs with garbage collection only when the option and its key are both true. The store records nothing, so give it at each start. |
| `--pack-retention DAYS` | `ZOE_PACK_RETENTION` | `0` | The days of the retention window of each pack of each store. Above 0, a pack moves the rows that it removes into a window, which `zoe pack --revert` gives back, with the server stopped, until the window closes. The key `pack-retention` of a `[storages.NAME]` table sets it for one store. The server closes the windows that are due once a minute, whatever this option. |
| `--pack-step ROWS` | `ZOE_PACK_STEP` | `100` | The most rows of one step of a pack, 1 or more (ADR 0066, section 8). A pack of a client runs in steps: each removes at most ROWS records, text deltas, vectors, kept revisions or empty transaction rows in one write, and a commit waits for at most one step. A step can hold more in two cases: a text delta goes with all its vectors, and the last step of the text deltas holds every clear delta. The close of a retention window takes the same steps. The key `pack-step` of a `[storages.NAME]` table sets it for one store. |
| `--pack-pause MILLISECONDS` | `ZOE_PACK_PAUSE` | `2` | The pause after each step of a pack and of the close of a retention window, 0 to 1,000. A stop of the server ends a pause at once. The pack holds no lock during the pause, so the commits that wait run. The key `pack-pause` of a `[storages.NAME]` table sets it for one store. |
| `--structural-merges MODE` | `ZOE_STRUCTURAL_MERGES` | `on` | The mode of the structural merges (tier 1) of each class that `--structural-merge-class` does not name (ADR 0042). A shadow mode needs `--resolution-log`. |
| `--structural-merge-class CLASS=MODE` | `ZOE_STRUCTURAL_MERGE_CLASSES` | none | The mode of one class of tier 1, such as `BTrees.IOBTree.IOBucket=shadow`. Repeat the option for more classes. The twin takes pairs separated by commas. The configuration file takes a table `[structural-merge-classes]`. |
| `--posting-dicts MODE` | `ZOE_POSTING_DICTS` | `off` | The mode of the posting-dict rule and the first-key rule of ADR 0042. A shadow mode needs `--resolution-log`. |
| `--resolution-log FILE` | `ZOE_RESOLUTION_LOG` | none: no line | A file of JSON lines, one for each result of tier 1 and tier 2 (see [`resolution-log`](zope-conf.md#zoe)). The lines hold users, descriptions and keys of merged buckets, so the server creates the file with the mode 0600. A file that exists keeps its mode. The server opens it in append mode at its start, and never syncs it. |
| `--conflict-log FILE` | `ZOE_CONFLICT_LOG` | none: no record | The conflict log: a file of JSON lines, one record for each conflict of a vote of every storage, with the staged pickles, the serials, the results of the tiers and the read set of the transaction (ADR 0068). [`zoe replay`](#zoe-replay) raises a recorded conflict again on a fork. A record holds pickles, so the file has the rights of the store: the server creates it with the mode 0600, opens it in append mode at its start, and never syncs it. An encrypted store refuses it with a usage error. |
| `--conflict-log-size BYTES` | `ZOE_CONFLICT_LOG_SIZE` | `1GB` | The bound of the length of the conflict log, with the units of `--cache-size`, 1 or more. The server writes no record that would pass it, and logs one WARN line for the first such record since the last one that it wrote (see [The conflict log](#the-conflict-log)). |
| `--shared-blob-dir[=BOOL]` | `ZOE_SHARED_BLOB_DIR` | `false` | Accept `storeBlobShared`: the server and its clients share the blob directory of each store, as with the option `shared-blob-dir` of a ZEO client. Run the clients as the user of the server. Without it, `storeBlobShared` fails the vote. |
| `--tls-cert FILE` | `ZOE_TLS_CERT` | none: no TLS | The certificate chain of the server, as PEM, leaf first. It needs `--tls-key`. With both, the ZEO port and the MCP listener speak TLS. The admin port stays plain HTTP. The server reads the PEM files of these four options at its start only. A file that does not read fails the start with 1, and the server creates no store. |
| `--tls-key FILE` | `ZOE_TLS_KEY` | none | The private key of `--tls-cert`, as PEM. It needs `--tls-cert`. |
| `--tls-client-ca FILE` | `ZOE_TLS_CLIENT_CA` | none | The CA certificates of the clients, as PEM. The server then requires a client certificate that chains to one of them, as the key `authenticate` of ZEO's `<ssl>` section does. A certificate that is itself in the file passes too, also a CA certificate, within its validity period. It needs `--tls-cert`. |
| `--tls-read-only-client-ca FILE` | `ZOE_TLS_READ_ONLY_CLIENT_CA` | none | The CA certificates of the read-only clients, as PEM. The holder of a certificate that chains to one of them registers read-only only, and its `pack` fails with `ReadOnlyError`. A certificate that also chains to `--tls-client-ca` is read-write. A certificate that is itself in the file does not pass for that. With this option, a client certificate is necessary. It needs `--tls-cert`. |

## `zoe mcp`

Serve the read-only ops tools of a store to an agent, over MCP on stdin and stdout. stdout carries only MCP messages. The command ends with 0 when the client closes stdin. [MCP tools](mcp.md) lists the tools and the prompts. Against a server, the session also gives the [content tools](mcp.md#the-content-tools) of the catalog of the storage, and `--principal` gives it only those.

The command reads a store folder (`--path`) or a storage of a running server (`--server`), never both. The twins count: with `ZOE_PATH` set, `--server` is a usage error, so unset `ZOE_PATH` first.

- With `--path`, the command opens the store for reads only and holds its lock. A store that does not open ends it with 1.
- With `--server`, the command connects to a `zoe serve` or to a ZEO 6 server with msgpack, and registers read-only. It connects before the session: a connection that does not open, within 30 seconds, ends it with 1 and a message that names the address. The tool `verify` is a tool error there. When the connection closes later, the call that finds it closed is a tool error, and the next call connects again with the same options.
- With `--server` and `--admin`, the session also gives the [tail resource](mcp.md#the-tail-resource) `zoe://tail/NAME` of the storage, from `GET /feed` on the admin port of the `zoe serve`.
- With `--server`, the content tools read the catalog through a second connection that registers read-only and declares the extensions `catalog_query`, `text` and `kv`. A server that does not accept them, as a ZEO server, gives no content tool. Without `--principal`, the session lists them as Anonymous when the storage has a registered catalog at `initialize`.
- With `--principal`, the session gets only the content tools, as that principal: no ops tool, no prompt and no tail.

```text
zoe mcp --server 127.0.0.1:8100 --storage 1
```

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | necessary without `--server` | The directory of the store. The command opens it for reads only, and holds the lock of the store. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store. The tools `verify` and `space` read the blob files there. For a store with blobs whose blob directory has no layout file, or is the one of another store, `verify` is a tool error. It does not go with `--server`. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). It does not go with `--server`: the server holds the key. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file` or `--server`. |
| `--server ADDRESS` | `ZOE_SERVER` | necessary without `--path` | The address of the server: `HOST:PORT`, or the path of a unix domain socket. A value with a `/` is a path. |
| `--storage NAME` | `ZOE_STORAGE` | `1` | The storage name that the connection registers, as the key `storage` of `<zeoclient>`. It does not go with `--path`. |
| `--tls-cert FILE` | `ZOE_TLS_CERT` | none | The certificate chain of the client, PEM, as the key `certificate` of the `<ssl>` section of ZEO. With `--tls-cert` or `--tls-ca`, the connection speaks TLS and checks the name of the server. Without `--tls-cert`, the client sends no certificate. It does not go with `--path`. |
| `--tls-key FILE` | `ZOE_TLS_KEY` | in `--tls-cert` | The private key of `--tls-cert`, PEM, when the file of `--tls-cert` does not hold it. It needs `--tls-cert`. |
| `--tls-ca FILE` | `ZOE_TLS_CA` | the CA certificates of the system | The CA certificates that the certificate of the server must chain to, PEM: a file or a directory, as the key `authenticate` of the `<ssl>` section of ZEO. It does not go with `--path`. |
| `--admin HOST:PORT` | `ZOE_ADMIN` | none: no tail | The address of the admin port of the server, the `--admin-listen` of `zoe serve`. The session then gives the resource `zoe://tail/NAME` of the storage of `--storage`: the newest 100 messages of `GET /feed`, and a notification after each commit, at most one per second. The admin port stays plain HTTP. It needs `--server`. |
| `--principal TOKENS` | `ZOE_PRINCIPAL` | none: the ops role | The principal of the session: the tokens of `allowedRolesAndUsers` of one user of the sites, separated by commas, such as `Anonymous` or `user:ID,Member,Authenticated` (see [The principal](mcp.md#the-principal)). Each token is 1 to 256 bytes of UTF-8 with no control character; an empty list or an empty token is a usage error. The session then gets only the content tools. It needs `--server`, and with `--path` it is a usage error. |
| `--principal-inactive[=BOOL]` | `ZOE_PRINCIPAL_INACTIVE` | `false` | The principal sees inactive content: the rows whose effective range does not hold the time of the call. It needs `--principal`. |
| `--principal-history[=BOOL]` | `ZOE_PRINCIPAL_HISTORY` | `false` | The principal reads a tid before the last published tid, with the argument `as_of` of the content tools. The rights stay those of the last published tid. It needs `--principal`. |

`ZOE_STORAGE`, `ZOE_TLS_CERT` and `ZOE_TLS_KEY` are twins of `zoe serve` too, with another meaning there: give them to one command only.

## `zoe feed`

Print the committed transactions of a storage of `zoe serve` after a tid, one JSON line each, from the feed of its admin port, and follow the new ones until the command ends (ADR 0062). [Protocol](protocol.md#the-feed) gives the feed and its messages.

- The command sends `GET /feed` to the admin port, and prints each message on a line of stdout, byte for byte as the server sent it. It flushes stdout after each line, and prints no empty line.
- When the stream ends, or no byte comes for 60 seconds, the command connects again from the tid of the last line that it printed. It waits 1 second before it connects again, and doubles the wait after each connect that fails or gets 503, up to 30 seconds. A message resets the wait. So a restart of the server loses no line and prints no line twice.
- The first connect that fails, after the start or after a stream, writes one line to stderr with the reason: the failed connect with the address, or the status and the message of the reply, such as 503. The next tries write none. The stream that then starts writes one line too. So a wrong `--admin` does not look like a feed without commits.
- A reply 400, 403, 404 or 410 ends the command with 1, and its message names the error and its keys, such as the `first` tid of a 410. A 403 means that the port listens on a loopback address and `--admin` gives another name of it: give `localhost` or `127.0.0.1`. A reader that closes stdout ends the command with 0.
- To resume after the command ends, give the tid of the last line that the consumer handled to `--after`.
- With `--consumer NAME`, the feed starts after the position of the named consumer, which `zoe admin subscribe` creates, and the command acknowledges the tid of the last line that it printed: the first line at once, then at most once a second, and at the end of each stream. So it connects again after the last line that it printed, and a new run starts where the last one stopped. An acknowledgement that fails for another reason than 400, 403, 404 or 410, or gets no reply for 10 seconds, waits for the next one. An unknown consumer (404) and a dropped one (410) end the command with 1.

```text
zoe feed --admin 127.0.0.1:8101 --after 0x00 | jq -c '[.tid, .objects]'
```

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--admin HOST:PORT` | `ZOE_ADMIN` | necessary | The address of the admin port of the server, the `--admin-listen` of `zoe serve`. |
| `--storage-name NAME` | `ZOE_STORAGE_NAME` | `1` | The storage name, as a client gives it to `register`. `1` is the name of the store of `zoe serve --path`. |
| `--after TID` | `ZOE_AFTER` | necessary, unless `--consumer` is given | The tid after which the feed starts: the tid of the last message that the consumer handled, as `0x` and 1 to 16 hexadecimal digits. `0x00` gives every transaction that the store holds. |
| `--consumer NAME` | `ZOE_CONSUMER` | none | The named consumer of the feed whose position the feed starts after, in the place of `--after`. |

## `zoe admin`

Call the admin port of `zoe serve` (ADR 0062, section 12). `zoe admin drain` puts a storage, or every storage, into maintenance mode, and `zoe admin resume` ends the mode (F27). `zoe admin subscribe`, `acknowledge`, `unsubscribe` and `consumers` manage the named consumers of the feed (ADR 0064). `zoe admin clients` and `zoe admin locks` read the table of the clients of a storage (ADR 0062, amendment of the clients and the lock table). `zoe admin promote` makes a server with a peer lead (ADR 0075, section 6). The command sends the call of [Protocol](protocol.md#the-admin-calls) to the admin port, and prints the JSON object of the reply on stdout, byte for byte as the server sent it. A reply other than 200 ends the command with 1, and its message names the status and the error of the reply, such as `404 unknown_storage` or `409 conflict`, then its message. An admin port that does not answer ends the command with 1 too, and the message names the address and the failed connect.

- `zoe admin drain` returns when each storage is quiet: the server refuses new clients and new transactions, lets each transaction whose first vote started finish until the timeout, closes each connection of the storage as at a stop, and checks the store. The reply gives, for each storage, `connections_closed`, `transactions_finished`, `transactions_aborted` and `last_tid`. A drained storage keeps its store open, so no other process opens it. The process and its probes stay up; `/readyz` gives 503 with the line `NAME: drained`.
- `zoe admin resume` lets the storage serve again. It fails with 1 while a drain of the storage runs, or while the server gives its lead away (`conflict`).
- [Server](../guide/server.md#maintenance-mode) gives the steps of a drain.

- `zoe admin subscribe --consumer NAME` creates a named consumer of the feed of a storage, at the last published tid or after `--after`, and prints its position. A live consumer keeps its position, and a dropped one becomes live again at the position that a new one gets (ADR 0064, section 5).
- `zoe admin acknowledge --consumer NAME --tid TID` moves the position of the consumer to `TID`, never back, and prints it. `zoe admin unsubscribe --consumer NAME` removes the consumer.
- `zoe admin consumers` lists each consumer of the outbox of a storage, the named consumers of the feed and the consumers of each topic, with their positions, their states and how far behind they are.

- `zoe admin clients` lists the registered connections of a storage: for each, its number, its label or its address, whether it is read-only, the time of its `register`, and its open transaction with its state (`open`, `voting` or `voted`) and its age.
- `zoe admin locks` lists the locks of the voted transactions of a storage, in oid order: for each, the oid, the mode (`exclusive` or `shared`), the connection that holds it and its age. A transaction that did not vote holds no lock in the list.
- Both read and change nothing, and never delay a commit. [Protocol](protocol.md#the-admin-calls) gives the keys of each reply and the limits of the list of the locks.

- `zoe admin promote` makes the server of `--admin` lead, for all its storages. When its leader answers, the leader ends its transactions, gives the lead away and follows, without a loss. It fails while a pack of one of the two servers did not end. When the leader does not answer, the command fails with `409 no_answer`, and its message gives the time of the last contact and the last tid. With `--leader-is-stopped`, the server then leads, and acknowledges alone until a standby is in sync. The command returns when the server takes clients. The reply holds `term` and, for each storage, `last_tid`, the last tid before the term. [Change the leader](../guide/server.md#change-the-leader) gives the steps, and [Protocol](protocol.md#the-codes-of-a-promotion) the codes of a refusal.

```text
zoe admin drain --admin 127.0.0.1:8101 --storage-name 1 --timeout 60
zoe admin resume --admin 127.0.0.1:8101 --storage-name 1
zoe admin subscribe --admin 127.0.0.1:8101 --consumer mirror --after 0x00
zoe feed --admin 127.0.0.1:8101 --consumer mirror
zoe admin consumers --admin 127.0.0.1:8101
zoe admin clients --admin 127.0.0.1:8101 --storage-name 1
zoe admin locks --admin 127.0.0.1:8101 --storage-name 1
zoe admin promote --admin 127.0.0.1:8101
```

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--admin HOST:PORT` | `ZOE_ADMIN` | necessary | The address of the admin port of the server, the `--admin-listen` of `zoe serve`. |
| `--storage-name NAME` | `ZOE_STORAGE_NAME` | none: every storage; `1` for the calls of the consumers, `clients` and `locks` | The storage name, as a client gives it to `register`. Without it, a drain and a resume act on every storage of the server, and the calls of the consumers, `zoe admin clients` and `zoe admin locks` act on the storage `1`, the store of `zoe serve --path`. |
| `--leader-is-stopped` | none | the server leads only with the consent of its leader | `zoe admin promote` only: you looked at the leader, and it is stopped. A leader that answers refuses the promotion also with this option. It has no twin, so that no environment says it. |
| `--timeout SECONDS` | `ZOE_TIMEOUT` | the `--shutdown-timeout` of the server | `zoe admin drain` only: the time that the transactions whose first vote started have to finish. Then they abort. |
| `--consumer NAME` | `ZOE_CONSUMER` | necessary | `subscribe`, `acknowledge` and `unsubscribe` only: the name of the named consumer of the feed. |
| `--after TID` | `ZOE_AFTER` | the last published tid | `zoe admin subscribe` only: the position of a new or a dropped consumer, in ZODB form. `0x00` gives every transaction that the store holds. |
| `--tid TID` | `ZOE_TID` | necessary | `zoe admin acknowledge` only: the tid of the last transaction that the consumer handled. |

## `zoe verify`

Check the checksums, the blob files, the references and the classes of a store, or compare the dumps of a backup directory with it. The command changes nothing, and exits with 1 on a finding.

The check reads every row of `text_deltas` and `text_txn` too (ADR 0060). It checks the frame and the key of each delta, its previous serial, the transaction row at its tid, and that each delta has its key in `text_txn` and each key of `text_txn` its delta. A missing previous delta at or before the pack watermark passes. Each problem is a finding of `checksums`, with the tid of the delta, and its text names the catalog, the index and the rid, never the text.

The check reads every part of every derivation too (ADR 0064): a part that fails its checksum, a missing or an extra part, a length that the parts do not give, and a value whose record the store does not hold or holds as a deletion. Each problem is a finding of `checksums`, with the oid and the tid of the value, and its text names the kind and the name, never the bytes. The report gives the values that read whole and their bytes for each kind: a line `derivations of "KIND": N values, B bytes` in the text format, and the key `derivations`, `{kind: {values, bytes}}`, in JSON.

The check reads every message and every consumer row of the outbox too (ADR 0064): a message or a consumer row that fails its checksum, and a key that does not parse. Each problem is a finding of `checksums`, which names the topic and the index of a message or the name of a consumer, never a payload. The report gives the messages of each topic, the messages that a live consumer of their topic did not pass, and each consumer with its position and its state (the key `outbox` of the JSON report).

The check reads every mark and every kept revision too (ADR 0066, section 10), with the frames of the record and of the blob record inside each kept revision: a frame that fails its checksum, a key that does not parse, and a kept revision whose record `records` also holds. Each problem is a finding of `checksums`, which names the oid and the tid of the revision, never the owner of a mark. The report gives the marks and the kept revisions with their bytes (the key `marks` of the JSON report).

The check reads every row of every retention window too (ADR 0066, section 10), with each frame inside it. Each problem is a finding of `checksums`, which names the pack tid of the window, never a payload. The report gives each window: a line `window of TID` in the text format, and the key `windows`, `[{pack, header: {time, watermark, state, close}, damaged, rows, bytes}]`, in JSON. The times are in milliseconds since the Unix epoch, and `state` is `open`. A window whose close stopped has the header null, and is no finding. A header that does not read does not fail the open of the command: it is a finding, and its window has the header null and `damaged` true.

On a fork (ADR 0063), the check reads the overlay and the base as of the fork tid, through the fork: it checks the frames of both, and a reference of the overlay to an object of the base does not dangle. The open of the fork checks its link to the base first, so a base that is missing, packed after the fork tid or not the base fails the command with 1. The text report gives the line `fork of BASE at TID, branch N`, and the JSON report the key `fork`, `{base, tid, branch, base_blob_dir}`, or null for a store that is not a fork.

With `--backup`, the JSON report has these keys. The text report gives the same, without `vectors_left_out`:

- `dumps`, `last_tid`: the number of dumps, and the last tid of the last one. The check says nothing about a commit after that tid;
- `transactions`, `records`, `blobs`, `sequences`, `deltas`, `vectors`: what the restore into the copy wrote, from every dump;
- `durable_rows`, `marks`, `kept`: what it wrote from the last dump. The check counts the marks and the kept revisions, and does not compare them with the store;
- `vectors_left_out`: the vectors that a copy with a key left out, because an encrypted store holds none. The check then compares no vector;
- `differences`: the findings, one text each. After 100 texts, a last one counts the others. A text names a row of a durable KV namespace by the namespace and the xxh3-64 hash of its key, a text delta by the catalog, the index, the rid and the tid, and a vector by its delta and its model. It never holds a key or a value of a namespace, a text or a component;
- `missing`: the current records of the store that the dumps lack, because a revert of a pack gave them back.

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | necessary | The directory of the store. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store. A store with blobs whose blob directory has no layout file, or is the one of another store, fails the command before the check. |
| `--format FORMAT` | `ZOE_FORMAT` | `text` | The format of the report: `text`, lines for a person, or `json`, one JSON document for a program, with oids and tids as integers. The table below gives its keys. |
| `--classes FILE` | `ZOE_CLASSES` | none | A file of the classes that the application provides, one `module.name` on each line. A class of the store that the file does not name is a finding. It does not go with `--backup`. |
| `--backup DIR` | `ZOE_BACKUP` | none | Compare the dumps of this backup directory with the store, in place of the check of the store. The command restores the dumps into a copy, opens the store read-only, compares the copy with the store up to the last tid of the dumps, and removes the copy. A difference is a finding. The comparison covers the text deltas and the live text of each document at the last tid of the dumps; a delta that a pack removed at or before the pack watermark is no difference, and a difference of a delta names the catalog, the index, the rid and the tid, never the text. A store that lost the time of the last pack of the dumps is a finding; a later pack at or before the last tid of the dumps, or a revert of a pack, is not. The current records of the store that the dumps lack, because a revert of a pack gave them back, are no finding: the report counts them on a line of its own, and in the key `missing` of `--format json`, and says that the chain is incomplete. |
| `--scratch SCRATCH` | `ZOE_SCRATCH` | the temporary directory, `TMPDIR` | The directory of the copy of `--backup`, on a filesystem with room for the whole store. It needs `--backup`. The command removes the copy at the end, also when the check fails. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). The check decodes the pickles, so it needs the key. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |

The JSON report without `--backup` has these keys, and the keys that the paragraphs above name.

| Key | Value |
| --- | --- |
| `checksums` | The rows that do not read: `[{oid, tid, error}]`. `oid` and `tid` are null when the row has none. |
| `blobs` | The blob files that are missing or damaged: `[{oid, tid, error}]`. |
| `references` | The references to an object without a current record: `[{oid, tid, missing}]`. `oid` and `tid` name the record that holds the reference, and `missing` is the oid of its target. |
| `pickles` | The current records whose references do not read: `[{oid, tid, error}]`. |
| `classes` | The number of current records of each class: `{class: count}`. |
| `unknown_classes` | The classes that the file of `--classes` does not name. |
| `object_count` | The object count that the store keeps, or null when it keeps none. |
| `count` | `{stored, counted}` when the object count differs from the number of oids that have a record, else null. |
| `log` | `{tid, error}` for a damaged write-ahead log, else null. The check then reads the tables alone. |
| `namespaces` | `{ephemeral_keys, durable_keys, expired_keys}`. `expired_keys` counts the ephemeral keys that expired and that the store did not remove yet. |
| `format` | `{name, held: [{name, kind, mechanism}]}`: the format name of the store, `ZOE format 7`, and each declaration of `ZOE format 5` and `ZOE format 6` that it holds, of the kind `row`, `marker` or `table` (ADR 0067, ADR 0071). |
| `vectors` | For each catalog and model, `{catalog, model, texts, passages, bytes, dimension, encoding}` (ADR 0071, section 9). `encoding` is `f32`, `f16` or `i8`, or two names joined by `+` while a model holds two. A row of `vectors` that does not read, or whose delta is missing or is not a text, is a finding of `checksums`: it has the tid of the delta and no oid, and names the row by its key, never a text or a component. |

## `zoe scrub`

Walk every frame and every blob file of a store, check each checksum and each blob hash, and list every fault (N13). The command changes nothing, and exits with 1 on a fault.

- The walk reads `records`, `blobs` with their blob files, `txns`, `sequences`, `kv_ephemeral`, `kv_durable`, `text_deltas`, `vectors`, `derivations`, `outbox`, `outbox_consumers`, `pack_window` with the payload of the header of each retention window and the frames inside each of its rows, `pack_marks` and `pack_kept`, with the frames inside each kept revision and its blob file, in key order, then the entries of the write-ahead log after the folded tid. It checks that each record has its key in the transaction index (`txn_oids`) and each key its record and its transaction row, that each text delta has its key in `text_txn` and each key its delta, and that each vector has its text delta.
- It lists each fault once, with its key space and its key, and goes on: it stops at no fault. A scan of a table that cannot go on is one fault of its key space, and the walk goes on with the next one. The key space is a name of the list above, `blob_files` for a blob file, `txn_oids` or `text_txn` for a link, or `log` for the write-ahead log. A key names a record by its oid and its tid, a row of a namespace by the namespace and the xxh3-64 hash of the key, a text delta by the catalog, the index, the rid and the tid, a vector by the same fields, the model and the number of the passage, a part of a derivation by the oid, the tid, the kind, the name and the number of the part, a message by its topic, its tid and its index, a consumer row by its topic and its name, a mark by its oid, its tid and its owner, a kept revision by its oid and its tid, the header of a retention window by its pack tid, a row of a retention window by the pack tid of the window, the key space of the row and its key there, and an entry of the write-ahead log by the tid of its last commit, or by the tid before the entry when its header fails. The report never holds a payload, a text or a key of a namespace.
- It opens the store as `zoe verify` does: read-only, so it changes no byte of a store that was closed cleanly. A damaged write-ahead log is a fault of the key space `log`, and the walk then reads the tables alone. A header of a retention window that does not read is a fault too, and does not stop the open. It takes no key, also on an encrypted store: it checks the checksum and the flag of each frame, over the stored bytes, and opens no seal (ADR 0065, section 12). There it checks the outer frame alone of a kept revision, and of the header and of each row of a retention window: not the frames inside it, the payload of the header or the blob file of the kept revision (ADR 0065, section 15; ADR 0066, section 10). It checks the magic, the length and the trailer of the sealed blob file of each blob record, in the place of the size and the hash of the blob. A sealed blob file in the place of another one of the same store passes this check: `zoe verify`, which takes the key, finds it (ADR 0065, section 8).
- `zoe scrub` reads at full speed. The walks of `zoe serve --scrub-interval` read at `--scrub-rate`.

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | necessary | The directory of the store. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store. A store with blobs whose blob directory has no layout file, or is the one of another store, fails the command before the walk. |
| `--format FORMAT` | `ZOE_FORMAT` | `text` | The format of the report: `text`, lines for a person, or `json`, one JSON document for a program: `frames`, `bytes`, `blob_files`, `log_entries` and `faults`, a list of objects with `space`, the fields of the key (`oid`, `tid`, `name`, `namespace`, `key_hash`, `catalog`, `index`, `rid`, `model`, `number`, `topic`, `consumer`, `kind`, `part`, `owner`, `pack`, `row_space`), and `problem`. Oids and tids are integers. |

## `zoe rename-class`

Rename classes in the current records of a store, from a map of old and new class names, with no Python and no unpickler (F25). It does what zodbupdate does with a map of renames, without the classes of the application.

The map is a text file with one line for each old class: the old name and the new name, each as `module.name`, separated by spaces. Blank lines do not count. A line that does not give two such names, a class that is its own new class, an old class that comes twice, and a new class that is also an old class of the map fail the command with 1 before it opens the store.

The last refusal covers a chain, such as `app.A app.B` with `app.B app.C`, and a swap: a run after a stop, or a second run, would rename some records twice. Rename a chain with one map for each step, from its end: first `app.B app.C`, then `app.A app.B`. A swap needs a third name that nothing uses, and three runs: `app.A` to that name, `app.B` to `app.A`, then that name to `app.B`. Two old classes can have the same new class.

```text
app.content.OldDocument app.content.Document
app.old.Folder app.folders.Folder
```

The command reads the current record of each object. In each record, it renames each class of the map: the class of the record, a class in its state, and the class hint of a persistent reference. Every other byte stays as it is. It stores each changed record over its serial in a new transaction, with at most 1,000 records in a transaction, the user `zoe:rename-class` and a description that names the map. So the old revisions keep the old names, the history shows the change, and an undo takes it back. A changed blob record keeps its blob file, as an undo does. On a fork, a blob of the base gets a copy in the blob directory of the fork.

A record that names an old class in a form that the rename does not change stays as it is, and the report lists it: a class inside a construct that the pickle layer keeps opaque, such as the arguments of a `__reduce__`, and a class written as a pair of strings in place of a class. A record that names an old class and does not decode stays as it is too, and the report lists it. The command renames the other records, then exits with 1.

A rename opens the store for writes, so a store that `zoe serve` or another process holds fails with 1 and nothing changes. A dry run opens the store read-only, and takes its lock too. A second run with the same map finds nothing to change. It exits with 0, or with 1 while the store holds a record that the command cannot change.

The report gives the current records that the command read, the records that it rewrote, the transactions, the records that it cannot change and those that do not decode, then a line for each class of the map. `records` counts the changed records of the class, `states` the changed records that hold the class in their state, `references` the class hints of the class that changed, and `unchanged` the records that name the class and stay as they are. A list of these records follows, by oid and tid. The report holds class names, oids and counts, never pickle bytes.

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

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | necessary | The directory of the store. It must hold a store. No process may hold it. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store. A store with blobs whose blob directory has no layout file, or is the one of another store, fails the command before it changes the store. A changed record of a blob gets a blob file there with the same content. A dry run reads no blob file and does not check the directory. |
| `--map FILE` | `ZOE_MAP` | necessary | The map of the old and the new class names. |
| `--dry-run[=BOOL]` | `ZOE_DRY_RUN` | `false` | Report what the rename would change, and change nothing. The report of a dry run gives the counts of the rename that follows it. `--dry-run=false` renames, also when the twin asks for a dry run. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). The rename seals each changed record as a commit does. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |
| `--format FORMAT` | `ZOE_FORMAT` | `text` | The format of the report: `text`, lines for a person, or `json`, one JSON document for a program, with oids and tids as integers. Its keys are `dry_run`, `records`, `rewritten`, `transactions`, `classes` (each with `old`, `new`, `records`, `states`, `references` and `unchanged`), `unchanged` (each with `oid`, `tid` and `classes`) and `unreadable` (each with `oid`, `tid` and `error`). |

## `zoe export`

Write the current records of one class of a store as one Parquet file, with one column for each attribute that you name (F25). The command reads the records with zoe-pickle and runs no Python. Only the `zoe` binary has it.

- The file has the columns `oid` and `tid`, the serial of the record, both unsigned 64-bit integers, then one column for each attribute, in the order of the command line. It holds one row for each current record of the class: no other class and no other attribute.
- Each column has one type, from the values of all its rows (see the table below). `None` and a missing attribute are null. The command never changes a value to fit the type of its column.
- The command opens the store read-only, as Loupe does, and holds its lock until it ends. A damaged write-ahead log fails the command, so an export never misses a commit. A [standby](../guide/server.md#a-standby) that is not whole fails it too, and it writes nothing. A record that does not decode, whose state is not a dict, or whose JSON does not hold the value of a `json (text)` column, is no row: the command writes the file without it, counts it on the line `not decoded`, and fails with 1. A record whose class does not decode counts too.
- The report names the class, the store, the tid of the view, the file, the counts and the type of each column, never a value.

| Values of the column | Type in the file | In the report |
| --- | --- | --- |
| `bool` | `BOOLEAN` | `boolean` |
| `int` that fits 64 bits | `INT64` | `int64` |
| `float` | `DOUBLE` | `double` |
| `str` | `BYTE_ARRAY`, logical type `STRING` | `text` |
| `bytes` | `BYTE_ARRAY` | `bytes` |
| naive `datetime` | `INT64`, logical type `TIMESTAMP` in microseconds, not adjusted to UTC | `timestamp (naive)` |
| Zope `DateTime`, and `datetime` whose zone is a `datetime.timezone`, `pytz.utc` or a zone that `pytz` localized | `INT64`, logical type `TIMESTAMP` in microseconds, adjusted to UTC | `timestamp (UTC)` |
| persistent reference | `INT64`, logical type unsigned 64-bit integer: the oid of the target | `reference (uint64)` |
| any other value, such as a list, a dict or a `datetime` with another zone; values of several kinds; no value | `BYTE_ARRAY`, logical type `STRING`: the JSON of Loupe for each value | `json (text)` |

The JSON of Loupe has limits: it cuts a text that takes more than 65,536 bytes, and a value that is too deep or too large is `{"$elided": ...}`.

```text
zoe export --parquet var/items.parquet --path var/zoe --class my.module.Item --attribute title,count,modified
```

```text
Exported the class my.module.Item of the store var/zoe as of 0x040d89943e1abf57 into var/items.parquet
  rows             2
  not decoded      0
Columns:
  oid              uint64
  tid              uint64
  title            text
  count            int64
  modified         timestamp (UTC)
```

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--parquet FILE` | `ZOE_PARQUET` | necessary | The Parquet file to write. The command replaces a file that exists, and removes the file when the export fails. A path in the directory of the store or in its blob directory, also through a symbolic link, fails the command with 1 before it writes. So does a path in a blob directory in another place: a directory that holds the file `.layout`. For a fork, the same refusal covers the directory of each base below it and the blob directory that the fork names for it. |
| `--path STORE` | `ZOE_PATH` | necessary | The directory of the store. The command opens it read-only. |
| `--class CLASS` | `ZOE_CLASS` | necessary | The class of the records, as `module.name`. |
| `--attribute NAME...` | `ZOE_ATTRIBUTE` | necessary | The attributes, one column each: several names after one option, the option several times, or names separated by commas. An empty name, a name that comes twice, and the names `oid` and `tid` are usage errors. |
| `--as-of TID` | `ZOE_AS_OF` | the last tid of the store | Read the store as of this tid, as `0x` and 1 to 16 hexadecimal digits. A later tid reads as of the last tid. A tid before the pack watermark fails the command with 1. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). The Parquet file is plain. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |

## `zoe migrate`

Move a store to the format of this build: `ZOE format 6`, `ZOE format 5`, `ZOE format 4` or `ZOE format 3` to `ZOE format 7` (ADR 0060, ADR 0067, ADR 0071, ADR 0075). The command runs on a store folder that no process holds: it takes the lock of the store, so a store that `zoe serve` or another process holds fails with 1. It reads the format name first, from a read-only open of the database. A store of format 7 that was closed cleanly gets no write: the command exits with 0 and changes no byte, whatever the store holds. A store that a crash left open gets its repair first.

- The command writes a new identity of the store in the same write as the format name. The next open for writes puts it into the blob directory. So the command takes no `--blob-dir`.
- A store of format 6 or 5, encrypted or not: the log of format 7 is the log of these formats, so the command folds nothing and reads no frame. It opens the database for writes, then writes the identity and the format name, and no other row, in one backend write with a sync. The next open replays the log. A crash during the command leaves a store of the older format, which the command moves on its next run, or a store of format 7. A store of format 5 that holds the table `vectors` fails with 1, and the message names the vectors.
- A store of format 4: the command opens it with the rules of format 4, folds its write-ahead log, then writes the identity and the format name in one backend write with a sync. A crash during the command leaves a store of format 4 or a store of format 7.
- A store of format 3: the command opens it with the rules of format 3, folds its write-ahead log, then writes the identity and the format name and creates the tables of the text deltas in one backend write with a sync. A crash leaves a store of format 3 or of format 7.
- An entry of the log with an op of format 5, or a row or a table that format 5 or format 6 declares, in a store of format 4 or 3 fails with 1 before any write.
- A fork moves after its base: the command reads the format of the base first, and fails with 1, naming the base, when the base is not of format 7. It never writes the base: the owner of the base migrates it first.
- Any other format fails with 1 and gets no write. A directory without a store fails with 1 and gets nothing.

An open of a store of `ZOE format 6`, `ZOE format 5`, `ZOE format 4` or `ZOE format 3` by this build fails, and the message names `zoe migrate`. This build has every mechanism of format 5 and the vectors of format 6. An open of an encrypted store that holds the table `vectors` fails, and the message names the vectors and encryption at rest. A store whose revert of a pack stopped fails every open but the one of `zoe pack --revert`, and the one of `zoe scrub` on an encrypted store; the message names `zoe pack --revert`. The rows of a fork open the store as a fork (see `zoe fork`).

| Argument | Twin | Default | Value |
| --- | --- | --- | --- |
| `STORE` | `ZOE_PATH` | necessary | The directory of the store. |

The command takes no key. It reads the row `format` first, so a store of format 7, encrypted or not, is current, and it moves an encrypted store of format 6 or 5 without its key.

## `zoe new-identity`

Give a store and its blob directory a new identity (ADR 0075). Run it on a copy of the folder of a store, before the first use of the copy. The identity is 16 random bytes, in the store and in the file `.identity` of the blob directory. It tells a store and its copy apart: an open for writes refuses a blob directory that holds another identity.

A copy of the folder of a store has the identity of the original. So the copy opens with the blob directory of the original when an option names it, and can remove a blob file there. After the command, neither of the two opens for writes with the blob directory of the other.

- The copy needs its own copy of the blob directory. Give it with `--blob-dir` when it is not `blobs` in the store directory. Do not give the directory of the original: it would get the identity of the copy.
- The command opens the store for writes. So a store that `zoe serve` or another process holds, a store with blobs without its blob directory, the blob directory of another store and the standby of a pair of servers each fail with 1, and the store keeps its identity.
- A crash during the command leaves the store with the old identity or with the new one, and it can leave the blob directory without the file `.identity`. The next open for writes puts the identity of the store there. Run the command again when it did not end.
- `zoe fork`, `zoe restore`, `zoe convert --from-data-fs` and `zoe pack --revert` give a new identity themselves.

```text
$ zoe new-identity var/zoe-copy
Gave the store var/zoe-copy the identity 6f1c0a52d98e47b3a1f05c7e2b9d3846
```

| Argument or option | Twin | Default | Value |
| --- | --- | --- | --- |
| `STORE` | `ZOE_PATH` | necessary | The directory of the store. No process may hold it. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store. It gets the new identity too. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |

## `zoe fork`

Make a fork of a store: a new store in the folder `FORK` that reads the base `BASE` as of a tid, the fork tid, and writes only into `FORK` (ADR 0063). The command prints the fork tid in ZODB form. It copies no record, so its time does not grow with the base. Deleting the folder `FORK` discards the fork. The [guide](../guide/forks.md) tells how to use a fork.

The command opens the base read-only, with a shared lock: it writes no byte of the base, and a base that a writer holds (`zoe serve`, a `zoe.Storage`, another tool that writes) fails with 1. Other forks and other readers that take the shared lock can hold the base at the same time. The fork tid is the newest tid of the base at or before `--at`, or the last tid of the base. Each later open of the fork takes the same shared lock of the base and checks that the base still holds the fork tid.

The command fails with 1 and writes nothing in `FORK` when `FORK` holds a file or is in a directory of the base, the base is missing, a writer holds the base or left it open, `--at` is before the first transaction of a base that has one, the pack watermark of the base is after the fork tid, or the base is a [standby](../guide/server.md#a-standby) whose copy or catch-up did not end. A tid that is not in ZODB form is a usage error, with 2.

```text
$ zoe fork var/zoe var/fork --at 0x03f6db4f22222222
0x03f6db4f22222222
```

| Argument or option | Twin | Default | Value |
| --- | --- | --- | --- |
| `BASE` | `ZOE_BASE` | necessary | The directory of the base store. |
| `FORK` | `ZOE_PATH` | necessary | The directory of the new fork. It must be missing or empty, and outside the folder and the blob directory of `BASE` and of each base below it. The check resolves symbolic links. |
| `--at TID` | `ZOE_AT` | the last tid of the base | The fork tid is the newest tid of the base at or before this tid, in ZODB form. |
| `--base-blob-dir DIR` | `ZOE_BASE_BLOB_DIR` | `blobs` in `BASE` | The blob directory of the base, when it is not in the base. The fork records it as an absolute path. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted base (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). The fork of an encrypted base is encrypted, with a data key of its own, wrapped by this key. One key then opens the fork and its base. The fork of a plain base is plain. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |

The other commands take the folder of a fork as a store:

- `zoe verify` checks the fork through its base (see [`zoe verify`](#zoe-verify)).
- `zoe scrub` walks the frames, the blob files and the write-ahead log of the fork alone.
- `zoe pack`, with `--dry-run` too, removes and reports rows of the fork alone. A pack time at or before the fork tid removes nothing.
- `zoe convert --to-data-fs` writes the history of the base up to the fork tid, then the history of the fork, into one file.
- `zoe backup` fails with 1 before it creates or reads anything in the backup directory, because a dump of the fork alone does not restore.
- `zoe migrate` moves a fork after its base (see [`zoe migrate`](#zoe-migrate)).

## `zoe replay`

Raise a recorded conflict again on a fork of a store, or replay a committed transaction there, and print what the vote does (ADR 0068). The command takes one of `--conflict ID`, `TID` and `--list`. It makes the fork as [`zoe fork`](#zoe-fork) does: no process may hold the store, the command writes no byte of it, and the fork stays in `--fork` for the operator, who deletes it. The [troubleshooting guide](../guide/troubleshooting.md#a-conflict-that-happened-once) tells how to record a conflict and replay it.

- **A conflict.** `--conflict ID --conflict-log FILE` reads the record `ID`, makes a fork at its fork tid and opens it with the modes of tier 1 of the record. It prints the read set, the read-current oids, the write set with the serial and the class of each record, and the recorded conflict. Then it stores each pickle of the record on the fork, checks each read-current oid, votes as `zoe serve` does, prints what the vote raised or listed, and aborts. It exits with 0 when the vote raises the recorded conflict again: for a record of the side `server`, the same exception class on the same oid with the same class; for a record of the side `client`, the first unresolved oid listed with its recorded serials. Otherwise it exits with 1.
- **The resolver of Python.** `--python` votes with the resolver of ZODB, so that the `_p_resolveConflict` of each class of the site runs. Only the console script `zoe` of the wheel `zoedb` has it: run it in the environment of the site, where the classes import. The static binary refuses it with 1. A record of the side `client` then replays when the vote raises `ConflictError` on the first unresolved oid with its class.
- **A committed transaction.** `TID` makes a fork at the transaction before `TID`, prints the read set of the transaction from its extension and its write set, stores its records again and votes: the vote passes unless the store is damaged.
- **The list.** `--list --conflict-log FILE` prints one line for each record: its id, its side, the oid, the class and the exception class of its conflict, its fork tid and its time.

The report holds oids, tids and class names, never pickle bytes. An id that the log does not hold, a merge policy of the fork that is not the policy of the record, and a store that a pack passed after the fork tid fail with 1. A replay does not raise again a conflict on a blob, or a read of a namespace that the base wrote after the fork tid. `--python` without `--conflict`, `--python-script` without `--python`, and `--oid` or `--since` without `--list` are usage errors, with 2.

```text
$ zoe replay --list --conflict-log var/conflicts.log
0x03f6db4f3a1b2c00 server 0x0000000000000007 BTrees.OOBTree.OOBucket ZODB.POSException.ConflictError fork 0x03f6db4f22222222 2026-01-02 10:00:00.000 UTC
$ zoe replay --path var/zoe --fork var/replay --conflict 0x03f6db4f3a1b2c00 --conflict-log var/conflicts.log
```

| Argument or option | Twin | Default | Value |
| --- | --- | --- | --- |
| `TID` | `ZOE_TID` | none | Replay the committed transaction TID, in ZODB form, on a fork at the transaction before it. |
| `--path STORE` | `ZOE_PATH` | necessary for a replay | The directory of the store. No process may hold it. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store | The blob directory of the store, the key `blob-dir` of the `<zoe>` section. |
| `--fork DIR` | `ZOE_FORK` | necessary for a replay | The directory of the new fork. It must be missing or empty, and outside the directories of the store, as `FORK` of [`zoe fork`](#zoe-fork). |
| `--conflict ID` | `ZOE_CONFLICT` | none | The id of the record to replay, in ZODB form, as the conflict log and `--list` give it. It needs `--conflict-log`. |
| `--conflict-log FILE` | `ZOE_CONFLICT_LOG` | none | The conflict log of `zoe serve` or of `zoe.Storage`. |
| `--list[=BOOL]` | `ZOE_LIST` | `false` | Print one line for each record of `--conflict-log`. |
| `--oid OID` | `ZOE_OID` | none | With `--list`, print only the records of the conflicts on this oid, in ZODB form. |
| `--since TIME` | `ZOE_SINCE` | none | With `--list`, print only the records from this time on: a tid in ZODB form, or a UTC time `YYYY-MM-DDTHH:MM:SS`. |
| `--python[=BOOL]` | `ZOE_PYTHON` | `false` | With `--conflict`, vote with the resolver of ZODB in Python. The console script only. |
| `--python-script SCRIPT` | `ZOE_PYTHON_SCRIPT` | none | With `--python`, run this Python file on a ZODB database over the fork before the abort. It finds the database as `db`, the record as `record` and the raised conflict, or `None`, as `raised`. Its output comes after the report of the record. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |

### The conflict log

`--conflict-log` of `zoe serve` and `conflict-log` of [`<zoe>`](zope-conf.md#zoe) write one JSON line, a record, for each transaction whose vote ends in a conflict. [ADR 0068](../adr/0068-replay.md), section 3, gives the keys of a record and its two sides. These rules complete it:

- Each oid and each tid of a record is `0x` and 16 hexadecimal digits. The key `storage` is the storage name in `zoe serve`, and the path of the store in `zoe.Storage`.
- A `TextConflict` (ADR 0060), the `ConflictError` of a text delta on the oid of its catalog, gets no record.
- The process copies the staged pickles of the transaction for its record. When they pass `staging-memory`, it writes no record and logs a warning with the storage, the oid and the bytes. With `staging-memory` 0, it writes no record and logs nothing.
- The first record that does not fit in `conflict-log-size` since the last written one logs a warning, and so does the first write that fails. The transaction ends as it does without the log.
- The warnings are WARN lines of `zoe serve`, or go to the logger `zoe.storage`. They hold no part of a record.
- Rotation is the job of the operator. The process keeps the file open, so truncate it in place, as `copytruncate` of logrotate does.

## `zoe catalog`

The tools of the catalogs of a store. `zoe catalog` takes one command.

### `zoe catalog rebuild-text`

Rebuild the text index of each registered catalog of a store from the live texts of the deltas at the last tid, with no Plone and no server (ADR 0060, section 15). The index in `text/<oid>/` of the store directory is a cache, and the deltas are the source of truth: run the command when a file of the index is damaged or when you want a fresh index.

The command runs on a store folder that no process holds: it opens the store read-only, which takes the lock of the store, so a store that `zoe serve` or another process holds fails with 1 and nothing changes. It writes nothing in the tables: on a store that was closed cleanly, it changes no byte outside `text/`. On a store that a writer left open, it repairs the store first, as each tool that reads a store does.

A catalog gets a new index when it is registered and its settings in `zoe.text` name a text index, in any mode. For each such catalog, the command writes the new index in `text/<oid>.new` with 4 indexing threads, which share one memory budget of 256 MB, and syncs it; it runs no final merge, so the index keeps the segments that the merge policy of tantivy leaves. Then it renames `text/<oid>` to `text/<oid>.old`, renames `text/<oid>.new` to `text/<oid>`, syncs `text/` and the store directory, and removes `text/<oid>.old`. A failure of the second rename puts the old index back. So the old index stays until the new one is complete. A crash leaves the old index or the new one: the next open of the store removes a `.new` or `.old` directory, and rebuilds an index whose directory is missing. A store opens a new index as it is, and does not rebuild it.

The report gives the tid, then one line for each catalog: its oid, the documents of the new index and the time of its rebuild. It never holds a text. A store with no such catalog exits with 0 and changes nothing. A registered catalog with no delta gets an empty index. Settings of `zoe.text` that do not read fail the command with 1 before it writes anything.

```text
The text indexes of the store var/zoe at tid 0x03f6db4f22222222:
  catalog 0x0000000000000010  rebuilt  25 documents  0.04 s
```

| Argument or option | Twin | Default | Value |
| --- | --- | --- | --- |
| `STORE` | `ZOE_PATH` | necessary | The directory of the store. No process may hold it. |
| `--catalog OID` | `ZOE_CATALOG` | every catalog with a text index | Rebuild the text index of this catalog only: the oid of its `Catalog` object, as `0x` and 1 to 16 hexadecimal digits. The other directories of `text/` stay as they are. A catalog that is not registered, or has no text index, fails the command with 1. An oid of another form is a usage error. |

### `zoe catalog rebuild-vectors`

Embed the live texts of each catalog with retrieval of a store again, with the provider of the `embed-*` options, and put their vectors, with no Plone and no server (ADR 0071). With `--index-only`, make the vector indexes again from the vectors of the store, with no call to a provider (ADR 0073, section 3). Run it after a change of the model: list the new model in the policy of the catalog in `zoe.vectors`, then embed the texts with the provider of that model. A change of backend needs no new embedding: run it with `--index-only` and the `vector-*` options of the new backend.

The command runs on a store folder that no process holds: a read-only open without a key takes the lock of the store first, so a store that `zoe serve` or another process holds fails with 1 and nothing changes, and an encrypted store fails with 1 before any write. Then the command opens the store as its writer. A catalog has retrieval when it is registered in `zoe.catalog` and has a policy in `zoe.vectors`. A policy that does not parse, and a `--catalog` that names no such catalog, fail the command with 1 before it writes anything. A policy with types needs the `portal_type` of each row: the command builds the catalog mirror of that catalog at the last tid to read it.

Without `--index-only`, the `vector-*` and `qdrant-*` options do not apply, and the command needs a provider: no `embed-*` option is a usage error. For each catalog whose policy lists the model of the provider, the command removes the files of the catalog in `vectors/`, so the next open of the store loads its indexes from the store. Then it reads the live text of each key of the text indexes of the policy at the last tid, cuts it with the policy, embeds every passage again in calls of at most `embed-batch` texts, with no copy of a stored vector, and puts the vectors. It syncs the store, then drops the vectors of the models and of the text indexes that the policy does not list. So the vectors of the old model stay until the new ones are durable. At the end, the consumer of the follower of the vectors for the policy and the provider stands at the last tid, and the consumers and the marks of the other providers of the model and of the models that the policy does not list go: the follower of the next open steps from there. A catalog whose policy does not list the model stays as it is, and its line says `skipped`; `--catalog` that names such a catalog fails with 1 before any write. A provider that fails stops the command with 1; the catalogs before it keep their new vectors. A Qdrant collection keeps its points. After an embed with another provider, the next open of `zoe serve` makes it again from the store. After an embed with the same provider, run the command with `--index-only` and the backend `qdrant` to make it again.

With `--index-only`, the `embed-*` options do not apply, and the command calls no provider. With the backend `builtin`, it removes the files of the catalog in `vectors/`, then loads each index of the policy, one at a time, from the vectors of the store at the last tid, builds its graph when its rows pass `--vector-graph-rows` and the graph fits in `--vector-memory`, and writes its file. An index that does not fit in `--vector-memory` fails the command with 1. The index takes the fingerprint of the policy and of the provider only when the follower has its consumer for them, as at an open of the store; else the next open loads the index from the store again. With the backend `qdrant`, the command deletes the collection of each index and writes it again from the vectors of the store, with the portal type of each row and no tokens: the first open of `zoe serve` refreshes the labels of every row. Only the binary `zoe` has the client of Qdrant: the console script of the wheel fails with 1 on `--vector-backend qdrant`.

The report gives the tid and the model or the backend, then one line for each catalog: for an embed, its documents, its passages, the bytes that the provider sent and the time; with `--index-only`, its indexes and the time, then one line for each index with its documents and passages, and `graph` or `no graph` for `builtin`. When the provider or the store refused a text, one more line counts the texts that have no vector. The report never holds a text or a vector. A store with no catalog with retrieval exits with 0 and changes nothing.

```text
The vectors of the store var/zoe at tid 0x03f6db4f22222222, with the model stub-8:
  catalog 0x0000000000000010  embedded  25 documents  61 passages  0 bytes sent  0.05 s
```

```text
The vector indexes of the store var/zoe at tid 0x03f6db4f22222222, in the backend builtin:
  catalog 0x0000000000000010  rebuilt  1 index  0.01 s
    SearchableText  stub-8  25 documents  61 passages  no graph
```

| Argument or option | Twin | Default | Value |
| --- | --- | --- | --- |
| `STORE` | `ZOE_PATH` | necessary | The directory of the store. No process may hold it. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store. A store with blobs whose blob directory has no layout file, or is the one of another store, fails the command before it changes the store. The command reads and writes no blob file. |
| `--catalog OID` | `ZOE_CATALOG` | every catalog with retrieval | Rebuild the vectors or the vector indexes of this catalog only: the oid of its `Catalog` object, as `0x` and 1 to 16 hexadecimal digits. An oid of another form is a usage error. |
| `--index-only[=BOOL]` | `ZOE_INDEX_ONLY` | `false` | Make the vector indexes of the backend of `--vector-backend` again from the vectors of the store, and call no provider. |
| `--embed-*` | the twins of `zoe serve` | as in `zoe serve` | The provider of the embed, with the options, the values and the checks of [`zoe serve`](#zoe-serve): `--embed-provider`, `--embed-model`, `--embed-endpoint` and the others. A value out of its range, or keys that do not agree, are a usage error that names the key. A key file that does not read fails the command with 1. |
| `--vector-backend`, `--vector-memory`, `--vector-graph-rows` | the twins of `zoe serve` | as in `zoe serve` | With `--index-only`: the backend, `builtin` or `qdrant`, the bound of the memory of one index and the rows below which an index has no graph, as in [`zoe serve`](#zoe-serve). |
| `--qdrant-url`, `--qdrant-api-key-file`, `--qdrant-prefix` | the twins of `zoe serve` | as in `zoe serve` | With `--index-only --vector-backend qdrant`: the Qdrant of the collections and their prefix, as in [`zoe serve`](#zoe-serve). A `qdrant-*` option without the backend `qdrant`, and the backend `qdrant` without `--qdrant-url` or `--qdrant-prefix`, are usage errors. |

## `zoe backup`

Write a dump of a store into a backup directory: the full dump the first time, then the transactions after the last dump. With nothing new, the command writes nothing.

- `--path` opens the store, so it needs the lock of the store: no instance and no server may hold it. The store of a [standby](../guide/server.md#a-standby) must be whole: when its copy or its catch-up did not end, the command fails with 1 and writes nothing.
- `--server` reads the store of a running `zoe serve` from its [replication port](protocol.md#the-replication-port) (ADR 0075, section 9). The clients of the server go on meanwhile. The dump ends at the last commit that the command read, and holds the sequences, the namespaces, the marks and the kept revisions as of that tid. A pack of that storage waits until the command read everything. The command needs the `zoe` binary: the console script of the wheel refuses the option.

Give one of the two. Both write the same dumps, so one chain can hold dumps of both.

A dump has the version 6: it holds the time of the last pack of the store (ADR 0030, the amendment of the pack watermark), the text deltas of each transaction (ADR 0060, section 6), and the report counts them on the line `deltas`, every mark and every kept revision of the store (ADR 0066, section 10), on the lines `marks` and `kept`, and the vectors of the text deltas (ADR 0071, section 10), on the line `vectors`. The command refuses a backup directory that holds a dump of version 2, 3, 4 or 5: write a new full dump into a new directory.

The command fails with 1 and writes nothing when the store does not continue the dumps: when their last tid is not a tid of the store, when the store was packed after that tid, and when `zoe pack --revert` gave back a pack that ran before the first dump, also when nothing is new. Each message names the backup directory and asks for a new full dump in a new directory.

An encrypted store needs its key, as in the other commands, also with `--server`: without it, the command fails with 1 and writes nothing. Its dumps are sealed dumps (ADR 0065, section 11): the whole plain dump, in chunks sealed with AES-256-GCM under a dump key of 32 random bytes that the wrapping key wraps. The plain dump never reaches a file in plain bytes, the temporary file included. The command never writes a plain dump of an encrypted store. One backup directory holds one kind of dump and one key id: plain dumps and an encrypted store, sealed dumps and a plain store, and a last dump under another key than the key of the store fail the command with 1, also when nothing is new. It writes nothing, and the message asks for a new full dump in a new directory; for a key, it gives both key ids. So a `zoe rekey` starts a new chain.

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | necessary without `--server` | The directory of the store. The command opens it read-only. With `ZOE_PATH` set, `--server` is a usage error. |
| `--blob-dir DIR` | `ZOE_BLOB_DIR` | `blobs` in the store directory | The blob directory of the store of `--path`. A store with blobs whose blob directory has no layout file, or is the one of another store, fails the command before it writes anything. It has no use with `--server`. |
| `--server HOST:PORT` | `ZOE_BACKUP_SERVER` | none | The replication port of a running server: the address of its `--replication-listen`, not the ZEO port. |
| `--storage NAME` | `ZOE_STORAGE` | `1` | The storage name of the store on the server of `--server`. |
| `--tls-cert FILE` | `ZOE_TLS_CERT` | none | The certificate chain of the client, as PEM. With `--tls-cert` or `--tls-ca`, the connection speaks TLS and checks the name of the server. It has no use without `--server`, and neither have the next two. |
| `--tls-key FILE` | `ZOE_TLS_KEY` | none | The private key of `--tls-cert`, as PEM, when the file of `--tls-cert` does not hold it. |
| `--tls-ca FILE` | `ZOE_TLS_CA` | the CA certificates of the system | The CA certificates that the certificate of the server must chain to, as PEM: a file or a directory. |
| `--to DIR` | `ZOE_TO` | necessary | The backup directory. The command creates it when it is missing. It never changes a dump. A path in the directory of the store or in its blob directory, also through a symbolic link, fails the command with 1 before it writes, and the message names both paths. With `--server`, the command knows only a blob directory, by its layout file. [The guide](../guide/backup-restore.md#the-place-of-the-backup-directory) says how to move dumps that are there. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of an encrypted store (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). The dumps of an encrypted store are sealed under a dump key that it wraps. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the store. It does not go with `--encryption-key-file`. |

## `zoe restore`

Rebuild a store from the dumps of a backup directory. The command checks every dump before it writes anything. A restore that fails leaves nothing at the target. It reads only the dumps of version 6, restores each text delta and its vectors under its tid, and writes the marks and the kept revisions of the last dump. The new store keeps the last pack of the dumps: it refuses the undo of a transaction at or before that pack, and its undo log does not list one. A kept revision whose record an earlier dump holds stays a record. A new store that is encrypted gets no vector: the line `vectors` of the report counts the vectors that the command left out. A dump of version 2, 3, 4 or 5 fails the command with 1. Sealed dumps need the key that sealed them: without a key, the command fails with 1 before it reads a dump, and with another key after the check of the hashes, with a message that gives both key ids. Neither makes a store. The check of the hashes reads the trailer of a sealed dump without the key.

A new key (`--new-key-file`, `--new-key-command`, or the variables of the new key of `zoe rekey`) is the key of the new store (ADR 0065, the amendment of a restore under a new key). The key options then give the key of the dumps, which opens the sealed dumps and nothing else: the new key alone wraps the data key of the new store. The command reads both keys before it reads a dump.

| Dumps | Key of the dumps | New key | New store |
| --- | --- | --- | --- |
| sealed | A | B | encrypted under B |
| sealed | A | none | encrypted under A |
| sealed | none | any | fails with 1: the dumps need their key |
| plain | none | B | encrypted under B |
| plain | A | none | encrypted under A |
| plain | A | B | fails with 1: the message says that the dumps are plain |
| plain | none | none | plain |

Each refusal comes before the command writes anything. A new key equal to the key of the dumps is the restore without a new key. Two variables of the new key, and a source that gives no key, fail with 1.

```sh
zoe restore --from var/dumps --path var/zoe-new --encryption-key-file old.key --new-key-file new.key
```

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--from DIR` | `ZOE_FROM` | necessary | The backup directory. |
| `--path STORE` | `ZOE_PATH` | necessary | The directory of the new store. It must not exist, or be an empty directory. The command refuses a directory that holds a store. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds a wrapping key (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). Without a new key, the new store is encrypted under it: a restore of the dumps of a plain store with a key is the way to an encrypted store. With a new key, it is the key of the sealed dumps only. Without a key and a new key, the new store is plain. |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key. It does not go with `--encryption-key-file`. |
| `--new-key-file PATH` | `ZOE_NEW_ENCRYPTION_KEY_FILE` | none | A file that holds the wrapping key of the new store. Without it and `--new-key-command`, the new key comes from `ZOE_NEW_ENCRYPTION_KEY_FILE`, `ZOE_NEW_ENCRYPTION_KEY_COMMAND` or the key text in `ZOE_NEW_ENCRYPTION_KEY`, with the rules of the key. |
| `--new-key-command COMMAND` | `ZOE_NEW_ENCRYPTION_KEY_COMMAND` | none | A command that prints the wrapping key of the new store. It does not go with `--new-key-file`. |

## `zoe rekey`

Wrap the data key of an encrypted store under a new wrapping key (ADR 0065, section 7). The command rewrites the row `encryption` of the store only, in one backend write with a sync. No frame and no blob file changes. A crash leaves the old row or the new one.

- The command reads both keys before it opens the store. A missing key, two sources of one key, and a source that gives no key fail the command with 1 and change nothing.
- It takes the lock of the store, so a store that `zoe serve` or another process holds fails with 1. A plain store fails with 1. A current key that is not the key of the store fails with 1, and the message gives both key ids.
- It prints the key id of the new key, never a key. After it, the store opens with the new key only.
- A fork has one row in each folder: run the command on the fork and on each base.
- It does not revoke a key that leaked: the data key stays the same, and a copy of the folder from before the command still opens with the old key. [Encryption at rest](../guide/encryption.md#a-new-wrapping-key) tells what to do after a leak.

```text
$ zoe rekey --path var/zoe --encryption-key-file old.key --new-key-file new.key
Wrapped the data key of the store var/zoe under the key 5d0e3c1a9b7f2468
```

| Option | Twin | Default | Value |
| --- | --- | --- | --- |
| `--path STORE` | `ZOE_PATH` | necessary | The directory of the store. No process may hold it. |
| `--encryption-key-file PATH` | `ZOE_ENCRYPTION_KEY_FILE` | none | A file that holds the current wrapping key (see [Keys of an encrypted store](#keys-of-an-encrypted-store)). |
| `--encryption-key-command COMMAND` | `ZOE_ENCRYPTION_KEY_COMMAND` | none | A command that prints the current wrapping key. It does not go with `--encryption-key-file`. |
| `--new-key-file PATH` | `ZOE_NEW_ENCRYPTION_KEY_FILE` | none | A file that holds the new wrapping key. Without it and `--new-key-command`, the new key comes from `ZOE_NEW_ENCRYPTION_KEY_FILE`, `ZOE_NEW_ENCRYPTION_KEY_COMMAND` or the key text in `ZOE_NEW_ENCRYPTION_KEY`, with the rules of the current key. |
| `--new-key-command COMMAND` | `ZOE_NEW_ENCRYPTION_KEY_COMMAND` | none | A command that prints the new wrapping key. It does not go with `--new-key-file`. |
