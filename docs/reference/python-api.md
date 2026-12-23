# Python API

The `zoedb` wheel gives the package `zoe`. The extension module `zoe._zoe` holds the Rust code. This page lists the public names of each module. The docstrings of the modules give the details.

| Module | What it gives |
| --- | --- |
| `zoe` | `Storage`, `WrongThread`, `EncryptionKeyError`, `fork`, `__version__` |
| `zoe.storage` | the module of `zoe.Storage`, `zoe.WrongThread` and `zoe.EncryptionKeyError` |
| `zoe.zeo` | `ClientStorage`, `Sequence`, `EXTENSIONS` |
| `zoe.kv` | `Namespace`, `scan_all`, `SCAN_LIMIT`, `MAX_KEY`, `MAX_TTL` |
| `zoe.derivations` | `put`, `get`, `list`, `delete`, `drop`: the derivations of a store (ADR 0064) |
| `zoe.outbox` | `put`, `Consumer`, `MAX_NAME`, `MAX_PAYLOAD`, `READ_LIMIT`: the messages of a transaction (ADR 0064) |
| `zoe.policy` | `MergePolicy`, `validate`, `install`, `read`, and the constants of a merge policy |
| `zoe.zodb` | `LockingConnection`, `hot_classes`, `install` |
| `zoe.reader` | `Reader`, `Connection`, `install`, `counts`: the reader of ZOE (ADR 0057) |
| `zoe.replay` | `vote`, the vote of `zoe replay --python` (ADR 0068) |
| `zoe.config` | the ZConfig data types of `<zoe>` and `<zoeclient>`, and `resolve_uri` of the `zoe://` URI (see [zope.conf sections](zope-conf.md)) |
| `zoe.serve` | `main`, the entry point of `python -m zoe.serve -C FILE` |
| `zoe.testing` | the test layers and `ZoeServer` |
| `zoe.plone` | the Plone integration, with the extra `zoedb[plone]` |

`import zoe` does not import ZODB. `zoe.Storage`, `zoe.WrongThread` and `zoe.EncryptionKeyError` import `zoe.storage`, and so ZODB, at their first use.

## `zoe.Storage`

```python
zoe.Storage(
    path, *, read_only=False, lock_timeout=None, blob_dir=None, pack_gc=True, pack_retention=0,
    pack_step=None, pack_pause=None, compression=None, cache_size=None, max_record_size=None,
    max_transaction_size=None, max_blob_size=None, staging_memory=None, quota=None, structural_merges=None,
    structural_merge_classes=None, posting_dicts=None, resolution_log=None, early_locks=False,
    early_lock_classes=None, native_reader=True, outbox_max_age=None,
    encryption_key_file=None, encryption_key_command=None, plain_blob_dir=None,
    plain_blob_cache_size=None, read_sets=None, read_sets_limit=None, conflict_log=None,
    conflict_log_size=None, embed_provider=None, embed_model=None, embed_endpoint=None,
    embed_request_model=None, embed_token_file=None, embed_remote=None, embed_tls_ca=None,
    embed_batch=None, embed_request_bytes=None, embed_concurrency=None, embed_timeout=None,
    embed_retries=None, embed_model_dir=None, embed_threads=None, embed_pooling=None,
    embed_query_prefix=None, embed_passage_prefix=None, embed_max_tokens=None, embed_dimension=None,
    vector_backend=None, vector_memory=None, vector_graph_rows=None, catalog_memory=None,
    catalog_window_tids=None, catalog_window_seconds=None, catalog_rebase_rows=None,
    catalog_wait=None,
)
```

A ZODB storage in the directory `path`, in this process. The open creates the directory when it is missing, except for a read-only storage. The `<zoe>` section and the `zoe://` URI open it with the same values.

| Argument | Default | Value |
| --- | --- | --- |
| `path` | necessary | The directory of the store. |
| `read_only` | `False` | Refuse each write with `ReadOnlyError`: `tpc_begin`, `new_oid`, `store`, `deleteObject`, `undo`, `pack`, `restore`, `storeBlob`, `restoreBlob`, `temporaryDirectory`, `lock_intent`, `next()` of a sequence, and each write of the KV namespaces, the text index, the derivations, the outbox and the marks. The open creates nothing: a missing store directory, or a missing parent directory of `blob_dir`, raises `FileNotFoundError`. It takes the exclusive lock of the store, as an open for writes does. |
| `lock_timeout` | `None`, the default of the store: 10 seconds | The longest time, in seconds, that a vote waits for the lock of an object. A longer wait raises `ConflictError`. |
| `blob_dir` | `None`, `blobs` in `path` | The directory of the blob files, in ZODB's BushyLayout. The store does not record it, so each open gives the same one. A store with blobs refuses a `blob_dir` without the layout file of its blobs, and each store refuses the blob directory of another store, with `StorageError`. A `blob_dir` without a layout file that holds other files, and one that another open store holds, raise `StorageError` and keep their files. A `blob_dir` that is not a directory raises `OSError`, and the open creates nothing. |
| `pack_gc` | `True` | With `False`, a pack removes old revisions only, as the `pack-gc` of FileStorage does. |
| `pack_retention` | `0`, no window | The days of the retention window of each pack that the storage runs, an `int`, 0 or more. Above 0, a pack moves the rows that it removes into a window, which `zoe pack --revert` gives back, with the storage closed, until the window closes. No read sees the window. The storage closes each window that is due once a minute. A negative value raises `ValueError`. |
| `pack_step` | `None`, the default of the store: 100 | The most rows that one step of a pack removes in one write, an `int`, 1 or more (ADR 0066, section 8). A commit waits for at most one step. The close of the retention windows takes the same steps. 0, a negative int and an int that 64 bits do not hold raise `ValueError`. |
| `pack_pause` | `None`, the default of the store: 2 | The pause after each step of a pack, in milliseconds, an `int`, 0 to 1,000. The commits that wait for a step run in it. Another int raises `ValueError`. `close` ends a pause of the close of the windows at once. |
| `compression` | `None`, the default of the store: `"none"` | `"none"`, `"zstd"` or `"zstd:LEVEL"`. Another value raises `ValueError`. |
| `cache_size` | `None`, the default of the store: 1 GiB | The most bytes that the page cache of the store holds, an `int`, 0 or more. The page cache is a term of the resident memory of the process. |
| `max_record_size` | `None`, no limit | The longest pickle that the store takes, an `int` of bytes, 1 or more. A longer pickle raises `StorageError` at its `store`, whose text names `max-record-size`, and stages nothing. A restore transaction checks no size limit. 0 raises `ValueError`. |
| `max_transaction_size` | `None`, no limit | The largest sum of the pickles of one transaction, an `int` of bytes, 1 or more. Blob bytes do not count. The `store` that passes it raises `StorageError`, whose text names `max-transaction-size`. 0 raises `ValueError`. |
| `max_blob_size` | `None`, no limit | The longest blob that the store takes, an `int` of bytes, 1 or more. A longer blob raises `StorageError` at its `storeBlob`, whose text names `max-blob-size`. 0 raises `ValueError`. |
| `staging_memory` | `None`, the default of the store: 16 MiB | The most bytes of staged pickles that one transaction keeps in memory, an `int`, 0 or more. The other pickles go to a spill file in `staging/` of the store. |
| `quota` | `None`, no quota | The quota of the store, an `int` of bytes, 1 or more. A `tpc_vote` that stores a record or a blob while the store holds its quota or more raises `StorageError`, whose text names the path of the store and `quota`. It writes nothing and holds no lock. A read, a pack, an undo and a put of a derivation never check it, so a pack can free room. The quota counts the keys and the values of the rows of the store, the commits of the write-ahead log as the rows that they become, and the blob files. The disk use is higher by the overhead of redb. 0 raises `ValueError`. |
| `outbox_max_age` | `None`, 7 days | The longest time, in seconds, that a consumer of the outbox can fall behind: a sweep step drops a live consumer whose oldest message after its position is older, and logs a warning under the logger `zoe.storage`. The step runs no Python, so the warning comes at the next outbox call of the storage, or at its `close`. A kill, and the close at SIGTERM or SIGHUP, which runs no Python either, lose the warning, not the drop. |
| `structural_merges` | `None`, `"on"` | The mode of tier 1: `"on"`, `"shadow"` or `"off"`. |
| `structural_merge_classes` | `None` | A dict of class, as `module.name`, to its own mode of tier 1. |
| `posting_dicts` | `None`, `"off"` | The mode of the posting-dict rule and the first-key rule of ADR 0042. |
| `resolution_log` | `None` | A file that gets one JSON line for each result of tier 1 and tier 2 (see [`resolution-log`](zope-conf.md#zoe)). The storage creates it with the mode 0600, and a file that exists keeps its mode. A shadow mode without it raises `ValueError`. |
| `read_sets` | `None`, 0 | The share of the transactions of a Connection that send their read set in the transaction extension, a number from 0 to 1 (ADR 0068). With 0, a transaction does and sends nothing more. A read-only storage sends none. Another value raises `ValueError`. |
| `read_sets_limit` | `None`, 4,000 | The most pairs of an oid and a serial of one read set, an `int` from 1 to 4,000. A longer read set is not sent. Another value raises `ValueError`. |
| `conflict_log` | `None` | A file that gets one record for each conflict of a vote of the storage, with the pickles of the transaction, for `zoe replay` (ADR 0068). The storage creates it with the mode 0600, opens it in append mode and never syncs it. A conflict that `_p_resolveConflict` refuses gets a record too. A key source or an encrypted store raises `ValueError`. A read-only storage opens no file. |
| `conflict_log_size` | `None`, 1 GiB | The most bytes of the file of `conflict_log`, an `int`, 1 or more. A record that would pass it is not written, and the logger `zoe.storage` gets one warning for the first such record since the last written one. |
| `early_locks` | `False` | Turn on the early write-intent locks of ADR 0044, part B, for the classes of `early_lock_classes`. A read-only storage takes none. |
| `early_lock_classes` | `None` | The hot classes, each as `module.name`. Each must be a leaf record. A class of tier 1 raises `ValueError`. |
| `native_reader` | `True` | With `True`, `zoe.reader.install` and `zoe.plone` give the reader of ZOE to the connections of a database on the storage; with `False`, they give nothing. The storage keeps it as the attribute `native_reader`. |
| `catalog_memory`, `catalog_window_tids`, `catalog_window_seconds`, `catalog_rebase_rows`, `catalog_wait` | `None` each: the defaults of the keys | The settings of the catalog mirrors of the store (ADR 0059), as the `catalog-*` keys of `<zoe>` (see [`zope.conf`](zope-conf.md)): bytes, change sets, seconds, rows and seconds. `catalog_window_tids` and `catalog_rebase_rows` are each an `int`, 1 or more: 0 raises `ValueError`. |
| `encryption_key_file` | `None` | A file that holds the wrapping key of an encrypted store (ADR 0065): 64 hexadecimal digits or the base64 of 32 bytes. A new store with a key is encrypted, and no payload reaches its files in plain bytes. See [Encryption at rest](../guide/encryption.md). |
| `encryption_key_command` | `None` | A command that prints the wrapping key. The storage runs it with no shell at the open. It does not go with `encryption_key_file`. Without both, the key comes from `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND` or the key text in `ZOE_ENCRYPTION_KEY`. |
| `plain_blob_dir` | `None` | The directory in which an encrypted store makes its plain blob directory (ADR 0065, section 8), else `ZOE_PLAIN_BLOB_DIR`, else `XDG_RUNTIME_DIR`: a new directory of mode `0700` for the read-only plain copies that `loadBlob` gives and for `temporaryDirectory()`. It stays after `close`, and goes when Python frees the storage. It holds plain blob bytes: put it on a file system in memory. A directory in the store folder or in the blob directory raises `StorageError`. Without a place, the open of an encrypted store with blobs, or of a fork whose base has blobs, raises `StorageError`, which names `plain-blob-dir`. |
| `plain_blob_cache_size` | `None` | The bound of the plain copies, in bytes; `None` is 256 MiB. The oldest copies go first, but not a copy that `loadBlob` gave in the last minute. |
| `embed_provider`, `embed_model`, `embed_endpoint`, `embed_request_model`, `embed_token_file`, `embed_remote`, `embed_tls_ca`, `embed_batch`, `embed_request_bytes`, `embed_concurrency`, `embed_timeout`, `embed_retries`, `embed_model_dir`, `embed_threads`, `embed_pooling`, `embed_query_prefix`, `embed_passage_prefix`, `embed_max_tokens`, `embed_dimension` | `None` each: no provider | The embedding provider of the store (ADR 0072), as the `embed-*` keys of `<zoe>` give it (see [zope.conf sections](zope-conf.md)); `embed_timeout` is in seconds, `embed_request_bytes` in bytes. The open checks them, reads their files and logs the start line of the provider under the logger `zoe.storage`, before it opens the store; it sends no request. A value out of its range and arguments that do not agree raise `ValueError`, which names the key. An endpoint off the loopback without `embed_remote` or without `https`, a key file or a model directory that does not read and an `https` endpoint with no certificate raise `StorageError`. `embed_provider="onnx"` needs a wheel built with the feature `onnx` (see [The ONNX provider](../guide/install.md#the-onnx-provider)); the default wheel raises `ValueError`, which names the feature. |
| `vector_backend` | `None`: `"builtin"` | The backend of the vector indexes of the store (ADR 0073). `"qdrant"` is a backend of `zoe serve` only: it raises `ValueError`, which names `zoe serve`. |
| `vector_memory` | `None`: 2 GiB | The most memory of the vector indexes of the store, in bytes, more than 0. An index that does not fit does not load, and its searches fail with `unavailable`. |
| `vector_graph_rows` | `None`: 20,000 | The rows below which a vector index has no graph, so that each search is exact. `0` gives each index a graph. |

`zoe.Storage` is `zoe.storage.Storage`, a subclass of the extension class `zoe._zoe.Storage` and of ZODB's `ConflictResolvingStorage`. It implements `IBlobStorageRestoreable`, `IStorageCurrentRecordIteration`, `IStorageIteration`, `IStorageUndoable` and `IExternalGC`, and the interfaces that they extend: `IStorage`, `IBlobStorage` and `IStorageRestoreable`. [The methods of the interfaces](#the-methods-of-the-interfaces) gives the rules of their methods. Its methods beyond these interfaces:

| Method | What it does |
| --- | --- |
| `sequence(name)` | Return the sequence `name` of the store. Its `next()` gives an `int`, from 1, unique and strictly increasing per store and per name, and consecutive across the threads of one open storage. It is not part of a transaction, so an abort does not give the value back. Each reopen can skip up to 100 values. |
| `kv_supported()` | Return `True`: a `zoe.Storage` has KV namespaces (ADR 0043). |
| `catalog_query(catalog, tid, plan, overlay=None)` | Answer a catalog query from the catalog mirror of the store (ADR 0059, section 9). `catalog` is the 8 bytes of the oid of the `Catalog` object, `tid` the 8 bytes of the end of the snapshot, exclusive as the tid of `loadBefore`, and `plan` a dict in the form of section 8. `overlay` is `None`, or the transaction overlay: a list of `(oid, pickle)` pairs of bytes, the records that the transaction changed and did not commit, a new object with a provisional oid (the high bit set); the mirror reads them over the version at `tid`, for this query only, and a record that it cannot read gives the reason `overlay`. Return a dict: `r`, the rids as a list of ints, `n`, the length of the lazy result, `a`, `actual_result_count`, `rows` and `paths`; or `f`, the reason of a fallback, and `why`. When the plan names the columns `cols` and the count `rn`, `rows` is a sequence that holds, for each of the first `rn` rids of `r`, the tuple of the cells of these columns as the unpickler makes them from `data` (`Missing.Value`, a `DateTime`, a `Message`, a tuple, a dict, or a plain value), or `None` when the brain of the rid must come from `data`; it makes the Python values of a row when the row is read. `paths` holds the path of each. Without `cols`, both are `None`. A plan or an overlay of another form raises `ValueError`; a key or a kind of clause that the mirror does not know gives the reason `plan`, and so does a clause whose kind does not read the class of its index. An encrypted store has no text index: a plan with a text clause gives the reason `unsupported`. The call releases the GIL. |
| `catalog_supported()` | Return `True`: a `zoe.Storage` serves `catalog_query`. |
| `text_set(catalog, index, rid, language, text, before, transaction)`, `text_unindex(catalog, index, rid, before, transaction)`, `text_clear(catalog, index, transaction)` | Stage a text delta, an unindex or a clear delta of the text index `index` of the catalog `catalog` in `transaction` (ADR 0060, section 8). `catalog` and `before` are 8 bytes; `before` is the snapshot of the transaction, exclusive. `rid` is an int in the signed 32-bit range. The vote checks each text delta. A bad index id, language or rid raises `ValueError`; a delta over a limit raises `StorageError`; two transactions that write one document with different texts raise `ConflictError` in the vote of the second, with the oid of the catalog; a damaged text delta of the store raises `StorageSystemError`. |
| `text_query(catalog, tid, clause, filter=None)` | Answer a text clause, a dict in the form of ADR 0060, section 12, without `k`, on the text index of `catalog`, as of the snapshot that ends before `tid`. `filter` is `None` or the rids of the result set. Return a dict: `tid`, `r`, every hit in the filter in rid order, and `sc`, the integer score of each. `unavailable` and `too_large` raise `zoe.storage.Unavailable`, `packed` and `cleared` raise `ReadConflictError`, `corrupt` raises `StorageSystemError`. A clause of another form raises `ValueError`. A text clause in a plan of `catalog_query` raises the same errors, and its reply gets `sc` when the plan has no sort. An encrypted store has no text index: the call raises `ZODB.POSException.Unsupported`. The call releases the GIL. |
| `text_info(catalog, index, tid, rid=None)` | Return a dict: `tid`, `docs`, the documents of the index at the snapshot, `words`, the distinct words of the index at its tid, and `lang` and `text`, the live text of `rid` at the snapshot, or `None`. The errors raise as for `text_query`. |
| `text_supported()` | Return `True`: a `zoe.Storage` serves the text calls. |
| `derivation_put(oid, tid, kind, name, value, keep=None)` | Put `value` under `(oid, tid, kind, name)`, outside any transaction (ADR 0064). `oid` and `tid` are 8 bytes, `kind` a str, `name` and `value` bytes. `keep` is the retention of the kind in seconds, or `None`: the put also removes the values of `oid` and `kind` that are dead for more than `keep` seconds. The store does not keep it: give the same `keep` at each put of a kind. The put takes no lock, sends no invalidation and makes no vote fail. A record that the store does not hold, or holds as a deletion, raises `ValueError`, and so do a kind that is not 1 to 255 bytes, a name that is not UTF-8 text of 0 to 255 bytes, a value of more than 16 MiB and a negative `keep`. A `keep` that is a bool or not an int raises `TypeError`. On a fork, the reads fall through to the base, and the writes go to the fork. |
| `derivation_get(oid, tid, kind, name)` | Return the value as bytes, or `None`. A damaged value raises `zoe.storage.CorruptDerivation`. |
| `derivation_list(oid, kind)` | Return the values of `oid` and `kind`, of all its records: a list of `(tid, name, length)`, newest tid first, at most 1,000. |
| `derivation_delete(oid, tid, kind, name)` | Remove a value. |
| `derivation_drop(kind, limit=1000)` | Remove at most `limit` values of `kind` in the whole store, and return the number removed. Call it again until it returns 0. A negative `limit` raises `ValueError`. The derivation calls release the GIL. |
| `derivations_supported()` | Return `True`: a `zoe.Storage` has derivations. |
| `outbox_put(topic, payload, transaction)` | Stage the message `payload`, bytes of at most 1 MiB, on `topic` in `transaction` (ADR 0064). The message commits or aborts with the transaction. `topic` is the bytes of UTF-8 text of 1 to 255 bytes. A transaction stages at most 1,000 messages and 1 MiB of payloads in all: the message past either bound raises `StorageError` and stages nothing. Through the native client, the vote raises it. A bad topic raises `ValueError`. A read-only storage raises `ReadOnlyError`. The outbox of a fork is its own, and starts empty. |
| `outbox_subscribe(topic, consumer)` | Subscribe the consumer `consumer` of `topic`, and return its position, 8 bytes: the last commit for a new consumer, its position for a live one. A dropped consumer becomes live again at the last commit, with a warning under the logger `zoe.storage`. |
| `outbox_read(topic, consumer, after=None, limit=1000)` | Return the messages after `after`, a tid, or after the position: a list of `(tid, index, payload)`, in commit order, in whole transactions only: the messages of the first transaction whole, also when they pass `limit`, then the messages of each next transaction while the count stays at or below `limit` (at most 1,000) and the payloads at or below 1 MiB. It moves no position. An unknown consumer and a `limit` below 1 raise `ValueError`, and a dropped consumer `zoe.storage.ConsumerDropped`. A damaged message or consumer row raises `StorageSystemError`, never an absent message. |
| `outbox_acknowledge(topic, consumer, tid)` | Move the position to `tid`, never back, and return the position. The position is durable when the call returns. A `tid` after the last commit raises `ValueError`. |
| `outbox_unsubscribe(topic, consumer)` | Remove the consumer, and return `None`. |
| `outbox_supported()` | Return `True`: a `zoe.Storage` has the outbox. |
| `keep_revision(oid, tid, owner, transaction)` | Mark the revision of `oid` at `tid` for `owner` in `transaction`, so that no pack removes it (ADR 0066, section 7). `oid` is 8 bytes, `tid` 8 bytes or `None` for the record that the transaction stores for `oid`, and `owner` a str of 1 to 255 bytes of UTF-8. The mark commits or aborts with the transaction, takes no lock and never conflicts. A pack that would remove a marked revision moves it aside: `loadSerial` and `loadBlob` still give it, `history` lists it, and no other read sees it. The mark keeps the record and its blob, nothing that the record refers to. The vote raises `POSKeyError` when the revision is not there or is a deletion, and `tpc_finish` when a pack removed it after the vote. A bad owner raises `ValueError`, another type `TypeError`, a read-only storage `ReadOnlyError`, and a fork `StorageError`. |
| `release_revision(oid, tid, owner, transaction)` | Remove the mark of `owner` on the revision of `oid` at `tid` in `transaction`. A release never fails at the vote or at the finish, also for a mark that is not there. The next pack removes a kept revision that no mark names. It refuses the calls that `keep_revision` refuses. |
| `kv_get(flavour, name, key)` | Return the last committed value of `key` in the namespace `name` of `flavour`, `"ephemeral"` or `"durable"`, or `None`. |
| `kv_scan(flavour, name, start=None, stop=None, limit=1000)` | Return the pairs `(key, value)` in the byte order of the keys, from `start` (included) to `stop` (excluded), at most `limit` and at most 1,000. The call stops after the pair that brings the keys and the values to 1 MiB, so only an empty list is the end of the range: call again with a `start` after the last key, as `zoe.kv.scan_all` does. A `limit` below 1 raises `ValueError`. |
| `kv_generation(name)` | Return the generation of the durable namespace `name`: the 8 bytes of the tid of the last commit that wrote it, 8 zero bytes before the first one. |
| `kv_set(flavour, name, key, value, ttl, transaction)` | Stage a write in `transaction`, with the rules of `store`. The value counts in `max_record_size`, and the key of its row and the value count in `max_transaction_size` and `staging_memory`. `key` and `value` are bytes. An ephemeral key needs `ttl`, an int or a float of seconds, more than 0 and at most 2^32 - 1. A durable key takes `None`. A bad flavour, name or key and a `ttl` out of its range raise `ValueError`. A `ttl` that is a bool or not a number, and a key or a value that is not bytes, raise `TypeError`. |
| `kv_delete(flavour, name, key, transaction)` | Stage a delete in `transaction`, with the rules of `kv_set`. |
| `lock_intent(oids, owner=None)` | Take the early write-intent lock of each oid, in ascending order, and return their current serials. `None` is the owner of the storage. An oid at or below one that the owner holds raises `StorageTransactionError`, and the call takes no lock. A wait past the lock timeout raises `ConflictError`. |
| `unlock_intent(owner=None)` | Release every early write-intent lock of the owner. |
| `new_intent_owner()` | Return a new owner of early write-intent locks. |
| `bind_intent_owner(owner)` | Make `owner` the owner of the intent locks that the next `tpc_begin` of the calling thread adopts. `None` gives the default owner back. |
| `fork(path, *, durable=True)` | Make a fork of the store at its last transaction in the new folder `path`, and return the storage of the fork, of the class of the storage (ADR 0063). The fork reads this store as of its last transaction, and writes only in `path`. While the fork is open, a pack of this store stops at the fork tid. With `durable=False`, the fork syncs no file: use it for a fork that a test throws away. The fork of an encrypted storage takes the `plain_blob_dir` of the storage, and makes a plain blob directory of its own there. See [Forks](../guide/forks.md). |
| `cleanup()` | Close the storage and remove the store directory and the blob directory, as `cleanup` of FileStorage does. |

Use `zoe.kv.Namespace` for the KV namespaces in an application: it joins the transaction of a connection.

`undo` takes the `id` of an entry of `undoLog`, the base64 text of a tid as in FileStorage, or the 8 bytes of the tid. An entry of `undoLog` and of `undoInfo` has the keys `id`, `time`, `user_name`, `size` and `description`, then the keys of the extension of the transaction, which replace a key of the same name. `size` is the length of the record that FileStorage writes for the same transaction in a `Data.fs`, without its last 8 bytes. A blob file, a text delta, a namespace write, a message and a mark add nothing to it. `zoe.Storage` and each client of `zoe serve` give one transaction the same `size`. It differs from FileStorage in two cases:

- the `size` of an undo is larger, because ZOE stores whole pickles where FileStorage writes back pointers;
- the `size` of a transaction with an extension that a client commits through `zoe serve` can be some bytes smaller, because the server pickles the extension itself.

The read of `size` reads each record of the transaction. So a caller that lists every transaction reads every record since the last pack: the service `@transactions` of plone.restapi does it twice for each request. Through `zoe serve`, such a call holds a thread of the read pool while it reads. A record that fails its checksum fails the call with `StorageSystemError`.

The open installs handlers of SIGTERM and SIGHUP that close the stores of the process, each only when the action of the signal is the default (ADR 0031).

A fork folder opens as any store folder, read-only too. A `pack` of a fork packs what the fork wrote, and never removes a record of its base.

An encrypted store opens only with its key. A missing key, a wrong key, a key for a plain store and a source that gives no key raise `zoe.EncryptionKeyError`. An encrypted store seals its blob files, and gives ZODB its blobs in the plain blob directory of `plain_blob_dir`.

`storeBlob` moves the file into `temporaryDirectory()` with ZODB's `rename_or_copy_blob`, as ZODB's blob storages do: by rename, else by a copy that it logs on the logger `ZODB.blob.copied`. `close` aborts the open transactions. A call in progress keeps the store open until it returns. `loadBlob`, `openCommittedBlobFile` and `temporaryDirectory` work after `close`, as on ZODB's blob storages, because they read only the blob directory. `len()` of a closed storage gives 0, and `getName`, `sortKey`, `isReadOnly`, `getSize` and the calls whose name ends with `_supported` still answer. A call with a transaction that began before `close` raises `StorageTransactionError`, and its `tpc_abort` does nothing. Every other call raises `StorageError`. On an encrypted store, `loadBlob` of a closed storage gives a plain copy that the plain blob directory holds, the copy of a blob that the storage stored or loaded included, and raises `StorageError` without one.

### The methods of the interfaces

The methods do what ZODB's interfaces say. This table gives the rules that the interfaces leave open, and the differences from FileStorage.

| Method | Rule |
| --- | --- |
| `pack(pack_time, referencesf)` | `pack_time` becomes a tid as in FileStorage. The pack runs online: other threads read and commit, and it holds no GIL. The store reads the references in the pickles, so the pack never calls `referencesf`. A record that fails its checksum or that the pack cannot read stops it with `StorageSystemError`, whose text starts with "pack stopped" and names the record. |
| `len()` | The object count of the store: each oid with a record, a deletion included, as the `len()` of FileStorage (ADR 0033). |
| `getSize()` | The size of the files that are directly in the store directory, in bytes. The files of its subdirectories, such as `blobs/`, do not count. |
| `supportsUndo()` | Return `True`. |
| `undo(transaction_id, transaction)` | Undo the transaction `transaction_id` through the merge tiers. A transaction at or before the last pack, one that the store does not have, and a later change that does not merge raise `UndoError`. |
| `undoLog`, `undoInfo` | Each entry has the keys of FileStorage, `size` included: the length of the record that FileStorage writes for the same transaction. |
| `tpc_vote(transaction)` | Lock the objects, and return the oids whose conflicts it resolved. Tiers 1 and 2 run in the core. `tryToResolveConflict` runs `_p_resolveConflict` for the other conflicts, in this process, with the locks held. |
| `deleteObject(oid, oldserial, transaction)` | Stage a deletion. The vote checks `oldserial` as for `store`, and never resolves a stale one. After the commit, `load` raises `POSKeyError`. `loadBefore`, `loadSerial` and `loadBlob` read the older records until a pack removes them. An oid without a record, with an `oldserial` of zero, commits a deletion, where FileStorage raises `POSKeyError`. |
| `storeBlob` | A file of the store raises `StorageTransactionError` before it moves. A call that the store refuses puts the file back in its place. An encrypted store copies the file into a sealed blob file. |
| `loadBlob(oid, serial)` | Raise `POSKeyError` when the transaction wrote no blob for the object, and when the blob file is missing. |
| `tpc_begin(transaction, tid, status)` | With a `tid`, begin a restore transaction. `status` is `" "`, or `"p"` for a transaction at or before the last pack of its storage; another one raises `StorageTransactionError`. The commit of a transaction with `"p"` raises the pack watermark to its tid. |
| `iterator(start=None, stop=None)` | Give `"p"` as the status of a transaction at or before the pack watermark, and `" "` after it. The iterator reads one transaction at a time, so its memory does not grow with the range. Its records have `data_txn` `None`. |
| `copyTransactionsFrom(other)` | Copy each transaction with its tid. The pack watermark rises once, at the end or after an error, to the last transaction with `"p"` that the call copied. So the copy refuses the undos that its source refuses. Do not pack the storage during the copy. |
| `record_iternext(next=None)` | Raise `ValueError` past the last object, as FileStorage does. |

There is no `tpc_transaction`: it belongs to ZEO's `IServeable`, and a storage runs many transactions at the same time.

## `zoe.fork`

```python
zoe.fork(base, path, *, at=None, base_blob_dir=None)
```

Make a fork of the closed store in the folder `base`, in the new folder `path`, and return the fork tid as 8 bytes (ADR 0063). The fork tid is the newest tid of the base at or before `at`, 8 bytes, or the last tid of the base. `base_blob_dir` is the blob directory of the base when it is not `blobs` in `base`. A folder `path` that holds a file raises `OSError`. A missing base, a base that a writer holds, a base packed after the fork tid and an `at` before the first transaction of the base raise `StorageError`, and the call writes nothing. It is `zoe fork` of the command line (see [Forks](../guide/forks.md)). The key of an encrypted base comes from `ZOE_ENCRYPTION_KEY_FILE`, `ZOE_ENCRYPTION_KEY_COMMAND` or `ZOE_ENCRYPTION_KEY`, and the fork is encrypted with a data key of its own.

## `zoe.WrongThread`

A subclass of `StorageTransactionError`. Only the thread that calls `tpc_begin` can stage in the transaction and vote: `store`, `deleteObject`, `undo`, `restore`, `storeBlob`, `restoreBlob`, `checkCurrentSerialInTransaction`, `tpc_vote`, and each call that stages a write of a KV namespace, of the text index, of the outbox or of a mark. Another thread gets `WrongThread`, and the call changes nothing. Any thread can call `tpc_finish` and `tpc_abort`.

## `zoe.EncryptionKeyError`

A subclass of `StorageError`, in `zoe.storage` (ADR 0065). The open of `zoe.Storage` raises it when the store is encrypted and no key was given, when a key was given for a plain store, when the key is not the key of the store, and when the source of the key fails: a file that does not read, a command that fails, runs more than 30 seconds or prints no key, two sources. The text gives the key ids and names the source, never a key.

## `zoe.storage.Unavailable`

A subclass of `StorageError`. The text index of a catalog cannot answer a text query: the catalog has no text index, its index failed and waits for its next try, its open or a rebuild runs past `catalog-wait`, or a reply or the staged texts pass the cap of a call (ADR 0060). `text_query`, `text_info` and `catalog_query` with a text clause raise it, on `zoe.Storage` and on `zoe.zeo.ClientStorage`.

## `zoe.zeo`

| Name | What it is |
| --- | --- |
| `ClientStorage(*args, native=None, early_locks=False, early_lock_classes=None, **kw)` | A subclass of `ZEO.ClientStorage.ClientStorage`, with the same arguments. `<zoeclient>` opens it. By default, the native client of the Rust crate `zoe-client` runs inside. `native=False` keeps the asyncio client of ZEO. A subclass of `ClientStorage` keeps the asyncio client of ZEO, and `native=True` on it raises `TypeError`. `early_locks=True` needs the native client. The instance keeps the key `native-reader` of `<zoeclient>` as `native_reader`, `True` by default. Both modes take `read_sets` and `read_sets_limit`, as `zoe.Storage` does, and read `ZOE_READ_SETS` and `ZOE_READ_SETS_LIMIT` when they are not given; a read-only client sends no read set. |
| `ClientStorage.sequence(name)` | The sequence `name` of the store, a `Sequence`. It needs a server that accepted the extension `sequences`. |
| `ClientStorage.kv_supported()`, `kv_get`, `kv_scan`, `kv_generation`, `kv_set`, `kv_delete` | The KV namespaces of the store, as on `zoe.Storage`. They need a server that accepted the extension `kv`. Without it, each raises `ZODB.POSException.Unsupported`, and `kv_supported()` returns `False`. |
| `ClientStorage.catalog_query(catalog, tid, plan, overlay=None)` | The native mode only: a catalog query of the catalog mirror of `zoe serve`, through the extension `catalog_query` (ADR 0059, section 9), with the arguments and the reply of `zoe.Storage.catalog_query`, the transaction overlay included. `rows` keeps the msgpack of each row until the row is read. A plan or an overlay of another form raises `ValueError`, and the connection stays open. Without the extension, it raises `ZODB.POSException.Unsupported`. The asyncio mode has no such method. |
| `ClientStorage.catalog_supported()` | The native mode only: return `True` when the server accepted the extension `catalog_query`. While the client has no server, it returns the answer of the last server. |
| `ClientStorage.text_set`, `text_unindex`, `text_clear`, `text_query`, `text_info` | The native mode only: the text calls of `zoe.Storage` through the extension `text` of `zoe serve` (ADR 0060), with the same arguments, replies and errors. The server reports an error of a delta at the vote. Without the extension, they raise `ZODB.POSException.Unsupported`. The asyncio mode has none. |
| `ClientStorage.text_supported()` | The native mode only: return `True` when the server accepted the extension `text`. |
| `ClientStorage.derivation_put`, `derivation_get`, `derivation_list`, `derivation_delete`, `derivation_drop` | The derivations of `zoe.Storage` through the extension `derivations` of `zoe serve` (ADR 0064), with the same arguments, replies and errors. The client caches no value. Without the extension, they raise `ZODB.POSException.Unsupported`. In the asyncio mode, they always raise `Unsupported`. |
| `ClientStorage.derivations_supported()` | Return `True` when the server accepted the extension `derivations`; `False` in the asyncio mode. While the client has no server, it returns the answer of the last server. |
| `ClientStorage.outbox_put`, `outbox_subscribe`, `outbox_read`, `outbox_acknowledge`, `outbox_unsubscribe` | The native mode only: the outbox of `zoe.Storage` through the extension `outbox` of `zoe serve` (ADR 0064), with the same arguments, replies and errors. A read gives only the commits that the server published. |
| `ClientStorage.outbox_supported()` | Return `True` when the server accepted the extension `outbox`; `False` in the asyncio mode, whose outbox methods raise `Unsupported`. |
| `ClientStorage.keep_revision`, `release_revision` | The native mode only: the marks of `zoe.Storage` through the extension `marks` of `zoe serve` (ADR 0066, section 7), with the same arguments. An owner that is not a str raises `TypeError` at the call; the other errors come at the vote, `ValueError` of a bad owner included. Without the extension, and in the asyncio mode, they raise `ZODB.POSException.Unsupported`. |
| `Sequence(storage, name)` | A named counter of the store of a `ClientStorage`. `next()` returns the next value. Without the extension `sequences`, `next()` raises `Unsupported`. |
| `EXTENSIONS` | The extensions that each connection declares: `sequences`, `lock_intent`, `kv`, and `trace_context` when the package `opentelemetry` is installed. The native client also declares `server_writes`, `catalog_query`, `text`, `derivations`, `outbox` and `marks`. |

The native client speaks only the msgpack protocol `M5`. A stock ZEO server needs `msgpack true`. When the caller gives no `native` and the open with `wait` finds a stock ZEO server that speaks only `Z5`, the instance takes the asyncio client of ZEO and logs a warning.

### The native client

The native client takes the arguments of `ZEO.ClientStorage` with the meaning that ZEO gives them. These arguments have a rule of their own:

| Argument | Default | Value |
| --- | --- | --- |
| `addr` | necessary | A `(host, port)` tuple, the path of a unix domain socket as a str, a port of `127.0.0.1` as an `int`, or a list of tuples and paths. An empty host is `127.0.0.1`. The client connects to all of them at once, keeps the first server that registers, and closes the other connections. While one address does not answer, it tries the addresses that refused it again. |
| `read_only_fallback` | `False` | With `True`, the client takes a writable server before a read-only one. It takes a read-only server only when every other address ended, so an address that never answers delays the open by 5 seconds, or until the end of `wait_timeout` when it comes first. On a read-only server, it tries a writable one every `disconnect_poll` seconds, and moves to the first one that registers. |
| `wait` | `True` | With `True`, the open waits for a server and for the verification of the cache file. With `False`, it returns at once, and the client connects in the background. |
| `wait_timeout` | `None`: 30 | The longest wait for a server, in seconds, at the open and before a call. |
| `disconnect_poll` | `None`: 1 | The time between two attempts to connect again, in seconds. The first attempt comes at once after the loss. After the client refused a server that is behind it, the next attempt comes after 9 seconds, or after `disconnect_poll` when it is longer. A negative number raises `ValueError`. `<zoeclient>` has no key for it. |
| `cache_size` | 20 MiB | The size of the client cache, in bytes. `0` turns the cache off. A size from 1 to 7 raises `ValueError`. |
| `client`, `var` | `None` | With `client`, the client cache is the file `<client>-<storage>.zoec` in the directory `var`, the current directory by default, and a later open finds its entries. Without `client` and `cache`, the cache is in memory. |
| `cache` | `None` | The path of the cache file, as a str. The end `.zec` becomes `.zoec`, and a path without either end gets `.zoec`. A cache object raises `Unsupported`. |
| `ssl`, `ssl_server_hostname` | `None` | An `ssl` context raises `Unsupported`, because it does not give back its files. The TLS comes from the `<ssl>` section of `<zoeclient>` (see [zope.conf sections](zope-conf.md#ssl)). `ssl_server_hostname` wins over the `server-hostname` of that section. |
| `blob_dir`, `shared_blob_dir` | `None`, `False` | The directory of the blobs. With `shared_blob_dir` false, it is a blob cache in the layout of ZEO: `loadBlob` downloads a blob that it does not hold, and `blob_cache_size` and `blob_cache_size_check` prune it as in ZEO. With `shared_blob_dir` true, the client and the server share it: `storeBlob` sends the name of the file, `loadBlob` raises `POSKeyError` when the file is not there, and `zoe serve` needs `--shared-blob-dir`. |
| `client_label` | `None` | The name of the client in the log lines and the admin calls of `zoe serve`. Each connection sends it. |
| `server_sync` | `False` | With `True`, `sync()` asks the server. |
| `min_disconnect_poll`, `max_disconnect_poll`, `drop_cache_rather_verify`, `credentials`, `username`, `password`, `realm` | as in ZEO | They change nothing, as in ZEO 6. |

These calls have a rule of their own:

| Call | What it does |
| --- | --- |
| `tpc_begin` | Up to 64 transactions of a client run at once, each on a connection of its own. One more waits for a free connection. |
| `tpc_vote` | Resolve the conflicts that the server lists with `tryToResolveConflict`, for at most nine rounds, and return the oids that the server or the client resolved, or `None`. A conflict that stays after the ninth round raises `ConflictError`. An error of the resolution raises as it is, and leaves the transaction to `tpc_abort`. |
| `lastTransaction()` | Return the last tid whose invalidations the DB got, or whose `tpc_finish` ran its callback. |
| `prefetch(oids, tid)` | Load into the client cache each oid that it does not hold for `tid`, and return before the replies. Without a cache, load nothing. |
| `sync()` | Without `server_sync`, do nothing. With it, return when the DB got each commit that the server published before its reply. |
| `new_addr(addr)` | Give the addresses of the next attempt to connect. The client keeps its server until it loses it. |
| `len()`, `getSize()` | Return the number of objects and the size that the server sent last. |
| `iterator()` | After the loss of the server, the next step of the iterator raises `ClientDisconnected`, and the next step of an iterator of the records of one transaction `KeyError`. |

The errors:

| Error | When |
| --- | --- |
| `ZEO.Exceptions.ClientDisconnected` | No server opened inside `wait_timeout`, or the client lost its server. A failed check of TLS and a server that does not speak `M5` count as failed connections. When the server speaks `Z5`, the text names `msgpack true` and `native=False`. |
| `ZODB.POSException.Unsupported` | An `ssl` context, a `password-function`, a cache object, or a call whose extension the server did not accept. |
| `ValueError` | The cache file is not a cache file of ZOE, and the open changes nothing in it. A file of TLS does not read, `authenticate` or the system has no CA certificate, or `check-hostname` has no name to check on a unix domain socket. The storage name has more than 256 bytes, with a cache file. |
| `zc.lockfile.LockError` | Another open, in this process or another, holds the cache file. |
| `RuntimeError` | A child of `os.fork()` calls a client of its parent. Open a client in each child. |

The client logs the events of its connection as ZEO does, under the loggers `ZEO.ClientStorage` and `ZEO.asyncio.client`. A refused server and a dropped cache are critical. When the server does not keep the commits after the cache, the client notifies the event `StaleCache` of ZEO, then drops the cache. The logger `zoe.zeo` gets the fall back to the client of ZEO, the early locks that the server does not take, and the errors of the invalidations.

#### A client without a server

A client loses its server when the connection closes. A host that loses its power closes nothing, so the client checks a TCP connection itself: it ends within 5 seconds after the host died, idle or while a call waits. A server that is slow and answers keeps its client. The client then tries all its addresses at once. An address that does not answer fails after 5 seconds. [The server](protocol.md#a-host-that-dies) uses the same bounds, and the page gives the cases in which the end comes later.

A load that the client cache answers needs no server. The other calls of the server wait for one, at most `wait_timeout` seconds, then raise `ClientDisconnected`. `tpc_begin` and `prefetch` do not wait: they raise at once.

A transaction that began before the loss raises `ClientDisconnected` at its next step, and leaves no lock on the server. A call outside a transaction that loses its server raises it too, or runs once more:

| Call | The client has no server | The client already has a server again, as after the move from a read-only server to a writable one |
| --- | --- | --- |
| `load`, `loadSerial`, `new_oid`, `sync` with `server_sync`, the `next()` of a `Sequence`, `kv_get`, `kv_scan`, `kv_generation`, `catalog_query`, `text_query`, `text_info`, `derivation_put`, `derivation_get`, `derivation_list`, `derivation_delete`, `outbox_subscribe`, `outbox_read`, `outbox_acknowledge`, `outbox_unsubscribe` | waits for a server and runs once more | runs once more |
| `loadBefore`, `derivation_drop`, `lock_intent` | waits for a server and runs once more | raises |
| the others, such as `history`, `undoLog`, `pack` and `loadBlob` | raises | raises |

A call runs once more only when a second run does no harm. A second run of `new_oid` can waste oids, and one of the `next()` of a `Sequence` can skip a value: neither gives one twice. `lock_intent` takes locks on the server, and `loadBefore` raises an error of a connected client at once, so both run once more only while the client has no server.

#### Differences from the client of ZEO

| Case | The native client | The client of ZEO |
| --- | --- | --- |
| The loss of the server | calls `invalidateCache()` of the DB at the loss | calls it at each connection |
| A reconnect with an empty cache | verifies as with a full one, so the DB gets the oids that changed | gives the DB no oid |
| `disconnect_poll` | is the time between two attempts | ignores it |
| A cache file, at the first connection, that is ahead of the server or whose verification fails | drops the entries of the file: the DB has no state yet | refuses the server and tries again |
| A conflict that stays after nine rounds of resolution in `tpc_vote` | raises `ConflictError` | goes on to `tpc_finish` |
| `restore` | ends the cache entry of its oid | leaves its cache as it is |

## `zoe.kv`

`Namespace(connection, flavour, name)` is the namespace `name` of `flavour`, `"ephemeral"` or `"durable"`, of the store of the database of `connection`. The store is a `zoe.Storage`, a `zoe.zeo.ClientStorage` whose server accepted `kv`, or a `DemoStorage` whose chain of bases ends at one of them. Another storage raises `Unsupported`. A key is bytes, or a str that the namespace writes as UTF-8. A value is bytes.

| Method | What it does |
| --- | --- |
| `get(key, default=None)` | Return the value of `key`, or `default`. A write of the current transaction comes first. |
| `scan(start=None, stop=None, limit=1000)` | Return the pairs `(key, value)` in the byte order of the keys, with the writes of the current transaction, at most `limit` and at most 1,000. |
| `generation()` | Return the generation of a durable namespace: the 8 bytes of the tid of the last commit that wrote it. |
| `set(key, value, ttl=None)` | Write `value` in the current transaction. An ephemeral key needs `ttl`, in seconds. A durable key takes none. |
| `delete(key)` | Delete `key` in the current transaction. |

The namespaces keep no history: a read gives the last committed value, not the value at the snapshot of the connection. The writes commit with the objects of the transaction, and an abort drops them. The rollback of a savepoint drops the writes after it. In a transaction that changes no object, the namespace commits in a storage transaction of its own. The writes on a `DemoStorage` stay in an overlay in memory, and never reach its base.

## `zoe.derivations`

The derivations of a store (ADR 0064): values of one record, under a kind and a name, that the store writes outside any transaction. Each function takes a storage: a `zoe.Storage`, or a `zoe.zeo.ClientStorage` whose server accepted `derivations`. Another storage, a `DemoStorage` too, raises `Unsupported`. A name is bytes, or a str that the module gives as UTF-8. The calls run on any thread, also during a transaction of that thread.

| Function | What it does |
| --- | --- |
| `put(storage, oid, tid, kind, name, value, keep=None)` | Put `value` under the key, with the retention `keep` in seconds, as `derivation_put` does. |
| `get(storage, oid, tid, kind, name)` | Return the value, or `None`. |
| `list(storage, oid, kind)` | Return `(tid, name, length)` of each value of `oid` and `kind`, newest tid first. |
| `delete(storage, oid, tid, kind, name)` | Remove a value. |
| `drop(storage, kind, limit=1000)` | Remove at most `limit` values of `kind`, and return the number removed. |

## `zoe.storage.CorruptDerivation`

A subclass of `StorageError`. A derivation does not read: a part fails its checksum, a part is missing, or the parts do not give the length of the value. The text names the oid, the tid, the kind and the name, never the bytes. `derivation_get` and `derivation_list` raise it, on `zoe.Storage` and on `zoe.zeo.ClientStorage`, never an absent value.

## `zoe.outbox`

The transactional outbox of a store (ADR 0064). A transaction stages messages, and the consumers of their topic get each message at least once after the commit. The storage is a `zoe.Storage`, or a `zoe.zeo.ClientStorage` whose server accepted `outbox`; another storage, a `DemoStorage` included, raises `Unsupported`. A topic and the name of a consumer are a str or the bytes of UTF-8 text, of 1 to 255 bytes.

| Name | What it does |
| --- | --- |
| `put(connection, topic, payload)` | Stage the message `payload`, bytes of at most 1 MiB, on `topic` in the current transaction of `connection`. It commits with the objects of the transaction, also in a transaction that changes no object, and an abort or the rollback of a savepoint drops it. A transaction holds at most 1,000 messages and 1 MiB of payloads in all: the commit of a transaction past either bound raises `StorageError`, and nothing of the transaction commits. |
| `Consumer(storage, topic, name)` | The consumer `name` of `topic`. `subscribe()` returns its position; `read(after=None, limit=1000)` returns `(tid, index, payload)` of the messages after its position or after `after`, in whole transactions only, so the first transaction comes whole also when it holds more than `limit` messages; `acknowledge(tid)` moves its position and returns it; `unsubscribe()` removes it. |

A consumer reads, does its work, then acknowledges the tid of the last message that it handled. After a crash it reads from its position again. A message goes when every live consumer of its topic passed it. A consumer that falls behind by more than `outbox-max-age` is dropped: its reads raise `ConsumerDropped` until it subscribes again.

## `zoe.storage.ConsumerDropped`

A subclass of `StorageError`. The sweep dropped the consumer, because the oldest message after its position is older than `outbox-max-age`. The text names the topic and the consumer. `outbox_read` and `outbox_acknowledge` raise it, of `zoe.Storage` and of the native client, until `outbox_subscribe` makes the consumer live again at the last commit.

## `zoe.policy`

The merge policy of a store (ADR 0046) is the persistent object `root['zoe.merge_policy']`. It holds plain values only, so the core reads it in Rust, in-process and in `zoe serve`.

| Name | What it is |
| --- | --- |
| `MergePolicy` | The persistent class of the policy. Write it with `install`. |
| `validate(policy)` | Return a copy of `policy` with plain values only, or raise `ValueError` when it breaks the rules of a policy. |
| `install(connection, policy)` | Write `policy` as the merge policy of the database of `connection`, in its current transaction. Return its new version. |
| `read(connection)` | Return the merge policy as a dict, with its `version`, or `None`. |
| `NAME` | `"zoe.merge_policy"`, the key of the policy in the root. |
| `MODES` | `("on", "shadow", "off")`. |
| `STRATEGIES` | `("strict", "lww", "max", "sum", "union", "append", "keys")`: what tier 2 does with a field that both sides changed to different values (ADR 0046, sections 4 and 11). `strict` refuses. `lww` takes the value of the transaction that votes, and refuses in an undo. `max` takes the greater value, and compares two `DateTime`s by their time. `sum` adds the two changes of an int. `union`, for lists, tuples and sets, keeps the old items that neither side removed, then adds the new items of both sides, each once. `append`, for three lists or three tuples, puts the new items after the committed value when the old value is a prefix of both, else it refuses. `keys` merges three dicts key by key: a key that one side changed, added or deleted takes that change, and two different changes of one key refuse. The keys are strs, ints, bytes or tuples of those. A value that `max`, `sum`, `union` or `keys` does not take gives no answer. |
| `SWITCHES` | `("structural_merges", "posting_dicts", "split_merges", "folder_orders")`, the switches of the policy. |
| `ORDER_CLASS` | `"persistent.list.PersistentList"`, the class of the order of a folder of plone.folder. |
| `ENTRY_KEYS` | `("tier1", "tier2", "default", "fields", "coupled", "blocked", "options")`, the keys of the entry of a class. |
| `OPTIONS` | `{"append": ("state",)}`, the options of each strategy. With `{"append": {"state": KEY}}`, `append` refuses when an item that the committed side added holds another value under KEY than the last old item. An item without KEY, or an old value without items, gives no answer (ADR 0046, section 12). |

A policy is a dict with the key `classes` and, as switches, `structural_merges`, `posting_dicts`, `split_merges` and `folder_orders`. A switch of the policy wins over the key of the same name of the store. `split_merges` and `folder_orders` are off without the switch. While `folder_orders` is not `off`, `validate` and `install` raise `ValueError` for an entry that gives `ORDER_CLASS` a `tier2` other than `off`.

The [resolution log](zope-conf.md#zoe) tells what these two switches do. A line of the split merge (ADR 0048) has the field `split`, its rule: 1, 2 or 3. A line of the order merge (ADR 0052) has the field `order`: `list` for the order of a folder, `pos` for a record of its positions. Two lines of the split merge have the outcome `undecided` and a reason:

- `split` 1: the vote failed with `ReadConflictError` on a node of a BTree that rule 1 did not let through. In shadow mode, the field `shadow` holds the reason of rule 1.
- `split` 3, in mode `on` only: another transaction has the lock of a bucket that rule 3 must write. The vote goes on as without the rule.

### The modes that the sites of a database share

`update_policy` of `zoe.plone.merges` writes the policy at the import of each profile that holds a `zoe-merge-policy.json` (see the [guide](../guide/plone.md#the-merge-policy)), and then at each change of a Dexterity type of the site. The sites of a database share four modes: the switches `folder_orders` and `split_merges`, and the `tier2` of the classes `plone.app.contenttypes.content.Folder` and `Products.CMFPlone.Portal.PloneSite`. The profile `zoe.plone:default` asks for `on` for the four. Every other switch takes the value of the last update that gives one.

- The database keeps the latest mode that each site asked for, by the path of the site, in `root['zoe.plone.folder_orders']`, `root['zoe.plone.split_merges']` and `root['zoe.plone.tier2:CLASS']`. The policy takes the lowest: `off`, then `shadow`, then `on`. So an `off` of one site stays when another site imports the profile.
- A site whose overrides remove one of the two classes with `null` asks for `off`. A site that imports `zoe.plone:uninstall` asks for `off` for the four modes.
- Each update of a site that asks for a higher mode than another site logs one warning for each such mode. The warnings end when the other site raises its mode or is removed. An import of `zoe.plone:default` on that site raises it, unless a later profile of the site asks for less. An update drops the modes of a site that is gone (ADR 0052, section 6).
- To set a mode for the whole database, put it in the overrides of a site. A mode that `zoe.policy.install` writes lasts until the next update, which puts the lowest mode of the sites back. When this raises a mode that no site asked for, the update logs a warning with the name and the replaced mode. When a site raised the lowest mode, it logs at INFO.

The mode of tier 1 for a class is the `tier1` of its entry, else `structural-merge-class`, else the `structural_merges` of the policy, else `structural-merges`. A class whose entry has `"blocked": True` never merges in tier 2. A policy that does not read counts as no policy, with one warning for each serial of it. A policy that sets a shadow mode on a store without `resolution-log` gives one warning for that version.

## `zoe.zodb`

| Name | What it is |
| --- | --- |
| `LockingConnection` | A ZODB `Connection` that takes the early write-intent locks of the hot classes of its storage. |
| `hot_classes(early_locks, classes)` | Return the hot classes of a storage, as a frozenset of `module.name`, or `None` when `early_locks` is false. |
| `install()` | Put the methods of `LockingConnection` on `ZODB.Connection.Connection`, once per process. A storage with early locks calls it at its open. |
| `READ_SET` | `"zoe.read_set"`, the key of the read set in the transaction extension (ADR 0068): 8 bytes of an oid and 8 bytes of its serial for each pair, in oid order. |
| `ReadSetConnection` | A ZODB `Connection` that sends the read set of a sampled transaction to its storage, in a copy of the extension of the transaction. |
| `install_read_sets()` | Put the methods of `ReadSetConnection` on `ZODB.Connection.Connection`, once per process. A storage with `read_sets` above 0 calls it at its open. |

## `zoe.replay`

| Name | What it is |
| --- | --- |
| `vote(fork, line, script=None)` | The vote of `zoe replay --python` (ADR 0068, section 5). Open the fork in the directory `fork` with the modes of the record `line`, one line of a conflict log, store the transaction of the record on a ZODB database, vote with the resolver of ZODB and abort. Run the Python file `script` before the abort, with the globals `db`, `record` and `raised`. Return the raised conflict as `(error, oid, class_name, serials)`, or `None` when the vote passed. The console script `zoe` calls it; a site does not. |

## `zoe.reader`

The reader of ZOE decodes a ZODB record in Rust, in place of ZODB's `ObjectReader`, with the same state for every object (ADR 0057). A record that its Rust path does not decode goes to `ObjectReader` whole.

| Name | What it is |
| --- | --- |
| `Reader(conn, cache, factory)` | ZODB's `ObjectReader` with `setGhostState` and `getState` in Rust. |
| `Connection` | ZODB's `Connection` with a `Reader`. |
| `install(db)` | Make each new connection of `db` a `Connection`, when `db.klass` is ZODB's `Connection`, and give a `Reader` to each connection that `db` already has. It gives nothing when `db.storage.native_reader` is false. `zoe.plone` calls it at the start of Zope for a main database on `zoe.Storage` or `zoe.zeo.ClientStorage`. |
| `counts()` | Return the counts of the readers of the process: `decoded`, the records that the Rust path decoded; `fallback`, the records that went to `ObjectReader`, by reason; `opcodes`, the opcodes that sent a record there. |

## `zoe.testing`

Test support. It needs the test extra of ZODB, and ZEO for the layers of the server.

| Name | What it is |
| --- | --- |
| `STORAGE_LAYER`, `StorageLayer` | A layer of zope.testrunner. In each test, the default storage of ZODB is a `zoe.Storage` in a new directory. |
| `fork(storage)` | Make a fork of the `zoe.Storage` `storage` at its last transaction, for a test, and return the storage of the fork, of the class of `storage` (ADR 0063, section 9). The fork syncs no file. It lives in a new folder under `zoe-forks-UID` in the temporary directory, and its close removes the folder. `storage` stays open and can commit; the fork does not see those commits. The first fork of a process removes the forks that a process which ended left. Another storage raises `TypeError`. |
| `FORK_LAYER` | A layer of zope.testrunner whose tests each run on a fork of the store of the layer. `setUp` opens a `zoe.Storage` in a new directory, `FORK_LAYER.storage`, and a database on it, `FORK_LAYER.db`: a layer above commits its fixture through `db`. In each test, the default storage of ZODB, as for `STORAGE_LAYER`, is a new fork of `storage` at its last transaction. `testTearDown` closes the forks of the test, so a test sees no commit of another test, and the store of the layer gets none. |
| `StorageTestCase` | The base class of the storage suites of ZODB. |
| `ZoeServer(path=None, args=(), env=None, log=None)` | A `zoe serve` process for a test. `ZoeServer.binary()` gives the binary: `ZOE_BINARY`, else the debug build of the repository. `start`, `stop` and `kill` drive it. As a context manager, it starts the server and kills it at the end. |
| `ZEO_LAYER`, `ZeoLayer` | A layer in which the test forker of ZEO starts `zoe serve` in place of a ZEO server. |
| `native_client(address, **kw)` | Open a `zoe.zeo.ClientStorage` with the native client inside. |
| `NATIVE_LAYER`, `NativeLayer` | A layer in which `ZEO.ClientStorage.ClientStorage` and `<zoeclient>` open the native client. |

## The reasons of the Python path

The backend `catalog` of `zoe.plone` gives a whole search to the stock `Catalog.search` of ZCatalog, the Python path, for one of the reasons below (ADR 0059, section 7). The client decides a reason from the query, before the call. The store decides a reason from the mirror, and its reply gives the reason with a text, `why`, which names indexes, oids and rids, never a value of the query. `zoe_catalog_fallbacks_total` counts the reasons of a server. `ZOE_PLONE_CATALOG_COUNTS` gives the reasons of a process, with both sides.

| Reason | Side | When |
| --- | --- | --- |
| `unsupported` | both | The storage does not serve `catalog_query`: a stock ZEO client, `native false`, a test storage, an older server. Also a call that fails with `Unsupported` or another `StorageError`, and a text clause on an encrypted store. |
| `not_registered` | store | The store has no registration key for the catalog. |
| `refused` | store | The build refused the catalog, or the query panicked. |
| `index` | client | An index of the query is of a class that the mirror does not serve, or the query has two text clauses. |
| `option` | both | An option or a value that the plan does not carry: `usage`; a key that the conversion of the index refuses; `not` alone with the operator `and`; a range or `not` on a `ZoeSecurityIndex`; a bound or a key of `not` that the index does not order; on a path, a `depth` below -1, a negative `navtree_start` with `navtree`, or a level or a depth whose sum passes the ints of 64 bits. |
| `and_range` | both | A range with the operator `and`. |
| `sort` | both | A sort on an index that is not a FieldIndex, a DateIndex, a UUIDIndex or the `GopipIndex` alone; `merge=False`; a limit of 0; several sort indexes where ZCatalog iterates the first one, which only the size of the result decides. |
| `transaction` | none | A reserved name. The client sends the changes of a transaction as the overlay, so nothing gives this reason. |
| `too_large` | client | The plan and the overlay pass 50,000 msgpack values or 16 MiB. |
| `plan` | store | The server does not know a key or a clause of the plan: the client is newer. |
| `date_range_order` | store | A row of the result has no entry in a DateRangeIndex of the query, or the date is out of its range beside other clauses. The answer of ZCatalog then depends on the order of its plan. |
| `index_unavailable` | store | The mirror refused the index; the `_length` of a UUIDIndex differs from its rows; the order of the folder does not read; or a path search reads `_index_items`: at the level 0, a depth of 0 on an index without `multi_valued`, `navtree` with a depth of 0, and `navtree` with a depth of 1 on an index with `multi_valued`. |
| `overlay` | both | The client cannot pickle a changed object without a change to it. Or the mirror cannot use the overlay: a record does not decode, the transaction changed the `Catalog` object or the record of an index, a later commit changed the shape of the same tree, or the overlay does not fit in `catalog-memory`. |
| `not_ready` | store | The mirror builds, or the store is closed. |
| `dropped` | store | `catalog-memory` dropped the mirror. |
| `stale` | store | A commit changed a structure that the query reads, and the rebuild did not end. |
| `outside_window` | store | The snapshot is older than the mirror window, or older than a shadow rebuild of a structure that the query reads. |
| `lag` | store | The mirror did not reach the snapshot in `catalog-wait`. |

A native answer gives these brains and values:

- The reply holds the rows of the first rids: `b_size` of them, and at most 50,000 cells in all. The brain of one of these rids loads no bucket of the catalog. Each other brain comes from `Catalog.__getitem__`. So does each brain of a search with an overlay, each brain whose row holds a value with no cell (a list, a `datetime`, a set, an instance), and each brain made after the Connection changed an object or moved to another snapshot.
- Two cells never share a `DateTime`. The process keeps the parsed values of at most 16,384 states of `DateTime`, so an equal cell costs no parse.
- A search that the hook sorts itself, a sort on the `GopipIndex` over several folders, counts as native, and once more as `client_sort`.

On the Python path, a `ZoeSecurityIndex` resolves the rows of the query, and keeps the values of the two newest snapshots of each index in the process. A Connection with changes does not use these values. A query with `not`, a range or `usage` gets the answer of a `KeywordIndex` with the value of every entry, which is slower.

## `zoe.plone`

The Plone integration, with the extra `zoedb[plone]`. Plone loads its `configure.zcml` through the `plone.autoinclude` entry point of the wheel. The profiles are `zoe.plone:default` and `zoe.plone:uninstall`, `zoe.plone:text` and `zoe.plone:text-uninstall` of the text index, `zoe.plone:vectors` and `zoe.plone:vectors-uninstall` of the vectors, and `zoe.plone:versioning` of the versioning backend. The behaviour `zoe.plone.history` gives a type the append-only workflow history. The view `@@zoe-indexing` on the site gives the status of the queue of queued indexing. The view `@@zoe-catalog-repair` on the site, for a Manager, gives the dry run of the repair of the catalog on a GET, and repairs it on a POST with `repair=1` and the token of plone.protect. The profile `zoe.plone:vectors` writes the policy of the vectors of `portal_catalog` from the file `zoe-vectors.json` of the profile that a site imports (ADR 0071, section 2): `models`, 1 to 4 ids of 1 to 200 bytes, necessary; `indexes`, `["SearchableText"]` by default; `size`, 1000, and `overlap`, 200, in characters; `encoding`, `f32`, `f16` (the default) or `i8`; `types`, the overrides of each `portal_type`, `null` or an object with `size` and `overlap`. Its import step writes the policy, with the defaults filled in, as compact JSON with sorted keys, to the durable namespace `zoe.vectors` under the 8 bytes of the oid of the `Catalog` object, in the transaction of the step; it raises `ZODB.POSException.Unsupported`, and writes nothing, without the backend `catalog`, on a storage without the extension `text`, on an encrypted store, and for a catalog without a `ZoeTextIndex` for each index of the policy, and `ValueError` for a policy that ADR 0071 refuses. `zoe.plone:vectors-uninstall` removes the policy. With the browser layer of the profile, `@search` of plone.restapi takes `mode`, `bm25` (the default), `vector` or `hybrid`, and `return=passages` (ADR 0073, section 8): a request with neither gets the stock service; `vector` and `hybrid` take the text of `SearchableText`; each item gets at most 3 passages, each with `index`, `start`, `end`, `text` and the `score` of its vector, and `score` in the mode `vector`; the response adds `mode`, `pending` and `degraded`, and a failure of the mode `vector` answers 503. See [The vectors and `@search`](../guide/plone.md#the-vectors-and-search). The module `zoe.plone.vectors` holds their code.

With the layer `zoe.plone.vectors.IVectorsLayer`, these rules complete `@search` with `mode` or `return` (ADR 0073, section 8):

- Another value of `mode` or `return` is a `BadRequest`. So is a mode `vector` or `hybrid` with no `SearchableText`, an empty one or `*`. The service first removes the parentheses of the text, as the stock service does.
- With `return=passages` and no `b_size`, the query gets the `b_size` of the stock batch, 25, so the store cuts the passages of one page.
- `items_total` is the number of hits. `pending` is null in the mode `bm25` and when the search took the Python path.
- `degraded` is the code of a reason: `unavailable` or `lag` when the vector side of the mode `hybrid` failed, else the reason for which a search in the mode `hybrid`, or `bm25` with passages, took the Python path. On that path, each item has an empty list of passages. In a process without the backend `catalog`, and on a test storage, the reason is `unsupported`. The mode `bm25` without `return=passages` never gives `degraded`.
- The mode `vector` has no Python path. It answers 503 with `{"error": {"type": "ServiceUnavailable", "message": MESSAGE}}`. `MESSAGE` is a fixed text for each of the reasons `unavailable`, `unsupported` and `plan`, and one text that names any other reason. The text of the failure goes to the log `zoe.plone.vectors`, at WARNING.
- The errors `unavailable`, `lag`, `no_vector` and `too_large` of a vector clause all raise `zoe.storage.Unavailable`, so they share the reason `unavailable`. `packed` and `cleared` raise `ReadConflictError`, and Zope retries the request.

`install()` of a backend of `ZOE_PLONE_BACKENDS`, `install_guard()` of `zoe.plone.registry` and `install()` of `zoe.plone.properties` can run while requests run. A lock covers the check and the change, so two calls at the same time install once. The same is true of `uninstall_guard()` and of `uninstall()` in `indexing`, `registry`, `catalog`, `security`, `scales` and `reindex`: a call in progress into a replaced method ends with the stock method. In `catalog` and `security`, the lock covers the whole call, its transactions included, and `uninstall()` of `security` waits under it for the threads that put the index in. Only these two functions take the lock, so no search and no request waits for it, but a call of one inside the other deadlocks. An `install()` and an `uninstall()` at the same time end with the backend installed, with its registration keys or its index in each catalog, or not installed, with neither. A search reads the stock search and the mode of `catalog` once, at its start, so it ends in that mode. The backend `locking` keeps the locks of plone.locking in the ephemeral namespace `zoe.plone.locks` (ADR 0043, section A8).

| Module | Public names |
| --- | --- |
| `zoe.plone` | `backends_from_environment()`: install the backends that `ZOE_PLONE_BACKENDS` names. `register_text_index()`: register the meta type `ZoeTextIndex`, so `ZCatalog.addIndex` and `catalog.xml` can add the index; `text.zcml`, which `configure.zcml` includes, calls it. |
| `zoe.plone.uidgenerator` | `install`, `database_opened`, `next_id`, `sequence_name`, `SEQUENCE`, `BLOCK`: the ids of `portal_uidgenerator` from a sequence of the store. |
| `zoe.plone.report` | `mark`, `request_started`, `KEY`: the mark `zoe.request_method` of the writes-on-GET report. |
| `zoe.plone.merges` | `derive`, `update_policy`, `import_merge_policy`, `compose`, `settle`, `apply_overrides`, `class_entries`, `invariant_fields`, `lowest_mode`, `fti_modified`, `DEFAULT_MODE`, `FIELDS`, `OVERRIDES`: the merge policy of a site, from its Dexterity types (ADR 0046). |
| `zoe.plone.history` | `WorkflowHistory`, `IAppendOnlyHistory`, `ensure`, `move`, `move_histories`, `restore`, `restore_histories`, `import_histories`, `uninstall`, `policy`, `ENTRY`, `BATCH`: the append-only workflow history. |
| `zoe.plone.properties` | `PrincipalProperties`, `install`, `installed`, `uninstall`, `move`, `move_properties`, `restore`, `restore_properties`, `import_properties`, `policy`, `ENTRY`, `MARK`, `BATCH`: the properties of the members and groups, one record for each principal. |
| `zoe.plone.locking` | `install`, `installed`, `NAMESPACE`: the locks of plone.locking in an ephemeral namespace. `locking.zcml` or `ZOE_PLONE_BACKENDS=locking` installs it. |
| `zoe.plone.indexing` | `Indexer`, `install`, `installed`, `uninstall`, `status`, `retry_failed`, `QUEUE`, `COOKIE`, `LEASE`, `FAILED`, `BATCH_SIZE`: queued indexing (ADR 0047). `retry_failed(site)` puts the failed operations of a site back into its queue, in the transaction of the caller, and returns their number. `indexing.zcml` or `ZOE_PLONE_BACKENDS=indexing` installs it. |
| `zoe.plone.catalog` | `install`, `installed`, `uninstall`, `MODES`, `NAMESPACE`: the catalog backend (ADR 0059). It hooks `Catalog.search`, answers a query on FieldIndex, KeywordIndex, DateIndex, DateRangeIndex, BooleanIndex, UUIDIndex, ExtendedPathIndex and `ZoeSecurityIndex`, and a listing of one folder sorted on the `GopipIndex` of plone.folder, from the catalog mirror of the store, inside a transaction that changed the catalog too (with the transaction overlay), and writes the registration key of the catalog of each site to the durable namespace `zoe.catalog`. It sends the text clause of a `ZoeTextIndex` in the plan, and writes the settings of a `ZoeTextIndex` that `Catalog.addIndex` adds or `Catalog.delIndex` removes; `Catalog.delIndex` stages a clear delta of the index first. `uninstall()` raises `Unsupported` while a catalog of the databases of the process holds a `ZoeTextIndex`. `catalog.zcml` or `ZOE_PLONE_BACKENDS=catalog` installs it; `ZOE_PLONE_CATALOG_MODE` gives its mode, `on` or `compare`. |
| `zoe.plone.catalog_repair` | `find_damage`, `repair`, `RepairView`, `ROW_INDEXES`, `SAMPLE`: the repair of a damaged catalog for the catalog mirror. `find_damage(catalog)` takes the `portal_catalog` tool of a site, writes nothing, and gives for each kind of damage (`duplicates`, `stale_uids`, `orphan_data`, `ghosts`, `uuid_entries`, `half_catalogued`) its count and its first `SAMPLE` rids with their paths, the `Length` of the catalog against `len(data)`, and `damaged`. `repair(catalog, dry_run=True)` gives that report with a dry run; else it repairs each kind in the current transaction, which the caller commits, and adds `repaired` to each kind, `unrepaired` and `mirror` (`next_open`, `commit` or `None`). `RepairView` is the view `@@zoe-catalog-repair`. |
| `zoe.plone.security` | `ZoeSecurityIndex`, `install`, `installed`, `uninstall`: the security backend (ADR 0061). `ZoeSecurityIndex` takes the place of the `KeywordIndex` `allowedRolesAndUsers` and keeps the inherited inputs of each entry, so a share or a transition of a folder writes the entry of the folder alone; the catalog mirror and the Python path resolve the value of each entry through its containers. `install()` replaces `reindexObjectSecurity` and `deleteLocalRoles` of CMFCore in the process and puts the index into each catalog, in a thread under the lease of the site; `uninstall()` gives the stock methods and the stock index back; it raises `StorageError` with the names of the sites or the catalogs that it cannot change, after the others, and the next call does the rest. `security.zcml` or `ZOE_PLONE_BACKENDS=security` installs it, in every instance of the site. |
| `zoe.plone.scales` | `ScaleStorage`, `install`, `installed`, `uninstall`, `update_image_scales`, `KIND`, `TOPIC`, `CONSUMER`, `LEASE`, `KEEP`: the scales of plone.scale as derivations of the store (ADR 0064, section 10). `ScaleStorage(context, modified=None)` is a subclass of the `AnnotationStorage` of plone.scale: `pre_scale`, `scale` and `get_or_generate` read and put the values of the kind `plone.scale` (`KIND`) of the record of the context, named by the uid of stock plone.scale, and write no object. A context that is not persistent, or on a storage without derivations, a `DemoStorage` included, takes the code of `AnnotationStorage`. A fork keeps derivations. `install()` puts `ScaleStorage` in the place of the stock adapter `IImageScaleStorage` of `(*, *)` in the global registry, and registers the subscriber of the saves, which stages a message on the topic `TOPIC` of the outbox, and the subscriber of `IDatabaseOpenedWithRoot`, which subscribes the consumer `CONSUMER` and starts the worker of each database, under the lease of the ephemeral namespace `LEASE`. `uninstall(drop=False)` gives the stock adapter back and stops the workers; with `drop`, it also removes the values of `KIND`. `update_image_scales(site)` computes the metadata `image_scales` of the catalog of `site` again with the stock storage, so that its URLs answer after the backend goes; it commits the transaction of the caller, then one transaction for each 100 catalog entries, returns the number of entries that name scales, and raises `RuntimeError` in a process with the backend. `KEEP` is the retention of a dead value, 86,400 s. `scales.zcml` or `ZOE_PLONE_BACKENDS=scales` installs it, in every instance of the site. |
| `zoe.plone.textindex` | `ZoeTextIndex`, `translate`, `settings_changed`, `install_text`, `uninstall_text`, `NAMESPACE`, `MODES`, `TEXT_INDEXES`, `BOOSTS`, `BATCH_SIZE`, `PENDING`: the native text index of a catalog (ADR 0060). `ZoeTextIndex(id, extra=None, caller=None)` is a ZCatalog index class, meta type `ZoeTextIndex`. `extra` gives `indexed_attrs` or `doc_attr` (the attributes, separated by commas; the id by default), `lexicon_id` (a ZCTextIndex lexicon of `caller`, whose pipeline parses the queries; a missing one raises `LookupError`), `mode` (`enhanced`, the default, or `compat`: the rids, the order, the counts and the scores of ZCTextIndex with the lexicon `plone_lexicon` of Plone 6.1, at each snapshot that the text clause serves; a query in this mode reads the index alone, with no boost and no language), `language` (the languages of the fields, the default first, separated by commas) and `boosts` (`id:weight` items separated by commas, or a mapping). `getSettings()` gives them as a dict; `setSettings(indexed_attrs=None, mode=None, language=None, boosts=None)` changes those that are not `None`. The settings of the `ZoeTextIndex` indexes of a catalog go to the durable namespace `zoe.text` (`NAMESPACE`), under the 8 bytes of the oid of the `Catalog` object, as `{"indexes": {id: {"indexed_attrs", "mode", "language", "boosts", "fuzzy"}}}`, in the transaction that adds an index, removes one or calls `setSettings`. A change of `mode` or `language` rebuilds the text index of the catalog; a change of `indexed_attrs` needs a reindex of the index; a change of `boosts` applies to the next query. `index_object`, `unindex_object` and `clear()` stage text deltas, an unindex and a clear delta in the transaction; `query_index` and `_apply_index` search; `numObjects` gives the distinct words, `indexSize` the documents (an empty text counts as a document), and `getEntryForObject` the words of the live text of a rid: the text that the transaction staged, else the text of `text_info`. The index needs the backend `catalog` and a storage with the extension `text`, or a test storage over one; elsewhere each of these methods raises `ZODB.POSException.Unsupported`. `translate(lexicon, query)` gives the text clause node of a query, with the `QueryParser` of ZCTextIndex. The profile `zoe.plone:text` (`install_text(setup, mode="enhanced")`) replaces the ZCTextIndex indexes `SearchableText`, `Title` and `Description` (`TEXT_INDEXES`) with `ZoeTextIndex` indexes, `SearchableText` with the boosts `BOOSTS`; `mode="compat"` makes them in the mode `compat`, with no boost; and indexes the catalog into pending indexes, under the key `PENDING` and the id, with a commit after each `BATCH_SIZE` objects, while the old indexes serve; the last batch puts them in place, in the commit of the caller, and an import after a failure finishes the work. It raises `Unsupported` and changes nothing without the backend `catalog` or the extension `text`. The profile `zoe.plone:text-uninstall` (`uninstall_text`) stages a clear delta for each `ZoeTextIndex`, puts ZCTextIndex indexes back and reindexes them, in the same way. |
| `zoe.plone.registry` | `MovedRecords`, `move`, `move_back`, `copy_rows`, `reset`, `install`, `uninstall`, `install_guard`, `uninstall_guard`: the registry backend (ADR 0043, part B). `registry.zcml` or `ZOE_PLONE_BACKENDS=registry` installs it. |
| `zoe.plone.versioning` | `install`, `installed`, `install_site`, `uninstall_site`, `HistoryRepositoryTool`, `HistoryArchivistTool`, `FIELD`, `OWNER_PREFIX`: the versioning backend (ADR 0069). `install()` registers the subscribers of a copy and a delete in the global registry; `versioning.zcml` or `ZOE_PLONE_BACKENDS=versioning` calls it, and `installed()` tells. `install_site(site)` changes the class of `portal_repository` and `portal_archivist` of the site in place to `HistoryRepositoryTool` and `HistoryArchivistTool`, subclasses of the stock tools of CMFEditions, and, when a profile with overrides of the merge policy was imported on the site, derives that policy again, with the strategy `lww` of `FIELD`; it raises `ZODB.POSException.Unsupported` with the reason on a storage without marks, and logs a warning on a `DemoStorage` or a fork. `uninstall_site(site)` sets the stock classes back. The import steps of `zoe.plone:versioning` and `zoe.plone:uninstall` call them. `FIELD` is `"_zoe_version"`, the attribute of the marker of a version in the state of an object; `OWNER_PREFIX` is `"versions/"`, the start of the owner of the marks of a version. |
| `zoe.plone.reindex` | `install`, `installed`, `uninstall`, `NAMESPACE`, `MARKER`: the reindex queue of the writes of Loupe ("Application invariants", guard 3). The queue is the durable namespace `zoe.plone.reindex` (`NAMESPACE`): the key `marker` (`MARKER`), whose value is the JSON object `{"sites": [...]}` with the path of each site, and one key for each object that a commit of Loupe wrote, the 8 bytes of its oid. An object whose local roles or permissions the commit changed has a second key, the oid and the byte `s`. `install()` registers the subscriber of `IDatabaseOpenedWithRoot` in the global registry and starts the drain of the root database that opened before; `reindex.zcml` or `ZOE_PLONE_BACKENDS=reindex` calls it, and `installed()` tells. The drain is one thread, `zoe.plone.reindex`. Every 60 seconds it finds the sites and writes the marker of each store with KV namespaces that takes writes, when the marker does not hold them, and it finds them again, at most once a pass, when the object of a key is in no site that it knows; every 2 seconds it reads at most 1,000 keys of each queue. For each key, in a transaction of its own, it calls `reindexObject` with every index of the catalog of the site of the object, after `ObjectModifiedEvent` when `ZOE_PLONE_REINDEX_EVENT` is `1`, or `reindexObjectSecurity` without an event for a second key, deletes the key and commits. A key whose object is gone, is not at its path in the catalog, or is no content of a site, goes with a WARNING event; a reindex that fails leaves its key, which waits for a pause that doubles at each failure, up to 300 s. `install()` raises `ValueError` for a value of `ZOE_PLONE_REINDEX_EVENT` other than `1`, `0` or nothing. `uninstall()` stops the thread of the process, then removes the marker from the stores of the root database, also in a process without the backend; the keys that wait stay. |
| `zoe.plone.registry_rows` | `Cache`, `dumps`, `loads`, `encode_marker`, `decode_marker`, `namespace_name`, `new_id`, `record_key`, `scan_rows`, `LAYOUT`, `MARKER`, `PREFIX`: the rows of the registry backend. |
| `zoe.plone.testing` | `install(zeo=None, text=None, forks=False)`, `ZOE_STORAGE`, `ZOE_SERVE`: a plone.testing layer that puts a ZOE storage under the Plone fixtures. With `forks=True`, or `ZOE_PLONE_FORKS=1`, the layer stacks a fork of `zoe.testing.fork` in the place of each `DemoStorage` over a ZOE storage or a fork while it is set up (ADR 0063, section 9); its `tearDown` gives the stock `plone.testing.zodb.stackDemoStorage` back. See [Test layers on forks](../guide/plone.md#test-layers-on-forks). `ZOE_SITE`: a layer over the fixture of plone.app.testing with a Plone site in a database whose storage is a `zoe.Storage` itself, for the tests that need the catalog mirror of the store. `ZOE_SERVE_SITE`: that site in a database whose storage is `zoe.zeo.ClientStorage` with the native client, of a `zoe serve` that the layer starts. `replace_repository_tools()`: give each Plone site that a test layer creates the tools of the versioning backend; `install()` calls it when the backend `versioning` is installed. `ZOE_TEXT_SITE`: that site in a store of its own, with the backend `catalog` and the profile `zoe.plone:text`, and a mirror window of `TEXT_WINDOW_TIDS` tids. `ZOE_VECTORS_SITE`: the site of `ZOE_TEXT_SITE` over the fixture of plone.restapi, in a store with the stub provider of dimension 8, with the profiles `plone.restapi:default` and `zoe.plone:vectors`, and the policy `VECTORS_POLICY`. |

### The text index

These rules complete the row `zoe.plone.textindex` above (ADR 0060):

- The key `fuzzy` of its settings in `zoe.text` is the edit distance of fuzzy matching in the mode `enhanced`: 0, 1 or 2. 0, the default, turns it off. No method of `ZoeTextIndex` changes it, and each write of the settings keeps it.
- A text goes to the field of the `Language` of its object: the field of the same tag, else of the same primary subtag, else of the first language of the settings.
- The profile `zoe.plone:text` gives each index the default language of the site, then, with plone.app.multilingual, its other available languages.
- An index that a transaction adds or removes also rebuilds the text index of the catalog, as a change of `mode` or `language` does.
- One thread serves the text indexes of every catalog of a store. The rebuild of one catalog holds the others until it ends: their queries read the texts that changed from the store, or wait at most `catalog-wait`.
- A pattern of a query, a word with `*` or `?`, holds at most 255 characters: a longer one raises `ValueError`. A run of `*` counts as one `*` in the match.
- `data_record_normalized_score_` is relative to the score of the first hit, also when the query has a `b_start`.
- The mode `compat` reads `\w` as CPython 3.13 does and puts a text in the NFKC of Unicode 18.0. A character that Unicode assigned between these versions and the version of the interpreter can split or fold in another way than in ZCTextIndex.
- `PENDING` is `zoe-text-pending-`: a profile step keeps each index that it fills under this prefix and the id, and no query reads it.
- In the mode `compare` of the backend `catalog`, a text search on a test storage takes the Python path: a throwaway mirror has no text index.
