# zoe-py

The Python extension module `zoe._zoe`, which maturin builds into the `zoedb` wheel, and the package `zoe` around it (`python/zoedb/src/zoe/`). It gives ZODB a storage in the process (`zoe.Storage`) and a client of `zoe serve` (`zoe.zeo.ClientStorage`). Specification: "In-process mode" and "The native client (F28)". This file holds the rules that you can break without seeing them in the code. The behaviour is in the module docs and the docstrings, and for the users in `docs/reference/python-api.md` and `docs/reference/zope-conf.md`.

## Layout

The extension, in `crates/zoe-py/src/`:

- `lib.rs`: the module and the names that it exports.
- `storage/`: `zoe._zoe.Storage`. `mod.rs` holds the class and the sweeper; `table.rs` the open transactions and the part that the watcher of the signals shares; `blob.rs` the take of a blob file; `plain.rs` the plain blob directory of an encrypted store; `conflicts.rs` the conflict log; `resolution_log.rs` the resolution log; `embedding.rs` and `vectors.rs` the settings of the embedding provider and of the vector index.
- `publish.rs`: the publication of the commits, in commit order.
- `errors.rs`: the errors of the core as exceptions of ZODB.
- `signals.rs`: the close of the stores at SIGTERM and SIGHUP (ADR 0031).
- `logs.rs`: the events of `tracing` as log lines of Python.
- `reader.rs`: the reader of ZOE (ADR 0057).
- `catalog.rs`, `text.rs`: the catalog mirrors and the text index of a storage (ADR 0059, ADR 0060).
- `kv.rs`, `derivation.rs`, `outbox.rs`: the readers of the arguments that the storage and the native client share.
- `sequence.rs`: `zoe._zoe.Sequence`.
- `client/`: the native client on `zoe-client` (ADR 0035). `mod.rs` holds `Client`, `Intents` and the runtime; `open.rs` the open and the reconnect; `transaction.rs` `Transaction`; `convert.rs` the values and the exceptions.
- `cli.rs`: the `zoe` command of the console script (ADR 0028).

The package, in `python/zoedb/src/zoe/`:

- `storage.py`: `zoe.Storage` and the exceptions of ZOE.
- `zodb.py`: the patches of ZODB's `Connection`: early locks, read sets, reads of a commit.
- `reader.py`: the install of the reader of ZOE.
- `zeo/`: `zoe.zeo`. `_asyncio.py` holds `ClientStorage` and the patches of the client of ZEO, `_native.py` the class with the native client inside.
- `kv.py`, `derivations.py`, `outbox.py`, `policy.py`: the modules for the applications.
- `config.py`, `component.xml`: the ZConfig sections and the `zoe://` URI.
- `serve.py`: `python -m zoe.serve`. `replay.py`: the vote of `zoe replay --python`. `__main__.py`: the console script. `_log.py`: the loop of the thread `zoe-log`.
- `testing.py`: the test layers and `ZoeServer`.
- `plone/`: `zoe.plone`. The docstring of each module describes its backend.

## The import and the links

- `import zoe` does not import ZODB, `zoe.config` or Plone. The extension imports a class of ZODB or ZEO only when it raises it. On CPython 3.14t, ZODB loads the stock `persistent`, which turns the GIL back on.
- Only `zoe.plone` imports Plone.
- The module declares `gil_used = false`. Keep each static and each pyclass safe without the GIL.
- The import starts no thread. The first open starts the threads that it needs.
- The extension takes `zoe-server` without its feature `serve`. `cargo tree -p zoe-py -e normal` never lists rmcp. It lists tokio, for the native client only.
- `reader.rs` holds the only `unsafe` code. Each part is one function with `#[allow(unsafe_code)]` and a `SAFETY` comment. The workspace lint `unsafe_code = "deny"` stays.
- The console script has no parser of its own. It runs the commands of the binary, without `serve`.
- The version of the wheel is the version of the crates.
- A change of a public Python API is a stop-and-ask.

## The GIL and the mutexes

- A call into the core runs inside `py.detach`. Only `store` and `stage_kv` keep the GIL, when no other call uses the transaction (`Entry::try_with`). Else they wait inside `py.detach`.
- Never hold a mutex while Python code runs. To build an exception, to log and to drop a Python reference can run Python code. So bind the result of a lookup to a local, let the guard drop, then raise.
- Take a mutex that can wait, such as the one of an `Entry` during a vote, only inside `py.detach`.
- Lock order: the mutex of a transaction (`Entry::txn`), then the mutex of its notes (`Entry::notes`). Never the other way.
- The per-OID locks of a vote are not mutexes. They stay held while `_p_resolveConflict` runs. The call holds no mutex of the entry then, so `close` and a `tpc_abort` of another thread can end the transaction.
- The last share of a store closes the database. Drop each `StoreRef` without the GIL: move it into the detached closure, also on an error path.
- `loadBefore` keeps its `StoreRef` as long as a held pickle, and drops the pickle first. Else the database closes, with a write to its file, after the release of the lock of the store.

## The storage

- The store closes once: in `close`, in the drop of the storage or in the watcher of the signals. The one that takes it out of `Shared` closes it.
- `close` marks the table closed before it takes the store. `tpc_begin` checks the mark when it inserts its entry. So no transaction keeps a closed store open.
- The mirrors and the sweeper hold shares of the store. `close` ends their threads before it drops the store.
- The callbacks of `tpc_finish` run in commit order, with no lock held. A commit is published when its callback ran, also when the callback failed. `lastTransaction` gives only a published tid.
- A callback cannot commit in its own storage: its commit would wait for the callback. `Published::in_callback` detects it.
- An error between the first vote and the end of the second one aborts the transaction before it leaves `tpc_vote`. Never leave the locks of a voted transaction to the caller.
- A refused `storeBlob` leaves the file in its place. So check the transaction before the take of the file.
- `iterator` reads the pack watermark after the transaction, never before. Otherwise a transaction that lost a record to a pack can miss its status `"p"`.
- The sweeper thread runs no Python. It keeps what it has to tell, such as a dropped consumer, for the next call.
- The mirrors get each commit after its publication, and only its tid. A commit never waits for them and never fails for them.
- A record of the conflict log holds pickles. It never goes into a log line, a metric or a trace.
- A key of an encrypted store never becomes a Python value, and never goes into an error text.
- A new error of the core gets its arm in `Failure::into_py`.
- The methods of `zoe._zoe` that start with `_` are private: `zoe.storage`, `zoe.plone` and the tests call them.

## The reader

- The state that the reader builds equals the state of `ObjectReader.getState` of the installed ZODB. When the Rust path cannot give it, the whole record goes to `ObjectReader`. Never give a part of a state.
- A change of the calls into Python that build a state needs a test that compares the state with `ObjectReader`.
- No Python code runs under the mutex of the table of the globals. A value that the table replaces drops outside it.
- That table keeps no subclass of `Broken`: the class can be there at the next load.
- The hook is `DB.klass` and the `_reader` of each connection. No method of ZODB's reader is patched.

## The watcher of the signals

- The watcher never attaches to the interpreter and drops no Python reference. The entries of the table hold references, so it leaves them in `Table::closing`. `close` or the drop of the storage removes them.
- The whole stop lasts at most `BOUND`, 5 seconds, for all the stores and the log lines together. Docker and supervisord send SIGKILL after 10 seconds. After the bound, the watcher drops no share of a store.
- The extension installs a handler only when Python sees `SIG_DFL`. It never replaces a handler of the application.
- A child of a fork has no watcher. The at-fork hook gives it the default action back.

## The log lines

- The subscriber runs on the thread of the event, which can hold a lock of the core. So it never attaches and never calls `logging`. It takes only the mutex of the queue. No code takes another lock or attaches while it holds that mutex.
- An event of this crate gives `target: logs::STORAGE`. The crate is `_zoe`, and the subscriber takes only the targets of the `zoe_*` crates.
- Only the Python thread `zoe-log` logs the queue. Its loop stays in `_log.py`, so no frame of Rust is on its stack while a handler runs. CPython before 3.14 unwinds the stack of a daemon thread that asks for the GIL after the exit.
- The queue decides the start and the end of the thread under its mutex, so a process has at most one such thread.
- `Watch` stays after the store in `Owned`. The fields drop in order, so the lines of the close still have their thread.
- A child of a fork never takes the mutex of the queue of its parent. `logs::current()` gives it a queue of its own.

## The patches of ZODB

- Each patch keeps the methods that it finds. A connection without the feature does what the replaced method does.
- `_install_commit_reads()` runs at each open of a storage or a client, before `install()`. So the methods of `LockingConnection` run the fix too.
- The fix of the reads of a commit knows the releases of `_ZODB_RELEASES`. On another one it changes nothing and logs one warning. Before you add a release, read its code. Then add it to the tuple and to `docs/reference/compatibility.md`.
- A retry hint of the early locks lives on the transaction manager, never on the connection: a retry can run on another connection.

## The client of ZEO inside (`_asyncio.py`)

- `_Protocol.verify_connection`, `_Protocol.call_async_iter`, `_ClientIO.try_connecting` and `_ClientThread.setup_delegation` are copies of methods of ZEO 6 with small changes. A release of ZEO that changes one needs the same change here.
- A connection to a stock server registers again with two arguments. Never send `None` as the third argument.

## The native client

- The process has one runtime. The first open builds it, and nothing drops it.
- Each wait for the server runs inside `py.detach`. A lookup of a host name never runs on a worker thread of the runtime: use `spawn_blocking`.
- The drop of a transaction or of an owner of intent locks can start a task. So run it inside `Runtime::enter`.
- A child of a fork has no thread of the runtime. A method that waits or sends checks the process first. In Python, `_check_process` comes before any lock, because a thread of the parent can hold the lock at the fork. A drop in the child calls `mem::forget`.
- The callable `traceparent` runs with the GIL, before `py.detach`, with no lock held.
- A cache hit runs on the calling thread with the GIL. It takes no lock, sends nothing and calls no Python code.
- The client gives one delivery at a time. Confirm each one in a `finally`: `delivered` after a delivery, `done` after `f(tid)`. Without it, the client gives no later tid.
- When the delivery thread stops on an error, it closes the client, so that a waiting call fails and does not hang.
- `dropping` runs on a thread of its own, never on the runtime. The constructor of `Client` does not wait for the verification of the cache file: `Client.ready` does.
- `_with_server(..., again=True)` is only for a call that can run twice with no harm.
- The code of ZEO stays in use for the blob cache and the iterators. The logger `ZEO.ClientStorage` and the words of ZEO stay for the events of the connection: filters of the logs read them.
- A file of `<ssl>` that does not read fails the open. The client never falls back to a connection without TLS.

## The lists that must stay equal

- The interfaces of `zoe.storage.Storage` and `INTERFACES` of `zoe serve` (`crates/zoe-server/src/protocol/session/session.rs`), in the order of `__iro__`.
- `zoe.config.KEYS` and the keys of `<zoe>` in `component.xml`. The section, the environment twin and the URI use the converter of `KEYS`.
- `zoe.serve.KEYS`, the keys of `<zoe-server>` and the options of `zoe serve`. A key of a named storage is in `<storage>` too.
- `POOL_BOUND` and `DISCONNECT_POLL` of `client/`, and `_POOL_BOUND` and `_DISCONNECT_POLL` of `zoe.zeo._native`.
- `READ_SET` of `zoe.zodb` and of `zoe_server::conflicts`. `_TIER1` of `zoe.zodb` and the classes of tier 1 of the core.

A key of `<zoe>` or `<zoe-server>` is a string without a default in `component.xml`. With a default, its environment twin never applies.

## Known limits

- A read-only `zoe.Storage` opens the store for writes and takes its exclusive lock.
- A read through a weak handle of the core, an iterator or a blob file, holds the database but no share of the store. The watcher does not wait for it, and the store can stay unclean. The next open repairs it (ADR 0031).
- A subinterpreter cannot import the extension: PyO3 raises `ImportError`.
- The native client refuses an `ssl` context and an encrypted key (`password-function`) with `Unsupported`.
- A fork while another thread builds the runtime leaves the mutex of the runtime locked in the child.
- ZEO and `zoe` both declare a section type `ssl`. So one configuration cannot import both.
- `zoe.serve` gives its settings through a descriptor. On macOS, an open of `/dev/fd/N` shares the offset, so `zoe serve` reads its `--config` file once, from the start.
- No option turns the handlers of the signals off.

## Tests

- A test of the signals or of the exit runs a child interpreter, because the handlers stay in a process.
- On CPython 3.14t, a test without the GIL runs a child interpreter too, with `-X gil=0` when it loads ZODB.
