# zoe-client

A Rust client for the ZEO 6 msgpack protocol, with the ZOE extensions. The native client of `zoe.zeo.ClientStorage`, `zoe-bench`, the server mode of Loupe, `zoe mcp` against a server and the simulator of `zoe-server` use it. Specification: "The native client (F28)" and "Async storage interface for new clients". This file holds the rules that you can break without seeing them in the code. The behaviour is in the module docs and the doc comments, and for the users in `docs/reference/python-api.md` ("The native client") and `docs/reference/zope-conf.md` (`<zoeclient>`).

## Layout

- `src/lib.rs`: the exports.
- `src/client/`: one connection to one server. `mod.rs` holds `Client`, `Options` and the open; `connection.rs` the calls, the replies and the three tasks; `transaction.rs` `Transaction`.
- `src/pool/`: several transactions at once, with one listener and one dispatcher (ADR 0036). `mod.rs` holds `Pool`, its state and the lease of a connection; `transaction.rs` `PoolTransaction`, `Finished`, `Turn` and `PoolIntents`; `dispatch.rs` the dispatcher; `reconnect.rs` the reconnect, the verification and the upgrade; `references.rs` the prefetch of the references of a record; `join.rs` the loads in flight.
- `src/cache.rs`: `Cache`, the client cache (ADR 0034). `cache/file.rs` holds the cache file, `cache/mapping.rs` the mapping, `cache/tests.rs` the unit tests.
- `src/protocol/`: the client side of the frames and the messages.
- `src/runtime.rs`: the trait `Runtime`, and `Tokio`, the runtime of production.
- `src/liveness.rs`: the end of a TCP connection whose peer is gone. The ZEO port of `zoe-server` uses it too.
- `src/endpoint.rs`: `Address` and `Endpoint`. `src/tls.rs`: `TlsOptions` and `Tls`. `src/error.rs`: `Error`.
- `src/admin.rs`: `zoe_client::admin`, a blocking client of the admin port of `zoe serve`. It is not a part of the ZEO client.

## The runtime, the tasks and the links

- The ZEO client reaches the network, its tasks and the time only through `Runtime`. Never use `tokio::net`, `tokio::spawn` or `tokio::time` outside `Tokio`. The I/O traits of tokio and `tokio::sync` are free to use.
- Every `select!` is `biased;`. Without it, tokio polls a random branch first, and the simulator cannot repeat a run.
- A task that the crate spawns has no traceparent: `traced` gives it through a task-local of the caller. So build the frame of a call on the task of the caller.
- Each wait of a task of the pool also ends at the close: use `unless_closed`, `pause`, or `until` with a check of `closed`. Else the task keeps the state of the pool for ever.
- The crate uses tokio, and `zoe-py` links tokio only through it. It never depends on rmcp (ADR 0035).
- `cache/mapping.rs` holds the `unsafe` code of the cache, and `unanswered` in `liveness.rs` the only other one. Each item has its own `#[allow(unsafe_code)]` and a `SAFETY` comment. The workspace lint `unsafe_code = "deny"` stays.
- A change of the wire protocol is a stop-and-ask. A byte or a name that the server shares comes from `zoe-wire` (ADR 0055).

## The connection

- The reader handles the frames in order. It raises `last_tid` before it gives on an invalidation or the reply of a `tpc_finish`. So when that reply comes, each invalidation that the server sent before it is in the channel. The pool and the cache depend on this order.
- Subscribe to the invalidations first, then read `last_transaction`. In the other order, a commit can come between the two steps.
- `Client::last_transaction` is the position of the connection, not the last tid that a consumer got. `Pool::last_transaction` gives that one.
- A receiver that gets `Error::Lagged` missed commits. Treat its cache as stale.
- Write each frame with `protocol::write_bytes`, which flushes. A TLS stream can keep the end of a frame until its next write.
- The data of a reply moves from the buffer of its bin into the `Record`. A cold load copies its data three times: from the socket, into the cache, and into the `bytes` of the binding. Add no other copy.
- A drop sends its frame with `send_later`, which never waits. Give it as `keep` what the next transaction waits for: the commit lock or the lease. `keep` drops only after the frame is in the channel. So the `tpc_begin` of the next transaction comes after the `tpc_abort` or the `unlock_intent`.
- Send a call of an extension only when the server accepted the extension: `check_extension` in `Client`, the flags of `Accepted` in `Transaction`. Else fail with `Error::Unsupported` and send nothing.
- A new error gets its exception in `client_error` of `crates/zoe-py/src/client/convert.rs`. `Error` is `#[non_exhaustive]`, so the compiler does not ask for it there.

## A peer that is gone

- A TCP socket of the client gets `liveness::keep_alive`, and its two halves come from `liveness::split`. Keepalive alone does not find a dead peer on Linux while bytes wait for it.
- Never set `TCP_USER_TIMEOUT`. It also ends the connection of a live peer whose window is closed, such as a client that stops reading for some seconds.
- The options and the checks are in `Tokio` and below. A stream of another runtime, as the simulator's, has none.
- `liveness::BOUND` is the 5 seconds that the documents promise. A check at compile time compares it with the times of the module.

## The transactions

- A new call of `Transaction` runs `check` first. After a failed vote, only `tpc_abort` can go out. The server closes the connection when a call without a reply fails, such as a `storea` outside a transaction.
- A small store can wait in `staged` until the next call of its transaction, or until 64 KiB wait: it does while another transaction of the pool is open. So send each other call of a transaction with `Transaction::notify`, or with `call_at` and `staged`: never with `inner.notify` or `inner.call`, which pass the stores that wait. Only `tpc_abort` passes them, because the server never needs them then.
- The frames leave `staged` only when the queue of the writer has room (`Inner::send`). Never take them before a wait: a caller that drops the future then loses stores that it was told are fine, and the vote passes without them.
- The crate resolves no conflict. After `vote_listed` with conflicts, the transaction is open and the server keeps its locks. The caller stores each resolution and votes again, or aborts.
- A new call that writes an oid also records the write in `PoolTransaction`: `keep` with its data, or `forget` without. The turn gives only these writes to the cache. A write that is not there leaves the old revision current.

## The pool

- The listener never commits. Its stream gives the order of the deliveries, and the server sends a connection no invalidation for its own commits.
- The dispatcher applies a tid to the cache before the consumer or the finish gets it. It takes the next tid only after the confirmation of the last one. ZODB takes its snapshots at the delivered tid, so never change this order.
- A finish counts as in flight from before its frame goes out. Else the dispatcher can give the tid of the pool to the consumer as the tid of another client. A finish that fails or drops leaves the hold through the drop of `InFlight`. A finish that stays in the hold blocks each later tid of another client.
- The caller of a delivery or the holder of a `Turn` never waits for the pool, because the pool waits for it. It calls `sync(false)` and `last_transaction`, never `sync(true)` or `settled_transaction`.
- A pool needs a consumer that confirms each event. The dispatcher waits for it.
- A connection or a slot of another `generation` never goes back to the pool, and its finish sends nothing. Compare the generation under the mutex of the state.
- A call that keeps state on the server, such as an iterator, goes on the listener with `call_on` and its generation. The next server gives the same id to other state.

The locks of the pool:

- The order is the mutex of `State`, then the `RwLock` of `Server`. Never take the mutex while you hold the `RwLock`.
- A writer that changes the listener or adds a connection holds the mutex too, so the listener and the generation change together. Only `forget` takes the `RwLock` alone.
- Hold both for short sections, never across an `await`.
- Call `bump` after each change of the state that a waiter waits for.

## The cache

- The semantics are those of `ZEO.cache.ClientCache`. A doubt is a miss.
- A hit takes no lock and writes nothing. The copy of an old entry to the head of the ring runs only when `try_lock` gets the writer lock.
- `Cache::store` takes the position that the reader took when the reply arrived (`Client::load_before_at`). Never give it the last tid of the time of the store: a stale reply then enters the cache as current.
- One layout serves the mapping in memory and the file. Do not write a second one. A change of the layout changes the version, the last byte of `MAGIC`.
- Every word of the mapping is an atomic. A writer moves `head`, then runs a release fence, then writes the entry, then points the slot at it. A reader copies the entry, then runs an acquire fence, then reads `head`. Keep both orders.
- A new writer takes the writer lock and returns when the cache is disabled. It calls `mark` before its first write to the mapping, and writes nothing when `mark` returns false. Without the mark, a restart of the machine can leave a damaged file that looks clean.
- A hit runs on the thread of the caller, often with the GIL. So its copy never pays the mark of the file, which is a sync.

## TLS

- The client always checks the chain of the server certificate. `check_hostname(false)` turns only the name check off.
- A failure never falls back to a stream without TLS.
- `ChainOnly` calls the chain check of rustls itself. Do not replace it with the webpki verifier and a filter of its name errors: a name error can then hide an error of the chain.
- A certificate of the system store is never pinned.
- An error of a file of TLS names the file.

## The admin client

- `admin.rs` runs on `std::net` in the thread of its caller. It has no runtime, no task and no TLS, and it adds no dependency. No other module of the crate calls it.
- A rule of the admin port on the side of the client goes there. It holds the only parser of the head of a reply and the only form encoder of the crates.
- Each caller keeps its own texts of the errors.

## The lists that must stay equal

- The extensions whose calls are here, `zoe_wire::extension`, and `_NATIVE_EXTENSIONS` of `zoe.zeo._native`, which `zoe.zeo` declares.
- `PREFETCH_REFERENCES` and `PREFETCH_SCAN_LIMIT`, and their values in the specification ("Prefetch-then-touch"), in `docs/reference/zope-conf.md` (`prefetch-references`) and in `docs/guide/clients.md`.
- `HEARTBEAT_INTERVAL` is the interval of a stock client, which `docs/reference/cli.md` names. It stays below the default of `--idle-timeout`.

## Known limits

- `TRANSACTION_CALLS`, the calls that `Pool::call` and `Pool::notify` refuse, lacks the calls of the extensions, such as `kv_set`. On the listener, such a call without a reply makes the server close the connection.
- A load of the binding looks up the cache before `Pool::load_before`. When the reply of a load in flight lands between the two, the load sends a second request.
- The client refuses a v1 certificate of the server: webpki does not read it.
- In a directory of `authenticate`, the client reads every file. OpenSSL reads only the hashed names of `openssl rehash`.
- A program that cuts a cache file while a client maps it kills that client with `SIGBUS`. The `flock` keeps only the clients of ZOE apart.
- On NFS, `flock` becomes a POSIX lock, which belongs to the process. A second open in the same process then gets the lock, and two caches write one file. `zc.lockfile` of ZEO has the same limit.

## Tests

- A test against a server runs `zoe_server::serve::Server` in the test process, through `tests/common/`. A test of an order of frames runs a scripted server behind a `Runtime` of its own, as `tests/runtime.rs` does.
- Build the bytes of a scripted server without `zoe-wire` (`bin8`). Else a test does not see a change of `zoe-wire`.
- A test that needs a fixed order of the tasks runs on one thread, the default of `tokio::test`.
- The repository holds no key. A test makes its certificates with the `openssl` command.
- A test that sets an environment variable runs a child process, because the environment belongs to the process.
- The simulator runs this crate too: `simulation.rs`, `simulated_pool.rs` and `simulated_kill_loop.rs` in `crates/zoe-server/tests/`. The tests through `zoe.zeo.ClientStorage` are `python/zoedb/tests/client/test_native_*.py`.
