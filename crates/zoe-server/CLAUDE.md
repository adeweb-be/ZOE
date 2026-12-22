# zoe-server

The `zoe` command: the binary `zoe`, its subcommands, and the `zoe serve` process, a tokio server that speaks the ZEO 6 msgpack protocol. Specification: "Server mode", the naming table, F8, F14, F25 and F26. ADR 0028 records the decisions of the command.

## Layout

- `src/main.rs`: the binary `zoe`. It only calls `cli::main` and exits with its code.
- `src/cli/`: `zoe_server::cli`, the command line. `mod.rs` parses and runs, `convert.rs` holds `zoe convert`, `pack.rs` holds `zoe pack`, `verify.rs` holds `zoe verify` and its `--backup`, `backup.rs` holds `zoe backup`, `restore.rs` holds `zoe restore`, `migrate.rs` holds `zoe migrate`, `rename_class.rs` holds `zoe rename-class`, `fork.rs` holds `zoe fork`, which calls `Store::create_fork_with` with the key of an encrypted base and prints the fork tid, `rekey.rs` holds `zoe rekey`, which calls `Store::rekey`, `catalog.rs` holds `zoe catalog rebuild-text`, which calls `zoe_catalog::text::rebuild` (with the feature `text` in every build, so the console script has it too), and `zoe catalog rebuild-vectors`, which calls `zoe_vectors::rebuild` with the provider of its `embed-*` options, or with `--index-only` the backend of its `vector-*` options; it takes the options of `serve.rs` (`EmbedArgs`, `VectorArgs`), and the backend `qdrant` only in a build with the feature `serve`.
- `src/cli/replay.rs`: `zoe replay` (ADR 0068). It reads a record of the conflict log, or a committed transaction, makes a fork with `Store::create_fork_with`, stores the transaction on the fork, votes with `vote_resolving` and aborts. `PythonResolver` is the vote of `--python`: `cli::main_with` takes one, the console script gives `zoe-py`'s, and `cli::main`, the binary, gives none, so `--python` fails with 1 there.
- `src/conflicts.rs`: `zoe_server::conflicts`, the conflict log (ADR 0068, sections 3 and 6): `ConflictLog`, the snapshot of a vote, the line of a record, its id and its read. It compiles without the feature `serve`, so `zoe-py` writes the same records as `zoe serve`, and `zoe replay` reads them in every build.
- `src/extension.rs`: the transaction extension, a pickle in the store and a msgpack map on the wire, on the opcodes of `zoe_pickle::opcode`. It compiles without the feature `serve`, because `zoe replay` reads the read set from it in every build.
- `src/cli/scrub.rs`: `zoe scrub`. It opens the store with `verify::open_checked`, as `zoe verify` does, and runs `Store::scrub`. `open_checked` opens with `Options::damaged_headers`, so a header of a retention window that does not read is a fault of the scrub and a finding of `zoe verify`, not a store that no tool opens (ADR 0066, amendment of ZOE-379).
- `src/cli/export.rs`: `zoe export --parquet`. It opens the store with Loupe's `Folder::open` and calls `zoe_convert::export_parquet`. Without the feature `parquet` it fails with 1 and names the `zoe` binary. The feature `parquet` is on by default, and `zoe-py` turns it off, so the extension never links the Parquet writer.
- `src/cli/feed.rs`: `zoe feed`, on the blocking client `zoe_client::admin`. With `--consumer`, it starts after the position of a named consumer of the feed, and acknowledges the tid of its last printed line on a connection of its own: the first line at once, then at most once a second (`ACK_EVERY`), and at the end of each stream, before it connects again. A reply 400, 403, 404 or 410 (`is_final`), to the request of the feed or to an acknowledgement, ends it with 1 and the message of the reply; another failure gives a new connect after a wait. The first connect that fails after the start or after a stream writes its reason to stderr as one line, the next tries write none, and the stream that then starts writes one line (`Notes`). An acknowledgement waits at most `HEAD_WAIT` (10 s) for its reply, and `ACK_EVERY` counts from its end, so a port that never replies does not stop the lines. Without the feature `serve` it fails with 1 and names the `zoe` binary.
- `src/cli/admin.rs`: `zoe admin drain`, `resume`, `subscribe`, `acknowledge`, `unsubscribe`, `consumers`, `clients` and `locks`, on the blocking client `zoe_client::admin`. It shares `--admin` with `feed.rs`. `client::send` takes the wait for the reply: none for `zoe admin`, because a drain replies when the storage is quiet. It prints the JSON reply on stdout, and fails with 1 on another status than 200. Without the feature `serve` it fails with 1 and names the `zoe` binary.
- `src/cli/serve.rs`: `zoe serve`. Without the feature `serve` it fails with 1 and names the `zoe` binary.
- `src/cli/config.rs`: the TOML configuration file of `zoe serve`. It compiles only with the feature `serve`, so the extension never links the TOML parser.
- `src/cli/mcp.rs`: `zoe mcp`, on a store folder (`--path`) or on a storage of a running server (`--server`, `--storage` and the TLS options `--tls-cert`, `--tls-key` and `--tls-ca`), never both. It calls `zoe-mcp`. With `--admin` (`ZOE_ADMIN`, the twin of `zoe feed` and `zoe admin`), which needs `--server`, it gives the tail resource of the storage: `src/cli/tail.rs` holds `Follower`, a thread that reads `GET /feed` of the admin port through the client of `feed.rs` (`feed::client::stream`), keeps the newest `zoe_mcp::TAIL_LINES` lines and moves a `watch` after each line. Its first fill reads the last published tid from the header `Zoe-Last-Tid` of a stream after the largest tid, then streams after windows of tids before it that double, until a window gives 100 lines or starts at 0; a 410 starts at 0. It then follows the stream of the last window, and connects again after the tid of its last line, after a wait that doubles from 1 s up to 30 s. A read before the first fill waits for it, at most 20 s, and gives the message of a reply 400, 403, 404 or 410. The options of a server conflict with `--path`, because clap drops the requirement of `--server` while `--path` is present. `ZOE_STORAGE`, `ZOE_TLS_CERT` and `ZOE_TLS_KEY` are twins of `zoe serve` too, with another meaning there. `--principal` (`ZOE_PRINCIPAL`), which needs `--server` and conflicts with `--path`, and its flags `--principal-inactive` and `--principal-history`, which need it, give the principal of the session (ADR 0074): `mcp::principal` checks the tokens with `zoe_mcp::Principal::parse` under the feature `serve`, so a bad list is a usage error. A session with a principal gives no tail, also with `--admin`. Without the feature `serve` it fails with 1 and names the `zoe` binary.
- `src/qdrant/`: the backend `qdrant` of the vector indexes (ADR 0073, section 5). `mod.rs`: `QdrantKeys`, the keys `qdrant-url`, `qdrant-api-key-file` and `qdrant-prefix`, their syntax, their check for a backend and the read of the API key; it compiles in every build. `backend.rs`, with the feature `serve` only: `Client`, the gRPC client of Qdrant on the runtime of the server, and `Qdrant`, the index of one catalog, text index and model in its collection, which implements `VectorIndex` and `zoe_vectors::index::External`. The extension module links neither qdrant-client nor tonic.
- `src/serve/`: `zoe_server::serve::{Server, ServeOptions, StorageOptions}`, the server as a library. The binary and the Rust tests run it. `mod.rs` holds `Server`, its start and its stop, `options.rs` the settings and their defaults, `listener.rs` the ZEO port: its socket, the accept loop, the TLS handshake and the count of the tasks (`Tasks`, `spawn_counted`). `mcp.rs` holds the MCP listener of `--mcp-listen`: the check of its address, its accept loop with the bound of the connections and the TLS handshake of the shared `Tls`, `Counts`, the `zoe_mcp::Observer` that counts the sessions, the calls and the refusals in the `Metrics` of the storages, and `Hosted`, the `zoe_mcp::Catalogs` of a storage: the mirrors of its hub (`Mirrors::answer_read`, the reply of `zoe_catalog::encode_reply`), `Store::text_before`, `Store::kv_get`, `Store::kv_scan` and `Store::kv_generation`, through the weak reference of `Exported`. `mask.rs` blocks and unblocks SIGTERM and SIGINT around the install of their handlers.
- `src/defaults.rs`: the defaults that `zoe serve` and the command line share: the queue sizes, the shutdown and idle timeouts, and the defaults of a store. It compiles without the feature `serve`, so `cli/serve.rs` takes its defaults from it (`default_value_t`, `default_value`) and never copies them.
- `src/settings.rs`: `StoreSettings`, the settings of a store that the core reads. `set` reads the text of a key: the parser and the range of each key stand there only. The options of `zoe serve` read them through `cli::serve::store_key`, and a `[storages.NAME]` table through `cli::config::storage`, which takes the keys of `TABLE_KEYS`. `ServeOptions` and `StorageOptions` hold one `StoreSettings` each, with a setter only for the keys that the Rust tests give (`lock_timeout`, `pack_gc`, `outbox_max_age`), and `StoreSettings::options` gives the `Options` of the core from the two: the value of the storage wins, `pack-gc` is true only when both say so, and the quota is the one of the storage. The module compiles without the feature `serve`.
- `src/admin.rs`: the admin port, a small HTTP/1.1 server with `/healthz`, `/readyz`, `/metrics`, `/feed` and the admin calls `POST /admin/drain`, `POST /admin/resume`, and the calls of the named consumers of the feed (ADR 0064, section 5): `POST /admin/subscribe`, `POST /admin/acknowledge`, `POST /admin/unsubscribe` and `GET /admin/consumers`, and the reads of the table of the clients of a storage, `GET /admin/clients` and `GET /admin/locks` (ADR 0062, amendment of ZOE-357). `route` sends `/feed` to `feed::request`, each path under `/admin/` to `call`, and each other path to `respond`, which gives the reply of a probe: a new probe is one arm of `respond`, and a call of ADR 0062, section 12, one arm of `call` and one of `run`. `Calls` holds what the calls act on: the `Exported` of each storage, the read pool and the default timeout of a drain. A call of the consumers names one storage; its write runs on a blocking thread of the runtime, never on the read pool, because it waits for the writer of the store, and the list runs on the read pool. A read of the table of the clients runs on a blocking thread of the runtime too (`table`), never on the read pool, so the test hook of the feature `sim` (`table_hook`, re-exported at the root of the crate) can hold it in the middle of its walk. `serve` is the accept loop on tokio, and `connection` serves one connection on any stream of bytes and any `Runtime`. It compiles only with the feature `serve`.
- `src/feed/`: the feed (ADR 0062). `mod.rs` holds `Feeds` (the storages, the read pool, the stop and the bound of the streams), the parse of a request (`request`), the start rule of a `from` before the pack watermark (`check_start`), the start after the position of a named consumer (`consumer`, in the place of `from`: 404 `unknown_consumer`, 410 `consumer_dropped`), the slices (`read_slice`) and a stream (`serve`, `Follow`). `message.rs` writes the JSON line of a transaction. `tail.rs` holds `Tails`, the `zoe_mcp::Tail` of the MCP listener: the newest `zoe_mcp::TAIL_LINES` lines up to the published tid of the hub, and the `watch` of the hub. A read takes the rows of the newest transactions after the last pack with `Store::undo_log`, newest first, then reads them with `Store::iterator`, so it costs the size of the tail. When the store has fewer transactions after its last pack, it reads with `Store::iterator` in windows of tids that double. It compiles only with the feature `serve`.
- `src/protocol/`: the frames, the messages, the table of the methods (`method.rs`), the negotiation of the ZOE extensions (`negotiation.rs`), the stores that the server serves (`storage.rs`: `NamedStorage`, `Storages`, `Queues`), the session of a connection (`session/`: `session.rs` the calls that run on many threads, `transaction.rs` the calls of the transaction, `vote.rs` the vote, `conflicts.rs` the notes of a transaction for the conflict log, `fault.rs` the exceptions, `maintenance.rs` the maintenance mode of a storage, `outbox.rs` the calls of the extension `outbox` on a consumer, `args.rs` the readers of the arguments, `tests/` its tests by topic), the concurrent calls of a connection and the read pool (`pipeline.rs`), the compression pool of the staged pickles (`compress.rs`), the iterators of a connection (`iteration.rs`), the blob streaming (`blob.rs`), the status of a storage, the times of the protocol, the invalidations of a storage (`invalidation.rs`) and the two queues of each connection (`sending.rs`) and the metrics of each storage with their text format (`metrics.rs`), the catalog mirrors of each store, the call `catalog_query` and the metrics of the catalog (`catalog.rs`), the read of the send queue of a socket (`send_queue.rs`), and the progress of the bytes that go out to a client (`progress.rs`). The bytes and the names that the server shares with `zoe-client` come from `zoe-wire` (ADR 0055): the frame length, the heads of a msgpack bin and array, the constants of the protocol, the class names of the exceptions, the names of the extensions, and `p64` and `u64_of`. It compiles only with the feature `serve`.
- `src/serve/failures.rs`: `AcceptFailures`, the wait and the bounded log line after an accept that fails, which the accept loops of `listener.rs`, `mcp.rs` and `src/admin.rs` share, and `Sparse`, a log line at most once in 5 seconds with the count of its events. `src/protocol/newcomer.rs`: `Newcomers` and `Newcomer`, the bounds of the connections that did not register. `src/cli/descriptors.rs`: the raise of the soft limit of open files, which only the command calls, never `Server::start`: a library must not change a limit of its process.
- `src/telemetry.rs`: the traces: the span of a call (`request`), the OTLP exporter that `ZOE_OTLP_ENDPOINT` starts (`Telemetry`), the processor that gives each span `zoe.storage`, and the filters of the log lines and of the traces. It compiles only with the feature `serve`.
- `src/tls.rs`: `TlsOptions` (re-exported by `serve`) and `Tls`, the TLS of the ZEO port: it reads the PEM files and runs the handshake of a connection. The PEM loader, `Pinned` and the DER reader are in `zoe_wire::tls` (ADR 0055). It compiles only with the feature `serve`.
- `src/runtime.rs`: the trait `Runtime` (spawn, spawn_blocking, sleep, now), `Tokio`, its implementation for production, `block_on`, the wait of a blocking thread for a channel, and `Counting`, a runtime of the tests that counts the handoffs of a connection. It compiles only with the feature `serve`.
- `src/sim/`: `zoe_server::sim`, the deterministic simulator (N18). `mod.rs` holds the API (`Simulation`, `Faults`, `Report`) and the driver, `world.rs` the shared state, the timers and the baton of the threads, `net.rs` the simulated network, `disk.rs` the clock, the waiter and the disk of the store, `server.rs` the runtime of the simulation and the accept of a connection, `client.rs` the clients on `zoe-client`, `pool.rs` the clients on `zoe_client::Pool` and the checks of their deliveries, `tree.rs` the BTree of the split writers and its check, `feed.rs` the consumer of the feed (`Simulation::feed`), `drain.rs` the actor of a drain (`Simulation::drain`), `rng.rs` the seeded numbers. It compiles only with the feature `sim`.
- `src/protocol/fuzz.rs`: `zoe_server::fuzz`, the entry of the fuzz targets. It reads bytes as the server reads the bytes of a client. It compiles with the feature `fuzz`, and in the unit tests, so `just check` and `just test` cover it.
- `fuzz/`: the cargo-fuzz targets `frame`, `handshake`, `merge` (tier 1 of the conflict resolution, `zoe_core::merge::tier1`), `fields` and `plan` (the decoders of the plan and of the overlay of a `catalog_query`), and their seeds in `fuzz/corpus/`: `fuzz/corpus/generate.py` writes those of `frame` and `handshake` from the wire traces, `fuzz/corpus/generate_merge.py` those of `merge` with ZODB, and `fuzz/corpus/generate_plan.py` those of `plan` with msgpack: a plan, then for the seeds `overlay*` an overlay. It is a workspace of its own with its own `Cargo.lock`. `just check` checks its format and type-checks its targets with its lock as it is. The target `handshake` keeps a `Server` in a static, so `Server` must stay `Sync`: `tests/server_sync.rs` fails to compile otherwise. `just fuzz` builds and runs the targets.

### The command

- `cli::main_with` is the one parser of the binary and of the console script. It runs inside the Python process: it returns the exit code, never exits the process, never panics on an error of the user, and flushes stdout at its end.
- The exit code is 0 on success, 1 on a failure and 2 on a usage error. A report that lists a finding is a failure, also when the command did the rest of its work. Scripts rely on the code.
- stdout carries only the report, the help and the version. Every other line goes to stderr, because a script reads the report. The stdout of `zoe mcp` carries only MCP messages. Another thread writes them, so never hold the lock of stdout.
- A usage error changes nothing on disk. A check that clap cannot make goes into the `check` that `cli::parse` calls, or into `serve::configure`. In `run`, it exits with 1.
- Each option and argument has a `ZOE_*` twin, and its help names it. The command line wins over the twin, and the twin over the file of `--config`.
- A new option of `zoe serve` is a key of that file with no other change. A key of a `[storages.NAME]` table also needs a row in `settings::TABLE_KEYS` or an arm in `config::storage`.
- Read the file of `--config` once. On macOS, `zoe.serve` gives it as `/dev/fd/N`, and a second open starts where the first read stopped.

### The key options

- They have no `env` of clap: with it, a variable would win over the source that the file names. Use `KeyArgs`, or `KeySource::choose` with `crypt::NEW` for a new key.
- No option and no key of the file takes the text of a key: every user of the host can read the arguments of a process. No report, message, log line or metric holds a key. A key id can go out.

### The opens of the command

- A command that only reads opens the store with `cli::open_read_only`, or with `cli::open_with_blobs` when it reads blob files. The second one refuses a wrong blob directory before the command writes anything. On a store that was closed cleanly, neither changes a byte.
- A command that writes an existing store opens it with `pack::open_existing`. `Store::open_with` makes a new store when `--path` is wrong.
- A read-only open takes the lock of the store too, so it fails while a server holds the store. Only the base of a fork opens with a shared lock, for `zoe fork` and `zoe replay`.
- `Store::open_read_only` repairs nothing. A test of a stop opens the store with it: a repair would hide a stop that did not close the store.
- The two guards of `zoe convert --to-data-fs` run before the conversion, so a refusal writes nothing. The guard of the classes of `zoe.plone` has no exception: a client without `zoedb` loads such a record as a broken object.
- A new persistent class of `zoe.plone` joins a table of `test_zoe_convert_plone_classes.py`. It also gets an entry in `WAYS_BACK` when `zoe.plone:uninstall` does not give its stock value back.
- A command takes the time of day from its `Clock`, so a test gives its own.

### Lists that must stay equal: the command

- The options and their twins, and their rows in `docs/reference/cli.md` and `environment.md`. `test_reference.py` compares them.
- `REGISTRY_PREFIX`, `MARKER` and `MARKER_LAYOUT` of `cli/convert.rs`, and `PREFIX`, `MARKER` and `LAYOUT` of `zoe.plone.registry_rows`. With another prefix or key, the guard finds no moved registry, and the `Data.fs` loses its records.

## Invariants of the server

### The runtime and its threads

- tokio, `zoe-wire` and rmcp come only with the feature `serve`. `zoe-py` builds this crate without it: `cargo tree -p zoe-py -e normal` must not list rmcp.
- The code of a connection, of an admin connection and of the feed reaches its tasks, blocking threads and timers only through `runtime::Runtime`: the simulator drives no task and no timer of tokio.
- No core call runs on a runtime thread: it stops the other connections there.
- A blocking thread waits only through `runtime::block_on`, never with `blocking_recv` or `blocking_send`. A runtime thread never calls `block_on`.
- Write `biased;` in each `select!`. Otherwise the order of the branches is random.
- A new user of a blocking thread that can wait needs a bound of its own, and a term in `pipeline::server_threads`. Otherwise it takes the threads of the loads.

### The calls of a connection

- Choose the lane of a method (`method::Lane`) by what its call waits for. A call that waits for its client, for an object lock or for a long write never runs on the read pool: it can stop every load. Two calls wait there, with a bound: `sequence_next` for one write, and a catalog query for `--catalog-wait`.
- Each call that touches the open transaction or the intent locks has the lane `Transaction`: the core answers `WrongThread` to a second thread.
- When later calls must see the effect of a call, as of `set_client_label`, its lane ends before the next call.
- A thread that ends when its queue is empty checks the queue and marks its end under one lock (`Lane::leave`, `compress::Running::run`). Otherwise a call or a job that arrives between them waits forever.
- The reader polls the wait for a place once, then gives it to a task. This keeps the writes outside a transaction in the order of arrival.
- After a stop, start no pack and no write, also with a free place: it would pass one that the stop ended. A write that did not run gets no reply: an error would reach the caller, but after a close the native client calls again.

### The tickets and the replies

- The reader takes the ticket of a call before the call starts: the slot, then the turn or the count, then the room. So no call waits to put its reply, and a slow client stops only its own connection.
- A frame of the session takes its place and enters its queue under one lock (`Sending::order`). Make the frame first: the writer sends in the order of the places.
- Lock order: the mutex of the hub, then `order`. Only a `loadBefore` reply takes both. Never wait for the hub while you hold `order`: the commits of the storage stop.
- Each frame of the session goes through `Flow::charged`, else it escapes the bound of 1 MiB.
- A download holds no room while it waits for the next one. Otherwise downloads wait for each other in a circle.
- `tpc_finish` replies only after the commit is durable.

### The compression jobs

- The first vote waits for its jobs before it takes a lock. Otherwise other votes wait for the compression.
- The vote encodes each job that no thread took. It never waits for a thread to start: the blocking pool can be full.

### Frames

- Check the length of a frame before you reserve memory, and reserve at most 1 MiB before its bytes arrive.
- Decode the bytes of a client only through `message.rs`. It bounds the values and the depth before rmpv builds a value. Otherwise a frame of nils costs 40 times its size, and a deep frame can overflow the stack.
- The bytes of a client close only its own connection, and never cause a panic. Give a new form of frame to `tests/fuzz_smoke.rs` and `fuzz/`.
- Each write of a frame ends with a flush, in the `select!` of the close. Without the flush, the end of a reply over TLS waits for the next frame. Outside the `select!`, a client that reads nothing blocks the close.

### The simulator

- Only the dev-dependency of this crate on itself turns on `sim`.
- One seed gives one trace. So the order of a `HashMap` never decides what a frame holds or what wakes first.
- One thread runs at a time. Never wait in `block_on` while you hold a mutex that another thread takes: the run hangs.

### Logs and traces

- stdout carries only the lines `admin`, `mcp` and `listening`, in this order. Log through `tracing`, never with `eprintln!`.
- Put a text of a client only in a `&str` field, never in the message or a `%` field. Only that field is quoted, so a line feed forges no line.
- Work for a session runs inside `Session::span`, also the drop of its transaction. The span names the client and the storage.
- No log line and no span attribute holds pickle bytes, a user or a description.
- The core names no storage and no OpenTelemetry type. The context of the span `request` gives `zoe.storage` to the spans inside it.

### Lists that must stay equal: runtime and connection

- The lane of a method in `METHODS`, and the `dispatch` with its arm: of `Transaction` for the lane `Transaction`, else of `Session`.
- `INTERFACES`, and the `__iro__` of `zoe.Storage`.
- The keys of `Status::items`, and those of ZEO 6's server, in its order.

### Known limits: runtime and connection

- Nothing bounds the memory of many connections together.
- The reader reads nothing while it waits for a slot. So when 4 downloads, packs or writes wait for a place and one more call arrived, the server sees late that the client is gone.
- With `--idle-timeout 0`, clients that read nothing keep the places of the downloads, and the next downloads wait.

- `--lock-warn` (`ZOE_LOCK_WARN`) and `--transaction-warn` (`ZOE_TRANSACTION_WARN`) are `lock-warn` and `transaction-warn` of the core, in whole seconds with the syntax of `--lock-timeout` (`StoreSettings::lock_warn`, `StoreSettings::transaction_warn`). Without them, or with 0, the core logs no lock and no transaction, and `zoe_long_locks_total` and `zoe_slow_transactions_total` stay at 0.

### The start of `zoe serve`

- A new step of the start that can fail and needs no store (a port, a log file, a key, a provider) comes before the stores open. So its failure creates no store.
- Start no thread before `block_stop_signals`. A signal that such a thread takes while the handlers are installed is lost, and the server never stops.
- Give the key options no `env` of clap: a source in the configuration file must win over the variables.

### The admin port

- The port has no authentication. `route` calls `refusal_of_a_page` first, before the method, the parameters and the stores. A new path under `/admin/` gets its two checks. A new path elsewhere that changes the state, or shows more than the probes, needs the check of `Origin` there.
- On a loopback address, check the `Host` of every path: a page can give its own name the address of the port, and then read each reply.
- The port keeps only `Exported`, with a weak reference to the store. Upgrade it for one read only: a store that the port holds does not close at a stop.
- No reply of the port holds pickle bytes. Only the feed gives a user, a description and an extension, and it leaves out `zoe.read_set`.
- A label of a metric never names a client, an address or a user. Escape each value with `metrics::escape`.
- A vote and a finish change the table of the clients only through the atomic and the `OnceLock` of `Shown`. With a mutex there, a commit waits for a read of the table.

### The MCP listener

- An address that is not loopback needs TLS with a client CA (`mcp::check`): the tools give decoded object state. Only there does the listener take any `Host`: on a loopback address, the check of `Host` stops a page.
- `Hosted` and `Tails` keep only weak references, and read on the blocking pool, never on the read pool or in the hub. They take the mutex of the hub only for `published`.

### The feed

- Make each check before the head of the stream. After it, the status cannot change, and a failure only ends the stream.
- Never read past the tid of `Invalidations::watch`: such a commit is not published.
- Write whole lines only: the consumer continues after the tid of its last line.
- Hold no thread while a write waits for the consumer. The hub keeps no queue for a stream.

### The maintenance mode

- Refuse with `Fault::maintenance` (`StorageError`), never with `ReadOnlyError`: a client with `read_only_fallback` then registers read-only and stays.
- Each registered connection holds a `Joined`, and each transaction a `maintenance::Mark`, until its end. The drain waits only for them.
- Mark the first vote before it takes a lock. The drain waits for each vote that started, also for one that waits for a lock.
- Each step of `settle` that changes the storage checks, under the mutex, that its own drain runs. Else a call that runs on after a resume closes new connections.
- `register`, `tpc_begin` and the first vote take the mutex of `Maintenance`: never wait or call the core under it.
- Each wait of a connection takes the `Stopping` of that connection, never the signal of the server, which does not show a drain. Run each connection beside `Stopping::dropped`. Else a client that reads nothing holds the drain.

### The extensions

- A stock client never sees an extension. A connection that declared none gets no key `extensions`, no new method and no other form of a message.
- A new extension is a name in `zoe_wire::extension` and an entry of `SERVED`. Its method is a row of `METHODS` with `.of(extension)`. Without `.of`, a stock client can call it.
- The dispatch does not guard an extension without a method. Check the declaration where it acts, as `Session::traces` and `Session::server_writes`.
- Leave out an unknown name of a declaration, with no error. Else a newer client cannot register.
- A write outside the transaction checks `Session::read_only` before it calls the store: the store of a read-only client can be open for writes.

### The hub and the invalidations

- Each store has one hub. Each way to commit, a restore too, publishes through it exactly once.
- The hub never waits. A full hub queue closes its connection, and `Mirrors::committed` only records a tid. Only `read_put` reads the store under the mutex, after `LOAD_TRIES` reads.
- `subscribe` reads the published tid and adds the connection under one hold of the mutex. Else the client misses an invalidation.
- Tell a client the last published tid, never `Store::last_transaction`: the store shows a commit before the hub publishes it. `NamedStorage::new` gives the outbox the same bound.
- A `loadBefore` reply goes in through `put_since` or `read_put`, with no record and no next serial after the published tid. Else the client keeps an old record as the current one.
- When the oids of a commit do not read, close the other connections or reply nil. A short list leaves an old record in a cache.
- The `info` and the reply of a commit are one message (`push_message`). As two, they close the client when its hub queue holds one message.

### The catalog mirrors

- `Catalog::start` calls `follow` before it reads the published tid again. In the other order, a commit escapes the mirrors.
- Each end of the server, a failed start too, calls `stop_catalogs` before the stores drop: a build holds its store.
- An encrypted store has no text index and no vector index: their files hold plain data. Each new way to a text or a vector clause refuses it.

### The sweep and the scrub

- Both hold a store only during a round or a walk. They check the stop between two steps, and start no walk after it.
- A walk of the scrub runs on its own thread, never on the read pool or the blocking pool. Its log lines hold no payload.

### Lists that must stay equal: options, admin port, hub and extensions

- A metric: `metrics::render` or `catalog::render`, and the table of `docs/reference/metrics.md`.
- A call of the admin port: `admin::call`, `cli/admin.rs`, and "The admin calls" of `docs/reference/protocol.md`.
- An extension: `SERVED`, and "Extensions" of `docs/reference/protocol.md`.
- The check of the MCP address: `mcp::check` and `cli/serve.rs`.
- The cap of a call with a plan, `_CAP_VALUES` and `_CAP_BYTES` of `zoe.plone`, stays below `message::MAX_VALUES` and the default of `--max-frame-size`. A longer frame closes the connection.

### Known limits: options, admin port, hub and extensions

- 64 connections that send nothing hold the probes for up to 2 seconds. An admin call holds its place until its reply.
- After its timeout, a drain closes the connections, then waits without a bound for the calls that run in them.
- A panic inside `finish_after`, after its batch is durable, gives no tid. The hub then publishes no later commit of that store until a restart.

### Tests: options, admin port, hub and extensions

- A request to the admin port on a loopback address sends `Host: zoe`, a loopback name or no `Host`. Another name gets 403.
- `admin::table_hook` stops a read of the table of the clients in its middle. Use it, not a sleep.
- Give a new form of a plan, a clause or a filter to `fuzz::read_plan`.

- A read-only storage refuses a transaction with `ReadOnlyError`, at the vote.

### TLS and the read-only clients

- Read the files of TLS before the server binds a port or opens a store: a failed start creates no store.
- A client certificate matches by its bytes only a certificate of `--tls-client-ca`. `Tls::load` gives these pinned certificates to the verifier of the handshake and to `Access::Writers`. A pinned certificate of the read-only client CA could write.
- The signature of the handshake always goes to rustls, also for a pinned certificate: a certificate is public.
- `pack` refuses a read-only client (`Session::read_only_client`), not each read-only connection: `zeopack` registers read-only. A pack deletes data.
- Open a read-only store with `serve::open_read_only`, never with the opener of `Server::start_with`. It repairs the store that a killed writer left, then checks the blob directory. The read-only open of the core does neither.

### The calls of a transaction

- A call without a reply has two ways to fail. An error inside `Open::stage` drops the core transaction, which releases its locks, and fails the vote. An error that the method returns closes the connection. Return one only where ZEO closes the connection.
- After the first error, no call stages and no upload creates a file.
- The transaction keeps its locks between its two votes: each new end between them must drop the core transaction.
- Give the `LockCancel` of the session to each core transaction and to each `IntentLocks`. Without it, the vote of a gone client keeps its locks until the lock timeout.
- When `Txn::finish_after` returns, the commit is durable. Publish it on each path, also when a later step fails: each later commit waits for its publication.
- Only the thread of the transaction checks the transaction timeout, between two calls (`run_lane`). A timer elsewhere can cut a `tpc_finish`. The time starts at the first vote that keeps its locks, also one that lists conflicts.
- The intent locks belong to the thread of the transaction. So `lock_intent` runs in the lane. A `tpc_begin` that fails releases them, and `intent_hold` bounds them without a `tpc_begin`.

### The end of a connection

- A new cause of an end takes one of these signals:
  - `Ended`: a call failed the connection, or its reply found no writer. No call that waits starts.
  - `Sending::close`, or a `Closer`: the hub and the timeouts. The writer stops at once.
  - `Stopping::close`: a drain, as a stop of the server. The calls that arrived run and get their replies.
  - `Stopping::drop_task`: the task drops at once.
- A call that started runs whole, after each end.
- Cancel the lock wait (`Calls::end_lock_wait`) before `Calls::finish`, which waits for the vote. Do not cancel it at a stop or a drain: a `tpc_finish` that arrived behind that vote can still commit.
- Each task and thread of a call holds a `Mark`, so `Calls::finish` waits for it. A panic in it ends the connection (`EndOnPanic`). Else the client waits for ever.
- A download, a pack or a write waits for its place in a task (`wait_for_place`), never on a thread. No pack and no write starts after a stop.
- The writer ends when the last clone of `Sending` drops. A value that outlives the calls holds a `Closer`. With a `Sending`, the socket stays open.

### The bounds of a silent client

- Each wait for a client ends at the idle timeout or sooner, the shutdown of a TLS stream too (`shut_down`). Until then, the client keeps its locks.
- The time of the reader stops while a call runs. The writer has its own bound (`progress::stalled`), which counts the bytes that the socket takes, under the TLS stream. A count of frames closes a slow client that reads a large one.
- A newcomer gives its place back when the frame of `register` arrived, before the call runs. Else a busy read pool closes clients that sent it.

### Blobs

- `sendBlob` checks the whole blob before its first chunk. After an error in the middle, a stock client keeps a partial file that fails its next download.
- Write an upload only through `Store::new_blob_file`. It seals the bytes of an encrypted store, and the next open removes the file of a killed server.
- With `--shared-blob-dir`, call `Store::blob_temp_dir` before a client can connect. The core refuses a directory that holds the files of a client and no layout file.
- The file name of `storeBlobShared` comes from the client. Give it only to `Txn::store_blob_shared`, which refuses a path.

### The iterators and the pack

- An open iterator holds no pickle and only a weak reference to the store: a read-only stock client never frees one.
- Read the pack watermark after the record, never before: a pack can run between the two reads. Leave out a record that is gone at or before the watermark. It is no deletion. After the watermark, it is damage (`CorruptTxn`).
- Clamp the tid of a pack to the last published tid, read after the wait for the place. A pack past it removes a record that `loadBefore` gives.
- A pack takes the signal of its connection, so a stop and a drain end it. Send the signal, then wake the pause.

### The close and the stop

- Linux resets a connection that closes with unread bytes, or that gets bytes after its close. A reset deletes the frames that the kernel did not send, so a client can lose the reply of a durable commit. After a stop, close through `linger`. After bytes that the protocol refuses, close through `drain`.
- Keep the order of the arms of their `select!`: `linger` checks the send queue before it drops bytes, and `drain` reads bytes before its pause ends it.
- Run `drain` beside `Calls::finish`, not before it: the locks of the transaction must not wait for it.
- A new thread that holds a store takes a signal at the start of `Server::shutdown` and a wait until the deadline before the stores drop. A store that a thread still holds does not close cleanly.
- After `register`, a session keeps only its own storage. Else one call past the timeout keeps every store open.
- Put `unsafe` code in one small function with `#[allow(unsafe_code)]` and a `SAFETY` comment, as in `send_queue.rs` and `serve/mask.rs`. The caller of `send_queue::unacked` holds the stream open: a closed descriptor can become the socket of another client.

### The conflict log and Qdrant

- A conflict record holds pickles. Open such a file with `conflicts::private_append`. Never put a pickle in a log line, a metric or a trace.
- The drop of `Notes` writes the record of a transaction that ends between its two votes. The second vote takes the snapshot out, so a conflict gives at most one record.
- `zoe replay` writes only its fork, never the base.
- Check each hit of Qdrant against the prefilter at the tid of the query, before the ranking, in each way of `search_way`. The labels in Qdrant can be old or absent, so its filter alone shows a client what it must not read. An error of Qdrant gives `unavailable`, never an unchecked result.
- `Client::run` of Qdrant blocks its thread: never call it on a worker of the runtime.

### Lists that must stay equal: transactions, blobs and stop

- The causes of an end, their bounds and what a dead host keeps: the code and "The end of a connection" of `docs/reference/protocol.md`.
- The keys of a conflict record: `conflicts.rs`, `cli/replay.rs` and section 3 of ADR 0068.

### Known limits: transactions, blobs and stop

- A stop during the mark of a pack can pass `--shutdown-timeout`. The store then does not close cleanly, but loses nothing.
- Without a socket, or when its send queue does not read, `linger` ends after 500 ms. A later byte can then reset the connection.
- A client of a shared blob directory has the trust of the server: it can put a link in the place of its file after the check.

### Tests: transactions, blobs and stop

- Past `newcomer::MOST` silent connections, the server closes the oldest: a test with more registers them.
- `BETWEEN_BLOB_READS` runs between the check and the stream of a blob, and `Server::stop_times` gives the times of a stop. Use them, not a sleep.

## Tests

- The head of a test file says what it tests. This file lists no test.
- Open a store and start a process only through `tests/common`. A child holds the locks of the test process until its `exec`, so an open beside it fails with `Locked`. A server in the test process takes `spawn_lock` for its start.
- `just test` leaves out the tests with `#[ignore]` (`commit_cpu.rs`, `load_cpu.rs`, `reply_memory.rs`), the process kill loop (`just crash`), and what `just conformance`, `just fuzz`, `just tsan` and `just plone` run.
- The tests of the backend `qdrant` fail without `ZOE_TEST_QDRANT_URL`. Never make them skip: the security suite of retrieval is one of them.
- The tests of TLS make their certificates with the `openssl` command. No key goes into the repository.
- Some tests hold a bound of the server. When your change breaks one, correct the change, not the bound:
  - threads: `idle_connections.rs` and the tests of `pipeline.rs`;
  - handoffs and copies of a load: the tests of `protocol/mod.rs`;
  - syncs: `simulated_hot_length.rs`;
  - memory, on Linux only: `large_store.rs`, `open_iterators.rs`, `frames.rs` and `fuzz_smoke.rs`.
- A simulated test that fails prints `ZOE_SIM_SEED=<seed>`. With this variable, the test runs that seed alone, with the same trace. A change of the code can change the trace, so also run many seeds, with `ZOE_SIM_SEEDS`.
- `just crash RUNS SEED` repeats the kill times, not the order of the threads. So a green repeat proves no correction.
- `just fuzz` leaves the input of a crash in `target/fuzz/artifacts/<target>/`. To repeat it, run the binary of the target on that file. `ZOE_FUZZ_SEED` repeats a run of `fuzz_smoke.rs`.
- The targets of `fuzz/Cargo.toml` and the default of the recipe `fuzz` stay equal: a target that the recipe does not name never runs.
