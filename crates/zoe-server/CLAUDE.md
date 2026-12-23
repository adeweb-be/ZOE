# zoe-server

The command `zoe`, and the server `zoe serve`, a tokio server that speaks the ZEO 6 msgpack protocol. The library part serves `zoe-py` too, without the server. Specification: "Server mode". ADR 0028 holds the decisions on the command.

The docs of a module hold its mechanics. This file holds the rules that a change can break.

## Layout

In `crates/zoe-server/src/`. The parts marked (s) compile only with the feature `serve`.

- `main.rs`: the binary. `cli/`: the command line, with a file for each subcommand. `cli/mod.rs` holds the parse, the exit codes, the key options and the read-only opens. `cli/config.rs` (s) reads the file of `zoe serve`, `cli/tail.rs` (s) follows the feed for `zoe mcp`, and `cli/descriptors.rs` (s) raises the limit of open files.
- `settings.rs`: the settings of a store. `defaults.rs`: the default values that the command and the server share.
- `serve/` (s): the server as a library. `mod.rs` holds `Server`, its start and its stop, `clients.rs` what runs for the clients, `pair.rs` the stores and the ports of a server with a peer, `options.rs` its settings, `listener.rs` the ZEO port, `mcp.rs` the MCP listener, `replication.rs` the accept loop of the replication port, `readers.rs` the read port, `mask.rs` the block of the stop signals, `failures.rs` the pause after a failed accept.
- `protocol/` (s): the protocol.
  - The bytes: `frame.rs`, `message.rs`, `method.rs` (the table of the methods), `negotiation.rs` (the extensions), `fuzz.rs` (the entry of the fuzz targets).
  - A connection: `pipeline.rs` (the lanes and the end of the calls), `sending.rs`, `send_queue.rs`, `progress.rs`, `newcomer.rs`, `blob.rs`, `iteration.rs`, `compress.rs`.
  - `session/`: the calls. `session.rs` holds those that run on many threads, `transaction.rs` those of the transaction, `vote.rs` the vote, `maintenance.rs` the drain, `fault.rs` the exceptions, `outbox.rs` and `derivations.rs` the calls of these extensions, `conflicts.rs` the notes for the conflict log.
  - A storage: `storage.rs`, `invalidation.rs` (the hub), `status.rs`, `metrics.rs`, `catalog.rs` (the mirrors), `sweep.rs`, `scrub.rs`, `clock.rs`, `resolution.rs` (the resolution log).
- `admin.rs` (s): the admin port. `feed/` (s): the change feed.
- `replication/` (s): the replication port. `message.rs` holds the messages, `leader.rs` the side of the server, `leading.rs` the wait for the standby and the steps to solo and back, `reader.rs` the side of the reader, `backup.rs` the backup of `zoe backup --server`, `standby.rs` the task of a standby, `lag.rs` the metrics of the replication, `reads.rs` what the clients of the read port see of a standby. `role.rs` moves a server with a peer between its roles, `role/elected.rs` does so with an election, and `port.rs` answers a reader in each role. `terms.rs` decides what a store does to follow a leader, and `start.rs` what a server with a peer does when it starts.
- `conflicts.rs`: the conflict log. `extension.rs`: the extension of a transaction, on the wire and in the store.
- `election/` (s): who leads a pair of servers on Kubernetes (ADR 0075). `rules.rs` decides, `kubernetes.rs` is the client of the Lease, and `driver.rs` runs both for `replication/role/elected.rs`. `testing.rs` is a Lease in memory for the tests.
- `qdrant/`: the backend `qdrant` of the vector indexes. Only its settings compile without `serve`.
- `runtime.rs` (s): the trait `Runtime`. `telemetry.rs` (s): the traces. `tls.rs` (s): the TLS of the ZEO port.
- `sim/`: the simulator, with the feature `sim`.

`fuzz/` holds the fuzz targets. It is a workspace of its own. `tests/common/` starts the servers and opens the stores of the tests.

## Invariants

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

### The runtime and its threads

- tokio, `zoe-wire` and rmcp come only with the feature `serve`. `zoe-py` builds this crate without it: `cargo tree -p zoe-py -e normal` must not list rmcp.
- The code of a connection, of an admin connection, of the feed and of the replication port reaches its tasks, blocking threads and timers only through `runtime::Runtime`: the simulator drives no task and no timer of tokio.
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
- In a run of a pair (`sim/pair/`), only the threads of the store run while a thread waits for the fold, and no other thread of the process while one syncs (`Turns::OneWriter`). A new wait of the core without a deadline, under a mutex, needs a place in `executor::one_writer`.
- The driver of a pair reads the store of a process only when `Executor::is_free` says so, and keeps no strong reference: the standby closes its store only as the sole holder.
- The servers of a pair run `replication::Role`. `sim/pair/node.rs` is its `Host`, and does the steps of `serve/pair.rs` and `serve/clients.rs`. When one of these changes, change the other.
- At the end of a round, a run of a pair looks at what each store lacks (`oracle::lacks`) before any pack makes the two stores equal. Such a pack hides which store packed more, so a new pack of `Driver::settle` comes after the look too.
- A new event of a pair is a `Step` of `sim/pair/plan.rs`, and a new rule a check of `sim/pair/oracle.rs`. A rule on the leaders is in `opens` of `sim/pair/mod.rs`, which runs when a server opens its ZEO port.
- The person of a pair says that a leader is stopped only when it is down. A wrong word can give two leaders in one term, so no seed has one.
- `Pair::elected` runs the pair with an election. `sim/pair/lease.rs` is its API server and its `LeaseStore`. No person helps in such a run: a server that stops with a word fails it. No seed takes the disk of a leader that ran alone.
- A pause (`Step::Pause`) holds back the tasks and the threads of one process, and its timers and its connections go on. Take the time of a server from its `Runtime` or its `NodeClock`, never from `Shared::now`: its clock can stand still in a pause.
- A new event, timer or draw of an elected run must not change a run of `Pair::new`: each seed keeps its trace there.

### Logs and traces

- stdout carries only the lines `admin`, `mcp` and `listening`, in this order. Log through `tracing`, never with `eprintln!`.
- Put a text of a client only in a `&str` field, never in the message or a `%` field. Only that field is quoted, so a line feed forges no line.
- Work for a session runs inside `Session::span`, also the drop of its transaction. The span names the client and the storage.
- No log line and no span attribute holds pickle bytes, a user or a description.
- The core names no storage and no OpenTelemetry type. The context of the span `request` gives `zoe.storage` to the spans inside it.

### The start of `zoe serve`

- A new step of the start that can fail and needs no store (a port, a log file, a key, a provider) comes before the stores open. So its failure creates no store.
- Start no thread before `block_stop_signals`. A signal that such a thread takes while the handlers are installed is lost, and the server never stops.
- Give the key options no `env` of clap: a source in the configuration file must win over the variables.

### The election

- `rules.rs` does no I/O and reads no clock. Never compare a time of the Lease with a clock: the clocks of two hosts can differ. A Lease is expired when it did not change for its duration.
- A leader starts to publish alone only when the Lease names it and no standby. Otherwise a standby can take its place, and commits that a client saw are lost. A leader that is alone stays so while the API server is away and when the Lease is deleted.
- A store has the row `solo` only while the Lease names no standby. So `WriteSolo` comes after the write of the Lease without a standby, and `RemoveSolo` before the write that names it. With another order, a leader that dies between the two has a row for commits that no client saw, and its store stops for a person.
- A write of the Lease sends back the whole object of the last read, with its `resourceVersion` and its `uid`. Without the `uid`, a late write brings a deleted Lease back.
- After the request left, a failure of a write is `Failure::Unknown`, never `NotDone`: the write can still land, and `rules.rs` waits for that.
- The way to the lead has one order: `Doing::Takes`, the last question to the peer, the write of the Lease, the open of the stores. A server that does not get the Lease leaves `Doing::Takes` within seconds: its peer gets no state from it meanwhile, and waits.
- With an election, only the orders of `rules.rs` call the steps of `Leading` to solo and back. `Leading::drive` does not run: it goes alone without the Lease.
- A standby that owes an answer (`Leading::silent`) counts only in `rules.rs`, and only while the leader does not have the Lease. In `drive`, it would put an idle server of a host alone.
- A wait of `role/elected.rs` that can take longer than a second runs inside `Election::during`, which renews the Lease. Without it, the standby takes the Lease of a leader that opens a large store.
- A leader that closes its clients keeps its stores and its replication port open: its standby must be able to come back. So it calls `Serving::close`, not `stop`, which ends the followers of the vectors for good.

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

### The replication port

- Take the share of the place of the packs before the first read of the store, and give it back only when the stream is live. A pack between the two removes records that the reader did not get. Take the share again before the stream goes back to the tables.
- A stream holds a thread of `Port::pool` only for one step. It holds no thread, and no lock of the store, while a write waits for the reader.
- The pool has a thread for each stream, `STREAMS` for each storage. `Port::threads` is its term in the blocking threads of the runtime. A new wait on a thread there needs its own bound.
- The refusal of an encrypted store without TLS comes before the first content of the store. Keep each refusal in the `welcome`: the reader shows its text.
- The leader keeps only weak references to the stores, and upgrades one for one step. Else a stream keeps a store open at a stop.
- A change of a message is a change of the wire: `VERSION` of `message.rs`, and a reader also reads the version before it. An unknown key of `hello` or `welcome` is not an error.
- `zoe backup --server` ends the connection before it writes the dump, so a pack waits for the stream only.
- The reader decides about its own store (`terms::next_step`), from both lists of terms. It never trusts the answer of the leader alone: only the reader knows its row `solo` and the end of its tables.
- A change of `start::start` keeps this: of two servers that ask each other, at most one leads.

### The leader of a pair

- The order of a confirmation is the store, then the hub (`Confirmations::confirmed`). The hub hands a published tid to readers that read the store up to it.
- The row `solo` is durable before `go_alone`. After the way back, `wait_for_standby` sets the limit of the hub before `remove_solo`. A change of this order loses a commit that a client saw.
- Give a commit that waits only to a reader that says `standby` (`Stream::confirmed_only`). A backup that holds a lost commit cannot go on after a failover.
- Refuse a reader that says `standby` with a read-only client certificate before the `hello` reaches the store: a `hello` confirms its last tid.
- No thread and no lock waits for a confirmation. The hub keeps the commits, and `Confirmations` the replies of the sequences.
- Each new reply that shows a commit takes its tid from the hub, or reads the store without an exact serial. `tests/leader.rs` checks each call.
- A message of the stream that ends a commit, a state or a block needs its `What`. Without it, its commit waits until the server goes alone.
- The streams of a leader end after the clients (`Role::lead`). Else the last commits get no confirmation.
- The ports for the clients open through `Gate`. A new port for clients needs it too.

### The standby

- A standby writes only what the stream gives, its packs and its sweep. Another background writer of `zoe serve` must not start on it: `Builder::storage` and the start of `Server` choose.
- The sweep of a standby runs in the task of its storage (`Standby::sweep`), not in the task of the server: its store closes and opens again. Each work beside the apply takes a thread of `Standby::THREADS` and the signal `Opened::closing`, and looks at it often: a promotion waits for the end of that work.
- Send the rows `consumers` in one message (`message::rows`). The apply refuses a part of them.
- `zoe serve` replaces a store only after `terms::next_step` gave `Copy` for the answer of the leader and `Store::may_follow` passed. Without that check, another server at the address of the peer could remove a good copy.
- Confirm a message only while `Apply::is_live` is true. Before that, the store can hold a part of a transaction only.
- A `beat` goes through the queue of the apply and gets its `confirm` there. A confirmation from the read of the stream would say that messages are durable that still wait. With a read port, the same queue lets one thread at a time show and publish the commits.
- Nothing may keep the store of a standby open: `Opened::close` waits until it is the only holder. Give a new holder a stop there, or a weak reference.
- The ZEO port and the MCP listener listen only while the server leads. A standby that opens its ZEO port gives old data as current.
- The clients of the read port see a commit only after a `beat` gave its tid. The store shows it first, then the hub publishes it (`Reads`). An invalidation before the store shows the commit lets a client keep an old record as current.
- The connections of the read port close before the store shows a commit that the leader did not publish, and before a store closes. `Gate::closes` blocks until then, so call it on a thread and without the lock of `Reads`.
- A call that names a tid checks it with `Session::shows`. The store gives the record at the exact serial of a commit that waits.
- A store that a failed apply halted opens again before the next stream. A halted store follows nothing.

### The roles of a pair

- `role.rs` decides nothing of its own: `start::start` and `start::promotion_term` decide the role, `terms::next_step` the return. `Role::ask_and_decide` is the one place where a server without a promotion takes the lead. With an election, `election/rules.rs` decides in the place of `start::start` and of the person, and the lead starts in `role/elected.rs` only.
- No store opens before the answer of the peer, except one with the row `standby` and an empty one. An open of a store that led folds and publishes commits that no standby confirmed. Read a closed store with `Store::standing`.
- `role.rs`, `port.rs` and `standby.rs` use no socket, no path and no timer of tokio. They reach the stores and the clients through `Host`, `Stores` and `Serving`, the peer through `Dial`, and the time through `Runtime`. The simulator gives its own ones.
- The order of a switchover on the leader: end the work of the clients, wait for the last confirmation, write the row `standby` into each store with a sync, then answer `yours`. An answer before the last sync gives two leaders after a crash.
- A leader gives its lead away only without an open pack (`leading::open_pack`), and looks again after the drain: the drain can stop a pack after it raised the watermark. A standby asks only when `Store::missed_pack` gives nothing. A promotion with `leader-is-stopped` looks at no pack.
- A server that was replaced must not go alone while it closes: `Leading::gives` comes before the end of its clients.
- `Doing::Takes` goes to the port before the last question to the peer, at a start and at a promotion, and stays until `Doing::Leads`. A question before it lets two servers lead.
- The port drops what it heard of the peer, then reads the role, then the state of the store. Another order gives the peer an answer that is older than its question.
- After the end of a lead, nothing may hold a store: `close` waits until it is the only holder. A new part of `Clients` needs its stop in `Clients::signal`.
- A port that answers without a state of the store says `busy`, never an empty state: the peer would lead over it.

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
- When `Txn::finish_after` returns, the commit is durable. Publish it on each path, also when a later step fails or panics: each later commit waits for its publication. `Transaction::committed` holds it until then, and the drop publishes what is left there.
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
- `zoe_client::liveness` ends the connection of a client whose host died, before these bounds. Each accepted TCP stream takes `liveness::keep_alive`, and its halves come from `liveness::split`, never from `into_split`. The rules are in `crates/zoe-client/CLAUDE.md`.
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

## Lists that must stay equal

- The options and their twins, and their rows in `docs/reference/cli.md` and `environment.md`. `test_reference.py` compares them.
- `REGISTRY_PREFIX`, `MARKER` and `MARKER_LAYOUT` of `cli/convert.rs`, and `PREFIX`, `MARKER` and `LAYOUT` of `zoe.plone.registry_rows`. With another prefix or key, the guard finds no moved registry, and the `Data.fs` loses its records.
- The lane of a method in `METHODS`, and the `dispatch` with its arm: of `Transaction` for the lane `Transaction`, else of `Session`.
- `INTERFACES`, and the `__iro__` of `zoe.Storage`.
- The keys of `Status::items`, and those of ZEO 6's server, in its order.
- A metric: `metrics::render`, `catalog::render` or `replication::render`, and the table of `docs/reference/metrics.md`.
- A call of the admin port: `admin::call`, `cli/admin.rs`, and "The admin calls" of `docs/reference/protocol.md`.
- An extension: `SERVED`, and "Extensions" of `docs/reference/protocol.md`.
- The messages, the items, the refusals and the bounds of the stream: `replication/message.rs`, `replication/leader.rs`, and "The replication port" of `docs/reference/protocol.md`.
- The check of the MCP address: `mcp::check` and `cli/serve.rs`.
- The cap of a call with a plan, `_CAP_VALUES` and `_CAP_BYTES` of `zoe.plone`, stays below `message::MAX_VALUES` and the default of `--max-frame-size`. A longer frame closes the connection.
- The causes of an end, their bounds and what a client that hangs keeps: the code and "The end of a connection" of `docs/reference/protocol.md`.
- The keys of a conflict record: `conflicts.rs`, `cli/replay.rs` and section 3 of ADR 0068.

## Known limits

- Nothing bounds the memory of many connections together.
- The reader reads nothing while it waits for a slot. So when 4 downloads, packs or writes wait for a place and one more call arrived, the server sees late that the client is gone.
- With `--idle-timeout 0`, clients that read nothing keep the places of the downloads, and the next downloads wait.
- 64 connections that send nothing hold the probes for up to 2 seconds. An admin call holds its place until its reply.
- After its timeout, a drain closes the connections, then waits without a bound for the calls that run in them.
- A clock that panics while a finish waits in the queue of group commit leaves its member there. A later batch commits it without a tid for the skin, and the hub publishes no later commit of that store until a restart. The system clock does not panic.
- Without a socket, or when its send queue does not read, `linger` ends after 500 ms. A later byte can then reset the connection.
- A client of a shared blob directory has the trust of the server: it can put a link in the place of its file after the check.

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
- A request to the admin port on a loopback address sends `Host: zoe`, a loopback name or no `Host`. Another name gets 403.
- `admin::table_hook` stops a read of the table of the clients in its middle. Use it, not a sleep.
- Give a new form of a plan, a clause or a filter to `fuzz::read_plan`.
- Past `newcomer::MOST` silent connections, the server closes the oldest: a test with more registers them.
- `BETWEEN_BLOB_READS` runs between the check and the stream of a blob, and `Server::stop_times` gives the times of a stop. Use them, not a sleep.
