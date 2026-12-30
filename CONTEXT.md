# ZOE

ZOE, the Zope Object Engine, is a ZODB storage written in Rust that Plone uses unchanged, in-process or behind a server that speaks the ZEO protocol. This glossary gives agents and humans one vocabulary for the storage and for the way the project is built.

## Storage

**Store**:
One ZOE database: the records, the transaction log and the blobs in one directory or one backend.
_Avoid_: database file, Data.fs

**Record**:
One version of one object in the store: the pickle that one transaction wrote for one oid.
_Avoid_: row, revision

**Oid**:
The 8-byte identifier of a persistent object, stable for the life of the object.
_Avoid_: object id, zoid

**Tid**:
The 8-byte identifier of a committed transaction, a ZODB `TimeStamp` that always increases.
_Avoid_: transaction number, timestamp

**Serial**:
The tid of the transaction that wrote a given record; a client compares the serial it read with the current one to detect a conflict.
_Avoid_: version number

**Pickle**:
The bytes of a record: a class pickle followed by a state pickle.
_Avoid_: payload, blob (a blob is something else)

**Ghost**:
A persistent object that a Connection knows by oid but whose state is not loaded yet.
_Avoid_: stub, proxy

**Blob**:
A file attached to a record and stored beside the store, immutable per oid and tid.
_Avoid_: attachment, binary

**Blob directory**:
The directory that holds the blob files of a store in ZODB's bushy layout: `blobs` in the store directory, or the directory that `blob-dir` gives; the store does not record it, so each open must give the same one.
_Avoid_: blob store (that is the code of the core that reads and writes this directory; an S3 blob store is not built), blob cache

**Identity**:
16 random bytes that name one store, in its `meta` and in the file `.identity` of its blob directory; a copy of the files keeps it until `zoe new-identity` (ADR 0075).
_Avoid_: store id, uuid, name (that is the name of a storage in `zoe serve`)

**Backend**:
The component that keeps the bytes of a store durable under the data model's keys; the core owns everything else.
_Avoid_: driver, engine

**Skin**:
One of the two ways in to the core: the in-process storage or the server.
_Avoid_: frontend, adapter

**Named storage**:
One of several stores that one server process serves, selected by the client at registration.
_Avoid_: tenant, database

**Snapshot**:
The view of the store as of one tid; a reader sees all of a transaction or none of it.
_Avoid_: checkpoint

**Transaction index**:
The key space that lists, for each tid, the oids that its transaction wrote; the iterator and the server read the oids of a transaction from it.
_Avoid_: oid list, transaction log (that is the rows of the transactions)

**Log**:
The write-ahead log of a store: the segment files of `wal/`. A finish appends its commit batch to it and syncs it, and the fold writes it into the tables later (ADR 0056).
_Avoid_: journal, transaction log (that is the rows of the transactions), WAL (in prose)

**Tables**:
The redb tables of a store, which hold its records, rows and keys; the log holds only the commits that the tables do not hold yet.
_Avoid_: database (alone), main store

**Segment**:
One file of the log, `wal/<n>.wal`. A use of a segment starts with a write of its header in the state "in use" with a new epoch, and the entries of that epoch are the entries of the use.
_Avoid_: log file, chunk

**Spare**:
A segment whose header passes its checksum and says "spare": it holds no entry that counts, and the next use takes it, so the log writes no zeros once it reaches its size. A header that fails its checksum is never a spare.
_Avoid_: free segment, empty segment

**Entry**:
The record of one commit batch in a segment: a header with the epoch of its use, the previous tid and the last tid, then the ops of each commit, each frame as the tables store it.
_Avoid_: log record, block

**Fold**:
The thread that writes the commits of the log into the tables, in slices, when the backlog reaches `fold_bytes` and the commits pause, when it reaches half of its bound, when its oldest commit reaches `fold_age`, or on a request.
_Avoid_: checkpoint (that is a snapshot), flush, compaction

**Slice**:
One backend write of the fold: the oldest commits of the backlog, whole commits, until their cost reaches `slice_bytes`, committed with a sync. The cost is their bytes, and a page for each object that they change.
_Avoid_: batch (that is a commit batch or a pack batch)

**Folded tid**:
The last tid that the tables hold durably, F: `last_tid` in `meta`; only a slice and a direct batch move it.
_Avoid_: checkpoint tid, flushed tid

**Log published tid**:
The last tid P whose commit the unfolded table holds whole; the leader stores it after the whole batch is in the table, and each read of the table ignores what is after it (ADR 0056).
_Avoid_: published tid (alone, that is the tid of the last commit whose invalidations went out)

**Backlog**:
The commits after the folded tid: the log and the unfolded table hold them. `backlog_bytes` bounds it, and a finish that would pass the bound waits for the fold.
_Avoid_: queue, lag

**Unfolded table**:
The index in memory of the records and the namespace writes of the backlog; every read reads it before the tables, so a load makes one lookup.
_Avoid_: memtable, cache

**Direct batch**:
A commit batch that the leader writes into the tables, not into the log: a batch of deferred restores, the batch after a deferred commit that no sync covered, a batch of mostly large records that comes without a pause on an empty backlog or in one commit directly after another such batch, a batch larger than half of the bound of the backlog, and each batch when the log is off.
_Avoid_: bypass, large commit

## Commit and conflicts

**Two-phase commit**:
The commit protocol of ZODB: `tpc_begin`, stores, vote, then `tpc_finish` or `tpc_abort`.
_Avoid_: 2PC (in prose), commit (alone)

**Vote**:
The second phase of a commit, where the storage takes the locks, detects conflicts and resolves them before anything is durable.
_Avoid_: prepare

**Finish**:
The last phase of a commit, where the storage allocates the tid and makes the transaction durable.
_Avoid_: commit (alone)

**Group commit**:
A batch of concurrent finishes that share one durable write.
_Avoid_: batch commit

**Restore transaction**:
A transaction that `tpc_begin` begins with a tid, for a copy or a replica; it commits under that tid, which must come after the last tid of the store.
_Avoid_: import, replay

**Per-OID lock**:
A lock that one transaction holds on one oid during a commit; exclusive for a write, shared for a read-current check.
_Avoid_: row lock, commit lock

**Lock hand-off**:
The pass of a per-OID lock from a commit whose finish started to the vote at the head of the queue of the oid, with a copy of the staged record of the holder; the vote merges onto that record, and its commit comes after the commit of the holder.
_Avoid_: lock transfer, lock steal

**Commit in flight**:
A commit whose finish started and that is not durable or failed yet; its staged records are final.
_Avoid_: pending commit

**Intent lock**:
An exclusive per-OID lock that a client asks for before the vote, when its transaction loads an object of a hot class, so a second writer waits before it reads (ADR 0045).
_Avoid_: early lock, pessimistic lock

**Conflict**:
Two transactions that write the same oid, where the second one read a serial that is no longer current.
_Avoid_: collision, ConflictError (that is the exception, not the event)

**Conflict tier**:
One of the three levels that try to resolve a conflict: structural merges, field-level merges by policy, and resolution on the client.
_Avoid_: tier (alone; see Deployment tier)

**Merge policy**:
A versioned object in the store, `root['zoe.merge_policy']`, that says which classes merge field by field and with which strategy per field, and which switches of the structural merges win over the keys of the store.
_Avoid_: resolver config, merge rules

**Strategy**:
What tier 2 does with a field that both sides changed to different values: `strict`, `lww`, `max`, `sum`, `union`, `append` or `keys`. `keys` merges a dict key by key, with the rules of tier 2 one level down (ADR 0046, section 11).
_Avoid_: merge function, resolver

**Coupled fields**:
A group of fields of a class that tier 2 never merges apart: when both sides changed the group, they must agree on each of its fields.
_Avoid_: linked fields, invariant fields

**Split merge**:
The rules of tier 1 that merge the splits of a BTree where ZODB's resolver refuses (ADR 0048). Rule 1: a read-current node that the other side changed only by splits and by replacements of children passes, when the other side split or replaced none of the children under which the transaction wrote. Rule 2: splits of different children of one node merge. Rule 3: a bucket that the transaction split once, and that the other side split once or changed without a split, merges the keys of its range. The switch `split_merges` of the merge policy turns it on or into shadow mode; it is off by default.
_Avoid_: split resolution, BTree merge

**Anchor**:
The child of a node that a split cuts in two: it keeps the keys below the new separator, and the new child right after it gets the others.
_Avoid_: parent bucket, split source

**Passed node**:
A node that the transaction marked read-current and did not store, that the other side changed only by splits and by replacements of children, and that rule 1 of the split merge lets through the vote, because the other side split or replaced none of the children under which the transaction wrote. The vote writes nothing for it, and its locks stay shared. Its line in the resolution log has the outcome `passed`.
_Avoid_: merged node (rule 1 writes no record), skipped node

**Verification**:
The check of a merge of shadow mode against the resolution of the client: the second vote compares the record that the client stored with the merged record, and the resolution log says whether they are the same.
_Avoid_: validation, proof

**Shadow mode**:
A mode where a conflict tier computes its merge and writes it to the resolution log, and the conflict then goes on as without that tier, to show what merging would have done.
_Avoid_: dry run (that word belongs to pack)

**Read set**:
The oids that a sampled transaction read, loaded or wrote in one Connection, each with the serial that it read, which the client puts in the transaction extension under `zoe.read_set` (ADR 0068).
_Avoid_: access log, read log

**Record of a conflict**:
One JSON line that `zoe serve` or `zoe.Storage` writes into the file of `conflict-log` for a vote that ends in a conflict: the staged pickles with their serials, what the tiers did, the read-current oids, the read set and the fork tid, so that `zoe replay` raises the conflict again on a fork (ADR 0068).
_Avoid_: conflict dump, conflict log line

**Invalidation**:
The message that tells every other client which oids a committed transaction changed.
_Avoid_: cache purge, notification

**Published tid**:
The tid of the last commit whose invalidations went out: in-process when the callback of its `tpc_finish` ran, in the server when the invalidation hub queued them; `lastTransaction` gives it, and the store makes a commit visible before it is published.
_Avoid_: last tid (the last tid of the store can be ahead of it)

**Sequence**:
A named counter in the store that gives monotonic values outside the commit locks.
_Avoid_: counter, autoincrement

**KV namespace**:
A named set of keys and values beside the object graph, written in the transaction of a commit, with one row per key and no history. Its flavour is ephemeral or durable.
_Avoid_: key-value store, cache, bucket

**Ephemeral namespace**:
A KV namespace whose keys each have a TTL and go without a pack: sessions and locks.
_Avoid_: temporary storage, transient container

**Durable namespace**:
A KV namespace whose keys stay until a delete: the registry.
_Avoid_: persistent namespace

**Generation**:
The tid of the last commit that wrote a durable namespace. A cache of the namespace stays valid while it stays the same.
_Avoid_: version, revision

**Sweep step**:
One backend write that removes the expired keys of the ephemeral namespaces, at most 1,000, then the messages that every live consumer of their topic passed, at most 1,000, and drops each consumer that fell behind by more than `outbox-max-age` (ADR 0064). The step of a standby drops no consumer, and removes only messages that the consumers of its leader passed (ADR 0075).
_Avoid_: garbage collection, expiry pack

**Moved registry**:
A registry of plone.registry whose records `zoe.plone.registry.move` put in a durable namespace of its own, named by a random id, with a marker row that holds its oid and its write counter (ADR 0050).
_Avoid_: registry storage, KV registry

**Write counter**:
The number in the state of a moved registry and in its marker that each transaction that writes the registry raises by 1. A registry whose marker holds a lower counter is a copy with stale rows.
_Avoid_: version, generation

**Outbox**:
The messages that the transactions of a store staged, kept in the table `outbox` until every live consumer of their topic passed them (ADR 0064).
_Avoid_: queue (that is the queue of queued indexing), event log

**Message**:
A topic and a payload of at most 1 MiB that a transaction stages in the outbox; it commits or aborts with its transaction, and names work without the data of the work.
_Avoid_: event, job, notification

**Topic**:
The name of a kind of message, 1 to 255 bytes of UTF-8; a consumer reads one topic, and the empty topic is the feed.
_Avoid_: channel, queue

**Named consumer**:
A name on one topic, or on the feed, whose position the store keeps in a row of `outbox_consumers`; it gets each message after its position at least once, in commit order.
_Avoid_: subscriber, listener, worker (the worker of `zoe.plone.scales` is a thread that reads as one)

**Position**:
The tid of the last transaction whose messages a named consumer passed; only an acknowledgement moves it, and only forward.
_Avoid_: offset, cursor (that is the scan cursor of a pack)

**Dropped consumer**:
A named consumer that the sweep step took out because it fell behind by more than `outbox-max-age`: it holds no message, its reads fail, and a subscribe makes it live again at the last published tid.
_Avoid_: dead consumer (that is a consumer that does not read), expired consumer

## Server

**Invalidation hub**:
The part of the server, one for each store, that publishes the commits of the store in commit order: it puts the invalidations, and the `info` and the reply of each `tpc_finish`, in the hub queue of each connection, and it never waits.
_Avoid_: broadcaster, invalidation queue (`invalidation-queue-size` bounds the replay of `getInvalidations`)

**Hub queue**:
The queue of one connection that holds the frames of the invalidation hub; it holds at most `client-queue-size` frames, and a full one closes the connection, so a slow client never stops a commit.
_Avoid_: outbox (that word belongs to post-commit delivery), send buffer

**Session queue**:
The queue of one connection that holds the replies of its session, a few frames (`QUEUE`); the session waits while it is full, so a slow client slows only its own connection.
_Avoid_: outbox, reply buffer

**Stop**:
The graceful end of a server on SIGTERM or SIGINT: it accepts no more connections, runs the calls that it received, so a received `tpc_finish` commits and gets its reply, aborts the open transactions, closes each connection, then closes the stores.
_Avoid_: kill (SIGKILL is not a stop), drain (that is maintenance mode)

**Shutdown timeout**:
The longest time that a stop takes, `--shutdown-timeout`; at its end the process exits, and the store of a session whose call still runs does not close cleanly.
_Avoid_: grace period (that is the setting of the orchestrator, which must be longer)

**Heartbeat**:
The frame with the id -1 that a ZEO client sends every 60 seconds, busy or idle; the server sends no reply, and the frame counts only for the idle timeout.
_Avoid_: keepalive (that is TCP's: the systems of the two hosts exchange its probes, and no client sees them), ping

**Idle timeout**:
The longest time that a connection may send no frame, `--idle-timeout`; at its end the server closes the connection, which aborts its open transaction and releases its locks.
_Avoid_: lock timeout (that bounds a lock wait), keepalive (that finds a dead host, not a silent client)

**Transaction timeout**:
The longest time that a transaction may stay open after a vote that passed or that listed conflicts, `--transaction-timeout`, as the `transaction-timeout` of ZEO; at its end the server closes the connection of the transaction, which aborts it and releases its locks. It closes no connection without a voted transaction.
_Avoid_: idle timeout (that closes a silent connection), lock timeout

## Client

**Runtime**:
The trait through which `zoe-client` reaches the network, its tasks and the time (connect, spawn, sleep); `Tokio` is the runtime of production, and a test gives its own.
_Avoid_: executor (that is the scheduler of the simulator), tokio runtime

## Operations

**Pack**:
The removal of record versions that no reader can reach, older than a given tid.
_Avoid_: garbage collection, compaction, vacuum

**Pack watermark**:
The tid of the last pack, which the first batch of a pack writes in the store; undo never reaches back past it, and a pack at an earlier tid does nothing. Only a revert lowers it: to the watermark before the pack that the revert gives back (ADR 0066).
_Avoid_: pack horizon, low-water mark

**Retention window**:
The rows that one pack removed, kept in `pack_window` under its pack tid until its close time; until then a revert can give them back (ADR 0066).
_Avoid_: grace period, trash

**Revert**:
`zoe pack --revert`: the offline command that gives back the retention window at the pack watermark, whole or not at all, and sets the watermark back to the one before that pack; the commits after the pack stay.
_Avoid_: undo (that undoes one transaction), restore (that is a restore transaction or a restore of dumps), rollback

**Close of a window**:
The removal of a retention window whose close time has passed: first its header, after which no revert can give it back, then its rows and its blob files. The close time is in the header: the time of the pack plus the `pack-retention` that the pack ran with.
_Avoid_: expiry, purge

**Mark**:
A row of `pack_marks`: a revision `(oid, tid)` and an owner, set by a keep and cleared by a release in a transaction; a pack keeps a marked revision while a mark names it. It is not the mark phase of a pack, the walk of the references from the root that finds the objects that a reader can reach.
_Avoid_: pin, hold

**Kept revision**:
A revision that a pack would remove and that a mark keeps: the pack moves it out of `records` into `pack_kept`, where only `loadSerial` and `loadBlob` read it.
_Avoid_: pinned record, version (a version is the set of records that the versioning backend marks)

**Version**:
A record of an object that a save of the versioning backend of `zoe.plone` gives: the first record of the object that holds the token of its marker, when the marker names the oid of the object. Its number is its position in the history of the object. With the records of the objects that it owns, it is the set of records that the backend marks under one owner, `versions/<token>`, so a pack keeps it (ADR 0069).
_Avoid_: revision (any record), snapshot, `version_id` (the attribute of CMFEditions, which the backend never writes)

**Marker**:
The attribute `_zoe_version` that a save of the versioning backend sets on the object: a token, the oid of the object and the metadata of the version (comment, principal, time). The record that the commit writes is a version; a later write that keeps the marker is not (ADR 0069).
_Avoid_: tag, stamp, marker row (the row of a moved registry or of an ephemeral namespace)

**Tombstone**:
The row that a purge of the versioning backend writes for a purged version, in the durable namespace `zoe.plone.versioning`, keyed by the oid of the object and the token of the version. The history hides it or numbers it, so the numbers of the other versions stay after the pack that removes the records of the purged version (ADR 0069).
_Avoid_: deletion (a record that deletes an object), purged record

**Fork**:
A copy-on-write store over a base store at a fixed tid; its writes never go back to the base.
_Avoid_: branch, clone, snapshot

**Fork tid**:
The fixed tid F at which a fork reads its base (ADR 0063). For a record of a conflict, the newest committed serial that the vote met, at which each staged oid has the serial that the vote met (ADR 0068).
_Avoid_: base tid, winning tid

**Feed**:
The resumable stream of committed transactions, from any tid, in commit order, exactly once.
_Avoid_: change log, event stream, CDC

**Scrub**:
A walk of the whole store that verifies every checksum and reports every mismatch.
_Avoid_: fsck, verify (verify checks references and classes)

**Dump**:
One file that `zoe backup` writes: the transactions of one tid range with their records and blobs, the ends of the sequences, and a BLAKE3 hash of its bytes; a backup never changes it.
_Avoid_: snapshot (a snapshot is a view of the store), backup file

**Full dump**:
The first dump of a chain: every transaction of the store, from tid 0.
_Avoid_: base backup

**Chain of dumps**:
The full dump and the dumps after it, each one starting after the last tid of the dump before it; one backup directory holds one chain, and `zoe restore` reads the chain in order.
_Avoid_: backup set, backup history

**Deployment tier**:
One of the four Kubernetes shapes: in-process (0), one server (1), leader and standby (2), stateless fronts over a distributed backend (3).
_Avoid_: tier (alone; see Conflict tier)

**Leader**:
The server of a pair that takes the clients and commits (ADR 0075).
_Avoid_: primary, master; the leader of a commit batch writes one batch, and is not a server

**Standby**:
The server of a pair that holds a second store, applies the commits of the leader and confirms them; it takes no writer until its promotion (ADR 0075).
_Avoid_: replica, slave, follower (the follower of the vectors embeds texts)

**Term**:
The number of a leadership, which goes up by one at each promotion; it tells an old leader that it was replaced.
_Avoid_: epoch (that is the number of a use of a segment), generation

**Promotion**:
The step that makes a server of a pair the leader of a new term; on a host, a person asks for it with `zoe admin promote`.
_Avoid_: election (that is the decision of the Lease), activation

**Switchover**:
A promotion with the consent of the leader, which then becomes the standby; it loses nothing. A failover is a promotion without a leader that answers.
_Avoid_: handover, swap

**Confirmed**:
Said of a commit that the standby made durable in its own store; the leader publishes no other commit, unless it is solo.
_Avoid_: acknowledged (that is the reply to the client), synced

**Read port**:
The port of `--read-listen`, for clients that only read; on a standby, it shows the commits that the leader published.
_Avoid_: replica port, read replica

**Solo**:
The state of a leader that publishes commits without a standby that confirms them.
_Avoid_: degraded, alone

**Loupe**:
The desktop inspector and editor for ZOE stores and servers.
_Avoid_: GUI, admin app

## Catalog and retrieval

**Mirror**:
An in-memory copy of the catalog indexes, versioned per tid, that answers catalog queries as of the client's snapshot (ADR 0059).
_Avoid_: cache, replica

**Registration key**:
The key of one catalog in the durable namespace `zoe.catalog` of the store that holds it: the 8 bytes of the oid of its `Catalog` object. The store builds a mirror for each such key only. It is not the `register` of a ZEO connection.
_Avoid_: subscription

**Row**:
One entry of the catalog in the mirror, one rid of `paths`; the row number is the rank of the rid, and every bitmap of the mirror holds row numbers. A row is not a record.
_Avoid_: document, record

**Base**:
The structures of a mirror as of one tid. A base never changes. It is not the base store of a fork.
_Avoid_: snapshot

**Change set**:
What one commit changed in the mirrored trees: the old and the new value of each changed row of each tree. It is not a delta record.
_Avoid_: delta, diff

**Overrides**:
The value at the tid of a version of each row that a change set after the base changed; a version is the base and its overrides.
_Avoid_: patch

**Rebase**:
The build of a new base from the base and the change sets, one structure at a time, the other structures shared. It is not the fold of the log.
_Avoid_: compaction

**Mirror window**:
How far back the change sets let a query reach: `catalog-window-tids` newer change sets, or `catalog-window-seconds`. It is not the window of queued indexing.
_Avoid_: retention

**Transaction overlay**:
The records that a transaction changed and did not commit, sent with a catalog query. It is not the overlay of `zoe.kv`.
_Avoid_: dirty set

**Test storage**:
A `DemoStorage` over a ZOE storage, at any depth of a stack, as in the test layers of plone.app.testing. Its namespace writes go to the overlay of `zoe.kv`, and it has no mirror.
_Avoid_: demo store

**Delta record**:
A record that says how one index entry changed in a transaction, instead of a rewritten index bucket.
_Avoid_: patch, diff

**Text delta**:
The text of one document in one text index of one catalog at one tid: a row of `text_deltas`, with a history per tid, written in the transaction that indexes the document (ADR 0060). One with an empty payload is an unindex: the document leaves the index.
_Avoid_: text record (it has no oid), posting

**Clear delta**:
The row of `text_deltas` that empties one text index of one catalog at one tid; no read at a later snapshot sees a text delta of that index before it, and pack removes such deltas.
_Avoid_: reset, truncate

**Text overlay**:
The texts that one query of the text index scores beside the tantivy index, in place of the documents that it takes out of the result: their texts at the snapshot of the query, and the texts that its transaction or a `DemoStorage` staged.
_Avoid_: overlay (alone: the overlay of `zoe.kv` and the transaction overlay of the mirror are other things), segment

**Vector clause**:
The clause of a plan of `catalog_query` that ranks the rows of the other clauses by the vectors of their texts, alone (the mode `vector`) or fused with the text clause (the mode `hybrid`), or that asks for the passages of the hits of the text clause (the mode `bm25`), as ADR 0073 gives it. It carries the text of the query or a seed, never a vector.
_Avoid_: semantic query, vector query (the query is the whole plan)

**Prefilter**:
The rows that the other clauses of a plan give at the snapshot of the query, the security clause and `effectiveRange` among them: the only rows that the vector side of the query can rank. It is not the pre-filter of Qdrant: the tokens and types that a search gives Qdrant before the check.
_Avoid_: filter (alone: that is the filter of the text clause), mask

**Seed**:
The rid whose stored vectors make the query vector of a vector clause, for the content tool `similar`. The seed is never a hit, and the caller checks that its principal sees the seed.
_Avoid_: anchor, example

**Index holder**:
The part of the process that holds the lock of a store that keeps a vector index for each catalog, text index and model in step with the commits, and answers the vector side of a query as of its tid.
_Avoid_: follower (the follower of the vectors embeds the texts and puts their vectors; the holder indexes them), indexer (that applies the queue of queued indexing)

**Pending key**:
The key of a rid whose live text at the tid of a vector index is pending: it has passages and no vector of the model yet (ADR 0071, section 5). The index holder keeps these keys, so a query counts the pending texts of its prefilter.
_Avoid_: backlog, missing vector

**Projection**:
The catalog kept only as delta records and snapshots, with no index buckets in the store.
_Avoid_: materialised view

**Queued indexing**:
The opt-in backend `indexing` of `zoe.plone` (ADR 0047): a save writes its catalog operations as keys of the queue, and writes no object of the catalog; the indexer applies them later.
_Avoid_: async indexing, deferred indexing

**Queue**:
The durable namespace `zoe.plone.indexing:` followed by the oid of the catalog, with one key for each catalog operation of a save: the time, a random part and the number of the operation, with the operation as JSON.
_Avoid_: indexing queue (that is the queue of CMFCore, in memory, for one transaction)

**Indexer**:
The object that applies the queue of one site in batches, on a connection of its own: each batch resolves each path in its snapshot, applies the removals first, and deletes its keys in the transaction that applies them, so each key applies once.
_Avoid_: worker, consumer

**Lease**:
The key of the ephemeral namespace `zoe.plone.indexing.lease` for one catalog, with the token of one thread and a TTL of 30 s; only the thread that holds it runs the indexer of that site, and each batch writes it again.
_Avoid_: lock (it is no per-OID lock), the Lease of Kubernetes (that elects the leader of deployment tier 2)

**Access key**:
The key that a save writes beside an operation of the queue that can take an entry from a reader, an unindex or a security reindex, with the path as its value, in the durable namespace `zoe.plone.indexing.access:` followed by the oid of the catalog; until its batch, a search with the rights of the user asks the objects at or below the path, and leaves out those that the user cannot open.
_Avoid_: tombstone, hidden entry

**Window**:
The time from the commit of a save to the commit of the batch that applies it; meanwhile the catalog shows the site as before the save.
_Avoid_: lag, delay (the delay of a key runs from the time in the key to the commit of its batch)

**Cookie wait**:
The wait of a request that carries the session cookie `zoe.indexing`: at `PubStart`, at most 2 s, until the queue holds no key at or below the last key of the save of that browser, so the user who saved reads a catalog that holds the save. A key that waits for its next try does not count.
_Avoid_: sticky session, read-your-writes

**Inputs**:
What one object holds itself for its value of `allowedRolesAndUsers`: its setting of the permission "Access contents information", the local roles of the default adapter of borg.localrole, and its block flag. `ZoeSecurityIndex` keeps them for each catalog entry and resolves the value through the containers (ADR 0061).
_Avoid_: security data, own value (that is the value whole)

**Opaque entry**:
A catalog entry of `ZoeSecurityIndex` whose object or container has an input that the index cannot read, such as another local role provider or a setting that is a str. It keeps the whole value that the `allowedRolesAndUsers` indexer of CMFPlone gives, and a security reindex of a container reindexes it (ADR 0061).
_Avoid_: opaque node, stale entry

**Derivation**:
A value computed from one record and keyed by oid, tid, kind and name, such as an image scale; the name tells apart the values of one kind of one record, such as the uid of a scale. A vector is not a derivation of this kind (ADR 0071).
_Avoid_: artefact, cache entry

**Kind**:
What a derivation is, 1 to 255 bytes of UTF-8, such as `plone.scale`; a kind that starts with `zoe.` belongs to ZOE.
_Avoid_: type, category

**Part**:
One frame of the value of a derivation, under its own key: part 0 starts with the length of the value, and every part but the last holds 32,000 bytes of it.
_Avoid_: chunk (the piece of a text that one vector covers is a passage), page (that is a page of redb)

**Passage**:
The piece of the text of one text delta that one vector covers: two byte offsets into that text, the start and the end. The store keeps no copy of its text: a slice of the text of the delta gives it (ADR 0071).
_Avoid_: chunk, snippet, part (that is a frame of the value of a derivation)

**Vector**:
The embedding of one passage by one model: a row of `vectors` (tag 6), keyed by the key of its text delta, the model and the number of the passage. The follower of the vectors computes it outside the transaction and computes it again after a loss, as F34 says of a derivation, but it is not a row of `derivations`.
_Avoid_: embedding row, derivation (that is a row of `derivations`)

**Follower of the vectors**:
A thread of the process that holds the lock of the store. It embeds the live texts of the indexes that the policy of a catalog names, and puts their vectors. It keeps one position for each catalog, model and fingerprint of the policy: a named consumer of the feed (ADR 0071).
_Avoid_: follower (alone), worker, indexer (that is the indexer of queued indexing)

**Pass**:
A run of the follower of the vectors over every live text of a policy at one tid, for one catalog, one model and one fingerprint. It skips a text whose vectors match the policy. Its consumer gets a row only when the pass ends, so a crash during a pass makes the next start run it again.
_Avoid_: rebuild (that is `zoe catalog rebuild-vectors`), backfill, reindex

**Pending text**:
A text that is live at a tid in an index of the policy of its catalog, whose cut gives at least one passage, and whose text delta has no vector of the model. A read computes the pending texts; no row marks them.
_Avoid_: missing vector, backlog (that is the backlog of the log)

**Principal**:
The set of tokens of `allowedRolesAndUsers` that the content tools of an MCP server run as, with a flag that says whether it sees inactive content and a flag that says whether it reads older tids. The operator gives it to a listener of `zoe serve` or to `zoe mcp`; a session with a principal gets the content tools and no ops tool, and a session without one is the ops role, whose content tools run as Anonymous (ADR 0074).
_Avoid_: user, role (a role is one kind of token), identity

**Answer cache**:
The answers that agents store through `answer_store`, each with its question, the tid at which its citations held and the citations, kept in the memory of `zoe serve` for the same principal, catalog and model. A lookup gives an answer only when each cited row is still visible to the principal, each cited oid keeps its cited serial and each cited passage is still the same, at the last published tid. The server checks the citations, not the text of the answer (ADR 0074).
_Avoid_: RAG cache, response cache, memo

## Way of working

**Card**:
One unit of work: one requirement, one acceptance test, one builder session, one pull request.
_Avoid_: ticket, task, story

**Phase**:
A band of the roadmap that ends with a gate.
_Avoid_: milestone, sprint, release

**Gate**:
A measurable check from the testing harness that must be green before the next phase starts.
_Avoid_: deadline, checkpoint

**Acceptance test**:
The test named on a card that decides it; it fails before the build and only the planner or the human changes it.
_Avoid_: spec test, definition test

**Scope fence**:
The paths a card may change.
_Avoid_: allowed files

**Spike**:
A card that ends in a written finding and no merged code.
_Avoid_: prototype, POC

**Walking skeleton**:
The thinnest end-to-end slice of a phase, built first, with its crash simulation attached.
_Avoid_: MVP, prototype

**Red zone**:
A path whose changes need the human's approval before merge.
_Avoid_: protected area, critical code

**Board**:
The project board whose columns hold the state of every card.
_Avoid_: kanban, backlog (Backlog is one column)

**Handoff**:
The file a session writes when it ends unfinished: state, what was tried, what failed, the next step.
_Avoid_: notes, summary

**Claims and evidence**:
The section of a pull request that lists what was tested, with the proof, and what was not.
_Avoid_: test plan

**Adopting site**:
A site that runs ZOE in production; it is a user of the project, not an owner.
_Avoid_: customer, client
