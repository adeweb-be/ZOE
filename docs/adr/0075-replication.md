# 0075. Replication: a standby that confirms each commit, terms, promotion, the copy of a running store, and ZOE format 7

Status: accepted. The acceptance took the recommendation of each open point. Card ZOE-603. It replaces the section "Tier 2 mechanics" of the specification. It adds a format name, a protocol between two servers, and options and admin calls of `zoe serve`. It amends ADR 0056 (what the fold takes), ADR 0030 (a dump of a running store) and ADR 0023 (the identity of a blob directory). The section "Open points" lists what the acceptance decided.

## Context

Deployment tier 2 asks for a second server that takes over when the first one dies, "failover under 10 s with no acknowledged loss", on Kubernetes and on plain hosts.

What exists:

- One process holds a store. A second server on the same files is not possible, so the second server needs a store of its own.
- The specification streams the transactions with the ZODB iterator. The iterator gives records only. It leaves out the text deltas (ADR 0060), the KV namespaces (ADR 0043), the outbox (ADR 0064), the marks (ADR 0066) and the sequences (ADR 0024). A sequence that starts again on the second server gives a value twice.
- An entry of the write-ahead log holds each write of a commit (ADR 0056). A direct batch, a sequence, a derivation, a vector, the position of a consumer and a pack write the tables without the log.
- The hub publishes the commits of a storage in tid order. A commit waits there without a thread, and a `loadBefore` reply shows only published commits.
- `zoe backup` takes the lock of the store, so it needs the server stopped. A second server needs a first copy of a store that a server holds.
- A ZEO client takes several addresses and connects to all of them at once. A stock client drops an address whose server refuses its registration, and tries the dropped addresses again only when every address refused. While one address does not answer, it never asks the refused one again.
- A stock client refuses a server whose last tid is before the last tid of its cache.

## Words

| Word | Meaning |
| --- | --- |
| leader | the server that takes the clients and commits |
| standby | the server that holds a second store of the same storages and applies the commits of the leader; it takes no writer |
| peer | the other server of the pair |
| confirmed | the standby made the commit durable in its own store and said so |
| solo | the leader publishes commits that no standby confirmed |
| term | the number of a leadership: it goes up by one at each promotion |
| cut | the removal of the commits at the end of the log that no leader published |

## Decision

### 1. The shape

One leader and one standby. Each has its own store directory and blob directory. The role belongs to the server: a server leads all its storages or none. `--peer HOST:PORT` names the other server, and `--replication-listen HOST:PORT` opens the port on which a leader serves its standby. Both servers have both options, because the roles change.

**The standby keeps its ZEO port closed until its promotion.** Clients list both servers. A closed port refuses the connection, and each client, the stock one too, tries it again after 1 to 2 seconds. So a client finds the new leader with no Service that moves, no label and no proxy, on Kubernetes and on a host alike. A standby that accepted a client and refused its registration would lose a stock client for as long as the old leader does not answer.

### 2. The stream

The standby opens one connection to the leader for each storage. The frames have the length prefix and the bounds of `zoe-wire`, and hold msgpack. The leader numbers its messages. The standby answers with the number of the last message that it made durable.

| From | Message | Holds |
| --- | --- | --- |
| standby | `hello` | the version of the stream, the format name, the storage, the identity of its store, its term, its last tid |
| leader | `welcome` | the identity, the terms, and what follows: `follow`, `cut` with a tid, or `copy` |
| leader | `transaction` | one whole transaction: its row, records, deletions, blob records, namespace writes, text deltas, outbox messages and marks |
| leader | `blob` | a part of a blob file; every part comes before the transaction of the blob |
| leader | `sequence` | a name and its new end |
| leader | `rows` | rows outside a transaction: vectors, derivations and the positions of the consumers |
| leader | `packed` | the tid of a pack and whether it collected garbage |
| leader | `beat` | the last published tid, once a second |
| standby | `confirm` | the number of the last durable message |

**The stream carries content, not frames.** A transaction holds the pickles and values, as a dump does, and the standby makes its own frames. So the two stores can have different keys, and one reader serves the copy, the catch-up and the live part. The stream of an encrypted store needs TLS on the replication port. The port takes the TLS options of the ZEO port.

**Three parts, one code path.** The leader reads its store after the last tid of the standby, in slices, as the feed does:

1. **The copy**, for an empty standby: every transaction, then the state that has no history (sequences, namespaces, outbox, consumers, marks, kept revisions, watermark), as of one tid. A copy that stops goes on from its last tid.
2. **The catch-up**, for a standby that was away: the transactions after its last tid, then the same state again.
3. **The live part**: each commit after its sync on the leader. The leader reads it from the unfolded table, which holds each write of it. A direct batch is not in that table: the leader reads its transactions from the tables, then sends again the rows of the namespaces that it wrote.

A pack waits for the end of a copy. A standby whose last tid is before the pack watermark of the leader starts a new copy.

### 3. A confirmed commit

1. The leader writes the batch and syncs it, as today. The locks go, and the next batch starts.
2. The stream sends the transactions of the batch.
3. The standby places the blob files, writes the transactions as its own batch and syncs, then confirms.
4. The hub of the leader publishes the commits up to the confirmed one. Only then the client gets the reply of its `tpc_finish`, the other clients their invalidations, and the mirrors, the feed and the consumers the tid.

So these rules hold:

- **The standby is always a prefix of the leader.** The leader sends a commit only after its own sync.
- **No client sees a commit that a failover can lose.** The gate is the hub, so no thread waits and no lock is held during the wait.
- **An acknowledged commit is on two disks.** A confirmation never replaces a sync (N1).
- A sequence gives no value of a new block before the block is confirmed.
- Vectors, derivations and the positions of the consumers need no confirmation. A crash can lose them today, and their writers make them again.

A commit takes one more round trip and the sync of the standby. The batches overlap, so the throughput does not drop by the same factor. B4 measures both.

**The fold of the leader takes no commit that is not confirmed.** So each commit that a failover can lose is in the log only (section 5). A stopped standby fills the backlog up to its bound, and then finishes wait, until the leader goes solo.

### 4. Solo

When the standby does not confirm for `--replication-timeout` (5 seconds by default), or its connection ends and it does not come back in that time, the leader goes solo:

1. It writes the row `solo` with its last published tid, with a sync.
2. On Kubernetes, it records in the Lease that no standby is in sync (section 6). If that write fails, it publishes nothing.
3. It publishes the waiting commits and goes on alone.

A metric and a log line at ERROR say so. When the standby caught up, the leader first waits for its confirmations again, then removes the record in the Lease and the row.

### 5. The terms, and the return of an old leader

The row `terms` holds each term with the last tid before it. A promotion adds a line. A server never follows a leader of a lower term, and a leader that meets a higher term stops, closes its clients and becomes a standby.

An old leader that comes back sends its term and its last tid L. The new leader finds E, the last tid of that term, in its own list:

| Case | What happens |
| --- | --- |
| L is at or before E | the old leader follows from L |
| L is after E, its tables end at or before E, and it has no row `solo` | it cuts its log after E, then follows. No client saw these commits |
| L is after E, its tables end after E, and it has no row `solo` | a new copy replaces its store. No client saw these commits. A direct batch can cause this |
| L is after E, and it has a row `solo` | it stops and changes nothing: clients saw commits that the new leader does not hold. The operator keeps or moves the directory, then starts the server with an empty one |

### 6. Promotion

**On a host, a person promotes.** `zoe admin promote` runs against the standby:

- **The leader answers.** It is a switchover: the leader drains its storages, the standby confirms the last commit, the roles change. It loses nothing, and it is the way to upgrade both servers.
- **The leader does not answer.** The command prints the time of the last contact and the last tid, says that the leader can have gone on alone since, and fails. With `--leader-is-stopped` it promotes. Two hosts have no referee, so only a person can know that the other one is stopped.

**The start of a server with a peer.** It asks its peer before it opens its ZEO port:

| Its store | The peer | What it does |
| --- | --- | --- |
| has the row `standby` | any | it follows, and never leads without a promotion |
| has no such row | holds no higher term | it leads |
| has no such row | holds a higher term | it was replaced (section 5) |
| is empty | has a store | it starts a copy |
| is empty | is empty | both wait: `zoe admin promote` names the first leader |
| any | does not answer | it waits for its peer or for `zoe admin promote` |

So after a power cut of both hosts, only the old leader leads.

**On Kubernetes, the Lease decides** (`--election kubernetes`). One `coordination.k8s.io/Lease` holds the leader, the term and the name of the standby that is in sync. Each write of it names the version that it replaces, so of two writers one fails.

- The leader renews the Lease. A standby takes an expired Lease only when the Lease says that it is in sync, and only when it lost its leader too.
- The first server that writes a missing Lease leads, when its store has no row `standby`.
- **A stop of the API server stops no pair.** A leader that cannot renew goes on while its standby confirms: a standby that confirms was not promoted. A leader that is solo goes on too: the Lease says that nobody can take its place.
- **A leader stops when it has neither.** Without confirmations and without the Lease, it cannot go solo. It publishes nothing, and closes its clients after `--replication-timeout`. Until then, a client can read an old state from it.
- **No clock guards the data.** After a promotion, the old leader gets no confirmation, and its write of the Lease fails. So it acknowledges nothing, also when its clock is wrong or it was paused.

The promotion itself: stop the stream, take the Lease, write the new term into each store with a sync, start the work that writes (the sweep, the follower of the vectors), open the ZEO port.

### 7. The work of the standby

- It keeps the catalog mirrors and the text and vector indexes up to date, so a new leader answers catalog queries at once. It needs the memory of the leader.
- It writes nothing of its own: no sweep, no embedding.
- It packs its own store after the leader packed, at the same tid. The stream carries no removal.
- **Reads** (a later card): `--read-listen` opens a port for read-only clients, at the last tid that the leader published.

### 8. A client that loses a dead host

The end of a process closes its connections, so each client knows at once. A host that loses its power closes nothing. The native client and the server then need a bound of their own: keepalive and a limit on unacknowledged bytes, so that a dead peer ends the connection within 5 seconds. A stock ZEO client has no such bound: it waits for the limits of its operating system. The guide gives the settings.

### 9. The backup of a running store

`zoe backup --server HOST:PORT` reads the copy or the catch-up of a leader or a standby from the replication port, and writes the dump of ADR 0030. So a backup needs no stop, and the chain, the restore and the check do not change. A backup counts as no standby: no commit waits for it.

### 10. What a server with a peer refuses

- A store that is a fork (ADR 0063).
- `--shared-blob-dir`: the clients mount the directory of one server.
- A peer with another format name, or with a version of the stream that it does not read. A build reads the version before its own, so a newer standby can follow an older leader.

In-process mode has no standby: one process holds the store and its clients.

## What format 7 declares

`ZOE format 7` is format 6 with these rows of `meta` and one file. No table, tag, flag or op of the log changes.

| Row of `meta` | Value | When it comes |
| --- | --- | --- |
| `identity` | 16 random bytes | at the creation of the store, and in `zoe migrate` |
| `terms` | for each term in rising order: the term, 8 bytes, then the last tid before it, 8 bytes | at the first promotion of a server with a peer |
| `standby` | 1 byte: 1 while the first copy is not complete, 2 after it | when a server fills the store as a standby; a promotion removes it |
| `solo` | the last tid that a standby confirmed, 8 bytes | section 4 |

- The numbers are big-endian, as in the other rows of `meta`.
- An open to write of a store with the row `standby` fails, except by a server with a peer: a write there would leave the prefix of the leader.
- **The identity.** A standby has the identity of its leader, and each refuses a peer with another one. A fork, a restore, a conversion and a revert of a pack make a new identity. A copy of the folder keeps the old one, because a copy of bytes cannot know that it is a copy: `zoe new-identity STORE` gives it its own.
- **The blob directory** holds the identity in the file `.identity`, as 32 hexadecimal digits. A writer open refuses a directory with another identity. It writes a missing file after the checks of ADR 0023 passed. This closes the two cases that ADR 0023 leaves open, for a copy that got its own identity.
- `zoe migrate` writes the row `identity` and the new format name in one write.

## Metrics and tests

- `zoe_replication_role`, `zoe_replication_in_sync`, `zoe_replication_lag_tids`, `zoe_replication_confirm_seconds` and `zoe_replication_term`, for each storage.
- **The simulator** (N18) runs two servers and their clients: kills, partitions, pauses, slow disks and wrong clocks, at each step of a commit, a copy, a promotion and a return. The rules that it checks: no acknowledged commit is missing after a failover without the row `solo`, no two servers acknowledge in one term, and the two stores are equal at the end.
- **A `kind` cluster**, on demand: a kill of the leader, a lost node, a partition, a rolling restart.

## Open points

| Point | Options | Decided |
| --- | --- | --- |
| 1. A leader on a host restarts and its peer does not answer | (a) wait for the peer or an operator; (b) lead again when it led before | (a): with (b), a leader that was replaced while it was down brings back an old state without a word |
| 2. A shared blob directory | (a) refused with a peer; (b) allowed on storage that both servers mount | (a) in this phase: with (b) the directory is a single point of failure, and the cut and the copy need rules of their own |
| 3. A stock ZEO client and a host that loses its power | (a) the bound of 10 s covers the native client, and the guide gives the settings for the stock one; (b) the bound covers only the end of a process | (a) |
| 4. The time before the leader goes solo | any | 5 s: longer than a restart of the connection, shorter than the patience of a request |

## Alternatives

- **The iterator and `restore`**, as the specification said. It loses what is not a record.
- **The entries of the log, byte for byte.** A direct batch and a sequence are not in the log, a sealed frame needs the key of the leader, and a standby that was away needs a second form for the entries that the leader folded.
- **A copy of the pages of redb.** It ties both servers to one page format and one build.
- **A send before the sync of the leader.** One sync less in the latency. But a leader that crashes and comes back can miss a commit that its standby holds, so neither store is a prefix of the other.
- **Raft or three servers.** A third store or a third voter on each site. The Lease gives a referee on Kubernetes, and on a host a person does.
- **A Service that selects a label of the leader.** It needs the right to change pods and does nothing on a host. Two addresses work on both.
- **`kill` of the old leader before a promotion** (STONITH). The term and the confirmation already stop its acknowledgements.

## Known limits

- While the leader is solo, a failure of the leader stops the site until it comes back.
- A third copy of a store needs the backup: the pair has one standby.
- A transaction whose `tpc_finish` gets no reply can be committed or not, as after a crash of one server.
- A vote can return the serial of a commit that waits for its confirmation. A commit that builds on it comes later in the stream, so a failover loses both or none.
