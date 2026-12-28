# 0075. Replication: a standby that confirms each commit, terms, promotion, the copy of a running store, and ZOE format 7

Status: accepted. The acceptance took the recommendation of each open point. Card ZOE-603. It replaces the section "Tier 2 mechanics" of the specification. It adds a format name, a protocol between two servers, and options and admin calls of `zoe serve`. It amends ADR 0056 (what the fold takes), ADR 0030 (a dump of a running store) and ADR 0023 (the identity of a blob directory). The section "Open points" lists what the acceptance decided. The amendments at the end give what the build adds and changes, and they win over the sections before them.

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
- Vectors, derivations and the positions of the consumers need no confirmation. A crash can lose them today, and their writers make them again. A first subscribe of a consumer has no writer that makes it again at the same tid: when a failover comes before the standby holds it, the consumer starts again at the last tid of the new leader, and misses the messages between. This is a known limit.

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

## Amendment (ZOE-604): the messages of the stream

- `hello` also says if the reader is a standby. A backup is a reader that is none.
- `welcome` also holds the version of the stream, the last tid of the leader, its pack watermark, and whether its store is encrypted. A refusal is a fourth form of what follows: a code and a text.
- A transaction, a blob and a set of rows can take several messages. Each message but the last one says that more follows.
- The rows that a direct batch or a state replaces come whole, for each namespace.
- A server refuses a reader whose version is above its own, and serves one below, when it still writes that version.
- A storage has at most 4 streams. A write that the reader does not take for 60 seconds ends the stream.
- Without `--tls-client-ca`, each host that reaches the port can read the stores. The reference and the guide say so.

## Amendment (ZOE-605): the standby

- **A store is whole or not.** The row `standby` says 2 when the store holds each write of its transactions, and 1 during a copy and during a catch-up that is too long for one write. Only a whole store can lead. A short catch-up goes in with one write, so the store stays whole.
- **The sweep.** A standby removes expired keys by its clock, and the messages that every consumer read. The rows of the consumers carry the tid up to which they name each subscription, and the standby removes no message after it. The leader alone drops a consumer. So section 7 changes: the standby sweeps, and still embeds nothing.
- **A backup reads the leader.** Section 9 also named the standby. A standby refuses a backup, with the code `standby`.
- `--peer` needs `--replication-listen`, because the roles change. `--peer-tls-ca` gives the CA certificates of the peer.
- Both servers need the same `--pack-gc`: the state of a catch-up does not say if the last pack collected garbage.
- An encrypted standby of a plain leader holds no vector: an encrypted store has none.

## Amendment (ZOE-607): the first term, a store that led outside the pair, and the questions of a start

**The first leader writes term 1.** A server with a peer that leads for the first time writes term 1 into its stores before it opens its ZEO port. So each store of a pair has the row `terms`, and a store without it never had a peer.

**A store that has the row `terms` and commits outside the pair writes the row `solo`.** `zoe serve` without `--peer`, `<zoe>` and each other open to write hold no commit back, so a client can see what no standby holds. The first commit after such an open writes `solo` with the last tid before it, with a sync, when the row is missing. An open that commits nothing writes no row. The return of the store then stops where commits would be lost (section 5). A store that never had a peer pays nothing.

**The table of a start** (section 6), with the rows that the build adds:

| Its store | The peer | What it does |
| --- | --- | --- |
| has no row `standby` | has the same term and no row `standby` | it waits. Two copies of one store look like this, and so do two servers that a person promoted without a contact. Of two servers that ask each other, at most one leads |
| one of several is empty | holds this storage | it waits: a server has one role for all its storages |
| no store has the row `terms`, and one holds a transaction | does not answer | it leads in term 1. It never had a peer, so nobody replaced it, and a person can add `--peer` to a server before the second server exists |

Open point 1 stays as decided for each store with the row `terms`: without an answer, the server waits.

**What counts as an answer.** A server asks its peer with a `hello` that wants no stream. A `hello` of a standby at its own port counts as an answer too: the network can be open in one direction only. A server says that it waits only after it looked for its peer for 3 seconds, because a standby that lost its leader connects again within that time.

**The second question.** An answer can be old when it comes, because a person can promote the peer at the same moment. So a server that is about to lead, by the table or by a promotion, first says at its own replication port that it takes the lead, with the refusal `stopping`, and asks its peer after that. It leads only when this last answer still allows it. An answer `stopping` or `busy` never does: a server that starts waits, also without the row `terms`, and a promotion is refused. Of two servers that take the lead at the same moment, at least one goes back. A `hello` of a standby counts only when no question of the peer came after it, or in the 3 seconds before it.

**The ports.** A server with a peer takes the addresses of its ZEO port and of its MCP listener at its start, and refuses each connection there until it leads. So an address that another program holds fails the start, and never a promotion.

**The return of an old leader** (section 5): a server whose store is a whole standby and ends after E takes a new copy only when a pack of the new leader explains it. Else it stops and changes nothing, because its store can hold confirmed commits that the new leader does not have.

**A server answers its peer in every role.** The replication port is open from the start on. A server that does not lead answers `hello` with a refusal: `standby`, `waiting` or `stopping`. The refusal carries the terms, the last tid, the row `standby` and the row `solo` of the storage, and that is what the table reads.

**A restarted old leader asks before it opens its stores.** An open folds and publishes the commits of the log, also those that no standby confirmed. `Store::standing` reads what the table needs from a closed store. A server confirms the last tid of a standby only when the answer to its `hello` is `follow`.

**The switchover.**

1. `zoe admin promote` runs against the standby. The standby must be whole and in sync in each storage.
2. The standby asks the leader for the lead. The leader takes no new transaction, ends those that finish, and waits until the standby confirmed its last commit in each storage.
3. The leader closes its clients, writes the row `standby` into each store with a sync, and only then gives the lead away.
4. The standby starts the new term and opens its ZEO port. The old leader follows it.

A leader that cannot end its transactions in the time of a drain keeps the lead, and the command fails. When the connection ends after step 3, both servers are standbys and nobody leads: `zoe admin promote` on one of them ends it. It promotes a server whose peer answers and does not lead only when its last tid is not before the last tid of the peer, and its term not below the one of the peer. Else it names the other server.

**`--leader-is-stopped` never replaces a leader that answers.** The server asks its peer on a new connection. A peer that leads refuses the promotion. With a standby in sync, the command without the flag gives the lead away without a loss.

**The messages of the switchover.** The standby sends `lead` on the stream of each storage. The leader answers each one with `yours` and its last tid, or with `stays` and a reason. `yours` comes after the last transaction, so the standby holds it. The standby promotes itself only when it has `yours` for every storage and its last tid is that tid.

**A promoted leader starts alone.** It writes the new term and the row `solo` in one write, opens its ZEO port at once, and waits for confirmations when a standby is in sync. So a failover costs no second timeout. Between the promotion and the first catch-up, one server holds the commits, as in each solo time.

**A leader without a standby asks its peer.** While no standby is connected, it sends a `hello` to its peer every 2 seconds. An answer with a higher term tells it that it was replaced: it closes its clients and returns by the table of section 5. A `hello` with a higher term tells the same.

**A server that stops by the table of section 5** keeps running and keeps its ZEO port closed. Its admin port and its log say why. An exit would make a service manager start it again and again.

**The vectors after a promotion.** A standby that was away does not get the vectors that the leader wrote meanwhile for older texts. A promotion makes the follower of the vectors look at each text again, and it embeds only the texts without a vector. The follower of a server with a peer starts when the server leads, not before.

**Known limits.**

- A crash during a cut leaves a store that is not whole. It cannot lead before it followed the new leader once.
- A promotion of several storages that a crash stops leaves the new term in some of them. The next promotion starts a term above it in all.
- Two servers that each hold a separate copy of one store, never had a peer and do not reach each other at their first start both lead in term 1. At the first contact, each logs that the peer leads in the same term, and no store loses a commit. A start of the second server with an empty store avoids this.
- Two right words of a person can give one term to two servers. The leader A stops, B is promoted and stops, then A is promoted: A never heard of the term of B, so it starts the same one. No commit goes without a word. When B is back, it waits, or it stops at the table of section 5, and it keeps its commits. To avoid this, start the server that led last.
- A person who says `--leader-is-stopped` of a server that runs makes two leaders, and both can have the same term. At the first contact, the one with the lower term stops to lead. With the same term, each logs it, and a person stops one of them. Its store then stops at the table of section 5, and keeps its commits.
- Two servers that share one Qdrant write the same collections: each server needs its own `--qdrant-prefix`.

## Amendment (ZOE-610): the Lease, and a standby that is ready

- **The Lease** has the name of the StatefulSet. Its annotations `zoe.dev/term` and `zoe.dev/in-sync` hold the term and the name of the standby in sync, because its spec has no field for them.
- **`zoe admin promote` is refused with an election.** The Lease is the only referee there. To move the leader, delete its pod. A clean stop of the leader gives no hand-over: the standby takes the Lease when it expires.
- **An empty server beside a peer with data never writes a missing Lease.** It waits until its peer answers. A server with data and a missing Lease leads, also when its peer does not answer: the step from Tier 1 needs it.
- **`/readyz` tells if the server takes clients**, so a standby gives 503. `/readyz?standby=ok` also gives 200 on a standby that can take over now: with an election, the Lease names it as in sync, else its stream is live. The probe of the Tier 2 manifests asks this. So a rolling update stops the second server only when the first one can take its place, and a drain does the same through the disruption budget.
- **A leader that ran alone and is lost with its disk.** A person can name the standby as in sync in the Lease. The standby then leads, and the commits that it does not hold are lost. It is the `--leader-is-stopped` of a cluster.
- **A standby that cannot read the Lease** gives 503 on `/readyz?standby=ok`: it cannot take over then.
- **The order of a promotion** by the Lease: say at the replication port that the server takes the lead, ask the peer, take the Lease, stop the stream, write the new term. Section 6 stops the stream first. The Lease comes first, so that a server that does not get it goes on as a standby. A commit that the standby confirms between the two steps is in its store, so the promotion keeps it. A server that does not get the Lease within 5 seconds goes back, waits a moment and tries again. It waits 1 second for the answer of its peer, not 3: the Lease decides, and the host of a lost leader gives no answer. A server with an empty store waits for the whole time.
- **A leader that starts** takes the same steps, because the peer can take the Lease at that moment. A peer that says that it leads, or that it changes its role, stops them.
- **A leader that closed its clients**, because it had neither its standby nor the Lease, keeps its stores and its replication port open. It opens the ports of its clients again when its standby confirms, or when it wrote the Lease. It asks its peer every 2 seconds, so it follows a peer that leads by now, also while the API server is away.
- **The order to solo and back.** Section 4 gives the order of a pair without an election. With an election, a store has the row `solo` only while the Lease says that no standby is in sync:
  1. To solo: the leader writes the Lease without a standby. When it knows that this write landed, it writes the row `solo` into each store. Then it publishes the waiting commits and goes on alone.
  2. Back: the leader waits for the confirmations again. When the standby is in sync, it removes the row from each store. Then it names the standby in the Lease.

  A write of the Lease that got no answer counts as one that can still name a standby, until the leader sees a newer Lease. With the order of section 4, a leader that lost its standby and the API server could have the row while the Lease named its standby. The standby then led, and the old leader stopped for a person because of commits that no client saw.
- **A crash between two of these steps** leaves a Lease without a standby. So only the same leader leads next, and it goes on alone at once. When the crash comes before the first write of the Lease lands, or after the last one, the standby can lead, and the store of the old leader has no row. It cuts what nobody confirmed, and follows.
- **A row `solo` beside a Lease that names a standby** has two causes left: a person wrote the name of the standby, or the store took commits outside its pair (amendment ZOE-607). In both cases clients saw commits that the standby can lack, so the row stays, also when the leader steps down.
- **A leader on a dead connection.** A proxy can keep the connection of a standby that is gone. No commit waits on an idle leader, so nothing would tell it that it has neither its standby nor the Lease. So a standby in sync confirms each `beat` too, with the same `confirm`: each message before it is durable. A leader with an election closes its clients when a message has no answer for `--replication-timeout` and when it did not write the Lease for that time. With the Lease, or without an election, a silent standby changes nothing until a commit or a sequence waits.
- **The time of `--replication-timeout` counts from the first commit that waits.** A standby that a partition cuts off is silent first, and its connection ends some seconds later. A count from that end adds the silence to the wait, and the old leader keeps its clients so long, while the new one leads already. So the end of a connection does not start the count again. When nothing waits, it starts there.
- **A server that cannot open its stores to lead** takes no Lease for 10 seconds. The Lease ends before that, so its standby can take it.

## Amendment (ZOE-609): what "equal" means after a pack

- **A pack that stopped in its middle** can leave rows on the leader that the standby removed at the same watermark. Both stores answer each read at or after the watermark alike. The next pack at a later tid removes the rest.
- **A standby that was away during a pack** packs later than its leader, after the later commits, so its pack sees more. An object that the leader collected and that a later commit writes or links again keeps its old revision on the standby. A transaction row without a record that a consumer passed since then goes on the standby and stays on the leader. All these rows are at or before the pack watermark, and the next pack removes them on both.

## Amendment (ZOE-611): the reads from both servers

`--read-listen` opens the read port, on a server that leads and on a standby. A server without a peer can have one too. The port speaks the ZEO protocol, and each client there registers read-only.

**What a reader of the standby sees.** The standby holds a commit before its leader publishes it. So its store hides each commit until a `beat` gave its tid, as the store of a leader hides a commit until its standby confirmed it. The hub of the standby holds the invalidation back until then. The two bounds that the calls of a leader have hold for the calls of a standby, and no call has a rule of its own.

- **The beats and the commits have one order.** The standby applies both in the order of the stream. The store shows a commit first, then the hub publishes it: a client can read what an invalidation names.
- **The leader also sends a `beat` to its standby after each publication.** No message changes. With one `beat` a second, a client that knows the last commit of a dead leader is ahead of the standby for up to a second. A stock client then drops the address of the standby until it loses every other one.
- **A call that names a tid** (`loadSerial`, `sendBlob` and the derivations) finds nothing at a tid that is not published, on a leader too. The store gives the record at the exact serial of a commit that waits, because a vote needs it, so the server checks the tid of the call.

**A write that cannot wait for a `beat`.** A catch-up, a new copy, and a batch that finds no room in the log go into the tables, and the tables hide nothing. The connections of the read port close before such a write. The port opens again when the store is whole and the leader published each commit that it holds. So readers lose their connection for a moment, and never see a commit too early. The same happens to a standby that connects again and misses at least one commit.

**A closed read port refuses each connection at the level of TCP.** The server holds the address and does not listen. A stock client tries such an address again after a second or two. It drops an address that takes the connection and then fails the check of the cache.

**Through a change of the leader.**

- A promotion keeps the open store of the standby and the connections of the read port. The store shows the commits that waited, and the hub publishes them with their invalidations. The later ones come from the clients of the new leader.
- The old leader of a switchover closes its store and opens it again as a standby, so its readers connect again. So do those of an old leader that returns. It cuts only commits that no client saw, so their caches stay good.
- **A client can know a commit that only one server had**: the old leader was alone, and a person promoted the other one. `getInvalidations` cannot name what such a commit wrote. So a server whose store has a term gives nil for a tid that has no transaction in the store, and the client verifies its whole cache. The same happens after a pack that removed the transaction of that tid.

**A pack of the standby** waits until its clients see the tid of the pack. A client that reads at an older tid would lose the revisions that it reads.

**One port for all the storages.** The port is open when each storage can show its commits. A copy of one storage closes the readers of the others too.

**Known limits.**

- A standby that starts without its leader keeps its read port closed: no `beat` tells it what the leader published. A promotion opens it.
- A leader that dies between a publication and its `beat` leaves the standby one commit behind its clients. The native client asks again, and a stock client can refuse the standby until the promotion.
- No bound of staleness: a standby that lost its leader shows its last published commit for as long as nobody promotes it.
- The feed, the MCP listener and the admin calls stay closed on a standby.

## Amendment (ZOE-619): faults of a leader with a standby

- **A server with a peer refuses the copy of a transaction with the status `p`**, as a copy of a packed storage sends it. Such a commit raises the pack watermark after it. The watermark would wait for the confirmation of the commit while no other write can run, and no message of the stream carries it. So the operator copies the storage first, then gives the server its peer.
- **The store shows each commit that a client heard of**, also at the moment when the leader starts to wait for its standby again.
- **Only the peer tells a higher term.** The server refuses the question of a peer with a read-only client certificate, as it refuses such a standby. The term of a backup counts for nothing. Else a certificate for backups could stop the leader.
- **No resume ends the maintenance mode of a switchover.** `zoe admin resume` fails until the server gave its lead away or keeps it. A commit after the row `standby` would be in no other store. When the server keeps its lead, a mode that an operator asked for stays.

## Amendment (ZOE-618): a pack around a change of the leader

A pack removes rows without a transaction, so the last tids of two stores do not tell that one packed more. The pack watermark does.

- **A store that packed more than its leader takes a new copy.** An old leader can hold a higher watermark than the new one: a crash or a loss stopped its pack, and a leader tells of a pack only at its end. This holds for each store, whatever its row `standby` says. Else an undo on the new leader links an object again that the old one removed. A store that section 5 stops still stops: the copy replaces only a follow or a cut.
- **A switchover is refused while a pack is open.** Each side looks at its own store, and no message changes. The leader answers `leader_stays` while one of its packs runs, or stopped after it wrote its watermark. The standby refuses with `not_packed` while it did not end the last pack of its leader. After an open, a standby owes that pack again, because no row tells that it ended. It also owes a pack that its leader did not end, so its message names both cases. The person runs the command again after the pack.
- **A promotion after the loss of the leader waits for no pack.** A new leader that did not end its pack keeps its lower watermark, and its old leader then takes a new copy. So a crash during a pack can cost a copy.
- **A stop ends a pack in its mark.** The pack looks at its stop each 1,024 objects or rows that it reads, in the mark and in the scans of its batches. The mark removes nothing and writes no row, the watermark included. Only the fold of the log and the close of the windows that are due come before it. A server that takes the lead or stops waits for a moment, not for the mark. `Store::pack_until` keeps the stop between two steps.
- **`Packed` comes after the last commit of the store**, also one that waits for its confirmation. The pack kept what that commit links, and a standby that packs without it loses the object.
- **`Packed` also comes after a state**, for the last pack that ended, when the connection did not tell of it. The first state of a connection has it, and so has a state that follows lost notes. So each later `Packed` is a new pack, and the standby runs it also when it has the tid of the one before: with later commits and consumers, a second pack at the same tid can remove more. The standby skips only the first `Packed` of a connection, when it ended that pack since its open. The state is as of the confirmed tid, and has the watermark. A commit that waits comes after it. So a standby that was away packs on `Packed`, and never at the end of the state. A copy from the start holds what a pack left, so it gets no `Packed` for a pack that the leader saw end. The message and its place in the live part are those of section 2.

**Known limits.**

- A pack can end on the leader between the look of the standby and the answer of the leader. The new leader then has the lower watermark, and its old leader takes a new copy.
- A pack of the leader that stopped or failed refuses each switchover until a later pack ends or the server starts again. So does a pack that a standby did not end before its promotion. A leader that starts again no longer knows that its last pack stopped. Its standby then hears of that pack as of one that ended, and removes the whole of it.
- After a pack, one store can hold an unlinked object that the other one removed, with the same watermark on both. This happens when the pack of the leader stopped and the standby did the whole pack, or when a standby leads before it ended its own. A client can link this object again with a reference that it read before the unlink. The server that holds the object gives no error, and the other server lacks it. A server alone does not protect such a link after a pack either, and an undo of the unlink is refused. A fix needs a durable mark for the end of a pack, so another format.

## Amendment (ZOE-650): the count of the stored bytes

`zoe_store_bytes` and the quota need the bytes of the rows. Each start counted them with a walk of every table, which read the whole store. The store now keeps the count in one more row of `meta`.

| Row of `meta` | Value | When it comes |
| --- | --- | --- |
| `stored_bytes` | the bytes of the rows and of their blob files, the number of rows, and the last tid of the tables, 8 bytes each | at the creation of the store, else at the end of the first walk |

- **Each write of the tables writes the row in its own transaction.** It holds the writer of redb and knows its change, so it reads nothing for the count. The row is exact after a crash too. The commits that only the log holds are not in it: the replay of the log adds them, as before.
- **The row takes no new format name.** It is optional, and a build that does not know it reads and writes the store as before. So a store moves between builds without `zoe migrate`, and a leader and its standby can be of two builds.
- **The row counts only when its last tid and its number of rows are those of the tables.** A build that does not know the row leaves it as it is, and a commit of that build changes both. redb keeps the number of rows of each table, so the check reads no row. A store whose row does not count walks once more.
- A write before the end of a walk removes the row, so an old count never matches a later state by chance.
- **Known limit.** A build that does not know the row can replace a derivation or a vector by one of another length and commit nothing else. The check does not see that, and the count stays wrong by the difference. `meta` has no checksum, so a flipped bit in the first number is not detected either, as for the object count.

Not taken: `ZOE format 8`. The check of the count would be exact, but every store would need `zoe migrate` and every pair a stop of both servers, for a number that no read and no commit relies on.
