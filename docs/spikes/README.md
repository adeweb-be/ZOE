# Spikes

A spike is a card that explores an unknown and ends in a written finding, with no merged code. Each finding is one file in this directory, named after the question it answers. A finding gives the question, the method, the numbers and the verdict.

The files stay in this directory, also when a decision settled them: tests read some of them, and the code and the fuzz corpus read the traces of `zeo-wire/`.

## Reference

These findings still describe the code and its dependencies.

| Finding | Question |
| --- | --- |
| [zeo-wire.md](zeo-wire.md) | What do a stock ZEO 6 server and an unmodified `ZEO.ClientStorage` send each other over msgpack, and where does the specification differ? The traces of `zeo-wire/` are the wire contract that the tests of `zoe-server` and its fuzz corpus read. |
| [pickle-round-trip.md](pickle-round-trip.md) | Can zoe-pickle decode a ZODB record into a tree and encode it back to the same bytes, and which constructs must stay opaque? |
| [free-threading-upstream.md](free-threading-upstream.md) | Can persistent, BTrees and zodbpickle declare that they need no GIL, and what must change first? |
| [load-path.md](load-path.md) | Where does a load through ZODB on the native client spend its time between the ghost and the client cache, on a hit and on a miss, and which terms do a prefetch (ZOE-273) and a path in Rust (ZOE-274) remove? |
| [ghost-to-cache.md](ghost-to-cache.md) | How much of a load does a reader in Rust in place of `Connection._reader` remove, with the same state for every record, and does a path in Rust from the ghost to the client cache need a `persistent` in Rust? |
| [field-addressable-objects.md](field-addressable-objects.md) | Should the store keep chosen fields of an object addressable in the typed-field slots of its record frame, and in which shape? The numbers of each shape on conflicts and write amplification, throughput and ergonomics, before the design of phase 6; the weighting of the criteria and the verdict are the human's. |
| [catalog-mirror.md](catalog-mirror.md) | Can a mirror that Rust builds from the committed index trees of a catalog meet the targets of F17 (5 ms at p99 for a five-index intersection, 60 s cold) on one million entries, and how must it be built? The cold build, the memory, the queries, the maintenance, the overlay of a transaction, the queries that Plone sends and the order of ZCatalog; the design is ADR 0059, accepted. |
| [text-index.md](text-index.md) | Can a tantivy index fed by text deltas of a new record type answer a text query under 20 ms at p99, and give the rids, the order, the counts and the scores of ZCTextIndex in a compatibility mode? The numbers of the record type, of both modes and of the two mechanisms of consistency, before ADR 0060. |
| [security-index.md](security-index.md) | How can the catalog keep `allowedRolesAndUsers` as inherited values resolved at query time, with the value of `reindexObjectSecurity` for every entry, and what does Plone then write for a change of security on a folder? The facts of Plone 6.1, the corpus, the candidates, and a prototype checked on it; the decision is ADR 0061, accepted. |
| [forks.md](forks.md) | How does a fork read its base at a fixed tid without a write to it: its folder and the proof of its base, the lock of the base, the reads, the key spaces without history, the writes and the branch id, the text index and the mirror, the cost against a `DemoStorage`, the tools, and the constraints of encryption? The prototype, its measures, a Plone test class on stacked forks and an upgrade on a fork of a synthetic site; the decision is ADR 0063. |
| [outbox-and-derivations.md](outbox-and-derivations.md) | How does a message commit with its transaction and reach its consumers at least once, how does the feed get named consumers, where and how does the store keep a value derived from a record (key, frame, tag, large values, calls, retention), and what do plone.scale and its worker write on a GET before and after? The prototype, the counts of a Plone site with images, the cost, and the rules of the tools; the decision is ADR 0064. |
| [encryption-at-rest.md](encryption-at-rest.md) | How does a store seal its frames and its blob files with AES-256-GCM: the nonce of each key space and its proof, what the seal covers, the data key and the key sources, the blob files and the bytes outside the tables, what format 5 declares, the cost and the crate? The prototype, a scan of the files, the conformance suites on encrypted stores and the measures; the decision is ADR 0065. |
| [pack-safety.md](pack-safety.md) | Where do the records that a pack removes go during a retention window, what does a revert give back or refuse, how does a pack keep a marked revision, what is a step of an incremental pack and what does it keep between steps, what does it cost in p99 of `loadBefore` and of a commit on a large store, and what must ZOE format 5 declare for the three mechanisms? The prototype, its crash simulation and its measures; the decision is ADR 0066. |
| [replay.md](replay.md) | Who knows the read set of a transaction, where it goes and what it costs; what the record of a conflict holds, where it goes and which side writes it; what an encrypted store does with it; what `zoe replay` does, the id of a conflict and the privacy of a read set? The prototype, four B5 runs of `edit` with every transaction sampled and the replay of each of their conflicts on a `DemoStorage`; the decision is ADR 0068. |
| [versioning-from-history.md](versioning-from-history.md) | What is a version of an object in the store, which tools of CMFEditions `zoe.plone` replaces and how it goes back, how a version comes back from history on each kind of storage and after a pack, how a converted site shows its old versions, how the purge policy maps to the marks, where field diffs run, whether the concurrent saves of one versioned Document of ZOE-212 merge, and what a save costs? The prototype, the tests of plone.app.versioningbehavior and of ZOE-212 on it, and the records of an edit of B5 `edit`; the decision is ADR 0069. |
| [passages-and-vectors.md](passages-and-vectors.md) | How is a text cut into passages, where does the vector of a passage live and in which bytes, what does a read as of a tid see, what does a put check, where does the follower of the vectors run and how does it keep its position, what do the tools do with the vectors, and what must ZOE format 6 declare? The prototype, the passages of the B5 fixtures, the bytes of the table for three dimensions and three encodings, and the times of the puts, of the commits beside them and of the reads as of a tid; the decision is ADR 0071 (proposed). |
| [embedding-providers.md](embedding-providers.md) | What is the trait of an embedding provider, what protocol, batches, retries, keys and token does the endpoint take, what counts as a remote host and how does the operator opt in, which blocking HTTP client, which ONNX runtime, how do the builds with and without the flag `onnx` go, which open multilingual model is the model of the runs, does G4 hold and how must the follower batch, what does the stub give, and what does the embedding of a query cost? The prototype, three ONNX runtimes and two models on the passages of B5, the endpoint against its test server and a local inference server, the passages that an edit of B5 leaves unchanged, and float16 and int8 against float32; the decision is ADR 0072 (proposed). |

## Archive

A decision settled each of these findings. Read the decision first: the numbers of a finding come from its machine and from the code of its time.

| Finding | Verdict | Settled by |
| --- | --- | --- |
| [record-store.md](record-store.md) | Keep redb with its default commit. The append-only log fails N6 and N7 as built, and quick repair writes the allocator state at each commit. | redb stays the backend, with its default commit (ADR 0002). |
| [deterministic-simulation.md](deterministic-simulation.md) | Build an executor of our own. Neither turmoil nor madsim runs the blocking lock wait of the core on simulated time. | The simulator is the `sim` module of `zoe-server` (N18). |
| [client-cache.md](client-cache.md) | One layout serves the cache in memory, in a private file and in a file that the processes of a node share. A hit takes no lock and writes nothing. | ADR 0034. |
| [concurrent-commits.md](concurrent-commits.md) | A pool of connections with one ordered stream of invalidations keeps the contract of ZODB, with no change of the server or of the wire protocol. | ADR 0036. |
| [phase3-budget.md](phase3-budget.md) | A reduced run reaches 3× ZEO in 26 of 140 rows. Only 8 rows have a bound that no card can move. | ADR 0037, which ADR 0039 supersedes. |
| [performance-levers.md](performance-levers.md) | The core paid zstd where it did not need to. Three levers make the vote, the finish and a load faster, with the same stored bytes. | The three levers are in `zoe-core`. |
| [posting-dicts.md](posting-dicts.md) | Most saves that fail at their first attempt fail on the posting dicts of the text indexes. A store with tree postings changes almost nothing; a merge at the vote can. | ADR 0042. |
| [early-lock-hook.md](early-lock-hook.md) | ZODB's `register` hook sees the first change of each object. A lock there does not prevent a conflict on an object that cannot merge, because the writer keeps its stale snapshot. | ADR 0044 and ADR 0045. |
| [log-replay.md](log-replay.md) | The probe records of a B5 run give the start of each transaction of its kept store, so a replay rebuilds the first-attempt failures of the run. | The replay is `bench/replay` (B6). |
| [queued-indexing.md](queued-indexing.md) | The catalog is the source of the conflicts of saves. The processor of the indexing queue of CMFCore writes each catalog object of a save. | ADR 0047. |
| [concurrent-creations.md](concurrent-creations.md) | The conflicts of concurrent creations are splits of four shared BTrees whose keys grow. A merge of the node and its split buckets removes most of them. | ADR 0048. |
| [concurrent-versioned-saves.md](concurrent-versioned-saves.md) | No merge at the vote gives what two concurrent saves of one versioned Document give one after the other with CMFEditions: both take the next version number from one snapshot. | ADR 0051, rejected; ADR 0069, whose versions are records of the object. |
| [versioned-saves-early-locks.md](versioned-saves-early-locks.md) | Early write-intent locks on the history of CMFEditions do not make the second save read it fresh; a lock of the edited object at the traversal does, but the acceptance test cannot run with it unchanged. | ADR 0053, rejected and superseded by ADR 0069. |
| [catalog-metadata.md](catalog-metadata.md) | Tier 1 merges the metadata buckets of a catalog as ZODB's resolver does when it models `DateTime`, `Missing.Value` and the i18n `Message`. | The heap of tier 1 models these values. |
| [split-merge-replaced-bucket.md](split-merge-replaced-bucket.md) | Each merge of rule 3 replaced a bucket, and 18 of 28 conflicts were inserts into the replaced bucket. A rule 3 that keeps the bucket removes them. | ADR 0049. |
| [folder-order.md](folder-order.md) | A creation writes six records of its folder. A merge that appends the ids of the transaction to the order and renumbers their positions keeps the order and `pos` in agreement. | ADR 0052. |
| [server-write-volume.md](server-write-volume.md) | Most of the gap of 20× in B5 is in the measure. At the system call, `zoe serve` writes 5.7 to 6.6 times the bytes of FileStorage, because redb rewrites pages. | B5 counts the bytes at the system call. The human left the write volume as it is. |
| [write-log.md](write-log.md) | A write-ahead log with a background checkpoint makes the finish of `update` faster, with conditions. | The human decided that ZOE writes no log engine of its own. A write path with a log needs a backend whose engine has one. |
| [zope-sessions.md](zope-sessions.md) | No path of Plone 6.1 and no maintained add-on writes a Zope session on a standard site. | ADR 0043. The human deferred the session backend. |

## Known upstream issues

Each finding gives a fault of a dependency of ZOE on CPython 3.14t, its cause and its fix.

| Finding | Issue |
| --- | --- |
| [persistent-inline-values.md](../findings/persistent-inline-values.md) | persistent loses the state of an object. |
| [zodbpickle-free-threading.md](../findings/zodbpickle-free-threading.md) | zodbpickle turns the GIL on at `import ZODB`. |
| [btrees-free-threading.md](../findings/btrees-free-threading.md) | BTrees turns the GIL on in a ZODB application. |
