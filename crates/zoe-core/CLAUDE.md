# zoe-core

The storage core. It owns correctness: the data model, two-phase commit, per-oid locks, conflict handling, pack and blobs. The backend owns the bytes. The crate is synchronous: no tokio and no Python. Specification: "Storage core" and "Async and free-threading".

`src/format/` and `src/pack/` are red zones. A change of the data model is a change of the format wherever its code lives.

The docs of a module hold its mechanics. This file holds the rules that a change can break.

## Layout

In `crates/zoe-core/src/`:

- `store.rs`: `Store`, `Options`, the opens and the close. `read.rs`: the reads and the copy iterator. `guard.rs`: the size limits and the quota.
- `types.rs`, `error.rs`: the oids, the tids and the errors.
- `commit/`: a transaction, from its first call to its end. `stage.rs` and `staging.rs` hold the staged work, `vote.rs` the vote, `finish.rs` the end, `group.rs` the commit batch. `tier.rs`, `split.rs`, `order.rs`, `source.rs` and `log.rs` serve the merges in the vote. `intent.rs` holds the early locks, `keep.rs` the marks of a transaction, `encoded.rs` a pickle encoded before the finish, `observer.rs` the hook for the metrics.
- `lock/`: the lock manager. `handoff.rs`: the lock hand-off.
- `merge/`: tiers 1 and 2. `btrees.rs` holds the rules of ZODB, `posting.rs`, `split.rs` and `order.rs` the rules beyond them, `fields.rs` tier 2, `policy.rs` the merge policy.
- `undo/`: the undo. `pack/`: the pack, its marks (`keep.rs`) and its retention window (`window.rs`). `mark.rs`: the marks and the kept revisions of a store.
- `blob/`: the blob files, and their recovery at the open.
- `format/`: the bytes of each key, frame and file. `declared.rs`: what makes an open refuse a store. `pair.rs`: the identity and the rows of a pair of servers.
- `backend.rs`: the traits `Backend` and `WriteTxn`. `redb/`: the redb backend, with a file for each group of tables. `wal/`: the log over a backend, with its unfolded table, its replay and its fold. `wal/tail.rs` reads and removes the log of a closed store. `fork/`: the backend of a fork.
- `kv.rs`, `sequence.rs`, `text.rs`, `vectors.rs`, `derivation.rs`, `outbox.rs`: the data beside the objects. `pair.rs`: the writes of the identity and of the rows of a pair of servers. `cut.rs`: the return of an old leader, on a closed store.
- `stream/`: the stream of a store: its transactions, the state as of one tid, then each new commit. `state.rs` reads the state, `notes.rs` holds the notes of the writes for the streams. `wal/stream.rs` reads whole commits from the unfolded table. `apply.rs` writes the stream of a leader into the store of a standby.
- `crypt/`: the keys, the seals and the sealed dump. `scrub/`: the scrub.
- `clock.rs`, `vfs/`: the time, the threads and the files, real and simulated. `worker/`: a thread that follows the commits, for the other crates.
- `testing.rs`: the hooks that rewrite stored bytes, with the feature `testing`.

## Invariants

### The commit sequencer and the tids

- The commit sequencer is the mutex `Store::sequencer`. It holds the last tid, or nothing in a halted store. Take it with `Store::lock_sequencer`, which also halts a store whose fold failed.
- Only the leader of a commit batch gives a tid. It gives it under the sequencer, after the last tid and after `GroupCommit::given`: the blob files of a commit that failed can still be in the tree under a given tid. A backend never gives a tid. A client gives one only to a restore transaction.
- On an open store, write records, blob records, transaction rows and `meta` only under the sequencer. There are two exceptions. A slice of the fold writes commits of the log, which have their tids. Each write of the tables writes the row `stored_bytes` of `meta`, also a write of the derivations or of the vectors: the writer of redb orders these. No other write outside the sequencer touches these rows.
- A write under the sequencer that fails leaves the sequencer empty, so the store halts. Take the last tid out before the write and put it back after it: then a panic halts the store too.

### The outcome of a finish

- An error of the batch write or of a sync leaves the outcome unknown until the next open: the commit can be on disk or not. The store is then halted. Never report this error as a conflict, and never try the commit again on the open store.
- Never repeat a sync that failed. The second sync can report no error for bytes that are lost.
- An error before `commit.assign` in `group::write` fails one member, and the others commit. Put a new check of one member there. It gives the commit in flight no tid and does not end it. The finish of the member ends it after the batch: a vote that waits for that end reads the store next, and the store must hold the members before it.
- After `commit.assign`, only an error of the whole write can fail a member. A later member can already write its tid as a previous serial.

### The locks

- One lock request takes its oids in ascending order. A request that can wait asks only for oids above each lock that its transaction holds. Only `try_exclusive` and a request without a wait time ask for a lower oid. Another order lets two votes wait for each other.
- A finish ends in this order. It settles the hand-offs that it got, releases the text reservations, releases the locks and ends its commit in flight. Then it settles its own hand-offs, and calls the observer and the log last. So a vote that the end of the commit wakes finds the locks and the keys free.
- `Store::lock_table_is_empty` tells if no transaction holds a lock or waits for one. It changes nothing: the readiness of `zoe serve` reads it once after the open of each store.

### The order of the mutexes

- Take them in this order: `PackState::running`, then the commit sequencer, then one of these: the notes or the caps of the pack, `Waiting::state`, the clear deltas, a commit in flight, the segments of the log, the unfolded table, the requests to the fold.
- Take no lock under one of the last group. The exceptions are `Waiting::state` over `fresh` or `kept`, and `BlobStore::ready` over `dir_lock`.
- The fold never takes the sequencer, because a leader that holds it can wait for the fold.
- Hold the queue of group commit, the lock table and the text reservations with no other lock. Under the lock table or a commit in flight, call no clock and wake no waiter.
- The mutex of a sequence and the mutex of the outbox stay held across a backend write, and the mutex of the merge policy across backend reads. Take none of them under another lock of the core.
- Under the mutex of the outbox, the store calls the function of `Store::set_published`, which takes a mutex of the skin. That function must not call the store.
- The leader of a fork can wait for the unfolded table of its base, so the base never takes a lock of the fork.

### Group commit

- A batch is one write and one sync for all its members. Only a batch of deferred restores has no sync. A member returns only after its batch is durable or failed, so a skin sends no reply and no invalidation before that.
- While its member is in the queue, a finish calls no code but the lock manager. It gets its waiter and reads the clock before. A panic there leaves a queued member whose transaction released its locks.
- The leader releases no lock of a member and ends no commit in flight. Only the drop of `Lead` ends them, after a panic of the leader. That drop also halts the store: the batch can be durable, and no skin can publish it.
- `finish_after` returns each commit that its batch made, also when a later step panics. Put a new step after the commit into `Txn::commit`, never into `finish_after`.
- The blob files of a member are durable in their place before the write, so a blob record never lacks its file.

### The lock hand-off

- A finish hands off a lock only after its member is in the queue, so the commit of the new owner comes later. It hands off only a class that tier 1 merges in mode `on`. A restore hands off nothing.
- The entry of an oid keeps the hand-off until the store holds the last commit of the oid. Until then, only an exclusive vote takes the lock, and it checks the oid against the hand-off, not the store. A shared request and an intent request wait. So a request that gets a lock without a hand-off knows that the store holds the last commit of the oid.
- A record merged onto a commit in flight has the serial `Tid::ZERO` in the staging. The leader writes the tid of that commit in its place. This zero does not mean a new object.

### The deferred restores and their blobs

- Only a deferred restore commits without a sync. The next durable commit of redb makes it durable too, so that commit first puts the waiting blobs into their place: the batch and `Store::sync` with `place_waiting`, each other write with the hook `BeforeSync`.
- A failed placement of the waiting blobs is final: no later commit of the open store becomes durable. The drop of the store then calls `Backend::abandon`, because the close of redb is a commit with a sync.

### The vote and the merges

- The vote finds and merges the conflicts before any write of the store. Without a conflict, it reads no merge policy and decodes no record.
- A merge never guesses. When a rule cannot prove its result, it gives no answer (`Outcome::Undecided`), and the conflict goes on as without the merge. Tier 1 refuses only where ZODB's resolver refuses too.
- The vote stages the merged records only after each written and each read-current serial passed. The first-key rule of ADR 0042 is safe only with this order.
- A merged record goes over the current serial of its oid, under the exclusive lock and within the size limits. A record over a limit is no answer.
- Tier 1 writes the record of ZODB's resolver, byte for byte. A rule that merges where ZODB refuses has a switch, off by default (ADR 0042, 0048, 0052).
- The split merge can write a record that the transaction did not store. It needs the lock of `try_exclusive` before it reads the record, and a client that declared `Txn::set_server_writes`: another client keeps the old record in its cache.
- A plan waits for each commit in flight of its hand-offs before a rule reads the store.
- Tier 2 never merges an order that the order merge found, whatever the policy says: the positions beside it would be wrong.
- Tier 1 loads its records with `Heap::with_values`. With `Heap::with_instances`, the heap of the other merges, it would decide on values that it must leave to ZODB.
- No Python runs in the core, and no code of a class.

### The staging of a transaction

- A call that stages checks the thread, the order of the calls and the limits first.
- It also checks that the value fits its frame. A finish cannot refuse it: an error in the write of a batch halts the store.

### The reads

- A read of damaged data gives the corruption error of its key space, never an absent value, an older record or other bytes.
- Check that each key of a scan is in its range and after the key before it (`Bounds`, `inside`). A damaged page of redb can give another key, whose frame passes its checksum. Some methods of `Backend`, such as `mark_rows` and `vector_rows`, leave this check to their caller.
- Read what must agree in one snapshot: between two, a pack can remove a row. Excuse a missing row only when its tid is at or before `pack_watermark`. Else it is `CorruptTxn`.
- A held `Pickle` keeps a snapshot of redb or an entry of the log, also after the drop of the store. Drop it soon: until then, no commit reuses the freed pages. Drop it before the store: else the close of redb writes to the file after the release of the lock.
- Read the rows of `txns` before the index keys of their tids. Else a pack between the two reads makes a sound key look damaged.
- Publish the last tid only when readers see the whole batch. The iterator stops at it, so an earlier publication hides records.
- What outlives a call, such as `Transactions` or `BlobFile`, holds a `Weak<Opened>`. An `Arc` keeps the store open.
- Keep `backend` the first field of `Opened`. The close of redb writes to the file, so it comes before the release of the lock.

### The scrub

- It writes nothing, needs no key and never takes the commit sequencer. It stops at no fault: after a scan that fails, it goes on with the next table.
- `zoe serve` logs each fault. So a fault holds no payload, text, path or key of a namespace.
- Check a link in the snapshot of its chunk (`Backend::scrub_rows`). When the log can hold the other row, read again through the store before you report a fault, as `Walk::vector` does.
- A fault of the log counts only while the segment still holds the same use. A new use writes over the old one.

### The frames

- A tag of `KeySpace` never changes, and no other key space takes it, also after a removal. The next kind of frame takes 16, with another format name.
- A reader takes the tag from the table or the file that it reads, never from stored bytes.
- Use the `Frames` of the store. `encode_frame` and `decode_frame` know no fork and no seal.
- Verify the checksum of the stored bytes before you open the seal or decompress.
- Turn a `FrameError` into the error of the store with `or_damaged`. It keeps a newer format and a missing key apart from damage.
- A payload that does not decode is an error, never data or a deletion.
- Refuse data over `MAX_FRAME_DATA` when you stage it, also in a restore. Else the write of the batch fails, and the store halts.

### The format

- Stop and ask before you add or change a key space, a key, a row of `meta`, a frame field, a tag, a flag, a codec, an op of the log or a stored form. Each is another format name, wherever its code lives. A declaration of `format/declared.rs` never changes.
- `RedbBackend::open_db` reads the row `format`, then checks the declarations, then reads the rest. Keep this order: a build must refuse a store before it reads a row that it does not know.
- A refused open writes no row and creates no `wal/`.
- A migration writes the row `format` last, in one synced write with all that the new format adds. So a crash leaves the old format or the new one.

### The identity and the rows of a pair of servers

- Every store has the row `identity`. Each path that makes a store, or that changes the history of one other than by a commit, writes a new one: the creation, a fork, the revert of a pack.
- The rows of `format/pair.rs` change only in `Store::write_pair` and in the last batch of a revert: one backend write with a sync under the sequencer. `Store::pair` changes after the commit, and holds what the tables hold.
- The order of a change of the identity: remove `.identity` and sync `blobs/`, commit the row, write the file. The other order leaves, after a crash, a file with an identity that the store does not have, and the store no longer opens for writes.
- The order of the locks: the sequencer, then `Store::pair`, then `BlobStore::ready`.
- A write of these rows never folds the log, and waits at most for the slice of the fold that runs: a leader writes `solo` while the fold waits for its standby.
- Only `Options::open_standby` opens a store with the row `standby` for writes. The refusal comes before the open creates `wal/`.
- The log of a store that is not whole (`Standby::Copying`) does not count: a writer open removes the commits that only the log holds. So fold the log before you write that state on a store whose commits must stay.
- A writer open of a store that is not whole removes each blob file that the store does not know (`BlobStore::remove_unknown`): a new copy that stopped leaves files of the store that it replaced. So a blob file whose record comes later must not be there when such a store opens.
- A cut writes the state "not whole" before it removes a segment, and the blob intents before that write. Another order leaves, after a crash, a leader without a commit that it had, or a blob file without a record.
- The term, the row `solo` and the end of the row `standby` of a promotion go into one write (`Store::promote_alone`). Another order leaves, after a crash, a leader that waits for a standby that is gone, or a standby with a term that it did not lead.
- A store with terms that opens for writes outside its pair writes the row `solo` before its first commit (`Store::leave_pair`). A new way to commit goes through it. Else the return of the store cuts commits that a client saw.
- A new row that a write outside a commit makes, or that names a tid, joins the table of rows in `cut.rs`. Else a cut leaves a row of a commit that is gone.
- A file beside the store that records a tid asks `Store::has_passed` when it opens. After a cut, the last tid passes the tid of a commit that is gone.

### The wait for a standby

- While a store waits for its standby, `Backend::confirmed` bounds the fold and the readers. The tables never hold a commit after it, so each batch goes into the log, a large one too. Else a failover leaves a commit in the tables of the old leader, and only a new copy removes it.
- Readers use `Store::last_transaction`. The commit path, the stream of the standby and the order of the tids use `Store::last_committed`: a vote must see a commit that waits.
- A read of `Backend` that no caller bounds with a tid goes through `Core::confirmed_view`, never through `Core::view`. `backend.rs` lists these reads.
- Never wait for the fold or for room in the log with the sequencer held while the store waits for its standby. The write of the row `solo` needs the sequencer, and only that row ends the wait when the standby is gone.
- `Store::go_alone` comes after the row `solo` is durable, and the row goes only after the standby holds each commit up to the tid of `Store::await_standby`.
- A state of a stream is never older than what its reader holds (`Store::waits_to_fold`): it would take writes from the reader. A live stream also stays live until its commits are confirmed, because a standby confirms nothing between the live part and the end of the next state.
- A close leaves the commits that wait in the log.
- A standby with readers waits in the same way (`Store::await_leader`), and `Store::confirm` takes the tid that its leader published. Each write that goes past the log runs `Apply::ends_readers` first: the tables show their commits at once.

### The object count and the transaction index

- In each snapshot, `object_count` is the number of oids with a record, deletions included. The oid count of a transaction row is the number of its records and of its index keys. Change them in one backend write. `put_record` and `remove_record` keep the index and `object_count`. Their caller writes the row.
- The count takes an oid at or above the stored `next_oid` as new. So the write of a record also raises `next_oid` above its oid. Call `Store::raise_next_oid` before the write, so that `new_oid` never gives that oid.
- `remove_record` refuses a record without its index key. A removal never erases the evidence of damage.

### The sizes and the quota

- A new table joins `rows::count`, and each write of its rows adds its change (`rows::put`, `rows::removed`).
- `RedbWrite::finish` writes the row `stored_bytes` after every other row, in the same transaction. A write that goes past `RedbWrite` makes the row wrong for ever: end it with `rows::put_count`, or keep the bytes and the rows as they are.
- The row counts only with the last tid and the number of rows of the tables (`rows::stored`): a build that does not know the row leaves an old one.
- A restore transaction checks the quota and no size limit: a copy never refuses what its source took.
- Only a vote that stores a record or a blob, and a put of vectors, check the quota, before any lock or read. A deletion and a pack never check it, so a full store can free space.

### The logs and the observer

- A log line or a span field never holds bytes of a pickle, a user, a description or a key of a namespace.
- Release the locks before you log them.
- The core logs at WARN. ERROR is for commits that can be lost.
- The core keeps no metric and has no metrics or OpenTelemetry dependency: it calls the `Observer`.

### Blob files

- A durable blob record always has its blob file. The check of the owner and the scrub rely on it.
- The order of a placement: sync the blob file. Write and sync the intent file, then sync `blobs/tmp/`. Create each missing level and sync its parent. Rename the blob file, clear its write bits, sync its directory. Commit the blob record. Remove the intent file; a deferred commit keeps it until a durable commit.
- The order of a removal: write and sync the intent file. Commit the removal of the blob record. Remove the blob file and sync its directory. Remove the intent file. A file that goes before that commit can leave a record without its file.
- An intent file of the same tid can exist. Merge its oids and replace it by a rename, as `BlobStore::intend_removal` does.
- An intent file names candidates: a pack writes it before it knows which records stay. Before you remove a file, look for its blob record in `blobs`, in `pack_kept` and in each window with a header. A row that does not read counts as a record.
- Never write into a committed blob file. An undo links it or copies it. Always copy a blob from the base of a fork: a link changes the inode of the base.
- A failed sync of a placement halts the store (`Unplaced::halts`).
- Sync the parent of a directory also when it exists: a killed process can stop between a mkdir and its sync.
- The layout file is durable before any other file of the blob directory. The open recovers only a directory that has one. It takes the locks and checks the layout, the identity and the owner before it removes anything. It writes a missing `.identity` last: a directory that a check refuses gets no file.
- In `blobs/tmp/`, remove only the names of `is_owned_name`. The ZEO clients of a shared blob directory keep uncommitted files there.
- A call on a store that is not open, such as `Store::cut`, finds the leftovers of a crash in `blobs/tmp/`. It takes free names (`skip_temp_names`) and removes nothing there: the log can still name the blob files.
- The hook `BeforeSync` takes `Waiting::state` inside a durable redb commit. Under that mutex, never take the commit sequencer and never open a backend write.
- A staged blob stays when a store, a resolved conflict or a restore replaces the pickle of its oid. A deletion drops it.
- Every operation on a blob file goes through `Vfs`, so the crash simulation sees it.

### The pack

- Only the holder of `PackState::running` changes rows at or before T: a pack, a close or a revert. The pack reads such rows outside its writes and relies on it.
- In each step: lock the commit sequencer, call `mark_written`, confirm the plan, commit. Never release the sequencer between them: a finish could link an object that the step then removes.
- Remove the records of an oid from the oldest. `records` then holds a suffix of each history, also after a crash. `loadBefore`, `history` and the object count rely on it.
- Remove the clear deltas in the last step of the deltas. An earlier removal brings dead texts back.
- Fold the log before the mark: the pack removes rows of the tables only.
- An error of a backend write of a pack leaves its outcome unknown too. Empty the sequencer, so the store halts.
- Each write that can remove a transaction row reads `feed_floor` in that write. The row at T stays.
- The write that first removes or moves a row also writes the watermark (`stage_due`), except the removal of marks without a window. Only the last batch of a revert lowers the watermark. A pack takes the maximum with the stored one, because a restore can raise it during the pack.
- A `PackCap` does not hold a pack that already runs: read the watermark again after you take one.
- A pack stops at a record or a delta that does not read, and never removes it: it is the evidence of the damage.
- A pause holds no lock and no transaction. Store no state of a pack.
- A stop comes between two steps, or at a `Pack::look`. Call `look` in each new scan of a pack, and never while a backend write of the pack is open.
- `pack_waker` and `wake` call no method of the clock: the simulator of `zoe-server` can hold the lock that its clock takes.
- The dry run shares the plan and the confirmation. Add each new removal to `pack_or_stop` and to `pack_dry_run`.
- On a fork, scan and remove through `Pack::rows`, never in the base. Keep each row of the overlay that hides a row of the base.

### The undo

- The head of `src/undo/mod.rs` gives the steps.
- Set `Txn::undone` before you stage. The vote compares it with the watermark, and the finish does so again under the sequencer: a pack between them can remove what the undo gives back.
- Compare the blob records too: all revisions of a blob have one pickle.
- The strategy `lww` refuses in an undo: it would drop the later change.

### The open

- `Store::open_read_only` changes no byte and never repairs. The tests of a clean stop use it as their proof.
- A writer open locks and checks the blob directory before it removes anything there, and removes only names that the store owns (`is_owned_name`). Else a wrong `blob_dir` loses the files of another store.
- A step of the open that reads every record, key or blob breaks N7. Give such a walk a thread, as `rows::Rows::start` does.

### The sequences

- The end of a block is durable before `next` gives a value of the block, and the stored end never decreases. Else a crash gives a value twice.

### The clock, the files and the threads

- An open store uses the time only through `Clock`, its files only through `Vfs`, and a new thread only through `Clock::spawn`. Else the simulator does not control it.
- Never call the `Clock` or a `Waiter` under the mutex of the lock manager. A slow clock then stops each vote, and a clock that panics leaks a lock.

### The traits

- A change of a signature of `Backend` or `WriteTxn` is a stop-and-ask. A new method is not, unless it changes the format.

### The namespaces

- A namespace write takes no lock, and the vote does not check it: the later tid wins.
- A refresh or a delete leaves its old key in `kv_expiry`. So a key of the index proves nothing: remove a row only when its frame passes and its own expiry has come.
- Verify the checksum before you read the expiry. Else a flipped bit reads as an expired key.
- A commit that writes a durable namespace writes its generation row in the same write. The forks and the caches of the clients see the change through that row.
- A key can be the id of a session. An error or a finding names the namespace, and never the key.

### The text deltas

- A delta and its key of `text_txn` go in and out in one write. The log carries the delta only, and the fold derives the key.
- The vote reserves the key of each text delta after its locks and `check_undone`, before it checks a serial. It never waits for a reserved key. So no two members of a batch write one key.
- After its reads, the vote compares its lowest snapshot with the pack watermark. A pack can have removed the delta that proves the conflict.
- Call `Clears::begin` under the sequencer before the backend write, and `Clears::end` on each path after it. Else a read keeps a list without the new clear delta, and shows a dead text as live.
- A finish reads only the key of the previous delta, never its frame: a damaged frame must not halt the store.
- Never read past the last tid: `Clears` can hold a clear delta that is not visible yet.
- The ZODB iterator, `history`, `loadBefore`, the invalidations and `object_count` do not see a delta. So a copy through the iterator loses the deltas with no error.

### The derivations and the vectors

- Their writes run outside the sequencer, with no sync. A write that changes a row marks `Pending`, so the next sweep step syncs. A failed step puts the mark back.
- Check the record or the delta inside the write. redb has one writer, so no pack removes it before the commit.
- Take the read lock of the unfolded table inside the write of redb, never before it. Else a put and the fold wait for each other.
- One write of a pack removes a record with its derivations, or a delta with its key of `text_txn` and its vectors. Nothing removes a row that stays without its owner.
- A damaged or missing part is an error, never an absent value.
- Read a vector only under the key of the live delta (`text_delta_before`). Another key gives the vector of an old text.

### The outbox

- Give messages up to `Store::published` only, and each transaction whole. A position is a tid: a read that ends inside a transaction loses its other messages.
- A sweep step holds the mutex of the outbox from its first read of the consumers to its commit. A subscribe takes it too. Else the step removes messages after the new position.
- Take the mutex of the outbox after the sequencer, and before the rows of the pair and `begin_write`.
- The sweep of a standby removes no message after the tid of the last consumers of the stream, and drops no consumer. Only the leader knows each consumer: a later message can be unread.
- A consumer row that does not read keeps every message of its topic. A consumer key that does not parse keeps every message.

### The write-ahead log

- A commit takes this order: write and sync the entry, put the whole batch into the unfolded table under one write lock, store the published tid P. After a failed write or sync, no member enters the table.
- A read loads P, then reads the unfolded table, then the tables. Another order misses a commit that a slice moves, or gives a part of a batch.
- A slice checks each frame, commits with a sync, removes its commits from the unfolded table, then retires the segments.
- Give a segment a new use only when the tables hold all its entries. The new epoch is above each epoch in `wal/`: the replay reads the uses in that order. Never use a file again after its header or its preparation failed.
- Prepare a segment as `<n>.new`: write and sync it, rename it, sync `wal/`.
- Write an entry only after the sync of the entry before it. So a crash can tear only the last entry, and a valid entry after a damaged one is `CorruptTxn`. Never replay an entry that a scan found. An I/O error is never a torn tail.
- A direct batch waits for an empty backlog. The open takes the last tid of the tables as folded, so it would drop an earlier commit that only the log holds.
- Recover `blobs/tmp/` after the replay. Else the recovery removes the file of a blob record of the log.
- The fold thread holds `Core`, never the store: else the store never closes. It holds no lock across a write, a sync or a wait. A failed slice halts the store. A spare that the fold cannot prepare does not.
- Two threads never sync a file through one open of it. Linux reports a write error once to each open, so one sync takes the error of the other, and a commit is acknowledged without its bytes on the disk.

### The stream

- The state of a stream comes from one snapshot of the tables, opened after a fold. Its tid is the last tid of that snapshot, because each commit writes its state and the last tid in one backend write. Never read a part of the state from another snapshot.
- Hold the snapshot for the state only. During the transactions, it would make the file grow for the time of a whole copy.
- A write of state outside a commit, or of a derived row, adds a note after it succeeded (`Notes`). Without the note, a live stream never gives that write. A new kind of state goes into `Touched` or `Note`, `Section`, `Item` and `RowsOf`.
- The notes have bounds. A stream that lost notes of the state gives the whole state again: never drop such a note without that sign. A stream that lost notes of vectors or derivations leaves those rows out, because their writers make them again.
- A stream does not hold back a pack. Its caller lets no pack run while `Stream::is_live` is false.
- A stream gives content, never a stored frame: its reader can hold another key.
- The rows `Consumers` carry the last published tid, and hold each subscription with a position before it. So read that tid, then the rows or their snapshot, under the mutex of the outbox. Without the mutex, a subscribe writes an older position after the read, and a standby removes its messages.
- A write that changes the consumers, and a sweep step that removed messages, notes the consumers. A standby removes a message only after such a note.
- A stream gives `Packed` after each commit that the store holds at the end of the pack, also one that waits for its confirmation (`last_committed`, never `last_transaction`). Such a commit can link an object that the pack then kept, and a standby that packs without it loses the object. After a state, the same holds for the last pack, except in a copy after a pack that the leader saw end: the copy holds what that pack left. So a standby never packs at the end of a state.
- A write that raises the watermark of a pack calls `PackState::begin` first, and only the end of the pack calls `end`. Else a leader gives its lead to a standby that packed less.

### The apply of a standby

- A store with the row `standby` 2 is whole: it holds each write of each transaction up to its last tid. A transaction from the tables of the leader comes without its namespace writes, messages and marks, so it never goes into a store with that row before the end of the state. Write the two in one backend write, or write the row 1 first (`Store::apply`).
- The write of the end of the state sets the row to 2 itself. Never set it in a write of its own.
- Fold the log before the write of the row 1. An open with that row can drop the log, and the log can hold transactions that the standby confirmed.
- The apply gives the tid of the consumers to the sweep after their commit, and `Tid::ZERO` from the start of a catch-up to the end of its state. The consumers come in one part: a part of them would let the sweep remove unread messages.
- The apply writes no transaction in part, and places each blob file before the write of its record.
- `Apply::is_live` lets the leader acknowledge what an apply got. It is true only when a sync covers each part, a blob file without its transaction left out.
- Only `Store::renew_standby` replaces a store, and only one with the row `standby`. The log goes before the tables: an empty store would read its entries again.
- A new kind of row goes into `Out::row`, into `Out::remove_replaced` when it is state, and into `testing::contents`, which compares two stores without the stream.

### Marks and kept revisions

- Move a revision into `pack_kept` or into a window as its stored frames, byte for byte. Never encode or seal them again. Its blob file stays.
- A mark can be in the log only. Read the marks through `Backend::mark_rows`, then add the marks that the finishes noted (`Keeping`).
- With `pack_keep` false, remove the marks before the records. A crash then leaves no mark without its revision.
- The finish checks again each keep at or before the watermark (`check_kept`): a pack can run after the vote.

### The retention window

- No read path opens `pack_window`.
- A revert can give back a window with a header, so its blob files stay. The close removes the headers first, in a write of its own, then the rows and their files.
- A revert checks everything before its first write. In the state reverting it checks nothing, because its rows are half back.
- A revert puts the transaction rows back first, with a count of 0. Each record that comes back raises the count.
- Before a revert, check the store on a read-only database: redb writes into a database that it opens for writes, also when the store then refuses.
- Run no revert during `restore_pack_watermark`: its last batch writes the watermark that its start read.

### Encryption at rest

- No content reaches a file in plain bytes. Seal each new file that holds content, or refuse the call on an encrypted store, as `refuse_blob_paths` and `vector_put` do.
- The keys of the rows and the headers of the log stay plain. Put no content into a key.
- A nonce comes from the generator of the open, never from a key or a stored frame. A copy of stored bytes keeps its seal. A frame that you encode again gets a new nonce.
- Read the row `encryption` before any frame. The write of the row `format` writes it too: a store is encrypted from its creation.
- Only a read-only open takes `without_key`. Encode no frame there: `append_payload` panics.
- A key never goes into a log line, a metric, an error or a `Debug` output. An error names the source of the key, never its text or its output. Keep key bytes in `Zeroizing`.
- Check the trailer of a sealed blob file before you open a chunk.

### Forks

- A fork never writes its base, in any mode. It opens the base with a read-only database, a shared lock and `ReadOnlyDir`. Each write goes through `ForkWrite` to the overlay.
- Each read of the base has the bound F + 1 (`ForkBackend::bound`) or leaves out the tids after F. A base that is open commits after F.
- Give a stored frame of the base through `relabel`: the overlay has its own branch id and its own key. A frame that fails stays as it is, so its reader reports the damage.
- Derivations and vectors: read the base first, then one snapshot of the overlay (`part_rows`). Namespaces: ask first if the overlay holds the namespace, read the rows, then read the generation of the base. Another order mixes two states.
- The first write to a namespace copies it whole in the same write (`ForkWrite::own`), and reads the generation again after the last page.
- `check_namespaces` runs after the waits of `begin_batch`, before the blob files and the tid of the member. So only that member fails.
- The outbox, the scrub, a sweep and each removal of a derivation or a vector act on the overlay alone.
- Open and check the base before the log of the overlay: a refused fork gets no write.
- The overlay of an encrypted base is encrypted, whatever key the options give.

## Lists that must stay equal

- The keys, the strategies and the options of the merge policy: `merge/policy.rs` and `python/zoedb/src/zoe/policy.py`. A policy with a key that the core does not know counts as no policy.
- A new key space goes into `KeySpace` and the head of `format/mod.rs`, `scrub::Table`, `scrub::Space`, `Walk::all`, `rows::count` and `testing::stored_frames`.
- The corruption errors: `CorruptRecord` (`records`, `pack_kept`), `CorruptBlob` (`blobs` and the files), `CorruptTxn` (`txns`, `txn_oids`, the log), `CorruptSequence`, `CorruptKv`, `CorruptText`, `CorruptVector`, `CorruptMessage`, `CorruptConsumer`, `CorruptDerivation`, `CorruptMark`. A row of `pack_window` gives the error of the row that it holds, and its header `Format`. A new error goes into `crates/zoe-py/src/errors.rs` and `crates/zoe-server/src/protocol/session/fault.rs`.
- The places of a blob record: `load_blob`, `Windows::hold_blob`, `check_revert` and the scrub. The next open can remove the blob files of a place that the recovery does not know.
- The key spaces of a window: `TAGS`, `row_key_len`, `split_row_key`, `Windowed`, `Back` and `decode_inner`.
- A method of `Vfs` with a default: `impl Vfs for Arc<V>` forwards it. The compiler does not find a missing forward.
- A new name in `blobs/tmp/`: `is_owned_name` and `temp_name`.
- An op of the log: `format/wal.rs`, `LogWrite`, `check` and `write_commits` of `wal/fold.rs`, `rows_of`, `publish` and `remove_front` of `wal/table.rs`, the filter of `wal/scrub.rs`, `plan` of `commit/group.rs`.
- The reads that `Backend::confirmed` bounds: the doc of the method and the users of `Core::confirmed_view`.
- A method with a default: `Logged` and `ForkBackend` for `Backend`, `LogWrite` and `ForkWrite` for `WriteTxn`. The compiler does not find a missing one.

## Known limits

- A failed write of `Store::kv_restore_durable` or `Store::restore_marks` does not halt the store.
- A flip in the pages of redb, outside the frames, is not detected. A probe of 116,928 such flips gave 0 wrong reads, about 1.6 % stale, 12 % hidden, 4.8 % panics and 11 aborts. A read can also hang.
- After a crash, a damaged last entry of the log reads as a torn write, and the open cuts it (ADR 0056, section 12).
- After a `fork()` of the process, parent and child give the same sequence values. Open the store after it.
- A client can link an object from a reference that it read before T, after a step removed the object. No pack detects it, and ZODB has the same limit.
- A pack can merge its intent into the kept intent file of a deferred commit. A durable commit can then remove the file too early, and a crash leaves orphan files. No data is lost.
- A copy of a store that keeps the identity of the original passes each check of the blob directory of the original. So does a store without a blob record, for a directory without `.identity`. The recovery can then remove a committed blob file of a store that crashed.
- The mark holds each reachable oid in memory.
- A pack of the base that already runs when a fork takes its cap can pass F. The next open of the fork then fails with `Fork`.
- A row of the base that does not decode, or a commit of the base during the copy of a namespace, halts the store of the fork. No acknowledged commit is lost.
- `kv_restore_durable` on a fork writes no generation row that the dump does not hold. The reads of that namespace then go on to the base.
- After a killed writer, the next open reads every page of `zoe.redb`. A second kill before a clean close repairs again: the repair writes no free-space map.
- `meta` has no frames. A read does not detect a flip in `object_count`, `stored_bytes`, `last_tid` or `next_oid`. A flip in `identity` makes the store refuse its own blob directory. `zoe verify` compares the count.
- redb has four faults with a damaged file. Do not file them from a card. redb verifies its page checksums only in `check_integrity`. The walk of `prepare_leaf` can loop, so a read hangs. The commit of the close can panic twice and abort the process. A lookup in `sequences` or `meta` panics on a `&str` key that is not UTF-8. Give a new table byte keys.

## Tests

- Each test of this crate also runs under ThreadSanitizer, with `just tsan`. `tests/tsan_canary.rs` holds a deliberate race: the recipe passes only when ThreadSanitizer reports it.
- Only the acceptance tests `test_native_merges.py` and `test_posting_dicts.py` compare tier 1 with ZODB's resolver.
- The tests of `commit::group` count the syncs of a batch. A new sync in the commit path fails them.
- A new kind of frame gets flips in `tests/bit_flip_harness.rs` and faults in `tests/scrub.rs`.
- A change of the order of the steps of a placement, a removal or a pack needs a test over every crash image of `MemVfs`.
- A new kind of step calls `PackState::step`, so `testing::watch_pack_steps` counts its rows.
- A new kind of content joins the writes of `tests/encryption.rs`, which scans every file for plain bytes.
- A new write path of a fork joins a test that compares the bytes of every file of the base (`tests/forks.rs`, `tests/fork_key_spaces.rs`, `tests/fork_pack.rs`).
- A test that copies or damages the files of a store includes `wal/`, or calls `Store::fold` first.
- A test that needs a direct batch of large records opens its store with `testing::HeldClock`. After a pause, such a batch goes to the log.
