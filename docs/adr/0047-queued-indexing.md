# 0047. Queued indexing: a save writes its catalog operations to a durable namespace, and one indexer applies them

Status: accepted. It adds an opt-in backend and a public Python API, `zoe.plone.indexing`, to `zoe.plone`. It changes no on-disk format, no wire protocol and no code of the core. Amended by ZOE-455: the rule of the security subtree ("Amendment (ZOE-455)"). Amended by ZOE-452: the waits between the tries of a failed operation, and the way back into the queue ("Amendment (ZOE-452)"). Amended by ZOE-481: the operation of a path that fails without a key in its batch ("Amendment (ZOE-481)"). Amended by ZOE-644: a commit ends the waits ("Amendment (ZOE-644)"). Amended by ZOE-657: a search leaves out an entry that its user cannot open ("Amendment (ZOE-657)").

## Context

Without this backend, `zoe-native` raises 46 % of the `ConflictError`s of `zeo` on the B5 log; the gate of phase 4 allows 10 %. The facts of the spike (`docs/spikes/queued-indexing.md`):

- The processor `portal-catalog` of the indexing queue of CMFCore writes the catalog in the transaction of the save: 85 catalog objects for an edit of the B5 fixture, 163 for a creation.
- 753 of the 793 `ConflictError`s of `edit` and 706 of the 806 of `create-spread` are on catalog buckets: the text indexes, `sortable_title`, `path`, `UID`. No merge of one record resolves them: the word count of an index lives in another object (ADR 0042).

The durable namespace of ADR 0043 commits or aborts with the transaction and takes no lock.

## Decision

The docstrings of `zoe.plone.indexing` hold the mechanics of each part. Each section below keeps the rules.

### 1. The option

`indexing` is an opt-in backend of `zoe.plone`, as `locking` is: `ZOE_PLONE_BACKENDS=indexing` (or `locking,indexing`) or `zoe.plone:indexing.zcml`, which call `install()`. `install()` registers the processor of `zoe.plone` as the utility `portal-catalog` of `IPortalCatalogQueueProcessor`, keeps the stock one and starts no thread. A second call of `install()` or `uninstall()` does nothing. Every instance of a site needs the option: an instance without it writes the catalog in the save, which converges (section 3) but conflicts with the indexer.

### 2. The queue processor

The processor writes one key for each operation in `zoe.plone.indexing:<oid of the catalog, 16 hex digits>`, and no catalog object.

- The key: the time in microseconds (8 bytes, big-endian), 8 random bytes that `begin()` draws once for each processing, the operation number (4 bytes, big-endian). No two writes share a key.
- The value: JSON `{"op": "index" | "reindex" | "unindex", "path": ..., "idxs": [...], "metadata": bool}`. An empty `idxs` means all indexes. An unindex has the path that `PathProxy` kept. A reader of JSON runs no code.
- A retry of Zope writes new keys. The keys count toward `max-transaction-size`: a folder transition writes 159 keys of about 150 bytes.
- A search in the save calls `processQueue()`, which sends the operations to the namespace (section 5).

### 3. The indexer

- `Indexer` uses its own connection and transaction manager, the system user, a `Testing.makerequest` request and the site as local site. Each try of a batch has a request of its own (amendment of ZOE-658): Plone keeps values for the life of a request, and plone.registry 3 (Plone 6.2) keeps the settings there, so a batch would read those of an older snapshot. It closes the connection when `run()` ends. The run of a thread uses the connection of the thread (section 4).
- Coalescing keeps one entry for each path: the union of the indexes, or all indexes when one operation is an index, an unindex or a reindex of all. A path resolves to an object that has `reindexObject`.
- The wait for the generation fails as a `TransientError` after 10 s. On a `DemoStorage` the indexer does not wait.
- A `TransientError`: abort, pause 0.1, 0.2, 0.4, then 0.8 s; after 5 tries `run()` raises it, and the keys stay.
- Another `Exception` on a path: abort, add 1 to `failures` of its keys in a transaction of its own, and apply the batch without them. A key with 5 failures moves to `zoe.plone.indexing.failed:<oid>` with the error, and an ERROR event.
- A `BaseException` that is not an `Exception`: abort and raise at once.
- **Convergence.** The catalog equals a reindex from scratch when each change of an indexed value queued an operation, as the stock catalog assumes.
- **The security subtree.** `reindexObjectSecurity` in a save misses the objects still in the queue. The indexer adds the catalog subtree of each security reindex, so a new document in a folder made private loses `Anonymous`. The amendment tells which operations count as a security reindex.
- Two indexers on one key write the same buckets, so one vote fails and retries.
- The batch size 100, the scan at least every 0.2 s, the lease of 30 s and the wait of 2 s are module constants, not keys of `zope.conf`.

### 4. The thread, and one indexer for each site

- A thread takes a free lease: it writes its token in a commit with no record, reads the key again, and goes on only when it holds its token. It reads the lease before each batch, so two holders overlap by one batch at most, which costs conflicts, not a wrong catalog. After a crash, another process takes the lease within 30 s.
- A thread reads only the mount points of its own database (`listMountPaths()` of the `dbtab`), so a search does not grow with the number of databases. Amendment (ZOE-446): it also finds the site of each catalog of its database that has a registration key (ADR 0059, section 1), so a site inside a folder is served after a restart when the backend `catalog` registered it.
- The thread finds the catalog as an attribute of the site, not as a local utility.
- Amendment (ZOE-652): a thread keeps one connection for all its work. The pool of ZODB gives the connection with the most objects in its cache first, which is that of the last request. A thread that took its connections from the pool for each batch got that one, and the next request of the user got a connection with an older cache. In B5 with one user, the requests of an instance changed their connection 271 times in 407. The connection counts toward `pool-size`. An error gives it back to the pool, and the close of a database of the group ends it: the thread then opens another one.

### 5. What stays synchronous

- Direct calls of the catalog API write the catalog in their own transaction: `catalog_object`, `uncatalog_object`, `reindexIndex`, `refreshCatalog`, `clearFindAndRebuild`, `manage_catalogRebuild`, the import of `catalog.xml`, upgrade steps, the plone.app.discussion handler of a move. A conflict with a batch makes the indexer retry.
- A read in a save does not see the operations of that save. `reindexObjectSecurity` of a new object finds no subtree; the index of the object computes its security anyway.
- Nothing else is synchronous. A synchronous index, such as `path` or `UID`, brings the conflicts back.

### 6. The window, and the next request of the same user

The window of a save runs from its commit to the commit of its batch. Meanwhile the catalog shows the site before the save, and a page that reads the object shows the save. The cookie `zoe.indexing` makes the next request of the same browser wait for the batch, at most 2 s. It holds no user data and no secret, and its path is the site. A client without cookies and every other user read within the window.

**The bound.** In B5 `edit` and `create-spread` at 16 users on `zoe-native-qi`, the delay of a key (section 11) is at most 1 s at p95 and 5 s for every key, and the queue is empty at most 10 s after the last save.

### 7. plone.protect

A `GET` whose only write is a key passes the CSRF check: an operation only makes the catalog equal to the object. A reindex of all indexes calls `notifyModified()`, which writes the object, so the check sees it. The indexer runs outside a request.

### 8. A site without namespaces

A storage without KV namespaces keeps the stock processor, and the thread skips its site. The option on a ZEO site changes nothing and refuses nothing.

### 9. Test layers on a DemoStorage

On a `DemoStorage` over a ZOE storage, the keys go to the overlay of `zoe.kv`. No thread runs in a test layer, so a test calls `Indexer(portal).run()`; a crash test raises a `BaseException` from `after_batch`. Plone's own suites search the catalog in the transaction of a change, so they run without the option: `just plone zoe backends` keeps `ZOE_PLONE_BACKENDS=locking`.

### 10. The way back, copies and undo

To switch off, empty each queue, then remove the option from every instance. An instance without the option runs no indexer, so a key left in the queue stays out of its catalog. The specification gives the rules of copies and undo.

### 11. The status

`@@zoe-indexing` gives the state of the queue as JSON. The delay of a key runs from the time in the key to the commit of its batch. The B5 harness waits on it for an empty queue and records the delays.

## Consequences

- Two saves of different objects do not conflict on the catalog. A save still writes the content object, its versions, the container of a creation or a delete, the intid and relation catalogs, and the keys.
- The catalog work moves to one indexer for each site, at the same cost. An edit commits 85 fewer records of its 111.
- An add-on indexer that raises does not abort the save.
- The catalog lags the content by the window. A search with the rights of the user leaves out the entries that the user cannot open any more ("Amendment (ZOE-657)").
- Two sites in one Zope root have two queues and two leases.
- The writes-on-GET report (F32) counts neither the keys nor the commits of the indexer.
- The acceptance tests: `python/zoedb/src/zoe/plone/tests/test_queued_indexing.py` and `test_queued_indexing_mounted.py`.

## Alternatives

- **More merges in tier 1.** No exact word count (ADR 0042).
- **A queue in the object graph** (an `IOTreeSet` of oids). The conflicts move to the queue.
- **Index in an after-commit hook.** Same conflicts, and the response waits.
- **Keys from a store sequence.** A server call for each processing; no sequence on a `DemoStorage`.
- **One key for each transaction.** A large move gives one large value.
- **The UID as the key.** The catalog is keyed by path; a delete leaves no object.
- **A synchronous mode for searches in a save.** Most saves search, so they write the catalog again.
- **An indexer in its own process.** Its own deployment and the eggs of the site.
- **No wait for the user who saved.** That user sees the window.
- **A wait in every request of a logged-in user.** Requests that saved nothing pay it.
- **Raise on a site without namespaces.** The option then stops a ZEO site.
- **Retry a failed operation forever.** It stays in each batch.
- **Drop an operation after one failure.** A passing error loses a change.
- **A bound set from the measured numbers.** It accepts any result.
- **The constants as keys of `zope.conf`.** Four more public keys.
- **Queue the objects of an undone transaction.** Code for a rare act that a reindex covers.
- **No status view.** The log gives no queue size to wait on.
- **One operation for a security subtree in `reindexObjectSecurity`.** It changes CMFCore.
- **Each thread searches every mount point.** The work grows with the databases.
- **One thread searches every database.** Each mounted site depends on it.
- **No search by the thread of a mounted database.** A restart leaves its keys until a save.
- **Solr or another search engine.** Another service.
- **The catalog projection of phase 10.** It needs the mirror of phase 6.

## Amendment (ZOE-455): the security reindex that another reindex hides

Section 3 adds the catalog subtree of a path whose operation names only `allowedRolesAndUsers`. The indexing queue of CMFCore merges the operations of an object before the processor sees them (`IndexQueue.optimize`): `allowedRolesAndUsers` with `review_state` gives one operation with both, and a security reindex with a reindex of all indexes gives one operation that names no index. Stock Plone does the second in "Change state" of the folder contents (`doActionFor`, then `reindexObject()`), and at each save of the Sharing page and of `@sharing` (`reindexObjectSecurity()`, then `LocalrolesModifiedEvent`, which reindexes all indexes of the object). The indexer then added no subtree, and a new item in the folder kept the security of before the change.

1. **An entry keeps its mark.** An operation that names `allowedRolesAndUsers`, alone or with other indexes, is a security reindex. The entry of its path adds the subtree, whatever the other operations of the path.
2. **The processor sees through the merge.** `install()` replaces `IndexQueue.optimize` of CMFCore in the process, and `uninstall()` gives the stock method back. The new method notes the paths with a security reindex, then calls the stock method, whose result does not change. When the merged operation of such a path does not name `allowedRolesAndUsers`, the processor writes a second key: a reindex of `allowedRolesAndUsers` without metadata.
3. **An object that the catalog does not hold yet.** `reindexObjectSecurity` walks the catalog, so it queues nothing for an object whose index still waits in the queue. A batch in progress can then add the object, and the objects below it, with the security of before the save. So a reindex of an object that the catalog does not hold, in the snapshot of the save, also writes the second key. An object that the save itself creates does not: no batch read it before.

An unindex and the index of a new object add no subtree, and neither does a catalog with a `ZoeSecurityIndex` (ADR 0061, section 4). The values of the queue keep their form, so instances with and without this rule can share a queue.

### Alternatives of the amendment

- **A subtree for each reindex of all indexes of a container that the catalog holds.** It needs no hook in CMFCore. But each add, delete or rename in a folder sends `ContainerModifiedEvent`, and plone.dexterity then reindexes all indexes of the folder. So each add reindexes the security of every entry below the folder, and an add at the top of the site that of the whole site. The indexer took 120 to 128 s for the 50,004 entries of ADR 0061.
- **A subtree when the value of the container changes.** The indexer compares the value of `allowedRolesAndUsers` of the container before and after the reindex. The value of an entry below can change when that of the container does not: a published folder has the value `Anonymous` whatever its local roles, and a private item in it has a token for each of them. A share that goes away then stays in the searches.
- **A comparison of the permission setting and of the local roles of the object with its state before the save.** It does not see a local role provider of an add-on.

## Amendment (ZOE-452): a failed operation waits between its tries, and can go back into the queue

Section 3 counts the failures of an operation and moves it to the failed namespace after 5. The thread serves a site again at once while its queue holds keys, so the 5 tries came in a row. An error of some seconds, such as that of a service that an indexer of a catalog index calls, then lost the operation: nothing put it back, and the catalog kept the old values of the object until its next reindex.

1. **The wait.** The transaction that counts a failure also writes the time of the next try in the value of the key: the optional field `retry`, in seconds since the Unix epoch. The waits after the first 4 failures are 2, 8, 32 and 128 s (`RETRIES`), so the 5 tries take 170 s at least. A value without the field is due at once, so a queue from before this rule reads as it is, and an instance without this rule can share the queue: it ignores the field. A time further away than the longest wait does not count, so a clock that goes back holds no operation.
2. **Only the threads wait.** The run of a thread leaves out the operations that wait, and applies the others. While each operation of a site waits, the thread takes no lease for it and reads its queue every 0.2 s. `Indexer.run()` without a lease tries each operation at once, so the way back (section 10) still empties the queue.
3. **The key stays in the queue.** A reader that leaves out the rows with a pending operation, as the content tools of the MCP server do, sees a waiting operation as each other one, and a failed operation in its namespace too.
4. **A request does not wait for it.** The wait of section 6 ends when each key at or below that of the cookie is applied or waits for its next try. Else one failing operation holds each request after a save for 2 s, as long as it waits.
5. **The way back into the queue.** `zoe.plone.indexing.retry_failed(site)` moves the failed operations of a site to its queue, under their keys and without their failures, in the transaction of the caller, and returns their number. A value that is not an operation stays in the failed namespace.

### Alternatives of the amendment

- **The time of the next try in the memory of the thread.** The value keeps its form. But a lease without a batch ends after 30 s, and the thread of another process then tries the operation at once.
- **A namespace for the operations that wait.** The scan of the queue stays short. But each reader of the pending operations must read a third namespace.
- **No limit of the tries, with a longer wait.** An operation that can never succeed stays in the queue, and `pending` never comes back to 0.

## Amendment (ZOE-481): a path that fails without a key gets an operation of its own

A batch also works on paths that no key of the batch names: the entries below a folder with a security reindex, the stale path of the UID index, and, with a `ZoeSecurityIndex`, the entries below a path that is gone. When one of them failed, the indexer logged an ERROR event, and the next batch went on without the path and deleted its keys. The entry kept its old `allowedRolesAndUsers`, or stayed in the catalog, and nothing named the path: no further try, no count in `@@zoe-indexing`, no way back with `retry_failed`, and no path for a reader that hides the rows with a pending operation.

1. **The operation.** The indexer writes an operation for the path, with its first failure and the time of its next try, in a transaction of its own. A path below a security reindex gets a reindex of `allowedRolesAndUsers` without metadata. Another path gets an unindex, which removes the entry when no object is there, and reindexes all indexes when one is. From there it is an operation as each other: it waits, it counts its failures, and it goes to the failed namespace after 5. Its value has the form of the others.
2. **The order.** The batch goes on without the path only after that commit. So a kill at any time leaves the keys of the batch, and with them, or later, that of the path. The operation reads the change that brought the path into the batch, whoever applies it.
3. **The key.** It has the time and the number of the last key that brought the path into the batch, and 8 bytes of a digest of that key and of the path in the place of the random bytes. So a path that fails again for the same change, after a kill or in another process, keeps its one operation.
4. **A later security reindex tries the path again.** The run leaves a path out only for the security reindexes that its operation covers. A new security reindex of the folder does not wait for the operation of the entry, and does not remove it.
5. **The UID of a stale entry.** The UID index holds one entry for a UID. A batch that goes on without a stale path takes the UID from the stale entry, so the index finds the object at its new path, and the later removal of the stale entry does not touch it.
6. **The end of a run.** A failure stops the batch at one path, so a folder with n failing entries takes n transactions, and n tries of its batch. Such a try does not count toward the most batches of the run of a thread, and its transaction writes the lease again. Else a folder with more failing entries than that number never ends: the next run does not know which paths to leave out.

### Alternatives of the amendment

- **A failure of the folder for each failing entry.** The keys of the folder wait, and no entry below it gets its new value until each one can.
- **All failures of a batch in one transaction.** A failed reindex can leave the entry half written, so each path needs a savepoint.
- **Random bytes in the key.** A path that fails again after a kill gets a second operation.

## Amendment (ZOE-644): a commit ends the waits

Section 6 lets the next request of a user wait for the batch of the save. That request looked at the queue every 20 ms, and the thread of the indexer looked for the saves of the other processes every 0.2 s. In a process with one user, 12 of the 40 ms that the page after a new page took longer than without the backend were the wait for the next look. With two instances, the save of a user on the instance without the lease waited up to 0.2 s for the batch to start.

1. **The bell.** Each database of a process has a bell. A commit of the indexer rings it after the commit, and so does each commit of another process. ZODB gives the commits of the other processes to `invalidate()` of the adapter that it puts on a storage, so the bell takes them there, for each kind of client.
2. **The waits.** A request that waits looks at the queue again at each ring. So does the wait for the view of the storage, in a request and in a batch. A ring by another process also wakes the thread, but only one that holds a lease: the others have nothing to apply.
3. **The fixed times stay** as the longest time between two looks: 20 ms and 5 ms for a request, 0.2 s for the thread. A storage that does not tell the commits of the other processes needs them. The wait of a request still ends after 2 s.

What a lone user pays after this is the queue itself: a second commit, the change from one thread to another, and the load of the catalog objects that the batch wrote. On the site `medium` of B5, a user who creates pages takes 3 % longer for each one than on `FileStorage`, and a user who edits pages the same time.

### Alternatives of the amendment

- **Shorter fixed times.** Each look is a read of the store, and a request of a server for a client. A thread of each instance would look all the time.
- **The batch in the request that waits, or in the save after its commit.** It saves the change of the thread, about 4 ms of 377. The response of the save then waits for the batch, or two threads of a process can run one queue.
- **A batch that commits without a sync.** The log of the store syncs each entry before the next one (ADR 0056), and its replay relies on it.

## Amendment (ZOE-657): a search leaves out an entry that its user cannot open

In the window, the catalog shows an object as it was before the save, and the object has its new state. A page that opens the object of an entry then fails. A listing of plone.app.contentlisting opens it for each name that the entry does not hold. For a retracted object, `getObject()` of the entry raises `Unauthorized`, so the page of a public folder sent an anonymous visitor to the login form. For a deleted object, it raises `KeyError`, so `@@search` answered with an error. A view that opens no object showed the title of the retracted one. With the stock indexing, a page never sees one change without the other.

1. **The access key.** A save writes a second key beside each operation that can take an entry from a reader: an unindex, and a security reindex of an object that the save does not create. The key is that of the operation, in the durable namespace `zoe.plone.indexing.access:<oid>`, and its value is the path. An edit and a creation write none.
2. **Its end.** The batch that applies the operation deletes the access key. In the same transaction, it writes the key for 60 s in the ephemeral namespace `zoe.plone.indexing.access.done:<oid>`. A request whose snapshot is older than the batch still reads the old catalog, and finds the path there. An operation that waits or that left the queue after its last failure keeps its access key, because its entry is still the old one. So does the operation of a path that failed without a key (ZOE-481).
3. **The search.** `install()` wraps `searchResults`, `search` and `__call__` of the catalog tools of CMFCore and CMFPlone, which filter by the rights of the user. For each entry of the result at or below the path of an access key, the search asks the object. It leaves the entry out when the object is gone, or when the user does not have the permission View on it: the answer that the catalog gives after the batch. The other entries stay, so an editor keeps a retracted object in the listings.
4. **The cost.** The catalog tool keeps the paths for the snapshot of its connection. A new snapshot reads the generation of the namespace, one request to the server for a client, and scans it again only after a commit that wrote it. The search asks no object while no entry of the result has an access key.
5. **The bound.** A search asks 1,000 objects at most, and leaves out the other entries with an access key. So a change of a large folder does not hold the searches of the site.

What stays: an entry shows its old title and its old place until the batch, and a new object shows after it. An unrestricted search, and a search in the transaction of the save, give the entries of the catalog as they are. A transaction that is open for more than 60 s can miss an applied key. `actual_result_count` leaves out only the entries that the search dropped from the page that it gives. An instance without this rule writes no access key, and its indexer leaves those of the others: a key that stays costs a check, and hides nothing that the user can open.

### Alternatives of the amendment

- **The security indexes in the save.** Two transitions then conflict on the buckets of `allowedRolesAndUsers`, and a folder writes those of each entry below it.
- **A retry of the request that fails.** It costs nothing until then. But the page waits for the indexer, an operation that fails for good still gives the login form, and the title still shows. Code that catches `Unauthorized` gets another error.
- **A brain that gives no object.** Plone reads an attribute of what `getObject()` returns, so the page fails in another way.
- **A read of the queue in each search**, as the content tools of the MCP server do. A reindex of a whole site fills the queue, and each search then reads all of it. The queue also loses the operation at the commit of the batch, before the last request that needs it.
- **Drop each entry with an access key, and ask no object.** An editor loses a page from the listings at each transition, until the batch.
