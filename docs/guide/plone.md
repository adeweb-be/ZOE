# Plone and `zoe.plone`

A Plone 6.2 site runs on ZOE with no change: on `<zoe>` in-process, or as a client of `zoe serve`. The package `zoe.plone`, from the extra `zoedb[plone]`, adds features that cut the conflicts of a busy site. Each feature is opt-in, except the ids of `portal_uidgenerator`.

| Feature | How it turns on | Store |
| --- | --- | --- |
| the ids of `portal_uidgenerator` from a sequence of the store | the wheel in the instance | `<zoe>` or `<zoeclient>` |
| the merge policy, from the Dexterity types | the profile `zoe.plone:default` | any: the store merges at the vote |
| the append-only workflow history | the behaviour `zoe.plone.history`, with the profile | any |
| one record for the properties of each member and group | the profile | any |
| the locks of edit forms in the store | the backend `locking` | `<zoe>` or `<zoeclient>` |
| queued indexing | the backend `indexing` | `<zoe>` or `<zoeclient>` |
| the registry in the store | the backend `registry`, then a move | `<zoe>` or `<zoeclient>` |
| the catalog searches from the store | the backend `catalog` | `<zoe>` or `<zoeclient>` with `native on` |
| one catalog write for a share or a transition of a folder | the backend `security` | `<zoe>` or `<zoeclient>` |
| the scales of images in the store | the backend `scales` | `<zoe>` or `<zoeclient>` with `native on` |
| the versions of an object from its history in the store | the backend `versioning`, then the profile `zoe.plone:versioning` | `<zoe>` or `<zoeclient>` with `native on` |
| a reindex of each object that Loupe changed | the backend `reindex` | `<zoe>` or `<zoeclient>` |
| the text index `ZoeTextIndex` | the backend `catalog`, then the profile `zoe.plone:text` | `<zoe>` or `<zoeclient>` with `native on`, a store that is not encrypted |
| the modes `vector` and `hybrid` of `@search`, with passages | the profile `zoe.plone:vectors`, after the text index | `<zoe>` or `<zoeclient>` with `native on`, and a provider |

A feature that needs `<zoe>` or `<zoeclient>` uses the sequences, the KV namespaces, the outbox or the derivations of the store. A stock `<zeoclient>` has neither, and there the feature keeps the stock behaviour of Plone.

After the import of the profile, every instance of the site needs the wheel. An instance without `zoedb` loads the classes of `zoe.plone` as broken objects (see [Uninstall](#uninstall)).

## Install

Install the wheel with the extra `plone` into the instance (see [Install](install.md)). Plone loads `zoe.plone` through `plone.autoinclude`, with no ZCML to add.

At the start, `zoe.plone` gives `portal_uidgenerator` its ids from a sequence of the store. Two editors who create content at the same time then do not conflict on that tool. The ids stay unique and above the ids that the stock tool gave.

## The profile `zoe.plone:default`

The profile has the title ZOE. Import it in each site, with the tab Import of `portal_setup`, or in a script that runs in the instance:

```python
setup = site.portal_setup
setup.runAllImportStepsFromProfile("profile-zoe.plone:default")
```

The profile does three things:

1. It writes the merge policy of the site into the store.
2. It moves the workflow history of each object whose type has the behaviour `zoe.plone.history`.
3. It moves the properties of each member and group into one record for each principal. Two logins of one member then merge: each time field takes the newer value.

### The merge policy

When two transactions change one object, ZODB raises a `ConflictError`, and Zope retries the request. The merge policy tells the store how to merge two changes of one object at the vote, so neither request retries. The policy is the object `root['zoe.merge_policy']` of the store. The server and the in-process storage both read it.

The import step derives one entry for the class of each Dexterity type:

- the class merges field by field: two changes of different fields merge;
- two changes of one field conflict, except `modification_date`, which takes the newer value;
- the fields of an `@invariant` form one group, and both sides must agree on each field of the group;
- a class with an `@invariant` whose group would be empty never merges.

The derived entries start in shadow mode: the store computes each merge and records it, but the conflict ends as it ends without the merge. So you can check the merges before they change data. Two classes start on: the `Folder` of plone.app.contenttypes and the Plone site. With them, two creations in one folder do not conflict on the folder.

To read the merges of shadow mode, give the store a resolution log: the key `resolution-log` of `<zoe>`, or `--resolution-log` of `zoe serve`. Each line is one JSON object. The metric `zoe_structural_merges_total` of the server counts them too (see [Monitoring](monitoring.md)).

To switch a class on, add the file `zoe-merge-policy.json` to a profile of your add-on, and import that profile:

```json
{
  "classes": {
    "my.addon.content.Report": {"tier2": "on"}
  }
}
```

The class name is the `__module__` and the `__qualname__` of the class. An override cannot unblock a class that never merges. A change of a Dexterity type derives the policy again. [Python API](../reference/python-api.md#zoeplone) lists the modules of `zoe.plone`.

### The append-only workflow history

Two transitions of one object from one snapshot conflict in stock Plone. Give a type the behaviour `zoe.plone.history`, "Append-only workflow history", then import the profile again. Its objects then keep their workflow history in a class whose transitions merge. Two transitions from one snapshot both commit when the first one to commit keeps the state, such as a comment. Two changes of state from one state still conflict.

## The backends

Turn a backend on in each instance, with the variable `ZOE_PLONE_BACKENDS` in `zope.conf`:

```xml
<environment>
  ZOE_PLONE_BACKENDS locking,indexing
</environment>
```

With plone.recipe.zope2instance, set `environment-vars = ZOE_PLONE_BACKENDS locking,indexing`. You can also include the ZCML file of a backend in your add-on: `zoe.plone:locking.zcml`, `zoe.plone:indexing.zcml`, `zoe.plone:registry.zcml`, `zoe.plone:catalog.zcml`, `zoe.plone:security.zcml`, `zoe.plone:scales.zcml`, `zoe.plone:versioning.zcml` or `zoe.plone:reindex.zcml`. An unknown name stops the start with `ValueError`.

| Backend | What it does |
| --- | --- |
| `locking` | The lock of an edit form goes to an ephemeral namespace of the store, with its time to live. Opening an edit form then writes no object. The lock of a checkout (plone.app.iterate) stays on the object, as in stock Plone. |
| `indexing` | A save writes its catalog operations to a queue in the store, and writes no object of the catalog. One indexer for each site applies the queue. |
| `registry` | `zoe.plone.registry.move(site.portal_registry)` moves the records of the registry to a namespace of the store. A write of the registry then writes only the records that change. |
| `catalog` | The store keeps a mirror of the catalog of each site in memory, and answers the searches from it. The text index and the vectors need this backend. |
| `security` | A share or a transition of a folder writes the catalog entry of the folder, and not the entry of each object below it. |
| `scales` | The scales of images are derivations of the store, beside the records of their objects. A page with images and a GET of a scale then write no object. |
| `versioning` | With the profile `zoe.plone:versioning` on a site, the versions of an object are records of the object in the store, in place of the copies of CMFEditions. A save of a version then writes no record of its own. |
| `reindex` | A commit of Loupe puts each object that it writes in a queue of the store. A thread of each instance reindexes the objects in the catalog of their site within seconds. |

### The locking backend

You can turn `locking` on and off while checkouts are open.

- The lock of a checkout, and each other lock whose type is not stealable, stays on its object. It is in each backup and each copy, and it counts with and without the backend.
- A lock that an object holds from before the backend counts until it ends. The unlock removes it from the object.
- An object can hold a lock itself and have one in the namespace. Then the lock on the object counts, and its unlock removes both.
- After you turn the backend off, the locks of the open edit forms do not count.

### Queued indexing

With `indexing`, each Zope process starts a thread for each of its databases. The thread applies the queue of each site whose catalog is in that database. One process holds the lease of a site at a time. A commit wakes the thread. A save shows in the navigation, the folder views, the collections, the searches and `uuidToObject` after its batch. A page that reads the object shows the save at once. The user who saved waits for the batch at the next request, at most 2 seconds, so that user sees the save.

A listing or a search never waits for the batch to hide an item. When an item is deleted, or a user may not view it any more, the listings and the searches of that user leave it out from the commit of the save on. An unrestricted search of an add-on gives the entries of the catalog as they are.

The session cookie `zoe.indexing` tells that request what to wait for. It holds the oid of the catalog, the key of the last operation, the name of the database and the path of the site, and no data of the user. It has the attributes `HttpOnly` and `SameSite=Lax`, and the next request expires it.

In the Plone end-to-end benchmark on the small fixture, at 4 and 16 users, each edit succeeded at its first attempt, against 80 to 85 % on ZEO. The indexer applied each operation within 0.53 seconds of its save.

`@@zoe-indexing` on a site, for a Manager, gives the status of the queue as JSON:

| Field | Meaning |
| --- | --- |
| `pending` | the operations in the queue, with those that wait for their next try |
| `oldest_age` | the age of the oldest operation, in seconds |
| `failed` | the operations that failed 5 times. They stay in a namespace of their own until you put them back. |
| `lease` | true when a process applies the queue |
| `delays` | the count, p50, p95 and maximum of the delays of the operations that this process applied. With the form value `since`, a time in seconds since the Unix epoch, only those of the batches that committed at or after it. |

An operation that fails, for example because a service that an indexer calls does not answer, waits before its next try: 2, 8, 32, then 128 seconds. The other operations do not wait for it. After 5 failures it leaves the queue with an ERROR event, and the catalog keeps the old values of the object. When the cause is gone, put the failed operations of a site back into its queue. Run this in a script of the instance, and commit:

```python
import transaction
from zoe.plone import indexing

indexing.retry_failed(site)
transaction.commit()
```

`retry_failed` returns the number of operations that it put back.

A direct call of the catalog, such as `clearFindAndRebuild` or an upgrade step, still writes the catalog in its own transaction. Code that changes an object and searches the catalog in the same transaction does not find the change.

Two acts leave the catalog out of date:

- An undo of a save changes neither the catalog nor the queue. Reindex the objects of the undone transaction.
- A copy through the ZODB iterator, or to a `Data.fs`, leaves the queue out. When the queue was not empty, rebuild the catalog of the copy. `zoe backup` and `zoe restore` keep the queue.

A site can hold a mount point of another database. While that database gives no object, the catalog keeps the entries of the mounted folder and of the objects below it. Their operations fail and are tried again, and after 5 failures they count in `failed`. The indexer applies the other operations of the site.

### The registry backend

`registry` only allows the move. Run the move in a script of the instance, and commit:

```python
import transaction
from zoe.plone import registry

registry.move(site.portal_registry)
transaction.commit()
```

`registry.move_back(site.portal_registry)` and a commit give the records back to the registry, with nothing lost. Move the registry back before you leave ZOE, before you install an older `zoedb`, before you copy the site, and before you delete it. A `Data.fs`, a zexp and a copy of the site do not hold the records.

- `move`, `copy_rows` and `reset` need the backend in the process of the script. `move_back`, and each read and write of a moved registry, do not.
- An undo does not change the moved records. Never undo a `move_back`: each request then raises `Unsupported`, until you undo that undo. After the undo of a move, move the registry again. Do not undo the undo: it loses the writes between the two.
- `zoe backup` and `zoe restore` keep the moved records. A pack never removes them, also after a delete of the site.
- For a copy that lost its records, see [Troubleshooting](troubleshooting.md#unsupported-on-each-request-from-the-registry).

### The catalog backend

With `catalog`, the process that holds the store keeps a mirror of the catalog of each site in memory: the instance with `<zoe>`, or `zoe serve` for its clients. The mirror answers the searches with the hits, the order and the counts of the stock search. Turn it on for a site whose searches and listings are slow, and before the text index or the vectors.

- Name `catalog` in `ZOE_PLONE_BACKENDS` of each instance. The backend registers the catalog of each site in the store, and changes nothing in the catalog itself. An instance without the backend keeps the stock search.
- The mirror builds in the background after each open of the store. Until it is ready, the stock search answers. On a server, the metric `zoe_catalog_mirror_ready` is 1 once it is ready.
- The mirror serves the field, keyword, date, date range, boolean, UUID and path indexes of Plone, `ZoeSecurityIndex` and `ZoeTextIndex`, and a listing in the order of a folder. The stock search answers a query on another index, such as a ZCTextIndex or an index of an add-on.
- The mirror of a stock catalog of 1,000,000 entries takes about 1.1 GB. `catalog-memory` bounds the mirrors of a store, 2 GiB by default (see [zope.conf sections](../reference/zope-conf.md) and [The zoe command](../reference/cli.md#zoe-serve)).
- To check the mirror on your site first, set `ZOE_PLONE_CATALOG_MODE compare` beside `ZOE_PLONE_BACKENDS`. Each search then also runs the stock search and returns its result, and the logger `zoe.plone.catalog` logs each difference at ERROR. Each search costs both. Remove the variable to use the mirror.
- On a stock `<zeoclient>`, with `native false` and on a `DemoStorage`, the searches stay stock.

To go back, first import `zoe.plone:text-uninstall` on each site with a `ZoeTextIndex`. Then call `zoe.plone.catalog.uninstall()` once, in a script of an instance that has the backend. It removes the registrations, in transactions of its own, and raises `Unsupported` while a site holds a `ZoeTextIndex`. Then take `catalog` out of every instance before it restarts: an instance that starts with the backend registers the catalogs again.

### The security backend

The catalog of Plone keeps, for each object, who can see it. After a share or a transition of a folder, stock Plone writes the entry of each object below the folder. With `security`, the index `allowedRolesAndUsers` is a `ZoeSecurityIndex`: it keeps what each object holds itself, and a search takes the inherited roles from the containers. So a share or a transition of a folder writes the entry of the folder alone. Turn it on for a site whose editors share or publish folders with many objects.

- Name `security` in `ZOE_PLONE_BACKENDS` of each instance. An instance without it gives right results, but writes each entry below the folder. Each instance needs the wheel: without it, the catalog does not load.
- At the first start, a thread puts the index into the catalog of each site, in one transaction for each site that indexes every entry again. Until it commits, Plone works as before. A new site gets the index when it is created.
- Make the first start and the way back (below) at a quiet time. A request that adds, deletes or reindexes an object during the transaction of a site, and commits after it, gets a `ConflictError`, and Zope runs it again. No change is lost. A script that Zope does not run again fails with the `ConflictError`: run it again. For each of these conflicts, the log gives `Unexpected error while trying to resolve conflict on <class 'BTrees.Length.Length'>` with a traceback, at the level ERROR.
- A change of the index that commits first makes the transaction start again, at most 5 times. Then the logger `zoe.plone.security` gives `security index: the index of … did not change`, and the site keeps the index that it has. For the first start, restart one instance; for the way back, run the script again.
- Use it with the backend `catalog`: the mirror then takes the inherited roles in memory. Without a mirror, a search takes them in Python, and is slower than with the stock index.
- An add-on that changes the roles or the permissions of the objects below a folder must reindex each object that it changes. A `reindexObjectSecurity` of the folder alone does not reach them.
- On a stock `<zeoclient>` and on a read-only store, the backend puts no index in.

To go back, call `zoe.plone.security.uninstall()` once, in a script of an instance that has the backend. It puts the stock index back into each catalog and indexes every entry again, in transactions of its own. When a record of a site does not load, or an index does not change, it does the other sites, then raises `StorageError` with the names of what is left: repair the store, then call it again in the same process. Then take `security` out of every instance before it restarts: an instance that starts with the backend puts the index in again. Do this before you remove `zoedb`: without the class of the index, the catalog does not load, and every search fails.

### The scales backend

Stock Plone writes on a GET of a page with images: the information of each new scale goes into an annotation of the object, and the first request of a scale writes the scale as a blob. With `scales`, the store keeps each scale as a derivation of the record of its object (see [Derivations](../spec/technical-specification.md#derivations-f34-adr-0064)). The URLs of the scales stay the URLs of stock Plone.

- A transaction that saves objects with an image stages one message in the outbox of the store. The message names the objects. One thread of the cluster, the worker, reads the messages and makes the scales of the allowed sizes of the site, `plone.allowed_sizes`, before the first visitor asks for them. Each Zope process runs a worker, and the one that holds the lease works.
- A message holds at most 1 MiB: about 9,000 objects whose paths have 100 bytes. An import of more images in one transaction still commits. The message then names the first objects only, and the log of `zoe.plone.scales` gives the number of the others at the level INFO.
- A scale that the worker did not make yet is made at its first GET, and the store keeps it. When the store does not take it, the GET still answers, the log of `zoe.plone.scales` gives a warning, and a later GET makes the scale again. A read-only store takes no scale.
- After an edit of the image, the page names new scales. The URL of an old scale, in a page that a cache kept, still answers for one day.
- A `DemoStorage` keeps no derivation. There, and on a stock `<zeoclient>`, the scales work as in stock Plone. A fork keeps derivations: it reads the scales of its base and keeps its own.

To go back, take `scales` out of `ZOE_PLONE_BACKENDS` of every instance, and restart them. A page that renders then makes its scales again, as in stock Plone. But stock Plone does not know the scales that the catalog names: their URLs answer 404 in the listings, in the REST API and in the pages that a cache kept. So run this step on each site, in a script of one instance, when no instance has the backend, and before you remove the wheel:

```python
from zoe.plone import scales

scales.update_image_scales(site)
```

It computes the metadata `image_scales` of the catalog again for each object with an image, which writes the annotation that stock Plone needs for these URLs. It reindexes nothing, and commits for each 100 entries of the catalog. After a stop, run it again: it writes only what is left. The log gives the path of each object that it cannot read. A URL that the catalog does not name, such as that of an old image in a kept page, stays 404 until the page renders again.

`zoe.plone.scales.uninstall()` gives the stock scales back in one process that runs. `uninstall(drop=True)` also removes the scales from the store; else the pack removes them with the records of their objects. The consumer `zoe.plone.scales` of the outbox stays in the store. When it did not read every message, the store drops it after [`outbox-max-age`](../reference/zope-conf.md), and removes the messages.

### The versioning backend

With `versioning` in each instance, import the profile `zoe.plone:versioning`, "ZOE versioning", on the site. The tools `portal_repository` and `portal_archivist` of the site then take the versions of an object from the history of its records in the store (ADR 0069). The history view, the compare view, a revert and `@history` of plone.restapi work as with CMFEditions.

- A save writes a mark of the version into the object. The record that the commit writes is the version, so a save of a version writes no other record. Two saves of different fields of one Document at the same time both commit when the merge policy of the site has the class of the Document on (see [The merge policy](#the-merge-policy)) and queued indexing is on. In shadow mode, one of them retries. Without queued indexing, both saves change the entry of the Document in the catalog, and one of them retries.
- A pack keeps the records of each version and of the objects that it owns, such as its blobs, at most 1,000 of them. A retrieve after a pack gives the version as it was.
- The purge policy of `portal_purgepolicy` purges the old versions. A purged version keeps its number. The next pack removes its records.
- A delete of an object releases the records of its versions: the next pack removes them.
- Two saves of one object in one transaction make one version. A save without a comment of an object that did not change since its last version makes no version.
- On a site with versions of CMFEditions, the history shows those versions first, then the new ones.
- An instance that holds a tool in its cache at the import can keep the stock class until the tool leaves its cache. Restart each instance after the import.
- A new import of the toolset step of the profile of CMFEditions gives the site new stock tools. Import `zoe.plone:versioning` again after it.
- The import refuses a storage that cannot keep the records of the versions through a pack: a `<zeoclient>` of ZEO and `zoe.zeo.ClientStorage` with `native false`. Use `zoe.Storage` or `zoe.zeo.ClientStorage` with the native client. A `DemoStorage` and a fork of the test layers are accepted with a warning: their writes never reach the base. A fork folder that `<zoe>` opens gives no warning. A fork keeps no mark of a version, so a pack of the fork can remove an old version.

The import step of `zoe.plone:uninstall` gives the stock tools back. The versions of the backend then do not show in the history. Their records stay in the store until `zoe pack --keep=false`.

### The reindex backend

Loupe writes records, not the catalog (see [Loupe](loupe.md)). With `reindex`, each instance writes a marker in the durable namespace `zoe.plone.reindex` of the store, with the paths of its sites. While the store holds the marker, each commit of Loupe, an undo and a create, delete, move or copy included, puts the oid of each object that it writes in that namespace, in the transaction of the commit. When the commit changes the local roles or a permission of an object, it also puts a second key for the object there. The commit dialog of Loupe says whether the store holds the marker.

- Each instance runs the thread `zoe.plone.reindex`. Every 2 seconds, it reads the queue. For each object, in a transaction of its own, it finds the site whose catalog holds the UID of the object at the path of the object, calls `reindexObject` with every index of that catalog, removes the oid from the queue, and commits. For a second key, it calls `reindexObjectSecurity` in the same way, so the objects below get their new rights in the catalog. A Loupe edit shows in the searches of the site within seconds, and no request does the work. The transactions of the thread have the note `zoe.plone: reindex queue`.
- The thread looks for the sites, and writes the marker again when they changed, at its start and then every 60 seconds. When an object is in no site that the thread knows, the thread looks for the sites again at once, at most once a pass, so the objects of a new site are reindexed.
- The reindex keeps the modification date of the object. Set `ZOE_PLONE_REINDEX_EVENT=1` in the environment of the instances to also send `ObjectModifiedEvent` before each `reindexObject`, so the subscribers of the site run as for a save. In Plone, `reindexOnModify` of plone.dexterity then reindexes every index and sets the modification date of the object. When a commit of the thread meets a conflict, the next pass sends the event again, so a subscriber that sends mail or writes a log entry runs twice.
- The queue reindexes an object at its path. Of the objects below it, it reindexes only the rights. It does not catalog a new object, uncatalog a deleted or moved object, or reindex the content object of a changed sub-object, such as a bucket of its annotations: the thread removes these oids and logs a WARNING on the logger `zoe.plone.reindex`. A moved object that a traversal of its old path still finds, through acquisition, goes the same way. Reindex these objects by hand.
- An edit of the object that commits during its reindex makes the commit of the thread fail with a conflict, also when the object is in another database than its catalog. The oid stays in the queue, and the next pass reindexes the edit.
- A reindex that fails stays in the queue. The thread tries it again after a pause that doubles at each failure, up to 5 minutes, and reads the other oids in the meantime. The log gives the error with its traceback once, at the level ERROR, then the count of failures at the level WARNING. The pauses do not survive a restart. Two instances can reindex an object twice; the result is the same.
- A store with no site gets no marker, and a `DemoStorage` has no namespaces. There, Loupe puts nothing in a queue.

`zoe.plone.reindex.uninstall()` stops the thread of the process and removes the marker from the stores of the root database, so Loupe stops putting oids in the queue. It also removes the marker in a process where the backend is not installed. The oids in the queue wait: an instance with the backend writes the marker again at its next look for the sites, and reindexes them. So, to turn the queue off:

1. Take `reindex` out of `ZOE_PLONE_BACKENDS`, and the ZCML file `reindex.zcml` out of the add-ons, in the configuration of every instance.
2. Restart every instance.
3. Call `uninstall()` once, for example in a script that an instance runs:

   ```console
   $ bin/instance run remove_marker.py
   ```

   where `remove_marker.py` holds:

   ```python
   from zoe.plone import reindex

   reindex.uninstall()
   ```

### The text index

`ZoeTextIndex` answers the text searches of `SearchableText`, `Title` and `Description` from the native text index of the store, with stemming in the language of the site, accent folding, phrases, prefixes and the boosts `Title^3` and `Description^1.5`. A save writes the texts of the object as text deltas, and no tree of a text index. It needs the backend `catalog` in each instance (`ZOE_PLONE_BACKENDS catalog`), and `zoe.Storage` or `zoe.zeo.ClientStorage` with `native on`. On a stock ZEO client or FileStorage, each save and each search of the index fails with `Unsupported`.

Import the profile `zoe.plone:text`, "ZOE text index", on each site. It fills new `ZoeTextIndex` indexes in batches of 1,000 objects, one commit each, while the ZCTextIndex indexes serve, then puts them in their places in the last commit. When the import fails halfway, for example with a `ConflictError`, import the profile again: it finishes the work, and no document is lost. To back out instead, import `zoe.plone:text-uninstall`: it drops the work of the failed import. Import the profile at a quiet time: a save whose transaction began before the first batch commit keeps the text of the batch until its next save. Else reindex the three indexes after the import. It refuses an instance without the backend `catalog` and a storage without text, and changes nothing. The query syntax stays that of ZCTextIndex: `AND`, `OR`, `NOT`, quoted phrases, `*` and `?`. The search form of Plone puts `*` after the last word, so `running` finds the words of the stem `run`, such as `runs`, and the words that start with `running`, but not `runway`. The stem keeps its relevance score: a document that holds `running` or `runs` ranks above a document that holds only a longer word that starts with `running`. Those longer words get the same score in each document that holds one, so their hits rank by the fields that hold them only. The enhanced mode drops the stop words of the language: `the` alone finds nothing.

The import skips an object whose record or blob file cannot be read, for example a blob record whose file is missing from the blob directory: its indexing raises `POSKeyError`. A skipped object gets no text in the new indexes, so a text search does not find it. Each skip logs a WARNING on the logger `zoe.plone.textindex`, with the path of the object, its oid and the oid of the missing record. At the end, the import logs the count of the skipped objects and their first 10 paths. To find the list, search the event log of the instance for `zoe.plone:text: skipped`. Repair the objects, then reindex them. Any other exception still stops the import. `zoe.plone:text-uninstall` does the same, and logs `zoe.plone:text-uninstall: skipped`.

The enhanced mode does not split CJK, Thai or Hangul text as the splitter of Plone does, so a search of such text finds nothing. A site with such content keeps ZCTextIndex, or uses the mode `compat`, which splits it as the splitter of Plone does. An index that `catalog.xml` adds gets the languages of its `language` extra, such as `<extra name="language" value="en" />`; without it, the index has no stemmer and no stop words.

The mode `compat` gives the results of ZCTextIndex with the lexicon `plone_lexicon` of Plone 6.2: the same hits, the same order, the same counts and the same scores, also at an old snapshot and in a transaction that changed texts. Use it when the tests of a site pin the ranking of ZCTextIndex, or for CJK, Thai or Hangul text. It has no stemming, no stop words, no boost and no fuzzy matching. To install the text index in this mode, run `zoe.plone.textindex.install_text(site.portal_setup, mode="compat")` and commit. To switch an installed index, call `setSettings(mode="compat")` on it and commit: the store rebuilds its text index from the texts that it holds, and the site needs no reindex.

`@search` of plone.restapi works on a `ZoeTextIndex`: `zoe.plone` gives it the query parser that plone.restapi registers for ZCTextIndex. `getEntryForObject` gives the words of the text that the transaction staged for the object, else the words of the committed text. An unindex in the transaction gives no words.

The suites of Plone and plone.restapi pass with `ZoeTextIndex` in the mode `compat` (`just plone zoe catalog text`), except the 3 tests `test{SearchableText,Description,Title}IsZCTextIndex` of `Products.CMFPlone.tests.testCatalogTool`. They check that the class name of the index is `ZCTextIndex`.

To go back, import the profile `zoe.plone:text-uninstall`. It fills ZCTextIndex indexes of the type `Okapi BM25 Rank` while the `ZoeTextIndex` indexes serve, then puts them in their places. It also resumes after a failure halfway when you import it again. The backend `catalog` refuses its uninstall while a site holds a `ZoeTextIndex`.

### A site inside a folder

The backend `catalog` registers the catalog of each site in the store. The store answers the searches of a registered catalog only. A start of an instance finds the sites at the top of the Zope root, and at or just below each mount point. It does not search the folders for a site such as `/folder/site`. Such a site is registered:

- when it is created in an instance with the backend `catalog`;
- when you import the profile `zoe.plone:text` on it.

The registration then stays at each start. A site inside a folder without a registration runs its searches in Python. If it holds a `ZoeTextIndex`, each text search raises `Unavailable`: import `zoe.plone:text` again on the site to register it. The backends `security`, `indexing` and `reindex` find a site inside a folder through its registration.

The delete of a site removes its registration. When an instance without the backend `catalog` deletes the site, the registration stays until the first start after a pack with garbage collection.

### A site that does not load

An error of the store can hide a site: a record that does not load, of an object at the top of the Zope root, of the catalog or of a container on the path to the site, or a mount point whose database gives no object. The other sites work. The logger `zoe.plone.sites` names what the search does not reach, once, at the level WARNING. Repair the store, or bring the database back (see [Verify a store](verify-repair.md#verify-a-store)). Until then:

- `catalog` keeps the registration of the site, and registers the other sites. A site without a registration gets it at a later start.
- `indexing` applies the queues of the other sites. A later look for the sites finds the site. A save fails when the catalog of its site is behind a mount point that gives no object, as it does without the backend.
- `security` puts the index into the other catalogs. The site gets the index at a later start.
- `reindex` keeps the paths of the marker, and keeps each oid that is in no site that loads, because the object can be in the hidden site. The thread tries these oids again. It removes the oid of an object without a UID, which no catalog can hold.

A registration whose catalog has no record in the store hides nothing: the site is gone, and the next start of an instance with `catalog` removes the registration. But `reindex` takes a site that it knows, and whose catalog has no record, as hidden.

### The vectors and `@search`

With the text index in place, a site can also search by meaning: the store cuts the texts of `SearchableText` into passages, embeds them with the provider of the store, and `@search` of plone.restapi ranks by the vectors, or fuses them with the text search. It needs everything that the text index needs, a `ZoeTextIndex` for `SearchableText` (the profile `zoe.plone:text`), a store that is not encrypted, and a provider in the stanza of the store: `embed-provider`, with `embed-model` (see [Install](install.md)). Without a provider, the store embeds nothing, and the modes `vector` and `hybrid` cannot answer.

Import the profile `zoe.plone:vectors`, "ZOE vectors", on the site. It writes the policy of the vectors of `portal_catalog` into the store, and adds a browser layer for `@search`. The policy of the profile names the model id `multilingual-107m`, the index `SearchableText`, passages of 1,000 characters with an overlap of 200, and vectors in `f16`. The model id must be the `embed-model` of the provider. For another model, or other passages, put a file `zoe-vectors.json` in the profile of the site, and import that profile after `zoe.plone:vectors`:

```json
{
  "models": ["multilingual-107m"],
  "size": 1000,
  "overlap": 200,
  "types": {"File": {"size": 2000}, "Image": null}
}
```

`models` holds 1 to 4 model ids, and the first one answers the queries. `indexes` lists the text indexes that give passages (`["SearchableText"]` by default), and `encoding` is `f32`, `f16` (the default) or `i8`. `types` gives the passages of a `portal_type` their own size and overlap, or none with `null`. The import refuses an instance without the backend `catalog`, a storage without text, an encrypted store and a catalog without a `ZoeTextIndex` for each index of the policy, and changes nothing. A key that the policy does not know, or a value out of its range, fails the import with `ValueError`. After the import, the store embeds the texts of the site in the background: `zoe_vectors_lag_tids` falls to 0 when it is done.

`@search` then takes two more parameters. A request with neither keeps the stock behaviour and response.

- `mode`: `bm25` (the default) is the text search of the stock service; `vector` ranks the content by the vectors of its passages against the text of `SearchableText`, and needs no word of the query in the text; `hybrid` fuses the text search and the vectors by reciprocal rank. `vector` and `hybrid` need `SearchableText`.
- `return=passages`: each item gets `passages`, at most 3, the parts of its text that answer the query best, each with `text`, `index`, and `start` and `end`, the byte offsets of the part in the UTF-8 text. A passage is a part of the indexed text: it can hold the text of a field that a read permission hides on the view of the content. `@search` gives it to each user who finds the item, also to an anonymous user. When `SearchableText` holds such a field, leave the field out of `SearchableText`, or do not import the profile `zoe.plone:vectors`, which `return=passages` needs.

```console
$ curl -H 'Accept: application/json' 'https://zoe.example.org/Plone/@search?SearchableText=garden+tools&mode=hybrid&return=passages'
```

The response adds `mode` and `pending`, the count of texts that the store has not embedded yet. In the mode `vector`, each item gets `score`, the cosine of its best passage times 10^6. When the mode `hybrid` cannot use the vectors, the response holds the hits of the text search and `degraded` with the reason, for example `unavailable`. So does the mode `bm25` with `return=passages` when the store cannot give the passages. In the mode `vector`, the same failure answers 503. `@search` shows each user only what `searchResults` gives that user: the permissions, the local roles and the publication dates filter the content before the ranking, in every mode.

To go back, import `zoe.plone:vectors-uninstall`. It removes the policy and the browser layer: the store removes the vectors of the catalog, and `@search` is the stock service again.

### The repair of a damaged catalog

With the backend `catalog`, the store mirrors the catalog of each site and answers its searches. The mirror never guesses a value: it refuses a catalog whose `uids` is not the inverse of `paths`, and an index that names a rid outside `paths`. The searches then take the Python path, with the stock results. The store logs `the catalog 0x… gets no mirror`, and `zoe.plone` logs a warning that names `@@zoe-catalog-repair`. A crash during an indexing, or an old bug of an add-on, can leave such damage. The repair finds four kinds:

| Kind | Key of the report | What the catalog holds |
| --- | --- | --- |
| a path catalogued twice | `duplicates`, `stale_uids`, `orphan_data` | two rids of `paths` for one path, `uids` names one of them; or an entry of `uids` whose rid does not map back to it; or a row of `data` outside `paths` |
| a ghost rid | `ghosts` | a rid in the reverse map of an index, but not in `paths` |
| a UUIDIndex without its forward entry | `uuid_entries` | a rid whose UUID `_index` does not map back to it, or a `_length` of the index that differs from `len(_index)` |
| a half-catalogued row | `half_catalogued` | a rid of `paths` without an entry in `portal_type`, `path`, `allowedRolesAndUsers` or `effectiveRange` |

The report also gives the `Length` of the catalog against `len(data)`.

Make a backup of the store first (see [Backup and restore](backup-restore.md)). Then, as a Manager, open `@@zoe-catalog-repair` on the site: a GET gives the dry run as JSON, with the count of each kind and its first 20 rids and paths, and writes nothing. A POST with `repair=1` and the token of plone.protect (`_authenticator`) repairs the catalog, commits, and gives the report: for each kind, `found` and `repaired`, then `unrepaired`, each rid that the repair left with the reason, and `mirror`. The repair removes each extra rid and each ghost rid from the indexes, puts back each missing forward entry of a UUIDIndex, catalogs each half-catalogued object again, or uncatalogs it when the object is gone, and sets the `Length`. It loads only the objects of the half-catalogued rows. An object that does not load is not gone: its row stays, and `unrepaired` gives the error. Repair the store, or bring the database of its mount point back, then run the repair again.

On a large site, or from cron, run the repair in a script of the instance (`bin/instance run repair.py`), first with `dry_run=True`:

```python
import json, transaction
from zoe.plone.catalog_repair import repair
print(json.dumps(repair(app.Plone.portal_catalog, dry_run=False), indent=2)); transaction.commit()
```

Replace `Plone` with the id of the site. Outside a request, the repair makes one with the browser layers of the site, so the indexers that look up a view work.

When the mirror builds again: `mirror` is `next_open` when the repair changed `paths` or `uids`. The store refused that catalog, and a refused catalog builds again only at the next open of the store: restart the instance that opens the store with `<zoe>`, or `zoe serve` for the clients of a server. `mirror` is `commit` for the other kinds: the mirror reads the commit, and an index that it refused builds again in the background, with no restart.

## Test layers on forks

The test layers of plone.app.testing stack a `DemoStorage` for each layer and for each functional test. On ZOE, they can stack forks instead (see [Forks](forks.md)). A fork is a ZOE store: in the tests, the backends of `zoe.plone`, `ZoeTextIndex` and the scales then write the store, as in the site. A fork takes about the time of a `DemoStorage`, and about 2 MB of disk while it is open.

To move the layers of a site to forks, put the layer of `zoe.plone.testing` under them, with the forks on, in the initialization of the test runner. With zc.recipe.testrunner:

```ini
[test]
recipe = zc.recipe.testrunner
eggs =
    my.site [test]
    zoedb [plone]
initialization =
    import zoe.plone.testing
    zoe.plone.testing.install(forks=True)
```

You can also keep `install()` and set `ZOE_PLONE_FORKS=1` in the environment of the run. The layers of the site do not change: each call of `plone.testing.zodb.stackDemoStorage` over a ZOE storage or a fork gives a database on a new fork. A layer that makes a `DemoStorage` itself keeps it. Over a fork, that `DemoStorage` works as over a ZOE storage.

- Each fork lives in a folder under `zoe-forks-UID` in the temporary directory, and syncs no file. The close of its database removes the folder. The layers close it in their tear-down.
- A test process that dies leaves its forks. The first fork of the next run removes them.
- A fork reads the layer below it as of the time that the fork was made. A commit in the layer below after that time does not show in the fork.
- A fork supports undo, and a stacked `DemoStorage` does not. On forks, `undoLog` and `undoInfo` give the transactions of the layers below, so a test that reads them gets them, with the keys of FileStorage, `size` included.
- On a fork, the first text search, and the first search with the backend `catalog`, build the text index and the catalog mirror of the fork. For the few documents of a test site, this takes a short time.
- `install(zeo="host:port")` puts a client of `zoe serve` under the layers. A fork needs the store in the process, so these layers keep `DemoStorage`s.
- To go back to `DemoStorage`s, remove the argument or the variable.

## Uninstall

A client without `zoedb` cannot read the classes of `zoe.plone`. It loads the properties of the members and groups, and the workflow histories of the types with the behaviour, as broken objects. So remove `zoe.plone` in this order:

1. On each site, move each registry back with `registry.move_back`, and commit. With the vectors, import the profile `zoe.plone:vectors-uninstall`. With `ZoeTextIndex`, import the profile `zoe.plone:text-uninstall`. Then, with the backends `security` and `catalog`, call `zoe.plone.security.uninstall()` and `zoe.plone.catalog.uninstall()` once, in a script of one instance (see [The security backend](#the-security-backend) and [The catalog backend](#the-catalog-backend)). The profile `zoe.plone:uninstall` does not do it.
2. With `indexing`, let the indexer empty the queue: `pending` of `@@zoe-indexing` is 0.
3. On each site, import the profile `zoe.plone:uninstall`, "ZOE (uninstall)". It removes the behaviour from the types, gives each workflow history back as a `PersistentMapping`, gives the properties back as dicts, gives the stock tools of CMFEditions back to a site with `zoe.plone:versioning`, and switches off the merges that the profile turned on.
4. Pack the store with garbage collection, at a time after the uninstall (see [Pack](pack.md)). The pack removes the old records of the classes of `zoe.plone`.
5. Remove the backends from `ZOE_PLONE_BACKENDS`, and restart the instances. With `scales`, then call `zoe.plone.scales.update_image_scales(site)` for each site, in a script of one instance (see [The scales backend](#the-scales-backend)). Then remove the wheel.

`zoe convert --to-data-fs` checks a part of these steps. It refuses a store that still holds a moved registry, or a current record of a class of `zoe.plone`: the properties, the workflow histories, the versioning tools, a `ZoeSecurityIndex` or a `ZoeTextIndex`. It writes nothing, and its message names the way back of each class (see [Convert](convert.md#guards)).

A copy of the store to a `Data.fs` leaves out the KV namespaces. So it leaves out the queue of queued indexing and the locks of edit forms. An empty queue loses nothing. The lock of an edit form lives for minutes. The lock of an open checkout is on the object, so the copy holds it.
