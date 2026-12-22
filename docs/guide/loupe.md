# Loupe

Loupe is a desktop window that inspects a ZOE store. It opens a store folder read-only, or connects to a running `zoe serve`. It shows each object with its class, its state and its history, the difference between two revisions, where the space of the store goes, and which classes the GET requests wrote. Connected to a server, it also shows the commits as they come. In expert mode, it also changes the value of an object, reverts an object to an earlier revision, creates, deletes, moves or copies an object, or undoes a transaction. The screens are the same for a folder and for a server. On a store folder, the operations screen also runs the tools of ZOE: the integrity check, the scrub, the pack, the backups, a fork, the rename of classes and the export. On a server, it shows the connected clients, the lock table and the maintenance mode, and packs, drains and resumes.

No package of Loupe is published yet. You build and run it from the source, on Linux.

## Run Loupe

The tools of Loupe are in the `loupe` profile of the shell, not in the default shell (see [Install](install.md#get-the-source-and-the-shell)):

```sh
devenv --profile loupe shell -- just loupe
```

The recipe builds a release app into `target/loupe` and starts it. The recipes of Loupe need Linux: on macOS, the profile gives only the Tauri command line.

## Open a store

The buttons "Store folder" and "Server" pick the source.

Type the path of a store folder in the field "Store folder" and press "Open", or press "Browse". Loupe holds the lock of the store while the folder is open. So stop the Zope instance or the server first, or open a copy of the store: a restore of a backup is one (see [Back up and restore](backup-restore.md)). To look at a store that a server serves, connect to the server instead.

Outside expert mode, Loupe changes no byte of a store that was closed cleanly. It keeps its index of inbound references in the directory `loupe-index` of the store folder (see [The object browser](#the-object-browser)). A store that a writer left open gets a repair at the open, and the window says so: `<path>: the store was not closed cleanly: repaired the store` (see [Verify and repair](verify-repair.md#a-store-that-was-not-closed-cleanly)).

## Connect to a server

Press "Server", then fill in the dialog, as the `<zoeclient>` section takes these settings (see [TLS](clients.md#tls) in "Connect clients"):

- "Address": `HOST:PORT`, or the path of a unix domain socket;
- "Storage": the name of the storage, `1` by default;
- "Admin address": `HOST:PORT` of the admin port of the server (`--admin-listen`, see [The admin port](monitoring.md#the-admin-port)), for the live tail, the lock table in the commit dialog, the plan dialog and the dialog of an undo, and the operations screen. Leave it empty for none of them;
- "TLS": for a server with TLS. Then give the paths of the PEM files: the client certificate, its key when the certificate file does not hold it, and the CA certificates that the server certificate must chain to, a file or a directory. Without CA certificates, Loupe uses those of the system. "Check the server name" checks that the server certificate names the server: the "Server name", or the host of the address.

Press "Connect". Loupe connects as `zoe serve` expects, and also to a classic ZEO server, which it only reads. It registers read-write first, and read-only when the server refuses: for a certificate of `--tls-read-only-client-ca`, or for a read-only store (see [TLS](server.md#tls) in "Run a server"). The badge beside the address says which: `read-only` or `read-write`. Loupe sends a transaction only for a commit in expert mode (see [Edit an object](#edit-an-object)). A `read-only` connection and a classic ZEO server have no expert mode.

Loupe keeps the address, the storage, the admin address and the paths of the files of the last connect that succeeded, and the dialog starts with them. It keeps no key and no password. A key with a password does not work yet.

When the server goes away, the window shows an error line with the button "Reconnect". The field "As of" and the object of the pane stay, and the reconnect reads them again. "Disconnect" closes the connection.

## The object browser

- The tree starts at the root object. Below each object are the objects that it refers to.
- The pane shows the class, the oid, the serial, the size, the decoded state and the references of one object. The pane shows the start of a large state, and a button shows all of it.
- The inbound references of the object are the objects whose record refers to it. They come from an index that Loupe builds in the background the first time that it opens a folder, and keeps in the directory `loupe-index` of the folder. A later open reads the index and reads again only the objects that changed since, unless a pack ran: then Loupe builds the index again. While the index builds, the pane shows its progress and no list. The list is of the last transaction, whatever the field "As of" holds. A folder that Loupe cannot write shows them only when the index in it is current. You can remove `loupe-index` when Loupe does not have the folder open: the next open builds it again.
- The field "Path" of the pane takes a path from the Zope application, such as `/Plone/news`. Press Enter to open that object.
- The buttons "Objects", "Space", "Live tail" and "Writes on GET" switch between the screens. "Live tail" is there for a server only.

## Time travel

- The field "As of" takes a tid, such as `0x03f0b0c0d0e0f000`. The tree and the pane then show each object as it was after the last transaction at or before that tid. An empty field shows the last transaction.
- The history of an object lists its revisions, newest first: the tid, the user, the description and the size of each. The button of a row sets the field "As of" to its tid.
- The diff compares the decoded states of two revisions, which you pick in the columns "From" and "To" of the history. Each change shows where it is in the state, and the value before and after it.

The user and the description of a transaction show at most 4 KiB of the record. A longer text ends with `…`.

## Edit an object

An edit writes to the store directly. It does not go through Plone: the catalog, the event handlers, the workflow and the `modified` date do not change. Use it to repair a value, not to edit content.

When the instances of the site run the backend `reindex` of `zoe.plone` (see [Plone](plone.md#the-reindex-backend)), the store holds the marker of its reindex queue. Each commit of Loupe then puts each object that it writes in the queue, in the same transaction, and Plone reindexes the object in the catalog of its site within seconds. Without the backend, Loupe puts nothing in a queue, and you reindex by hand. After an edit that changes who can see an object, such as its local roles, also call `reindexObjectSecurity` on the object in Plone: the queue reindexes only the object itself, and the objects below it keep their old rights in the catalog.

1. Check the box "Expert mode". The box is off each time that you open a folder or connect. A `read-only` connection and a classic ZEO server have no box.
2. Open the object, and clear the field "As of": the editor works on the last transaction only. Open it by its path when you can, so that the commit dialog finds its catalog.
3. In the section "Edit" of the pane, type the path of a value in the state, as the pane shows it, such as `/title` or `/subjects/0`, and press "Read". The pane fills in the type and the value. Pick the operation: "set" a value, "add" an item to a list (at an index, or at the end with `-`) or a key to a dict, or "remove" an item or a key. Type the value, then press "Add to the change". A change holds one or more edits of one object.
4. Press "Review the change". For a blob, press "Replace the blob file" and pick a file instead. Do not change the file until the commit ends: the commit reads it again, and when its size or its hash is not the one of the dialog, the commit writes nothing.
5. The commit dialog shows the diff of the decoded states, the count of the bytes that change and the size of the new record. When another transaction changed the object since the pane read it, the dialog says so. On a server connected with its admin address, the dialog lists the transactions of other clients that voted and hold a lock on the object, each with its client, its connection and the age of its lock: the commit waits for them, up to the lock timeout of the server. When the read of the lock table fails, or the admin port gives no reply within 5 seconds, the dialog says so with the error, and the commit stays possible; the connect to the admin port can add up to 10 seconds for each of its addresses. When a catalog indexes the object, a `catalogued` badge names the catalog and its indexes. A line says whether the store holds the reindex queue of `zoe.plone`, with its sites: then Plone reindexes the object after the commit. Without the queue, the dialog lists the objects to reindex by hand: Loupe does not reindex.
6. Type a description, then press "Commit".

To revert an object, press "Revert" in a row of its history. The commit dialog shows the change back to the record of that row. The commit stores that record as a new revision: the history keeps the revisions between. Loupe does not revert a deleted object. To get it back, undo the transaction that deleted it (see [Undo a transaction](#undo-a-transaction)).

The record of that row can refer to an object that was deleted since, or that a pack removed. The dialog then lists the oids of these objects with a warning: Plone raises `POSKeyError` when it follows such a reference. The commit stays possible. When Loupe cannot read the references, the dialog says that it cannot tell.

The types are `none`, `bool`, `int`, `float`, `str`, `bytes` (hex digits), `date` (`2024-01-31`, or `2024-01-31T12:00:00` for a `datetime`), `reference` (an oid), and `list`, `tuple` and `dict`, which take JSON: a list of typed values such as `[{"type": "str", "value": "a"}]`, or a list of pairs for a dict. Each value that the edit does not touch keeps its bytes. The editor refuses a value inside a part of the record that zoe-pickle does not read, and a value that the record uses in another place too. It also refuses a new reference to an object that has no current record: an object that was deleted, or that a pack removed, also when a mark keeps an old revision of it.

Each commit is one transaction. Its user is `loupe:` and your user name, its description is the one that you typed, and its extension is `{"tool": "loupe", "version": ...}`, so the history shows which changes came from Loupe. When another transaction changed the object since the pane read it, the commit writes nothing and the dialog says so. Close the dialog: the pane shows the new state, and you make the edit again.

On a store folder, the first commit opens the store for writes. Loupe first checks the change, stops the walks of the folder, and waits at most 10 seconds for the reads. When a read takes longer, the commit writes nothing and the folder stays read-only: commit again. Loupe then keeps the lock of a writer until you close the folder, and the badge beside the path shows `writer`. When another process takes the lock between the two opens, the commit fails and Loupe opens the folder read-only again. When that open fails too, the window shows that no folder is open, with the error: open the folder again.

A revert of a blob holds the old file in memory. On a server, Loupe downloads that file twice: once for the dialog and once for the commit.

## Create, delete, move and copy

Like an edit, these operations write to the store directly and do not go through Plone. Loupe does not reindex the catalog, fire events, or change the workflow or the UUID index. Use them to repair a store, not to add content. With the reindex queue of `zoe.plone`, the commit puts each object that it writes in the queue, and the plan dialog says so; Plone reindexes an object at its path in the catalog only, so it does not catalog a new object and does not uncatalog a deleted or moved object.

In expert mode, the section "Create, delete, move and copy" of the pane works on the object of the pane. Pick the operation:

- "Create an object in this object": type the class by its dotted name, such as `app.content.Document`, and the state as a typed value in JSON, such as `{"type": "dict", "value": [[{"type": "str", "value": "title"}, {"type": "str", "value": "A note"}]]}`. Then give the place of the new object in the object of the pane, or check "Link it from no container": nothing then refers to the new object, and pack removes it.
- "Delete this object": give the container that refers to the object, by its oid, and the place of the reference in it. Then pick the removal. "Unlink only" removes the reference and deletes nothing. "Delete the object" also deletes the object. "Delete the object and the objects that it leaves without a reference" also deletes each object that only deleted objects refer to. A delete without a container deletes an object that nothing refers to.
- "Move this object": give the container that refers to the object and the place of the reference, then the container and the place where it goes.
- "Copy this object": give the container and the place of the copy. The copy is a new object with the same record: it refers to the same objects as the original, and Loupe does not copy them.

A place is one of two kinds:

- "Attribute or key": a path of a value in the state of the container, as the pane shows it, such as `/note` or `/data/key`. The operation adds or removes a reference there.
- "Item of a Plone folder": the id of an item of a folder that keeps its items as `BTreeFolder2` does, in `_tree`, `_count` and `_mt_index`. Loupe changes the three as Plone does, and sets the `id` of the state of the item. Type the meta type of the item, or leave it empty: Loupe then takes the meta type that the first folder of a move gives, else the `meta_type` of the state, else the meta type of the other items of the same class in the folder. When none gives a meta type, Loupe refuses the operation.

Press "Review the operation". The dialog lists each object that the commit creates, changes, deletes or only reads, with the diff of each. The new objects have provisional oids: the commit gives them new oids of the store. The dialog also lists the objects that no path of references from the root reaches after the operation, and what else to know, such as an empty bucket that leaves a BTree. On a server connected with its admin address, the dialog lists the transactions of other clients that voted and hold a lock that the commit waits for: a lock on an object that the commit writes, or an `exclusive` lock on an object that it only reads. Each line gives the object, the client, the connection and the age of the lock. A read of the lock table that fails shows its error, as in the commit dialog of an edit, and the commit stays possible. Type a description, then press "Commit". The commit is one transaction, as for an edit. When another transaction changed an object of the dialog since Loupe read it, the commit writes nothing: make the operation again.

A delete reads the index of inbound references. While the index job runs, a delete fails: wait for the index in the pane, or unlink only. A delete fails also while an object that stays refers to the object, and the error lists these objects. A delete fails while the store holds objects whose references Loupe cannot read, such as a record too large for its decoder: such an object can refer to any object. The error lists them. A server has no index, so on a server Loupe unlinks only. Loupe never deletes the root, `0x00`.

A move fails when the target container is the object itself or lies below it, because the object and the objects below it then leave the tree of the containers. Loupe walks the references down from the object, and a move fails when that walk finds the target, or when it is longer than 10,000 objects: move a large folder with Plone. With the index, a move also fails when no path from the root reaches the target. On a server, Loupe does not lock the objects of the walk: another client can move a container of the target below the object between the dialog and the commit, as with a paste in Zope.

The dialog lists the objects that no path from the root reaches after the operation when the index is ready. On a server, and while the index job runs, it checks only the records of the operation, and says so.

Loupe does not create or copy a blob. In a Plone folder, Loupe refuses an insert that needs a split of the root or of an inner node of a BTree of the folder, and a removal that empties the first bucket of an inner node. Such a folder holds thousands of items: use Plone to change it.

A folder of `plone.folder` can keep the order of its items, and Plone lists the items in that order. Loupe does not write the order. So Loupe refuses to add, remove, move or copy an item into or out of a folder that keeps one: a folder whose `_ordering` is not `unordered`, or whose annotations hold the order of the default ordering. Use Plone for these folders. An ordered folder that has no `_ordering` and no order in its annotations yet, such as a folder to which Plone never added an item, is not found: Plone does not list an item that Loupe adds there.

## Undo a transaction

An undo writes the state that each object of a transaction had before it, in one new transaction. Like an edit, it does not go through Plone and does not reindex the catalog. With the reindex queue of `zoe.plone`, the undo puts each object that it writes in the queue, as a commit does.

1. Check the box "Expert mode", open an object, and clear the field "As of".
2. Press "Undo" in a row of the history of the object. The undo is of the whole transaction of that row, not only of this object. On a store folder, a row at or before the last pack has no "Undo" button: the pack removed the states that the undo needs.
3. The dialog lists each object that the transaction wrote, with its class and the serial of its current record, and what the undo does with it:
   - `current`: the record of the transaction is still the current record. The undo writes the record before the transaction, or deletes an object that the transaction created.
   - `changed later`: a later transaction changed the object. The undo goes through the merge tiers of the store, the merges of BTrees and of the merge policy. They can merge the undo with the later change, or refuse it.
   - `fails`: the undo of this object cannot run, for example the undo of the creation of an object that a later transaction changed, or of a blob that a later transaction changed. The dialog gives the reason and has no "Undo" button.

   On a server connected with its admin address, the dialog also lists the transactions of other clients that voted and hold a lock on an object of the list, each with the object, its client, its connection and the age of its lock: the undo waits for them, up to the lock timeout of the server. A read of the lock table that fails shows its error, and the undo stays possible.
4. Type a description, then press "Undo".

The undo is one transaction. Its user is `loupe:` and your user name, its description is `loupe:undo`, the tid of the undone transaction and the description that you typed, for example `loupe:undo 0x03f0b0c0d0e0f000: put the title back`, and its extension is that of a commit of Loupe. When another transaction changed an object of the dialog before the undo, the undo writes nothing and the dialog says so: open the undo again to see the new preview. When the store refuses the undo, for example because the merge tiers refuse an object, the dialog shows the oid of the object and the reason, and the undo writes nothing.

On a store folder, the first undo opens the store for writes, as the first commit does. On a server, the window does not know the last pack before the dialog: the dialog of a transaction at or before it says so and has no "Undo" button. To know it, Loupe reads the undo log of the server from the newest transaction back to the transaction of the dialog, so an old transaction takes longer. When the log does not hold the transaction, because it is at or before the last pack, Loupe reads the whole log after the last pack: on a store that was never packed, the whole log. Loupe reads the log once for the dialog and once more for the undo. The undo through a server is the `undo` of ZEO, so the other clients get the invalidation of each object that it changes.

The dialog lists the objects of the transaction only. When the transaction also changed the text of a text index, such as `ZoeTextIndex` (see [The text index](plone.md#the-text-index)), the undo puts that text back too, and the dialog does not list it. The store refuses the undo of a transaction that cleared a text index, or that comes before a clear of the index, or whose text a later transaction changed again: then the undo writes nothing.

## The space screen

The space screen measures the store as of its last transaction, at the start of the walk on a server:

- the size of each path, as a treemap, from the Zope application down. A click on an item opens its path;
- the size of each class: the current records, their bytes and their share, and the blob files;
- the 10 largest objects;
- the growth of the store over time;
- what a pack would remove, by class, at a tid or at the last transaction. This part needs the store folder: on a server, the screen does not show it.

Each measure reads the whole store, so it takes time on a large store. On a server, the walk reads every current record over the connection, and downloads every blob to count its size. The screen shows the progress. The button "Stop the walks" stops them, and "Walk again" starts them again.

## The live tail

Connected with an admin address, the screen "Live tail" shows each commit of the storage after the connect, as the change feed of the admin port of the server gives it. Each row is one commit: its tid, its time in UTC, its first objects with their classes, the method of its request when `zoe.plone` marked it as a GET or a HEAD, its user and its description. A deleted object shows `deleted`. The newest commit is at the bottom, and the list follows it while you look at its end. Scroll up to stop the follow; scroll to the end to start it again.

- Click a row to list every object of the commit. Click an object to open it in the object browser as of the tid of the commit. The field "As of" then holds that tid.
- "User" hides the commits whose user does not hold the text. "Class" hides the commits without an object whose class holds the text, and shows only those objects. It reads the classes of every object of a commit, also of the objects past the first 100. The tail holds the first 64 classes of a commit, by name: a commit with more classes always stays, and its list of objects says so. "Path" takes a path from the Zope application, such as `/Plone/news`: press Enter, and Loupe reads the objects that the path reaches as of the last transaction, at most 100,000. The line under the filters gives that tid. The filter then hides the commits without one of them among their first 100 objects, and shows only those objects. An object that a later commit adds under the path shows only when the commit also changes an object of the path, as its container: press Enter in the field again to read the objects of the path again. Clear the field to remove the filter.
- "Pause" stops the tail. A commit during the pause does not show. "Resume" reads the commits after the last one that the tail holds, so the pause loses no commit. When the stream of the feed ends, for example at a restart of the server, the tail connects again by itself and loses no commit either. When the server refuses the tail, for example for a storage that it does not serve, the tail stops: "Resume" tries again. The line above the buttons says what the tail does.
- When the connection to the server is lost, the tail goes on by itself. "Reconnect", or a connect with the same admin address and storage, keeps the tail and its commits. When the last transaction of the server is before the last commit of the tail, as after the restore of a backup, the connect starts a new tail. Another connect, an open of a folder and "Disconnect" stop it.

The tail holds the newest 10,000 commits, and the first 100 objects of each commit with the count of its objects. It does not show the lock waits, the conflicts or the size of a commit: the feed does not carry them.

## Writes on GET

A GET or a HEAD request of Plone should not write. With `zoe.plone`, the transaction of a GET or a HEAD request holds the method of that request, and the screen "Writes on GET" counts the records that the transactions of GET and HEAD requests wrote, by class, as the metric `zoe_writes_on_get_total` of the server counts them (see [Metrics](monitoring.md#metrics)). A deletion, a record whose class does not decode and a write of a namespace count nothing.

- "Since the connect" counts the commits of the live tail, from the change feed, also those that the tail no longer holds. It needs the admin address. The feed gives the extension as JSON, so a method that is bytes and not a str counts here, and not in the metric or in a range.
- "A range of transactions" reads the transactions from the tid in "From" to the tid in "To", both included, on a store folder and on a server. An empty "From" is the first transaction, and an empty "To" the last one. "Count" starts the walk, which shows its progress, and "Stop" stops it.

A transaction whose extension the server or the folder cannot read counts as a transaction without the mark, and the report says how many there are. A server cannot give an extension that holds a value that msgpack cannot carry, such as an int of more than 64 bits; a folder reads it and counts its mark.

Click a class to list its newest 20 transactions: the tid, the time, the method, the user, the number of records and the first 100 oids. Click an oid to open the object in the object browser as of the tid of its transaction.

## The operations screen

The screen "Operations" of a store folder has one panel for each tool, and each panel gives the report of the tool as the command line gives it. A panel that writes needs expert mode, and a dialog asks you to type a word before it writes: `pack`, `revert`, `dump` or `rename`. The button of the dialog stays disabled until you type the word. The other panels change no byte of the store. No panel writes a file or a folder in the store folder or in its blob directory: pick a path outside them. The button "Stop" of a panel stops only the job of that panel.

- "Integrity": press "Run the check". The check is `zoe verify` (see [Verify a store](verify-repair.md#verify-a-store)). A store with blobs whose blob directory Loupe does not find fails with the error of `zoe verify`, before the check. The report lists the frames that do not read, the blob files that do not match their records, the dangling references and the records whose references do not read, each kind in a table. The panel shows the progress, and "Stop" stops the check. Press an oid to show its object in the object browser: for a dangling reference, the oid is the object that holds the reference. "Save the report as JSON" writes the report into a file that you pick. Each list stops at 10,000 findings of its kind.
- "Scrub": press "Run the scrub". The scrub is `zoe scrub` (see [Scrub a store](verify-repair.md#scrub-a-store)): it reads every frame and every blob file, and lists each fault with its key space. "Stop" stops it.
- "Pack": type a tid, or leave the field empty for the last transaction, and press "Run the dry run". The panel shows what the pack would remove, with a treemap of the classes. In expert mode, "Pack" packs the store at the tid of that dry run, as `zoe pack` does (see [Pack](pack.md)), with a retention window of the days of the field "Retention window, in days", 0 for none. The button is there only after a dry run, and the dialog shows what the dry run found. A change of the tid, a pack or a revert needs a new dry run. The pack opens the store for writes. It runs in the batches of `zoe pack`, and "Stop" stops it after a batch: a later pack at the same tid removes the rest. "Read the windows" lists the retention windows. In expert mode, the window of the last pack has the button "Revert the last pack", which gives that window back, as `zoe pack --revert` does (see [The retention window](pack.md#the-retention-window)). Another window has no revert.
- "Backup": type the path of a backup directory, or press "Browse". "List the dumps" lists its dumps with their tids, their size and the check of their hash. "Compare with the store" compares them with the store, as `zoe verify --backup` does (see [Check a backup](backup-restore.md#check-a-backup)). The result names the directory of the check. It goes when you change the directory, write a new dump, pack, revert or rename: compare again. In expert mode, "Write a new dump" writes a dump as `zoe backup` does: the dump reads the store and writes only into the backup directory.
- "Fork": pick a new folder, missing or empty, and press "Make the fork". The fork reads the store as of the tid of the field "As of", or as of the last transaction, as `zoe fork` makes it (see [Forks](forks.md)). The window closes the store, makes the fork, then opens the fork in its place. The fork writes no byte of the store.
- "Rename classes": type the map of `zoe rename-class` (see [Rename classes](convert.md#rename-classes)), one line for each class, then press "Run the dry run". In expert mode, type a description and press "Rename": the rename writes the map of the dry run that the panel shows, and opens the store for writes.
- "Export": press "Read the classes", pick a class, type the attributes, separated by commas or spaces, and the path of the file, then press "Export". The file is the file of `zoe export --parquet` (see [Export a class to Parquet](convert.md#export-a-class-to-parquet)), as of the tid of the field "As of", or as of the last transaction.

## The operations screen of a server

On a server, the screen "Operations" has four panels, for the storage of the connection. Three of them read the admin port of the server: connect with the "Admin address". Press "Read again" in a panel to read it. The reads change nothing.

- "Clients": each connection that registered with the storage, with its client (the label that it sent, else its address), its address, `read-only` or `read-write`, the time of its connect, and its open transaction: `open`, `voting` while its vote waits for its locks, or `voted` once it holds them, with its age. Loupe shows as `loupe`. The panel reads `GET /admin/clients` (see [The admin calls](../reference/protocol.md#the-admin-calls)).
- "Locks": each oid that a voted transaction holds, `exclusive` for an object that it writes, `shared` for an object that it read current, with its holder and the age of the lock. Press an oid to show its object. The panel reads `GET /admin/locks`. The server lists at most 10,000 locks. When the voted transactions hold more, the read of the lock table fails: the panel shows an error with the number of their locks in the place of the list, and the commit dialog, the plan dialog and the dialog of an undo show that error, and their commit stays possible.
- "Maintenance": the mode of the storage, `serving`, `draining` or `drained`, from `/readyz`, and from `/metrics` the bytes of the store, its quota and the last whole walk of the scrub with its faults. In expert mode, "Drain" drains the storage and "Resume" resumes it, as `zoe admin drain` and `zoe admin resume` do (see [Maintenance mode](server.md#maintenance-mode)). The drain closes the connection of Loupe too, so the window shows the error line of a lost connection; after "Resume", Loupe connects again by itself, with expert mode off.
- "Pack": in expert mode, type the days before now, 0 by default, and press "Pack". The server packs its store at that time, as `zeopack -d DAYS` does, with its own pack options, and the panel says when the pack ends.

"Drain", "Resume" and "Pack" ask you to type `drain`, `resume` or `pack`, as on a folder. A `read-only` connection has no expert mode, and the screen shows only the reads: Loupe refuses a pack, a drain and a resume on it before it sends anything.

## Not built yet

[Known issues](known-issues.md#not-built-yet) lists what Loupe does not do yet.
