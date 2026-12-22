# 0069. Versioning from history: a version is a record of the object, marked for pack

Status: accepted. Card ZOE-343, a spike (finding: `docs/spikes/versioning-from-history.md`; prototype: branch `spike/ZOE-343` at `cc1d99e`). This record gives the design of F36: a versioning backend of `zoe.plone` that takes the versions of an object from the history of its records in the store, in place of the history storage of CMFEditions, for the sites that opt in. It adds the backend `versioning` to `zoe.plone`, with a profile and the module `zoe.plone.versioning`. It amends section 7 of ADR 0066 and an invariant of `zoe-core`: `history` gives the kept revisions of an oid (section 6). It amends F36: the field diffs come from CMFDiffTool, not from zoe-pickle (section 9). It supersedes ADR 0053 of the card ZOE-212 (section 12). It changes no message of the ZEO port and declares nothing in ZOE format 5. The orchestrator took the decisions D1 to D5 under a delegation of the human, in the review of pull request #807; the human can object there.

## Context

F36 asks for "a zoe.plone versioning behaviour backed by the store's (oid, tid) history and the retention window, replacing CMFEditions storage for sites that opt in; field diffs through zoe-pickle", accepted when "plone.app.versioningbehavior tests green on the behaviour; the history view shows the same versions as CMFEditions on a converted site". The plan of phase 7 decided that pack keeps marked revisions and that the backend marks the records of its versions (Q5, option (a)), and that ZOE format 5 declares no row for the backend (Q2, option (b)).

The code before this record:

- A save of CMFEditions copies the object into `portal_historiesstorage` through ZopeVersionControl, and sets `version_id` on the object. Its number comes from the length of the history.
- plone.app.versioningbehavior saves a version at the creation and at each `ObjectModifiedEvent` of a type with the policy `at_edit_autoversion`: always when the object has no `version_id`, else when `isUpToDate(obj, version_id)` is false.
- CMFEditions registers no utility for its tools. Its callers reach `portal_repository` and `portal_archivist` by acquisition, by attribute or with `getToolByName`.
- Two saves of one versioned Document from one snapshot conflict on the history storage. ZOE-212 found no merge at the vote that gives the history of the saves one after the other (ADR 0051, rejected; ADR 0053, rejected and superseded by this record).
- A mark of ADR 0066 keeps one record and its blob through a pack, in `pack_kept`. `loadSerial` and `loadBlob` read a kept revision; `history`, `loadBefore` and the iterator do not. A pack removes the row of the transaction of a kept revision. `keep_revision` is a call of `zoe.Storage` and of the native client; the asyncio client, a fork and a `DemoStorage` have no marks.
- Tier 2 (ADR 0046, section 4, rule 3) takes a field that both sides changed to equal values as that value.

The facts of the finding (prototype on `spike/ZOE-343`):

- A marker in the state of the object, with a token, the oid and the metadata, tells the versions apart from the other records. The tools of the backend, subclasses of the stock tools, pass the 20 tests of plone.app.versioningbehavior on a `DemoStorage` and on stacked forks, as the stock tools do.
- `test_versioned_saves.py` passes unchanged with the backend (4 of 4), and fails without it (2 of 4, `ConflictError`).
- An edit of B5 `edit` writes 40 % fewer records and 34 % fewer bytes with the backend than with CMFEditions.
- An undo of a save and the undo of that undo make no version, and a pack moves no number. A revert after a pack with garbage collection gives back the blob of a version under a new oid. The version of a folder holds the current children, before and after a pack.
- After a pack, `loadSerial` gives the kept records of a version on every storage, but only a private read of the marks in the process gives their tids: through `zoe serve`, the clients list the current version only. Section 6 closes that gap.
- CMFDiffTool compares two versions of the backend unchanged.

## Decision

### 1. A version is a record of the object

A save sets the attribute `_zoe_version` of the object to the marker: a dict with `token`, a new UUID in hex, `oid`, `sys_metadata` (the keys that CMFEditions builds: `comment`, `principal`, `timestamp`, `originator`, `review_state`, `parent` and `approxSize`, which plone.restapi reads; the prototype holds the first four) and `app_metadata`. A hook before the commit puts the oid of the object in the marker, so a new object gets its oid there too. The save writes no other record. The record that the commit writes for the object is the version.

**The version rule.** The versions of an object are its records, oldest first, up to the serial of the object in the Connection, that are the first record to hold the token of their marker, and whose marker names the oid of the object. The backend reads them from `history(oid)` (section 6) and `loadSerial`, and takes the marker out of each pickle with an unpickler that loads no reference. So:

- A write that does not save keeps the marker of the last version: it is not a version.
- An undo of a save writes the record of an earlier version again, with its token: no version. An undo of that undo gives back the token of the save: no version either.
- An import, a `zope.copy` and any other copy of the state give the object a new oid, and the marker names the old one: no version. A subscriber of `IObjectCopiedEvent` also removes the marker from a copy, so the save at its creation gives the copy its first version.
- A copy of the store through the iterator (`copyTransactionsFrom`, `zoe convert`) writes the same records in the same order with the same oids: it gives the same versions with the same numbers, and makes none. The iterator gives no mark, so a pack of the copy keeps only the current versions; a restore of dumps restores the marks (ADR 0066).
- The first record of a token is the record that the commit of the save wrote and marked (section 5), so a pack keeps it. A pack removes only records that are not the first of their token. So no number moves after a pack.

The saves of the current transaction are pending versions: a copy of the object at each save, kept in the data of the transaction. They become one record at the commit, so the last save of one object in one transaction is its version.

The number of a version is its position in the history: the versions of CMFEditions of a converted site first (section 4), then the versions of the backend and the tombstones of section 7, in the order of their tids. The backend writes no `version_id` (section 10).

The metadata lives in the record, not in the transaction extension, because a pack removes the transaction row of a kept revision (ADR 0066, section 7), and not in a durable namespace, because a row cannot name the tid of its own commit.

### 2. The tools

The import step of the profile `zoe.plone:versioning` changes the class of the tool objects `portal_repository` and `portal_archivist` of the site in place, to `zoe.plone.versioning.HistoryRepositoryTool` and `HistoryArchivistTool`, subclasses of the stock classes: it sets `__class__`, and the oid and the state stay, as for the classes of ADR 0046, section 9 (D2). The versionable types, the policies and the settings stay. The tools answer `save`, `applyVersionControl`, `getHistoryMetadata`, `getHistory`, `retrieve`, `revert`, `isUpToDate`, `purge` and `queryHistory` from the history of the store; the calls by history id go to the stock code. The history metadata has the methods of the shadow history that the views call: `getLength(countPurged)`, `retrieve(selector, countPurged)`, `getVersionId`, `getSize` and `len()`. `portal_historiesstorage`, `portal_purgepolicy` and `portal_modifier` stay. The import step also derives the merge policy (section 10). Amendment (ZOE-502): it derives the policy only when it changed the class of a tool and the site keeps the overrides of a profile, such as `zoe.plone:default` (ADR 0046, section 9). A later import of such a profile derives the policy too.

**A storage without marks.** The import step refuses a site whose storage keeps no marks, with a message that gives the reason: a pack of that storage loses every version but the last. `zoe.Storage` keeps marks. A client of `zoe serve` keeps them when its server accepted the extension `marks` on the connection: the native client declares it, the asyncio client does not (ADR 0066, section 7). A stock `ClientStorage` has no `keep_revision`. A `DemoStorage` and a fork keep no marks either, but their writes never reach the base store: the step accepts them with a warning, so the test layers and the forks run the backend.

**The way back.** The import step of `zoe.plone:uninstall` sets the stock classes back in place. The versions of the backend stay in the history of the store, where the stock tools do not show them; an object without `version_id` gets a new first version of CMFEditions at its next edit. The marks stay: `zoe pack --keep=false` removes them with the records that only they keep (ADR 0066). A client without `zoedb` loads a tool of the backend as a broken object, and `zoe convert --to-data-fs` refuses the records of each class whose name starts with `zoe.plone.` (`PLONE_PACKAGE`): the conversion of a store whose current records hold them fails before it writes anything, unless it is forced, as for the classes of ADR 0046, section 9.

**A save without a comment** of an object that is up to date with its last version makes no version (D3). This is a change of behaviour against CMFEditions, whose `save` always saves: a caller that calls `save` without a comment to force a version gets none. `isUpToDate` compares the modification date of the object with that of its last version, as CMFEditions does. With it, plone.app.versioningbehavior, which saves at each edit of an object without `version_id`, gives the versions that CMFEditions gives. The modifiers of CMFEditions do not run at a save: the backend copies nothing.

### 3. Retrieve and revert

`retrieve` opens a historical Connection at the tid of the version, with a transaction manager of its own, and gives its object wrapped in the parent of the working copy. The Connection closes at the end of the current transaction. Its storage reads each object at the tid; when a pack removed that record, it reads the newest kept revision of the oid at or before the tid (section 6), and when there is none, the current record. So the object and what it owns are as of the tid (annotations, blobs and other persistent sub-objects), and an object that the version does not own and whose record of that time a pack removed reads as it is now.

**A container.** The version of a container holds the children of the working copy and their order, as the modifier `OMOutsideChildrensModifier` of CMFEditions gives them: the retrieve takes `_tree`, `_mt_index`, `_count` and `_objects` from the working copy, and the two annotations of the order of plone.folder. The rest of the version is its own. So the retrieve of a container never raises `POSKeyError`, before or after a pack, with or without garbage collection: the children come from the working copy, what the version owns is kept, and the other objects read at their time or as they are now. Only a direct reference from the state of a version to another content item that a pack with garbage collection removed raises `POSKeyError`, on that attribute; Plone keeps such references by UID, not as objects.

**The workflow and the security.** The version gets the workflow state, the workflow history and the permission settings of the working copy, as the modifiers `RetainWorkflowStateAndHistory` and `RetainPermissionsSettings` of CMFEditions give them: `review_state` and `workflow_history` of the working copy, or neither when the working copy has none, and its attributes `_<name>_Permission`. A permission attribute of the version that the working copy does not have leaves the version, so the version acquires that permission as the working copy does. The change goes into the dict of the object in memory and writes nothing. So a view of an old version applies the security of today.

**`revert`** gives the working copy the state of the version. It maps each persistent object of the version to the Connection of the working copy:

- An object that the version does not own is the live object of its oid.
- An object that the version owns gets its state in the version: the live object of its oid when the oid has a current record, else a new object with a new oid, and for a blob a copy of its data. That is the case of a blob that a pack with garbage collection moved into `pack_kept`: a revert after that pack gives back its data under a new oid.

The revert keeps the current values of `id`, `__name__`, `__parent__`, `_plone.uuid`, `workflow_history`, `__ac_local_roles__`, `__ac_local_roles_block__`, the permission attributes, the marker, and the children and their order, as the modifiers of CMFEditions keep them. Then it runs the fixups of CMFEditions: the ids, the catalog and the lock. The marker stays, so the revert is not a version; the view of CMFEditions saves one with the policy `version_on_revert`.

### 4. A converted site

The history of an object is the history of CMFEditions in `portal_historiesstorage`, when its history id is registered there, followed by the versions of the backend. A retrieve, a revert and `isUpToDate` of an old version run the stock code. No tool rewrites the old versions. The `version_id` that CMFEditions set stays on the object.

### 5. Pack and marks

At the commit of a save, after the Connection stored its objects, the backend calls `keep_revision(oid, tid, "versions/<token>", transaction)` for the record of the object and for each persistent object that the version owns: the persistent objects that its state reaches, without content items, tools, the children of a container and the attributes that a revert keeps, at most 1,000. `tid` is `None` for a record that the commit writes, else the serial that the Connection read. A hook before the commit adds the new owned objects to the Connection. One owner for each version. A `DemoStorage` has no `keep_revision`, so the backend calls nothing there; a fork refuses the call before it stages anything, and the commit goes on without marks.

A pack moves the marked records into `pack_kept`. `history(oid)` gives them (section 6), so the listing of section 1, the retrieve of section 3 and the purge of section 7 work after a pack on every storage that keeps marks, in the process and through `zoe serve`, with no other read of the marks.

### 6. `history` gives the kept revisions of an oid

`history(oid, size)` gives the records of the oid in `records` and its kept revisions in `pack_kept`, newest first, as `IStorage.history` gives them, at most `size` entries in all (D1, option (a)).

- The entry of a kept revision has its tid as `tid` and `serial`, the time of its tid as `time`, and the length of its pickle as `size`. When the row of its transaction is gone, its `user_name` and its `description` are empty; the core gives the entry, not `CorruptTxn`.
- The history of a fork gives the records of its overlay, then the records and the kept revisions of its base up to the fork tid.
- No message of the wire changes: ZEO's `history` and the native client pass the reply through.
- `loadBefore` does not give a kept revision; `loadSerial` does. Loupe and `zoe mcp`, which pair `history` with `load_before`, read the entry of a kept revision with `loadSerial`.
- `load`, `loadBefore`, the iterator, the feed, the invalidations and the object count stay as they are.

This amends ADR 0066, section 7: three reads look into `pack_kept`, `loadSerial`, `loadBlob` and `history`. It amends two invariants of `zoe-core` (`crates/zoe-core/CLAUDE.md`), in the card that builds it:

- "A mark … changes no `load`, `loadBefore`, `history`, iterator, invalidation or object count" becomes "A mark … changes no `load`, `loadBefore`, iterator, invalidation or object count; `history` gives the kept revisions of the oid (ADR 0069)".
- "`load_serial` and `load_blob` read `pack_kept` when `records` has no row for `(oid, tid)`. No other read sees a kept revision." becomes "`load_serial` and `load_blob` read `pack_kept` when `records` has no row for `(oid, tid)`, and `history` merges the kept revisions of the oid with its records, newest first. No other read sees a kept revision."

The specification of the marks ("Storage core", "Marks") changes with it: `history` leaves the list of the reads that never see a kept revision.

### 7. The purge and the delete

**The purge policy.** The save of the backend calls `beforeSaveHook` of `portal_purgepolicy` as CMFEditions does, and `KeepLastNVersionsTool` calls `purge` for the versions past its limit.

**A purge of a version** releases its marks and writes a tombstone, in the transaction of the purge:

1. The backend finds the marks of the version with no read of the marks. The record of the object is `(oid, tid)` of the version, from the listing. For the objects that it owns, it walks the version in a historical Connection at its tid, as the save walked the object, and takes the serial of each owned object there. The Connection closes when the walk ends, with an empty cache, so a delete of many versions has one open at a time.
2. It calls `release_revision(oid, tid, "versions/<token>", transaction)` for each. A release of a mark that is not there is no error.
3. It writes the tombstone: a row of the durable namespace `zoe.plone.versioning` whose key is the oid of the object and the token of the version, oid first, and whose value holds the tid of the version and its `sys_metadata`.

A walk can miss a mark: when another transaction wrote an owned object between the read and the commit of the save, the record at the tid is newer than the record that the save marked. That mark stays, and keeps one record; no version is lost.

**The tombstones in the history.** The listing reads the tombstones of the oid with one range read and puts each at the place of its tid. With `countPurged=False` the history hides a tombstone; with `countPurged=True` it numbers it. The next pack removes the records of a purged version that no other mark keeps; the tombstone keeps its number, so no number moves. A retrieve of a purged version gives `retrieveSubstitute` of the policy, the next older version, as CMFEditions does.

**The delete of an object.** An `IObjectRemovedEvent` that is not a move, which Zope sends to the object and to each object inside it, releases the marks of every version of the object, as a purge finds them, and removes its tombstones, in the transaction of the delete. The next pack with garbage collection removes its records. So a deleted object leaves no kept revision and no row. An undo of the delete gives back the object but not its marks: the next pack keeps only its current record. `restore` of CMFEditions, which gives back a deleted object from its history, runs the stock code for the histories of CMFEditions only.

### 8. The cost of the reads

- **A listing** costs one `history(oid)`, one `loadSerial` for each record of the object up to its serial, kept revisions included, and one range read of the tombstones. Through `zoe serve`, each is one round trip: 2 + R for an object with R records. The prototype lists a Document with 6 records in 1 `history` and 6 `loadSerial`, and one private read of the marks that section 6 removes.
- **The cache.** The backend keeps each listing in the data of the transaction, under the storage, the oid and the serial. The records of an oid up to a serial do not change, so the listing stays true for the transaction. A second listing of the object in the transaction costs no call; the view of the history, `isUpToDate` and the subscriber of a save in one request pay one listing.
- **`getHistory`** costs one listing and one historical Connection for each version. Each object that the caller reads in a version costs at most one `loadBefore`, one round trip through `zoe serve`. The DB keeps the cache of a historical Connection for the next open at the same tid: in the prototype, `getHistory` and the title of each of 6 versions cost 2 loads.
- **A save** of an edit costs one listing and at most one `loadBefore` for the check of D3: `isUpToDate` reads the last version. At the commit, each mark is one message of the extension `marks` without a reply: it adds no round trip.

An object with many records and few versions pays for its records at each listing that the cache does not hold.

### 9. Diffs

The history views compare two retrieved objects with CMFDiffTool, unchanged. The diff of records of `zoe-loupe` stays in Loupe (D4). This amends F36, which reads "field diffs through zoe-pickle": the field diffs come from CMFDiffTool on retrieved objects. ZOE-344 changes the specification.

### 10. The concurrent saves and `version_id`

**The decision.** The backend never writes `version_id`. Two saves from one snapshot would both write N + 1, rule 3 of tier 2 would keep N + 1, and the numbers of the two versions would be the same: that is the conflict of ZOE-212 in another form. The number is the position in the history (section 1).

The import step of section 2 adds the strategy `lww` for `_zoe_version` to the fields of the policy that `zoe.plone.merges` derives, beside `modification_date` (`max`). So two saves of different fields of one Document merge at the vote, the merged record holds the marker of the second, and the history holds the versions that the saves give one after the other. Two saves of one field still conflict. Amendment (ZOE-502): the two saves of different fields merge only when tier 2 is `on` for the class and queued indexing is on (ADR 0047). A derived entry is in the mode `shadow` by default (ADR 0046, section 9): the second save then conflicts, as without a policy. Without queued indexing, both saves change the entry of the Document in the catalog, and that conflict does not merge.

`test_versioned_saves.py` stays as it is and passes. It compares the `version_id` of the Document with that of its last version. Under the backend, `version_id` is `None` in the run of the concurrent saves and in the run of the saves one after the other, so that part of the comparison holds no value. The test still compares the versions, their order, their titles and descriptions, and the Document.

### 11. Names and the public Python API

- The backend `versioning` of `ZOE_PLONE_BACKENDS`, the profiles `zoe.plone:versioning` and `zoe.plone:uninstall`, and the ZCML `versioning.zcml`, as for the other backends of `zoe.plone`.
- The public API of the module `zoe.plone.versioning` (D5): `install()`, `installed()`, `install_site(site)`, `uninstall_site(site)`, `HistoryRepositoryTool`, `HistoryArchivistTool`, and the constants `FIELD` (`"_zoe_version"`) and `OWNER_PREFIX` (`"versions/"`). `versions(obj)` is not public: it gives private classes. It joins the API only with a return shape of public classes. `zoe.Storage._marks_of` of the prototype never ships: section 6 replaces it.
- The attribute `_zoe_version` in the state of versioned objects, the owner `versions/<token>` of the marks, and the durable namespace `zoe.plone.versioning`.

### 12. ZOE-212

This record closes the subject of ADR 0051 and ADR 0053: with the backend, the concurrent saves of one versioned object merge at the vote, with no lock and no transaction of their own. ADR 0051 stays rejected; ADR 0053 is rejected and superseded by this record. Their files on `main` are stubs that name the card ZOE-212, its findings and the draft pull request #476; their full text stays on the branch `card/ZOE-212`. #476 closes without a merge when this record is accepted, and its branch stays for the record. `test_versioned_saves.py` merges with ZOE-344, unchanged. A site on the stock tools of CMFEditions keeps the conflict.

### 13. The card

ZOE-344 builds sections 1 to 11. The amendment of `history` (section 6) is a change of `zoe-core` in the same card, or a card before it. The tests:

- `test_versioned_saves.py`, unchanged;
- the tests of plone.app.versioningbehavior on the backend;
- the tests of the repository of CMFEditions against the backend, as a suite of its API;
- `test_versioning.py` on `zoe.Storage` and through `zoe serve` with the native client, and the refusal of the asyncio client by the import step.

Its harness runs them with `versioning` in `ZOE_PLONE_BACKENDS`: `just plone zoe backends` sets `locking` only. `test_versioned_saves.py` gives the site of each of its tests the tools of the backend itself, with `install_site`, and its assertions stay unchanged. So it passes in `just plone zoe backends` too.

## Consequences

- An edit of a versioned Document writes 40 % fewer records and 34 % fewer bytes than with CMFEditions, on the edit of B5 `edit`: the versions take no records of their own.
- A listing costs a read of each record of the object (section 8). An object with many records and few versions pays for its records.
- A version keeps its blob by reference: the backend copies no blob at a save, where CMFEditions clones the blob of a File at each save. A revert after a pack with garbage collection copies the blob once.
- Two saves of one object in one transaction make one version, where CMFEditions makes two. A save without a comment of an object that is up to date makes none, where CMFEditions makes one.
- A version on a fork or on a `DemoStorage` has no mark, so a pack of the overlay of a fork can remove it. The import step refuses the other storages without marks.
- `history` gives more entries on a store with kept revisions. A caller that pairs `history` with `loadBefore` meets tids that `loadBefore` does not give; `loadSerial` gives each of them.
- A deleted object leaves no kept revision. An undo of the delete gives back the object without its old versions after the next pack.
- The objects of a site with the backend carry the marker; a site that goes back to the stock tools keeps it, and CMFEditions ignores it.
- The specification gets: F36 with the backend and the amendment of the diffs; the section of `zoe.plone` with `versioning`; the section of the marks with the amendment of `history`; the guard of `zoe convert --to-data-fs` with the two classes.

## Alternatives

- **`version_id` with a strategy of tier 2.** Rule 3 keeps N + 1 for two saves that both write N + 1, `max` gives the same, and `sum` adds deltas, not numbers that two saves take from one snapshot. Rejected: the position in the history gives the number.
- **Each record is a version.** No marker; every write of the object, a workflow transition or a lock included, would be a version, and the numbers would not be those of CMFEditions. Rejected.
- **A version is a record whose token differs from the record before it**, the first rule of the prototype. An undo of a save and the undo of that undo each make a version, and a pack that removes their records moves the numbers. Rejected: section 1.
- **The metadata in the transaction extension.** A pack removes the transaction row of a kept revision, and one transaction can save several objects. Rejected.
- **The versions in a durable namespace, keyed by tid.** A row cannot name the tid of its own commit. Rejected; the index of D1 (c) works around it with a second write.
- **A read of the marks of one oid** (D1, option (b)): a call of the extension `marks` on the wire, a change of the wire protocol. Not taken; it stays the way out if section 6 and the version rule do not suffice.
- **A component in the registry of the site.** CMFEditions registers no utility for its tools, so no registration reaches its callers. Rejected: the backend changes the classes of the tool objects.
- **A new tool object in place of the stock one.** It changes the oid of the tool. Rejected: the class changes in place (D2).
- **The marks of a deleted object stay**, as the history of CMFEditions stays for `restore`. No call releases them without a read of the marks, so they keep the records forever. Not taken.
- **ADR 0051 and ADR 0053.** The version in a transaction of its own breaks the atomicity of an edit with its version (rejected by the human), and the lock of an edit does not let the acceptance test pass unchanged. Superseded.

## Decisions

The orchestrator took these under a delegation of the human, in the review of pull request #807 and on the card; the human can object there.

- **D1. How the backend lists the kept revisions after a pack: (a).** `history(oid)` gives the kept revisions with the records, with the semantics of section 6: an amendment of ADR 0066, section 7, and of the invariants of `zoe-core`, with no change of the wire or the format. The other options: (b) a read of the marks of one oid, `zoe.Storage._marks_of` in the process, as the prototype does, and a call of the extension `marks` on the wire, a change of the wire protocol, which stays the way out; (c) an index of the backend in a durable namespace, whose tid the first later commit that writes or removes the object fills in.
- **D2. Where the tools come from: (a).** The class of the tool objects of the site changes in place, through the import step of section 2; `zoe convert --to-data-fs` refuses the two classes, and the uninstall step sets the stock classes back. The other option: (b) a patch of the stock classes while the backend is installed in the process, so the database holds no class of the backend.
- **D3. An edit that does not change the modification date: (b).** The save of the backend skips a save without a comment when the object is up to date with its last version (section 2). The other option: (a) a version, as the first prototype did: no object has `version_id`, so plone.app.versioningbehavior always saves.
- **D4. Field diffs through zoe-pickle: (a).** CMFDiffTool stays for the history views, and the diff of records stays in Loupe: the views need the fields of the schema, their labels and the HTML of the text, which only Python has. F36 changes (section 9). The other option: (b) a call of `zoe-py` that gives the changed attributes of two records, for a list of the changed fields without a retrieve.
- **D5. The Python API.** The names of section 11, without `versions(obj)` unless it gets a return shape of public classes; `_marks_of` never ships.
- **D6. The workflow and the security of a retrieved version.** The human decided, on the card, that a retrieve gives the version the workflow state, the workflow history and the permission settings of the working copy (section 3), as the stock modifiers do. The other option: the version as of its tid, with its own workflow and permissions, so a view of an old version applies the security of that time.

## What format 5 declares

Nothing. The marker is an attribute in the state of an object, the marks are those of ADR 0066, and the tombstones of a purge are rows of a durable namespace (ADR 0043).
