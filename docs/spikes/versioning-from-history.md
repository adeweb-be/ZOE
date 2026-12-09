# Finding: versioning from history, and the concurrent saves of one versioned object

Card ZOE-343; requirement F36 ("a zoe.plone versioning behaviour backed by the store's (oid, tid) history and the retention window"), the triage rows "Versioning from history" and "Retention rules", ADR 0046 (the merge policy and tier 2), ADR 0066 (the marks of kept revisions), and the parked card ZOE-212 (draft pull request #476: the findings `concurrent-versioned-saves.md` and `versioned-saves-early-locks.md`, ADR 0051, rejected, ADR 0053, proposed, and the acceptance test `test_versioned_saves.py`). The prototype is on the branch `spike/ZOE-343` at [`e575131`](https://github.com/adeweb-be/ZOE/commit/e575131aca331f68d70b70c89a324687dd21329e) and [`a3853d5`](https://github.com/adeweb-be/ZOE/commit/a3853d5f8056bd7168bf704144ef476f72c0c48d), not for merge. The decision that follows is ADR 0069 (proposed).

**Verdict.** A version can be a record of the object itself. A save sets one attribute of the object, the marker `_zoe_version`: a token and the metadata of the version (comment, principal, time). It writes no other record. A record of the object is a version when its token differs from the token of the record before it, and the number of a version is its position in that list. `portal_repository` and `portal_archivist` become subclasses of the stock tools that read this list, so plone.app.versioningbehavior and the history views run unchanged: 20 of 20 tests of plone.app.versioningbehavior pass on the backend, on a test storage and on stacked forks. With the backend, the four tests of `test_versioned_saves.py` pass unchanged: tier 2 merges the two saves, and the history holds what the saves give one after the other. A save of an edit writes 26.0 records and 7.1 KB, where CMFEditions writes 43.8 records and 12.8 KB. A pack keeps the versions through the marks of ADR 0066, and `loadSerial` reads them on every storage; but no read gives their tids through `zoe serve`, so after a pack the clients of `zoe serve` list only the current version. That read is a question for the human (decision D1, on the card).

**The numbers, in short.**

- **plone.app.versioningbehavior** (2.0.5): 20 tests. Stock CMFEditions: 20 pass. The backend on a `DemoStorage` over a `zoe.Storage`: 20 pass. The backend on stacked forks (`ZOE_PLONE_FORKS=1`): 20 pass.
- **`test_versioned_saves.py`**, unchanged: stock CMFEditions, 2 of 4 fail with `ConflictError` on an `OOBTree` of the history storage, as ZOE-212 found. The backend: 4 of 4 pass.
- **`test_versioning.py`** (the prototype): 22 tests pass: 8 on a `zoe.Storage` in the process, 7 through `zoe serve` with the native client, 7 with the client of ZEO (asyncio).
- **The cost of a save**, the edit of B5 `edit` (title and description) on a site in a `zoe.Storage`, the mean of 5 edits: CMFEditions 43.8 records, 12,757 bytes; the backend 26.0 records, 7,115 bytes. The creation of a Document: 176 records, 43,261 bytes against 147 records, 39,449 bytes. The backend marks 1 record for each version of a Document.
- **After a pack**: in the process, 3 of 3 versions of a Document and 2 of 2 blobs of a File come back. Through `zoe serve`, both clients list 1 version, the current one.

## Question

The card asks eight questions: what a version is; the surface that `zoe.plone` replaces and the way back; `retrieve` and `revert` from history on each kind of storage; a converted site; what keeps a version after a pack and how the purge policy maps to a release; field diffs through zoe-pickle; the concurrent saves of ZOE-212 and the attribute `version_id`; the cost of a save. Sections 1 to 8 below answer them in that order.

## Method

- **Code.** `main` at `76082c3`. The prototype adds:
  - `python/zoedb/src/zoe/plone/versioning.py`: the backend `versioning` of `ZOE_PLONE_BACKENDS`. `install()` makes each new Plone site of the process get the tools of the backend, through `addPloneSite`, and gives the marker the strategy `lww` in the merge policy that `zoe.plone.merges` derives. `install_site(site)` and `uninstall_site(site)` swap the classes of the tools. The tools are `HistoryRepositoryTool` and `HistoryArchivistTool`.
  - in `crates/zoe-py/src/storage/mod.rs`: `zoe.Storage._marks_of(oid)`, a private read of the marks of one oid over `Store::marks`, so the backend finds the kept revisions after a pack in the process.
  - the acceptance test `test_versioned_saves.py` of `card/ZOE-212`, unchanged. It imports `copy_records` and `describe` from `test_concurrent_creations.py`; `main` moved them to `helpers.py`, so the branch adds a re-export there.
  - `python/zoedb/src/zoe/plone/tests/test_versioning.py`: retrieve, revert, a diff, a copy, two saves in one transaction, a pack, a blob, a converted site and the cost of a save, on `ZOE_SITE`, `ZOE_SERVE_SITE` and a site of `zoe serve` with the asyncio client.
  - the recipe `just plone zoe versioning [OPTIONS]`, which runs `bin/test` with `ZOE_PLONE_BACKENDS=versioning` by default (an empty value runs on the stock tools), and `plone.app.versioningbehavior [tests]` in the test part.
- **The runs.**
  - `ZOE_PLONE_BACKENDS= just plone zoe versioning -s plone.app.versioningbehavior` (stock) and the same without the variable (the backend), then with `ZOE_PLONE_FORKS=1`.
  - `ZOE_PLONE_BACKENDS= just plone zoe versioning -s zoe.plone -t test_versioned_saves`, then with the backend.
  - `just plone zoe versioning -s plone.app.versioningbehavior -s zoe.plone -t versioningbehavior -t test_versioned_saves -t test_versioning` on `a3853d5`: 46 tests, 0 failures.
- **The cost.** `test_the_cost_of_a_save` reads the records of the last transaction of the store with the iterator of `zoe.Storage`, and counts them and the bytes of their pickles, by class. It runs the same edit as the operation `edit` of B5: it sets the title and the description of a Document and sends `ObjectModifiedEvent`, so plone.app.versioningbehavior saves a version and the catalog reindexes the Document. B5 itself did not run: see "What did not run".
- **The machine.** Apple M3 Pro, 12 CPUs, macOS 27; CPython 3.13; Plone 6.1.5, Zope 5.14.2, ZODB 6.2, Products.CMFEditions 4.0.6, Products.ZopeVersionControl 4.1, plone.app.versioningbehavior 2.0.5, plone.app.contenttypes 4.0.10, Products.CMFDiffTool 4.0.5. Another builder used the machine.
- **The code read**: CMFEditions (`CopyModifyMergeRepositoryTool`, `ArchivistTool`, `ZVCStorageTool`, `KeepLastNVersionsTool`, the views of `browser/`), plone.app.versioningbehavior (`subscribers.py`, `browser.py`, the tests), the history viewlet of plone.app.layout, CMFDiffTool, ZODB's `DB.open(before=...)`, `HistoricalStorageAdapter`, `DemoStorage` and `Connection`, ADR 0043, ADR 0046, ADR 0066, `crates/zoe-loupe/src/diff.rs`.

## Findings

### 1. What a version is

The marker. A save sets `_zoe_version` in the state of the object to a dict: `token`, a new UUID; `sys_metadata`, with `comment`, `principal`, `timestamp` and `originator` as CMFEditions builds them; and `app_metadata`. The record that the commit writes for the object is the version. A write without a save keeps the marker, so it is not a version. The backend reads the list of versions from `history(oid)`: for each record at or before the serial of the object, `loadSerial` gives the pickle, and an unpickler that reads no reference takes the marker out of the state. A record whose token differs from the record before it is a version. The cost is one `loadSerial` for each record of the object. The saves of the current transaction are pending versions: the backend keeps a copy of the object at each save (a pickle copy that shares the other persistent objects) in the data of the transaction. At the commit they become one record, so two saves of one object in one transaction make one version, the last one (`test_two_saves_in_one_transaction_make_one_version`). CMFEditions makes two.

Why the metadata lives in the record:

- A pack that keeps a marked revision removes the row of its transaction (ADR 0066, section 7: "A kept revision has no row in `txns` once the pack removed the row of its transaction"). So the user, the description and the extension of the transaction of a version go at the first pack. The record stays.
- A row of a durable namespace cannot name the tid of its own commit: the tid is not known before the vote.
- The copy of `test_versioned_saves.py` (`copy_records`) keeps the current record of each object, with no extension, no mark and no namespace. The record keeps the marker.

The number. The number of a version is its position in the list: the versions of CMFEditions of a converted site first (section 4), then those of the backend. `retrieve` gives it as `version_id` of the version data. The backend does not write the attribute `version_id` on the object (section 7).

A copy. A copy of an object starts a history of its own: a subscriber of `IObjectCopiedEvent` removes the marker from the copy, and the save at its creation gives it its first version (`test_a_copy_starts_a_history_of_its_own`).

### 2. The surface

CMFEditions registers no utility for its tools. plone.app.versioningbehavior, the views of CMFEditions, the history viewlet and CMFDiffTool reach `portal_repository` and `portal_archivist` by acquisition, by attribute or with `getToolByName`. So a registration in the component registry of a site does not reach them. The prototype puts in place of the two tool objects of the site instances of two subclasses, with the state of the stock tools (the versionable types, the policies, the modifiers); the methods that read or write versions change:

- `HistoryRepositoryTool`: `save`, `applyVersionControl`, `getHistoryMetadata`, `getHistory`, `retrieve`, `revert`, `isUpToDate`; `purge` raises `NotImplementedError` in the prototype.
- `HistoryArchivistTool`: `getHistoryMetadata`, `isUpToDate` and `queryHistory` for an object; the calls by history id go to the stock code.
- The history metadata is a `History` object with the methods of the shadow history that the views call: `getLength(countPurged)`, `retrieve(selector, countPurged)` (a dict with `metadata`), `getVersionId`, `getSize` and `len()`.

`portal_historiesstorage`, `portal_purgepolicy` and `portal_modifier` stay. The way back is `uninstall_site(site)`: the stock classes with the same state. The versions of the backend then stay in the history of the store, and the stock tools do not show them. An object without `version_id` gets a new first version in CMFEditions at its next edit. A site whose tools have the classes of the backend needs `zoedb` installed to load them, as for any class of an add-on. The prototype installs the tools with a patch of `addPloneSite` for the test layers; an instance needs an import step (ADR 0069).

Two differences from CMFEditions remain:

- plone.app.versioningbehavior saves at an edit when the object has no `version_id`, and else when `isUpToDate` is false. With the backend no object has `version_id`, so each `ObjectModifiedEvent` of a type with `at_edit_autoversion` saves a version, also when the modification date did not change. An edit of the edit form changes it, so B5 sees no difference.
- The modifiers of CMFEditions do not run at a save: the backend copies nothing. A blob is a reference to its blob record, which the mark keeps; CMFEditions clones the blob of a File at each save. The modifiers that a revert needs, which keep the identity, the workflow, the local roles and the permissions, are a list of attributes in the backend (section 3).

### 3. `retrieve` and `revert` from history

`retrieve` opens a historical Connection at the tid of the version (`DB.open(before=tid + 1)`) with a transaction manager of its own, gets the object and wraps it in the parent of the working copy, as CMFEditions does. The Connection stays open until the end of the current transaction. So the object and what it holds (its annotations, its blobs and its other persistent sub-objects) are as of that tid, and nothing is copied. A pending version gives its copy.

`revert` sets the state of the working copy to the state of the version, read again through the Connection of the working copy, so its references give the live objects. It does the same for each persistent object that the version owns: the persistent objects that its state reaches, without content items, tools, the children of a container and the attributes that a revert keeps. It keeps the attributes `id`, `__name__`, `__parent__`, `_plone.uuid`, `workflow_history`, `__ac_local_roles__`, `__ac_local_roles_block__`, the permission attributes and the marker. Then it calls the fixups of CMFEditions: the ids, the catalog and the lock. The marker stays, so the revert is not a version; the policy `version_on_revert` of the view that reverts saves one, as with CMFEditions.

The runs (`test_versioning.py`; each line holds for the three sites):

| Case | `zoe.Storage` | `zoe serve`, native | `zoe serve`, asyncio |
| --- | --- | --- | --- |
| three versions of a Document: number, title, comment, principal, `isUpToDate` | pass | pass | pass |
| revert to version 0, then the history | pass | pass | pass |
| the blob of each version of a File, before a pack | `one`, `two` | `one`, `two` | `one`, `two` |
| two saves in one transaction | 3 pending, 1 after the commit | same | same |
| a copy | 1 version of its own | same | same |
| a converted site (section 4) | pass | pass | pass |

On a test storage (a `DemoStorage` over the base of the layer) and on stacked forks, the 20 tests of plone.app.versioningbehavior pass, with their browser tests: the version view, `@@download-version`, `versions_history_form` with the comments and the titles of each version, the copy and paste, and versioned containers. A `DemoStorage` has no marks and a fork refuses them (ADR 0066), so the backend marks nothing there: `keep_revision` raises before it stages anything, and the backend commits without marks. A pack of the overlay of a fork can then remove a version of the fork.

### 4. A converted site

A site that switches keeps the versions of CMFEditions in `portal_historiesstorage`. The `History` of an object reads the stock history first (the history id of `portal_historyidhandler`), then the records of the backend. So the history view shows the old versions with their numbers, and the new versions number on: `test_a_converted_site_keeps_the_versions_of_cmfeditions` saves 2 versions with the stock tools, switches, saves 2 with the backend, and reads `[(0, "Old 0"), (1, "Old 1"), (2, "New 2"), (3, "New 3")]` on each site. A retrieve, a revert and `isUpToDate` of an old version go to the stock code. The Document keeps its `version_id` of CMFEditions (1): plone.app.versioningbehavior then asks `isUpToDate(1)`, the stock code compares the modification date with the old version, and the next edit saves a version. No tool rewrites the old versions.

### 5. Pack, marks and the purge policy

At the commit of a save, a data manager that sorts after the Connection calls `keep_revision(oid, tid, "versions/<token>", transaction)` for the record of the object (`tid` `None`: the record that the commit writes) and for each persistent object that the version owns (`None` when the commit writes it, else its serial). A hook before the commit adds the new owned objects to the Connection, so each has an oid. One owner for each version, as ADR 0066 recommends: a release of one version leaves the marks of the others. A Document of Plone 6.1 owns no other persistent object, so a version marks 1 record; a File marks its record, its `NamedBlobFile` and its blob.

A pack moves the marked records into `pack_kept`, and `loadSerial` and `loadBlob` read them on every storage. Two reads do not: `history` and `loadBefore`. The backend reads the history of a historical Connection through a storage that falls back to `loadSerial` at the newest kept revision before the tid, so a retrieve after a pack reads each record of the version. But it needs the tids of the kept revisions, and only a read of the marks gives them. In the process, `_marks_of` gives them: after a pack, the three versions of a Document and the two blobs of a File come back. Through `zoe serve`, no call gives them, and the clients list only the current version (`test_a_pack_keeps_the_versions`, `test_a_version_holds_the_blob_of_its_time`). The options are the decision D1 of ADR 0069, and a "Stop and ask" on the card: (a) `history` gives the kept revisions too; (b) a read of the marks of one oid, in Python and on the wire; (c) an index of the backend in a durable namespace, whose tid the next write of the object fills in.

The purge policy (not in the prototype). CMFEditions asks `portal_purgepolicy` before each save (`beforeSaveHook`), and `KeepLastNVersionsTool` purges the oldest versions past `maxNumberOfVersionsToKeep` (-1, keep all, by default). The backend calls the same policy at its save, and a purge of a version releases its marks (`release_revision` for each record of the owner `versions/<token>`), so the next pack removes its records. Until that pack, the record is still in the history. So the backend keeps a tombstone for each purged version, a row of a durable namespace keyed by the oid and the tid of the version, written in the transaction of the purge: the list hides it with `countPurged=False`, numbers it with `countPurged=True`, and a retrieve of it gives `retrieveSubstitute` of the policy, the next older version, as CMFEditions does. The tombstone keeps the numbers after the pack. A version whose mark is released and whose records a pack removed is a tombstone: a retrieve gives the substitute, and `loadSerial` of its record raises `POSKeyError`.

### 6. Field diffs

The history view (`@@history`, the history viewlet) and `versions_history_form` compare two retrieved objects with CMFDiffTool: one diff for each field of the schema, with an inline HTML diff for the text. The objects of a retrieve are real objects, so CMFDiffTool runs unchanged: the diff of versions 0 and 2 gives the field `title` on the three sites. The diff of `zoe-loupe` (`crates/zoe-loupe/src/diff.rs`) compares the decoded states of two records: it gives JSON pointers of attributes (`/title`, `/modification_date`, `/_zoe_version`), not fields of a schema, and no call of `zoe-py` reaches it. A diff in Rust would load no object, but the view needs the fields, their labels and the HTML of the text, which only Python has. The diff of records stays in Loupe; CMFDiffTool stays for the view (decision D4).

### 7. The concurrent saves of ZOE-212, and `version_id`

With the backend, a save writes the Document only. Two saves of different fields from one snapshot change the field, `modification_date` (strategy `max`) and the marker (strategy `lww`, which `install()` adds to the fields of the derived policy). Tier 2 merges them at the vote: both commit at the first attempt. The history then holds three records with three tokens: the copy of the layer, the first save and the merged record of the second. So the versions are `("The first title", "The first description")`, `(TITLE, "The first description")` and `(TITLE, DESCRIPTION)`, as the saves give them one after the other. Two saves of one field still raise `ConflictError`, and without a merge policy both saves raise it: the guards of the test hold.

`version_id`. Tier 2 cannot give the two saves two numbers. Rule 3 of ADR 0046, section 4, takes a field that both sides changed to equal values as that value, so two saves that both write N + 1 merge to N + 1, where the saves one after the other give N + 2; `sum` adds deltas, not numbers that two saves take from one snapshot. So the backend writes no `version_id`, and the number is the position, which the history gives. The test compares the `version_id` of the Document with the `version_id` of the last version: with the backend both are `None`, so the check passes and checks nothing. It still checks the versions, their titles and descriptions and their number. Without the backend, the test fails as ZOE-212 found: 2 of 4 tests raise `ConflictError` on an `OOBTree` of the history storage.

Two notes for ZOE-344:

- `test_versioned_saves.py` passes only with the backend. `just plone zoe backends` sets `ZOE_PLONE_BACKENDS=locking`, so the harness line of the plan (`just plone zoe backends -t test_versioned_saves -t test_versioning`) runs it without the backend, and it fails. The recipe must name `versioning`.
- The test imports `copy_records` and `describe` from `test_concurrent_creations.py`; on `main` they are in `helpers.py`. The prototype re-exports them.

### 8. The cost of a save

The records and the bytes of the commit, on a site in a `zoe.Storage` (`test_the_cost_of_a_save`, the mean of 5 edits; the bytes are those of the pickles, before compression):

| Commit | CMFEditions | Backend | Difference |
| --- | ---: | ---: | ---: |
| an edit: records | 43.8 | 26.0 | −17.8 (−41 %) |
| an edit: bytes | 12,757 | 7,115 | −5,642 (−44 %) |
| the creation of a Document: records | 176 | 147 | −29 |
| the creation of a Document: bytes | 43,261 | 39,449 | −3,812 |
| marks for each version | — | 1 | |

The records of the last edit, by class:

| Class | CMFEditions | Backend |
| --- | --- | --- |
| `plone.app.contenttypes.content.Document` | 2, 2,262 B (the Document and its copy in the history) | 1, 1,097 B |
| `Products.ZopeVersionControl` (`ZopeVersion` 2, `VersionInfo` 2, `LogEntry` 1) | 5, 1,264 B | — |
| `Products.CMFEditions` (`ObjectData`, `ShadowHistory`, `ZVCAwareWrapper`) | 3, 729 B | — |
| `Products.CMFUid` (`UniqueIdAnnotation`) and a `PersistentMapping` | 2, 380 B | — |
| BTrees (`IOBTree`, `OOBTree`, `OIBTree`, `IIBTree`, `IITreeSet`): the catalog, and the trees of the history storage | 19, 8,880 B | 12, 5,532 B |
| `BTrees.Length.Length` | 14, 448 B | 13, 416 B |

The record of the Document keeps about its size: 1,097 bytes with the marker, against 1,131 bytes on average for the two Documents of CMFEditions, which hold `version_id`. The backend also makes one `loadSerial` for each record of the object when it lists the versions, and the copy of the object at each save; the measure does not count reads.

## The options and the recommendation

ADR 0069 gives the design with these decisions for the human:

- **D1. How the backend lists the kept revisions after a pack.** (a) `history(oid)` gives them, with the others in tid order: an amendment of ADR 0066, section 7, for `history` only, with no change of the wire or the format; (b) a read of the marks of one oid, `_marks_of` in the process and a call of the extension `marks` on the wire: a change of the wire; (c) an index of the backend in a durable namespace, whose tid the next commit that writes or removes the object fills in. Recommendation: (a).
- **D2. Where the tools come from.** (a) the classes of the tools of the site change, through an import step of a profile of `zoe.plone`, and the uninstall step gives them back; (b) a patch of the stock classes while the backend is installed, so a site without it keeps stock objects. Recommendation: (a): the backend is a choice of each site, and the database holds it.
- **D3. An edit without a change of the modification date.** (a) a version, as the prototype does; (b) the save of the backend compares the modification date with the last version when the subscriber gives no comment, and skips it when they are equal. Recommendation: (b), so a site sees the versions of CMFEditions.
- **D4. Field diffs through zoe-pickle.** (a) CMFDiffTool stays for the view, and the diff of records stays in Loupe; (b) a call of `zoe-py` that gives the changed attributes of two records, for a list of the changed fields without a retrieve. Recommendation: (a): F36 reads "field diffs through zoe-pickle", and the view needs the fields of the schema.

## What becomes of ZOE-212

With the backend, the concurrent saves of one versioned Document merge at the vote, with no lock and no transaction of their own, and the acceptance test of ZOE-212 passes unchanged. So ADR 0069 closes the subject of ADR 0051 (rejected) and ADR 0053 (proposed): ADR 0053 becomes "rejected, superseded by ADR 0069" when ADR 0069 is accepted. Their numbers stay with ZOE-212, on its branch. The draft pull request #476 closes without a merge; its branch stays for the record. `test_versioned_saves.py` merges with ZOE-344, unchanged. A site on the stock tools of CMFEditions keeps the conflict: the backend is the answer.

## What did not run

- **B5.** The measure of question 8 is a test on the commit of one edit, with the edit of B5 `edit`. A B5 run needs a fixture with the backend, and the bytes column of B5 needs `wchar` of Linux: on macOS it shows `–`.
- **The purge policy**: not in the prototype (`purge` raises `NotImplementedError`). Section 5 gives the design.
- **The scenario `zeoclient`**: the suite of plone.app.versioningbehavior on a `DemoStorage` over a client of `zoe serve`. `test_versioning.py` ran through `zoe serve` with both clients, with no `DemoStorage`.
- The tests of Products.CMFEditions: they test the stock tools.
- plone.restapi (`@history`), plone.app.iterate (out of scope), CPython 3.12, 3.14 and 3.14t, and Linux.
- The read sets and the early locks of ZOE-212 with the backend: the saves commit at the first attempt without them.
