# Finding: versioning from history, and the concurrent saves of one versioned object

Card ZOE-343; requirement F36 ("a zoe.plone versioning behaviour backed by the store's (oid, tid) history and the retention window"), the triage rows "Versioning from history" and "Retention rules", ADR 0046 (the merge policy and tier 2), ADR 0066 (the marks of kept revisions), and the card ZOE-212 (draft pull request #476: the findings `concurrent-versioned-saves.md` and `versioned-saves-early-locks.md`, ADR 0051, rejected, ADR 0053, rejected and superseded by ADR 0069, and the acceptance test `test_versioned_saves.py`). The prototype is on the branch `spike/ZOE-343`, not for merge: [`e575131`](https://github.com/adeweb-be/ZOE/commit/e575131aca331f68d70b70c89a324687dd21329e) and [`a3853d5`](https://github.com/adeweb-be/ZOE/commit/a3853d5f8056bd7168bf704144ef476f72c0c48d) for the first review, [`0251711`](https://github.com/adeweb-be/ZOE/commit/0251711c05325a973c0fb582dec684d7ff46fb4d) and [`cc1d99e`](https://github.com/adeweb-be/ZOE/commit/cc1d99ef18bf44950c8284f6250bb9bb96efcadc) for the edits of the review on #807. The decision that follows is ADR 0069 (proposed).

**Verdict.** A version can be a record of the object itself. A save sets one attribute of the object, the marker `_zoe_version`: a token, the oid of the object and the metadata of the version (comment, principal, time). It writes no other record. A record of the object is a version when it is the first record that holds the token of its marker and the marker names the oid of the object; the number of a version is its position in that list. So an undo of a save, the undo of that undo and a copy of the state make no version, and a pack moves no number. `portal_repository` and `portal_archivist` change their class in place to subclasses of the stock tools that read this list, so plone.app.versioningbehavior and the history views run unchanged: 20 of 20 tests of plone.app.versioningbehavior pass on the backend, on a test storage and on stacked forks. With the backend, the four tests of `test_versioned_saves.py` pass unchanged: tier 2 merges the two saves, and the history holds what the saves give one after the other. A save of an edit writes 40 % fewer records and 34 % fewer bytes than CMFEditions. A pack keeps the versions through the marks of ADR 0066, and `loadSerial` reads them on every storage. Through `zoe serve`, no read gives their tids yet, so after a pack the clients list only the current version: decision D1 answers it with option (a), `history` gives the kept revisions (ADR 0069, section 6).

**The numbers, in short** (the runs on `cc1d99e`).

- **plone.app.versioningbehavior** (2.0.5): 20 tests. Stock CMFEditions: 20 pass. The backend on a `DemoStorage` over a `zoe.Storage`: 20 pass. The backend on stacked forks (`ZOE_PLONE_FORKS=1`): 20 pass.
- **`test_versioned_saves.py`**, unchanged: stock CMFEditions, 2 of 4 fail with `ConflictError` on an `OOBTree` of the history storage, as ZOE-212 found. The backend: 4 of 4 pass.
- **`test_versioning.py`** (the prototype): 30 tests pass: 12 on a `zoe.Storage` in the process, 9 through `zoe serve` with the native client, 9 with the client of ZEO (asyncio).
- **The run of the three sets together**: 54 tests, 0 failures.
- **The cost of a save**, the edit of B5 `edit` (title and description) on a site in a `zoe.Storage`, the mean of 5 edits: CMFEditions 42.0 records, 15,448 bytes; the backend 25.2 records, 10,229 bytes. The backend marks 1 record for each version of a Document.
- **The cost of a listing**: a Document with 6 records lists its 6 versions with 1 `history` and 6 `loadSerial`; a second listing in the transaction costs no call.
- **After a pack**, in the process: 3 of 3 versions of a Document, 2 of 2 blobs of a File, the 2 versions of a folder and the 2 versions of a Document after an undo and its undo come back with their numbers; a revert after a pack with garbage collection gives back the blob of version 0 under a new oid. Through `zoe serve`, both clients list 1 version, the current one (D1).

## Question

The card asks eight questions: what a version is; the surface that `zoe.plone` replaces and the way back; `retrieve` and `revert` from history on each kind of storage; a converted site; what keeps a version after a pack and how the purge policy maps to a release; field diffs through zoe-pickle; the concurrent saves of ZOE-212 and the attribute `version_id`; the cost of a save. Sections 1 to 8 below answer them in that order.

## Method

- **Code.** `main` at `76082c3`. The prototype adds:
  - `python/zoedb/src/zoe/plone/versioning.py`: the backend `versioning` of `ZOE_PLONE_BACKENDS`. `install()` makes each new Plone site of the process get the tools of the backend, through `addPloneSite`, and gives the marker the strategy `lww` in the merge policy that `zoe.plone.merges` derives. `install_site(site)` and `uninstall_site(site)` change the class of the tools in place. The tools are `HistoryRepositoryTool` and `HistoryArchivistTool`.
  - in `crates/zoe-py/src/storage/mod.rs`: `zoe.Storage._marks_of(oid)`, a private read of the marks of one oid over `Store::marks`, so the backend finds the kept revisions after a pack in the process. It stands in for the `history` of D1 (a), and never ships.
  - the acceptance test `test_versioned_saves.py` of `card/ZOE-212`, unchanged. It imports `copy_records` and `describe` from `test_concurrent_creations.py`; `main` moved them to `helpers.py`, so the branch adds a re-export there.
  - `python/zoedb/src/zoe/plone/tests/test_versioning.py`: retrieve, revert, a diff, a copy, two saves in one transaction, an undo and its undo, a pack, a blob, the version of a folder, a converted site, a revert after a pack with garbage collection, and the cost of a save and of a listing, on `ZOE_SITE`, `ZOE_SERVE_SITE` and a site of `zoe serve` with the asyncio client.
  - the recipe `just plone zoe versioning [OPTIONS]`, which runs `bin/test` with `ZOE_PLONE_BACKENDS=versioning` by default (an empty value runs on the stock tools), and `plone.app.versioningbehavior [tests]` in the test part.
- **The runs**, on `cc1d99e`, one after the other:
  - `ZOE_PLONE_BACKENDS= just plone zoe versioning -s plone.app.versioningbehavior` (stock), the same without the variable (the backend), then with `ZOE_PLONE_FORKS=1`: 20 tests each, 0 failures.
  - `ZOE_PLONE_BACKENDS= just plone zoe versioning -s zoe.plone -t test_versioned_saves`: 4 tests, 2 failures.
  - `just plone zoe versioning -s plone.app.versioningbehavior -s zoe.plone -t versioningbehavior -t test_versioned_saves -t test_versioning`: 54 tests, 0 failures.
- **The cost.** `test_the_cost_of_a_save` reads the records of the last transaction of the store with the iterator of `zoe.Storage`, and counts them and the bytes of their pickles, by class. It runs the same edit as the operation `edit` of B5: it sets the title and the description of a Document and sends `ObjectModifiedEvent`, so plone.app.versioningbehavior saves a version and the catalog reindexes the Document. `test_the_cost_of_a_listing` counts the calls of the storage that a listing, `getHistory` and a save make. B5 itself did not run: see "What did not run".
- **The machine.** Apple M3 Pro, 12 CPUs, macOS 27; CPython 3.13; Plone 6.1.5, Zope 5.14.2, ZODB 6.2, Products.CMFEditions 4.0.6, Products.ZopeVersionControl 4.1, plone.app.versioningbehavior 2.0.5, plone.app.contenttypes 4.0.10, Products.CMFDiffTool 4.0.5. Another builder used the machine.
- **The code read**: CMFEditions (`CopyModifyMergeRepositoryTool`, `ArchivistTool`, `ZVCStorageTool`, `KeepLastNVersionsTool`, `StandardModifiers`, the views of `browser/`), plone.app.versioningbehavior (`subscribers.py`, `browser.py`, the tests), the history viewlet of plone.app.layout, CMFDiffTool, ZODB's `DB.open(before=...)`, `HistoricalStorageAdapter`, `DemoStorage` and `Connection`, ADR 0043, ADR 0046, ADR 0066, `crates/zoe-loupe/src/diff.rs`, the marks of `zoe-client`.

## Findings

### 1. What a version is

The marker. A save sets `_zoe_version` in the state of the object to a dict: `token`, a new UUID; `oid`, which a hook before the commit sets, so a new object gets it too; `sys_metadata`, with `comment`, `principal`, `timestamp` and `originator` as CMFEditions builds them; and `app_metadata`. The record that the commit writes for the object is the version.

The version rule. The backend reads the list of versions from `history(oid)`: for each record at or before the serial of the object, `loadSerial` gives the pickle, and an unpickler that reads no reference takes the marker out of the state. A record is a version when it is the first record that holds the token of its marker, and the marker names the oid of the object. So:

- A write without a save keeps the marker: it is not a version.
- An undo of a save gives back the record of the version before it, with its token; the undo of that undo gives back the token of the save. Neither is a version: `test_an_undo_of_a_save_makes_no_version` reads `[(0, "Undo 0"), (1, "Undo 1")]` after the undo, after the undo of the undo, and after a pack, with the title of the Document `Undo 0`, then `Undo 1`.
- A copy of the state names another oid: no version.
- The first record of a token is the record that the save marked, so a pack keeps it, and the numbers do not move after a pack. With the first rule of the prototype (a token that differs from the record before), the undo and its undo each made a version, and a pack that removed them moved the numbers.

The saves of the current transaction are pending versions: the backend keeps a copy of the object at each save (a pickle copy that shares the other persistent objects) in the data of the transaction. At the commit they become one record, so two saves of one object in one transaction make one version, the last one (`test_two_saves_in_one_transaction_make_one_version`). CMFEditions makes two.

Why the metadata lives in the record:

- A pack that keeps a marked revision removes the row of its transaction (ADR 0066, section 7: "A kept revision has no row in `txns` once the pack removed the row of its transaction"). So the user, the description and the extension of the transaction of a version go at the first pack. The record stays.
- A row of a durable namespace cannot name the tid of its own commit: the tid is not known before the vote.
- The copy of `test_versioned_saves.py` (`copy_records`) keeps the current record of each object, with no extension, no mark and no namespace. The record keeps the marker.

The number. The number of a version is its position in the list: the versions of CMFEditions of a converted site first (section 4), then those of the backend. `retrieve` gives it as `version_id` of the version data. The backend does not write the attribute `version_id` on the object (section 7).

A copy. A copy of an object starts a history of its own: a subscriber of `IObjectCopiedEvent` removes the marker from the copy, and the save at its creation gives it its first version (`test_a_copy_starts_a_history_of_its_own`).

### 2. The surface

CMFEditions registers no utility for its tools. plone.app.versioningbehavior, the views of CMFEditions, the history viewlet and CMFDiffTool reach `portal_repository` and `portal_archivist` by acquisition, by attribute or with `getToolByName`. So a registration in the component registry of a site does not reach them. The prototype changes the class of the two tool objects of the site in place (`__class__`): the oid and the state of the stock tools stay (the versionable types, the policies, the modifiers). The methods that read or write versions change:

- `HistoryRepositoryTool`: `save`, `applyVersionControl`, `getHistoryMetadata`, `getHistory`, `retrieve`, `revert`, `isUpToDate`; `purge` raises `NotImplementedError` in the prototype.
- `HistoryArchivistTool`: `getHistoryMetadata`, `isUpToDate` and `queryHistory` for an object; the calls by history id go to the stock code.
- The history metadata is a `History` object with the methods of the shadow history that the views call: `getLength(countPurged)`, `retrieve(selector, countPurged)` (a dict with `metadata`), `getVersionId`, `getSize` and `len()`.

`portal_historiesstorage`, `portal_purgepolicy` and `portal_modifier` stay. The way back is `uninstall_site(site)`: the stock classes in place. The versions of the backend then stay in the history of the store, and the stock tools do not show them. An object without `version_id` gets a new first version in CMFEditions at its next edit. A site whose tools have the classes of the backend needs `zoedb` installed to load them, so ADR 0069 adds the two classes to the guard of `zoe convert --to-data-fs`. The prototype installs the tools with a patch of `addPloneSite` for the test layers; an instance needs an import step (ADR 0069, section 2).

A save without a comment of an object that is up to date with its last version makes no version (D3, option (b)). plone.app.versioningbehavior saves at an edit when the object has no `version_id`, and with the backend no object has it, so the subscriber calls `save` at each `ObjectModifiedEvent`; the check makes the versions those of CMFEditions. `test_the_cost_of_a_listing` calls `save` without a comment on a Document that is up to date: 6 versions stay 6, and the next edit makes the seventh. CMFEditions' own `save` always saves, so this is a change of behaviour of `save`.

The modifiers of CMFEditions do not run at a save: the backend copies nothing. A blob is a reference to its blob record, which the mark keeps; CMFEditions clones the blob of a File at each save. The modifiers that a revert needs, which keep the identity, the workflow, the local roles, the permissions and the children of a folder, are rules of the backend (section 3).

### 3. `retrieve` and `revert` from history

`retrieve` opens a historical Connection at the tid of the version (`DB.open(before=tid + 1)`) with a transaction manager of its own, gets the object and wraps it in the parent of the working copy, as CMFEditions does. The Connection stays open until the end of the current transaction. So the object and what it holds (its annotations, its blobs and its other persistent sub-objects) are as of that tid, and nothing is copied. A pending version gives its copy. After a pack, the storage of the Connection reads the newest kept revision of an oid at or before the tid, and when there is none, the current record of the oid.

A folder. CMFEditions treats the children of a folder as outside references (`OMOutsideChildrensModifier`): a retrieve gives the children of the working copy, and copies the two annotations of the order of plone.folder from the working copy. The backend does the same: the version of a folder takes `_tree`, `_mt_index`, `_count`, `_objects` and the order from the working copy. `test_a_folder_version_holds_the_current_children` saves a folder with one child, adds a second, saves again, and reads `[("Box 0", ["first", "second"]), ("Box 1", ["first", "second"])]` before and after a pack, with no `POSKeyError`; a revert to version 0 gives `("Box 0", ["first", "second"])`. Without the order of the working copy, version 0 listed `["first"]` over the children of now.

`revert` sets the state of the working copy to the state of the version. It maps each persistent object of the version to the Connection of the working copy. An object that the version does not own is the live object of its oid. An object that the version owns (the persistent objects that its state reaches, without content items, tools, the children of a container and the attributes that a revert keeps) gets its state in the version: the live object of its oid when the oid has a current record, else a new object with a new oid, and a copy of the data for a blob. `test_a_revert_after_a_pack_copies_a_blob_that_the_pack_kept` replaces the file of a File, packs with garbage collection, checks that `load` of the old `NamedBlobFile` and of its blob raises `POSKeyError` (the pack moved them into `pack_kept`), reverts to version 0, and reads `b"one"` under two new oids; the two versions still give `b"one"` and `b"two"` after a second pack.

The revert keeps the attributes `id`, `__name__`, `__parent__`, `_plone.uuid`, `workflow_history`, `__ac_local_roles__`, `__ac_local_roles_block__`, the permission attributes, the marker, and the children with their order. Then it calls the fixups of CMFEditions: the ids, the catalog and the lock. The marker stays, so the revert is not a version; the policy `version_on_revert` of the view that reverts saves one, as with CMFEditions.

The runs (`test_versioning.py`):

| Case | `zoe.Storage` | `zoe serve`, native | `zoe serve`, asyncio |
| --- | --- | --- | --- |
| three versions of a Document: number, title, comment, principal, `isUpToDate` | pass | pass | pass |
| revert to version 0, then the history | pass | pass | pass |
| the blob of each version of a File, before a pack | `one`, `two` | `one`, `two` | `one`, `two` |
| two saves in one transaction | 3 pending, 1 after the commit | same | same |
| a copy | 1 version of its own | same | same |
| an undo of a save and its undo | 2 versions, then 2 | same | same |
| the versions of a folder, before a pack | the current children | same | same |
| a converted site (section 4) | pass | pass | pass |
| a revert after a pack with garbage collection | `one`, new oids | not run | not run |

On a test storage (a `DemoStorage` over the base of the layer) and on stacked forks, the 20 tests of plone.app.versioningbehavior pass, with their browser tests: the version view, `@@download-version`, `versions_history_form` with the comments and the titles of each version, the copy and paste, and versioned containers. A `DemoStorage` has no `keep_revision`, and a fork refuses it before it stages anything (ADR 0066), so the backend marks nothing there and commits without marks. A pack of the overlay of a fork can then remove a version of the fork. ADR 0069 accepts these two storages with a warning, and refuses the other storages without marks at the import step: the asyncio client and a stock `ClientStorage`, where a pack loses every version but the last.

### 4. A converted site

A site that switches keeps the versions of CMFEditions in `portal_historiesstorage`. The `History` of an object reads the stock history first (the history id of `portal_historyidhandler`), then the records of the backend. So the history view shows the old versions with their numbers, and the new versions number on: `test_a_converted_site_keeps_the_versions_of_cmfeditions` saves 2 versions with the stock tools, switches, saves 2 with the backend, and reads `[(0, "Old 0"), (1, "Old 1"), (2, "New 2"), (3, "New 3")]` on each site. A retrieve, a revert and `isUpToDate` of an old version go to the stock code. The Document keeps its `version_id` of CMFEditions (1): plone.app.versioningbehavior then asks `isUpToDate(1)`, the stock code compares the modification date with the old version, and the next edit saves a version. No tool rewrites the old versions.

### 5. Pack, marks and the purge policy

At the commit of a save, a data manager that sorts after the Connection calls `keep_revision(oid, tid, "versions/<token>", transaction)` for the record of the object (`tid` `None`: the record that the commit writes) and for each persistent object that the version owns (`None` when the commit writes it, else its serial). A hook before the commit adds the new owned objects to the Connection, so each has an oid. One owner for each version, as ADR 0066 recommends: a release of one version leaves the marks of the others. A Document of Plone 6.1 owns no other persistent object, so a version marks 1 record; a File marks its record, its `NamedBlobFile` and its blob.

A pack moves the marked records into `pack_kept`, and `loadSerial` and `loadBlob` read them on every storage. Two reads do not: `history` and `loadBefore`. The backend needs the tids of the kept revisions, and only a read of the marks gives them. In the process, `_marks_of` gives them: after a pack, the versions of a Document, of a File and of a folder come back with their numbers. Through `zoe serve`, no call gives them, and the clients list only the current version (`test_a_pack_keeps_the_versions`, `test_a_version_holds_the_blob_of_its_time`). Decision D1 takes option (a): `history(oid)` gives the kept revisions too, newest first, with an empty user and description when the row of the transaction is gone (ADR 0069, section 6). The prototype does not build it; `_marks_of` stands in for it in the process.

The purge policy (not in the prototype). CMFEditions asks `portal_purgepolicy` before each save (`beforeSaveHook`), and `KeepLastNVersionsTool` purges the oldest versions past `maxNumberOfVersionsToKeep` (-1, keep all, by default). ADR 0069, section 7, gives the design: the backend calls the same policy at its save; a purge finds the marks of the version with no read of the marks (the record of the version from the listing, and the owned records from a walk of the version at its tid), releases them, and writes a tombstone, a row of a durable namespace keyed by the oid and the token of the version. The list hides a tombstone with `countPurged=False` and numbers it with `countPurged=True`, and a retrieve of it gives `retrieveSubstitute` of the policy, as CMFEditions does. The tombstone keeps the numbers after the pack. The delete of an object releases the marks of its versions and removes its tombstones.

### 6. Field diffs

The history view (`@@history`, the history viewlet) and `versions_history_form` compare two retrieved objects with CMFDiffTool: one diff for each field of the schema, with an inline HTML diff for the text. The objects of a retrieve are real objects, so CMFDiffTool runs unchanged: the diff of versions 0 and 2 gives the field `title` on the three sites. The diff of `zoe-loupe` (`crates/zoe-loupe/src/diff.rs`) compares the decoded states of two records: it gives JSON pointers of attributes (`/title`, `/modification_date`, `/_zoe_version`), not fields of a schema, and no call of `zoe-py` reaches it. A diff in Rust would load no object, but the view needs the fields, their labels and the HTML of the text, which only Python has. The diff of records stays in Loupe; CMFDiffTool stays for the view (decision D4). This amends F36, which reads "field diffs through zoe-pickle" (ADR 0069, section 9).

### 7. The concurrent saves of ZOE-212, and `version_id`

With the backend, a save writes the Document only. Two saves of different fields from one snapshot change the field, `modification_date` (strategy `max`) and the marker (strategy `lww`, which `install()` adds to the fields of the derived policy). Tier 2 merges them at the vote: both commit at the first attempt. The history then holds three records with three tokens: the copy of the layer, the first save and the merged record of the second. So the versions are `("The first title", "The first description")`, `(TITLE, "The first description")` and `(TITLE, DESCRIPTION)`, as the saves give them one after the other. Two saves of one field still raise `ConflictError`, and without a merge policy both saves raise it: the guards of the test hold.

`version_id`, a decision of ADR 0069 (section 10). The backend never writes `version_id`. Rule 3 of ADR 0046, section 4, takes a field that both sides changed to equal values as that value, so two saves that both write N + 1 merge to N + 1, where the saves one after the other give N + 2: the two versions would have the same number, the conflict of ZOE-212 in another form. `sum` adds deltas, not numbers that two saves take from one snapshot. The number is the position, which the history gives. The test stays as it is and passes: it compares the `version_id` of the Document with the `version_id` of the last version, and under the backend both are `None` in the run of the concurrent saves and in the run of the saves one after the other, so that part of the comparison holds no value. The test still compares the versions, their order, their titles and descriptions, and the Document. Without the backend, the test fails as ZOE-212 found: 2 of 4 tests raise `ConflictError` on an `OOBTree` of the history storage.

Two notes for ZOE-344:

- `test_versioned_saves.py` passes only with the backend. `just plone zoe backends` sets `ZOE_PLONE_BACKENDS=locking`, so the harness line of the plan (`just plone zoe backends -t test_versioned_saves -t test_versioning`) runs it without the backend, and it fails. The recipe must name `versioning`.
- The test imports `copy_records` and `describe` from `test_concurrent_creations.py`; on `main` they are in `helpers.py`. The prototype re-exports them.

### 8. The cost of a save, and of the reads

The records and the bytes of the commit, on a site in a `zoe.Storage` (`test_the_cost_of_a_save`, the mean of 5 edits; the bytes are those of the pickles, before compression):

| Commit | CMFEditions | Backend | Difference |
| --- | ---: | ---: | ---: |
| an edit: records | 42.0 | 25.2 | −16.8 (−40 %) |
| an edit: bytes | 15,448 | 10,229 | −5,219 (−34 %) |
| the creation of a Document: records | 176 | 147 | −29 |
| the creation of a Document: bytes | 52,810 | 49,019 | −3,791 |
| marks for each version | — | 1 | |

The bytes of the catalog trees grow with the objects that the tests before it left in the site, so they change from run to run; the run on `a3853d5` gave −41 % records and −44 % bytes. The records of the last edit, by class:

| Class | CMFEditions | Backend |
| --- | --- | --- |
| `plone.app.contenttypes.content.Document` | 2, 2,262 B (the Document and its copy in the history) | 1, 1,119 B |
| `Products.ZopeVersionControl` (`ZopeVersion` 2, `VersionInfo` 2, `LogEntry` 1) | 5, 1,266 B | — |
| `Products.CMFEditions` (`ObjectData`, `ShadowHistory`, `ZVCAwareWrapper`) | 3, 729 B | — |
| `Products.CMFUid` (`UniqueIdAnnotation`) and a `PersistentMapping` | 2, 380 B | — |
| BTrees (`IOBTree`, `OOBTree`, `IIBTree`, `IITreeSet`): the catalog, and the trees of the history storage | 17, 10,932 B | 12, 8,636 B |
| `BTrees.Length.Length` | 13, 416 B | 13, 416 B |

The record of the Document keeps about its size: 1,119 bytes with the marker and its oid, against 1,131 bytes on average for the two Documents of CMFEditions, which hold `version_id`.

The reads (`test_the_cost_of_a_listing`, a Document with 6 records and 6 versions, in the process):

| Operation | Calls of the storage |
| --- | --- |
| a listing (`getHistoryMetadata`) | 1 `history`, 6 `loadSerial`, 1 `_marks_of` |
| a second listing in the same transaction | none |
| `getHistory` and the title of each version | 2 `loadBefore` |
| a save without a comment of an object up to date | 1 `history`, 6 `loadSerial`, 1 `_marks_of`; no version |
| an edit with its save | 1 `history`, 6 `loadSerial`, 1 `_marks_of` |

A listing costs one `loadSerial` for each record of the object. The backend keeps it in the data of the transaction, under the storage, the oid and the serial, so the next listing of the object in the transaction costs nothing. `getHistory` opens one historical Connection for each version; the DB keeps the cache of a historical Connection for the next open at the same tid, so only 2 of the 6 versions loaded their record. The save of an edit lists the object once and reads its last version for the check of D3. Through `zoe serve`, each call is one round trip, and each mark is one message without a reply. Under D1 (a) the read of the marks goes, and the read of the tombstones of section 5 comes: one range read. ADR 0069, section 8, gives the cost in round trips.

## The decisions

The orchestrator took them under a delegation of the human, in the review of pull request #807; the human can object there. ADR 0069 gives them with the other options:

- **D1. How the backend lists the kept revisions after a pack: (a).** `history(oid)` gives them with the records, newest first, as `IStorage.history` gives them: an amendment of ADR 0066, section 7, and of the invariants of `zoe-core`, with no change of the wire or the format. (b), a read of the marks on the wire, stays the way out.
- **D2. Where the tools come from: (a).** The class of the tools of the site changes in place, through an import step of a profile of `zoe.plone`; the two classes join `PLONE_CLASSES`, and the uninstall step sets the stock classes back.
- **D3. An edit without a change of the modification date: (b).** A save without a comment of an object that is up to date with its last version makes no version.
- **D4. Field diffs through zoe-pickle: (a).** CMFDiffTool stays for the view, and the diff of records stays in Loupe; F36 changes.
- **D5. The Python API.** The names of ADR 0069, section 11, without `versions(obj)`; `_marks_of` never ships.

## What becomes of ZOE-212

With the backend, the concurrent saves of one versioned Document merge at the vote, with no lock and no transaction of their own, and the acceptance test of ZOE-212 passes unchanged. So ADR 0069 closes the subject of ADR 0051 (rejected) and ADR 0053 (rejected and superseded by ADR 0069). Their files on `main` are stubs; their full text stays on the branch `card/ZOE-212`. The draft pull request #476 closes without a merge when ADR 0069 is accepted; its branch stays for the record. `test_versioned_saves.py` merges with ZOE-344, unchanged. A site on the stock tools of CMFEditions keeps the conflict: the backend is the answer.

## What did not run

- **B5.** The measure of question 8 is a test on the commit of one edit, with the edit of B5 `edit`. A B5 run needs a fixture with the backend, and the bytes column of B5 needs `wchar` of Linux: on macOS it shows `–`.
- **The purge policy and the delete of an object**: not in the prototype (`purge` raises `NotImplementedError`). ADR 0069, section 7, gives the design.
- **`history` with the kept revisions** (D1 (a)): not built. The prototype reads the marks of an oid with `_marks_of` in the process.
- **The refusal of a storage without marks**, the import step and the guard of `zoe convert --to-data-fs` with the two classes: not in the prototype, which installs the backend on the asyncio client too, to measure it.
- **The scenario `zeoclient`**: the suite of plone.app.versioningbehavior on a `DemoStorage` over a client of `zoe serve`. `test_versioning.py` ran through `zoe serve` with both clients, with no `DemoStorage`.
- **The tests of the repository of CMFEditions**: they test the stock tools. ZOE-344 runs them against the backend as a suite of its API.
- **plone.restapi `@history`**: it reads the keys `review_state`, `parent` and `approxSize` of `sys_metadata`, which the marker of the prototype does not hold.
- plone.app.iterate (out of scope), CPython 3.12, 3.14 and 3.14t, and Linux.
- The read sets and the early locks of ZOE-212 with the backend: the saves commit at the first attempt without them.
