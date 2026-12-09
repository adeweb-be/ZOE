# 0069. Versioning from history: a version is a record of the object, marked for pack

Status: proposed. Card ZOE-343, a spike (finding: `docs/spikes/versioning-from-history.md`; prototype: branch `spike/ZOE-343` at `a3853d5`). This record gives the design of F36: a versioning backend of `zoe.plone` that takes the versions of an object from the history of its records in the store, in place of the history storage of CMFEditions, for the sites that opt in. It adds the backend `versioning` to `zoe.plone`, with a profile and the module `zoe.plone.versioning`. With option (a) of D1, it amends section 7 of ADR 0066: `history` gives the kept revisions of an oid. It closes the subject of ADR 0051 and ADR 0053 of the parked card ZOE-212. It changes no message of the ZEO port and declares nothing in ZOE format 5.

## Context

F36 asks for "a zoe.plone versioning behaviour backed by the store's (oid, tid) history and the retention window, replacing CMFEditions storage for sites that opt in; field diffs through zoe-pickle", accepted when "plone.app.versioningbehavior tests green on the behaviour; the history view shows the same versions as CMFEditions on a converted site". The plan of phase 7 decided that pack keeps marked revisions and that the backend marks the records of its versions (Q5, option (a)), and that ZOE format 5 declares no row for the backend (Q2, option (b)).

The code before this record:

- A save of CMFEditions copies the object into `portal_historiesstorage` through ZopeVersionControl, and sets `version_id` on the object. Its number comes from the length of the history.
- plone.app.versioningbehavior saves a version at the creation and at each `ObjectModifiedEvent` of a type with the policy `at_edit_autoversion`: always when the object has no `version_id`, else when `isUpToDate(obj, version_id)` is false.
- CMFEditions registers no utility for its tools. Its callers reach `portal_repository` and `portal_archivist` by acquisition, by attribute or with `getToolByName`.
- Two saves of one versioned Document from one snapshot conflict on the history storage. ZOE-212 found no merge at the vote that gives the history of the saves one after the other (ADR 0051, rejected; ADR 0053, proposed, not adopted).
- A mark of ADR 0066 keeps one record and its blob through a pack, in `pack_kept`. `loadSerial` and `loadBlob` read a kept revision; `history`, `loadBefore` and the iterator do not. A pack removes the row of the transaction of a kept revision. `keep_revision` is a call of `zoe.Storage` and of the native client; the asyncio client, a fork and a `DemoStorage` have no marks.
- Tier 2 (ADR 0046, section 4, rule 3) takes a field that both sides changed to equal values as that value.

The facts of the finding (prototype on `spike/ZOE-343`):

- A marker in the state of the object, with a token and the metadata, tells the versions apart from the other records. The tools of the backend, subclasses of the stock tools, pass the 20 tests of plone.app.versioningbehavior on a `DemoStorage` and on stacked forks, as the stock tools do.
- `test_versioned_saves.py` passes unchanged with the backend (4 of 4), and fails without it (2 of 4, `ConflictError`).
- An edit of B5 `edit` writes 26.0 records and 7.1 KB with the backend, 43.8 records and 12.8 KB with CMFEditions.
- After a pack, `loadSerial` gives the kept records of a version on every storage, but only a private read of the marks in the process gives their tids: through `zoe serve`, the clients list the current version only.
- CMFDiffTool compares two versions of the backend unchanged.

## Decision

### 1. A version is a record of the object

A save sets the attribute `_zoe_version` of the object to the marker: a dict with `token`, a new UUID in hex, `sys_metadata` (`comment`, `principal`, `timestamp`, `originator`, as CMFEditions builds them) and `app_metadata`. The save writes no other record. The record that the commit writes for the object is the version.

The versions of an object are its records, oldest first, whose token differs from the token of the record before them. The backend reads them from `history(oid)` and `loadSerial`, up to the serial of the object in the Connection, and takes the marker out of each pickle with an unpickler that loads no reference. The saves of the current transaction are pending versions: a copy of the object at each save, kept in the data of the transaction. They become one record at the commit, so the last save of one object in one transaction is its version.

The number of a version is its position in the history: the versions of CMFEditions of a converted site first (section 4), then the versions of the backend, with the tombstones of section 5. The backend writes no `version_id` (section 7).

A copy starts a history of its own: a subscriber of `IObjectCopiedEvent` removes the marker from the copy.

The metadata lives in the record, not in the transaction extension, because a pack removes the transaction row of a kept revision (ADR 0066, section 7), and not in a durable namespace, because a row cannot name the tid of its own commit.

### 2. The tools

The backend gives the tool objects `portal_repository` and `portal_archivist` of a site the classes `zoe.plone.versioning.HistoryRepositoryTool` and `HistoryArchivistTool`, subclasses of the stock classes, with the state of the stock tools: the versionable types, the policies and the settings stay. They answer `save`, `applyVersionControl`, `getHistoryMetadata`, `getHistory`, `retrieve`, `revert`, `isUpToDate`, `purge` and `queryHistory` from the history of the store; the calls by history id go to the stock code. The history metadata has the methods of the shadow history that the views call: `getLength(countPurged)`, `retrieve(selector, countPurged)`, `getVersionId`, `getSize` and `len()`. `portal_historiesstorage`, `portal_purgepolicy` and `portal_modifier` stay.

The profile `zoe.plone:versioning` has an import step that swaps the classes and derives the merge policy (section 7). The import step of `zoe.plone:uninstall` gives the stock classes back. The way back keeps the versions of the backend in the history of the store, where the stock tools do not show them; an object without `version_id` gets a new first version of CMFEditions at its next edit. A site whose tools have the classes of the backend needs `zoedb` to load them.

The save of the backend asks `isUpToDate` of the last version when plone.app.versioningbehavior gives no comment, and saves nothing when the object is up to date (D3), so a site gets the versions that CMFEditions gives. The modifiers of CMFEditions do not run at a save: the backend copies nothing.

### 3. Retrieve and revert

`retrieve` opens a historical Connection at the tid of the version, with a transaction manager of its own, and gives its object wrapped in the parent of the working copy. The object and what it holds are as of the tid: annotations, blobs and other persistent sub-objects. The Connection closes at the end of the current transaction. The storage of that Connection falls back to `loadSerial` at the newest kept revision of an oid at or before the tid, which the list of section 5 gives, so a retrieve after a pack reads each record of the version.

`revert` sets the state of the working copy to the state of the version, read through the Connection of the working copy, and the state of each persistent object that the version owns (section 5) to its state in the version. It keeps the current values of `id`, `__name__`, `__parent__`, `_plone.uuid`, `workflow_history`, `__ac_local_roles__`, `__ac_local_roles_block__`, the permission attributes and the marker, as the modifiers of CMFEditions keep them. Then it runs the fixups of CMFEditions: the ids, the catalog and the lock. The revert is not a version; the view of CMFEditions saves one with the policy `version_on_revert`.

### 4. A converted site

The history of an object is the history of CMFEditions in `portal_historiesstorage`, when its history id is registered there, followed by the versions of the backend. A retrieve, a revert and `isUpToDate` of an old version run the stock code. No tool rewrites the old versions. The `version_id` that CMFEditions set stays on the object.

### 5. Pack, marks and purge

At the commit of a save, after the Connection stored its objects, the backend calls `keep_revision(oid, tid, "versions/<token>", transaction)` for the record of the object and for each persistent object that the version owns: the persistent objects that its state reaches, without content items, tools, the children of a container and the attributes that a revert keeps, at most 1,000. `tid` is `None` for a record that the commit writes, else the serial that the Connection read. A hook before the commit adds the new owned objects to the Connection. One owner for each version. A `DemoStorage` has no `keep_revision`, so the backend calls nothing there; a fork and the asyncio client refuse the call before they stage or send anything, and the commit goes on without marks.

`history(oid)` gives the kept revisions of the oid with its records, in tid order (D1, option (a)). So the list of section 1 and the retrieve of section 3 work after a pack on every storage that has marks, in the process and through `zoe serve`.

The purge policy. The save of the backend calls `beforeSaveHook` of `portal_purgepolicy` as CMFEditions does. A purge of a version releases the marks of its owner (`release_revision`) and writes a tombstone, a row of the durable namespace `zoe.plone.versioning` keyed by the oid and the tid of the version, in the transaction of the purge. The list hides a tombstone with `countPurged=False` and numbers it with `countPurged=True`. A retrieve of a purged version gives `retrieveSubstitute` of the policy. The next pack removes the records of a purged version that no other mark keeps; the tombstone keeps the numbers.

### 6. Diffs

The history views compare two retrieved objects with CMFDiffTool, unchanged. The diff of records of `zoe-loupe` stays in Loupe (D4).

### 7. The concurrent saves and `version_id`

The backend writes no `version_id`: two saves from one snapshot would both write N + 1, and rule 3 of tier 2 keeps N + 1. The number is the position in the history. The import step of section 2 adds the strategy `lww` for `_zoe_version` to the fields of the policy that `zoe.plone.merges` derives, beside `modification_date` (`max`). So two saves of different fields of one Document merge at the vote, the merged record holds the marker of the second, and the history holds the versions that the saves give one after the other. Two saves of one field still conflict.

### 8. Names and the public Python API

- The backend `versioning` of `ZOE_PLONE_BACKENDS`, the profiles `zoe.plone:versioning` and `zoe.plone:uninstall`, and the ZCML `versioning.zcml`, as for the other backends of `zoe.plone`.
- The module `zoe.plone.versioning`: `install()`, `installed()`, `install_site(site)`, `uninstall_site(site)`, `HistoryRepositoryTool`, `HistoryArchivistTool`, `versions(obj)`, and the constants `FIELD` (`"_zoe_version"`) and `OWNER_PREFIX` (`"versions/"`).
- The attribute `_zoe_version` in the state of versioned objects, the owner `versions/<token>` of the marks, and the durable namespace `zoe.plone.versioning`.

### 9. ZOE-212

This record closes the subject of ADR 0051 and ADR 0053: with the backend, the concurrent saves of one versioned object merge at the vote, with no lock and no transaction of their own. At the acceptance of this record, ADR 0053 becomes "rejected, superseded by ADR 0069"; ADR 0051 stays rejected. Their numbers stay with ZOE-212, on the branch `card/ZOE-212`. The draft pull request #476 closes without a merge, and its branch stays for the record. `test_versioned_saves.py` merges with ZOE-344, unchanged. A site on the stock tools of CMFEditions keeps the conflict.

### 10. The card

ZOE-344 builds sections 1 to 8, with `test_versioned_saves.py` unchanged, the tests of plone.app.versioningbehavior on the backend, and `test_versioning.py` on `zoe.Storage` and through `zoe serve` with both clients. Its harness runs them with `versioning` in `ZOE_PLONE_BACKENDS`: `just plone zoe backends` sets `locking` only. The amendment of `history` (D1, option (a)) is a change of `zoe-core` in the same card, or a card before it.

## Consequences

- An edit of a versioned Document writes 41 % fewer records and 44 % fewer bytes than with CMFEditions, on the edit of B5 `edit`: the versions take no records of their own.
- A list of the versions costs one `loadSerial` for each record of the object, and a retrieve one historical Connection. An object with many records and few versions pays for its records.
- A version keeps its blob by reference: the backend copies no blob, where CMFEditions clones the blob of a File at each save.
- Two saves of one object in one transaction make one version, where CMFEditions makes two.
- A version on a fork or on a `DemoStorage` has no mark, so a pack of the overlay of a fork can remove it.
- `history` gives more entries on a store with kept revisions (D1, option (a)). A caller that pairs `history` with `loadBefore` meets tids that `loadBefore` does not give; `loadSerial` gives each of them.
- The objects of a site with the backend carry the marker; a site that goes back to the stock tools keeps it, and CMFEditions ignores it.
- The specification gets: F36 with the backend; the section of `zoe.plone` with `versioning`; the section of the marks with the amendment of `history`.

## Alternatives

- **`version_id` with a strategy of tier 2.** Rule 3 keeps N + 1 for two saves that both write N + 1, `max` gives the same, and `sum` adds deltas, not numbers that two saves take from one snapshot. Rejected: the position in the history gives the number.
- **Each record is a version.** No marker; every write of the object, a workflow transition or a lock included, would be a version, and the numbers would not be those of CMFEditions. Rejected.
- **The metadata in the transaction extension.** A pack removes the transaction row of a kept revision, and one transaction can save several objects. Rejected.
- **The versions in a durable namespace, keyed by tid.** A row cannot name the tid of its own commit. Rejected; the index of D1 (c) works around it with a second write.
- **A component in the registry of the site.** CMFEditions registers no utility for its tools, so no registration reaches its callers. Rejected: the backend changes the classes of the tool objects.
- **ADR 0051 and ADR 0053.** The version in a transaction of its own breaks the atomicity of an edit with its version (rejected by the human), and the lock of an edit does not let the acceptance test pass unchanged. Superseded.

## Decisions

The human takes these at the acceptance of this record. Each gives the options and the recommendation; this draft is written with the recommendations. D1 is also a "Stop and ask" on the card.

- **D1. How the backend lists the kept revisions after a pack.** (a) `history(oid)` gives the kept revisions with the records, in tid order: an amendment of ADR 0066, section 7, for `history` only, with no change of the wire or the format; (b) a read of the marks of one oid, `zoe.Storage._marks_of` in the process, as the prototype does, and a call of the extension `marks` on the wire: a change of the wire protocol; (c) an index of the backend in a durable namespace: the save writes the token and the owned records, and the first later commit that writes or removes the object fills in the tid of the version from `history`, while its record is still the current one. Recommendation: (a): the least code, and the owned records of a version come back the same way.
- **D2. Where the tools come from.** (a) the classes of the tool objects of the site, through the import step of section 2; (b) a patch of the stock classes while the backend is installed in the process, so the database holds no class of the backend. Recommendation: (a): the backend is a choice of each site, and the uninstall step gives the stock classes back.
- **D3. An edit that does not change the modification date.** (a) a version, as the prototype does: no object has `version_id`, so plone.app.versioningbehavior always saves; (b) the save of the backend skips a save without a comment when the object is up to date with its last version. Recommendation: (b), so a site gets the versions that CMFEditions gives.
- **D4. Field diffs through zoe-pickle.** (a) CMFDiffTool stays for the history views, and the diff of records stays in Loupe; (b) a call of `zoe-py` that gives the changed attributes of two records, for a list of the changed fields without a retrieve. Recommendation: (a): the views need the fields of the schema, their labels and the HTML of the text, which only Python has.
- **D5. The Python API.** The module `zoe.plone.versioning` and the names of section 8. Recommendation: as section 8.

## What format 5 declares

Nothing. The marker is an attribute in the state of an object, the marks are those of ADR 0066, and the tombstones of a purge are rows of a durable namespace (ADR 0043).
