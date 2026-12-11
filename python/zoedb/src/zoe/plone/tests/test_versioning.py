"""Acceptance test of the versioning backend of `zoe.plone`
(`zoe.plone.versioning`, ADR 0069): the versions of a Document come from
the history of its records in the store.

The cases run on two sites with no `DemoStorage` on them: a `zoe.Storage`
in the process (`ZOE_SITE`), and `zoe serve` with the native client
(`ZOE_SERVE_SITE`). Each new Plone site of the test layers gets the tools
of the backend, as the import step of `zoe.plone:versioning` gives them.
A third site, `zoe serve` with the asyncio client of `zoe.zeo`, keeps no
marks: its site keeps the stock tools, and the import step refuses it.
The history service of plone.restapi runs on its own layer, whose site is
in a `DemoStorage`. The cases run only when ZOE_PLONE_BACKENDS names
`versioning`: `just plone zoe versioning -s zoe.plone -t test_versioning`.

The cases check:

- a save of a Document commits no record of `portal_historiesstorage`;
- the history lists a version for each save, with its user, comment and
  time, and a retrieve gives the fields as of that save, a blob included;
- a revert writes one transaction, and the Document equals the version;
- two saves in one transaction make one version, and a copy starts a
  history of its own;
- after a pack past its tid, a version still retrieves with its fields,
  its blob and its owned objects, and the version of a folder holds the
  current children;
- the purge policy purges a version: it keeps its number, and after the
  next pack its retrieve gives the next version, as CMFEditions does;
- a delete releases the marks of the versions, so the next pack removes
  them, and removes their tombstones;
- on a site with three versions saved by CMFEditions before the backend,
  the history shows those three and then the new ones, in order;
  `uninstall_site` gives CMFEditions back, and the old versions still
  show.

Some cases print what they measure, in lines that start with
`versioning:`, for the pull request.
"""

import collections
import contextlib
import time
import unittest

import transaction
from Acquisition import aq_base
from plone.app.testing import SITE_OWNER_NAME
from plone.testing import zope as zope_testing
from Testing.makerequest import makerequest
from ZODB.DB import DB
from ZODB.DemoStorage import DemoStorage
from ZODB.POSException import POSKeyError, Unsupported
from ZODB.utils import get_pickle_metadata, p64, u64
from zope.component.hooks import getSite, setSite
from zope.event import notify
from zope.globalrequest import clearRequest, getRequest, setRequest
from zope.lifecycleevent import Attributes, ObjectModifiedEvent

from zoe.plone import testing as zoe_testing
from zoe.plone import versioning

# The number of edits of the measure of a save.
EDITS = 5


class AsyncioServeSite(zoe_testing.ZoeServeSite):
    """The site of `ZOE_SERVE_SITE` with the client of ZEO (asyncio) of
    `zoe.zeo.ClientStorage`, which has no marks."""

    def open(self, directory):
        import zoe.zeo
        from zoe.testing import ZoeServer

        server = ZoeServer(f"{directory}/zoe").start(60)
        self["zoeServer"] = server
        return zoe.zeo.ClientStorage(
            server.address,
            native=False,
            blob_dir=f"{directory}/blobs",
            shared_blob_dir=False,
            wait_timeout=60,
        )


_layers = {}


def asyncio_site():
    if "asyncio" not in _layers:
        from plone.app.testing import PLONE_FIXTURE

        _layers["asyncio"] = AsyncioServeSite(
            bases=(PLONE_FIXTURE,), name="ZoeAsyncioSite"
        )
    return _layers["asyncio"]


def restapi_testing():
    if "restapi" not in _layers:
        from plone.restapi.testing import PLONE_RESTAPI_DX_INTEGRATION_TESTING

        _layers["restapi"] = PLONE_RESTAPI_DX_INTEGRATION_TESTING
    return _layers["restapi"]


@contextlib.contextmanager
def opened(db):
    """Open a connection of `db` with the transaction manager of the
    thread, log in as the site owner and make the site the current site.
    Yield the site. At the end, abort the transaction."""
    old = getSite()
    request = getRequest()
    connection = db.open()
    try:
        app = makerequest(connection.root()["Application"])
        setRequest(app.REQUEST)
        zope_testing.login(app["acl_users"], SITE_OWNER_NAME)
        site = app["plone"]
        setSite(site)
        transaction.begin()
        yield site
    finally:
        transaction.abort()
        zope_testing.logout()
        clearRequest()
        connection.close()
        setSite(old)
        if request is not None:
            setRequest(request)


def edit(document, **fields):
    """Set `fields` of `document`, then send `ObjectModifiedEvent`, as the
    edit form does."""
    from plone.app.dexterity.behaviors.metadata import IDublinCore

    for name, value in fields.items():
        setattr(document, name, value)
    names = [f"IDublinCore.{name}" for name in fields]
    notify(ObjectModifiedEvent(document, Attributes(IDublinCore, *names)))


def titles(site, document):
    """Return the version id and the title of each version of `document`."""
    repository = site.portal_repository
    history = repository.getHistoryMetadata(document)
    found = []
    for selector in range(history.getLength(countPurged=True)):
        version = repository.retrieve(document, selector)
        found.append((version.version_id, version.object.Title()))
    return found


class Context:
    """The import context of a profile for the import step of the backend:
    it holds the files of `files`."""

    def __init__(self, site, files):
        self._site = site
        self._files = files

    def getSite(self):
        return self._site

    def readDataFile(self, name):
        return b"" if name in self._files else None


class Cases:
    """The cases of the backend on the site of `layer`."""

    def setUp(self):
        if not versioning.installed():
            self.skipTest("ZOE_PLONE_BACKENDS does not name versioning")
        self.db = self.layer["zoeDB"]
        self.storage = self.layer["zoeStorage"]

    def create(self, name, title):
        with opened(self.db) as site:
            site.invokeFactory("Document", name, title=title)
            transaction.commit()
        return self.storage.lastTransaction()

    def edit(self, name, **fields):
        with opened(self.db) as site:
            edit(site[name], **fields)
            transaction.commit()
        return self.storage.lastTransaction()

    def pack(self):
        time.sleep(0.01)
        self.db.pack()

    def kind(self):
        return type(self.storage).__name__

    def records(self, after):
        """Return the classes of the records that the transactions after
        `after` wrote, and the number of those transactions."""
        classes = []
        count = 0
        for txn in self.storage.iterator(p64(u64(after) + 1)):
            count += 1
            for record in txn:
                if record.data:
                    module, name = get_pickle_metadata(record.data)
                    classes.append(f"{module}.{name}")
        return classes, count

    def test_the_site_has_the_tools_of_the_backend(self):
        with opened(self.db) as site:
            self.assertIsInstance(
                aq_base(site.portal_repository), versioning.HistoryRepositoryTool
            )
            self.assertIsInstance(
                aq_base(site.portal_archivist), versioning.HistoryArchivistTool
            )
        # A database with a cache of its own makes each tool from the
        # reference of the site, which holds the class of the tool.
        fresh = DB(DemoStorage(base=self.storage, close_base_on_close=False))
        try:
            with opened(fresh) as site:
                self.assertIsInstance(
                    aq_base(site.portal_repository), versioning.HistoryRepositoryTool
                )
                self.assertIsInstance(
                    aq_base(site.portal_archivist), versioning.HistoryArchivistTool
                )
        finally:
            fresh.close()

    def test_a_save_commits_no_record_of_the_history_storage(self):
        created = self.create("saved", "Saved 0")
        edited = self.edit("saved", title="Saved 1")
        classes, _count = self.records(created)
        stock = [
            name
            for name in classes
            if name.startswith(("Products.CMFEditions", "Products.ZopeVersionControl"))
        ]
        print(f"\nversioning: {self.kind()}: the classes of an edit: {sorted(classes)}")
        self.assertEqual(stock, [])
        with opened(self.db) as site:
            self.assertEqual(
                titles(site, site["saved"]), [(0, "Saved 0"), (1, "Saved 1")]
            )
        self.assertGreater(edited, created)

    def test_the_history_lists_each_save_with_its_user_comment_and_time(self):
        start = time.time()
        self.create("described", "Described 0")
        with opened(self.db) as site:
            site.portal_repository.save(site["described"], comment="the second")
            transaction.commit()
        with opened(self.db) as site:
            history = site.portal_repository.getHistoryMetadata(site["described"])
            found = []
            for selector in range(history.getLength(countPurged=False)):
                meta = history.retrieve(selector, countPurged=False)["metadata"]
                found.append(meta["sys_metadata"])
        self.assertEqual(len(found), 2)
        comments = [getattr(m["comment"], "default", m["comment"]) for m in found]
        self.assertEqual(comments, ["Initial version", "the second"])
        for meta in found:
            self.assertEqual(meta["principal"], SITE_OWNER_NAME)
            self.assertTrue(start <= meta["timestamp"] <= time.time())
            self.assertEqual(meta["review_state"], "private")
            self.assertGreater(meta["approxSize"], 0)
            self.assertEqual(
                sorted(meta["parent"]), ["history_id", "location_id", "version_id"]
            )

    def test_retrieve_and_revert_from_history(self):
        self.create("retrieved", "First")
        self.edit("retrieved", title="Second")
        self.edit("retrieved", title="Third")
        with opened(self.db) as site:
            document = site["retrieved"]
            repository = site.portal_repository
            self.assertEqual(
                titles(site, document), [(0, "First"), (1, "Second"), (2, "Third")]
            )
            self.assertTrue(repository.isUpToDate(document, 2))
            self.assertFalse(repository.isUpToDate(document, 0))
            # CMFDiffTool compares two versions from history.
            changes = site.portal_diff.createChangeSet(
                repository.retrieve(document, 0).object,
                repository.retrieve(document, 2).object,
                id1="0",
                id2="2",
            )
            changed = sorted(diff.field for diff in changes.getDiffs() if not diff.same)
            print(f"\nversioning: {self.kind()}: diff of versions 0 and 2: {changed}")
            self.assertIn("title", changed)
            before = self.storage.lastTransaction()
            repository.revert(document, 0)
            transaction.commit()
        _classes, count = self.records(before)
        self.assertEqual(count, 1)
        with opened(self.db) as site:
            document = site["retrieved"]
            self.assertEqual(document.Title(), "First")
            found = titles(site, document)
            print(f"versioning: {self.kind()}: after the revert: {found}")
            self.assertEqual(found[:3], [(0, "First"), (1, "Second"), (2, "Third")])

    def test_a_version_gets_the_workflow_and_the_permissions_of_today(self):
        self.create("secured", "Secured 0")
        with opened(self.db) as site:
            document = site["secured"]
            site.portal_workflow.doActionFor(document, "publish")
            site.portal_repository.save(document, comment="published")
            transaction.commit()

        def security(obj):
            state = aq_base(obj).__dict__
            return {
                name: dict(value) if name == "workflow_history" else value
                for name, value in state.items()
                if name == "workflow_history" or name.endswith("_Permission")
            }

        with opened(self.db) as site:
            document = site["secured"]
            today = security(document)
            first = site.portal_repository.retrieve(document, 0).object
            found = security(first)
            states = [
                entry["review_state"]
                for entries in first.workflow_history.values()
                for entry in entries
            ]
        self.assertIn("_View_Permission", today)
        self.assertEqual(found, today)
        self.assertEqual(states, ["private", "published"])

    def test_two_saves_in_one_transaction_make_one_version(self):
        self.create("twice", "Created")
        with opened(self.db) as site:
            document = site["twice"]
            edit(document, title="Once")
            edit(document, title="Twice")
            pending = titles(site, document)
            transaction.commit()
        with opened(self.db) as site:
            committed = titles(site, site["twice"])
        self.assertEqual(pending, [(0, "Created"), (1, "Once"), (2, "Twice")])
        self.assertEqual(committed, [(0, "Created"), (1, "Twice")])

    def test_a_copy_starts_a_history_of_its_own(self):
        self.create("original", "Original")
        self.edit("original", title="Original edited")
        with opened(self.db) as site:
            site.manage_pasteObjects(site.manage_copyObjects(["original"]))
            transaction.commit()
        with opened(self.db) as site:
            self.assertEqual(
                titles(site, site["copy_of_original"]), [(0, "Original edited")]
            )
            self.assertEqual(
                titles(site, site["original"]),
                [(0, "Original"), (1, "Original edited")],
            )

    def test_a_pack_keeps_the_versions(self):
        self.create("packed", "Kept 0")
        self.edit("packed", title="Kept 1")
        self.edit("packed", title="Kept 2")
        with opened(self.db) as site:
            oid = aq_base(site["packed"])._p_oid
            before = titles(site, site["packed"])
        self.pack()
        with opened(self.db) as site:
            entries = self.storage.history(oid, 100)
            after = titles(site, site["packed"])
        print(
            f"\nversioning: {self.kind()}: after a pack: {len(entries)} entries in"
            f" history, versions {after}"
        )
        self.assertEqual(before, [(0, "Kept 0"), (1, "Kept 1"), (2, "Kept 2")])
        self.assertEqual(after, before)

    def test_a_version_holds_the_blob_of_its_time(self):
        from plone.namedfile.file import NamedBlobFile

        with opened(self.db) as site:
            site.invokeFactory("File", "blobbed", title="Blob")
            site["blobbed"].file = NamedBlobFile(b"one", filename="one.txt")
            site.portal_repository.save(site["blobbed"], comment="one")
            transaction.commit()
        with opened(self.db) as site:
            site["blobbed"].file = NamedBlobFile(b"two", filename="two.txt")
            site.portal_repository.save(site["blobbed"], comment="two")
            transaction.commit()

        def blobs():
            with opened(self.db) as site:
                document = site["blobbed"]
                repository = site.portal_repository
                history = repository.getHistoryMetadata(document)
                return [
                    repository.retrieve(document, i).object.file.data
                    for i in range(history.getLength(countPurged=True))
                ]

        before = blobs()
        self.pack()
        after = blobs()
        print(
            f"\nversioning: {self.kind()}: the blobs of the versions:"
            f" {before} before a pack, {after} after"
        )
        self.assertEqual(before[-2:], [b"one", b"two"])
        self.assertEqual(after, before)

    def undo_last(self):
        """Undo the last transaction of the database, in a transaction of
        its own."""
        undo_id = self.db.undoLog(0, 1)[0]["id"]
        self.db.undo(undo_id)
        transaction.commit()

    def test_an_undo_of_a_save_makes_no_version(self):
        self.create("undone", "Undo 0")
        self.edit("undone", title="Undo 1")
        # The undo of the save gives back the record of version 0, and the
        # undo of that undo the record of version 1.
        self.undo_last()
        with opened(self.db) as site:
            undone = (site["undone"].Title(), titles(site, site["undone"]))
        self.undo_last()
        with opened(self.db) as site:
            redone = (site["undone"].Title(), titles(site, site["undone"]))
        self.pack()
        with opened(self.db) as site:
            packed = titles(site, site["undone"])
        versions = [(0, "Undo 0"), (1, "Undo 1")]
        self.assertEqual(undone, ("Undo 0", versions))
        self.assertEqual(redone, ("Undo 1", versions))
        self.assertEqual(packed, versions)

    def test_a_folder_version_holds_the_current_children(self):
        with opened(self.db) as site:
            site.invokeFactory("Folder", "box", title="Box 0")
            site["box"].invokeFactory("Document", "first", title="First")
            site.portal_repository.save(site["box"], comment="box 0")
            transaction.commit()
        with opened(self.db) as site:
            site["box"].invokeFactory("Document", "second", title="Second")
            site["box"].title = "Box 1"
            site.portal_repository.save(site["box"], comment="box 1")
            transaction.commit()

        def versions():
            with opened(self.db) as site:
                box = site["box"]
                repository = site.portal_repository
                found = []
                history = repository.getHistoryMetadata(box)
                for i in range(history.getLength(countPurged=True)):
                    version = repository.retrieve(box, i)
                    if str(version.comment).startswith("box"):
                        found.append(
                            (version.object.Title(), list(version.object.objectIds()))
                        )
                return found

        before = versions()
        self.pack()
        after = versions()
        with opened(self.db) as site:
            site.portal_repository.revert(site["box"], 0)
            transaction.commit()
        with opened(self.db) as site:
            reverted = (site["box"].Title(), list(site["box"].objectIds()))
        children = ["first", "second"]
        self.assertEqual(before, [("Box 0", children), ("Box 1", children)])
        self.assertEqual(after, before)
        self.assertEqual(reverted, ("Box 0", children))

    def test_a_purged_version_keeps_its_number_and_retrieves_its_substitute(self):
        tids = [self.create("purged", "Purged 0")]
        with opened(self.db) as site:
            site.portal_purgepolicy.maxNumberOfVersionsToKeep = 2
            transaction.commit()
        try:
            tids.append(self.edit("purged", title="Purged 1"))
            # The policy purges version 0 before the save of version 2.
            tids.append(self.edit("purged", title="Purged 2"))
        finally:
            with opened(self.db) as site:
                site.portal_purgepolicy.maxNumberOfVersionsToKeep = -1
                transaction.commit()
        with opened(self.db) as site:
            document = site["purged"]
            oid = aq_base(document)._p_oid
            history = site.portal_repository.getHistoryMetadata(document)
            lengths = (history.getLength(True), history.getLength(False))
            ids = [history.getVersionId(i, False) for i in range(lengths[1])]
        self.assertEqual(lengths, (3, 2))
        self.assertEqual(ids, [1, 2])
        self.pack()
        with self.assertRaises(POSKeyError):
            self.storage.loadSerial(oid, tids[0])
        with opened(self.db) as site:
            document = site["purged"]
            history = site.portal_repository.getHistoryMetadata(document)
            self.assertEqual(
                (history.getLength(True), history.getLength(False)), (3, 2)
            )
            # KeepLastNVersionsTool gives the next version when no older one
            # is left, as for CMFEditions.
            substitute = site.portal_repository.retrieve(document, 0)
            self.assertEqual(substitute.object.Title(), "Purged 1")
            self.assertEqual(
                [v.object.Title() for v in site.portal_repository.getHistory(document)],
                ["Purged 2", "Purged 1", "Purged 1"],
            )

    def test_a_delete_releases_the_marks_of_the_versions(self):
        import zoe.kv

        tids = [self.create("deleted", "Deleted 0")]
        tids.append(self.edit("deleted", title="Deleted 1"))
        with opened(self.db) as site:
            document = site["deleted"]
            oid = aq_base(document)._p_oid
            site.portal_repository.purge(document, 0)
            edit(document, title="Deleted 2")
            transaction.commit()
        self.pack()
        # The marks of version 1 keep its record.
        self.storage.loadSerial(oid, tids[1])
        with opened(self.db) as site:
            namespace = zoe.kv.Namespace(site._p_jar, "durable", versioning.NAMESPACE)
            self.assertEqual(len(versioning._tombstone_rows(namespace, oid)), 1)
            site.manage_delObjects(["deleted"])
            transaction.commit()
        with opened(self.db) as site:
            namespace = zoe.kv.Namespace(site._p_jar, "durable", versioning.NAMESPACE)
            self.assertEqual(versioning._tombstone_rows(namespace, oid), [])
        self.pack()
        for tid in tids:
            with self.assertRaises(POSKeyError):
                self.storage.loadSerial(oid, tid)

    def test_a_converted_site_keeps_the_versions_of_cmfeditions(self):
        with opened(self.db) as site:
            versioning.uninstall_site(site)
            transaction.commit()
        try:
            self.create("converted", "Old 0")
            self.edit("converted", title="Old 1")
            self.edit("converted", title="Old 2")
        finally:
            with opened(self.db) as site:
                versioning.install_site(site)
                transaction.commit()
        self.edit("converted", title="New 3")
        self.edit("converted", title="New 4")
        with opened(self.db) as site:
            document = site["converted"]
            self.assertEqual(
                titles(site, document),
                [(0, "Old 0"), (1, "Old 1"), (2, "Old 2"), (3, "New 3"), (4, "New 4")],
            )
            # The version id of CMFEditions stays on the Document.
            self.assertEqual(aq_base(document).version_id, 2)
            # The import step of zoe.plone:uninstall gives the stock tools
            # back, which show the versions of CMFEditions.
            versioning.import_step(Context(site, {versioning.UNINSTALL}))
            self.assertEqual(
                titles(site, document), [(0, "Old 0"), (1, "Old 1"), (2, "Old 2")]
            )
            # The import step of zoe.plone:versioning gives the backend back.
            versioning.import_step(Context(site, {versioning.INSTALL}))
            self.assertEqual(len(titles(site, document)), 5)
            transaction.commit()


class TestInProcess(Cases, unittest.TestCase):
    layer = zoe_testing.ZOE_SITE

    def measure(self):
        """Return the records of the last transaction of the store, as
        `(module.class, bytes)` pairs."""
        tid = self.storage.lastTransaction()
        found = []
        for txn in self.storage.iterator(tid, tid):
            for record in txn:
                module, name = get_pickle_metadata(record.data)
                found.append((f"{module}.{name}", len(record.data)))
        return found

    def test_the_cost_of_a_save(self):
        """Measure the records and the bytes of the commit of the creation
        and of an edit of a Document, with the stock tools of CMFEditions
        and with the backend. The edit sets the title and the description,
        as the operation `edit` of B5 does."""
        results = {}
        try:
            for mode in ("stock", "backend"):
                with opened(self.db) as site:
                    if mode == "stock":
                        versioning.uninstall_site(site)
                    else:
                        versioning.install_site(site)
                    transaction.commit()
                name = f"cost-{mode}"
                self.create(name, "Measured 0")
                created = self.measure()
                edits = []
                for i in range(1, EDITS + 1):
                    self.edit(name, title=f"Measured {i}", description=f"Edit {i}")
                    edits.append(self.measure())
                with opened(self.db) as site:
                    versions = len(titles(site, site[name]))
                    owned = len(versioning._owned(aq_base(site[name])))
                results[mode] = (created, edits, versions, owned)
        finally:
            with opened(self.db) as site:
                versioning.install_site(site)
                transaction.commit()
        for mode, (created, edits, versions, owned) in results.items():
            records = sum(len(e) for e in edits) / len(edits)
            size = sum(sum(n for _c, n in e) for e in edits) / len(edits)
            print(
                f"\nversioning: cost {mode}: creation {len(created)} records"
                f" {sum(n for _c, n in created)} bytes; edit {records:.1f}"
                f" records {size:.0f} bytes (mean of {len(edits)});"
                f" {versions} versions; marks per version {owned + 1}"
            )
        self.assertEqual(results["stock"][2], EDITS + 1)
        self.assertEqual(results["backend"][2], EDITS + 1)

    def test_the_cost_of_a_listing(self):
        """Count the calls of the storage that a listing, `getHistory` and a
        save make, on a Document with `EDITS` versions after its first. A
        second listing in one transaction makes no call."""
        self.create("listed", "Listed 0")
        for i in range(1, EDITS + 1):
            self.edit("listed", title=f"Listed {i}")
        counts = collections.Counter()
        storage = self.db.storage

        class Counting:
            def __getattr__(self, name):
                value = getattr(storage, name)
                if name in ("history", "loadSerial", "kv_scan"):

                    def counted(*args, **kwargs):
                        counts[name] += 1
                        return value(*args, **kwargs)

                    return counted
                return value

        load = versioning._KeptAware.load

        def counted_load(self, oid, version=""):
            counts["loadBefore"] += 1
            return load(self, oid, version)

        measures = {}

        def measure(name):
            measures[name] = dict(counts)
            counts.clear()

        self.db.storage = Counting()
        versioning._KeptAware.load = counted_load
        try:
            with opened(self.db) as site:
                document = site["listed"]
                repository = site.portal_repository
                records = len(storage.history(document._p_oid, 1000))
                counts.clear()
                length = len(repository.getHistoryMetadata(document))
                measure("a listing")
                len(repository.getHistoryMetadata(document))
                measure("a second listing in the transaction")
                found = [v.object.Title() for v in repository.getHistory(document)]
                measure("getHistory and the title of each version")
                transaction.abort()
            with opened(self.db) as site:
                site.portal_repository.save(site["listed"])
                measure("a save without a comment of an object up to date")
                transaction.commit()
            self.edit("listed", title="Listed last")
            measure("an edit with its save")
        finally:
            self.db.storage = storage
            versioning._KeptAware.load = load
        with opened(self.db) as site:
            after = len(site.portal_repository.getHistoryMetadata(site["listed"]))
        for name, value in measures.items():
            print(f"\nversioning: {name}: {value}", end="")
        print(f"\nversioning: {records} records, {length} versions, then {after}")
        self.assertEqual(length, EDITS + 1)
        self.assertEqual(len(found), EDITS + 1)
        self.assertEqual(measures["a second listing in the transaction"], {})
        self.assertEqual(after, EDITS + 2)

    def test_a_revert_after_a_pack_copies_a_blob_that_the_pack_kept(self):
        """The blob of version 0 has no current record after a pack with
        garbage collection: the pack moved it into the kept revisions. A
        revert to version 0 copies it to a new oid."""
        from plone.namedfile.file import NamedBlobFile

        with opened(self.db) as site:
            site.invokeFactory("File", "reverted", title="Reverted")
            site["reverted"].file = NamedBlobFile(b"one", filename="one.txt")
            site.portal_repository.save(site["reverted"], comment="one")
            transaction.commit()
        with opened(self.db) as site:
            old = aq_base(site["reverted"].file)
            old_oids = (old._p_oid, old._blob._p_oid)
            site["reverted"].file = NamedBlobFile(b"two", filename="two.txt")
            site.portal_repository.save(site["reverted"], comment="two")
            transaction.commit()
        self.pack()
        for oid in old_oids:
            with self.assertRaises(POSKeyError):
                self.storage.load(oid)
        with opened(self.db) as site:
            document = site["reverted"]
            history = site.portal_repository.getHistoryMetadata(document)
            site.portal_repository.revert(document, history.getLength(True) - 2)
            transaction.commit()
        self.pack()
        with opened(self.db) as site:
            document = site["reverted"]
            file = aq_base(document.file)
            new_oids = (file._p_oid, file._blob._p_oid)
            data = file.data
        self.assertEqual(data, b"one")
        self.assertNotIn(new_oids[0], old_oids)
        self.assertNotIn(new_oids[1], old_oids)


class TestOverZoeServeNative(Cases, unittest.TestCase):
    layer = zoe_testing.ZOE_SERVE_SITE


class TestTheAsyncioClient(unittest.TestCase):
    """The asyncio client of `zoe.zeo` keeps no marks: the site of the layer
    keeps the stock tools, and the import step refuses it."""

    layer = asyncio_site()

    def setUp(self):
        if not versioning.installed():
            self.skipTest("ZOE_PLONE_BACKENDS does not name versioning")

    def test_the_import_step_refuses_the_asyncio_client(self):
        from Products.CMFEditions.CopyModifyMergeRepositoryTool import (
            CopyModifyMergeRepositoryTool,
        )

        with opened(self.layer["zoeDB"]) as site:
            self.assertIs(
                type(aq_base(site.portal_repository)), CopyModifyMergeRepositoryTool
            )
            with self.assertRaises(Unsupported) as raised:
                versioning.import_step(Context(site, {versioning.INSTALL}))
            self.assertIn(
                "the asyncio client of zoe.zeo has no marks", str(raised.exception)
            )
            self.assertIn(
                "would lose every version but the last", str(raised.exception)
            )


class TestTheHistoryServiceOfPloneRestapi(unittest.TestCase):
    """`@history` of plone.restapi lists the versions of the backend, gives
    a version, and reverts to it."""

    layer = restapi_testing()

    def setUp(self):
        if not versioning.installed():
            self.skipTest("ZOE_PLONE_BACKENDS does not name versioning")

    def test_history_lists_gives_and_reverts_the_versions(self):
        from plone.app.testing import TEST_USER_ID, TEST_USER_NAME, setRoles
        from plone.restapi.services.history.patch import revert
        from zope.component import getMultiAdapter

        def history(document):
            # plone.rest registers the service `@history` of the method GET
            # and the media type application/json under this name.
            return getMultiAdapter(
                (document, request), name="GET_application_json_@history"
            )

        portal = self.layer["portal"]
        request = self.layer["request"]
        setRoles(portal, TEST_USER_ID, ["Manager"])
        self.assertIsInstance(
            aq_base(portal.portal_repository), versioning.HistoryRepositoryTool
        )
        portal.invokeFactory("Document", "served", title="Served 0")
        document = portal["served"]
        edit(document, title="Served 1")
        listing = history(document).reply()
        versions = [item for item in listing if item["type"] == "versioning"]
        self.assertEqual(sorted(item["version"] for item in versions), [0, 1])
        for item in versions:
            # The principal of a version is the user name, as CMFEditions
            # gives it.
            self.assertEqual(item["actor"]["id"], TEST_USER_NAME)
            self.assertIn("time", item)
        service = history(document)
        service.version = "0"
        self.assertEqual(service.reply()["title"], "Served 0")
        revert(document, 0)
        self.assertEqual(document.Title(), "Served 0")
