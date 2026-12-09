"""Tests of the prototype of the versioning backend of `zoe.plone`
(`zoe.plone.versioning`): the versions of a Document come from the history
of its records in the store.

The cases run on three sites with no `DemoStorage` on them: a
`zoe.Storage` in the process, `zoe serve` with the native client, and
`zoe serve` with the client of ZEO (asyncio). They run only when
ZOE_PLONE_BACKENDS names `versioning`:
`just plone zoe versioning -s zoe.plone -t test_versioning`.

Some cases print what they measure, in lines that start with
`versioning:`, for the finding of the spike.
"""

import contextlib
import time
import unittest

import transaction
from Acquisition import aq_base
from plone.app.testing import SITE_OWNER_NAME
from plone.testing import zope as zope_testing
from Testing.makerequest import makerequest
from ZODB.utils import get_pickle_metadata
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


_asyncio = []


def asyncio_site():
    if not _asyncio:
        from plone.app.testing import PLONE_FIXTURE

        _asyncio.append(AsyncioServeSite(bases=(PLONE_FIXTURE,), name="ZoeAsyncioSite"))
    return _asyncio[0]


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

    def edit(self, name, **fields):
        with opened(self.db) as site:
            edit(site[name], **fields)
            transaction.commit()

    def kind(self):
        return type(self.storage).__name__

    def test_the_site_has_the_tools_of_the_backend(self):
        with opened(self.db) as site:
            self.assertIsInstance(
                aq_base(site.portal_repository), versioning.HistoryRepositoryTool
            )
            self.assertIsInstance(
                aq_base(site.portal_archivist), versioning.HistoryArchivistTool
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
            first = repository.retrieve(document, 0)
            self.assertEqual(
                getattr(first.comment, "default", first.comment), "Initial version"
            )
            self.assertEqual(first.sys_metadata["principal"], SITE_OWNER_NAME)
            # CMFDiffTool compares two versions from history.
            changes = site.portal_diff.createChangeSet(
                first.object, repository.retrieve(document, 2).object, id1="0", id2="2"
            )
            changed = sorted(diff.field for diff in changes.getDiffs() if not diff.same)
            print(f"\nversioning: {self.kind()}: diff of versions 0 and 2: {changed}")
            self.assertTrue(changed)
            repository.revert(document, 0)
            transaction.commit()
        with opened(self.db) as site:
            document = site["retrieved"]
            self.assertEqual(document.Title(), "First")
            found = titles(site, document)
            print(f"versioning: {self.kind()}: after the revert: {found}")
            self.assertEqual(found[:3], [(0, "First"), (1, "Second"), (2, "Third")])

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
        time.sleep(0.01)
        self.db.pack()
        with opened(self.db) as site:
            records = len(self.storage.history(oid, 100))
            after = titles(site, site["packed"])
        print(
            f"\nversioning: {self.kind()}: after a pack: {records} record(s) in"
            f" history, versions {after}"
        )
        self.assertEqual(before, [(0, "Kept 0"), (1, "Kept 1"), (2, "Kept 2")])
        if hasattr(self.storage, "_marks_of"):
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
        time.sleep(0.01)
        self.db.pack()
        after = blobs()
        print(
            f"\nversioning: {self.kind()}: the blobs of the versions:"
            f" {before} before a pack, {after} after"
        )
        self.assertEqual(before, [b"one", b"two"])
        if hasattr(self.storage, "_marks_of"):
            self.assertEqual(after, before)

    def test_a_converted_site_keeps_the_versions_of_cmfeditions(self):
        with opened(self.db) as site:
            versioning.uninstall_site(site)
            transaction.commit()
        try:
            self.create("converted", "Old 0")
            self.edit("converted", title="Old 1")
        finally:
            with opened(self.db) as site:
                versioning.install_site(site)
                transaction.commit()
        self.edit("converted", title="New 2")
        self.edit("converted", title="New 3")
        with opened(self.db) as site:
            document = site["converted"]
            self.assertEqual(
                titles(site, document),
                [(0, "Old 0"), (1, "Old 1"), (2, "New 2"), (3, "New 3")],
            )
            # The version id of CMFEditions stays on the Document.
            self.assertEqual(aq_base(document).version_id, 1)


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
                    owned = len(versioning.owned(aq_base(site[name])))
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
            classes = {}
            for cls, n in edits[-1]:
                count, total = classes.get(cls, (0, 0))
                classes[cls] = (count + 1, total + n)
            for cls, (count, total) in sorted(classes.items()):
                print(f"versioning:   {mode} edit: {count} x {cls} {total} bytes")
        self.assertEqual(results["stock"][2], EDITS + 1)
        self.assertEqual(results["backend"][2], EDITS + 1)


class TestOverZoeServeNative(Cases, unittest.TestCase):
    layer = zoe_testing.ZOE_SERVE_SITE


class TestOverZoeServeAsyncio(Cases, unittest.TestCase):
    layer = asyncio_site()
