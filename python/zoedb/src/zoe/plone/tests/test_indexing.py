"""Integration tests of queued indexing on a Plone site (ADR 0047).

They run with `bin/test -s zoe.plone` of a Plone instance, on the layer of
`zoe.plone.testing`, whose base storage is a `zoe.Storage`, as
`just plone zoe backends` runs them. Each test installs the backend and
uninstalls it at its end.
"""

import itertools
import json
import logging
import shutil
import tempfile
import threading
import time
import unittest
from unittest import mock

import transaction
import ZODB
import Zope2
from Acquisition import aq_base
from OFS.Traversable import Traversable
from plone.app.testing import (
    PLONE_FUNCTIONAL_TESTING,
    PLONE_SITE_ID,
    SITE_OWNER_NAME,
    TEST_USER_ID,
    TEST_USER_NAME,
    login,
    logout,
    setRoles,
)
from plone.registry.interfaces import IRegistry
from plone.testing import zope as zope_testing
from Products.CMFCore.CatalogTool import CatalogTool
from Products.CMFCore.indexing import PortalCatalogProcessor
from Products.CMFCore.interfaces import IPortalCatalogQueueProcessor
from Testing.makerequest import makerequest
from ZODB.FileStorage import FileStorage
from ZODB.POSException import ConflictError, POSKeyError, StorageError
from ZODB.serialize import referencesf
from ZODB.utils import load_current
from zope.component import getUtility
from zope.component.hooks import setSite
from zope.event import notify
from zope.globalrequest import clearRequest, getRequest, setRequest
from zope.lifecycleevent import ObjectModifiedEvent
from zope.processlifetime import DatabaseOpenedWithRoot

import zoe
import zoe.kv
from zoe.plone import indexing
from zoe.plone.tests.helpers import copied_store

# The longest time that a test waits for a thread, in seconds.
TIMEOUT = 60


def edit(document, title):
    """Save `document` with the title `title`, as the edit form does."""
    document.title = title
    notify(ObjectModifiedEvent(document))


def path_of(obj):
    return "/".join(obj.getPhysicalPath())


def queue_of(portal):
    """Return the queue of the catalog of `portal`, on the connection of
    the catalog."""
    catalog = aq_base(portal.portal_catalog)
    return zoe.kv.Namespace(
        catalog._p_jar, "durable", indexing.queue_name(catalog._p_oid)
    )


def failed_of(portal):
    """Return the failed operations of the catalog of `portal`."""
    catalog = aq_base(portal.portal_catalog)
    return zoe.kv.Namespace(
        catalog._p_jar, "durable", indexing.failed_name(catalog._p_oid)
    )


def catalog_serials(portal):
    """Return the serial of each record that the catalog of `portal`
    reaches, in the store of the catalog."""
    catalog = aq_base(portal.portal_catalog)
    storage = catalog._p_jar.db().storage
    serials = {}
    todo = [catalog._p_oid]
    while todo:
        oid = todo.pop()
        if oid in serials:
            continue
        data, serial = load_current(storage, oid)
        serials[oid] = serial
        todo.extend(referencesf(data))
    return serials


def add_second_site(test, name="second"):
    """Add a second database of a `zoe.Storage` to the databases of the
    database of the layer, a folder `name` of the Zope root in it, and a
    Plone site `site` in that folder, as a mount point puts a site in
    another database. Return the site. The database goes at the end of
    the test."""
    from OFS.Folder import Folder
    from Products.CMFPlone.factory import addPloneSite

    app = test.layer["app"]
    db = test.layer["portal"]._p_jar.db()
    directory = tempfile.mkdtemp(prefix="zoe-plone-second-")
    second = ZODB.DB(
        zoe.Storage(f"{directory}/zoe"), databases=db.databases, database_name=name
    )

    def close():
        transaction.abort()
        setSite(test.layer["portal"])
        db.databases.pop(name, None)
        second.close()
        shutil.rmtree(directory, ignore_errors=True)

    test.addCleanup(close)
    folder = Folder(name)
    app._p_jar.get_connection(name).add(folder)
    app._setObject(name, folder)
    zope_testing.login(app["acl_users"], SITE_OWNER_NAME)
    indexing.uninstall()
    try:
        addPloneSite(
            app[name],
            "site",
            setup_content=False,
            extension_ids=("plone.app.contenttypes:default",),
        )
        transaction.commit()
    finally:
        indexing.install()
        # The new site became the local site: give the layer its site back.
        setSite(test.layer["portal"])
    site = app[name]["site"]
    assert aq_base(site.portal_catalog)._p_jar.db() is second
    return site


def stop_services(test):
    """At the end of the test, stop each thread of `indexing._services`
    and forget the root database, before the databases close."""

    def stop():
        services = list(indexing._services.values())
        for service in services:
            service.stop()
        for service in services:
            service.join(TIMEOUT)
        indexing._services.clear()
        indexing._root.clear()

    test.addCleanup(stop)


def wait_for_empty(*portals):
    """Wait until the queue of each site of `portals` is empty."""
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline and any(
        queue_of(portal).scan(limit=1) for portal in portals
    ):
        time.sleep(0.05)
    transaction.begin()


def drain(portal, **kwargs):
    try:
        return indexing.Indexer(portal, **kwargs).run()
    finally:
        transaction.begin()


def in_thread(db, work):
    """Run `work(site)` in a thread of its own, as a request of the test
    user, and commit. Return the error text of the thread, or None."""
    errors = []

    def run():
        connection = db.open()
        try:
            app = makerequest(connection.root()["Application"])
            setRequest(app.REQUEST)
            site = app[PLONE_SITE_ID]
            setSite(site)
            login(site, TEST_USER_NAME)
            work(site)
            transaction.commit()
        except BaseException as error:
            errors.append(f"{type(error).__name__}: {error}")
        finally:
            transaction.abort()
            logout()
            setSite(None)
            clearRequest()
            connection.close()

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(TIMEOUT)
    assert not thread.is_alive()
    return errors[0] if errors else None


class IndexingTestCase(unittest.TestCase):
    layer = PLONE_FUNCTIONAL_TESTING

    def setUp(self):
        self.portal = self.layer["portal"]
        setRoles(self.portal, TEST_USER_ID, ["Manager"])
        setRequest(self.layer["request"])
        self.addCleanup(clearRequest)
        indexing.install()
        self.addCleanup(indexing.uninstall)
        self.tokens = iter(range(10_000))

    def token(self):
        return f"qitoken{next(self.tokens)}x"

    def search(self, **query):
        brains = self.portal.portal_catalog.unrestrictedSearchResults(**query)
        return sorted(brain.getPath() for brain in brains)


class TestProcessor(IndexingTestCase):
    def test_install_puts_the_processor_in_the_place_of_portal_catalog(self):
        utility = getUtility(IPortalCatalogQueueProcessor, name=indexing.UTILITY)
        self.assertIsInstance(utility, indexing.QueueProcessor)
        indexing.install()
        self.assertIs(
            getUtility(IPortalCatalogQueueProcessor, name=indexing.UTILITY), utility
        )
        indexing.uninstall()
        self.assertFalse(indexing.installed())
        utility = getUtility(IPortalCatalogQueueProcessor, name=indexing.UTILITY)
        self.assertIsInstance(utility, PortalCatalogProcessor)
        # After the uninstall, a save writes the catalog again.
        self.portal.invokeFactory("Document", "doc", title=f"Stock {self.token()}")
        word = self.token()
        edit(self.portal["doc"], f"Stock {word}")
        transaction.commit()
        self.assertEqual(
            self.search(SearchableText=word), [path_of(self.portal["doc"])]
        )
        self.assertEqual(queue_of(self.portal).scan(), [])
        indexing.install()

    def test_a_save_writes_one_key_for_each_operation(self):
        self.portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        drain(self.portal)
        before = time.time()
        edit(self.portal["doc"], f"Edited {self.token()}")
        transaction.commit()
        pairs = queue_of(self.portal).scan()
        self.assertEqual(len(pairs), 1)
        key, value = pairs[0]
        self.assertEqual(len(key), 20)
        self.assertGreaterEqual(indexing.key_time(key), before - 1)
        self.assertLessEqual(indexing.key_time(key), time.time() + 1)
        self.assertEqual(
            indexing.decode(value),
            {
                "op": "reindex",
                "path": path_of(self.portal["doc"]),
                "idxs": [],
                "metadata": True,
            },
        )

    def test_an_abort_drops_the_keys(self):
        self.portal.invokeFactory("Document", "doc", title="Document")
        transaction.abort()
        self.assertEqual(queue_of(self.portal).scan(), [])

    def test_a_storage_without_namespaces_keeps_the_stock_processor(self):
        word = self.token()
        with (
            mock.patch.object(zoe.kv, "_supported", return_value=False),
            self.assertLogs("zoe.plone.indexing", logging.WARNING) as logs,
        ):
            indexing._warned.clear()
            self.portal.invokeFactory("Document", "doc", title=f"Stock {word}")
            transaction.commit()
        self.assertIn("has no KV namespaces", logs.output[0])
        self.assertEqual(
            self.search(SearchableText=word), [path_of(self.portal["doc"])]
        )
        self.assertEqual(queue_of(self.portal).scan(), [])

    def test_a_save_sets_the_cookie_of_its_user(self):
        request = getRequest()
        self.portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        cookie = request.response.cookies[indexing.COOKIE]
        oid, key, name, path = indexing._parse_cookie(cookie["value"])
        self.assertEqual(oid, aq_base(self.portal.portal_catalog)._p_oid)
        self.assertEqual(key, queue_of(self.portal).scan()[-1][0])
        self.assertEqual(name, self.portal._p_jar.db().database_name)
        self.assertEqual(path, self.portal.absolute_url_path())
        self.assertEqual(cookie["Path"], self.portal.absolute_url_path())
        self.assertTrue(cookie["HttpOnly"])
        self.assertEqual(cookie["SameSite"], "Lax")


class TestIndexer(IndexingTestCase):
    def test_a_batch_takes_at_most_batch_size_keys(self):
        for n in range(3):
            self.portal.invokeFactory("Document", f"doc-{n}", title=f"D {n}")
            transaction.commit()
        total = len(queue_of(self.portal).scan())
        batches = []
        indexer = indexing.Indexer(self.portal, batch_size=2)
        indexer.after_batch = lambda indexer, keys: batches.append(len(keys))
        self.assertEqual(indexer.run(), total)
        transaction.begin()
        self.assertTrue(all(size <= 2 for size in batches))
        self.assertEqual(sum(batches), total)
        self.assertEqual(queue_of(self.portal).scan(), [])

    def test_the_batch_size_is_an_int_of_one_or_more(self):
        for size in (0, -1, 1.5, "2"):
            with self.assertRaises(ValueError):
                indexing.Indexer(self.portal, batch_size=size)

    def test_a_batch_reads_a_setting_that_changed_after_the_last_batch(self):
        # Plone keeps the settings that it read for the life of a request.
        portal = self.portal
        for n in range(3):
            portal.invokeFactory("Document", f"doc-{n}", title=f"D {n}")
        transaction.commit()
        db = portal._p_jar.db()
        setting = "plone.site_title"
        seen = []

        def change(site):
            site.portal_registry[setting] = "After"

        class Window(indexing.Indexer):
            def _begin(self, tm, connection):
                super()._begin(tm, connection)
                seen.append(getUtility(IRegistry)[setting])
                if len(seen) == 1:
                    assert in_thread(db, change) is None

        indexer = Window(portal, batch_size=1)
        indexer.run()
        transaction.begin()
        self.assertGreater(len(seen), 2)
        self.assertNotEqual(seen[0], "After")
        self.assertEqual(set(seen[1:]), {"After"})

    def test_a_security_change_reaches_a_document_that_the_queue_holds(self):
        # Documents have no workflow, so a Document takes the View of its
        # folder; the folder is published, so anonymous can View it.
        portal = self.portal
        workflow = portal.portal_workflow
        workflow.setChainForPortalTypes(("Document",), ())
        workflow.setChainForPortalTypes(("Folder",), ("simple_publication_workflow",))
        portal.invokeFactory("Folder", "folder", title="Folder")
        workflow.doActionFor(portal["folder"], "publish")
        transaction.commit()
        drain(portal)
        word = self.token()
        portal["folder"].invokeFactory("Document", "doc", title=f"Added {word}")
        transaction.commit()
        db = portal._p_jar.db()
        added = len(queue_of(portal).scan())
        retracted = []

        def retract(site):
            site.portal_workflow.doActionFor(site["folder"], "retract")

        class Window(indexing.Indexer):
            # The folder becomes private after the first batch took its
            # snapshot: the batch indexes the Document as a Document of
            # a published folder.
            def _begin(self, tm, connection):
                super()._begin(tm, connection)
                if not retracted:
                    retracted.append(in_thread(db, retract))

        indexer = Window(portal, batch_size=added)
        indexer.run()
        transaction.begin()
        self.assertEqual(retracted, [None])
        doc = path_of(portal["folder"]["doc"])
        self.assertEqual(self.search(SearchableText=word), [doc])
        logout()
        brains = portal.portal_catalog.searchResults(SearchableText=word)
        self.assertEqual([brain.getPath() for brain in brains], [])
        login(portal, TEST_USER_NAME)
        self.assertEqual(queue_of(portal).scan(), [])

    def run_with_a_save(self, save):
        """Run the indexer. Call `save(site)` in a thread and commit, after
        the first batch took its snapshot."""
        db = self.portal._p_jar.db()
        errors = []

        class Window(indexing.Indexer):
            def _begin(self, tm, connection):
                super()._begin(tm, connection)
                if not errors:
                    errors.append(in_thread(db, save))

        Window(self.portal).run()
        transaction.begin()
        self.assertEqual(errors, [None])
        self.assertEqual(queue_of(self.portal).scan(), [])

    def test_a_share_that_goes_away_reaches_a_document_that_the_queue_holds(self):
        # The folder is published, so its value is Anonymous, with the share
        # and without it. The Document is private.
        portal = self.portal
        workflow = portal.portal_workflow
        workflow.setChainForPortalTypes(
            ("Folder", "Document"), ("simple_publication_workflow",)
        )
        portal.invokeFactory("Folder", "folder", title="Folder")
        workflow.doActionFor(portal["folder"], "publish")
        portal["folder"].manage_setLocalRoles("qi-reader", ["Reader"])
        portal["folder"].reindexObjectSecurity()
        transaction.commit()
        drain(portal)
        portal["folder"].invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        shares = []

        def unshare(site):
            folder = site["folder"]
            # The calls of the Sharing page.
            folder.manage_delLocalRoles(["qi-reader"])
            folder.reindexObjectSecurity()
            notify(ObjectModifiedEvent(folder))
            shares.append(folder.get_local_roles_for_userid("qi-reader"))

        self.run_with_a_save(unshare)
        self.assertEqual(shares, [()])
        self.assertEqual(self.search(allowedRolesAndUsers=["user:qi-reader"]), [])

    def test_a_transition_of_a_folder_that_the_queue_holds(self):
        portal = self.portal
        workflow = portal.portal_workflow
        workflow.setChainForPortalTypes(("Document",), ())
        workflow.setChainForPortalTypes(("Folder",), ("simple_publication_workflow",))
        word = self.token()
        portal.invokeFactory("Folder", "folder", title=f"Folder {word}")
        portal["folder"].invokeFactory("Document", "doc", title=f"Added {word}")
        workflow.doActionFor(portal["folder"], "publish")
        transaction.commit()
        self.run_with_a_save(
            lambda site: site.portal_workflow.doActionFor(site["folder"], "retract")
        )
        self.assertEqual(len(self.search(SearchableText=word)), 2)
        self.assertEqual(
            self.search(SearchableText=word, allowedRolesAndUsers=["Anonymous"]), []
        )

    def test_two_moves_whose_keys_come_in_reverse_order(self):
        portal = self.portal
        portal.invokeFactory("Folder", "a", title="A")
        portal.invokeFactory("Folder", "b", title="B")
        portal.invokeFactory("Document", "doc", title="Moved")
        transaction.commit()
        drain(portal)
        uid = portal["doc"].UID()
        queue = queue_of(portal)
        portal["a"].manage_pasteObjects(portal.manage_cutObjects(["doc"]))
        transaction.commit()
        first = queue.scan()
        portal["b"].manage_pasteObjects(portal["a"].manage_cutObjects(["doc"]))
        transaction.commit()
        second = [pair for pair in queue.scan() if pair not in first]
        self.assertTrue(first and second)
        # The clock of the process of the second move was behind: its keys
        # come before the keys of the first move.
        earliest = min(indexing.key_time(key) for key, _ in first)
        for number, (key, value) in enumerate(second):
            queue.delete(key)
            micros = int((earliest - 1) * 1_000_000)
            queue.set(indexing.make_key(micros, b"\x00" * 8, number), value)
        transaction.commit()
        drain(portal, batch_size=len(second))
        moved = path_of(portal["b"]["doc"])
        self.assertEqual(self.search(UID=uid), [moved])
        uids = portal.portal_catalog._catalog.uids
        self.assertIn(moved, uids)
        self.assertNotIn("/".join((*portal.getPhysicalPath(), "doc")), uids)
        self.assertNotIn(path_of(portal["a"]) + "/doc", uids)

    def test_a_failing_path_leaves_the_queue_after_five_failures(self):
        portal = self.portal
        portal.invokeFactory("Document", "bad", title="Bad")
        portal.invokeFactory("Document", "good", title="Good")
        transaction.commit()
        drain(portal)
        bad = path_of(portal["bad"])
        edit(portal["bad"], f"Bad {self.token()}")
        word = self.token()
        edit(portal["good"], f"Good {word}")
        transaction.commit()
        stock = CatalogTool._reindexObject

        def failing(catalog, obj, *args, **kwargs):
            if path_of(obj) == bad:
                raise ValueError("an indexer of the test fails")
            return stock(catalog, obj, *args, **kwargs)

        catalog = aq_base(portal.portal_catalog)
        failed = zoe.kv.Namespace(
            portal._p_jar, "durable", indexing.failed_name(catalog._p_oid)
        )
        with mock.patch.object(CatalogTool, "_reindexObject", failing):
            for run in range(1, indexing.FAILURES + 1):
                with self.assertLogs("zoe.plone.indexing", logging.WARNING):
                    drain(portal)
                # The other path reached the catalog in the first run.
                self.assertEqual(
                    self.search(SearchableText=word), [path_of(portal["good"])]
                )
                pairs = queue_of(portal).scan()
                if run < indexing.FAILURES:
                    (value,) = [indexing.decode(value) for _, value in pairs]
                    self.assertEqual(value["failures"], run)
                    self.assertIn("an indexer of the test fails", value["error"])
                else:
                    self.assertEqual(pairs, [])
        (value,) = [indexing.decode(value) for _, value in failed.scan()]
        self.assertEqual(value["path"], bad)
        self.assertEqual(value["failures"], indexing.FAILURES)
        self.assertEqual(indexing.status(portal)["failed"], 1)

    def test_a_conflict_retries_the_batch(self):
        portal = self.portal
        portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        drain(portal)
        word = self.token()
        edit(portal["doc"], f"Edited {word}")
        transaction.commit()
        calls = []

        class Conflicting(indexing.Indexer):
            def _begin(self, tm, connection):
                super()._begin(tm, connection)
                if not calls:
                    calls.append(1)
                    from ZODB.POSException import ConflictError

                    raise ConflictError("a conflict of the test")

        with mock.patch.object(indexing, "PAUSES", (0.0,) * 4):
            Conflicting(portal).run()
        transaction.begin()
        self.assertEqual(calls, [1])
        self.assertEqual(self.search(SearchableText=word), [path_of(portal["doc"])])


class TestFailures(IndexingTestCase):
    def setUp(self):
        super().setUp()
        self.portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        drain(self.portal)
        self.doc = path_of(self.portal["doc"])

    def edit_doc(self):
        word = self.token()
        edit(self.portal["doc"], f"Edited {word}")
        transaction.commit()
        return word

    def assert_a_read_error_counts_a_failure(self, error):
        self.edit_doc()
        stock = Traversable.unrestrictedTraverse
        doc = self.doc

        def failing(obj, path, *args, **kwargs):
            if path == doc:
                raise error
            return stock(obj, path, *args, **kwargs)

        with (
            mock.patch.object(Traversable, "unrestrictedTraverse", failing),
            self.assertLogs("zoe.plone.indexing", logging.WARNING),
        ):
            drain(self.portal)
        # The key stays, with its failure; the entry of the Document stays.
        (value,) = [indexing.decode(value) for _, value in queue_of(self.portal).scan()]
        self.assertEqual(value["failures"], 1)
        self.assertIn(type(error).__name__, value["error"])
        self.assertIn(doc, self.portal.portal_catalog._catalog.uids)
        drain(self.portal)
        self.assertEqual(queue_of(self.portal).scan(), [])

    def test_a_storage_error_at_resolve_keeps_the_entry_and_the_keys(self):
        self.assert_a_read_error_counts_a_failure(StorageError("a read error"))

    def test_a_poskeyerror_at_resolve_keeps_the_entry_and_the_keys(self):
        self.assert_a_read_error_counts_a_failure(POSKeyError(b"\0" * 8))

    def test_a_failing_stale_path_does_not_stop_the_queue(self):
        portal = self.portal
        portal.invokeFactory("Folder", "a", title="A")
        portal.invokeFactory("Folder", "b", title="B")
        transaction.commit()
        drain(portal)
        queue = queue_of(portal)
        portal["a"].manage_pasteObjects(portal.manage_cutObjects(["doc"]))
        transaction.commit()
        first = queue.scan()
        portal["b"].manage_pasteObjects(portal["a"].manage_cutObjects(["doc"]))
        transaction.commit()
        second = [pair for pair in queue.scan() if pair not in first]
        earliest = min(indexing.key_time(key) for key, _ in first)
        for number, (key, value) in enumerate(second):
            queue.delete(key)
            micros = int((earliest - 1) * 1_000_000)
            queue.set(indexing.make_key(micros, b"\x00" * 8, number), value)
        transaction.commit()
        # The first batch frees the UID at the stale path, and the read of
        # that path fails once.
        stale = self.doc
        stock = indexing._resolve
        calls = []

        def failing(app, path):
            if path == stale and not calls:
                calls.append(path)
                raise StorageError("a read error of the stale path")
            return stock(app, path)

        with (
            mock.patch.object(indexing, "_resolve", failing),
            self.assertLogs("zoe.plone.indexing", logging.ERROR) as logs,
        ):
            drain(portal, batch_size=len(second))
        self.assertEqual(calls, [stale])
        self.assertTrue(any(stale in line for line in logs.output))
        self.assertEqual(queue_of(portal).scan(), [])

    def test_a_malformed_value_moves_to_the_failed_namespace(self):
        queue = queue_of(self.portal)
        first = indexing.make_key(1, b"\x00" * 8, 0)
        second = indexing.make_key(2, b"\x00" * 8, 0)
        queue.set(first, b"not json")
        queue.set(second, b'{"op": "reindex"}')
        transaction.commit()
        word = self.edit_doc()
        with self.assertLogs("zoe.plone.indexing", logging.ERROR):
            drain(self.portal)
        self.assertEqual(queue_of(self.portal).scan(), [])
        self.assertEqual(self.search(SearchableText=word), [self.doc])
        failed = dict(failed_of(self.portal).scan())
        self.assertEqual(set(failed), {first, second})
        record = json.loads(failed[first])
        self.assertIn("not JSON", record["error"])
        self.assertEqual(bytes.fromhex(record["value"]), b"not json")
        self.assertIn("path", json.loads(failed[second])["error"])
        self.assertEqual(indexing.status(self.portal)["failed"], 2)

    def test_a_failing_subtree_search_keeps_the_keys_of_its_path(self):
        # Documents have no workflow, so a Document takes the View of its
        # folder.
        portal = self.portal
        workflow = portal.portal_workflow
        workflow.setChainForPortalTypes(("Document",), ())
        workflow.setChainForPortalTypes(("Folder",), ("simple_publication_workflow",))
        portal.invokeFactory("Folder", "folder", title="Folder")
        word = self.token()
        portal["folder"].invokeFactory("Document", "inner", title=f"Inner {word}")
        workflow.doActionFor(portal["folder"], "publish")
        transaction.commit()
        drain(portal)
        workflow.doActionFor(portal["folder"], "retract")
        transaction.commit()
        folder = path_of(portal["folder"])
        stock = CatalogTool.unrestrictedSearchResults

        def failing(catalog, *args, **kwargs):
            if kwargs.get("path") == folder:
                raise ValueError("a search error of the test")
            return stock(catalog, *args, **kwargs)

        def anonymous():
            logout()
            try:
                brains = portal.portal_catalog.searchResults(SearchableText=word)
                return [brain.getPath() for brain in brains]
            finally:
                login(portal, TEST_USER_NAME)

        with (
            mock.patch.object(CatalogTool, "unrestrictedSearchResults", failing),
            self.assertLogs("zoe.plone.indexing", logging.WARNING) as logs,
        ):
            drain(portal)
        self.assertTrue(any("search error" in line for line in logs.output))
        values = [indexing.decode(value) for _, value in queue_of(portal).scan()]
        self.assertTrue(values)
        for value in values:
            self.assertEqual(value["path"], folder)
            self.assertEqual(value["failures"], 1)
        drain(portal)
        self.assertEqual(queue_of(portal).scan(), [])
        self.assertEqual(anonymous(), [])
        (brain,) = portal.portal_catalog.unrestrictedSearchResults(
            path={"query": folder, "depth": 0}
        )
        self.assertEqual(brain.review_state, "private")

    def test_run_raises_after_the_last_try(self):
        self.edit_doc()
        tries = []

        class Conflicting(indexing.Indexer):
            def _begin(self, tm, connection):
                super()._begin(tm, connection)
                tries.append(1)
                raise ConflictError("a conflict of the test")

        with (
            mock.patch.object(indexing, "PAUSES", (0.0,) * 4),
            self.assertRaises(ConflictError),
        ):
            Conflicting(self.portal).run()
        transaction.begin()
        self.assertEqual(len(tries), indexing.TRIES)
        self.assertEqual(len(queue_of(self.portal).scan()), 1)


class TestStatus(IndexingTestCase):
    def test_the_status_counts_the_queue_and_the_delays(self):
        portal = self.portal
        portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        state = indexing.status(portal)
        self.assertTrue(state["installed"])
        self.assertTrue(state["namespaces"])
        self.assertGreater(state["pending"], 0)
        self.assertGreaterEqual(state["oldest_age"], 0)
        self.assertEqual(state["failed"], 0)
        self.assertFalse(state["lease"])
        count = state["delays"]["count"]
        drain(portal)
        state = indexing.status(portal)
        self.assertEqual(state["pending"], 0)
        self.assertIsNone(state["oldest_age"])
        self.assertGreater(state["delays"]["count"], count)
        self.assertGreaterEqual(state["delays"]["max"], state["delays"]["p50"])
        # With `since`, only the batches that committed after it count.
        later = indexing.status(portal, since=time.time() + 60)
        self.assertEqual(later["delays"]["count"], 0)

    def test_the_view_gives_the_status_as_json(self):
        request = getRequest()
        body = indexing.StatusView(self.portal, request)()
        self.assertEqual(json.loads(body)["pending"], 0)
        self.assertEqual(request.response.getHeader("Content-Type"), "application/json")
        request.form["since"] = str(time.time() + 60)
        body = indexing.StatusView(self.portal, request)()
        self.assertEqual(json.loads(body)["delays"]["count"], 0)


class _Event:
    def __init__(self, request):
        self.request = request


class TestWait(IndexingTestCase):
    def setUp(self):
        super().setUp()
        self.portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        drain(self.portal)
        db = self.portal._p_jar.db()
        patcher = mock.patch.object(Zope2, "DB", db, create=True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def save(self):
        """Save the Document; return the cookie that the save set."""
        request = getRequest()
        edit(self.portal["doc"], f"Edited {self.token()}")
        transaction.commit()
        return request.response.cookies[indexing.COOKIE]["value"]

    def later_request(self, value):
        request = makerequest(aq_base(self.layer["app"])).REQUEST
        request.cookies[indexing.COOKIE] = value
        return request

    def test_a_request_waits_until_the_indexer_applied_its_save(self):
        request = self.later_request(self.save())
        portal = self.portal
        indexer = indexing.Indexer(portal)

        def later():
            time.sleep(0.3)
            indexer.run()

        thread = threading.Thread(target=later)
        start = time.monotonic()
        thread.start()
        indexing.request_started(_Event(request))
        waited = time.monotonic() - start
        thread.join(TIMEOUT)
        self.assertGreaterEqual(waited, 0.25)
        self.assertLess(waited, indexing.WAIT)
        transaction.begin()
        self.assertEqual(queue_of(portal).scan(), [])
        # The request expired the cookie.
        self.assertEqual(request.response.cookies[indexing.COOKIE]["value"], "deleted")

    def test_a_request_waits_at_most_wait_seconds(self):
        request = self.later_request(self.save())
        with (
            mock.patch.object(indexing, "WAIT", 0.2),
            self.assertLogs("zoe.plone.indexing", logging.WARNING),
        ):
            start = time.monotonic()
            indexing.request_started(_Event(request))
            waited = time.monotonic() - start
        self.assertGreaterEqual(waited, 0.2)
        self.assertLess(waited, 1.5)
        self.assertEqual(request.response.cookies[indexing.COOKIE]["value"], "deleted")

    def test_a_request_without_the_cookie_does_not_wait(self):
        self.save()
        request = makerequest(aq_base(self.layer["app"])).REQUEST
        start = time.monotonic()
        indexing.request_started(_Event(request))
        self.assertLess(time.monotonic() - start, 0.1)
        self.assertNotIn(indexing.COOKIE, request.response.cookies)

    def test_a_bad_cookie_is_expired(self):
        request = self.later_request("not-a-cookie")
        indexing.request_started(_Event(request))
        self.assertEqual(request.response.cookies[indexing.COOKIE]["value"], "deleted")

    def test_a_bad_cookie_is_expired_with_the_path_of_the_site(self):
        request = self.later_request("not-a-cookie")
        request.environ["PATH_INFO"] = request["PATH_INFO"] = "/plone/doc/view"
        indexing.request_started(_Event(request))
        cookie = request.response.cookies[indexing.COOKIE]
        self.assertEqual(cookie["value"], "deleted")
        self.assertEqual(cookie["Path"], "/plone")

    def test_a_cookie_from_the_future_is_ignored(self):
        value = self.save()
        oid, key, name, path = indexing._parse_cookie(value)
        later = indexing.make_key(int((time.time() + 3600) * 1_000_000), b"\x00" * 8, 0)
        forged = f"{oid.hex()}-{later.hex()}-{name.encode().hex()}-{path}"
        request = self.later_request(forged)
        start = time.monotonic()
        indexing.request_started(_Event(request))
        self.assertLess(time.monotonic() - start, 0.1)
        self.assertEqual(request.response.cookies[indexing.COOKIE]["value"], "deleted")

    def test_a_save_after_the_wait_keeps_its_cookie(self):
        # Two saves with no read between them: the second request has the
        # cookie of the first save, and saves too.
        first = self.save()
        drain(self.portal)
        request = self.later_request(first)
        setRequest(request)
        self.addCleanup(setRequest, self.layer["request"])
        indexing.request_started(_Event(request))
        edit(self.portal["doc"], f"Edited {self.token()}")
        transaction.commit()
        cookie = request.response.cookies[indexing.COOKIE]
        self.assertNotEqual(cookie["value"], "deleted")
        self.assertFalse({name.lower() for name in cookie} & {"max-age", "expires"})
        # A third request with the cookie of the second save waits for it.
        third = self.later_request(cookie["value"])
        indexer = indexing.Indexer(self.portal)

        def later():
            time.sleep(0.3)
            indexer.run()

        thread = threading.Thread(target=later)
        start = time.monotonic()
        thread.start()
        indexing.request_started(_Event(third))
        waited = time.monotonic() - start
        thread.join(TIMEOUT)
        self.assertGreaterEqual(waited, 0.25)
        transaction.begin()
        self.assertEqual(queue_of(self.portal).scan(), [])


class TestSecondDatabase(IndexingTestCase):
    """A site whose catalog is in another database, as a mount point puts
    it there: its queue, its keys and its lease are in the store of that
    database. Plone finds the catalog of the local site, so each test sets
    the local site of the content that it saves, as the traversal of a
    request does."""

    def setUp(self):
        super().setUp()
        self.site = add_second_site(self)
        self.db = self.portal._p_jar.db()
        self.second = aq_base(self.site.portal_catalog)._p_jar.db()
        self.addCleanup(setSite, self.portal)

    def site_search(self, **query):
        brains = self.site.portal_catalog.unrestrictedSearchResults(**query)
        return sorted(brain.getPath() for brain in brains)

    def save_in(self, site, title, create=False):
        """Add or edit the Document `doc` of `site`, in a transaction of its
        own, with `site` as the local site."""
        setSite(site)
        try:
            if create:
                site.invokeFactory("Document", "doc", title=title)
            else:
                edit(site["doc"], title)
            transaction.commit()
        finally:
            setSite(self.portal)

    def test_a_save_writes_no_catalog_object_in_either_store(self):
        before = (catalog_serials(self.portal), catalog_serials(self.site))
        word = self.token()
        self.save_in(self.site, f"Second {word}", create=True)
        self.assertEqual(
            (catalog_serials(self.portal), catalog_serials(self.site)), before
        )
        # The keys are in the store of the catalog of the site.
        self.assertTrue(queue_of(self.site).scan())
        self.assertEqual(queue_of(self.portal).scan(), [])
        drain(self.site)
        self.assertEqual(queue_of(self.site).scan(), [])
        self.assertEqual(
            self.site_search(SearchableText=word), [path_of(self.site["doc"])]
        )

    def start_threads(self):
        """Start the threads of the two databases, as at the opening of the
        root database."""
        indexing._root["db"] = self.db
        self.addCleanup(indexing._root.clear)
        services = [indexing._service_for(self.db), indexing._service_for(self.second)]
        for service in services:
            self.addCleanup(indexing._services.pop, id(service._db), None)
            self.addCleanup(service.join, TIMEOUT)
            self.addCleanup(service.stop)
        return services

    def mount(self, name):
        """Make `/<name of the second database>` the mount point of the
        database `name` in the configuration of Zope, until the end of the
        test."""
        patcher = mock.patch.object(
            indexing,
            "_mount_paths",
            return_value=[(f"/{self.second.database_name}", name)],
        )
        patcher.start()
        self.addCleanup(patcher.stop)

    def services(self):
        """Make a thread for each of the two databases, and do not start
        them. Return the two threads."""
        root = indexing._Service(self.db, self.db)
        second = indexing._Service(self.second, self.db)
        for service in (root, second):
            indexing._services[id(service._db)] = service
            self.addCleanup(indexing._services.pop, id(service._db), None)
        return root, second

    def test_each_thread_finds_the_sites_of_its_own_database(self):
        self.mount(self.second.database_name)
        root, second = self.services()
        second._find_sites()
        self.assertEqual(second._sites, {self.site.getPhysicalPath()})
        self.assertEqual(root._sites, set())
        root._find_sites()
        self.assertEqual(root._sites, {self.portal.getPhysicalPath()})
        self.assertEqual(second._sites, {self.site.getPhysicalPath()})

    def test_a_thread_skips_the_mount_points_of_another_database(self):
        self.mount("another")
        root, second = self.services()
        second._find_sites()
        root._find_sites()
        self.assertEqual(second._sites, set())
        self.assertEqual(root._sites, {self.portal.getPhysicalPath()})

    def test_the_event_starts_one_thread_for_each_database(self):
        self.mount(self.second.database_name)
        # The keys of both sites, before any thread runs: no commit wakes a
        # thread, so only the search of the sites finds them.
        first, second = self.token(), self.token()
        self.save_in(self.portal, f"Root {first}", create=True)
        self.save_in(self.site, f"Second {second}", create=True)
        self.assertEqual(indexing._services, {})
        stop_services(self)
        indexing.database_opened(DatabaseOpenedWithRoot(self.db))
        self.assertEqual(set(indexing._services), {id(self.db), id(self.second)})
        self.assertEqual(
            {service._db for service in indexing._services.values()},
            {self.db, self.second},
        )
        wait_for_empty(self.portal, self.site)
        self.assertEqual(
            self.search(SearchableText=first), [path_of(self.portal["doc"])]
        )
        self.assertEqual(
            self.site_search(SearchableText=second), [path_of(self.site["doc"])]
        )

    def test_two_sites_in_two_databases_get_two_leases(self):
        threads = self.start_threads()
        self.assertEqual(len({id(thread) for thread in threads}), 2)
        first, second = self.token(), self.token()
        self.save_in(self.portal, f"Root {first}", create=True)
        self.save_in(self.site, f"Second {second}", create=True)
        deadline = time.monotonic() + TIMEOUT
        while time.monotonic() < deadline and (
            queue_of(self.portal).scan(limit=1) or queue_of(self.site).scan(limit=1)
        ):
            time.sleep(0.05)
        transaction.begin()
        self.assertEqual(
            self.search(SearchableText=first), [path_of(self.portal["doc"])]
        )
        self.assertEqual(
            self.site_search(SearchableText=second), [path_of(self.site["doc"])]
        )
        # Each lease is in the store of its catalog.
        self.assertTrue(indexing.status(self.portal)["lease"])
        self.assertTrue(indexing.status(self.site)["lease"])

    def test_a_commit_wakes_the_thread_of_each_database(self):
        woken = {}

        class Thread:
            def __init__(self, name):
                self.name = name

            def wake(self, path=None):
                woken.setdefault(self.name, []).append(path)

        for db in (self.db, self.second):
            indexing._services[id(db)] = Thread(db.database_name)
            self.addCleanup(indexing._services.pop, id(db), None)
        for number, site in enumerate((self.portal, self.site)):
            catalog = site.portal_catalog
            base = aq_base(catalog)
            key = indexing.make_key(int(time.time() * 1_000_000), b"\x00" * 8, number)
            indexing._written(base._p_jar, catalog, base._p_oid, key)
        transaction.commit()
        self.assertEqual(
            woken,
            {
                self.db.database_name: [self.portal.getPhysicalPath()],
                self.second.database_name: [self.site.getPhysicalPath()],
            },
        )

    def test_the_cookie_wait_reads_the_store_of_the_catalog(self):
        patcher = mock.patch.object(Zope2, "DB", self.db, create=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        request = getRequest()
        self.save_in(self.site, "Second", create=True)
        value = request.response.cookies[indexing.COOKIE]["value"]
        self.assertEqual(indexing._parse_cookie(value)[2], self.second.database_name)
        later = makerequest(aq_base(self.layer["app"])).REQUEST
        later.cookies[indexing.COOKIE] = value
        indexer = indexing.Indexer(self.site)

        def run():
            time.sleep(0.3)
            indexer.run()

        thread = threading.Thread(target=run)
        start = time.monotonic()
        thread.start()
        indexing.request_started(_Event(later))
        waited = time.monotonic() - start
        thread.join(TIMEOUT)
        self.assertGreaterEqual(waited, 0.25)
        self.assertLess(waited, indexing.WAIT)
        transaction.begin()
        self.assertEqual(queue_of(self.site).scan(), [])


class TestBell(IndexingTestCase):
    """The waits with looks that are too far apart to end them in time."""

    def setUp(self):
        super().setUp()
        self.portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        drain(self.portal)
        for name in ("LOOK", "VIEW_LOOK", "POLL", "WAIT"):
            patcher = mock.patch.object(indexing, name, TIMEOUT)
            patcher.start()
            self.addCleanup(patcher.stop)

    def save(self, db, word):
        """Save the Document of the site of `db`. Return the cookie."""
        responses = []

        def work(site):
            responses.append(getRequest().response)
            edit(site["doc"], f"Edited {word}")

        self.assertIsNone(in_thread(db, work))
        return responses[0].cookies[indexing.COOKIE]["value"]

    def waited(self, db, cookie):
        """Start a request with `cookie` on `db`. Return its wait."""
        request = makerequest(aq_base(self.layer["app"])).REQUEST
        request.cookies[indexing.COOKIE] = cookie
        with mock.patch.object(Zope2, "DB", db, create=True):
            start = time.monotonic()
            indexing.request_started(_Event(request))
            return time.monotonic() - start

    def found(self, db, word):
        """Return the paths of the catalog of the site of `db` with `word`."""
        paths = []

        def work(site):
            search = site.portal_catalog.unrestrictedSearchResults
            paths.extend(brain.getPath() for brain in search(SearchableText=word))

        self.assertIsNone(in_thread(db, work))
        return paths

    def test_a_batch_ends_the_wait_of_a_request(self):
        db = self.portal._p_jar.db()
        word = self.token()
        cookie = self.save(db, word)
        indexer = indexing.Indexer(self.portal)

        def later():
            time.sleep(0.3)
            indexer.run()

        thread = threading.Thread(target=later)
        thread.start()
        waited = self.waited(db, cookie)
        thread.join(TIMEOUT)
        self.assertGreaterEqual(waited, 0.25)
        self.assertLess(waited, TIMEOUT / 4)
        self.assertEqual(self.found(db, word), [path_of(self.portal["doc"])])

    def test_the_commits_of_another_client_end_the_waits(self):
        # The thread of the indexer runs on one client of `zoe serve`, and
        # the user saves and reads on another one.
        import zoe.zeo
        from zoe.testing import ZoeServer

        storage, path = copied_store(
            self, self.portal._p_jar.db().storage, "zoe-indexing-served-"
        )
        storage.close()
        stop_services(self)
        with ZoeServer(path) as server:
            for native in (True, False):
                with self.subTest(native=native):
                    dbs = [
                        ZODB.DB(
                            zoe.zeo.ClientStorage(
                                server.address,
                                storage="1",
                                wait_timeout=TIMEOUT,
                                native=native,
                            )
                        )
                        for _ in range(2)
                    ]
                    here, there = dbs
                    service = indexing._Service(here, here)
                    indexing._services[id(here)] = service
                    service.start()
                    try:
                        # The first save wakes the thread, which takes the
                        # lease.
                        self.waited(here, self.save(here, self.token()))
                        self.assertTrue(service.holds_a_lease())
                        word = self.token()
                        waited = self.waited(there, self.save(there, word))
                        self.assertLess(waited, TIMEOUT / 4)
                        self.assertEqual(
                            self.found(there, word), [path_of(self.portal["doc"])]
                        )
                    finally:
                        service.stop()
                        service.join(TIMEOUT)
                        indexing._services.pop(id(here))
                        for db in dbs:
                            db.close()


class TestService(IndexingTestCase):
    def test_a_success_resets_the_pause_of_a_site(self):
        db = self.portal._p_jar.db()
        path = ("", "flaky")
        # Fail twice, succeed once, then fail again.
        outcomes = [False, False, True, False]
        # The count of failures of the site at the start of each call.
        calls = []

        def serve(service, served):
            if served != path:
                return
            calls.append(service._failures.get(path, (0,))[0])
            if len(calls) > len(outcomes) or not outcomes[len(calls) - 1]:
                raise RuntimeError("a flaky site")

        patcher = mock.patch.object(indexing._Service, "_serve", serve)
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = mock.patch.object(indexing._Service, "_find_sites", lambda self: None)
        patcher.start()
        self.addCleanup(patcher.stop)
        service = indexing._Service(db, db)
        indexing._services[id(db)] = service
        stop_services(self)
        service.add(path)
        with self.assertLogs(indexing.logger, logging.ERROR):
            service.start()
            deadline = time.monotonic() + TIMEOUT
            while len(calls) < len(outcomes) and time.monotonic() < deadline:
                time.sleep(0.05)
            service.stop()
            service.join(TIMEOUT)
        # The success of the third call removed the count of failures.
        self.assertEqual(calls[: len(outcomes)], [0, 1, 2, 0])

    def test_a_dropped_site_loses_its_failures(self):
        db = self.portal._p_jar.db()
        service = indexing._Service(db, db)
        path = ("", "gone")
        service.add(path)
        service._failures[path] = (3, time.monotonic())
        service._serve(path)
        self.assertNotIn(path, service._sites)
        self.assertNotIn(path, service._failures)

    def test_a_run_stops_when_another_thread_holds_the_lease(self):
        portal = self.portal
        catalog = aq_base(portal.portal_catalog)
        portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        lease = zoe.kv.Namespace(catalog._p_jar, "ephemeral", indexing.LEASE)
        lease.set(catalog._p_oid, b"another thread", ttl=indexing.LEASE_TTL)
        transaction.commit()
        indexer = indexing.Indexer(portal)
        indexer._lease = b"this thread"
        self.assertEqual(indexer.run(), 0)
        transaction.begin()
        self.assertTrue(queue_of(portal).scan(limit=1))
        lease.delete(catalog._p_oid)
        transaction.commit()
        self.assertGreater(indexer.run(), 0)
        transaction.begin()
        self.assertEqual(queue_of(portal).scan(), [])
        self.assertEqual(lease.get(catalog._p_oid), b"this thread")

    def test_a_root_without_namespaces_starts_only_the_mounted_thread(self):
        directory = tempfile.mkdtemp(prefix="zoe-plone-root-")
        self.addCleanup(shutil.rmtree, directory, True)
        root = ZODB.DB(FileStorage(f"{directory}/Data.fs"), database_name="main")
        self.addCleanup(root.close)
        mounted = ZODB.DB(
            zoe.Storage(f"{directory}/zoe"),
            databases=root.databases,
            database_name="mounted",
        )
        self.addCleanup(mounted.close)
        # The threads stop before the databases close.
        stop_services(self)
        with mock.patch.object(indexing, "_mount_paths", return_value=[]):
            indexing.database_opened(DatabaseOpenedWithRoot(root))
            self.assertEqual(list(indexing._services), [id(mounted)])
            self.assertIs(indexing._services[id(mounted)]._db, mounted)
            self.assertIs(indexing._root["db"], root)

    def test_a_failing_site_leaves_the_others_served(self):
        portal = self.portal
        db = portal._p_jar.db()
        portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        broken = ("", "broken")
        calls = []
        serve = indexing._Service._serve

        def failing(service, path):
            if path == broken:
                calls.append(time.monotonic())
                raise RuntimeError("a broken site")
            return serve(service, path)

        patcher = mock.patch.object(indexing._Service, "_serve", failing)
        patcher.start()
        self.addCleanup(patcher.stop)
        service = indexing._Service(db, db)
        indexing._services[id(db)] = service
        stop_services(self)
        service.add(broken)
        with self.assertLogs(indexing.logger, logging.ERROR) as logs:
            service.start()
            word = self.token()
            edit(portal["doc"], f"Edited {word}")
            transaction.commit()
            wait_for_empty(portal)
            self.assertEqual(self.search(SearchableText=word), [path_of(portal["doc"])])
            # Without a pause, the thread tries the broken site every
            # `POLL` seconds. With it, the pauses double from 0.4 s.
            time.sleep(2.0)
            service.stop()
            service.join(TIMEOUT)
        self.assertGreaterEqual(len(calls), 2)
        gaps = [b - a for a, b in itertools.pairwise(calls)]
        self.assertGreater(min(gaps), indexing.POLL * 1.5)
        self.assertIn("broken", logs.output[0])
        self.assertEqual(service._failures[broken][0], len(calls))

    def test_the_lease_has_one_holder(self):
        db = self.portal._p_jar.db()
        oid = aq_base(self.portal.portal_catalog)._p_oid
        first = indexing._Service(db, db)
        second = indexing._Service(db, db)
        tm = transaction.TransactionManager()
        connection = db.open(transaction_manager=tm)
        try:
            self.assertTrue(first._take(connection, tm, oid))
            self.assertTrue(first._take(connection, tm, oid))
            self.assertFalse(second._take(connection, tm, oid))
            first.stop()
            self.assertTrue(second._take(connection, tm, oid))
        finally:
            tm.abort()
            connection.close()
            second.stop()

    def test_the_thread_applies_the_queue_of_the_site(self):
        portal = self.portal
        db = portal._p_jar.db()
        portal.invokeFactory("Document", "doc", title="Document")
        transaction.commit()
        service = indexing._Service(db, db)
        indexing._services[id(db)] = service
        self.addCleanup(indexing._services.pop, id(db), None)
        self.addCleanup(service.stop)
        service.start()
        word = self.token()
        edit(portal["doc"], f"Edited {word}")
        transaction.commit()
        deadline = time.monotonic() + TIMEOUT
        while queue_of(portal).scan(limit=1) and time.monotonic() < deadline:
            time.sleep(0.05)
        transaction.begin()
        self.assertEqual(queue_of(portal).scan(), [])
        self.assertEqual(self.search(SearchableText=word), [path_of(portal["doc"])])
        self.assertTrue(indexing.status(portal)["lease"])
        service.stop()
        service.join(TIMEOUT)
        self.assertFalse(service.is_alive())
        transaction.begin()
        self.assertFalse(indexing.status(portal)["lease"])
