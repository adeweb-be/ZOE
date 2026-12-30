"""Acceptance test of the entries that wait for the indexer.

With queued indexing on, the catalog shows an item as it was before the
last save until the indexer applies the save. Meanwhile, the object itself
already has its new state: a visitor may no longer see it, or it is gone.

`TestPagesOfAVisitor` holds the indexer. An editor retracts or deletes a
Document of a public Folder. Then an anonymous visitor reads the pages of
the Folder and the search of the site. Each gives a page without the
Document, and no redirect to the login form.

`TestSearches` checks the searches on a `zoe.Storage`, with a connection of
its own for the visitor.

The layers of plone.app.testing need the interpreter of a Plone instance.
`just plone zoe backends` runs this module, with the other tests of
`zoe.plone` that need a Plone site.
"""

import contextlib
import logging
import unittest
from unittest import mock

import transaction
from AccessControl import getSecurityManager
from AccessControl.SecurityManagement import noSecurityManager, setSecurityManager
from Acquisition import aq_base
from plone.app.testing import (
    PLONE_FUNCTIONAL_TESTING,
    PLONE_SITE_ID,
    TEST_USER_ID,
    TEST_USER_NAME,
    login,
    setRoles,
)
from plone.namedfile.file import NamedBlobFile
from plone.testing.zope import Browser
from Products.CMFCore.CatalogTool import CatalogTool
from Testing.makerequest import makerequest

import zoe.kv
from zoe.plone import access, indexing
from zoe.plone.tests.helpers import open_site


def add_content(portal):
    """Add a public Folder `folder` with two public Documents, `kept` and
    `closed`, and a File `file`, which has no workflow."""
    workflow = portal.portal_workflow
    workflow.setDefaultChain("simple_publication_workflow")
    portal.invokeFactory("Folder", "folder", title="Open folder")
    folder = portal["folder"]
    workflow.doActionFor(folder, "publish")
    for name in ("kept", "closed"):
        folder.invokeFactory("Document", name, title=f"Paper {name}")
        workflow.doActionFor(folder[name], "publish")
    folder.invokeFactory("File", "file", title="Paper file")
    folder["file"].file = NamedBlobFile(data=b"text", filename="file.txt")


class TestPagesOfAVisitor(unittest.TestCase):
    layer = PLONE_FUNCTIONAL_TESTING

    def setUp(self):
        self.portal = self.layer["portal"]
        setRoles(self.portal, TEST_USER_ID, ["Manager"])
        login(self.portal, TEST_USER_NAME)
        self.workflow = self.portal.portal_workflow
        add_content(self.portal)
        transaction.commit()
        indexing.install()
        self.addCleanup(indexing.uninstall)

    def read(self, path):
        """Return the page at `path` of the site, for an anonymous visitor."""
        browser = Browser(self.layer["app"])
        browser.handleErrors = True
        browser.raiseHttpErrors = False
        browser.open(f"{self.portal.absolute_url()}/{path}")
        self.assertNotIn("login", browser.url)
        self.assertTrue(browser.headers["status"].startswith("200"), browser.headers)
        return browser.contents

    def check_pages(self):
        for path in (
            "folder",
            "folder/listing_view",
            "folder/summary_view",
            "folder/tabular_view",
            "@@search?SearchableText=Paper",
        ):
            with self.subTest(path):
                page = self.read(path)
                self.assertIn("Paper kept", page)
                self.assertNotIn("Paper closed", page)

    def test_a_retracted_document(self):
        self.workflow.doActionFor(self.portal["folder"]["closed"], "retract")
        transaction.commit()
        self.check_pages()

    def test_a_deleted_document(self):
        self.portal["folder"].manage_delObjects(["closed"])
        transaction.commit()
        self.check_pages()


class TestSearches(unittest.TestCase):
    layer = PLONE_FUNCTIONAL_TESTING

    def setUp(self):
        setRoles(self.layer["portal"], TEST_USER_ID, ["Manager"])
        transaction.commit()
        open_site(self, {}, "zoe-plone-stale-", 4, TEST_USER_NAME)
        self.workflow = self.portal.portal_workflow
        add_content(self.portal)
        transaction.commit()
        indexing.install()
        self.addCleanup(indexing.uninstall)

    @contextlib.contextmanager
    def visitor(self):
        """Open the site for an anonymous visitor, on a connection and a
        snapshot of its own. Yield the search, which gives the ids of the
        items below the Folder."""
        editor = getSecurityManager()
        connection = self.db.open(transaction.TransactionManager())
        try:
            app = makerequest(connection.root()["Application"])
            catalog = app[PLONE_SITE_ID].portal_catalog

            def search(**query):
                query = {"path": "/plone/folder", "sort_on": "getId", **query}
                noSecurityManager()
                try:
                    result = catalog.searchResults(**query)
                    self.assertEqual(result.actual_result_count, len(result))
                    return [brain.getId for brain in result]
                finally:
                    setSecurityManager(editor)

            yield search
        finally:
            connection.transaction_manager.abort()
            connection.close()

    def found(self, **query):
        """Return the ids that a new visitor finds."""
        with self.visitor() as search:
            return search(**query)

    def keys(self, flavour="durable", prefix=access.WAITING):
        """Return the paths of the access keys of a namespace."""
        catalog = aq_base(self.portal.portal_catalog)
        name = prefix + catalog._p_oid.hex()
        pairs = zoe.kv.Namespace(catalog._p_jar, flavour, name).scan()
        return sorted(path.decode() for _key, path in pairs)

    def drain(self):
        try:
            indexing.Indexer(self.portal).run()
        finally:
            transaction.begin()

    def retract(self, obj):
        self.workflow.doActionFor(obj, "retract")
        transaction.commit()

    def test_the_search_by_score_and_the_sorted_search(self):
        everything = ["closed", "file", "folder", "kept"]
        self.assertEqual(self.found(), everything)
        self.retract(self.portal["folder"]["closed"])
        self.assertEqual(self.found(), ["file", "folder", "kept"])
        self.assertEqual(
            sorted(self.found(sort_on=None, SearchableText="Paper")),
            ["file", "kept"],
        )

    def test_a_user_with_the_right_keeps_the_entry(self):
        self.retract(self.portal["folder"]["closed"])
        catalog = self.portal.portal_catalog
        found = [brain.getId for brain in catalog(path="/plone/folder/closed")]
        self.assertEqual(found, ["closed"])
        # The entry of an object that is gone opens for no user.
        self.portal["folder"].manage_delObjects(["closed"])
        transaction.commit()
        self.assertEqual(len(catalog(path="/plone/folder/closed")), 0)
        search = catalog.unrestrictedSearchResults
        self.assertEqual(len(search(path="/plone/folder/closed")), 1)

    def test_the_items_that_take_the_rights_of_their_folder(self):
        self.retract(self.portal["folder"])
        # The Documents are public by their own workflow.
        self.assertEqual(self.found(), ["closed", "kept"])
        self.drain()
        self.assertEqual(self.found(), ["closed", "kept"])

    def test_a_renamed_folder(self):
        self.portal.manage_renameObject("folder", "moved")
        transaction.commit()
        self.assertEqual(self.found(), [])
        self.drain()
        self.assertEqual(len(self.found(path="/plone/moved")), 4)

    def test_a_visitor_who_began_before_the_batch(self):
        with self.visitor() as earliest:
            self.assertIn("closed", earliest())
            self.retract(self.portal["folder"]["closed"])
            with self.visitor() as search:
                self.drain()
                self.assertEqual(self.keys(), [])
                # The snapshot holds the retracted object and its old entry.
                self.assertNotIn("closed", search())
            # This visitor still reads the public object.
            self.assertIn("closed", earliest())

    def test_an_operation_that_fails_for_good(self):
        closed = self.portal["folder"]["closed"]
        self.retract(closed)
        error = ValueError("an indexer of the test fails")
        with mock.patch.object(CatalogTool, "_reindexObject", side_effect=error):
            for _ in range(indexing.FAILURES):
                with self.assertLogs("zoe.plone.indexing", logging.WARNING):
                    self.drain()
        self.assertEqual(indexing.status(self.portal)["pending"], 0)
        self.assertNotIn("closed", self.found())
        self.assertEqual(set(self.keys()), {"/plone/folder/closed"})
        indexing.retry_failed(self.portal)
        transaction.commit()
        self.drain()
        self.assertNotIn("closed", self.found())
        self.assertEqual(self.keys(), [])

    def test_only_a_change_of_access_writes_a_key(self):
        folder = self.portal["folder"]
        folder.invokeFactory("Document", "new", title="Paper new")
        folder["kept"].title = "Paper edited"
        folder["kept"].reindexObject()
        transaction.commit()
        self.assertEqual(self.keys(), [])
        self.retract(folder["closed"])
        self.assertEqual(set(self.keys()), {"/plone/folder/closed"})
        self.drain()
        self.assertEqual(self.keys(), [])
        done = set(self.keys("ephemeral", access.DONE))
        self.assertEqual(done, {"/plone/folder/closed"})

    def test_a_search_asks_no_object_without_a_change(self):
        # The rights stay the same, so the entry stays in the results.
        self.portal["folder"]["kept"].reindexObjectSecurity()
        transaction.commit()
        with mock.patch.object(access, "_opens", return_value=True) as opens:
            self.assertIn("kept", self.found())
            self.assertEqual(opens.call_count, 1)
            self.drain()
            # The key is still in the namespace of the applied keys. The
            # snapshot of a new visitor does not need it.
            self.assertEqual(
                set(self.keys("ephemeral", access.DONE)), {"/plone/folder/kept"}
            )
            self.assertIn("kept", self.found())
            self.assertEqual(opens.call_count, 1)

    def test_the_most_objects_that_a_search_asks(self):
        for name in ("closed", "kept"):
            self.portal["folder"][name].reindexObjectSecurity()
        transaction.commit()
        self.assertEqual(self.found(), ["closed", "file", "folder", "kept"])
        with mock.patch.object(access, "CHECKS", 1):
            self.assertEqual(self.found(), ["closed", "file", "folder"])

    def test_uninstall_gives_the_stock_searches_back(self):
        self.retract(self.portal["folder"]["closed"])
        indexing.uninstall()
        self.assertIn("closed", self.found())


if __name__ == "__main__":
    unittest.main()
