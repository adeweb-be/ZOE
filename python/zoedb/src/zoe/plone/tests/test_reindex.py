"""Acceptance test of the reindex queue of `zoe.plone` with Loupe, on a
Plone site over `zoe serve` (F16, "Application invariants", guard 3).

The site of `zoe.plone.testing.ZOE_SERVE_SITE` lives in a database whose
storage is the native client of a `zoe serve`, with no `DemoStorage` on
it. The test installs the backend `reindex` and opens the database, as
Zope does at its start: the drain of the backend starts on its own thread
and writes the marker of the queue with the path of the site.

The test binary of zoe-loupe, `loupe_edit`
(`crates/zoe-loupe/examples/loupe_edit.rs`), then changes the title of a
Document through the server, in expert mode, as the window does. Loupe
writes no catalog: its commit stages the key of the Document in the queue.
Within 10 seconds of that commit, a catalog search in the instance finds
the new title and not the old one. The request that searches writes
nothing: the drain reindexed the Document in a transaction of its own.

An edit of the local roles of a folder in Loupe also stages the security
key of the folder. Within the same delay, the catalog search of a user who
lost the role no longer gives the Document in the folder. No request to
Plone writes: the drain reindexed the security of the folder and of the
Document.

`just plone zoe backends -t test_reindex` runs it. The recipe builds
`loupe_edit` next to the `zoe` binary of `ZOE_BINARY`, in `examples/`.
"""

import json
import pathlib
import subprocess
import time
import unittest

import transaction
from Acquisition import aq_base
from plone.testing import zope as zope_testing
from Testing.makerequest import makerequest
from zope.globalrequest import clearRequest, setRequest
from zope.processlifetime import DatabaseOpenedWithRoot

from zoe.plone import reindex
from zoe.plone import testing as zoe_testing
from zoe.plone.tests.test_catalog_mirror import opened
from zoe.testing import ZoeServer

# The longest delay between the commit of Loupe and the search that finds
# its change, in seconds (F16).
DELAY = 10.0
# The longest wait for the marker of the queue, in seconds.
WAIT = 30.0
# A word of the title before the edit, and a word of the title after it.
OLD = "Lighthouse"
NEW = "Windmill"
# The user who reads the folder through a local role.
READER = "loupe-reader"
PASSWORD = "secret-of-the-reader"


def binary():
    """Return the path of the test binary `loupe_edit`."""
    path = pathlib.Path(ZoeServer.binary()).parent / "examples" / "loupe_edit"
    if not path.exists():
        raise AssertionError(
            f"{path} does not exist: `just plone zoe backends` builds it"
        )
    return path


def titles(site, word):
    """Return the titles of the brains whose `Title` holds `word`."""
    brains = site.portal_catalog.unrestrictedSearchResults(Title=word)
    return [brain.Title for brain in brains]


class TestALoupeEditIsReindexedInPlone(unittest.TestCase):
    layer = zoe_testing.ZOE_SERVE_SITE

    def setUp(self):
        self.db = self.layer["zoeDB"]
        self.storage = self.layer["zoeStorage"]
        self.server = self.layer["zoeServer"]
        with opened(self.db) as site:
            site.invokeFactory("Document", "loupe-doc", title=f"{OLD} title")
            transaction.commit()
            self.oid = aq_base(site["loupe-doc"])._p_oid
            self.modified = site["loupe-doc"].modified()
            self.assertEqual(titles(site, OLD), [f"{OLD} title"])
            self.assertEqual(titles(site, NEW), [])
        self.addCleanup(self.remove)
        reindex.install()
        self.addCleanup(reindex.uninstall)
        reindex.database_opened(DatabaseOpenedWithRoot(self.db))
        deadline = time.monotonic() + WAIT
        while self.marker() is None:
            if time.monotonic() > deadline:
                raise AssertionError("the drain wrote no marker")
            time.sleep(0.05)

    def remove(self):
        """Remove the Document, which the site of the layer keeps."""
        with opened(self.db) as site:
            site.manage_delObjects(["loupe-doc"])
            transaction.commit()

    def marker(self):
        """Return the marker of the queue, as JSON, or None."""
        value = self.storage.kv_get("durable", reindex.NAMESPACE, reindex.MARKER)
        return None if value is None else json.loads(value)

    def keys(self):
        """Return the keys of the queue, without the marker."""
        return {
            key
            for key, _ in self.storage.kv_scan("durable", reindex.NAMESPACE)
            if key != reindex.MARKER
        }

    def edit_in_loupe(self):
        """Change the title of the Document with the editor of Loupe.
        Return the report of `loupe_edit`."""
        edit = {
            "op": "set",
            "at": "/title",
            "value": {"type": "str", "value": f"{NEW} title"},
        }
        return self.loupe(self.oid, "retitle the document", edit)

    def loupe(self, oid, description, edit):
        """Commit the edit `edit` of the object `oid` with the editor of
        Loupe, through the server. Return the report of `loupe_edit`."""
        host, port = self.server.address
        command = [
            str(binary()),
            "--server",
            f"{host}:{port}",
            "1",
            f"0x{int.from_bytes(oid, 'big'):x}",
            description,
            json.dumps([edit]),
        ]
        result = subprocess.run(command, capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_a_loupe_edit_shows_in_a_catalog_search_within_ten_seconds(self):
        self.assertEqual(self.marker(), {"sites": ["/plone"]})
        report = self.edit_in_loupe()
        committed = time.monotonic()
        self.assertEqual([change["path"] for change in report["changes"]], ["/title"])
        # Loupe staged the key of the Document with its commit.
        self.assertTrue(report["queued"])

        # A catalog search in the instance finds the new title within the
        # delay, and no longer finds the old one.
        while True:
            with opened(self.db) as site:
                found, gone = titles(site, NEW), titles(site, OLD)
            if found == [f"{NEW} title"] and gone == []:
                break
            if time.monotonic() - committed > DELAY:
                self.fail(f"after {DELAY} s the catalog gives {found} and {gone}")
            time.sleep(0.1)

        # The drain deleted the key of the Document.
        self.assertEqual(self.keys(), set())

        # A request that searches writes nothing: the reindex is not its
        # work.
        self.storage.sync()
        before = self.storage.lastTransaction()
        connection = self.db.open()
        try:
            app = makerequest(connection.root()["Application"])
            setRequest(app.REQUEST)
            site = app["plone"]
            self.assertEqual(titles(site, NEW), [f"{NEW} title"])
            self.assertEqual(titles(site, OLD), [])
            self.assertFalse(connection._registered_objects)
            transaction.commit()
        finally:
            transaction.abort()
            clearRequest()
            connection.close()
        self.storage.sync()
        self.assertEqual(self.storage.lastTransaction(), before)

        # The object holds the new title, and the modification date of the
        # save of Plone: the reindex changes no date.
        with opened(self.db) as site:
            doc = site["loupe-doc"]
            self.assertEqual(doc.title, f"{NEW} title")
            self.assertEqual(doc.modified(), self.modified)
            brain = site.portal_catalog.unrestrictedSearchResults(UID=doc.UID())[0]
            self.assertEqual(brain.modified, self.modified)

    def add_shared_folder(self):
        """Add a folder with a Document, which `READER` reads through a
        local role of the folder alone. Return the oid of the folder."""
        with opened(self.db) as site:
            site.acl_users.userFolderAddUser(READER, PASSWORD, ["Member"], [])
            site.invokeFactory("Folder", "loupe-folder", title="Shared")
            folder = site["loupe-folder"]
            folder.invokeFactory("Document", "below", title="Below")
            folder.manage_setLocalRoles(READER, ["Reader"])
            folder.reindexObjectSecurity()
            transaction.commit()
            return aq_base(folder)._p_oid

    def remove_shared_folder(self):
        with opened(self.db) as site:
            site.manage_delObjects(["loupe-folder"])
            site.acl_users._doDelUsers([READER])
            transaction.commit()

    def seen_by_the_reader(self):
        """Return the ids that a catalog search gives `READER` in the
        folder. The request aborts its transaction, so it writes nothing."""
        with opened(self.db) as site:
            zope_testing.login(site.acl_users, READER)
            brains = site.portal_catalog.searchResults(path="/plone/loupe-folder")
            return {brain.getId for brain in brains}

    def test_a_loupe_edit_of_the_local_roles_hides_the_document_below(self):
        folder = self.add_shared_folder()
        self.addCleanup(self.remove_shared_folder)
        self.assertEqual(self.seen_by_the_reader(), {"loupe-folder", "below"})

        at = f"/__ac_local_roles__/{READER}"
        edit = {"op": "remove", "at": at}
        report = self.loupe(folder, "take the role of the reader", edit)
        committed = time.monotonic()
        self.assertEqual([change["path"] for change in report["changes"]], [at])
        self.assertTrue(report["queued"])

        # The search of the user no longer gives the folder and the
        # Document, and the drain deleted the two keys of the folder.
        while (seen := self.seen_by_the_reader()) or self.keys():
            if time.monotonic() - committed > DELAY:
                self.fail(f"after {DELAY} s the user still sees {seen}")
            time.sleep(0.1)
