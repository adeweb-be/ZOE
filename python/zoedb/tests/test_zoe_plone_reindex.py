"""Acceptance test of the reindex queue of `zoe.plone`, without a Plone
site: the drain of the backend `reindex` on a `zoe.Storage`.

While the store holds the marker of the queue, each commit of the editor of
Loupe stages one key in the durable namespace `zoe.plone.reindex` for each
object that it writes, in its own transaction: the 8 bytes of the oid. The
test stages the keys as Loupe does: with a change of each object, in one
transaction.

Plone is not installed in the environment of these tests. The Zope
application of the store holds a site: an OFS folder that is a local site
of zope.component and holds a `portal_catalog`. The catalog of the test
maps the UID of each content object to its path, and answers
`unrestrictedSearchResults(UID=...)` as the catalog tool of CMFCore does.
Each content object records the calls of `reindexObject`.

The test checks:

- at its start, the drain writes the marker with the path of the site;
- each key leads to one reindex call for its object, with the indexes of
  the catalog, and goes;
- the key of a missing oid goes, with a log line;
- the key of an object that is no content of a site goes, with a log line;
- a reindex that fails leaves its key for a later pass, which reindexes
  the object and deletes the key;
- with `ZOE_PLONE_REINDEX_EVENT=1`, the drain sends `ObjectModifiedEvent`
  for the object before the reindex, and without it, it sends none;
- `uninstall()` removes the marker and stops the thread.
"""

import collections
import json
import logging
import threading
import time

import pytest
import ZODB
import zope.component.event  # noqa: F401  (zope.event dispatches to the registry)
import zope.event
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from persistent.mapping import PersistentMapping
from ZODB.utils import oid_repr
from zope.component import getGlobalSiteManager
from zope.component.interfaces import ISite
from zope.interface import implementer
from zope.lifecycleevent.interfaces import IObjectModifiedEvent
from zope.processlifetime import DatabaseOpenedWithRoot

import zoe
import zoe.kv
from zoe.plone import reindex

# The longest wait of a test for the drain, in seconds.
WAIT = 20.0

# The calls of `reindexObject`: the path of the object and the indexes.
CALLS = []
# The ids of the objects whose `reindexObject` fails.
FAILING = set()
# The calls of `reindexObject` of each id, those that failed included.
ATTEMPTS = collections.Counter()
# The events that the drain sent: the type of the event and the path of
# its object.
EVENTS = []


@implementer(ISite)
class Site(Folder):
    """A folder that is a local site and holds a catalog."""

    def getSiteManager(self):
        return getGlobalSiteManager()

    def setSiteManager(self, manager):
        raise NotImplementedError


class Brain:
    """A result of a search of the catalog."""

    def __init__(self, path):
        self._path = path

    def getPath(self):
        return self._path


class Catalog(SimpleItem):
    """The catalog of a site: the path of each UID."""

    def __init__(self, id):
        self.id = id
        self.uids = PersistentMapping()

    def indexes(self):
        return ["Title", "UID"]

    def unrestrictedSearchResults(self, UID=None):
        path = self.uids.get(UID)
        return [] if path is None else [Brain(path)]


class Content(SimpleItem):
    """A content object of a site, with a UID."""

    def __init__(self, id, uid):
        self.id = id
        self.title = id
        setattr(self, "_plone.uuid", uid)

    def reindexObject(self, idxs=()):
        ATTEMPTS[self.getId()] += 1
        if self.getId() in FAILING:
            raise RuntimeError(f"the reindex of {self.getId()} fails")
        CALLS.append(("/".join(self.getPhysicalPath()), tuple(idxs)))


def wait_for(condition, what):
    """Wait until `condition()` is true, at most `WAIT` seconds."""
    deadline = time.monotonic() + WAIT
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"the drain did not {what} within {WAIT} s")
        time.sleep(0.02)


def drains():
    """Return the threads of the drain that run."""
    return [
        thread
        for thread in threading.enumerate()
        if thread.name == "zoe.plone.reindex" and thread.is_alive()
    ]


@pytest.fixture
def db(tmp_path, monkeypatch):
    """A store with a Zope application, a site `site` with its catalog and
    the contents `doc-1`, `doc-2` and `doc-3`, and an object `loose` with a
    UID outside the site. The drain scans the queue every 0.05 s."""
    monkeypatch.setattr(reindex, "POLL", 0.05)
    monkeypatch.delenv(reindex.EVENT, raising=False)
    CALLS.clear()
    FAILING.clear()
    ATTEMPTS.clear()
    EVENTS.clear()
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    with db.transaction() as conn:
        app = Application()
        conn.root()["Application"] = app
        app._setObject("site", Site("site"), set_owner=False)
        site = app["site"]
        site._setObject("portal_catalog", Catalog("portal_catalog"), set_owner=False)
        for number in (1, 2, 3):
            name = f"doc-{number}"
            site._setObject(name, Content(name, f"uid-{number}"), set_owner=False)
            site.portal_catalog.uids[f"uid-{number}"] = f"/site/{name}"
        app._setObject("loose", Content("loose", "uid-loose"), set_owner=False)
    yield db
    reindex.uninstall()
    db.close()


def start(db):
    """Install the backend and open the database, as Zope does at its
    start."""
    reindex.install()
    zope.event.notify(DatabaseOpenedWithRoot(db))


def marker(db):
    """Return the marker of the queue of the store, or None."""
    return db.storage.kv_get("durable", reindex.NAMESPACE, reindex.MARKER)


def queued(db):
    """Return the keys of the queue of the store, without the marker."""
    return {
        key
        for key, _value in db.storage.kv_scan("durable", reindex.NAMESPACE)
        if key != reindex.MARKER
    }


def stage(db, *names, oids=()):
    """Change the title of the objects `names` of the application and stage
    their keys in one transaction, as a commit of Loupe does, with the keys
    of `oids` too. Return the oid of each object."""
    with db.transaction() as conn:
        app = conn.root()["Application"]
        queue = zoe.kv.Namespace(conn, "durable", reindex.NAMESPACE)
        found = []
        for name in names:
            obj = app.unrestrictedTraverse(name)
            obj.title = f"{obj.getId()}, edited"
            found.append(obj._p_oid)
        for oid in [*found, *oids]:
            queue.set(oid, time.time_ns().to_bytes(8, "big"))
    return found


def test_the_drain_writes_the_marker_with_the_path_of_the_site(db):
    assert not reindex.installed()
    assert marker(db) is None
    start(db)
    assert reindex.installed()
    wait_for(lambda: marker(db) is not None, "write the marker")
    assert json.loads(marker(db)) == {"sites": ["/site"]}
    assert len(drains()) == 1
    # A second install changes nothing.
    reindex.install()
    assert len(drains()) == 1


def test_each_key_leads_to_one_reindex_of_its_object_and_goes(db):
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    first, second = stage(db, "site/doc-1", "site/doc-2")
    wait_for(lambda: not queued(db), "empty the queue")
    assert sorted(CALLS) == [
        ("/site/doc-1", ("Title", "UID")),
        ("/site/doc-2", ("Title", "UID")),
    ]
    assert not EVENTS
    # A new edit of an object stages its key again.
    stage(db, "site/doc-1")
    wait_for(lambda: len(CALLS) == 3, "reindex the object again")
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS[-1] == ("/site/doc-1", ("Title", "UID"))
    # The marker stays.
    assert marker(db) is not None


def test_the_key_of_a_missing_oid_goes_with_a_log_line(db, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    missing = db.storage.new_oid()
    stage(db, "site/doc-3", oids=[missing])
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == [("/site/doc-3", ("Title", "UID"))]
    lines = [record.getMessage() for record in caplog.records]
    assert any(oid_repr(missing) in line and "gone" in line for line in lines), lines


def test_the_key_of_an_object_outside_the_sites_goes_with_a_log_line(db, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    (loose,) = stage(db, "loose")
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == []
    lines = [record.getMessage() for record in caplog.records]
    assert any(
        oid_repr(loose) in line and "no content of a site" in line for line in lines
    ), lines


def test_a_reindex_that_fails_leaves_its_key_for_a_later_pass(db, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    FAILING.add("doc-2")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    _first, second = stage(db, "site/doc-1", "site/doc-2")
    wait_for(lambda: ATTEMPTS["doc-2"] >= 2, "try the failing reindex twice")
    # The other key went; the key of the failing reindex stays.
    assert queued(db) == {second}
    assert CALLS == [("/site/doc-1", ("Title", "UID"))]
    failures = [
        record
        for record in caplog.records
        if oid_repr(second) in record.getMessage() and record.exc_info
    ]
    assert failures, [record.getMessage() for record in caplog.records]
    assert isinstance(failures[0].exc_info[1], RuntimeError)
    # The reindex works again: a later pass reindexes the object and
    # deletes its key.
    FAILING.clear()
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS[-1] == ("/site/doc-2", ("Title", "UID"))


@pytest.fixture
def events():
    """Record each `ObjectModifiedEvent` that the drain sends."""

    def record(event):
        if IObjectModifiedEvent.providedBy(event):
            path = "/".join(event.object.getPhysicalPath())
            EVENTS.append((type(event).__name__, path, len(CALLS)))

    zope.event.subscribers.append(record)
    yield EVENTS
    zope.event.subscribers.remove(record)


def test_with_the_setting_the_drain_sends_object_modified_event(
    db, events, monkeypatch
):
    monkeypatch.setenv(reindex.EVENT, "1")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    stage(db, "site/doc-1")
    wait_for(lambda: not queued(db), "empty the queue")
    # The event comes before the reindex: no call was made when it came.
    assert events == [("ObjectModifiedEvent", "/site/doc-1", 0)]
    assert CALLS == [("/site/doc-1", ("Title", "UID"))]


def test_a_setting_that_is_not_known_is_refused(db, monkeypatch):
    monkeypatch.setenv(reindex.EVENT, "yes")
    with pytest.raises(ValueError, match=reindex.EVENT):
        reindex.install()
    assert not reindex.installed()


def test_uninstall_removes_the_marker_and_stops_the_thread(db):
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    assert drains()
    reindex.uninstall()
    assert not reindex.installed()
    assert marker(db) is None
    assert drains() == []
    # Without the backend, a key stays in the queue.
    (first,) = stage(db, "site/doc-1")
    time.sleep(0.5)
    assert queued(db) == {first}
    assert CALLS == []
    # A second uninstall does nothing.
    reindex.uninstall()
    # An install drains the keys that wait.
    reindex.install()
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == [("/site/doc-1", ("Title", "UID"))]
    assert marker(db) is not None
