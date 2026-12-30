"""Acceptance test of the reindex queue of `zoe.plone`, without a Plone
site: the drain of the backend `reindex` on a `zoe.Storage`.

While the store holds the marker of the queue, each commit of the editor of
Loupe stages one key in the durable namespace `zoe.plone.reindex` for each
object that it writes, in its own transaction: the 8 bytes of the oid. A
commit that changes the local roles or a permission of an object also
stages its security key: the 8 bytes of the oid, then `s`. The test stages
the keys as Loupe does: with a change of each object, in one transaction.

Plone is not installed in the environment of these tests. The Zope
application of the store holds a site: an OFS folder that is a local site
of zope.component and holds a `portal_catalog`. The catalog of the test
maps the UID of each content object to its path, and answers
`unrestrictedSearchResults(UID=...)` as the catalog tool of CMFCore does.
Each content object records the calls of `reindexObject` and of
`reindexObjectSecurity`, and adds one to a counter of its catalog, as the
catalog tool writes its catalog.

The test checks:

- at its start, the drain writes the marker with the path of the site;
- each key leads to one reindex call for its object, with the indexes of
  the catalog, and goes;
- the key of a missing oid goes, with a log line;
- a security key leads to one call of `reindexObjectSecurity`, without an
  event, and the first key of the object leads to none;
- a security reindex that fails leaves its key, and the first key of the
  object goes: each key has a transaction of its own;
- the security key of a missing oid goes, with a log line;
- the key of an object that is no content of a site goes, with a log line;
- the key of an object of a site that is new since the last search of the
  sites is reindexed, not dropped: the drain searches the sites again, once
  for a pass with many such keys;
- the key of an object that traversal finds by acquisition at the old
  path of its catalog entry goes, with a log line, and the object gets no
  entry at another path;
- a reindex that fails leaves its key for a later pass, which reindexes
  the object and deletes the key;
- a container on the path of an object whose record does not load, or a
  record of its tree, is such a failure, and the log names the error;
- the key of an object that its container does not hold any more goes;
- a site in a folder that does not load is such a failure too: the key
  stays, the marker keeps the path of the site, and the keys of another
  site are drained meanwhile;
- the key of an object that is in no site goes when the store has a
  registered catalog that loads, and one that is gone;
- a mount point that gives no object keeps the keys of the objects below
  it, and the keys of the other sites are drained meanwhile;
- an error in the catalog of a site fails no key of another site;
- the key of an object without a UID goes also while a site does not load;
- a key whose reindex fails waits for a pause that grows, so the keys
  after it pass; the log gives the traceback once, then the count;
- an edit of an object that commits during its reindex keeps its key, also
  when the object is in another database than its catalog, so a later pass
  reindexes the edit;
- with `ZOE_PLONE_REINDEX_EVENT=1`, the drain sends `ObjectModifiedEvent`
  for the object before the reindex, and without it, it sends none;
- `uninstall()` removes the marker and stops the thread, also in a process
  where the backend is not installed.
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
from Acquisition import aq_base
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from persistent.mapping import PersistentMapping
from Products.ZCatalog.Catalog import Catalog as ZCatalogCatalog
from test_zoe_plone_indexing_failures import MountPoint, TreeFolder
from ZODB.Connection import Connection
from ZODB.POSException import POSKeyError, StorageSystemError
from ZODB.utils import oid_repr
from zope.component import getGlobalSiteManager
from zope.component.interfaces import ISite
from zope.globalrequest import getRequest
from zope.interface import implementer
from zope.lifecycleevent.interfaces import IObjectModifiedEvent
from zope.processlifetime import DatabaseOpenedWithRoot

import zoe
import zoe.kv
from zoe.plone import catalog as mirror
from zoe.plone import indexing, reindex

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
# The titles of the objects that `reindexObject` read.
TITLES = []
# The request of each call of `reindexObject`, and the one that the object
# acquires.
REQUESTS = []
# The calls of `reindexObjectSecurity`: the path of the object.
SECURITY = []
# The ids of the objects whose `reindexObjectSecurity` fails.
SECURITY_FAILING = set()
# The gates of `reindexObject`, by the id of the object: the next call
# sets the first event, then waits for the second.
GATES = {}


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
        self.count = 0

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
        gate = GATES.pop(self.getId(), None)
        if gate is not None:
            entered, release = gate
            entered.set()
            release.wait(WAIT)
        if self.getId() in FAILING:
            raise RuntimeError(f"the reindex of {self.getId()} fails")
        self.portal_catalog.count += 1
        CALLS.append(("/".join(self.getPhysicalPath()), tuple(idxs)))
        TITLES.append(self.title)
        REQUESTS.append((getRequest(), self.REQUEST))

    def reindexObjectSecurity(self):
        if self.getId() in SECURITY_FAILING:
            raise RuntimeError(f"the security reindex of {self.getId()} fails")
        self.portal_catalog.count += 1
        SECURITY.append("/".join(self.getPhysicalPath()))


def wait_for(condition, what):
    """Wait until `condition()` is true, at most `WAIT` seconds."""
    deadline = time.monotonic() + WAIT
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"the drain did not {what} within {WAIT} s")
        time.sleep(0.02)


def logged(caplog, *parts):
    """Tell if a log record holds each text of `parts`. The drain logs
    after its commit, so a test waits for the record."""
    return any(
        all(part in record.getMessage() for part in parts) for record in caplog.records
    )


def drains():
    """Return the threads of the drain that run."""
    return [
        thread
        for thread in threading.enumerate()
        if thread.name == "zoe.plone.reindex" and thread.is_alive()
    ]


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    """Clear the records of the fakes. The drain scans the queue every
    0.05 s, and the pause of a key that fails is at most 0.4 s."""
    monkeypatch.setattr(reindex, "POLL", 0.05)
    monkeypatch.setattr(reindex, "KEY_BACKOFF", 0.4)
    monkeypatch.delenv(reindex.EVENT, raising=False)
    CALLS.clear()
    FAILING.clear()
    ATTEMPTS.clear()
    EVENTS.clear()
    TITLES.clear()
    REQUESTS.clear()
    SECURITY.clear()
    SECURITY_FAILING.clear()
    GATES.clear()


@pytest.fixture
def db(tmp_path):
    """A store with a Zope application, a site `site` with its catalog and
    the contents `doc-1`, `doc-2` and `doc-3`, and an object `loose` with a
    UID outside the site."""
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


def stage(db, *names, oids=(), store=None, title=None):
    """Change the title of the objects `names` of the application and stage
    their keys in one transaction, as a commit of Loupe does, with the keys
    of `oids` too. The keys go to the queue of the database `store` of the
    group of `db`, else to the queue of `db`. The new title is `title`, else
    the id of the object with ", edited". Return the oid of each object."""
    with db.transaction() as conn:
        app = conn.root()["Application"]
        jar = conn if store is None else conn.get_connection(store)
        queue = zoe.kv.Namespace(jar, "durable", reindex.NAMESPACE)
        found = []
        for name in names:
            obj = app.unrestrictedTraverse(name)
            obj.title = title or f"{obj.getId()}, edited"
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


def test_each_object_of_a_pass_has_a_request_of_its_own(db):
    # Plone keeps values for the life of a request, and each object has a
    # transaction of its own.
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    stage(db, "site/doc-1", "site/doc-2")
    wait_for(lambda: not queued(db), "empty the queue")
    (first, of_first), (second, of_second) = REQUESTS
    assert None not in (first, second)
    assert first is not second
    assert of_first is first
    assert of_second is second


def test_the_key_of_a_missing_oid_goes_with_a_log_line(db, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    missing = db.storage.new_oid()
    stage(db, "site/doc-3", oids=[missing])
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == [("/site/doc-3", ("Title", "UID"))]
    wait_for(lambda: logged(caplog, oid_repr(missing), "gone"), "log the key")


def test_the_key_of_an_object_outside_the_sites_goes_with_a_log_line(db, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    (loose,) = stage(db, "loose")
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == []
    wait_for(
        lambda: logged(caplog, oid_repr(loose), "no content of a site"), "log the key"
    )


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


def test_a_security_key_leads_to_one_security_reindex_without_an_event(
    db, events, monkeypatch
):
    monkeypatch.setenv(reindex.EVENT, "1")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    # The first key alone: no security reindex.
    (oid,) = stage(db, "site/doc-1")
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == [("/site/doc-1", ("Title", "UID"))]
    assert SECURITY == []
    # The two keys of the object, as an edit of the local roles stages them.
    stage(db, "site/doc-1", oids=[oid + b"s"])
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == [("/site/doc-1", ("Title", "UID"))] * 2
    assert SECURITY == ["/site/doc-1"]
    # The security key alone: no other reindex, and no event.
    stage(db, oids=[oid + b"s"])
    wait_for(lambda: not queued(db), "empty the queue")
    assert SECURITY == ["/site/doc-1"] * 2
    assert len(CALLS) == 2
    assert [path for _type, path, _count in events] == ["/site/doc-1"] * 2


def test_a_security_reindex_that_fails_leaves_its_key(db, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    SECURITY_FAILING.add("doc-2")
    with db.transaction() as conn:
        oid = conn.root()["Application"]["site"]["doc-2"]._p_oid
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    stage(db, "site/doc-2", oids=[oid + b"s"])
    wait_for(lambda: logged(caplog, oid_repr(oid), "failed 2 times"), "try again")
    # The first key went in a transaction of its own.
    assert queued(db) == {oid + b"s"}
    assert CALLS == [("/site/doc-2", ("Title", "UID"))]
    assert SECURITY == []
    failures = [record for record in caplog.records if record.exc_info]
    assert len(failures) == 1, failures
    assert "its key stays" in failures[0].getMessage()
    # The reindex works again: a later pass does it, and deletes the key.
    SECURITY_FAILING.clear()
    wait_for(lambda: not queued(db), "empty the queue")
    assert SECURITY == ["/site/doc-2"]
    assert len(CALLS) == 1


def test_the_security_key_of_a_missing_oid_goes_with_a_log_line(db, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    missing = db.storage.new_oid()
    # A key of 9 bytes with another end is the key of no object.
    other = missing + b"x"
    stage(db, oids=[missing + b"s", other])
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == []
    assert SECURITY == []
    wait_for(lambda: logged(caplog, oid_repr(missing), "gone"), "log the key")
    wait_for(lambda: logged(caplog, repr(other), "is no oid"), "log the other key")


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


def test_uninstall_removes_the_marker_in_a_process_without_the_backend(db, monkeypatch):
    import Zope2

    # An instance with the backend wrote the marker, and Loupe staged a
    # key.
    with db.transaction() as conn:
        queue = zoe.kv.Namespace(conn, "durable", reindex.NAMESPACE)
        queue.set(reindex.MARKER, b'{"sites":["/site"]}')
    (first,) = stage(db, "site/doc-1")
    # This process has no backend, and saw the open of no database through
    # it: the database of Zope is its root database.
    monkeypatch.setattr(reindex, "_root", {})
    monkeypatch.setattr(Zope2, "DB", db, raising=False)
    assert not reindex.installed()
    reindex.uninstall()
    assert marker(db) is None
    assert not reindex.installed()
    assert drains() == []
    # The keys that wait stay, and nothing reindexes them.
    assert queued(db) == {first}
    assert CALLS == []
    # A call with no marker in the store writes nothing.
    last = db.storage.lastTransaction()
    reindex.uninstall()
    assert db.storage.lastTransaction() == last


def test_the_key_of_an_object_that_left_its_catalog_path_goes_with_a_log_line(
    db, caplog
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    # The catalog holds `doc-3` at its old path in `folder`. The traversal
    # of that path finds `doc-3` by acquisition from the site.
    with db.transaction() as conn:
        site = conn.root()["Application"]["site"]
        site._setObject("folder", Folder("folder"), set_owner=False)
        site.portal_catalog.uids["uid-3"] = "/site/folder/doc-3"
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    (moved,) = stage(db, "site/doc-3")
    wait_for(lambda: not queued(db), "empty the queue")
    # The drain gives the object no entry at its new path.
    assert CALLS == []
    wait_for(
        lambda: logged(caplog, oid_repr(moved), "not at its path in the catalog"),
        "log the key",
    )


def test_a_key_whose_reindex_fails_waits_and_lets_the_other_keys_pass(
    db, caplog, monkeypatch
):
    caplog.set_level(logging.INFO, logger="zoe.plone.reindex")
    # A pass takes two keys, and the first two keys always fail.
    monkeypatch.setattr(reindex, "BATCH", 2)
    FAILING.update({"doc-1", "doc-2"})
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    first, second, third = stage(db, "site/doc-1", "site/doc-2", "site/doc-3")
    assert first < second < third
    # The keys that fail wait, so a later pass takes the third key.
    wait_for(lambda: CALLS == [("/site/doc-3", ("Title", "UID"))], "pass them")
    wait_for(
        lambda: logged(caplog, oid_repr(first), "failed 3 times"),
        "try the first key three times",
    )
    assert queued(db) == {first, second}
    # The log gives the traceback of the first failure, then the count.
    records = [r for r in caplog.records if oid_repr(first) in r.getMessage()]
    assert len([r for r in records if r.exc_info]) == 1, records
    # The pause grows: a pass every 0.05 s does not try the key each time.
    before = ATTEMPTS["doc-1"]
    time.sleep(1.0)
    assert ATTEMPTS["doc-1"] - before <= 6
    # The reindex works again: the keys go after their pause.
    FAILING.clear()
    wait_for(lambda: not queued(db), "empty the queue")
    assert sorted(CALLS)[:2] == [
        ("/site/doc-1", ("Title", "UID")),
        ("/site/doc-2", ("Title", "UID")),
    ]


@pytest.fixture
def two(tmp_path):
    """A root database `main` with the Zope application, the site and its
    catalog, and a database `other` of its group that holds the content
    `doc-1` of the site. Each store has KV namespaces."""
    databases = {}
    main = ZODB.DB(
        zoe.Storage(str(tmp_path / "main")), databases=databases, database_name="main"
    )
    other = ZODB.DB(
        zoe.Storage(str(tmp_path / "other")),
        databases=databases,
        database_name="other",
    )
    with main.transaction() as conn:
        app = Application()
        conn.root()["Application"] = app
        app._setObject("site", Site("site"), set_owner=False)
        site = app["site"]
        site._setObject("portal_catalog", Catalog("portal_catalog"), set_owner=False)
        doc = Content("doc-1", "uid-1")
        conn.get_connection("other").add(doc)
        site._setObject("doc-1", doc, set_owner=False)
        site.portal_catalog.uids["uid-1"] = "/site/doc-1"
    yield main, other
    reindex.uninstall()
    main.close()
    other.close()


def test_an_edit_during_the_reindex_keeps_its_key_in_another_database(two):
    main, other = two
    start(main)
    wait_for(lambda: marker(other) is not None, "write the marker of `other`")
    assert json.loads(marker(other)) == {"sites": ["/site"]}
    # The drain enters the reindex of the first edit, and waits there.
    entered, release = threading.Event(), threading.Event()
    GATES["doc-1"] = (entered, release)
    (oid,) = stage(main, "site/doc-1", store="other", title="first")
    assert entered.wait(WAIT)
    # A second edit commits during the reindex, and stages the same key.
    stage(main, "site/doc-1", store="other", title="second")
    release.set()
    # The commit of the first reindex fails: the object changed after the
    # drain read it. The key stays, and a later pass reindexes the second
    # edit.
    wait_for(lambda: TITLES[-1:] == ["second"], "reindex the second edit")
    wait_for(lambda: not queued(other), "empty the queue")
    assert TITLES == ["first", "second"]
    assert oid not in queued(other)


def test_the_key_of_an_object_of_a_new_site_is_reindexed(db, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    assert json.loads(marker(db)) == {"sites": ["/site"]}
    # A site comes after the search of the drain, with a content object.
    with db.transaction() as conn:
        app = conn.root()["Application"]
        app._setObject("other", Site("other"), set_owner=False)
        other = app["other"]
        other._setObject("portal_catalog", Catalog("portal_catalog"), set_owner=False)
        other._setObject("doc-9", Content("doc-9", "uid-9"), set_owner=False)
        other.portal_catalog.uids["uid-9"] = "/other/doc-9"
    (new,) = stage(db, "other/doc-9")
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == [("/other/doc-9", ("Title", "UID"))]
    assert not logged(caplog, oid_repr(new)), caplog.records
    # The next pass writes the new site in the marker.
    wait_for(
        lambda: json.loads(marker(db)) == {"sites": ["/other", "/site"]},
        "write the new site in the marker",
    )


def test_a_pass_with_many_keys_outside_the_sites_searches_the_sites_once(
    db, caplog, monkeypatch
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    searches = []
    search = reindex._sites

    def counted(app):
        searches.append(time.monotonic())
        return search(app)

    monkeypatch.setattr(reindex, "_sites", counted)
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    assert len(searches) == 1
    # Three objects with no site, in one commit, so in one pass.
    staged = stage(db, "loose", "site", "site/portal_catalog")
    wait_for(lambda: not queued(db), "empty the queue")
    for oid in staged:
        wait_for(
            lambda oid=oid: logged(caplog, oid_repr(oid), "no content of a site"),
            "log the key",
        )
    assert CALLS == []
    # The pass searched the sites once more, and the sites did not change.
    assert len(searches) == 2
    time.sleep(0.3)
    assert len(searches) == 2


@pytest.fixture
def lost(db, monkeypatch):
    """The oids whose records do not load, which a test changes. The site
    has the folder `folder`, which keeps its items in a tree, with the
    content `doc-4`."""
    with db.transaction() as conn:
        site = conn.root()["Application"]["site"]
        site._setObject("folder", TreeFolder("folder"), set_owner=False)
        site["folder"]._tree["doc-4"] = Content("doc-4", "uid-4")
        site.portal_catalog.uids["uid-4"] = "/site/folder/doc-4"
    lost = set()
    load = Connection.setstate

    def setstate(self, obj):
        if obj._p_oid in lost:
            raise POSKeyError(obj._p_oid)
        load(self, obj)

    monkeypatch.setattr(Connection, "setstate", setstate)
    return lost


def lose(db, lost, name):
    """Make the record of the folder, or of its tree, not load."""
    with db.transaction() as conn:
        folder = conn.root()["Application"]["site"]["folder"]
        lost.add((folder if name == "folder" else folder._tree)._p_oid)
    db.cacheMinimize()


@pytest.mark.parametrize("name", ["tree", "folder"])
def test_a_container_that_does_not_load_keeps_the_key(db, lost, caplog, name):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    (oid,) = stage(db, "site/folder/doc-4")
    lose(db, lost, name)
    start(db)
    wait_for(lambda: logged(caplog, oid_repr(oid)), "log the key")
    record = next(r for r in caplog.records if oid_repr(oid) in r.getMessage())
    assert "its key stays" in record.getMessage()
    assert isinstance(record.exc_info[1], POSKeyError)
    wait_for(lambda: logged(caplog, oid_repr(oid), "failed 2 times"), "try again")
    assert queued(db) == {oid}
    assert CALLS == []
    # The store is repaired: a later pass reindexes the object.
    lost.clear()
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == [("/site/folder/doc-4", ("Title", "UID"))]


def test_the_key_of_an_object_that_its_container_does_not_hold_goes(db, lost, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    (oid,) = stage(db, "site/folder/doc-4")
    with db.transaction() as conn:
        del conn.root()["Application"]["site"]["folder"]._tree["doc-4"]
    start(db)
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == []
    wait_for(
        lambda: logged(caplog, oid_repr(oid), "no content of a site"), "log the key"
    )


def test_an_object_that_left_a_container_that_does_not_load_is_moved(db, lost, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    # The traversal of the old path finds `doc-3` by acquisition.
    with db.transaction() as conn:
        site = conn.root()["Application"]["site"]
        site.portal_catalog.uids["uid-3"] = "/site/folder/doc-3"
    (oid,) = stage(db, "site/doc-3")
    lose(db, lost, "tree")
    start(db)
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == []
    wait_for(
        lambda: logged(caplog, oid_repr(oid), "not at its path in the catalog"),
        "log the key",
    )


INNER = "/area/folder/inner"


@pytest.fixture
def inner(db, lost):
    """The site `inner` in the folder `folder`, which keeps its items in a
    tree, of the folder `area` at the top of the Zope root. Its catalog has
    a registration key, and the site holds the content `doc-9`. Return the
    oids of `doc-9`, of the two folders, of the tree and of the catalog."""
    path = f"{INNER}/doc-9"
    with db.transaction() as conn:
        app = conn.root()["Application"]
        app._setObject("area", Folder("area"), set_owner=False)
        app["area"]._setObject("folder", TreeFolder("folder"), set_owner=False)
        folder = app["area"]["folder"]
        folder._tree["inner"] = Site("inner")
        site = folder["inner"]
        site._setObject("portal_catalog", Catalog("portal_catalog"), set_owner=False)
        site._setObject("doc-9", Content("doc-9", "uid-9"), set_owner=False)
        site.portal_catalog.uids["uid-9"] = path
        catalog = ZCatalogCatalog()
        catalog.uids[path] = 1
        catalog.paths[1] = path
        conn.add(catalog)
        site.portal_catalog._catalog = catalog
        conn.add(aq_base(site["doc-9"]))
        conn.add(aq_base(app["area"]))
        conn.add(aq_base(folder))
        conn.add(folder._tree)
        zoe.kv.Namespace(conn, "durable", mirror.NAMESPACE).set(catalog._p_oid, b"")
        return {
            "doc-9": site["doc-9"]._p_oid,
            "area": app["area"]._p_oid,
            "folder": folder._p_oid,
            "tree": folder._tree._p_oid,
            "catalog": catalog._p_oid,
        }


@pytest.mark.parametrize("name", ["tree", "folder", "area"])
def test_a_site_in_a_folder_that_does_not_load_keeps_its_keys(
    db, lost, inner, caplog, name
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    oid = inner["doc-9"]
    stage(db, "site/doc-1", oids=[oid])
    lost.add(inner[name])
    db.cacheMinimize()
    start(db)
    wait_for(lambda: logged(caplog, oid_repr(oid), "failed 2 times"), "try again")
    record = next(r for r in caplog.records if oid_repr(oid) in r.getMessage())
    assert "its key stays" in record.getMessage()
    assert isinstance(record.exc_info[1].__cause__, POSKeyError)
    # The drain reindexed the object of the other site meanwhile.
    assert queued(db) == {oid}
    assert CALLS == [("/site/doc-1", ("Title", "UID"))]
    # The store is repaired: a later pass reindexes the object.
    lost.clear()
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS[1:] == [(f"{INNER}/doc-9", ("Title", "UID"))]


@pytest.mark.parametrize("name", ["tree", "catalog"])
def test_the_marker_keeps_the_path_of_a_site_that_does_not_load(
    db, lost, inner, caplog, monkeypatch, name
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    start(db)
    wait_for(lambda: marker(db) is not None, "write the marker")
    assert json.loads(marker(db)) == {"sites": [INNER, "/site"]}
    # The drain closes its connection, and opens none until a key waits.
    wait_for(
        lambda: not any(info["opened"] for info in db.connectionDebugInfo()),
        "close its connection",
    )
    lost.add(inner[name])
    db.cacheMinimize()
    # Each pass searches the sites and writes the marker.
    monkeypatch.setattr(reindex, "SITES_EVERY", 0.0)
    oid = inner["doc-9"]
    stage(db, oids=[oid])
    wait_for(lambda: logged(caplog, oid_repr(oid), "failed 2 times"), "try again")
    assert queued(db) == {oid}
    assert json.loads(marker(db)) == {"sites": [INNER, "/site"]}
    lost.clear()
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == [(f"{INNER}/doc-9", ("Title", "UID"))]


def test_a_new_drain_keeps_the_path_of_the_marker(db, lost, inner, caplog):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    # Another process wrote the marker.
    value = json.dumps({"sites": [INNER, "/site"]}).encode()
    with db.transaction() as conn:
        queue = zoe.kv.Namespace(conn, "durable", reindex.NAMESPACE)
        queue.set(reindex.MARKER, value)
    oid = inner["doc-9"]
    stage(db, oids=[oid])
    lost.add(inner["tree"])
    db.cacheMinimize()
    start(db)
    wait_for(lambda: logged(caplog, oid_repr(oid), "failed 2 times"), "try again")
    assert json.loads(marker(db)) == {"sites": [INNER, "/site"]}


def test_the_key_of_an_object_in_no_site_goes_with_registered_catalogs(
    db, inner, caplog
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    # The key of a catalog that a pack removed.
    with db.transaction() as conn:
        keys = zoe.kv.Namespace(conn, "durable", mirror.NAMESPACE)
        keys.set(db.storage.new_oid(), b"")
    (loose,) = stage(db, "loose")
    start(db)
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS == []
    wait_for(
        lambda: logged(caplog, oid_repr(loose), "no content of a site"), "log the key"
    )


ERRORS = [POSKeyError, StorageSystemError]


@pytest.fixture
def damaged(monkeypatch):
    """The errors of the records that do not load, by the name of the
    database and the oid, which a test changes."""
    damaged = {}
    load = Connection.setstate

    def setstate(self, obj):
        error = damaged.get((self.db().database_name, obj._p_oid))
        if error is not None:
            raise error(obj._p_oid)
        load(self, obj)

    monkeypatch.setattr(Connection, "setstate", setstate)
    return damaged


@pytest.fixture
def mounted(tmp_path, monkeypatch):
    """A root database `main` with the site `/site`, and a database `other`
    with the folder of the mount point `/mnt`, which holds the site
    `/mnt/inner`. Each site holds a content object. No catalog has a
    registration key."""
    main = ZODB.DB(zoe.Storage(str(tmp_path / "main")), database_name="main")
    other = ZODB.DB(
        zoe.Storage(str(tmp_path / "other")),
        databases=main.databases,
        database_name="other",
    )
    with main.transaction() as conn:
        app = conn.root()["Application"] = Application()
        below = conn.get_connection("other").root()["Application"] = Application()
        below._setObject("mnt", Folder("mnt"), set_owner=False)
        for folder, path, name in (
            (app, "/site", "doc-1"),
            (below["mnt"], "/mnt/inner", "doc-2"),
        ):
            id = path.rsplit("/", 1)[1]
            folder._setObject(id, Site(id), set_owner=False)
            site = folder[id]
            tool = Catalog("portal_catalog")
            site._setObject("portal_catalog", tool, set_owner=False)
            site._setObject(name, Content(name, f"uid-{name}"), set_owner=False)
            site.portal_catalog.uids[f"uid-{name}"] = f"{path}/{name}"
    with main.transaction() as conn:
        app = conn.root()["Application"]
        app._setObject("mnt", Folder("mnt"), set_owner=False)
        app._setOb("mnt", MountPoint("/mnt"))
    monkeypatch.setattr(indexing, "_mount_paths", lambda: [("/mnt", "other")])
    yield main, other
    reindex.uninstall()
    main.close()
    other.close()


@pytest.mark.parametrize("error", ERRORS)
@pytest.mark.parametrize("name", ["folder", "application"])
def test_a_mount_point_that_does_not_load_keeps_the_keys_below_it(
    mounted, damaged, caplog, monkeypatch, name, error
):
    """The record of the mounted folder does not load, or the mount point
    gives itself in the place of the folder."""
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    main, other = mounted
    start(main)
    wait_for(lambda: marker(other) is not None, "write the marker of `other`")
    paths = {"sites": ["/mnt/inner", "/site"]}
    assert json.loads(marker(main)) == json.loads(marker(other)) == paths
    # The drain closes its connection, and opens none until a key waits.
    wait_for(
        lambda: not any(info["opened"] for info in main.connectionDebugInfo()),
        "close its connection",
    )
    with main.transaction() as conn:
        below = conn.get_connection("other").root()["Application"]
        oid = below["mnt"]["inner"]["doc-2"]._p_oid
        lost = (below["mnt"] if name == "folder" else below)._p_oid
    damaged["other", lost] = error
    for db in mounted:
        db.cacheMinimize()
    # Each pass searches the sites and writes the marker.
    monkeypatch.setattr(reindex, "SITES_EVERY", 0.0)
    stage(main, oids=[oid], store="other")
    stage(main, "site/doc-1")
    wait_for(lambda: logged(caplog, oid_repr(oid), "failed 2 times"), "try again")
    wait_for(lambda: not queued(main), "empty the queue of `main`")
    assert CALLS == [("/site/doc-1", ("Title", "UID"))]
    assert queued(other) == {oid}
    assert json.loads(marker(main)) == json.loads(marker(other)) == paths
    # The store is repaired: a later pass reindexes the object.
    damaged.clear()
    wait_for(lambda: not queued(other), "empty the queue of `other`")
    assert CALLS[1:] == [("/mnt/inner/doc-2", ("Title", "UID"))]


@pytest.mark.parametrize("error", ERRORS)
def test_an_error_in_the_catalog_of_a_site_fails_no_key_of_another(
    db, damaged, caplog, error
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    # The drain asks this site first.
    with db.transaction() as conn:
        app = conn.root()["Application"]
        app._setObject("first", Site("first"), set_owner=False)
        site = app["first"]
        site._setObject("portal_catalog", Catalog("portal_catalog"), set_owner=False)
        site._setObject("doc-9", Content("doc-9", "uid-9"), set_owner=False)
        site.portal_catalog.uids["uid-9"] = "/first/doc-9"
    (first, _second) = stage(db, "first/doc-9", "site/doc-1")
    with db.transaction() as conn:
        lost = conn.root()["Application"]["first"].portal_catalog.uids._p_oid
    damaged[db.database_name, lost] = error
    db.cacheMinimize()
    start(db)
    wait_for(lambda: logged(caplog, oid_repr(first), "failed 2 times"), "try again")
    assert queued(db) == {first}
    assert CALLS == [("/site/doc-1", ("Title", "UID"))]
    failures = [r for r in caplog.records if r.exc_info]
    assert [type(r.exc_info[1]) for r in failures] == [error]
    # The store is repaired: a later pass reindexes the object.
    damaged.clear()
    wait_for(lambda: not queued(db), "empty the queue")
    assert CALLS[1:] == [("/first/doc-9", ("Title", "UID"))]


@pytest.mark.parametrize("error", ERRORS)
def test_the_key_of_an_object_without_a_uid_goes_while_a_site_does_not_load(
    db, inner, damaged, caplog, error
):
    caplog.set_level(logging.WARNING, logger="zoe.plone.reindex")
    kept = inner["doc-9"]
    (tool,) = stage(db, "site/portal_catalog", oids=[kept])
    damaged[db.database_name, inner["tree"]] = error
    db.cacheMinimize()
    start(db)
    wait_for(lambda: logged(caplog, oid_repr(kept), "failed 2 times"), "try again")
    assert queued(db) == {kept}
    assert logged(caplog, oid_repr(tool), "no content of a site")
