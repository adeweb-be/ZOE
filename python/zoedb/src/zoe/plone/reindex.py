"""The backend `reindex` of `zoe.plone`: the reindex queue of the writes of
Loupe ("Application invariants", guard 3).

Loupe writes records and no catalog. While a store holds the marker of the
queue, each commit of the editor of Loupe also stages one key in the
durable namespace `zoe.plone.reindex` (`NAMESPACE`) of the store for each
object that it writes, in the transaction of the edit, so the key commits
or aborts with the edit. The key is the 8 bytes of the oid, and the value
the time of the commit. When the edit changes the local roles or a
permission of the object, the commit also stages the security key of the
object: the 8 bytes of the oid, then `s` (`SECURITY`). The marker is the
key `marker` (`MARKER`) of the namespace: a JSON object, `{"sites":
[...]}`, with the path of each site of the process.

When a database opens with the backend installed, each process starts one
thread, `zoe.plone.reindex`: the drain. It takes each database of the root
database whose storage has KV namespaces and takes writes. Every
`SITES_EVERY` seconds, and at its start, it finds the sites and writes the
marker of each store whose marker does not hold them. When the object of a
key is in no site that it knows, it finds the sites again at once, at most
once a pass, and tries the key again. While an error of the store can hide
a site from that search, the drain does not decide that an object is in no
site, and the marker keeps the paths that it held.

Every `POLL` seconds, the drain reads at most `BATCH` keys of each queue.
It opens a connection only when a key waits. For each key, in a
transaction of its own on the thread, it loads the object by its oid. It
finds the site whose catalog holds the UID of the object at the physical
path of the object. It marks the object read-current and joins its
connection to the transaction, so a later edit of the object fails the
commit with a conflict and its key stays, also when the transaction writes
nothing in the database of the object. With
`ZOE_PLONE_REINDEX_EVENT=1` (`EVENT`), it sends `ObjectModifiedEvent` for
the object: its subscribers run as for a save, and in Plone,
`reindexOnModify` of plone.dexterity reindexes every index and sets the
modification date. A retry after a conflict sends the event again. Then
it calls `reindexObject` with every index of the catalog, so it does not
set the modification date itself, deletes the key and commits. For a
security key, it calls `reindexObjectSecurity` in the place of
`reindexObject`, and sends no event: the catalog then gets the rights of
the object and of the objects below it. The two keys of an object are two
transactions.

A key whose object is gone, is not at its path in the catalog, or is no
content of a site, goes with a WARNING event. So does the key of an object
without a UID: no catalog can hold it. An error of the store on the way to
the object or to a site, or in the catalog of a site, does not tell that an
object is in no site. When no other site holds the object, it is a failure.
A failure leaves its key: the drain skips the key for a pause that doubles
at each failure, up to `KEY_BACKOFF` seconds, so the keys after it do not
wait. It logs the traceback of the first failure, then the count. Two
instances that take one key reindex the object twice at worst. The drain
never runs in the transaction of a request.

`install()` registers the subscriber of the open of a database and starts
the drain of the database that opened before; `reindex.zcml` and
`ZOE_PLONE_BACKENDS=reindex` call it when the ZCML loads. `uninstall()`
stops the drain of this process and removes the marker from the stores of
the root database, also in a process without the backend, so Loupe stages
no more keys.

The module imports no Plone. It finds a site as a local site of
zope.component with a `portal_catalog` of its own, at the top of the Zope
root, at or just below each mount point, and at the place that a
registration key of the backend `catalog` gives.
"""

import atexit
import contextlib
import json
import logging
import os
import threading
import time

import transaction
from transaction.interfaces import TransientError
from ZODB.POSException import POSKeyError, StorageError
from ZODB.utils import oid_repr

import zoe.kv
from zoe.plone._bases import open_connection, open_storage
from zoe.plone._sites import candidates, catalog_of, load_state, through_mount

__all__ = [
    "MARKER",
    "NAMESPACE",
    "install",
    "installed",
    "uninstall",
]

logger = logging.getLogger("zoe.plone.reindex")

#: The durable namespace of the queue.
NAMESPACE = "zoe.plone.reindex"
#: The key of the marker of the queue. It is not 8 bytes long, so it is
#: never the key of an object.
MARKER = b"marker"
# The end of a security key, after the 8 bytes of the oid.
SECURITY = b"s"
# The names of the two reindexes in the log, by `_split`.
_KINDS = {False: "reindex", True: "security reindex"}
# The variable of the setting of the event: `1` sends `ObjectModifiedEvent`
# before each reindex, `0` or nothing sends none.
EVENT = "ZOE_PLONE_REINDEX_EVENT"
# The time between two passes of the drain, in seconds.
POLL = 2.0
# The time between two searches of the sites, in seconds.
SITES_EVERY = 60.0
# The most keys of a queue in a pass.
BATCH = 1000
# The longest wait of a pass for the commit of its keys, in seconds.
VIEW_WAIT = 10.0
# The longest pause after a pass that failed, in seconds.
BACKOFF = 30.0
# The longest pause before the next try of a key whose reindex failed, in
# seconds.
KEY_BACKOFF = 300.0
# The longest wait for the end of the drain, in seconds.
STOP_WAIT = 10.0
# The note and the user of the transactions of the drain.
NOTE = "zoe.plone: reindex queue"
USER = "System Processes"
# The attribute of the UID of a content object, as plone.uuid names it.
UID_ATTRIBUTE = "_plone.uuid"

_install_lock = threading.Lock()
# The registry and the setting of the event, while the backend is
# installed.
_installed = {}
# The root database of the process, from `IDatabaseOpenedWithRoot`.
_root = {}
# The drain of this process.
_drains = {}


def installed():
    """Tell if the backend is installed."""
    return bool(_installed)


def _event_setting():
    """Return the setting of the event from `EVENT`."""
    value = os.environ.get(EVENT, "").strip()
    if value not in ("", "0", "1"):
        raise ValueError(
            f"{EVENT}={value!r}: use 1 to send ObjectModifiedEvent before each"
            " reindex, or 0 to send none"
        )
    return value == "1"


def _handlers():
    """Return the handlers of the backend, as pairs `(handler, required)`
    for the global registry."""
    from zope.processlifetime import IDatabaseOpenedWithRoot

    return [(database_opened, (IDatabaseOpenedWithRoot,))]


def database_opened(event):
    """Start the drain of the root database of the event, when the backend
    is installed. Zope opens each database of a mount point before this
    event."""
    _root["db"] = event.database
    if _installed:
        _start(event.database)


def _start(root):
    with _install_lock:
        if not _installed:
            return
        old = _drains.get("drain")
        if old is not None and old.is_alive() and old.root is root:
            return
        drain = _drains["drain"] = _Drain(root, _installed["event"])
    if old is not None:
        old.stop()
    drain.start()


def _root_database():
    """Return the open root database of the process: the database of the
    last `IDatabaseOpenedWithRoot`, else the database of Zope. Return None
    without one."""
    root = _root.get("db")
    if root is None:
        try:
            import Zope2
        except ImportError:
            return None
        root = getattr(Zope2, "DB", None)
    return None if open_storage(root) is None else root


def _stores(root):
    """Return the open databases of the root database `root` whose storage
    has KV namespaces and takes writes."""
    out = []
    for db in list(root.databases.values()):
        storage = open_storage(db)
        if storage is None or storage.isReadOnly():
            continue
        if zoe.kv._has_namespaces(storage):
            out.append(db)
    return out


class _Sites(dict):
    """The sites that a search found, by their paths. The dict `unreached`
    holds the errors of the store that can hide another site."""

    def __init__(self):
        super().__init__()
        self.unreached = {}


def _sites(app):
    """Return the sites of the Zope root `app` that `zoe.plone._sites`
    finds, by their paths: each local site with a `portal_catalog` of its
    own."""
    from Acquisition import aq_base
    from zope.component.interfaces import ISite

    sites = _Sites()
    for obj in candidates(app, unreached=sites.unreached):
        base = aq_base(obj)
        if not ISite.providedBy(base) or getattr(base, "portal_catalog", None) is None:
            continue
        sites.setdefault("/".join(obj.getPhysicalPath()), obj)
    return sites


def _sites_at(app, paths, unreached):
    """Return the sites at the paths `paths` of the Zope root `app`, by
    their paths. A path without a site gives none. Neither does a path
    where the site or its catalog does not load: its error goes to the dict
    `unreached`."""
    from Acquisition import aq_base

    from zoe.plone.indexing import _held_object

    sites = {}
    for path in paths:
        try:
            site = _held_object(app, path)
            load_state(aq_base(site))
            # The catalog can be in a database of its own.
            tool = getattr(aq_base(site), "portal_catalog", None)
            if through_mount(tool) is None:
                continue
            catalog = catalog_of(site)
            if catalog is not None:
                catalog._p_activate()
        except TransientError:
            raise
        except (POSKeyError, StorageError) as error:
            unreached[path] = error.with_traceback(None)
            continue
        sites[path] = site
    return sites


def _marker(paths):
    """Return the value of the marker for the site paths `paths`."""
    return json.dumps({"sites": paths}, separators=(",", ":")).encode()


def _marked(stores):
    """Return the site paths of the markers of `stores`. A marker with
    another form gives none."""
    paths = set()
    for db in stores:
        value = db.storage.kv_get("durable", NAMESPACE, MARKER)
        if value is not None:
            with contextlib.suppress(ValueError, LookupError, TypeError):
                paths.update(json.loads(bytes(value))["sites"])
    return paths


@contextlib.contextmanager
def _connection(db):
    """Open a connection of `db` with the transaction manager of the thread.
    The drain runs on a thread of its own, so the transactions are its
    own, and the machinery of Plone that reads `transaction.get()`, such as
    the indexing queue of CMFCore, joins them. At the end, abort the
    transaction and close the connection."""
    connection = open_connection(db)
    try:
        yield connection
    finally:
        transaction.abort()
        connection.close()


def _begin():
    """Begin a transaction of the drain, with its note and its user."""
    txn = transaction.begin()
    txn.note(NOTE)
    txn.setUser(USER, "")


def _wait_for(storage, generation):
    """Wait until `storage` saw the commit `generation`, so the next
    transaction sees the objects of the keys that the pass read."""
    deadline = time.monotonic() + VIEW_WAIT
    while storage.lastTransaction() < generation:
        if time.monotonic() > deadline:
            raise TimeoutError("the storage did not see the commit of the keys")
        time.sleep(0.01)


class _Skip(Exception):
    """The object of a key cannot be reindexed: the key goes."""


class _NoSite(_Skip):
    """The object of a key is in no site that the drain knows."""


class _Unreached(Exception):
    """The object of a key can be in a site that does not load: the key
    stays."""


def _split(key):
    """Return the oid of `key`, and tell if `key` is a security key. A key
    of another form gives the key itself, which is no oid."""
    if len(key) == 9 and key.endswith(SECURITY):
        return key[:8], True
    return key, False


def _content(app, sites, jar, key):
    """Return the object of `key` in the connection `jar`, wrapped from
    `app`, and its site. Raise `_Skip` when the object is gone, is not at
    its path in the catalog, or is no content of a site. An error of the
    store in the catalog of a site or on the path goes to the caller when no
    other site holds the object."""
    from Acquisition import aq_base
    from zExceptions import NotFound

    from zoe.plone.indexing import _held_object

    oid, security = _split(key)
    if len(oid) != 8:
        raise _Skip("is no oid")
    try:
        obj = jar.get(oid)
        obj._p_activate()
    except POSKeyError:
        raise _Skip("is gone") from None
    uid = getattr(obj, UID_ATTRIBUTE, None)
    method = "reindexObjectSecurity" if security else "reindexObject"
    if not isinstance(uid, str) or getattr(obj, method, None) is None:
        # No catalog holds it, or nothing can reindex it.
        raise _Skip("is no content of a site")

    def held_by(site):
        """Yield the object at each of its paths in the catalog of `site`."""
        for brain in site.portal_catalog.unrestrictedSearchResults(UID=uid):
            path = brain.getPath()
            try:
                found = app.unrestrictedTraverse(path)
            except (TransientError, POSKeyError):
                raise
            except (KeyError, AttributeError, NotFound):
                found = None
            if found is None or aq_base(found) is not obj:
                # The containers tell if the object is not there.
                found = _held_object(app, path)
            if found is not None and aq_base(found) is obj:
                yield found, path

    moved = False
    failed = None
    for site in sites.values():
        try:
            for found, path in held_by(site):
                # Traversal finds an object by acquisition at a path that it
                # left. The physical path tells.
                if "/".join(found.getPhysicalPath()) == path:
                    return found, site
                moved = True
        except TransientError:
            raise
        except (POSKeyError, StorageError) as error:
            # Another site can hold the object.
            failed = error
    if failed is not None:
        raise failed
    if moved:
        raise _Skip("is not at its path in the catalog")
    raise _NoSite("is no content of a site")


class _Drain(threading.Thread):
    """The drain of the queue of the stores of the root database `root`."""

    def __init__(self, root, event):
        super().__init__(name="zoe.plone.reindex", daemon=True)
        self.root = root
        self._event = event
        self._stopping = threading.Event()
        # The paths of the sites, and the time of their search from
        # `time.monotonic()`, or None before the first search.
        self._paths = []
        self._found = None
        # Tell if the pass searched the sites for a key.
        self._searched = False
        # The errors of the store that hide a site from the last search.
        self._unreached = {}
        # The failures of the keys, by the name of the database and the key:
        # the count and the time of the next try from `time.monotonic()`.
        self._failures = {}
        atexit.register(self.stop)

    def stop(self):
        """Stop the thread, and wait for its end."""
        self._stopping.set()
        atexit.unregister(self.stop)
        if self.is_alive() and threading.current_thread() is not self:
            self.join(STOP_WAIT)

    def run(self):
        failures = 0
        while not self._stopping.is_set() and open_storage(self.root) is not None:
            try:
                self._pass()
            except Exception:
                failures += 1
                pause = min(POLL * 2 ** min(failures, 16), BACKOFF)
                logger.exception(
                    "reindex: the drain failed %d times; the next try is in %.1f s",
                    failures,
                    pause,
                )
                self._stopping.wait(pause)
                continue
            failures = 0
            self._stopping.wait(POLL)

    def _pass(self):
        """Find the sites and write the markers when their time came, then
        reindex the objects of at most `BATCH` keys of each queue."""
        stores = _stores(self.root)
        if not stores:
            return
        self._searched = False
        if self._found is None or time.monotonic() - self._found > SITES_EVERY:
            self._paths = self._mark(stores)
            self._found = time.monotonic()
        work = [(db, keys) for db in stores if (keys := self._scan(db))]
        if not work:
            return
        from zoe.plone.indexing import _Context

        with _connection(self.root) as connection:
            context = _Context()
            app = context.enter(connection)
            try:
                # A key in none of these sites starts a new search, which
                # tells the errors.
                sites = _sites_at(app, self._paths, {})
                for db, keys in work:
                    _wait_for(db.storage, db.storage.kv_generation(NAMESPACE))
                    jar = connection.get_connection(db.database_name)
                    for key in keys:
                        if self._stopping.is_set():
                            return
                        context.renew(connection)
                        self._one(app, context, sites, db.database_name, jar, key)
            finally:
                context.exit()

    def _mark(self, stores):
        """Find the sites, and write their paths in the marker of each store
        of `stores` whose marker does not hold them. A store gets no marker
        when there is no path. Return the paths."""
        from zoe.plone.indexing import _Context

        with _connection(self.root) as connection:
            context = _Context()
            try:
                known = _marked(stores).union(self._paths)
                paths = self._search(context.enter(connection), known)[1]
            finally:
                context.exit()
            value = _marker(paths) if paths else None
            for db in stores:
                current = db.storage.kv_get("durable", NAMESPACE, MARKER)
                if (None if current is None else bytes(current)) == value:
                    continue
                _begin()
                jar = connection.get_connection(db.database_name)
                queue = zoe.kv.Namespace(jar, "durable", NAMESPACE)
                if value is None:
                    queue.delete(MARKER)
                else:
                    queue.set(MARKER, value)
                transaction.commit()
        return paths

    def _search(self, app, known):
        """Search the sites of the Zope root `app`. Return those that load,
        by their paths, and the paths for the marker, sorted: the path of
        each site, and also the paths `known` while an error of the store
        can hide a site."""
        found = _sites(app)
        self._unreached = found.unreached
        paths = known.union(found)
        # The search does not tell that the catalog of a site has no record.
        loaded = _sites_at(app, paths, self._unreached)
        if not self._unreached:
            paths = found
        sites = {path: loaded[path] for path in found if path in loaded}
        return sites, sorted(paths)

    def _scan(self, db):
        """Return at most `BATCH` keys of the queue of `db`, without the
        marker and without the keys that wait after a failure."""
        storage = db.storage
        name = db.database_name

        def scan(start, stop, limit):
            return storage.kv_scan("durable", NAMESPACE, start, stop, limit)

        now = time.monotonic()
        keys = []
        failing = set()
        whole = True
        for key, _value in zoe.kv.scan_all(scan):
            key = bytes(key)
            if key == MARKER:
                continue
            failed = self._failures.get((name, key))
            if failed is not None:
                failing.add(key)
                if now < failed[1]:
                    continue
            keys.append(key)
            if len(keys) >= BATCH:
                whole = False
                break
        if whole:
            # Forget the failures of the keys that left the queue.
            for each in [k for k in self._failures if k[0] == name]:
                if each[1] not in failing:
                    del self._failures[each]
        return keys

    def _content(self, app, sites, jar, key):
        """Return the object of `key` and its site, as `_content` does.
        When the object is in no site of `sites`, search the sites again,
        once a pass, and try again: a site can be new since the last
        search. The search updates `sites`."""
        try:
            return _content(app, sites, jar, key)
        except _NoSite:
            if self._searched:
                raise
        self._searched = True
        found, paths = self._search(app, set(self._paths))
        sites.clear()
        sites.update(found)
        if paths == self._paths:
            self._found = time.monotonic()
        else:
            # The next pass writes the paths in the markers.
            self._paths = paths
            self._found = None
        return _content(app, sites, jar, key)

    def _one(self, app, context, sites, name, jar, key):
        """Reindex the object of `key` of the database `name`, or its
        security for a security key, and delete the key, in a transaction
        of its own."""
        from Acquisition import aq_base
        from zope.event import notify
        from zope.lifecycleevent import ObjectModifiedEvent

        oid, security = _split(key)
        _begin()
        queue = zoe.kv.Namespace(jar, "durable", NAMESPACE)
        try:
            try:
                obj, site = self._content(app, sites, jar, key)
            except _Skip as skip:
                if isinstance(skip, _NoSite) and self._unreached:
                    raise _Unreached(
                        "the object can be in a site that does not load"
                    ) from next(iter(self._unreached.values()))
                queue.delete(key)
                transaction.commit()
                logger.warning(
                    "reindex: the key %s goes: the object %s", oid_repr(oid), skip
                )
                self._failures.pop((name, key), None)
                return
            context.site(site)
            # The mark makes a later edit of the object fail the commit, so
            # the key of that edit stays. The connection checks its marks
            # only when it joins the transaction, so join it: the reindex
            # can write nothing in its database.
            jar.readCurrent(aq_base(obj))
            jar._register()
            if security:
                obj.reindexObjectSecurity()
            else:
                if self._event:
                    notify(ObjectModifiedEvent(obj))
                # A list of every index keeps the modification date.
                obj.reindexObject(idxs=list(site.portal_catalog.indexes()))
            queue.delete(key)
            transaction.commit()
        except TransientError:
            transaction.abort()
            logger.info(
                "reindex: the %s of %s meets a conflict; its key stays for the next"
                " pass",
                _KINDS[security],
                oid_repr(oid),
            )
            return
        except Exception:
            transaction.abort()
            self._failed(name, key)
            return
        self._failures.pop((name, key), None)

    def _failed(self, name, key):
        """Count a failure of the reindex of `key` of the database `name`,
        and give the key its pause. Call it in the handler of the error."""
        oid, security = _split(key)
        count = self._failures.get((name, key), (0, 0.0))[0] + 1
        pause = min(POLL * 2 ** min(count, 16), KEY_BACKOFF)
        self._failures[(name, key)] = (count, time.monotonic() + pause)
        if count == 1:
            logger.exception(
                "reindex: the %s of %s failed; its key stays, and the next try is"
                " in %.1f s",
                _KINDS[security],
                oid_repr(oid),
                pause,
            )
        else:
            logger.warning(
                "reindex: the %s of %s failed %d times; the next try is in %.1f s",
                _KINDS[security],
                oid_repr(oid),
                count,
                pause,
            )


def install():
    """Register the subscriber of the open of a database, and start the
    drain of the database that opened before. A second call does nothing.
    A value of `EVENT` other than `1`, `0` or nothing raises `ValueError`."""
    from zope.component import getGlobalSiteManager

    event = _event_setting()
    with _install_lock:
        if _installed:
            return
        registry = getGlobalSiteManager()
        for handler, required in _handlers():
            registry.registerHandler(handler, required)
        _installed.update(registry=registry, event=event)
        root = _root.get("db")
    if open_storage(root) is not None:
        _start(root)


def uninstall():
    """Remove the subscriber and stop the drain of this process, when the
    backend is installed. Then remove the marker from each store of the
    root database of the process, also when the backend is not installed in
    this process, so Loupe stages no more keys. The keys that wait stay.
    The root database is the one of the last `IDatabaseOpenedWithRoot`, else
    the database of Zope. An instance that runs the backend writes the
    marker again: take the backend out of every instance, restart them,
    then call this function once."""
    with _install_lock:
        if _installed:
            for handler, required in _handlers():
                _installed["registry"].unregisterHandler(handler, required)
            _installed.clear()
        drain = _drains.pop("drain", None)
    if drain is not None:
        drain.stop()
    root = _root_database()
    if root is None:
        return
    for db in _stores(root):
        if db.storage.kv_get("durable", NAMESPACE, MARKER) is None:
            continue
        try:
            manager = transaction.TransactionManager()
            connection = open_connection(db, manager)
            try:
                txn = manager.begin()
                txn.note(NOTE)
                txn.setUser(USER, "")
                zoe.kv.Namespace(connection, "durable", NAMESPACE).delete(MARKER)
                manager.commit()
            finally:
                manager.abort()
                connection.close()
        except Exception:
            logger.exception(
                "reindex: the marker of %s stays; remove it, or Loupe stages keys",
                db.database_name,
            )
