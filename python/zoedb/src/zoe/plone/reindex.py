"""The backend `reindex` of `zoe.plone`: the reindex queue of the writes of
Loupe ("Application invariants", guard 3).

Loupe writes records and no catalog. While a store holds the marker of the
queue, each commit of the editor of Loupe also stages one key in the
durable namespace `zoe.plone.reindex` (`NAMESPACE`) of the store for each
object that it writes, in the transaction of the edit, so the key commits
or aborts with the edit. The key is the 8 bytes of the oid, and the value
the time of the commit. The marker is the key `marker` (`MARKER`) of the
namespace: a JSON object, `{"sites": [...]}`, with the path of each site
of the process.

When a database opens with the backend installed, each process starts one
thread, `zoe.plone.reindex`: the drain. Every `POLL` seconds, for each
database of the root database whose storage has KV namespaces and takes
writes, the drain writes the marker when its sites changed, then reads at
most `BATCH` keys of the queue. For each key, in a transaction of its own
on the thread, it loads the object by its oid, finds the site whose catalog
holds the UID of the object at the path of the object, and calls
`reindexObject` with every index of that catalog, so the modification date
of the object does not change. With `ZOE_PLONE_REINDEX_EVENT=1` (`EVENT`),
it sends `ObjectModifiedEvent` for the object first. Then it deletes the
key and commits. The transaction marks the object read-current: when a
later edit changed it, the commit fails with a conflict, and the key stays
for the next pass.

A key whose object is gone, or is no content of a site, goes with a log
line. A reindex that fails leaves its key for the next pass. Two instances
that take one key reindex the object twice at worst. The drain never runs
in the transaction of a request.

`install()` registers the subscriber of the open of a database and starts
the drain of the database that opened before; `reindex.zcml` and
`ZOE_PLONE_BACKENDS=reindex` call it when the ZCML loads. `uninstall()`
stops the drain and removes the marker from the stores, so Loupe stages no
more keys.

The module imports no Plone. It finds a site as a local site of
zope.component with a `portal_catalog` of its own, at the top of the Zope
root, and at or just below each mount point.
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
from ZODB.POSException import POSKeyError
from ZODB.utils import oid_repr

import zoe.kv

__all__ = [
    "BATCH",
    "EVENT",
    "MARKER",
    "NAMESPACE",
    "POLL",
    "database_opened",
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
#: The variable of the setting of the event: `1` sends
#: `ObjectModifiedEvent` before each reindex, `0` or nothing sends none.
EVENT = "ZOE_PLONE_REINDEX_EVENT"
#: The time between two passes of the drain, in seconds.
POLL = 2.0
#: The most keys of a pass.
BATCH = 1000
#: The longest wait of a pass for the commit of its keys, in seconds.
VIEW_WAIT = 10.0
#: The longest pause after a pass that failed, in seconds.
BACKOFF = 30.0
#: The longest wait for the end of the drain, in seconds.
STOP_WAIT = 10.0
#: The attribute of the UID of a content object, as plone.uuid names it.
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


def _stores(root):
    """Return the databases of the root database `root` whose storage has KV
    namespaces and takes writes."""
    out = []
    for db in list(root.databases.values()):
        storage = getattr(db, "storage", None)
        if storage is None or storage.isReadOnly():
            continue
        if zoe.kv._has_namespaces(storage):
            out.append(db)
    return out


def _sites(app):
    """Return the sites of the Zope root `app`: each local site with a
    `portal_catalog` of its own, at the top of the root, and at or just
    below each mount point."""
    from Acquisition import aq_base
    from zope.component.interfaces import ISite

    from zoe.plone.indexing import _mount_paths

    candidates = list(app.objectValues())
    for path, _ in _mount_paths():
        try:
            mounted = app.unrestrictedTraverse(path)
        except (KeyError, AttributeError):
            continue
        candidates.append(mounted)
        values = getattr(mounted, "objectValues", None)
        if values is not None:
            candidates.extend(values())
    sites = {}
    for obj in candidates:
        base = aq_base(obj)
        if not ISite.providedBy(base) or getattr(base, "portal_catalog", None) is None:
            continue
        sites.setdefault("/".join(obj.getPhysicalPath()), obj)
    return sites


def _marker(paths):
    """Return the value of the marker for the site paths `paths`."""
    return json.dumps({"sites": paths}, separators=(",", ":")).encode()


@contextlib.contextmanager
def _connection(db):
    """Open a connection of `db` with the transaction manager of the thread.
    The drain runs on a thread of its own, so the transactions are its
    own, and the machinery of Plone that reads `transaction.get()`, such as
    the indexing queue of CMFCore, joins them. At the end, abort the
    transaction and close the connection."""
    connection = db.open()
    try:
        yield connection
    finally:
        transaction.abort()
        connection.close()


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


def _content(app, sites, jar, key):
    """Return the object of `key` in the connection `jar`, wrapped from
    `app`, and its site. Raise `_Skip` when the object is gone or is no
    content of a site."""
    from Acquisition import aq_base

    if len(key) != 8:
        raise _Skip("is no oid")
    try:
        obj = jar.get(key)
        obj._p_activate()
    except POSKeyError:
        raise _Skip("is gone") from None
    uid = getattr(obj, UID_ATTRIBUTE, None)
    if isinstance(uid, str) and getattr(obj, "reindexObject", None) is not None:
        for site in sites.values():
            catalog = site.portal_catalog
            for brain in catalog.unrestrictedSearchResults(UID=uid):
                found = app.unrestrictedTraverse(brain.getPath(), None)
                if found is not None and aq_base(found) is obj:
                    return found, site
    raise _Skip("is no content of a site")


class _Drain(threading.Thread):
    """The drain of the queue of the stores of the root database `root`."""

    def __init__(self, root, event):
        super().__init__(name="zoe.plone.reindex", daemon=True)
        self.root = root
        self._event = event
        self._stopping = threading.Event()
        atexit.register(self.stop)

    def stop(self):
        """Stop the thread, and wait for its end."""
        self._stopping.set()
        atexit.unregister(self.stop)
        if self.is_alive() and threading.current_thread() is not self:
            self.join(STOP_WAIT)

    def run(self):
        failures = 0
        # A closed database has no storage.
        while not self._stopping.is_set() and hasattr(self.root, "storage"):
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
        """Write the marker of each store, and reindex the objects of at
        most `BATCH` keys of each queue."""
        from zoe.plone.indexing import _Context

        stores = _stores(self.root)
        if not stores:
            return
        with _connection(self.root) as connection:
            context = _Context()
            app = context.enter(connection)
            try:
                sites = _sites(app)
                for db in stores:
                    if self._stopping.is_set():
                        return
                    jar = connection.get_connection(db.database_name)
                    self._mark(db.storage, jar, sorted(sites))
                    self._drain(app, context, sites, db.storage, jar)
            finally:
                context.exit()

    def _mark(self, storage, jar, paths):
        """Write the marker of the site paths `paths` in the queue of
        `storage`, or remove it when there is no site. Write nothing when
        the marker holds them."""
        value = _marker(paths) if paths else None
        current = storage.kv_get("durable", NAMESPACE, MARKER)
        if (None if current is None else bytes(current)) == value:
            return
        transaction.begin()
        queue = zoe.kv.Namespace(jar, "durable", NAMESPACE)
        if value is None:
            queue.delete(MARKER)
        else:
            queue.set(MARKER, value)
        transaction.commit()

    def _drain(self, app, context, sites, storage, jar):
        """Reindex the objects of at most `BATCH` keys of the queue of
        `storage`, whose objects the connection `jar` loads."""

        def scan(start, stop, limit):
            return storage.kv_scan("durable", NAMESPACE, start, stop, limit)

        keys = []
        for key, _value in zoe.kv.scan_all(scan):
            if key == MARKER:
                continue
            keys.append(bytes(key))
            if len(keys) >= BATCH:
                break
        if not keys:
            return
        _wait_for(storage, storage.kv_generation(NAMESPACE))
        for key in keys:
            if self._stopping.is_set():
                return
            self._one(app, context, sites, jar, key)

    def _one(self, app, context, sites, jar, key):
        """Reindex the object of `key` and delete the key, in a transaction
        of its own."""
        from Acquisition import aq_base
        from zope.event import notify
        from zope.lifecycleevent import ObjectModifiedEvent

        transaction.begin()
        queue = zoe.kv.Namespace(jar, "durable", NAMESPACE)
        try:
            try:
                obj, site = _content(app, sites, jar, key)
            except _Skip as skip:
                queue.delete(key)
                transaction.commit()
                logger.warning(
                    "reindex: the key %s goes: the object %s", oid_repr(key), skip
                )
                return
            context.site(site)
            # A later edit of the object fails the commit, so the key of
            # that edit stays.
            jar.readCurrent(aq_base(obj))
            if self._event:
                notify(ObjectModifiedEvent(obj))
            # A list of every index keeps the modification date.
            obj.reindexObject(idxs=list(site.portal_catalog.indexes()))
            queue.delete(key)
            transaction.commit()
        except TransientError:
            transaction.abort()
            logger.info(
                "reindex: the reindex of %s meets a conflict; its key stays for the"
                " next pass",
                oid_repr(key),
            )
        except Exception:
            transaction.abort()
            logger.exception(
                "reindex: the reindex of %s failed; its key stays for the next pass",
                oid_repr(key),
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
    if root is not None and hasattr(root, "storage"):
        _start(root)


def uninstall():
    """Remove the subscriber, stop the drain, and remove the marker from the
    stores of the root database, so Loupe stages no more keys. The keys
    that wait stay. A second call does nothing."""
    with _install_lock:
        if not _installed:
            return
        for handler, required in _handlers():
            _installed["registry"].unregisterHandler(handler, required)
        _installed.clear()
        drain = _drains.pop("drain", None)
    if drain is not None:
        drain.stop()
    root = _root.get("db")
    if root is None or not hasattr(root, "storage"):
        return
    for db in _stores(root):
        try:
            manager = transaction.TransactionManager()
            connection = db.open(transaction_manager=manager)
            try:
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
