"""Queued indexing: a save writes its catalog operations to a durable
namespace of the store, and one indexer applies them (ADR 0047).

The indexing queue of Products.CMFCore collects the catalog operations of
a transaction (index, reindex, unindex) and gives them to each
`IIndexQueueProcessor` utility before the commit. The utility
`portal-catalog` writes the catalog, in the transaction of the save. So
two saves of different objects write the same buckets of the catalog, and
one of them gets a `ConflictError`.

`install()` puts the processor of this module in the place of
`portal-catalog`. When the storage of the catalog has KV namespaces
(`zoe.kv`), the processor writes one key for each operation in the
durable namespace `QUEUE` followed by the oid of the catalog in hex, in
the store of the catalog. It writes no object of the catalog. Else it
calls the stock processor.

An operation that changes who can view an object, or that removes it, gets
an access key too (`zoe.plone.access`). With it, the searches leave out an
entry that the user cannot open any more, until the indexer applies the
operation.

A security reindex of an object also reindexes the entries below it that
a batch adds meanwhile, so the queue must keep it. The merge of the
operations in CMFCore can hide it. So `install()` also replaces
`IndexQueue.optimize` of CMFCore by a method that notes the paths with a
security reindex, then calls the stock method. For such a path, the
processor writes a security reindex of its own.

`Indexer(site)` applies the queue of the catalog of `site`. `run()`
applies batches until the queue is empty. Each batch reads the objects in
a snapshot that holds the saves of its keys, applies one entry for each
path, and deletes its keys, in one transaction. Each path resolves
against the newest state, so the order of the paths does not change the
result, except for the UID index: the removals come first.

When the backend is installed, each Zope process has a thread for each of
its databases with KV namespaces: the root database and each mounted
database. The thread of a database runs the indexer of each site whose
catalog is in that database, while it holds the lease of the site: a key
of the ephemeral namespace `LEASE` in that database. `Indexer.run()`
itself takes no lease.

An operation that fails stays in the queue, with the count of its failures
and the time of its next try. The threads leave it out until that time, and
apply the other operations. After `FAILURES` failures it goes to the
namespace `FAILED` followed by the oid. `retry_failed(site)` puts the
failed operations back into the queue. A path that fails and has no
operation in the batch, such as an entry below a folder with a security
reindex, gets an operation of its own before the batch goes on without it.

The response of a request that queued operations sets the cookie
`COOKIE`. A later request with the cookie waits at `PubStart` until the
indexer applied those operations, then begins its transaction again. It
does not wait for an operation that waits for its next try.

Each commit that can end a wait rings the bell of its database (`_Bell`): a
batch of this process, and each commit of another process. So a request goes
on when its operations are in the catalog, and the thread with the lease
applies the save of another process at once. The waits also look at the store
after a fixed time, for a storage that does not tell the commits of the other
processes.

Only `install()` and the functions that Plone calls import Plone.
"""

import atexit
import collections
import contextlib
import hashlib
import itertools
import json
import logging
import os
import struct
import threading
import time
import urllib.parse
import weakref

import transaction
from transaction.interfaces import TransientError
from ZODB.DemoStorage import DemoStorage
from ZODB.utils import z64

import zoe.kv
from zoe.plone import access
from zoe.plone._bases import open_connection, open_storage, private_connection
from zoe.plone._sites import candidates, is_mount_point, load_state, through_mount
from zoe.plone.access import highest

__all__ = [
    "BATCH_SIZE",
    "COOKIE",
    "FAILED",
    "LEASE",
    "QUEUE",
    "Indexer",
    "install",
    "installed",
    "retry_failed",
    "status",
    "uninstall",
]

logger = logging.getLogger("zoe.plone.indexing")

# The durable namespace of the queue of a catalog: this prefix, then the
# oid of the catalog in 16 hex digits.
QUEUE = "zoe.plone.indexing:"
# The durable namespace of the operations that failed too often.
FAILED = "zoe.plone.indexing.failed:"
# The ephemeral namespace of the leases, one key for each catalog.
LEASE = "zoe.plone.indexing.lease"
# The name of the utility of CMFCore that the processor replaces.
UTILITY = "portal-catalog"
# The cookie of the user who saved.
COOKIE = "zoe.indexing"
# The note of the transaction of each batch.
NOTE = "zoe.plone: indexing queue"
# The security indexes of CMFCore (`CMFCatalogAware._cmf_security_indexes`).
SECURITY = frozenset({"allowedRolesAndUsers"})
# The operations of the queue.
OPERATIONS = frozenset({"index", "reindex", "unindex"})

# The most keys in a batch.
BATCH_SIZE = 100
# The most batches of one run of the thread, so that one busy site does
# not hold the thread.
THREAD_BATCHES = 50
# The longest time between two scans of the queues of the thread, in seconds.
# A save of this process wakes the thread, and a commit of another process
# wakes a thread that holds a lease.
POLL = 0.2
# The longest time between two looks of a request at the queue, and at the
# view of its storage, in seconds. The bell of the database wakes it before.
LOOK = 0.02
VIEW_LOOK = 0.005
# The time between two searches of the sites of the thread, in seconds.
SITES_EVERY = 60.0
# The longest pause of the thread before it serves a site again after a
# failure, in seconds. The pause doubles from `POLL` at each failure.
BACKOFF = 30.0
# The TTL of a lease, in seconds.
LEASE_TTL = 30
# The longest wait of a request for its own operations, in seconds.
WAIT = 2.0
# How far in the future the key of a cookie can be, in seconds. A request
# ignores a cookie whose key is later.
COOKIE_SKEW = 60.0
# The longest wait of a batch for its storage to see the queue, in seconds.
VIEW_WAIT = 10.0
# The tries of a batch that meets a transient error, and the pauses
# between them, in seconds.
TRIES = 5
PAUSES = (0.1, 0.2, 0.4, 0.8)
# The failures after which an operation leaves the queue.
FAILURES = 5
# The waits of an operation after its first failures, in seconds.
RETRIES = (2.0, 8.0, 32.0, 128.0)
# The most delays that the process keeps for the status.
DELAYS = 100_000

# The key of an operation: the time in microseconds since the Unix epoch,
# 8 random bytes of the processing of the queue, and the number of the
# operation in that processing. Big-endian, so the byte order of the keys
# is their order in time. `derived_key` gives the key of an operation that
# the indexer writes.
_KEY = struct.Struct(">Q8sI")


def make_key(micros, salt, number):
    """Return the key of an operation."""
    return _KEY.pack(micros, salt, number)


def key_time(key):
    """Return the time in a key, in seconds since the Unix epoch."""
    return _KEY.unpack(key)[0] / 1_000_000


def derived_key(key, path):
    """Return the key of the operation that `path` gets when it fails in a
    batch that holds `key`: the time and the number of `key`, and 8 bytes
    of a digest in the place of the random ones. So a second failure of the
    path for `key` gives the same key."""
    micros, _salt, number = _KEY.unpack(key)
    digest = hashlib.sha256(key + path.encode("utf-8")).digest()
    return make_key(micros, digest[:8], number)


def queue_name(oid):
    """Return the name of the queue of the catalog whose oid is `oid`."""
    return QUEUE + oid.hex()


def failed_name(oid):
    """Return the name of the failed operations of the catalog `oid`."""
    return FAILED + oid.hex()


def encode(op, path, idxs, metadata, failures=0, error=None, retry=None):
    """Return the value of an operation: JSON in UTF-8. `retry` is the time
    of the next try of an operation that failed, in seconds since the Unix
    epoch."""
    value = {"op": op, "path": path, "idxs": list(idxs), "metadata": bool(metadata)}
    if failures:
        value["failures"] = failures
        value["error"] = error
    if retry is not None:
        value["retry"] = retry
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def decode(data):
    """Return the operation of a value as a dict."""
    return json.loads(data.decode("utf-8"))


def parse(data):
    """Return the operation of a value as a dict. A value that is not an
    operation raises `ValueError`."""
    try:
        operation = decode(data)
    except (AttributeError, ValueError) as error:
        raise ValueError(f"the value is not JSON: {error}") from error
    if not isinstance(operation, dict):
        raise ValueError("the value is not a JSON object")
    if operation.get("op") not in OPERATIONS:
        raise ValueError(f"the operation {operation.get('op')!r} is not known")
    path = operation.get("path")
    if not isinstance(path, str) or not path.startswith("/"):
        raise ValueError(f"the path {path!r} is not a path")
    idxs = operation.get("idxs")
    if not isinstance(idxs, list) or not all(isinstance(name, str) for name in idxs):
        raise ValueError("the indexes are not a list of str")
    if not isinstance(operation.get("metadata"), bool):
        raise ValueError("the metadata flag is not a bool")
    return operation


def _now():
    """Return the time of the clock of the waits between the tries, in
    seconds since the Unix epoch."""
    return time.time()


def _waits(data, now):
    """Tell if the operation of the value `data` waits for its next try at
    the time `now`. The time of a next try that is further away than the
    longest wait does not count: a clock went back."""
    try:
        retry = parse(data).get("retry")
    except ValueError:
        return False
    return isinstance(retry, int | float) and 0 < retry - now <= max(RETRIES)


def _due(scan, stop=None):
    """Yield the pairs of a queue up to the key `stop`, without the
    operations that wait for their next try. `scan` is that of
    `zoe.kv.scan_all`."""
    now = _now()
    for key, value in zoe.kv.scan_all(scan, stop=stop):
        if not _waits(value, now):
            yield key, value


def _any_due(scan, stop=None):
    """Tell if `_due` gives a pair."""
    return next(_due(scan, stop), None) is not None


class Entry:
    """The operations of one path in a batch.

    `full` is true when one operation asks for all indexes: an index, an
    unindex, or a reindex with no index. Else `idxs` holds the union of
    the indexes. `security` is true when one operation names a security
    index: the indexer then reindexes the security of the subtree of the
    path too. No other operation of the path makes it false.
    """

    __slots__ = ("full", "idxs", "keys", "metadata", "security")

    def __init__(self):
        self.keys = []
        self.full = False
        self.idxs = set()
        self.metadata = False
        self.security = False

    def add(self, op, idxs, metadata):
        idxs = set(idxs)
        if op in ("index", "unindex") or not idxs:
            self.full = True
        else:
            self.idxs |= idxs
            if idxs & SECURITY:
                self.security = True
        if op in ("index", "unindex") or metadata:
            self.metadata = True


def coalesce(pairs):
    """Return the entries of `pairs`, `(key, value)` in key order, as a
    dict of path to `Entry`, in the order of the first key of each path."""
    entries = {}
    for key, value in pairs:
        operation = decode(value)
        entry = entries.get(operation["path"])
        if entry is None:
            entry = entries[operation["path"]] = Entry()
        entry.keys.append(key)
        entry.add(operation["op"], operation.get("idxs") or (), operation["metadata"])
    return entries


def security_keys(entries, path):
    """Return the keys of the security reindexes of `entries` at or above
    `path`."""
    keys = set()
    while path:
        entry = entries.get(path)
        if entry is not None and entry.security:
            keys.update(entry.keys)
        path = path.rpartition("/")[0]
    return keys


# The processor while the backend is installed: the registry, the stock
# utility, whether the registry held the stock utility itself, the
# processor, the class of the queue of CMFCore and its stock `optimize`.
_installed = {}
# The lock of `install()` and `uninstall()`.
_install_lock = threading.Lock()

# The state of the processing of the queue in each thread: the random part
# of the keys, the number of the next operation, the paths with a security
# reindex before the merge of CMFCore, and the transaction that wakes the
# threads after its commit, with the sites of each database.
_local = threading.local()

# The storages without namespaces that the processor warned about.
_warned = set()
_warned_lock = threading.Lock()

# The keys that the indexers of this process applied: the time of the
# commit of each batch and the delay of each key.
_delays = collections.deque(maxlen=DELAYS)
_delays_lock = threading.Lock()


def installed():
    """Tell if the backend is installed."""
    return bool(_installed)


def install():
    """Put the processor of this module in the place of the utility
    `portal-catalog` of the global registry, and wrap the merge of the
    queue of CMFCore. Start no thread. A second call does nothing."""
    from Products.CMFCore.indexing import IndexQueue, PortalCatalogProcessor
    from Products.CMFCore.interfaces import IPortalCatalogQueueProcessor
    from zope.component import getGlobalSiteManager
    from zope.interface import classImplements

    with _install_lock:
        if _installed:
            return
        classImplements(QueueProcessor, IPortalCatalogQueueProcessor)
        registry = getGlobalSiteManager()
        stock = registry.queryUtility(IPortalCatalogQueueProcessor, name=UTILITY)
        if stock is None:
            stock = PortalCatalogProcessor()
        own = any(
            registration.provided is IPortalCatalogQueueProcessor
            and registration.name == UTILITY
            for registration in registry.registeredUtilities()
        )
        processor = QueueProcessor(stock)
        optimize = IndexQueue.optimize
        IndexQueue.optimize = _noting(optimize)
        registry.registerUtility(processor, IPortalCatalogQueueProcessor, UTILITY)
        _installed.update(
            registry=registry,
            stock=stock,
            own=own,
            processor=processor,
            queue=IndexQueue,
            optimize=optimize,
        )
        access.install()


def uninstall():
    """Put the stock utility and the stock merge back. A second call does
    nothing. The processor keeps the stock utility, so a call into it that
    runs meanwhile ends with the stock utility."""
    from Products.CMFCore.interfaces import IPortalCatalogQueueProcessor

    with _install_lock:
        if not _installed:
            return
        access.uninstall()
        registry = _installed["registry"]
        registry.unregisterUtility(
            _installed["processor"], IPortalCatalogQueueProcessor, UTILITY
        )
        if _installed["own"]:
            registry.registerUtility(
                _installed["stock"], IPortalCatalogQueueProcessor, UTILITY
            )
        _installed["queue"].optimize = _installed["optimize"]
        _installed.clear()


def _noting(stock):
    """Return the method that `install()` puts in the place of `stock`, the
    method `optimize` of the queue of CMFCore.

    `stock` merges the operations of each object into one. A security
    reindex and a reindex of all indexes give an operation that names no
    index. So the method notes each path with a security reindex first."""

    def optimize(self):
        _local.security = {
            "/".join(obj.getPhysicalPath())
            for _op, obj, idxs, _metadata in self.getState()
            if idxs and SECURITY.intersection(idxs)
        }
        return stock(self)

    return optimize


def _hides_security(op, obj, path, idxs, catalog):
    """Tell if `obj` needs a security reindex that the operation `op` with
    the indexes `idxs` does not name.

    The merge of the queue can hide a security reindex (see `_noting`). And
    `reindexObjectSecurity` queues nothing for an object that the catalog
    does not hold yet. A batch in progress can then add the object, and the
    objects below it, with their security of before the save. An object
    that the save creates needs none: no batch read it before."""
    from Acquisition import aq_base

    if op == "unindex" or SECURITY.intersection(idxs):
        return False
    if path in getattr(_local, "security", ()):
        return True
    # `path` came from the object, so the object is loaded: a ghost has the
    # serial of a new object.
    if op == "index" or getattr(aq_base(obj), "_p_serial", None) in (None, z64):
        return False
    return catalog._catalog.uids.get(path) is None


def _changes_access(op, base, idxs, hidden):
    """Tell if the operation `op` on the object `base` can take the entry of
    the object from a reader: an unindex, or a security reindex, which the
    operation names or hides (`hidden`). No entry shows an object that the
    save creates."""
    if op == "unindex":
        return True
    if getattr(base, "_p_serial", None) in (None, z64):
        return False
    return hidden or bool(SECURITY.intersection(idxs))


def _warn(jar):
    """Log one WARN event for each storage without namespaces, and one for
    the catalogs that are in no database yet."""
    storage = jar.db().storage if jar is not None else None
    with _warned_lock:
        if id(storage) in _warned:
            return
        _warned.add(id(storage))
    if storage is None:
        logger.warning(
            "queued indexing: a catalog is in no database yet, as in the"
            " transaction that adds its site, so its saves write the catalog"
        )
    else:
        logger.warning(
            "queued indexing: the storage %s has no KV namespaces, so each save"
            " writes the catalog",
            type(storage).__name__,
        )


class QueueProcessor:
    """The queue processor of `zoe.plone`.

    It writes each operation to the queue of the catalog of the object, in
    the store of the catalog and in the current transaction. It writes a
    security reindex too when the operation hides one. When that storage
    has no namespaces, it calls the stock processor.
    """

    def __init__(self, stock):
        self._stock = stock

    def begin(self):
        _local.salt = os.urandom(8)
        _local.number = 0
        self._stock.begin()

    def commit(self):
        self._stock.commit()

    def abort(self):
        self._stock.abort()

    def index(self, obj, attributes=None):
        if not self._queue(obj, "index", (), True):
            self._stock.index(obj, attributes)

    def reindex(self, obj, attributes=None, update_metadata=1):
        if not self._queue(obj, "reindex", attributes or (), update_metadata):
            self._stock.reindex(obj, attributes, update_metadata=update_metadata)

    def unindex(self, obj):
        if not self._queue(obj, "unindex", (), True):
            self._stock.unindex(obj)

    def _queue(self, obj, op, idxs, metadata):
        """Write the operation to the queue. Return False when the storage
        of the catalog has no namespaces.

        A mount point can stand in the place of the catalog, with an oid of
        its own. No indexer reads a queue of that oid, so an error of the
        mounted database fails the save. When that database has no object
        there, return False: the stock processor fails."""
        from Acquisition import aq_base
        from Products.CMFCore.utils import getToolByName

        catalog = getToolByName(obj, "portal_catalog", None)
        if catalog is None:
            # The stock processor does nothing then.
            return True
        if through_mount(catalog) is None:
            return False
        base = aq_base(catalog)
        jar = getattr(base, "_p_jar", None)
        oid = getattr(base, "_p_oid", None)
        if jar is None or oid is None or not zoe.kv._supported(jar):
            _warn(jar)
            return False
        if getattr(_local, "salt", None) is None:
            self.begin()
        path = "/".join(obj.getPhysicalPath())
        idxs = [str(name) for name in idxs]
        values = [encode(op, path, idxs, metadata)]
        if _hides_security(op, obj, path, idxs, base):
            values.append(encode("reindex", path, sorted(SECURITY), False))
        queue = zoe.kv.Namespace(jar, "durable", queue_name(oid))
        micros = int(time.time() * 1_000_000)
        for value in values:
            key = make_key(micros, _local.salt, _local.number)
            _local.number += 1
            queue.set(key, value)
        if _changes_access(op, aq_base(obj), idxs, len(values) > 1):
            access.note(jar, oid, key, path)
        _written(jar, catalog, oid, key)
        return True


def _written(jar, catalog, oid, key):
    """After a write to the queue: name the site to the thread of the
    database of the catalog, wake that thread after the commit, and set the
    cookie of the user."""
    from Acquisition import aq_inner, aq_parent
    from zope.globalrequest import getRequest

    site = aq_parent(aq_inner(catalog))
    db = jar.db()
    txn = jar.transaction_manager.get()
    hooked = getattr(_local, "hooked", None)
    if hooked is None or hooked[0] is not txn:
        # The databases of the commit, with the sites of each.
        hooked = _local.hooked = (txn, {})
        txn.addAfterCommitHook(_committed, (hooked[1],))
    hooked[1].setdefault(id(db), (db, set()))[1].add(tuple(site.getPhysicalPath()))
    request = getRequest()
    response = getattr(request, "response", None)
    if response is not None and hasattr(response, "setCookie"):
        url = site.absolute_url_path() or "/"
        name = db.database_name.encode("utf-8").hex()
        value = f"{oid.hex()}-{key.hex()}-{name}-{urllib.parse.quote(url, safe='/')}"
        # A cookie that the response already expires, as a request with the
        # cookie does at its start, must not keep that expiry.
        cookies = getattr(response, "cookies", None)
        if isinstance(cookies, dict):
            cookies.pop(COOKIE, None)
        response.setCookie(COOKIE, value, path=url, http_only=True, same_site="Lax")


def _committed(status, databases):
    """Wake the thread of each database that the commit wrote keys to, for
    each site of that database."""
    if not status:
        return
    for db, paths in databases.values():
        service = _service_for(db)
        if service is not None:
            for path in paths:
                service.wake(path)


class StaleView(TransientError):
    """The storage did not see the commit of a key of the batch in time."""


class _PathFailure(Exception):
    """An error while the indexer applied one path."""

    def __init__(self, path, error):
        super().__init__(path, error)
        self.path = path
        self.error = error


def _nothing(indexer, keys):
    """The default `after_batch`: do nothing."""


def _text(error):
    """Return the text of an error for the failed namespace and the log."""
    return f"{type(error).__name__}: {error}"[:500]


class Indexer:
    """Apply the queue of the catalog of `site`.

    `run()` applies batches of at most `batch_size` keys until a scan of
    the queue gives no key. After the commit of each batch it calls
    `after_batch(indexer, keys)`. The indexer works on a connection and a
    transaction manager of its own, under the system user. It opens the
    connection on the root database of `site` and finds the site by its
    path, through a mount point when the site is in a mounted database.
    The queue, the keys and the lease are in the store of the catalog.
    """

    def __init__(self, site, batch_size=BATCH_SIZE):
        from Acquisition import aq_base

        if not isinstance(batch_size, int) or batch_size < 1:
            raise ValueError("the batch size is an int of 1 or more")
        self._db = aq_base(site.getPhysicalRoot())._p_jar.db()
        self._path = site.getPhysicalPath()
        # The catalog of the site itself, not the catalog of the local site
        # of the caller.
        catalog = aq_base(aq_base(site).portal_catalog)
        self._oid = catalog._p_oid
        self._catalog_db = catalog._p_jar.db()
        self.batch_size = batch_size
        self.after_batch = _nothing
        # The token of the thread that holds the lease of the site, or
        # None. The transaction of each batch then writes the lease again.
        self._lease = None
        # The keys that failed in this run.
        self._skipped = set()
        # The paths that failed in this run without a key in their batch,
        # and that have an operation of their own since then. The value
        # holds the keys of the security reindexes that brought the path
        # into the batch. The other batches leave the path to its
        # operation, but a later security reindex tries it again.
        self._broken = {}
        # The most batches of one run, or None.
        self._max_batches = None

    @property
    def name(self):
        """The name of the queue."""
        return queue_name(self._oid)

    def run(self):
        """Apply batches until the queue is empty. Return the number of
        keys that the batches handled: the keys that they applied, the
        values that they moved to the failed namespace, and the keys of
        each path that failed, or 1 for a failed path without keys. The run
        of a thread also stops at a batch when the lease of the site holds
        the token of another thread."""
        with private_connection(self._db) as (connection, tm):
            return self._run(connection, tm)

    def _run(self, connection, tm):
        """Do `run()` on a connection of the root database, whose
        transaction manager is `tm`."""
        from Acquisition import aq_base

        context = _Context()
        applied = 0
        try:
            site = context.enter(connection).unrestrictedTraverse(self._path)
            # The connection of the catalog: the connection of the root
            # database, or its connection to the mounted database.
            jar = aq_base(aq_base(site).portal_catalog)._p_jar
            batches = 0
            while self._max_batches is None or batches < self._max_batches:
                count = self._apply_batch(context, connection, jar, tm)
                if not count:
                    break
                applied += count
                batches += 1
        except BaseException:
            tm.abort()
            raise
        finally:
            tm.abort()
            context.exit()
        return applied

    def _apply_batch(self, context, connection, jar, tm):
        """Apply one batch, again after a transient error. Each try has a
        request of its own. Return the number of keys of the batch."""
        for attempt in range(TRIES):
            try:
                app = context.renew(connection)
                site = app.unrestrictedTraverse(self._path)
                context.site(site)
                return self._batch(app, site, jar, tm)
            except TransientError:
                tm.abort()
                if attempt == TRIES - 1:
                    raise
                time.sleep(PAUSES[min(attempt, len(PAUSES) - 1)])
        return 0

    def _scan(self, jar):
        """Return the pairs of the next batch, without the skipped keys. The
        run of a thread also leaves out the operations that wait for their
        next try. A run without a lease tries them at once."""
        queue = zoe.kv.Namespace(jar, "durable", self.name)
        scan = zoe.kv.scan_all if self._lease is None else _due
        pairs = (pair for pair in scan(queue.scan) if pair[0] not in self._skipped)
        return list(itertools.islice(pairs, self.batch_size))

    def _wait_for(self, generation):
        """Wait until the storage of the catalog saw the commit
        `generation`."""
        storage = self._catalog_db.storage
        if isinstance(storage, DemoStorage):
            # The overlays of zoe.kv give generations that are not tids,
            # and the commits are in this process.
            return
        deadline = time.monotonic() + VIEW_WAIT
        if not _wait_until(
            lambda: storage.lastTransaction() >= generation,
            self._catalog_db,
            VIEW_LOOK,
            deadline,
        ):
            raise StaleView("the storage did not see the commit of the queue")

    def _commit(self, tm):
        """Commit a transaction of the queue, and ring the bell for the
        requests that wait for it."""
        tm.get().note(NOTE)
        tm.commit()
        _bell(self._catalog_db).ring()

    def _begin(self, tm, connection):
        """Begin the transaction of a batch: a new snapshot."""
        tm.begin()

    def _batch(self, app, site, jar, tm):
        if self._lease is not None:
            holder = zoe.kv.Namespace(jar, "ephemeral", LEASE).get(self._oid)
            if holder is not None and holder != self._lease:
                # Another thread took the lease. The run stops.
                return 0
        pairs = self._scan(jar)
        if not pairs:
            return 0
        good = []
        bad = []
        for key, value in pairs:
            try:
                parse(value)
            except ValueError as error:
                bad.append((key, value, error))
            else:
                good.append((key, value))
        if bad:
            self._reject(jar, tm, bad)
            if not good:
                return len(bad)
        queue = zoe.kv.Namespace(jar, "durable", self.name)
        # Each key of the scan committed at or before the generation.
        self._wait_for(queue.generation())
        self._begin(tm, jar)
        began = time.monotonic()
        entries = coalesce(good)
        try:
            self._apply(app, site, entries)
        except _PathFailure as failure:
            tm.abort()
            entry = entries.get(failure.path)
            if entry is None or not entry.keys:
                self._give_key(jar, tm, entries, failure)
                return 1
            self._fail(jar, tm, entry, failure)
            return len(entry.keys)
        keys = [key for entry in entries.values() for key in entry.keys]
        queue = zoe.kv.Namespace(jar, "durable", self.name)
        for key in keys:
            queue.delete(key)
        access.applied(jar, self._oid, keys)
        self._keep_lease(jar)
        tm.get().setUser("System Processes", "")
        self._commit(tm)
        for path in entries:
            self._broken.pop(path, None)
        now = time.time()
        delays = [now - key_time(key) for key in keys]
        with _delays_lock:
            _delays.extend((now, delay) for delay in delays)
        logger.debug(
            "queued indexing: %d keys, %d paths, %.3f s, largest delay %.3f s",
            len(keys),
            len(entries),
            time.monotonic() - began,
            max(delays),
        )
        self.after_batch(self, keys)
        return len(keys)

    def _keep_lease(self, jar):
        """Write the lease of the thread again, in the current
        transaction."""
        if self._lease is not None:
            lease = zoe.kv.Namespace(jar, "ephemeral", LEASE)
            lease.set(self._oid, self._lease, ttl=LEASE_TTL)

    def _apply(self, app, site, entries):
        """Apply the entries to the catalog: the removals first, then the
        index or the reindex of each path that has an object. A removal is a
        path without an object, a path whose object has another UID than its
        entry, or a path that the UID index holds for the UID of an object of
        the batch and that no longer holds that object. With a
        `ZoeSecurityIndex`, the paths go in path order: an entry reads the
        entries of its containers, so each container comes first. The
        entries below a path without an object go too, and the inputs of
        the removed entries go into the chains of the entries below them
        that stay, at the end."""
        from zoe.plone.security import _deferred, security_index

        catalog = site.portal_catalog
        index = security_index(catalog)
        self._expand_security(catalog, entries)
        inner = catalog._catalog
        uids = inner.uids
        uid_index = inner.indexes.get("UID")
        removals = []
        updates = []
        # The paths of the batch that traversal does not find.
        gone = []
        for path, entry in entries.items():
            obj = self._guarded(path, _resolve, app, path)
            rid = uids.get(path)
            if obj is None:
                if rid is not None:
                    removals.append(path)
                if self._guarded(path, _missing, app, path):
                    gone.append(path)
                continue
            uid = _uid(obj)
            if uid is not None and uid_index is not None:
                if rid is not None:
                    held = uid_index.getEntryForObject(rid, None)
                    if held is not None and held != uid:
                        # Another object took the path.
                        removals.append(path)
                        rid = None
                other = uid_index._index.get(uid)
                if other is not None and other != rid:
                    stale = inner.paths.get(other)
                    if stale in self._broken and stale != path:
                        # The operation of the stale path removes its entry
                        # later. The UID index holds one entry for a UID,
                        # so the stale entry gives the UID up now.
                        self._guarded(path, uid_index.unindex_object, other)
                    elif stale is not None and stale != path:
                        found = self._guarded(stale, _resolve, app, stale)
                        if found is None or _uid(found) != uid:
                            removals.append(stale)
            updates.append((path, obj, entry))
        if index is None:
            self._update(catalog, uids, removals, updates)
            return
        updates.sort(key=lambda update: update[0])
        # A path without an object has no object below it either. The
        # entries below the highest such container go in this batch, so no
        # chain below it is written for a removal that a later batch
        # applies.
        for top in highest(self._gone_tops(app, site, uids, gone)):
            for below in uids.keys(top + "/", top + "0", excludemax=True):
                if below not in self._broken:
                    removals.append(below)
        with _deferred(index) as (removed, fresh):
            self._update(catalog, uids, removals, updates)
        if removed:
            # The entries below a removed entry that stay in the catalog
            # get its inputs in their chains, once for the batch.
            self._guarded(removed[0][1], index._write_chains, removed, fresh)

    def _gone_tops(self, app, site, uids, gone):
        """Return, for each path of `gone`, its highest container below the
        site that traversal does not find either, through the paths that
        the batch lists as gone and the catalog entries. The climb stops
        at the first container that exists, or that is neither."""
        root = "/".join(site.getPhysicalPath())
        listed = set(gone)
        found = {}

        def missing(path):
            if path in listed:
                return True
            if uids.get(path) is None or path in self._broken:
                return False
            if path not in found:
                found[path] = self._guarded(path, _missing, app, path)
            return found[path]

        tops = []
        for path in gone:
            top = path
            above = path.rpartition("/")[0]
            while above.startswith(root + "/") and missing(above):
                top = above
                above = above.rpartition("/")[0]
            tops.append(top)
        return tops

    def _update(self, catalog, uids, removals, updates):
        """Remove the entries of `removals`, then index or reindex each path of
        `updates` with the calls of the stock processor."""
        done = set()
        for path in removals:
            if path not in done and uids.get(path) is not None:
                self._guarded(path, catalog.uncatalog_object, path)
            done.add(path)
        for path, obj, entry in updates:
            if uids.get(path) is None:
                self._guarded(path, catalog._indexObject, obj)
            else:
                idxs = [] if entry.full else sorted(entry.idxs)
                self._guarded(
                    path,
                    catalog._reindexObject,
                    obj,
                    idxs=idxs,
                    update_metadata=int(entry.metadata),
                )

    def _expand_security(self, catalog, entries):
        """Add to `entries` each path that the catalog holds below a path
        with a security reindex, with the security indexes. Search only
        below the highest such paths. A search that fails is a failure of
        its highest path, so the keys of that path stay in the queue and
        count the failure. A path that failed for the same security
        reindexes stays out: its own operation reads their change. A
        catalog with a `ZoeSecurityIndex` needs no subtree: its entries
        resolve through the entries of their containers (ADR 0061)."""
        from zoe.plone.security import security_index

        if security_index(catalog) is not None:
            return
        tops = highest(path for path, entry in entries.items() if entry.security)
        for top in tops:
            found = self._guarded(
                top,
                lambda top=top: [
                    brain.getPath()
                    for brain in catalog.unrestrictedSearchResults(path=top)
                ],
            )
            for path in found:
                if path == top:
                    continue
                known = self._broken.get(path)
                if known is not None and security_keys(entries, path) <= known:
                    continue
                entry = entries.get(path)
                if entry is None:
                    entry = entries[path] = Entry()
                if not entry.full:
                    entry.idxs |= SECURITY

    def _guarded(self, path, call, *args, **kwargs):
        """Return `call(*args, **kwargs)`, which works on `path`. A
        transient error stays as it is; another error becomes a
        `_PathFailure` of the path."""
        try:
            return call(*args, **kwargs)
        except TransientError:
            raise
        except Exception as error:
            raise _PathFailure(path, error) from error

    def _reject(self, jar, tm, bad):
        """Move each value that is not an operation to the failed
        namespace, with its error, in a transaction of its own."""
        queue = zoe.kv.Namespace(jar, "durable", self.name)
        failed = zoe.kv.Namespace(jar, "durable", failed_name(self._oid))
        self._skipped.update(key for key, _value, _error in bad)
        tm.begin()
        try:
            for key, value, error in bad:
                record = {"error": _text(error), "value": value.hex()}
                failed.set(key, json.dumps(record, sort_keys=True).encode("utf-8"))
                queue.delete(key)
                logger.error(
                    "queued indexing: a value of the queue %s is not an operation"
                    " and left the queue: %s",
                    self.name,
                    _text(error),
                )
            self._commit(tm)
        except TransientError:
            tm.abort()

    def _give_key(self, jar, tm, entries, failure):
        """Write an operation of its own for a path that failed and has no
        key in the batch, in a transaction of its own, with its first
        failure and the time of its next try. A path below a security
        reindex gets a reindex of the security indexes. Another path, as a
        stale path of the UID index, gets an unindex, which removes its
        entry only when no object is there.

        The batch goes on without the path only after this commit, so the
        operation always reads the change that brought the path into the
        batch. A `TransientError` goes to the caller."""
        path, text = failure.path, _text(failure.error)
        known = security_keys(entries, path)
        last = max(known or [key for entry in entries.values() for key in entry.keys])
        key = derived_key(last, path)
        if path in entries:
            operation = ("reindex", path, sorted(SECURITY), False)
        else:
            operation = ("unindex", path, (), True)
        queue = zoe.kv.Namespace(jar, "durable", self.name)
        tm.begin()
        # The path keeps the operation that it has for the same change.
        if queue.get(key) is None:
            queue.set(key, encode(*operation, 1, text, _now() + RETRIES[0]))
            access.note(jar, self._oid, key, path)
        self._keep_lease(jar)
        self._commit(tm)
        self._broken[path] = known
        if self._max_batches is not None:
            # The next run does not know the path. So this run goes on until
            # it applied the batch without it.
            self._max_batches += 1
        logger.error(
            "queued indexing: %s failed and has an operation of its own now: %s",
            path,
            text,
        )

    def _fail(self, jar, tm, entry, failure):
        """Count a failure for each key of the path that failed, in a
        transaction of its own, and give the key the time of its next try. A
        key with `FAILURES` failures goes to the failed namespace. The run
        skips the keys of the path."""
        text = _text(failure.error)
        self._skipped.update(entry.keys)
        queue = zoe.kv.Namespace(jar, "durable", self.name)
        failed = zoe.kv.Namespace(jar, "durable", failed_name(self._oid))
        tm.begin()
        try:
            for key in entry.keys:
                data = queue.get(key)
                if data is None:
                    continue
                operation = decode(data)
                failures = operation.get("failures", 0) + 1
                retry = None
                if failures < FAILURES:
                    retry = _now() + RETRIES[min(failures, len(RETRIES)) - 1]
                value = encode(
                    operation["op"],
                    operation["path"],
                    operation.get("idxs") or (),
                    operation["metadata"],
                    failures,
                    text,
                    retry,
                )
                if failures >= FAILURES:
                    failed.set(key, value)
                    queue.delete(key)
                    logger.error(
                        "queued indexing: %s failed %d times and left the queue: %s",
                        failure.path,
                        failures,
                        text,
                    )
                else:
                    queue.set(key, value)
                    logger.warning(
                        "queued indexing: %s failed (%d): %s",
                        failure.path,
                        failures,
                        text,
                    )
            self._commit(tm)
        except TransientError:
            tm.abort()


def _held_object(root, path):
    """Return the object that the containers on `path` hold there, or None
    when one of them does not hold the next id. `root` is the Zope root.

    Traversal alone does not tell that an object is gone. For a missing id,
    it can acquire an object of another path. A BTreeFolder2 gives an item
    as missing when a record of its tree does not load, but its `hasObject`
    raises the error. A mount point whose database fails is itself the item.
    So ask this function when traversal gives no object of the path. An
    error of the store, `POSKeyError` and the error that a mount point hides
    included, goes to the caller."""
    from Acquisition import aq_base

    obj = root
    for name in path.split("/")[1:]:
        base = aq_base(obj)
        load_state(base)
        has = getattr(base, "hasObject", None)
        if has is None or not has(name):
            return None
        # None has no `hasObject`, so the walk ends at the next name.
        obj = through_mount(obj._getOb(name))
    return obj


def _traverse(app, path):
    """Return the object that traversal finds for `path`, or None. It can be
    an object of another path. A mount point in the place of its object
    counts as none: `_held_object` tells why its database gives no object.
    A read error of the store, `POSKeyError` included, stays an error."""
    from zExceptions import NotFound
    from ZODB.POSException import POSKeyError

    try:
        obj = app.unrestrictedTraverse(path)
    except (TransientError, POSKeyError):
        raise
    except (KeyError, AttributeError, NotFound):
        # `LocationError` of zope.location is a `KeyError`.
        return None
    return None if is_mount_point(obj) else obj


def _is_at(obj, path):
    """Tell if the physical path of `obj` is `path`."""
    try:
        return "/".join(obj.getPhysicalPath()) == path
    except AttributeError:
        return False


def _resolve(app, path):
    """Return the object at `path` that the catalog can index, or None.
    The object is found without acquisition: its physical path is the
    path. An object is missing only when a container on the path does not
    hold the next id (`_held_object`). A read error of the store,
    `POSKeyError` included, stays an error."""
    from Acquisition import aq_base

    obj = _traverse(app, path)
    if not _is_at(obj, path):
        obj = _held_object(app, path)
        if not _is_at(obj, path):
            return None
    if getattr(aq_base(obj), "reindexObject", None) is None:
        return None
    return obj


def _missing(app, path):
    """Tell if no object is at `path`: a missing name, or an object of
    another path that traversal reached by acquisition. An object that its
    container holds under the last id of `path` is not missing, whatever
    its physical path, and neither is an object that the catalog cannot
    index, as a conversation of plone.app.discussion. The containers on the
    path tell that a name is missing (`_held_object`), so a read error of the
    store stays an error."""
    from Acquisition import aq_base

    obj = _traverse(app, path)
    if obj is not None:
        try:
            if "/".join(obj.getPhysicalPath()) == path:
                return False
        except AttributeError:
            return False
    if _held_object(app, path) is not None:
        return False
    if obj is None:
        return True
    parent, _, name = path.rpartition("/")
    container = _traverse(app, parent)
    if container is None:
        return True
    base = aq_base(container)
    has = getattr(base, "hasObject", None)
    if callable(has):
        return not has(name)
    return name not in getattr(base, "__dict__", {})


def _uid(obj):
    """Return the UID of `obj`, or None."""
    from plone.uuid.interfaces import IUUID

    return IUUID(obj, None)


class _Context:
    """The site, the request and the security manager of a run of the
    indexer. `exit()` gives back those of the caller."""

    def enter(self, connection):
        from AccessControl.SecurityManagement import (
            getSecurityManager,
            newSecurityManager,
        )
        from AccessControl.SpecialUsers import system
        from zope.component.hooks import getSite
        from zope.globalrequest import getRequest

        self._site = getSite()
        self._request = getRequest()
        self._security = getSecurityManager()
        app = self.renew(connection)
        newSecurityManager(None, system)
        return app

    def renew(self, connection):
        """Set a new request, and return the Zope root of `connection` with
        it. Plone keeps values for the life of a request, such as the
        settings of the registry. So a worker with more than one
        transaction gives each of them a request of its own."""
        from Testing.makerequest import makerequest
        from zope.globalrequest import setRequest

        app = makerequest(connection.root()["Application"])
        setRequest(app.REQUEST)
        return app

    def site(self, site):
        from zope.component.hooks import setSite

        setSite(site)

    def exit(self):
        from AccessControl.SecurityManagement import setSecurityManager
        from zope.component.hooks import setSite
        from zope.globalrequest import clearRequest, setRequest

        setSite(self._site)
        if self._request is None:
            clearRequest()
        else:
            setRequest(self._request)
        setSecurityManager(self._security)


class _Jar:
    """A stand-in for a connection, for the reads of `zoe.kv` on a
    database."""

    def __init__(self, db):
        self._db = db

    def db(self):
        return self._db


def _storage(db):
    """Return the namespaces of the storage of `db`, or None. A closed
    database has none."""
    if open_storage(db) is None:
        return None
    try:
        return zoe.kv._storage_of(_Jar(db))
    except Exception:
        return None


def status(site, since=None):
    """Return the status of the queue of `site` as a dict: the keys in the
    queue, the age of the oldest key, the failed keys, whether a thread
    holds the lease, and the delays of the keys that the indexers of this
    process applied. With `since`, a time in seconds since the Unix epoch,
    the delays are those of the batches that committed at or after it."""
    from Acquisition import aq_base

    result = {"installed": installed(), "namespaces": False}
    catalog = aq_base(aq_base(site).portal_catalog)
    jar = getattr(catalog, "_p_jar", None)
    storage = _storage(jar.db()) if jar is not None else None
    if storage is None:
        return result
    oid = catalog._p_oid
    result["namespaces"] = True
    pending, oldest = _count(storage, queue_name(oid))
    failed, _ = _count(storage, failed_name(oid))
    result["pending"] = pending
    result["oldest_age"] = None if oldest is None else max(0.0, time.time() - oldest)
    result["failed"] = failed
    result["lease"] = storage.kv_get("ephemeral", LEASE, oid) is not None
    with _delays_lock:
        delays = sorted(
            delay for committed, delay in _delays if since is None or committed >= since
        )
    result["delays"] = _summary(delays)
    return result


def _count(storage, name):
    """Return the number of keys of a durable namespace and the time in
    its first key, or None."""
    count = 0
    first = None
    start = None
    while True:
        page = storage.kv_scan("durable", name, start, None, 1000)
        if not page:
            break
        if first is None:
            first = key_time(page[0][0])
        count += len(page)
        start = page[-1][0] + b"\x00"
    return count, first


def retry_failed(site):
    """Put the failed operations of `site` back into its queue, without
    their failures. Return the number of operations. The caller commits.
    A value that is not an operation stays in the failed namespace."""
    from Acquisition import aq_base

    catalog = aq_base(aq_base(site).portal_catalog)
    jar, oid = catalog._p_jar, catalog._p_oid
    queue = zoe.kv.Namespace(jar, "durable", queue_name(oid))
    failed = zoe.kv.Namespace(jar, "durable", failed_name(oid))
    count = 0
    for key, data in list(zoe.kv.scan_all(failed.scan)):
        try:
            operation = parse(data)
        except ValueError:
            continue
        value = encode(
            operation["op"],
            operation["path"],
            operation["idxs"],
            operation["metadata"],
        )
        queue.set(key, value)
        failed.delete(key)
        count += 1
    return count


def _summary(delays):
    """Return the count, p50, p95 and maximum of sorted `delays`."""
    if not delays:
        return {"count": 0, "p50": None, "p95": None, "max": None}

    def at(share):
        return delays[min(len(delays) - 1, int(share * len(delays)))]

    return {"count": len(delays), "p50": at(0.5), "p95": at(0.95), "max": delays[-1]}


class StatusView:
    """`@@zoe-indexing`: the status of the queue of the site, as JSON. The
    form value `since`, a time in seconds since the Unix epoch, limits the
    delays to the batches that committed at or after it."""

    def __init__(self, context, request):
        self.context = context
        self.request = request

    def __call__(self):
        since = self.request.form.get("since")
        try:
            since = None if since in (None, "") else float(since)
        except (TypeError, ValueError):
            since = None
        self.request.response.setHeader("Content-Type", "application/json")
        self.request.response.setHeader("Cache-Control", "no-store")
        return json.dumps(status(self.context, since=since))


def _parse_cookie(value):
    """Return `(oid, key, database name, path)` of the value of the
    cookie, or None."""
    try:
        oid, key, name, path = value.split("-", 3)
        oid, key = bytes.fromhex(oid), bytes.fromhex(key)
        name = bytes.fromhex(name).decode("utf-8")
    except (AttributeError, ValueError):
        return None
    if len(oid) != 8 or len(key) != _KEY.size or not name:
        return None
    return oid, key, name, urllib.parse.unquote(path) or "/"


def _cookie_path(value, request):
    """Return the path of a cookie whose value does not parse: the path in
    the value when it has one, else the first segment of the path of the
    request, where a site at the top of the Zope root lives."""
    if isinstance(value, str):
        # The other fields are hex, so the first "-/" starts the path. The
        # path itself can hold a dash.
        start = value.find("-/")
        if start >= 0:
            return urllib.parse.unquote(value[start + 1 :])
    path = request.get("PATH_INFO", "") or ""
    first = path.strip("/").split("/", 1)[0]
    return f"/{first}" if first else "/"


def _wait_until(done, db, look, deadline):
    """Wait until `done()` is true. Look again at each ring of the bell of
    `db`, and after `look` seconds without one. Return False when it is not
    true at the time `deadline` of `time.monotonic()`."""
    bell = _bell(db)
    while True:
        count = bell.count
        if done():
            return True
        left = deadline - time.monotonic()
        if left < 0:
            return False
        bell.wait(count, min(look, left))


def request_started(event):
    """Wait, at the start of a request with the cookie of the user, until
    the indexer applied the operations of the save of the user. Then
    begin the transaction of the request again, so that its snapshot holds
    them. The wait lasts at most `WAIT`, and an operation that waits for its
    next try does not count. The request expires the cookie, also after a
    wait that ran out, which logs a WARN event."""
    if not _installed:
        return
    request = event.request
    value = getattr(request, "cookies", {}).get(COOKIE)
    if not value:
        return
    parsed = _parse_cookie(value)
    if parsed is None:
        request.response.expireCookie(COOKIE, path=_cookie_path(value, request))
        return
    oid, key, name, path = parsed
    if key_time(key) > time.time() + COOKIE_SKEW:
        # The time of the key is too far in the future. The clock of the
        # instance that set the cookie is wrong, or no save set it.
        request.response.expireCookie(COOKIE, path=path)
        return
    import Zope2

    root = getattr(Zope2, "DB", None)
    db = root.databases.get(name) if root is not None else None
    storage = _storage(db) if db is not None else None
    if storage is None:
        request.response.expireCookie(COOKIE, path=path)
        return
    queue = queue_name(oid)

    def scan(start, stop, limit):
        # As a rule, the first key of the queue is enough.
        return storage.kv_scan("durable", queue, start, stop, min(limit, BATCH_SIZE))

    deadline = time.monotonic() + WAIT
    late = not _wait_until(
        lambda: not _any_due(scan, key + b"\x00"), db, LOOK, deadline
    )
    if not late and not isinstance(db.storage, DemoStorage):
        generation = storage.kv_generation(queue)
        late = not _wait_until(
            lambda: db.storage.lastTransaction() >= generation, db, VIEW_LOOK, deadline
        )
    if late:
        logger.warning(
            "queued indexing: a request waited %.1f s for the indexer and goes on",
            WAIT,
        )
    request.response.expireCookie(COOKIE, path=path)
    # A new snapshot, and the mark of the writes-on-GET report for it.
    transaction.manager.begin()
    from zoe.plone import report

    report.request_started(event)


# The root database of the process, from `IDatabaseOpenedWithRoot`.
_root = {}

# The threads of this process, by the id of their database.
_services = {}
_services_lock = threading.Lock()


class _Bell:
    """The commits that can end a wait in this process, for one database.

    A thread reads `count`, looks at the store, and waits for the next ring
    when it does not see there what it needs. So a commit between the look
    and the wait ends the wait at once."""

    def __init__(self):
        self.count = 0
        self._condition = threading.Condition()

    def ring(self):
        with self._condition:
            self.count += 1
            self._condition.notify_all()

    def wait(self, count, timeout):
        """Wait until the bell has another count than `count`, at most
        `timeout` seconds."""
        with self._condition:
            self._condition.wait_for(lambda: self.count != count, timeout)


# The bell of each database.
_bells = weakref.WeakKeyDictionary()
_bells_lock = threading.Lock()


def _bell(db):
    """Return the bell of `db`. The first call also makes each commit of
    another process ring it. The storage gives these commits to the method
    `invalidate` of the adapter that ZODB puts on it. The adapter gets the
    commits of this process another way."""
    with _bells_lock:
        bell = _bells.get(db)
        if bell is None:
            bell = _bells[db] = _Bell()
            adapter = getattr(db, "_mvcc_storage", None)
            invalidate = getattr(adapter, "invalidate", None)
            if invalidate is not None:
                key = id(db)

                def ringing(*args, **kwargs):
                    invalidate(*args, **kwargs)
                    bell.ring()
                    service = _services.get(key)
                    if service is not None and service.holds_a_lease():
                        service.wake()

                adapter.invalidate = ringing
        return bell


def database_opened(event):
    """Start a thread for the root database and for each database that
    Zope opened with it, when the backend is installed. Zope opens each
    database of a mount point before this event."""
    if not _installed:
        return
    _root["db"] = event.database
    for db in list(event.database.databases.values()):
        _service_for(db)


def _service_for(db):
    """Return the thread of `db`, and start it when the database is part of
    the databases of the root database and has KV namespaces. So a database
    that joins them later gets its thread at the first commit of a key.
    Return None for another database, or before the root database opened."""
    with _services_lock:
        service = _services.get(id(db))
        if service is not None:
            return service
        root = _root.get("db")
        if root is None or not _installed:
            return None
        if root.databases.get(db.database_name) is not db:
            return None
        if _storage(db) is None:
            return None
        service = _services[id(db)] = _Service(db, root)
    service.start()
    return service


class _Service(threading.Thread):
    """The thread of a database: it runs the indexer of each site whose
    catalog is in the database, while it holds the lease of the site in
    the database. It finds the site through the root database `root`.
    Each thread searches the sites of its own database: the thread of the
    root database at the top of the Zope root, the thread of a mounted
    database at the mount points of that database. So the thread of a
    mounted store under a root without namespaces finds its sites, and
    applies the keys that a restart left. A thread gives each site to the
    thread of the database of its catalog. After a failure of a site, it
    waits before it serves that site again (`BACKOFF`), and serves the
    other sites meanwhile."""

    def __init__(self, db, root):
        super().__init__(name=f"zoe.plone.indexing {db.database_name}", daemon=True)
        self._db = db
        self._root = root
        self._token = os.urandom(16)
        self._event = threading.Event()
        self._sites = set()
        self._held = set()
        # The failures of each site: the count and the time of the next
        # try, from `time.monotonic()`.
        self._failures = {}
        # The connection that the thread keeps, or None.
        self._connection = None
        self._stopping = False
        # The commits of the other processes wake the thread from now on.
        _bell(db)
        atexit.register(self.stop)

    def add(self, path):
        """Serve the site at `path`."""
        self._sites.add(tuple(path))

    def holds_a_lease(self):
        """Tell if the thread runs the indexer of a site."""
        return bool(self._held)

    def wake(self, path=None):
        if path is not None:
            self.add(path)
        self._event.set()

    def stop(self):
        """Stop the thread and give back its leases."""
        self._stopping = True
        self._event.set()
        if not self._held:
            return
        try:
            tm = transaction.TransactionManager()
            connection = open_connection(self._db, tm)
            try:
                lease = zoe.kv.Namespace(connection, "ephemeral", LEASE)
                for oid in list(self._held):
                    if lease.get(oid) == self._token:
                        lease.delete(oid)
                tm.commit()
            finally:
                tm.abort()
                connection.close()
        except Exception:
            logger.debug("queued indexing: no lease given back", exc_info=True)
        self._held.clear()

    def run(self):
        found = None
        while not self._stopping and open_storage(self._db) is not None:
            self._event.wait(POLL)
            self._event.clear()
            if self._stopping:
                break
            if found is None or time.monotonic() - found > SITES_EVERY:
                found = time.monotonic()
                try:
                    self._find_sites()
                except Exception:
                    logger.exception("queued indexing: the search of the sites failed")
            for path in list(self._sites):
                failed = self._failures.get(path)
                if failed is not None and time.monotonic() < failed[1]:
                    continue
                try:
                    self._serve(path)
                except Exception:
                    count = failed[0] + 1 if failed is not None else 1
                    pause = min(POLL * 2 ** min(count, 16), BACKOFF)
                    self._failures[path] = (count, time.monotonic() + pause)
                    logger.exception(
                        "queued indexing: the queue of %s failed %d times;"
                        " the next try is in %.1f s",
                        "/".join(path),
                        count,
                        pause,
                    )
                else:
                    self._failures.pop(path, None)

    @contextlib.contextmanager
    def _work(self):
        """Begin a transaction on the connection of the thread. Yield the
        connection and its transaction manager, and abort the transaction at
        the end.

        The thread keeps its connection. The pool gives the connection with
        the most objects in its cache first: that of the last request, as a
        rule. If the thread took it from the pool for each batch, the next
        request would get a connection with an older cache. An error gives
        the connection back to the pool, and the close of a database of the
        group ends it: the thread then opens another one."""
        connection, self._connection = self._connection, None
        if connection is None or connection._storage is None:
            manager = transaction.TransactionManager()
            connection = open_connection(self._root, manager)
        manager = connection.transaction_manager
        try:
            manager.begin()
            yield connection, manager
        except BaseException:
            manager.abort()
            connection.close()
            raise
        manager.abort()
        self._connection = connection

    def _find_sites(self):
        """Search the sites of the database of the thread
        (`zoe.plone._sites`): at the top of the Zope root for the root
        database, at or just below each mount point of the database for a
        mounted database, and the site of each registered catalog of the
        database. Give each site to the thread of the database of its
        catalog."""
        from Acquisition import aq_base
        from Products.CMFCore.interfaces import ISiteRoot

        with self._work() as (connection, _tm):
            app = connection.root()["Application"]
            for obj in candidates(app, self._db.database_name):
                base = aq_base(obj)
                if not ISiteRoot.providedBy(base) or not hasattr(
                    base, "portal_catalog"
                ):
                    continue
                catalog = aq_base(base.portal_catalog)
                jar = getattr(catalog, "_p_jar", None)
                if jar is None:
                    continue
                service = _service_for(jar.db())
                if service is not None:
                    service.add(obj.getPhysicalPath())

    def _serve(self, path):
        """Run the indexer of the site at `path` when its queue holds an
        operation that does not wait for its next try, the storage takes
        writes, and the thread holds the lease."""
        from Acquisition import aq_base

        with self._work() as (connection, tm):
            try:
                site = connection.root()["Application"].unrestrictedTraverse(path)
                catalog = aq_base(aq_base(site).portal_catalog)
            except (KeyError, AttributeError):
                self._drop(path)
                return
            jar = getattr(catalog, "_p_jar", None)
            if jar is None or jar.db() is not self._db or not zoe.kv._supported(jar):
                self._drop(path)
                return
            if jar.db().storage.isReadOnly():
                # A read-only storage takes no lease and no batch. Keep the
                # site: a client with a fallback can take writes later.
                return
            oid = catalog._p_oid
            queue = zoe.kv.Namespace(jar, "durable", queue_name(oid))
            if not _any_due(queue.scan):
                return
            if not self._take(jar, tm, oid):
                return
            indexer = Indexer(site)
            indexer._lease = self._token
            indexer._max_batches = THREAD_BATCHES
            indexer._run(connection, tm)
            if _any_due(queue.scan):
                # The site has more operations: serve it again at once.
                self._event.set()

    def _drop(self, path):
        """Stop to serve the site at `path`, and forget its failures."""
        self._sites.discard(path)
        self._failures.pop(path, None)

    def _take(self, jar, tm, oid):
        """Take the lease of the catalog `oid`, in the store of the
        connection `jar`, or keep it. Return True when the thread holds
        it."""
        lease = zoe.kv.Namespace(jar, "ephemeral", LEASE)
        current = lease.get(oid)
        if current == self._token:
            return True
        if current is not None:
            self._held.discard(oid)
            return False
        tm.begin()
        lease.set(oid, self._token, ttl=LEASE_TTL)
        tm.commit()
        # The last writer wins: read the lease again.
        held = lease.get(oid) == self._token
        if held:
            self._held.add(oid)
        return held


def _mount_paths():
    """Return `(path, database name)` of each mount point of the
    configuration of Zope, or nothing outside Zope."""
    try:
        from App.config import getConfiguration

        dbtab = getattr(getConfiguration(), "dbtab", None)
    except Exception:
        return []
    if dbtab is None:
        return []
    return [(path, name) for path, name in dbtab.listMountPaths() if path != "/"]
