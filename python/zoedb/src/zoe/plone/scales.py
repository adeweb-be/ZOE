"""The backend `scales` of zoe.plone (prototype of ADR 0064).

The scales of an image are derivations of the record of the object that
holds the image: the kind `plone.scale`, the name the uid of the scale that
plone.scale gives. A GET reads a scale, and on a miss computes it, serves
it and puts it. A put is no record and takes no lock, so a GET commits
nothing.

`ScaleStorage` replaces the `AnnotationStorage` of plone.scale for every
object. It falls back to `AnnotationStorage` when the storage has no
derivations, or when the object has no committed record.

A save of an object with an image stages a message on the topic
`zoe.plone.scales` with the oid of the object and its path. The worker
thread of the process reads the messages, computes the scales of
`plone.allowed_sizes` that the object lacks, and acknowledges them.

`install()` registers the adapter, the subscriber of the saves and the
start of the worker. `uninstall()` gives the stock adapter back; the
annotations that the stock adapter wrote stay, and the scales come again on
demand. `uninstall(drop=True)` also removes the derivations.
"""

import functools
import json
import logging
import os
import threading
import time

from plone.scale.storage import AnnotationStorage, IImageScaleStorage
from ZODB.utils import z64

__all__ = ["KIND", "TOPIC", "ScaleStorage", "install", "installed", "uninstall"]

logger = logging.getLogger("zoe.plone.scales")

#: The kind of the derivations.
KIND = "plone.scale"

#: The topic and the consumer of the saves.
TOPIC = b"zoe.plone.scales"
CONSUMER = b"zoe.plone.scales"

#: The derivations of a record that died this long ago go at the next put.
KEEP = 86400.0

_state = {"installed": False, "stock": None, "worker": None}
_lock = threading.Lock()

# The counts of the prototype: puts, hits, misses, generated scales.
counts = {"put": 0, "hit": 0, "miss": 0, "generated": 0, "worker": 0, "carried": 0}


def installed():
    """Tell if the backend is installed."""
    return _state["installed"]


def _encode(info, data):
    """Return the value of a derivation: the length of the header, the
    header as JSON and the bytes of the scale. `data` None is a value
    without bytes."""
    header = {
        key: info.get(key)
        for key in ("uid", "modified", "mimetype", "width", "height", "fieldname")
    }
    header["key"] = [list(pair) for pair in info["key"]]
    header["data"] = data is not None
    if data is not None:
        header["filename"] = getattr(data, "filename", None)
        payload = data.data if hasattr(data, "data") else bytes(data)
    else:
        payload = b""
    head = json.dumps(header, sort_keys=True).encode("utf-8")
    return len(head).to_bytes(4, "big") + head + payload


def _decode(value):
    """Return the info dict of a scale from the value of a derivation."""
    from plone.namedfile.file import NamedImage

    length = int.from_bytes(value[:4], "big")
    header = json.loads(value[4 : 4 + length])
    info = {
        key: header.get(key)
        for key in ("uid", "modified", "mimetype", "width", "height")
    }
    if header.get("fieldname"):
        info["fieldname"] = header["fieldname"]
    info["key"] = tuple(tuple(pair) for pair in header["key"])
    if header["data"]:
        # Build the image without the parse of plone.namedfile: the header
        # gives the type and the size, and the scale has no Exif data.
        data = NamedImage.__new__(NamedImage)
        data._data = value[4 + length :]
        data._size = len(data._data)
        data.contentType = header["mimetype"]
        data._width, data._height = header["width"], header["height"]
        data.filename = header.get("filename")
        data._modified = header.get("modified")
        info["data"] = data
    else:
        info["data"] = None
    return info


# The state of an object whose transaction changed it: its record is not
# committed, so its scales stay in memory.
PENDING = "pending"


def _record_of(context):
    """Return the storage, the oid and the serial of the committed record
    of `context`; `PENDING` when the current transaction changed it; None
    when the object is not persistent or the storage has no derivations."""
    from Acquisition import aq_base

    base = aq_base(context)
    jar = getattr(base, "_p_jar", None)
    oid = getattr(base, "_p_oid", None)
    if jar is None or oid is None:
        return None
    storage = jar.db().storage
    check = getattr(storage, "derivations_supported", None)
    if check is None or not check():
        return None
    if getattr(base, "_p_changed", None) is None:
        base._p_activate()
    if base._p_changed or base._p_serial == z64:
        return PENDING
    return storage, oid, base._p_serial


def _modified_of(context, fieldname):
    """Return the modification time of the field, as plone.namedfile
    computes it for the uid of a scale."""
    from Acquisition import aq_base
    from DateTime import DateTime

    base = aq_base(context)
    field = getattr(base, fieldname, None) if fieldname else None
    modified = getattr(field, "modified", None)
    return DateTime(modified or base._p_mtime).millis()


class ScaleStorage(AnnotationStorage):
    """The scales of an object as derivations of its record."""

    def _record(self):
        return _record_of(self.context)

    def _stock(self):
        """Tell if the stock storage serves the object."""
        return self._record() is None

    def _find(self, uid):
        """Return the info of `uid` from the record of the object that this
        connection sees. None on a miss. The read never looks at another
        record."""
        record = self._record()
        if record is None or record is PENDING:
            return None
        storage, oid, serial = record
        value = storage.derivation_get(oid, serial, KIND, uid.encode())
        if value is None:
            counts["miss"] += 1
            return None
        counts["hit"] += 1
        return _decode(value)

    def _put(self, info, data):
        record = self._record()
        if record is None or record is PENDING:
            return
        storage, oid, serial = record
        try:
            storage.derivation_put(
                oid, serial, KIND, info["uid"].encode(), _encode(info, data), KEEP
            )
            counts["put"] += 1
        except Exception:
            # A put that fails costs a later recompute only.
            logger.warning("the put of a scale failed", exc_info=True)

    @property
    def storage(self):
        if self._stock():
            return AnnotationStorage.storage.fget(self)
        # The scales are derivations: no annotation holds them.
        return {}

    def get(self, uid, default=None):
        if self._stock():
            return AnnotationStorage.get(self, uid, default)
        info = self._find(uid)
        return default if info is None else info

    def __getitem__(self, uid):
        info = self.get(uid)
        if info is None:
            raise KeyError(uid)
        return info

    def __contains__(self, uid):
        return self.get(uid) is not None

    has_key = __contains__

    def keys(self):
        record = self._record()
        if record is None:
            return AnnotationStorage.keys(self)
        if record is PENDING:
            return []
        storage, oid, serial = record
        return [
            name.decode()
            for tid, name, _length in storage.derivation_list(oid, KIND)
            if tid == serial
        ]

    def __iter__(self):
        return iter(self.keys())

    def __len__(self):
        return len(self.keys())

    def __delitem__(self, uid):
        record = self._record()
        if record is None:
            return AnnotationStorage.__delitem__(self, uid)
        if record is PENDING:
            return None
        storage, oid, serial = record
        storage.derivation_delete(oid, serial, KIND, uid.encode())

    def clear(self):
        record = self._record()
        if record is None:
            return AnnotationStorage.clear(self)
        for uid in self.keys():
            del self[uid]

    def get_info_by_hash(self, hash):
        if self._stock():
            return AnnotationStorage.get_info_by_hash(self, hash)
        return None

    def pre_scale(self, **parameters):
        if self._stock():
            return AnnotationStorage.pre_scale(self, **parameters)
        uid = self.hash_key(**parameters)
        info = self._find(uid)
        if info is not None and not self._modified_since(info["modified"]):
            return info
        info = self._info(**parameters)
        if info is not None:
            self._put(info, None)
        return info

    def _info(self, **parameters):
        """Return the info of a scale without its bytes, as `pre_scale` of
        plone.scale computes it, and store nothing."""
        from plone.scale.interfaces import IImageScaleFactory
        from plone.scale.scale import calculate_scaled_dimensions, get_scale_mode

        uid = self.hash_key(**parameters)
        factory = IImageScaleFactory(self.context, None)
        if factory is None:
            return None
        fieldname = parameters.get("fieldname", None)
        value = factory.get_original_value(fieldname=fieldname)
        if value is None:
            return None
        orig_width, orig_height = value.getImageSize()
        mode = get_scale_mode(parameters.get("mode"), parameters.get("direction"))
        width, height = calculate_scaled_dimensions(
            orig_width,
            orig_height,
            parameters.get("width"),
            parameters.get("height"),
            mode,
        )
        return dict(
            uid=uid,
            key=self.hash(**parameters),
            modified=int(time.time() * 1000),
            mimetype=value.contentType,
            data=None,
            width=width,
            height=height,
        )

    def generate_scale(self, uid=None, **parameters):
        if self._stock():
            return AnnotationStorage.generate_scale(self, uid=uid, **parameters)
        from plone.scale.interfaces import IImageScaleFactory

        factory = IImageScaleFactory(self.context, None)
        if factory is None:
            return None
        result = factory(**parameters)
        if result is None:
            return None
        data, format_, dimensions = result
        width, height = dimensions
        if uid is None:
            uid = self.hash_key(**parameters)
        info = dict(
            uid=uid,
            data=data,
            width=width,
            height=height,
            mimetype=f"image/{format_.lower()}",
            key=self.hash(**parameters),
            modified=self.modified_time or int(time.time() * 1000),
        )
        fieldname = parameters.get("fieldname")
        if fieldname:
            info["fieldname"] = fieldname
        counts["generated"] += 1
        self._put(info, data)
        # Serve the bytes from memory: no blob, no record.
        return _decode(_encode(info, data))

    def scale(self, **parameters):
        if self._stock():
            return AnnotationStorage.scale(self, **parameters)
        uid = self.hash_key(**parameters)
        info = self._find(uid)
        if (
            info is not None
            and info.get("data") is not None
            and not self._modified_since(info["modified"])
        ):
            return info
        return self.generate_scale(**parameters)

    def get_or_generate(self, name):
        if self._stock():
            return AnnotationStorage.get_or_generate(self, name)
        info = self._find(name)
        if info is None:
            parameters = _parameters_of(self.context, name)
            if parameters is None:
                return None
            return self.generate_scale(uid=name, **parameters)
        if info.get("data") is not None:
            return info
        return self.generate_scale(uid=name, **self.unhash(info["key"]))


def _allowed_sizes():
    """Return `(name, width, height)` of each size of `plone.allowed_sizes`."""
    from plone.namedfile.adapters import _get_scale_infos

    try:
        return _get_scale_infos()
    except Exception:
        return []


def _standard(fieldname, width, height):
    """Return the parameters of the scale of an allowed size, as the
    metadata `image_scales` of the catalog asks for it."""
    return dict(
        fieldname=fieldname, height=height, width=width, mode="scale", scale=None
    )


def _parameters_of(context, uid):
    """Return the parameters of the scale `uid` when it is the scale of an
    allowed size, else None. A uid is a hash, so the call computes the uid
    of each allowed size."""
    fieldname = uid.split("-", 1)[0]
    storage = ScaleStorage(context, functools.partial(_modified_of, context, fieldname))
    for _name, width, height in _allowed_sizes():
        parameters = _standard(fieldname, width, height)
        if storage.hash_key(**dict(parameters)) == uid:
            return parameters
    return None


def _image_fields(obj):
    """Return the names of the image fields of `obj` that hold an image."""
    try:
        from plone.dexterity.utils import iterSchemata
        from plone.namedfile.interfaces import INamedImageField
        from zope.schema import getFieldsInOrder
    except ImportError:
        return []
    names = []
    try:
        schemata = list(iterSchemata(obj))
    except Exception:
        return []
    for schema in schemata:
        for name, field in getFieldsInOrder(schema):
            if INamedImageField.providedBy(field) and getattr(obj, name, None):
                names.append(name)
    return names


def saved(obj, event):
    """Stage a message of the save of `obj` when it holds an image."""
    from Acquisition import aq_base, aq_parent

    import zoe.outbox

    if not _image_fields(obj):
        return
    base = aq_base(obj)
    jar = getattr(base, "_p_jar", None)
    if jar is None:
        parent = aq_parent(obj)
        jar = getattr(aq_base(parent), "_p_jar", None) if parent is not None else None
        if jar is None:
            return
        jar.add(base)
    if not zoe.outbox.supported(jar.db().storage):
        return
    path = "/".join(obj.getPhysicalPath()).encode("utf-8")
    zoe.outbox.put(jar, TOPIC, base._p_oid + path)


def database_opened(event):
    """Subscribe the consumer of the saves, so that no save is lost before a
    worker runs, and start the worker of the database, when the storage has
    the outbox. ZOE_PLONE_SCALES_WORKER=0 starts no worker."""
    import zoe.outbox

    if not _state["installed"]:
        return
    db = event.database
    if not zoe.outbox.supported(db.storage):
        return
    db.storage.outbox_subscribe(TOPIC, CONSUMER)
    if os.environ.get("ZOE_PLONE_SCALES_WORKER") == "0":
        return
    with _lock:
        if _state["worker"] is None:
            worker = _state["worker"] = _Worker(db)
            worker.start()


class _Worker(threading.Thread):
    """The worker of the scales of a database: it reads the messages of
    the saves, computes the missing scales of each object, and
    acknowledges the messages."""

    def __init__(self, db):
        super().__init__(name="zoe.plone.scales", daemon=True)
        self.db = db
        self.stopped = threading.Event()

    def run(self):
        import zoe.outbox

        consumer = zoe.outbox.Consumer(self.db.storage, TOPIC, CONSUMER)
        while not self.stopped.is_set():
            try:
                messages = consumer.read()
            except Exception:
                logger.warning("the read of the outbox failed", exc_info=True)
                self.stopped.wait(5)
                continue
            if not messages:
                self.stopped.wait(1)
                continue
            last = None
            for tid, _index, payload in messages:
                try:
                    self.process(payload[:8], payload[8:].decode("utf-8"))
                except Exception:
                    logger.warning("a scale job failed", exc_info=True)
                last = tid
            consumer.acknowledge(last)

    def process(self, oid, path):
        """Compute the missing scales of the object `oid` at `path`."""
        import transaction
        from AccessControl.SecurityManagement import (
            newSecurityManager,
            noSecurityManager,
        )
        from AccessControl.SpecialUsers import system
        from zope.component.hooks import getSite, setSite

        tm = transaction.TransactionManager()
        conn = self.db.open(transaction_manager=tm)
        old_site = getSite()
        try:
            app = conn.root()["Application"]
            newSecurityManager(None, system)
            parts = [p for p in path.split("/") if p]
            site = app.unrestrictedTraverse(parts[0], None)
            if site is not None:
                setSite(site)
            obj = app.unrestrictedTraverse("/".join(parts), None)
            if obj is None or obj._p_oid != oid:
                return
            started = time.perf_counter()
            made = 0
            for fieldname in _image_fields(obj):
                storage = ScaleStorage(
                    obj, functools.partial(_modified_of, obj, fieldname)
                )
                record = storage._record()
                if record is None or record is PENDING:
                    continue
                store, _oid, serial = record
                # Carry the values of the older records whose uid holds
                # for this record: the uid hashes the parameters with the
                # time of the image, so an equal uid is an equal scale.
                here = {
                    name
                    for tid, name, _length in store.derivation_list(oid, KIND)
                    if tid == serial
                }
                for tid, name, _length in store.derivation_list(oid, KIND):
                    if tid >= serial or name in here:
                        continue
                    value = store.derivation_get(oid, tid, KIND, name)
                    if value is None:
                        continue
                    info = _decode(value)
                    if info.get("fieldname", fieldname) != fieldname:
                        continue
                    parameters = storage.unhash(info["key"])
                    if storage.hash_key(**parameters) != name.decode():
                        continue
                    store.derivation_put(oid, serial, KIND, name, value, KEEP)
                    here.add(name)
                    counts["carried"] += 1
                original = getattr(obj, fieldname)
                orig_width, _orig_height = original.getImageSize()
                for _name, width, height in _allowed_sizes():
                    if width > orig_width:
                        continue
                    parameters = _standard(fieldname, width, height)
                    uid = storage.hash_key(**dict(parameters))
                    value = store.derivation_get(oid, serial, KIND, uid.encode())
                    if value is not None and _decode(value)["data"] is not None:
                        continue
                    storage.generate_scale(uid=uid, **parameters)
                    made += 1
            counts["worker"] += made
            logger.info(
                "scales of %s: %d in %.3f s", path, made, time.perf_counter() - started
            )
        finally:
            setSite(old_site)
            noSecurityManager()
            tm.abort()
            conn.close()


def install():
    """Install the backend. A second call does nothing."""
    from zope.component import getGlobalSiteManager
    from zope.interface import Interface
    from zope.lifecycleevent.interfaces import IObjectAddedEvent, IObjectModifiedEvent
    from zope.processlifetime import IDatabaseOpenedWithRoot

    with _lock:
        if _state["installed"]:
            return
        gsm = getGlobalSiteManager()
        _state["stock"] = gsm.adapters.lookup(
            (Interface, Interface), IImageScaleStorage
        )
        gsm.registerAdapter(ScaleStorage, (Interface, Interface), IImageScaleStorage)
        try:
            from plone.dexterity.interfaces import IDexterityContent
        except ImportError:
            IDexterityContent = Interface
        gsm.registerHandler(saved, (IDexterityContent, IObjectAddedEvent))
        gsm.registerHandler(saved, (IDexterityContent, IObjectModifiedEvent))
        gsm.registerHandler(database_opened, (IDatabaseOpenedWithRoot,))
        _state["installed"] = True


def uninstall(db=None, drop=False):
    """Give the stock adapter back. With `drop`, remove the derivations of
    the kind from the storage of `db`."""
    from zope.component import getGlobalSiteManager
    from zope.interface import Interface

    with _lock:
        if not _state["installed"]:
            return
        gsm = getGlobalSiteManager()
        gsm.registerAdapter(
            _state["stock"] or AnnotationStorage,
            (Interface, Interface),
            IImageScaleStorage,
        )
        _state["installed"] = False
        worker = _state["worker"]
        _state["worker"] = None
    if worker is not None:
        worker.stopped.set()
    if drop and db is not None:
        while db.storage.derivation_drop(KIND, 1000):
            pass
