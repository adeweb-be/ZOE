"""The backend `scales` of `zoe.plone`: the scales of plone.scale as
derivations of the store (ADR 0064, section 10).

A scale of an image is a derivation of the record of the object that holds
the image (the context): the kind `plone.scale` (`KIND`), named by the uid
of the scale. The uid is the uid of stock plone.scale. The value is a
header, a JSON object, then the bytes of the scale. A value without bytes
is the information of a scale that `pre_scale` named and nothing made yet.
A put is no record, takes no lock and is outside every transaction, so a
GET or a HEAD that makes a scale commits no record.

`ScaleStorage` replaces the adapter `IImageScaleStorage` of `(*, *)`, the
`AnnotationStorage` of plone.scale, in the global registry:

- `pre_scale` puts the information of a new uid, without bytes;
- `scale` and `get_or_generate` serve the bytes of the value. On a miss,
  they carry the value of the uid from an older record of the context, or
  make the scale in memory with the scale factory of plone.namedfile, and
  put it. A uid without a value is found by its parameters: the value
  without bytes that `pre_scale` put, or else the allowed sizes of the
  site and the size of the image, as the metadata `image_scales` of the
  catalog names them;
- an object that the transaction changed has no committed record, so its
  scales are made in memory and put nowhere;
- a context that is not persistent, or whose database has a storage
  without derivations (a stock client, the asyncio mode, a `DemoStorage`),
  takes the code of `AnnotationStorage`, unchanged. A fork of ZOE keeps
  derivations: it reads the scales of its base and puts its own.

The save of a Dexterity object with an image (`saved`) adds the object to
the message of its transaction. A hook before the commit stages the
message on the topic `zoe.plone.scales` (`TOPIC`) of the outbox, one for
each transaction and connection: for each object, once, the 8 bytes of
its oid, the length of its physical path in UTF-8 in 4 bytes, big-endian,
then the path. The payload stays within `zoe.outbox.MAX_PAYLOAD`, the
bound of the payloads of a transaction. When an object would pass it, the
message takes no more objects. An object that the message does not take
gets its scales at its first GET, as for a miss. Each process subscribes
the consumer `zoe.plone.scales` (`CONSUMER`) when a database opens, and
runs a worker thread for each database whose storage has the derivations,
the outbox and the KV namespaces. A worker works while it holds the lease
of its storage, a key of the ephemeral namespace `zoe.plone.scales.lease`
(`LEASE`), so one thread of the cluster works at a time. For each object
of the messages of a read, it carries to the current record the values of
the older records whose uid still holds, makes the scales of the allowed
sizes that the record lacks, then acknowledges the messages.

`install()` registers the adapter, the subscriber of the saves and the
subscriber of the open of a database; `scales.zcml` and
`ZOE_PLONE_BACKENDS=scales` call it when the ZCML loads. `uninstall()`
gives the stock adapter back: a page that renders makes its scales again
on demand, as stock does. `uninstall(drop=True)` also removes the values of
the kind from the stores of the databases that the backend knows.

The stock storage serves a uid only when the annotation `plone.scale` of
the object holds it, and a save with the backend writes no annotation. So
the URLs of the metadata `image_scales` of the catalog answer 404 after the
backend goes. `update_image_scales(site)` computes this metadata again with
the stock storage, which registers each uid. It is not a part of
`uninstall()`: that call changes one process and knows no site, and an
instance that starts without the backend never makes it.

The adapter, `_encode`, `_decode` and `_record_of` import no Plone, so the
tests without Plone use them. Without plone.scale, `ScaleStorage` takes
the uid of `_Annotations`, the same uid as plone.scale gives.
"""

import atexit
import functools
import hashlib
import itertools
import json
import logging
import os
import threading
import time
import weakref
from collections.abc import MutableMapping

import transaction
from persistent import Persistent
from transaction.interfaces import TransientError
from ZODB.DemoStorage import DemoStorage
from ZODB.POSException import ReadOnlyError, StorageError
from ZODB.utils import z64

import zoe.kv
import zoe.outbox
from zoe.plone._bases import has_ended, open_storage, private_connection

__all__ = [
    "CONSUMER",
    "KEEP",
    "KIND",
    "LEASE",
    "TOPIC",
    "ScaleStorage",
    "install",
    "installed",
    "uninstall",
    "update_image_scales",
]

logger = logging.getLogger("zoe.plone.scales")

#: The kind of the derivations of the scales.
KIND = "plone.scale"
#: The topic of the saves, and the consumer of the workers.
TOPIC = b"zoe.plone.scales"
CONSUMER = b"zoe.plone.scales"
#: The ephemeral namespace of the lease of the workers of a storage.
LEASE = "zoe.plone.scales.lease"
#: The retention of a dead value, in seconds: one day, as plone.scale
#: keeps an old scale.
KEEP = 86400

# The key of the lease in its namespace.
LEASE_KEY = b"worker"
# The TTL of a lease, in seconds.
LEASE_TTL = 30
# A worker writes its lease again after this time, in seconds.
LEASE_EVERY = 10
# The time between two reads of an idle worker, in seconds.
POLL = 0.5
# The longest pause of a worker after a failure, in seconds. The pause
# doubles from `POLL` at each failure.
BACKOFF = 30.0
# The longest wait of `uninstall` for each worker, in seconds.
STOP_WAIT = 10.0
# The bytes of an object in a message before its path: its oid and the
# length of its path.
ENTRY = 12
# The metadata column of the catalog that names the scales of an object.
COLUMN = "image_scales"
# The number of catalog entries that `update_image_scales` reads in one
# transaction, and the number of times that it tries a transaction.
BATCH = 100
TRIES = 3

# The state of an object that the current transaction changed or added:
# it has no committed record.
PENDING = "pending"

_install_lock = threading.Lock()
# The registry, and the stock adapter that the registry itself held, while
# the backend is installed.
_installed = {}
# The root database of the process, from `IDatabaseOpenedWithRoot`.
_root = {}
# The workers of this process, by the id of their database.
_workers = {}
# What `_probe` found for each database.
_usable_dbs = weakref.WeakKeyDictionary()


def installed():
    """Tell if the backend is installed."""
    return bool(_installed)


class _Annotations(MutableMapping):
    """The parts of `AnnotationStorage` of plone.scale that `ScaleStorage`
    uses, for a process without plone.scale. `hash_key` gives the uid of
    plone.scale: the field name, the width or the name of the scale, and
    the md5 of the parameters and of the modification time."""

    def __init__(self, context, modified=None):
        self.context = context
        self.modified = modified

    @property
    def modified_time(self):
        return None if self.modified is None else self.modified()

    def _modified_since(self, since, offset=0):
        modified_time = self.modified_time
        if since is None or modified_time is None:
            return False
        if not isinstance(modified_time, (float, int)):
            return False
        if not isinstance(since, (float, int)):
            return False
        return modified_time - offset > since

    def hash(self, **parameters):
        return tuple(sorted(parameters.items()))

    def unhash(self, hash_key):
        return dict(hash_key)

    def hash_key(self, **parameters):
        parameters.pop("modified", None)
        fieldname = parameters.get("fieldname", "image")
        dimension = parameters.get("width", parameters.get("scale"))
        if dimension is None:
            dimension = 0
        if (
            "scale" in parameters
            and parameters.get("width")
            and parameters.get("height")
        ):
            del parameters["scale"]
        key = self.hash(modified=self.modified_time, **parameters)
        digest = hashlib.md5(str(key).encode("utf-8")).hexdigest()
        return f"{fieldname}-{dimension}-{digest}"

    def __setitem__(self, uid, scale):
        raise RuntimeError("New scales have to be created via scale()")


try:
    from plone.scale.storage import AnnotationStorage as _Base
except ImportError:
    _Base = _Annotations


class _Scale:
    """The image of a scale that a value gives, for a process without
    plone.namedfile. It has the attributes of a `NamedImage` that the view
    of a scale reads."""

    @property
    def data(self):
        return self._data

    def getSize(self):
        return self._size

    def getImageSize(self):
        return (self._width, self._height)


def _image_class():
    """Return the class of the image of a scale that a value gives."""
    try:
        from plone.namedfile.file import NamedImage
    except ImportError:
        return _Scale
    return NamedImage


# The keys of the header of a value, but the parameters (`key`).
_HEADER = ("uid", "modified", "mimetype", "width", "height", "fieldname", "filename")


def _encode(info, data):
    """Return the value of the scale `info`: the length of the header in 4
    bytes, the header as JSON, then the bytes of `data`, the image of the
    scale. `data` None gives a value without bytes."""
    header = {key: info[key] for key in _HEADER if info.get(key) is not None}
    header["key"] = [list(pair) for pair in info["key"]]
    payload = b""
    if data is not None:
        payload = bytes(data.data)
        filename = getattr(data, "filename", None)
        if filename is not None:
            header["filename"] = filename
    head = json.dumps(header, sort_keys=True).encode("utf-8")
    return len(head).to_bytes(4, "big") + head + payload


def _header(value):
    """Return the header of a value as a dict, and the start of its bytes."""
    length = int.from_bytes(value[:4], "big")
    return json.loads(value[4 : 4 + length]), 4 + length


def _decode(value):
    """Return the information of a scale from its value, as plone.scale
    gives it: `data` is the image of the scale, or None."""
    header, start = _header(value)
    info = {key: header[key] for key in _HEADER if key in header and key != "filename"}
    info["key"] = tuple(tuple(pair) for pair in header["key"])
    info["data"] = None
    payload = value[start:]
    if payload:
        cls = _image_class()
        # Build the image without the parse of plone.namedfile: the header
        # gives its type and its size.
        image = cls.__new__(cls)
        image._data = payload
        image._size = len(payload)
        image.contentType = header.get("mimetype")
        image._width, image._height = header.get("width"), header.get("height")
        image.filename = header.get("filename")
        image.fieldname = header.get("fieldname") or header["uid"].split("-", 1)[0]
        info["data"] = image
    return info


def _probe(storage):
    """Tell if `storage` keeps derivations: True or False, or None when it
    cannot tell now."""
    supported = getattr(storage, "derivations_supported", None)
    if isinstance(storage, DemoStorage) or supported is None or not supported():
        return False
    try:
        # A drop of no value writes nothing.
        storage.derivation_drop(KIND, 0)
    except ReadOnlyError:
        return True
    except TransientError:
        return None
    except StorageError:
        return False
    return True


def _usable(db):
    """Tell if the storage of `db` keeps derivations."""
    usable = _usable_dbs.get(db)
    if usable is None:
        usable = _probe(db.storage)
        if usable is not None:
            _usable_dbs[db] = usable
    return bool(usable)


def _parent_jar(context):
    """Return the connection of the nearest object of the acquisition chain
    of `context` that has one, or None."""
    from Acquisition import aq_base, aq_chain

    for each in aq_chain(context)[1:]:
        jar = getattr(aq_base(each), "_p_jar", None)
        if jar is not None:
            return jar
    return None


def _record_of(context):
    """Return the storage, the oid and the serial of the committed record
    of `context`. Return `PENDING` when the current transaction changed or
    added it. Return None when the stock storage serves it: it is not
    persistent, or its storage keeps no derivations."""
    from Acquisition import aq_base

    base = aq_base(context)
    if not isinstance(base, Persistent):
        return None
    jar = base._p_jar
    if jar is None:
        # A new object that no connection holds yet: the database of its
        # parent decides.
        parent = _parent_jar(context)
        if parent is None or not _usable(parent.db()):
            return None
        return PENDING
    db = jar.db()
    if not _usable(db):
        return None
    if base._p_changed is None:
        base._p_activate()
    if base._p_changed or base._p_serial == z64:
        return PENDING
    return db.storage, base._p_oid, base._p_serial


def _put(record, name, value):
    """Put `value` under the uid `name` of `record`. A failed put only
    costs a later new scale, so it logs and returns."""
    storage, oid, serial = record
    if storage.isReadOnly():
        return
    try:
        storage.derivation_put(oid, serial, KIND, name, value, KEEP)
    except Exception:
        logger.warning("scales: the scale %s was not put", name.decode(), exc_info=True)


def _modified_of(context, fieldname):
    """Return the modification time of the field `fieldname` of `context`,
    as the view `@@images` of plone.namedfile gives it to the uid."""
    from Acquisition import aq_base
    from DateTime import DateTime

    base = aq_base(context)
    field = getattr(base, fieldname, None)
    return DateTime(getattr(field, "modified", None) or base._p_mtime).millis()


def _factory_of(context):
    """Return the scale factory of `context`, or None."""
    from plone.scale.interfaces import IImageScaleFactory

    return IImageScaleFactory(context, None)


def _dimensions(width, height, parameters):
    """Return the size of the scale of `parameters` of an image of `width`
    by `height`, as `pre_scale` of plone.scale computes it."""
    from plone.scale.scale import calculate_scaled_dimensions, get_scale_mode

    mode = get_scale_mode(parameters.get("mode"), parameters.get("direction"))
    return calculate_scaled_dimensions(
        width, height, parameters.get("width"), parameters.get("height"), mode
    )


def _allowed_sizes():
    """Return `(name, width, height)` of each size of `plone.allowed_sizes`,
    or nothing outside a site."""
    try:
        from plone.namedfile.adapters import _get_scale_infos

        return _get_scale_infos()
    except Exception:
        return []


def _standard(fieldname, width, height):
    """Return the parameters of the scale of `width` by `height`, as the
    metadata `image_scales` of the catalog asks for it."""
    return {
        "fieldname": fieldname,
        "height": height,
        "width": width,
        "mode": "scale",
        "scale": None,
    }


def _parameters_of(context, uid):
    """Return the parameters of the scale `uid` of `context` when it is the
    scale of an allowed size or of the size of the image, else None. A uid
    is a hash, so the call computes the uid of each size."""
    from Acquisition import aq_base

    fieldname = uid.split("-", 1)[0]
    original = getattr(aq_base(context), fieldname, None)
    if original is None or not hasattr(original, "getImageSize"):
        return None
    clock = functools.partial(_modified_of, context, fieldname)
    storage = ScaleStorage(context, clock)
    sizes = [(width, height) for _name, width, height in _allowed_sizes()]
    sizes.append(tuple(original.getImageSize()))
    for width, height in sizes:
        parameters = _standard(fieldname, width, height)
        if storage.hash_key(**parameters) == uid:
            return parameters
    return None


class ScaleStorage(_Base):
    """The scales of an object as derivations of its record. It writes no
    object."""

    def _record(self):
        return _record_of(self.context)

    def _find(self, record, uid):
        """Return the information of the scale `uid` of `record`, or None.
        When `record` has no value of the uid, take the value of an older
        record of the context, read under its own key, and carry it to
        `record`."""
        storage, oid, serial = record
        name = uid.encode()
        value = storage.derivation_get(oid, serial, KIND, name)
        if value is None:
            for tid, older, _length in storage.derivation_list(oid, KIND):
                if older != name or tid >= serial:
                    continue
                value = storage.derivation_get(oid, tid, KIND, name)
                if value is not None:
                    _put(record, name, value)
                    break
        return None if value is None else _decode(value)

    def _store(self, record, info, data):
        """Put the scale `info` with the image `data`, or without bytes."""
        if record is PENDING:
            return
        try:
            value = _encode(info, data)
        except (TypeError, ValueError):
            logger.warning(
                "scales: the scale %s has no value", info["uid"], exc_info=True
            )
            return
        _put(record, info["uid"].encode(), value)

    def _info(self, uid, parameters):
        """Return the information of a scale without its bytes, as
        `pre_scale` of plone.scale computes it."""
        factory = _factory_of(self.context)
        if factory is None:
            return None
        value = factory.get_original_value(fieldname=parameters.get("fieldname"))
        if value is None:
            return None
        width, height = _dimensions(*value.getImageSize(), parameters)
        return {
            "uid": uid,
            "key": self.hash(**parameters),
            "modified": int(time.time() * 1000),
            "mimetype": value.contentType,
            "data": None,
            "width": width,
            "height": height,
        }

    def _generate(self, record, uid, parameters, found=None):
        """Make the scale `uid` of `parameters` in memory with the scale
        factory, put it, and return its information. `found` is the value
        without bytes of the uid that the record holds, or None."""
        factory = _factory_of(self.context)
        if factory is None:
            return None
        result = factory(**parameters)
        if result is None:
            return None
        data, format_, (width, height) = result
        info = {
            "uid": uid,
            "data": data,
            "width": width,
            "height": height,
            "mimetype": f"image/{format_.lower()}",
            "key": self.hash(**parameters),
            "modified": self.modified_time or int(time.time() * 1000),
        }
        fieldname = parameters.get("fieldname")
        if fieldname:
            info["fieldname"] = fieldname
        # The factory gives the image of the field itself when the scale is
        # the image: the value then keeps no copy of its bytes.
        if getattr(data, "_p_jar", None) is None:
            self._store(record, info, data)
        elif found is None:
            self._store(record, info, None)
        return info

    def pre_scale(self, **parameters):
        record = self._record()
        if record is None:
            return super().pre_scale(**parameters)
        uid = self.hash_key(**parameters)
        if record is not PENDING:
            info = self._find(record, uid)
            if info is not None and not self._modified_since(info["modified"]):
                return info
        info = self._info(uid, parameters)
        if info is not None:
            self._store(record, info, None)
        return info

    def generate_scale(self, uid=None, **parameters):
        record = self._record()
        if record is None:
            return super().generate_scale(uid=uid, **parameters)
        if uid is None:
            uid = self.hash_key(**parameters)
        return self._generate(record, uid, parameters)

    def scale(self, **parameters):
        record = self._record()
        if record is None:
            return super().scale(**parameters)
        uid = self.hash_key(**parameters)
        info = None if record is PENDING else self._find(record, uid)
        if (
            info is not None
            and info["data"] is not None
            and not self._modified_since(info["modified"])
        ):
            return info
        return self._generate(record, uid, parameters, info)

    def get_or_generate(self, name):
        record = self._record()
        if record is None:
            return super().get_or_generate(name)
        info = None if record is PENDING else self._find(record, name)
        if info is not None and info["data"] is not None:
            # As stock: an old page can name an old scale, so the time of
            # the image does not count.
            return info
        if info is not None:
            parameters = self.unhash(info["key"])
        else:
            parameters = _parameters_of(self.context, name)
            if parameters is None:
                return None
        return self._generate(record, name, parameters, info)

    # The mapping of the scales of the current record. It reads only: a
    # scale comes from `pre_scale`, `scale` or `get_or_generate`.

    @property
    def storage(self):
        if self._record() is None:
            return super().storage
        return {uid: self[uid] for uid in self.keys()}

    def keys(self):
        record = self._record()
        if record is None:
            return super().keys()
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

    def __getitem__(self, uid):
        record = self._record()
        if record is None:
            return super().__getitem__(uid)
        value = None
        if record is not PENDING:
            storage, oid, serial = record
            value = storage.derivation_get(oid, serial, KIND, uid.encode())
        if value is None:
            raise KeyError(uid)
        return _decode(value)

    def __contains__(self, uid):
        record = self._record()
        if record is None:
            return super().__contains__(uid)
        return uid in self.keys()

    has_key = __contains__

    def __delitem__(self, uid):
        record = self._record()
        if record is None:
            return super().__delitem__(uid)
        if record is not PENDING:
            storage, oid, serial = record
            storage.derivation_delete(oid, serial, KIND, uid.encode())

    def clear(self):
        record = self._record()
        if record is None:
            return super().clear()
        for uid in self.keys():
            del self[uid]


def _image_fields(obj):
    """Return the names of the image fields of the Dexterity object `obj`
    that hold an image."""
    from plone.dexterity.utils import iterSchemata
    from plone.namedfile.interfaces import INamedImageField
    from zope.schema import getFieldsInOrder

    names = []
    for schema in iterSchemata(obj):
        for name, field in getFieldsInOrder(schema):
            if INamedImageField.providedBy(field) and name not in names:
                if getattr(obj, name, None):
                    names.append(name)
    return names


def _works_on(db):
    """Tell if the save stages a message and a worker runs for `db`: it is
    open, and its storage keeps derivations, has the outbox and the KV
    namespaces, and is writable."""
    storage = open_storage(db)
    outbox = getattr(storage, "outbox_supported", None)
    return (
        storage is not None
        and _usable(db)
        and outbox is not None
        and bool(outbox())
        and zoe.kv._has_namespaces(storage)
        and not storage.isReadOnly()
    )


class _Saves:
    """The objects with an image that one transaction saved through one
    connection: the message of the transaction. A hook before the commit
    stages it."""

    def __init__(self, jar):
        self._jar = jar
        # The path of each object in UTF-8, by oid, in the order of the
        # saves.
        self._paths = {}
        # The length of the payload.
        self._size = 0
        # The oids of the objects that the message does not take.
        self._left_out = set()
        self._full = False
        self._staged = False

    def add(self, oid, path):
        """Add the object `oid` at `path` to the message. A full message
        takes no object. A new save of an object in the message changes
        its path."""
        if self._staged:
            # A later hook of the commit saved the object.
            logger.info(
                "scales: a save after the message of its transaction; the"
                " scales of %s come at their first GET",
                path,
            )
            return
        path = path.encode("utf-8")
        old = self._paths.get(oid)
        if old is None:
            size = self._size + ENTRY + len(path)
        else:
            size = self._size - len(old) + len(path)
        if self._full or size > zoe.outbox.MAX_PAYLOAD:
            self._full = True
            if old is None:
                self._left_out.add(oid)
            return
        self._paths[oid] = path
        self._size = size

    def stage(self):
        """Stage the message on `TOPIC` in the transaction."""
        self._staged = True
        if self._paths:
            payload = b"".join(
                oid + len(path).to_bytes(4, "big") + path
                for oid, path in self._paths.items()
            )
            zoe.outbox.put(self._jar, TOPIC, payload)
        if self._left_out:
            logger.info(
                "scales: the message of a transaction is full with %d objects;"
                " the scales of %d other objects come at their first GET",
                len(self._paths),
                len(self._left_out),
            )


def _saves_of(jar):
    """Return the `_Saves` of the current transaction of the connection
    `jar`. The first call for a transaction and a connection adds the hook
    that stages the message. The data of the transaction holds the saves of
    each connection under the key `_Saves`."""
    txn = jar.transaction_manager.get()
    try:
        saves = txn.data(_Saves)
    except KeyError:
        saves = {}
        txn.set_data(_Saves, saves)
    found = saves.get(jar)
    if found is None:
        found = saves[jar] = _Saves(jar)
        txn.addBeforeCommitHook(found.stage)
    return found


def saved(obj, event):
    """Add `obj` to the message of the current transaction of its
    connection when it holds an image."""
    from Acquisition import aq_base

    base = aq_base(obj)
    jar = base._p_jar or _parent_jar(obj)
    if jar is None or not _works_on(jar.db()) or not _image_fields(obj):
        return
    if base._p_jar is None:
        # The worker needs the oid of the new object.
        jar.add(base)
    _saves_of(jar).add(base._p_oid, "/".join(obj.getPhysicalPath()))


def _objects(payload):
    """Return the pairs `(oid, path)` of the objects of a message. When the
    payload does not decode, log a warning and return the pairs before the
    bad bytes. The objects after them get their scales at their first
    GET."""
    objects = []
    start = 0
    while start < len(payload):
        length = int.from_bytes(payload[start + 8 : start + ENTRY], "big")
        end = start + ENTRY + length
        if end > len(payload):
            logger.warning(
                "scales: a message does not decode after %d of its %d bytes",
                start,
                len(payload),
            )
            break
        path = payload[start + ENTRY : end].decode("utf-8", "replace")
        objects.append((payload[start : start + 8], path))
        start = end
    return objects


def _complete(obj, fieldname):
    """Carry to the current record of `obj` each value of an older record
    whose uid still holds, then make the scale of each allowed size of
    `fieldname` that the record lacks. The uid hashes the parameters with
    the modification time of the image, so an equal uid is an equal scale."""
    from Acquisition import aq_base

    record = _record_of(obj)
    if not isinstance(record, tuple):
        return
    storage, oid, serial = record
    adapter = ScaleStorage(obj, functools.partial(_modified_of, obj, fieldname))
    listed = storage.derivation_list(oid, KIND)
    current = {name for tid, name, _length in listed if tid == serial}
    for tid, name, _length in listed:
        if tid >= serial or name in current:
            continue
        value = storage.derivation_get(oid, tid, KIND, name)
        if value is None:
            continue
        parameters = dict(_header(value)[0]["key"])
        if parameters.get("fieldname", "image") != fieldname:
            continue
        if adapter.hash_key(**parameters) == name.decode():
            _put(record, name, value)
            current.add(name)
    original = getattr(aq_base(obj), fieldname, None)
    if original is None:
        return
    width = original.getImageSize()[0]
    for _name, scale_width, scale_height in _allowed_sizes():
        # The metadata `image_scales` names no size wider than the image.
        if scale_width <= width:
            adapter.scale(**_standard(fieldname, scale_width, scale_height))


def database_opened(event):
    """Subscribe the consumer of the saves and start the worker of each
    database of the event whose storage fits, when the backend is
    installed. Zope opens each database of a mount point before this
    event."""
    _root["db"] = event.database
    if _installed:
        _start(event.database)


def _start(root):
    for db in list(root.databases.values()):
        try:
            if not _works_on(db):
                continue
            # Subscribe first, so a save before the first worker is not lost.
            zoe.outbox.Consumer(db.storage, TOPIC, CONSUMER).subscribe()
        except Exception:
            if open_storage(db) is not None:
                raise
            # The database closed meanwhile. Start the other workers.
            continue
        with _install_lock:
            worker = _workers.get(id(db))
            if worker is not None and worker.is_alive():
                continue
            worker = _workers[id(db)] = _Worker(db, root)
        worker.start()


class _Worker(threading.Thread):
    """The worker of the scales of a database: it reads the messages of the
    saves, completes the scales of each object, and acknowledges the
    messages, while it holds the lease of the storage. It finds each
    object from the root database `root`. The thread ends when its database
    closes."""

    def __init__(self, db, root):
        super().__init__(name=f"zoe.plone.scales {db.database_name}", daemon=True)
        self._db = db
        self._root = root
        self._token = os.urandom(16)
        self._stopping = threading.Event()
        # The time of the last write of the lease, from `time.monotonic()`,
        # or None when the thread does not hold it.
        self._written = None
        atexit.register(self.stop)

    def stop(self):
        """Stop the thread, and wait for its end. The thread gives back its
        lease."""
        self._stopping.set()
        if self.is_alive() and threading.current_thread() is not self:
            self.join(STOP_WAIT)

    def run(self):
        storage = open_storage(self._db)
        if storage is None:
            return
        consumer = zoe.outbox.Consumer(storage, TOPIC, CONSUMER)
        failures = 0
        try:
            while not self._stopping.is_set() and open_storage(self._db) is not None:
                try:
                    busy = self._hold() and self._turn(consumer)
                except Exception:
                    failures += 1
                    pause = min(POLL * 2 ** min(failures, 16), BACKOFF)
                    logger.exception(
                        "scales: the worker failed %d times; the next try is in %.1f s",
                        failures,
                        pause,
                    )
                    self._stopping.wait(pause)
                    continue
                failures = 0
                if not busy:
                    self._stopping.wait(POLL)
        finally:
            if self._written is not None:
                self._written = None
                try:
                    self._lease(delete=True)
                except Exception:
                    logger.debug("scales: no lease given back", exc_info=True)

    def _hold(self):
        """Take or keep the lease of the storage. Return True when the
        thread holds it."""
        now = time.monotonic()
        if self._written is not None and now - self._written < LEASE_EVERY:
            return True
        held = self._lease()
        self._written = now if held else None
        return held

    def _lease(self, delete=False):
        """Write the lease of the thread, or delete it. Return True when
        the thread holds the lease."""
        with private_connection(self._db) as (connection, manager):
            lease = zoe.kv.Namespace(connection, "ephemeral", LEASE)
            current = lease.get(LEASE_KEY)
            if delete:
                if current == self._token:
                    lease.delete(LEASE_KEY)
                    manager.commit()
                return False
            if current is not None and current != self._token:
                return False
            lease.set(LEASE_KEY, self._token, ttl=LEASE_TTL)
            manager.commit()
            # The last writer wins: read the lease again.
            return lease.get(LEASE_KEY) == self._token

    def _turn(self, consumer):
        """Handle the messages of one read. Return True when the read gave
        messages. When the close of a database ends the connection, the
        objects after it are out of reach. Then acknowledge nothing, so
        another read gives the messages again."""
        from zoe.plone.indexing import _Context
        from zoe.storage import ConsumerDropped

        try:
            messages = consumer.read()
        except (ValueError, ConsumerDropped):
            # The consumer does not exist, or the store dropped it.
            consumer.subscribe()
            return True
        if not messages:
            return False
        # One job for each object, with its last path.
        jobs = {}
        for _tid, _index, payload in messages:
            jobs.update(_objects(payload))
        with private_connection(self._root) as (connection, _manager):
            context = _Context()
            app = context.enter(connection)
            try:
                for oid, path in jobs.items():
                    if self._stopping.is_set() or not self._hold():
                        # Another read gives the messages again.
                        return True
                    self._job(app, context, oid, path)
                if has_ended(connection):
                    return True
            finally:
                context.exit()
        consumer.acknowledge(messages[-1][0])
        return True

    def _job(self, app, context, oid, path):
        """Complete the scales of the object `oid` at `path`. An object
        that moved or went gets its scales at its first GET."""
        from Acquisition import aq_base, aq_chain
        from zope.component.interfaces import ISite

        obj = app.unrestrictedTraverse(path, None)
        base = aq_base(obj)
        jar = getattr(base, "_p_jar", None)
        if jar is None or base._p_oid != oid or jar.db() is not self._db:
            return
        for each in aq_chain(obj):
            if ISite.providedBy(each):
                context.site(each)
                break
        try:
            for fieldname in _image_fields(obj):
                _complete(obj, fieldname)
        except TransientError:
            raise
        except Exception:
            logger.exception("scales: the scales of %s failed", path)


def _handlers():
    """Return the handlers of the backend, as pairs `(handler, required)`
    for the global registry."""
    from plone.dexterity.interfaces import IDexterityContent
    from zope.lifecycleevent.interfaces import IObjectAddedEvent, IObjectModifiedEvent
    from zope.processlifetime import IDatabaseOpenedWithRoot

    return [
        (saved, (IDexterityContent, IObjectAddedEvent)),
        (saved, (IDexterityContent, IObjectModifiedEvent)),
        (database_opened, (IDatabaseOpenedWithRoot,)),
    ]


def _required():
    from zope.interface import Interface

    return (Interface, Interface)


def _register(registry):
    """Register `ScaleStorage` as the adapter `IImageScaleStorage` of
    `(*, *)` in `registry`."""
    from plone.scale.storage import IImageScaleStorage

    registry.registerAdapter(ScaleStorage, _required(), IImageScaleStorage)


def install():
    """Put `ScaleStorage` in the place of the stock adapter in the global
    registry, and register the subscriber of the saves and the subscriber
    of the open of a database. Start the workers of the databases that
    opened before. A second call does nothing."""
    from plone.scale.storage import IImageScaleStorage
    from zope.component import getGlobalSiteManager

    with _install_lock:
        if _installed:
            return
        registry = getGlobalSiteManager()
        stock = registry.adapters.registered(_required(), IImageScaleStorage)
        _register(registry)
        for handler, required in _handlers():
            registry.registerHandler(handler, required)
        _installed.update(registry=registry, stock=stock)
        root = _root.get("db")
    if root is not None:
        _start(root)


def uninstall(drop=False):
    """Give the stock adapter back, remove the subscribers and stop the
    workers. With `drop`, also remove the values of `KIND` from the
    storages of the open databases of the process that keep derivations. A
    database that closes meanwhile keeps the values that are left. A second
    call does nothing."""
    from plone.scale.storage import IImageScaleStorage

    with _install_lock:
        if not _installed:
            return
        registry = _installed["registry"]
        registry.unregisterAdapter(ScaleStorage, _required(), IImageScaleStorage)
        stock = _installed["stock"]
        if stock is not None:
            registry.registerAdapter(stock, _required(), IImageScaleStorage)
        for handler, required in _handlers():
            registry.unregisterHandler(handler, required)
        _installed.clear()
        workers = list(_workers.values())
        _workers.clear()
    for worker in workers:
        worker.stop()
    root = _root.get("db")
    if not drop or root is None:
        return
    for db in list(root.databases.values()):
        storage = open_storage(db)
        if storage is None:
            continue
        try:
            if _usable(db) and not storage.isReadOnly():
                while storage.derivation_drop(KIND, 1000):
                    pass
        except Exception:
            if open_storage(db) is not None:
                raise


def update_image_scales(site):
    """Compute the metadata `image_scales` of the catalog of `site` again
    with the stock storage, for each entry that names scales. The stock
    storage then holds the uid of each scale, so the URLs of the metadata
    answer. Return the number of these entries.

    Call it in a script, on each site, when no instance has the backend: it
    raises `RuntimeError` in a process with the backend. It changes no
    index and no other column.

    It commits the transaction of the caller first, then one transaction
    for each `BATCH` entries of the catalog. A conflict runs a transaction
    again, at most `TRIES` times. A run after a stop reads the entries from
    the start, and writes only what is left."""
    if installed():
        raise RuntimeError(
            "update_image_scales needs the stock storage of plone.scale: take"
            " scales out of ZOE_PLONE_BACKENDS of each instance first"
        )
    from zope.component.hooks import site as current_site

    from zoe.plone.catalog_repair import _with_request

    # The abort of a batch must not drop a change of the caller.
    transaction.commit()
    updated = 0
    # The indexer finds no scale without a request.
    with current_site(site), _with_request(site.portal_catalog) as catalog:
        inner = catalog._catalog
        position = inner.schema.get(COLUMN)
        last = None
        while position is not None:
            # Other transactions change the tree, so find the place again.
            rids = inner.data.keys(last, None, last is not None)
            rids = list(itertools.islice(rids, BATCH))
            if not rids:
                break
            updated += _update_batch(catalog, position, rids)
            last = rids[-1]
    logger.info("scales: updated the image_scales of %d catalog entries", updated)
    return updated


def _update_batch(catalog, position, rids):
    """Update the entries `rids` in a transaction of their own. Return the
    number of entries that name scales."""
    tries = 0
    while True:
        transaction.begin()
        try:
            updated = sum(_update_entry(catalog, position, rid) for rid in rids)
            transaction.commit()
            return updated
        except TransientError:
            transaction.abort()
            tries += 1
            if tries == TRIES:
                raise


def _update_entry(catalog, position, rid):
    """Update the column at `position` of the entry `rid`. Return True when
    the entry names scales and its object gives them. An object that is
    gone or that fails keeps its entry, and the log gives its path."""
    from zoe.plone.indexing import _resolve

    inner = catalog._catalog
    record = inner.data.get(rid)
    if record is None or not record[position]:
        return False
    path = inner.paths.get(rid)
    if path is None:
        return False
    try:
        obj = _resolve(catalog.getPhysicalRoot(), path)
        value = None if obj is None else _image_scales_of(obj, catalog)
    except (TransientError, StorageError):
        raise
    except Exception:
        logger.exception("scales: the image_scales of %s failed", path)
        return False
    if not value:
        logger.warning(
            "scales: %s stays as it is in the catalog: it %s",
            path,
            "is gone" if obj is None else "gives no image_scales",
        )
        return False
    if value != record[position]:
        inner.data[rid] = (*record[:position], value, *record[position + 1 :])
    return True


def _image_scales_of(obj, catalog):
    """Return the value of the column for `obj`, or None. The indexer of
    Plone calls `pre_scale` for each scale that it names, and the stock
    `pre_scale` writes the uid into the annotation of `obj`."""
    from plone.indexer.interfaces import IIndexableObject
    from zope.component import getMultiAdapter

    return getattr(getMultiAdapter((obj, catalog), IIndexableObject), COLUMN, None)
