"""Acceptance test of the adapter of the backend `scales` of `zoe.plone`,
without a Plone site (ADR 0064, section 10).

With the backend, the scales of an image are derivations of the record of
the object that holds the image: the kind `plone.scale`, named by the uid
of the scale. `ScaleStorage` replaces the `AnnotationStorage` of
plone.scale. Its `pre_scale`, `scale` and `get_or_generate` write no
object: they read and put derivations, outside any transaction.

The context is a persistent `Item` in a `zoe.Storage`. Its field `image`
holds a synthetic picture. Plone is not installed in the environment of
these tests, so the test gives the adapter the parts of plone.namedfile
that it calls: a scale factory whose scale is the bytes of the picture
followed by the size of the scale, the size of a scale, and the allowed
sizes of the site.

The test checks:

- `pre_scale`, `scale` and `get_or_generate` change no persistent object
  (no object of the Connection is registered as changed) and store
  derivations of the record of the context;
- a new record of the context makes the old scales absent: the new record
  has no value, and the scale of a new image has a new uid; the uid of the
  old scale still answers with the old bytes;
- the uid of a scale equals the uid of stock plone.scale for the same
  parameters, when plone.scale is importable; else that test is skipped,
  and its reason names plone.scale.

The tests of the saves add `Content`s, simple items of OFS, to a folder of
a Zope application in one transaction, as an import does, and call the
subscriber of the saves for the added and the modified event of each. They
run the worker in the thread of the test. They check:

- a transaction that saves 2,500 objects with an image commits, and stages
  one message that names each object once, with its path;
- the worker makes the scales of the allowed sizes of each object of the
  message, then acknowledges it;
- a transaction whose objects pass the bound of the payload of a message
  commits: the message names the first objects, up to the bound, and the
  objects left out get their scales at their first GET;
- a save in a later hook of the commit is left out of the message;
- a payload that does not decode gives the objects before its bad bytes,
  and the worker acknowledges it.
"""

import logging

import pytest
import transaction
import ZODB
from DateTime import DateTime
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from persistent import Persistent
from zope.lifecycleevent import ObjectAddedEvent, ObjectModifiedEvent

import zoe
import zoe.outbox
from zoe.plone import scales

# The time of the upload of the first picture, in seconds since the epoch.
UPLOAD = 1_700_000_000.25
# The size of the pictures.
WIDTH, HEIGHT = 1200, 800
# The allowed sizes of the site of the test: (name, width, height).
ALLOWED = [("large", 800, 65536), ("preview", 400, 65536), ("thumb", 128, 128)]
# The number of objects that an import saves in one transaction.
IMPORT = 2_500
# The id of a folder whose paths are long: about 130 of its objects fill
# the payload of a message.
LONG_FOLDER = "folder-" + "x" * 8_000
# The number of objects that an import into `LONG_FOLDER` saves.
OVER = 200
# The bytes of an object in a payload, before its path: its oid and the
# length of its path.
ENTRY = 12


class Picture:
    """The value of an image field: the bytes of a synthetic picture, its
    type, its size and the time of its upload."""

    contentType = "image/x-test"
    filename = "picture.bin"

    def __init__(self, data, modified):
        self.data = data
        self.modified = modified
        self._width, self._height = WIDTH, HEIGHT

    def getImageSize(self):
        return (self._width, self._height)


class Item(Persistent):
    """A content object with one image field."""

    def __init__(self, picture):
        self.title = "An item"
        self.image = picture


class Content(SimpleItem):
    """A content object with one image field, in a folder of a Zope
    application."""

    def __init__(self, name, picture):
        self.id = name
        self.title = "An item"
        self.image = picture


class Scaled:
    """The value of a scale that the factory makes."""

    contentType = "image/x-test"
    filename = "picture.bin"

    def __init__(self, data):
        self.data = data


def size_of(width, height, parameters):
    """The size of a scale of a picture of `width` by `height` for
    `parameters`: the picture fits the box of the scale and keeps its
    ratio. An absent side of the box is unbounded."""
    box_width = parameters.get("width") or 65536
    box_height = parameters.get("height") or 65536
    ratio = min(box_width / width, box_height / height, 1)
    return max(1, round(width * ratio)), max(1, round(height * ratio))


def scale_bytes(picture, size):
    """The bytes of the scale of `picture` of `size`."""
    return picture.data + b"@%dx%d" % size


class Factory:
    """The scale factory of plone.namedfile for an `Item`. `calls` counts
    the scales that it made."""

    calls = 0

    def __init__(self, context):
        self.context = context

    def get_original_value(self, fieldname=None):
        return getattr(self.context, fieldname or "image", None)

    def __call__(
        self, fieldname=None, mode="scale", height=None, width=None, scale=None, **rest
    ):
        picture = self.get_original_value(fieldname)
        if picture is None:
            return None
        Factory.calls += 1
        size = size_of(WIDTH, HEIGHT, {"width": width, "height": height})
        return Scaled(scale_bytes(picture, size)), "x-test", size


@pytest.fixture
def plone_parts(monkeypatch):
    """Give the adapter the scale factory, the size of a scale and the
    allowed sizes of the test."""
    Factory.calls = 0
    monkeypatch.setattr(scales, "_factory_of", Factory)
    monkeypatch.setattr(
        scales,
        "_dimensions",
        lambda width, height, parameters: size_of(width, height, parameters),
    )
    monkeypatch.setattr(scales, "_allowed_sizes", lambda: list(ALLOWED))


@pytest.fixture
def image_fields(monkeypatch):
    """Give the subscriber of the saves and the worker the image fields of
    a `Content`: plone.dexterity is not installed."""
    monkeypatch.setattr(
        scales,
        "_image_fields",
        lambda obj: ["image"] if getattr(obj, "image", None) else [],
    )


@pytest.fixture
def db(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    yield db
    db.close()


def add_item(db):
    """Commit an `Item` with the first picture. Return its oid."""
    with db.transaction() as conn:
        item = Item(Picture(b"first picture", UPLOAD))
        conn.root()["item"] = item
    return item._p_oid


@pytest.fixture
def opened(db):
    """Open a connection of `db` with a transaction manager of its own, and
    yield it. Abort its transaction and close it at the end. A test begins
    a transaction of the manager to see the commits after the open."""
    manager = transaction.TransactionManager()
    conn = db.open(transaction_manager=manager)
    yield conn
    manager.abort()
    conn.close()


def adapter(item, fieldname="image"):
    """The adapter of `item` as the view `@@images` of plone.namedfile
    makes it for `fieldname`: with a callable that gives the modification
    time of the field."""

    def modified():
        field = getattr(item, fieldname, None)
        return DateTime(getattr(field, "modified", None) or item._p_mtime).millis()

    return scales.ScaleStorage(item, modified)


def box(width, height):
    """The parameters of a scale as `ImageScaling.scale` gives them."""
    return {
        "fieldname": "image",
        "width": width,
        "height": height,
        "mode": "scale",
        "scale": None,
    }


def values_of(db, oid, serial):
    """The names of the derivations of the kind of the scales of the
    record `(oid, serial)`."""
    storage = db.storage
    return sorted(
        name.decode()
        for tid, name, _length in storage.derivation_list(oid, scales.KIND)
        if tid == serial
    )


def assert_no_change(conn, item):
    """Assert that no object of `conn` is registered as changed or added."""
    assert conn._registered_objects == []
    assert not conn._added
    assert not item._p_changed


@pytest.mark.usefixtures("plone_parts")
def test_the_calls_of_a_get_change_no_object_and_store_derivations(db, opened):
    oid = add_item(db)
    before = db.storage.lastTransaction()
    opened.transaction_manager.begin()
    item = opened.get(oid)
    storage = adapter(item)

    # A page renders a tag: the information of the scale, without bytes.
    info = storage.pre_scale(**box(200, 200))
    assert info["data"] is None
    assert (info["width"], info["height"]) == size_of(WIDTH, HEIGHT, box(200, 200))
    uid = info["uid"]
    assert uid.startswith("image-200-")
    assert_no_change(opened, item)
    assert values_of(db, oid, item._p_serial) == [uid]
    assert Factory.calls == 0

    # A GET of the scale URL makes the scale and stores it.
    served = adapter(item).get_or_generate(uid)
    expected = scale_bytes(item.image, size_of(WIDTH, HEIGHT, box(200, 200)))
    assert served["data"].data == expected
    assert Factory.calls == 1
    assert_no_change(opened, item)

    # A scale that a page asks for by its parameters.
    scaled = adapter(item).scale(**box(100, 100))
    assert scaled["data"].data == scale_bytes(
        item.image, size_of(WIDTH, HEIGHT, box(100, 100))
    )
    assert Factory.calls == 2
    assert_no_change(opened, item)
    assert values_of(db, oid, item._p_serial) == sorted([uid, scaled["uid"]])

    # The stored values serve the next requests: nothing is made again.
    assert adapter(item).get_or_generate(uid)["data"].data == expected
    assert adapter(item).scale(**box(100, 100))["data"].data == scaled["data"].data
    assert adapter(item).pre_scale(**box(200, 200))["uid"] == uid
    assert Factory.calls == 2
    assert_no_change(opened, item)

    # The transaction commits nothing.
    opened.transaction_manager.commit()
    assert db.storage.lastTransaction() == before


@pytest.mark.usefixtures("plone_parts")
def test_a_scale_url_of_an_allowed_size_without_a_value_is_made(db, opened):
    oid = add_item(db)
    opened.transaction_manager.begin()
    item = opened.get(oid)
    # The uid that the metadata image_scales of the catalog gives for the
    # size preview, computed when nothing was stored yet.
    uid = adapter(item).hash_key(**box(400, 65536))
    assert values_of(db, oid, item._p_serial) == []
    # The view @@images gives the adapter no modification time for a uid.
    served = scales.ScaleStorage(item, None).get_or_generate(uid)
    assert served["data"].data == scale_bytes(
        item.image, size_of(WIDTH, HEIGHT, box(400, 65536))
    )
    assert values_of(db, oid, item._p_serial) == [uid]
    assert (
        scales.ScaleStorage(item, None).get_or_generate("image-17-" + "0" * 32) is None
    )
    assert_no_change(opened, item)


@pytest.mark.usefixtures("plone_parts")
def test_a_new_record_of_the_context_makes_the_old_scales_absent(db):
    oid = add_item(db)
    with db.transaction() as conn:
        item = conn.get(oid)
        old = adapter(item).scale(**box(200, 200))
        old_serial = item._p_serial
    old_bytes = old["data"].data
    assert values_of(db, oid, old_serial) == [old["uid"]]

    # A new image: a new record of the item.
    with db.transaction() as conn:
        conn.get(oid).image = Picture(b"second picture", UPLOAD + 60)
    with db.transaction() as conn:
        item = conn.get(oid)
        assert item._p_serial != old_serial
        # The new record has no value: the old scale is absent.
        assert values_of(db, oid, item._p_serial) == []
        assert list(adapter(item).keys()) == []
        assert (
            db.storage.derivation_get(
                oid, item._p_serial, scales.KIND, old["uid"].encode()
            )
            is None
        )
        # The same parameters give a new scale of the new image.
        new = adapter(item).scale(**box(200, 200))
        assert new["uid"] != old["uid"]
        assert new["data"].data == scale_bytes(
            item.image, size_of(WIDTH, HEIGHT, box(200, 200))
        )
        # The URL of the old scale still answers with the old bytes.
        assert adapter(item).get_or_generate(old["uid"])["data"].data == old_bytes
        assert_no_change(conn, item)


@pytest.mark.usefixtures("plone_parts")
def test_a_new_record_with_the_same_image_carries_the_scale(db):
    oid = add_item(db)
    with db.transaction() as conn:
        old = adapter(conn.get(oid)).scale(**box(200, 200))
    assert Factory.calls == 1
    # A new title: a new record of the item, with the same image.
    with db.transaction() as conn:
        conn.get(oid).title = "A new title"
    with db.transaction() as conn:
        item = conn.get(oid)
        assert values_of(db, oid, item._p_serial) == []
        again = adapter(item).scale(**box(200, 200))
        assert again["uid"] == old["uid"]
        assert again["data"].data == old["data"].data
        # The value of the older record is carried, and nothing is made.
        assert Factory.calls == 1
        assert values_of(db, oid, item._p_serial) == [old["uid"]]


@pytest.mark.usefixtures("plone_parts")
def test_an_object_that_the_transaction_changed_puts_nothing(db, opened):
    oid = add_item(db)
    opened.transaction_manager.begin()
    item = opened.get(oid)
    item.title = "Changed in this transaction"
    info = adapter(item).scale(**box(200, 200))
    assert info["data"].data == scale_bytes(
        item.image, size_of(WIDTH, HEIGHT, box(200, 200))
    )
    assert adapter(item).pre_scale(**box(100, 100))["data"] is None
    assert db.storage.derivation_list(oid, scales.KIND) == []


def test_a_storage_without_derivations_takes_the_stock_storage(tmp_path):
    from ZODB.DemoStorage import DemoStorage
    from ZODB.MappingStorage import MappingStorage

    base = zoe.Storage(str(tmp_path / "base"))
    try:
        for storage in (MappingStorage(), DemoStorage(base=base)):
            db = ZODB.DB(storage)
            try:
                oid = add_item(db)
                with db.transaction() as conn:
                    assert scales._record_of(conn.get(oid)) is None
            finally:
                db.close()
        # A context that is not persistent.
        assert scales._record_of(Picture(b"", UPLOAD)) is None
    finally:
        base.close()


@pytest.mark.usefixtures("plone_parts")
def test_a_fork_keeps_the_scales_as_derivations(db, tmp_path):
    oid = add_item(db)
    with db.transaction() as conn:
        old = adapter(conn.get(oid)).scale(**box(200, 200))
    assert Factory.calls == 1
    fork = db.storage.fork(str(tmp_path / "fork"), durable=False)
    forked = ZODB.DB(fork)
    try:
        with forked.transaction() as conn:
            item = conn.get(oid)
            record = scales._record_of(item)
            serial = item._p_serial
            assert record == (fork, oid, serial)
            # The scale of the base reads through the fork.
            again = adapter(item).scale(**box(200, 200))
            assert again["uid"] == old["uid"]
            assert again["data"].data == old["data"].data
            assert Factory.calls == 1
            # A new scale goes to the fork only.
            new = adapter(item).scale(**box(100, 100))
            assert Factory.calls == 2
        assert values_of(forked, oid, serial) == sorted([old["uid"], new["uid"]])
        assert values_of(db, oid, serial) == [old["uid"]]
        with db.transaction() as conn:
            item = conn.get(oid)
            assert scales._record_of(item) == (db.storage, oid, item._p_serial)
    finally:
        forked.close()


def test_the_value_of_a_scale_keeps_its_information():
    info = {
        "uid": "image-200-0123456789abcdef0123456789abcdef",
        "key": (("fieldname", "image"), ("height", 200), ("mode", "scale")),
        "modified": 1_700_000_000_250,
        "mimetype": "image/jpeg",
        "width": 200,
        "height": 133,
        "fieldname": "image",
    }
    without = scales._decode(scales._encode(info, None))
    assert without["data"] is None
    assert {key: without[key] for key in info} == info
    with_bytes = scales._decode(scales._encode(info, Scaled(b"\x00scale\xff")))
    assert with_bytes["data"].data == b"\x00scale\xff"
    assert with_bytes["data"].contentType == "image/jpeg"
    assert with_bytes["data"].getImageSize() == (200, 133)
    assert with_bytes["data"].getSize() == 7
    assert {key: with_bytes[key] for key in info} == info


# The parameters of the scales whose uids the test compares: the allowed
# sizes as the metadata image_scales gives them, the sizes of a tag, the
# high pixel density scales, a scale by name, and a field of another name.
PARAMETERS = [
    box(800, 65536),
    box(400, 65536),
    box(128, 128),
    box(1200, 800),
    {"fieldname": "image", "width": 400, "height": 400, "mode": "scale"},
    {"fieldname": "image", "width": 800, "height": 800, "mode": "scale", "quality": 66},
    {
        "fieldname": "image",
        "width": None,
        "height": None,
        "mode": "scale",
        "scale": "mini",
    },
    {
        "fieldname": "image",
        "width": 200,
        "height": 200,
        "mode": "cover",
        "scale": "mini",
    },
    {"fieldname": "lead", "width": 600, "height": 65536, "mode": "scale"},
    {"width": 64, "height": 64},
    {"fieldname": "image", "scale": "thumb", "modified": 12345},
]


@pytest.mark.parametrize("parameters", PARAMETERS)
@pytest.mark.parametrize("modified", [None, 1_700_000_000_250, 1_700_000_000_250.5])
def test_the_uid_of_a_scale_is_the_uid_of_stock_plone_scale(parameters, modified):
    try:
        from plone.scale.storage import AnnotationStorage
    except ImportError:
        pytest.skip(
            "plone.scale is not importable: the uid of a scale is not compared"
            " with the uid of stock plone.scale"
        )
    clock = None if modified is None else (lambda: modified)
    ours = scales.ScaleStorage(object(), clock).hash_key(**dict(parameters))
    stock = AnnotationStorage(object(), clock).hash_key(**dict(parameters))
    assert ours == stock


def test_the_uid_of_a_scale_names_its_field_and_its_width():
    clock = lambda: 1_700_000_000_250  # noqa: E731
    storage = scales.ScaleStorage(object(), clock)
    assert storage.hash_key(**box(400, 65536)).startswith("image-400-")
    assert storage.hash_key(fieldname="lead", scale="mini").startswith("lead-mini-")
    assert storage.hash_key(width=None, height=None).startswith("image-0-")
    # The modification time is part of the uid.
    later = scales.ScaleStorage(object(), lambda: 1_700_000_000_251)
    assert later.hash_key(**box(400, 65536)) != storage.hash_key(**box(400, 65536))


def application(db, folder="folder"):
    """Commit a Zope application with an empty folder `folder`."""
    with db.transaction() as conn:
        app = Application()
        conn.root()["Application"] = app
        app._setObject(folder, Folder(folder))


def import_contents(db, count, folder="folder"):
    """Add `count` `Content`s to the folder `folder` in one transaction, as
    an import does, and call the subscriber of the saves for the added and
    the modified event of each. Return the oid and the path of each object,
    in the order of the saves."""
    with db.transaction() as conn:
        container = conn.root()["Application"][folder]
        saved = []
        for number in range(count):
            name = f"item-{number}"
            picture = Picture(b"picture %d" % number, UPLOAD)
            container._setObject(name, Content(name, picture), set_owner=False)
            obj = container[name]
            scales.saved(obj, ObjectAddedEvent(obj))
            scales.saved(obj, ObjectModifiedEvent(obj))
            saved.append((obj._p_oid, "/".join(obj.getPhysicalPath())))
    return saved


def objects_of(payload):
    """Return the oid and the path of each object that the payload of a
    message names, as the specification gives it: for each object, the 8
    bytes of its oid, the length of its path in 4 bytes, big-endian, then
    the path in UTF-8."""
    objects = []
    start = 0
    while start < len(payload):
        length = int.from_bytes(payload[start + 8 : start + ENTRY], "big")
        path = payload[start + ENTRY : start + ENTRY + length]
        assert len(path) == length
        objects.append((payload[start : start + 8], path.decode("utf-8")))
        start += ENTRY + length
    return objects


def work(db):
    """Run the worker of `db` in the thread of the test, until a read of
    its consumer gives no message."""
    worker = scales._Worker(db, db)
    consumer = zoe.outbox.Consumer(db.storage, scales.TOPIC, scales.CONSUMER)
    try:
        while worker._turn(consumer):
            pass
    finally:
        worker.stop()


def allowed(item):
    """The uids of the scales of the allowed sizes of `item`, sorted."""
    return sorted(
        adapter(item).hash_key(**box(width, height)) for _, width, height in ALLOWED
    )


@pytest.mark.usefixtures("plone_parts", "image_fields")
def test_a_save_of_2500_images_in_one_transaction_commits_with_one_message(db):
    application(db)
    consumer = zoe.outbox.Consumer(db.storage, scales.TOPIC, b"test")
    consumer.subscribe()
    saved = import_contents(db, IMPORT)
    messages = consumer.read()
    assert [tid for tid, _index, _payload in messages] == [db.storage.lastTransaction()]
    [(_tid, _index, payload)] = messages
    assert len(payload) <= zoe.outbox.MAX_PAYLOAD
    # Each object once, with its path, in the order of the saves.
    assert objects_of(payload) == saved


@pytest.mark.usefixtures("plone_parts", "image_fields")
def test_the_worker_makes_the_scales_of_each_object_of_the_message(db):
    application(db)
    zoe.outbox.Consumer(db.storage, scales.TOPIC, scales.CONSUMER).subscribe()
    saved = import_contents(db, IMPORT)
    work(db)
    with db.transaction() as conn:
        for oid, _path in saved:
            item = conn.get(oid)
            assert values_of(db, oid, item._p_serial) == allowed(item)
    # The worker acknowledged the message.
    consumer = zoe.outbox.Consumer(db.storage, scales.TOPIC, scales.CONSUMER)
    assert consumer.read() == []


@pytest.mark.usefixtures("plone_parts", "image_fields")
def test_the_objects_past_the_bound_of_a_message_get_their_scales_at_a_get(db):
    application(db, LONG_FOLDER)
    zoe.outbox.Consumer(db.storage, scales.TOPIC, scales.CONSUMER).subscribe()
    consumer = zoe.outbox.Consumer(db.storage, scales.TOPIC, b"test")
    consumer.subscribe()
    saved = import_contents(db, OVER, LONG_FOLDER)

    # The transaction commits with one message, within the bound.
    [(tid, _index, payload)] = consumer.read()
    assert tid == db.storage.lastTransaction()
    assert len(payload) <= zoe.outbox.MAX_PAYLOAD
    # The message names the first objects. The next one would pass the
    # bound, so the subscriber left it out, and each object after it.
    named = objects_of(payload)
    assert named == saved[: len(named)]
    left = saved[len(named) :]
    assert named and left
    first_left = ENTRY + len(left[0][1].encode("utf-8"))
    assert len(payload) + first_left > zoe.outbox.MAX_PAYLOAD

    work(db)
    with db.transaction() as conn:
        for oid, _path in named:
            item = conn.get(oid)
            assert values_of(db, oid, item._p_serial) == allowed(item)
        for oid, _path in left:
            item = conn.get(oid)
            assert values_of(db, oid, item._p_serial) == []
            # The first GET of the scale URL of an allowed size makes it.
            uid = adapter(item).hash_key(**box(400, 65536))
            served = scales.ScaleStorage(item, None).get_or_generate(uid)
            assert served["data"].data == scale_bytes(
                item.image, size_of(WIDTH, HEIGHT, box(400, 65536))
            )
            assert values_of(db, oid, item._p_serial) == [uid]
            assert_no_change(conn, item)


@pytest.mark.usefixtures("plone_parts", "image_fields")
def test_a_save_in_a_later_hook_of_the_commit_is_left_out(db):
    application(db)
    consumer = zoe.outbox.Consumer(db.storage, scales.TOPIC, b"test")
    consumer.subscribe()

    with db.transaction() as conn:
        container = conn.root()["Application"]["folder"]

        def add(name):
            picture = Picture(name.encode(), UPLOAD)
            container._setObject(name, Content(name, picture), set_owner=False)
            scales.saved(container[name], ObjectAddedEvent(container[name]))

        add("first")
        conn.transaction_manager.get().addBeforeCommitHook(add, ("late",))

    [(_tid, _index, payload)] = consumer.read()
    assert [path for _oid, path in objects_of(payload)] == ["/folder/first"]


def test_a_payload_that_does_not_decode_gives_the_objects_before_it(caplog):
    oid = b"\x00" * 7 + b"\x01"
    good = oid + (5).to_bytes(4, "big") + b"/a/b1"
    # An object without the length of its path.
    bad = b"\x00" * 7 + b"\x02" + b"/a/b2"
    with caplog.at_level(logging.WARNING, logger="zoe.plone.scales"):
        assert scales._objects(good + bad) == [(oid, "/a/b1")]
        assert scales._objects(good[:-1]) == []
    assert "does not decode" in caplog.text


@pytest.mark.usefixtures("plone_parts", "image_fields")
def test_the_worker_acknowledges_a_message_that_does_not_decode(db):
    application(db)
    zoe.outbox.Consumer(db.storage, scales.TOPIC, scales.CONSUMER).subscribe()
    with db.transaction() as conn:
        zoe.outbox.put(conn, scales.TOPIC, b"\x00" * 7 + b"\x01/folder/item")
    work(db)
    consumer = zoe.outbox.Consumer(db.storage, scales.TOPIC, scales.CONSUMER)
    assert consumer.read() == []
