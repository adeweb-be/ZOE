"""Unit tests of `update_image_scales` of `zoe.plone.scales`, the last step
of the way back of the backend `scales`, without a Plone site (ADR 0064,
section 10).

Plone is not installed in the environment of these tests. The Zope
application of the store holds a site: a folder that is a local site of
zope.component, with a ZCatalog `portal_catalog` that has the column
`image_scales`. A content object names its scales as Plone does: with the
uid of plone.scale. The test gives the step the indexer of the column: it
calls the `pre_scale` of `Stock`, which keeps the uids on the object, as the
`AnnotationStorage` of plone.scale does in the annotation `plone.scale`. A
save with the backend keeps no uid.

The tests check:

- the URLs of the catalog answer 404 before the step, and answer after it;
- the step changes the column `image_scales` only, and no index;
- the step commits for each batch, a run after a stop goes on, and a run
  with nothing left writes nothing;
- a conflict runs the batch again, and keeps the changes of the caller;
- an object that is gone, or whose indexer fails, does not stop the step;
- the step refuses a process with the backend.
"""

import pytest
import transaction
import ZODB
from OFS.Application import Application
from OFS.Folder import Folder
from OFS.SimpleItem import SimpleItem
from persistent.mapping import PersistentMapping
from Testing.makerequest import makerequest
from ZODB.POSException import StorageSystemError
from zope.component import getGlobalSiteManager
from zope.component.interfaces import ISite
from zope.globalrequest import clearRequest, setRequest
from zope.interface import implementer

import zoe
from zoe.plone import scales

pytest.importorskip("Products.ZCatalog")

# The allowed sizes of the site: name -> (width, height).
SIZES = {"large": (800, 65536), "thumb": (128, 128)}
# The time of the upload of the pictures, in milliseconds since the epoch.
UPLOAD = 1_700_000_000_250


@implementer(ISite)
class Site(Folder):
    """A folder that is a local site and holds a catalog."""

    def getSiteManager(self):
        return getGlobalSiteManager()

    def setSiteManager(self, manager):
        raise NotImplementedError


class Content(SimpleItem):
    """A content object. `image` is the time of the upload of its image, or
    None without an image. `known` holds the uids of the stock storage."""

    def __init__(self, id, image):
        self.id = id
        self.title = "old"
        self.image = image
        self.known = PersistentMapping()

    def reindexObject(self, idxs=()):
        raise AssertionError("the step reindexes nothing")

    def image_scales(self):
        """The value of the column, as the indexer of Plone names it."""
        if self.image is None:
            return None
        found = {}
        for name, parameters in parameters_of_sizes().items():
            uid = Stock(self).hash_key(**parameters)
            found[name] = {"download": f"@@images/{uid}.png"}
        return PersistentMapping({"image": [{"scales": found}]})


class Stock:
    """The stock storage of the scales of an object: it serves a uid that
    the object holds."""

    def __init__(self, context):
        self.context = context

    def hash_key(self, **parameters):
        """The uid of a scale, which is the uid of plone.scale."""
        storage = scales.ScaleStorage(self.context, lambda: self.context.image)
        return storage.hash_key(**parameters)

    def pre_scale(self, **parameters):
        uid = self.hash_key(**parameters)
        if uid not in self.context.known:
            self.context.known[uid] = parameters

    def get_or_generate(self, uid):
        return self.context.known.get(uid)


def parameters_of_sizes():
    """The parameters of the scale of each allowed size, by its name."""
    return {
        name: scales._standard("image", width, height)
        for name, (width, height) in SIZES.items()
    }


@pytest.fixture
def indexer(monkeypatch):
    """Give the step the indexer of the column. Yield the list of the ids of
    the objects that it read, and the functions that it calls first, by the
    id of the object."""

    def image_scales_of(obj, catalog):
        calls.append(obj.getId())
        hook = hooks.get(obj.getId())
        if hook is not None:
            hook()
        for parameters in parameters_of_sizes().values():
            Stock(obj).pre_scale(**parameters)
        return obj.image_scales()

    calls = []
    hooks = {}
    monkeypatch.setattr(scales, "_image_scales_of", image_scales_of)
    return calls, hooks


@pytest.fixture
def db(tmp_path):
    db = ZODB.DB(zoe.Storage(str(tmp_path / "store")))
    yield db
    db.close()


@pytest.fixture
def site(db):
    """The site in a connection of the thread, with a request and an empty
    catalog. The catalog has the index `title` and the columns `title` and
    `image_scales`."""
    from Products.PluginIndexes.FieldIndex.FieldIndex import FieldIndex
    from Products.ZCatalog.ZCatalog import ZCatalog

    connection = db.open()
    connection.root()["Application"] = app = Application()
    app._setObject("site", Site("site"), set_owner=False)
    app["site"]._setObject(
        "portal_catalog", ZCatalog("portal_catalog"), set_owner=False
    )
    catalog = app["site"].portal_catalog._catalog
    catalog.addIndex("title", FieldIndex("title"))
    for column in ("title", scales.COLUMN):
        catalog.addColumn(column)
    transaction.commit()
    app = makerequest(app)
    setRequest(app.REQUEST)
    yield app["site"]
    clearRequest()
    transaction.abort()
    connection.close()


def save(site, *names, image=UPLOAD):
    """Save the objects `names` with the backend, and catalog them: the
    catalog names their scales, and no object holds a uid."""
    for name in names:
        site._setObject(name, Content(name, image), set_owner=False)
        site.portal_catalog.catalog_object(site[name], f"/site/{name}")
    transaction.commit()


def entry(site, name):
    """The catalog entry of the object `name`."""
    for brain in site.portal_catalog.getAllBrains():
        if brain.getPath() == f"/site/{name}":
            return brain
    raise AssertionError(f"no entry of {name}")


def answers(site, name):
    """Tell for each URL of the entry of `name` if the stock storage serves
    it: a URL that it does not serve answers 404."""
    [found] = entry(site, name).image_scales["image"]
    uids = [
        scale["download"].removeprefix("@@images/").removesuffix(".png")
        for scale in found["scales"].values()
    ]
    assert len(uids) == len(SIZES)
    stock = Stock(site[name])
    return [stock.get_or_generate(uid) is not None for uid in uids]


NAMES = ["one", "two", "three", "four", "five"]


def test_the_urls_of_the_catalog_answer_after_the_step(site, indexer):
    save(site, *NAMES)
    save(site, "plain", image=None)
    for name in NAMES:
        assert answers(site, name) == [False, False]
    assert scales.update_image_scales(site) == len(NAMES)
    transaction.begin()
    for name in NAMES:
        assert answers(site, name) == [True, True]
    # The step reads no object without scales in the catalog.
    calls, _hooks = indexer
    assert sorted(calls) == sorted(NAMES)


def test_the_step_changes_no_index_and_no_other_column(site, indexer):
    save(site, "one")
    before = entry(site, "one").image_scales
    # The object changes, and nothing catalogs it.
    site["one"].title = "new"
    site["one"].image = UPLOAD + 1000
    transaction.commit()
    assert scales.update_image_scales(site) == 1
    transaction.begin()
    found = entry(site, "one")
    assert found.image_scales != before
    assert found.image_scales == site["one"].image_scales()
    assert answers(site, "one") == [True, True]
    assert found.title == "old"
    assert len(site.portal_catalog.searchResults(title="old")) == 1
    assert len(site.portal_catalog.searchResults(title="new")) == 0


def test_a_run_after_a_stop_goes_on(db, site, indexer, monkeypatch):
    save(site, *NAMES)
    monkeypatch.setattr(scales, "BATCH", 2)
    calls, hooks = indexer
    seen = []

    def stop():
        raise StorageSystemError("stop")

    # The step reads the entries in the order of their rids.
    order = [brain.getPath().split("/")[-1] for brain in catalog_order(site)]
    for name in order:
        hooks[name] = lambda: seen.append(db.storage.lastTransaction())
    hooks[order[3]] = stop
    with pytest.raises(StorageSystemError):
        scales.update_image_scales(site)
    transaction.abort()
    assert calls == order[:4]
    # The first batch is committed, and the second one is not.
    assert [answers(site, name)[0] for name in order] == [True, True] + [False] * 3
    serials = [site[name].known._p_serial for name in order[:2]]

    seen.clear()
    hooks[order[3]] = hooks[order[2]]
    assert scales.update_image_scales(site) == len(NAMES)
    transaction.begin()
    assert all(all(answers(site, name)) for name in NAMES)
    # The second run writes nothing for the first batch, then commits the
    # second batch before it reads the third.
    assert [site[name].known._p_serial for name in order[:2]] == serials
    assert seen[0] == seen[1] == seen[2] == seen[3] < seen[4]

    last = db.storage.lastTransaction()
    assert scales.update_image_scales(site) == len(NAMES)
    assert db.storage.lastTransaction() == last


def catalog_order(site):
    """The entries of the catalog in the order of their rids."""
    return sorted(site.portal_catalog.getAllBrains(), key=lambda b: b.getRID())


def test_a_conflict_runs_the_batch_again(db, site, indexer):
    save(site, "one", "two")
    calls, hooks = indexer

    def visit():
        """Commit a scale of the object, as a GET of a visitor does."""
        del hooks["two"]
        assert "kept" not in site["two"].known
        with db.transaction() as connection:
            known = connection.root()["Application"]["site"]["two"].known
            known["kept"] = {}

    hooks["two"] = visit
    # The caller has a change that is not committed.
    site.title = "changed by the caller"
    assert scales.update_image_scales(site) == 2
    assert calls.count("two") == 2
    transaction.begin()
    assert answers(site, "one") == answers(site, "two") == [True, True]
    assert "kept" in site["two"].known
    assert site.title == "changed by the caller"


def test_an_object_that_is_gone_or_fails_does_not_stop_the_step(site, indexer, caplog):
    save(site, "gone", "broken", "good")
    site._delObject("gone")
    transaction.commit()
    _calls, hooks = indexer

    def fail():
        raise ValueError("the image is damaged")

    hooks["broken"] = fail
    with caplog.at_level("INFO", logger="zoe.plone.scales"):
        assert scales.update_image_scales(site) == 1
    transaction.begin()
    assert answers(site, "good") == [True, True]
    # The entries of the others stay, and the log names their paths.
    texts = [record.getMessage() for record in caplog.records]
    for name in ("gone", "broken"):
        assert entry(site, name).image_scales
        assert any(f"/site/{name} " in text for text in texts), texts


def test_the_step_refuses_a_process_with_the_backend(site, indexer, monkeypatch):
    save(site, "one")
    monkeypatch.setitem(scales._installed, "registry", None)
    with pytest.raises(RuntimeError, match="ZOE_PLONE_BACKENDS"):
        scales.update_image_scales(site)
    calls, _hooks = indexer
    assert calls == []
    assert answers(site, "one") == [False, False]
