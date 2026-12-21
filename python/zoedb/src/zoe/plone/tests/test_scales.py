"""Acceptance test of the backend `scales` of `zoe.plone` on a Plone site
(ADR 0064, section 10).

The site of `zoe.plone.testing.ZOE_SITE` is in a `zoe.Storage`, and the
site of `ZOE_SERVE_SITE` is in the store of a `zoe serve`, through the
native client. The layers of this module install the backend on each,
register the mark of the writes-on-GET report (`zoe.plone.report`), open
the database as Zope does (`IDatabaseOpenedWithRoot`), and give the
database to the publisher of plone.testing. Each test adds a folder with
three Images and a News Item with a lead image, each with a synthetic
picture.

The test checks, on both sites:

- after a first render of each page, which writes no scale, the GET of
  each page with image tags, the HEAD and the GET of each scale that the
  metadata `image_scales` of the catalog names, and the GET of each scale
  that the pages name commit no transaction with a record; through
  `zoe serve`, the counter `zoe_writes_on_get_total` of `GET /metrics`
  does not rise;
- the uid of each scale is the uid of stock plone.scale for its
  parameters, and its bytes are the bytes that the stock
  `AnnotationStorage` makes;
- after an edit of an image, the URL of the old scale still answers with
  the old bytes, and the tag of the page names a new scale, of the new
  image;
- after a save, the worker makes the scale of each allowed size;
- `uninstall()` gives the stock adapter back, and the scales still serve;
- after `uninstall()`, the stock storage knows no scale that the metadata
  `image_scales` names, and `update_image_scales` makes the URL of each one
  answer.

`just plone zoe backends -t test_scales` runs this module.
"""

import contextlib
import functools
import io
import itertools
import re
import time
import unittest
import urllib.request

import transaction
from PIL import Image
from plone.app.testing import SITE_OWNER_NAME, SITE_OWNER_PASSWORD
from plone.dexterity.utils import createContentInContainer
from plone.namedfile.file import NamedBlobImage
from plone.scale.storage import AnnotationStorage, IImageScaleStorage
from plone.testing import Layer
from plone.testing import zope as zope_testing
from plone.testing.zope import Browser
from Testing.makerequest import makerequest
from ZODB.utils import get_pickle_metadata, p64, u64
from zope.component import getMultiAdapter
from zope.component.hooks import getSite, setSite
from zope.event import notify
from zope.globalrequest import getRequest, setRequest
from zope.lifecycleevent import ObjectModifiedEvent
from zope.processlifetime import DatabaseOpenedWithRoot

from zoe.plone import scales
from zoe.plone import testing as zoe_testing

# The Images of a folder: (id, width, height, format).
PICTURES = [
    ("picture-1", 1600, 1000, "JPEG"),
    ("picture-2", 900, 600, "PNG"),
    ("picture-3", 300, 200, "JPEG"),
]
# The News Item of a folder and its lead image.
NEWS = ("news", 1200, 800, "JPEG")
# The views of a folder that the test renders, beside its default view.
FOLDER_VIEWS = ("album_view", "summary_view")
# The classes of the records that stock plone.scale writes for a scale.
SCALE_CLASSES = {
    "plone.scale.storage.ScalesDict",
    "plone.namedfile.file.NamedBlobImage",
    "plone.namedfile.file.NamedImage",
    "ZODB.blob.Blob",
}
# The longest wait for the worker, in seconds.
WORKER_WAIT = 120
# A URL of a scale.
SCALE_URL = re.compile(r"http://nohost/[^\s\"'<>,]*/@@images/[^\s\"'<>,]+")
# The source of an image tag.
SOURCE = re.compile(r"src=\"(http://nohost/[^\"]*/@@images/[^\"]+)\"")
# A line of the counter of the writes-on-GET report.
COUNTER = re.compile(r"^zoe_writes_on_get_total\{[^}]*\} (\S+)$", re.MULTILINE)

_folders = itertools.count(1)


def picture(width, height, kind, shift=0):
    """Return the bytes of a synthetic picture of `width` by `height` in
    the format `kind`. Another `shift` gives another picture."""
    ramp = Image.linear_gradient("L")
    channels = [
        ramp.rotate(90 * ((number + shift) % 4)).resize((width, height))
        for number in range(3)
    ]
    out = io.BytesIO()
    Image.merge("RGB", channels).save(out, kind)
    return out.getvalue()


def image(width, height, kind, name, shift=0):
    """Return a `NamedBlobImage` of a synthetic picture."""
    return NamedBlobImage(
        picture(width, height, kind, shift), filename=f"{name}.{kind.lower()}"
    )


@contextlib.contextmanager
def in_site(db, commit=True):
    """Yield the site `plone` of `db` on a connection of this thread, with a
    request and the site owner logged in. At the end, commit the
    transaction when `commit` is true, else abort it."""
    connection = db.open()
    site, request = getSite(), getRequest()
    try:
        app = makerequest(connection.root()["Application"])
        setRequest(app.REQUEST)
        zope_testing.login(app["acl_users"], SITE_OWNER_NAME)
        portal = app["plone"]
        setSite(portal)
        yield portal
        if commit:
            transaction.commit()
    finally:
        transaction.abort()
        zope_testing.logout()
        setSite(site)
        setRequest(request)
        connection.close()


def records_after(storage, tid):
    """Return the records that `storage` committed after `tid`, as a list
    of `(oid, class)` pairs, in the order of the transactions."""
    found = []
    for record in storage.iterator(p64(u64(tid) + 1)):
        for data in record:
            module, name = get_pickle_metadata(data.data)
            found.append((u64(data.oid), f"{module}.{name}"))
    return found


def value_of(obj, uid):
    """Return the value of the scale `uid` of the current record of `obj`,
    or None."""
    storage, oid, serial = scales._record_of(obj)
    return storage.derivation_get(oid, serial, scales.KIND, uid.encode())


def has_bytes(value):
    """Tell if the value of a scale holds the bytes of the scale."""
    return value is not None and scales._header(value)[1] < len(value)


def clock_of(obj, fieldname):
    """Return the modification time of a field as the view `@@images`
    gives it to plone.scale."""
    return functools.partial(obj.unrestrictedTraverse("@@images").modified, fieldname)


class ScalesSite(Layer):
    """The backend `scales` on the site of the base layer. The publisher
    of plone.testing opens the database of the site."""

    def setUp(self):
        from zope.component import getGlobalSiteManager
        from ZPublisher.interfaces import IPubStart

        from zoe.plone import report

        self.own = not scales.installed()
        scales.install()
        getGlobalSiteManager().registerHandler(report.request_started, (IPubStart,))
        db = self["zoeDB"]
        self["zodbDB"] = db
        notify(DatabaseOpenedWithRoot(db))

    def tearDown(self):
        from zope.component import getGlobalSiteManager
        from ZPublisher.interfaces import IPubStart

        from zoe.plone import report

        getGlobalSiteManager().unregisterHandler(report.request_started, (IPubStart,))
        del self["zodbDB"]
        if self.own:
            scales.uninstall()


SCALES_SITE = ScalesSite(bases=(zoe_testing.ZOE_SITE,), name="ScalesSite")
SCALES_SERVE_SITE = ScalesSite(
    bases=(zoe_testing.ZOE_SERVE_SITE,), name="ScalesServeSite"
)


class TheScales:
    """The tests of both sites."""

    layer = None
    # A failure shows each record and each URL.
    maxDiff = None

    def setUp(self):
        self.db = self.layer["zoeDB"]
        self.storage = self.db.storage
        connection = self.db.open()
        self.addCleanup(connection.close)
        self.addCleanup(transaction.abort)
        self.app = connection.root()["Application"]
        self.folder = f"folder-{next(_folders)}"
        with in_site(self.db) as portal:
            folder = createContentInContainer(
                portal, "Folder", id=self.folder, title="A folder"
            )
            for name, width, height, kind in PICTURES:
                createContentInContainer(
                    folder,
                    "Image",
                    id=name,
                    title="A picture",
                    image=image(width, height, kind, name),
                )
            name, width, height, kind = NEWS
            createContentInContainer(
                folder,
                "News Item",
                id=name,
                title="A news item",
                image=image(width, height, kind, name),
            )
        self.base = f"http://nohost/plone/{self.folder}"
        self.browser = self.new_browser()

    def new_browser(self):
        browser = Browser(self.app)
        browser.handleErrors = False
        browser.addHeader(
            "Authorization", f"Basic {SITE_OWNER_NAME}:{SITE_OWNER_PASSWORD}"
        )
        return browser

    def pages(self):
        """Return the URLs of the pages with image tags."""
        pages = [self.base] + [f"{self.base}/{view}" for view in FOLDER_VIEWS]
        # The default view of an Image gives its file, not a page.
        pages += [f"{self.base}/{name}/view" for name, *_ in PICTURES]
        pages.append(f"{self.base}/{NEWS[0]}")
        return pages

    def text(self):
        """Return the body of the last reply as text."""
        body = self.browser.contents
        return body.decode() if isinstance(body, bytes) else body

    def get(self, url):
        """GET `url`, and return the bytes of the reply."""
        self.browser.open(url)
        body = self.browser.contents
        return body if isinstance(body, bytes) else body.encode()

    def head(self, url):
        """HEAD `url`, and return the status of the reply."""
        reply = self.browser.testapp.head(
            url,
            headers={"Authorization": f"Basic {SITE_OWNER_NAME}:{SITE_OWNER_PASSWORD}"},
        )
        return reply.status_int

    def scale_urls(self, html):
        """Return the URLs of the scales of the objects of the folder of
        the test that `html` names."""
        return {
            url for url in SCALE_URL.findall(html) if url.startswith(self.base + "/")
        }

    def source(self, page, name):
        """Return the URL of the first image tag of the object `name` of the
        folder in `page`."""
        self.browser.open(page)
        for url in SOURCE.findall(self.text()):
            if url.startswith(f"{self.base}/{name}/@@images/"):
                return url
        self.fail(f"no image tag of {name} in {page}")

    def metadata_urls(self):
        """Return the URLs of the scales that the metadata `image_scales` of
        the catalog names for the objects of the folder."""
        urls = set()
        with in_site(self.db, commit=False) as portal:
            catalog = portal.portal_catalog
            for brain in catalog.unrestrictedSearchResults(
                path=f"/plone/{self.folder}"
            ):
                for entries in (brain.image_scales or {}).values():
                    for entry in entries:
                        urls.add(f"{brain.getURL()}/{entry['download']}")
                        for scale in entry["scales"].values():
                            urls.add(f"{brain.getURL()}/{scale['download']}")
        return urls

    def writes_on_get(self):
        """Return the sum of the counter `zoe_writes_on_get_total` of the
        server, or None in process."""
        server = self.layer.get("zoeServer")
        if server is None:
            return None
        with urllib.request.urlopen(
            f"http://{server.admin}/metrics", timeout=30
        ) as reply:
            text = reply.read().decode()
        return sum(float(value) for value in COUNTER.findall(text))

    def check_stock(self, url, served):
        """Check that the uid of the scale at `url` is the uid of stock
        plone.scale for its parameters, and that `served` holds the bytes
        that stock plone.scale makes for them. A URL that names a field and
        a scale, not a uid, is not checked."""
        path, name = url.split("/@@images/")
        uid = name.rsplit(".", 1)[0]
        if "-" not in uid:
            return
        with in_site(self.db, commit=False) as portal:
            obj = portal.unrestrictedTraverse(path.removeprefix("http://nohost/plone/"))
            value = value_of(obj, uid)
            self.assertIsNotNone(value, f"no value of {url}")
            parameters = dict(scales._header(value)[0]["key"])
            clock = clock_of(obj, parameters.get("fieldname", "image"))
            stock = AnnotationStorage(obj, clock)
            self.assertEqual(stock.hash_key(**dict(parameters)), uid, url)
            # The copy of `hash_key` for a process without plone.scale.
            copy = scales._Annotations.hash_key(stock, **dict(parameters))
            self.assertEqual(copy, uid, url)
            made = stock.scale(**dict(parameters))
            self.assertEqual(served, bytes(made["data"].data), url)

    def test_a_get_writes_no_record(self):
        pages = self.pages()
        before = self.storage.lastTransaction()
        for page in pages:
            self.browser.open(page)
        written = {name for _oid, name in records_after(self.storage, before)}
        self.assertFalse(written & SCALE_CLASSES, sorted(written))

        before = self.storage.lastTransaction()
        counted = self.writes_on_get()
        named = self.metadata_urls()
        self.assertTrue(named)
        for url in sorted(named):
            self.assertEqual(self.head(url), 200, url)
        urls = set(named)
        for page in pages:
            self.browser.open(page)
            urls |= self.scale_urls(self.text())
        served = {url: self.get(url) for url in sorted(urls)}
        self.assertEqual(records_after(self.storage, before), [])
        self.assertEqual(self.writes_on_get(), counted)
        for url, data in sorted(served.items()):
            self.check_stock(url, data)

    def test_an_edit_keeps_the_old_scale_and_names_a_new_one(self):
        name, width, height, kind = PICTURES[0]
        page = f"{self.base}/{name}/view"
        old_url = self.source(page, name)
        old = self.get(old_url)
        with in_site(self.db) as portal:
            obj = portal[self.folder][name]
            obj.image = image(width, height, kind, name, shift=1)
            notify(ObjectModifiedEvent(obj))
            obj.reindexObject()
        self.assertEqual(self.get(old_url), old)
        new_url = self.source(page, name)
        self.assertNotEqual(new_url, old_url)
        new = self.get(new_url)
        self.assertNotEqual(new, old)
        self.check_stock(new_url, new)

    def missing(self, name):
        """Return the uids of the allowed sizes of the object `name` of the
        folder whose scale its current record lacks."""
        missing = set()
        with in_site(self.db, commit=False) as portal:
            obj = portal[self.folder][name]
            clock = clock_of(obj, "image")
            stock = AnnotationStorage(obj, clock)
            width = obj.image.getImageSize()[0]
            for _size, scale_width, scale_height in scales._allowed_sizes():
                if scale_width > width:
                    continue
                parameters = scales._standard("image", scale_width, scale_height)
                uid = stock.hash_key(**parameters)
                if not has_bytes(value_of(obj, uid)):
                    missing.add(uid)
        return missing

    def test_the_worker_makes_the_scales_of_a_save(self):
        name, width, height, kind = "picture-4", 1600, 1000, "JPEG"
        with in_site(self.db) as portal:
            createContentInContainer(
                portal[self.folder],
                "Image",
                id=name,
                title="A new picture",
                image=image(width, height, kind, name, shift=2),
            )
        deadline = time.monotonic() + WORKER_WAIT
        while missing := self.missing(name):
            if time.monotonic() > deadline:
                self.fail(f"the worker made no scale of {sorted(missing)}")
            time.sleep(0.2)

    def test_uninstall_gives_the_stock_storage_back(self):
        if not self.layer.own:
            self.skipTest("the backend was installed before the layer")
        name = PICTURES[0][0]
        page = f"{self.base}/{name}/view"
        url = self.source(page, name)
        data = self.get(url)
        scales.uninstall()
        try:
            with in_site(self.db, commit=False) as portal:
                obj = portal[self.folder][name]
                adapter = getMultiAdapter((obj, None), IImageScaleStorage)
                self.assertIs(type(adapter), AnnotationStorage)
            self.assertEqual(scales._workers, {})
            self.assertEqual(self.source(page, name), url)
            self.assertEqual(self.get(url), data)
        finally:
            scales.install()
            notify(DatabaseOpenedWithRoot(self.db))

    def test_the_urls_of_the_catalog_answer_after_the_way_back(self):
        if not self.layer.own:
            self.skipTest("the backend was installed before the layer")
        urls = self.metadata_urls()
        self.assertTrue(urls)
        scales.uninstall()
        try:
            with in_site(self.db, commit=False) as portal:
                for url in sorted(urls):
                    path, name = url.split("/@@images/")
                    obj = portal.unrestrictedTraverse(
                        path.removeprefix("http://nohost/plone/")
                    )
                    storage = getMultiAdapter((obj, None), IImageScaleStorage)
                    uid = name.rsplit(".", 1)[0]
                    self.assertIsNone(storage.get_or_generate(uid), url)
            with in_site(self.db) as portal:
                self.assertGreaterEqual(
                    scales.update_image_scales(portal), len(PICTURES) + 1
                )
            self.assertEqual(self.metadata_urls(), urls)
            for url in sorted(urls):
                self.assertTrue(self.get(url), url)
        finally:
            scales.install()
            notify(DatabaseOpenedWithRoot(self.db))


class TestTheScalesInProcess(TheScales, unittest.TestCase):
    layer = SCALES_SITE


class TestTheScalesThroughZoeServe(TheScales, unittest.TestCase):
    layer = SCALES_SERVE_SITE
