"""Acceptance tests of the vectors of a Plone site and of `@search` with
`mode` and `return` (ADR 0073, section 8).

The tests run on `ZOE_VECTORS_SITE`: a Plone site in a `zoe.Storage` of its
own with the stub provider, the backend `catalog`, the profile
`zoe.plone:text`, plone.restapi, the profile `zoe.plone:vectors` and the
policy `VECTORS_POLICY`. The site holds Documents: three published
(`open-*`), one private (`closed`), one private with the local role Reader
of the member `reader` (`shared`), and one published whose expiration date
is past (`expired`). Each hidden Document holds a word of its own. The
member `member` has no local role. The tests check:

- the profile writes the policy and adds the browser layer, so `@search`
  for a request with the layer is the service of `zoe.plone.vectors`, and
  for a request without it, the stock service;
- a request with neither `mode` nor `return` gets the stock response;
- `@search` in each mode, as Anonymous, as `member` and as `reader`,
  gives only what `searchResults` gives that user, in the order of the
  mode: `bm25` in the order of `searchResults`, `vector` by score, `hybrid`
  in the order of the fusion by reciprocal rank of the hits of `bm25` and
  of `vector`; `score` only in the mode `vector`; `pending` 0 in the modes
  `vector` and `hybrid`;
- with `return=passages`, each item gets 1 to 3 passages, each a slice of
  the text that `SearchableText` indexes for it, with a score in the modes
  `vector` and `hybrid` and none in the mode `bm25`;
- a bad `mode`, a bad `return`, and the modes `vector` and `hybrid`
  without a text are `BadRequest`;
- on the Python path, the mode `vector` answers 503 with a fixed text, and
  the mode `hybrid` gives the stock hits with `degraded`;
- the profile `zoe.plone:vectors-uninstall` removes the policy and the
  browser layer, and the follower stops and drops the vectors of the
  catalog.

`just plone zoe backends -t test_vectors` runs these tests.
"""

import collections
import contextlib
import json
import logging
import time
import types
import unittest
from unittest import mock
from urllib.parse import urlencode

import transaction
from plone.app.testing import SITE_OWNER_NAME, login, logout
from plone.browserlayer.layer import mark_layer
from plone.browserlayer.utils import registered_layers
from plone.indexer.interfaces import IIndexableObject
from plone.restapi.services.search.get import SearchGet as StockSearchGet
from plone.testing import zope as zope_testing
from Testing.makerequest import makerequest
from zExceptions import BadRequest
from zope.component import getMultiAdapter
from zope.component.hooks import getSite, setSite
from zope.globalrequest import clearRequest, getRequest, setRequest

from zoe.plone import catalog, vectors
from zoe.plone import testing as zoe_testing
from zoe.plone.tests.test_catalog_mirror import key_of, wait_ready
from zoe.plone.tests.test_zoe_text_index import wait_text

# The longest wait for the follower, in seconds.
TIMEOUT = 60

# The model of the stub provider of the store of the layer.
MODEL = "stub-8"

# The text of the queries.
TEXT = "kalo"

# The Documents: their states and their descriptions.
DOCUMENTS = {
    "open-one": ("published", "Kalo mite ruso. The first open page holds plain words."),
    "open-two": (
        "published",
        "Kalo tavo pelo. The second open page holds other words.",
    ),
    "open-three": (
        "published",
        "Mite ruso tavo. The third open page has no first word.",
    ),
    "closed": ("private", "Kalo mite zento. The closed page holds the word zento."),
    "shared": ("private", "Kalo mite quiro. The shared page holds the word quiro."),
    "expired": ("published", "Kalo mite varno. The expired page holds the word varno."),
}

# The word of each hidden Document.
HIDDEN = {"closed": "zento", "shared": "quiro", "expired": "varno"}

# The users of the searches: None is Anonymous.
USERS = (None, "member", "reader")


def make_content(site):
    """Add the members and the Documents, once."""
    from DateTime import DateTime

    users = site.acl_users
    for name in ("member", "reader"):
        if users.getUserById(name) is None:
            users.userFolderAddUser(name, f"secret-{name}", ["Member"], [])
    workflow = site.portal_workflow
    for oid, (state, description) in DOCUMENTS.items():
        if oid in site.objectIds():
            continue
        site.invokeFactory(
            "Document", oid, title=oid.replace("-", " "), description=description
        )
        document = site[oid]
        if state == "published":
            workflow.doActionFor(document, "publish")
        if oid == "expired":
            document.setExpirationDate(DateTime() - 10)
            document.reindexObject()
        if oid == "shared":
            document.manage_setLocalRoles("reader", ["Reader"])
            document.reindexObjectSecurity()


@contextlib.contextmanager
def opened(db):
    """Open a connection of `db`, log in as the site owner, make the site
    the current site and its request the current request. Yield the site.
    At the end, abort the transaction."""
    old = getSite()
    request = getRequest()
    connection = db.open()
    try:
        app = makerequest(connection.root()["Application"])
        setRequest(app.REQUEST)
        zope_testing.login(app["acl_users"], SITE_OWNER_NAME)
        site = app["plone"]
        setSite(site)
        yield site
    finally:
        transaction.abort()
        zope_testing.logout()
        clearRequest()
        connection.close()
        setSite(old)
        if request is not None:
            setRequest(request)


def as_user(site, name):
    """Search as the member `name`, or as Anonymous for None."""
    if name is None:
        logout()
    else:
        login(site, name)


def service(site, form, layer=True):
    """The service `@search` of the request of `site` for `form`. With
    `layer`, the request gets the browser layers of the site first, as
    plone.browserlayer gives them at the traversal."""
    request = site.REQUEST
    request.form.clear()
    request.form.update(form)
    request.other["ACTUAL_URL"] = site.absolute_url() + "/@search"
    request.environ["QUERY_STRING"] = urlencode(form, doseq=True)
    if layer:
        mark_layer(site, types.SimpleNamespace(request=request))
    # plone.rest registers the service `@search` of the method GET and the
    # media type application/json under this name.
    return getMultiAdapter((site, request), name="GET_application_json_@search")


def search(site, **form):
    """The response of `@search` for `form`, with the browser layers of the
    site."""
    return service(site, form).reply()


def path_of(site):
    return "/".join(site.getPhysicalPath())


def ids(items):
    """The ids of the items of a response."""
    return [item["@id"].rsplit("/", 1)[1] for item in items]


def catalogued(site, **query):
    """The ids of the Documents of `searchResults` for `query`, in its
    order, as the current user."""
    found = site.portal_catalog.searchResults(
        portal_type="Document", path=path_of(site), **query
    )
    return [brain.getId for brain in found]


def rids_of(site):
    """The rid of the URL of each Document."""
    found = site.portal_catalog.unrestrictedSearchResults(portal_type="Document")
    return {brain.getURL(): brain.getRID() for brain in found}


def fused(text, vector, constant=60):
    """The rids of the fusion by reciprocal rank of the rid lists `text` and
    `vector`, by the fused score, then rid descending (ADR 0073, section
    7)."""
    sums = collections.defaultdict(float)
    for ranked in (text, vector):
        for rank, rid in enumerate(ranked, 1):
            sums[rid] += 1.0 / (constant + rank)
    return sorted(sums, key=lambda rid: (-sums[rid], -rid))


def followed(storage, key, tid):
    """Wait until the follower of the model of the stub for the catalog
    `key` is at `tid`, with nothing behind it."""
    deadline = time.monotonic() + TIMEOUT
    while True:
        found = storage._catalog_counts()["vectors"]["catalogs"].get(key)
        lane = None if found is None else found["models"].get(MODEL)
        if (
            lane is not None
            and lane["position"] is not None
            and lane["position"] >= tid
            and lane["zoe_vectors_lag_tids"] == 0
        ):
            return lane
        assert time.monotonic() < deadline, found
        time.sleep(0.05)


class VectorTests(unittest.TestCase):
    layer = zoe_testing.ZOE_VECTORS_SITE
    maxDiff = None

    def setUp(self):
        self.db = self.layer["zoeDB"]
        self.storage = self.layer["zoeStorage"]
        with opened(self.db) as site:
            make_content(site)
            transaction.commit()
            self.key = key_of(site)
        tid = self.storage.lastTransaction()
        wait_ready(self.storage, self.key)
        wait_text(self.storage, self.key)
        followed(self.storage, self.key, tid)


class TestTheProfile(VectorTests):
    def test_the_profile_writes_the_policy_and_adds_the_layer(self):
        value = self.storage.kv_get("durable", vectors.NAMESPACE, self.key)
        self.assertEqual(json.loads(value)["models"], [MODEL])
        with opened(self.db) as site:
            self.assertIn(vectors.IVectorsLayer, registered_layers())
            stock = service(site, {}, layer=False)
            self.assertNotIsInstance(stock, vectors.SearchGet)
            self.assertIsInstance(stock, StockSearchGet)
            self.assertIsInstance(service(site, {}), vectors.SearchGet)

    def test_a_request_without_mode_or_return_gets_the_stock_response(self):
        form = {"SearchableText": TEXT, "portal_type": "Document"}
        with opened(self.db) as site:
            as_user(site, None)
            stock = service(site, form, layer=False).reply()
            ours = service(site, form)
            self.assertIsInstance(ours, vectors.SearchGet)
            response = ours.reply()
        self.assertEqual(response, stock)
        self.assertNotIn("mode", response)
        self.assertNotIn("pending", response)


class TestTheModes(VectorTests):
    def test_each_mode_gives_what_search_results_gives_the_user(self):
        with opened(self.db) as site:
            rids = rids_of(site)
            for user in USERS:
                as_user(site, user)
                allowed = catalogued(site)
                matched = catalogued(site, SearchableText=TEXT)
                expected = {"open-one", "open-two", "open-three"}
                if user == "reader":
                    expected.add("shared")
                self.assertEqual(set(allowed), expected, user)

                form = {"SearchableText": TEXT, "portal_type": "Document"}
                bm25 = search(site, mode="bm25", **form)
                self.assertEqual(ids(bm25["items"]), matched, user)
                self.assertEqual(bm25["items_total"], len(matched))
                self.assertEqual(bm25["mode"], "bm25")
                self.assertIsNone(bm25["pending"])
                self.assertNotIn("degraded", bm25)

                vector = search(site, mode="vector", **form)
                self.assertEqual(sorted(ids(vector["items"])), sorted(allowed), user)
                self.assertEqual(vector["items_total"], len(allowed))
                self.assertEqual(vector["mode"], "vector")
                self.assertEqual(vector["pending"], 0)
                self.assertNotIn("degraded", vector)
                scores = [item["score"] for item in vector["items"]]
                self.assertTrue(all(isinstance(s, int) for s in scores), scores)
                self.assertEqual(scores, sorted(scores, reverse=True))

                hybrid = search(site, mode="hybrid", **form)
                self.assertEqual(hybrid["mode"], "hybrid")
                self.assertEqual(hybrid["pending"], 0)
                self.assertNotIn("degraded", hybrid)
                order = fused(
                    [rids[item["@id"]] for item in bm25["items"]],
                    [rids[item["@id"]] for item in vector["items"]],
                )
                self.assertEqual(
                    [rids[item["@id"]] for item in hybrid["items"]], order, user
                )
                self.assertTrue(set(ids(hybrid["items"])) <= set(allowed))
                for response in (bm25, hybrid):
                    for item in response["items"]:
                        self.assertNotIn("score", item)
                        self.assertNotIn("passages", item)

    def test_the_passages_are_slices_of_the_texts_of_the_hits(self):
        with opened(self.db) as site:
            texts = {
                oid: getMultiAdapter(
                    (site[oid], site.portal_catalog), IIndexableObject
                ).SearchableText
                for oid in DOCUMENTS
            }
            for user in USERS:
                as_user(site, user)
                form = {"SearchableText": TEXT, "portal_type": "Document"}
                for mode in vectors.MODES:
                    plain = search(site, mode=mode, **form)
                    found = search(site, mode=mode, **{"return": "passages"}, **form)
                    self.assertEqual(ids(found["items"]), ids(plain["items"]))
                    for oid, item in zip(
                        ids(found["items"]), found["items"], strict=True
                    ):
                        self.assertEqual("score" in item, mode == "vector")
                        passages = item["passages"]
                        self.assertTrue(1 <= len(passages) <= 3, (mode, passages))
                        text = texts[oid].encode()
                        for passage in passages:
                            self.assertEqual(passage["index"], "SearchableText")
                            self.assertEqual(
                                text[passage["start"] : passage["end"]].decode(),
                                passage["text"],
                            )
                            self.assertEqual("score" in passage, mode != "bm25")
                            for name, word in HIDDEN.items():
                                if name != oid:
                                    self.assertNotIn(word, passage["text"].lower())

    def test_bad_parameters_are_bad_requests(self):
        with opened(self.db) as site:
            as_user(site, None)
            for form in (
                {"mode": "other", "SearchableText": TEXT},
                {"mode": "vector", "return": "other", "SearchableText": TEXT},
                {"mode": "vector"},
                {"mode": "hybrid", "SearchableText": "*"},
                {"mode": "vector", "SearchableText": "()"},
            ):
                with self.assertRaises(BadRequest, msg=form):
                    search(site, **form)

    def test_the_python_path_fails_the_mode_vector_and_degrades_hybrid(self):
        form = {"SearchableText": TEXT, "portal_type": "Document"}
        with opened(self.db) as site:
            as_user(site, None)
            matched = catalogued(site, SearchableText=TEXT)
            with mock.patch.object(
                catalog, "_native", return_value=(None, "unsupported", None)
            ):
                with self.assertLogs("zoe.plone.vectors", logging.WARNING):
                    failed = search(site, mode="vector", **form)
                self.assertEqual(site.REQUEST.response.getStatus(), 503)
                self.assertEqual(failed["error"]["type"], "ServiceUnavailable")
                self.assertEqual(
                    failed["error"]["message"], vectors._FAILURES["unsupported"]
                )
                site.REQUEST.response.setStatus(200)
                hybrid = search(site, mode="hybrid", **form)
        self.assertEqual(hybrid["degraded"], "unsupported")
        self.assertEqual(ids(hybrid["items"]), matched)
        self.assertIsNone(hybrid["pending"])


class TestTheStepBack(VectorTests):
    def test_the_step_back_stops_the_follower_and_drops_the_vectors(self):
        line = f"the catalog {int.from_bytes(self.key, 'big'):#018x} has no policy"
        with self.assertLogs("zoe.vectors", logging.INFO) as logs:
            with opened(self.db) as site:
                site.portal_setup.runAllImportStepsFromProfile(
                    "profile-zoe.plone:vectors-uninstall"
                )
                transaction.commit()
                self.assertNotIn(vectors.IVectorsLayer, registered_layers())
                stock = service(site, {"mode": "vector", "SearchableText": TEXT})
                self.assertNotIsInstance(stock, vectors.SearchGet)
            self.assertIsNone(
                self.storage.kv_get("durable", vectors.NAMESPACE, self.key)
            )
            deadline = time.monotonic() + TIMEOUT
            while True:
                counts = self.storage._catalog_counts()["vectors"]
                messages = [record.getMessage() for record in logs.records]
                if self.key not in counts["catalogs"] and any(
                    line in m and "the follower removed" in m for m in messages
                ):
                    break
                self.assertLess(time.monotonic(), deadline, (counts, messages))
                time.sleep(0.05)
        # The profile turns the vectors on again for the other tests.
        with opened(self.db) as site:
            site.portal_setup.runAllImportStepsFromProfile("profile-zoe.plone:vectors")
            policy = vectors.policy_of(json.dumps(zoe_testing.VECTORS_POLICY))
            vectors._install(site.portal_catalog, policy)
            transaction.commit()
        followed(self.storage, self.key, self.storage.lastTransaction())
