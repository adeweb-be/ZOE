"""The vectors of a Plone site: the profile `zoe.plone:vectors` and `@search`
with the modes and the passages (ADR 0073, section 8).

The policy. The profile `zoe.plone:vectors` turns retrieval on for a site.
Its import step `zoe.plone.vectors` reads the file `zoe-vectors.json` of the
profile that a site imports: the policy of the vectors of `portal_catalog`
(ADR 0071, section 2). It writes the policy, with the defaults filled in,
to the durable namespace `zoe.vectors`, under the 8 bytes of the oid of the
`Catalog` object, in the transaction of the step. The follower of the
vectors of the store then embeds the texts of the catalog. The keys of a
policy:

- `models`: 1 to 4 model ids, each 1 to 200 bytes of UTF-8; necessary. The
  first one answers the queries. Each id is the `embed-model` of the
  provider of the store.
- `indexes`: the ids of the text indexes that give passages,
  `["SearchableText"]` by default.
- `size` and `overlap`: the cut of a passage in characters, 1000 and 200
  by default.
- `encoding`: `f32`, `f16` (the default) or `i8`.
- `types`: the overrides of each `portal_type`, `{}` by default: `null`
  for no passage, or an object with `size`, `overlap` or both.

The step refuses with `ZODB.POSException.Unsupported`, and writes nothing,
an instance without the backend `catalog`, a storage without the
extension `text`, an encrypted store, and a catalog without a
`ZoeTextIndex` for each index of the policy: the passages come from the
text deltas of the index. A policy that ADR 0071 refuses raises
`ValueError`. A site profile can hold its own `zoe-vectors.json`, with its
models and the overrides of its types; the import of that profile writes
it in the place of the policy of `zoe.plone:vectors`.

The way back. The profile `zoe.plone:vectors-uninstall` holds
`zoe-vectors-uninstall.txt`: the step removes the policy of the catalog.
The follower then stops and drops the vectors of the catalog (ADR 0071,
section 7). Both profiles add or remove the browser layer `IVectorsLayer`.

`@search`. For a request with the layer, `SearchGet` takes the place of
the service `@search` of plone.restapi. A request with neither `mode` nor
`return` gets the stock service. Else:

- `mode` is `bm25` (the default), `vector` or `hybrid`, and `return` is
  `passages`; another value is a `BadRequest`. The modes `vector` and
  `hybrid` take the text of the query from `SearchableText`: a request
  without it, or with an empty text or `*`, is a `BadRequest`. The mode
  `vector` takes `SearchableText` out of the query.
- The service calls `portal_catalog.searchResults` as the stock service
  does, so the catalog adds `allowedRolesAndUsers` and `effectiveRange`.
  Around the call, it sets a context variable of the backend `catalog` to
  the vector clause of the search, and resets it after the call. The hook
  of `Catalog.search` puts the clause in the plan, and gives back the
  scores, the passages, the pending count and the reason of a degraded
  reply. In the modes `vector` and `hybrid`, a search that does not pass
  the hook (a process without the backend `catalog`) fails with the
  reason `unsupported`. With `return=passages` and no `b_size`, the query
  gets the `b_size` of the stock batch, so the store cuts the passages of
  one page.
- The response is the response of the stock service, with `score` for
  each item in the mode `vector` (the cosine times 10^6), `passages` for
  each item with `return=passages` (at most `PASSAGES`, each with `index`,
  `start`, `end`, `text`, and `score` for a passage that its vector
  scores), `mode`, `pending` (None in the mode `bm25`), and `degraded`
  when the modes `hybrid` and `bm25` gave the text side alone or the
  Python path.
- In the mode `vector`, a failure answers 503 with a fixed text for each
  reason, and the text of the failure goes to the log. `ReadConflictError`
  goes on, and Zope retries the request.
"""

import json
import logging

from Acquisition import aq_base
from zExceptions import BadRequest
from ZODB.POSException import Unsupported
from zope.component import getMultiAdapter
from zope.publisher.interfaces.browser import IDefaultBrowserLayer

import zoe.kv

try:
    from plone.restapi.batching import DEFAULT_BATCH_SIZE, HypermediaBatch
    from plone.restapi.interfaces import ISerializeToJson, ISerializeToJsonSummary
    from plone.restapi.search.handler import SearchHandler
    from plone.restapi.search.utils import unflatten_dotted_dict
    from plone.restapi.services.search.get import SearchGet as StockSearchGet
except ImportError:
    # Without plone.restapi, the step works and no ZCML registers the
    # service.
    SearchHandler = StockSearchGet = object

logger = logging.getLogger("zoe.plone.vectors")

#: The durable namespace of the policies.
NAMESPACE = "zoe.vectors"

#: The file of a profile that holds a policy.
POLICY_FILE = "zoe-vectors.json"

#: The file of a profile that removes the policy.
UNINSTALL_FILE = "zoe-vectors-uninstall.txt"

#: The modes of `@search`.
MODES = ("bm25", "vector", "hybrid")

#: The most passages of an item of `@search`.
PASSAGES = 3

# The defaults of a policy (ADR 0071, section 2).
_DEFAULTS = {
    "indexes": ["SearchableText"],
    "size": 1000,
    "overlap": 200,
    "encoding": "f16",
    "types": {},
}
_ENCODINGS = ("f32", "f16", "i8")
_MODELS = 4
_MODEL_BYTES = 200
_INDEX_BYTES = 255
_U64 = 2**64

# The text of the 503 answer of each reason in the mode `vector`.
_FAILURES = {
    "unavailable": "The vector index cannot answer now.",
    "unsupported": "This site cannot answer a vector search.",
    "plan": "The vector search does not take this query.",
}
_FAILURE = "The vector search cannot answer this query ({})."


class IVectorsLayer(IDefaultBrowserLayer):
    """The browser layer of the profile `zoe.plone:vectors`."""


def policy_of(data):
    """Return the policy of the JSON text `data` as a dict, with the
    defaults filled in. Raise `ValueError` for a policy that ADR 0071
    refuses: a text that is not a JSON object, a key that is not a key of a
    policy, and a value out of its range."""
    try:
        value = json.loads(data)
    except (TypeError, ValueError) as error:
        raise ValueError(f"the policy of the vectors is not JSON: {error}") from None
    if not isinstance(value, dict):
        raise ValueError("the policy of the vectors is not a JSON object")
    policy = dict(_DEFAULTS, indexes=list(_DEFAULTS["indexes"]), types={})
    for key, item in value.items():
        if key == "models":
            policy[key] = _ids(item, key, _MODEL_BYTES)
        elif key == "indexes":
            policy[key] = _ids(item, key, _INDEX_BYTES)
        elif key == "size":
            policy[key] = _count(item, key, 1)
        elif key == "overlap":
            policy[key] = _count(item, key, 0)
        elif key == "encoding":
            if not isinstance(item, str) or item not in _ENCODINGS:
                raise ValueError("encoding: not f32, f16 or i8")
            policy[key] = item
        elif key == "types":
            policy[key] = _types(item)
        else:
            raise ValueError(f"the key {key} is not a key of a policy")
    models = policy.get("models")
    if models is None:
        raise ValueError("the policy of the vectors has no models")
    if not 1 <= len(models) <= _MODELS:
        raise ValueError(f"models: 1 to {_MODELS} ids")
    return policy


def _ids(value, key, most):
    """The ids of the list `value`, each 1 to `most` bytes of UTF-8."""
    if not isinstance(value, list):
        raise ValueError(f"{key}: not a list")
    for item in value:
        try:
            size = len(item.encode("utf-8")) if isinstance(item, str) else 0
        except UnicodeEncodeError:
            size = 0
        if not 1 <= size <= most:
            raise ValueError(f"{key}: an id that is not 1 to {most} bytes of text")
    return list(value)


def _count(value, key, least):
    """The integer `value`, from `least` to 2^64 - 1."""
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not least <= value < _U64
    ):
        raise ValueError(f"{key}: not an integer of {least} or more")
    return value


def _types(value):
    """The overrides of the types of `value`: null or an object with `size`,
    `overlap` or both, for each type."""
    if not isinstance(value, dict):
        raise ValueError("types: not an object")
    out = {}
    for name, own in value.items():
        if own is None:
            out[name] = None
            continue
        if not isinstance(own, dict):
            raise ValueError(f"types: {name} is not null or an object")
        cut = {}
        for field, item in own.items():
            if field == "size":
                cut[field] = _count(item, "size of a type", 1)
            elif field == "overlap":
                cut[field] = _count(item, "overlap of a type", 0)
            else:
                raise ValueError(f"the key {field} is not a key of a type")
        out[name] = cut
    return out


def _dumps(policy):
    """The JSON text of `policy`, compact, with sorted keys."""
    return json.dumps(policy, sort_keys=True, separators=(",", ":")).encode()


def import_step(context):
    """The import step `zoe.plone.vectors`. With `zoe-vectors.json` in the
    profile, write its policy for `portal_catalog` of the site; with
    `zoe-vectors-uninstall.txt`, remove the policy. Another profile changes
    nothing."""
    data = context.readDataFile(POLICY_FILE)
    if data is not None:
        _install(context.getSite().portal_catalog, policy_of(data))
    elif context.readDataFile(UNINSTALL_FILE) is not None:
        _uninstall(context.getSite().portal_catalog)


def _install(tool, policy):
    """Write `policy` as the policy of the catalog of the ZCatalog `tool`, in
    the current transaction. Raise `Unsupported`, and write nothing, for a
    catalog that cannot have vectors."""
    from zoe.plone import textindex

    textindex._check_site(tool)
    try:
        textindex._check_plain(tool)
    except Unsupported:
        raise Unsupported(
            "zoe.plone:vectors refuses an encrypted store: it has no vector index"
        ) from None
    catalog = aq_base(tool)._catalog
    served = textindex._text_indexes(catalog, pending=False)
    if not served:
        raise Unsupported(
            "zoe.plone:vectors needs a ZoeTextIndex in portal_catalog: import"
            " the profile zoe.plone:text first"
        )
    missing = [name for name in policy["indexes"] if name not in served]
    if missing:
        raise Unsupported(
            f"the indexes {', '.join(missing)} of the policy are not ZoeTextIndex"
            " indexes of portal_catalog"
        )
    jar = catalog._p_jar
    if not zoe.kv._supported(jar):
        raise Unsupported("the storage of the catalog has no KV namespaces")
    if catalog._p_oid is None:
        jar.add(catalog)
    zoe.kv.Namespace(jar, "durable", NAMESPACE).set(catalog._p_oid, _dumps(policy))


def _uninstall(tool):
    """Remove the policy of the catalog of the ZCatalog `tool`, in the
    current transaction. A catalog without a policy stays as it is."""
    catalog = aq_base(tool)._catalog
    jar = catalog._p_jar or aq_base(tool)._p_jar
    if jar is None or catalog._p_oid is None or not zoe.kv._supported(jar):
        return
    space = zoe.kv.Namespace(jar, "durable", NAMESPACE)
    if space.get(catalog._p_oid) is not None:
        space.delete(catalog._p_oid)


class SearchGet(StockSearchGet):
    """`@search` of plone.restapi with `mode` and `return`, for a request
    with the layer `IVectorsLayer`."""

    def reply(self):
        form = self.request.form
        if "mode" not in form and "return" not in form:
            return super().reply()
        query = unflatten_dotted_dict(form.copy())
        mode = query.pop("mode", "bm25")
        returned = query.pop("return", None)
        if not isinstance(mode, str) or mode not in MODES:
            raise BadRequest(f"mode: not one of {', '.join(MODES)}")
        if returned is not None and returned != "passages":
            raise BadRequest("return: not passages")
        handler = _Search(self.context, self.request)
        return handler.answer(query, mode, returned == "passages")


class _Search(SearchHandler):
    """The search of `SearchGet`: the steps of the stock `SearchHandler`,
    with the vector clause around `searchResults`."""

    def answer(self, query, mode, passages):
        """The response of `query` in `mode`, with the passages of each item
        when `passages` is true."""
        from zoe.plone import catalog as backend

        fullobjects = "fullobjects" in query
        query.pop("fullobjects", None)
        if "use_site_search_settings" in query:
            del query["use_site_search_settings"]
            query = self.filter_query(query)
        text = query.get("SearchableText")
        if text is not None:
            if not isinstance(text, str):
                raise BadRequest("SearchableText: not a text")
            text = query["SearchableText"] = self.quote_chars(text)
        if mode == "bm25":
            if text in ("", "*"):
                return []
        elif text in (None, "", "*"):
            raise BadRequest(f"the mode {mode} needs SearchableText")
        if mode == "vector":
            del query["SearchableText"]
        if passages:
            query.setdefault("b_size", DEFAULT_BATCH_SIZE)
        self._constrain_query_by_path(query)
        query = self._parse_query(query)
        found = None
        if mode != "bm25" or passages:
            found = backend._VectorSearch(
                aq_base(self.catalog)._catalog,
                mode,
                None if mode == "bm25" else text,
                PASSAGES if passages else 0,
            )
        from zoe.storage import Unavailable

        try:
            with backend._vector_clause(found):
                results = self.catalog.searchResults(**query)
        except (Unavailable, Unsupported) as error:
            if mode != "vector":
                raise
            return self._failed(found, error)
        if found is not None and not found.taken:
            # The search did not pass the hook: the process has no backend
            # catalog.
            if mode == "vector":
                return self._failed(found, None)
            found.degraded = "unsupported"
        return self._serialize(results, fullobjects, mode, passages, found)

    def _serialize(self, results, fullobjects, mode, passages, found):
        """The response of the stock service for `results`, with the scores,
        the passages, `mode`, `pending` and `degraded`."""
        batch = HypermediaBatch(self.request, results)
        out = {"@id": batch.canonical_url, "items_total": batch.items_total}
        links = batch.links
        if links:
            out["batching"] = links
        out["items"] = []
        for brain in batch:
            item = self._item(brain, fullobjects)
            if item is None:
                continue
            rid = brain.getRID()
            if mode == "vector" and rid in found.scores:
                item["score"] = found.scores[rid]
            if passages:
                item["passages"] = [_passage(p) for p in found.hits.get(rid, ())]
            out["items"].append(item)
        out["mode"] = mode
        out["pending"] = None if found is None else found.pending
        if found is not None and found.degraded is not None:
            out["degraded"] = found.degraded
        return out

    def _item(self, brain, fullobjects):
        """The item of `brain`, as the stock serializer of a result gives
        it, or None for a brain whose object is gone."""
        if not fullobjects:
            return getMultiAdapter((brain, self.request), ISerializeToJsonSummary)()
        try:
            obj = brain.getObject()
        except KeyError:
            logger.warning(
                "Brain getObject error: %s doesn't exist anymore", brain.getPath()
            )
            return None
        return getMultiAdapter((obj, self.request), ISerializeToJson)(
            include_items=False
        )

    def _failed(self, found, error):
        """The 503 answer of a failure of the mode `vector`."""
        reason = None if found is None else found.reason
        if reason is None:
            reason = "unavailable" if error is not None else "unsupported"
            if isinstance(error, Unsupported):
                reason = "unsupported"
        logger.warning(
            "@search in the mode vector cannot answer (%s): %s",
            reason,
            error if error is not None else "the search did not pass the backend",
        )
        self.request.response.setStatus(503)
        message = _FAILURES.get(reason) or _FAILURE.format(reason)
        return {"error": {"type": "ServiceUnavailable", "message": message}}


def _passage(passage):
    """The item of a passage of a reply: `index`, `start`, `end`, `text`,
    and `score` when its vector scores it."""
    index, _number, start, end, score, text = passage
    out = {"index": index, "start": start, "end": end, "text": text}
    if score is not None:
        out["score"] = score
    return out
