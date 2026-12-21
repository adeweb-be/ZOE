"""The model of the policy of the vectors of a site, for the Zope scripts
of this directory, which find it on their path."""

import json

import zoe.kv

NAMESPACE = "zoe.vectors"


def use_model(site, model, **keys):
    """Give the policy of the vectors of the catalog of `site` the one
    model `model`, and the other keys `keys` of a policy. The profile
    `zoe.plone:vectors` must have written it."""
    catalog = site.portal_catalog._catalog
    space = zoe.kv.Namespace(site._p_jar, "durable", NAMESPACE)
    raw = space.get(catalog._p_oid)
    if raw is None:
        raise SystemExit("zoe.plone:vectors wrote no policy of the vectors")
    policy = json.loads(raw)
    changed = {"models": [model], **keys}
    if any(policy.get(key) != value for key, value in changed.items()):
        policy.update(changed)
        space.set(catalog._p_oid, json.dumps(policy, sort_keys=True).encode())
