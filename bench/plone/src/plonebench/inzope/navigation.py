"""Set the number of folder levels in the global navigation of each Plone
site of the store, as the navigation control panel does. Print the number
as a JSON line.

    run.py ZOPE_CONF navigation.py DEPTH

The script commits before the instances of the run start.
"""

import json
import sys

import transaction
from plone.base.interfaces import INavigationSchema
from plone.registry.interfaces import IRegistry
from Products.CMFCore.interfaces import ISiteRoot
from zope.component import getUtility
from zope.component.hooks import setSite

depth = int(sys.argv[1])
found = set()
for site in app.objectValues():  # noqa: F821
    if ISiteRoot.providedBy(site):
        setSite(site)
        settings = getUtility(IRegistry).forInterface(INavigationSchema, prefix="plone")
        settings.navigation_depth = depth
        found.add(settings.navigation_depth)
setSite(None)
transaction.commit()
(written,) = found
print(json.dumps(written))
