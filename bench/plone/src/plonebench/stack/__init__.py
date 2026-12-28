"""The stacks under test: a storage server and the Zope instances on it, or
one instance with the storage in its process.

Each stack is a storage server, if it has one, and a section in `zope.conf`. The
runner writes `zope.conf` and `wsgi.ini` of each instance itself, from one
template, so every setting but the storage section is the same in every
stack. The eggs come from the buildout scenarios of `plone/`.

- `config`: the stacks, the settings and the files that a run needs;
- `templates`: `zope.conf`, `wsgi.ini` and `zeo.conf`;
- `postgresql`: the PostgreSQL of the stack `relstorage`;
- `processes`: the server, the instances and the scripts of a run.

The other modules use the names of the package, so a test can replace one
of them.
"""

from plonebench.stack import postgresql
from plonebench.stack.config import (
    FOLDER_CLASS,
    FOLDER_ENTRY,
    FOLDER_ORDERS,
    HERE,
    INZOPE,
    PLONE,
    PROBE,
    REPO,
    SPLIT_MERGES,
    STACKS,
    WORK,
    Settings,
    StackConfig,
    campaign_settings,
    cpus_refusal,
    egg_paths,
    folder_orders_policy,
    instance_cpus,
    interpreter,
    missing_postgresql,
    missing_prerequisites,
    pin,
    pinning,
    profile_refusal,
    serve_options,
    split_merges_policy,
    split_merges_refusal,
    stack_settings,
    store_layout,
    zoe_binary,
    zope_serve_script,
)
from plonebench.stack.processes import (
    Stack,
    clean_environment,
    copy_store,
    drop_pages,
    http_ok,
    port_open,
    sync_files,
    wait_for,
)
from plonebench.stack.templates import (
    IMPORTS,
    storage_section,
    wsgi_ini,
    zeo_conf,
    zope_conf,
)

__all__ = [
    "FOLDER_CLASS",
    "FOLDER_ENTRY",
    "FOLDER_ORDERS",
    "HERE",
    "IMPORTS",
    "INZOPE",
    "PLONE",
    "PROBE",
    "REPO",
    "SPLIT_MERGES",
    "STACKS",
    "WORK",
    "Settings",
    "Stack",
    "StackConfig",
    "campaign_settings",
    "clean_environment",
    "copy_store",
    "cpus_refusal",
    "drop_pages",
    "egg_paths",
    "folder_orders_policy",
    "http_ok",
    "instance_cpus",
    "interpreter",
    "missing_postgresql",
    "missing_prerequisites",
    "pin",
    "pinning",
    "port_open",
    "postgresql",
    "profile_refusal",
    "serve_options",
    "split_merges_policy",
    "split_merges_refusal",
    "stack_settings",
    "storage_section",
    "store_layout",
    "sync_files",
    "wait_for",
    "wsgi_ini",
    "zeo_conf",
    "zoe_binary",
    "zope_conf",
    "zope_serve_script",
]
