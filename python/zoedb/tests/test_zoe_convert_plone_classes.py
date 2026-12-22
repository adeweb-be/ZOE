"""Test of the guard of `zoe convert --to-data-fs` for each persistent
class of `zoe.plone`.

A client without `zoedb` loads a record of a class of `zoe.plone` as a
broken object. So the command refuses a store with a current record of such
a class, and its message names the class and the step that gives the stock
value back.

Plone is not installed in the environment of these tests, so the test finds
the persistent classes in the sources of the package. A class is persistent
when one of its bases is persistent. A base outside the package counts as
persistent, unless `PLAIN_BASES` names it. So a new class with a new base
fails the first test until a table of this file names the class or the base.
"""

import ast
import os
import subprocess
import sysconfig
from pathlib import Path

import pytest
from ZODB.Connection import TransactionMetaData
from ZODB.utils import p64, z64

import zoe
import zoe.plone

UNINSTALL = "import the profile zoe.plone:uninstall on each site"

# The persistent classes whose records a site stores, and the step that the
# message gives for each one.
STORED = {
    "zoe.plone.history.WorkflowHistory": UNINSTALL,
    "zoe.plone.properties.PrincipalProperties": UNINSTALL,
    "zoe.plone.security.ZoeSecurityIndex": "call zoe.plone.security.uninstall()",
    "zoe.plone.textindex.ZoeTextIndex": (
        "import the profile zoe.plone:text-uninstall on each site"
    ),
    "zoe.plone.versioning.HistoryArchivistTool": UNINSTALL,
    "zoe.plone.versioning.HistoryRepositoryTool": UNINSTALL,
}

# The classes that have no record of their own, and why.
NO_RECORD = {
    "zoe.plone._bases.EntryMapping": "the base of two stored classes",
    "zoe.plone.registry.MovedRecords": (
        "a part of the record of its registry, which the guard of a moved "
        "registry refuses"
    ),
    "zoe.plone.versioning._PolicyStorage": (
        "an object in memory that no connection stores"
    ),
}

# The bases outside the package that are not persistent.
PLAIN_BASES = {
    "Acquisition.Implicit",
    "Products.ZCTextIndex.QueryParser.QueryParser",
    "ZODB.serialize.ObjectWriter",
    "builtins.Exception",
    "builtins.dict",
    "collections.abc.MutableMapping",
    "pickle.Pickler",
    "pickle.Unpickler",
    "plone.restapi.search.handler.SearchHandler",
    "plone.restapi.services.search.get.SearchGet",
    "plone.scale.storage.AnnotationStorage",
    "threading.Thread",
    "transaction.interfaces.TransientError",
    "zope.interface.Interface",
    "zope.publisher.interfaces.browser.IDefaultBrowserLayer",
}


def classes_of(module, source):
    """Yield each class of `source`, the text of the module `module`, as
    its name in a pickle and the full names of its bases."""
    tree = ast.parse(source)
    nodes = list(ast.walk(tree))
    names = {
        node.name: f"{module}.{node.name}"
        for node in nodes
        if isinstance(node, ast.ClassDef)
    }
    for node in nodes:
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                names[alias.asname or alias.name] = f"{node.module}.{alias.name}"
        elif isinstance(node, ast.Import):
            for alias in node.names:
                name = alias.asname or alias.name.partition(".")[0]
                names[name] = alias.name if alias.asname else name
    for node in nodes:
        if not isinstance(node, ast.ClassDef):
            continue
        bases = []
        for base in node.bases:
            head, dot, rest = ast.unparse(base).partition(".")
            bases.append(names.get(head, f"builtins.{head}") + dot + rest)
        # A class can set the module that its pickles name.
        home = module
        for item in node.body:
            if isinstance(item, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "__module__"
                for target in item.targets
            ):
                home = ast.literal_eval(item.value)
        yield f"{home}.{node.name}", bases


def persistent_classes():
    """Return the names of the persistent classes of `zoe.plone`, without
    its tests and its test layers."""
    root = Path(zoe.plone.__file__).parent
    classes = {}
    for path in root.rglob("*.py"):
        parts = path.relative_to(root).with_suffix("").parts
        if parts[0] in ("tests", "testing"):
            continue
        if parts[-1] == "__init__":
            parts = parts[:-1]
        module = ".".join(("zoe.plone", *parts))
        classes.update(classes_of(module, path.read_text(encoding="utf-8")))

    def persistent(name):
        if name in classes:
            return any(persistent(base) for base in classes[name])
        return name not in PLAIN_BASES

    return {name for name in classes if persistent(name)}


def test_the_tables_name_each_persistent_class_of_zoe_plone():
    assert persistent_classes() == STORED.keys() | NO_RECORD.keys()


@pytest.mark.parametrize("name", sorted(STORED))
def test_the_command_refuses_a_record_of_each_stored_class(tmp_path, name):
    # The record holds a pickle of the class and a pickle of its state,
    # the dict {"a": 1}. The class is not imported.
    module, _, short = name.rpartition(".")
    record = f"\x80\x03c{module}\n{short}\nq\x00.".encode("latin-1")
    record += b"\x80\x03}q\x01X\x01\x00\x00\x00aq\x02K\x01s."
    path = tmp_path / "store"
    storage = zoe.Storage(str(path))
    try:
        metadata = TransactionMetaData()
        storage.tpc_begin(metadata)
        storage.store(p64(0x60), z64, record, "", metadata)
        storage.tpc_vote(metadata)
        storage.tpc_finish(metadata)
    finally:
        storage.close()

    target = tmp_path / "target"
    target.mkdir()
    script = Path(sysconfig.get_path("scripts")) / "zoe"
    result = subprocess.run(
        [str(script), "convert", "--path", str(path)]
        + ["--to-data-fs", str(target / "Data.fs")]
        + ["--data-fs-blob-dir", str(target / "blobs")],
        env={k: v for k, v in os.environ.items() if not k.startswith("ZOE_")},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1, result.stdout + result.stderr
    assert list(target.iterdir()) == []
    (line,) = [x for x in result.stderr.splitlines() if x.startswith(f"  {name}: ")]
    assert "1 record (0x0000000000000060)" in line
    assert STORED[name] in line
