"""The calls of the harness to the package `zoe` agree with the functions
that they call.

The scripts of `plonebench` that run inside Zope call functions of
`zoe.plone`, also private ones. The environment of `bench/plone` has no
Zope, so a call that does not agree with its function fails only in a run
on a fixture. These tests read the sources of `plonebench` and of `zoe`
with `ast`, and do not import them:

- Each name that the harness reads from a module of `zoe` is defined at
  the top level of that module.
- Each call of a function of `zoe`, or of a class of `zoe` with an
  `__init__` of its own, binds to the signature of that function.

They need no fixture build:

    just bench plone test bench/plone/tests/test_zoe_calls.py
"""

import ast
import inspect
from pathlib import Path

from benchcommon.servers import REPO

HARNESS = REPO / "bench" / "plone" / "src" / "plonebench"
ZOE = REPO / "python" / "zoedb" / "src"

# The kinds of the nodes that start a scope of their own.
SCOPES = (
    ast.FunctionDef,
    ast.AsyncFunctionDef,
    ast.Lambda,
    ast.ClassDef,
)


def module_file(root: Path, name: str) -> Path | None:
    """The source file of the module `name` under `root`, or None."""
    base = root.joinpath(*name.split("."))
    for path in (base.with_suffix(".py"), base / "__init__.py"):
        if path.is_file():
            return path
    return None


def signature(arguments: ast.arguments, skip: int = 0) -> inspect.Signature:
    """The signature of the arguments `arguments`, without the first `skip`
    positional parameters. A default is the node of its value."""
    P = inspect.Parameter
    positional = [*arguments.posonlyargs, *arguments.args]
    defaults = [P.empty] * (len(positional) - len(arguments.defaults))
    defaults += arguments.defaults
    parameters = []
    for n, (arg, default) in enumerate(zip(positional, defaults, strict=True)):
        if n < len(arguments.posonlyargs):
            kind = P.POSITIONAL_ONLY
        else:
            kind = P.POSITIONAL_OR_KEYWORD
        parameters.append(P(arg.arg, kind, default=default))
    parameters = parameters[skip:]
    if arguments.vararg:
        parameters.append(P(arguments.vararg.arg, P.VAR_POSITIONAL))
    for arg, default in zip(arguments.kwonlyargs, arguments.kw_defaults, strict=True):
        parameters.append(
            P(arg.arg, P.KEYWORD_ONLY, default=P.empty if default is None else default)
        )
    if arguments.kwarg:
        parameters.append(P(arguments.kwarg.arg, P.VAR_KEYWORD))
    return inspect.Signature(parameters)


def definitions(path: Path) -> dict:
    """The names that the module `path` defines at its top level. A
    function gives its signature, a class the signature of its own
    `__init__` without `self`, another name None."""
    found = {}

    def visit(body):
        for node in body:
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                found[node.name] = signature(node.args)
            elif isinstance(node, ast.ClassDef):
                init = [
                    n
                    for n in node.body
                    if isinstance(n, ast.FunctionDef) and n.name == "__init__"
                ]
                found[node.name] = signature(init[-1].args, skip=1) if init else None
            elif isinstance(node, ast.Import | ast.ImportFrom):
                for alias in node.names:
                    found[alias.asname or alias.name.split(".")[0]] = None
            elif isinstance(node, ast.Assign | ast.AnnAssign | ast.AugAssign):
                targets = (
                    node.targets if isinstance(node, ast.Assign) else [node.target]
                )
                for target in targets:
                    for name in ast.walk(target):
                        if isinstance(name, ast.Name):
                            found[name.id] = None
            for field in ("body", "orelse", "finalbody"):
                if not isinstance(node, SCOPES) and hasattr(node, field):
                    visit(getattr(node, field))
            for handler in getattr(node, "handlers", []):
                visit(handler.body)

    visit(ast.parse(path.read_text()).body)
    return found


def own_nodes(body):
    """The nodes of a scope with the body `body`, without the nodes of the
    scopes inside it. A node that starts a scope is in the list."""
    stack = list(body)
    while stack:
        node = stack.pop()
        yield node
        if isinstance(node, SCOPES):
            stack.extend(node.decorator_list if hasattr(node, "decorator_list") else [])
            continue
        stack.extend(ast.iter_child_nodes(node))


def bindings(body, arguments: ast.arguments | None = None) -> dict:
    """The names that a scope binds. An import of a module or a name of
    `zoe` gives its dotted name, another binding None. An import wins over
    another binding of the same name."""
    found = {}
    if arguments is not None:
        for arg in ast.walk(arguments):
            if isinstance(arg, ast.arg):
                found[arg.arg] = None
    imports = {}
    for node in own_nodes(body):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.split(".")[0] != "zoe":
                    found[alias.asname or alias.name.split(".")[0]] = None
                elif alias.asname:
                    imports[alias.asname] = alias.name
                else:
                    imports["zoe"] = "zoe"
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            for alias in node.names:
                name = alias.asname or alias.name
                if node.level == 0 and module.split(".")[0] == "zoe":
                    imports[name] = f"{module}.{alias.name}"
                else:
                    found[name] = None
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            found[node.name] = None
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            found[node.id] = None
        elif isinstance(node, ast.ExceptHandler) and node.name:
            found[node.name] = None
    found.update(imports)
    return found


class References(ast.NodeVisitor):
    """Collect the names of `zoe` that a module reads: the dotted name, the
    node and the call, or None when the module does not call the name."""

    def __init__(self):
        self.scopes = []
        self.found = []

    def resolve(self, node) -> str | None:
        """The dotted name of `zoe` that `node` names, or None."""
        if isinstance(node, ast.Name):
            for scope in reversed(self.scopes):
                if node.id in scope:
                    return scope[node.id]
            return None
        if isinstance(node, ast.Attribute):
            base = self.resolve(node.value)
            return None if base is None else f"{base}.{node.attr}"
        return None

    def scope(self, body, arguments=None):
        self.scopes.append(bindings(body, arguments))
        for child in body:
            self.visit(child)
        self.scopes.pop()

    def visit_Module(self, node):
        self.scope(node.body)

    def visit_FunctionDef(self, node):
        for decorator in node.decorator_list:
            self.visit(decorator)
        self.scope(node.body, node.args)

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_Lambda(self, node):
        self.scope([ast.Expr(node.body)], node.args)

    def visit_ClassDef(self, node):
        # The names of a class body are not visible in its methods.
        for child in node.body:
            self.visit(child)

    def visit_Call(self, node):
        name = self.resolve(node.func)
        if name is not None:
            self.found.append((name, node, node))
        self.generic_visit(node)

    def visit_Attribute(self, node):
        name = self.resolve(node)
        if name is not None:
            self.found.append((name, node, None))
        self.generic_visit(node)


def disagreements(harness: Path, zoe: Path) -> tuple[list[str], int]:
    """The references of the modules under `harness` to the modules of
    `zoe` under the source root `zoe` that do not agree with them, and the
    count of the calls that bound to a signature."""
    problems = []
    bound = 0
    cache = {}
    for path in sorted(harness.rglob("*.py")):
        references = References()
        references.visit(ast.parse(path.read_text()))
        for dotted, node, call in references.found:
            where = f"{path.relative_to(harness)}:{node.lineno}"
            parts = dotted.split(".")
            for n in range(len(parts), 0, -1):
                source = module_file(zoe, ".".join(parts[:n]))
                if source is not None:
                    break
            if source is None or n == len(parts):
                continue
            module, rest = ".".join(parts[:n]), parts[n:]
            if source not in cache:
                cache[source] = definitions(source)
            names = cache[source]
            if rest[0] not in names:
                if "__getattr__" not in names:
                    problems.append(f"{where}: {module} has no {rest[0]}")
                continue
            if call is None or len(rest) > 1 or names[rest[0]] is None:
                continue
            if any(isinstance(a, ast.Starred) for a in call.args) or any(
                k.arg is None for k in call.keywords
            ):
                continue
            try:
                names[rest[0]].bind(*call.args, **{k.arg: k for k in call.keywords})
            except TypeError as error:
                problems.append(f"{where}: {dotted}(): {error}")
            bound += 1
    return list(dict.fromkeys(problems)), bound


def test_the_check_finds_a_call_that_does_not_agree(tmp_path):
    zoe = tmp_path / "src"
    (zoe / "zoe" / "plone").mkdir(parents=True)
    (zoe / "zoe" / "__init__.py").write_text("")
    (zoe / "zoe" / "plone" / "__init__.py").write_text("")
    (zoe / "zoe" / "plone" / "textindex.py").write_text(
        "def _reindex(tool, keys, step):\n"
        "    pass\n"
        "class ZoeTextIndex:\n"
        "    def __init__(self, id, extra=None, caller=None):\n"
        "        pass\n"
    )
    harness = tmp_path / "harness"
    harness.mkdir()
    (harness / "script.py").write_text(
        "from zoe.plone import textindex\n"
        "def build(pc, keys):\n"
        "    textindex.ZoeTextIndex('a', extra=None, caller=pc)\n"
        "    textindex._reindex(pc, keys, 'step')\n"
        "    textindex._reindex(pc, keys)\n"
        "    textindex._missing\n"
        "def other(textindex):\n"
        "    textindex._reindex(1)\n"
    )
    problems, bound = disagreements(harness, zoe)
    assert bound == 3
    assert len(problems) == 2, problems
    assert "script.py:5: zoe.plone.textindex._reindex()" in problems[0]
    assert "zoe.plone.textindex has no _missing" in problems[1]


def test_each_call_of_zoe_agrees_with_its_function():
    problems, bound = disagreements(HARNESS, ZOE)
    assert problems == []
    assert bound > 0
