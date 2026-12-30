"""Every example in the package's help text imports names that exist and passes arguments they take.

Nothing is called: the code blocks are parsed, their sportsdataverse imports are resolved and each call to
an imported function is bound to its signature.
"""

import ast
import importlib
import inspect
import re
import textwrap
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
BLOCK = re.compile(r"^( *)\S.*::[ ]*$")


def _blocks(doc: str) -> Iterator[str]:
    """The literal blocks after ``Example:``, each ended by a line no deeper than the one that opens it."""
    lines = doc.splitlines()
    start = next((i for i, line in enumerate(lines) if re.match(r" *Examples?:", line)), len(lines))
    i = start
    while i < len(lines):
        opened = BLOCK.match(lines[i])
        i += 1
        if not opened:
            continue
        body = []
        while i < len(lines) and (not lines[i].strip() or len(lines[i]) - len(lines[i].lstrip()) > len(opened[1])):
            body.append(lines[i])
            i += 1
        yield textwrap.dedent("\n".join(body))


def _imported(tree: ast.Module) -> Iterator[tuple[str, object | None, str]]:
    for node in ast.walk(tree):
        if not isinstance(node, ast.ImportFrom) or not (node.module or "").startswith("sportsdataverse"):
            continue
        module = importlib.import_module(node.module)
        for alias in node.names:
            found = getattr(module, alias.name, None)
            if found is None and alias.name != "*":
                try:
                    found = importlib.import_module(f"{node.module}.{alias.name}")
                except ImportError:
                    pass
            yield alias.asname or alias.name, found, f"{node.module} has no {alias.name}"


def _faults(path: Path) -> Iterator[str]:
    for node in ast.walk(ast.parse(path.read_text("utf-8"))):
        if not isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef)):
            continue
        where = getattr(node, "name", "module")
        names: dict[str, object] = {}  # a later block goes on with what an earlier one imported
        for code in _blocks(ast.get_docstring(node) or ""):
            try:
                tree = ast.parse(code)
            except SyntaxError:
                continue  # a shell command, or a sketch with "..." in it
            for name, found, fault in _imported(tree):
                if found is None and name != "*":
                    yield f"{where}: {fault}"
                names[name] = found
            for call in ast.walk(tree):
                if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Name):
                    continue
                target = names.get(call.func.id)
                sketched = any(isinstance(a, ast.Starred) or ast.unparse(a) == "..." for a in call.args)
                if not inspect.isfunction(target) or sketched or any(k.arg is None for k in call.keywords):
                    continue
                try:
                    inspect.signature(target).bind(*call.args, **{str(k.arg): k for k in call.keywords})
                except TypeError as error:
                    yield f"{where}: {call.func.id}() {error}"


FILES = sorted(
    p for p in (ROOT / "sportsdataverse").rglob("*.py") if "parsed" not in p.parts and "Example" in p.read_text("utf-8")
)


@pytest.mark.parametrize("path", FILES, ids=lambda p: str(p.relative_to(ROOT / "sportsdataverse")))
def test_examples_name_real_functions_and_arguments(path):
    assert not list(_faults(path))
