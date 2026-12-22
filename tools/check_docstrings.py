"""Check public docstrings for the napoleon sections CLAUDE.md requires.

Every public function defined in the given modules (files or package directories) must
carry ``Args:`` (when it takes parameters), ``Returns:``, ``Raises:`` (when its body has a
``raise``), ``Example:`` and ``See Also:``; every public class ``Example:`` and ``See Also:``.
An ``Example:`` section must hold a napoleon literal block (a ``::``). No docstring may hold a
``>>>`` doctest prompt.

An overload group shares its runtime implementation's docstring. Only consecutive, bare
ellipsis stubs imported from typing with a following implementation qualify.

Only module-level functions and classes are walked: the methods of a public class are not
checked (the audited modules' dataclass helpers such as ``to_dict`` carry one-line docstrings).

    uv run python tools/check_docstrings.py sportsdataverse/find.py sportsdataverse/validation

Prints one line per gap, then ``DOCSTRINGS: <n> missing sections, <m> doctest prompts``;
exits 1 when either count is non-zero. Static (AST) only: nothing is imported.
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

_SECTIONS = ("Args:", "Returns:", "Raises:", "Example:", "See Also:")


def _params(node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    a = node.args
    names = [p.arg for p in (*a.posonlyargs, *a.args, *a.kwonlyargs)]
    names += [p.arg for p in (a.vararg, a.kwarg) if p is not None]
    return [n for n in names if n not in ("self", "cls")]


def _raises(node: ast.AST) -> bool:
    """Whether the function's own body (not a nested def) has a ``raise``."""
    stack = list(ast.iter_child_nodes(node))
    while stack:
        n = stack.pop()
        if isinstance(n, ast.Raise):
            return True
        if not isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            stack.extend(ast.iter_child_nodes(n))
    return False


def _required(node: ast.AST) -> list[str]:
    if isinstance(node, ast.ClassDef):
        return ["Example:", "See Also:"]
    need = ["Args:"] if _params(node) else []  # type: ignore[arg-type]
    need.append("Returns:")
    if _raises(node):
        need.append("Raises:")
    return need + ["Example:", "See Also:"]


def _update_overloads(node: ast.stmt, aliases: dict[str, str]) -> None:
    """Track the name bound by each import, invalidating aliases when rebound."""
    typing_modules = {"typing", "typing_extensions"}
    if isinstance(node, (ast.Import, ast.ImportFrom)):
        for item in node.names:
            name = item.asname or item.name.split(".")[0]
            aliases.pop(name, None)
            if isinstance(node, ast.Import):
                if item.name in typing_modules:
                    aliases[name] = f"{name}.overload"
            elif item.name == "*":
                aliases.clear()
            elif not node.level and node.module in typing_modules and item.name == "overload":
                aliases[name] = name
    elif aliases:
        _invalidate_bindings(node, aliases)


def _invalidate_bindings(node: ast.AST, aliases: dict[str, str]) -> None:
    """Follow module writes without descending into local scopes."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        aliases.pop(node.name, None)
    elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
        aliases.pop(node.id, None)
    elif isinstance(node, ast.Lambda) or (isinstance(node, ast.AnnAssign) and node.value is None):
        return
    else:
        for child in ast.iter_child_nodes(node):
            # Iteration targets are local. Assignment expressions in filters can still bind module names.
            if isinstance(node, ast.comprehension) and child is node.target:
                continue
            _invalidate_bindings(child, aliases)


def _overload_stubs(tree: ast.Module) -> set[ast.stmt]:
    """Recognize typing aliases, leaving orphan stubs and concrete bodies in the audit."""
    aliases: dict[str, str] = {}
    pending: list[ast.FunctionDef | ast.AsyncFunctionDef] = []
    stubs: set[ast.stmt] = set()
    for node in tree.body:
        # Decorators resolve before the function binds its own name.
        overloaded = isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
            ast.unparse(d) in aliases.values() for d in node.decorator_list
        )
        _update_overloads(node, aliases)
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            pending.clear()
            continue
        if pending and node.name != pending[-1].name:
            pending.clear()
        if not overloaded:
            stubs.update(pending)
            pending.clear()
            continue
        match node.body:
            case [ast.Expr(value=ast.Constant(value=value))] if value is Ellipsis:
                pending.append(node)
            case _:
                pending.clear()
    return stubs


def check_file(path: Path) -> tuple[list[str], int, int]:
    """Return ``(gap lines, missing-section count, doctest-prompt count)`` for one module."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    lines: list[str] = []
    missing = prompts = 0
    stubs = _overload_stubs(tree)
    for node in tree.body:
        if node in stubs:
            continue
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) or node.name.startswith("_"):
            continue
        doc = ast.get_docstring(node) or ""
        gaps = [s for s in _required(node) if s not in doc]
        if "Example:" in doc and "::" not in doc.split("Example:", 1)[1]:
            gaps.append("a '::' literal block in Example:")
        if gaps:
            missing += len(gaps)
            lines.append(f"{path}:{node.lineno} {node.name}: missing {', '.join(gaps)}")
        if ">>>" in doc:
            prompts += 1
            lines.append(f"{path}:{node.lineno} {node.name}: doctest prompt")
    return lines, missing, prompts


def main(argv: list[str]) -> int:
    files: list[Path] = []
    for arg in argv:
        p = Path(arg)
        files += sorted(p.rglob("*.py")) if p.is_dir() else [p]
    missing = prompts = 0
    for f in files:
        lines, m, d = check_file(f)
        missing, prompts = missing + m, prompts + d
        for line in lines:
            print(line)
    print(f"DOCSTRINGS: {missing} missing sections, {prompts} doctest prompts")
    return 1 if missing or prompts else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
