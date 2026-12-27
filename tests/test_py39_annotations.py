"""requires-python is >=3.9: no runtime-evaluated PEP 604 (``X | Y``) annotations.

Builtin generics (``list[int]``) are fine on 3.9; ``int | None`` in a signature
raises TypeError at import unless the module has ``from __future__ import annotations``.
The same AST scan requires fully annotated handwritten signatures, except method receivers.
"""

import ast
import pathlib

import sportsdataverse
from tools.quality_scoreboard import is_generated

ROOT = pathlib.Path(sportsdataverse.__file__).parent


def _has_future(tree):
    return any(
        isinstance(n, ast.ImportFrom) and n.module == "__future__" and any(a.name == "annotations" for a in n.names)
        for n in tree.body
    )


def _union(node):
    return node is not None and any(isinstance(n, ast.BinOp) and isinstance(n.op, ast.BitOr) for n in ast.walk(node))


def _runtime_unions(tree):
    out = []
    for n in ast.walk(tree):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            a = n.args
            anns = [x.annotation for x in a.posonlyargs + a.args + a.kwonlyargs + [a.vararg, a.kwarg] if x]
            out += [x.lineno for x in anns + [n.returns] if _union(x)]
        elif isinstance(n, (ast.Module, ast.ClassDef)):  # not function locals: those are never evaluated
            out += [m.annotation.lineno for m in n.body if isinstance(m, ast.AnnAssign) and _union(m.annotation)]
    return out


def _signature_gaps(tree):
    functions = (ast.FunctionDef, ast.AsyncFunctionDef)
    methods = {
        method
        for cls in ast.walk(tree)
        if isinstance(cls, ast.ClassDef)
        for method in cls.body
        if isinstance(method, functions)
        and not any(isinstance(dec, ast.Name) and dec.id == "staticmethod" for dec in method.decorator_list)
    }
    for fn in ast.walk(tree):
        if not isinstance(fn, functions):
            continue
        args = fn.args
        positional = args.posonlyargs + args.args
        if fn in methods and positional and positional[0].arg in ("self", "cls"):
            positional = positional[1:]
        for param in [*positional, *args.kwonlyargs, args.vararg, args.kwarg]:
            if param and param.annotation is None:
                yield fn.lineno, fn.name, param.arg
        if fn.returns is None:
            yield fn.lineno, fn.name, "return"


def test_no_runtime_pep604_without_future_import():
    bad = {}
    missing = {}
    for p in sorted(ROOT.rglob("*.py")):
        tree = ast.parse(p.read_text(encoding="utf-8"), feature_version=(3, 9))
        if not _has_future(tree) and (lines := _runtime_unions(tree)):
            bad[str(p.relative_to(ROOT))] = lines
        rel = p.relative_to(ROOT.parent).as_posix()
        if not is_generated(p, rel) and (gaps := list(_signature_gaps(tree))):
            missing[rel] = gaps
    assert not missing, f"Missing handwritten parameter or return annotations: {missing}"
    assert not bad, f"PEP 604 annotations evaluated at import on Python 3.9: {bad}"


def test_detector_flags_unprotected_module():
    tree = ast.parse("def f(x: int | None): ...")
    assert _runtime_unions(tree) and not _has_future(tree)
    assert _has_future(ast.parse("from __future__ import annotations\ndef f(x: int | None): ..."))
