"""Compare flat league and root imports in two trusted checkouts.

Run from an environment with the project's dependencies installed::

    python tools/compare_exports.py mbb --base ../before --head .

Each checkout is imported in a separate Python process. Exit 1 indicates drift.
"""

from __future__ import annotations

import argparse
import importlib
import inspect
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from types import ModuleType


def _names(module: ModuleType) -> list[str]:
    if hasattr(module, "__all__"):
        return list(module.__all__)
    return [name for name in vars(module) if not name.startswith("_")]


def _signature(obj: object) -> str:
    if not inspect.isfunction(obj):
        return ""
    signature = inspect.signature(obj)
    text = str(signature)
    # Even equal frozensets of integer status codes can iterate differently
    # when loaded from bytecode instead of constructed from source.
    for parameter in signature.parameters.values():
        value = parameter.default
        if isinstance(value, (set, frozenset)):
            text = text.replace(repr(value), f"{type(value).__name__}({sorted(map(repr, value))!r})")
    return re.sub(r" at 0x[0-9a-fA-F]+>", ">", text)


def _snapshot(root: Path, league: str) -> dict[str, list[str]]:
    if not (root / "sportsdataverse" / league / "__init__.py").is_file():
        raise ValueError(f"no {league} package in {root}")
    sys.path.insert(0, str(root))
    package = importlib.import_module("sportsdataverse")
    if Path(package.__file__).resolve().parent != root / "sportsdataverse":
        raise RuntimeError(f"unexpected package location: {package.__file__}")
    submodule = importlib.import_module(f"sportsdataverse.{league}")
    aliases: dict[int, str] = {}
    records = {}
    for module in (submodule, package):
        names = _names(module)
        if len(set(names)) != len(names):
            raise ValueError(f"duplicate exports in {module.__name__}")
        for name in sorted(names):
            key = f"{module.__name__}.{name}"
            obj = getattr(module, name)
            # Use the first public path as a stable identity across processes.
            alias = aliases.setdefault(id(obj), key) if callable(obj) or inspect.ismodule(obj) else ""
            records[key] = [
                type(obj).__name__,
                getattr(obj, "__module__", ""),
                getattr(obj, "__qualname__", getattr(obj, "__name__", "")),
                _signature(obj),
                alias,
            ]
    return records


def _read(root: Path, league: str) -> dict[str, list[str]]:
    raw = subprocess.check_output(
        [sys.executable, str(Path(__file__).resolve()), league, "--snapshot", str(root.resolve())],
        cwd=root,
        env={**os.environ, "PYTHONHASHSEED": "0", "PYTHONUTF8": "1"},
    )
    return json.loads(raw)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("league")
    parser.add_argument("--base", type=Path)
    parser.add_argument("--head", type=Path, default=Path.cwd())
    parser.add_argument("--snapshot", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not args.league.isidentifier():
        parser.error("league must be a package name")
    if args.snapshot:
        print(json.dumps(_snapshot(args.snapshot.resolve(), args.league)))
        return 0
    if not args.base:
        parser.error("--base is required")
    before = _read(args.base, args.league)
    after = _read(args.head, args.league)
    changed = [name for name in sorted(before.keys() | after.keys()) if before.get(name) != after.get(name)]
    for name in changed:
        print(f"{name}: {before.get(name)} -> {after.get(name)}")
    print(f"{len(before)} original bindings, {len(after)} current, {len(changed)} differences")
    return int(bool(changed))


if __name__ == "__main__":
    raise SystemExit(main())
