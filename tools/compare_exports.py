"""Compare module, parent package and root imports in two trusted checkouts.

Run from an environment with the project's dependencies installed::

    python tools/compare_exports.py mbb --base ../before --head .
    python tools/compare_exports.py wnba.wnba_stats_parsers --base ../before --check-order
    python tools/compare_exports.py cfb --base ../release --check-order \
        --fixtures tests/fixtures/espn --report compat.json

Only import checkouts you trust. The optional probes use the same local captures
for each version, with a deliberately unknown league to check lookup failures.
With the adjacent MLB fielding fixture present, also check the full and reduced
Statcast inputs for baserunning. The report separates existing root collisions from newly changed bindings.

For a dotted module path, each parent package is included. Literal leaf
``__all__`` lists and tuples must agree with the runtime bindings, ignoring order.
Lists extended at runtime via +=, append or extend must retain every initial name.
Discovery and the docs index sort their own display lists. Ordered package
contracts (including the installed league registries) are checked separately
by tools/check_installed.py.
Each checkout is imported in a separate Python process. Exit 1 indicates drift.
"""

from __future__ import annotations

import argparse
import ast
import importlib
import inspect
import json
import os
import re
import subprocess
import sys
from collections import Counter
from collections.abc import Iterable
from pathlib import Path
from types import ModuleType


def _export_names(module: str, entries: Iterable[object]) -> list[str]:
    names = []
    for entry in entries:
        if not isinstance(entry, str):
            raise ValueError(f"non-string export in {module}.__all__")
        names.append(entry)
    duplicates = sorted(name for name, count in Counter(names).items() if count > 1)
    if duplicates:
        raise ValueError(f"duplicate exports in {module}: {', '.join(duplicates)}")
    return names


def _extends_exports(node: ast.AST) -> bool:
    """Recognize in-place extensions in module-level control flow, not in local scopes."""
    if isinstance(node, ast.AugAssign) and isinstance(node.op, ast.Add):
        return isinstance(node.target, ast.Name) and node.target.id == "__all__"
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        owner = node.func.value
        return isinstance(owner, ast.Name) and owner.id == "__all__" and node.func.attr in {"append", "extend"}
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
        return False
    return any(_extends_exports(child) for child in ast.iter_child_nodes(node))


def _literal_exports(path: Path, module: str) -> tuple[list[str], bool] | None:
    """Check literal declarations without evaluating computed export lists."""
    body = ast.parse(path.read_bytes(), filename=str(path)).body
    for i, node in enumerate(body):
        if isinstance(node, ast.Assign):
            targets = node.targets
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
        else:
            continue
        if not any(isinstance(target, ast.Name) and target.id == "__all__" for target in targets):
            continue
        if isinstance(node.value, (ast.List, ast.Tuple)):
            try:
                entries = ast.literal_eval(node.value)
            except ValueError:  # dynamic expression, e.g. a starred list of imports
                return None
            # FOX readers append the league registry to the handwritten exports.
            extended = any(_extends_exports(stmt) for stmt in body[i + 1 :])
            return _export_names(module, entries), extended
    return None


def _names(module: ModuleType, source: Path) -> list[str]:
    if hasattr(module, "__all__"):
        names = _export_names(module.__name__, module.__all__)
    else:
        names = [name for name in vars(module) if not name.startswith("_")]
    if source.name != "__init__.py":
        declared = _literal_exports(source, module.__name__)
        if declared is not None:
            literal, extended = declared
            drift = set(literal) - set(names) if extended else set(literal) ^ set(names)
            if drift:
                raise ValueError(f"literal and runtime exports differ in {module.__name__}: {', '.join(sorted(drift))}")
    return names


def _module_source(root: Path, name: str) -> Path:
    path = root.joinpath(*name.split("."))
    source = path / "__init__.py" if (path / "__init__.py").is_file() else path.with_suffix(".py")
    if not source.is_file() or not source.resolve().is_relative_to(root):
        raise ValueError(f"no local module {name} in {root}")
    return source.resolve()


def _checked_module(name: str, source: Path) -> ModuleType:
    module = importlib.import_module(name)
    if not module.__file__ or Path(module.__file__).resolve() != source:
        raise RuntimeError(f"unexpected location for {name}: {module.__file__}")
    return module


def _signature(obj: object, *, annotations: bool = True) -> str:
    if not inspect.isfunction(obj):
        return ""
    signature = inspect.signature(obj)
    if not annotations:
        params = [p.replace(annotation=inspect.Parameter.empty) for p in signature.parameters.values()]
        signature = signature.replace(parameters=params, return_annotation=inspect.Signature.empty)
    text = str(signature)
    # Even equal frozensets of integer status codes can iterate differently
    # when loaded from bytecode instead of constructed from source.
    for parameter in signature.parameters.values():
        value = parameter.default
        if isinstance(value, (set, frozenset)):
            text = text.replace(repr(value), f"{type(value).__name__}({sorted(map(repr, value))!r})")
    return re.sub(r" at 0x[0-9a-fA-F]+>", ">", text)


def _scopes(name: str) -> list[str]:
    parts = name.split(".")
    return [".".join(parts[:i]) for i in range(len(parts), 0, -1)]


def _module_name(name: str) -> str:
    if not all(part.isidentifier() for part in name.split(".")):
        raise ValueError(f"invalid module path: {name!r}")
    return name


def _snapshot(root: Path, league: str, league_first: bool = False) -> dict[str, list[str]]:
    root = root.resolve()
    # Prefer the most specific public path when recording aliases.
    path = _scopes(f"sportsdataverse.{_module_name(league)}")
    sources = {name: _module_source(root, name) for name in path}
    sys.path.insert(0, str(root))
    first = path[0] if league_first else path[-1]
    _checked_module(first, sources[first])
    aliases: dict[int, str] = {}
    records = {}
    for module_name, source in sources.items():
        module = _checked_module(module_name, source)
        for name in sorted(_names(module, source)):
            key = f"{module_name}.{name}"
            try:
                obj = getattr(module, name)
            except AttributeError as exc:
                raise ValueError(f"unbound export: {key}") from exc
            # Use the first public path as a stable identity across processes.
            alias = aliases.setdefault(id(obj), key) if callable(obj) or inspect.ismodule(obj) else ""
            records[key] = [
                type(obj).__name__,
                getattr(obj, "__module__", ""),
                getattr(obj, "__qualname__", getattr(obj, "__name__", "")),
                _signature(obj),
                alias,
                _signature(obj, annotations=False),
            ]
    return records


def _read(root: Path, league: str, league_first: bool = False) -> dict[str, list[str]]:
    command = [sys.executable, str(Path(__file__).resolve()), league, "--snapshot", str(root.resolve())]
    if league_first:
        command.append("--league-first")
    raw = subprocess.check_output(
        command,
        cwd=root,
        env={**os.environ, "PYTHONHASHSEED": "0", "PYTHONUTF8": "1"},
    )
    snapshot = json.loads(raw)
    if not isinstance(snapshot, dict) or not all(
        isinstance(values, list) and all(isinstance(value, str) for value in values) for values in snapshot.values()
    ):
        raise ValueError("Expected an export snapshot of ordered name lists")
    return snapshot


def _changes(before: dict[str, list[str]], after: dict[str, list[str]]) -> dict[str, list[str]]:
    """Separate a binding change from a new default or an alias moving."""
    changes: dict[str, list[str]] = {
        "added": sorted(after.keys() - before.keys()),
        "removed": sorted(before.keys() - after.keys()),
        "rebound": [],
        "signature": [],
        "alias": [],
        "call_shape": [],
    }
    for key in sorted(before.keys() & after.keys()):
        old, new = before[key], after[key]
        if old[:3] != new[:3]:
            changes["rebound"].append(key)
        if old[3] != new[3]:
            changes["signature"].append(key)
        if old[5] != new[5]:
            changes["call_shape"].append(key)
        if old[4] != new[4]:
            changes["alias"].append(key)
    return changes


def _collisions(snapshot: dict[str, list[str]], league: str) -> list[str]:
    """Flat names whose league and root definitions differ, even without drift."""
    prefix = f"sportsdataverse.{league}."
    collisions = []
    for key, record in snapshot.items():
        if key.startswith(prefix) and "." not in key[len(prefix) :]:
            name = key.removeprefix(prefix)
            root = snapshot.get(f"sportsdataverse.{name}")
            if root and root != record:
                collisions.append(name)
    return sorted(collisions)


def _collision_report(snapshot: dict[str, list[str]], league: str) -> dict[str, object]:
    """Keep the flat report schema and identify shadowed names in each parent separately."""
    report: dict[str, object] = {"collisions": _collisions(snapshot, league)}
    parents = _scopes(league)[1:]
    if parents:
        report["parent_collisions"] = {name: _collisions(snapshot, name) for name in parents}
    return report


def _loader_cases(fixtures: Path) -> dict[str, object]:
    """Exercise the public loader against an identical release and its empty path."""
    from importlib import import_module

    sources = [
        ("mbb", "load_mbb_pbp", 2024, fixtures / "basketball_pbp/release_mbb_2024_401574445.parquet"),
        ("wnba", "load_wnba_rosters", 2010, fixtures.parent / "basketball_release_ids/wnba_rosters_2010.parquet"),
        ("cfb", "load_cfb_schedule", 2024, fixtures.parent / "cfb_package_schedule/schedule_2024_slice.parquet"),
        *[
            (
                "pwhl",
                f"load_pwhl_{role}_boxscores",
                2025,
                fixtures.parent / f"release_comparison/{role}_box_2025.parquet",
            )
            for role in ("goalie", "player", "skater")
        ],
    ]
    cases = {}
    for league, name, season, path in sources:
        if not path.is_file():
            continue  # Callers can pass a scoreboard-only fixture directory.
        try:
            module = import_module(f"sportsdataverse.{league}.{league}_loaders")
            cases.update(_release_cases(module, name, season, path))
        except (ModuleNotFoundError, AttributeError) as exc:
            cases[name] = {"unavailable": type(exc).__name__}
    return cases


def _release_cases(module: ModuleType, name: str, season: int, capture: Path) -> dict[str, object]:
    """Check root aliases, release and absent schemas with the same captured input."""
    import warnings
    from unittest.mock import patch

    import polars as pl

    import sportsdataverse as sdv
    from sportsdataverse.errors import SportsDataverseError

    load = getattr(sdv, name)
    cases: dict[str, object] = {f"{name}.alias": load is getattr(module, name)}
    for case, raw in (("release", pl.read_parquet(capture)), ("absent", None)):
        with patch.object(module, "_read_release_parquet", return_value=raw):
            for pandas in (False, True):
                key = f"{name}.{case}.{'pandas' if pandas else 'polars'}"
                try:
                    with warnings.catch_warnings(record=True) as messages:
                        warnings.simplefilter("always", UserWarning)
                        result = load([season], return_as_pandas=pandas)
                    columns = list(result.columns)
                    cases[key] = {
                        "rows": len(result),
                        "warnings": [m.category.__name__ for m in messages],
                        "schema": [(c, str(t)) for c, t in zip(columns, result.dtypes)],
                        "keys": {
                            c: (
                                result[c].astype(object).where(result[c].notna(), None) if pandas else result[c]
                            ).to_list()
                            for c in ("game_id", "play_id", "player_id", "team_id", "athlete_id")
                            if c in columns
                        },
                    }
                    if not pandas:
                        cases[key + ".arrow"] = [(f.name, str(f.type)) for f in result.to_arrow().schema]
                except (
                    TypeError,
                    ValueError,
                    KeyError,
                    AttributeError,
                    RuntimeError,
                    SportsDataverseError,
                    pl.exceptions.PolarsError,
                ) as exc:
                    cases[key] = {"raises": type(exc).__name__}
    return cases


def _probe(root: Path, fixtures: Path) -> dict[str, object]:
    """Replay identical captured bodies and a missing lookup in each isolated interpreter."""
    sys.path.insert(0, str(root))
    import sportsdataverse as sdv
    from sportsdataverse._common_espn_parsers import parse_scoreboard
    from sportsdataverse.errors import SportsDataverseError

    if Path(sdv.__file__).resolve().parent != root / "sportsdataverse":
        raise RuntimeError(f"unexpected package location: {sdv.__file__}")
    results: dict[str, object] = {}
    for path in sorted(fixtures.glob("scoreboard_*.json")):
        body = json.loads(path.read_text(encoding="utf-8"))
        try:
            frame = parse_scoreboard(body)
        except (TypeError, ValueError, AttributeError, KeyError, IndexError, RuntimeError, SportsDataverseError) as exc:
            results[path.name] = {"raises": type(exc).__name__}
        else:
            results[path.name] = {"rows": frame.height, "schema": [(k, str(v)) for k, v in frame.schema.items()]}
    if not results:
        raise ValueError(f"no scoreboard captures under {fixtures}")
    results.update(_loader_cases(fixtures))
    try:
        sdv.find_team("", league="__unknown__")
    except (TypeError, ValueError, AttributeError, KeyError, IndexError, RuntimeError, SportsDataverseError) as exc:
        results["find_team.unknown_league"] = {"raises": type(exc).__name__}
    else:
        results["find_team.unknown_league"] = {"raises": None}
    # A release can change required input columns without changing its Python signature.
    plays = fixtures.parent / "mlb_fielding/baserunning_plays_2024.parquet"
    if plays.is_file():
        import polars as pl

        data = pl.read_parquet(plays)
        for name in ("advancement_opportunities", "mlb_baserunning_value"):
            for case, sample in (("full", data), ("missing_post_bat_score", data.drop("post_bat_score"))):
                key = f"{name}.{case}"
                try:
                    frame = getattr(sdv, name)(sample)
                except (
                    TypeError,
                    ValueError,
                    AttributeError,
                    KeyError,
                    IndexError,
                    RuntimeError,
                    SportsDataverseError,
                    pl.exceptions.PolarsError,
                ) as exc:
                    results[key] = {"raises": type(exc).__name__}
                else:
                    results[key] = {"rows": frame.height, "schema": [(k, str(v)) for k, v in frame.schema.items()]}
    return results


def _read_probes(root: Path, fixtures: Path) -> dict[str, object]:
    output = subprocess.check_output(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "probe",
            "--snapshot",
            str(root.resolve()),
            "--fixtures",
            str(fixtures.resolve()),
        ],
        cwd=root,
        env={**os.environ, "PYTHONHASHSEED": "0", "PYTHONUTF8": "1"},
    )
    results = json.loads(output)
    if not isinstance(results, dict):
        raise ValueError("Expected a mapping of probe results")
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "league", type=_module_name, help="module path relative to sportsdataverse, such as wnba.wnba_stats_parsers"
    )
    parser.add_argument("--base", type=Path)
    parser.add_argument("--head", type=Path, default=Path.cwd())
    parser.add_argument("--snapshot", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--league-first", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--check-order", action="store_true", help="check both import orders in fresh interpreters")
    parser.add_argument("--fixtures", type=Path, help="ESPN capture directory for schema and exception comparisons")
    parser.add_argument("--report", type=Path, help="write a machine-readable compatibility diff")
    args = parser.parse_args()
    if args.snapshot:
        if args.fixtures:
            print(json.dumps(_probe(args.snapshot.resolve(), args.fixtures)))
        else:
            print(json.dumps(_snapshot(args.snapshot.resolve(), args.league, args.league_first)))
        return 0
    if not args.base:
        parser.error("--base is required")
    before = _read(args.base, args.league)
    after = _read(args.head, args.league)
    changed = [name for name in sorted(before.keys() | after.keys()) if before.get(name) != after.get(name)]
    for name in changed:
        print(f"{name}: {before.get(name)} -> {after.get(name)}")
    print(f"{len(before)} original bindings, {len(after)} current, {len(changed)} differences")
    changes = _changes(before, after)
    if args.check_order:
        for label, root, normal in [("base", args.base, before), ("head", args.head, after)]:
            swapped = _read(root, args.league, league_first=True)
            changes[f"order_{label}"] = sorted(
                k for k in normal.keys() | swapped.keys() if normal.get(k) != swapped.get(k)
            )
    behavior = {}
    if args.fixtures:
        baseline = _read_probes(args.base, args.fixtures)
        current = _read_probes(args.head, args.fixtures)
        behavior = {
            k: [baseline.get(k), current.get(k)]
            for k in sorted(baseline.keys() | current.keys())
            if baseline.get(k) != current.get(k)
        }
        changes["behavior"] = list(behavior)
    for category, names in changes.items():
        print(f"{category}: {len(names)}")
    if args.report:
        report = {
            "changes": changes,
            **_collision_report(after, args.league),
            "bindings": {key: [before.get(key), after.get(key)] for key in changed},
            "behavior": behavior,
        }
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return int(any(changes.values()))


if __name__ == "__main__":
    raise SystemExit(main())
