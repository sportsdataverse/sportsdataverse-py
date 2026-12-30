"""Exercise the installed distribution in an isolated process outside the checkout."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from functools import partial
from importlib import import_module, metadata
from inspect import Parameter, signature
from pathlib import Path
from types import ModuleType

BASKETBALL = ("cibacopa", "plk", "hunbasket", "proa", "lnp", "laliganacional", "kls")
RESOURCES = ("py.typed", "cfb/models/cfb_cp_model.ubj", "schemas/raw/espn_summary.yaml")


def check_files(package: Path) -> None:
    for name in RESOURCES:
        path = package / name
        if not path.is_file() or (name != "py.typed" and not path.stat().st_size):
            raise FileNotFoundError(f"Missing wheel resource: {name}")


def verify_loader(sdv: ModuleType) -> None:
    """Exercise discovery and both return backends on the same captured game."""
    import polars as pl

    from sportsdataverse import _codegen_runtime

    load_mbb_pbp = sdv.mbb.load_mbb_pbp

    # In isolated mode only add the tools directory, never the checkout root.
    sys.path.append(str(Path(__file__).resolve().parent))
    try:
        from benchmark_import import _MBB, _capture
    finally:
        sys.path.pop()

    if sdv.load_mbb_pbp is not load_mbb_pbp:
        raise RuntimeError("Root loader differs from league export")
    params = signature(load_mbb_pbp).parameters
    if list(params) != ["seasons", "return_as_pandas"] or params["return_as_pandas"].default is not False:
        raise RuntimeError("Installed MBB loader signature changed")
    original = _codegen_runtime._release_bytes
    try:
        _codegen_runtime._release_bytes = _capture
        plays = load_mbb_pbp([2024])
        pandas_plays = sdv.load_mbb_pbp([2024], return_as_pandas=True)
    finally:
        _codegen_runtime._release_bytes = original
    if plays.shape != (284, 63) or set(plays["game_id"]) != {401574445}:
        raise RuntimeError("Unexpected installed MBB capture")
    captured = pl.read_parquet(_MBB)
    original_columns = plays.select(captured.columns)
    if original_columns.schema != captured.schema or not original_columns.equals(captured):
        raise RuntimeError("Installed loader changed the capture")
    converted = pl.from_pandas(pandas_plays)
    if plays.schema != converted.schema or not plays.equals(converted):
        raise RuntimeError("Captured MBB pandas output differs from Polars")


def basketball_exports(sdv: ModuleType) -> dict[str, list[str]]:
    """Check the wheel's league, discovery and root bindings against both source lists."""
    bindings = {}
    for league in BASKETBALL:
        prefix = f"sportsdataverse.basketball.{league}"
        package = import_module(prefix)
        api = import_module(f"{prefix}.{league}")
        parsers = import_module(f"{prefix}.{league}_parsers")
        public = [*api.__all__, *parsers.__all__]
        if not public or package.__all__ != public or len(public) != len(set(public)):
            raise RuntimeError(f"{league} exports differ from the ordered API and parser lists")
        if sorted(sdv.list_functions(league)) != sorted(public):
            raise RuntimeError(f"{league} exports differ from discovery")
        for module in (api, parsers):
            for name in module.__all__:
                obj = getattr(module, name)
                if getattr(package, name) is not obj or getattr(sdv, name) is not obj:
                    raise RuntimeError(f"{name} is shadowed in the league or root package")
                bindings[name] = [obj.__module__, obj.__qualname__]
    return bindings


def verify_import_order(site: Path, sdv: ModuleType) -> None:
    """Compare the same wheel in fresh interpreters, with a nested league requested first or last."""
    root_first = basketball_exports(sdv)
    output = subprocess.check_output(
        [sys.executable, "-I", str(Path(__file__).resolve()), "--league-first", str(site)],
        cwd=site.parent,
    )
    if json.loads(output) != root_first:
        raise RuntimeError("Basketball bindings changed with import order")
    print(f"Verified {len(root_first)} basketball exports in both import orders")


def check_imports(site: Path) -> None:
    """Reject imported code and nested package search paths outside the target."""
    for name, module in sys.modules.copy().items():
        package = name.partition(".")[0]
        if package not in {"sportsdataverse", "sdv_cli"} or module is None:
            continue
        root = site / package
        origin = getattr(module, "__file__", None)
        paths = list(getattr(module, "__path__", ()))
        if origin:
            paths.append(origin)
        # Compatibility aliases have no source file. Check their actual implementation instead.
        if not paths and "_sdv_moved" in vars(module):
            old, new = vars(module)["_sdv_moved"]
            if name == f"sportsdataverse.{old}":
                target = import_module(f"sportsdataverse.{new}")
                if target.__file__:
                    paths.append(target.__file__)
        if not paths:
            raise RuntimeError(f"{name} has no verifiable import origin")
        for path in paths:
            if not Path(path).resolve().is_relative_to(root):
                raise RuntimeError(f"{name} escaped the wheel installation: {path}")


def check_origins(site: Path, dist: metadata.Distribution) -> None:
    """Catch editable metadata or submodules leaking into a wheel smoke test."""
    if Path(str(dist.locate_file(""))).resolve() != site:
        raise RuntimeError("Distribution metadata escaped the wheel installation")
    check_imports(site)


def _identity(obj: object) -> str:
    """Compare call shape and public league routing without serializing arbitrary defaults."""
    target = obj.func if isinstance(obj, partial) else obj
    origin = f"{getattr(target, '__module__', '')}.{getattr(target, '__qualname__', type(target).__qualname__)}"
    routing = None
    if isinstance(obj, partial):
        # These are the public routing keys of WNBA and PWHL aliases. Never dump all kwargs.
        routing = {key: obj.keywords[key] for key in ("league", "league_id") if key in obj.keywords}
    parameters = []
    if callable(obj):
        try:
            params = signature(obj).parameters.values()
        except (ValueError, TypeError):
            raise RuntimeError(f"Cannot inspect public signature for {origin}") from None
        for param in params:
            required = param.default is Parameter.empty and param.kind not in (
                Parameter.VAR_POSITIONAL,
                Parameter.VAR_KEYWORD,
            )
            parameters.append((param.name, param.kind.name, required))
    return json.dumps({"origin": origin, "routing": routing, "parameters": parameters})


def league_exports(sdv: ModuleType) -> dict[str, str]:
    """Record public league bindings separately from discovery-only stats endpoints."""
    from sportsdataverse.discover import _league_callables

    bindings = {}
    for league in ("wnba", "pwhl"):
        package = import_module(f"sportsdataverse.{league}")
        discovered = _league_callables(league)
        for name in sdv.list_functions(league):
            obj = discovered[name]
            identity = _identity(obj)
            bindings[f"{league}.discovery.{name}"] = identity
            if hasattr(package, name):
                public = getattr(package, name)
                bindings[f"{league}.{name}"] = identity if public is obj else _identity(public)
                if getattr(sdv, name, None) is obj:
                    bindings[f"root.{league}.{name}"] = identity
        if hasattr(package, "__all__"):
            bindings[f"{league}.__all__"] = json.dumps(package.__all__)
    return bindings


def compare_exports(source: dict[str, str], installed: dict[str, str]) -> None:
    """Identify omitted, extra and rebound names, including missing root aliases."""
    changes = sorted(name for name in source.keys() | installed.keys() if source.get(name) != installed.get(name))
    if changes:
        raise RuntimeError(f"Wheel exports differ from source ({len(changes)}): {', '.join(changes[:10])}")


def verify_league_exports(sdv: ModuleType) -> None:
    source = subprocess.check_output([sys.executable, "-I", str(Path(__file__).resolve()), "--source-exports"])
    installed = league_exports(sdv)
    compare_exports(json.loads(source), installed)
    print(f"Verified {len(installed)} WNBA and PWHL export and discovery entries against source")


def verify(site: Path, *, minimal: bool = False, check_order: bool = False) -> None:
    sys.path.insert(0, str(site))
    if minimal:
        # Exercise the opposite import order in the two isolated installations.
        from sportsdataverse import mbb, wbb

    import sdv_cli
    import sportsdataverse as sdv

    if minimal and mbb is not sdv.mbb:
        raise RuntimeError("League import differs from the loader namespace")

    if minimal and wbb is not sdv.wbb:
        raise RuntimeError("WBB import differs from the package namespace")
    from sportsdataverse.wbb.wbb_yahoo_ext import yahoo_wbb_pbp

    if "yahoo_wbb_pbp" not in sdv.wbb.__all__ or sdv.wbb.yahoo_wbb_pbp is not yahoo_wbb_pbp:
        raise RuntimeError("Installed WBB provider is missing or shadowed")

    package = site / "sportsdataverse"
    if (
        Path(sdv.__file__).resolve() != package / "__init__.py"
        or Path(sdv_cli.__file__).resolve().parent != site / "sdv_cli"
    ):
        raise RuntimeError("Imports escaped the wheel installation")
    check_files(package)
    if check_order:
        verify_import_order(site, sdv)
        verify_league_exports(sdv)
    verify_loader(sdv)
    if "load_mbb_pbp" not in sdv.list_functions()["mbb"]:
        raise RuntimeError("Installed loader missing from discovery")
    if minimal:
        from importlib.util import find_spec

        for name in ("pdfplumber", "matplotlib"):
            if find_spec(name) is not None:
                raise RuntimeError(f"Minimal test unexpectedly has {name} installed")
        from sportsdataverse.nba.nba_official_injury import _parse_pdf

        try:
            _parse_pdf(b"")
        except ImportError as exc:
            if "sportsdataverse[pdf]" not in str(exc):
                raise
        else:
            raise RuntimeError("Missing PDF support must explain how to install the extra")
    dist = metadata.distribution("sportsdataverse")
    check_origins(site, dist)
    (entry,) = dist.entry_points.select(group="console_scripts", name="sdv")
    if entry.load()(["--help"]) not in (None, 0):
        raise RuntimeError("Installed sdv CLI did not start")
    check_origins(site, dist)


def build(source: Path, target: Path) -> None:
    if target.exists():
        raise FileExistsError(target)
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(["uv", "build", "--wheel", "--out-dir", tmp, str(source)], check=True)
        (wheel,) = Path(tmp).glob("*.whl")
        subprocess.run(
            ["uv", "pip", "install", "--python", sys.executable, "--no-deps", "--target", str(target), str(wheel)],
            check=True,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", type=Path)
    parser.add_argument("--source-exports", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--league-first", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--check-order", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--minimal", action="store_true", help="Require a base install without the PDF extra")
    parser.add_argument("--base", type=Path)
    parser.add_argument("--types", action="store_true", help="Check typed consumers against the installed wheel")
    parser.add_argument("--runs", type=int, default=1)
    args = parser.parse_args()
    if args.source_exports:
        root = Path(__file__).resolve().parents[1]
        sys.path.insert(0, str(root))
        import sportsdataverse as sdv

        bindings = league_exports(sdv)
        check_imports(root)
        print(json.dumps(bindings))
        return
    if args.league_first:
        site = args.league_first.resolve()
        sys.path.insert(0, str(site))
        for league in reversed(BASKETBALL):
            import_module(f"sportsdataverse.basketball.{league}")
        import sportsdataverse as sdv

        if Path(sdv.__file__).resolve() != site / "sportsdataverse/__init__.py":
            raise RuntimeError("League-first imports escaped the wheel installation")
        league_bindings = basketball_exports(sdv)
        check_origins(site, metadata.distribution("sportsdataverse"))
        print(json.dumps(league_bindings))
        return
    if args.verify:
        verify(args.verify.resolve(), minimal=args.minimal, check_order=args.check_order)
        return
    script = Path(__file__).resolve()
    sources = [("base", args.base.resolve())] if args.base else []
    sources.append(("candidate", script.parents[1]))
    with tempfile.TemporaryDirectory() as tmp:
        for label, source in sources:
            site = Path(tmp) / label
            build(source, site)
            verify_cmd = [sys.executable, "-I", str(script), "--verify", str(site)]
            if args.minimal:
                verify_cmd.append("--minimal")
            if label == "candidate":  # Older comparison wheels can predate the seven leagues.
                verify_cmd.append("--check-order")
                subprocess.run(
                    [sys.executable, "-m", "tools.maintainer_inventory", "--wheel", str(site)], cwd=source, check=True
                )
            subprocess.run(verify_cmd, cwd=tmp, check=True)
            if args.types and label == "candidate":
                consumer = source / "tests" / "typing"
                # Copy the program outside the checkout. Mypy resolves the installed package first.
                probe = Path(tmp) / "import_boundaries.py"
                probe.write_bytes((consumer / probe.name).read_bytes())
                subprocess.run(
                    [sys.executable, "-I", "-m", "mypy", "--config-file", str(consumer / "imports.ini"), str(probe)],
                    env=dict(os.environ, MYPYPATH=str(site)),
                    cwd=site,
                    check=True,
                )
            if args.minimal:
                continue  # Windows peak memory reporting needs the optional psutil package.
            # Use the same benchmark, assets and interpreter for both builds.
            cmd = [
                sys.executable,
                "-I",
                str(script.with_name("benchmark_import.py")),
                str(site),
                "--runs",
                str(args.runs),
                "--report",
                str(Path(tmp) / f"{label}.json"),
            ]
            if label == "candidate" and args.base:
                cmd += ["--baseline", str(Path(tmp) / "base.json")]
            subprocess.run(cmd, cwd=tmp, check=True)


if __name__ == "__main__":
    main()
